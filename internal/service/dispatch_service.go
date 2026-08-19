package service

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jmspost/eqms/internal/audit"
	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/store"
)

// isTransient reports whether an error is a transient SQLite contention error
// that the caller may safely retry (cross-process lock contention).
func isTransient(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "database is locked") ||
		strings.Contains(msg, "SQLITE_BUSY") ||
		strings.Contains(msg, "database table is locked")
}

// DispatchService implements quota deduction, backlog queuing by operational
// impact and immediate backpressure (reject) when a team is saturated.
type DispatchService struct {
	store    store.Store
	recorder audit.Recorder
	clock    domain.Clock
	logger   logging.Logger
}

// NewDispatchService constructs a DispatchService.
func NewDispatchService(st store.Store, rec audit.Recorder, clock domain.Clock, logger logging.Logger) *DispatchService {
	return &DispatchService{store: st, recorder: rec, clock: clock, logger: logger}
}

// DispatchOutcome is the per-item conclusion of a dispatch attempt.
type DispatchOutcome struct {
	ItemID string `json:"item_id"`
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
}

// DispatchResult aggregates per-item outcomes for a synchronous response.
type DispatchResult struct {
	BatchID    string            `json:"batch_id"`
	Outcomes   []DispatchOutcome `json:"outcomes"`
	Dispatched int               `json:"dispatched"`
	Queued     int               `json:"queued"`
	Rejected   int               `json:"rejected"`
}

// Dispatch sends a batch's pending items to its bound repair team respecting
// the team's daily capacity. Over-capacity items queue by operational impact;
// when the queue is also full the item is rejected (not accepted). Every item
// gets a definitive conclusion in the response.
func (s *DispatchService) Dispatch(ctx context.Context, batchID, actor string) (*DispatchResult, error) {
	batch, err := s.store.Batches().Get(ctx, s.store.DBExecutor(), batchID)
	if err != nil {
		return nil, err
	}
	if batch.Status != domain.BatchApproved && batch.Status != domain.BatchDispatching {
		return nil, fmt.Errorf("batch %s not dispatchable (%s): %w", batchID, batch.Status, domain.ErrInvalidTransition)
	}
	if batch.TeamID == "" {
		return nil, fmt.Errorf("batch %s has no team: %w", batchID, domain.ErrValidation)
	}
	items, err := s.store.Items().ListByBatch(ctx, s.store.DBExecutor(), batchID)
	if err != nil {
		return nil, err
	}
	// transition batch into dispatching once
	if batch.Status == domain.BatchApproved {
		if err := s.markBatchDispatching(ctx, batch, actor); err != nil {
			return nil, err
		}
	}
	result := &DispatchResult{BatchID: batchID}
	for _, it := range items {
		if it.Status != domain.ItemPendingDispatch {
			continue
		}
		outcome, err := s.dispatchItem(ctx, &it, batch.TeamID, actor)
		if err != nil {
			return nil, err
		}
		result.Outcomes = append(result.Outcomes, outcome)
		switch outcome.Status {
		case "dispatched":
			result.Dispatched++
		case "queued":
			result.Queued++
		case "rejected":
			result.Rejected++
		}
	}
	return result, nil
}

func (s *DispatchService) markBatchDispatching(ctx context.Context, batch *domain.RepairBatch, actor string) error {
	return s.store.RunInTx(ctx, func(tx store.Tx) error {
		b, err := s.store.Batches().Get(ctx, tx, batch.ID)
		if err != nil {
			return err
		}
		if err := domain.MustTransitionBatch(b, domain.BatchDispatching); err != nil {
			return err
		}
		b.Status = domain.BatchDispatching
		b.UpdatedAt = s.clock.Now()
		return s.store.Batches().Update(ctx, tx, b)
	})
}

// dispatchItem processes one item in its own transaction with a small retry loop
// so concurrent dispatchers contending for team capacity resolve cleanly.
func (s *DispatchService) dispatchItem(ctx context.Context, item *domain.RepairItem, teamID, actor string) (DispatchOutcome, error) {
	const maxAttempts = 3
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		outcome, err := s.tryDispatchItem(ctx, item.ID, teamID, actor)
		if err == nil {
			return outcome, nil
		}
		if errors.Is(err, domain.ErrConflict) || isTransient(err) {
			lastErr = err
			continue
		}
		return DispatchOutcome{}, err
	}
	return DispatchOutcome{}, fmt.Errorf("dispatch item %s after retries: %w", item.ID, lastErr)
}

func (s *DispatchService) tryDispatchItem(ctx context.Context, itemID, teamID, actor string) (DispatchOutcome, error) {
	outcome := DispatchOutcome{ItemID: itemID}
	err := s.store.RunInTx(ctx, func(tx store.Tx) error {
		it, err := s.store.Items().Get(ctx, tx, itemID)
		if err != nil {
			return err
		}
		if it.Status != domain.ItemPendingDispatch && it.Status != domain.ItemQueued {
			outcome.Status = "skipped"
			outcome.Reason = "not pending or queued: " + string(it.Status)
			return nil
		}
		today := s.clock.Now().Format("2006-01-02")
		if err := s.store.Teams().ResetCapacityIfNewDay(ctx, tx, teamID, today); err != nil {
			return err
		}
		team, err := s.store.Teams().Get(ctx, tx, teamID)
		if err != nil {
			return err
		}
		if !team.Active {
			outcome.Status = "rejected"
			outcome.Reason = "team inactive"
			return nil
		}
		if team.RemainingCapacity() > 0 {
			team.UsedToday++
			team.UpdatedAt = s.clock.Now()
			if err := s.store.Teams().Update(ctx, tx, team); err != nil {
				return err
			}
			if err := domain.MustTransitionItem(it, domain.ItemDispatched); err != nil {
				return err
			}
			it.TeamID = teamID
			it.Status = domain.ItemDispatched
			now := s.clock.Now()
			it.DispatchedAt = &now
			it.UpdatedAt = now
			if err := s.store.Items().Update(ctx, tx, it); err != nil {
				return err
			}
			d := &domain.Dispatch{
				ID:           "dsp-" + uuid.NewString(),
				ItemID:       it.ID,
				TeamID:       teamID,
				BatchID:      it.BatchID,
				Status:       domain.DispatchActive,
				DispatchedAt: now,
				Version:      1,
				CreatedAt:    now,
			}
			if err := s.store.Dispatches().Create(ctx, tx, d); err != nil {
				return err
			}
			if err := s.recorder.Record(ctx, tx, actor, domain.AuditDispatch, "item", it.ID, teamID); err != nil {
				return err
			}
			_, err = appendEvent(ctx, tx, s.store, s.clock, domain.EventDispatched, "item", it.ID, payload(it.ID, string(it.Status), teamID))
			outcome.Status = "dispatched"
			return err
		}
		queued, err := s.store.Items().ListQueuedByTeam(ctx, tx, teamID)
		if err != nil {
			return err
		}
		if len(queued) < team.MaxQueue {
			if err := domain.MustTransitionItem(it, domain.ItemQueued); err != nil {
				return err
			}
			it.TeamID = teamID
			it.Status = domain.ItemQueued
			it.QueuedPosition = len(queued) + 1
			it.UpdatedAt = s.clock.Now()
			if err := s.store.Items().Update(ctx, tx, it); err != nil {
				return err
			}
			if err := s.recorder.Record(ctx, tx, actor, domain.AuditDispatch, "item", it.ID, "queued"); err != nil {
				return err
			}
			_, err = appendEvent(ctx, tx, s.store, s.clock, domain.EventQueued, "item", it.ID, payload(it.ID, string(it.Status), "queue full? no"))
			outcome.Status = "queued"
			outcome.Reason = "team at capacity, queued"
			return err
		}
		outcome.Status = "rejected"
		outcome.Reason = "team queue full"
		if err := s.recorder.Record(ctx, tx, actor, domain.AuditDispatch, "item", it.ID, "rejected"); err != nil {
			return err
		}
		_, err = appendEvent(ctx, tx, s.store, s.clock, domain.EventQueued, "item", it.ID, payload(it.ID, "rejected", "queue full"))
		return err
	})
	if err != nil {
		return DispatchOutcome{}, err
	}
	return outcome, nil
}

// DrainQueue is called by the background scheduler: when a team regains
// capacity (new day or completed items), it promotes queued items to
// dispatched. It is idempotent and safe to run repeatedly.
func (s *DispatchService) DrainQueue(ctx context.Context, teamID, actor string) (int, error) {
	queued, err := s.store.Items().ListQueuedByTeam(ctx, s.store.DBExecutor(), teamID)
	if err != nil {
		return 0, err
	}
	promoted := 0
	for _, it := range queued {
		outcome, err := s.dispatchItem(ctx, &it, teamID, actor)
		if err != nil {
			return promoted, err
		}
		if outcome.Status == "dispatched" {
			promoted++
			continue
		}
		if outcome.Status == "rejected" {
			break
		}
	}
	return promoted, nil
}
