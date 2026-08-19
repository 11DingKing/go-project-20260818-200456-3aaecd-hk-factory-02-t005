package service

import (
	"context"
	"fmt"

	"github.com/jmspost/eqms/internal/audit"
	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/store"
)

// RepairService executes the repair pipeline stage for a batch: it works
// through items in order, commits each settled result in its own transaction,
// and stops at the first business failure so passed conclusions are preserved
// and only the failed item is retried on resume.
type RepairService struct {
	store    store.Store
	recorder audit.Recorder
	clock    domain.Clock
	logger   logging.Logger
	policy   RepairPolicy
}

// NewRepairService constructs a RepairService with the given policy.
func NewRepairService(st store.Store, rec audit.Recorder, clock domain.Clock, logger logging.Logger, policy RepairPolicy) *RepairService {
	if policy == nil {
		policy = NewAttemptPolicy()
	}
	return &RepairService{store: st, recorder: rec, clock: clock, logger: logger, policy: policy}
}

// FailedItem describes an item whose repair pass did not succeed.
type FailedItem struct {
	ItemID       string `json:"item_id"`
	AttemptCount int    `json:"attempt_count"`
	Error        string `json:"error"`
}

// RepairResult reports the outcome of a repair execution pass.
type RepairResult struct {
	BatchID string      `json:"batch_id"`
	Passed  []string    `json:"passed"`
	Failed  *FailedItem `json:"failed,omitempty"`
	Stopped bool        `json:"stopped"`
	Stage   string      `json:"stage"`
}

// ExecuteRepair runs the repair stage for a batch. It is reentrant: items that
// already reached repair_done are skipped, repair_failed items are retried, and
// the pass stops at the first business failure. A DB-level error is returned as
// a Go error so the caller gets a definitive conclusion.
func (s *RepairService) ExecuteRepair(ctx context.Context, batchID, actor string) (*RepairResult, error) {
	batch, err := s.store.Batches().Get(ctx, s.store.DBExecutor(), batchID)
	if err != nil {
		return nil, err
	}
	if batch.Status == domain.BatchPaused {
		return nil, domain.ErrBatchPaused
	}
	if batch.Status == domain.BatchRevoked {
		return nil, domain.ErrBatchRevoked
	}
	if batch.Status == domain.BatchClosed {
		return nil, domain.ErrAlreadyClosed
	}
	if batch.Status == domain.BatchDispatching || batch.Status == domain.BatchApproved {
		if err := s.markBatchInRepair(ctx, batch, actor); err != nil {
			return nil, err
		}
	}
	due, err := s.store.Items().ListDueForRepair(ctx, s.store.DBExecutor(), batchID)
	if err != nil {
		return nil, err
	}
	result := &RepairResult{BatchID: batchID, Stage: "repair"}
	for i := range due {
		it := &due[i]
		outcome, failed, err := s.repairOne(ctx, it, actor)
		if err != nil {
			return nil, err
		}
		if outcome == "done" {
			result.Passed = append(result.Passed, it.ID)
			continue
		}
		if outcome == "failed" {
			result.Failed = failed
			result.Stopped = true
			return result, nil
		}
	}
	// all due items passed; advance the batch to acceptance if appropriate
	if result.Failed == nil {
		if err := s.maybeAdvanceToAcceptance(ctx, batchID, actor); err != nil {
			return nil, err
		}
		result.Stage = "repair_complete"
	}
	return result, nil
}

// repairOne performs a single item's repair inside its own transaction. The
// compensation for a business failure is committing the item as repair_failed,
// which is idempotent: the state-machine guard rejects a duplicate transition.
func (s *RepairService) repairOne(ctx context.Context, item *domain.RepairItem, actor string) (outcome string, failed *FailedItem, err error) {
	err = s.store.RunInTx(ctx, func(tx store.Tx) error {
		it, gerr := s.store.Items().Get(ctx, tx, item.ID)
		if gerr != nil {
			return gerr
		}
		if it.Status != domain.ItemDispatched && it.Status != domain.ItemRepairFailed {
			outcome = "skipped"
			return nil
		}
		if gerr := domain.MustTransitionItem(it, domain.ItemRepairing); gerr != nil {
			return gerr
		}
		it.Status = domain.ItemRepairing
		fault, ferr := s.store.Faults().Get(ctx, tx, it.FaultID)
		if ferr != nil {
			return ferr
		}
		it.AttemptCount++
		now := s.clock.Now()
		if s.policy.ShouldSucceed(it, fault) {
			if gerr := domain.MustTransitionItem(it, domain.ItemRepairDone); gerr != nil {
				return gerr
			}
			it.Status = domain.ItemRepairDone
			it.RepairedAt = &now
			it.LastError = ""
		} else {
			if gerr := domain.MustTransitionItem(it, domain.ItemRepairFailed); gerr != nil {
				return gerr
			}
			it.Status = domain.ItemRepairFailed
			it.LastError = fmt.Sprintf("repair attempt %d below required %d", it.AttemptCount, fault.RequiredAttempts)
			outcome = "failed"
			failed = &FailedItem{ItemID: it.ID, AttemptCount: it.AttemptCount, Error: it.LastError}
		}
		it.UpdatedAt = now
		if gerr := s.store.Items().Update(ctx, tx, it); gerr != nil {
			return gerr
		}
		evType := domain.EventRepairProgress
		if outcome == "failed" {
			evType = domain.EventRepairFailed
		}
		if gerr := s.recorder.Record(ctx, tx, actor, domain.AuditRepair, "item", it.ID, string(it.Status)); gerr != nil {
			return gerr
		}
		_, gerr = appendEvent(ctx, tx, s.store, s.clock, evType, "item", it.ID, payload(it.ID, string(it.Status), it.LastError))
		if outcome != "failed" {
			outcome = "done"
		}
		return gerr
	})
	if err != nil {
		outcome = ""
		failed = nil
	}
	return outcome, failed, err
}

func (s *RepairService) markBatchInRepair(ctx context.Context, batch *domain.RepairBatch, actor string) error {
	return s.store.RunInTx(ctx, func(tx store.Tx) error {
		b, err := s.store.Batches().Get(ctx, tx, batch.ID)
		if err != nil {
			return err
		}
		if err := domain.MustTransitionBatch(b, domain.BatchInRepair); err != nil {
			return err
		}
		b.Status = domain.BatchInRepair
		b.UpdatedAt = s.clock.Now()
		return s.store.Batches().Update(ctx, tx, b)
	})
}

func (s *RepairService) maybeAdvanceToAcceptance(ctx context.Context, batchID, actor string) error {
	return s.store.RunInTx(ctx, func(tx store.Tx) error {
		b, err := s.store.Batches().Get(ctx, tx, batchID)
		if err != nil {
			return err
		}
		if b.Status != domain.BatchInRepair {
			return nil
		}
		due, err := s.store.Items().ListDueForRepair(ctx, tx, batchID)
		if err != nil {
			return err
		}
		if len(due) > 0 {
			return nil
		}
		// only advance when every item is settled past repair
		items, err := s.store.Items().ListByBatch(ctx, tx, batchID)
		if err != nil {
			return err
		}
		for i := range items {
			if items[i].Status != domain.ItemRepairDone && items[i].Status != domain.ItemAccepted &&
				items[i].Status != domain.ItemClosed {
				return nil
			}
		}
		if err := domain.MustTransitionBatch(b, domain.BatchInAcceptance); err != nil {
			return err
		}
		b.Status = domain.BatchInAcceptance
		b.UpdatedAt = s.clock.Now()
		if err := s.store.Batches().Update(ctx, tx, b); err != nil {
			return err
		}
		_, err = appendEvent(ctx, tx, s.store, s.clock, domain.EventBatchReviewed, "batch", b.ID, payload(b.ID, string(b.Status), "acceptance"))
		return err
	})
}

// RetryStuckRepairing recovers items orphaned in the repairing state after a
// crash mid-transaction: it demotes them back to dispatched so a subsequent
// ExecuteRepair pass retries them. The demotion is idempotent.
func (s *RepairService) RetryStuckRepairing(ctx context.Context, batchID, actor string) (int, error) {
	items, err := s.store.Items().ListByBatch(ctx, s.store.DBExecutor(), batchID)
	if err != nil {
		return 0, err
	}
	recovered := 0
	for i := range items {
		if items[i].Status != domain.ItemRepairing {
			continue
		}
		err := s.store.RunInTx(ctx, func(tx store.Tx) error {
			it, err := s.store.Items().Get(ctx, tx, items[i].ID)
			if err != nil {
				return err
			}
			if it.Status != domain.ItemRepairing {
				return nil
			}
			if !domain.CanTransitionItem(it.Status, domain.ItemDispatched) {
				return fmt.Errorf("item %s cannot recover from %s: %w", it.ID, it.Status, domain.ErrInvalidTransition)
			}
			it.Status = domain.ItemDispatched
			it.UpdatedAt = s.clock.Now()
			if err := s.store.Items().Update(ctx, tx, it); err != nil {
				return err
			}
			return s.recorder.Record(ctx, tx, actor, domain.AuditRepair, "item", it.ID, "recovered from repairing")
		})
		if err != nil {
			return recovered, err
		}
		recovered++
	}
	return recovered, nil
}
