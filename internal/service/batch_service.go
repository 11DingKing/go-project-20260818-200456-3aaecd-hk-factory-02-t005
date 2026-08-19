package service

import (
	"context"
	"fmt"
	"sort"

	"github.com/google/uuid"
	"github.com/jmspost/eqms/internal/audit"
	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/store"
)

// BatchService orchestrates the maintenance-plan lifecycle: creation, review,
// pause/resume and revocation of repair batches.
type BatchService struct {
	store    store.Store
	recorder audit.Recorder
	clock    domain.Clock
	logger   logging.Logger
}

// NewBatchService constructs a BatchService.
func NewBatchService(st store.Store, rec audit.Recorder, clock domain.Clock, logger logging.Logger) *BatchService {
	return &BatchService{store: st, recorder: rec, clock: clock, logger: logger}
}

// CreateInput describes a new maintenance plan grouping several faults.
type CreateInput struct {
	PlanName     string
	SupervisorID string
	FaultIDs     []string
	SLAHours     int
}

// Create registers a draft batch and its items. Each fault is validated and
// must be in the registered state. Items are ordered by severity so the most
// impactful devices are served first.
func (s *BatchService) Create(ctx context.Context, in CreateInput) (*domain.RepairBatch, []domain.RepairItem, error) {
	if len(in.FaultIDs) == 0 {
		return nil, nil, fmt.Errorf("at least one fault: %w", domain.ErrValidation)
	}
	if in.SLAHours <= 0 {
		in.SLAHours = 48
	}
	now := s.clock.Now()
	batch := &domain.RepairBatch{
		ID:           "btch-" + uuid.NewString(),
		PlanName:     in.PlanName,
		Status:       domain.BatchDraft,
		SupervisorID: in.SupervisorID,
		SLAHours:     in.SLAHours,
		Version:      1,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	if err := batch.Validate(); err != nil {
		return nil, nil, err
	}
	type faultWrap struct {
		fault *domain.Fault
	}
	wraps := make([]faultWrap, 0, len(in.FaultIDs))
	for _, fid := range in.FaultIDs {
		f, err := s.store.Faults().Get(ctx, s.store.DBExecutor(), fid)
		if err != nil {
			return nil, nil, fmt.Errorf("fault %s: %w", fid, err)
		}
		if f.Status != domain.FaultStatusRegistered {
			return nil, nil, fmt.Errorf("fault %s not in registered state: %w", fid, domain.ErrValidation)
		}
		wraps = append(wraps, faultWrap{fault: f})
	}
	sort.SliceStable(wraps, func(i, j int) bool {
		return domain.SeverityRank(wraps[i].fault.Severity) > domain.SeverityRank(wraps[j].fault.Severity)
	})
	items := make([]domain.RepairItem, 0, len(wraps))
	for i, w := range wraps {
		items = append(items, domain.RepairItem{
			ID:          "itm-" + uuid.NewString(),
			BatchID:     batch.ID,
			FaultID:     w.fault.ID,
			Status:      domain.ItemPendingDispatch,
			RepairOrder: i + 1,
			Version:     1,
			CreatedAt:   now,
			UpdatedAt:   now,
		})
	}
	err := s.store.RunInTx(ctx, func(tx store.Tx) error {
		if err := s.store.Batches().Create(ctx, tx, batch, items); err != nil {
			return err
		}
		for _, w := range wraps {
			if err := s.store.Faults().UpdateStatus(ctx, tx, w.fault.ID, domain.FaultStatusInBatch, w.fault.Version); err != nil {
				return err
			}
		}
		if err := s.recorder.Record(ctx, tx, in.SupervisorID, domain.AuditBatchCreate, "batch", batch.ID, batch.PlanName); err != nil {
			return err
		}
		_, err := appendEvent(ctx, tx, s.store, s.clock, domain.EventBatchCreated, "batch", batch.ID, payload(batch.ID, string(batch.Status), ""))
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	s.logger.Info(ctx, "batch created", "batch_id", batch.ID, "items", len(items))
	return batch, items, nil
}

// ReviewInput holds the supervisor's review decision.
type ReviewInput struct {
	SupervisorID string
	Approved     bool
	TeamID       string
	Priority     int
	SLAHours     int
}

// Review approves or rejects a draft plan. On approval the batch moves to
// approved and is bound to a repair team; on rejection it is revoked.
func (s *BatchService) Review(ctx context.Context, id string, in ReviewInput) (*domain.RepairBatch, error) {
	var result *domain.RepairBatch
	err := s.store.RunInTx(ctx, func(tx store.Tx) error {
		b, err := s.store.Batches().Get(ctx, tx, id)
		if err != nil {
			return err
		}
		if b.Paused {
			return domain.ErrBatchPaused
		}
		if in.Approved {
			if err := domain.MustTransitionBatch(b, domain.BatchApproved); err != nil {
				return err
			}
			if in.TeamID == "" {
				return fmt.Errorf("team_id required for approval: %w", domain.ErrValidation)
			}
			if in.SLAHours > 0 {
				b.SLAHours = in.SLAHours
			}
			b.TeamID = in.TeamID
			b.Priority = in.Priority
			b.Status = domain.BatchApproved
			b.UpdatedAt = s.clock.Now()
			dl := b.ComputeDeadline(s.clock)
			b.DeadlineAt = dl
			if err := s.store.Batches().Update(ctx, tx, b); err != nil {
				return err
			}
			if err := s.recorder.Record(ctx, tx, in.SupervisorID, domain.AuditBatchReview, "batch", b.ID, "approved"); err != nil {
				return err
			}
			_, err = appendEvent(ctx, tx, s.store, s.clock, domain.EventBatchReviewed, "batch", b.ID, payload(b.ID, string(b.Status), ""))
		} else {
			if err := domain.MustTransitionBatch(b, domain.BatchRevoked); err != nil {
				return err
			}
			b.Status = domain.BatchRevoked
			b.UpdatedAt = s.clock.Now()
			if err := s.store.Batches().Update(ctx, tx, b); err != nil {
				return err
			}
			if err := s.recorder.Record(ctx, tx, in.SupervisorID, domain.AuditBatchReview, "batch", b.ID, "rejected"); err != nil {
				return err
			}
		}
		result = b
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// Pause suspends an active batch.
func (s *BatchService) Pause(ctx context.Context, id, actor string) (*domain.RepairBatch, error) {
	return s.transitionActive(ctx, id, actor, domain.BatchPaused, domain.AuditBatchPause, domain.EventBatchPaused, true)
}

// Resume lifts a paused batch back to in_repair.
func (s *BatchService) Resume(ctx context.Context, id, actor string) (*domain.RepairBatch, error) {
	return s.resumeBatch(ctx, id, actor)
}

// Revoke cancels a batch and revokes any active dispatches.
func (s *BatchService) Revoke(ctx context.Context, id, actor string) (*domain.RepairBatch, error) {
	return s.revokeBatch(ctx, id, actor)
}

func (s *BatchService) transitionActive(ctx context.Context, id, actor string, to domain.BatchStatus, action domain.AuditAction, event domain.EventType, setPaused bool) (*domain.RepairBatch, error) {
	var result *domain.RepairBatch
	err := s.store.RunInTx(ctx, func(tx store.Tx) error {
		b, err := s.store.Batches().Get(ctx, tx, id)
		if err != nil {
			return err
		}
		if err := domain.MustTransitionBatch(b, to); err != nil {
			return err
		}
		b.Status = to
		b.Paused = setPaused
		b.UpdatedAt = s.clock.Now()
		if err := s.store.Batches().Update(ctx, tx, b); err != nil {
			return err
		}
		if err := s.recorder.Record(ctx, tx, actor, action, "batch", b.ID, string(to)); err != nil {
			return err
		}
		_, err = appendEvent(ctx, tx, s.store, s.clock, event, "batch", b.ID, payload(b.ID, string(to), ""))
		result = b
		return err
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (s *BatchService) resumeBatch(ctx context.Context, id, actor string) (*domain.RepairBatch, error) {
	var result *domain.RepairBatch
	err := s.store.RunInTx(ctx, func(tx store.Tx) error {
		b, err := s.store.Batches().Get(ctx, tx, id)
		if err != nil {
			return err
		}
		if b.Status != domain.BatchPaused {
			return fmt.Errorf("batch %s not paused: %w", id, domain.ErrInvalidTransition)
		}
		b.Status = domain.BatchInRepair
		b.Paused = false
		b.UpdatedAt = s.clock.Now()
		if err := s.store.Batches().Update(ctx, tx, b); err != nil {
			return err
		}
		if err := s.recorder.Record(ctx, tx, actor, domain.AuditBatchResume, "batch", b.ID, "resumed"); err != nil {
			return err
		}
		_, err = appendEvent(ctx, tx, s.store, s.clock, domain.EventBatchResumed, "batch", b.ID, payload(b.ID, string(b.Status), ""))
		result = b
		return err
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (s *BatchService) revokeBatch(ctx context.Context, id, actor string) (*domain.RepairBatch, error) {
	var result *domain.RepairBatch
	err := s.store.RunInTx(ctx, func(tx store.Tx) error {
		b, err := s.store.Batches().Get(ctx, tx, id)
		if err != nil {
			return err
		}
		if b.Status == domain.BatchClosed {
			return fmt.Errorf("batch %s: %w", id, domain.ErrAlreadyClosed)
		}
		if b.Status == domain.BatchRevoked {
			result = b
			return nil
		}
		if err := domain.MustTransitionBatch(b, domain.BatchRevoked); err != nil {
			return err
		}
		items, err := s.store.Items().ListByBatch(ctx, tx, b.ID)
		if err != nil {
			return err
		}
		now := s.clock.Now()
		revokedAt := now.UTC().Format("2006-01-02T15:04:05.000000000Z07:00")
		for i := range items {
			if items[i].Status == domain.ItemDispatched || items[i].Status == domain.ItemRepairing ||
				items[i].Status == domain.ItemQueued {
				if err := s.store.Dispatches().RevokeActive(ctx, tx, items[i].ID, revokedAt); err != nil {
					return err
				}
				items[i].Status = domain.ItemPendingDispatch
				items[i].UpdatedAt = now
				if err := s.store.Items().Update(ctx, tx, &items[i]); err != nil {
					return err
				}
			}
		}
		b.Status = domain.BatchRevoked
		b.UpdatedAt = now
		if err := s.store.Batches().Update(ctx, tx, b); err != nil {
			return err
		}
		if err := s.recorder.Record(ctx, tx, actor, domain.AuditBatchRevoke, "batch", b.ID, "revoked"); err != nil {
			return err
		}
		_, err = appendEvent(ctx, tx, s.store, s.clock, domain.EventDispatchRevoked, "batch", b.ID, payload(b.ID, string(b.Status), ""))
		result = b
		return err
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// Get returns a batch with all its items.
func (s *BatchService) Get(ctx context.Context, id string) (*domain.RepairBatch, []domain.RepairItem, error) {
	b, err := s.store.Batches().Get(ctx, s.store.DBExecutor(), id)
	if err != nil {
		return nil, nil, err
	}
	items, err := s.store.Items().ListByBatch(ctx, s.store.DBExecutor(), id)
	if err != nil {
		return nil, nil, err
	}
	return b, items, nil
}

// List returns a page of batches optionally filtered by status.
func (s *BatchService) List(ctx context.Context, page, pageSize int, status domain.BatchStatus) (domain.Page[domain.RepairBatch], error) {
	q := domain.NormalizePageQuery(page, pageSize)
	items, total, err := s.store.Batches().List(ctx, s.store.DBExecutor(), q, status)
	if err != nil {
		return domain.Page[domain.RepairBatch]{}, err
	}
	return domain.Page[domain.RepairBatch]{
		Items: items, Page: q.Page, PageSize: q.PageSize, Total: total,
		HasMore: int64(q.Offset()+len(items)) < total,
	}, nil
}
