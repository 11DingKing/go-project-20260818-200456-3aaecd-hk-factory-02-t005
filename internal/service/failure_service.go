package service

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/store"
)

// FailureService exposes dead-lettered background tasks for inspection and
// manual re-queue.
type FailureService struct {
	store  store.Store
	clock  domain.Clock
	logger logging.Logger
}

// NewFailureService constructs a FailureService.
func NewFailureService(st store.Store, clock domain.Clock, logger logging.Logger) *FailureService {
	return &FailureService{store: st, clock: clock, logger: logger}
}

// RecordPermanent persists a task that exhausted its retry budget.
func (s *FailureService) RecordPermanent(ctx context.Context, taskType domain.TaskType, entityID, lastErr string, attempts int) error {
	now := s.clock.Now()
	f := &domain.PermanentFailure{
		ID:           "fail-" + uuid.NewString(),
		TaskType:     taskType,
		EntityID:     entityID,
		AttemptCount: attempts,
		LastError:    lastErr,
		Status:       domain.FailureDead,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	return s.store.RunInTx(ctx, func(tx store.Tx) error {
		return s.store.Failures().Record(ctx, tx, f)
	})
}

// List returns a page of permanent failures.
func (s *FailureService) List(ctx context.Context, page, pageSize int) (domain.Page[domain.PermanentFailure], error) {
	q := domain.NormalizePageQuery(page, pageSize)
	items, total, err := s.store.Failures().List(ctx, s.store.DBExecutor(), q)
	if err != nil {
		return domain.Page[domain.PermanentFailure]{}, err
	}
	return domain.Page[domain.PermanentFailure]{
		Items: items, Page: q.Page, PageSize: q.PageSize, Total: total,
		HasMore: int64(q.Offset()+len(items)) < total,
	}, nil
}

// Requeue marks a dead-lettered task as retried so the background scheduler
// picks it up again. It is idempotent: requeuing an already-retried task is a
// no-op that returns a clear not-found-style conclusion.
func (s *FailureService) Requeue(ctx context.Context, id string) error {
	if err := s.store.Failures().MarkRetried(ctx, s.store.DBExecutor(), id); err != nil {
		return fmt.Errorf("requeue %s: %w", id, err)
	}
	return nil
}

// Get retrieves a single permanent failure.
func (s *FailureService) Get(ctx context.Context, id string) (*domain.PermanentFailure, error) {
	return s.store.Failures().Get(ctx, s.store.DBExecutor(), id)
}
