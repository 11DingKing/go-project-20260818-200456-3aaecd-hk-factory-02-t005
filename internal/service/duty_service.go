package service

import (
	"context"
	"time"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/store"
)

// DutyService serves the duty room: backlog, overdue faults, reconciliation
// ledger and time/responsible-person tracing through audit logs.
type DutyService struct {
	store  store.Store
	clock  domain.Clock
	logger logging.Logger
}

// NewDutyService constructs a DutyService.
func NewDutyService(st store.Store, clock domain.Clock, logger logging.Logger) *DutyService {
	return &DutyService{store: st, clock: clock, logger: logger}
}

// Backlog summarizes items still awaiting dispatch or recovery.
type BacklogSummary struct {
	Pending      int64 `json:"pending_dispatch"`
	Queued       int64 `json:"queued"`
	RepairFailed int64 `json:"repair_failed"`
	Rejected     int64 `json:"rejected"`
	Total        int64 `json:"total"`
}

// Backlog returns counts of items in the various backlog states.
func (s *DutyService) Backlog(ctx context.Context) (BacklogSummary, error) {
	exec := s.store.DBExecutor()
	pending, err := s.store.Items().CountByStatus(ctx, exec, "", domain.ItemPendingDispatch)
	if err != nil {
		return BacklogSummary{}, err
	}
	queued, err := s.store.Items().CountByStatus(ctx, exec, "", domain.ItemQueued)
	if err != nil {
		return BacklogSummary{}, err
	}
	failed, err := s.store.Items().CountByStatus(ctx, exec, "", domain.ItemRepairFailed)
	if err != nil {
		return BacklogSummary{}, err
	}
	rejected, err := s.store.Items().CountByStatus(ctx, exec, "", domain.ItemRejected)
	if err != nil {
		return BacklogSummary{}, err
	}
	return BacklogSummary{
		Pending: pending, Queued: queued, RepairFailed: failed, Rejected: rejected,
		Total: pending + queued + failed + rejected,
	}, nil
}

// Overdue returns items whose SLA deadline has passed and that are not closed.
func (s *DutyService) Overdue(ctx context.Context) ([]domain.RepairItem, error) {
	before := s.clock.Now().UTC().Format("2006-01-02T15:04:05.000000000Z07:00")
	return s.store.Items().ListOverdue(ctx, s.store.DBExecutor(), before)
}

// Ledger returns a paginated reconciliation ledger joining items, batches,
// faults and teams.
func (s *DutyService) Ledger(ctx context.Context, page, pageSize int) (domain.Page[domain.LedgerEntry], error) {
	q := domain.NormalizePageQuery(page, pageSize)
	entries, total, err := s.store.Items().ListLedger(ctx, s.store.DBExecutor(), q)
	if err != nil {
		return domain.Page[domain.LedgerEntry]{}, err
	}
	return domain.Page[domain.LedgerEntry]{
		Items: entries, Page: q.Page, PageSize: q.PageSize, Total: total,
		HasMore: int64(q.Offset()+len(entries)) < total,
	}, nil
}

// TraceQuery filters audit logs by responsible person and a time window.
type TraceQuery struct {
	ActorID    string
	EntityType string
	From       time.Time
	To         time.Time
	Page       int
	PageSize   int
}

// Trace returns audit logs matching the trace query, supporting time and
// responsible-person attribution backtracking.
func (s *DutyService) Trace(ctx context.Context, q TraceQuery) (domain.Page[domain.AuditLog], error) {
	pq := domain.NormalizePageQuery(q.Page, q.PageSize)
	from, to := "", ""
	if !q.From.IsZero() {
		from = q.From.UTC().Format("2006-01-02T15:04:05.000000000Z07:00")
	}
	if !q.To.IsZero() {
		to = q.To.UTC().Format("2006-01-02T15:04:05.000000000Z07:00")
	}
	logs, total, err := s.store.Audits().List(ctx, s.store.DBExecutor(), pq, q.ActorID, q.EntityType, from, to)
	if err != nil {
		return domain.Page[domain.AuditLog]{}, err
	}
	return domain.Page[domain.AuditLog]{
		Items: logs, Page: pq.Page, PageSize: pq.PageSize, Total: total,
		HasMore: int64(pq.Offset()+len(logs)) < total,
	}, nil
}
