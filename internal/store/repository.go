package store

import (
	"context"
	"database/sql"

	"github.com/jmspost/eqms/internal/domain"
)

// Executor is satisfied by both *sql.DB and *sql.Tx, letting repository
// methods run either standalone or inside an explicit transaction.
type Executor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Tx wraps a transaction with commit/rollback control.
type Tx interface {
	Executor
	Commit() error
	Rollback() error
}

// FaultRepository persists fault registrations.
type FaultRepository interface {
	Create(ctx context.Context, exec Executor, f *domain.Fault) error
	Get(ctx context.Context, exec Executor, id string) (*domain.Fault, error)
	Update(ctx context.Context, exec Executor, f *domain.Fault) error
	UpdateStatus(ctx context.Context, exec Executor, id string, status domain.FaultStatus, version int) error
	List(ctx context.Context, exec Executor, q domain.PageQuery, status domain.FaultStatus) ([]domain.Fault, int64, error)
}

// TeamRepository persists repair teams and their daily capacity.
type TeamRepository interface {
	Create(ctx context.Context, exec Executor, t *domain.RepairTeam) error
	Get(ctx context.Context, exec Executor, id string) (*domain.RepairTeam, error)
	List(ctx context.Context, exec Executor) ([]domain.RepairTeam, error)
	Update(ctx context.Context, exec Executor, t *domain.RepairTeam) error
	ResetCapacityIfNewDay(ctx context.Context, exec Executor, teamID, today string) error
}

// BatchRepository persists repair batches.
type BatchRepository interface {
	Create(ctx context.Context, exec Executor, b *domain.RepairBatch, items []domain.RepairItem) error
	Get(ctx context.Context, exec Executor, id string) (*domain.RepairBatch, error)
	Update(ctx context.Context, exec Executor, b *domain.RepairBatch) error
	List(ctx context.Context, exec Executor, q domain.PageQuery, status domain.BatchStatus) ([]domain.RepairBatch, int64, error)
}

// ItemRepository persists repair items within batches.
type ItemRepository interface {
	Get(ctx context.Context, exec Executor, id string) (*domain.RepairItem, error)
	ListByBatch(ctx context.Context, exec Executor, batchID string) ([]domain.RepairItem, error)
	Update(ctx context.Context, exec Executor, i *domain.RepairItem) error
	ListDueForRepair(ctx context.Context, exec Executor, batchID string) ([]domain.RepairItem, error)
	ListQueuedByTeam(ctx context.Context, exec Executor, teamID string) ([]domain.RepairItem, error)
	ListOverdue(ctx context.Context, exec Executor, before string) ([]domain.RepairItem, error)
	CountByStatus(ctx context.Context, exec Executor, batchID string, status domain.ItemStatus) (int64, error)
	ListAll(ctx context.Context, exec Executor, q domain.PageQuery, statuses []domain.ItemStatus) ([]domain.RepairItem, int64, error)
	ListLedger(ctx context.Context, exec Executor, q domain.PageQuery) ([]domain.LedgerEntry, int64, error)
}

// DispatchRepository persists dispatch records.
type DispatchRepository interface {
	Create(ctx context.Context, exec Executor, d *domain.Dispatch) error
	GetActiveByItem(ctx context.Context, exec Executor, itemID string) (*domain.Dispatch, error)
	RevokeActive(ctx context.Context, exec Executor, itemID string, revokedAt string) error
}

// AuditRepository persists audit logs.
type AuditRepository interface {
	Record(ctx context.Context, exec Executor, a *domain.AuditLog) error
	List(ctx context.Context, exec Executor, q domain.PageQuery, actorID string, entityType string, from, to string) ([]domain.AuditLog, int64, error)
}

// EventRepository persists the append-only stream used by SSE.
type EventRepository interface {
	Append(ctx context.Context, exec Executor, e *domain.StreamEvent) (int64, error)
	ListFrom(ctx context.Context, exec Executor, fromSeq int64, limit int) ([]domain.StreamEvent, error)
	LatestSeq(ctx context.Context, exec Executor) (int64, error)
	PurgeOlder(ctx context.Context, exec Executor, keep int64) (int64, error)
}

// FailureRepository persists dead-lettered background tasks.
type FailureRepository interface {
	Record(ctx context.Context, exec Executor, f *domain.PermanentFailure) error
	List(ctx context.Context, exec Executor, q domain.PageQuery) ([]domain.PermanentFailure, int64, error)
	MarkRetried(ctx context.Context, exec Executor, id string) error
	Get(ctx context.Context, exec Executor, id string) (*domain.PermanentFailure, error)
}

// Store bundles every repository and transaction control.
type Store interface {
	Faults() FaultRepository
	Teams() TeamRepository
	Batches() BatchRepository
	Items() ItemRepository
	Dispatches() DispatchRepository
	Audits() AuditRepository
	Events() EventRepository
	Failures() FailureRepository
	RunInTx(ctx context.Context, fn func(tx Tx) error) error
	DBExecutor() Executor
	Close() error
	Ping(ctx context.Context) error
}
