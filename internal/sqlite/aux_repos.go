package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/store"
)

type dispatchRepo struct{}

func (r *dispatchRepo) Create(ctx context.Context, exec store.Executor, d *domain.Dispatch) error {
	exec = resolveExec(exec, nil)
	if d.Version == 0 {
		d.Version = 1
	}
	_, err := exec.ExecContext(ctx, `INSERT INTO dispatches
		(id, item_id, team_id, batch_id, status, dispatched_at, revoked_at, version, created_at)
		VALUES (?,?,?,?,?,?,NULL,?,?)`,
		d.ID, d.ItemID, d.TeamID, d.BatchID, d.Status, formatTime(d.DispatchedAt),
		d.Version, formatTime(d.CreatedAt))
	if err != nil {
		return fmt.Errorf("insert dispatch: %w", err)
	}
	return nil
}

func (r *dispatchRepo) GetActiveByItem(ctx context.Context, exec store.Executor, itemID string) (*domain.Dispatch, error) {
	exec = resolveExec(exec, nil)
	row := exec.QueryRowContext(ctx, `SELECT id, item_id, team_id, batch_id, status, dispatched_at,
		revoked_at, version, created_at FROM dispatches WHERE item_id = ? AND status = ?`,
		itemID, domain.DispatchActive)
	d := &domain.Dispatch{}
	var revoked sql.NullString
	var dispatched, created sql.NullString
	err := row.Scan(&d.ID, &d.ItemID, &d.TeamID, &d.BatchID, &d.Status, &dispatched,
		&revoked, &d.Version, &created)
	if err != nil {
		return nil, noRows(err, "dispatch")
	}
	d.DispatchedAt, _ = parseTime(dispatched)
	d.RevokedAt, _ = parseTimePtr(revoked)
	d.CreatedAt, _ = parseTime(created)
	return d, nil
}

func (r *dispatchRepo) RevokeActive(ctx context.Context, exec store.Executor, itemID string, revokedAt string) error {
	exec = resolveExec(exec, nil)
	_, err := exec.ExecContext(ctx, `UPDATE dispatches SET status=?, revoked_at=?, version=version+1
		WHERE item_id=? AND status=?`, domain.DispatchRevoked, revokedAt, itemID, domain.DispatchActive)
	if err != nil {
		return fmt.Errorf("revoke dispatch: %w", err)
	}
	return nil
}

type auditRepo struct{}

func (r *auditRepo) Record(ctx context.Context, exec store.Executor, a *domain.AuditLog) error {
	exec = resolveExec(exec, nil)
	_, err := exec.ExecContext(ctx, `INSERT INTO audit_logs
		(id, actor_id, action, entity_type, entity_id, detail, created_at)
		VALUES (?,?,?,?,?,?,?)`,
		a.ID, a.ActorID, a.Action, a.EntityType, a.EntityID, a.Detail, formatTime(a.CreatedAt))
	if err != nil {
		return fmt.Errorf("insert audit: %w", err)
	}
	return nil
}

// List returns audit logs filtered by actor, entity type and a time window,
// with validated offset pagination.
func (r *auditRepo) List(ctx context.Context, exec store.Executor, q domain.PageQuery, actorID, entityType string, from, to string) ([]domain.AuditLog, int64, error) {
	exec = resolveExec(exec, nil)
	var where []string
	var args []any
	if actorID != "" {
		where = append(where, "actor_id = ?")
		args = append(args, actorID)
	}
	if entityType != "" {
		where = append(where, "entity_type = ?")
		args = append(args, entityType)
	}
	if from != "" {
		where = append(where, "created_at >= ?")
		args = append(args, from)
	}
	if to != "" {
		where = append(where, "created_at <= ?")
		args = append(args, to)
	}
	whereSQL := ""
	if len(where) > 0 {
		whereSQL = " WHERE " + strings.Join(where, " AND ")
	}
	var total int64
	err := exec.QueryRowContext(ctx, "SELECT COUNT(*) FROM audit_logs"+whereSQL, args...).Scan(&total)
	if err != nil {
		return nil, 0, fmt.Errorf("count audits: %w", err)
	}
	args = append(args, q.PageSize, q.Offset())
	rows, err := exec.QueryContext(ctx, `SELECT id, actor_id, action, entity_type, entity_id, detail, created_at
		FROM audit_logs`+whereSQL+` ORDER BY created_at DESC LIMIT ? OFFSET ?`, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list audits: %w", err)
	}
	defer rows.Close()
	var out []domain.AuditLog
	for rows.Next() {
		a := domain.AuditLog{}
		var created sql.NullString
		if err := rows.Scan(&a.ID, &a.ActorID, &a.Action, &a.EntityType, &a.EntityID, &a.Detail, &created); err != nil {
			return nil, 0, fmt.Errorf("scan audit: %w", err)
		}
		a.CreatedAt, _ = parseTime(created)
		out = append(out, a)
	}
	return out, total, rows.Err()
}

type eventRepo struct{}

// Append writes a stream event inside the caller's transaction and returns the
// assigned monotonic sequence (the SSE position).
func (r *eventRepo) Append(ctx context.Context, exec store.Executor, e *domain.StreamEvent) (int64, error) {
	exec = resolveExec(exec, nil)
	res, err := exec.ExecContext(ctx, `INSERT INTO stream_events
		(event_type, entity_type, entity_id, payload, created_at)
		VALUES (?,?,?,?,?)`,
		e.EventType, e.EntityType, e.EntityID, e.Payload, formatTime(e.CreatedAt))
	if err != nil {
		return 0, fmt.Errorf("insert event: %w", err)
	}
	seq, err := res.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("event last insert id: %w", err)
	}
	e.Seq = seq
	return seq, nil
}

// ListFrom returns up to limit events with seq > fromSeq, in ascending order.
// This is the basis for both catch-up replay and live tailing.
func (r *eventRepo) ListFrom(ctx context.Context, exec store.Executor, fromSeq int64, limit int) ([]domain.StreamEvent, error) {
	exec = resolveExec(exec, nil)
	rows, err := exec.QueryContext(ctx, `SELECT seq, event_type, entity_type, entity_id, payload, created_at
		FROM stream_events WHERE seq > ? ORDER BY seq ASC LIMIT ?`, fromSeq, limit)
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	defer rows.Close()
	var out []domain.StreamEvent
	for rows.Next() {
		e := domain.StreamEvent{}
		var created sql.NullString
		if err := rows.Scan(&e.Seq, &e.EventType, &e.EntityType, &e.EntityID, &e.Payload, &created); err != nil {
			return nil, fmt.Errorf("scan event: %w", err)
		}
		e.CreatedAt, _ = parseTime(created)
		out = append(out, e)
	}
	return out, rows.Err()
}

func (r *eventRepo) LatestSeq(ctx context.Context, exec store.Executor) (int64, error) {
	exec = resolveExec(exec, nil)
	var seq sql.NullInt64
	err := exec.QueryRowContext(ctx, "SELECT MAX(seq) FROM stream_events").Scan(&seq)
	if err != nil {
		return 0, fmt.Errorf("latest seq: %w", err)
	}
	if !seq.Valid {
		return 0, nil
	}
	return seq.Int64, nil
}

// PurgeOlder removes events with seq < keep, enforcing the replay window.
func (r *eventRepo) PurgeOlder(ctx context.Context, exec store.Executor, keep int64) (int64, error) {
	exec = resolveExec(exec, nil)
	res, err := exec.ExecContext(ctx, "DELETE FROM stream_events WHERE seq < ?", keep)
	if err != nil {
		return 0, fmt.Errorf("purge events: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("purge affected: %w", err)
	}
	return n, nil
}

type failureRepo struct{}

func (r *failureRepo) Record(ctx context.Context, exec store.Executor, f *domain.PermanentFailure) error {
	exec = resolveExec(exec, nil)
	nextRetry := ""
	if f.NextRetryAt != nil {
		nextRetry = formatTime(*f.NextRetryAt)
	}
	_, err := exec.ExecContext(ctx, `INSERT INTO permanent_failures
		(id, task_type, entity_id, attempt_count, last_error, status, next_retry_at, created_at, updated_at)
		VALUES (?,?,?,?,?,?,?,?,?)`,
		f.ID, f.TaskType, f.EntityID, f.AttemptCount, f.LastError, f.Status, nullableStr(nextRetry),
		formatTime(f.CreatedAt), formatTime(f.UpdatedAt))
	if err != nil {
		return fmt.Errorf("insert failure: %w", err)
	}
	return nil
}

func (r *failureRepo) List(ctx context.Context, exec store.Executor, q domain.PageQuery) ([]domain.PermanentFailure, int64, error) {
	exec = resolveExec(exec, nil)
	var total int64
	err := exec.QueryRowContext(ctx, "SELECT COUNT(*) FROM permanent_failures").Scan(&total)
	if err != nil {
		return nil, 0, fmt.Errorf("count failures: %w", err)
	}
	rows, err := exec.QueryContext(ctx, `SELECT id, task_type, entity_id, attempt_count, last_error,
		status, next_retry_at, created_at, updated_at FROM permanent_failures
		ORDER BY created_at DESC LIMIT ? OFFSET ?`, q.PageSize, q.Offset())
	if err != nil {
		return nil, 0, fmt.Errorf("list failures: %w", err)
	}
	defer rows.Close()
	var out []domain.PermanentFailure
	for rows.Next() {
		f := domain.PermanentFailure{}
		var nextRetry sql.NullString
		var created, updated sql.NullString
		if err := rows.Scan(&f.ID, &f.TaskType, &f.EntityID, &f.AttemptCount, &f.LastError,
			&f.Status, &nextRetry, &created, &updated); err != nil {
			return nil, 0, fmt.Errorf("scan failure: %w", err)
		}
		f.NextRetryAt, _ = parseTimePtr(nextRetry)
		f.CreatedAt, _ = parseTime(created)
		f.UpdatedAt, _ = parseTime(updated)
		out = append(out, f)
	}
	return out, total, rows.Err()
}

func (r *failureRepo) MarkRetried(ctx context.Context, exec store.Executor, id string) error {
	exec = resolveExec(exec, nil)
	res, err := exec.ExecContext(ctx, `UPDATE permanent_failures SET status=?, updated_at=? WHERE id=? AND status=?`,
		domain.FailureRetried, formatTime(domain.SystemClock{}.Now()), id, domain.FailureDead)
	if err != nil {
		return fmt.Errorf("mark retried: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("failure %s: %w", id, domain.ErrNotFound)
	}
	return nil
}

func (r *failureRepo) Get(ctx context.Context, exec store.Executor, id string) (*domain.PermanentFailure, error) {
	exec = resolveExec(exec, nil)
	row := exec.QueryRowContext(ctx, `SELECT id, task_type, entity_id, attempt_count, last_error,
		status, next_retry_at, created_at, updated_at FROM permanent_failures WHERE id = ?`, id)
	f := &domain.PermanentFailure{}
	var nextRetry sql.NullString
	var created, updated sql.NullString
	err := row.Scan(&f.ID, &f.TaskType, &f.EntityID, &f.AttemptCount, &f.LastError,
		&f.Status, &nextRetry, &created, &updated)
	if err != nil {
		return nil, noRows(err, "failure")
	}
	f.NextRetryAt, _ = parseTimePtr(nextRetry)
	f.CreatedAt, _ = parseTime(created)
	f.UpdatedAt, _ = parseTime(updated)
	return f, nil
}
