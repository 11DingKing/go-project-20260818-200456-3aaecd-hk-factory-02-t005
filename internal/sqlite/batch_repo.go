package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/store"
)

type batchRepo struct{}

func (r *batchRepo) Create(ctx context.Context, exec store.Executor, b *domain.RepairBatch, items []domain.RepairItem) error {
	exec = resolveExec(exec, nil)
	if b.Version == 0 {
		b.Version = 1
	}
	deadline := ""
	if b.DeadlineAt != nil {
		deadline = formatTime(*b.DeadlineAt)
	}
	_, err := exec.ExecContext(ctx, `INSERT INTO repair_batches
		(id, plan_name, status, supervisor_id, team_id, priority, sla_hours, deadline_at,
		 paused, version, created_at, updated_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`,
		b.ID, b.PlanName, b.Status, b.SupervisorID, nullableStr(b.TeamID), b.Priority, b.SLAHours,
		deadline, boolToInt(b.Paused), b.Version, formatTime(b.CreatedAt), formatTime(b.UpdatedAt))
	if err != nil {
		return fmt.Errorf("insert batch: %w", err)
	}
	for i := range items {
		it := &items[i]
		if it.Version == 0 {
			it.Version = 1
		}
		_, err := exec.ExecContext(ctx, `INSERT INTO repair_items
			(id, batch_id, fault_id, team_id, status, repair_order, attempt_count, last_error,
			 queued_position, dispatched_at, repaired_at, accepted_at, closed_at, overdue,
			 version, created_at, updated_at)
			VALUES (?,?,?,?,?,?,?,?,?,NULL,NULL,NULL,NULL,0,?,?,?)`,
			it.ID, it.BatchID, it.FaultID, nullableStr(it.TeamID), it.Status, it.RepairOrder,
			it.AttemptCount, it.LastError, it.QueuedPosition, it.Version,
			formatTime(it.CreatedAt), formatTime(it.UpdatedAt))
		if err != nil {
			return fmt.Errorf("insert item: %w", err)
		}
	}
	return nil
}

func (r *batchRepo) Get(ctx context.Context, exec store.Executor, id string) (*domain.RepairBatch, error) {
	exec = resolveExec(exec, nil)
	row := exec.QueryRowContext(ctx, `SELECT id, plan_name, status, supervisor_id, team_id, priority,
		sla_hours, deadline_at, paused, version, created_at, updated_at FROM repair_batches WHERE id = ?`, id)
	b := &domain.RepairBatch{}
	var teamID, deadline sql.NullString
	var paused int
	var created, updated sql.NullString
	err := row.Scan(&b.ID, &b.PlanName, &b.Status, &b.SupervisorID, &teamID, &b.Priority,
		&b.SLAHours, &deadline, &paused, &b.Version, &created, &updated)
	if err != nil {
		return nil, noRows(err, "batch")
	}
	if teamID.Valid {
		b.TeamID = teamID.String
	}
	if deadline.Valid && deadline.String != "" {
		t, _ := time.Parse(timeLayout, deadline.String)
		b.DeadlineAt = &t
	}
	b.Paused = paused == 1
	b.CreatedAt, _ = parseTime(created)
	b.UpdatedAt, _ = parseTime(updated)
	return b, nil
}

func (r *batchRepo) Update(ctx context.Context, exec store.Executor, b *domain.RepairBatch) error {
	exec = resolveExec(exec, nil)
	found, err := exists(ctx, exec, `SELECT 1 FROM repair_batches WHERE id = ?`, b.ID)
	if err != nil {
		return fmt.Errorf("check batch: %w", err)
	}
	deadline := ""
	if b.DeadlineAt != nil {
		deadline = formatTime(*b.DeadlineAt)
	}
	res, err := exec.ExecContext(ctx, `UPDATE repair_batches SET
		plan_name=?, status=?, team_id=?, priority=?, sla_hours=?, deadline_at=?,
		paused=?, updated_at=?, version=version+1 WHERE id=? AND version=?`,
		b.PlanName, b.Status, nullableStr(b.TeamID), b.Priority, b.SLAHours, deadline,
		boolToInt(b.Paused), formatTime(b.UpdatedAt), b.ID, b.Version)
	if err != nil {
		return fmt.Errorf("update batch: %w", err)
	}
	if err := affectFromUpdate(res, found, "batch"); err != nil {
		return err
	}
	b.Version++
	return nil
}

func (r *batchRepo) List(ctx context.Context, exec store.Executor, q domain.PageQuery, status domain.BatchStatus) ([]domain.RepairBatch, int64, error) {
	exec = resolveExec(exec, nil)
	var where []string
	var args []any
	if status != "" {
		where = append(where, "status = ?")
		args = append(args, status)
	}
	whereSQL := ""
	if len(where) > 0 {
		whereSQL = " WHERE " + strings.Join(where, " AND ")
	}
	var total int64
	err := exec.QueryRowContext(ctx, "SELECT COUNT(*) FROM repair_batches"+whereSQL, args...).Scan(&total)
	if err != nil {
		return nil, 0, fmt.Errorf("count batches: %w", err)
	}
	args = append(args, q.PageSize, q.Offset())
	rows, err := exec.QueryContext(ctx, `SELECT id, plan_name, status, supervisor_id, team_id, priority,
		sla_hours, deadline_at, paused, version, created_at, updated_at FROM repair_batches`+
		whereSQL+` ORDER BY priority DESC, created_at ASC LIMIT ? OFFSET ?`, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list batches: %w", err)
	}
	defer rows.Close()
	var out []domain.RepairBatch
	for rows.Next() {
		b := domain.RepairBatch{}
		var teamID, deadline sql.NullString
		var paused int
		var created, updated sql.NullString
		if err := rows.Scan(&b.ID, &b.PlanName, &b.Status, &b.SupervisorID, &teamID, &b.Priority,
			&b.SLAHours, &deadline, &paused, &b.Version, &created, &updated); err != nil {
			return nil, 0, fmt.Errorf("scan batch: %w", err)
		}
		if teamID.Valid {
			b.TeamID = teamID.String
		}
		if deadline.Valid && deadline.String != "" {
			t, _ := time.Parse(timeLayout, deadline.String)
			b.DeadlineAt = &t
		}
		b.Paused = paused == 1
		b.CreatedAt, _ = parseTime(created)
		b.UpdatedAt, _ = parseTime(updated)
		out = append(out, b)
	}
	return out, total, rows.Err()
}

// nullableStr returns NULL-friendly value: empty string stored as SQL NULL.
func nullableStr(s string) any {
	if s == "" {
		return nil
	}
	return s
}
