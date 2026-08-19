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

type itemRepo struct{}

func (r *itemRepo) scanItem(sc interface {
	Scan(dest ...any) error
}) (domain.RepairItem, error) {
	it := domain.RepairItem{}
	var teamID sql.NullString
	var dispatched, repaired, accepted, closed sql.NullString
	var overdue int
	var created, updated sql.NullString
	err := sc.Scan(&it.ID, &it.BatchID, &it.FaultID, &teamID, &it.Status, &it.RepairOrder,
		&it.AttemptCount, &it.LastError, &it.QueuedPosition, &dispatched, &repaired, &accepted,
		&closed, &overdue, &it.Version, &created, &updated)
	if err != nil {
		return it, err
	}
	if teamID.Valid {
		it.TeamID = teamID.String
	}
	it.DispatchedAt, _ = parseTimePtr(dispatched)
	it.RepairedAt, _ = parseTimePtr(repaired)
	it.AcceptedAt, _ = parseTimePtr(accepted)
	it.ClosedAt, _ = parseTimePtr(closed)
	it.Overdue = overdue == 1
	it.CreatedAt, _ = parseTime(created)
	it.UpdatedAt, _ = parseTime(updated)
	return it, nil
}

const itemColumns = `id, batch_id, fault_id, team_id, status, repair_order, attempt_count, last_error,
	queued_position, dispatched_at, repaired_at, accepted_at, closed_at, overdue, version, created_at, updated_at`

func (r *itemRepo) Get(ctx context.Context, exec store.Executor, id string) (*domain.RepairItem, error) {
	exec = resolveExec(exec, nil)
	row := exec.QueryRowContext(ctx, "SELECT "+itemColumns+" FROM repair_items WHERE id = ?", id)
	it, err := r.scanItem(row)
	if err != nil {
		return nil, noRows(err, "item")
	}
	return &it, nil
}

func (r *itemRepo) ListByBatch(ctx context.Context, exec store.Executor, batchID string) ([]domain.RepairItem, error) {
	exec = resolveExec(exec, nil)
	rows, err := exec.QueryContext(ctx, "SELECT "+itemColumns+
		" FROM repair_items WHERE batch_id = ? ORDER BY repair_order ASC, created_at ASC", batchID)
	if err != nil {
		return nil, fmt.Errorf("list items: %w", err)
	}
	defer rows.Close()
	var out []domain.RepairItem
	for rows.Next() {
		it, err := r.scanItem(rows)
		if err != nil {
			return nil, fmt.Errorf("scan item: %w", err)
		}
		out = append(out, it)
	}
	return out, rows.Err()
}

func (r *itemRepo) Update(ctx context.Context, exec store.Executor, i *domain.RepairItem) error {
	exec = resolveExec(exec, nil)
	found, err := exists(ctx, exec, `SELECT 1 FROM repair_items WHERE id = ?`, i.ID)
	if err != nil {
		return fmt.Errorf("check item: %w", err)
	}
	dispatched := nullableTime(i.DispatchedAt)
	repaired := nullableTime(i.RepairedAt)
	accepted := nullableTime(i.AcceptedAt)
	closed := nullableTime(i.ClosedAt)
	res, err := exec.ExecContext(ctx, `UPDATE repair_items SET
		team_id=?, status=?, repair_order=?, attempt_count=?, last_error=?, queued_position=?,
		dispatched_at=?, repaired_at=?, accepted_at=?, closed_at=?, overdue=?, updated_at=?, version=version+1
		WHERE id=? AND version=?`,
		nullableStr(i.TeamID), i.Status, i.RepairOrder, i.AttemptCount, i.LastError, i.QueuedPosition,
		dispatched, repaired, accepted, closed, boolToInt(i.Overdue),
		formatTime(i.UpdatedAt), i.ID, i.Version)
	if err != nil {
		return fmt.Errorf("update item: %w", err)
	}
	if err := affectFromUpdate(res, found, "item"); err != nil {
		return err
	}
	i.Version++
	return nil
}

// ListDueForRepair returns items in a batch that still need a repair pass,
// ordered by repair_order so resume skips already-settled items.
func (r *itemRepo) ListDueForRepair(ctx context.Context, exec store.Executor, batchID string) ([]domain.RepairItem, error) {
	exec = resolveExec(exec, nil)
	rows, err := exec.QueryContext(ctx, "SELECT "+itemColumns+
		` FROM repair_items WHERE batch_id = ? AND status IN (?,?) ORDER BY repair_order ASC`,
		batchID, domain.ItemDispatched, domain.ItemRepairFailed)
	if err != nil {
		return nil, fmt.Errorf("list due items: %w", err)
	}
	defer rows.Close()
	var out []domain.RepairItem
	for rows.Next() {
		it, err := r.scanItem(rows)
		if err != nil {
			return nil, fmt.Errorf("scan due item: %w", err)
		}
		out = append(out, it)
	}
	return out, rows.Err()
}

// ListQueuedByTeam returns items queued for a team ordered by backlog position
// (which is driven by operational impact / severity).
func (r *itemRepo) ListQueuedByTeam(ctx context.Context, exec store.Executor, teamID string) ([]domain.RepairItem, error) {
	exec = resolveExec(exec, nil)
	rows, err := exec.QueryContext(ctx, "SELECT i."+strings.ReplaceAll(itemColumns, ", ", ", i.")+
		` FROM repair_items i JOIN faults f ON i.fault_id = f.id
		WHERE i.team_id = ? AND i.status = ?
		ORDER BY CASE f.severity WHEN 'critical' THEN 3 WHEN 'major' THEN 2 WHEN 'minor' THEN 1 ELSE 0 END DESC,
		i.queued_position ASC, i.created_at ASC`,
		teamID, domain.ItemQueued)
	if err != nil {
		return nil, fmt.Errorf("list queued: %w", err)
	}
	defer rows.Close()
	var out []domain.RepairItem
	for rows.Next() {
		it, err := r.scanItem(rows)
		if err != nil {
			return nil, fmt.Errorf("scan queued: %w", err)
		}
		out = append(out, it)
	}
	return out, rows.Err()
}

// ListOverdue returns items still open past the deadline timestamp.
func (r *itemRepo) ListOverdue(ctx context.Context, exec store.Executor, before string) ([]domain.RepairItem, error) {
	exec = resolveExec(exec, nil)
	rows, err := exec.QueryContext(ctx, "SELECT i."+strings.ReplaceAll(itemColumns, ", ", ", i.")+
		" FROM repair_items i JOIN repair_batches b ON i.batch_id = b.id"+
		" WHERE i.status NOT IN (?,?) AND b.deadline_at <> '' AND b.deadline_at < ?"+
		" ORDER BY b.deadline_at ASC",
		domain.ItemClosed, domain.ItemRejected, before)
	if err != nil {
		return nil, fmt.Errorf("list overdue: %w", err)
	}
	defer rows.Close()
	var out []domain.RepairItem
	for rows.Next() {
		it, err := r.scanItem(rows)
		if err != nil {
			return nil, fmt.Errorf("scan overdue: %w", err)
		}
		out = append(out, it)
	}
	return out, rows.Err()
}

func (r *itemRepo) CountByStatus(ctx context.Context, exec store.Executor, batchID string, status domain.ItemStatus) (int64, error) {
	exec = resolveExec(exec, nil)
	var n int64
	err := exec.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM repair_items WHERE batch_id = ? AND status = ?", batchID, status).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count items: %w", err)
	}
	return n, nil
}

func nullableTime(t *time.Time) any {
	if t == nil {
		return nil
	}
	return formatTime(*t)
}

// ListAll returns items optionally filtered by a set of statuses, with
// validated offset pagination. An empty status slice returns every item.
func (r *itemRepo) ListAll(ctx context.Context, exec store.Executor, q domain.PageQuery, statuses []domain.ItemStatus) ([]domain.RepairItem, int64, error) {
	exec = resolveExec(exec, nil)
	whereSQL := ""
	args := []any{}
	if len(statuses) > 0 {
		whereSQL = " WHERE status IN (" + formatInList(len(statuses)) + ")"
		for _, s := range statuses {
			args = append(args, s)
		}
	}
	var total int64
	err := exec.QueryRowContext(ctx, "SELECT COUNT(*) FROM repair_items"+whereSQL, args...).Scan(&total)
	if err != nil {
		return nil, 0, fmt.Errorf("count all items: %w", err)
	}
	args = append(args, q.PageSize, q.Offset())
	rows, err := exec.QueryContext(ctx, "SELECT "+itemColumns+" FROM repair_items"+whereSQL+
		" ORDER BY created_at DESC LIMIT ? OFFSET ?", args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list all items: %w", err)
	}
	defer rows.Close()
	var out []domain.RepairItem
	for rows.Next() {
		it, err := r.scanItem(rows)
		if err != nil {
			return nil, 0, fmt.Errorf("scan all item: %w", err)
		}
		out = append(out, it)
	}
	return out, total, rows.Err()
}

// ListLedger joins items with their batch, fault and team for the duty-room
// reconciliation ledger, with validated offset pagination.
func (r *itemRepo) ListLedger(ctx context.Context, exec store.Executor, q domain.PageQuery) ([]domain.LedgerEntry, int64, error) {
	exec = resolveExec(exec, nil)
	var total int64
	err := exec.QueryRowContext(ctx, "SELECT COUNT(*) FROM repair_items").Scan(&total)
	if err != nil {
		return nil, 0, fmt.Errorf("count ledger: %w", err)
	}
	rows, err := exec.QueryContext(ctx, `SELECT i.id, i.batch_id, b.plan_name, b.status,
		f.device_id, f.device_name, f.severity, i.status, i.team_id, t.name,
		i.repair_order, i.attempt_count, i.overdue, b.deadline_at, i.created_at, i.updated_at
		FROM repair_items i
		JOIN repair_batches b ON i.batch_id = b.id
		JOIN faults f ON i.fault_id = f.id
		LEFT JOIN repair_teams t ON i.team_id = t.id
		ORDER BY i.created_at DESC LIMIT ? OFFSET ?`, q.PageSize, q.Offset())
	if err != nil {
		return nil, 0, fmt.Errorf("list ledger: %w", err)
	}
	defer rows.Close()
	var out []domain.LedgerEntry
	for rows.Next() {
		e := domain.LedgerEntry{}
		var teamID, teamName sql.NullString
		var deadline sql.NullString
		var created, updated sql.NullString
		var overdue int
		if err := rows.Scan(&e.ItemID, &e.BatchID, &e.PlanName, &e.BatchStatus,
			&e.DeviceID, &e.DeviceName, &e.Severity, &e.ItemStatus, &teamID, &teamName,
			&e.RepairOrder, &e.AttemptCount, &overdue, &deadline, &created, &updated); err != nil {
			return nil, 0, fmt.Errorf("scan ledger: %w", err)
		}
		if teamID.Valid {
			e.TeamID = teamID.String
		}
		if teamName.Valid {
			e.TeamName = teamName.String
		}
		if deadline.Valid && deadline.String != "" {
			t, _ := time.Parse(timeLayout, deadline.String)
			e.DeadlineAt = &t
		}
		e.Overdue = overdue == 1
		e.CreatedAt, _ = parseTime(created)
		e.UpdatedAt, _ = parseTime(updated)
		out = append(out, e)
	}
	return out, total, rows.Err()
}
