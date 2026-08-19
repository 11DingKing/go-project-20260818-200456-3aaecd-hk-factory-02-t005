package sqlite

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/store"
)

type teamRepo struct{}

func (r *teamRepo) Create(ctx context.Context, exec store.Executor, t *domain.RepairTeam) error {
	exec = resolveExec(exec, nil)
	if t.Version == 0 {
		t.Version = 1
	}
	_, err := exec.ExecContext(ctx, `INSERT INTO repair_teams
		(id, name, daily_capacity, used_today, capacity_date, max_queue, active, version, created_at, updated_at)
		VALUES (?,?,?,?,?,?,?,?,?,?)`,
		t.ID, t.Name, t.DailyCapacity, t.UsedToday, t.CapacityDate, t.MaxQueue, boolToInt(t.Active),
		t.Version, formatTime(t.CreatedAt), formatTime(t.UpdatedAt))
	if err != nil {
		return fmt.Errorf("insert team: %w", err)
	}
	return nil
}

func (r *teamRepo) Get(ctx context.Context, exec store.Executor, id string) (*domain.RepairTeam, error) {
	exec = resolveExec(exec, nil)
	row := exec.QueryRowContext(ctx, `SELECT id, name, daily_capacity, used_today, capacity_date,
		max_queue, active, version, created_at, updated_at FROM repair_teams WHERE id = ?`, id)
	t := &domain.RepairTeam{}
	var active int
	var created, updated sql.NullString
	err := row.Scan(&t.ID, &t.Name, &t.DailyCapacity, &t.UsedToday, &t.CapacityDate,
		&t.MaxQueue, &active, &t.Version, &created, &updated)
	if err != nil {
		return nil, noRows(err, "team")
	}
	t.Active = active == 1
	t.CreatedAt, _ = parseTime(created)
	t.UpdatedAt, _ = parseTime(updated)
	return t, nil
}

func (r *teamRepo) List(ctx context.Context, exec store.Executor) ([]domain.RepairTeam, error) {
	exec = resolveExec(exec, nil)
	rows, err := exec.QueryContext(ctx, `SELECT id, name, daily_capacity, used_today, capacity_date,
		max_queue, active, version, created_at, updated_at FROM repair_teams ORDER BY created_at ASC`)
	if err != nil {
		return nil, fmt.Errorf("list teams: %w", err)
	}
	defer rows.Close()
	var out []domain.RepairTeam
	for rows.Next() {
		t := domain.RepairTeam{}
		var active int
		var created, updated sql.NullString
		if err := rows.Scan(&t.ID, &t.Name, &t.DailyCapacity, &t.UsedToday, &t.CapacityDate,
			&t.MaxQueue, &active, &t.Version, &created, &updated); err != nil {
			return nil, fmt.Errorf("scan team: %w", err)
		}
		t.Active = active == 1
		t.CreatedAt, _ = parseTime(created)
		t.UpdatedAt, _ = parseTime(updated)
		out = append(out, t)
	}
	return out, rows.Err()
}

func (r *teamRepo) Update(ctx context.Context, exec store.Executor, t *domain.RepairTeam) error {
	exec = resolveExec(exec, nil)
	found, err := exists(ctx, exec, `SELECT 1 FROM repair_teams WHERE id = ?`, t.ID)
	if err != nil {
		return fmt.Errorf("check team: %w", err)
	}
	res, err := exec.ExecContext(ctx, `UPDATE repair_teams SET
		name=?, daily_capacity=?, used_today=?, capacity_date=?, max_queue=?, active=?, updated_at=?, version=version+1
		WHERE id=? AND version=?`,
		t.Name, t.DailyCapacity, t.UsedToday, t.CapacityDate, t.MaxQueue, boolToInt(t.Active),
		formatTime(t.UpdatedAt), t.ID, t.Version)
	if err != nil {
		return fmt.Errorf("update team: %w", err)
	}
	if err := affectFromUpdate(res, found, "team"); err != nil {
		return err
	}
	t.Version++
	return nil
}

// ResetCapacityIfNewDay zeroes used_today when the calendar date advanced. It is
// idempotent: re-running on the same day is a no-op.
func (r *teamRepo) ResetCapacityIfNewDay(ctx context.Context, exec store.Executor, teamID, today string) error {
	exec = resolveExec(exec, nil)
	_, err := exec.ExecContext(ctx, `UPDATE repair_teams SET used_today=0, capacity_date=?, updated_at=?, version=version+1
		WHERE id=? AND capacity_date <> ?`, today, formatTime(domain.SystemClock{}.Now()), teamID, today)
	if err != nil {
		return fmt.Errorf("reset capacity: %w", err)
	}
	return nil
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
