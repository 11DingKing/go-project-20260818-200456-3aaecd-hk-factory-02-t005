package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/store"
)

type faultRepo struct{}

func (r *faultRepo) Create(ctx context.Context, exec store.Executor, f *domain.Fault) error {
	exec = resolveExec(exec, nil)
	if f.Version == 0 {
		f.Version = 1
	}
	_, err := exec.ExecContext(ctx, `INSERT INTO faults
		(id, device_id, device_name, device_type, severity, description, location,
		 reporter_id, required_attempts, status, version, created_at, updated_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		f.ID, f.DeviceID, f.DeviceName, f.DeviceType, f.Severity, f.Description, f.Location,
		f.ReporterID, f.RequiredAttempts, f.Status, f.Version, formatTime(f.CreatedAt), formatTime(f.UpdatedAt))
	if err != nil {
		return fmt.Errorf("insert fault: %w", err)
	}
	return nil
}

func (r *faultRepo) Get(ctx context.Context, exec store.Executor, id string) (*domain.Fault, error) {
	exec = resolveExec(exec, nil)
	row := exec.QueryRowContext(ctx, `SELECT id, device_id, device_name, device_type, severity,
		description, location, reporter_id, required_attempts, status, version, created_at, updated_at
		FROM faults WHERE id = ?`, id)
	f := &domain.Fault{}
	var created, updated sql.NullString
	err := row.Scan(&f.ID, &f.DeviceID, &f.DeviceName, &f.DeviceType, &f.Severity,
		&f.Description, &f.Location, &f.ReporterID, &f.RequiredAttempts, &f.Status,
		&f.Version, &created, &updated)
	if err != nil {
		return nil, noRows(err, "fault")
	}
	f.CreatedAt, _ = parseTime(created)
	f.UpdatedAt, _ = parseTime(updated)
	return f, nil
}

func (r *faultRepo) Update(ctx context.Context, exec store.Executor, f *domain.Fault) error {
	exec = resolveExec(exec, nil)
	found, err := exists(ctx, exec, `SELECT 1 FROM faults WHERE id = ?`, f.ID)
	if err != nil {
		return fmt.Errorf("check fault: %w", err)
	}
	res, err := exec.ExecContext(ctx, `UPDATE faults SET
		device_name=?, device_type=?, severity=?, description=?, location=?,
		required_attempts=?, updated_at=?, version=version+1
		WHERE id=? AND version=?`,
		f.DeviceName, f.DeviceType, f.Severity, f.Description, f.Location,
		f.RequiredAttempts, formatTime(f.UpdatedAt), f.ID, f.Version)
	if err != nil {
		return fmt.Errorf("update fault: %w", err)
	}
	if err := affectFromUpdate(res, found, "fault"); err != nil {
		return err
	}
	f.Version++
	return nil
}

func (r *faultRepo) UpdateStatus(ctx context.Context, exec store.Executor, id string, status domain.FaultStatus, version int) error {
	exec = resolveExec(exec, nil)
	found, err := exists(ctx, exec, `SELECT 1 FROM faults WHERE id = ?`, id)
	if err != nil {
		return fmt.Errorf("check fault: %w", err)
	}
	res, err := exec.ExecContext(ctx, `UPDATE faults SET status=?, version=version+1, updated_at=? WHERE id=? AND version=?`,
		status, formatTime(domain.SystemClock{}.Now()), id, version)
	if err != nil {
		return fmt.Errorf("update fault status: %w", err)
	}
	return affectFromUpdate(res, found, "fault")
}

func (r *faultRepo) List(ctx context.Context, exec store.Executor, q domain.PageQuery, status domain.FaultStatus) ([]domain.Fault, int64, error) {
	exec = resolveExec(exec, nil)
	var (
		where []string
		args  []any
	)
	if status != "" {
		where = append(where, "status = ?")
		args = append(args, status)
	}
	whereSQL := ""
	if len(where) > 0 {
		whereSQL = " WHERE " + strings.Join(where, " AND ")
	}
	var total int64
	err := exec.QueryRowContext(ctx, "SELECT COUNT(*) FROM faults"+whereSQL, args...).Scan(&total)
	if err != nil {
		return nil, 0, fmt.Errorf("count faults: %w", err)
	}
	args = append(args, q.PageSize, q.Offset())
	rows, err := exec.QueryContext(ctx, `SELECT id, device_id, device_name, device_type, severity,
		description, location, reporter_id, required_attempts, status, version, created_at, updated_at
		FROM faults`+whereSQL+` ORDER BY created_at DESC LIMIT ? OFFSET ?`, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list faults: %w", err)
	}
	defer rows.Close()
	var out []domain.Fault
	for rows.Next() {
		f := domain.Fault{}
		var created, updated sql.NullString
		if err := rows.Scan(&f.ID, &f.DeviceID, &f.DeviceName, &f.DeviceType, &f.Severity,
			&f.Description, &f.Location, &f.ReporterID, &f.RequiredAttempts, &f.Status,
			&f.Version, &created, &updated); err != nil {
			return nil, 0, fmt.Errorf("scan fault: %w", err)
		}
		f.CreatedAt, _ = parseTime(created)
		f.UpdatedAt, _ = parseTime(updated)
		out = append(out, f)
	}
	return out, total, rows.Err()
}
