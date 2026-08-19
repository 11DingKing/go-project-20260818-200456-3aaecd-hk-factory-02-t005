package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/store"
)

// timeLayout is the canonical TEXT timestamp format stored in SQLite.
const timeLayout = "2006-01-02T15:04:05.000000000Z07:00"

func formatTime(t time.Time) string {
	return t.UTC().Format(timeLayout)
}

func parseTime(s sql.NullString) (time.Time, error) {
	if !s.Valid || s.String == "" {
		return time.Time{}, nil
	}
	return time.Parse(timeLayout, s.String)
}

func parseTimePtr(s sql.NullString) (*time.Time, error) {
	if !s.Valid || s.String == "" {
		return nil, nil
	}
	t, err := time.Parse(timeLayout, s.String)
	if err != nil {
		return nil, err
	}
	return &t, nil
}

// noRows checks for sql.ErrNoRows and wraps it as domain.ErrNotFound so the
// service layer can detect missing entities via errors.Is.
func noRows(err error, entity string) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%s: %w", entity, domain.ErrNotFound)
	}
	return err
}

// affectFromUpdate interprets the rows-affected count of an optimistic-lock
// UPDATE. Zero affected with an existing row means a version conflict; zero
// with no row means not found.
func affectFromUpdate(res sql.Result, found bool, entity string) error {
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("rows affected: %w", err)
	}
	if n == 0 {
		if !found {
			return fmt.Errorf("%s: %w", entity, domain.ErrNotFound)
		}
		return &domain.ConflictError{Entity: entity}
	}
	return nil
}

// exists checks whether a single row exists for the given query.
func exists(ctx context.Context, exec store.Executor, query string, args ...any) (bool, error) {
	var one int
	err := exec.QueryRowContext(ctx, query, args...).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}
