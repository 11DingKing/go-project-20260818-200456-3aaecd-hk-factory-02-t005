package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/jmspost/eqms"
	"github.com/jmspost/eqms/internal/store"

	_ "modernc.org/sqlite"
)

// schemaVersion records the highest migration applied to the database file.
const schemaVersion = 1

// Store is the SQLite-backed implementation of store.Store.
type Store struct {
	db         *sql.DB
	faults     store.FaultRepository
	teams      store.TeamRepository
	batches    store.BatchRepository
	items      store.ItemRepository
	dispatches store.DispatchRepository
	audits     store.AuditRepository
	events     store.EventRepository
	failures   store.FailureRepository
}

// Open creates or opens the SQLite database at dbPath, applies migrations and
// returns a ready Store. It is safe to call again after a restart: existing
// tables are left intact and unfinished progress is recovered from disk.
func Open(ctx context.Context, dbPath string) (*Store, error) {
	dsn := buildDSN(dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", dbPath, err)
	}
	db.SetMaxOpenConns(1)
	if err := applyPragmas(ctx, db); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := migrate(ctx, db); err != nil {
		_ = db.Close()
		return nil, err
	}
	s := &Store{db: db}
	s.faults = &faultRepo{}
	s.teams = &teamRepo{}
	s.batches = &batchRepo{}
	s.items = &itemRepo{}
	s.dispatches = &dispatchRepo{}
	s.audits = &auditRepo{}
	s.events = &eventRepo{}
	s.failures = &failureRepo{}
	return s, nil
}

func buildDSN(dbPath string) string {
	// busy_timeout lets two processes (api server and worker) cooperate
	// through lock contention rather than failing immediately.
	return dbPath + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
}

func applyPragmas(ctx context.Context, db *sql.DB) error {
	pragmas := []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA foreign_keys=ON;",
		"PRAGMA busy_timeout=5000;",
		"PRAGMA synchronous=NORMAL;",
	}
	for _, p := range pragmas {
		if _, err := db.ExecContext(ctx, p); err != nil {
			return fmt.Errorf("pragma %q: %w", p, err)
		}
	}
	return nil
}

func migrate(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, schemaSQL); err != nil {
		return fmt.Errorf("ensure schema_version: %w", err)
	}
	var current int
	_ = db.QueryRowContext(ctx, "SELECT version FROM schema_version ORDER BY version DESC LIMIT 1").Scan(&current)
	if current >= schemaVersion {
		return nil
	}
	data, err := eqms.MigrationFiles.ReadFile("migrations/0001_init.sql")
	if err != nil {
		return fmt.Errorf("read migration: %w", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin migration tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, string(data)); err != nil {
		return fmt.Errorf("apply migration 0001: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT OR REPLACE INTO schema_version(version, applied_at) VALUES (?, datetime('now'))", schemaVersion); err != nil {
		return fmt.Errorf("record version: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit migration: %w", err)
	}
	return nil
}

// schemaSQL is the bootstrap table for tracking applied migrations.
const schemaSQL = `CREATE TABLE IF NOT EXISTS schema_version (
	version INTEGER PRIMARY KEY,
	applied_at TEXT NOT NULL
);`

// RunInTx executes fn inside a transaction. On any error the transaction is
// rolled back; only a nil return commits. The tx value passed to fn also
// satisfies store.Executor so repositories run inside the same boundary.
func (s *Store) RunInTx(ctx context.Context, fn func(tx store.Tx) error) error {
	dbtx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	tx := &txWrapper{tx: dbtx}
	defer func() {
		if p := recover(); p != nil {
			_ = dbtx.Rollback()
			panic(p)
		}
	}()
	if err := fn(tx); err != nil {
		_ = dbtx.Rollback()
		return err
	}
	if err := dbtx.Commit(); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	return nil
}

// DBExecutor returns the bare *sql.DB as an Executor for non-transactional reads.
func (s *Store) DBExecutor() store.Executor { return s.db }

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

func (s *Store) Faults() store.FaultRepository        { return s.faults }
func (s *Store) Teams() store.TeamRepository          { return s.teams }
func (s *Store) Batches() store.BatchRepository       { return s.batches }
func (s *Store) Items() store.ItemRepository          { return s.items }
func (s *Store) Dispatches() store.DispatchRepository { return s.dispatches }
func (s *Store) Audits() store.AuditRepository        { return s.audits }
func (s *Store) Events() store.EventRepository        { return s.events }
func (s *Store) Failures() store.FailureRepository    { return s.failures }

type txWrapper struct {
	tx *sql.Tx
}

func (w *txWrapper) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return w.tx.ExecContext(ctx, query, args...)
}
func (w *txWrapper) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return w.tx.QueryContext(ctx, query, args...)
}
func (w *txWrapper) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return w.tx.QueryRowContext(ctx, query, args...)
}
func (w *txWrapper) Commit() error   { return w.tx.Commit() }
func (w *txWrapper) Rollback() error { return w.tx.Rollback() }

// resolveExec returns exec when non-nil, falling back to the default executor.
func resolveExec(exec store.Executor, fallback store.Executor) store.Executor {
	if exec != nil {
		return exec
	}
	return fallback
}

// formatInList builds a (?, ?, ?) placeholder list for IN clauses.
func formatInList(n int) string {
	parts := make([]string, n)
	for i := range parts {
		parts[i] = "?"
	}
	return strings.Join(parts, ",")
}
