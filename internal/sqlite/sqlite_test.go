package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupStore(t *testing.T) *Store {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "test.db")
	st, err := Open(context.Background(), path)
	require.NoError(t, err)
	t.Cleanup(func() { st.Close() })
	return st
}

func nowTime() time.Time {
	t, _ := time.Parse(time.RFC3339, "2026-08-19T08:00:00Z")
	return t
}

func TestOpen_MigrationVersionRecorded(t *testing.T) {
	st := setupStore(t)
	var v int
	err := st.DBExecutor().QueryRowContext(context.Background(),
		"SELECT version FROM schema_version ORDER BY version DESC LIMIT 1").Scan(&v)
	require.NoError(t, err)
	assert.Equal(t, schemaVersion, v)
}

func TestFault_CRUDPersists(t *testing.T) {
	st := setupStore(t)
	ctx := context.Background()
	now := nowTime()
	f := &domain.Fault{
		ID: "flt-1", DeviceID: "agv-007", DeviceName: "无人车007", DeviceType: "agv",
		Severity: domain.SeverityCritical, Description: "停靠传感器偏移", Location: "1号库",
		ReporterID: "insp-1", RequiredAttempts: 1, Status: domain.FaultStatusRegistered,
		Version: 1, CreatedAt: now, UpdatedAt: now,
	}
	require.NoError(t, st.Faults().Create(ctx, st.DBExecutor(), f))

	got, err := st.Faults().Get(ctx, st.DBExecutor(), "flt-1")
	require.NoError(t, err)
	assert.Equal(t, "无人车007", got.DeviceName)
	assert.Equal(t, domain.SeverityCritical, got.Severity)
}

func TestStore_PersistAndRestartRecover(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "recover.db")
	ctx := context.Background()

	st1, err := Open(ctx, path)
	require.NoError(t, err)
	now := nowTime()
	f := &domain.Fault{ID: "flt-r", DeviceID: "d", DeviceName: "n", DeviceType: "t",
		Severity: domain.SeverityMajor, Description: "x", ReporterID: "r", RequiredAttempts: 1,
		Status: domain.FaultStatusRegistered, Version: 1, CreatedAt: now, UpdatedAt: now}
	require.NoError(t, st1.Faults().Create(ctx, st1.DBExecutor(), f))
	require.NoError(t, st1.Close())

	// reopen: data must be recovered from disk
	st2, err := Open(ctx, path)
	require.NoError(t, err)
	t.Cleanup(func() { st2.Close() })
	got, err := st2.Faults().Get(ctx, st2.DBExecutor(), "flt-r")
	require.NoError(t, err)
	assert.Equal(t, "n", got.DeviceName)
	assert.Equal(t, domain.FaultStatusRegistered, got.Status)
}

func TestOptimisticLock_ConcurrentConflict(t *testing.T) {
	st := setupStore(t)
	ctx := context.Background()
	now := nowTime()
	team := &domain.RepairTeam{ID: "team-1", Name: "甲队", DailyCapacity: 5,
		CapacityDate: "2026-08-19", MaxQueue: 10, Active: true, Version: 1, CreatedAt: now, UpdatedAt: now}
	require.NoError(t, st.Teams().Create(ctx, st.DBExecutor(), team))

	// Each goroutine reads the team version BEFORE its transaction, so they all
	// observe version 1. Only the first committed write keeps version 1 valid;
	// the rest update with a stale version and must hit the optimistic conflict.
	const n = 12
	var wg sync.WaitGroup
	succ, fail := 0, 0
	var mu sync.Mutex
	start := make(chan struct{})
	wg.Add(n)
	for i := 0; i < n; i++ {
		snapshot, err := st.Teams().Get(ctx, st.DBExecutor(), "team-1")
		require.NoError(t, err)
		go func() {
			defer wg.Done()
			<-start
			snapshot.UsedToday++
			snapshot.UpdatedAt = now
			err := st.Teams().Update(ctx, st.DBExecutor(), snapshot)
			mu.Lock()
			if err == nil {
				succ++
			} else if errors.Is(err, domain.ErrConflict) {
				fail++
			} else {
				t.Errorf("unexpected err: %v", err)
			}
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()
	assert.Equal(t, 1, succ, "only one optimistic update should win")
	assert.Equal(t, n-1, fail, "the rest must conflict")

	final, err := st.Teams().Get(ctx, st.DBExecutor(), "team-1")
	require.NoError(t, err)
	assert.Equal(t, 1, final.UsedToday, "exactly one increment must persist")
}

func TestTransaction_RollbackOnError(t *testing.T) {
	st := setupStore(t)
	ctx := context.Background()
	now := nowTime()
	f := &domain.Fault{ID: "flt-rb", DeviceID: "d", DeviceName: "n", DeviceType: "t",
		Severity: domain.SeverityMinor, Description: "x", ReporterID: "r", RequiredAttempts: 1,
		Status: domain.FaultStatusRegistered, Version: 1, CreatedAt: now, UpdatedAt: now}
	require.NoError(t, st.Faults().Create(ctx, st.DBExecutor(), f))

	// tx that updates then deliberately fails: the update must roll back
	err := st.RunInTx(ctx, func(tx store.Tx) error {
		got, err := st.Faults().Get(ctx, tx, "flt-rb")
		require.NoError(t, err)
		got.DeviceName = "changed"
		got.UpdatedAt = now
		if err := st.Faults().Update(ctx, tx, got); err != nil {
			return err
		}
		return fmt.Errorf("simulated downstream failure")
	})
	assert.Error(t, err)

	got, err := st.Faults().Get(ctx, st.DBExecutor(), "flt-rb")
	require.NoError(t, err)
	assert.Equal(t, "n", got.DeviceName, "rollback must discard the in-tx change")
}

func TestEventRepository_AppendAndReplayByPosition(t *testing.T) {
	st := setupStore(t)
	ctx := context.Background()
	now := nowTime()
	for i := 0; i < 5; i++ {
		_, err := st.Events().Append(ctx, st.DBExecutor(), &domain.StreamEvent{
			EventType: domain.EventRepairProgress, EntityType: "item",
			EntityID: fmt.Sprintf("itm-%d", i), Payload: fmt.Sprintf(`{"i":%d}`, i), CreatedAt: now,
		})
		require.NoError(t, err)
	}
	latest, err := st.Events().LatestSeq(ctx, st.DBExecutor())
	require.NoError(t, err)
	assert.Equal(t, int64(5), latest)

	// replay from position 2: should return events 3,4,5
	events, err := st.Events().ListFrom(ctx, st.DBExecutor(), 2, 10)
	require.NoError(t, err)
	assert.Len(t, events, 3)
	assert.Equal(t, int64(3), events[0].Seq)
}

func TestEventRepository_PurgeOlderEnforcesWindow(t *testing.T) {
	st := setupStore(t)
	ctx := context.Background()
	now := nowTime()
	for i := 0; i < 10; i++ {
		_, err := st.Events().Append(ctx, st.DBExecutor(), &domain.StreamEvent{
			EventType: domain.EventRepairProgress, EntityType: "item", EntityID: "x", Payload: "{}", CreatedAt: now,
		})
		require.NoError(t, err)
	}
	n, err := st.Events().PurgeOlder(ctx, st.DBExecutor(), 7)
	require.NoError(t, err)
	assert.Equal(t, int64(6), n)
	remaining, err := st.Events().ListFrom(ctx, st.DBExecutor(), 0, 100)
	require.NoError(t, err)
	assert.Len(t, remaining, 4)
}

func TestAuditRepository_RecordAndListPagination(t *testing.T) {
	st := setupStore(t)
	ctx := context.Background()
	now := nowTime()
	for i := 0; i < 25; i++ {
		require.NoError(t, st.Audits().Record(ctx, st.DBExecutor(), &domain.AuditLog{
			ID: fmt.Sprintf("aud-%d", i), ActorID: "sup-1", Action: domain.AuditBatchReview,
			EntityType: "batch", EntityID: fmt.Sprintf("b-%d", i), Detail: "reviewed", CreatedAt: now,
		}))
	}
	q := domain.NormalizePageQuery(1, 10)
	logs, total, err := st.Audits().List(ctx, st.DBExecutor(), q, "sup-1", "batch", "", "")
	require.NoError(t, err)
	assert.Equal(t, int64(25), total)
	assert.Len(t, logs, 10)

	// page boundary: page 3 with size 10 returns 5
	q3 := domain.NormalizePageQuery(3, 10)
	logs3, _, err := st.Audits().List(ctx, st.DBExecutor(), q3, "sup-1", "batch", "", "")
	require.NoError(t, err)
	assert.Len(t, logs3, 5)
}

func TestLedgerRepository_JoinsRelatedTables(t *testing.T) {
	st := setupStore(t)
	ctx := context.Background()
	now := nowTime()
	team := &domain.RepairTeam{ID: "team-l", Name: "乙队", DailyCapacity: 3, CapacityDate: "2026-08-19", MaxQueue: 5, Active: true, Version: 1, CreatedAt: now, UpdatedAt: now}
	require.NoError(t, st.Teams().Create(ctx, st.DBExecutor(), team))
	fault := &domain.Fault{ID: "flt-l", DeviceID: "cab-1", DeviceName: "驿站柜", DeviceType: "cabinet",
		Severity: domain.SeverityMajor, Description: "柜门卡滞", ReporterID: "insp-2", RequiredAttempts: 1,
		Status: domain.FaultStatusInBatch, Version: 1, CreatedAt: now, UpdatedAt: now}
	require.NoError(t, st.Faults().Create(ctx, st.DBExecutor(), fault))
	batch := &domain.RepairBatch{ID: "btch-l", PlanName: "方案A", Status: domain.BatchInRepair,
		SupervisorID: "sup-1", TeamID: "team-l", Priority: 1, SLAHours: 24, Version: 1, CreatedAt: now, UpdatedAt: now}
	item := domain.RepairItem{ID: "itm-l", BatchID: "btch-l", FaultID: "flt-l", TeamID: "team-l",
		Status: domain.ItemRepairing, RepairOrder: 1, Version: 1, CreatedAt: now, UpdatedAt: now}
	require.NoError(t, st.Batches().Create(ctx, st.DBExecutor(), batch, []domain.RepairItem{item}))

	entries, total, err := st.Items().ListLedger(ctx, st.DBExecutor(), domain.NormalizePageQuery(1, 10))
	require.NoError(t, err)
	assert.Equal(t, int64(1), total)
	require.Len(t, entries, 1)
	assert.Equal(t, "方案A", entries[0].PlanName)
	assert.Equal(t, "驿站柜", entries[0].DeviceName)
	assert.Equal(t, "乙队", entries[0].TeamName)
	assert.Equal(t, string(domain.SeverityMajor), entries[0].Severity)
}

func TestFailureRepository_DeadLetterPersists(t *testing.T) {
	st := setupStore(t)
	ctx := context.Background()
	now := nowTime()
	f := &domain.PermanentFailure{ID: "fail-1", TaskType: domain.TaskOverdueDetect, EntityID: "itm-x",
		AttemptCount: 5, LastError: "boom", Status: domain.FailureDead, CreatedAt: now, UpdatedAt: now}
	require.NoError(t, st.Failures().Record(ctx, st.DBExecutor(), f))

	got, err := st.Failures().Get(ctx, st.DBExecutor(), "fail-1")
	require.NoError(t, err)
	assert.Equal(t, domain.FailureDead, got.Status)

	require.NoError(t, st.Failures().MarkRetried(ctx, st.DBExecutor(), "fail-1"))
	got2, _ := st.Failures().Get(ctx, st.DBExecutor(), "fail-1")
	assert.Equal(t, domain.FailureRetried, got2.Status)
}

func TestForeignKeyConstraint_Enforced(t *testing.T) {
	st := setupStore(t)
	ctx := context.Background()
	now := nowTime()
	// item referencing a non-existent batch must fail due to FK
	item := domain.RepairItem{ID: "itm-x", BatchID: "no-batch", FaultID: "no-fault",
		Status: domain.ItemPendingDispatch, Version: 1, CreatedAt: now, UpdatedAt: now}
	err := st.RunInTx(ctx, func(tx store.Tx) error {
		return st.Batches().Create(ctx, tx, &domain.RepairBatch{
			ID: "btch-x", PlanName: "p", Status: domain.BatchDraft, SupervisorID: "s",
			SLAHours: 24, Version: 1, CreatedAt: now, UpdatedAt: now,
		}, []domain.RepairItem{item})
	})
	assert.Error(t, err)
	var sqliteErr interface{ Error() string }
	assert.ErrorAs(t, err, &sqliteErr)
}

func TestDBExecutor_PingContext(t *testing.T) {
	st := setupStore(t)
	require.NoError(t, st.Ping(context.Background()))
	_ = sql.ErrNoRows
}
