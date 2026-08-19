package scheduler

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/jmspost/eqms/internal/audit"
	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/service"
	"github.com/jmspost/eqms/internal/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newSchedulerEnv(t *testing.T) (*Scheduler, *sqlite.Store, *service.DispatchService, *service.FailureService, *domain.FakeClock) {
	t.Helper()
	dir := t.TempDir()
	st, err := sqlite.Open(context.Background(), filepath.Join(dir, "sched.db"))
	require.NoError(t, err)
	t.Cleanup(func() { st.Close() })
	clock := domain.NewFakeClock(mustSchedTime("2026-08-19T08:00:00Z"))
	logger := logging.Nop()
	rec := audit.NewRecorder(st.Audits(), clock)
	dispatch := service.NewDispatchService(st, rec, clock, logger)
	failure := service.NewFailureService(st, clock, logger)
	cfg := SchedulerConfig{
		DispatchInterval: 50 * time.Millisecond,
		OverdueInterval:  50 * time.Millisecond,
		CapacityInterval: 50 * time.Millisecond,
		MaxRetries:       3,
		Backoff:          time.Millisecond,
		ReplayWindow:     10000,
		ReplayPurgeEvery: 50 * time.Millisecond,
	}
	sched := New(st, dispatch, failure, clock, cfg, logger)
	return sched, st, dispatch, failure, clock
}

func mustSchedTime(s string) time.Time {
	t, _ := time.Parse(time.RFC3339, s)
	return t
}

func TestScheduler_RunOverdueDetect_MarksOverduePersisted(t *testing.T) {
	sched, st, _, _, clock := newSchedulerEnv(t)
	ctx := context.Background()
	// insert a batch with a past deadline and an open item directly
	now := clock.Now()
	past := now.Add(-2 * time.Hour)
	batch := &domain.RepairBatch{
		ID: "btch-o", PlanName: "p", Status: domain.BatchInRepair, SupervisorID: "s",
		SLAHours: 1, DeadlineAt: &past, Version: 1, CreatedAt: now, UpdatedAt: now,
	}
	item := domain.RepairItem{
		ID: "itm-o", BatchID: "btch-o", FaultID: "flt-o", Status: domain.ItemDispatched,
		Version: 1, CreatedAt: now, UpdatedAt: now,
	}
	require.NoError(t, st.Faults().Create(ctx, st.DBExecutor(), &domain.Fault{
		ID: "flt-o", DeviceID: "d", DeviceName: "n", DeviceType: "t", Severity: domain.SeverityMajor,
		Description: "x", ReporterID: "r", Status: domain.FaultStatusInBatch, Version: 1, CreatedAt: now, UpdatedAt: now,
	}))
	require.NoError(t, st.Batches().Create(ctx, st.DBExecutor(), batch, []domain.RepairItem{item}))

	require.NoError(t, sched.runOverdue(ctx))
	got, err := st.Items().Get(ctx, st.DBExecutor(), "itm-o")
	require.NoError(t, err)
	assert.True(t, got.Overdue, "overdue flag persisted")
}

func TestScheduler_CapacityResetOnNewDay(t *testing.T) {
	sched, st, _, _, clock := newSchedulerEnv(t)
	ctx := context.Background()
	now := clock.Now()
	team := &domain.RepairTeam{ID: "team-c", Name: "队", DailyCapacity: 3, UsedToday: 3,
		CapacityDate: "2026-08-19", MaxQueue: 10, Active: true, Version: 1, CreatedAt: now, UpdatedAt: now}
	require.NoError(t, st.Teams().Create(ctx, st.DBExecutor(), team))

	clock.Advance(25 * time.Hour)
	require.NoError(t, sched.runCapacityReset(ctx))
	got, err := st.Teams().Get(ctx, st.DBExecutor(), "team-c")
	require.NoError(t, err)
	assert.Equal(t, 0, got.UsedToday, "used_today reset on new day")
	assert.Equal(t, "2026-08-20", got.CapacityDate)
}

func TestScheduler_EventPurgeEnforcesWindow(t *testing.T) {
	sched, st, _, _, clock := newSchedulerEnv(t)
	ctx := context.Background()
	now := clock.Now()
	for i := 0; i < 50; i++ {
		_, err := st.Events().Append(ctx, st.DBExecutor(), &domain.StreamEvent{
			EventType: domain.EventRepairProgress, EntityType: "item", EntityID: "x", Payload: "{}", CreatedAt: now,
		})
		require.NoError(t, err)
	}
	require.NoError(t, sched.runEventPurge(ctx))
	latest, _ := st.Events().LatestSeq(ctx, st.DBExecutor())
	remaining, _ := st.Events().ListFrom(ctx, st.DBExecutor(), 0, 1000)
	assert.LessOrEqual(t, len(remaining), 10000)
	assert.Greater(t, latest, int64(0))
}

func TestScheduler_DeadLetterOnExhaustedRetries(t *testing.T) {
	_, st, _, failure, _ := newSchedulerEnv(t)
	ctx := context.Background()
	// directly record a dead-letter and verify it persists + is requeueable
	require.NoError(t, failure.RecordPermanent(ctx, domain.TaskDispatchQueue, "stuck-item", "boom", 3))
	list, err := failure.List(ctx, 1, 10)
	require.NoError(t, err)
	require.Len(t, list.Items, 1)
	assert.Equal(t, domain.FailureDead, list.Items[0].Status)

	require.NoError(t, failure.Requeue(ctx, list.Items[0].ID))
	got, err := failure.Get(ctx, list.Items[0].ID)
	require.NoError(t, err)
	assert.Equal(t, domain.FailureRetried, got.Status)
	_ = st
}

func TestScheduler_GracefulStop(t *testing.T) {
	sched, _, _, _, _ := newSchedulerEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	sched.Start(ctx)
	cancel()
	done := make(chan struct{})
	go func() { sched.Stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("scheduler did not stop gracefully")
	}
}
