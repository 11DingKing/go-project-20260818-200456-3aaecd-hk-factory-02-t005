package service

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/jmspost/eqms/internal/audit"
	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dispatchedBatch sets up a team, faults and an approved+dispatched batch with
// the given per-fault required attempts, returning the batch id and items.
func dispatchedBatch(t *testing.T, e *testEnv, attempts []int, sev []domain.Severity) (string, []domain.RepairItem) {
	ctx := context.Background()
	teamID := e.seedTeam(ctx, 100, 50)
	ids := make([]string, len(attempts))
	for i := range attempts {
		ids[i] = e.seedFault(ctx, sev[i], attempts[i])
	}
	batchID := e.seedApprovedBatch(ctx, teamID, ids)
	_, err := e.dispatch.Dispatch(ctx, batchID, "d")
	require.NoError(t, err)
	items, err := e.store.Items().ListByBatch(ctx, e.store.DBExecutor(), batchID)
	require.NoError(t, err)
	return batchID, items
}

func TestRepair_AllPassWhenAttemptsMet(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	batchID, items := dispatchedBatch(t, e,
		[]int{1, 1, 1},
		[]domain.Severity{domain.SeverityCritical, domain.SeverityMajor, domain.SeverityMinor})

	res, err := e.repair.ExecuteRepair(ctx, batchID, "team")
	require.NoError(t, err)
	assert.Nil(t, res.Failed)
	assert.False(t, res.Stopped)
	assert.Len(t, res.Passed, 3)
	for _, it := range items {
		got, _ := e.store.Items().Get(ctx, e.store.DBExecutor(), it.ID)
		assert.Equal(t, domain.ItemRepairDone, got.Status)
	}
}

func TestRepair_PartialFailureStopsAndPreservesPassed(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	// critical(attempts1), major(attempts2 -> fails first pass), minor(attempts1)
	batchID, items := dispatchedBatch(t, e,
		[]int{1, 2, 1},
		[]domain.Severity{domain.SeverityCritical, domain.SeverityMajor, domain.SeverityMinor})

	res, err := e.repair.ExecuteRepair(ctx, batchID, "team")
	require.NoError(t, err)
	require.True(t, res.Stopped)
	require.NotNil(t, res.Failed)
	assert.Equal(t, 1, res.Failed.AttemptCount)
	// critical (order 1) passed and stays done
	crit := byOrder(items, 1)
	got, _ := e.store.Items().Get(ctx, e.store.DBExecutor(), crit.ID)
	assert.Equal(t, domain.ItemRepairDone, got.Status, "passed item keeps its conclusion")
	// major (order 2) failed -> repair_failed, not repeated
	maj := byOrder(items, 2)
	gotMaj, _ := e.store.Items().Get(ctx, e.store.DBExecutor(), maj.ID)
	assert.Equal(t, domain.ItemRepairFailed, gotMaj.Status)
	// minor (order 3) untouched
	min := byOrder(items, 3)
	gotMin, _ := e.store.Items().Get(ctx, e.store.DBExecutor(), min.ID)
	assert.Equal(t, domain.ItemDispatched, gotMin.Status, "item after failure not processed")
}

func TestRepair_IdempotentResumeRetryFromFailure(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	batchID, items := dispatchedBatch(t, e,
		[]int{1, 2, 1},
		[]domain.Severity{domain.SeverityCritical, domain.SeverityMajor, domain.SeverityMinor})

	first, err := e.repair.ExecuteRepair(ctx, batchID, "team")
	require.NoError(t, err)
	require.True(t, first.Stopped)

	// resume: passed item skipped, failed item retried (attempt 2 >= 2 -> pass),
	// remaining item processed.
	second, err := e.repair.ExecuteRepair(ctx, batchID, "team")
	require.NoError(t, err)
	assert.Nil(t, second.Failed)
	assert.Len(t, second.Passed, 2, "failed+remaining items completed on resume")

	maj := byOrder(items, 2)
	gotMaj, _ := e.store.Items().Get(ctx, e.store.DBExecutor(), maj.ID)
	assert.Equal(t, domain.ItemRepairDone, gotMaj.Status)
	assert.Equal(t, 2, gotMaj.AttemptCount, "exactly one extra attempt on resume")
}

func TestRepair_AlreadyDoneSkippedOnResume(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	batchID, items := dispatchedBatch(t, e,
		[]int{1, 1},
		[]domain.Severity{domain.SeverityCritical, domain.SeverityMajor})

	_, err := e.repair.ExecuteRepair(ctx, batchID, "team")
	require.NoError(t, err)

	first := byOrder(items, 1)
	gotBefore, _ := e.store.Items().Get(ctx, e.store.DBExecutor(), first.ID)
	v := gotBefore.Version

	// re-run: already-done items must not be reprocessed (version unchanged)
	_, err = e.repair.ExecuteRepair(ctx, batchID, "team")
	require.NoError(t, err)
	gotAfter, _ := e.store.Items().Get(ctx, e.store.DBExecutor(), first.ID)
	assert.Equal(t, v, gotAfter.Version, "settled item not reprocessed")
}

func TestRepair_CompensationIdempotentDuplicate(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	batchID, items := dispatchedBatch(t, e,
		[]int{3, 1},
		[]domain.Severity{domain.SeverityCritical, domain.SeverityMajor})

	// first pass: critical (attempts 3) fails at attempt 1
	first, err := e.repair.ExecuteRepair(ctx, batchID, "team")
	require.NoError(t, err)
	require.True(t, first.Stopped)
	crit := byOrder(items, 1)
	got, _ := e.store.Items().Get(ctx, e.store.DBExecutor(), crit.ID)
	assert.Equal(t, domain.ItemRepairFailed, got.Status)
	assert.Equal(t, 1, got.AttemptCount)

	// resume still fails (attempt 2 < 3) -> compensation re-applied idempotently
	second, err := e.repair.ExecuteRepair(ctx, batchID, "team")
	require.NoError(t, err)
	require.True(t, second.Stopped)
	got2, _ := e.store.Items().Get(ctx, e.store.DBExecutor(), crit.ID)
	assert.Equal(t, domain.ItemRepairFailed, got2.Status)
	assert.Equal(t, 2, got2.AttemptCount, "attempt incremented exactly once per pass")
}

func TestRepair_RestartRecoverResumeFromPersistedFailure(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "restart.db")
	ctx := context.Background()
	clock := domain.NewFakeClock(mustTime("2026-08-19T08:00:00Z"))
	logger := logging.Nop()
	st, err := sqlite.Open(ctx, dbPath)
	require.NoError(t, err)
	rec := audit.NewRecorder(st.Audits(), clock)
	repair := NewRepairService(st, rec, clock, logger, NewAttemptPolicy())
	dispatch := NewDispatchService(st, rec, clock, logger)
	batch := NewBatchService(st, rec, clock, logger)
	team := NewTeamService(st, rec, clock, logger)
	fault := NewFaultService(st, rec, clock, logger)

	teamID := "team-x"
	tt, err := team.Register(ctx, TeamInput{Name: "队", DailyCapacity: 100, MaxQueue: 50}, "ops")
	teamID = tt.ID
	f1 := mustRegister(fault, ctx, domain.SeverityCritical, 2)
	f2 := mustRegister(fault, ctx, domain.SeverityMajor, 1)
	b, _, err := batch.Create(ctx, CreateInput{PlanName: "p", SupervisorID: "sup", FaultIDs: []string{f1, f2}, SLAHours: 24})
	require.NoError(t, err)
	_, err = batch.Review(ctx, b.ID, ReviewInput{SupervisorID: "sup", Approved: true, TeamID: teamID, Priority: 1})
	require.NoError(t, err)
	_, err = dispatch.Dispatch(ctx, b.ID, "d")
	require.NoError(t, err)

	// first repair pass fails on critical (attempts 2)
	first, err := repair.ExecuteRepair(ctx, b.ID, "team")
	require.NoError(t, err)
	require.True(t, first.Stopped)
	require.NoError(t, st.Close())

	// restart: reopen store and rebuild services, resume from persisted failure
	st2, err := sqlite.Open(ctx, dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { st2.Close() })
	repair2 := NewRepairService(st2, rec, clock, logger, NewAttemptPolicy())

	items, err := st2.Items().ListByBatch(ctx, st2.DBExecutor(), b.ID)
	require.NoError(t, err)
	crit := byOrder(items, 1)
	got, _ := st2.Items().Get(ctx, st2.DBExecutor(), crit.ID)
	assert.Equal(t, domain.ItemRepairFailed, got.Status, "failure recovered from disk")

	// resume after restart: critical now passes (attempt 2), major processed
	res, err := repair2.ExecuteRepair(ctx, b.ID, "team")
	require.NoError(t, err)
	assert.Nil(t, res.Failed)
	assert.Len(t, res.Passed, 2)
}

func TestRepair_RejectsIllegalStatePaused(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	batchID, _ := dispatchedBatch(t, e,
		[]int{1}, []domain.Severity{domain.SeverityCritical})
	_, err := e.repair.ExecuteRepair(ctx, batchID, "team")
	require.NoError(t, err)
	// now batch is in_acceptance; pausing from there is allowed
	_, err = e.batch.Pause(ctx, batchID, "sup")
	require.NoError(t, err)
	// repair on a paused batch is rejected
	_, err = e.repair.ExecuteRepair(ctx, batchID, "team")
	assert.ErrorIs(t, err, domain.ErrBatchPaused)
}

func byOrder(items []domain.RepairItem, order int) *domain.RepairItem {
	for i := range items {
		if items[i].RepairOrder == order {
			return &items[i]
		}
	}
	return nil
}

func mustRegister(f *FaultService, ctx context.Context, sev domain.Severity, attempts int) string {
	flt, err := f.Register(ctx, RegisterInput{
		DeviceID: "d", DeviceName: "n", DeviceType: "t", Severity: sev,
		Description: "x", ReporterID: "r", RequiredAttempts: attempts,
	})
	if err != nil {
		panic(err)
	}
	return flt.ID
}
