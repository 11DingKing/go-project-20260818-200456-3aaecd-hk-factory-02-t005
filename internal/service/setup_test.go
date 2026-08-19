package service

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/jmspost/eqms/internal/audit"
	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/sqlite"
	"github.com/stretchr/testify/require"
)

// testEnv bundles a fully wired set of services backed by a temporary SQLite
// database and an injectable fake clock.
type testEnv struct {
	store    *sqlite.Store
	recorder audit.Recorder
	clock    *domain.FakeClock
	logger   logging.Logger
	fault    *FaultService
	batch    *BatchService
	dispatch *DispatchService
	repair   *RepairService
	accept   *AcceptanceService
	duty     *DutyService
	team     *TeamService
	failure  *FailureService
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	dir := t.TempDir()
	st, err := sqlite.Open(context.Background(), filepath.Join(dir, "svc.db"))
	require.NoError(t, err)
	t.Cleanup(func() { st.Close() })
	clock := domain.NewFakeClock(mustTime("2026-08-19T08:00:00Z"))
	logger := logging.Nop()
	rec := audit.NewRecorder(st.Audits(), clock)
	return &testEnv{
		store: st, recorder: rec, clock: clock, logger: logger,
		fault:    NewFaultService(st, rec, clock, logger),
		batch:    NewBatchService(st, rec, clock, logger),
		dispatch: NewDispatchService(st, rec, clock, logger),
		repair:   NewRepairService(st, rec, clock, logger, NewAttemptPolicy()),
		accept:   NewAcceptanceService(st, rec, clock, logger),
		duty:     NewDutyService(st, clock, logger),
		team:     NewTeamService(st, rec, clock, logger),
		failure:  NewFailureService(st, clock, logger),
	}
}

func mustTime(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

// seedFault registers a fault and returns its id.
func (e *testEnv) seedFault(ctx context.Context, sev domain.Severity, attempts int) string {
	f, err := e.fault.Register(ctx, RegisterInput{
		DeviceID: "dev", DeviceName: "设备", DeviceType: "agv", Severity: sev,
		Description: "fault", ReporterID: "insp", RequiredAttempts: attempts,
	})
	if err != nil {
		panic(err)
	}
	return f.ID
}

// seedTeam creates a repair team and returns its id.
func (e *testEnv) seedTeam(ctx context.Context, capacity, maxQueue int) string {
	t, err := e.team.Register(ctx, TeamInput{Name: "检修队", DailyCapacity: capacity, MaxQueue: maxQueue}, "ops")
	if err != nil {
		panic(err)
	}
	return t.ID
}

// seedApprovedBatch creates a batch from the given faults, reviews and approves
// it, binding it to the given team. Returns the batch id.
func (e *testEnv) seedApprovedBatch(ctx context.Context, teamID string, faultIDs []string) string {
	b, _, err := e.batch.Create(ctx, CreateInput{PlanName: "plan", SupervisorID: "sup", FaultIDs: faultIDs, SLAHours: 24})
	if err != nil {
		panic(err)
	}
	_, err = e.batch.Review(ctx, b.ID, ReviewInput{SupervisorID: "sup", Approved: true, TeamID: teamID, Priority: 5})
	if err != nil {
		panic(err)
	}
	return b.ID
}
