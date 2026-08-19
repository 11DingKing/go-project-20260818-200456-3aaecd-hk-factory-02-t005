package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDispatch_FillsCapacityAndQueuesOverflow(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	teamID := e.seedTeam(ctx, 2, 10) // capacity 2, queue 10
	f1 := e.seedFault(ctx, domain.SeverityCritical, 1)
	f2 := e.seedFault(ctx, domain.SeverityMajor, 1)
	f3 := e.seedFault(ctx, domain.SeverityMinor, 1)
	batchID := e.seedApprovedBatch(ctx, teamID, []string{f1, f2, f3})

	res, err := e.dispatch.Dispatch(ctx, batchID, "dispatcher")
	require.NoError(t, err)
	assert.Equal(t, 2, res.Dispatched, "first two fit capacity")
	assert.Equal(t, 1, res.Queued, "third queues by severity")
	assert.Equal(t, 0, res.Rejected)
}

func TestDispatch_RejectsWhenQueueFullBackpressure(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	teamID := e.seedTeam(ctx, 1, 1) // capacity 1, queue size 1
	f1 := e.seedFault(ctx, domain.SeverityCritical, 1)
	f2 := e.seedFault(ctx, domain.SeverityMajor, 1)
	f3 := e.seedFault(ctx, domain.SeverityMinor, 1)
	batchID := e.seedApprovedBatch(ctx, teamID, []string{f1, f2, f3})

	res, err := e.dispatch.Dispatch(ctx, batchID, "dispatcher")
	require.NoError(t, err)
	assert.Equal(t, 1, res.Dispatched)
	assert.Equal(t, 1, res.Queued)
	assert.Equal(t, 1, res.Rejected, "queue full -> not accepted")
}

func TestDispatch_DrainQueuePromotesOnCapacityReset(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	teamID := e.seedTeam(ctx, 1, 10)
	f1 := e.seedFault(ctx, domain.SeverityCritical, 1)
	f2 := e.seedFault(ctx, domain.SeverityMajor, 1)
	batchID := e.seedApprovedBatch(ctx, teamID, []string{f1, f2})

	res, _ := e.dispatch.Dispatch(ctx, batchID, "dispatcher")
	assert.Equal(t, 1, res.Dispatched)
	assert.Equal(t, 1, res.Queued)

	// simulate a new day freeing capacity
	e.clock.Advance(25 * time.Hour)
	promoted, err := e.dispatch.DrainQueue(ctx, teamID, "scheduler")
	require.NoError(t, err)
	assert.Equal(t, 1, promoted, "queued item promoted when capacity resets")
}

func TestDispatch_QueueOrdersByOperationalImpact(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	teamID := e.seedTeam(ctx, 1, 10) // capacity 1 -> critical dispatched, rest queued
	fMinor := e.seedFault(ctx, domain.SeverityMinor, 1)
	fCritical := e.seedFault(ctx, domain.SeverityCritical, 1)
	fMajor := e.seedFault(ctx, domain.SeverityMajor, 1)
	batchID := e.seedApprovedBatch(ctx, teamID, []string{fMinor, fCritical, fMajor})

	_, err := e.dispatch.Dispatch(ctx, batchID, "dispatcher")
	require.NoError(t, err)

	queued, err := e.store.Items().ListQueuedByTeam(ctx, e.store.DBExecutor(), teamID)
	require.NoError(t, err)
	require.Len(t, queued, 2)
	// major must precede minor in the queue (heavier operational impact first)
	assert.Equal(t, domain.SeverityMajor, severityOf(ctx, e, queued[0].FaultID))
	assert.Equal(t, domain.SeverityMinor, severityOf(ctx, e, queued[1].FaultID))
}

func severityOf(ctx context.Context, e *testEnv, faultID string) domain.Severity {
	f, _ := e.store.Faults().Get(ctx, e.store.DBExecutor(), faultID)
	return f.Severity
}

func TestDispatch_ConcurrentParallelRaceOnCapacity(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	teamID := e.seedTeam(ctx, 1, 50) // capacity 1
	faults := make([]string, 8)
	for i := range faults {
		faults[i] = e.seedFault(ctx, domain.SeverityMajor, 1)
	}
	b, _, err := e.batch.Create(ctx, CreateInput{PlanName: "p", SupervisorID: "sup", FaultIDs: faults, SLAHours: 24})
	require.NoError(t, err)
	_, err = e.batch.Review(ctx, b.ID, ReviewInput{SupervisorID: "sup", Approved: true, TeamID: teamID, Priority: 1})
	require.NoError(t, err)

	var wg sync.WaitGroup
	start := make(chan struct{})
	var mu sync.Mutex
	var dispatches, queues int
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			res, err := e.dispatch.Dispatch(ctx, b.ID, "d")
			if err != nil {
				if !errors.Is(err, domain.ErrConflict) && !errors.Is(err, domain.ErrInvalidTransition) {
					t.Logf("dispatch err: %v", err)
				}
				return
			}
			mu.Lock()
			dispatches += res.Dispatched
			queues += res.Queued
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()

	team, err := e.store.Teams().Get(ctx, e.store.DBExecutor(), teamID)
	require.NoError(t, err)
	assert.Equal(t, 1, team.UsedToday, "capacity never exceeded under contention")
	assert.GreaterOrEqual(t, dispatches+queues, 1)
}

func TestDispatch_IdempotentDuplicateNoDoubleDispatch(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	teamID := e.seedTeam(ctx, 2, 10)
	f1 := e.seedFault(ctx, domain.SeverityCritical, 1)
	batchID := e.seedApprovedBatch(ctx, teamID, []string{f1})

	_, err := e.dispatch.Dispatch(ctx, batchID, "d1")
	require.NoError(t, err)
	res, err := e.dispatch.Dispatch(ctx, batchID, "d2")
	require.NoError(t, err)
	assert.Equal(t, 0, res.Dispatched, "already-dispatched items are skipped")
}
