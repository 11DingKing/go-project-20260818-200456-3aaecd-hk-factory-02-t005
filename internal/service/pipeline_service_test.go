package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newPipelineSvc(e *testEnv) *PipelineService {
	return NewPipelineService(e.store, e.logger)
}

func TestPipelineService_PlanRestartsFromPersistedFailure(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	teamID := e.seedTeam(ctx, 5, 10)
	f1 := e.seedFault(ctx, domain.SeverityCritical, 1)
	f2 := e.seedFault(ctx, domain.SeverityMajor, 1)
	batchID := e.seedApprovedBatch(ctx, teamID, []string{f1, f2})
	ps := newPipelineSvc(e)

	// approved with pending items -> resume at dispatch
	view, err := ps.Plan(ctx, batchID)
	require.NoError(t, err)
	assert.Equal(t, "dispatch", view.Next)
	assert.Equal(t, "proceed", view.Conclusion)
	assert.Equal(t, 2, view.Snapshot["pending"])

	// dispatch all -> resume at repair
	dr, err := e.dispatch.Dispatch(ctx, batchID, "ops")
	require.NoError(t, err)
	assert.Equal(t, 2, dr.Dispatched)
	view, err = ps.Plan(ctx, batchID)
	require.NoError(t, err)
	assert.Equal(t, "repair", view.Next)
	assert.Equal(t, "proceed", view.Conclusion)
	assert.Equal(t, 2, view.Snapshot["dispatched"])

	// repair all (attempts met on first pass) -> resume at accept
	rr, err := e.repair.ExecuteRepair(ctx, batchID, "mech")
	require.NoError(t, err)
	assert.Empty(t, rr.Failed)
	view, err = ps.Plan(ctx, batchID)
	require.NoError(t, err)
	assert.Equal(t, "accept", view.Next)
	assert.Equal(t, 2, view.Snapshot["repair_done"])
}

func TestPipelineService_PlanCompleteAfterFullClosure(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	teamID := e.seedTeam(ctx, 5, 10)
	f1 := e.seedFault(ctx, domain.SeverityCritical, 1)
	batchID := e.seedApprovedBatch(ctx, teamID, []string{f1})
	ps := newPipelineSvc(e)

	_, err := e.dispatch.Dispatch(ctx, batchID, "ops")
	require.NoError(t, err)
	_, err = e.repair.ExecuteRepair(ctx, batchID, "mech")
	require.NoError(t, err)

	items, err := e.store.Items().ListByBatch(ctx, e.store.DBExecutor(), batchID)
	require.NoError(t, err)
	for _, it := range items {
		_, closed, err := e.accept.Accept(ctx, it.ID, AcceptInput{InspectorID: "insp", Passed: true})
		require.NoError(t, err)
		if closed {
			break
		}
	}
	view, err := ps.Plan(ctx, batchID)
	require.NoError(t, err)
	assert.Equal(t, "complete", view.Conclusion)
	assert.Equal(t, "close", view.Next)
	assert.Equal(t, 1, view.Snapshot["closed"])
}

func TestPipelineService_PlanBlockedWhenPaused(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	teamID := e.seedTeam(ctx, 5, 10)
	f1 := e.seedFault(ctx, domain.SeverityCritical, 1)
	batchID := e.seedApprovedBatch(ctx, teamID, []string{f1})
	ps := newPipelineSvc(e)

	_, err := e.dispatch.Dispatch(ctx, batchID, "ops")
	require.NoError(t, err)
	_, err = e.batch.Pause(ctx, batchID, "ops")
	require.NoError(t, err)

	view, err := ps.Plan(ctx, batchID)
	require.NoError(t, err)
	assert.Equal(t, "blocked", view.Conclusion)
	assert.Contains(t, view.Reason, "paused")
}

func TestPipelineService_PlanNotFound(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	ps := newPipelineSvc(e)
	_, err := ps.Plan(ctx, "no-such-batch")
	assert.Error(t, err)
	assert.True(t, errors.Is(err, domain.ErrNotFound))
}

func TestPipelineService_PlanIdempotentDuplicate(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	teamID := e.seedTeam(ctx, 5, 10)
	f1 := e.seedFault(ctx, domain.SeverityCritical, 1)
	f2 := e.seedFault(ctx, domain.SeverityMajor, 1)
	batchID := e.seedApprovedBatch(ctx, teamID, []string{f1, f2})
	ps := newPipelineSvc(e)

	first, err := ps.Plan(ctx, batchID)
	require.NoError(t, err)
	for i := 0; i < 4; i++ {
		got, err := ps.Plan(ctx, batchID)
		require.NoError(t, err)
		assert.Equal(t, first, got, "Plan must be idempotent on repeated reads")
	}
}
