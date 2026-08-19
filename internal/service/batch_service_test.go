package service

import (
	"context"
	"testing"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBatch_CreateReviewApproveTransition(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	teamID := e.seedTeam(ctx, 5, 10)
	f1 := e.seedFault(ctx, domain.SeverityCritical, 1)
	f2 := e.seedFault(ctx, domain.SeverityMajor, 1)
	b, items, err := e.batch.Create(ctx, CreateInput{
		PlanName: "方案", SupervisorID: "sup", FaultIDs: []string{f1, f2}, SLAHours: 24,
	})
	require.NoError(t, err)
	assert.Equal(t, domain.BatchDraft, b.Status)
	require.Len(t, items, 2)
	assert.Equal(t, 1, items[0].RepairOrder)
	assert.Equal(t, 2, items[1].RepairOrder)

	b2, err := e.batch.Review(ctx, b.ID, ReviewInput{SupervisorID: "sup", Approved: true, TeamID: teamID, Priority: 5, SLAHours: 12})
	require.NoError(t, err)
	assert.Equal(t, domain.BatchApproved, b2.Status)
	assert.Equal(t, teamID, b2.TeamID)
	require.NotNil(t, b2.DeadlineAt)
}

func TestBatch_RejectsIllegalTransitionDoubleReview(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	teamID := e.seedTeam(ctx, 5, 10)
	f1 := e.seedFault(ctx, domain.SeverityCritical, 1)
	batchID := e.seedApprovedBatch(ctx, teamID, []string{f1})

	// already approved; approving again must be rejected
	_, err := e.batch.Review(ctx, batchID, ReviewInput{SupervisorID: "sup", Approved: true, TeamID: teamID})
	assert.ErrorIs(t, err, domain.ErrInvalidTransition)
}

func TestBatch_ReviewApproveRequiresTeam(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	f1 := e.seedFault(ctx, domain.SeverityCritical, 1)
	b, _, err := e.batch.Create(ctx, CreateInput{PlanName: "p", SupervisorID: "sup", FaultIDs: []string{f1}, SLAHours: 24})
	require.NoError(t, err)
	_, err = e.batch.Review(ctx, b.ID, ReviewInput{SupervisorID: "sup", Approved: true})
	assert.ErrorIs(t, err, domain.ErrValidation)
}

func TestBatch_PauseAndResumeTransition(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	teamID := e.seedTeam(ctx, 5, 10)
	f1 := e.seedFault(ctx, domain.SeverityCritical, 1)
	batchID := e.seedApprovedBatch(ctx, teamID, []string{f1})
	_, err := e.dispatch.Dispatch(ctx, batchID, "d")
	require.NoError(t, err)

	paused, err := e.batch.Pause(ctx, batchID, "sup")
	require.NoError(t, err)
	assert.Equal(t, domain.BatchPaused, paused.Status)
	assert.True(t, paused.Paused)

	resumed, err := e.batch.Resume(ctx, batchID, "sup")
	require.NoError(t, err)
	assert.Equal(t, domain.BatchInRepair, resumed.Status)
	assert.False(t, resumed.Paused)
}

func TestBatch_PauseRejectsIllegalFromDraft(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	f1 := e.seedFault(ctx, domain.SeverityCritical, 1)
	b, _, err := e.batch.Create(ctx, CreateInput{PlanName: "p", SupervisorID: "sup", FaultIDs: []string{f1}, SLAHours: 24})
	require.NoError(t, err)
	// draft cannot be paused directly
	_, err = e.batch.Pause(ctx, b.ID, "sup")
	assert.ErrorIs(t, err, domain.ErrInvalidTransition)
}

func TestBatch_RevokeRevokesDispatches(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	teamID := e.seedTeam(ctx, 5, 10)
	f1 := e.seedFault(ctx, domain.SeverityCritical, 1)
	f2 := e.seedFault(ctx, domain.SeverityMajor, 1)
	batchID := e.seedApprovedBatch(ctx, teamID, []string{f1, f2})
	_, err := e.dispatch.Dispatch(ctx, batchID, "d")
	require.NoError(t, err)

	items, _ := e.store.Items().ListByBatch(ctx, e.store.DBExecutor(), batchID)
	for _, it := range items {
		assert.Equal(t, domain.ItemDispatched, it.Status)
	}

	revoked, err := e.batch.Revoke(ctx, batchID, "sup")
	require.NoError(t, err)
	assert.Equal(t, domain.BatchRevoked, revoked.Status)

	items2, _ := e.store.Items().ListByBatch(ctx, e.store.DBExecutor(), batchID)
	for _, it := range items2 {
		assert.Equal(t, domain.ItemPendingDispatch, it.Status, "dispatches revoked, items return to pending")
		// active dispatch record must be revoked
		d, err := e.store.Dispatches().GetActiveByItem(ctx, e.store.DBExecutor(), it.ID)
		require.Error(t, err, "no active dispatch after revoke")
		_ = d
	}
}

func TestBatch_CreateRejectsFaultAlreadyInBatch(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	teamID := e.seedTeam(ctx, 5, 10)
	f1 := e.seedFault(ctx, domain.SeverityCritical, 1)
	e.seedApprovedBatch(ctx, teamID, []string{f1}) // consumes f1 into in_batch

	// reusing f1 in another batch must fail
	_, _, err := e.batch.Create(ctx, CreateInput{PlanName: "p2", SupervisorID: "sup", FaultIDs: []string{f1}, SLAHours: 24})
	assert.ErrorIs(t, err, domain.ErrValidation)
}
