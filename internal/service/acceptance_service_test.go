package service

import (
	"context"
	"testing"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dispatchedRepairedBatch sets up a batch whose items have all reached repair_done.
func dispatchedRepairedBatch(t *testing.T, e *testEnv, n int) (string, []domain.RepairItem) {
	attempts := make([]int, n)
	sevs := make([]domain.Severity, n)
	for i := range attempts {
		attempts[i] = 1
		sevs[i] = domain.SeverityMajor
	}
	batchID, items := dispatchedBatch(t, e, attempts, sevs)
	_, err := e.repair.ExecuteRepair(context.Background(), batchID, "team")
	require.NoError(t, err)
	return batchID, items
}

func TestAcceptance_AcceptAllClosesBatchTransactionCommit(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	batchID, items := dispatchedRepairedBatch(t, e, 3)

	for _, it := range items {
		_, closed, err := e.accept.Accept(ctx, it.ID, AcceptInput{InspectorID: "qc", Passed: true, Note: "ok"})
		require.NoError(t, err)
		if it.ID == items[len(items)-1].ID {
			assert.True(t, closed, "last acceptance closes the batch in the same tx")
		}
	}

	b, _ := e.store.Batches().Get(ctx, e.store.DBExecutor(), batchID)
	assert.Equal(t, domain.BatchClosed, b.Status)
	for _, it := range items {
		got, _ := e.store.Items().Get(ctx, e.store.DBExecutor(), it.ID)
		assert.Equal(t, domain.ItemClosed, got.Status)
		f, _ := e.store.Faults().Get(ctx, e.store.DBExecutor(), it.FaultID)
		assert.Equal(t, domain.FaultStatusClosed, f.Status, "fault closed on batch closure")
	}
}

func TestAcceptance_RejectReturnsItemToRepair(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	batchID, items := dispatchedRepairedBatch(t, e, 2)

	_, closed, err := e.accept.Accept(ctx, items[0].ID, AcceptInput{InspectorID: "qc", Passed: true})
	require.NoError(t, err)
	assert.False(t, closed)

	// reject the second: item -> rejected, batch -> in_repair
	_, closed, err = e.accept.Accept(ctx, items[1].ID, AcceptInput{InspectorID: "qc", Passed: false, Note: "still stuck"})
	require.NoError(t, err)
	assert.False(t, closed)

	got, _ := e.store.Items().Get(ctx, e.store.DBExecutor(), items[1].ID)
	assert.Equal(t, domain.ItemRejected, got.Status)

	b, _ := e.store.Batches().Get(ctx, e.store.DBExecutor(), batchID)
	assert.Equal(t, domain.BatchInRepair, b.Status, "batch reverts to repair on rejection")
}

func TestAcceptance_RejectsIllegalAcceptNotDone(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	batchID, items := dispatchedBatch(t, e,
		[]int{1}, []domain.Severity{domain.SeverityCritical})
	// item still dispatched, not repair_done
	_, _, err := e.accept.Accept(ctx, items[0].ID, AcceptInput{InspectorID: "qc", Passed: true})
	assert.ErrorIs(t, err, domain.ErrInvalidTransition)
	_ = batchID
}

func TestAcceptance_IdempotentDuplicateAccept(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	batchID, items := dispatchedRepairedBatch(t, e, 1)

	_, _, err := e.accept.Accept(ctx, items[0].ID, AcceptInput{InspectorID: "qc", Passed: true})
	require.NoError(t, err)
	// accepting an already-accepted (now closed) item is rejected clearly
	_, _, err = e.accept.Accept(ctx, items[0].ID, AcceptInput{InspectorID: "qc", Passed: true})
	assert.ErrorIs(t, err, domain.ErrAlreadyClosed)
	_ = batchID
}

func TestAcceptance_PartialAcceptedNotClosed(t *testing.T) {
	ctx := context.Background()
	e := newTestEnv(t)
	batchID, items := dispatchedRepairedBatch(t, e, 3)
	_, closed, err := e.accept.Accept(ctx, items[0].ID, AcceptInput{InspectorID: "qc", Passed: true})
	require.NoError(t, err)
	assert.False(t, closed, "batch not closed until all items accepted")
	b, _ := e.store.Batches().Get(ctx, e.store.DBExecutor(), batchID)
	assert.Equal(t, domain.BatchInAcceptance, b.Status)
}
