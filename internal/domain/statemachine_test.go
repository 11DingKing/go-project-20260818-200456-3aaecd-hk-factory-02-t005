package domain

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestBatchTransitions_Valid(t *testing.T) {
	cases := []struct{ from, to BatchStatus }{
		{BatchDraft, BatchApproved},
		{BatchDraft, BatchRevoked},
		{BatchApproved, BatchDispatching},
		{BatchDispatching, BatchInRepair},
		{BatchInRepair, BatchInAcceptance},
		{BatchInAcceptance, BatchClosed},
		{BatchInAcceptance, BatchInRepair},
		{BatchInRepair, BatchPaused},
		{BatchPaused, BatchInRepair},
	}
	for _, c := range cases {
		assert.True(t, CanTransitionBatch(c.from, c.to), "expected %s -> %s allowed", c.from, c.to)
	}
}

func TestBatchTransitions_InvalidTransitionRejected(t *testing.T) {
	cases := []struct{ from, to BatchStatus }{
		{BatchDraft, BatchInRepair},
		{BatchApproved, BatchClosed},
		{BatchClosed, BatchInRepair},
		{BatchRevoked, BatchApproved},
		{BatchInAcceptance, BatchApproved},
		{BatchPaused, BatchApproved},
	}
	for _, c := range cases {
		assert.False(t, CanTransitionBatch(c.from, c.to), "expected %s -> %s rejected", c.from, c.to)
	}
}

func TestItemTransitions_Valid(t *testing.T) {
	cases := []struct{ from, to ItemStatus }{
		{ItemPendingDispatch, ItemQueued},
		{ItemQueued, ItemDispatched},
		{ItemDispatched, ItemRepairing},
		{ItemRepairing, ItemRepairDone},
		{ItemRepairing, ItemRepairFailed},
		{ItemRepairDone, ItemAccepting},
		{ItemAccepting, ItemAccepted},
		{ItemAccepted, ItemClosed},
		{ItemRejected, ItemDispatched},
		{ItemRepairFailed, ItemRepairing},
	}
	for _, c := range cases {
		assert.True(t, CanTransitionItem(c.from, c.to), "expected %s -> %s allowed", c.from, c.to)
	}
}

func TestItemTransitions_IllegalTransitionReject(t *testing.T) {
	cases := []struct{ from, to ItemStatus }{
		{ItemClosed, ItemRepairing},
		{ItemAccepted, ItemRepairing},
		{ItemPendingDispatch, ItemClosed},
		{ItemQueued, ItemClosed},
		{ItemRepairDone, ItemDispatched},
	}
	for _, c := range cases {
		assert.False(t, CanTransitionItem(c.from, c.to), "expected %s -> %s rejected", c.from, c.to)
	}
}

func TestMustTransitionBatch_ReturnsTransitionError(t *testing.T) {
	b := &RepairBatch{Status: BatchClosed}
	err := MustTransitionBatch(b, BatchInRepair)
	assert.Error(t, err)
	assert.ErrorIs(t, err, ErrInvalidTransition)
	var te *TransitionError
	assert.ErrorAs(t, err, &te)
	assert.Equal(t, "batch", te.Kind)
}

func TestMustTransitionItem_RejectsIllegal(t *testing.T) {
	it := &RepairItem{Status: ItemClosed}
	err := MustTransitionItem(it, ItemRepairing)
	assert.Error(t, err)
	assert.ErrorIs(t, err, ErrInvalidTransition)
}

func TestSeverityRank_OrdersByOperationalImpact(t *testing.T) {
	assert.Greater(t, SeverityRank(SeverityCritical), SeverityRank(SeverityMajor))
	assert.Greater(t, SeverityRank(SeverityMajor), SeverityRank(SeverityMinor))
}

func TestFaultValidate_RejectsInvalidInput(t *testing.T) {
	f := &Fault{DeviceID: "d1", DeviceName: "sensor-A", ReporterID: "r1", Description: "x", Severity: "bogus"}
	err := f.Validate()
	assert.Error(t, err)
	assert.ErrorIs(t, err, ErrValidation)
	var ve *ValidationError
	assert.ErrorAs(t, err, &ve)
	assert.Equal(t, "severity", ve.Field)
}

func TestFaultValidate_RejectsMissingFields(t *testing.T) {
	f := &Fault{Severity: SeverityMinor}
	err := f.Validate()
	assert.Error(t, err)
	assert.ErrorIs(t, err, ErrValidation)
}

func TestPageQuery_OffsetBoundary(t *testing.T) {
	q := NormalizePageQuery(0, 0)
	assert.Equal(t, 1, q.Page)
	assert.Equal(t, 20, q.PageSize)
	assert.Equal(t, 0, q.Offset())

	q2 := NormalizePageQuery(3, 10)
	assert.Equal(t, 20, q2.Offset())

	q3 := NormalizePageQuery(1, 500)
	assert.Equal(t, 100, q3.PageSize)
}

func TestConflictError_UnwrapsToConflict(t *testing.T) {
	ce := &ConflictError{Entity: "fault", CurrentVersion: 3}
	assert.ErrorIs(t, ce, ErrConflict)
}

func TestValidationError_UnwrapsToValidation(t *testing.T) {
	ve := &ValidationError{Field: "x", Message: "bad"}
	assert.ErrorIs(t, ve, ErrValidation)
}

func TestFakeClock_Advance(t *testing.T) {
	c := NewFakeClock(testBaseTime())
	assert.Equal(t, testBaseTime(), c.Now())
	c.Advance(5e9)
	assert.Equal(t, testBaseTime().Add(5e9), c.Now())
}

func testBaseTime() time.Time {
	t, _ := time.Parse(time.RFC3339, "2026-08-19T08:00:00Z")
	return t
}
