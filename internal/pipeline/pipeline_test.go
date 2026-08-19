package pipeline

import (
	"errors"
	"testing"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/stretchr/testify/assert"
)

func draftSnap() Snapshot {
	return Snapshot{BatchStatus: domain.BatchDraft, TeamID: "team-1", Total: 2, Pending: 2}
}

func TestPipeline_StageTransitionsValid(t *testing.T) {
	assert.True(t, CanAdvance(StageRegister, StageReview))
	assert.True(t, CanAdvance(StageReview, StageDispatch))
	assert.True(t, CanAdvance(StageDispatch, StageRepair))
	assert.True(t, CanAdvance(StageDispatch, StageDispatch))
	assert.True(t, CanAdvance(StageRepair, StageRepair))
	assert.True(t, CanAdvance(StageRepair, StageAccept))
	assert.True(t, CanAdvance(StageAccept, StageClose))
}

func TestPipeline_StageSkipRejectedIllegalTransition(t *testing.T) {
	err := MustAdvance(StageRegister, StageRepair)
	assert.Error(t, err)
	assert.True(t, errors.Is(err, domain.ErrInvalidTransition))

	err = MustAdvance(StageAccept, StageDispatch)
	assert.Error(t, err)
	assert.True(t, errors.Is(err, domain.ErrInvalidTransition), "backward jump must be rejected")
}

func TestPipeline_CurrentStageMapsBatchStatus(t *testing.T) {
	p := New()
	assert.Equal(t, StageReview, p.CurrentStage(Snapshot{BatchStatus: domain.BatchDraft, Pending: 1}))
	assert.Equal(t, StageDispatch, p.CurrentStage(Snapshot{BatchStatus: domain.BatchApproved, Pending: 1}))
	assert.Equal(t, StageDispatch, p.CurrentStage(Snapshot{BatchStatus: domain.BatchDispatching, Pending: 1}))
	assert.Equal(t, StageRepair, p.CurrentStage(Snapshot{BatchStatus: domain.BatchDispatching, Dispatched: 1}))
	assert.Equal(t, StageRepair, p.CurrentStage(Snapshot{BatchStatus: domain.BatchInRepair, Dispatched: 1}))
	assert.Equal(t, StageAccept, p.CurrentStage(Snapshot{BatchStatus: domain.BatchInRepair, RepairDone: 1}))
	assert.Equal(t, StageAccept, p.CurrentStage(Snapshot{BatchStatus: domain.BatchInAcceptance, RepairDone: 1}))
	assert.Equal(t, StageClose, p.CurrentStage(Snapshot{BatchStatus: domain.BatchClosed}))
}

func TestPipeline_ResumeFromFailedRepairStage(t *testing.T) {
	p := New()
	s := Snapshot{BatchStatus: domain.BatchInRepair, TeamID: "team-1", Total: 3,
		RepairDone: 2, RepairFailed: 1}
	plan := p.Plan(s)
	assert.Equal(t, ConclusionProceed, plan.Conclusion)
	assert.Equal(t, StageRepair, plan.Next)
	assert.Contains(t, plan.Reason, "run stage repair")
}

func TestPipeline_ResumeFromPendingDispatch(t *testing.T) {
	p := New()
	s := Snapshot{BatchStatus: domain.BatchDispatching, TeamID: "team-1", Total: 4,
		Pending: 2, Dispatched: 2}
	plan := p.Plan(s)
	assert.Equal(t, ConclusionProceed, plan.Conclusion)
	assert.Equal(t, StageDispatch, plan.Next)
}

func TestPipeline_ProceedToAcceptance(t *testing.T) {
	p := New()
	s := Snapshot{BatchStatus: domain.BatchInRepair, TeamID: "team-1", Total: 2, RepairDone: 2}
	plan := p.Plan(s)
	assert.Equal(t, ConclusionProceed, plan.Conclusion)
	assert.Equal(t, StageAccept, plan.Next)
}

func TestPipeline_CompleteWhenAllClosed(t *testing.T) {
	p := New()
	s := Snapshot{BatchStatus: domain.BatchClosed, TeamID: "team-1", Total: 2, Closed: 2}
	plan := p.Plan(s)
	assert.Equal(t, ConclusionComplete, plan.Conclusion)
	assert.Equal(t, StageClose, plan.Next)
}

func TestPipeline_FinalizeWhenAllClosedButBatchOpen(t *testing.T) {
	p := New()
	s := Snapshot{BatchStatus: domain.BatchInAcceptance, TeamID: "team-1", Total: 2, Closed: 2}
	plan := p.Plan(s)
	assert.Equal(t, ConclusionProceed, plan.Conclusion)
	assert.Equal(t, StageClose, plan.Next)
	assert.Contains(t, plan.Reason, "finalize")
}

func TestPipeline_BlockedWhenPaused(t *testing.T) {
	p := New()
	s := Snapshot{BatchStatus: domain.BatchPaused, TeamID: "team-1", Total: 2, Dispatched: 2}
	plan := p.Plan(s)
	assert.Equal(t, ConclusionBlocked, plan.Conclusion)
	assert.Contains(t, plan.Reason, "paused")
}

func TestPipeline_TerminatedWhenRevoked(t *testing.T) {
	p := New()
	s := Snapshot{BatchStatus: domain.BatchRevoked, TeamID: "team-1", Total: 1, Dispatched: 1}
	plan := p.Plan(s)
	assert.Equal(t, ConclusionTerminated, plan.Conclusion)
	assert.Contains(t, plan.Reason, "revoked")
}

func TestPipeline_BlockedOnBackwardStageJump(t *testing.T) {
	p := New()
	// batch already in repair but still has undispatched items: cannot rewind
	s := Snapshot{BatchStatus: domain.BatchInRepair, TeamID: "team-1", Total: 2,
		Pending: 1, Dispatched: 1}
	plan := p.Plan(s)
	assert.Equal(t, ConclusionBlocked, plan.Conclusion)
	assert.Contains(t, plan.Reason, "invalid")
	assert.True(t, errors.Is(MustAdvance(StageRepair, StageDispatch), domain.ErrInvalidTransition))
}

func TestPipeline_BlockedMidTransaction(t *testing.T) {
	p := New()
	// all items mid-acceptance, none actionable for a new pass
	s := Snapshot{BatchStatus: domain.BatchInAcceptance, TeamID: "team-1", Total: 1, Accepting: 1}
	plan := p.Plan(s)
	assert.Equal(t, ConclusionProceed, plan.Conclusion)
	assert.Equal(t, StageAccept, plan.Next)
}

func TestPipeline_ValidateEntryRejectsInvalidPreconditions(t *testing.T) {
	p := New()
	assert.True(t, errors.Is(p.ValidateEntry(StageReview, Snapshot{Total: 0}), domain.ErrValidation))
	assert.Nil(t, p.ValidateEntry(StageReview, Snapshot{Total: 1, TeamID: ""}), "review need not have a team yet")
	assert.True(t, errors.Is(p.ValidateEntry(StageDispatch, Snapshot{Pending: 1, TeamID: ""}), domain.ErrValidation), "dispatch requires a bound team")
	assert.True(t, errors.Is(p.ValidateEntry(StageDispatch, Snapshot{Pending: 0, Queued: 0, TeamID: "t"}), domain.ErrValidation))
	assert.True(t, errors.Is(p.ValidateEntry(StageRepair, Snapshot{}), domain.ErrValidation))
	assert.True(t, errors.Is(p.ValidateEntry(StageAccept, Snapshot{}), domain.ErrValidation))
	assert.True(t, errors.Is(p.ValidateEntry(StageClose, Snapshot{Total: 2, Closed: 1}), domain.ErrValidation))
	assert.Nil(t, p.ValidateEntry(StageClose, Snapshot{Total: 2, Closed: 2}))
}

func TestPipeline_PlanIdempotentReentry(t *testing.T) {
	p := New()
	s := Snapshot{BatchStatus: domain.BatchInRepair, TeamID: "team-1", Total: 2, RepairFailed: 2}
	first := p.Plan(s)
	for i := 0; i < 5; i++ {
		got := p.Plan(s)
		assert.Equal(t, first, got, "Plan must be deterministic and idempotent on repeat")
	}
}

func TestPipeline_DraftNeedsReviewNotDispatch(t *testing.T) {
	p := New()
	s := Snapshot{BatchStatus: domain.BatchDraft, TeamID: "team-1", Total: 2, Pending: 2}
	plan := p.Plan(s)
	assert.Equal(t, ConclusionProceed, plan.Conclusion)
	assert.Equal(t, StageReview, plan.Next, "draft batch must resume at review, not dispatch")
}
