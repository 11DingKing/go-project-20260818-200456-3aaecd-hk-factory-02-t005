// Package pipeline models the repair-closure lifecycle as an explicit
// multi-stage processing pipeline. Each batch progresses through the ordered
// stages register -> review -> dispatch -> repair -> accept -> close. Stages
// carry per-stage input preconditions (ValidateEntry), are reentrant (a stage
// whose work is already done is a no-op), and a batch that failed mid-stage can
// be resumed at that stage via Plan. The package depends only on the domain,
// so the decision logic is pure and fully unit-testable without a database.
package pipeline

import (
	"fmt"

	"github.com/jmspost/eqms/internal/domain"
)

// Stage names a phase of the repair-closure pipeline.
type Stage string

const (
	StageRegister Stage = "register"
	StageReview   Stage = "review"
	StageDispatch Stage = "dispatch"
	StageRepair   Stage = "repair"
	StageAccept   Stage = "accept"
	StageClose    Stage = "close"
)

// stageOrder is the canonical ordered sequence of pipeline stages.
var stageOrder = []Stage{StageRegister, StageReview, StageDispatch, StageRepair, StageAccept, StageClose}

// stageTransitions is the explicit stage transition table. A stage may advance
// to its successor; the reentrant stages (dispatch, repair, accept) may also
// remain on themselves while work remains. Any move not listed is illegal and
// rejected, so a batch cannot skip a stage (e.g. register straight to repair)
// nor move a stage backwards.
var stageTransitions = map[Stage][]Stage{
	StageRegister: {StageReview},
	StageReview:   {StageDispatch},
	StageDispatch: {StageDispatch, StageRepair},
	StageRepair:   {StageRepair, StageAccept},
	StageAccept:   {StageAccept, StageClose},
	StageClose:    {},
}

// CanAdvance reports whether stage from may move to stage to according to the
// explicit transition table. Skips and backward moves are rejected.
func CanAdvance(from, to Stage) bool {
	for _, s := range stageTransitions[from] {
		if s == to {
			return true
		}
	}
	return false
}

// MustAdvance returns an invalid-transition error when the stage move is not
// allowed by the transition table. The error wraps domain.ErrInvalidTransition
// so upper layers detect it with errors.Is.
func MustAdvance(from, to Stage) error {
	if !CanAdvance(from, to) {
		return fmt.Errorf("pipeline stage %s -> %s: %w", from, to, domain.ErrInvalidTransition)
	}
	return nil
}

// Snapshot is the aggregate batch state a pipeline decision is computed from.
// It is built by the orchestration layer from the persisted batch and its item
// status distribution; the pipeline engine itself depends only on the domain.
type Snapshot struct {
	BatchID      string
	BatchStatus  domain.BatchStatus
	TeamID       string
	Total        int
	Pending      int
	Queued       int
	Dispatched   int
	Repairing    int
	RepairDone   int
	RepairFailed int
	Accepting    int
	Accepted     int
	Rejected     int
	Closed       int
}

// Open reports how many items are still unsettled (not closed).
func (s Snapshot) Open() int { return s.Total - s.Closed }

// Conclusion is the definitive outcome of a pipeline plan.
type Conclusion string

const (
	ConclusionProceed    Conclusion = "proceed"
	ConclusionComplete   Conclusion = "complete"
	ConclusionBlocked    Conclusion = "blocked"
	ConclusionTerminated Conclusion = "terminated"
)

// Plan is the pipeline decision for a batch snapshot.
type Plan struct {
	Current    Stage
	Next       Stage
	Conclusion Conclusion
	Reason     string
}

// Pipeline is the stateless multi-stage decision engine.
type Pipeline struct{}

// New returns the default pipeline decision engine.
func New() Pipeline { return Pipeline{} }

// CurrentStage returns the stage the batch should act on next, derived from the
// batch status and the item-level distribution. The one-shot setup stages
// (register completes at batch creation, review at approval) are collapsed.
func (Pipeline) CurrentStage(s Snapshot) Stage {
	switch s.BatchStatus {
	case domain.BatchDraft:
		return StageReview
	case domain.BatchApproved:
		return StageDispatch
	case domain.BatchDispatching:
		if s.Pending > 0 || s.Queued > 0 {
			return StageDispatch
		}
		return StageRepair
	case domain.BatchInRepair:
		if s.Dispatched > 0 || s.RepairFailed > 0 || s.Repairing > 0 {
			return StageRepair
		}
		return StageAccept
	case domain.BatchInAcceptance:
		return StageAccept
	case domain.BatchClosed:
		return StageClose
	}
	return StageClose
}

// ValidateEntry checks the input preconditions for entering a stage. It is the
// reentrancy guard: entering a stage whose preconditions no longer hold (work
// already done) is rejected with a wrapped validation error.
func (Pipeline) ValidateEntry(stage Stage, s Snapshot) error {
	switch stage {
	case StageRegister, StageReview:
		if s.Total == 0 {
			return fmt.Errorf("stage %s: batch has no items: %w", stage, domain.ErrValidation)
		}
	case StageDispatch:
		if s.TeamID == "" {
			return fmt.Errorf("stage dispatch: batch has no bound team: %w", domain.ErrValidation)
		}
		if s.Pending == 0 && s.Queued == 0 {
			return fmt.Errorf("stage dispatch: no pending or queued items: %w", domain.ErrValidation)
		}
	case StageRepair:
		if s.Dispatched == 0 && s.RepairFailed == 0 && s.Repairing == 0 {
			return fmt.Errorf("stage repair: no items to repair: %w", domain.ErrValidation)
		}
	case StageAccept:
		if s.RepairDone == 0 && s.Accepting == 0 {
			return fmt.Errorf("stage accept: no items ready for acceptance: %w", domain.ErrValidation)
		}
	case StageClose:
		if s.Open() > 0 {
			return fmt.Errorf("stage close: %d items still open: %w", s.Open(), domain.ErrValidation)
		}
	}
	return nil
}

// runnable reports whether a stage still has work to do for the snapshot.
func (Pipeline) runnable(stage Stage, s Snapshot) bool {
	switch stage {
	case StageReview:
		return s.BatchStatus == domain.BatchDraft
	case StageDispatch:
		return s.Pending > 0 || s.Queued > 0
	case StageRepair:
		return s.Dispatched > 0 || s.RepairFailed > 0 || s.Repairing > 0
	case StageAccept:
		return s.RepairDone > 0 || s.Accepting > 0
	case StageClose:
		return s.Open() == 0 && s.Total > 0
	}
	return false
}

// Plan computes the next action for a batch and returns a definitive conclusion.
// This is the resume-from-failed-stage entry point: given the persisted
// snapshot, it reports which stage to run next, or whether the batch is
// complete, blocked (paused or a precondition unmet) or terminated (revoked).
func (p Pipeline) Plan(s Snapshot) Plan {
	current := p.CurrentStage(s)
	switch s.BatchStatus {
	case domain.BatchRevoked:
		return Plan{Current: current, Conclusion: ConclusionTerminated, Reason: "batch revoked; no further stages"}
	case domain.BatchPaused:
		return Plan{Current: current, Conclusion: ConclusionBlocked, Reason: "batch paused; resume before running stages"}
	case domain.BatchClosed:
		return Plan{Current: StageClose, Next: StageClose, Conclusion: ConclusionComplete, Reason: "batch already closed"}
	}
	if s.Total > 0 && s.Closed == s.Total {
		return Plan{Current: StageAccept, Next: StageClose, Conclusion: ConclusionProceed, Reason: "all items closed; finalize batch"}
	}
	for _, st := range stageOrder {
		if !p.runnable(st, s) {
			continue
		}
		if err := p.ValidateEntry(st, s); err != nil {
			return Plan{Current: current, Next: st, Conclusion: ConclusionBlocked, Reason: err.Error()}
		}
		if st != current {
			if err := MustAdvance(current, st); err != nil {
				return Plan{Current: current, Next: st, Conclusion: ConclusionBlocked, Reason: err.Error()}
			}
		}
		return Plan{Current: current, Next: st, Conclusion: ConclusionProceed, Reason: "run stage " + string(st)}
	}
	return Plan{Current: current, Conclusion: ConclusionBlocked, Reason: "no runnable stage; items likely mid-transaction"}
}
