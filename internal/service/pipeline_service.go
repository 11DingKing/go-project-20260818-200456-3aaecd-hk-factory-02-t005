package service

import (
	"context"
	"fmt"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/pipeline"
	"github.com/jmspost/eqms/internal/store"
)

// PipelineService builds a batch snapshot from persisted state and delegates
// the multi-stage decision (current stage, next action, blocked reason) to the
// pure-domain pipeline engine. It is the resume-from-failed-stage coordinator:
// given a batch id it reads the persisted progress and reports the definitive
// next conclusion, so an operator or the scheduler knows exactly where to
// resume without re-running completed stages.
type PipelineService struct {
	store  store.Store
	engine pipeline.Pipeline
	logger logging.Logger
}

// NewPipelineService constructs a PipelineService over the given store.
func NewPipelineService(st store.Store, logger logging.Logger) *PipelineService {
	return &PipelineService{store: st, engine: pipeline.New(), logger: logger}
}

// PipelineView is the HTTP-facing projection of a pipeline plan together with
// the snapshot it was computed from, so callers can audit the decision inputs.
type PipelineView struct {
	BatchID     string         `json:"batch_id"`
	BatchStatus string         `json:"batch_status"`
	Current     string         `json:"current_stage"`
	Next        string         `json:"next_stage,omitempty"`
	Conclusion  string         `json:"conclusion"`
	Reason      string         `json:"reason"`
	Snapshot    map[string]int `json:"snapshot"`
}

// Plan computes the pipeline plan for a batch. It is reentrant: a batch whose
// stages are all done reports complete; a batch mid-stage reports the resume
// point; a paused or revoked batch reports a blocked/terminated conclusion.
func (s *PipelineService) Plan(ctx context.Context, batchID string) (*PipelineView, error) {
	exec := s.store.DBExecutor()
	batch, err := s.store.Batches().Get(ctx, exec, batchID)
	if err != nil {
		return nil, err
	}
	snap, err := s.snapshot(ctx, batch)
	if err != nil {
		return nil, err
	}
	plan := s.engine.Plan(snap)
	return &PipelineView{
		BatchID: batch.ID, BatchStatus: string(batch.Status),
		Current: string(plan.Current), Next: string(plan.Next),
		Conclusion: string(plan.Conclusion), Reason: plan.Reason,
		Snapshot: snapshotMap(snap),
	}, nil
}

// snapshot reads the item status distribution for a batch and assembles the
// aggregate the pipeline engine decides on.
func (s *PipelineService) snapshot(ctx context.Context, b *domain.RepairBatch) (pipeline.Snapshot, error) {
	exec := s.store.DBExecutor()
	snap := pipeline.Snapshot{BatchID: b.ID, BatchStatus: b.Status, TeamID: b.TeamID}
	for st, ptr := range itemStatusPtrs(&snap) {
		n, err := s.store.Items().CountByStatus(ctx, exec, b.ID, st)
		if err != nil {
			return pipeline.Snapshot{}, fmt.Errorf("count %s: %w", st, err)
		}
		*ptr = int(n)
	}
	snap.Total = snap.Pending + snap.Queued + snap.Dispatched + snap.Repairing +
		snap.RepairDone + snap.RepairFailed + snap.Accepting + snap.Accepted +
		snap.Rejected + snap.Closed
	return snap, nil
}

// itemStatusPtrs maps each item status to the snapshot field it accumulates so
// the count loop stays free of per-status switch boilerplate.
func itemStatusPtrs(s *pipeline.Snapshot) map[domain.ItemStatus]*int {
	return map[domain.ItemStatus]*int{
		domain.ItemPendingDispatch: &s.Pending, domain.ItemQueued: &s.Queued,
		domain.ItemDispatched: &s.Dispatched, domain.ItemRepairing: &s.Repairing,
		domain.ItemRepairDone: &s.RepairDone, domain.ItemRepairFailed: &s.RepairFailed,
		domain.ItemAccepting: &s.Accepting, domain.ItemAccepted: &s.Accepted,
		domain.ItemRejected: &s.Rejected, domain.ItemClosed: &s.Closed,
	}
}

func snapshotMap(s pipeline.Snapshot) map[string]int {
	return map[string]int{
		"total": s.Total, "pending": s.Pending, "queued": s.Queued,
		"dispatched": s.Dispatched, "repairing": s.Repairing,
		"repair_done": s.RepairDone, "repair_failed": s.RepairFailed,
		"accepting": s.Accepting, "accepted": s.Accepted,
		"rejected": s.Rejected, "closed": s.Closed,
	}
}
