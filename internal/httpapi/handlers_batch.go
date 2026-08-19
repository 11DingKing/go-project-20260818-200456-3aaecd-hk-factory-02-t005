package httpapi

import (
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"
	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/service"
)

func (s *Server) createBatch(w http.ResponseWriter, r *http.Request) {
	var req createBatchRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, r, err)
		return
	}
	b, items, err := s.batchSvc.Create(r.Context(), service.CreateInput{
		PlanName: req.PlanName, SupervisorID: req.SupervisorID, FaultIDs: req.FaultIDs, SLAHours: req.SLAHours,
	})
	if err != nil {
		writeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusCreated)
	writeJSON(w, map[string]any{"batch": toBatchResponse(b), "item_count": len(items)})
}

func (s *Server) getBatch(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	b, items, err := s.batchSvc.Get(r.Context(), id)
	if err != nil {
		writeError(w, r, err)
		return
	}
	resp := make([]map[string]any, 0, len(items))
	for _, it := range items {
		resp = append(resp, map[string]any{
			"id": it.ID, "fault_id": it.FaultID, "status": it.Status,
			"team_id": it.TeamID, "repair_order": it.RepairOrder, "attempt_count": it.AttemptCount,
			"overdue": it.Overdue, "version": it.Version,
		})
	}
	writeJSON(w, map[string]any{"batch": toBatchResponse(b), "items": resp})
}

func (s *Server) listBatches(w http.ResponseWriter, r *http.Request) {
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	pageSize, _ := strconv.Atoi(r.URL.Query().Get("page_size"))
	status := domain.BatchStatus(r.URL.Query().Get("status"))
	res, err := s.batchSvc.List(r.Context(), page, pageSize, status)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, res)
}

func (s *Server) reviewBatch(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	var req reviewBatchRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, r, err)
		return
	}
	b, err := s.batchSvc.Review(r.Context(), id, service.ReviewInput{
		SupervisorID: req.SupervisorID, Approved: req.Approved, TeamID: req.TeamID,
		Priority: req.Priority, SLAHours: req.SLAHours,
	})
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, toBatchResponse(b))
}

func (s *Server) dispatchBatch(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	actor := r.URL.Query().Get("actor")
	if actor == "" {
		actor = "dispatcher"
	}
	res, err := s.dispatchSvc.Dispatch(r.Context(), id, actor)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, res)
}

func (s *Server) repairBatch(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	actor := r.URL.Query().Get("actor")
	if actor == "" {
		actor = "repair_team"
	}
	res, err := s.repairSvc.ExecuteRepair(r.Context(), id, actor)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, res)
}

func (s *Server) pauseBatch(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	actor := r.URL.Query().Get("actor")
	if actor == "" {
		actor = "supervisor"
	}
	b, err := s.batchSvc.Pause(r.Context(), id, actor)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, toBatchResponse(b))
}

func (s *Server) resumeBatch(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	actor := r.URL.Query().Get("actor")
	if actor == "" {
		actor = "supervisor"
	}
	b, err := s.batchSvc.Resume(r.Context(), id, actor)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, toBatchResponse(b))
}

func (s *Server) revokeBatch(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	actor := r.URL.Query().Get("actor")
	if actor == "" {
		actor = "supervisor"
	}
	b, err := s.batchSvc.Revoke(r.Context(), id, actor)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, toBatchResponse(b))
}

func (s *Server) acceptItem(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	var req acceptRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, r, err)
		return
	}
	item, closed, err := s.acceptSvc.Accept(r.Context(), id, service.AcceptInput{
		InspectorID: req.InspectorID, Passed: req.Passed, Note: req.Note,
	})
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, map[string]any{
		"item_id": item.ID, "status": item.Status, "batch_closed": closed, "version": item.Version,
	})
}

// batchPipeline returns the multi-stage pipeline plan for a batch: the current
// stage, the next runnable stage and a definitive conclusion (proceed, complete,
// blocked or terminated). It lets the duty room resume a batch from the exact
// stage it stalled at, with the snapshot inputs audited alongside.
func (s *Server) batchPipeline(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	view, err := s.pipelineSvc.Plan(r.Context(), id)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, view)
}
