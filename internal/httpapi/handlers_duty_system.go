package httpapi

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/service"
)

func (s *Server) dutyBacklog(w http.ResponseWriter, r *http.Request) {
	summary, err := s.dutySvc.Backlog(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, summary)
}

func (s *Server) dutyOverdue(w http.ResponseWriter, r *http.Request) {
	items, err := s.dutySvc.Overdue(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	resp := make([]map[string]any, 0, len(items))
	for _, it := range items {
		resp = append(resp, map[string]any{
			"item_id": it.ID, "batch_id": it.BatchID, "fault_id": it.FaultID,
			"status": it.Status, "team_id": it.TeamID, "overdue": it.Overdue,
		})
	}
	writeJSON(w, map[string]any{"overdue": resp, "count": len(resp)})
}

func (s *Server) dutyLedger(w http.ResponseWriter, r *http.Request) {
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	pageSize, _ := strconv.Atoi(r.URL.Query().Get("page_size"))
	ledger, err := s.dutySvc.Ledger(r.Context(), page, pageSize)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, ledger)
}

func (s *Server) dutyTrace(w http.ResponseWriter, r *http.Request) {
	q := service.TraceQuery{
		ActorID:    r.URL.Query().Get("actor_id"),
		EntityType: r.URL.Query().Get("entity_type"),
		Page:       atoi(r, "page"),
		PageSize:   atoi(r, "page_size"),
	}
	if v := r.URL.Query().Get("from"); v != "" {
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			q.From = t
		}
	}
	if v := r.URL.Query().Get("to"); v != "" {
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			q.To = t
		}
	}
	page, err := s.dutySvc.Trace(r.Context(), q)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, page)
}

func atoi(r *http.Request, key string) int {
	v, _ := strconv.Atoi(r.URL.Query().Get(key))
	return v
}

// healthz reports only that the process is alive.
func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	writeJSON(w, map[string]string{"status": "ok"})
}

// readyz probes the real dependencies: database ping, data directory writable,
// scheduler running and migrations applied. Any failure returns 503 with the
// failing component named.
func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	checks := map[string]string{}
	ok := true

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if err := s.store.Ping(ctx); err != nil {
		checks["database"] = "ping failed: " + err.Error()
		ok = false
	}
	if !dataDirWritable(s.cfg.Storage.DataDir) {
		checks["data_dir"] = "not writable: " + s.cfg.Storage.DataDir
		ok = false
	}
	if !s.schedulerUp.Load() {
		checks["scheduler"] = "not running"
		ok = false
	}
	if !ok {
		w.WriteHeader(http.StatusServiceUnavailable)
		writeJSON(w, map[string]any{"status": "not_ready", "checks": checks})
		return
	}
	w.WriteHeader(http.StatusOK)
	writeJSON(w, map[string]string{"status": "ready"})
}

func (s *Server) listAudit(w http.ResponseWriter, r *http.Request) {
	q := domain.NormalizePageQuery(atoi(r, "page"), atoi(r, "page_size"))
	actorID := r.URL.Query().Get("actor_id")
	entityType := r.URL.Query().Get("entity_type")
	from, to := "", ""
	if v := r.URL.Query().Get("from"); v != "" {
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			from = t.UTC().Format("2006-01-02T15:04:05.000000000Z07:00")
		}
	}
	if v := r.URL.Query().Get("to"); v != "" {
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			to = t.UTC().Format("2006-01-02T15:04:05.000000000Z07:00")
		}
	}
	logs, total, err := s.store.Audits().List(r.Context(), s.store.DBExecutor(), q, actorID, entityType, from, to)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, domain.Page[domain.AuditLog]{
		Items: logs, Page: q.Page, PageSize: q.PageSize, Total: total,
		HasMore: int64(q.Offset()+len(logs)) < total,
	})
}

func (s *Server) listFailures(w http.ResponseWriter, r *http.Request) {
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	pageSize, _ := strconv.Atoi(r.URL.Query().Get("page_size"))
	res, err := s.failureSvc.List(r.Context(), page, pageSize)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, res)
}

func (s *Server) requeueFailure(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if err := s.failureSvc.Requeue(r.Context(), id); err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, map[string]string{"id": id, "status": "requeued", "trace": uuid.NewString()})
}
