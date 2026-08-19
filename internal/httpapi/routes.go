package httpapi

import (
	"net/http"

	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"
)

// routes builds the full HTTP route table. Each route carries real business
// semantics; there are no alias or placeholder routes.
func (s *Server) routes() http.Handler {
	r := chi.NewRouter()
	r.Use(chimw.RequestID)
	r.Use(recoveryMiddleware(s.logger))
	r.Use(loggingMiddleware(s.logger))
	r.Use(contentTypeMiddleware)

	r.Route("/api/v1", func(r chi.Router) {
		// faults
		r.Post("/faults", s.registerFault)
		r.Get("/faults", s.listFaults)
		r.Patch("/faults/{id}", s.modifyFault)
		r.Get("/faults/{id}", s.getFault)

		// repair teams
		r.Post("/teams", s.registerTeam)
		r.Get("/teams", s.listTeams)
		r.Get("/teams/{id}", s.getTeam)

		// batches / maintenance plans
		r.Post("/batches", s.createBatch)
		r.Get("/batches", s.listBatches)
		r.Get("/batches/{id}", s.getBatch)
		r.Post("/batches/{id}/review", s.reviewBatch)
		r.Post("/batches/{id}/dispatch", s.dispatchBatch)
		r.Post("/batches/{id}/repair", s.repairBatch)
		r.Post("/batches/{id}/pause", s.pauseBatch)
		r.Post("/batches/{id}/resume", s.resumeBatch)
		r.Post("/batches/{id}/revoke", s.revokeBatch)
		r.Get("/batches/{id}/pipeline", s.batchPipeline)

		// repair items
		r.Post("/items/{id}/accept", s.acceptItem)

		// duty room
		r.Get("/duty/backlog", s.dutyBacklog)
		r.Get("/duty/overdue", s.dutyOverdue)
		r.Get("/duty/ledger", s.dutyLedger)
		r.Get("/duty/trace", s.dutyTrace)

		// audit
		r.Get("/audit", s.listAudit)

		// permanent failures / dead letter
		r.Get("/permanent-failures", s.listFailures)
		r.Post("/permanent-failures/{id}/requeue", s.requeueFailure)

		// stream events (SSE + replay)
		r.Get("/events/stream", s.streamEvents)
		r.Get("/events/replay", s.replayEvents)
	})

	r.Get("/healthz", s.healthz)
	r.Get("/readyz", s.readyz)

	// chi returns 404 JSON for unmatched routes
	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusNotFound)
		writeJSON(w, errorResponse{Error: errorBody{Code: "not_found", Message: "route not found"}})
	})
	return r
}
