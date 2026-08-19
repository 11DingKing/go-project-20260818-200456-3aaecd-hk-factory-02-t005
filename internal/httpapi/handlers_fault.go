package httpapi

import (
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"
	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/service"
)

func (s *Server) registerFault(w http.ResponseWriter, r *http.Request) {
	var req registerFaultRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, r, err)
		return
	}
	f, err := s.faultSvc.Register(r.Context(), service.RegisterInput{
		DeviceID: req.DeviceID, DeviceName: req.DeviceName, DeviceType: req.DeviceType,
		Severity: req.Severity, Description: req.Description, Location: req.Location,
		ReporterID: req.ReporterID, RequiredAttempts: req.RequiredAttempts,
	})
	if err != nil {
		writeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusCreated)
	writeJSON(w, toFaultResponse(f))
}

func (s *Server) modifyFault(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	var req modifyFaultRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, r, err)
		return
	}
	f, err := s.faultSvc.Modify(r.Context(), id, service.ModifyInput{
		DeviceName: req.DeviceName, DeviceType: req.DeviceType, Description: req.Description,
		Location: req.Location, Severity: req.Severity, RequiredAttempts: req.RequiredAttempts,
	})
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, toFaultResponse(f))
}

func (s *Server) getFault(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	f, err := s.faultSvc.Get(r.Context(), id)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, toFaultResponse(f))
}

func (s *Server) listFaults(w http.ResponseWriter, r *http.Request) {
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	pageSize, _ := strconv.Atoi(r.URL.Query().Get("page_size"))
	status := domain.FaultStatus(r.URL.Query().Get("status"))
	res, err := s.faultSvc.List(r.Context(), page, pageSize, status)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, res)
}

func (s *Server) registerTeam(w http.ResponseWriter, r *http.Request) {
	var req registerTeamRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, r, err)
		return
	}
	actor := r.URL.Query().Get("actor")
	if actor == "" {
		actor = "operator"
	}
	t, err := s.teamSvc.Register(r.Context(), service.TeamInput{
		Name: req.Name, DailyCapacity: req.DailyCapacity, MaxQueue: req.MaxQueue,
	}, actor)
	if err != nil {
		writeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusCreated)
	writeJSON(w, toTeamResponse(t))
}

func (s *Server) listTeams(w http.ResponseWriter, r *http.Request) {
	teams, err := s.teamSvc.List(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	resp := make([]teamResponse, 0, len(teams))
	for i := range teams {
		resp = append(resp, toTeamResponse(&teams[i]))
	}
	writeJSON(w, map[string]any{"teams": resp})
}

func (s *Server) getTeam(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	t, err := s.teamSvc.Get(r.Context(), id)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, toTeamResponse(t))
}
