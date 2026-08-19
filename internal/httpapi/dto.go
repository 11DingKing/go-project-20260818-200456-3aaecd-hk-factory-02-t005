package httpapi

import (
	"encoding/json"
	"net/http"

	"github.com/jmspost/eqms/internal/domain"
)

// writeJSON serializes v as JSON. It only reports a write failure to the logger;
// the caller has usually already set headers.
func writeJSON(w http.ResponseWriter, v any) {
	_ = json.NewEncoder(w).Encode(v)
}

func decodeJSON(r *http.Request, v any) error {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}

// --- Fault DTOs ---

type registerFaultRequest struct {
	DeviceID         string          `json:"device_id"`
	DeviceName       string          `json:"device_name"`
	DeviceType       string          `json:"device_type"`
	Severity         domain.Severity `json:"severity"`
	Description      string          `json:"description"`
	Location         string          `json:"location"`
	ReporterID       string          `json:"reporter_id"`
	RequiredAttempts int             `json:"required_attempts"`
}

type modifyFaultRequest struct {
	DeviceName       string          `json:"device_name"`
	DeviceType       string          `json:"device_type"`
	Description      string          `json:"description"`
	Location         string          `json:"location"`
	Severity         domain.Severity `json:"severity"`
	RequiredAttempts int             `json:"required_attempts"`
}

type faultResponse struct {
	ID               string             `json:"id"`
	DeviceID         string             `json:"device_id"`
	DeviceName       string             `json:"device_name"`
	DeviceType       string             `json:"device_type"`
	Severity         domain.Severity    `json:"severity"`
	Description      string             `json:"description"`
	Location         string             `json:"location"`
	ReporterID       string             `json:"reporter_id"`
	RequiredAttempts int                `json:"required_attempts"`
	Status           domain.FaultStatus `json:"status"`
	Version          int                `json:"version"`
	CreatedAt        string             `json:"created_at"`
	UpdatedAt        string             `json:"updated_at"`
}

func toFaultResponse(f *domain.Fault) faultResponse {
	return faultResponse{
		ID: f.ID, DeviceID: f.DeviceID, DeviceName: f.DeviceName, DeviceType: f.DeviceType,
		Severity: f.Severity, Description: f.Description, Location: f.Location,
		ReporterID: f.ReporterID, RequiredAttempts: f.RequiredAttempts, Status: f.Status,
		Version: f.Version, CreatedAt: f.CreatedAt.Format("2006-01-02T15:04:05Z07:00"),
		UpdatedAt: f.UpdatedAt.Format("2006-01-02T15:04:05Z07:00"),
	}
}

// --- Team DTOs ---

type registerTeamRequest struct {
	Name          string `json:"name"`
	DailyCapacity int    `json:"daily_capacity"`
	MaxQueue      int    `json:"max_queue"`
}

type teamResponse struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	DailyCapacity int    `json:"daily_capacity"`
	UsedToday     int    `json:"used_today"`
	CapacityDate  string `json:"capacity_date"`
	MaxQueue      int    `json:"max_queue"`
	Active        bool   `json:"active"`
	Version       int    `json:"version"`
}

func toTeamResponse(t *domain.RepairTeam) teamResponse {
	return teamResponse{
		ID: t.ID, Name: t.Name, DailyCapacity: t.DailyCapacity, UsedToday: t.UsedToday,
		CapacityDate: t.CapacityDate, MaxQueue: t.MaxQueue, Active: t.Active, Version: t.Version,
	}
}

// --- Batch DTOs ---

type createBatchRequest struct {
	PlanName     string   `json:"plan_name"`
	SupervisorID string   `json:"supervisor_id"`
	FaultIDs     []string `json:"fault_ids"`
	SLAHours     int      `json:"sla_hours"`
}

type reviewBatchRequest struct {
	SupervisorID string `json:"supervisor_id"`
	Approved     bool   `json:"approved"`
	TeamID       string `json:"team_id"`
	Priority     int    `json:"priority"`
	SLAHours     int    `json:"sla_hours"`
}

type batchResponse struct {
	ID           string             `json:"id"`
	PlanName     string             `json:"plan_name"`
	Status       domain.BatchStatus `json:"status"`
	SupervisorID string             `json:"supervisor_id"`
	TeamID       string             `json:"team_id"`
	Priority     int                `json:"priority"`
	SLAHours     int                `json:"sla_hours"`
	DeadlineAt   string             `json:"deadline_at,omitempty"`
	Paused       bool               `json:"paused"`
	Version      int                `json:"version"`
	CreatedAt    string             `json:"created_at"`
	UpdatedAt    string             `json:"updated_at"`
}

func toBatchResponse(b *domain.RepairBatch) batchResponse {
	resp := batchResponse{
		ID: b.ID, PlanName: b.PlanName, Status: b.Status, SupervisorID: b.SupervisorID,
		TeamID: b.TeamID, Priority: b.Priority, SLAHours: b.SLAHours, Paused: b.Paused,
		Version: b.Version, CreatedAt: b.CreatedAt.Format("2006-01-02T15:04:05Z07:00"),
		UpdatedAt: b.UpdatedAt.Format("2006-01-02T15:04:05Z07:00"),
	}
	if b.DeadlineAt != nil {
		resp.DeadlineAt = b.DeadlineAt.Format("2006-01-02T15:04:05Z07:00")
	}
	return resp
}

// --- Repair / Acceptance DTOs ---

type acceptRequest struct {
	InspectorID string `json:"inspector_id"`
	Passed      bool   `json:"passed"`
	Note        string `json:"note"`
}

type actorRequest struct {
	Actor string `json:"actor"`
}
