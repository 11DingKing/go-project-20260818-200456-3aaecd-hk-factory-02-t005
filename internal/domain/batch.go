package domain

import "time"

// BatchStatus is the lifecycle state of a repair batch (maintenance plan).
type BatchStatus string

const (
	BatchDraft        BatchStatus = "draft"
	BatchApproved     BatchStatus = "approved"
	BatchDispatching  BatchStatus = "dispatching"
	BatchInRepair     BatchStatus = "in_repair"
	BatchInAcceptance BatchStatus = "in_acceptance"
	BatchPaused       BatchStatus = "paused"
	BatchClosed       BatchStatus = "closed"
	BatchRevoked      BatchStatus = "revoked"
)

// RepairBatch is a supervisor-approved maintenance plan covering multiple
// devices and repair items, assigned to one repair team.
type RepairBatch struct {
	ID           string
	PlanName     string
	Status       BatchStatus
	SupervisorID string
	TeamID       string
	Priority     int
	SLAHours     int
	DeadlineAt   *time.Time
	Paused       bool
	Version      int
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// Validate checks batch invariants.
func (b *RepairBatch) Validate() error {
	if b.PlanName == "" {
		return &ValidationError{Field: "plan_name", Message: "required"}
	}
	if b.SupervisorID == "" {
		return &ValidationError{Field: "supervisor_id", Message: "required"}
	}
	if b.SLAHours < 1 {
		return &ValidationError{Field: "sla_hours", Message: "must be at least 1"}
	}
	return nil
}

// ComputeDeadline returns the SLA deadline from createdAt plus slaHours.
func (b *RepairBatch) ComputeDeadline(clock Clock) *time.Time {
	if b.SLAHours <= 0 {
		return nil
	}
	d := b.CreatedAt.Add(time.Duration(b.SLAHours) * time.Hour)
	return &d
}

// DispatchStatus tracks a dispatch record (active or revoked).
type DispatchStatus string

const (
	DispatchActive  DispatchStatus = "active"
	DispatchRevoked DispatchStatus = "revoked"
)

// Dispatch links a repair item to the team it was dispatched to.
type Dispatch struct {
	ID           string
	ItemID       string
	TeamID       string
	BatchID      string
	Status       DispatchStatus
	DispatchedAt time.Time
	RevokedAt    *time.Time
	Version      int
	CreatedAt    time.Time
}
