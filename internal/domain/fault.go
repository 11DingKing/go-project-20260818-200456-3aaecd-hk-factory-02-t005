package domain

import "time"

// Severity ranks operational impact. Higher value means heavier impact.
type Severity string

const (
	SeverityCritical Severity = "critical"
	SeverityMajor    Severity = "major"
	SeverityMinor    Severity = "minor"
)

// SeverityRank maps a severity to a comparable integer used for backlog ordering.
// Critical faults block operations most and must be served first.
func SeverityRank(s Severity) int {
	switch s {
	case SeverityCritical:
		return 3
	case SeverityMajor:
		return 2
	case SeverityMinor:
		return 1
	default:
		return 0
	}
}

// FaultStatus tracks a registered fault through the closure lifecycle.
type FaultStatus string

const (
	FaultStatusRegistered FaultStatus = "registered"
	FaultStatusInBatch    FaultStatus = "in_batch"
	FaultStatusClosed     FaultStatus = "closed"
)

// Fault is a device defect registered by a maintenance inspector.
type Fault struct {
	ID               string
	DeviceID         string
	DeviceName       string
	DeviceType       string
	Severity         Severity
	Description      string
	Location         string
	ReporterID       string
	RequiredAttempts int
	Status           FaultStatus
	Version          int
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// Validate checks the fault for internal consistency before persistence.
func (f *Fault) Validate() error {
	if f.DeviceID == "" {
		return &ValidationError{Field: "device_id", Message: "required"}
	}
	if f.DeviceName == "" {
		return &ValidationError{Field: "device_name", Message: "required"}
	}
	if f.ReporterID == "" {
		return &ValidationError{Field: "reporter_id", Message: "required"}
	}
	if f.Description == "" {
		return &ValidationError{Field: "description", Message: "required"}
	}
	if f.Severity != SeverityCritical && f.Severity != SeverityMajor && f.Severity != SeverityMinor {
		return &ValidationError{Field: "severity", Message: "must be critical, major or minor"}
	}
	if f.RequiredAttempts < 1 {
		return &ValidationError{Field: "required_attempts", Message: "must be at least 1"}
	}
	return nil
}

// ApplyModification merges editable fields from a patch onto the fault.
func (f *Fault) ApplyModification(deviceName, deviceType, description, location string, severity Severity, requiredAttempts int) {
	if deviceName != "" {
		f.DeviceName = deviceName
	}
	if deviceType != "" {
		f.DeviceType = deviceType
	}
	if description != "" {
		f.Description = description
	}
	if location != "" {
		f.Location = location
	}
	if severity != "" {
		f.Severity = severity
	}
	if requiredAttempts > 0 {
		f.RequiredAttempts = requiredAttempts
	}
}
