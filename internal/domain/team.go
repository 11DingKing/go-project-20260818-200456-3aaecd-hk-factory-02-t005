package domain

import "time"

// RepairTeam executes maintenance items and has a daily dispatch capacity.
type RepairTeam struct {
	ID            string
	Name          string
	DailyCapacity int
	UsedToday     int
	CapacityDate  string
	MaxQueue      int
	Active        bool
	Version       int
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// RemainingCapacity reports how many more items the team can take today.
func (t *RepairTeam) RemainingCapacity() int {
	r := t.DailyCapacity - t.UsedToday
	if r < 0 {
		return 0
	}
	return r
}

// Validate checks team invariants.
func (t *RepairTeam) Validate() error {
	if t.Name == "" {
		return &ValidationError{Field: "name", Message: "required"}
	}
	if t.DailyCapacity < 1 {
		return &ValidationError{Field: "daily_capacity", Message: "must be at least 1"}
	}
	if t.MaxQueue < 1 {
		return &ValidationError{Field: "max_queue", Message: "must be at least 1"}
	}
	if t.CapacityDate == "" {
		return &ValidationError{Field: "capacity_date", Message: "required"}
	}
	return nil
}
