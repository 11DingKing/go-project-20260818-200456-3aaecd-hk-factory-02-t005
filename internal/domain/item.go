package domain

import "time"

// ItemStatus is the lifecycle state of a single repair item within a batch.
type ItemStatus string

const (
	ItemPendingDispatch ItemStatus = "pending_dispatch"
	ItemQueued          ItemStatus = "queued"
	ItemDispatched      ItemStatus = "dispatched"
	ItemRepairing       ItemStatus = "repairing"
	ItemRepairDone      ItemStatus = "repair_done"
	ItemRepairFailed    ItemStatus = "repair_failed"
	ItemAccepting       ItemStatus = "accepting"
	ItemAccepted        ItemStatus = "accepted"
	ItemRejected        ItemStatus = "rejected"
	ItemClosed          ItemStatus = "closed"
)

// IsTerminal reports whether the item status is a settled end state.
func (s ItemStatus) IsTerminal() bool {
	return s == ItemClosed
}

// RepairItem is a single device's repair work inside a batch, linked to a
// registered fault and (after dispatch) a repair team.
type RepairItem struct {
	ID             string
	BatchID        string
	FaultID        string
	TeamID         string
	Status         ItemStatus
	RepairOrder    int
	AttemptCount   int
	LastError      string
	QueuedPosition int
	DispatchedAt   *time.Time
	RepairedAt     *time.Time
	AcceptedAt     *time.Time
	ClosedAt       *time.Time
	Overdue        bool
	Version        int
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// NeedsRepair reports whether the item still needs a repair pass, i.e. it is
// waiting to be repaired or recovering from a previous repair failure.
func (i *RepairItem) NeedsRepair() bool {
	return i.Status == ItemPendingDispatch || i.Status == ItemQueued ||
		i.Status == ItemDispatched || i.Status == ItemRepairFailed
}

// IsRepairSettled reports whether a repair pass has settled (done or accepted).
func (i *RepairItem) IsRepairSettled() bool {
	return i.Status == ItemRepairDone || i.Status == ItemAccepted || i.Status == ItemClosed
}
