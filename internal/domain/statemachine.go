package domain

// batchTransitions is the explicit transition table for repair batches.
// Each entry maps a current state to the set of states it may move to.
var batchTransitions = map[BatchStatus][]BatchStatus{
	BatchDraft:        {BatchApproved, BatchRevoked},
	BatchApproved:     {BatchDispatching, BatchRevoked},
	BatchDispatching:  {BatchInRepair, BatchPaused, BatchRevoked},
	BatchInRepair:     {BatchInAcceptance, BatchPaused, BatchRevoked},
	BatchInAcceptance: {BatchClosed, BatchInRepair, BatchPaused, BatchRevoked},
	BatchPaused:       {BatchInRepair, BatchDispatching, BatchRevoked},
	BatchClosed:       {},
	BatchRevoked:      {},
}

// itemTransitions is the explicit transition table for repair items.
var itemTransitions = map[ItemStatus][]ItemStatus{
	ItemPendingDispatch: {ItemQueued, ItemDispatched},
	ItemQueued:          {ItemDispatched, ItemPendingDispatch},
	ItemDispatched:      {ItemRepairing, ItemPendingDispatch},
	ItemRepairing:       {ItemRepairDone, ItemRepairFailed},
	ItemRepairDone:      {ItemAccepting, ItemRepairFailed},
	ItemRepairFailed:    {ItemDispatched, ItemRepairing, ItemPendingDispatch},
	ItemAccepting:       {ItemAccepted, ItemRejected},
	ItemAccepted:        {ItemClosed},
	ItemRejected:        {ItemDispatched, ItemRepairing},
	ItemClosed:          {},
}

func canTransition(table map[BatchStatus][]BatchStatus, from, to BatchStatus) bool {
	allowed, ok := table[from]
	if !ok {
		return false
	}
	for _, s := range allowed {
		if s == to {
			return true
		}
	}
	return false
}

func canTransitionItem(table map[ItemStatus][]ItemStatus, from, to ItemStatus) bool {
	allowed, ok := table[from]
	if !ok {
		return false
	}
	for _, s := range allowed {
		if s == to {
			return true
		}
	}
	return false
}

// CanTransitionBatch reports whether a batch may move from one state to another.
func CanTransitionBatch(from, to BatchStatus) bool {
	return canTransition(batchTransitions, from, to)
}

// CanTransitionItem reports whether an item may move from one state to another.
func CanTransitionItem(from, to ItemStatus) bool {
	return canTransitionItem(itemTransitions, from, to)
}

// MustTransitionBatch returns an invalid-transition error when the move is not
// allowed by the batch transition table.
func MustTransitionBatch(b *RepairBatch, to BatchStatus) error {
	if !CanTransitionBatch(b.Status, to) {
		return &TransitionError{Kind: "batch", From: string(b.Status), To: string(to)}
	}
	return nil
}

// MustTransitionItem returns an invalid-transition error when the move is not
// allowed by the item transition table.
func MustTransitionItem(i *RepairItem, to ItemStatus) error {
	if !CanTransitionItem(i.Status, to) {
		return &TransitionError{Kind: "item", From: string(i.Status), To: string(to)}
	}
	return nil
}

// TransitionError describes an illegal state-machine move.
type TransitionError struct {
	Kind string
	From string
	To   string
}

func (e *TransitionError) Error() string {
	return "illegal " + e.Kind + " transition: " + e.From + " -> " + e.To
}

func (e *TransitionError) Unwrap() error { return ErrInvalidTransition }
