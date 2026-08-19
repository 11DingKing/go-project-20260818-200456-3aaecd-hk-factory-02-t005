package domain

import "errors"

// Sentinel domain errors. Callers wrap these with %w and upper layers detect
// them via errors.Is / errors.As to pick HTTP status codes.
var (
	// ErrNotFound means the referenced entity does not exist.
	ErrNotFound = errors.New("entity not found")
	// ErrInvalidTransition means a state machine rejected the requested move.
	ErrInvalidTransition = errors.New("invalid state transition")
	// ErrConflict is the optimistic-locking conflict: version mismatch.
	ErrConflict = errors.New("optimistic lock conflict")
	// ErrCapacityExceeded means a repair team has no remaining daily capacity.
	ErrCapacityExceeded = errors.New("repair team daily capacity exceeded")
	// ErrQueueFull means the backlog queue for a team is full (not accepted).
	ErrQueueFull = errors.New("repair team backlog queue full")
	// ErrBatchPaused means an action is blocked because the batch is paused.
	ErrBatchPaused = errors.New("batch is paused")
	// ErrBatchRevoked means an action is blocked because the batch was revoked.
	ErrBatchRevoked = errors.New("batch is revoked")
	// ErrValidation means request input failed domain validation.
	ErrValidation = errors.New("validation failed")
	// ErrAlreadyClosed means an item or batch is already closed out.
	ErrAlreadyClosed = errors.New("already closed out")
	// ErrIncomplete means a multi-step operation could not fully complete.
	ErrIncomplete = errors.New("operation incomplete")
	// ErrPositionOutOfWindow means a stream replay position is too old.
	ErrPositionOutOfWindow = errors.New("replay position out of window")
)

// ConflictError carries the current version so callers can retry with it.
type ConflictError struct {
	Entity         string
	CurrentVersion int
}

func (e *ConflictError) Error() string { return "optimistic lock conflict on " + e.Entity }

func (e *ConflictError) Unwrap() error { return ErrConflict }

// ValidationError wraps a field-level validation problem.
type ValidationError struct {
	Field   string
	Message string
}

func (e *ValidationError) Error() string { return e.Field + ": " + e.Message }

func (e *ValidationError) Unwrap() error { return ErrValidation }
