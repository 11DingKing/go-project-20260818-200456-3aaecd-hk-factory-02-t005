package httpapi

import (
	"context"
	"errors"
	"net/http"

	"github.com/jmspost/eqms/internal/domain"
)

// errorResponse is the unified JSON error envelope.
type errorResponse struct {
	Error errorBody `json:"error"`
}

type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// writeError maps a service-layer error (which may be wrapped with %w) to the
// correct HTTP status code and writes the unified error envelope.
func writeError(w http.ResponseWriter, r *http.Request, err error) {
	code, status := classify(err)
	if status == http.StatusInternalServerError {
		// only log unexpected errors
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	writeJSON(w, errorResponse{Error: errorBody{Code: code, Message: err.Error()}})
}

func classify(err error) (code string, status int) {
	switch {
	case errors.Is(err, domain.ErrNotFound):
		return "not_found", http.StatusNotFound
	case errors.Is(err, domain.ErrConflict):
		return "conflict", http.StatusConflict
	case errors.Is(err, domain.ErrValidation):
		return "validation", http.StatusBadRequest
	case errors.Is(err, domain.ErrInvalidTransition):
		return "invalid_transition", http.StatusConflict
	case errors.Is(err, domain.ErrBatchPaused):
		return "batch_paused", http.StatusConflict
	case errors.Is(err, domain.ErrBatchRevoked):
		return "batch_revoked", http.StatusConflict
	case errors.Is(err, domain.ErrAlreadyClosed):
		return "already_closed", http.StatusConflict
	case errors.Is(err, domain.ErrCapacityExceeded):
		return "capacity_exceeded", http.StatusTooManyRequests
	case errors.Is(err, domain.ErrQueueFull):
		return "queue_full", http.StatusServiceUnavailable
	case errors.Is(err, domain.ErrPositionOutOfWindow):
		return "position_out_of_window", http.StatusGone
	case errors.Is(err, domain.ErrIncomplete):
		return "incomplete", http.StatusConflict
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return "timeout", http.StatusServiceUnavailable
	default:
		return "internal", http.StatusInternalServerError
	}
}
