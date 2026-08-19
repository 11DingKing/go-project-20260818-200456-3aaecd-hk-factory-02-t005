package service

import (
	"context"
	"encoding/json"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/store"
)

// appendEvent writes a stream event inside the caller's transaction so the
// business change and its notification commit atomically. The returned seq is
// the SSE position subscribers use for replay.
func appendEvent(ctx context.Context, exec store.Executor, st store.Store, clock domain.Clock, eventType domain.EventType, entityType, entityID string, payload any) (int64, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return 0, err
	}
	e := &domain.StreamEvent{
		EventType:  eventType,
		EntityType: entityType,
		EntityID:   entityID,
		Payload:    string(raw),
		CreatedAt:  clock.Now(),
	}
	return st.Events().Append(ctx, exec, e)
}

// eventPayload is a minimal JSON payload for stream events.
type eventPayload struct {
	ID     string `json:"id"`
	Status string `json:"status,omitempty"`
	Note   string `json:"note,omitempty"`
}

func payload(id, status, note string) eventPayload {
	return eventPayload{ID: id, Status: status, Note: note}
}
