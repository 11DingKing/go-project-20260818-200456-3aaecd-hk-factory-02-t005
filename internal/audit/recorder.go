package audit

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/store"
)

// Recorder writes audit records within the caller's transaction so that an
// auditable action and its business change commit atomically.
type Recorder interface {
	Record(ctx context.Context, exec store.Executor, actorID string, action domain.AuditAction, entityType, entityID, detail string) error
}

type recorder struct {
	repo  store.AuditRepository
	clock domain.Clock
}

// NewRecorder wires an audit repository and an injectable clock.
func NewRecorder(repo store.AuditRepository, clock domain.Clock) Recorder {
	return &recorder{repo: repo, clock: clock}
}

func (r *recorder) Record(ctx context.Context, exec store.Executor, actorID string, action domain.AuditAction, entityType, entityID, detail string) error {
	if exec == nil {
		return fmt.Errorf("audit recorder requires an executor: %w", domain.ErrValidation)
	}
	a := &domain.AuditLog{
		ID:         uuid.NewString(),
		ActorID:    actorID,
		Action:     action,
		EntityType: entityType,
		EntityID:   entityID,
		Detail:     detail,
		CreatedAt:  r.clock.Now(),
	}
	return r.repo.Record(ctx, exec, a)
}
