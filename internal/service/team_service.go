package service

import (
	"context"

	"github.com/google/uuid"
	"github.com/jmspost/eqms/internal/audit"
	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/store"
)

// TeamService manages repair team registration and capacity.
type TeamService struct {
	store    store.Store
	recorder audit.Recorder
	clock    domain.Clock
	logger   logging.Logger
}

// NewTeamService constructs a TeamService.
func NewTeamService(st store.Store, rec audit.Recorder, clock domain.Clock, logger logging.Logger) *TeamService {
	return &TeamService{store: st, recorder: rec, clock: clock, logger: logger}
}

// TeamInput holds the data for registering a repair team.
type TeamInput struct {
	Name          string
	DailyCapacity int
	MaxQueue      int
}

// Register creates a new repair team.
func (s *TeamService) Register(ctx context.Context, in TeamInput, actor string) (*domain.RepairTeam, error) {
	now := s.clock.Now()
	t := &domain.RepairTeam{
		ID:            "team-" + uuid.NewString(),
		Name:          in.Name,
		DailyCapacity: in.DailyCapacity,
		CapacityDate:  now.Format("2006-01-02"),
		MaxQueue:      in.MaxQueue,
		Active:        true,
		Version:       1,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	if in.MaxQueue <= 0 {
		t.MaxQueue = 64
	}
	if err := t.Validate(); err != nil {
		return nil, err
	}
	err := s.store.RunInTx(ctx, func(tx store.Tx) error {
		if err := s.store.Teams().Create(ctx, tx, t); err != nil {
			return err
		}
		return s.recorder.Record(ctx, tx, actor, domain.AuditCapacityReset, "team", t.ID, "registered")
	})
	if err != nil {
		return nil, err
	}
	return t, nil
}

// List returns all repair teams.
func (s *TeamService) List(ctx context.Context) ([]domain.RepairTeam, error) {
	return s.store.Teams().List(ctx, s.store.DBExecutor())
}

// Get retrieves a single team.
func (s *TeamService) Get(ctx context.Context, id string) (*domain.RepairTeam, error) {
	return s.store.Teams().Get(ctx, s.store.DBExecutor(), id)
}
