package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jmspost/eqms/internal/audit"
	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/store"
)

// FaultService handles fault registration and modification.
type FaultService struct {
	store    store.Store
	recorder audit.Recorder
	clock    domain.Clock
	logger   logging.LoggerLike
}

// NewFaultService constructs a FaultService.
func NewFaultService(st store.Store, rec audit.Recorder, clock domain.Clock, logger logging.LoggerLike) *FaultService {
	return &FaultService{store: st, recorder: rec, clock: clock, logger: logger}
}

// RegisterInput holds the data for registering a new fault.
type RegisterInput struct {
	DeviceID         string
	DeviceName       string
	DeviceType       string
	Severity         domain.Severity
	Description      string
	Location         string
	ReporterID       string
	RequiredAttempts int
}

// Register creates a new fault registration.
func (s *FaultService) Register(ctx context.Context, in RegisterInput) (*domain.Fault, error) {
	if in.RequiredAttempts <= 0 {
		in.RequiredAttempts = 1
	}
	now := s.clock.Now()
	f := &domain.Fault{
		ID:               "flt-" + uuid.NewString(),
		DeviceID:         in.DeviceID,
		DeviceName:       in.DeviceName,
		DeviceType:       in.DeviceType,
		Severity:         in.Severity,
		Description:      in.Description,
		Location:         in.Location,
		ReporterID:       in.ReporterID,
		RequiredAttempts: in.RequiredAttempts,
		Status:           domain.FaultStatusRegistered,
		Version:          1,
		CreatedAt:        now,
		UpdatedAt:        now,
	}
	if err := f.Validate(); err != nil {
		return nil, err
	}
	err := s.store.RunInTx(ctx, func(tx store.Tx) error {
		if err := s.store.Faults().Create(ctx, tx, f); err != nil {
			return err
		}
		if err := s.recorder.Record(ctx, tx, in.ReporterID, domain.AuditFaultRegister, "fault", f.ID, f.Description); err != nil {
			return err
		}
		_, err := appendEvent(ctx, tx, s.store, s.clock, domain.EventFaultRegistered, "fault", f.ID, payload(f.ID, string(f.Status), ""))
		return err
	})
	if err != nil {
		return nil, err
	}
	s.logger.Info(ctx, "fault registered", "fault_id", f.ID)
	return f, nil
}

// ModifyInput holds editable fields for modifying a fault.
type ModifyInput struct {
	DeviceName       string
	DeviceType       string
	Description      string
	Location         string
	Severity         domain.Severity
	RequiredAttempts int
}

// Modify updates an existing fault. It refuses to modify a fault already closed
// out, and reports optimistic-lock conflicts as retryable errors.
func (s *FaultService) Modify(ctx context.Context, id string, in ModifyInput) (*domain.Fault, error) {
	var updated *domain.Fault
	err := s.store.RunInTx(ctx, func(tx store.Tx) error {
		f, err := s.store.Faults().Get(ctx, tx, id)
		if err != nil {
			return err
		}
		if f.Status == domain.FaultStatusClosed {
			return fmt.Errorf("fault %s: %w", id, domain.ErrAlreadyClosed)
		}
		f.ApplyModification(in.DeviceName, in.DeviceType, in.Description, in.Location, in.Severity, in.RequiredAttempts)
		if err := f.Validate(); err != nil {
			return err
		}
		f.UpdatedAt = s.clock.Now()
		if err := s.store.Faults().Update(ctx, tx, f); err != nil {
			return err
		}
		if err := s.recorder.Record(ctx, tx, f.ReporterID, domain.AuditFaultModify, "fault", f.ID, "modified"); err != nil {
			return err
		}
		_, err = appendEvent(ctx, tx, s.store, s.clock, domain.EventFaultModified, "fault", f.ID, payload(f.ID, string(f.Status), ""))
		updated = f
		return err
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

// List returns a page of faults optionally filtered by status.
func (s *FaultService) List(ctx context.Context, page, pageSize int, status domain.FaultStatus) (domain.Page[domain.Fault], error) {
	q := domain.NormalizePageQuery(page, pageSize)
	items, total, err := s.store.Faults().List(ctx, s.store.DBExecutor(), q, status)
	if err != nil {
		return domain.Page[domain.Fault]{}, err
	}
	return domain.Page[domain.Fault]{
		Items: items, Page: q.Page, PageSize: q.PageSize, Total: total,
		HasMore: int64(q.Offset()+len(items)) < total,
	}, nil
}

// Get retrieves a single fault.
func (s *FaultService) Get(ctx context.Context, id string) (*domain.Fault, error) {
	f, err := s.store.Faults().Get(ctx, s.store.DBExecutor(), id)
	if err != nil {
		return nil, err
	}
	return f, nil
}

// isConflict reports whether err is an optimistic-lock conflict.
func isConflict(err error) bool { return errors.Is(err, domain.ErrConflict) }
