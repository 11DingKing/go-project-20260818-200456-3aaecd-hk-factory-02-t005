package scheduler

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/service"
	"github.com/jmspost/eqms/internal/store"
)

// Scheduler runs the background pipeline tasks (dispatch queue drainage, overdue
// detection, capacity reset and event-window purge). Each task ticks on its own
// interval, retries with exponential backoff, and dead-letters exhausted tasks.
type Scheduler struct {
	store       store.Store
	dispatchSvc *service.DispatchService
	failureSvc  *service.FailureService
	clock       domain.Clock
	cfg         SchedulerConfig
	logger      logging.Logger

	tasks   []*task
	stop    chan struct{}
	done    chan struct{}
	once    sync.Once
	stopped atomic.Bool
}

// SchedulerConfig holds scheduler tuning.
type SchedulerConfig struct {
	DispatchInterval time.Duration
	OverdueInterval  time.Duration
	CapacityInterval time.Duration
	MaxRetries       int
	Backoff          time.Duration
	ReplayWindow     int64
	ReplayPurgeEvery time.Duration
}

// New constructs a Scheduler.
func New(st store.Store, ds *service.DispatchService, fs *service.FailureService, clock domain.Clock, cfg SchedulerConfig, logger logging.Logger) *Scheduler {
	s := &Scheduler{
		store:       st,
		dispatchSvc: ds,
		failureSvc:  fs,
		clock:       clock,
		cfg:         cfg,
		logger:      logger,
		stop:        make(chan struct{}),
		done:        make(chan struct{}),
	}
	s.tasks = []*task{
		{
			name:     "dispatch_queue",
			taskType: domain.TaskDispatchQueue,
			interval: cfg.DispatchInterval,
			fn:       s.runDispatchQueue,
		},
		{
			name:     "overdue_detect",
			taskType: domain.TaskOverdueDetect,
			interval: cfg.OverdueInterval,
			fn:       s.runOverdue,
		},
		{
			name:     "capacity_reset",
			taskType: domain.TaskCapacityReset,
			interval: cfg.CapacityInterval,
			fn:       s.runCapacityReset,
		},
		{
			name:     "event_purge",
			taskType: domain.TaskDispatchQueue,
			interval: cfg.ReplayPurgeEvery,
			fn:       s.runEventPurge,
		},
	}
	return s
}

// task is a single periodic background unit.
type task struct {
	name     string
	taskType domain.TaskType
	interval time.Duration
	fn       func(ctx context.Context) error
}

// Start launches every task goroutine. It is safe to call once.
func (s *Scheduler) Start(ctx context.Context) {
	for _, t := range s.tasks {
		t := t
		go s.loop(ctx, t)
	}
}

// Stop signals every task to finish and waits for them to exit. It is
// idempotent and respects a graceful drain.
func (s *Scheduler) Stop() {
	s.once.Do(func() {
		s.stopped.Store(true)
		close(s.stop)
	})
	<-s.done
}

func (s *Scheduler) loop(ctx context.Context, t *task) {
	ticker := time.NewTicker(t.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			s.markDone()
			return
		case <-s.stop:
			s.markDone()
			return
		case <-ticker.C:
			s.runWithRetry(ctx, t)
		}
	}
}

func (s *Scheduler) markDone() {
	select {
	case <-s.done:
	default:
		close(s.done)
	}
}

// runWithRetry executes a task with exponential backoff up to MaxRetries. If all
// retries fail it writes a permanent failure record so the duty room can requeue.
func (s *Scheduler) runWithRetry(ctx context.Context, t *task) {
	var lastErr error
	for attempt := 1; attempt <= s.cfg.MaxRetries; attempt++ {
		err := t.fn(ctx)
		if err == nil {
			return
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return
		}
		lastErr = err
		s.logger.Warn(ctx, "background task failed", "task", t.name, "attempt", attempt, "error", err.Error())
		if attempt < s.cfg.MaxRetries {
			backoff := s.cfg.Backoff * time.Duration(math.Pow(2, float64(attempt-1)))
			select {
			case <-ctx.Done():
				return
			case <-s.stop:
				return
			case <-time.After(backoff):
			}
		}
	}
	// exhausted: dead-letter it (best effort, never fatal to the scheduler)
	if derr := s.failureSvc.RecordPermanent(context.WithoutCancel(ctx), t.taskType, t.name, lastErr.Error(), s.cfg.MaxRetries); derr != nil {
		s.logger.Error(ctx, "dead-letter record failed", "task", t.name, "error", derr.Error())
		return
	}
	s.logger.Error(ctx, "task dead-lettered", "task", t.name, "error", lastErr.Error())
}

func (s *Scheduler) runDispatchQueue(ctx context.Context) error {
	teams, err := s.store.Teams().List(ctx, s.store.DBExecutor())
	if err != nil {
		return fmt.Errorf("list teams: %w", err)
	}
	for _, tm := range teams {
		if !tm.Active {
			continue
		}
		if _, err := s.dispatchSvc.DrainQueue(ctx, tm.ID, "scheduler"); err != nil {
			return fmt.Errorf("drain team %s: %w", tm.ID, err)
		}
	}
	return nil
}

func (s *Scheduler) runOverdue(ctx context.Context) error {
	overdue, err := s.store.Items().ListOverdue(ctx, s.store.DBExecutor(), s.clock.Now().UTC().Format("2006-01-02T15:04:05.000000000Z07:00"))
	if err != nil {
		return fmt.Errorf("list overdue: %w", err)
	}
	for i := range overdue {
		if overdue[i].Overdue {
			continue
		}
		err := s.store.RunInTx(ctx, func(tx store.Tx) error {
			it, err := s.store.Items().Get(ctx, tx, overdue[i].ID)
			if err != nil {
				return err
			}
			if it.Overdue {
				return nil
			}
			it.Overdue = true
			it.UpdatedAt = s.clock.Now()
			if err := s.store.Items().Update(ctx, tx, it); err != nil {
				return err
			}
			return s.store.Audits().Record(ctx, tx, &domain.AuditLog{
				ID:         "aud-" + overdue[i].ID,
				ActorID:    "scheduler",
				Action:     domain.AuditOverdue,
				EntityType: "item",
				EntityID:   it.ID,
				Detail:     "marked overdue",
				CreatedAt:  s.clock.Now(),
			})
		})
		if err != nil {
			return fmt.Errorf("mark overdue %s: %w", overdue[i].ID, err)
		}
	}
	return nil
}

func (s *Scheduler) runCapacityReset(ctx context.Context) error {
	teams, err := s.store.Teams().List(ctx, s.store.DBExecutor())
	if err != nil {
		return fmt.Errorf("list teams: %w", err)
	}
	today := s.clock.Now().Format("2006-01-02")
	for _, tm := range teams {
		if tm.CapacityDate == today {
			continue
		}
		if err := s.store.Teams().ResetCapacityIfNewDay(ctx, s.store.DBExecutor(), tm.ID, today); err != nil {
			return fmt.Errorf("reset capacity %s: %w", tm.ID, err)
		}
	}
	return nil
}

func (s *Scheduler) runEventPurge(ctx context.Context) error {
	latest, err := s.store.Events().LatestSeq(ctx, s.store.DBExecutor())
	if err != nil {
		return fmt.Errorf("latest seq: %w", err)
	}
	keep := latest - s.cfg.ReplayWindow
	if keep <= 0 {
		return nil
	}
	if _, err := s.store.Events().PurgeOlder(ctx, s.store.DBExecutor(), keep); err != nil {
		return fmt.Errorf("purge events: %w", err)
	}
	return nil
}
