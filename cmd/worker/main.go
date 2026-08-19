// Package main is the background executor entry point. It runs the periodic
// pipeline tasks (dispatch-queue drainage, overdue detection, capacity reset and
// event-window purge) independently of the API server, sharing the same SQLite
// database. All tasks are idempotent so running alongside the API server's own
// scheduler is safe.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jmspost/eqms/internal/audit"
	"github.com/jmspost/eqms/internal/config"
	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/scheduler"
	"github.com/jmspost/eqms/internal/service"
	"github.com/jmspost/eqms/internal/sqlite"
)

func main() {
	cfgPath := os.Getenv("EQMS_CONFIG")
	if cfgPath == "" {
		cfgPath = "config.yaml"
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		os.Exit(1)
	}
	if err := cfg.EnsureDataDir(); err != nil {
		fmt.Fprintf(os.Stderr, "data dir error: %v\n", err)
		os.Exit(1)
	}
	logger := logging.Default()
	clock := domain.SystemClock{}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	st, err := sqlite.Open(ctx, cfg.DBPath())
	if err != nil {
		logger.Error(ctx, "open store failed", "error", err.Error())
		os.Exit(1)
	}
	defer st.Close()

	recorder := audit.NewRecorder(st.Audits(), clock)
	dispatchSvc := service.NewDispatchService(st, recorder, clock, logger)
	failureSvc := service.NewFailureService(st, clock, logger)

	schedCfg := scheduler.SchedulerConfig{
		DispatchInterval: time.Duration(cfg.Scheduler.DispatchInterval) * time.Second,
		OverdueInterval:  time.Duration(cfg.Scheduler.OverdueInterval) * time.Second,
		CapacityInterval: time.Duration(cfg.Scheduler.CapacityInterval) * time.Second,
		MaxRetries:       cfg.Scheduler.MaxRetries,
		Backoff:          time.Duration(cfg.Scheduler.BackoffSeconds) * time.Second,
		ReplayWindow:     int64(cfg.Stream.ReplayWindow),
		ReplayPurgeEvery: 5 * time.Minute,
	}
	sched := scheduler.New(st, dispatchSvc, failureSvc, clock, schedCfg, logger)

	logger.Info(ctx, "worker starting", "data_dir", cfg.Storage.DataDir)
	sched.Start(ctx)

	<-ctx.Done()
	logger.Info(ctx, "worker shutdown signal received")
	sched.Stop()
	logger.Info(context.Background(), "worker stopped")
}
