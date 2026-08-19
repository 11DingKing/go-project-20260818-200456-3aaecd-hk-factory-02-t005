// Package main is the equipment-maintenance API server entry point. It serves
// synchronous HTTP endpoints, the SSE repair-progress stream with replay, and
// runs an in-process background scheduler.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jmspost/eqms/internal/audit"
	"github.com/jmspost/eqms/internal/config"
	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/eventhub"
	"github.com/jmspost/eqms/internal/httpapi"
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
	faultSvc := service.NewFaultService(st, recorder, clock, logger)
	batchSvc := service.NewBatchService(st, recorder, clock, logger)
	dispatchSvc := service.NewDispatchService(st, recorder, clock, logger)
	repairSvc := service.NewRepairService(st, recorder, clock, logger, service.NewAttemptPolicy())
	acceptSvc := service.NewAcceptanceService(st, recorder, clock, logger)
	dutySvc := service.NewDutyService(st, clock, logger)
	teamSvc := service.NewTeamService(st, recorder, clock, logger)
	failureSvc := service.NewFailureService(st, clock, logger)
	pipelineSvc := service.NewPipelineService(st, logger)

	hub := eventhub.New(st.Events(), st.DBExecutor(), clock, logger,
		cfg.Stream.SubscriberBuffer, cfg.Stream.PollInterval, int64(cfg.Stream.ReplayWindow))

	schedCfg := scheduler.SchedulerConfig{
		DispatchInterval: time.Duration(cfg.Scheduler.DispatchInterval) * time.Second,
		OverdueInterval:  time.Duration(cfg.Scheduler.OverdueInterval) * time.Second,
		CapacityInterval: time.Duration(cfg.Scheduler.CapacityInterval) * time.Second,
		MaxRetries:       cfg.Scheduler.MaxRetries,
		Backoff:          time.Duration(cfg.Scheduler.BackoffSeconds) * time.Second,
		ReplayWindow:     int64(cfg.Stream.ReplayWindow),
		ReplayPurgeEvery: 5 * time.Minute,
	}
	schedulerUp := &atomic.Bool{}
	sched := scheduler.New(st, dispatchSvc, failureSvc, clock, schedCfg, logger)

	srv := httpapi.New(httpapi.Deps{
		FaultSvc: faultSvc, BatchSvc: batchSvc, DispatchSvc: dispatchSvc, RepairSvc: repairSvc,
		AcceptSvc: acceptSvc, DutySvc: dutySvc, TeamSvc: teamSvc, FailureSvc: failureSvc, PipelineSvc: pipelineSvc,
		Hub: hub, Store: st, Config: cfg, Logger: logger, SchedulerUp: schedulerUp,
	})

	go func() {
		sched.Start(ctx)
		schedulerUp.Store(true)
		logger.Info(ctx, "background scheduler started")
	}()
	// start the change-distribution background executor
	go hub.Run(ctx)

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ctx) }()

	select {
	case err := <-errCh:
		if err != nil {
			logger.Error(ctx, "server exited with error", "error", err.Error())
			os.Exit(1)
		}
	case <-ctx.Done():
		logger.Info(ctx, "shutdown signal received")
	}

	hub.Stop()
	sched.Stop()
	logger.Info(context.Background(), "shutdown complete")
}
