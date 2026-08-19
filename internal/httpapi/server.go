package httpapi

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/jmspost/eqms/internal/config"
	"github.com/jmspost/eqms/internal/eventhub"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/service"
	"github.com/jmspost/eqms/internal/store"
)

// Server wires all services, the event hub and HTTP routing into a runnable
// API server with graceful shutdown.
type Server struct {
	faultSvc    *service.FaultService
	batchSvc    *service.BatchService
	dispatchSvc *service.DispatchService
	repairSvc   *service.RepairService
	acceptSvc   *service.AcceptanceService
	dutySvc     *service.DutyService
	teamSvc     *service.TeamService
	failureSvc  *service.FailureService
	pipelineSvc *service.PipelineService
	hub         *eventhub.Hub
	store       store.Store
	cfg         config.Config
	logger      logging.Logger
	schedulerUp *atomic.Bool
	httpServer  *http.Server
}

// Deps bundles everything needed to construct the API server.
type Deps struct {
	FaultSvc    *service.FaultService
	BatchSvc    *service.BatchService
	DispatchSvc *service.DispatchService
	RepairSvc   *service.RepairService
	AcceptSvc   *service.AcceptanceService
	DutySvc     *service.DutyService
	TeamSvc     *service.TeamService
	FailureSvc  *service.FailureService
	PipelineSvc *service.PipelineService
	Hub         *eventhub.Hub
	Store       store.Store
	Config      config.Config
	Logger      logging.Logger
	SchedulerUp *atomic.Bool
}

// New constructs the API server from assembled dependencies.
func New(deps Deps) *Server {
	s := &Server{
		faultSvc: deps.FaultSvc, batchSvc: deps.BatchSvc, dispatchSvc: deps.DispatchSvc,
		repairSvc: deps.RepairSvc, acceptSvc: deps.AcceptSvc, dutySvc: deps.DutySvc,
		teamSvc: deps.TeamSvc, failureSvc: deps.FailureSvc, pipelineSvc: deps.PipelineSvc, hub: deps.Hub,
		store: deps.Store, cfg: deps.Config, logger: deps.Logger, schedulerUp: deps.SchedulerUp,
	}
	s.httpServer = &http.Server{
		Addr:         deps.Config.HTTP.Addr,
		Handler:      s.routes(),
		ReadTimeout:  time.Duration(deps.Config.HTTP.ReadTimeout) * time.Second,
		WriteTimeout: time.Duration(deps.Config.HTTP.WriteTimeout) * time.Second,
		IdleTimeout:  120 * time.Second,
	}
	return s
}

// HTTPServer exposes the underlying server for testing.
func (s *Server) HTTPServer() *http.Server { return s.httpServer }

// Serve starts listening and blocks until ctx is cancelled, then shuts down
// gracefully within the configured shutdown timeout.
func (s *Server) Serve(ctx context.Context) error {
	errCh := make(chan error, 1)
	go func() {
		s.logger.Info(ctx, "http server listening", "addr", s.cfg.HTTP.Addr)
		if err := s.httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx),
		time.Duration(s.cfg.HTTP.ShutdownTimeout)*time.Second)
	defer cancel()
	return s.httpServer.Shutdown(shutdownCtx)
}

// dataDirWritable checks that the configured data directory is writable.
func dataDirWritable(dir string) bool {
	probe := filepath.Join(dir, ".readyz-probe")
	if err := os.WriteFile(probe, []byte("ok"), 0o644); err != nil {
		return false
	}
	_ = os.Remove(probe)
	return true
}
