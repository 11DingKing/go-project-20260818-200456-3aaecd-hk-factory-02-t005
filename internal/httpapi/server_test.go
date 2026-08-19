package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jmspost/eqms/internal/audit"
	"github.com/jmspost/eqms/internal/config"
	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/eventhub"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/service"
	"github.com/jmspost/eqms/internal/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestServer(t *testing.T) (*httptest.Server, *sqlite.Store) {
	t.Helper()
	dir := t.TempDir()
	st, err := sqlite.Open(context.Background(), filepath.Join(dir, "api.db"))
	require.NoError(t, err)
	t.Cleanup(func() { st.Close() })
	clock := domain.NewFakeClock(mustHTTPTime("2026-08-19T08:00:00Z"))
	logger := logging.Nop()
	rec := audit.NewRecorder(st.Audits(), clock)
	cfg := config.Default()
	cfg.Storage.DataDir = dir
	schedulerUp := &atomic.Bool{}
	schedulerUp.Store(true)
	hub := eventhub.New(st.Events(), st.DBExecutor(), clock, logger, 64, 5, 10000)
	go hub.Run(context.Background())
	t.Cleanup(func() { hub.Stop() })
	deps := Deps{
		FaultSvc:    service.NewFaultService(st, rec, clock, logger),
		BatchSvc:    service.NewBatchService(st, rec, clock, logger),
		DispatchSvc: service.NewDispatchService(st, rec, clock, logger),
		RepairSvc:   service.NewRepairService(st, rec, clock, logger, service.NewAttemptPolicy()),
		AcceptSvc:   service.NewAcceptanceService(st, rec, clock, logger),
		DutySvc:     service.NewDutyService(st, clock, logger),
		TeamSvc:     service.NewTeamService(st, rec, clock, logger),
		FailureSvc:  service.NewFailureService(st, clock, logger),
		PipelineSvc: service.NewPipelineService(st, logger),
		Hub:         hub, Store: st, Config: cfg, Logger: logger, SchedulerUp: schedulerUp,
	}
	srv := New(deps)
	ts := httptest.NewServer(srv.routes())
	t.Cleanup(func() { ts.Close() })
	return ts, st
}

func mustHTTPTime(s string) time.Time {
	t, _ := time.Parse(time.RFC3339, s)
	return t
}

func doJSON(t *testing.T, ts *httptest.Server, method, path string, body any) (int, map[string]any) {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, ts.URL+path, rdr)
	require.NoError(t, err)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	var out map[string]any
	_ = json.Unmarshal(data, &out)
	return resp.StatusCode, out
}

func TestHealthz_ReturnsOK(t *testing.T) {
	ts, _ := newTestServer(t)
	status, body := doJSON(t, ts, "GET", "/healthz", nil)
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "ok", body["status"])
}

func TestReadyz_ProbesDependencies(t *testing.T) {
	ts, _ := newTestServer(t)
	status, body := doJSON(t, ts, "GET", "/readyz", nil)
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "ready", body["status"])
}

func TestHTTP_FullLifecycleThroughAPI(t *testing.T) {
	ts, _ := newTestServer(t)

	// register team
	s, b := doJSON(t, ts, "POST", "/api/v1/teams?actor=ops", map[string]any{
		"name": "甲队", "daily_capacity": 5, "max_queue": 10,
	})
	require.Equal(t, http.StatusCreated, s, "team: %v", b)
	teamID := b["id"].(string)

	// register faults
	faultIDs := make([]string, 2)
	for i := range faultIDs {
		s, b := doJSON(t, ts, "POST", "/api/v1/faults", map[string]any{
			"device_id": "dev-" + strconv.Itoa(i), "device_name": "设备", "device_type": "agv",
			"severity": "major", "description": "故障", "reporter_id": "insp",
		})
		require.Equal(t, http.StatusCreated, s, "fault: %v", b)
		faultIDs[i] = b["id"].(string)
	}

	// create batch
	s, b = doJSON(t, ts, "POST", "/api/v1/batches", map[string]any{
		"plan_name": "方案", "supervisor_id": "sup", "fault_ids": faultIDs, "sla_hours": 24,
	})
	require.Equal(t, http.StatusCreated, s, "batch: %v", b)
	batchID := b["batch"].(map[string]any)["id"].(string)

	// review/approve
	s, b = doJSON(t, ts, "POST", "/api/v1/batches/"+batchID+"/review", map[string]any{
		"supervisor_id": "sup", "approved": true, "team_id": teamID, "priority": 5,
	})
	require.Equal(t, http.StatusOK, s, "review: %v", b)
	assert.Equal(t, "approved", b["status"])

	// dispatch
	s, b = doJSON(t, ts, "POST", "/api/v1/batches/"+batchID+"/dispatch?actor=disp", nil)
	require.Equal(t, http.StatusOK, s, "dispatch: %v", b)
	assert.Equal(t, float64(2), b["dispatched"])

	// repair
	s, b = doJSON(t, ts, "POST", "/api/v1/batches/"+batchID+"/repair?actor=team", nil)
	require.Equal(t, http.StatusOK, s, "repair: %v", b)
	assert.Nil(t, b["failed"])

	// get batch items, accept each
	s, b = doJSON(t, ts, "GET", "/api/v1/batches/"+batchID, nil)
	require.Equal(t, http.StatusOK, s)
	items := b["items"].([]any)
	closed := false
	for _, raw := range items {
		itm := raw.(map[string]any)
		s, b = doJSON(t, ts, "POST", "/api/v1/items/"+itm["id"].(string)+"/accept", map[string]any{
			"inspector_id": "qc", "passed": true,
		})
		require.Equal(t, http.StatusOK, s, "accept: %v", b)
		if b["batch_closed"].(bool) {
			closed = true
		}
	}
	assert.True(t, closed, "batch should close after all accepted")
}

func TestHTTP_InvalidTransitionReturns409(t *testing.T) {
	ts, _ := newTestServer(t)
	s, b := doJSON(t, ts, "POST", "/api/v1/faults", map[string]any{
		"device_id": "d", "device_name": "n", "device_type": "t",
		"severity": "minor", "description": "x", "reporter_id": "r",
	})
	require.Equal(t, http.StatusCreated, s)
	fid := b["id"].(string)

	s, b = doJSON(t, ts, "POST", "/api/v1/batches", map[string]any{
		"plan_name": "p", "supervisor_id": "sup", "fault_ids": []string{fid}, "sla_hours": 24,
	})
	require.Equal(t, http.StatusCreated, s)
	batchID := b["batch"].(map[string]any)["id"].(string)

	// pause a draft batch -> illegal transition -> 409
	s, b = doJSON(t, ts, "POST", "/api/v1/batches/"+batchID+"/pause?actor=sup", nil)
	assert.Equal(t, http.StatusConflict, s, "expected 409 for illegal transition")
	assert.Equal(t, "invalid_transition", b["error"].(map[string]any)["code"])
}

func TestHTTP_FaultPaginationBoundary(t *testing.T) {
	ts, _ := newTestServer(t)
	for i := 0; i < 25; i++ {
		s, _ := doJSON(t, ts, "POST", "/api/v1/faults", map[string]any{
			"device_id": "d" + strconv.Itoa(i), "device_name": "n", "device_type": "t",
			"severity": "minor", "description": "x", "reporter_id": "r",
		})
		require.Equal(t, http.StatusCreated, s)
	}
	s, b := doJSON(t, ts, "GET", "/api/v1/faults?page=2&page_size=10", nil)
	require.Equal(t, http.StatusOK, s)
	assert.Equal(t, float64(25), b["total"])
	assert.Len(t, b["items"].([]any), 10)
	assert.True(t, b["has_more"].(bool))

	s, b = doJSON(t, ts, "GET", "/api/v1/faults?page=3&page_size=10", nil)
	require.Equal(t, http.StatusOK, s)
	assert.Len(t, b["items"].([]any), 5, "last page returns remainder")
	assert.False(t, b["has_more"].(bool))
}

func TestHTTP_ValidationErrorReturns400(t *testing.T) {
	ts, _ := newTestServer(t)
	s, b := doJSON(t, ts, "POST", "/api/v1/faults", map[string]any{
		"device_id": "", "device_name": "", "severity": "bogus", "reporter_id": "",
	})
	assert.Equal(t, http.StatusBadRequest, s)
	assert.Equal(t, "validation", b["error"].(map[string]any)["code"])
}

func TestHTTP_NotFoundReturns404(t *testing.T) {
	ts, _ := newTestServer(t)
	s, _ := doJSON(t, ts, "GET", "/api/v1/faults/nonexistent", nil)
	assert.Equal(t, http.StatusNotFound, s)
}
