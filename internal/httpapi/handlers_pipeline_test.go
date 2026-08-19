package httpapi

import (
	"net/http"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestHTTP_PipelineResumeAcrossStages drives a batch through the real
// lifecycle over HTTP and verifies the pipeline endpoint reports the correct
// resume stage and conclusion at each checkpoint.
func TestHTTP_PipelineResumeAcrossStages(t *testing.T) {
	ts, _ := newTestServer(t)

	_, b := doJSON(t, ts, "POST", "/api/v1/teams?actor=ops", map[string]any{
		"name": "甲队", "daily_capacity": 5, "max_queue": 10,
	})
	teamID := b["id"].(string)

	faultIDs := make([]string, 2)
	for i := range faultIDs {
		_, b := doJSON(t, ts, "POST", "/api/v1/faults", map[string]any{
			"device_id": "dev-" + strconv.Itoa(i), "device_name": "设备", "device_type": "agv",
			"severity": "major", "description": "故障", "reporter_id": "insp",
		})
		faultIDs[i] = b["id"].(string)
	}

	_, b = doJSON(t, ts, "POST", "/api/v1/batches", map[string]any{
		"plan_name": "方案", "supervisor_id": "sup", "fault_ids": faultIDs, "sla_hours": 24,
	})
	batchID := b["batch"].(map[string]any)["id"].(string)

	// draft -> resume at review
	s, plan := doJSON(t, ts, "GET", "/api/v1/batches/"+batchID+"/pipeline", nil)
	require.Equal(t, http.StatusOK, s, "pipeline draft: %v", plan)
	assert.Equal(t, "review", plan["next_stage"])
	assert.Equal(t, "proceed", plan["conclusion"])

	// approve -> resume at dispatch
	doJSON(t, ts, "POST", "/api/v1/batches/"+batchID+"/review", map[string]any{
		"supervisor_id": "sup", "approved": true, "team_id": teamID, "priority": 5,
	})
	s, plan = doJSON(t, ts, "GET", "/api/v1/batches/"+batchID+"/pipeline", nil)
	require.Equal(t, http.StatusOK, s)
	assert.Equal(t, "dispatch", plan["next_stage"])
	assert.Equal(t, float64(2), plan["snapshot"].(map[string]any)["pending"])

	// dispatch -> resume at repair
	doJSON(t, ts, "POST", "/api/v1/batches/"+batchID+"/dispatch?actor=disp", nil)
	s, plan = doJSON(t, ts, "GET", "/api/v1/batches/"+batchID+"/pipeline", nil)
	require.Equal(t, http.StatusOK, s)
	assert.Equal(t, "repair", plan["next_stage"])

	// pause -> blocked
	doJSON(t, ts, "POST", "/api/v1/batches/"+batchID+"/pause?actor=ops", nil)
	s, plan = doJSON(t, ts, "GET", "/api/v1/batches/"+batchID+"/pipeline", nil)
	require.Equal(t, http.StatusOK, s)
	assert.Equal(t, "blocked", plan["conclusion"])
	assert.Contains(t, plan["reason"].(string), "paused")

	// resume -> back to proceed at repair
	doJSON(t, ts, "POST", "/api/v1/batches/"+batchID+"/resume?actor=ops", nil)
	s, plan = doJSON(t, ts, "GET", "/api/v1/batches/"+batchID+"/pipeline", nil)
	require.Equal(t, http.StatusOK, s)
	assert.Equal(t, "proceed", plan["conclusion"])

	// repair -> resume at accept
	doJSON(t, ts, "POST", "/api/v1/batches/"+batchID+"/repair?actor=team", nil)
	s, plan = doJSON(t, ts, "GET", "/api/v1/batches/"+batchID+"/pipeline", nil)
	require.Equal(t, http.StatusOK, s)
	assert.Equal(t, "accept", plan["next_stage"])

	// accept all -> complete
	s, b = doJSON(t, ts, "GET", "/api/v1/batches/"+batchID, nil)
	require.Equal(t, http.StatusOK, s)
	for _, raw := range b["items"].([]any) {
		itm := raw.(map[string]any)
		doJSON(t, ts, "POST", "/api/v1/items/"+itm["id"].(string)+"/accept", map[string]any{
			"inspector_id": "qc", "passed": true,
		})
	}
	s, plan = doJSON(t, ts, "GET", "/api/v1/batches/"+batchID+"/pipeline", nil)
	require.Equal(t, http.StatusOK, s)
	assert.Equal(t, "complete", plan["conclusion"])
}

func TestHTTP_PipelineNotFoundReturns404(t *testing.T) {
	ts, _ := newTestServer(t)
	s, b := doJSON(t, ts, "GET", "/api/v1/batches/no-such/pipeline", nil)
	assert.Equal(t, http.StatusNotFound, s)
	assert.Contains(t, b["error"].(map[string]any)["code"].(string), "not_found")
}
