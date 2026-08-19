package httpapi

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jmspost/eqms/internal/domain"
)

// streamEvents pushes live repair-progress events to the duty room over SSE.
// Clients reconnect with Last-Event-ID (or ?pos=) and the hub replays missed
// events from that position before continuing live. Slow consumers are dropped.
func (s *Server) streamEvents(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	pos := readLastEventID(r)
	sub, err := s.hub.Subscribe(r.Context(), pos)
	if err != nil {
		writeError(w, r, err)
		return
	}
	defer sub.Close()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	// heartbeat ticker so proxies do not idle-close the connection
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			_, _ = fmt.Fprintf(w, ":heartbeat\n\n")
			flusher.Flush()
		case ev, open := <-sub.Events():
			if !open {
				if sub.Dropped() {
					writeSSE(w, flusher, domain.StreamEvent{
						Seq: 0, EventType: "system.error", EntityType: "stream",
						EntityID: "slow_consumer", Payload: `{"reason":"slow_consumer"}`,
					})
				}
				return
			}
			writeSSE(w, flusher, ev)
		}
	}
}

func writeSSE(w http.ResponseWriter, flusher http.Flusher, ev domain.StreamEvent) {
	if ev.Seq > 0 {
		fmt.Fprintf(w, "id: %d\n", ev.Seq)
	}
	fmt.Fprintf(w, "event: %s\n", ev.EventType)
	for _, line := range strings.Split(ev.Payload, "\n") {
		fmt.Fprintf(w, "data: %s\n", line)
	}
	fmt.Fprint(w, "\n")
	flusher.Flush()
}

func readLastEventID(r *http.Request) int64 {
	if v := r.Header.Get("Last-Event-ID"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	}
	if v := r.URL.Query().Get("pos"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	}
	return 0
}

// replayEvents returns a bounded batch of events strictly after a position, for
// clients that prefer a one-shot replay over a long-lived SSE connection.
func (s *Server) replayEvents(w http.ResponseWriter, r *http.Request) {
	from := readLastEventID(r)
	if v := r.URL.Query().Get("from"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			from = n
		}
	}
	limit := 100
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = n
		}
	}
	events, err := s.hub.Replay(r.Context(), from, limit)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, map[string]any{"from": from, "events": events})
}
