package eventhub

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newHub(t *testing.T, buffer, pollMs int, window int64) (*Hub, *sqlite.Store) {
	t.Helper()
	dir := t.TempDir()
	st, err := sqlite.Open(context.Background(), filepath.Join(dir, "hub.db"))
	require.NoError(t, err)
	t.Cleanup(func() { st.Close() })
	clock := domain.NewFakeClock(mustParse("2026-08-19T08:00:00Z"))
	hub := New(st.Events(), st.DBExecutor(), clock, logging.Nop(), buffer, pollMs, window)
	return hub, st
}

func mustParse(s string) time.Time {
	t, _ := time.Parse(time.RFC3339, s)
	return t
}

func appendEvents(t *testing.T, st *sqlite.Store, n int) {
	ctx := context.Background()
	now := mustParse("2026-08-19T08:00:00Z")
	for i := 0; i < n; i++ {
		_, err := st.Events().Append(ctx, st.DBExecutor(), &domain.StreamEvent{
			EventType: domain.EventRepairProgress, EntityType: "item",
			EntityID: "itm", Payload: `{"i":1}`, CreatedAt: now,
		})
		require.NoError(t, err)
	}
}

func TestEventHub_ReplayFromPositionAfterReconnect(t *testing.T) {
	hub, st := newHub(t, 64, 5, 10000)
	ctx := context.Background()
	appendEvents(t, st, 3)

	// subscribe at 0, flush, receive 3
	sub, err := hub.Subscribe(ctx, 0)
	require.NoError(t, err)
	defer sub.Close()
	hub.Flush(ctx)

	var got []domain.StreamEvent
	for {
		select {
		case ev, ok := <-sub.Events():
			if !ok {
				t.Fatal("channel closed unexpectedly")
			}
			got = append(got, ev)
			if len(got) == 3 {
				goto done1
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for events")
		}
	}
done1:
	assert.Len(t, got, 3)

	// append more events while disconnected
	appendEvents(t, st, 2)

	// reconnect from the last received position (3)
	sub2, err := hub.Subscribe(ctx, 3)
	require.NoError(t, err)
	defer sub2.Close()
	hub.Flush(ctx)

	var got2 []domain.StreamEvent
	for {
		select {
		case ev, ok := <-sub2.Events():
			if !ok {
				t.Fatal("channel closed")
			}
			got2 = append(got2, ev)
			if len(got2) == 2 {
				goto done2
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for catch-up events")
		}
	}
done2:
	assert.Len(t, got2, 2, "missed events replayed from last position")
	assert.Equal(t, int64(4), got2[0].Seq)
}

func TestEventHub_SlowConsumerDropped(t *testing.T) {
	hub, st := newHub(t, 2, 5, 10000)
	ctx := context.Background()
	appendEvents(t, st, 50)

	sub, err := hub.Subscribe(ctx, 0)
	require.NoError(t, err)
	defer sub.Close()
	hub.Flush(ctx)

	// without reading, the bounded buffer fills and the subscriber is dropped
	require.Eventually(t, func() bool { return sub.Dropped() }, time.Second, 5*time.Millisecond,
		"slow consumer should be dropped")
}

func TestEventHub_PositionOutOfWindowRejected(t *testing.T) {
	hub, st := newHub(t, 64, 5, 10)
	ctx := context.Background()
	appendEvents(t, st, 100)

	_, err := hub.Subscribe(ctx, 0)
	assert.ErrorIs(t, err, domain.ErrPositionOutOfWindow, "old position must be rejected")
}

func TestEventHub_ReplayBatchEndpoint(t *testing.T) {
	hub, st := newHub(t, 64, 5, 10000)
	ctx := context.Background()
	appendEvents(t, st, 5)
	events, err := hub.Replay(ctx, 2, 10)
	require.NoError(t, err)
	assert.Len(t, events, 3)
	assert.Equal(t, int64(3), events[0].Seq)
}

func TestEventHub_ConcurrentSubscribersRace(t *testing.T) {
	hub, st := newHub(t, 16, 5, 100000)
	ctx := context.Background()
	const subs = 5
	var received int64
	done := make(chan struct{}, subs)
	start := make(chan struct{})
	for i := 0; i < subs; i++ {
		go func() {
			s, err := hub.Subscribe(ctx, 0)
			if err != nil {
				t.Errorf("subscribe: %v", err)
				return
			}
			defer s.Close()
			<-start
			for {
				select {
				case _, ok := <-s.Events():
					if !ok {
						return
					}
					if atomic.AddInt64(&received, 1) >= int64(subs*10) {
						done <- struct{}{}
						return
					}
				case <-time.After(2 * time.Second):
					return
				}
			}
		}()
	}
	appendEvents(t, st, 10)
	close(start)
	require.Eventually(t, func() bool {
		hub.Flush(ctx)
		return atomic.LoadInt64(&received) >= int64(subs*10)
	}, 3*time.Second, 5*time.Millisecond)
}
