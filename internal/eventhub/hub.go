package eventhub

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/store"
)

// Hub distributes persisted stream events to SSE subscribers. It polls the
// event table on a ticker, replays from a subscriber's last position within the
// replay window, and drops slow consumers so one lagging client cannot stall the
// whole stream.
type Hub struct {
	repo         store.EventRepository
	exec         store.Executor
	clock        domain.Clock
	logger       logging.Logger
	buffer       int
	pollInterval time.Duration
	replayWindow int64
	batchSize    int

	mu      sync.Mutex
	subs    map[int64]*subscriber
	nextSub int64
	stopped bool
}

// New creates a Hub. The exec is used for non-transactional reads of events.
func New(repo store.EventRepository, exec store.Executor, clock domain.Clock, logger logging.Logger, buffer, pollMs int, replayWindow int64) *Hub {
	return &Hub{
		repo:         repo,
		exec:         exec,
		clock:        clock,
		logger:       logger,
		buffer:       buffer,
		pollInterval: time.Duration(pollMs) * time.Millisecond,
		replayWindow: replayWindow,
		batchSize:    256,
		subs:         make(map[int64]*subscriber),
	}
}

type subscriber struct {
	id      int64
	pos     int64
	ch      chan domain.StreamEvent
	mu      sync.Mutex
	dropped bool
}

func (s *subscriber) deliver(e domain.StreamEvent) bool {
	s.mu.Lock()
	if s.dropped {
		s.mu.Unlock()
		return false
	}
	s.mu.Unlock()
	select {
	case s.ch <- e:
		s.mu.Lock()
		s.pos = e.Seq
		s.mu.Unlock()
		return true
	default:
		s.mu.Lock()
		if !s.dropped {
			s.dropped = true
			close(s.ch)
		}
		s.mu.Unlock()
		return false
	}
}

// Dropped reports whether this subscriber was ejected as a slow consumer.
func (s *subscriber) Dropped() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dropped
}

// Subscription is a handle to an active SSE subscription.
type Subscription struct {
	sub *subscriber
	hub *Hub
}

// Events returns the channel the SSE handler reads from.
func (s *Subscription) Events() <-chan domain.StreamEvent { return s.sub.ch }

// Dropped reports whether the hub dropped this subscriber for being too slow.
func (s *Subscription) Dropped() bool { return s.sub.Dropped() }

// Close removes the subscription from the hub. It is safe to call repeatedly.
func (s *Subscription) Close() {
	s.hub.mu.Lock()
	delete(s.hub.subs, s.sub.id)
	s.hub.mu.Unlock()
}

// Subscribe registers a new subscriber starting after pos. If pos is older than
// the replay window allows, it returns a position-out-of-window error so the
// caller can tell the client to reset.
func (h *Hub) Subscribe(ctx context.Context, pos int64) (*Subscription, error) {
	latest, err := h.repo.LatestSeq(ctx, h.exec)
	if err != nil {
		return nil, err
	}
	if latest-pos > h.replayWindow {
		return nil, domain.ErrPositionOutOfWindow
	}
	s := &subscriber{
		id:  0,
		pos: pos,
		ch:  make(chan domain.StreamEvent, h.buffer),
	}
	h.mu.Lock()
	if h.stopped {
		h.mu.Unlock()
		return nil, errors.New("event hub stopped")
	}
	h.nextSub++
	s.id = h.nextSub
	h.subs[s.id] = s
	h.mu.Unlock()
	return &Subscription{sub: s, hub: h}, nil
}

// Run starts the distribution loop until ctx is cancelled or Stop is called.
// It is the background executor responsible for change distribution.
func (h *Hub) Run(ctx context.Context) {
	ticker := time.NewTicker(h.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.distribute(ctx)
		}
	}
}

// Flush runs one distribution pass immediately; used by tests to avoid sleeps.
func (h *Hub) Flush(ctx context.Context) { h.distribute(ctx) }

func (h *Hub) distribute(ctx context.Context) {
	h.mu.Lock()
	if len(h.subs) == 0 || h.stopped {
		h.mu.Unlock()
		return
	}
	minPos := int64(math.MaxInt64)
	snapshot := make([]*subscriber, 0, len(h.subs))
	for _, s := range h.subs {
		snapshot = append(snapshot, s)
		if s.pos < minPos {
			minPos = s.pos
		}
	}
	h.mu.Unlock()

	for len(snapshot) > 0 {
		events, err := h.repo.ListFrom(ctx, h.exec, minPos, h.batchSize)
		if err != nil {
			h.logger.Error(ctx, "event hub list events failed", "error", err.Error())
			return
		}
		if len(events) == 0 {
			return
		}
		for _, e := range events {
			h.mu.Lock()
			for _, s := range h.subs {
				if e.Seq > s.pos {
					if !s.deliver(e) {
						h.logger.Warn(ctx, "slow consumer dropped", "subscriber", s.id)
					}
				}
			}
			h.mu.Unlock()
		}
		if int64(len(events)) < int64(h.batchSize) {
			return
		}
		// recompute minPos among remaining active subscribers
		h.mu.Lock()
		minPos = int64(math.MaxInt64)
		for _, s := range h.subs {
			if s.pos < minPos {
				minPos = s.pos
			}
		}
		h.mu.Unlock()
		if minPos == math.MaxInt64 {
			return
		}
	}
}

// Stop closes all subscriber channels and prevents new subscriptions. Existing
// SSE handlers observe closed channels and end their responses.
func (h *Hub) Stop() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.stopped = true
	for _, s := range h.subs {
		s.mu.Lock()
		if !s.dropped {
			s.dropped = false
			close(s.ch)
		}
		s.mu.Unlock()
	}
	h.subs = make(map[int64]*subscriber)
}

// Replay returns events strictly after fromSeq up to limit, for the replay
// endpoint. It does not require an active subscription.
func (h *Hub) Replay(ctx context.Context, fromSeq int64, limit int) ([]domain.StreamEvent, error) {
	if limit < 1 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	return h.repo.ListFrom(ctx, h.exec, fromSeq, limit)
}

// LatestSeq returns the highest event sequence currently persisted.
func (h *Hub) LatestSeq(ctx context.Context) (int64, error) {
	return h.repo.LatestSeq(ctx, h.exec)
}
