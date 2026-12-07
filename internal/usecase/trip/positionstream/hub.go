package positionstream

import (
	"context"
	"errors"
	"sync"

	"github.com/google/uuid"

	"github.com/keyra88/tripgo/internal/model"
)

var (
	ErrClosed         = errors.New("position streaming is shutting down")
	ErrSlowSubscriber = errors.New("position subscriber fell behind")
)

type Hub struct {
	mu     sync.Mutex
	trips  map[uuid.UUID]*tripState
	buffer int
	done   chan struct{}
}

type tripState struct {
	writing     chan struct{}
	writers     int
	subscribers map[*Subscription]struct{}
}

type Subscription struct {
	ctx       context.Context
	cancel    context.CancelCauseFunc
	positions chan model.Position
	finished  chan struct{}
	remove    func()
}

func New(buffer int) *Hub {
	return &Hub{trips: make(map[uuid.UUID]*tripState), buffer: buffer, done: make(chan struct{})}
}

func (h *Hub) Subscribe(ctx context.Context, id uuid.UUID) (*Subscription, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	select {
	case <-h.done:
		return nil, ErrClosed
	default:
	}
	watchCtx, cancel := context.WithCancelCause(ctx)
	state := h.trip(id)
	sub := &Subscription{
		ctx: watchCtx, cancel: cancel, positions: make(chan model.Position, h.buffer),
		finished: make(chan struct{}),
	}
	sub.remove = func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(state.subscribers, sub)
		h.removeIdleTrip(id, state)
	}
	state.subscribers[sub] = struct{}{}
	return sub, nil
}

func (s *Subscription) Context() context.Context         { return s.ctx }
func (s *Subscription) Positions() <-chan model.Position { return s.positions }
func (s *Subscription) Finished() <-chan struct{}        { return s.finished }

func (s *Subscription) Close() {
	s.cancel(context.Canceled)
	s.remove()
}

func (h *Hub) Done() <-chan struct{} {
	return h.done
}

func (h *Hub) Shutdown() {
	h.mu.Lock()
	defer h.mu.Unlock()
	select {
	case <-h.done:
		return
	default:
		close(h.done)
	}
	for id, state := range h.trips {
		for sub := range state.subscribers {
			sub.cancel(ErrClosed)
		}
		clear(state.subscribers)
		h.removeIdleTrip(id, state)
	}
}

func (h *Hub) publish(position model.Position) {
	h.mu.Lock()
	defer h.mu.Unlock()
	state := h.trips[position.TripID]
	for sub := range state.subscribers {
		select {
		case sub.positions <- position:
		default:
			delete(state.subscribers, sub)
			sub.cancel(ErrSlowSubscriber)
		}
	}
}

func (h *Hub) finish(id uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	state := h.trips[id]
	for sub := range state.subscribers {
		close(sub.positions)
		close(sub.finished)
	}
	clear(state.subscribers)
}

func (h *Hub) trip(id uuid.UUID) *tripState {
	state := h.trips[id]
	if state == nil {
		state = &tripState{writing: make(chan struct{}, 1), subscribers: make(map[*Subscription]struct{})}
		h.trips[id] = state
	}
	return state
}

func (h *Hub) removeIdleTrip(id uuid.UUID, state *tripState) {
	if h.trips[id] == state && state.writers == 0 && len(state.subscribers) == 0 {
		delete(h.trips, id)
	}
}

func (h *Hub) lockWrites(ctx context.Context, id uuid.UUID) (func(), error) {
	h.mu.Lock()
	state := h.trip(id)
	state.writers++
	h.mu.Unlock()

	release := func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		state.writers--
		h.removeIdleTrip(id, state)
	}
	select {
	case state.writing <- struct{}{}:
		return func() {
			<-state.writing
			release()
		}, nil
	case <-ctx.Done():
		release()
		return nil, ctx.Err()
	}
}
