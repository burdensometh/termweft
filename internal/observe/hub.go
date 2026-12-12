package observe

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"termweft/internal/capture"
)

const (
	DefaultQueue = 64
	MaxQueue     = 256
	MaxReaders   = 64
	historyPage  = 32
)

var (
	ErrTooManyReaders = errors.New("session has no free observer slots")
	ErrLagged         = errors.New("observer fell behind live delivery")
	ErrEnded          = errors.New("end of live delivery")
	ErrDetached       = errors.New("observer detached")
)

type Hub struct {
	mu      sync.Mutex
	pending map[uint64]*reader
	id      uint64
	queue   int
	closed  bool
	stats   Stats
}

type reader struct {
	events   chan capture.Event
	ending   error
	joined   time.Time
	from     uint64
	replayTo uint64
	next     atomic.Uint64
}

type Subscription struct {
	hub     *Hub
	id      uint64
	reader  *reader
	history capture.Reader
	bounds  capture.Bounds
	page    []capture.Event
}

type Report struct {
	Next     uint64         `json:"next"`
	ReplayTo uint64         `json:"replay_to"`
	Bounds   capture.Bounds `json:"bounds"`
}

func NewHub(queue int) (*Hub, error) {
	if queue <= 0 || queue > MaxQueue {
		return nil, errors.New("observer queue must be between 1 and 256 events")
	}
	return &Hub{pending: make(map[uint64]*reader), queue: queue}, nil
}

// Attach is called by the session holding the same lock used to publish.
func (h *Hub) Attach(history capture.Reader, start uint64, tail bool) (*Subscription, Report, error) {
	bounds := history.Bounds()
	if tail {
		start = bounds.Next
	}
	if start == 0 {
		start = bounds.First
	}
	if start < bounds.First || start > bounds.Next {
		err := capture.ErrBeforeFloor
		if start > bounds.Next {
			err = capture.ErrAhead
		}
		return nil, Report{}, &capture.PositionError{Requested: start, Bounds: bounds, Cause: err}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.pending) >= MaxReaders {
		return nil, Report{}, ErrTooManyReaders
	}
	r := &reader{events: make(chan capture.Event, h.queue), joined: time.Now().UTC(),
		from: start, replayTo: bounds.Next}
	h.id++
	h.stats.Attached++
	s := &Subscription{hub: h, id: h.id, reader: r, history: history, bounds: bounds}
	r.next.Store(start)
	if h.closed {
		h.stats.Finished++
		r.finish(ErrEnded)
	} else {
		h.pending[s.id] = r
	}
	return s, Report{Next: start, ReplayTo: bounds.Next, Bounds: bounds}, nil
}

func (r *reader) finish(reason error) {
	r.ending = reason
	close(r.events)
}

func (h *Hub) Publish(event capture.Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.stats.Published++
	for id, reader := range h.pending {
		select {
		case reader.events <- event:
			h.stats.HighWater = max(h.stats.HighWater, len(reader.events))
		default:
			h.stats.Overflowed++
			reader.finish(ErrLagged)
			delete(h.pending, id)
		}
	}
}

func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	for id, reader := range h.pending {
		h.stats.Finished++
		reader.finish(ErrEnded)
		delete(h.pending, id)
	}
}

func (h *Hub) Count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.pending)
}

func (s *Subscription) Close() {
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	if active, ok := s.hub.pending[s.id]; ok {
		s.hub.stats.Detached++
		active.finish(ErrDetached)
		delete(s.hub.pending, s.id)
	}
}

func (s *Subscription) Cursor() uint64 { return s.reader.next.Load() }

// Bounds reports the retained span captured when the subscription attached.
func (s *Subscription) Bounds() capture.Bounds { return s.bounds }

func (s *Subscription) Next(ctx context.Context) (capture.Event, error) {
	next := s.Cursor()
	if err := ctx.Err(); err != nil {
		return capture.Event{}, err
	}
	if next < s.bounds.Next {
		if len(s.page) == 0 {
			page, err := s.history.Page(next, historyPage)
			if err != nil {
				return capture.Event{}, err
			}
			s.page = page.Events
		}
		if len(s.page) == 0 {
			return capture.Event{}, errors.New("observer could not advance through history")
		}
		event := s.page[0]
		s.page = s.page[1:]
		s.reader.next.Add(1)
		return event, nil
	}
	s.history = nil
	select {
	case event, ok := <-s.reader.events:
		if !ok {
			return capture.Event{}, s.reader.ending
		}
		if event.Seq != next {
			return capture.Event{}, ErrLagged
		}
		s.reader.next.Add(1)
		return event, nil
	case <-ctx.Done():
		return capture.Event{}, ctx.Err()
	}
}
