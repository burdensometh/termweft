package capture

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	DefaultLimit = 2 << 20
	MinLimit     = 32 << 10
	MaxLimit     = 128 << 20
)

type Journal struct {
	mu     sync.RWMutex
	events []Event
	head   int
	bounds Bounds
}

func ValidateLimit(limit int) error {
	if limit < MinLimit || limit > MaxLimit {
		return fmt.Errorf("retention must be between %d and %d bytes", MinLimit, MaxLimit)
	}
	return nil
}

func NewJournal(limit int) (*Journal, error) {
	if err := ValidateLimit(limit); err != nil {
		return nil, err
	}
	return &Journal{bounds: Bounds{
		First: 1, Next: 1, Limit: limit, Generation: 1, GenerationFloor: 1,
	}}, nil
}

func (j *Journal) Append(e Event) (Event, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.bounds.Closed {
		return Event{}, ErrClosed
	}
	e.Seq = j.bounds.Next
	if e.At.IsZero() {
		e.At = time.Now().UTC()
	}
	e.Offset = j.bounds.ByteNext
	e.NextOffset = e.Offset + uint64(len(e.Data))
	if e.Generation != 0 {
		return Event{}, errors.New("event generation is assigned by the journal")
	}
	switch e.Kind {
	case Started:
		if j.bounds.Next != 1 {
			return Event{}, errors.New("started event must open the recording")
		}
		e.Generation = 1
	case Resize:
		e.Generation = j.bounds.Generation + 1
	case Output:
		// Output belongs to the generation currently in effect; the journal
		// stamps it under the same lock that publishes resize events, so the
		// two can never interleave ambiguously.
		e.Generation = j.bounds.Generation
	default:
		// Control events keep a zero generation and are attributed by sequence.
	}
	if err := e.Validate(); err != nil {
		return Event{}, err
	}
	if eventCost(e) > j.bounds.Limit {
		return Event{}, errors.New("single event exceeds retention")
	}
	e = cloneEvent(e)
	j.events = append(j.events, e)
	j.bounds.Next++
	if e.Generation != 0 {
		j.bounds.Generation = e.Generation
	}
	j.bounds.ByteNext = e.NextOffset
	j.bounds.RetainedBytes += len(e.Data)
	j.bounds.Used += eventCost(e)
	j.trim()
	return cloneEvent(e), nil
}

func (j *Journal) trim() {
	for j.bounds.Used > j.bounds.Limit && j.head < len(j.events) {
		e := j.events[j.head]
		j.events[j.head] = Event{}
		j.head++
		j.bounds.Used -= eventCost(e)
		j.bounds.RetainedBytes -= len(e.Data)
		j.bounds.First = e.Seq + 1
		j.bounds.ByteFloor = e.NextOffset
		if e.Generation != 0 {
			j.bounds.GenerationFloor = e.Generation
		}
		j.bounds.Discarded++
	}
	if j.head >= 64 && j.head >= len(j.events)/2 {
		remaining := copy(j.events, j.events[j.head:])
		clear(j.events[remaining:])
		j.events = j.events[:remaining]
		j.head = 0
	}
}

func (j *Journal) SetLimit(limit int) error {
	if err := ValidateLimit(limit); err != nil {
		return err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.bounds.Closed {
		return ErrClosed
	}
	j.bounds.Limit = limit
	j.trim()
	return nil
}

func (j *Journal) Close() Bounds {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.bounds.Closed = true
	return j.bounds
}

func (j *Journal) Bounds() Bounds {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.bounds
}

func (j *Journal) Page(from uint64, limit int) (Page, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return readPage(j.events[j.head:], j.bounds, from, limit)
}

// View copies the index so long-running replay does not block ingestion.
// Event payloads in the index are immutable.
func (j *Journal) View() *View {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return &View{events: append([]Event(nil), j.events[j.head:]...), bounds: j.bounds}
}

type View struct {
	events []Event
	bounds Bounds
}

func (v *View) Bounds() Bounds { return v.bounds }

func (v *View) Page(from uint64, limit int) (Page, error) {
	return readPage(v.events, v.bounds, from, limit)
}

func (v *View) Events() []Event {
	events := make([]Event, len(v.events))
	for i, event := range v.events {
		events[i] = cloneEvent(event)
	}
	return events
}

func restoreView(bounds Bounds, events []Event) (*View, error) {
	if bounds.First == 0 || bounds.Next < bounds.First || bounds.Next-bounds.First != uint64(len(events)) {
		return nil, errors.New("archive event interval does not match contents")
	}
	if err := ValidateLimit(bounds.Limit); err != nil {
		return nil, err
	}
	if bounds.Discarded != bounds.First-1 {
		return nil, errors.New("archive discard count does not match event floor")
	}
	if bounds.First == 1 && bounds.ByteFloor != 0 {
		return nil, errors.New("archive byte floor without discarded events")
	}
	if bounds.Generation == 0 || bounds.GenerationFloor == 0 || bounds.GenerationFloor > bounds.Generation {
		return nil, errors.New("archive generation bounds are invalid")
	}
	if bounds.First == 1 && bounds.GenerationFloor != 1 {
		return nil, errors.New("archive generation floor without discarded events")
	}
	offset := bounds.ByteFloor
	used, retained := 0, 0
	lastGeneration := bounds.GenerationFloor
	for i, event := range events {
		if err := event.Validate(); err != nil {
			return nil, fmt.Errorf("event %d: %w", event.Seq, err)
		}
		if event.Seq != bounds.First+uint64(i) || event.Offset != offset {
			return nil, fmt.Errorf("discontinuous archive event at %d", event.Seq)
		}
		if event.Generation != 0 {
			if event.Generation < lastGeneration || event.Generation > bounds.Generation {
				return nil, fmt.Errorf("event %d breaks window generation order", event.Seq)
			}
			lastGeneration = event.Generation
		}
		offset = event.NextOffset
		used += eventCost(event)
		retained += len(event.Data)
	}
	if offset != bounds.ByteNext || used != bounds.Used || retained != bounds.RetainedBytes || used > bounds.Limit {
		return nil, errors.New("archive totals do not match contents")
	}
	if lastGeneration != bounds.Generation {
		return nil, errors.New("archive generation does not reach its current generation")
	}
	return &View{events: events, bounds: bounds}, nil
}
