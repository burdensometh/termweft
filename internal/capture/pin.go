package capture

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
	"unicode/utf8"
)

// Pin retention keeps the recording between two operator marks alive after the
// ordinary rolling history has evicted it. Several pins may overlap; the
// board accounts for the union of the covered event coordinates so shared
// content occupies capacity exactly once.
const (
	// DefaultPinLimit is the union cost budget used when a run does not name
	// its own pin capacity. The session retention budget is the usual fallback.
	DefaultPinLimit = 1 << 20
	MinPinLimit     = 128
	MaxPinLimit     = MaxLimit
	MaxPins         = 512
	MaxPinName      = 128
)

var (
	ErrPinCapacity = errors.New("pinned marker range exceeds session capacity")
	ErrPinNotFound = errors.New("pinned range not found")
	ErrPinRange    = errors.New("marker range is invalid or no longer fully retained")
	ErrPinExists   = errors.New("pinned range identifier already exists")
)

// Pin is one retained marker range. Events are immutable copies spanning the
// inclusive event-sequence interval between the two boundary mark events.
type Pin struct {
	ID         string    `json:"id"`
	Name       string    `json:"name,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
	FromSeq    uint64    `json:"from_seq"`
	ToSeq      uint64    `json:"to_seq"`
	FromOffset uint64    `json:"from_offset"`
	ToOffset   uint64    `json:"to_offset"`
	Events     []Event   `json:"events"`
	Cost       int       `json:"cost"`
	Bytes      int       `json:"bytes"`
}

// PinSummary is the list view of a pin without its event payload.
type PinSummary struct {
	ID         string    `json:"id"`
	Name       string    `json:"name,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
	FromSeq    uint64    `json:"from_seq"`
	ToSeq      uint64    `json:"to_seq"`
	FromOffset uint64    `json:"from_offset"`
	ToOffset   uint64    `json:"to_offset"`
	Cost       int       `json:"cost"`
	Bytes      int       `json:"bytes"`
}

func (p *Pin) Summary() PinSummary {
	if p == nil {
		return PinSummary{}
	}
	return PinSummary{
		ID: p.ID, Name: p.Name, CreatedAt: p.CreatedAt,
		FromSeq: p.FromSeq, ToSeq: p.ToSeq, FromOffset: p.FromOffset, ToOffset: p.ToOffset,
		Cost: p.Cost, Bytes: p.Bytes,
	}
}

// PinUsage describes the union footprint of every live pin. Used and Bytes
// count each covered event/byte once, regardless of how many ranges overlap.
type PinUsage struct {
	Capacity     int `json:"capacity"`
	Used         int `json:"used"`
	Bytes        int `json:"bytes"`
	Pins         int `json:"pins"`
	OverlapCost  int `json:"overlap_cost"`
	OverlapBytes int `json:"overlap_bytes"`
}

// PinCapacityError reports a rejected admission without mutating the board.
type PinCapacityError struct {
	Capacity  int
	Used      int
	Increment int
}

func (e *PinCapacityError) Error() string {
	return fmt.Sprintf("%s: union cost %d + new range %d exceeds capacity %d (currently used %d)",
		ErrPinCapacity, e.Used, e.Increment, e.Capacity, e.Used)
}

func (e *PinCapacityError) Unwrap() error { return ErrPinCapacity }

func ValidatePinLimit(limit int) error {
	if limit < MinPinLimit || limit > MaxPinLimit {
		return fmt.Errorf("pin capacity must be between %d and %d bytes", MinPinLimit, MaxPinLimit)
	}
	return nil
}

// NormalizePinLimit applies the default when zero and validates explicit
// values. A negative value is rejected.
func NormalizePinLimit(limit int) (int, error) {
	if limit == 0 {
		return DefaultPinLimit, nil
	}
	if err := ValidatePinLimit(limit); err != nil {
		return 0, err
	}
	return limit, nil
}

// PinBoard is the concurrency-safe union ledger for one session.
type PinBoard struct {
	mu    sync.RWMutex
	limit int
	pins  map[string]*Pin
	order []string
	union map[uint64]Event
	refs  map[uint64]int
	used  int
	bytes int
}

func NewPinBoard(limit int) (*PinBoard, error) {
	limit, err := NormalizePinLimit(limit)
	if err != nil {
		return nil, err
	}
	return &PinBoard{
		limit: limit,
		pins:  make(map[string]*Pin),
		union: make(map[uint64]Event),
		refs:  make(map[uint64]int),
	}, nil
}

// Limit returns the configured union capacity.
func (b *PinBoard) Limit() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.limit
}

// Add validates and admits a pin. The supplied events must be the complete
// contiguous sequence interval [FromSeq, ToSeq]. Admission is atomic: a
// capacity or range failure leaves every existing pin untouched.
func (b *PinBoard) Add(pin *Pin) (*Pin, PinUsage, error) {
	if pin == nil {
		return nil, PinUsage{}, fmt.Errorf("%w: missing pin", ErrPinRange)
	}
	if len(pin.ID) == 0 || len(pin.ID) > ValidIDLen || len(pin.Name) > MaxPinName || !utf8Valid(pin.Name) {
		return nil, PinUsage{}, fmt.Errorf("%w: invalid pin identifier or name", ErrPinRange)
	}
	if pin.FromSeq == 0 || pin.ToSeq < pin.FromSeq || len(pin.Events) == 0 {
		return nil, PinUsage{}, fmt.Errorf("%w: empty or reversed range", ErrPinRange)
	}
	if len(b.pins) >= MaxPins {
		return nil, PinUsage{}, fmt.Errorf("%w: at most %d retained ranges", ErrPinCapacity, MaxPins)
	}

	events := make([]Event, len(pin.Events))
	cost, bytesTotal := 0, 0
	for i, e := range pin.Events {
		if e.Seq != pin.FromSeq+uint64(i) {
			return nil, PinUsage{}, fmt.Errorf("%w: event sequence discontinuity at position %d", ErrPinRange, i)
		}
		events[i] = cloneEvent(e)
		c := eventCost(events[i])
		cost += c
		bytesTotal += len(events[i].Data)
	}
	first, last := events[0], events[len(events)-1]
	if first.Kind != Mark || last.Kind != Mark {
		return nil, PinUsage{}, fmt.Errorf("%w: range boundaries must be mark events", ErrPinRange)
	}
	if pin.FromSeq != first.Seq || pin.ToSeq != last.Seq {
		return nil, PinUsage{}, fmt.Errorf("%w: coordinates do not match events", ErrPinRange)
	}
	if pin.FromOffset != first.Offset || pin.ToOffset != last.NextOffset {
		return nil, PinUsage{}, fmt.Errorf("%w: byte coordinates do not match events", ErrPinRange)
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.pins[pin.ID]; exists {
		return nil, PinUsage{}, fmt.Errorf("%w: %s", ErrPinExists, pin.ID)
	}

	increment := 0
	for _, e := range events {
		if b.refs[e.Seq] == 0 {
			increment += eventCost(e)
		}
	}
	if b.used+increment > b.limit {
		return nil, PinUsage{}, &PinCapacityError{Capacity: b.limit, Used: b.used, Increment: increment}
	}

	stored := &Pin{
		ID: pin.ID, Name: pin.Name, CreatedAt: pin.CreatedAt,
		FromSeq: pin.FromSeq, ToSeq: pin.ToSeq,
		FromOffset: pin.FromOffset, ToOffset: pin.ToOffset,
		Events: events, Cost: cost, Bytes: bytesTotal,
	}
	if stored.CreatedAt.IsZero() {
		stored.CreatedAt = time.Now().UTC()
	}
	b.pins[stored.ID] = stored
	b.order = append(b.order, stored.ID)
	for _, e := range events {
		if b.refs[e.Seq] == 0 {
			b.union[e.Seq] = cloneEvent(e)
			b.used += eventCost(e)
			b.bytes += len(e.Data)
		}
		b.refs[e.Seq]++
	}
	return clonePin(stored), b.usageLocked(), nil
}

// Remove releases a pin by ID (or unique name). Shared events stay in the
// union while other pins still cover them.
func (b *PinBoard) Remove(key string) (PinSummary, PinUsage, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	id := key
	pin, ok := b.pins[id]
	if !ok {
		matches := []string{}
		for _, candidate := range b.order {
			if b.pins[candidate].Name == key && key != "" {
				matches = append(matches, candidate)
			}
		}
		if len(matches) == 1 {
			id = matches[0]
			pin = b.pins[id]
			ok = true
		}
	}
	if !ok {
		return PinSummary{}, b.usageLocked(), fmt.Errorf("%w: %s", ErrPinNotFound, key)
	}
	for _, e := range pin.Events {
		b.refs[e.Seq]--
		if b.refs[e.Seq] <= 0 {
			delete(b.refs, e.Seq)
			delete(b.union, e.Seq)
			b.used -= eventCost(e)
			b.bytes -= len(e.Data)
		}
	}
	delete(b.pins, id)
	for i, candidate := range b.order {
		if candidate == id {
			b.order = append(b.order[:i], b.order[i+1:]...)
			break
		}
	}
	return pin.Summary(), b.usageLocked(), nil
}

func (b *PinBoard) Get(id string) (*Pin, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	pin, ok := b.pins[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrPinNotFound, id)
	}
	return clonePin(pin), nil
}

func (b *PinBoard) List() []PinSummary {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]PinSummary, 0, len(b.order))
	for _, id := range b.order {
		out = append(out, b.pins[id].Summary())
	}
	return out
}

func (b *PinBoard) Usage() PinUsage {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.usageLocked()
}

func (b *PinBoard) usageLocked() PinUsage {
	overlapCost, overlapBytes := 0, 0
	for _, id := range b.order {
		p := b.pins[id]
		overlapCost += p.Cost
		overlapBytes += p.Bytes
	}
	return PinUsage{
		Capacity:     b.limit,
		Used:         b.used,
		Bytes:        b.bytes,
		Pins:         len(b.order),
		OverlapCost:  max(overlapCost-b.used, 0),
		OverlapBytes: max(overlapBytes-b.bytes, 0),
	}
}

// UnionEvents returns the distinct retained events in sequence order.
func (b *PinBoard) UnionEvents() []Event {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]Event, 0, len(b.union))
	for _, e := range b.union {
		out = append(out, cloneEvent(e))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out
}

// MarkEvents returns all boundary mark events held by the board, ordered.
func (b *PinBoard) MarkEvents() []Event {
	events := b.UnionEvents()
	out := make([]Event, 0)
	for _, e := range events {
		if e.Kind == Mark {
			out = append(out, e)
		}
	}
	return out
}

func clonePin(p *Pin) *Pin {
	if p == nil {
		return nil
	}
	cp := *p
	cp.Events = make([]Event, len(p.Events))
	for i, e := range p.Events {
		cp.Events[i] = cloneEvent(e)
	}
	return &cp
}

// ValidIDLen is the maximum generated/client pin identifier length.
const ValidIDLen = 64

func utf8Valid(s string) bool { return utf8.ValidString(s) }
