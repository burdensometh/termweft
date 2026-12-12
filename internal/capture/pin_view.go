package capture

import (
	"errors"
	"sort"
)

// SparseReader is implemented by readers that can serve retained islands in
// addition to a contiguous rolling window. Its byte floor may lie below the
// ordinary Bounds.ByteFloor because pinned ranges survive eviction.
type SparseReader interface {
	Reader
	AvailableByteFloor() uint64
	LocateByte(offset uint64) (uint64, error)
	// MergedEvents returns every retained event in coordinate order, including
	// pinned islands that lie below the ordinary rolling floor.
	MergedEvents() []Event
}

// PinView merges the immutable rolling view of a journal with the distinct
// events held by a PinBoard. Coordinates (Seq/Offset) are never rewritten, so
// pinned content stays readable at its original position after the ordinary
// history has rolled past it. The merged event list is sparse: evicted
// non-pinned intervals are simply absent.
type PinView struct {
	events []Event
	bounds Bounds
}

// NewPinView builds a coordinate-preserving merged reader. Pinned events that
// are already present in the base view (still inside the rolling window) are
// deduplicated by sequence.
func NewPinView(base *View, pinned []Event) *PinView {
	bounds := Bounds{}
	var baseEvents []Event
	if base != nil {
		bounds = base.Bounds()
		baseEvents = base.events
	}
	merged := make([]Event, 0, len(pinned)+len(baseEvents))
	seen := make(map[uint64]struct{}, len(pinned)+len(baseEvents))
	add := func(e Event) {
		if _, ok := seen[e.Seq]; ok {
			return
		}
		seen[e.Seq] = struct{}{}
		merged = append(merged, cloneEvent(e))
	}
	for _, e := range pinned {
		add(e)
	}
	for _, e := range baseEvents {
		add(e)
	}
	sort.Slice(merged, func(i, j int) bool { return merged[i].Seq < merged[j].Seq })
	return &PinView{events: merged, bounds: bounds}
}

func (v *PinView) Bounds() Bounds { return v.bounds }

func (v *PinView) AvailableByteFloor() uint64 {
	if len(v.events) == 0 {
		return v.bounds.ByteFloor
	}
	return v.events[0].Offset
}

// LocateByte returns the sequence of the first merged event whose output
// interval reaches the requested byte offset.
func (v *PinView) LocateByte(offset uint64) (uint64, error) {
	i := sort.Search(len(v.events), func(i int) bool {
		return v.events[i].NextOffset > offset
	})
	if i == len(v.events) {
		if offset > v.bounds.ByteNext {
			return 0, &PositionError{Requested: offset, Bounds: v.bounds, Cause: ErrAhead}
		}
		return v.bounds.Next, nil
	}
	return v.events[i].Seq, nil
}

// MergedEvents returns all merged events as clones, ordered by sequence.
func (v *PinView) MergedEvents() []Event {
	out := make([]Event, len(v.events))
	for i, e := range v.events {
		out[i] = cloneEvent(e)
	}
	return out
}

// Events is kept as an alias of MergedEvents for snapshot-style callers.
func (v *PinView) Events() []Event { return v.MergedEvents() }

// Page serves an event page with the original coordinates.
//
// Cursors inside the ordinary rolling window ([Bounds.First, Bounds.Next]) use
// the same contiguous semantics as Journal/View. A cursor below the ordinary
// floor is served only when it exactly names a sequence preserved by a pin;
// any other old position remains a history gap, matching the protocol's
// existing eviction contract.
func (v *PinView) Page(from uint64, limit int) (Page, error) {
	if limit <= 0 || limit > 4096 {
		return Page{}, errors.New("event page limit must be within 1..4096")
	}
	b := v.bounds
	if from == 0 {
		from = b.First
	}
	if from > b.Next {
		return Page{}, &PositionError{Requested: from, Bounds: b, Cause: ErrAhead}
	}
	i := sort.Search(len(v.events), func(i int) bool { return v.events[i].Seq >= from })
	if from < b.First {
		if i == len(v.events) || v.events[i].Seq != from {
			return Page{}, &PositionError{Requested: from, Bounds: b, Cause: ErrBeforeFloor}
		}
	} else if i == len(v.events) {
		return Page{Events: []Event{}, Bounds: b, Resume: from}, nil
	}
	count := min(limit, len(v.events)-i)
	out := make([]Event, count)
	for k := range out {
		out[k] = cloneEvent(v.events[i+k])
	}
	return Page{Events: out, Bounds: b, Resume: out[count-1].Seq + 1}, nil
}
