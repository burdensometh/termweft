package session

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"time"
	"unicode/utf8"

	"termweft/internal/capture"
)

// PinRequest identifies the two operator marks that bound a retained range.
// Sequence numbers are the primary coordinate; MarkFrom/MarkTo optionally
// resolve exact mark messages when sequence numbers are not at hand.
type PinRequest struct {
	Name     string
	From     uint64
	To       uint64
	MarkFrom string
	MarkTo   string
}

// PinAck is the result of a successful pin admission.
type PinAck struct {
	Pin   *capture.Pin     `json:"pin"`
	Usage capture.PinUsage `json:"usage"`
}

func makePinID() (string, error) {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return "pin-" + hex.EncodeToString(raw[:]), nil
}

// availableEvents merges the live journal snapshot with events held by
// existing pins. The journal copy wins for identical sequences. Callers hold
// r.mu.
func (r *Run) availableEventsLocked(view *capture.View) ([]capture.Event, map[uint64]capture.Event) {
	bySeq := make(map[uint64]capture.Event)
	if view != nil {
		for _, e := range view.Events() {
			bySeq[e.Seq] = e
		}
	}
	for _, e := range r.pins.UnionEvents() {
		if _, ok := bySeq[e.Seq]; !ok {
			bySeq[e.Seq] = e
		}
	}
	ordered := make([]capture.Event, 0, len(bySeq))
	for _, e := range bySeq {
		ordered = append(ordered, e)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Seq < ordered[j].Seq })
	return ordered, bySeq
}

func resolveBoundary(seq uint64, message string, side string, marks []capture.Event) (uint64, error) {
	if seq != 0 {
		return seq, nil
	}
	if message == "" {
		return 0, fmt.Errorf("%w: %s boundary requires a mark sequence or message", capture.ErrPinRange, side)
	}
	if !utf8.ValidString(message) || len(message) > 4096 {
		return 0, fmt.Errorf("%w: invalid mark message", capture.ErrPinRange)
	}
	var matches []uint64
	for _, e := range marks { // marks are ordered by sequence
		if e.Kind == capture.Mark && e.Message == message {
			matches = append(matches, e.Seq)
		}
	}
	if len(matches) == 0 {
		return 0, fmt.Errorf("%w: no mark with message %q", capture.ErrPinRange, message)
	}
	// The start boundary uses the first matching mark, the end boundary the
	// last, giving deterministic behavior for repeated annotations.
	if side == "from" {
		return matches[0], nil
	}
	return matches[len(matches)-1], nil
}

// PinRange retains the inclusive recording interval between two marks.
// Admission is atomic against the session pin capacity: a rejection changes
// neither the board nor the journal, and every earlier pin stays readable.
func (r *Run) PinRange(req PinRequest) (*capture.Pin, capture.PinUsage, error) {
	if len(req.Name) > capture.MaxPinName || !utf8.ValidString(req.Name) {
		return nil, capture.PinUsage{}, fmt.Errorf("%w: pin name must be at most %d UTF-8 bytes", capture.ErrPinRange, capture.MaxPinName)
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	view := r.history.View()
	ordered, bySeq := r.availableEventsLocked(view)
	marks := make([]capture.Event, 0)
	for _, e := range ordered {
		if e.Kind == capture.Mark {
			marks = append(marks, e)
		}
	}
	fromSeq, err := resolveBoundary(req.From, req.MarkFrom, "from", marks)
	if err != nil {
		return nil, capture.PinUsage{}, err
	}
	toSeq, err := resolveBoundary(req.To, req.MarkTo, "to", marks)
	if err != nil {
		return nil, capture.PinUsage{}, err
	}
	if fromSeq == 0 || toSeq == 0 || fromSeq > toSeq {
		return nil, capture.PinUsage{}, fmt.Errorf("%w: start mark follows end mark", capture.ErrPinRange)
	}
	fromMark, ok := bySeq[fromSeq]
	if !ok || fromMark.Kind != capture.Mark {
		return nil, capture.PinUsage{}, fmt.Errorf("%w: start sequence %d is not an available mark", capture.ErrPinRange, fromSeq)
	}
	toMark, ok := bySeq[toSeq]
	if !ok || toMark.Kind != capture.Mark {
		return nil, capture.PinUsage{}, fmt.Errorf("%w: end sequence %d is not an available mark", capture.ErrPinRange, toSeq)
	}

	events := make([]capture.Event, 0, toSeq-fromSeq+1)
	for seq := fromSeq; seq <= toSeq; seq++ {
		e, ok := bySeq[seq]
		if !ok {
			return nil, capture.PinUsage{}, fmt.Errorf("%w: event sequence %d was already rolled away outside a retained range", capture.ErrPinRange, seq)
		}
		events = append(events, e)
	}

	id, err := makePinID()
	if err != nil {
		return nil, capture.PinUsage{}, err
	}
	draft := &capture.Pin{
		ID:         id,
		Name:       req.Name,
		CreatedAt:  time.Now().UTC(),
		FromSeq:    fromSeq,
		ToSeq:      toSeq,
		FromOffset: fromMark.Offset,
		ToOffset:   toMark.NextOffset,
		Events:     events,
	}
	pin, usage, err := r.pins.Add(draft)
	if err != nil {
		return nil, capture.PinUsage{}, err
	}

	// Record the retention decision in the event stream while the run is
	// live. A closed/finished recording keeps its board for review.
	if r.phase == Running {
		message := fmt.Sprintf("pin id=%s range=%d-%d", pin.ID, pin.FromSeq, pin.ToSeq)
		if _, emitErr := r.emitLocked(capture.Event{Kind: capture.Policy, Message: message}); emitErr != nil {
			// The pin itself is committed and authoritative; surfacing the
			// audit event failure must not roll the admission back.
			r.fault = emitErr.Error()
		}
	}
	return pin, usage, nil
}

func (r *Run) ListPins() []capture.PinSummary {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.pins.List()
}

func (r *Run) Pin(id string) (*capture.Pin, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.pins.Get(id)
}

func (r *Run) Unpin(key string) (capture.PinSummary, capture.PinUsage, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	summary, usage, err := r.pins.Remove(key)
	if err != nil {
		return summary, usage, err
	}
	if r.phase == Running {
		message := fmt.Sprintf("unpin id=%s", summary.ID)
		if _, emitErr := r.emitLocked(capture.Event{Kind: capture.Policy, Message: message}); emitErr != nil {
			r.fault = emitErr.Error()
		}
	}
	return summary, usage, nil
}

// SnapshotRecording returns the journal snapshot together with a pin-aware
// merged reader built under the same lock, so the two coordinates agree.
func (r *Run) SnapshotRecording() Recording {
	r.mu.Lock()
	defer r.mu.Unlock()
	view := r.history.View()
	reader := capture.NewPinView(view, r.pins.UnionEvents())
	return Recording{
		Header: capture.Header{ID: r.id, Label: r.name, Opened: r.opened, Size: r.initialSize},
		View:   view,
		Reader: reader,
	}
}

// MergedReader builds a pin-aware reader over an existing journal view. It is
// used by callers that already hold a snapshot.
func (r *Run) MergedReader(base *capture.View) capture.Reader {
	r.mu.Lock()
	defer r.mu.Unlock()
	return capture.NewPinView(base, r.pins.UnionEvents())
}
