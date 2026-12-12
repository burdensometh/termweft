package capture

import (
	"errors"
	"fmt"
	"time"
	"unicode/utf8"
)

type Kind string

const (
	Started Kind = "started"
	Output  Kind = "output"
	Input   Kind = "input"
	Resize  Kind = "resize"
	Mark    Kind = "mark"
	Signal  Kind = "signal"
	Exit    Kind = "exit"
	Fault   Kind = "fault"
	Policy  Kind = "policy"
)

var (
	ErrBeforeFloor = errors.New("position is outside retained history")
	ErrAhead       = errors.New("position is past the end of the recording")
	ErrClosed      = errors.New("recording is closed")
)

type Size struct {
	Rows uint16 `json:"rows"`
	Cols uint16 `json:"cols"`
}

func (s Size) Validate() error {
	if s.Rows == 0 || s.Rows > 500 || s.Cols == 0 || s.Cols > 1000 {
		return fmt.Errorf("terminal dimensions out of range: %dx%d", s.Rows, s.Cols)
	}
	return nil
}

type Result struct {
	Code        int           `json:"code"`
	Signal      string        `json:"signal,omitempty"`
	Elapsed     time.Duration `json:"elapsed_ns"`
	CompletedAt time.Time     `json:"completed_at"`
	Error       string        `json:"error,omitempty"`
}

type Event struct {
	Seq        uint64    `json:"seq"`
	At         time.Time `json:"at"`
	Kind       Kind      `json:"kind"`
	Offset     uint64    `json:"offset"`
	NextOffset uint64    `json:"next_offset"`
	Generation uint64    `json:"generation,omitempty"`
	Data       []byte    `json:"data,omitempty"`
	Count      int       `json:"count,omitempty"`
	Size       *Size     `json:"size,omitempty"`
	FromSize   *Size     `json:"from_size,omitempty"`
	Result     *Result   `json:"result,omitempty"`
	Message    string    `json:"message,omitempty"`
}

func (e Event) Validate() error {
	if e.Seq == 0 || e.At.IsZero() || e.NextOffset < e.Offset {
		return errors.New("invalid event coordinates")
	}
	if !utf8.ValidString(e.Message) || len(e.Message) > 4096 {
		return errors.New("invalid event message")
	}
	switch e.Kind {
	case Output:
		if len(e.Data) == 0 || len(e.Data) > 65536 || e.NextOffset-e.Offset != uint64(len(e.Data)) {
			return errors.New("output length disagrees with offsets")
		}
		if e.Generation == 0 {
			return errors.New("output is missing its window generation")
		}
		if e.FromSize != nil {
			return errors.New("output event carries a previous size")
		}
	case Started, Resize:
		if e.Size == nil {
			return errors.New("missing terminal size")
		}
		if err := e.Size.Validate(); err != nil {
			return err
		}
		if e.Generation == 0 {
			return errors.New("size event is missing its window generation")
		}
		if e.Kind == Resize {
			if e.FromSize == nil {
				return errors.New("resize event is missing its previous size")
			}
			if err := e.FromSize.Validate(); err != nil {
				return err
			}
			if *e.FromSize == *e.Size {
				return errors.New("resize event does not change dimensions")
			}
		} else if e.FromSize != nil {
			return errors.New("started event carries a previous size")
		}
	case Exit:
		if e.Result == nil || e.Result.CompletedAt.IsZero() || e.Result.Elapsed < 0 {
			return errors.New("missing or invalid process status")
		}
	case Input:
		if e.Count <= 0 || e.Count > 65536 {
			return errors.New("invalid input count")
		}
	case Mark, Signal, Fault, Policy:
	default:
		return fmt.Errorf("unknown event kind %q", e.Kind)
	}
	if e.Kind != Output && (len(e.Data) != 0 || e.NextOffset != e.Offset) {
		return errors.New("control event carries output bytes")
	}
	if e.Kind != Started && e.Kind != Resize && e.Size != nil {
		return errors.New("unexpected terminal size")
	}
	if e.Kind != Resize && e.FromSize != nil {
		return errors.New("unexpected previous size")
	}
	if e.Kind != Output && e.Kind != Started && e.Kind != Resize && e.Generation != 0 {
		return errors.New("generation belongs to output and size events")
	}
	if e.Kind != Exit && e.Result != nil {
		return errors.New("unexpected process status")
	}
	return nil
}

func eventCost(e Event) int {
	return 112 + len(e.Data) + len(e.Message)
}

func cloneEvent(e Event) Event {
	if e.Data != nil {
		e.Data = append([]byte(nil), e.Data...)
	}
	if e.Size != nil {
		s := *e.Size
		e.Size = &s
	}
	if e.FromSize != nil {
		s := *e.FromSize
		e.FromSize = &s
	}
	if e.Result != nil {
		r := *e.Result
		e.Result = &r
	}
	return e
}

type Bounds struct {
	First           uint64 `json:"first"`
	Next            uint64 `json:"next"`
	ByteFloor       uint64 `json:"byte_floor"`
	ByteNext        uint64 `json:"byte_next"`
	Generation      uint64 `json:"generation"`
	GenerationFloor uint64 `json:"generation_floor"`
	RetainedBytes   int    `json:"retained_bytes"`
	Used            int    `json:"used"`
	Limit           int    `json:"limit"`
	Discarded       uint64 `json:"discarded"`
	Closed          bool   `json:"closed"`
}

type PositionError struct {
	Requested uint64
	Bounds    Bounds
	Cause     error
}

func (e *PositionError) Error() string {
	return fmt.Sprintf("%v: %d (events %d..%d, bytes %d..%d)", e.Cause, e.Requested,
		e.Bounds.First, e.Bounds.Next, e.Bounds.ByteFloor, e.Bounds.ByteNext)
}

func (e *PositionError) Unwrap() error { return e.Cause }

type Page struct {
	Events []Event `json:"events"`
	Bounds Bounds  `json:"bounds"`
	Resume uint64  `json:"resume"`
}

type Reader interface {
	Bounds() Bounds
	Page(from uint64, limit int) (Page, error)
}

func readPage(events []Event, b Bounds, from uint64, limit int) (Page, error) {
	if from == 0 {
		from = b.First
	}
	if from < b.First {
		return Page{}, &PositionError{Requested: from, Bounds: b, Cause: ErrBeforeFloor}
	}
	if from > b.Next {
		return Page{}, &PositionError{Requested: from, Bounds: b, Cause: ErrAhead}
	}
	if limit <= 0 || limit > 4096 {
		return Page{}, errors.New("event page limit must be within 1..4096")
	}
	start := int(from - b.First)
	count := min(len(events)-start, limit)
	out := make([]Event, count)
	for i := range out {
		out[i] = cloneEvent(events[start+i])
	}
	return Page{Events: out, Bounds: b, Resume: from + uint64(count)}, nil
}
