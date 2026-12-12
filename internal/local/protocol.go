package local

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"termweft/internal/capture"
	"termweft/internal/observe"
	"termweft/internal/session"
)

const (
	Protocol   = "termweft/1"
	MaxRequest = 256 << 10
)

type Request struct {
	Op              string            `json:"op"`
	ID              string            `json:"id,omitempty"`
	Name            string            `json:"name,omitempty"`
	Argv            []string          `json:"argv,omitempty"`
	Dir             string            `json:"dir,omitempty"`
	Env             map[string]string `json:"env,omitempty"`
	Rows            uint16            `json:"rows,omitempty"`
	Cols            uint16            `json:"cols,omitempty"`
	Mode            string            `json:"mode,omitempty"`
	Retention       int               `json:"retention,omitempty"`
	Data            []byte            `json:"data,omitempty"`
	Message         string            `json:"message,omitempty"`
	Signal          string            `json:"signal,omitempty"`
	Foreground      bool              `json:"foreground,omitempty"`
	Timeout         int               `json:"timeout_ms,omitempty"`
	From            uint64            `json:"from,omitempty"`
	Offset          *uint64           `json:"offset,omitempty"`
	Limit           int               `json:"limit,omitempty"`
	Tail            bool              `json:"tail,omitempty"`
	Archived        bool              `json:"archived,omitempty"`
	Archive         string            `json:"archive,omitempty"`
	At              *time.Time        `json:"at,omitempty"`
	Interval        int               `json:"interval_ms,omitempty"`
	Before          uint64            `json:"before,omitempty"`
	Speed           float64           `json:"speed,omitempty"`
	Members         []WatchMember     `json:"members,omitempty"`
	Against         string            `json:"against,omitempty"`
	AgainstArchived bool              `json:"against_archived,omitempty"`
	IncludeScreen   bool              `json:"include_screen,omitempty"`
	Profile         string            `json:"profile,omitempty"`
	ByteEnd         *uint64           `json:"byte_end,omitempty"`
	// Marker-range retention (pin) requests. Boundary sequences accept the
	// canonical from/to names as well as explicit seq/start/end aliases.
	To          uint64 `json:"to,omitempty"`
	FromSeq     uint64 `json:"from_seq,omitempty"`
	ToSeq       uint64 `json:"to_seq,omitempty"`
	StartSeq    uint64 `json:"start_seq,omitempty"`
	EndSeq      uint64 `json:"end_seq,omitempty"`
	Start       uint64 `json:"start,omitempty"`
	End         uint64 `json:"end,omitempty"`
	MarkFrom    string `json:"mark_from,omitempty"`
	MarkTo      string `json:"mark_to,omitempty"`
	FromMark    string `json:"from_mark,omitempty"`
	ToMark      string `json:"to_mark,omitempty"`
	PinID       string `json:"pin_id,omitempty"`
	Label       string `json:"label,omitempty"`
	PinLimit    int    `json:"pin_limit,omitempty"`
	PinCapacity int    `json:"pin_capacity,omitempty"`
	KeepLimit   int    `json:"keep_limit,omitempty"`
}

type Problem struct {
	Code      string          `json:"code"`
	Message   string          `json:"message"`
	Requested *uint64         `json:"requested,omitempty"`
	Bounds    *capture.Bounds `json:"bounds,omitempty"`
}

func (p *Problem) Error() string { return p.Code + ": " + p.Message }

type Reply struct {
	OK     bool     `json:"ok"`
	Kind   string   `json:"kind"`
	Result any      `json:"result,omitempty"`
	Error  *Problem `json:"error,omitempty"`
}

type Message struct {
	OK     bool            `json:"ok"`
	Kind   string          `json:"kind"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *Problem        `json:"error,omitempty"`
}

func (m Message) Decode(target any) error {
	if m.Error != nil {
		return m.Error
	}
	if !m.OK {
		return errors.New("remote operation failed")
	}
	return json.Unmarshal(m.Result, target)
}

type ObserverStart struct {
	ID string `json:"id"`
	observe.Report
}

type ObserverEnd struct {
	Reason string         `json:"reason"`
	Next   uint64         `json:"next"`
	Bounds capture.Bounds `json:"bounds"`
}

type ArchiveReceipt struct {
	Header capture.Header `json:"header"`
	Digest string         `json:"sha256"`
}

func problemFor(err error) *Problem {
	p := &Problem{Code: "operation_failed", Message: err.Error()}
	var position *capture.PositionError
	if errors.As(err, &position) {
		p.Bounds = &position.Bounds
		p.Requested = &position.Requested
	}
	switch {
	case errors.Is(err, contextDeadline):
		p.Code = "timeout"
	case errors.Is(err, capture.ErrBeforeFloor):
		p.Code = "history_gap"
	case errors.Is(err, capture.ErrAhead):
		p.Code = "ahead_of_recording"
	case errors.Is(err, capture.ErrArchiveExists):
		p.Code = "archive_exists"
	case errors.Is(err, session.ErrNotFound):
		p.Code = "not_found"
	case errors.Is(err, session.ErrNameUsed):
		p.Code = "name_in_use"
	case errors.Is(err, session.ErrCapacity):
		p.Code = "session_capacity"
	case errors.Is(err, session.ErrNotRunning):
		p.Code = "not_running"
	case errors.Is(err, session.ErrStillRunning):
		p.Code = "still_running"
	case errors.Is(err, session.ErrServiceClosing):
		p.Code = "shutting_down"
	case errors.Is(err, observe.ErrTooManyReaders):
		p.Code = "observer_capacity"
	case errors.Is(err, capture.ErrPinCapacity):
		p.Code = "pin_capacity"
	case errors.Is(err, capture.ErrPinNotFound):
		p.Code = "pin_not_found"
	case errors.Is(err, capture.ErrPinRange):
		p.Code = "invalid_pin_range"
	case errors.Is(err, capture.ErrPinExists):
		p.Code = "pin_exists"
	}
	return p
}

func readRequest(reader *bufio.Reader) (Request, error) {
	var request Request
	raw, err := readLine(reader, MaxRequest)
	if err != nil {
		return request, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&request); err != nil {
		return request, err
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return request, errors.New("expected exactly one JSON request")
	}
	if request.Op == "" {
		return request, errors.New("request operation is required")
	}
	return request, nil
}

func readLine(reader *bufio.Reader, limit int) ([]byte, error) {
	var joined []byte
	for {
		part, err := reader.ReadSlice('\n')
		if len(part) > limit-len(joined) {
			return nil, fmt.Errorf("protocol line exceeds %d bytes", limit)
		}
		if len(joined) == 0 && err == nil {
			return part, nil
		}
		joined = append(joined, part...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil {
			return nil, err
		}
		return joined, nil
	}
}
