package local

import (
	"encoding/json"

	"termweft/internal/capture"
	"termweft/internal/session"
)

// PinListReply is the listing result. "ranges" is an alias of "pins" for
// clients that use the range vocabulary.
type PinListReply struct {
	Pins   []capture.PinSummary `json:"pins"`
	Ranges []capture.PinSummary `json:"ranges,omitempty"`
	Usage  capture.PinUsage     `json:"usage"`
}

// pinAck renders the admission reply as a merge of the pin's own JSON fields
// with the nested descriptor and usage, so clients can read either
// result.from_seq or result.pin.from_seq.
func pinAck(pin *capture.Pin, usage capture.PinUsage) (map[string]any, error) {
	raw, err := json.Marshal(pin)
	if err != nil {
		return nil, err
	}
	var merged map[string]any
	if err := json.Unmarshal(raw, &merged); err != nil {
		return nil, err
	}
	merged["pin"] = pin
	merged["usage"] = usage
	return merged, nil
}

func pinBoundary(req Request, which string) uint64 {
	if which == "from" {
		switch {
		case req.From != 0:
			return req.From
		case req.FromSeq != 0:
			return req.FromSeq
		case req.StartSeq != 0:
			return req.StartSeq
		case req.Start != 0:
			return req.Start
		}
		return 0
	}
	switch {
	case req.To != 0:
		return req.To
	case req.ToSeq != 0:
		return req.ToSeq
	case req.EndSeq != 0:
		return req.EndSeq
	case req.End != 0:
		return req.End
	case req.Before != 0:
		return req.Before
	}
	return 0
}

func pinMarkMessage(req Request, which string) string {
	if which == "from" {
		if req.MarkFrom != "" {
			return req.MarkFrom
		}
		return req.FromMark
	}
	if req.MarkTo != "" {
		return req.MarkTo
	}
	return req.ToMark
}

func pinName(req Request) string {
	if req.Name != "" {
		return req.Name
	}
	return req.Label
}

func pinKey(req Request) string {
	if req.PinID != "" {
		return req.PinID
	}
	return pinName(req)
}

func handlePinCreate(run *session.Run, req Request) (any, error) {
	pin, usage, err := run.PinRange(session.PinRequest{
		Name:     pinName(req),
		From:     pinBoundary(req, "from"),
		To:       pinBoundary(req, "to"),
		MarkFrom: pinMarkMessage(req, "from"),
		MarkTo:   pinMarkMessage(req, "to"),
	})
	if err != nil {
		return nil, err
	}
	return pinAck(pin, usage)
}

func handlePinList(run *session.Run) (any, error) {
	pins := run.ListPins()
	if pins == nil {
		pins = []capture.PinSummary{}
	}
	usage := run.Status().Pins
	return PinListReply{Pins: pins, Ranges: pins, Usage: usage}, nil
}

func handlePinGet(run *session.Run, req Request) (any, error) {
	key := pinKey(req)
	if key == "" {
		return nil, capture.ErrPinNotFound
	}
	return run.Pin(key)
}

func handlePinRemove(run *session.Run, req Request) (any, error) {
	key := pinKey(req)
	if key == "" {
		return nil, capture.ErrPinNotFound
	}
	summary, usage, err := run.Unpin(key)
	if err != nil {
		return nil, err
	}
	return PinListReply{Pins: []capture.PinSummary{summary}, Usage: usage}, nil
}
