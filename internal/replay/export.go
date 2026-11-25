package replay

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"

	"termweft/internal/capture"
)

type OutputSpan struct {
	From   uint64         `json:"from"`
	Before uint64         `json:"before"`
	Bounds capture.Bounds `json:"bounds"`
}

type OutputReceipt struct {
	OutputSpan
	Written uint64 `json:"written"`
	SHA256  string `json:"sha256"`
}

func PlanOutput(view capture.Reader, from, before *uint64) (OutputSpan, error) {
	bounds := view.Bounds()
	span := OutputSpan{From: bounds.ByteFloor, Before: bounds.ByteNext, Bounds: bounds}
	if from != nil {
		span.From = *from
	}
	if before != nil {
		span.Before = *before
	}
	if span.From < bounds.ByteFloor || span.Before < bounds.ByteFloor {
		return span, &capture.PositionError{Requested: min(span.From, span.Before), Bounds: bounds,
			Cause: capture.ErrBeforeFloor}
	}
	if span.From > bounds.ByteNext || span.Before > bounds.ByteNext {
		return span, &capture.PositionError{Requested: max(span.From, span.Before), Bounds: bounds,
			Cause: capture.ErrAhead}
	}
	if span.From > span.Before {
		return span, errors.New("output interval end precedes start")
	}
	return span, nil
}

// ExportOutput reads one stable snapshot with a bounded working buffer.
// The digest is over the raw PTY bytes in the selected interval.
func ExportOutput(ctx context.Context, view capture.Reader, span OutputSpan,
	write func(Clip) error) (OutputReceipt, error) {
	receipt := OutputReceipt{OutputSpan: span}
	sum := sha256.New()
	for offset := span.From; offset < span.Before; {
		if err := ctx.Err(); err != nil {
			return receipt, err
		}
		clip, err := Bytes(view, offset, int(min(span.Before-offset, 64<<10)))
		if err != nil {
			return receipt, err
		}
		if clip.Next <= offset || clip.Next > span.Before {
			return receipt, errors.New("output export lost its continuation")
		}
		if err := write(clip); err != nil {
			return receipt, err
		}
		receipt.Written += uint64(len(clip.Data))
		sum.Write(clip.Data)
		offset = clip.Next
	}
	receipt.SHA256 = hex.EncodeToString(sum.Sum(nil))
	return receipt, nil
}
