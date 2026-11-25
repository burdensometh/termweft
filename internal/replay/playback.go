package replay

import (
	"context"
	"errors"
	"math"
	"time"

	"termweft/internal/capture"
)

const (
	maxPlaybackSpeed = 50
	minPlaybackSpeed = 0.05
)

type PlayOptions struct {
	From     uint64
	Before   uint64
	Speed    float64
	MaxPause time.Duration
}

type PlayRange struct {
	From   uint64         `json:"from"`
	Before uint64         `json:"before"`
	Bounds capture.Bounds `json:"bounds"`
}

type PlayFrame struct {
	Event         capture.Event `json:"event"`
	RecordedDelta time.Duration `json:"recorded_delta_ns"`
	PlaybackDelay time.Duration `json:"playback_delay_ns"`
}

func PlanPlayback(view capture.Reader, options PlayOptions) (PlayRange, error) {
	bounds := view.Bounds()
	span := PlayRange{From: options.From, Before: options.Before, Bounds: bounds}
	if span.From == 0 {
		span.From = bounds.First
	}
	if span.Before == 0 {
		span.Before = bounds.Next
	}
	if span.From < bounds.First {
		return span, &capture.PositionError{Requested: span.From, Bounds: bounds, Cause: capture.ErrBeforeFloor}
	}
	if span.Before > bounds.Next {
		return span, &capture.PositionError{Requested: span.Before, Bounds: bounds, Cause: capture.ErrAhead}
	}
	if span.From > span.Before {
		return span, errors.New("playback start follows end")
	}
	if math.IsNaN(options.Speed) || options.Speed < minPlaybackSpeed || options.Speed > maxPlaybackSpeed {
		return span, errors.New("playback speed must be between 0.05 and 50")
	}
	if options.MaxPause < time.Millisecond || options.MaxPause > 30*time.Second {
		return span, errors.New("maximum playback interval must be between 1ms and 30s")
	}
	return span, nil
}

// Play sends a fixed recording interval at the requested rate. Delay is
// scheduled from the start, accounting for time spent delivering older items.
func Play(ctx context.Context, view capture.Reader, options PlayOptions,
	write func(PlayFrame) error) (uint64, error) {
	span, err := PlanPlayback(view, options)
	if err != nil {
		return span.From, err
	}
	next := span.From
	var recorded time.Time
	due := time.Now()
	var deliveryErr error
	err = walk(view, next, span.Before, func(event capture.Event) bool {
		if deliveryErr = ctx.Err(); deliveryErr != nil {
			return false
		}
		frame := PlayFrame{Event: event}
		if !recorded.IsZero() {
			frame.RecordedDelta = event.At.Sub(recorded)
			millis := min(float64(options.MaxPause),
				float64(max(frame.RecordedDelta, 0))/options.Speed)
			frame.PlaybackDelay = time.Duration(millis)
			due = due.Add(frame.PlaybackDelay)
			if deliveryErr = await(ctx, due); deliveryErr != nil {
				return false
			}
		}
		recorded = event.At
		if deliveryErr = write(frame); deliveryErr != nil {
			return false
		}
		next = event.Seq + 1
		return true
	})
	return next, errors.Join(err, deliveryErr)
}

func await(ctx context.Context, due time.Time) error {
	delay := time.Until(due)
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
