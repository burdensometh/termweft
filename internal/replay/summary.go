package replay

import (
	"errors"
	"time"

	"termweft/internal/capture"
)

type Window struct {
	First  time.Time `json:"first"`
	Last   time.Time `json:"last"`
	Start  uint64    `json:"start"`
	Before uint64    `json:"before"`
	Bytes  int       `json:"bytes"`
	Events int       `json:"events"`
}

type Summary struct {
	Bounds  capture.Bounds       `json:"bounds"`
	Count   map[capture.Kind]int `json:"count"`
	Marks   []capture.Event      `json:"marks"`
	Sizes   []capture.Event      `json:"sizes"`
	Result  *capture.Result      `json:"result,omitempty"`
	Windows []Window             `json:"windows"`
}

func Summarize(view capture.Reader, interval time.Duration) (Summary, error) {
	if interval < time.Millisecond || interval > time.Hour {
		return Summary{}, errors.New("timeline interval must be between 1ms and 1h")
	}
	bounds := view.Bounds()
	result := Summary{
		Bounds:  bounds,
		Count:   make(map[capture.Kind]int),
		Marks:   []capture.Event{},
		Sizes:   []capture.Event{},
		Windows: []Window{},
	}
	var nextWindow time.Time
	var active Window
	err := walk(view, bounds.First, bounds.Next, func(e capture.Event) bool {
		result.Count[e.Kind]++
		switch e.Kind {
		case capture.Started, capture.Resize:
			result.Sizes = append(result.Sizes, e)
		case capture.Mark:
			result.Marks = append(result.Marks, e)
		case capture.Exit:
			result.Result = e.Result
		}
		if active.Events == 0 || (len(result.Windows) < 4095 && !e.At.Before(nextWindow)) {
			if active.Events != 0 {
				result.Windows = append(result.Windows, active)
			}
			nextWindow = e.At.Add(interval)
			active = Window{First: e.At, Start: e.Seq}
		}
		active.Last = e.At
		active.Before = e.Seq + 1
		active.Events++
		active.Bytes += len(e.Data)
		return true
	})
	if active.Events != 0 {
		result.Windows = append(result.Windows, active)
	}
	return result, err
}

func Seek(view capture.Reader, at time.Time) (capture.Event, error) {
	bounds := view.Bounds()
	var result capture.Event
	err := walk(view, bounds.First, bounds.Next, func(event capture.Event) bool {
		if !event.At.Before(at) {
			result = event
			return false
		}
		return true
	})
	if err == nil && result.Seq == 0 {
		err = capture.ErrAhead
	}
	return result, err
}
