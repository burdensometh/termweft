package replay

import (
	"sort"
	"time"

	"termweft/internal/capture"
)

type Distribution struct {
	Samples     uint64 `json:"samples"`
	Min         uint64 `json:"min"`
	MedianUpper uint64 `json:"median_upper"`
	P95Upper    uint64 `json:"p95_upper"`
	Max         uint64 `json:"max"`
}

type Accounting struct {
	Bounds           capture.Bounds `json:"bounds"`
	ObservedDuration time.Duration  `json:"observed_duration_ns"`
	ReadChunks       Distribution   `json:"read_chunks_bytes"`
	OutputGaps       Distribution   `json:"output_gaps_ns"`
	OutputEvents     uint64         `json:"output_events"`
	InputEvents      uint64         `json:"input_events"`
	InputBytes       uint64         `json:"input_bytes"`
	ControlEvents    uint64         `json:"control_events"`
}

type histogram struct {
	buckets [64]uint64
	min     uint64
	max     uint64
	count   uint64
}

func (h *histogram) put(n uint64) {
	index := 0
	remaining := n
	for remaining > 1 && index < len(h.buckets)-1 {
		remaining >>= 1
		index++
	}
	h.buckets[index]++
	h.max = max(h.max, n)
	if h.count == 0 || n < h.min {
		h.min = n
	}
	h.count++
}

func (h *histogram) upper(percent uint64) uint64 {
	if h.count == 0 || h.max == 0 {
		return 0
	}
	rank := (h.count*percent + 99) / 100
	prefix := make([]uint64, len(h.buckets))
	for i, size := range h.buckets {
		if i > 0 {
			prefix[i] = prefix[i-1]
		}
		prefix[i] += size
	}
	bin := sort.Search(len(prefix), func(i int) bool { return prefix[i] >= rank })
	if bin >= 63 {
		return h.max
	}
	return min(h.max, (1<<uint(bin+1))-1)
}

func (h *histogram) distribution() Distribution {
	return Distribution{Samples: h.count, Min: h.min, Max: h.max,
		MedianUpper: h.upper(50), P95Upper: h.upper(95)}
}

func Account(view capture.Reader) (Accounting, error) {
	bounds := view.Bounds()
	result := Accounting{Bounds: bounds}
	var sizes, gaps histogram
	var first, last, lastOutput time.Time
	err := walk(view, bounds.First, bounds.Next, func(event capture.Event) bool {
		if first.IsZero() {
			first = event.At
		}
		last = event.At
		switch event.Kind {
		case capture.Output:
			result.OutputEvents++
			sizes.put(uint64(len(event.Data)))
			if !lastOutput.IsZero() {
				gaps.put(uint64(max(event.At.Sub(lastOutput), 0)))
			}
			lastOutput = event.At
		case capture.Input:
			result.InputEvents++
			result.InputBytes += uint64(event.Count)
		default:
			result.ControlEvents++
		}
		return true
	})
	if !first.IsZero() {
		result.ObservedDuration = max(last.Sub(first), 0)
	}
	result.ReadChunks = sizes.distribution()
	result.OutputGaps = gaps.distribution()
	return result, err
}
