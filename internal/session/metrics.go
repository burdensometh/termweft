package session

import (
	"time"

	"termweft/internal/observe"
)

type IO struct {
	ReadCalls       uint64        `json:"read_calls"`
	WriteCalls      uint64        `json:"write_calls"`
	BytesRead       uint64        `json:"bytes_read"`
	BytesAccepted   uint64        `json:"bytes_accepted"`
	BytesRequested  uint64        `json:"bytes_requested"`
	WriteErrors     uint64        `json:"write_errors"`
	MaxRead         int           `json:"max_read"`
	MaxWriteLatency time.Duration `json:"max_write_latency_ns"`
	WriteLatency    time.Duration `json:"write_latency_ns"`
	FirstOutput     *time.Time    `json:"first_output,omitempty"`
	LastOutput      *time.Time    `json:"last_output,omitempty"`
}

type Metrics struct {
	ID      string        `json:"id"`
	At      time.Time     `json:"at"`
	IO      IO            `json:"io"`
	Observe observe.Stats `json:"observe"`
}

func (r *Run) noteRead(n int) {
	r.io.ReadCalls++
	r.io.BytesRead += uint64(n)
	r.io.MaxRead = max(r.io.MaxRead, n)
	if n > 0 {
		now := time.Now().UTC()
		if r.io.FirstOutput == nil {
			r.io.FirstOutput = &now
		}
		r.io.LastOutput = &now
	}
}

func (r *Run) noteWrite(requested, accepted int, duration time.Duration, err error) {
	r.io.WriteCalls++
	r.io.BytesRequested += uint64(requested)
	r.io.BytesAccepted += uint64(accepted)
	r.io.MaxWriteLatency = max(r.io.MaxWriteLatency, duration)
	r.io.WriteLatency += duration
	if err != nil {
		r.io.WriteErrors++
	}
}

func (r *Run) Metrics() Metrics {
	r.mu.Lock()
	defer r.mu.Unlock()
	return Metrics{ID: r.id, At: time.Now().UTC(), IO: r.io, Observe: r.hub.Stats()}
}
