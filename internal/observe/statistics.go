package observe

import (
	"sort"
	"time"
)

type ReaderStatus struct {
	ID       uint64    `json:"id"`
	Joined   time.Time `json:"joined"`
	From     uint64    `json:"from"`
	ReplayTo uint64    `json:"replay_to"`
	Next     uint64    `json:"next"`
	Pending  int       `json:"pending"`
	Mailbox  int       `json:"mailbox"`
}

type Stats struct {
	Readers    []ReaderStatus `json:"readers"`
	Published  uint64         `json:"published"`
	Attached   uint64         `json:"attached"`
	Detached   uint64         `json:"detached"`
	Overflowed uint64         `json:"overflowed"`
	Finished   uint64         `json:"finished"`
	HighWater  int            `json:"queue_high_water"`
	Closed     bool           `json:"closed"`
}

func (h *Hub) Stats() Stats {
	h.mu.Lock()
	defer h.mu.Unlock()
	report := h.stats
	report.Closed = h.closed
	report.Readers = make([]ReaderStatus, 0, len(h.pending))
	for id, reader := range h.pending {
		report.Readers = append(report.Readers, ReaderStatus{
			ID: id, Joined: reader.joined, From: reader.from, ReplayTo: reader.replayTo,
			Next: reader.next.Load(), Pending: len(reader.events), Mailbox: cap(reader.events),
		})
	}
	sort.Slice(report.Readers, func(i, j int) bool {
		return report.Readers[i].ID < report.Readers[j].ID
	})
	return report
}
