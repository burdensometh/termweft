package session

import (
	"time"

	"termweft/internal/capture"
)

type Totals struct {
	Active             int    `json:"active"`
	Finished           int    `json:"finished"`
	Slots              int    `json:"slots"`
	Observers          int    `json:"observers"`
	Faulted            int    `json:"faulted"`
	NonzeroExits       int    `json:"nonzero_exits"`
	InputBytes         uint64 `json:"input_bytes"`
	CapturedBytes      uint64 `json:"captured_bytes"`
	RetainedBytes      uint64 `json:"retained_bytes"`
	BytesOutsideWindow uint64 `json:"bytes_outside_window"`
	EventBudgetUsed    uint64 `json:"event_budget_used"`
	EventBudgetLimit   uint64 `json:"event_budget_limit"`
}

type Overview struct {
	At       time.Time `json:"at"`
	Totals   Totals    `json:"totals"`
	Sessions []Status  `json:"sessions"`
}

func (m *Manager) Overview() Overview {
	sessions := m.List()
	report := Overview{
		At: time.Now().UTC(), Sessions: sessions,
		Totals: Totals{Slots: m.config.MaxSessions},
	}
	for _, status := range sessions {
		report.Totals.add(status)
	}
	return report
}

func (t *Totals) add(status Status) {
	switch status.Phase {
	case Finished:
		t.Finished++
	case Running:
		t.Active++
	}
	if status.Result != nil && status.Result.Code != 0 {
		t.NonzeroExits++
	}
	if status.Fault != "" {
		t.Faulted++
	}
	t.Observers += status.Observers
	t.InputBytes += status.InputBytes
	t.account(status.Bounds)
}

func (t *Totals) account(bounds capture.Bounds) {
	t.CapturedBytes += bounds.ByteNext
	t.RetainedBytes += uint64(bounds.RetainedBytes)
	t.BytesOutsideWindow += bounds.ByteFloor
	t.EventBudgetUsed += uint64(bounds.Used)
	t.EventBudgetLimit += uint64(bounds.Limit)
}
