package observe

import (
	"context"
	"errors"
	"testing"

	"termweft/internal/capture"
)

func TestHistoryAndLiveBoundary(t *testing.T) {
	journal, err := capture.NewJournal(capture.MinLimit)
	if err != nil {
		t.Fatal(err)
	}
	hub, err := NewHub(1)
	if err != nil {
		t.Fatal(err)
	}
	add := func(text string) {
		t.Helper()
		event, err := journal.Append(capture.Event{Kind: capture.Output, Data: []byte(text)})
		if err != nil {
			t.Fatal(err)
		}
		hub.Publish(event)
	}
	add("past")
	sub, handshake, err := hub.Attach(journal.View(), 0, false)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if handshake.Next != 1 || handshake.ReplayTo != 2 {
		t.Fatalf("invalid range: %#v", handshake)
	}
	add("future")
	add("overflow")
	for expected := uint64(1); expected <= 2; expected++ {
		event, err := sub.Next(context.Background())
		if err != nil || event.Seq != expected {
			t.Fatalf("expected %d: %#v %v", expected, event, err)
		}
	}
	if _, err := sub.Next(context.Background()); !errors.Is(err, ErrLagged) || sub.Cursor() != 3 {
		t.Fatalf("lost continuation %d: %v", sub.Cursor(), err)
	}
	report := hub.Stats()
	if report.Published != 3 || report.Attached != 1 || report.Overflowed != 1 || len(report.Readers) != 0 {
		t.Fatalf("subscriber counts: %#v", report)
	}
}
