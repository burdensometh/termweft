package session

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"termweft/internal/capture"
	"termweft/internal/observe"
)

func privateTemp(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func buildColdArchive(t *testing.T, store *capture.ColdStore, id string) *capture.Archive {
	t.Helper()
	j, err := capture.NewJournal(capture.MinLimit)
	if err != nil {
		t.Fatal(err)
	}
	blocks := []string{"first-", "second-", "third"}
	seqs := make([]uint64, 0, len(blocks))
	for _, block := range blocks {
		event, err := j.Append(capture.Event{Kind: capture.Output, Data: []byte(block)})
		if err != nil {
			t.Fatal(err)
		}
		seqs = append(seqs, event.Seq)
	}
	// A closed journal includes the exit result in its sealed bounds.
	j.Close()
	header := capture.Header{
		Opened: time.Now().UTC(), Label: "demo", Size: capture.Size{Rows: 24, Cols: 80},
	}
	archive, err := store.Relocate(id, header, j.View())
	if err != nil {
		t.Fatal(err)
	}
	return archive
}

func TestColdRunLazyLoadAndPaging(t *testing.T) {
	store, err := capture.OpenColdStore(privateTemp(t))
	if err != nil {
		t.Fatal(err)
	}
	archive := buildColdArchive(t, store, "tw-lazy")
	cold := IndexedColdRun(store, archive)

	if cold.Tier() != "cold" || cold.ID() != "tw-lazy" {
		t.Fatalf("unexpected cold run: %#v", cold.Status())
	}
	// Metadata is resident before any payload load.
	if cold.Status().Bounds != archive.Header.Bounds {
		t.Fatal("cold status lost sealed bounds")
	}

	// Paging through every event preserves sequence and byte order.
	bounds := cold.Bounds()
	var assembled []byte
	for from := bounds.First; from < bounds.Next; {
		page, err := cold.Page(from, 2)
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range page.Events {
			if event.Seq != from {
				t.Fatalf("out of order event %d at %d", event.Seq, from)
			}
			if event.Kind == capture.Output {
				assembled = append(assembled, event.Data...)
			}
			from = event.Seq + 1
		}
		if page.Resume != from {
			t.Fatalf("page cursor mismatch: resume %d from %d", page.Resume, from)
		}
	}
	if string(assembled) != "first-second-third" {
		t.Fatalf("cold bytes reordered: %q", assembled)
	}

	// Stale cursors still report the retained floor. Cursor 0 means "first"
	// by protocol, so trim the journal to push the floor above sequence 1.
	trimmed, err := capture.NewJournal(capture.MinLimit)
	if err != nil {
		t.Fatal(err)
	}
	large := make([]byte, 4096)
	for range 12 {
		if _, err := trimmed.Append(capture.Event{Kind: capture.Output, Data: large}); err != nil {
			t.Fatal(err)
		}
	}
	trimmed.Close()
	trimHeader := capture.Header{Opened: time.Now().UTC(), Label: "trim", Size: capture.Size{Rows: 24, Cols: 80}}
	trimArch, err := store.Relocate("tw-trim", trimHeader, trimmed.View())
	if err != nil {
		t.Fatal(err)
	}
	trimCold := IndexedColdRun(store, trimArch)
	trimBounds := trimCold.Bounds()
	if trimBounds.First <= 1 {
		t.Fatalf("test setup did not advance the floor: %#v", trimBounds)
	}
	if _, err := trimCold.Page(1, 1); !errors.Is(err, capture.ErrBeforeFloor) {
		t.Fatalf("expected history_gap, got %v", err)
	}
	if _, err := trimCold.Page(trimBounds.Next+1, 1); !errors.Is(err, capture.ErrAhead) {
		t.Fatalf("expected ahead_of_recording, got %v", err)
	}
}

func TestColdSubscriptionReplaysToEnd(t *testing.T) {
	store, err := capture.OpenColdStore(privateTemp(t))
	if err != nil {
		t.Fatal(err)
	}
	archive := buildColdArchive(t, store, "tw-sub")
	cold := IndexedColdRun(store, archive)

	sub, report, err := cold.Attach(0, false)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if report.Next != archive.Header.Bounds.First || report.ReplayTo != archive.Header.Bounds.Next {
		t.Fatalf("bad attach report: %#v", report)
	}
	count := 0
	for {
		event, err := sub.Next(context.Background())
		if errors.Is(err, observe.ErrEnded) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if event.Seq != report.Next+uint64(count) {
			t.Fatalf("stream lost order at %d", event.Seq)
		}
		count++
	}
	if sub.Cursor() != archive.Header.Bounds.Next {
		t.Fatalf("cursor %d did not reach tail %d", sub.Cursor(), archive.Header.Bounds.Next)
	}
	// Reaching the tail again is still a clean end.
	if _, err := sub.Next(context.Background()); !errors.Is(err, observe.ErrEnded) {
		t.Fatalf("expected ErrEnded, got %v", err)
	}
}

func TestColdSubscriptionTailIsEmptyEnd(t *testing.T) {
	store, err := capture.OpenColdStore(privateTemp(t))
	if err != nil {
		t.Fatal(err)
	}
	archive := buildColdArchive(t, store, "tw-tail")
	cold := IndexedColdRun(store, archive)

	sub, _, err := cold.Attach(0, true)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if _, err := sub.Next(context.Background()); !errors.Is(err, observe.ErrEnded) {
		t.Fatalf("tail attach should end immediately, got %v", err)
	}
}

func TestColdAttachRejectsBadCursor(t *testing.T) {
	store, err := capture.OpenColdStore(privateTemp(t))
	if err != nil {
		t.Fatal(err)
	}
	archive := buildColdArchive(t, store, "tw-bad")
	cold := IndexedColdRun(store, archive)

	if _, _, err := cold.Attach(archive.Header.Bounds.Next+1, false); !errors.Is(err, capture.ErrAhead) {
		t.Fatalf("expected ahead error, got %v", err)
	}
}

func TestIndexedColdRunHoldsNoPayload(t *testing.T) {
	store, err := capture.OpenColdStore(privateTemp(t))
	if err != nil {
		t.Fatal(err)
	}
	archive := buildColdArchive(t, store, "tw-mem")
	// Start-up indexing discards the payload before building the resident entry.
	archive.View = nil
	cold := IndexedColdRun(store, archive)
	if cold.view != nil {
		t.Fatal("indexed cold run retained event payloads in memory")
	}
	if _, err := cold.View(); err != nil {
		t.Fatalf("lazy load failed: %v", err)
	}
}

func TestColdSnapshotDigestRoundTrip(t *testing.T) {
	store, err := capture.OpenColdStore(privateTemp(t))
	if err != nil {
		t.Fatal(err)
	}
	archive := buildColdArchive(t, store, "tw-snap")
	cold := IndexedColdRun(store, archive)

	snapshot := cold.Snapshot()
	if snapshot.LoadError != nil {
		t.Fatal(snapshot.LoadError)
	}
	if snapshot.Digest != archive.Digest {
		t.Fatal("snapshot lost its digest")
	}
	if snapshot.View.Bounds() != archive.Header.Bounds {
		t.Fatal("snapshot view bounds differ")
	}
}
