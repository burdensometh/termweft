//go:build linux

package session

import (
	"errors"
	"sync"
	"testing"
	"time"

	"termweft/internal/capture"
	"termweft/internal/observe"
	"termweft/internal/pty"
)

func newTestRun(t *testing.T, argv ...string) *Run {
	t.Helper()
	if len(argv) == 0 {
		argv = []string{"sleep", "30"}
	}
	process, err := pty.Start(pty.Spec{
		Argv: argv,
		Size: capture.Size{Rows: 16, Cols: 56},
		Mode: pty.Raw,
	})
	if err != nil {
		t.Fatalf("start pty: %v", err)
	}
	journal, err := capture.NewJournal(capture.MinLimit)
	if err != nil {
		t.Fatal(err)
	}
	hub, err := observe.NewHub(observe.DefaultQueue)
	if err != nil {
		t.Fatal(err)
	}
	run := newRun("tw-test", Start{Name: "test", Argv: argv,
		Size: capture.Size{Rows: 16, Cols: 56}, Mode: pty.Raw},
		process, journal, hub, time.Second)
	go run.record()
	t.Cleanup(func() {
		run.shutdown()
		_ = process.Close()
	})
	return run
}

func resizeReq(rows, cols uint16, expected uint64, requestID string) ResizeRequest {
	return ResizeRequest{
		Size:               capture.Size{Rows: rows, Cols: cols},
		ExpectedGeneration: expected,
		RequestID:          requestID,
	}
}

func TestResizeAdvancesGenerationAndRecordsBoundary(t *testing.T) {
	run := newTestRun(t)
	outcome, err := run.Resize(resizeReq(22, 72, 1, "change-1"))
	if err != nil {
		t.Fatal(err)
	}
	if !outcome.Accepted || outcome.Generation != 2 || outcome.Event == nil || outcome.Event.Generation != 2 {
		t.Fatalf("unexpected outcome: %+v", outcome)
	}
	if outcome.Event.FromSize == nil || *outcome.Event.FromSize != (capture.Size{Rows: 16, Cols: 56}) {
		t.Fatalf("resize event lost its previous size: %+v", outcome.Event)
	}
	if status := run.Status(); status.Generation != 2 || status.Size != (capture.Size{Rows: 22, Cols: 72}) {
		t.Fatalf("status did not advance: %+v", status)
	}
	events := run.history.View().Events()
	var resizes []capture.Event
	for _, event := range events {
		if event.Kind == capture.Resize {
			resizes = append(resizes, event)
		}
	}
	if len(resizes) != 1 || resizes[0].Seq != outcome.Event.Seq {
		t.Fatalf("expected exactly one resize event at the reported seq, got %+v", resizes)
	}
}

func TestSameSizeRetryDoesNotStartGeneration(t *testing.T) {
	run := newTestRun(t)
	if _, err := run.Resize(resizeReq(22, 72, 1, "change-1")); err != nil {
		t.Fatal(err)
	}
	// A retry carrying the same target against the now-current geometry must
	// not publish another resize event or advance the generation.
	retry, err := run.Resize(resizeReq(22, 72, 2, "change-1-retry"))
	if err != nil {
		t.Fatal(err)
	}
	if retry.Generation != 2 || retry.Event != nil {
		t.Fatalf("same-size retry should carry no event: %+v", retry)
	}
	if events := run.history.View().Events(); len(events) != 2 {
		t.Fatalf("expected started + one resize, got %d events", len(events))
	}
}

func TestIdempotentRequestIDReplaysOutcome(t *testing.T) {
	run := newTestRun(t)
	first, err := run.Resize(resizeReq(22, 72, 1, "idempotent-1"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := run.Resize(resizeReq(22, 72, 0, "idempotent-1"))
	if err != nil {
		t.Fatal(err)
	}
	if !second.Replayed {
		t.Fatal("retry with the same request id was not marked as replayed")
	}
	if second.Generation != first.Generation || second.Event.Seq != first.Event.Seq ||
		second.Size != first.Size {
		t.Fatalf("replayed outcome differs: first=%+v second=%+v", first, second)
	}
	// The PTY must have been resized once: the journal holds one resize event.
	resizes := 0
	for _, event := range run.history.View().Events() {
		if event.Kind == capture.Resize {
			resizes++
		}
	}
	if resizes != 1 {
		t.Fatalf("idempotent retry produced %d resize events", resizes)
	}
}

func TestExpectedGenerationConflictLosesRace(t *testing.T) {
	run := newTestRun(t)
	if _, err := run.Resize(resizeReq(22, 72, 1, "winner")); err != nil {
		t.Fatal(err)
	}
	// Both operators read generation 1. The winner committed 22x72 first; the
	// loser's stale expectation must be rejected without any size change.
	_, err := run.Resize(resizeReq(40, 100, 1, "loser"))
	var conflict *GenerationConflict
	if !errors.As(err, &conflict) {
		t.Fatalf("expected GenerationConflict, got %v", err)
	}
	if conflict.Expected != 1 || conflict.Current != 2 ||
		conflict.Size != (capture.Size{Rows: 22, Cols: 72}) {
		t.Fatalf("conflict report wrong: %+v", conflict)
	}
	if status := run.Status(); status.Generation != 2 ||
		status.Size != (capture.Size{Rows: 22, Cols: 72}) {
		t.Fatalf("losing request changed state: %+v", status)
	}
	// The loser can retry against the fresh generation and then succeed.
	retry, err := run.Resize(resizeReq(40, 100, 2, "loser-retry"))
	if err != nil || retry.Generation != 3 {
		t.Fatalf("retry after conflict failed: %+v %v", retry, err)
	}
}

func TestConcurrentResizesFromSameGenerationOnlyOneWins(t *testing.T) {
	run := newTestRun(t)
	const contenders = 16
	var wg sync.WaitGroup
	results := make([]error, contenders)
	wg.Add(contenders)
	for i := range contenders {
		go func(i int) {
			defer wg.Done()
			rows := uint16(20 + i)
			_, results[i] = run.Resize(resizeReq(rows, 80, 1, ""))
		}(i)
	}
	wg.Wait()
	accepted, conflicts := 0, 0
	for _, err := range results {
		var conflict *GenerationConflict
		switch {
		case err == nil:
			accepted++
		case errors.As(err, &conflict):
			conflicts++
		default:
			t.Fatalf("unexpected resize error: %v", err)
		}
	}
	if accepted != 1 || conflicts != contenders-1 {
		t.Fatalf("expected 1 accepted and %d conflicts, got %d and %d",
			contenders-1, accepted, conflicts)
	}
	events := run.history.View().Events()
	resizes := 0
	for _, event := range events {
		if event.Kind == capture.Resize {
			resizes++
		}
	}
	if resizes != 1 {
		t.Fatalf("expected exactly one committed resize, found %d", resizes)
	}
	if run.Status().Generation != 2 {
		t.Fatalf("generation = %d, want 2", run.Status().Generation)
	}
}

func outputGenerations(run *Run) map[uint64]int {
	generations := map[uint64]int{}
	for _, event := range run.history.View().Events() {
		if event.Kind == capture.Output {
			generations[event.Generation]++
		}
	}
	return generations
}

func waitForGenerations(t *testing.T, run *Run, want int) map[uint64]int {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if generations := outputGenerations(run); len(generations) >= want {
			return generations
		}
		time.Sleep(10 * time.Millisecond)
	}
	generations := outputGenerations(run)
	t.Fatalf("timed out waiting for %d output generations, got %+v", want, generations)
	return generations
}

func TestOutputEventsCarryCurrentGeneration(t *testing.T) {
	run := newTestRun(t, "bash", "--noprofile", "--norc", "-i")
	// Output produced before the resize belongs to the initial generation.
	if _, err := run.Send([]byte("printf 'before-boundary\\n'\n")); err != nil {
		t.Fatal(err)
	}
	waitForGenerations(t, run, 1)
	if _, err := run.Resize(resizeReq(24, 80, 1, "mid-output")); err != nil {
		t.Fatal(err)
	}
	// A SIGWINCH prompt redraw and the next command's output belong to gen 2.
	if _, err := run.Send([]byte("printf 'after-boundary\\n'\n")); err != nil {
		t.Fatal(err)
	}
	generations := waitForGenerations(t, run, 2)
	if generations[1] == 0 || generations[2] == 0 {
		t.Fatalf("output missing on both sides of the resize boundary: %+v", generations)
	}
	for _, event := range run.history.View().Events() {
		if event.Kind == capture.Output &&
			(event.Generation < 1 || event.Generation > run.Status().Generation) {
			t.Fatalf("output seq %d outside generation range: %d", event.Seq, event.Generation)
		}
	}
}
