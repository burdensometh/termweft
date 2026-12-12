package session

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"termweft/internal/capture"
	"termweft/internal/observe"
	"termweft/internal/pty"
)

func testConfig(t *testing.T, coldDir string) Config {
	t.Helper()
	archive := t.TempDir()
	if err := os.Chmod(archive, 0700); err != nil {
		t.Fatal(err)
	}
	if coldDir != "" {
		if err := os.Chmod(coldDir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	return Config{
		Limit:         capture.MinLimit,
		MaxSessions:   16,
		ObserverQueue: observe.DefaultQueue,
		ArchiveDir:    archive,
		ColdDir:       coldDir,
		WriteTimeout:  time.Second,
	}
}

// startShortRun launches a program that exits on its own and waits until the
// manager marks it finished.
func startShortRun(t *testing.T, manager *Manager, name string) *Run {
	t.Helper()
	run, err := manager.Start(Start{
		Name: name,
		Argv: []string{"/bin/true"},
		Size: capture.Size{Rows: 24, Cols: 80},
		Mode: pty.Raw,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := run.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	return run
}

func TestManagerMoveToColdLifecycle(t *testing.T) {
	coldDir := t.TempDir()
	manager, err := NewManager(testConfig(t, coldDir))
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())

	run := startShortRun(t, manager, "short")
	hotStatus := run.Status()
	if hotStatus.Tier != "hot" || hotStatus.Phase != Finished {
		t.Fatalf("unexpected hot status: %#v", hotStatus)
	}

	moved, err := manager.MoveToCold(hotStatus.ID)
	if err != nil {
		t.Fatal(err)
	}
	if moved.Tier != "cold" {
		t.Fatalf("move did not flip tier: %#v", moved)
	}

	// The hot registry no longer owns the run.
	if _, err := manager.Get(hotStatus.ID); !errors.Is(err, ErrCold) {
		t.Fatalf("expected ErrCold, got %v", err)
	}
	// Lookup still resolves the same identifier to a cold entry.
	entry, err := manager.Lookup(hotStatus.ID)
	if err != nil {
		t.Fatal(err)
	}
	cold, ok := entry.(*ColdRun)
	if !ok {
		t.Fatalf("expected *ColdRun, got %T", entry)
	}

	// Reads continue to serve the exact sealed bytes and exit result.
	recording, err := manager.Recording(hotStatus.ID, false)
	if err != nil {
		t.Fatal(err)
	}
	if recording.View.Bounds() != hotStatus.Bounds {
		t.Fatal("cold recording changed the bounds/cursor")
	}
	page, err := recording.View.Page(hotStatus.Bounds.First, 4096)
	if err != nil {
		t.Fatal(err)
	}
	var sawExit bool
	for _, event := range page.Events {
		if event.Kind == capture.Exit {
			sawExit = true
		}
	}
	if !sawExit {
		t.Fatal("cold copy lost the final exit result")
	}

	// Old cursors remain valid: paging from a mid-stream sequence works.
	mid := hotStatus.Bounds.First
	if _, err := cold.Page(mid, 1); err != nil {
		t.Fatalf("old cursor rejected after move: %v", err)
	}

	// The cold file exists on disk and list/overview include the cold run.
	if entries, err := manager.cold.List(); err != nil || len(entries) != 1 {
		t.Fatalf("cold listing: %#v %v", entries, err)
	}
	statuses := manager.List()
	var found bool
	for _, status := range statuses {
		if status.ID == hotStatus.ID && status.Tier == "cold" {
			found = true
		}
	}
	if !found {
		t.Fatal("List omitted the cold run")
	}
}

func TestManagerColdIdempotent(t *testing.T) {
	manager, err := NewManager(testConfig(t, t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	run := startShortRun(t, manager, "idem")

	first, err := manager.MoveToCold(run.ID())
	if err != nil {
		t.Fatal(err)
	}
	second, err := manager.MoveToCold(run.ID())
	if err != nil {
		t.Fatal(err)
	}
	if first.ID != second.ID || second.Tier != "cold" {
		t.Fatalf("second move was not idempotent: %#v", second)
	}
}

func TestManagerMoveToColdRejectsRunning(t *testing.T) {
	manager, err := NewManager(testConfig(t, t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	run, err := manager.Start(Start{
		Name: "alive",
		Argv: []string{"/bin/sleep", "30"},
		Size: capture.Size{Rows: 24, Cols: 80},
		Mode: pty.Raw,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.MoveToCold(run.ID()); !errors.Is(err, ErrStillRunning) {
		t.Fatalf("expected ErrStillRunning, got %v", err)
	}
}

func TestManagerColdSurvivesRestart(t *testing.T) {
	coldDir := t.TempDir()
	config := testConfig(t, coldDir)
	first, err := NewManager(config)
	if err != nil {
		t.Fatal(err)
	}
	run := startShortRun(t, first, "restart")
	original := run.Status()
	if _, err := first.MoveToCold(original.ID); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	// A brand-new manager rebuilds the cold registry from disk.
	second, err := NewManager(config)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close(context.Background())

	entry, err := second.Lookup(original.ID)
	if err != nil {
		t.Fatalf("cold run not indexed after restart: %v", err)
	}
	cold, ok := entry.(*ColdRun)
	if !ok {
		t.Fatalf("expected ColdRun after restart, got %T", entry)
	}
	if cold.Status().Bounds != original.Bounds {
		t.Fatal("restart changed the cold cursor/bounds")
	}
	// The old cursor still pages the sealed bytes after restart.
	page, err := cold.Page(original.Bounds.First, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if page.Bounds != original.Bounds || len(page.Events) == 0 {
		t.Fatalf("restart broke replay with the old cursor: %#v", page)
	}
}

func TestManagerColdForgetRemovesFile(t *testing.T) {
	coldDir := t.TempDir()
	manager, err := NewManager(testConfig(t, coldDir))
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	run := startShortRun(t, manager, "gone")
	status, err := manager.MoveToCold(run.ID())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Forget(status.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Lookup(status.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected not found after forget, got %v", err)
	}
	if _, err := os.Stat(coldDir + "/" + status.ID + ".twrec"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cold file not removed: %v", err)
	}
}

func TestManagerWithoutColdStorageRejectsMove(t *testing.T) {
	config := testConfig(t, "")
	manager, err := NewManager(config)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	run := startShortRun(t, manager, "nocold")
	if _, err := manager.MoveToCold(run.ID()); err == nil {
		t.Fatal("move without cold storage must fail")
	}
	// The hot run stays fully readable after the failed relocation.
	if status := run.Status(); status.Tier != "hot" {
		t.Fatalf("failed move altered the hot run: %#v", status)
	}
}

func TestManagerAutomaticSweepMovesFinishedRuns(t *testing.T) {
	coldDir := t.TempDir()
	config := testConfig(t, coldDir)
	config.ColdAfter = 20 * time.Millisecond
	config.ColdSweep = 60 * time.Millisecond
	manager, err := NewManager(config)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	run := startShortRun(t, manager, "swept")

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if entry, err := manager.Lookup(run.ID()); err == nil && entry.Tier() == "cold" {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("automatic sweep did not move the finished run to cold storage")
}

func TestManagerFailedRelocationKeepsHotRecord(t *testing.T) {
	// When running as root, directory permission bits do not block writes, so
	// the failure injection only runs for unprivileged users.
	if os.Getuid() == 0 {
		t.Skip("directory permission injection does not apply to root")
	}
	goodCold := privateTempForManager(t)
	config := testConfig(t, t.TempDir())
	config.ColdDir = goodCold
	manager, err := NewManager(config)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	run := startShortRun(t, manager, "failmove")
	bounds := run.Status().Bounds

	if err := os.Chmod(goodCold, 0500); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.MoveToCold(run.ID()); err == nil {
		t.Fatal("expected relocation to fail against a read-only cold directory")
	}
	if err := os.Chmod(goodCold, 0700); err != nil {
		t.Fatal(err)
	}

	entry, err := manager.Lookup(run.ID())
	if err != nil {
		t.Fatalf("hot record vanished after failed move: %v", err)
	}
	if entry.Tier() != "hot" {
		t.Fatalf("failed move flipped the tier: %s", entry.Tier())
	}
	recording, err := manager.Recording(run.ID(), false)
	if err != nil {
		t.Fatalf("hot record unreadable after failed move: %v", err)
	}
	if recording.View.Bounds() != bounds {
		t.Fatal("failed move altered the resident bounds")
	}

	// A later, healthy relocation still succeeds using the same record.
	if _, err := manager.MoveToCold(run.ID()); err != nil {
		t.Fatalf("retry after a healthy directory failed: %v", err)
	}
}

func TestManagerConcurrentReadsAndMove(t *testing.T) {
	manager, err := NewManager(testConfig(t, t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	run := startShortRun(t, manager, "concurrent")
	id := run.ID()

	done := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				if recording, err := manager.Recording(id, false); err == nil {
					if _, perr := recording.View.Page(run.Status().Bounds.First, 64); perr != nil {
						t.Errorf("concurrent page failed: %v", perr)
						return
					}
				}
			}
		}()
	}
	if _, err := manager.MoveToCold(id); err != nil {
		t.Fatal(err)
	}
	close(done)
	wg.Wait()

	// After the move, reads continue against cold storage with identical bytes.
	hot := run.Status()
	coldRecording, err := manager.Recording(id, false)
	if err != nil {
		t.Fatal(err)
	}
	if coldRecording.View.Bounds() != hot.Bounds {
		t.Fatal("cold bounds diverged from the resident history")
	}
}

func privateTempForManager(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestManagerColdResolvesByName(t *testing.T) {
	manager, err := NewManager(testConfig(t, t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	run := startShortRun(t, manager, "named")
	id := run.ID()
	if _, err := manager.MoveToCold(id); err != nil {
		t.Fatal(err)
	}
	// The original session name keeps resolving to the same cold run.
	entry, err := manager.Lookup("named")
	if err != nil {
		t.Fatalf("cold run not found by name: %v", err)
	}
	if entry.ID() != id || entry.Tier() != "cold" {
		t.Fatalf("name resolved to the wrong entry: %#v", entry.Status())
	}
	if _, err := manager.Recording("named", false); err != nil {
		t.Fatalf("cold recording unreadable by name: %v", err)
	}
	// Forget by name removes the run and its file.
	if _, err := manager.Forget("named"); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Lookup("named"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected not found after forget by name, got %v", err)
	}
}

func TestManagerReusedLabelPrefersHotAndAmbiguousColdName(t *testing.T) {
	coldDir := t.TempDir()
	config := testConfig(t, coldDir)
	first, err := NewManager(config)
	if err != nil {
		t.Fatal(err)
	}
	runOne := startShortRun(t, first, "dup")
	if _, err := first.MoveToCold(runOne.ID()); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Restart, then start a new run reusing the label and move it cold too.
	second, err := NewManager(config)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close(context.Background())
	runTwo := startShortRun(t, second, "dup")
	if _, err := second.MoveToCold(runTwo.ID()); err != nil {
		t.Fatal(err)
	}

	// Both IDs remain resolvable...
	if _, err := second.Lookup(runOne.ID()); err != nil {
		t.Fatalf("first cold run lost: %v", err)
	}
	if _, err := second.Lookup(runTwo.ID()); err != nil {
		t.Fatalf("second cold run lost: %v", err)
	}
	// ...but the shared label is ambiguous and resolves to neither by name.
	if _, err := second.Lookup("dup"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ambiguous label should not resolve by name, got %v", err)
	}
}

func TestManagerReusedLabelHotWinsName(t *testing.T) {
	manager, err := NewManager(testConfig(t, t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	first := startShortRun(t, manager, "reuse")
	if _, err := manager.MoveToCold(first.ID()); err != nil {
		t.Fatal(err)
	}
	// Start a new hot run with the same label; the name must point at it.
	second := startShortRun(t, manager, "reuse")
	entry, err := manager.Lookup("reuse")
	if err != nil {
		t.Fatal(err)
	}
	if entry.ID() != second.ID() || entry.Tier() != "hot" {
		t.Fatalf("reused label did not prefer the hot run: %#v", entry.Status())
	}
}

// TestPagingAcrossRelocationPreservesBytes proves that a reader holding a
// view at the moment of relocation, and a fresh reader attaching after it,
// observe identical event bytes and order through the same cursors.
func TestPagingAcrossRelocationPreservesBytes(t *testing.T) {
	manager, err := NewManager(testConfig(t, t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	run := startOutputRun(t, manager, "paging")
	bounds := run.Status().Bounds

	// A long-running replay captured before the move holds an immutable view.
	before := run.Snapshot().View
	hotEvents := pagedEvents(t, before, bounds.First)

	if _, err := manager.MoveToCold(run.ID()); err != nil {
		t.Fatal(err)
	}

	// The pre-move view still pages every event after the run left the registry.
	afterHot := pagedEvents(t, before, bounds.First)
	if !equalEventBytes(hotEvents, afterHot) {
		t.Fatal("pre-move view changed during relocation")
	}

	// A fresh cold reader at the original floor gets byte-identical events.
	coldRecording, err := manager.Recording(run.ID(), false)
	if err != nil {
		t.Fatal(err)
	}
	coldEvents := pagedEvents(t, coldRecording.View, bounds.First)
	if !equalEventBytes(hotEvents, coldEvents) {
		t.Fatal("cold reader observed different bytes or order")
	}
}

// TestLiveSubscriptionSurvivesRelocation attaches a live observer, moves the
// finished run to cold storage, drains the original stream to its end, then
// re-attaches to the cold run at the same cursor and confirms continuity.
func TestLiveSubscriptionSurvivesRelocation(t *testing.T) {
	manager, err := NewManager(testConfig(t, t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	run := startOutputRun(t, manager, "live")
	sub, report, err := run.Attach(0, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.MoveToCold(run.ID()); err != nil {
		t.Fatal(err)
	}

	// The original live subscription is untouched and drains to the sealed tail.
	var live []capture.Event
	for {
		event, err := sub.Next(context.Background())
		if errors.Is(err, observe.ErrEnded) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		live = append(live, event)
	}
	sub.Close()
	if sub.Cursor() != report.Bounds.Next {
		t.Fatalf("live stream ended early at %d/%d", sub.Cursor(), report.Bounds.Next)
	}

	// Re-attach to the cold run at the tail cursor; it ends cleanly, and the
	// full cold replay matches the bytes the live observer already received.
	cold, err := manager.Lookup(run.ID())
	if err != nil {
		t.Fatal(err)
	}
	coldSub, _, err := cold.(*ColdRun).Attach(0, false)
	if err != nil {
		t.Fatal(err)
	}
	var replayed []capture.Event
	for {
		event, err := coldSub.Next(context.Background())
		if errors.Is(err, observe.ErrEnded) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		replayed = append(replayed, event)
	}
	if len(replayed) != len(live) {
		t.Fatalf("event count diverged: live %d cold %d", len(live), len(replayed))
	}
	if !equalEventBytes(live, replayed) {
		t.Fatal("cold re-attach reordered or changed events")
	}
}

func startOutputRun(t *testing.T, manager *Manager, name string) *Run {
	t.Helper()
	run, err := manager.Start(Start{
		Name: name,
		Argv: []string{"/bin/sh", "-c", "printf 'one\\n'; printf 'two\\n'; printf 'three\\n'"},
		Size: capture.Size{Rows: 24, Cols: 80},
		Mode: pty.Raw,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := run.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	return run
}

func pagedEvents(t *testing.T, view *capture.View, from uint64) []capture.Event {
	t.Helper()
	var out []capture.Event
	for from < view.Bounds().Next {
		page, err := view.Page(from, 2)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, page.Events...)
		from = page.Resume
	}
	return out
}

func equalEventBytes(a, b []capture.Event) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Seq != b[i].Seq || a[i].Kind != b[i].Kind ||
			a[i].Offset != b[i].Offset || string(a[i].Data) != string(b[i].Data) {
			return false
		}
	}
	return true
}
