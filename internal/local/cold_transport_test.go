package local

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"termweft/internal/capture"
	"termweft/internal/observe"
	"termweft/internal/pty"
	"termweft/internal/session"
)

func privateDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func startTestServer(t *testing.T, manager *session.Manager) (*Server, string, context.CancelFunc) {
	t.Helper()
	socket := filepath.Join(privateDir(t), "control.sock")
	server := &Server{
		Manager:      manager,
		Path:         socket,
		MaxClients:   16,
		ReplyTimeout: time.Second,
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(ctx) }()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var pong map[string]string
		err := Client{Path: socket}.Do(ctx, Request{Op: "ping"}, &pong)
		if err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return server, socket, func() {
		cancel()
		<-serveErr
	}
}

func newColdManager(t *testing.T) (*session.Manager, string) {
	t.Helper()
	coldDir := privateDir(t)
	manager, err := session.NewManager(session.Config{
		Limit: capture.MinLimit, MaxSessions: 16, ObserverQueue: observe.DefaultQueue,
		ArchiveDir: privateDir(t), ColdDir: coldDir, WriteTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	return manager, coldDir
}

func finishRun(t *testing.T, manager *session.Manager, name string) string {
	t.Helper()
	run, err := manager.Start(session.Start{
		Name: name, Argv: []string{"/bin/true"},
		Size: capture.Size{Rows: 24, Cols: 80}, Mode: pty.Raw,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := run.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	return run.ID()
}

func TestColdReadThroughSocket(t *testing.T) {
	manager, _ := newColdManager(t)
	_, socket, stop := startTestServer(t, manager)
	defer stop()
	defer manager.Close(context.Background())
	id := finishRun(t, manager, "coldread")

	client := Client{Path: socket}
	if _, err := manager.MoveToCold(id); err != nil {
		t.Fatal(err)
	}

	// status remains available and reports the cold tier.
	var status session.Status
	if err := client.Do(context.Background(), Request{Op: "status", ID: id}, &status); err != nil {
		t.Fatal(err)
	}
	if status.Tier != "cold" || status.Phase != session.Finished {
		t.Fatalf("unexpected cold status: %#v", status)
	}

	// events pages the sealed history with the original absolute cursors.
	var page capture.Page
	if err := client.Do(context.Background(),
		Request{Op: "events", ID: id, From: status.Bounds.First, Limit: 128}, &page); err != nil {
		t.Fatal(err)
	}
	if page.Bounds != status.Bounds || len(page.Events) == 0 {
		t.Fatalf("cold events did not match the sealed view: %#v", page)
	}
	var sawExit bool
	for _, event := range page.Events {
		if event.Kind == capture.Exit {
			sawExit = true
		}
	}
	if !sawExit {
		t.Fatal("cold events omitted the final exit result")
	}

	// A stale cursor is still reported as history_gap with the retained bounds.
	err := client.Do(context.Background(),
		Request{Op: "events", ID: id, From: status.Bounds.Next + 1, Limit: 1}, &page)
	var problem *Problem
	if !errors.As(err, &problem) || problem.Code != "ahead_of_recording" {
		t.Fatalf("expected ahead_of_recording, got %v", err)
	}
}

func TestColdWatchThroughSocket(t *testing.T) {
	manager, _ := newColdManager(t)
	_, socket, stop := startTestServer(t, manager)
	defer stop()
	defer manager.Close(context.Background())
	id := finishRun(t, manager, "coldwatch")
	if _, err := manager.MoveToCold(id); err != nil {
		t.Fatal(err)
	}

	client := Client{Path: socket}
	stream, err := client.Open(context.Background(), Request{Op: "watch", ID: id})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()

	first, err := stream.Next()
	if err != nil {
		t.Fatal(err)
	}
	var attached ObserverStart
	if err := first.Decode(&attached); err != nil {
		t.Fatal(err)
	}
	if attached.ID != id || attached.Next != attached.Bounds.First {
		t.Fatalf("bad cold attach: %#v", attached)
	}

	var sequences []uint64
	var sawEnd bool
	for {
		message, err := stream.Next()
		if err != nil {
			t.Fatal(err)
		}
		switch message.Kind {
		case "event":
			var event capture.Event
			if err := message.Decode(&event); err != nil {
				t.Fatal(err)
			}
			sequences = append(sequences, event.Seq)
		case "end":
			var end ObserverEnd
			if err := message.Decode(&end); err != nil {
				t.Fatal(err)
			}
			if end.Reason != "finished" || end.Next != attached.Bounds.Next {
				t.Fatalf("cold watch ended at the wrong cursor: %#v", end)
			}
			sawEnd = true
		default:
			t.Fatalf("unexpected frame kind %q", message.Kind)
		}
		if sawEnd {
			break
		}
	}
	if !sawEnd || len(sequences) == 0 {
		t.Fatalf("cold watch did not replay: sequences=%v end=%v", sequences, sawEnd)
	}
	// The streamed order must be strictly increasing from the attach point.
	for i, seq := range sequences {
		if seq != attached.Next+uint64(i) {
			t.Fatalf("cold stream reordered events at %d: %v", i, sequences)
		}
	}
}

func TestColdMutationRejectedThroughSocket(t *testing.T) {
	manager, _ := newColdManager(t)
	_, socket, stop := startTestServer(t, manager)
	defer stop()
	defer manager.Close(context.Background())
	id := finishRun(t, manager, "coldmut")
	if _, err := manager.MoveToCold(id); err != nil {
		t.Fatal(err)
	}

	client := Client{Path: socket}
	err := client.Do(context.Background(),
		Request{Op: "mark", ID: id, Message: "nope"}, nil)
	var problem *Problem
	if !errors.As(err, &problem) || problem.Code != "in_cold_storage" {
		t.Fatalf("expected in_cold_storage, got %v", err)
	}
}
