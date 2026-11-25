package capture

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSnapshotSurvivesTrim(t *testing.T) {
	j, err := NewJournal(MinLimit)
	if err != nil {
		t.Fatal(err)
	}
	first, err := j.Append(Event{Kind: Output, Data: []byte("first")})
	if err != nil {
		t.Fatal(err)
	}
	view := j.View()
	for range 12 {
		if _, err := j.Append(Event{Kind: Output, Data: bytes.Repeat([]byte("q"), 4096)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := j.Page(first.Seq, 1); !errors.Is(err, ErrBeforeFloor) {
		t.Fatalf("old sequence should be unavailable, got %v", err)
	}
	page, err := view.Page(first.Seq, 1)
	if err != nil || len(page.Events) != 1 || string(page.Events[0].Data) != "first" {
		t.Fatalf("view lost its range: %#v %v", page, err)
	}
	page.Events[0].Data[0] = 'W'
	again, err := view.Page(first.Seq, 1)
	if err != nil || string(again.Events[0].Data) != "first" {
		t.Fatalf("snapshot changed with returned data")
	}
}

func TestArchiveChecksumsAndNoReplace(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	store, err := OpenStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	j, err := NewJournal(MinLimit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append(Event{Kind: Output, Data: []byte("hello")}); err != nil {
		t.Fatal(err)
	}
	j.Close()
	header := Header{Opened: time.Now().UTC(), Label: "session", Size: Size{Rows: 12, Cols: 60}}
	left, err := store.Save("original", header, j.View())
	if err != nil {
		t.Fatal(err)
	}
	right, err := store.Load("original")
	if err != nil || left.Digest != right.Digest || right.Header.Bounds != j.Bounds() {
		t.Fatalf("reopen: %v", err)
	}
	if _, err := store.Save("original", header, j.View()); !errors.Is(err, ErrArchiveExists) {
		t.Fatalf("duplicate: %v", err)
	}
	path := filepath.Join(dir, "original.twrec")
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	content = bytes.Replace(content, []byte("session"), []byte("edition"), 1)
	if err := os.WriteFile(path, content, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Load("original"); err == nil {
		t.Fatal("archive accepted modified payload")
	}
}
