package capture

import (
	"os"
	"testing"
	"time"
)

func sizeEvent(kind Kind, rows, cols uint16, from ...uint16) Event {
	event := Event{Kind: kind, Size: &Size{Rows: rows, Cols: cols}}
	if len(from) == 2 {
		event.FromSize = &Size{Rows: from[0], Cols: from[1]}
	}
	return event
}

func TestJournalAssignsWindowGenerations(t *testing.T) {
	j, err := NewJournal(MinLimit)
	if err != nil {
		t.Fatal(err)
	}
	started, err := j.Append(sizeEvent(Started, 16, 56))
	if err != nil {
		t.Fatal(err)
	}
	if started.Generation != 1 {
		t.Fatalf("started generation = %d, want 1", started.Generation)
	}
	first, err := j.Append(Event{Kind: Output, Data: []byte("alpha")})
	if err != nil {
		t.Fatal(err)
	}
	if first.Generation != 1 {
		t.Fatalf("initial output generation = %d, want 1", first.Generation)
	}
	resize, err := j.Append(sizeEvent(Resize, 22, 72, 16, 56))
	if err != nil {
		t.Fatal(err)
	}
	if resize.Generation != 2 {
		t.Fatalf("resize generation = %d, want 2", resize.Generation)
	}
	second, err := j.Append(Event{Kind: Output, Data: []byte("bravo")})
	if err != nil {
		t.Fatal(err)
	}
	if second.Generation != 2 {
		t.Fatalf("post-resize output generation = %d, want 2", second.Generation)
	}
	resizeAgain, err := j.Append(sizeEvent(Resize, 30, 90, 22, 72))
	if err != nil {
		t.Fatal(err)
	}
	if resizeAgain.Generation != 3 {
		t.Fatalf("second resize generation = %d, want 3", resizeAgain.Generation)
	}
	bounds := j.Bounds()
	if bounds.Generation != 3 || bounds.GenerationFloor != 1 {
		t.Fatalf("bounds generations = %d/%d, want 3/1", bounds.Generation, bounds.GenerationFloor)
	}
}

func TestJournalRejectsCallerSuppliedGeneration(t *testing.T) {
	j, err := NewJournal(MinLimit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append(sizeEvent(Started, 16, 56)); err != nil {
		t.Fatal(err)
	}
	event := Event{Kind: Output, Data: []byte("x"), Generation: 9}
	if _, err := j.Append(event); err == nil {
		t.Fatal("journal accepted a caller-assigned generation")
	}
	mark := Event{Kind: Mark, Message: "note", Generation: 2}
	if _, err := j.Append(mark); err == nil {
		t.Fatal("journal accepted a generation on a mark event")
	}
}

func TestValidationRejectsMalformedResize(t *testing.T) {
	cases := map[string]Event{
		"resize without previous size": sizeEvent(Resize, 22, 72),
		"resize without size":          {Kind: Resize, FromSize: &Size{Rows: 16, Cols: 56}},
		"resize with identical sizes":  sizeEvent(Resize, 22, 72, 22, 72),
		"output without generation":    {Kind: Output, Data: []byte("x")},
		"started with previous size":   {Kind: Started, Size: &Size{Rows: 1, Cols: 1}, FromSize: &Size{Rows: 2, Cols: 2}},
		"input carrying generation":    {Kind: Input, Count: 1, Generation: 1},
	}
	for name, event := range cases {
		if event.Generation == 0 && (event.Kind == Output || event.Kind == Started || event.Kind == Resize) {
			event.Generation = 1
		}
		t.Run(name, func(t *testing.T) {
			if err := event.Validate(); err == nil {
				t.Fatalf("%s should fail validation", name)
			}
		})
	}
}

func TestTrimAdvancesGenerationFloor(t *testing.T) {
	j, err := NewJournal(MinLimit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append(sizeEvent(Started, 8, 8)); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append(Event{Kind: Output, Data: make([]byte, 4096)}); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append(sizeEvent(Resize, 9, 9, 8, 8)); err != nil {
		t.Fatal(err)
	}
	for range 20 {
		if _, err := j.Append(Event{Kind: Output, Data: make([]byte, 4096)}); err != nil {
			t.Fatal(err)
		}
	}
	bounds := j.Bounds()
	if bounds.First <= 1 {
		t.Fatalf("expected trimming, first = %d", bounds.First)
	}
	if bounds.GenerationFloor < 1 || bounds.GenerationFloor > bounds.Generation {
		t.Fatalf("generation floor out of range: %+v", bounds)
	}
	// The retained view must still restore cleanly through the archive path.
	view := j.View()
	if _, err := restoreView(view.Bounds(), view.Events()); err != nil {
		t.Fatalf("trimmed view failed restore validation: %v", err)
	}
}

func TestSealedArchiveSurvivesGenerationTrim(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o700); err != nil {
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
	if _, err := j.Append(sizeEvent(Started, 8, 8)); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append(sizeEvent(Resize, 9, 9, 8, 8)); err != nil {
		t.Fatal(err)
	}
	for range 24 {
		if _, err := j.Append(Event{Kind: Output, Data: make([]byte, 4096)}); err != nil {
			t.Fatal(err)
		}
	}
	header := Header{Opened: time.Now().UTC(), Label: "trim", Size: Size{Rows: 8, Cols: 8}}
	if _, err := store.Save("trim", header, j.View()); err != nil {
		t.Fatal(err)
	}
	reopened, err := store.Load("trim")
	if err != nil {
		t.Fatalf("sealed archive with a trimmed generation rejected: %v", err)
	}
	if reopened.Header.Bounds.Generation != 2 || reopened.Header.Bounds.GenerationFloor == 0 {
		t.Fatalf("archive lost generation bounds: %+v", reopened.Header.Bounds)
	}
}

func TestRestoreRejectsGenerationGap(t *testing.T) {
	j, err := NewJournal(MinLimit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append(sizeEvent(Started, 8, 8)); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append(Event{Kind: Output, Data: []byte("a")}); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append(sizeEvent(Resize, 9, 9, 8, 8)); err != nil {
		t.Fatal(err)
	}
	view := j.View()
	events := view.Events()
	bounds := view.Bounds()
	tampered := events[len(events)-1]
	tampered.Generation = 99
	events[len(events)-1] = tampered
	if _, err := restoreView(bounds, events); err == nil {
		t.Fatal("restore accepted an event beyond the current generation")
	}
}
