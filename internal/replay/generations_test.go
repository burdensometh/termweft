package replay

import (
	"testing"

	"termweft/internal/capture"
)

func generationView(t *testing.T) *capture.View {
	t.Helper()
	j, err := capture.NewJournal(capture.MinLimit)
	if err != nil {
		t.Fatal(err)
	}
	must := func(event capture.Event) capture.Event {
		t.Helper()
		published, err := j.Append(event)
		if err != nil {
			t.Fatal(err)
		}
		return published
	}
	must(capture.Event{Kind: capture.Started, Size: &capture.Size{Rows: 16, Cols: 56}})
	must(capture.Event{Kind: capture.Output, Data: []byte("gen-1-a")})
	// Control events carry no generation; they remain attributable purely by
	// their position between two size events.
	must(capture.Event{Kind: capture.Mark, Message: "between"})
	must(capture.Event{Kind: capture.Output, Data: []byte("gen-1-b")})
	must(capture.Event{
		Kind: capture.Resize, Size: &capture.Size{Rows: 22, Cols: 72},
		FromSize: &capture.Size{Rows: 16, Cols: 56},
	})
	must(capture.Event{Kind: capture.Output, Data: []byte("gen-2")})
	must(capture.Event{
		Kind: capture.Resize, Size: &capture.Size{Rows: 30, Cols: 90},
		FromSize: &capture.Size{Rows: 22, Cols: 72},
	})
	must(capture.Event{Kind: capture.Output, Data: []byte("gen-3-a")})
	must(capture.Event{Kind: capture.Output, Data: []byte("gen-3-b")})
	return j.View()
}

func TestGenerationSpansAttributeEveryOutput(t *testing.T) {
	view := generationView(t)
	report, err := Generations(view)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Spans) != 3 {
		t.Fatalf("got %d spans, want 3: %+v", len(report.Spans), report.Spans)
	}
	first := report.Spans[0]
	if first.Generation != 1 || first.Size != (capture.Size{Rows: 16, Cols: 56}) || first.Outputs != 2 {
		t.Fatalf("first span wrong: %+v", first)
	}
	// "gen-1-a" (7) + "gen-1-b" (7) = 14 output bytes before the first resize.
	if first.FromByte != 0 || first.BeforeByte != 14 {
		t.Fatalf("first span bytes = %d..%d, want 0..14", first.FromByte, first.BeforeByte)
	}
	middle := report.Spans[1]
	if middle.Generation != 2 || middle.Size != (capture.Size{Rows: 22, Cols: 72}) || middle.Outputs != 1 {
		t.Fatalf("middle span wrong: %+v", middle)
	}
	if middle.FromByte != 14 || middle.BeforeByte != 19 {
		t.Fatalf("middle span bytes = %d..%d, want 14..19", middle.FromByte, middle.BeforeByte)
	}
	last := report.Spans[2]
	if last.Generation != 3 || last.Size != (capture.Size{Rows: 30, Cols: 90}) || last.Outputs != 2 {
		t.Fatalf("last span wrong: %+v", last)
	}
	if last.BeforeByte != view.Bounds().ByteNext {
		t.Fatalf("last span does not reach byte end: %d vs %d", last.BeforeByte, view.Bounds().ByteNext)
	}
	// Spans partition the retained event sequence without overlap.
	for i := 1; i < len(report.Spans); i++ {
		if report.Spans[i].FromSeq != report.Spans[i-1].BeforeSeq {
			t.Fatalf("span %d does not continue the previous span", i)
		}
	}
	// Every output byte lands in exactly one generation interval.
	if total := first.BeforeByte - first.FromByte +
		middle.BeforeByte - middle.FromByte +
		last.BeforeByte - last.FromByte; total != view.Bounds().ByteNext {
		t.Fatalf("span bytes total %d, want %d", total, view.Bounds().ByteNext)
	}
}
