package replay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"testing"

	"termweft/internal/capture"
)

func makeView(t *testing.T, data ...[]byte) *capture.View {
	t.Helper()
	j, err := capture.NewJournal(capture.MinLimit)
	if err != nil {
		t.Fatal(err)
	}
	for _, block := range data {
		if _, err := j.Append(capture.Event{Kind: capture.Output, Data: block}); err != nil {
			t.Fatal(err)
		}
	}
	return j.View()
}

func TestRawSearchAndOutputReceipts(t *testing.T) {
	view := makeView(t, []byte("start-wo"), []byte("rd-and-word"))
	found, err := Search(view, 0, []byte("word"), 10)
	if err != nil || len(found.Matches) != 2 {
		t.Fatalf("search: %#v %v", found, err)
	}
	if first := found.Matches[0]; first.From != 6 || first.Next != 10 || first.StartSeq != 1 || first.EndSeq != 2 {
		t.Fatalf("wrong origin: %#v", first)
	}
	from := found.Matches[0].From
	span, err := PlanOutput(view, &from, nil)
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	receipt, err := ExportOutput(context.Background(), view, span, func(clip Clip) error {
		_, err := output.Write(clip.Data)
		return err
	})
	if err != nil || output.String() != "word-and-word" ||
		receipt.SHA256 != fmt.Sprintf("%x", sha256.Sum256(output.Bytes())) {
		t.Fatalf("cannot verify output: %#v %q %v", receipt, output.String(), err)
	}
}

func TestPreviewSplitControlsAndAlternateBuffer(t *testing.T) {
	main := []byte("\x1b[1;2Haa")
	alt := []byte("\x1b[?1049h\x1b[2;1H\xe7")
	next := []byte("\x95\x8c\x1b[?25l")
	view := makeView(t, main, alt, next)
	size := capture.Size{Rows: 4, Cols: 12}
	result, err := Render(view, size)
	if err != nil || result.Lines[1] != "界" || !result.Alternate || !result.HiddenCursor || result.CursorCol != 2 {
		t.Fatalf("alternate: %#v %v", result, err)
	}
	result, err = Render(makeView(t, main, alt, next, []byte("\x1b[?1049l")), size)
	if err != nil || result.Lines[0] != " aa" || result.Alternate {
		t.Fatalf("main: %#v %v", result, err)
	}
}

func TestCompareUsesAbsoluteOffsets(t *testing.T) {
	a := makeView(t, []byte("read"), []byte(" more"))
	b := makeView(t, []byte("read maze"))
	got, err := Compare(a, b, CompareOptions{})
	if err != nil || got.Data.FirstDifference == nil || *got.Data.FirstDifference != 6 ||
		got.Data.DeltaBytes != 2 || got.Data.Through != 9 {
		t.Fatalf("compare: %#v %v", got, err)
	}
}
