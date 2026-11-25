package replay

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"

	"termweft/internal/capture"
)

const compareChunk = 64 << 10

type CompareOptions struct {
	Offset        *uint64
	Limit         int
	LeftSize      capture.Size
	RightSize     capture.Size
	IncludeScreen bool
}

type ByteComparison struct {
	From            uint64  `json:"from"`
	Through         uint64  `json:"through"`
	Aligned         bool    `json:"aligned"`
	FirstDifference *uint64 `json:"first_difference,omitempty"`
	DeltaBytes      uint64  `json:"delta_bytes"`
	LeftDigest      string  `json:"left_sha256"`
	RightDigest     string  `json:"right_sha256"`
	LeftRemainder   uint64  `json:"left_remainder"`
	RightRemainder  uint64  `json:"right_remainder"`
}

type LineDifference struct {
	Row   int    `json:"row"`
	Left  string `json:"left"`
	Right string `json:"right"`
}

type ScreenComparison struct {
	Lines         []LineDifference `json:"lines"`
	SizeChanged   bool             `json:"size_changed"`
	CursorChanged bool             `json:"cursor_changed"`
	TitleChanged  bool             `json:"title_changed"`
	BufferChanged bool             `json:"buffer_changed"`
	Partial       bool             `json:"partial"`
}

type Comparison struct {
	Left   capture.Bounds    `json:"left"`
	Right  capture.Bounds    `json:"right"`
	Data   ByteComparison    `json:"data"`
	Screen *ScreenComparison `json:"screen,omitempty"`
}

func Compare(left, right capture.Reader, options CompareOptions) (Comparison, error) {
	result := Comparison{Left: left.Bounds(), Right: right.Bounds()}
	size := options.Limit
	if size == 0 {
		size = MaxBytes
	}
	if size <= 0 || size > capture.MaxLimit {
		return result, errors.New("compare limit exceeds recording bounds")
	}
	start := max(result.Left.ByteFloor, result.Right.ByteFloor)
	if options.Offset != nil {
		start = *options.Offset
		if start < result.Left.ByteFloor || start < result.Right.ByteFloor {
			bounds := result.Left
			if result.Right.ByteFloor > bounds.ByteFloor {
				bounds = result.Right
			}
			return result, &capture.PositionError{Requested: start, Bounds: bounds,
				Cause: capture.ErrBeforeFloor}
		}
	}
	end := min(result.Left.ByteNext, result.Right.ByteNext)
	if options.Offset != nil && start > end {
		bounds := result.Left
		if result.Right.ByteNext < bounds.ByteNext {
			bounds = result.Right
		}
		return result, &capture.PositionError{Requested: start, Bounds: bounds,
			Cause: capture.ErrAhead}
	}
	data, err := compareBytes(left, right, start, min(start+uint64(size), max(end, start)), end)
	if err != nil {
		return result, err
	}
	result.Data = data
	if options.IncludeScreen {
		result.Screen, err = compareScreen(left, right, options.LeftSize, options.RightSize)
	}
	return result, err
}

func compareBytes(left, right capture.Reader, start, stop, end uint64) (ByteComparison, error) {
	result := ByteComparison{From: start, Through: start, Aligned: start <= end}
	if !result.Aligned {
		return result, nil
	}
	lsum, rsum := sha256.New(), sha256.New()
	for from := start; from < stop; {
		budget := min(int(stop-from), compareChunk)
		a, err := Bytes(left, from, budget)
		if err != nil {
			return result, err
		}
		b, err := Bytes(right, from, budget)
		if err != nil {
			return result, err
		}
		if a.Next != b.Next || a.Next <= from || len(a.Data) != len(b.Data) {
			return result, errors.New("recordings could not be compared over common interval")
		}
		lsum.Write(a.Data)
		rsum.Write(b.Data)
		if !bytes.Equal(a.Data, b.Data) {
			for index, ch := range a.Data {
				if b.Data[index] != ch {
					if result.FirstDifference == nil {
						offset := from + uint64(index)
						result.FirstDifference = &offset
					}
					result.DeltaBytes++
				}
			}
		}
		from = a.Next
		result.Through = from
	}
	result.LeftDigest = hex.EncodeToString(lsum.Sum(nil))
	result.RightDigest = hex.EncodeToString(rsum.Sum(nil))
	result.LeftRemainder = left.Bounds().ByteNext - result.Through
	result.RightRemainder = right.Bounds().ByteNext - result.Through
	return result, nil
}

func compareScreen(left, right capture.Reader, leftSize, rightSize capture.Size) (*ScreenComparison, error) {
	a, err := Render(left, leftSize)
	if err != nil {
		return nil, err
	}
	b, err := Render(right, rightSize)
	if err != nil {
		return nil, err
	}
	result := &ScreenComparison{
		Lines:         []LineDifference{},
		SizeChanged:   a.Rows != b.Rows || a.Cols != b.Cols,
		CursorChanged: a.CursorRow != b.CursorRow || a.CursorCol != b.CursorCol,
		TitleChanged:  a.Title != b.Title,
		BufferChanged: a.Alternate != b.Alternate,
		Partial:       a.Partial || b.Partial,
	}
	for i := range max(len(a.Lines), len(b.Lines)) {
		textA := getLine(a.Lines, i)
		textB := getLine(b.Lines, i)
		if textA != textB {
			result.Lines = append(result.Lines, LineDifference{Row: i, Left: textA, Right: textB})
		}
	}
	return result, nil
}

func getLine(lines []string, at int) string {
	if at >= len(lines) {
		return ""
	}
	return lines[at]
}
