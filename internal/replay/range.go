package replay

import (
	"errors"
	"sort"

	"termweft/internal/capture"
)

const (
	PageSize = 64
	MaxBytes = 1 << 20
)

type Clip struct {
	From   uint64         `json:"from"`
	Next   uint64         `json:"next"`
	Data   []byte         `json:"data"`
	Bounds capture.Bounds `json:"bounds"`
}

func Bytes(view capture.Reader, offset uint64, limit int) (Clip, error) {
	bounds := view.Bounds()
	clip := Clip{From: offset, Next: offset, Data: []byte{}, Bounds: bounds}
	if limit <= 0 || limit > MaxBytes {
		return clip, errors.New("byte request must be between 1 byte and 1 MiB")
	}
	if offset < bounds.ByteFloor {
		return clip, &capture.PositionError{Requested: offset, Bounds: bounds, Cause: capture.ErrBeforeFloor}
	}
	if offset > bounds.ByteNext {
		return clip, &capture.PositionError{Requested: offset, Bounds: bounds, Cause: capture.ErrAhead}
	}
	if offset == bounds.ByteNext {
		return clip, nil
	}
	start, err := locateByte(view, bounds, offset)
	if err != nil {
		return clip, err
	}
	err = walk(view, start, bounds.Next, func(e capture.Event) bool {
		if e.Kind != capture.Output {
			return true
		}
		data := e.Data
		if e.Offset < clip.Next {
			data = data[clip.Next-e.Offset:]
		}
		take := min(limit-len(clip.Data), len(data))
		clip.Data = append(clip.Data, data[:take]...)
		clip.Next += uint64(take)
		return len(clip.Data) < limit
	})
	return clip, err
}

func locateByte(view capture.Reader, bounds capture.Bounds, offset uint64) (uint64, error) {
	var visitErr error
	result := sort.Search(int(bounds.Next-bounds.First), func(i int) bool {
		if visitErr != nil {
			return true
		}
		page, err := view.Page(bounds.First+uint64(i), 1)
		if err != nil {
			visitErr = err
			return true
		}
		if len(page.Events) != 1 {
			visitErr = errors.New("byte lookup observed an inconsistent snapshot")
			return true
		}
		return page.Events[0].NextOffset > offset
	})
	return bounds.First + uint64(result), visitErr
}

func walk(view capture.Reader, from, before uint64, visit func(capture.Event) bool) error {
	for from < before {
		page, err := view.Page(from, min(PageSize, int(before-from)))
		if err != nil {
			return err
		}
		if page.Resume <= from {
			return errors.New("recording did not advance")
		}
		for _, event := range page.Events {
			if !visit(event) {
				return nil
			}
		}
		from = page.Resume
	}
	return nil
}

type Match struct {
	From     uint64 `json:"from"`
	Next     uint64 `json:"next"`
	StartSeq uint64 `json:"start_seq"`
	EndSeq   uint64 `json:"end_seq"`
}

type Matches struct {
	Matches []Match        `json:"matches"`
	Bounds  capture.Bounds `json:"bounds"`
}

func Search(view capture.Reader, start uint64, needle []byte, limit int) (Matches, error) {
	bounds := view.Bounds()
	result := Matches{Matches: make([]Match, 0), Bounds: bounds}
	if len(needle) == 0 || len(needle) > 4096 || limit <= 0 || limit > 1000 {
		return result, errors.New("search requires a pattern of 1..4096 bytes and a limit of 1..1000")
	}
	if start < bounds.ByteFloor {
		return result, &capture.PositionError{Requested: start, Bounds: bounds, Cause: capture.ErrBeforeFloor}
	}
	if start > bounds.ByteNext {
		return result, &capture.PositionError{Requested: start, Bounds: bounds, Cause: capture.ErrAhead}
	}
	first, err := locateByte(view, bounds, start)
	if err != nil {
		return result, err
	}
	prefix := failureTable(needle)
	positions := make([]uint64, len(needle))
	matched := 0
	err = walk(view, first, bounds.Next, func(e capture.Event) bool {
		if e.Kind != capture.Output {
			return true
		}
		index := uint64(0)
		if start > e.Offset {
			index = start - e.Offset
		}
		for ; index < uint64(len(e.Data)); index++ {
			from := e.Offset + index
			positions[from%uint64(len(positions))] = e.Seq
			for matched > 0 && e.Data[index] != needle[matched] {
				matched = prefix[matched-1]
			}
			if e.Data[index] == needle[matched] {
				matched++
			}
			if matched != len(needle) {
				continue
			}
			begin := from + 1 - uint64(matched)
			result.Matches = append(result.Matches, Match{From: begin, Next: from + 1,
				StartSeq: positions[begin%uint64(len(positions))], EndSeq: e.Seq})
			matched = prefix[matched-1]
			if len(result.Matches) == limit {
				return false
			}
		}
		return true
	})
	return result, err
}

func failureTable(needle []byte) []int {
	table := make([]int, len(needle))
	prefix := 0
	for i := 1; i < len(needle); i++ {
		for prefix > 0 && needle[i] != needle[prefix] {
			prefix = table[prefix-1]
		}
		if needle[i] == needle[prefix] {
			prefix++
			table[i] = prefix
		}
	}
	return table
}
