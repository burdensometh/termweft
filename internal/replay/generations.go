package replay

import "termweft/internal/capture"

// GenerationSpan attributes an interval of the recording to one applied
// window geometry. Coordinates are absolute: sequence numbers select events
// and byte offsets select raw output, so spans stay interpretable after the
// retention window has trimmed their prefix.
type GenerationSpan struct {
	Generation uint64       `json:"generation"`
	Size       capture.Size `json:"size"`
	FromSeq    uint64       `json:"from_seq"`
	BeforeSeq  uint64       `json:"before_seq"`
	FromByte   uint64       `json:"from_byte"`
	BeforeByte uint64       `json:"before_byte"`
	Outputs    int          `json:"outputs"`
}

// GenerationReport lists every retained window generation in order, including
// the initial generation opened by the started event.
type GenerationReport struct {
	Bounds capture.Bounds   `json:"bounds"`
	Spans  []GenerationSpan `json:"spans"`
}

// Generations walks a retained recording and groups it by window generation.
// Output events inside a span are the bytes captured while that geometry was
// applied; output written around a resize is attributed by the generation
// stamped when the read was recorded, never split across the boundary.
func Generations(view capture.Reader) (GenerationReport, error) {
	bounds := view.Bounds()
	report := GenerationReport{Bounds: bounds, Spans: []GenerationSpan{}}
	var current *GenerationSpan
	var lastSize capture.Size
	err := walk(view, bounds.First, bounds.Next, func(event capture.Event) bool {
		if event.Size != nil {
			lastSize = *event.Size
		}
		if event.Generation != 0 && (current == nil || current.Generation != event.Generation) {
			if current != nil {
				report.Spans = append(report.Spans, *current)
			}
			current = &GenerationSpan{
				Generation: event.Generation, Size: lastSize,
				FromSeq: event.Seq, BeforeSeq: event.Seq,
				FromByte: event.Offset, BeforeByte: event.Offset,
			}
		}
		if current == nil {
			return true
		}
		current.BeforeSeq = event.Seq + 1
		if event.Kind == capture.Output {
			current.Outputs++
			current.BeforeByte = event.NextOffset
		}
		return true
	})
	if err != nil {
		return report, err
	}
	if current != nil {
		report.Spans = append(report.Spans, *current)
	}
	return report, nil
}
