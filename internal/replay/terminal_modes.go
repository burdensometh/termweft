package replay

import "strings"

const maxScrollback = 256

func (e *emulator) tab(direction, steps int) {
	p := e.active()
	end := int(e.size.Cols) - 1
	for range steps {
		col := p.at.col
		for col+direction >= 0 && col+direction <= end {
			col += direction
			if e.tabs[col] {
				break
			}
		}
		p.at.col = col
		if col == 0 || col == end {
			break
		}
	}
	p.wrapped = false
}

func (e *emulator) resizeTabs(cols int) {
	current := len(e.tabs)
	switch {
	case current > cols:
		e.tabs = e.tabs[:cols]
	case current < cols:
		e.tabs = append(e.tabs, make([]bool, cols-current)...)
		for i := current; i < cols; i++ {
			e.tabs[i] = i != 0 && i%8 == 0
		}
	}
}

func (e *emulator) home() {
	p := e.active()
	p.at = point{}
	if e.relativeOrigin {
		p.at.row = p.top
	}
	p.wrapped = false
}

func (e *emulator) rowBounds() (int, int) {
	p := e.active()
	if e.relativeOrigin {
		return p.top, p.bottom
	}
	return 0, int(e.size.Rows) - 1
}

func (e *emulator) position(row, col int) {
	p := e.active()
	top, bottom := e.rowBounds()
	p.at = point{min(bottom, top+row), min(int(e.size.Cols)-1, col)}
	p.wrapped = false
}

func (e *emulator) lineDrawing(b byte) rune {
	if !e.drawCharset[e.selectedCharset] {
		return rune(b)
	}
	switch b {
	case 'j':
		return '┘'
	case 'k':
		return '┐'
	case 'l':
		return '┌'
	case 'm':
		return '└'
	case 'n':
		return '┼'
	case 'o':
		return '⎺'
	case 'p':
		return '⎻'
	case 'q':
		return '─'
	case 'r':
		return '⎼'
	case 's':
		return '⎽'
	case 't':
		return '├'
	case 'u':
		return '┤'
	case 'v':
		return '┴'
	case 'w':
		return '┬'
	case 'x':
		return '│'
	case 'y':
		return '≤'
	case 'z':
		return '≥'
	default:
		return rune(b)
	}
}

func lineText(line []cell) string {
	var text strings.Builder
	for _, item := range line {
		if item.continuation {
			continue
		}
		if item.text == "" {
			text.WriteByte(' ')
		} else {
			text.WriteString(item.text)
		}
	}
	return strings.TrimRight(text.String(), " ")
}

func (p *plane) retainScrollback(lines [][]cell) {
	if p.historyLimit == 0 {
		return
	}
	if len(lines) >= p.historyLimit {
		p.historyGone += uint64(len(p.history) + len(lines) - p.historyLimit)
		p.history = p.history[:0]
		lines = lines[len(lines)-p.historyLimit:]
	}
	gone := max(0, len(lines)+len(p.history)-p.historyLimit)
	if gone > 0 {
		p.historyGone += uint64(gone)
		remaining := copy(p.history, p.history[gone:])
		clear(p.history[remaining:])
		p.history = p.history[:remaining]
	}
	for _, row := range lines {
		p.history = append(p.history, lineText(row))
	}
}
