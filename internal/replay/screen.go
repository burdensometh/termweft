package replay

import (
	"errors"
	"strings"
	"unicode/utf8"

	"termweft/internal/capture"
)

type Screen struct {
	Lines               []string `json:"lines"`
	CursorRow           int      `json:"cursor_row"`
	CursorCol           int      `json:"cursor_col"`
	Rows                int      `json:"rows"`
	Cols                int      `json:"cols"`
	Alternate           bool     `json:"alternate"`
	Partial             bool     `json:"partial"`
	Through             uint64   `json:"through"`
	Title               string   `json:"title,omitempty"`
	HiddenCursor        bool     `json:"hidden_cursor,omitempty"`
	Scrollback          []string `json:"scrollback,omitempty"`
	ScrollbackDiscarded uint64   `json:"scrollback_discarded,omitempty"`
}

type cell struct {
	text         string
	continuation bool
}

type point struct {
	row int
	col int
}

type plane struct {
	cells        [][]cell
	at           point
	saved        point
	top          int
	bottom       int
	wrapped      bool
	history      []string
	historyLimit int
	historyGone  uint64
}

type parserState uint8

const (
	ground parserState = iota
	esc
	csi
	osc
	oscEscape
	designate
)

type emulator struct {
	size            capture.Size
	main            plane
	alt             plane
	alternate       bool
	state           parserState
	control         []byte
	chars           []byte
	title           string
	autoWrap        bool
	tabs            []bool
	relativeOrigin  bool
	hideCursor      bool
	drawCharset     [2]bool
	selectedCharset int
	pendingCharset  int
	lastRune        rune
}

func Render(view capture.Reader, start capture.Size) (Screen, error) {
	return RenderPreview(view, start, 0)
}

func RenderPreview(view capture.Reader, start capture.Size, history int) (Screen, error) {
	if err := start.Validate(); err != nil {
		return Screen{}, err
	}
	if history < 0 || history > maxScrollback {
		return Screen{}, errors.New("preview scrollback must be between 0 and 256 lines")
	}
	e := newEmulator(start)
	e.main.historyLimit = history
	bounds := view.Bounds()
	screen := Screen{Partial: bounds.First > 1, Through: bounds.Next - 1}
	if err := walk(view, bounds.First, bounds.Next, func(event capture.Event) bool {
		switch event.Kind {
		case capture.Started, capture.Resize:
			e.resize(*event.Size)
		case capture.Output:
			e.feed(event.Data)
		}
		return true
	}); err != nil {
		return Screen{}, err
	}
	active := e.active()
	screen.Rows, screen.Cols = int(e.size.Rows), int(e.size.Cols)
	screen.CursorRow, screen.CursorCol = active.at.row, active.at.col
	screen.Alternate, screen.Title = e.alternate, e.title
	screen.HiddenCursor = e.hideCursor
	screen.Scrollback, screen.ScrollbackDiscarded = e.main.history, e.main.historyGone
	screen.Lines = make([]string, len(active.cells))
	for row, line := range active.cells {
		screen.Lines[row] = lineText(line)
	}
	return screen, nil
}

func newEmulator(size capture.Size) *emulator {
	e := &emulator{autoWrap: true}
	e.resize(size)
	return e
}

func (e *emulator) resize(size capture.Size) {
	if e.size == size {
		return
	}
	rows, cols := int(size.Rows), int(size.Cols)
	e.main.resize(rows, cols)
	e.alt.resize(rows, cols)
	e.resizeTabs(cols)
	e.size = size
}

func (p *plane) resize(rows, cols int) {
	lines := make([][]cell, rows)
	for i := range lines {
		lines[i] = make([]cell, cols)
		if i < len(p.cells) {
			copy(lines[i], p.cells[i])
			if cols < len(p.cells[i]) && p.cells[i][cols].continuation {
				lines[i][cols-1] = cell{}
			}
		}
	}
	p.cells = lines
	p.at = point{min(p.at.row, rows-1), min(p.at.col, cols-1)}
	p.saved = point{min(p.saved.row, rows-1), min(p.saved.col, cols-1)}
	p.top, p.bottom, p.wrapped = 0, rows-1, false
}

func (e *emulator) active() *plane {
	if e.alternate {
		return &e.alt
	}
	return &e.main
}

func (p *plane) lineFeed() {
	p.wrapped = false
	if p.at.row == p.bottom {
		p.scrollUp(1)
	} else {
		p.at.row = min(len(p.cells)-1, p.at.row+1)
	}
}

func (p *plane) reverseLineFeed() {
	p.wrapped = false
	if p.at.row == p.top {
		p.scrollDown(1)
	} else {
		p.at.row = max(0, p.at.row-1)
	}
}

func (p *plane) scrollUp(n int) {
	lines := p.cells[p.top : p.bottom+1]
	n = min(n, len(lines))
	gone := append([][]cell(nil), lines[:n]...)
	if p.top == 0 && p.bottom == len(p.cells)-1 {
		p.retainScrollback(gone)
	}
	copy(lines, lines[n:])
	copy(lines[len(lines)-n:], gone)
	for _, row := range gone {
		clear(row)
	}
}

func (p *plane) scrollDown(n int) {
	lines := p.cells[p.top : p.bottom+1]
	n = min(n, len(lines))
	gone := append([][]cell(nil), lines[len(lines)-n:]...)
	copy(lines[n:], lines)
	copy(lines, gone)
	for _, row := range gone {
		clear(row)
	}
}

func (p *plane) eraseCell(row, col int) {
	line := p.cells[row]
	if line[col].continuation && col > 0 {
		line[col-1] = cell{}
	}
	if col+1 < len(line) && line[col+1].continuation {
		line[col+1] = cell{}
	}
	line[col] = cell{}
}

func (p *plane) eraseLine(first, end int) {
	for col := first; col < end; col++ {
		p.eraseCell(p.at.row, col)
	}
}

func (p *plane) eraseDisplay(mode int) {
	cols := len(p.cells[0])
	switch mode {
	case 0:
		p.eraseLine(p.at.col, cols)
		for row := p.at.row + 1; row < len(p.cells); row++ {
			clear(p.cells[row])
		}
	case 1:
		p.eraseLine(0, p.at.col+1)
		for row := 0; row < p.at.row; row++ {
			clear(p.cells[row])
		}
	case 2:
		for _, row := range p.cells {
			clear(row)
		}
	}
}

func (e *emulator) feed(data []byte) {
	for _, b := range data {
		switch e.state {
		case ground:
			e.feedGround(b)
		case esc:
			e.escape(b)
		case csi:
			if b >= 0x40 && b <= 0x7e {
				e.applyCSI(b, string(e.control))
				e.state = ground
			} else if b == 27 {
				e.state = esc
			} else if len(e.control) < 128 {
				e.control = append(e.control, b)
			} else {
				e.state = ground
			}
		case osc:
			e.feedOSC(b)
		case oscEscape:
			if b == '\\' {
				e.finishOSC()
			} else {
				e.state = osc
				e.feedOSC(b)
			}
		case designate:
			e.drawCharset[e.pendingCharset] = b == '0'
			e.state = ground
			if b == 27 {
				e.state = esc
			}
		}
	}
}

func (e *emulator) feedOSC(b byte) {
	switch b {
	case 7:
		e.finishOSC()
	case 27:
		e.state = oscEscape
	default:
		if len(e.control) < 512 {
			e.control = append(e.control, b)
		}
	}
}

func (e *emulator) finishOSC() {
	name, value, ok := strings.Cut(string(e.control), ";")
	if ok && (name == "0" || name == "2") {
		e.title = strings.ToValidUTF8(value, "�")
	}
	e.state = ground
}

func (e *emulator) feedGround(b byte) {
	if b < utf8.RuneSelf {
		for len(e.chars) != 0 {
			e.put(utf8.RuneError)
			e.chars = e.chars[1:]
		}
		if b < 32 || b == 127 {
			e.execute(b)
		} else {
			e.put(e.lineDrawing(b))
		}
		return
	}
	e.chars = append(e.chars, b)
	for utf8.FullRune(e.chars) {
		r, size := utf8.DecodeRune(e.chars)
		e.put(r)
		e.chars = e.chars[size:]
	}
}

func (e *emulator) execute(b byte) {
	p := e.active()
	switch b {
	case 27:
		e.state = esc
	case '\r':
		p.at.col = 0
		p.wrapped = false
	case '\n', '\v', '\f':
		p.lineFeed()
	case '\b':
		p.at.col = max(0, p.at.col-1)
		p.wrapped = false
	case '\t':
		e.tab(1, 1)
	case 14:
		e.selectedCharset = 1
	case 15:
		e.selectedCharset = 0
	}
}

func (e *emulator) escape(b byte) {
	p := e.active()
	e.state = ground
	switch b {
	case '[':
		e.control = e.control[:0]
		e.state = csi
	case ']':
		e.control = e.control[:0]
		e.state = osc
	case '7':
		p.saved = p.at
	case '8':
		p.at = p.saved
		p.wrapped = false
	case 'D':
		p.lineFeed()
	case 'E':
		p.at.col = 0
		p.lineFeed()
	case 'M':
		p.reverseLineFeed()
	case 'H':
		e.tabs[p.at.col] = true
	case '(', ')':
		e.pendingCharset = int(b - '(')
		e.state = designate
	case 'c':
		fresh := newEmulator(e.size)
		fresh.main.historyLimit = e.main.historyLimit
		*e = *fresh
	case 27:
		e.state = esc
	}
}
