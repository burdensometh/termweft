package replay

import (
	"strconv"
	"strings"
	"unicode"
)

type parameters struct {
	args    []int
	private bool
}

func parseParameters(text string) (parameters, bool) {
	p := parameters{}
	if strings.HasPrefix(text, "?") {
		text = text[1:]
		p.private = true
	}
	for _, part := range strings.Split(text, ";") {
		value := 0
		if part != "" {
			number, err := strconv.Atoi(part)
			if err != nil || number < 0 || number > 10000 {
				return parameters{}, false
			}
			value = number
		}
		p.args = append(p.args, value)
	}
	return p, true
}

func (p parameters) get(at, fallback int) int {
	if at >= len(p.args) || p.args[at] == 0 {
		return fallback
	}
	return p.args[at]
}

func (e *emulator) applyCSI(command byte, text string) {
	args, ok := parseParameters(text)
	if !ok {
		return
	}
	if args.private {
		if command == 'h' || command == 'l' {
			e.applyPrivate(args, command == 'h')
		}
		return
	}
	p := e.active()
	n := args.get(0, 1)
	rows, cols := int(e.size.Rows), int(e.size.Cols)
	top, bottom := e.rowBounds()
	switch command {
	case 'A':
		p.at.row = max(top, p.at.row-n)
	case 'B', 'e':
		p.at.row = min(bottom, p.at.row+n)
	case 'C', 'a':
		p.at.col = min(cols-1, p.at.col+n)
	case 'D':
		p.at.col = max(0, p.at.col-n)
	case 'E':
		p.at = point{row: min(bottom, p.at.row+n)}
	case 'F':
		p.at = point{row: max(top, p.at.row-n)}
	case 'G', '`':
		p.at.col = min(cols-1, n-1)
	case 'd':
		e.position(n-1, p.at.col)
	case 'H', 'f':
		e.position(n-1, args.get(1, 1)-1)
	case 'J':
		if args.get(0, 0) == 3 {
			p.historyGone += uint64(len(p.history))
			p.history = p.history[:0]
		} else {
			p.eraseDisplay(args.get(0, 0))
		}
	case 'I':
		e.tab(1, n)
	case 'Z':
		e.tab(-1, n)
	case 'g':
		switch args.get(0, 0) {
		case 0:
			e.tabs[p.at.col] = false
		case 3:
			clear(e.tabs)
		}
	case 'b':
		if e.lastRune != 0 {
			for range min(n, 1000) {
				e.put(e.lastRune)
			}
		}
		return
	case 'K':
		switch args.get(0, 0) {
		case 0:
			p.eraseLine(p.at.col, cols)
		case 1:
			p.eraseLine(0, p.at.col+1)
		case 2:
			p.eraseLine(0, cols)
		}
	case 'X':
		p.eraseLine(p.at.col, min(cols, p.at.col+n))
	case 'P', '@':
		p.shiftLine(command == '@', n)
	case 'L', 'M':
		p.shiftRows(command == 'L', n)
	case 'S':
		p.scrollUp(n)
	case 'T':
		p.scrollDown(n)
	case 'r':
		first := n - 1
		last := args.get(1, rows) - 1
		if first < last && last < rows {
			p.top, p.bottom = first, last
			e.home()
		}
	case 's':
		p.saved = p.at
	case 'u':
		p.at = p.saved
	default:
		return
	}
	p.wrapped = false
}

func (e *emulator) applyPrivate(args parameters, on bool) {
	for _, option := range args.args {
		switch option {
		case 6:
			e.relativeOrigin = on
			e.home()
		case 7:
			e.autoWrap = on
		case 25:
			e.hideCursor = !on
		case 47, 1047, 1049:
			if on && !e.alternate && option != 47 {
				e.alt = plane{}
				e.alt.resize(int(e.size.Rows), int(e.size.Cols))
			}
			e.alternate = on
		}
	}
}

func (p *plane) shiftLine(right bool, n int) {
	row := p.cells[p.at.row]
	start := p.at.col
	n = min(n, len(row)-start)
	if row[start].continuation {
		p.eraseCell(p.at.row, start)
	}
	if right {
		if row[len(row)-n].continuation {
			p.eraseCell(p.at.row, len(row)-n)
		}
		copy(row[start+n:], row[start:])
		clear(row[start : start+n])
	} else {
		if start+n < len(row) && row[start+n].continuation {
			p.eraseCell(p.at.row, start+n)
		}
		copy(row[start:], row[start+n:])
		clear(row[len(row)-n:])
	}
}

func (p *plane) shiftRows(down bool, n int) {
	if p.at.row < p.top || p.at.row > p.bottom {
		return
	}
	top := p.top
	p.top = p.at.row
	if down {
		p.scrollDown(n)
	} else {
		p.scrollUp(n)
	}
	p.top = top
}

func (e *emulator) put(r rune) {
	p := e.active()
	width := runeWidth(r)
	cols := int(e.size.Cols)
	if width == 0 {
		col := p.at.col - 1
		if p.wrapped {
			col = p.at.col
		}
		if col >= 0 && p.cells[p.at.row][col].continuation {
			col--
		}
		if col >= 0 && p.cells[p.at.row][col].text != "" {
			p.cells[p.at.row][col].text += string(r)
		}
		return
	}
	e.lastRune = r
	if p.wrapped || (width == 2 && cols > 1 && p.at.col == cols-1) {
		if e.autoWrap {
			p.at.col = 0
			p.lineFeed()
		} else {
			p.wrapped = false
		}
	}
	if width > cols-p.at.col {
		width = 1
	}
	row, col := p.at.row, p.at.col
	p.eraseCell(row, col)
	if width == 2 {
		p.eraseCell(row, col+1)
		p.cells[row][col+1].continuation = true
	}
	p.cells[row][col].text = string(r)
	if col+width == cols {
		p.at.col = cols - 1
		p.wrapped = e.autoWrap
	} else {
		p.at.col += width
	}
}

func runeWidth(r rune) int {
	if unicode.Is(unicode.Mn, r) || unicode.Is(unicode.Me, r) ||
		r == 0x200d || r == 0xfe0f {
		return 0
	}
	// Width ranges cover the common East Asian and emoji cells used by
	// the display preview. Recorded bytes retain all Unicode detail.
	if r >= 0x1100 && (r <= 0x115f || r == 0x2329 || r == 0x232a ||
		r >= 0x2e80 && r <= 0xa4cf || r >= 0xac00 && r <= 0xd7a3 ||
		r >= 0xf900 && r <= 0xfaff || r >= 0xfe10 && r <= 0xfe6f ||
		r >= 0xff00 && r <= 0xff60 || r >= 0xffe0 && r <= 0xffe6 ||
		r >= 0x1f300 && r <= 0x1faff || r >= 0x20000 && r <= 0x3fffd) {
		return 2
	}
	return 1
}
