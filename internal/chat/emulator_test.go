package chat

import (
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"golang.org/x/text/width"
)

// wideRune reports whether r takes two columns on the terminal.
func wideRune(r rune) bool {
	switch width.LookupRune(r).Kind() {
	case width.EastAsianWide, width.EastAsianFullwidth:
		return true
	}
	return false
}

// emulatorCellEmpty is a cell never written.
const emulatorCellEmpty = ""

// emulatorWideTail marks the second column of a two-column rune.
const emulatorWideTail = "\x00"

// terminalEmulator replays the bytes a line editor writes and tracks the
// screen, the scrollback and the cursor. It implements xterm's pending-wrap
// rule, the two-column rule for wide runes and scrolling.
type terminalEmulator struct {
	mu sync.Mutex

	width, height int

	cells  [][]string
	filled []int

	row, col int
	pending  bool

	scrollback []string
	written    int

	state int
	seq   []byte
}

const (
	emulatorGround = iota
	emulatorEscape
	emulatorCSI
)

func newTerminalEmulator(width, height int) *terminalEmulator {
	t := &terminalEmulator{width: width, height: height}
	t.clearAll()
	return t
}

func (t *terminalEmulator) clearAll() {
	t.cells = make([][]string, t.height)
	t.filled = make([]int, t.height)
	for i := range t.cells {
		t.cells[i] = make([]string, t.width)
	}
	t.row, t.col = 0, 0
	t.pending = false
}

func (t *terminalEmulator) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.written += len(p)
	for i := 0; i < len(p); {
		switch t.state {
		case emulatorEscape:
			t.state = emulatorGround
			switch p[i] {
			case '[':
				t.state = emulatorCSI
				t.seq = t.seq[:0]
				i++
			case 'O':
				// SS3 takes one following byte; nothing the editor writes
				// uses it.
				i++
				if i < len(p) {
					i++
				}
			default:
				i++
			}
		case emulatorCSI:
			c := p[i]
			i++
			if c >= 0x40 && c <= 0x7e {
				t.csi(string(t.seq), c)
				t.state = emulatorGround
				continue
			}
			t.seq = append(t.seq, c)
		default:
			switch p[i] {
			case 0x1b:
				t.state = emulatorEscape
				i++
			case '\r':
				t.col = 0
				t.pending = false
				i++
			case '\n':
				t.lineFeed()
				i++
			default:
				if p[i] < 0x20 {
					i++
					continue
				}
				r, size := utf8.DecodeRune(p[i:])
				if r == utf8.RuneError && size == 1 {
					r, size = '�', 1
				}
				t.writeRune(r)
				i += size
			}
		}
	}
	return len(p), nil
}

func (t *terminalEmulator) writeRune(r rune) {
	if zeroWidthRune(r) {
		t.combine(r)
		return
	}
	w := 1
	if wideRune(r) {
		w = 2
	}
	if t.pending {
		t.pending = false
		t.lineFeed()
		t.col = 0
	}
	if w == 2 && t.col == t.width-1 {
		t.col = 0
		t.lineFeed()
	}
	t.setCell(t.row, t.col, string(r))
	if w == 2 && t.col+1 < t.width {
		t.setCell(t.row, t.col+1, emulatorWideTail)
	}
	t.col += w
	if t.col >= t.width {
		t.col = t.width - 1
		t.pending = true
	}
}

// combine appends a zero-width rune to the cell before the cursor, as xterm
// does, without moving the cursor.
func (t *terminalEmulator) combine(r rune) {
	row, col := -1, -1
	switch {
	case t.pending:
		row, col = t.row, t.width-1
	case t.col > 0:
		row, col = t.row, t.col-1
	case t.row > 0 && t.filled[t.row-1] > 0:
		row, col = t.row-1, t.filled[t.row-1]-1
	}
	if row < 0 {
		return
	}
	if t.cells[row][col] == emulatorWideTail && col > 0 {
		col--
	}
	t.cells[row][col] += string(r)
}

func (t *terminalEmulator) setCell(row, col int, s string) {
	if row < 0 || row >= t.height || col < 0 || col >= t.width {
		return
	}
	t.cells[row][col] = s
	if col+1 > t.filled[row] {
		t.filled[row] = col + 1
	}
}

func (t *terminalEmulator) lineFeed() {
	t.pending = false
	t.row++
	if t.row >= t.height {
		t.scrollUp()
		t.row = t.height - 1
	}
}

func (t *terminalEmulator) scrollUp() {
	t.scrollback = append(t.scrollback, t.rowString(0))
	copy(t.cells, t.cells[1:])
	copy(t.filled, t.filled[1:])
	t.cells[t.height-1] = make([]string, t.width)
	t.filled[t.height-1] = 0
}

func (t *terminalEmulator) csi(seq string, final byte) {
	private := strings.HasPrefix(seq, "?")
	seq = strings.TrimPrefix(seq, "?")
	var params []int
	for _, part := range strings.Split(seq, ";") {
		if part == "" {
			params = append(params, 0)
			continue
		}
		n, err := strconv.Atoi(part)
		if err != nil {
			return
		}
		params = append(params, n)
	}
	if private {
		return
	}
	param := func(i, def int) int {
		if i < len(params) && params[i] != 0 {
			return params[i]
		}
		return def
	}
	switch final {
	case 'A':
		t.row -= param(0, 1)
		if t.row < 0 {
			t.row = 0
		}
		t.pending = false
	case 'B':
		t.row += param(0, 1)
		if t.row >= t.height {
			t.row = t.height - 1
		}
		t.pending = false
	case 'C':
		t.col += param(0, 1)
		if t.col >= t.width {
			t.col = t.width - 1
		}
		t.pending = false
	case 'D':
		t.col -= param(0, 1)
		if t.col < 0 {
			t.col = 0
		}
		t.pending = false
	case 'J':
		t.eraseDisplay(param(0, 0))
	case 'K':
		t.eraseLine(param(0, 0))
	}
}

func (t *terminalEmulator) eraseDisplay(mode int) {
	switch mode {
	case 0:
		t.eraseLine(0)
		for r := t.row + 1; r < t.height; r++ {
			t.clearRow(r)
		}
	case 1:
		t.eraseLine(1)
		for r := 0; r < t.row; r++ {
			t.clearRow(r)
		}
	case 2:
		t.clearAll()
	}
}

func (t *terminalEmulator) eraseLine(mode int) {
	switch mode {
	case 0:
		for c := t.col; c < t.width; c++ {
			t.cells[t.row][c] = emulatorCellEmpty
		}
		if t.filled[t.row] > t.col {
			t.filled[t.row] = t.col
		}
	case 1:
		for c := 0; c <= t.col && c < t.width; c++ {
			t.cells[t.row][c] = emulatorCellEmpty
		}
	case 2:
		t.clearRow(t.row)
	}
}

func (t *terminalEmulator) clearRow(r int) {
	for c := range t.cells[r] {
		t.cells[r][c] = emulatorCellEmpty
	}
	t.filled[r] = 0
}

func (t *terminalEmulator) rowString(r int) string {
	var b strings.Builder
	for c := 0; c < t.filled[r]; c++ {
		switch t.cells[r][c] {
		case emulatorWideTail:
		case emulatorCellEmpty:
			b.WriteByte(' ')
		default:
			b.WriteString(t.cells[r][c])
		}
	}
	return b.String()
}

// screen returns every screen row, with trailing blank columns removed except
// that a written space is kept.
func (t *terminalEmulator) screen() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.screenLocked()
}

func (t *terminalEmulator) screenLocked() []string {
	rows := make([]string, t.height)
	for r := range rows {
		rows[r] = t.rowString(r)
	}
	return rows
}

// visibleRows returns the screen rows up to the last non-empty one.
func (t *terminalEmulator) visibleRows() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	rows := t.screenLocked()
	last := -1
	for r, row := range rows {
		if row != "" {
			last = r
		}
	}
	return rows[:last+1]
}

// cursor returns the cursor's row and column.
func (t *terminalEmulator) cursor() (row, col int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.row, t.col
}

// writtenBytes returns the number of bytes replayed.
func (t *terminalEmulator) writtenBytes() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.written
}
