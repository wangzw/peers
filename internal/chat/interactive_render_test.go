package chat

import (
	"context"
	"errors"
	"io"
	"os"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"
)

// renderedEditor returns an editor drawing into a terminal emulator of the
// given size, already started.
func renderedEditor(t *testing.T, width, height int, prompt string) (*editor, *terminalEmulator) {
	t.Helper()
	em := newTerminalEmulator(width, height)
	ed := newEditor(em, prompt)
	ed.setSize(width, height)
	if err := ed.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	return ed, em
}

// byteCountWriter counts the bytes written to it without interpreting them.
type byteCountWriter struct{ n int }

func (w *byteCountWriter) Write(p []byte) (int, error) {
	w.n += len(p)
	return len(p), nil
}

// feedString feeds input to the editor and fails on a write error.
func feedString(t *testing.T, ed *editor, input string) []string {
	t.Helper()
	lines, _, err := ed.feed([]byte(input))
	if err != nil {
		t.Fatalf("feed(%q): %v", input, err)
	}
	return lines
}

// TestRenderLongLineWrapsAndCursorFollows checks that a line wider than the
// terminal is laid out into physical rows and the cursor follows the last
// character.
func TestRenderLongLineWrapsAndCursorFollows(t *testing.T) {
	ed, em := renderedEditor(t, 20, 24, "bob> ")
	feedString(t, ed, "0123456789abcdefghijklmnopqrstuvwxyz")
	feedString(t, ed, "!?")
	want := []string{
		"bob> 0123456789abcde",
		"fghijklmnopqrstuvwxy",
		"z!?",
	}
	if got := em.visibleRows(); !reflect.DeepEqual(got, want) {
		t.Fatalf("screen = %q, want %q", got, want)
	}
	if row, col := em.cursor(); row != 2 || col != 3 {
		t.Fatalf("cursor = (%d,%d), want (2,3)", row, col)
	}
}

// TestRenderMessageAboveLongLine checks that a line written above the block
// leaves no stale rows: the message line is followed by the block.
func TestRenderMessageAboveLongLine(t *testing.T) {
	ed, em := renderedEditor(t, 20, 24, "bob> ")
	feedString(t, ed, "0123456789abcdefghijklmnopqrstuvwxyz")
	feedString(t, ed, "!?")
	if _, err := ed.writeLines([]string{"[12:00:00] bob: hi"}); err != nil {
		t.Fatalf("writeLines: %v", err)
	}
	want := []string{
		"[12:00:00] bob: hi",
		"bob> 0123456789abcde",
		"fghijklmnopqrstuvwxy",
		"z!?",
	}
	if got := em.visibleRows(); !reflect.DeepEqual(got, want) {
		t.Fatalf("screen = %q, want %q", got, want)
	}
	if row, col := em.cursor(); row != 3 || col != 3 {
		t.Fatalf("cursor = (%d,%d), want (3,3)", row, col)
	}
}

// TestRenderTallBlockDoesNotRepeatRows checks that a block taller than the
// screen is drawn as a window containing the cursor, so no row reaches the
// scrollback twice.
func TestRenderTallBlockDoesNotRepeatRows(t *testing.T) {
	ed, em := renderedEditor(t, 80, 5, "bob> ")
	paste := "\x1b[200~line1\nline2\nline3\nline4\nline5\nline6\nline7\nline8\x1b[201~"
	feedString(t, ed, paste)
	feedString(t, ed, "!")
	if len(em.scrollback) != 0 {
		t.Fatalf("scrollback = %q, want empty", em.scrollback)
	}
	seen := map[string]bool{}
	for _, row := range append(append([]string{}, em.scrollback...), em.screen()...) {
		if row == "" {
			continue
		}
		if seen[row] {
			t.Fatalf("row %q appears twice in the scrollback and the screen", row)
		}
		seen[row] = true
	}
	want := []string{"line5", "line6", "line7", "line8!"}
	if got := em.visibleRows(); !reflect.DeepEqual(got, want) {
		t.Fatalf("screen = %q, want %q", got, want)
	}
}

// TestRenderZeroWidthCombiningMark checks that a combining mark takes no
// column, the cursor steps over it with its base, and Backspace removes the
// pair together.
func TestRenderZeroWidthCombiningMark(t *testing.T) {
	ed, em := renderedEditor(t, 80, 24, "> ")
	feedString(t, ed, "éx")
	if got, want := em.visibleRows(), []string{"> éx"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("screen = %q, want %q", got, want)
	}
	if row, col := em.cursor(); row != 0 || col != 4 {
		t.Fatalf("cursor = (%d,%d), want (0,4)", row, col)
	}
	feedString(t, ed, "\x1b[D")
	if row, col := em.cursor(); row != 0 || col != 3 {
		t.Fatalf("cursor after one Left = (%d,%d), want (0,3)", row, col)
	}
	feedString(t, ed, "\x7f")
	if got, want := em.visibleRows(), []string{"> x"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("screen after Backspace = %q, want %q", got, want)
	}
	if row, col := em.cursor(); row != 0 || col != 2 {
		t.Fatalf("cursor after Backspace = (%d,%d), want (0,2)", row, col)
	}
}

// TestRenderZeroWidthClusterMoves checks that Right, Delete, Home and End step
// over a base rune and its combining marks as one unit.
func TestRenderZeroWidthClusterMoves(t *testing.T) {
	ed, em := renderedEditor(t, 80, 24, "> ")
	feedString(t, ed, "éx")
	feedString(t, ed, "\x01")
	if row, col := em.cursor(); row != 0 || col != 2 {
		t.Fatalf("cursor after Home = (%d,%d), want (0,2)", row, col)
	}
	feedString(t, ed, "\x1b[C")
	if row, col := em.cursor(); row != 0 || col != 3 {
		t.Fatalf("cursor after one Right = (%d,%d), want (0,3)", row, col)
	}
	feedString(t, ed, "\x1b[C")
	if row, col := em.cursor(); row != 0 || col != 4 {
		t.Fatalf("cursor after two Rights = (%d,%d), want (0,4)", row, col)
	}
	feedString(t, ed, "\x01\x1b[3~")
	if got, want := em.visibleRows(), []string{"> x"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("screen after Delete = %q, want %q", got, want)
	}
	if row, col := em.cursor(); row != 0 || col != 2 {
		t.Fatalf("cursor after Delete = (%d,%d), want (0,2)", row, col)
	}
	feedString(t, ed, "\x05")
	if row, col := em.cursor(); row != 0 || col != 3 {
		t.Fatalf("cursor after End = (%d,%d), want (0,3)", row, col)
	}
}

// TestRenderFormatRuneEscaped checks that a format character in the input line
// is shown as an escape and takes the columns of its escaped form, rather than
// taking no column.
func TestRenderFormatRuneEscaped(t *testing.T) {
	cases := []struct {
		name   string
		input  string
		want   string
		cursor int
	}{
		{name: "soft hyphen", input: "a" + string(rune(0x00ad)) + "b", want: "> a" + backslash + "xadb", cursor: 8},
		{name: "right-to-left override", input: "a" + string(rune(0x202e)) + "b", want: "> a" + backslash + "u202eb", cursor: 10},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ed, em := renderedEditor(t, 80, 24, "> ")
			feedString(t, ed, tc.input)
			if got := em.visibleRows(); !reflect.DeepEqual(got, []string{tc.want}) {
				t.Fatalf("screen = %q, want %q", got, []string{tc.want})
			}
			if row, col := em.cursor(); row != 0 || col != tc.cursor {
				t.Fatalf("cursor = (%d,%d), want (0,%d)", row, col, tc.cursor)
			}
		})
	}
}

// zeroWidthRunCost feeds a paste of size bytes of combining marks after one
// base rune in readSize-byte reads, checks that the line keeps every rune, and
// returns the bytes the editor wrote while the paste was fed. The bytes written
// exclude the setup before the paste.
func zeroWidthRunCost(t *testing.T, size, readSize int) int {
	t.Helper()

	marks := strings.Repeat(string(rune(0x0301)), size/2)
	paste := "\x1b[200~" + marks + "\x1b[201~"

	w := &byteCountWriter{}
	ed := newEditor(w, "> ")
	ed.setSize(80, 24)
	if err := ed.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	feedString(t, ed, "a")
	writtenBefore := w.n
	for off := 0; off < len(paste); off += readSize {
		end := off + readSize
		if end > len(paste) {
			end = len(paste)
		}
		feedString(t, ed, paste[off:end])
	}
	if got, want := len(ed.line), 1+len(marks); got != want {
		t.Fatalf("the line holds %d bytes, want %d", got, want)
	}
	return w.n - writtenBefore
}

// TestRenderZeroWidthRunBound checks, from the bytes the editor writes rather
// than from wall-clock time, that a long run of zero-width runes draws only a
// bounded number per cell. A redraw that drew the whole run would make the
// bytes written grow with the square of the run, so the test feeds a run twice
// as large and requires the bytes written to stay within three times.
func TestRenderZeroWidthRunBound(t *testing.T) {
	const readSize = 4096
	const small, large = 32 << 10, 64 << 10

	writtenSmall := zeroWidthRunCost(t, small, readSize)
	writtenLarge := zeroWidthRunCost(t, large, readSize)
	if writtenLarge > 3*writtenSmall {
		t.Fatalf("doubling the run from %d to %d bytes multiplied the bytes written by %.2f (%d to %d), want at most 3x so the drawn run stays bounded",
			small, large, float64(writtenLarge)/float64(writtenSmall), writtenSmall, writtenLarge)
	}
	t.Logf("zero-width run of %d bytes wrote %d bytes; of %d bytes wrote %d",
		small, writtenSmall, large, writtenLarge)
}

// TestRenderTallBlockDrawsCursorRow checks that a block taller than the screen
// includes the row the cursor is shown on when the cursor is at the end of a
// full row.
func TestRenderTallBlockDrawsCursorRow(t *testing.T) {
	ed, em := renderedEditor(t, 20, 5, "> ")
	feedString(t, ed, strings.Repeat("a", 18)+strings.Repeat("b", 80))
	feedString(t, ed, strings.Repeat("\x1b[D", 80))
	row, col := em.cursor()
	if row < 0 || row >= len(em.screen()) {
		t.Fatalf("cursor row = %d, outside the screen", row)
	}
	if got, want := em.screen()[row], strings.Repeat("b", 20); got != want {
		t.Fatalf("cursor row = %q, want %q", got, want)
	}
	if col != 0 {
		t.Fatalf("cursor column = %d, want 0", col)
	}
}

// TestRenderPastedNewlineAfterFullRow checks that the positions before and
// after a pasted newline that follows a full row are shown at different cells.
func TestRenderPastedNewlineAfterFullRow(t *testing.T) {
	ed, em := renderedEditor(t, 20, 24, "> ")
	feedString(t, ed, strings.Repeat("a", 18))
	beforeRow, beforeCol := em.cursor()
	feedString(t, ed, "\x1b[200~\n\x1b[201~")
	afterRow, afterCol := em.cursor()
	if beforeRow == afterRow && beforeCol == afterCol {
		t.Fatalf("the positions before and after the newline are both (%d,%d)", beforeRow, beforeCol)
	}
	feedString(t, ed, "a")
	if row, col := em.cursor(); row != afterRow || col != afterCol+1 {
		t.Fatalf("cursor after a = (%d,%d), want (%d,%d)", row, col, afterRow, afterCol+1)
	}
}

// TestRenderResizeAfterCloseWritesNothing checks that a resize delivered after
// the editor has closed leaves the screen and the cursor unchanged.
func TestRenderResizeAfterCloseWritesNothing(t *testing.T) {
	ed, em := renderedEditor(t, 20, 10, "bob> ")
	feedString(t, ed, "hello")
	if err := ed.close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	row, col := em.cursor()
	if col != 0 || row >= len(em.screen()) || em.screen()[row] != "" {
		t.Fatalf("cursor after close = (%d,%d), want column 0 of an empty row", row, col)
	}
	rows := em.visibleRows()
	written := em.writtenBytes()
	if err := ed.resize(10, 5); err != nil {
		t.Fatalf("resize after close: %v", err)
	}
	if got := em.visibleRows(); !reflect.DeepEqual(got, rows) {
		t.Fatalf("screen after resize = %q, want %q", got, rows)
	}
	if r, c := em.cursor(); r != row || c != col {
		t.Fatalf("cursor after resize = (%d,%d), want (%d,%d)", r, c, row, col)
	}
	if got := em.writtenBytes(); got != written {
		t.Fatalf("the editor wrote %d bytes after close", got-written)
	}
}

// TestInteractiveFallsBackTo80Columns checks that a run that cannot read the
// terminal's size lays the line out at 80 columns. The emulator is wider than
// 80 columns, so a fallback other than 80 fails the expectation.
func TestInteractiveFallsBackTo80Columns(t *testing.T) {
	installRawSeam(t)
	oldSize := terminalSize
	terminalSize = func(io.Reader) (int, int, error) { return 0, 0, errors.New("not a terminal") }
	t.Cleanup(func() { terminalSize = oldSize })

	em := newTerminalEmulator(120, 24)
	i := newInteractive(&splitReader{chunks: []string{strings.Repeat("a", 80) + "\x03"}}, em)
	done := make(chan error, 1)
	go func() { done <- i.run(context.Background(), &fakeInteractiveRunner{}) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return within 5s")
	}
	if err := i.close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	want := []string{"> " + strings.Repeat("a", 78), strings.Repeat("a", 2)}
	if got := em.visibleRows(); !reflect.DeepEqual(got, want) {
		t.Fatalf("screen = %q, want %q", got, want)
	}
}

// TestInteractiveResizeSignalAfterCloseWritesNothing checks that a SIGWINCH
// delivered through the seam after the editor has closed leaves the screen and
// the cursor unchanged.
func TestInteractiveResizeSignalAfterCloseWritesNothing(t *testing.T) {
	installRawSeam(t)
	oldSize := terminalSize
	terminalSize = func(io.Reader) (int, int, error) { return 20, 10, nil }
	t.Cleanup(func() { terminalSize = oldSize })
	oldNotify, oldStop := notifyResize, stopResize
	var winch chan<- os.Signal
	notifyResize = func(ch chan<- os.Signal) { winch = ch }
	stopResize = func(chan<- os.Signal) {}
	t.Cleanup(func() { notifyResize, stopResize = oldNotify, oldStop })

	em := newTerminalEmulator(20, 10)
	i := newInteractive(&splitReader{chunks: []string{"hello\x03"}}, em)
	done := make(chan error, 1)
	go func() { done <- i.run(context.Background(), &fakeInteractiveRunner{}) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return within 5s")
	}
	if err := i.close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	row, col := em.cursor()
	if col != 0 || row >= len(em.screen()) || em.screen()[row] != "" {
		t.Fatalf("cursor after close = (%d,%d), want column 0 of an empty row", row, col)
	}
	rows := em.visibleRows()
	written := em.writtenBytes()
	winch <- syscall.SIGWINCH
	time.Sleep(50 * time.Millisecond)
	if got := em.visibleRows(); !reflect.DeepEqual(got, rows) {
		t.Fatalf("screen after the signal = %q, want %q", got, rows)
	}
	if r, c := em.cursor(); r != row || c != col {
		t.Fatalf("cursor after the signal = (%d,%d), want (%d,%d)", r, c, row, col)
	}
	if got := em.writtenBytes(); got != written {
		t.Fatalf("the editor wrote %d bytes after close", got-written)
	}
}

// TestRenderWideRuneCursorColumn checks that a wide rune takes two columns and
// the cursor lands before the rune it moved left over.
func TestRenderWideRuneCursorColumn(t *testing.T) {
	ed, em := renderedEditor(t, 80, 24, "> ")
	feedString(t, ed, "中文字")
	feedString(t, ed, "\x1b[D")
	if got, want := em.visibleRows(), []string{"> 中文字"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("screen = %q, want %q", got, want)
	}
	if row, col := em.cursor(); row != 0 || col != 6 {
		t.Fatalf("cursor = (%d,%d), want (0,6)", row, col)
	}
}

// TestRenderFullRowCursorMovesToNextRow checks that the cursor at the end of a
// full row is moved explicitly to the next row.
func TestRenderFullRowCursorMovesToNextRow(t *testing.T) {
	ed, em := renderedEditor(t, 20, 24, "bob> ")
	feedString(t, ed, "0123456789abcde")
	if row, col := em.cursor(); row != 1 || col != 0 {
		t.Fatalf("cursor = (%d,%d), want (1,0)", row, col)
	}
	feedString(t, ed, "z")
	if row, col := em.cursor(); row != 1 || col != 1 {
		t.Fatalf("cursor = (%d,%d), want (1,1)", row, col)
	}
	if got, want := em.visibleRows(), []string{"bob> 0123456789abcde", "z"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("screen = %q, want %q", got, want)
	}
}

// TestRenderEnteredLineStays checks that an entered line stays on the screen
// and the next prompt is drawn below it.
func TestRenderEnteredLineStays(t *testing.T) {
	ed, em := renderedEditor(t, 80, 24, "bob> ")
	feedString(t, ed, "hello")
	if lines := feedString(t, ed, "\r"); !reflect.DeepEqual(lines, []string{"hello"}) {
		t.Fatalf("entered lines = %q, want %q", lines, []string{"hello"})
	}
	if _, err := ed.writeLines([]string{"Sent to bob"}); err != nil {
		t.Fatalf("writeLines: %v", err)
	}
	want := []string{"bob> hello", "Sent to bob", "bob> "}
	if got := em.visibleRows(); !reflect.DeepEqual(got, want) {
		t.Fatalf("screen = %q, want %q", got, want)
	}
	if row, col := em.cursor(); row != 2 || col != 5 {
		t.Fatalf("cursor = (%d,%d), want (2,5)", row, col)
	}
}

// TestRenderCommandLineStays checks that a command line such as /to stays on
// the screen when the prompt changes after it.
func TestRenderCommandLineStays(t *testing.T) {
	ed, em := renderedEditor(t, 80, 24, "> ")
	if lines := feedString(t, ed, "/to bob\r"); !reflect.DeepEqual(lines, []string{"/to bob"}) {
		t.Fatalf("entered lines = %q, want %q", lines, []string{"/to bob"})
	}
	if err := ed.setPrompt("bob> "); err != nil {
		t.Fatalf("setPrompt: %v", err)
	}
	want := []string{"> /to bob", "bob> "}
	if got := em.visibleRows(); !reflect.DeepEqual(got, want) {
		t.Fatalf("screen = %q, want %q", got, want)
	}
}

// TestRenderEndLeavesCursorOnNewRow checks that every way of ending leaves the
// cursor at column 0 of a new empty row.
func TestRenderEndLeavesCursorOnNewRow(t *testing.T) {
	cases := []struct {
		name     string
		feed     string
		finish   bool
		enter    bool
		wantQuit bool
	}{
		{name: "ctrl-c", feed: "abc\x03", wantQuit: true},
		{name: "ctrl-d on an empty line", feed: "\x04", wantQuit: true},
		{name: "end of input", feed: "abc", finish: true},
		{name: "enter then quit", feed: "abc\r", enter: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ed, em := renderedEditor(t, 80, 24, "bob> ")
			_, quit, err := ed.feed([]byte(tc.feed))
			if err != nil {
				t.Fatalf("feed: %v", err)
			}
			if quit != tc.wantQuit {
				t.Fatalf("quit = %v, want %v", quit, tc.wantQuit)
			}
			if tc.finish {
				if err := ed.finish(); err != nil {
					t.Fatalf("finish: %v", err)
				}
			}
			if err := ed.close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			row, col := em.cursor()
			if col != 0 {
				t.Fatalf("cursor column = %d, want 0", col)
			}
			if row >= len(em.screen()) || em.screen()[row] != "" {
				t.Fatalf("cursor row %d = %q, want empty", row, em.screen()[row])
			}
			for _, line := range em.visibleRows() {
				if strings.Contains(line, "\x1b") {
					t.Fatalf("the screen carries a raw escape: %q", line)
				}
			}
		})
	}
}

// waitFor polls cond until it holds or a short bound passes.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("the condition did not hold within 2s")
}

// TestRenderResizeUsesNewSize checks that the redraw after a resize lays the
// line out at the new width.
func TestRenderResizeUsesNewSize(t *testing.T) {
	ed, em := renderedEditor(t, 40, 24, "bob> ")
	feedString(t, ed, "0123456789abcdef")
	if err := ed.resize(10, 24); err != nil {
		t.Fatalf("resize: %v", err)
	}
	want := []string{"bob> 01234", "56789abcde", "f"}
	if got := em.visibleRows(); !reflect.DeepEqual(got, want) {
		t.Fatalf("screen = %q, want %q", got, want)
	}
	if row, col := em.cursor(); row != 2 || col != 1 {
		t.Fatalf("cursor = (%d,%d), want (2,1)", row, col)
	}
}

// TestInteractiveUsesTerminalSizeSeam checks that a run reads the size through
// the seam and lays its block out at that width.
func TestInteractiveUsesTerminalSizeSeam(t *testing.T) {
	installRawSeam(t)
	oldSize := terminalSize
	terminalSize = func(io.Reader) (int, int, error) { return 10, 5, nil }
	t.Cleanup(func() { terminalSize = oldSize })

	em := newTerminalEmulator(10, 5)
	i := newInteractive(&splitReader{chunks: []string{"/to bob\r0123456789abcdef\x03"}}, em)
	done := make(chan error, 1)
	go func() { done <- i.run(context.Background(), &fakeInteractiveRunner{}) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return within 5s")
	}
	if err := i.close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	want := []string{"> /to bob", "bob> 01234", "56789abcde", "f"}
	if got := em.visibleRows(); !reflect.DeepEqual(got, want) {
		t.Fatalf("screen = %q, want %q", got, want)
	}
	if row, col := em.cursor(); row != 4 || col != 0 {
		t.Fatalf("cursor = (%d,%d), want (4,0)", row, col)
	}
}

// TestInteractiveRedrawsAfterResizeSignal checks that a SIGWINCH rereads the
// size and redraws the block.
func TestInteractiveRedrawsAfterResizeSignal(t *testing.T) {
	oldSize := terminalSize
	size := []int{20, 10}
	terminalSize = func(io.Reader) (int, int, error) { return size[0], size[1], nil }
	t.Cleanup(func() { terminalSize = oldSize })

	em := newTerminalEmulator(20, 10)
	i := newInteractive(strings.NewReader(""), em)
	i.ed.setSize(20, 10)
	if err := i.ed.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	feedString(t, i.ed, "0123456789")

	winch := make(chan os.Signal, 1)
	done := make(chan struct{})
	go i.watchSize(context.Background(), done, winch)
	defer close(done)

	size[0] = 10
	winch <- syscall.SIGWINCH
	waitFor(t, func() bool {
		return reflect.DeepEqual(em.visibleRows(), []string{"> 01234567", "89"})
	})
}

// TestRenderQuitAndCancelLeaveCursorOnNewRow checks the two end paths that run
// through the interactive front end: /quit and a cancelled context.
func TestRenderQuitAndCancelLeaveCursorOnNewRow(t *testing.T) {
	oldSize := terminalSize
	terminalSize = func(io.Reader) (int, int, error) { return 40, 10, nil }
	t.Cleanup(func() { terminalSize = oldSize })

	cases := []struct {
		name   string
		input  string
		cancel bool
	}{
		{name: "quit", input: "/quit\r"},
		{name: "cancelled context", cancel: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			installRawSeam(t)
			em := newTerminalEmulator(40, 10)
			i := newInteractive(&splitReader{chunks: []string{tc.input}}, em)
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- i.run(ctx, &fakeInteractiveRunner{}) }()
			if tc.cancel {
				cancel()
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("serve returned %v", err)
				}
			case <-time.After(5 * time.Second):
				cancel()
				t.Fatal("serve did not return within 5s")
			}
			cancel()
			if err := i.close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			row, col := em.cursor()
			if col != 0 {
				t.Fatalf("cursor column = %d, want 0", col)
			}
			if row >= len(em.screen()) || em.screen()[row] != "" {
				t.Fatalf("cursor row %d = %q, want empty", row, em.screen()[row])
			}
		})
	}
}
