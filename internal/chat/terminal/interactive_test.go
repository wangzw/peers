package terminal

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"golang.org/x/term"
	"golang.org/x/text/width"

	"github.com/wangzw/peers/internal/chat"
	"github.com/wangzw/peers/pkg/peers/envelope"
)

// safeBuffer is a bytes.Buffer that the line editor's escaped read goroutine
// and the test goroutine can use together.
type safeBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// outputLines returns the lines a buffer holds, with the line editor's CRLF
// endings normalised.
func outputLines(buf *safeBuffer) []string {
	text := strings.ReplaceAll(buf.String(), "\r\n", "\n")
	return strings.Split(strings.TrimSuffix(text, "\n"), "\n")
}

// installRawSeam replaces the raw-mode seam for one test with no-ops.
func installRawSeam(t *testing.T) {
	t.Helper()
	oldMake, oldRestore := terminalMakeRaw, terminalRestore
	terminalMakeRaw = func(io.Reader) (*term.State, error) { return &term.State{}, nil }
	terminalRestore = func(io.Reader, *term.State) error { return nil }
	t.Cleanup(func() {
		terminalMakeRaw = oldMake
		terminalRestore = oldRestore
	})
}

// fakeInteractiveRunner records the operations the interactive front end asks
// the engine to perform.
type fakeInteractiveRunner struct {
	ops []chat.Op
}

func (f *fakeInteractiveRunner) Do(_ context.Context, op chat.Op) {
	f.ops = append(f.ops, op)
}

func (f *fakeInteractiveRunner) Output(fn func() error) error { return fn() }

// runInteractive runs the interactive interface over a pipe with input and
// returns the operations it asked the engine to perform and what it wrote.
func runInteractive(t *testing.T, input string) (ops []chat.Op, out *safeBuffer, err error) {
	t.Helper()
	installRawSeam(t)
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	out = &safeBuffer{}
	i := newInteractive(reader, out)
	s := &fakeInteractiveRunner{}
	done := make(chan error, 1)
	go func() { done <- i.run(context.Background(), s) }()
	go func() {
		_, _ = writer.WriteString(input)
		_ = writer.Close()
	}()
	select {
	case err = <-done:
	case <-time.After(5 * time.Second):
		_ = reader.Close()
		_ = writer.Close()
		t.Fatal("serve did not return within 5s")
	}
	_ = reader.Close()
	if closeErr := i.Close(); err == nil {
		err = closeErr
	}
	ops = s.ops
	return ops, out, err
}

func TestInteractiveInputs(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  []chat.Op
	}{
		{
			name:  "text sends to the current recipient",
			input: "/to worker@hostB\rhello there\r\x04",
			want:  []chat.Op{{Kind: chat.OpSend, To: "worker@hostB", Text: "hello there"}},
		},
		{
			name:  "double slash sends one slash",
			input: "/to worker@hostB\r//not a command\r\x04",
			want:  []chat.Op{{Kind: chat.OpSend, To: "worker@hostB", Text: "/not a command"}},
		},
		{
			name:  "msg keeps the current recipient",
			input: "/to worker@hostB\r/msg other@hostB one time\rplain\r\x04",
			want: []chat.Op{
				{Kind: chat.OpSend, To: "other@hostB", Text: "one time"},
				{Kind: chat.OpSend, To: "worker@hostB", Text: "plain"},
			},
		},
		{
			name:  "join a topic",
			input: "/join t1\r\x04",
			want:  []chat.Op{{Kind: chat.OpJoin, Topic: "t1"}},
		},
		{
			name:  "join the default topics",
			input: "/join\r\x04",
			want:  []chat.Op{{Kind: chat.OpJoin}},
		},
		{
			name:  "join a public topic with a description",
			input: "/join t2 --public a shared topic\r\x04",
			want:  []chat.Op{{Kind: chat.OpJoin, Topic: "t2", Public: true, Description: "a shared topic"}},
		},
		{
			name:  "join a public topic without a description",
			input: "/join t2 --public\r\x04",
			want:  []chat.Op{{Kind: chat.OpJoin, Topic: "t2", Public: true}},
		},
		{
			name:  "join the default topics publicly",
			input: "/join --public\r\x04",
			want:  []chat.Op{{Kind: chat.OpJoin, Public: true}},
		},
		{
			name:  "leave a topic",
			input: "/leave t1\r\x04",
			want:  []chat.Op{{Kind: chat.OpLeave, Topic: "t1"}},
		},
		{
			name:  "leave the default topics",
			input: "/leave\r\x04",
			want:  []chat.Op{{Kind: chat.OpLeave}},
		},
		{
			name:  "agents lists without filters",
			input: "/agents\r\x04",
			want:  []chat.Op{{Kind: chat.OpListAgents}},
		},
		{
			name:  "agents lists with filters",
			input: "/agents --topic t --broker b --name n\r\x04",
			want:  []chat.Op{{Kind: chat.OpListAgents, FilterTopic: "t", FilterBroker: "b", FilterName: "n"}},
		},
		{
			name:  "topics lists the topics",
			input: "/topics\r\x04",
			want:  []chat.Op{{Kind: chat.OpListTopics}},
		},
		{
			name:  "an empty line performs nothing",
			input: "\r\x04",
			want:  nil,
		},
		{
			name:  "help is local",
			input: "/help\r\x04",
			want:  nil,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ops, _, err := runInteractive(t, tc.input)
			if err != nil {
				t.Fatalf("serve returned %v", err)
			}
			if !reflect.DeepEqual(ops, tc.want) {
				t.Fatalf("operations = %#v, want %#v", ops, tc.want)
			}
		})
	}
}

func TestInteractiveSendWithoutRecipient(t *testing.T) {
	ops, out, err := runInteractive(t, "hello\r\x04")
	if err != nil {
		t.Fatalf("serve returned %v", err)
	}
	if len(ops) != 0 {
		t.Fatalf("operations = %#v, want none", ops)
	}
	if !strings.Contains(out.String(), "No recipient set; use /to <address>") {
		t.Fatalf("output %q does not carry the error line", out.String())
	}
}

func TestInteractiveUnknownCommand(t *testing.T) {
	ops, out, err := runInteractive(t, "/bogus\r\x04")
	if err != nil {
		t.Fatalf("serve returned %v", err)
	}
	if len(ops) != 0 {
		t.Fatalf("operations = %#v, want none", ops)
	}
	if !strings.Contains(out.String(), "Unknown command: /bogus") {
		t.Fatalf("output %q does not carry the error line", out.String())
	}
}

func TestInteractiveHelp(t *testing.T) {
	_, out, err := runInteractive(t, "/help\r\x04")
	if err != nil {
		t.Fatalf("serve returned %v", err)
	}
	for _, input := range []string{"/to <address>", "/msg <address> <text>", "/join", "/leave", "/agents", "/topics",
		"/sendfile <address> <path> [<note>]", "/accept <offer>", "/decline <offer>", "/cancel <offer>", "/files", "/quit"} {
		if !strings.Contains(out.String(), input) {
			t.Fatalf("help output %q does not list %q", out.String(), input)
		}
	}
}

func TestInteractivePasteIsOneMessage(t *testing.T) {
	ops, _, err := runInteractive(t, "/to bob\r\x1b[200~one\ntwo\x1b[201~ edited\r\x04")
	if err != nil {
		t.Fatalf("serve returned %v", err)
	}
	want := []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "one\ntwo edited"}}
	if !reflect.DeepEqual(ops, want) {
		t.Fatalf("operations = %#v, want %#v", ops, want)
	}
}

// TestInteractiveTypedThenPastedIsOneMessage checks that a paste beginning
// after typed text joins that text instead of splitting into several sends.
func TestInteractiveTypedThenPastedIsOneMessage(t *testing.T) {
	ops, _, err := runInteractive(t, "/to bob\rhi \x1b[200~one\ntwo\x1b[201~\r\x04")
	if err != nil {
		t.Fatalf("serve returned %v", err)
	}
	want := []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "hi one\ntwo"}}
	if !reflect.DeepEqual(ops, want) {
		t.Fatalf("operations = %#v, want %#v", ops, want)
	}
	t.Logf("operations = %#v", ops)
}

// TestInteractivePasteKeepsTabAndLineBreak checks that a paste reaches a
// message with its tab and line break intact.
func TestInteractivePasteKeepsTabAndLineBreak(t *testing.T) {
	ops, _, err := runInteractive(t, "/to bob\r\x1b[200~a\tb\nc\x1b[201~\r\x04")
	if err != nil {
		t.Fatalf("serve returned %v", err)
	}
	want := []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "a\tb\nc"}}
	if !reflect.DeepEqual(ops, want) {
		t.Fatalf("operations = %#v, want %#v", ops, want)
	}
}

// TestInteractivePasteKeepsLongText checks that a paste is not truncated at
// the line editor's typed-line limit.
func TestInteractivePasteKeepsLongText(t *testing.T) {
	text := strings.Repeat("x", 5000)
	ops, _, err := runInteractive(t, "/to bob\r\x1b[200~"+text+"\x1b[201~\r\x04")
	if err != nil {
		t.Fatalf("serve returned %v", err)
	}
	want := []chat.Op{{Kind: chat.OpSend, To: "bob", Text: text}}
	if !reflect.DeepEqual(ops, want) {
		t.Fatalf("operations = %#v, want one send of %d characters", ops, len(text))
	}
}

// TestInteractivePasteKeepsControlC checks that a control character inside a
// paste enters the message instead of ending the program.
func TestInteractivePasteKeepsControlC(t *testing.T) {
	ops, _, err := runInteractive(t, "/to bob\r\x1b[200~a\x03b\x1b[201~\rnext\r\x04")
	if err != nil {
		t.Fatalf("serve returned %v", err)
	}
	want := []chat.Op{
		{Kind: chat.OpSend, To: "bob", Text: "a\x03b"},
		{Kind: chat.OpSend, To: "bob", Text: "next"},
	}
	if !reflect.DeepEqual(ops, want) {
		t.Fatalf("operations = %#v, want %#v", ops, want)
	}
}

// TestInteractiveKeepsPrivateUseCharacter checks that the character the paste
// handling once used as its placeholder stays the user's text, typed or
// pasted.
func TestInteractiveKeepsPrivateUseCharacter(t *testing.T) {
	cases := []struct {
		name  string
		input string
	}{
		{name: "typed", input: "/to bob\rxy\r\x04"},
		{name: "pasted", input: "/to bob\r\x1b[200~xy\x1b[201~\r\x04"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ops, _, err := runInteractive(t, tc.input)
			if err != nil {
				t.Fatalf("serve returned %v", err)
			}
			want := []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "xy"}}
			if !reflect.DeepEqual(ops, want) {
				t.Fatalf("operations = %#v, want %#v", ops, want)
			}
		})
	}
}

// TestInteractivePastesKeepTheirText checks that two pastes keep their own
// line breaks: a line break ending one paste must not swallow the line break
// beginning the next.
func TestInteractivePastesKeepTheirText(t *testing.T) {
	ops, _, err := runInteractive(t,
		"/to bob\r\x1b[200~a\r\x1b[201~\r\x1b[200~\nb\x1b[201~\r\x04")
	if err != nil {
		t.Fatalf("serve returned %v", err)
	}
	want := []chat.Op{
		{Kind: chat.OpSend, To: "bob", Text: "a\n"},
		{Kind: chat.OpSend, To: "bob", Text: "\nb"},
	}
	if !reflect.DeepEqual(ops, want) {
		t.Fatalf("operations = %#v, want %#v", ops, want)
	}
}

// TestInteractiveAltEnterKeepsThePasteWhole checks that a typed Alt+Enter,
// whose bytes the line editor takes as one unknown key, leaves the break
// queue aligned: the paste after it is still sent whole and the next typed
// line is a separate message.
func TestInteractiveAltEnterKeepsThePasteWhole(t *testing.T) {
	ops, _, err := runInteractive(t, "/to bob\rhi\x1b\rx\r\x1b[200~a\nb\x1b[201~\rc\r\x04")
	if err != nil {
		t.Fatalf("serve returned %v", err)
	}
	want := []chat.Op{
		{Kind: chat.OpSend, To: "bob", Text: "hi"},
		{Kind: chat.OpSend, To: "bob", Text: "a\nb"},
		{Kind: chat.OpSend, To: "bob", Text: "c"},
	}
	if !reflect.DeepEqual(ops, want) {
		t.Fatalf("operations = %#v, want %#v", ops, want)
	}
}

// TestInteractiveEscapeThenPasteKeepsThePaste checks that a stray ESC before a
// pasted block does not hide the paste start marker: the tab and the control
// character stay in the message instead of becoming line-editor input.
func TestInteractiveEscapeThenPasteKeepsThePaste(t *testing.T) {
	ops, _, err := runInteractive(t, "/to bob\r\x1b\x1b[200~a\tb\x03c\x1b[201~\r\x04")
	if err != nil {
		t.Fatalf("serve returned %v", err)
	}
	want := []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "a\tb\x03c"}}
	if !reflect.DeepEqual(ops, want) {
		t.Fatalf("operations = %#v, want %#v", ops, want)
	}
}

// TestInteractiveBareEscapeInPasteEndsThePaste checks that an ESC just before
// a paste's end marker neither keeps the paste open nor loses the end marker:
// the message is sent and Ctrl-C after it ends the program.
func TestInteractiveBareEscapeInPasteEndsThePaste(t *testing.T) {
	ops, _, err := runInteractive(t, "/to bob\r\x1b[200~a\x1b\x1b[201~\r\x03next\r\x04")
	if err != nil {
		t.Fatalf("serve returned %v, want nil", err)
	}
	want := []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "a�"}}
	if !reflect.DeepEqual(ops, want) {
		t.Fatalf("operations = %#v, want %#v", ops, want)
	}
}

// TestInteractiveStrayEscapeDoesNotHang checks that an ESC followed by more
// bytes than the line editor buffers, none of them ending the key sequence,
// neither hangs the program nor keeps Ctrl-C from ending it.
func TestInteractiveStrayEscapeDoesNotHang(t *testing.T) {
	run := strings.Repeat("中", 100) // 300 bytes, none an ASCII letter or '~'
	ops, _, err := runInteractive(t, "/to bob\r\x1b"+run+"\x03")
	if err != nil {
		t.Fatalf("serve returned %v, want nil", err)
	}
	if len(ops) != 0 {
		t.Fatalf("operations = %#v, want none", ops)
	}
}

// TestInteractiveEscapePrefixBeforePaste checks that a stray escape sequence
// before a paste start marker does not split the paste or let a control
// character inside it end the program.
func TestInteractiveEscapePrefixBeforePaste(t *testing.T) {
	for _, tc := range []struct {
		name   string
		prefix string
	}{
		{name: "carriage return", prefix: "\x1b\r"},
		{name: "delete", prefix: "\x1b\x7f"},
		{name: "digit", prefix: "\x1b1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops, _, err := runInteractive(t,
				"/to bob\rhi"+tc.prefix+"\x1b[200~a\nb\x1b[201~\r\x04")
			if err != nil {
				t.Fatalf("serve returned %v", err)
			}
			want := []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "hia\nb"}}
			if !reflect.DeepEqual(ops, want) {
				t.Fatalf("operations = %#v, want %#v", ops, want)
			}
		})
	}

	t.Run("control c inside the paste", func(t *testing.T) {
		ops, _, err := runInteractive(t,
			"/to bob\r\x1b\r\x1b[200~a\x03b\x1b[201~\r\x04")
		if err != nil {
			t.Fatalf("serve returned %v", err)
		}
		want := []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "a\x03b"}}
		if !reflect.DeepEqual(ops, want) {
			t.Fatalf("operations = %#v, want %#v", ops, want)
		}
	})
}

// splitReader returns one chunk per Read, so that a marker or a key sequence
// can be split across read boundaries.
type splitReader struct{ chunks []string }

func (c *splitReader) Read(b []byte) (int, error) {
	if len(c.chunks) == 0 {
		return 0, io.EOF
	}
	n := copy(b, c.chunks[0])
	c.chunks[0] = c.chunks[0][n:]
	if c.chunks[0] == "" {
		c.chunks = c.chunks[1:]
	}
	return n, nil
}

// runChunkedInteractive runs the interactive interface over a reader that
// returns one chunk per read.
func runChunkedInteractive(t *testing.T, chunks []string) (ops []chat.Op, out *safeBuffer, err error) {
	t.Helper()
	installRawSeam(t)
	out = &safeBuffer{}
	i := newInteractive(&splitReader{chunks: chunks}, out)
	s := &fakeInteractiveRunner{}
	done := make(chan error, 1)
	go func() { done <- i.run(context.Background(), s) }()
	select {
	case err = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return within 5s")
	}
	if closeErr := i.Close(); err == nil {
		err = closeErr
	}
	return s.ops, out, err
}

// TestInteractivePasteMarkerSplitAtBoundary checks that a paste end marker
// split across reads at the reader's old 64-byte escape bound still ends the
// paste, so the message is sent and the following input is read.
func TestInteractivePasteMarkerSplitAtBoundary(t *testing.T) {
	body := "\x1b" + strings.Repeat("1", 62)

	t.Run("the next line is sent", func(t *testing.T) {
		chunks := []string{
			"/to bob\r\x1b[200~" + body + "\x1b[201",
			"~\rnext\r\x04",
		}
		ops, _, err := runChunkedInteractive(t, chunks)
		if err != nil {
			t.Fatalf("serve returned %v", err)
		}
		want := []chat.Op{
			{Kind: chat.OpSend, To: "bob", Text: "�" + strings.Repeat("1", 62)},
			{Kind: chat.OpSend, To: "bob", Text: "next"},
		}
		if !reflect.DeepEqual(ops, want) {
			t.Fatalf("operations = %#v, want %#v", ops, want)
		}
	})

	t.Run("ctrl-c still ends the program", func(t *testing.T) {
		chunks := []string{
			"/to bob\r\x1b[200~" + body + "\x1b[201",
			"~\r\x03next\r\x04",
		}
		ops, _, err := runChunkedInteractive(t, chunks)
		if err != nil {
			t.Fatalf("serve returned %v", err)
		}
		want := []chat.Op{
			{Kind: chat.OpSend, To: "bob", Text: "�" + strings.Repeat("1", 62)},
		}
		if !reflect.DeepEqual(ops, want) {
			t.Fatalf("operations = %#v, want %#v", ops, want)
		}
	})
}

func TestInteractiveEndsOnCtrlDAndCtrlC(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input string
	}{
		{name: "ctrl-d", input: "\x04"},
		{name: "ctrl-c", input: "\x03"},
		{name: "end of input", input: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := runInteractive(t, tc.input); err != nil {
				t.Fatalf("serve returned %v, want nil", err)
			}
		})
	}
}

func TestInteractiveQuit(t *testing.T) {
	if _, _, err := runInteractive(t, "/quit\r"); err != nil {
		t.Fatalf("serve returned %v, want nil", err)
	}
}

func TestInteractiveUsageErrors(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  string
	}{
		{name: "to without an address", input: "/to\r\x04", want: "Usage: /to <address>"},
		{name: "to with two addresses", input: "/to a b\r\x04", want: "Usage: /to <address>"},
		{name: "msg without text", input: "/msg a\r\x04", want: "Usage: /msg <address> <text>"},
		{name: "msg without arguments", input: "/msg\r\x04", want: "Usage: /msg <address> <text>"},
		{name: "join with an unknown argument", input: "/join t --bogus\r\x04", want: "Usage: /join [<topic>] [--public [<description>]]"},
		{name: "leave with two topics", input: "/leave a b\r\x04", want: "Usage: /leave [<topic>]"},
		{name: "agents with a flag and no value", input: "/agents --topic\r\x04", want: "Usage: /agents [--topic <t>] [--broker <b>] [--name <n>]"},
		{name: "agents with an unknown flag", input: "/agents --bogus x\r\x04", want: "Usage: /agents [--topic <t>] [--broker <b>] [--name <n>]"},
		{name: "topics with an argument", input: "/topics extra\r\x04", want: "Usage: /topics"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ops, out, err := runInteractive(t, tc.input)
			if err != nil {
				t.Fatalf("serve returned %v", err)
			}
			if len(ops) != 0 {
				t.Fatalf("operations = %#v, want none", ops)
			}
			if !strings.Contains(out.String(), tc.want) {
				t.Fatalf("output %q does not carry %q", out.String(), tc.want)
			}
		})
	}
}

func TestInteractiveStopsOnContextEnd(t *testing.T) {
	installRawSeam(t)
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	i := newInteractive(reader, &safeBuffer{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- i.Serve(ctx, &chat.Engine{}) }()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve returned %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return within 5s")
	}
	_ = writer.Close()
	_ = reader.Close()
	if err := i.Close(); err != nil {
		t.Fatalf("close returned %v", err)
	}
}

func TestInteractiveServeOnAReader(t *testing.T) {
	installRawSeam(t)
	i := newInteractive(strings.NewReader(""), &safeBuffer{})
	if err := i.Serve(context.Background(), &chat.Engine{}); err != nil {
		t.Fatalf("serve returned %v, want nil", err)
	}
}

func TestInteractiveCloseWithoutRawMode(t *testing.T) {
	i, _ := newDirectInteractive()
	if err := i.Close(); err != nil {
		t.Fatalf("close returned %v, want nil", err)
	}
}

// blockingErrorReader reports that a read started and blocks until the test
// releases it, then returns err. Closing a pipe's read end cannot fail a read
// this way: a close does not interrupt a read already blocked on it, so the
// failure would depend on whether the close or the read ran first.
type blockingErrorReader struct {
	reading chan struct{}
	release chan struct{}
	err     error
}

func (r *blockingErrorReader) Read([]byte) (int, error) {
	select {
	case r.reading <- struct{}{}:
	default:
	}
	<-r.release
	return 0, r.err
}

func TestInteractiveReturnsReadError(t *testing.T) {
	installRawSeam(t)
	entered := make(chan struct{})
	terminalMakeRaw = func(io.Reader) (*term.State, error) {
		close(entered)
		return &term.State{}, nil
	}
	wantErr := errors.New("input failed")
	reader := &blockingErrorReader{
		reading: make(chan struct{}, 1),
		release: make(chan struct{}),
		err:     wantErr,
	}
	i := newInteractive(reader, &safeBuffer{})
	done := make(chan error, 1)
	go func() { done <- i.Serve(context.Background(), &chat.Engine{}) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not start within 5s")
	}
	select {
	case <-reader.reading:
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not read within 5s")
	}
	close(reader.release)
	select {
	case err := <-done:
		if !errors.Is(err, wantErr) {
			t.Fatalf("serve returned %v, want the read error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return within 5s")
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("output failed") }

func TestInteractiveReturnsOutputError(t *testing.T) {
	installRawSeam(t)
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	i := newInteractive(reader, failingWriter{})
	done := make(chan error, 1)
	go func() { done <- i.Serve(context.Background(), &chat.Engine{}) }()
	if _, err := writer.WriteString("/help\r"); err != nil {
		t.Fatalf("write input: %v", err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("serve returned nil, want the output error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return within 5s")
	}
	_ = writer.Close()
	_ = reader.Close()
}

func TestInteractiveRawModeFailure(t *testing.T) {
	installRawSeam(t)
	terminalMakeRaw = func(io.Reader) (*term.State, error) { return nil, errors.New("no terminal") }
	i := newInteractive(strings.NewReader(""), &safeBuffer{})
	if err := i.Serve(context.Background(), &chat.Engine{}); err == nil {
		t.Fatal("serve returned nil, want the raw-mode error")
	}
}

func TestInteractiveRawMode(t *testing.T) {
	oldMake, oldRestore := terminalMakeRaw, terminalRestore
	t.Cleanup(func() {
		terminalMakeRaw = oldMake
		terminalRestore = oldRestore
	})
	var made, restored bool
	var madeIn, restoredIn io.Reader
	terminalMakeRaw = func(in io.Reader) (*term.State, error) {
		made, madeIn = true, in
		return &term.State{}, nil
	}
	terminalRestore = func(in io.Reader, _ *term.State) error {
		restored, restoredIn = true, in
		return nil
	}

	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	_ = writer.Close()
	i := newInteractive(reader, &safeBuffer{})
	done := make(chan error, 1)
	go func() { done <- i.Serve(context.Background(), &chat.Engine{}) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve returned %v", err)
		}
	case <-time.After(5 * time.Second):
		_ = reader.Close()
		t.Fatal("serve did not return within 5s")
	}
	_ = reader.Close()
	if !made {
		t.Fatal("serve did not put the terminal in raw mode")
	}
	if err := i.Close(); err != nil {
		t.Fatalf("close returned %v", err)
	}
	if !restored || restoredIn != madeIn {
		t.Fatalf("close restored the input %v (called %v), want the input raw mode was set on %v", restoredIn, restored, madeIn)
	}
}

func newDirectInteractive() (*interactive, *safeBuffer) {
	out := &safeBuffer{}
	i := newInteractive(strings.NewReader(""), out)
	i.ed.render = false
	return i, out
}

func TestInteractiveOutputLines(t *testing.T) {
	at := time.Date(2026, 12, 3, 14, 5, 6, 0, time.Local)

	t.Run("arriving message", func(t *testing.T) {
		i, out := newDirectInteractive()
		if _, err := i.Message("alice@hostA", "hi\nthere", at); err != nil {
			t.Fatalf("message: %v", err)
		}
		want := []string{"[14:05:06] alice@hostA: hi", "  there"}
		if got := outputLines(out); !reflect.DeepEqual(got, want) {
			t.Fatalf("lines = %q, want %q", got, want)
		}
	})

	t.Run("send result", func(t *testing.T) {
		i, out := newDirectInteractive()
		if err := i.Result(chat.Result{Kind: chat.OpSend, OK: true, To: "bob@hostB"}); err != nil {
			t.Fatalf("result: %v", err)
		}
		if got, want := outputLines(out), []string{"Sent to bob@hostB"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("lines = %q, want %q", got, want)
		}
	})

	t.Run("join result", func(t *testing.T) {
		i, out := newDirectInteractive()
		if err := i.Result(chat.Result{Kind: chat.OpJoin, OK: true, Topics: []string{"a", "b"}}); err != nil {
			t.Fatalf("result: %v", err)
		}
		if got, want := outputLines(out), []string{"Topics: a, b"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("lines = %q, want %q", got, want)
		}
	})

	t.Run("leave result with no topics left", func(t *testing.T) {
		i, out := newDirectInteractive()
		if err := i.Result(chat.Result{Kind: chat.OpLeave, OK: true}); err != nil {
			t.Fatalf("result: %v", err)
		}
		if got, want := outputLines(out), []string{"Topics: "}; !reflect.DeepEqual(got, want) {
			t.Fatalf("lines = %q, want %q", got, want)
		}
	})

	t.Run("agents result", func(t *testing.T) {
		i, out := newDirectInteractive()
		err := i.Result(chat.Result{
			Kind: chat.OpListAgents,
			OK:   true,
			Self: "me@hostA",
			Agents: []chat.AgentInfo{
				{Address: "a@hostB", Status: "idle", SharedTopics: []string{"t1", "t2"}},
				{Address: "b@hostB", Status: "busy"},
			},
		})
		if err != nil {
			t.Fatalf("result: %v", err)
		}
		want := []string{"You: me@hostA", "a@hostB (idle): t1, t2", "b@hostB (busy)"}
		if got := outputLines(out); !reflect.DeepEqual(got, want) {
			t.Fatalf("lines = %q, want %q", got, want)
		}
	})

	t.Run("topics result", func(t *testing.T) {
		i, out := newDirectInteractive()
		err := i.Result(chat.Result{
			Kind:   chat.OpListTopics,
			OK:     true,
			Joined: []string{"t1", "t2"},
			Public: []chat.PublicTopic{{Name: "p", Description: "a public topic"}, {Name: "q"}},
		})
		if err != nil {
			t.Fatalf("result: %v", err)
		}
		want := []string{"Joined: t1, t2", "Public: p: a public topic", "Public: q"}
		if got := outputLines(out); !reflect.DeepEqual(got, want) {
			t.Fatalf("lines = %q, want %q", got, want)
		}
	})

	t.Run("registration state", func(t *testing.T) {
		i, out := newDirectInteractive()
		if err := i.State(chat.RunState{Reason: "connecting to the Broker"}); err != nil {
			t.Fatalf("state: %v", err)
		}
		if got := out.String(); got != "" {
			t.Fatalf("the first connecting state wrote %q, want nothing", got)
		}
		if err := i.State(chat.RunState{Reason: "connecting to the Broker"}); err != nil {
			t.Fatalf("state: %v", err)
		}
		if err := i.State(chat.RunState{Reason: "connecting to the Broker"}); err != nil {
			t.Fatalf("state: %v", err)
		}
		if err := i.State(chat.RunState{Registered: true, Address: "alice@hostA"}); err != nil {
			t.Fatalf("state: %v", err)
		}
		want := []string{"Not registered: connecting to the Broker; retrying", "Registered as alice@hostA"}
		if got := outputLines(out); !reflect.DeepEqual(got, want) {
			t.Fatalf("lines = %q, want %q", got, want)
		}
	})

	t.Run("refusal retry does not report the generic connecting state", func(t *testing.T) {
		i, out := newDirectInteractive()
		for _, state := range []chat.RunState{
			{Reason: "connecting to the Broker"},
			{Reason: "bad name", Refused: true},
			{Reason: "connecting to the Broker"},
			{Reason: "bad name", Refused: true},
			{Registered: true, Address: "alice@hostA"},
		} {
			if err := i.State(state); err != nil {
				t.Fatalf("state(%+v): %v", state, err)
			}
		}
		want := []string{"Not registered: bad name; retrying", "Registered as alice@hostA"}
		if got := outputLines(out); !reflect.DeepEqual(got, want) {
			t.Fatalf("lines = %q, want %q", got, want)
		}
	})

	t.Run("file command result", func(t *testing.T) {
		i, out := newDirectInteractive()
		if err := i.Result(chat.Result{Kind: chat.OpAcceptFile, OK: true, Message: "Accepted offer 1; receiving into /r."}); err != nil {
			t.Fatalf("result: %v", err)
		}
		if got, want := outputLines(out), []string{"Accepted offer 1; receiving into /r."}; !reflect.DeepEqual(got, want) {
			t.Fatalf("lines = %q, want %q", got, want)
		}
	})

	t.Run("files result quotes each field from the other side", func(t *testing.T) {
		i, out := newDirectInteractive()
		long := strings.Repeat("n", envelope.MaxNoticeFieldBytes)
		peer := "bob\nhost" + string(rune(0x202E))
		name := "evil\nname" + string(rune(0x202E))
		reason := "declined\nwhy" + string(rune(0x202E))
		err := i.Result(chat.Result{
			Kind: chat.OpListTransfers,
			OK:   true,
			Incoming: []chat.TransferInfo{
				{OfferID: "o1", Peer: peer, Name: name, Size: 5, State: "completed",
					Reason: reason, LocalPath: "/recv/file.txt"},
			},
			Outgoing: []chat.TransferInfo{
				{OfferID: "o2", Peer: "c@hostC", Name: long, Size: 900_000, Delivery: "channel", State: "offered"},
			},
		})
		if err != nil {
			t.Fatalf("result: %v", err)
		}
		quote := func(s string) string { return envelope.QuoteUntrustedMax(s, envelope.MaxNoticeFieldBytes) }
		want := []string{
			"incoming " + escapeText("o1") + " " + quote(peer) + " " + quote(name) + " 5 bytes completed " +
				quote(reason) + " -> " + escapeText("/recv/file.txt"),
			"outgoing " + escapeText("o2") + " " + quote("c@hostC") + " " + quote(long) + " 900000 bytes offered",
		}
		if got := outputLines(out); !reflect.DeepEqual(got, want) {
			t.Fatalf("lines = %q, want %q", got, want)
		}
		if strings.ContainsRune(strings.Join(want, "\n"), 0x202E) {
			t.Fatal("a line carries a raw U+202E")
		}
	})

	t.Run("no transfers", func(t *testing.T) {
		i, out := newDirectInteractive()
		if err := i.Result(chat.Result{Kind: chat.OpListTransfers, OK: true}); err != nil {
			t.Fatalf("result: %v", err)
		}
		if got, want := outputLines(out), []string{"No transfers."}; !reflect.DeepEqual(got, want) {
			t.Fatalf("lines = %q, want %q", got, want)
		}
	})

	t.Run("notice stays on its two lines", func(t *testing.T) {
		i, out := newDirectInteractive()
		name := "evil\nname" + string(rune(0x202E)) + ".txt"
		notice := "file transfer: the other agent offers a file; the JSON object below gives the offer.\n" +
			`{"event":"offered","peer":"bob@hostB","name":` + envelope.QuoteUntrusted(name) + `}`
		if _, err := i.Message(envelope.FileNoticeSender, notice, at); err != nil {
			t.Fatalf("message: %v", err)
		}
		lines := outputLines(out)
		if len(lines) != 2 {
			t.Fatalf("lines = %q, want the fixed line and the JSON object", lines)
		}
		if !strings.HasPrefix(lines[1], "  {") {
			t.Fatalf("second line = %q, want the indented JSON object", lines[1])
		}
		if !strings.Contains(lines[1], "u000a") || !strings.Contains(lines[1], "u202e") {
			t.Fatalf("JSON line %q does not quote the name", lines[1])
		}
		if strings.ContainsRune(strings.Join(lines, "\n"), 0x202E) {
			t.Fatal("the notice carries a raw U+202E")
		}
	})

	t.Run("unknown kind writes nothing", func(t *testing.T) {
		i, out := newDirectInteractive()
		if err := i.Result(chat.Result{OK: true, Kind: chat.OpKind(99)}); err != nil {
			t.Fatalf("result: %v", err)
		}
		if got := out.String(); got != "" {
			t.Fatalf("result wrote %q, want nothing", got)
		}
	})

	t.Run("warning", func(t *testing.T) {
		i, out := newDirectInteractive()
		if err := i.Warning(`cannot append to the message record of chat session "alice": boom`); err != nil {
			t.Fatalf("warning: %v", err)
		}
		want := []string{`Warning: cannot append to the message record of chat session "alice": boom`}
		if got := outputLines(out); !reflect.DeepEqual(got, want) {
			t.Fatalf("lines = %q, want %q", got, want)
		}
	})

	t.Run("no topic", func(t *testing.T) {
		i, out := newDirectInteractive()
		if err := i.NoTopic(nil); err != nil {
			t.Fatalf("noTopic: %v", err)
		}
		want := []string{"In no topic: no other agent can see this session; join one with /join <topic>"}
		if got := outputLines(out); !reflect.DeepEqual(got, want) {
			t.Fatalf("lines = %q, want %q", got, want)
		}
	})

	t.Run("no topic with default topics", func(t *testing.T) {
		i, out := newDirectInteractive()
		if err := i.NoTopic([]string{"d1"}); err != nil {
			t.Fatalf("noTopic: %v", err)
		}
		want := []string{"In no topic: no other agent can see this session; join one with /join <topic>, or the default topic with /join"}
		if got := outputLines(out); !reflect.DeepEqual(got, want) {
			t.Fatalf("lines = %q, want %q", got, want)
		}
	})
}

func TestInteractiveErrorForms(t *testing.T) {
	messages := []string{
		"Not sent: the agent is not registered with the Broker: connecting to the Broker (code: not_registered)",
		"Delivery unknown: the send timed out (code: delivery_unknown)",
		"Join failed: the agent is not registered with the Broker: connecting to the Broker (code: not_registered)",
		"Leave failed: the Broker refused the topic (code: permission_denied)",
		"List agents failed: the agent is not registered with the Broker: connecting to the Broker (code: not_registered)",
		"List topics failed: the agent is not registered with the Broker: connecting to the Broker (code: not_registered)",
	}
	for _, message := range messages {
		t.Run(message[:strings.Index(message, ":")], func(t *testing.T) {
			i, out := newDirectInteractive()
			if err := i.Result(chat.Result{OK: false, Code: "code", Message: message}); err != nil {
				t.Fatalf("result: %v", err)
			}
			if got, want := outputLines(out), []string{message}; !reflect.DeepEqual(got, want) {
				t.Fatalf("lines = %q, want %q", got, want)
			}
		})
	}
}

func TestInteractiveEscapingCannotForgeLines(t *testing.T) {
	i, out := newDirectInteractive()
	from := "bad\x1b[2J@hostA"
	text := "line one\r[00:00:00] fake@host: forged\n[00:00:00] fake too"
	if _, err := i.Message(from, text, time.Date(2026, 12, 3, 14, 5, 6, 0, time.Local)); err != nil {
		t.Fatalf("message: %v", err)
	}
	lines := outputLines(out)
	if len(lines) != 2 {
		t.Fatalf("lines = %q, want two lines", lines)
	}
	if !strings.HasPrefix(lines[0], "[14:05:06] bad") {
		t.Fatalf("first line = %q, want the time and sender prefix", lines[0])
	}
	if strings.Contains(strings.Join(lines, "\n"), "\x1b") {
		t.Fatalf("output %q carries a raw escape byte", lines)
	}
	if !strings.HasPrefix(lines[1], "  ") {
		t.Fatalf("continuation line %q is not indented by two spaces", lines[1])
	}
	if !strings.Contains(lines[0], `\x0d`) {
		t.Fatalf("first line %q did not escape the carriage return", lines[0])
	}
}

func TestInteractiveReplay(t *testing.T) {
	at := func(second int) time.Time {
		return time.Date(2026, 12, 3, 10, 0, second, 0, time.Local)
	}
	i, out := newDirectInteractive()
	if err := i.Started("alice", "7c9e6679-7425-40de-944b-e07fc1f90ae7", false); err != nil {
		t.Fatalf("started: %v", err)
	}
	err := i.Replay([]chat.Record{
		{At: at(0), Dir: chat.DirIn, Peer: "bob@hostB", Text: "hi\nthere"},
		{At: at(1), Dir: chat.DirOut, Peer: "bob@hostB", Text: "hello", Result: chat.ResultSent},
		{At: at(2), Dir: chat.DirOut, Peer: "bob@hostB", Text: "bye", Result: chat.ResultNotSent, Error: "Not sent"},
	}, false)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	want := []string{
		"[2026-12-03 10:00:00] bob@hostB: hi",
		"  there",
		"[2026-12-03 10:00:01] to bob@hostB: hello (sent)",
		"[2026-12-03 10:00:02] to bob@hostB: bye (not_sent)",
		"-- resumed chat session alice (7c9e6679-7425-40de-944b-e07fc1f90ae7) --",
	}
	if got := outputLines(out); !reflect.DeepEqual(got, want) {
		t.Fatalf("lines = %q, want %q", got, want)
	}
}

func TestInteractiveReplayTorn(t *testing.T) {
	i, out := newDirectInteractive()
	if err := i.Started("alice", "id-1", false); err != nil {
		t.Fatalf("started: %v", err)
	}
	if err := i.Replay(nil, true); err != nil {
		t.Fatalf("replay: %v", err)
	}
	want := []string{
		`Warning: the message record of chat session "alice" has an unreadable line that was skipped`,
		"-- resumed chat session alice (id-1) --",
	}
	if got := outputLines(out); !reflect.DeepEqual(got, want) {
		t.Fatalf("lines = %q, want %q", got, want)
	}
}

func TestInteractiveReplayCreated(t *testing.T) {
	i, out := newDirectInteractive()
	if err := i.Started("alice", "id-1", true); err != nil {
		t.Fatalf("started: %v", err)
	}
	if err := i.Replay(nil, false); err != nil {
		t.Fatalf("replay: %v", err)
	}
	if got := out.String(); got != "" {
		t.Fatalf("a created session replayed %q, want nothing", got)
	}
}

// runEditor runs the interactive interface over chunks of input and returns the
// operations it asked the engine to perform, its line editor and the error
// that ended the run.
func runEditor(t *testing.T, chunks []string) (ops []chat.Op, ed *editor, err error) {
	t.Helper()
	installRawSeam(t)
	i := newInteractive(&splitReader{chunks: chunks}, &safeBuffer{})
	s := &fakeInteractiveRunner{}
	done := make(chan error, 1)
	go func() { done <- i.run(context.Background(), s) }()
	select {
	case err = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not return within 10s")
	}
	if closeErr := i.Close(); err == nil {
		err = closeErr
	}
	return s.ops, i.ed, err
}

// everySplit returns every two-read split position of input.
func everySplit(input string) []int {
	positions := make([]int, 0, len(input)+1)
	for i := 0; i <= len(input); i++ {
		positions = append(positions, i)
	}
	return positions
}

// namedSplit returns split positions at the boundaries of the paste markers in
// input, so that a large input is split without one run per byte.
func namedSplit(input string) []int {
	set := map[int]bool{0: true, 1: true, len(input) - 1: true, len(input): true}
	for _, marker := range []string{pasteStart, pasteEnd} {
		for at := 0; ; {
			index := strings.Index(input[at:], marker)
			if index < 0 {
				break
			}
			start := at + index
			for i := 0; i <= len(marker); i++ {
				set[start+i] = true
			}
			at = start + len(marker)
		}
	}
	set[len(input)/2] = true
	positions := make([]int, 0, len(set))
	for at := range set {
		if at >= 0 && at <= len(input) {
			positions = append(positions, at)
		}
	}
	sort.Ints(positions)
	return positions
}

// splitPositions returns the positions at which one table input is split into
// reads: every position for a short input, and the marker boundaries and the
// middle for a long paste.
func splitPositions(input string) []int {
	if len(input) <= 512 {
		return everySplit(input)
	}
	return namedSplit(input)
}

// TestInteractiveEditorByteLevel feeds the editor table inputs, split into two
// reads at every position, and checks the operations sent and the line left on
// screen.
func TestInteractiveEditorByteLevel(t *testing.T) {
	cases := []struct {
		name       string
		input      string
		wantOps    []chat.Op
		wantScreen []string
	}{
		{
			name:       "text sent",
			input:      "/to bob\rhello\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "hello"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "backspace",
			input:      "/to bob\rabc\x7f\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "ab"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "backspace at the start",
			input:      "/to bob\r\x7fabc\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "abc"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "delete forward",
			input:      "/to bob\rabc\x1b[D\x1b[D\x1b[3~\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "ac"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "left and right",
			input:      "/to bob\rabc\x1b[D\x1b[DX\x1b[CY\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "aXbYc"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "ss3 left and right",
			input:      "/to bob\rabc\x1bOD\x1bODX\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "aXbc"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "home csi letter",
			input:      "/to bob\rabc\x1b[HX\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "Xabc"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "home csi one",
			input:      "/to bob\rabc\x1b[1~X\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "Xabc"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "home csi seven",
			input:      "/to bob\rabc\x1b[7~X\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "Xabc"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "home ss3",
			input:      "/to bob\rabc\x1bOHX\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "Xabc"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "end csi letter",
			input:      "/to bob\rabc\x1b[D\x1b[D\x1b[FX\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "abcX"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "end csi four",
			input:      "/to bob\rabc\x1b[D\x1b[D\x1b[4~X\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "abcX"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "end csi eight",
			input:      "/to bob\rabc\x1b[D\x1b[D\x1b[8~X\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "abcX"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "end ss3",
			input:      "/to bob\rabc\x1b[D\x1b[D\x1bOFX\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "abcX"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "ctrl a and ctrl e",
			input:      "/to bob\rabc\x01X\x05Y\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "XabcY"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "ctrl u",
			input:      "/to bob\rabc\x15new\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "new"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "unknown escape ignored",
			input:      "/to bob\rabc\x1b[99~d\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "abcd"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "tab kept",
			input:      "/to bob\ra\tb\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "a\tb"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "ctrl d on a non-empty line is ignored",
			input:      "/to bob\rabc\x04d\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "abcd"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "ctrl c sends nothing",
			input:      "/to bob\rabc\x03",
			wantOps:    nil,
			wantScreen: []string{"bob> abc"},
		},
		{
			name:       "multi-line paste shown over several rows",
			input:      "/to bob\rab\x1b[200~c\nd\x1b[201~",
			wantOps:    nil,
			wantScreen: []string{"bob> abc", "d"},
		},
		{
			name:       "enter sends the multi-line line",
			input:      "/to bob\rab\x1b[200~c\nd\x1b[201~\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "abc\nd"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "backspace crosses a pasted newline",
			input:      "/to bob\rab\x1b[200~c\nd\x1b[201~\x7f\x7f",
			wantOps:    nil,
			wantScreen: []string{"bob> abc"},
		},
		{
			name:       "left crosses a pasted newline",
			input:      "/to bob\rab\x1b[200~c\nd\x1b[201~\x1b[D\x1b[DX",
			wantOps:    nil,
			wantScreen: []string{"bob> abcX", "d"},
		},
		{
			name:       "carriage return in a paste is a line break",
			input:      "/to bob\rab\x1b[200~c\rd\x1b[201~\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "abc\nd"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "carriage return and line feed in a paste is one line break",
			input:      "/to bob\rab\x1b[200~c\r\nd\x1b[201~\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "abc\nd"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "control c in a paste is data",
			input:      "/to bob\rab\x1b[200~c\x03d\x1b[201~\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "abc\x03d"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "bare escape in a paste is replaced",
			input:      "/to bob\rab\x1b[200~c\x1b\x1b[201~\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "abc�"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "stray escape before a paste",
			input:      "/to bob\rhi\x1b\r\x1b[200~a\nb\x1b[201~\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "hia\nb"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "delete before a paste",
			input:      "/to bob\rhi\x1b\x7f\x1b[200~a\nb\x1b[201~\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "hia\nb"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "digit before a paste",
			input:      "/to bob\rhi\x1b1\x1b[200~a\nb\x1b[201~\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "hia\nb"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "control c in a paste after a stray escape",
			input:      "/to bob\r\x1b\r\x1b[200~a\x03b\x1b[201~\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "a\x03b"}},
			wantScreen: []string{"bob> "},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, at := range splitPositions(tc.input) {
				ops, ed, err := runEditor(t, []string{tc.input[:at], tc.input[at:]})
				if err != nil {
					t.Fatalf("split at %d: serve returned %v", at, err)
				}
				if !reflect.DeepEqual(ops, tc.wantOps) {
					t.Fatalf("split at %d: operations = %#v, want %#v", at, ops, tc.wantOps)
				}
				if got := ed.screen(); !reflect.DeepEqual(got, tc.wantScreen) {
					t.Fatalf("split at %d: screen = %q, want %q", at, got, tc.wantScreen)
				}
			}
		})
	}
}

// TestInteractiveEditorMultiReadSplits feeds the paste markers and an escape
// sequence one byte per read, so that every marker and sequence is split
// across several reads.
func TestInteractiveEditorMultiReadSplits(t *testing.T) {
	cases := []struct {
		name       string
		input      string
		wantOps    []chat.Op
		wantScreen []string
	}{
		{
			name:       "paste",
			input:      "/to bob\rab\x1b[200~c\nd\x1b[201~\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "abc\nd"}},
			wantScreen: []string{"bob> "},
		},
		{
			name:       "end marker only",
			input:      "/to bob\rab\x1b[200~c\x1b[201~",
			wantOps:    nil,
			wantScreen: []string{"bob> abc"},
		},
		{
			name:       "escape before a paste",
			input:      "/to bob\rhi\x1b\r1\x1b[200~a\x03b\x1b[201~\r",
			wantOps:    []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "hia\x03b"}},
			wantScreen: []string{"bob> "},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			chunks := make([]string, len(tc.input))
			for i := range tc.input {
				chunks[i] = tc.input[i : i+1]
			}
			ops, ed, err := runEditor(t, chunks)
			if err != nil {
				t.Fatalf("serve returned %v", err)
			}
			if !reflect.DeepEqual(ops, tc.wantOps) {
				t.Fatalf("operations = %#v, want %#v", ops, tc.wantOps)
			}
			if got := ed.screen(); !reflect.DeepEqual(got, tc.wantScreen) {
				t.Fatalf("screen = %q, want %q", got, tc.wantScreen)
			}
		})
	}
}

// TestInteractiveEditorLongPastes checks that a long paste reaches the message
// whole, with the input split at the marker boundaries.
func TestInteractiveEditorLongPastes(t *testing.T) {
	for _, size := range []int{5000, 100 * 1024} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			text := strings.Repeat("x", size)
			input := "/to bob\r\x1b[200~" + text + "\x1b[201~\r"
			for _, at := range namedSplit(input) {
				ops, _, err := runEditor(t, []string{input[:at], input[at:]})
				if err != nil {
					t.Fatalf("split at %d: serve returned %v", at, err)
				}
				want := []chat.Op{{Kind: chat.OpSend, To: "bob", Text: text}}
				if !reflect.DeepEqual(ops, want) {
					t.Fatalf("split at %d: operations = %#v, want one send of %d characters", at, ops, size)
				}
			}
		})
	}
}

// TestInteractiveEditorEscapeBound checks that an escape sequence longer than
// the parser's bound is cut without hanging, and that Ctrl-C still ends the
// program.
func TestInteractiveEditorEscapeBound(t *testing.T) {
	input := "/to bob\rabc\x1b" + strings.Repeat("1", escapeBound+20) + "\x03"
	ops, ed, err := runEditor(t, []string{input})
	if err != nil {
		t.Fatalf("serve returned %v", err)
	}
	if len(ops) != 0 {
		t.Fatalf("operations = %#v, want none", ops)
	}
	if got := ed.screen(); !reflect.DeepEqual(got, []string{"bob> abc" + strings.Repeat("1", 21)}) {
		t.Fatalf("screen = %q, want the bytes after the bound inserted", got)
	}
}

// TestInteractiveDroppedTopicWarning checks that the interactive interface
// shows a topic the Broker definitely refuses to rejoin with the Broker's
// text, escaped.
func TestInteractiveDroppedTopicWarning(t *testing.T) {
	tests := []struct {
		name    string
		message string
		want    string
	}{
		{
			name:    "plain text",
			message: "unknown topic",
			want:    `Warning: chat session "alice" left topic "t1" because the Broker refused to rejoin it: unknown topic (code: invalid_argument)`,
		},
		{
			name:    "control character",
			message: "unknown\x1btopic",
			want:    `Warning: chat session "alice" left topic "t1" because the Broker refused to rejoin it: unknown\x1btopic (code: invalid_argument)`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			out := &safeBuffer{}
			front := newInteractive(strings.NewReader(""), out)
			front.ed.render = false
			text := `chat session "alice" left topic "t1" because the Broker refused to rejoin it: ` +
				tc.message + ` (code: invalid_argument)`
			if err := front.Warning(text); err != nil {
				t.Fatalf("Warning: %v", err)
			}
			if got := outputLines(out); len(got) != 1 || got[0] != tc.want {
				t.Fatalf("lines = %q, want %q", got, tc.want)
			}
		})
	}
}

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

// pasteCost feeds a paste of size bytes with a line break every 40 bytes to a
// fresh editor in readSize-byte reads and reports the bytes written while the
// paste is fed, the insertions into the line, how many reads were needed, and
// what the paste allocated. The bytes written exclude the setup before the
// paste.
func pasteCost(t *testing.T, size, readSize int) (written, inserts, reads int, allocated int64) {
	t.Helper()

	var payload strings.Builder
	for n := 0; n < size; n++ {
		if n%40 == 39 {
			payload.WriteByte('\n')
		} else {
			payload.WriteByte('x')
		}
	}
	data := payload.String()
	const header = "/to bob\r\x1b[200~"
	const tail = "\x1b[201~\r"

	w := &byteCountWriter{}
	ed := newEditor(w, "bob> ")
	ed.setSize(80, 24)
	if err := ed.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	if _, _, err := ed.feed([]byte(header)); err != nil {
		t.Fatalf("feed header: %v", err)
	}

	before := ed.inserts
	writtenBefore := w.n
	runtime.GC()
	var statsBefore runtime.MemStats
	runtime.ReadMemStats(&statsBefore)
	for off := 0; off < len(data); off += readSize {
		end := off + readSize
		if end > len(data) {
			end = len(data)
		}
		if _, _, err := ed.feed([]byte(data[off:end])); err != nil {
			t.Fatalf("feed at %d: %v", off, err)
		}
		reads++
	}
	if _, _, err := ed.feed([]byte(tail)); err != nil {
		t.Fatalf("feed tail: %v", err)
	}
	runtime.GC()
	var statsAfter runtime.MemStats
	runtime.ReadMemStats(&statsAfter)
	return w.n - writtenBefore, ed.inserts - before, reads, int64(statsAfter.TotalAlloc - statsBefore.TotalAlloc)
}

// TestRenderPasteCost checks, from counts the editor produces rather than from
// wall-clock time, that a large paste is inserted once per read, so the
// insertions do not grow with the number of line breaks; that its allocation
// stays bounded; and that the drawn window bounds what one redraw writes. A
// redraw that wrote the whole line would make the bytes written grow with the
// square of the paste, so the test feeds a paste twice as large and requires
// the bytes written to stay within three times. It is not parallel: the
// allocation measurement would see another test's allocations.
func TestRenderPasteCost(t *testing.T) {
	const readSize = 4096
	const small, large = 32 << 10, 64 << 10

	writtenSmall, insertsSmall, readsSmall, allocatedSmall := pasteCost(t, small, readSize)
	writtenLarge, insertsLarge, readsLarge, allocatedLarge := pasteCost(t, large, readSize)

	for _, run := range []struct {
		name      string
		size      int
		written   int
		inserts   int
		reads     int
		allocated int64
	}{
		{"small", small, writtenSmall, insertsSmall, readsSmall, allocatedSmall},
		{"large", large, writtenLarge, insertsLarge, readsLarge, allocatedLarge},
	} {
		if run.inserts > run.reads {
			t.Fatalf("the editor inserted into the line %d times for a %d-byte paste fed in %d reads", run.inserts, run.size, run.reads)
		}
		if run.allocated > 1024*int64(run.size) {
			t.Fatalf("the %d-byte paste allocated %d bytes, want at most %d", run.size, run.allocated, 1024*int64(run.size))
		}
	}
	if writtenLarge > 3*writtenSmall {
		t.Fatalf("doubling the paste from %d to %d bytes multiplied the bytes written by %.2f (%d to %d), want at most 3x so the cost stays linear in the length",
			small, large, float64(writtenLarge)/float64(writtenSmall), writtenSmall, writtenLarge)
	}
	t.Logf("paste of %d bytes wrote %d bytes; of %d bytes wrote %d; insertions %d/%d in %d/%d reads; allocated %d/%d (race %v)",
		small, writtenSmall, large, writtenLarge, insertsSmall, insertsLarge, readsSmall, readsLarge, allocatedSmall, allocatedLarge, raceEnabled)
}

// TestInteractiveEditorParserStops checks the escape scanner's stop
// conditions: Ctrl-C and Ctrl-D still act inside a stray escape sequence, and
// an SS3 sequence leaves a following ESC or control key to be read again.
func TestInteractiveEditorParserStops(t *testing.T) {
	cases := []struct {
		name    string
		input   string
		wantOps []chat.Op
	}{
		{
			name:    "ctrl-c ends a stray escape sequence",
			input:   "/to bob\r\x1b123\x03next\r",
			wantOps: nil,
		},
		{
			name:    "ctrl-c after an incomplete ss3",
			input:   "/to bob\r\x1bO\x03next\r",
			wantOps: nil,
		},
		{
			name:    "ctrl-d on the empty line ends",
			input:   "/to bob\r\x1b12\x04x\rhi\r",
			wantOps: nil,
		},
		{
			name:    "an escape after an incomplete ss3 starts a paste",
			input:   "/to bob\r\x1bO\x1b[200~a\x03b\x1b[201~\r",
			wantOps: []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "a\x03b"}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, at := range everySplit(tc.input) {
				ops, _, err := runEditor(t, []string{tc.input[:at], tc.input[at:]})
				if err != nil {
					t.Fatalf("split at %d: serve returned %v", at, err)
				}
				if !reflect.DeepEqual(ops, tc.wantOps) {
					t.Fatalf("split at %d: operations = %#v, want %#v", at, ops, tc.wantOps)
				}
			}
		})
	}
}

// TestInteractiveEditorValidUTF8 checks that every line the editor sends is
// valid UTF-8, with invalid bytes replaced by U+FFFD inside and outside a
// paste, and that a non-letter third byte after an SS3 prefix is typed text.
func TestInteractiveEditorValidUTF8(t *testing.T) {
	t.Run("a multibyte rune after an incomplete ss3", func(t *testing.T) {
		ops, _, err := runEditor(t, []string{"/to bob\r\x1bO", "中", "\r"})
		if err != nil {
			t.Fatalf("serve returned %v", err)
		}
		want := []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "中"}}
		if !reflect.DeepEqual(ops, want) {
			t.Fatalf("operations = %#v, want %#v", ops, want)
		}
	})

	t.Run("a rune run after an escape byte", func(t *testing.T) {
		text := strings.Repeat("你", 21)
		input := "/to bob\r\x1b1" + text + "\r"
		for _, at := range everySplit(input) {
			ops, _, err := runEditor(t, []string{input[:at], input[at:]})
			if err != nil {
				t.Fatalf("split at %d: serve returned %v", at, err)
			}
			want := []chat.Op{{Kind: chat.OpSend, To: "bob", Text: text}}
			if !reflect.DeepEqual(ops, want) {
				t.Fatalf("split at %d: operations = %#v, want %#v", at, ops, want)
			}
		}
	})

	t.Run("an invalid byte outside a paste", func(t *testing.T) {
		input := "/to bob\r\xff\r"
		for _, at := range everySplit(input) {
			ops, _, err := runEditor(t, []string{input[:at], input[at:]})
			if err != nil {
				t.Fatalf("split at %d: serve returned %v", at, err)
			}
			want := []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "�"}}
			if !reflect.DeepEqual(ops, want) {
				t.Fatalf("split at %d: operations = %#v, want %#v", at, ops, want)
			}
		}
	})

	t.Run("an invalid byte inside a paste", func(t *testing.T) {
		input := "/to bob\r\x1b[200~a\xffb\x1b[201~\r"
		for _, at := range everySplit(input) {
			ops, _, err := runEditor(t, []string{input[:at], input[at:]})
			if err != nil {
				t.Fatalf("split at %d: serve returned %v", at, err)
			}
			want := []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "a�b"}}
			if !reflect.DeepEqual(ops, want) {
				t.Fatalf("split at %d: operations = %#v, want %#v", at, ops, want)
			}
		}
	})

	t.Run("a non-letter third byte after ss3 is typed", func(t *testing.T) {
		input := "/to bob\r\x1bO1a\r"
		for _, at := range everySplit(input) {
			ops, _, err := runEditor(t, []string{input[:at], input[at:]})
			if err != nil {
				t.Fatalf("split at %d: serve returned %v", at, err)
			}
			want := []chat.Op{{Kind: chat.OpSend, To: "bob", Text: "1a"}}
			if !reflect.DeepEqual(ops, want) {
				t.Fatalf("split at %d: operations = %#v, want %#v", at, ops, want)
			}
		}
	})

	t.Run("every sent line is valid utf-8", func(t *testing.T) {
		inputs := []string{
			"/to bob\r\x1bO\r",
			"/to bob\r\xff\r",
			"/to bob\r\x1b[200~a\xffb\x1b[201~\r",
			"/to bob\r\x1b1" + strings.Repeat("你", 21) + "\r",
		}
		for _, input := range inputs {
			ops, _, err := runEditor(t, []string{input})
			if err != nil {
				t.Fatalf("serve returned %v", err)
			}
			for _, op := range ops {
				if !utf8.ValidString(op.Text) {
					t.Fatalf("input %q sent invalid UTF-8 %q", input, op.Text)
				}
			}
		}
	})
}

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

// TestRenderMultiLineHelpAbovePrompt checks that the help text written above
// the prompt reaches the terminal line by line. In raw mode a bare newline
// moves down without returning to column 0, so every newline must follow a
// carriage return, and the prompt must be redrawn on the row below the last
// line, where a single-line write leaves it.
func TestRenderMultiLineHelpAbovePrompt(t *testing.T) {
	var raw strings.Builder
	em := newTerminalEmulator(120, 40)
	ed := newEditor(io.MultiWriter(em, &raw), "bob> ")
	ed.setSize(120, 40)
	if err := ed.start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	if _, err := ed.writeLines([]string{helpText}); err != nil {
		t.Fatalf("writeLines: %v", err)
	}

	out := raw.String()
	for i := 0; i < len(out); i++ {
		if out[i] == '\n' && (i == 0 || out[i-1] != '\r') {
			t.Fatalf("output carries a newline not preceded by a carriage return at offset %d: %q", i, out)
		}
	}

	rows := strings.Split(helpText, "\n")
	want := append(append([]string{}, rows...), "bob> ")
	if got := em.visibleRows(); !reflect.DeepEqual(got, want) {
		t.Fatalf("screen = %q, want %q", got, want)
	}
	// After a single-line write the cursor sits on the prompt row just below
	// that line, at the end of the prompt; the help text leaves it on the row
	// below its last line, in the same column.
	if row, col := em.cursor(); row != len(rows) || col != len("bob> ") {
		t.Fatalf("cursor = (%d,%d), want (%d,%d)", row, col, len(rows), len("bob> "))
	}

	const descColumn = 47
	for _, desc := range []string{
		"Send text to the current recipient",
		"Send /text to the current recipient",
		"Set the current recipient",
		"Send text to the address once",
		"Join a topic or the default topic",
		"Leave a topic or the default topic",
		"List the visible agents",
		"List the joined and public topics",
		"List these inputs",
		"End the program",
	} {
		found := false
		for _, line := range rows {
			idx := strings.Index(line, desc)
			if idx < 0 {
				continue
			}
			found = true
			if idx != descColumn {
				t.Fatalf("description %q starts at column %d, want %d: %q", desc, idx, descColumn, line)
			}
			break
		}
		if !found {
			t.Fatalf("help text does not describe %q", desc)
		}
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
	if err := i.Close(); err != nil {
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
	if err := i.Close(); err != nil {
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
	if err := i.Close(); err != nil {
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
			if err := i.Close(); err != nil {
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

// TestInteractiveFileCommandInputs checks the file commands' parsing.
func TestInteractiveFileCommandInputs(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  []chat.Op
	}{
		{
			name:  "sendfile with a note",
			input: "/sendfile bob@hostB proj/report.pdf the rest is the note\r\x04",
			want:  []chat.Op{{Kind: chat.OpSendFile, To: "bob@hostB", Path: "proj/report.pdf", Note: "the rest is the note"}},
		},
		{
			name:  "sendfile without a note",
			input: "/sendfile bob@hostB report.pdf\r\x04",
			want:  []chat.Op{{Kind: chat.OpSendFile, To: "bob@hostB", Path: "report.pdf"}},
		},
		{
			name:  "accept",
			input: "/accept 11111111-1111-4111-8111-111111111111\r\x04",
			want:  []chat.Op{{Kind: chat.OpAcceptFile, OfferID: "11111111-1111-4111-8111-111111111111"}},
		},
		{
			name:  "decline",
			input: "/decline offer-1\r\x04",
			want:  []chat.Op{{Kind: chat.OpDeclineFile, OfferID: "offer-1"}},
		},
		{
			name:  "cancel",
			input: "/cancel offer-1\r\x04",
			want:  []chat.Op{{Kind: chat.OpCancelTransfer, OfferID: "offer-1"}},
		},
		{
			name:  "files",
			input: "/files\r\x04",
			want:  []chat.Op{{Kind: chat.OpListTransfers}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ops, _, err := runInteractive(t, tc.input)
			if err != nil {
				t.Fatalf("serve returned %v", err)
			}
			if !reflect.DeepEqual(ops, tc.want) {
				t.Fatalf("operations = %#v, want %#v", ops, tc.want)
			}
		})
	}
}

// TestInteractiveFileCommandUsage checks that a file command with the wrong
// number of arguments performs nothing and writes its usage line.
func TestInteractiveFileCommandUsage(t *testing.T) {
	cases := []struct {
		input string
		want  string
	}{
		{"/sendfile bob\r\x04", "Usage: /sendfile <address> <path> [<note>]"},
		{"/accept\r\x04", "Usage: /accept <offer>"},
		{"/accept one two\r\x04", "Usage: /accept <offer>"},
		{"/decline\r\x04", "Usage: /decline <offer>"},
		{"/cancel one two\r\x04", "Usage: /cancel <offer>"},
		{"/files now\r\x04", "Usage: /files"},
	}
	for _, tc := range cases {
		ops, out, err := runInteractive(t, tc.input)
		if err != nil {
			t.Fatalf("%q: serve returned %v", tc.input, err)
		}
		if len(ops) != 0 {
			t.Fatalf("%q: operations = %#v, want none", tc.input, ops)
		}
		if !strings.Contains(out.String(), tc.want) {
			t.Fatalf("%q: output %q does not hold %q", tc.input, out.String(), tc.want)
		}
	}
}
