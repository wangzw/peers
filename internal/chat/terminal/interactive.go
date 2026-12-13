package terminal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	"golang.org/x/term"
	"golang.org/x/text/width"

	"github.com/wangzw/peers/internal/chat"
	"github.com/wangzw/peers/pkg/peers/envelope"
)

// interactiveRunner is the part of a running session the interactive front
// end uses. The engine supplies the behaviour; the front end calls Do for an
// operation and Output for a line it writes on its own.
type interactiveRunner interface {
	Do(ctx context.Context, op chat.Op)
	Output(fn func() error) error
}

// terminalMakeRaw puts the input in raw mode and terminalRestore restores it.
// They are a package-internal seam; tests replace them so the interactive
// interface runs on pipes without a terminal.
var (
	terminalMakeRaw = func(in io.Reader) (*term.State, error) {
		file, ok := in.(*os.File)
		if !ok {
			return nil, nil
		}
		return term.MakeRaw(int(file.Fd()))
	}
	terminalRestore = func(in io.Reader, state *term.State) error {
		file, ok := in.(*os.File)
		if !ok {
			return nil
		}
		return term.Restore(int(file.Fd()), state)
	}
)

// terminalSize reads the terminal's width and height. It is a package-internal
// seam; tests replace it to set the size a run uses.
var terminalSize = func(in io.Reader) (width, height int, err error) {
	file, ok := in.(*os.File)
	if !ok {
		return 0, 0, errors.New("the input is not a terminal")
	}
	return term.GetSize(int(file.Fd()))
}

// notifyResize and stopResize register for the terminal's size change. They
// are a package-internal seam; tests replace them to trigger a resize.
var (
	notifyResize = func(ch chan<- os.Signal) { signal.Notify(ch, syscall.SIGWINCH) }
	stopResize   = func(ch chan<- os.Signal) { signal.Stop(ch) }
)

// fallbackWidth and fallbackHeight are the size used when the terminal does
// not report one.
const (
	fallbackWidth  = 80
	fallbackHeight = 24
)

const (
	messageTimeLayout = "15:04:05"
	replayTimeLayout  = "2006-01-02 15:04:05"

	pasteStart = "\x1b[200~"
	pasteEnd   = "\x1b[201~"

	// escapeBound bounds an unknown escape sequence the editor consumes, so a
	// sequence without an ASCII letter or '~' cannot stall input.
	escapeBound = 64

	// maxZeroWidthPerCell bounds the zero-width runes drawn in one cell. A
	// longer run is kept in the line but drawn only up to the bound, so a
	// pathological paste cannot make one redraw write the whole line.
	maxZeroWidthPerCell = 16

	enableBracketedPaste  = "\x1b[?2004h"
	disableBracketedPaste = "\x1b[?2004l"
)

var (
	pasteStartBytes = []byte(pasteStart)
	pasteEndBytes   = []byte(pasteEnd)
)

// interactive is the interactive front end: a terminal line editor with a
// prompt, showing events as they arrive.
type interactive struct {
	in io.Reader
	ed *editor

	name    string
	id      string
	created bool

	recipient string
	seenState bool
	lastState string
	lastShow  chat.RunState
	haveLast  bool

	rawState *term.State
}

var _ chat.Events = (*interactive)(nil)

// Front is the interactive interface over a chat engine: the events it receives
// and the Serve and Close it offers the command entry.
type Front interface {
	chat.Events
	Serve(ctx context.Context, e *chat.Engine) error
	Close() error
}

// New returns the interactive interface reading input from in and writing its
// output and the line editor to out.
func New(in io.Reader, out io.Writer) Front {
	return newInteractive(in, out)
}

// newInteractive returns the interactive front end reading input from in and
// writing its output and the line editor to out.
func newInteractive(in io.Reader, out io.Writer) *interactive {
	i := &interactive{in: in}
	i.ed = newEditor(out, i.prompt())
	return i
}

// prompt returns the line editor's prompt, naming the current recipient when
// one is set.
func (i *interactive) prompt() string {
	if i.recipient == "" {
		return "> "
	}
	return escapeText(i.recipient) + "> "
}

// writeLine writes s above the prompt.
func (i *interactive) writeLine(s string) error {
	return i.writeLines([]string{s})
}

// writeLines writes each line above the prompt.
func (i *interactive) writeLines(lines []string) error {
	if len(lines) == 0 {
		return nil
	}
	_, err := i.ed.writeLines(lines)
	return err
}

// messageLine returns the lines showing one message: the time, the sender and
// the text, with every further line of the text indented by two spaces.
func messageLine(from, text string, at time.Time, layout string) []string {
	texts := escapeMessageText(text)
	lines := make([]string, 0, len(texts))
	lines = append(lines, fmt.Sprintf("[%s] %s: %s",
		at.Local().Format(layout), escapeText(from), texts[0]))
	for _, line := range texts[1:] {
		lines = append(lines, "  "+line)
	}
	return lines
}

// recordLines returns the lines showing one stored record as the resumption
// display writes it.
func recordLines(rec chat.Record) []string {
	texts := escapeMessageText(rec.Text)
	var prefix, suffix string
	if rec.Dir == chat.DirIn {
		prefix = fmt.Sprintf("[%s] %s: ", rec.At.Local().Format(replayTimeLayout), escapeText(rec.Peer))
	} else {
		prefix = fmt.Sprintf("[%s] to %s: ", rec.At.Local().Format(replayTimeLayout), escapeText(rec.Peer))
		if rec.Result != "" {
			suffix = " (" + escapeText(rec.Result) + ")"
		}
	}
	lines := make([]string, 0, len(texts))
	lines = append(lines, prefix+texts[0])
	for _, text := range texts[1:] {
		lines = append(lines, "  "+text)
	}
	lines[len(lines)-1] += suffix
	return lines
}

// Started records the session's identity for the resumption display.
func (i *interactive) Started(name, id string, created bool) error {
	i.name, i.id, i.created = name, id, created
	return nil
}

// Replay writes the stored records in order, then the resumption line for a
// resumed session. A torn record file gets one warning line before them.
func (i *interactive) Replay(recs []chat.Record, torn bool) error {
	var lines []string
	if torn {
		lines = append(lines, warningLine(fmt.Sprintf(
			"the message record of chat session %q has an unreadable line that was skipped", i.name)))
	}
	for _, rec := range recs {
		lines = append(lines, recordLines(rec)...)
	}
	if !i.created {
		lines = append(lines, fmt.Sprintf("-- resumed chat session %s (%s) --",
			escapeText(i.name), escapeText(i.id)))
	}
	return i.writeLines(lines)
}

// State writes a change of the registration state, skipping the first state
// of a run and any text already shown.
func (i *interactive) State(s chat.RunState) error {
	if !i.seenState {
		i.seenState = true
		return nil
	}
	var line string
	switch {
	case s.Registered:
		line = "Registered as " + escapeText(s.Address)
	case s.Reason == "":
		i.lastState = ""
		i.haveLast = false
		return nil
	default:
		line = "Not registered: " + escapeText(s.Reason) + "; retrying"
	}
	if i.retryAfterRefusal(s) {
		return nil
	}
	if line == i.lastState {
		return nil
	}
	i.lastState = line
	i.lastShow = s
	i.haveLast = true
	return i.writeLine(line)
}

// retryAfterRefusal reports whether s is the generic connecting state of the
// reopen that follows a refusal. The refusal line already shown says more, so
// the retry is not repeated before the reopen reaches another state.
func (i *interactive) retryAfterRefusal(s chat.RunState) bool {
	return !s.Registered && s.Reason == chat.ConnectingFallback &&
		i.haveLast && i.lastShow.Refused
}

// Message shows an arriving message and reports whether any byte reached
// standard output.
func (i *interactive) Message(from, text string, at time.Time) (bool, error) {
	n, err := i.ed.writeLines(messageLine(from, text, at, messageTimeLayout))
	return n > 0, err
}

// Result shows the result of an operation.
func (i *interactive) Result(r chat.Result) error {
	if !r.OK {
		return i.writeLine(escapeText(r.Message))
	}
	switch r.Kind {
	case chat.OpSend:
		return i.writeLine("Sent to " + escapeText(r.To))
	case chat.OpJoin, chat.OpLeave:
		return i.writeLine("Topics: " + escapeTopics(r.Topics))
	case chat.OpListAgents:
		lines := make([]string, 0, len(r.Agents)+1)
		lines = append(lines, "You: "+escapeText(r.Self))
		for _, agent := range r.Agents {
			line := escapeText(agent.Address) + " (" + escapeText(agent.Status) + ")"
			if len(agent.SharedTopics) > 0 {
				line += ": " + escapeTopics(agent.SharedTopics)
			}
			lines = append(lines, line)
		}
		return i.writeLines(lines)
	case chat.OpListTopics:
		lines := []string{"Joined: " + escapeTopics(r.Joined)}
		for _, topic := range r.Public {
			line := "Public: " + escapeText(topic.Name)
			if topic.Description != "" {
				line += ": " + escapeText(topic.Description)
			}
			lines = append(lines, line)
		}
		return i.writeLines(lines)
	case chat.OpSendFile, chat.OpAcceptFile, chat.OpDeclineFile, chat.OpCancelTransfer:
		return i.writeLine(escapeText(r.Message))
	case chat.OpListTransfers:
		return i.writeLines(fileLines(r))
	}
	return nil
}

// fileLines returns one line per transfer: its direction, offer id, other
// agent, name, size and state, with its reason and, for a completed incoming
// transfer, its local path. The other agent's strings are quoted as
// list_transfers quotes them.
func fileLines(r chat.Result) []string {
	var lines []string
	add := func(direction string, t chat.TransferInfo) {
		line := direction + " " + escapeText(t.OfferID) + " " + quotedField(t.Peer) + " " +
			quotedField(t.Name) + " " + fmt.Sprintf("%d bytes", t.Size) + " " + escapeText(t.State)
		if t.Reason != "" {
			line += " " + quotedField(t.Reason)
		}
		if t.LocalPath != "" {
			line += " -> " + escapeText(t.LocalPath)
		}
		lines = append(lines, line)
	}
	for _, t := range r.Incoming {
		add("incoming", t)
	}
	for _, t := range r.Outgoing {
		add("outgoing", t)
	}
	if len(lines) == 0 {
		lines = append(lines, "No transfers.")
	}
	return lines
}

// quotedField returns s as the JSON string literal used by list_transfers for
// every string from the other side.
func quotedField(s string) string {
	return envelope.QuoteUntrustedMax(s, envelope.MaxNoticeFieldBytes)
}

// warningLine returns text written as one warning line.
func warningLine(text string) string {
	return "Warning: " + escapeText(text)
}

// Warning shows a warning line.
func (i *interactive) Warning(text string) error {
	return i.writeLine(warningLine(text))
}

// NoTopic states that the session is in no topic and how to join one, naming
// the default topic when there is one.
func (i *interactive) NoTopic(defaults []string) error {
	line := "In no topic: no other agent can see this session; join one with /join <topic>"
	if len(defaults) > 0 {
		line = "In no topic: no other agent can see this session; join one with /join <topic>, or the default topic with /join"
	}
	return i.writeLine(line)
}

// Serve puts the terminal in raw mode and reads input until quit, end of
// input, ctx's end or a read or output failure, performing each operation
// through s.
func (i *interactive) Serve(ctx context.Context, e *chat.Engine) error {
	return i.run(ctx, e)
}

// run is Serve over the engine side the front end uses, so tests drive it with
// a stand-in for the running session.
func (i *interactive) run(ctx context.Context, s interactiveRunner) error {
	i.applySize()
	if err := i.enterRaw(); err != nil {
		return err
	}
	winch := make(chan os.Signal, 1)
	notifyResize(winch)
	done := make(chan struct{})
	stopped := make(chan struct{})
	defer func() {
		stopResize(winch)
		close(done)
		<-stopped
	}()
	go func() {
		defer close(stopped)
		i.watchSize(ctx, done, winch)
	}()
	if err := i.ed.start(); err != nil {
		return err
	}
	input := make(chan inputLine)
	go i.readLines(ctx, input)
	for {
		select {
		case <-ctx.Done():
			return nil
		case line := <-input:
			if line.err != nil {
				if errors.Is(line.err, io.EOF) {
					return nil
				}
				return line.err
			}
			quit, err := i.handle(ctx, s, line.text)
			if err != nil || quit {
				return err
			}
		}
	}
}

// applySize reads the terminal's size and passes it to the editor, falling
// back to 80 by 24 when it cannot be read.
func (i *interactive) applySize() {
	width, height, err := terminalSize(i.in)
	if err != nil {
		width, height = fallbackWidth, fallbackHeight
	}
	i.ed.setSize(width, height)
}

// watchSize redraws the editor at the new size after each SIGWINCH until the
// run ends.
func (i *interactive) watchSize(ctx context.Context, done <-chan struct{}, winch <-chan os.Signal) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-done:
			return
		case <-winch:
			width, height, err := terminalSize(i.in)
			if err != nil {
				width, height = fallbackWidth, fallbackHeight
			}
			_ = i.ed.resize(width, height)
		}
	}
}

// inputLine is one entered line, or the error that ended input.
type inputLine struct {
	text string
	err  error
}

// readLines feeds the input's bytes to the line editor and passes each entered
// line, then the end of input, to serve.
func (i *interactive) readLines(ctx context.Context, out chan<- inputLine) {
	buf := make([]byte, 64*1024)
	send := func(ev inputLine) bool {
		select {
		case out <- ev:
			return true
		case <-ctx.Done():
			return false
		}
	}
	for {
		n, err := i.in.Read(buf)
		if n > 0 {
			lines, quit, feedErr := i.ed.feed(buf[:n])
			if feedErr != nil {
				send(inputLine{err: feedErr})
				return
			}
			for _, line := range lines {
				if !send(inputLine{text: line}) {
					return
				}
			}
			if quit {
				send(inputLine{err: io.EOF})
				return
			}
		}
		if err != nil {
			if finishErr := i.ed.finish(); finishErr != nil {
				send(inputLine{err: finishErr})
				return
			}
			send(inputLine{err: err})
			return
		}
	}
}

// handle parses one entered line and performs it. quit reports that the line
// ended the program.
func (i *interactive) handle(ctx context.Context, s interactiveRunner, line string) (quit bool, err error) {
	if line == "" {
		return false, nil
	}
	if strings.HasPrefix(line, "//") {
		return false, i.sendToRecipient(ctx, s, line[1:])
	}
	if !strings.HasPrefix(line, "/") {
		return false, i.sendToRecipient(ctx, s, line)
	}
	command, rest := splitFirst(line)
	switch command {
	case "/to":
		fields := strings.Fields(rest)
		if len(fields) != 1 {
			return false, i.local(s, "Usage: /to <address>")
		}
		i.recipient = fields[0]
		return false, i.ed.setPrompt(i.prompt())
	case "/msg":
		address, text := splitFirst(rest)
		if address == "" || text == "" {
			return false, i.local(s, "Usage: /msg <address> <text>")
		}
		s.Do(ctx, chat.Op{Kind: chat.OpSend, To: address, Text: text})
		return false, nil
	case "/join":
		topic, public, description, ok := parseJoin(rest)
		if !ok {
			return false, i.local(s, "Usage: /join [<topic>] [--public [<description>]]")
		}
		s.Do(ctx, chat.Op{Kind: chat.OpJoin, Topic: topic, Public: public, Description: description})
		return false, nil
	case "/leave":
		fields := strings.Fields(rest)
		if len(fields) > 1 {
			return false, i.local(s, "Usage: /leave [<topic>]")
		}
		topic := ""
		if len(fields) == 1 {
			topic = fields[0]
		}
		s.Do(ctx, chat.Op{Kind: chat.OpLeave, Topic: topic})
		return false, nil
	case "/agents":
		op, ok := parseAgents(rest)
		if !ok {
			return false, i.local(s, "Usage: /agents [--topic <t>] [--broker <b>] [--name <n>]")
		}
		s.Do(ctx, op)
		return false, nil
	case "/topics":
		if rest != "" {
			return false, i.local(s, "Usage: /topics")
		}
		s.Do(ctx, chat.Op{Kind: chat.OpListTopics})
		return false, nil
	case "/sendfile":
		address, remainder := splitFirst(rest)
		path, note := splitFirst(remainder)
		if address == "" || path == "" {
			return false, i.local(s, "Usage: /sendfile <address> <path> [<note>]")
		}
		s.Do(ctx, chat.Op{Kind: chat.OpSendFile, To: address, Path: path, Note: note})
		return false, nil
	case "/accept":
		offerID, ok := oneField(rest)
		if !ok {
			return false, i.local(s, "Usage: /accept <offer>")
		}
		s.Do(ctx, chat.Op{Kind: chat.OpAcceptFile, OfferID: offerID})
		return false, nil
	case "/decline":
		offerID, ok := oneField(rest)
		if !ok {
			return false, i.local(s, "Usage: /decline <offer>")
		}
		s.Do(ctx, chat.Op{Kind: chat.OpDeclineFile, OfferID: offerID})
		return false, nil
	case "/cancel":
		offerID, ok := oneField(rest)
		if !ok {
			return false, i.local(s, "Usage: /cancel <offer>")
		}
		s.Do(ctx, chat.Op{Kind: chat.OpCancelTransfer, OfferID: offerID})
		return false, nil
	case "/files":
		if strings.TrimSpace(rest) != "" {
			return false, i.local(s, "Usage: /files")
		}
		s.Do(ctx, chat.Op{Kind: chat.OpListTransfers})
		return false, nil
	case "/help":
		return false, i.local(s, helpText)
	case "/quit":
		return true, nil
	default:
		return false, i.local(s, "Unknown command: "+escapeText(command))
	}
}

// sendToRecipient sends text to the current recipient, or writes the error
// line when none is set.
func (i *interactive) sendToRecipient(ctx context.Context, s interactiveRunner, text string) error {
	if i.recipient == "" {
		return i.local(s, "No recipient set; use /to <address>")
	}
	s.Do(ctx, chat.Op{Kind: chat.OpSend, To: i.recipient, Text: text})
	return nil
}

// local writes a line the interface produces on its own, under the engine's
// output lock.
func (i *interactive) local(s interactiveRunner, text string) error {
	return s.Output(func() error { return i.writeLine(text) })
}

// parseJoin parses the arguments of /join: an optional topic, then an optional
// --public with the rest of the line as description. ok is false when the
// arguments do not fit.
func parseJoin(rest string) (topic string, public bool, description string, ok bool) {
	first, tail := splitFirst(rest)
	if strings.HasPrefix(first, "--") {
		first, tail = "", strings.TrimSpace(rest)
	}
	topic = first
	if tail == "" {
		return topic, false, "", true
	}
	if tail == "--public" {
		return topic, true, "", true
	}
	if strings.HasPrefix(tail, "--public ") {
		return topic, true, strings.TrimSpace(strings.TrimPrefix(tail, "--public")), true
	}
	return "", false, "", false
}

// parseAgents parses the filters of /agents. ok is false when an argument is
// unknown or a flag has no value.
func parseAgents(rest string) (chat.Op, bool) {
	op := chat.Op{Kind: chat.OpListAgents}
	args := strings.Fields(rest)
	for n := 0; n < len(args); n++ {
		if n+1 >= len(args) {
			return chat.Op{}, false
		}
		value := args[n+1]
		switch args[n] {
		case "--topic":
			op.FilterTopic = value
		case "--broker":
			op.FilterBroker = value
		case "--name":
			op.FilterName = value
		default:
			return chat.Op{}, false
		}
		n++
	}
	return op, true
}

// splitFirst returns the first whitespace-delimited word of s and the rest of
// s without the whitespace that separated them.
func splitFirst(s string) (first, rest string) {
	s = strings.TrimLeft(s, " \t")
	if s == "" {
		return "", ""
	}
	if index := strings.IndexAny(s, " \t"); index >= 0 {
		return s[:index], strings.TrimLeft(s[index:], " \t")
	}
	return s, ""
}

// oneField returns s's only whitespace-delimited word, and false when s holds
// no word or more than one.
func oneField(s string) (string, bool) {
	fields := strings.Fields(s)
	if len(fields) != 1 {
		return "", false
	}
	return fields[0], true
}

const helpText = `Commands:
  <text>                                       Send text to the current recipient
  //text                                       Send /text to the current recipient
  /to <address>                                Set the current recipient
  /msg <address> <text>                        Send text to the address once
  /join [<topic>] [--public [<description>]]   Join a topic or the default topic
  /leave [<topic>]                             Leave a topic or the default topic
  /agents [--topic <t>] [--broker <b>] [--name <n>]
                                               List the visible agents
  /topics                                      List the joined and public topics
  /sendfile <address> <path> [<note>]          Offer a file to the address
  /accept <offer>                              Accept an offer into the receiving directory
  /decline <offer>                             Decline an offer
  /cancel <offer>                              Cancel a transfer
  /files                                       List this session's transfers
  /help                                        List these inputs
  /quit                                        End the program`

// enterRaw puts the input in raw mode.
func (i *interactive) enterRaw() error {
	state, err := terminalMakeRaw(i.in)
	if err != nil {
		return err
	}
	i.rawState = state
	return nil
}

// Close restores the input's terminal mode.
func (i *interactive) Close() error {
	if i.rawState == nil {
		return nil
	}
	state := i.rawState
	i.rawState = nil
	closeErr := i.ed.close()
	if restoreErr := terminalRestore(i.in, state); restoreErr != nil {
		return restoreErr
	}
	return closeErr
}

// editor reads input bytes, edits one line and draws the prompt and the line
// on the terminal. It is safe for concurrent use: feed, start and close edit
// and draw under its lock, and writeLines writes lines above the prompt under
// the same lock.
type editor struct {
	out    io.Writer
	render bool

	mu      sync.Mutex
	prompt  string
	line    []byte
	cursor  int
	paste   bool
	pending []byte
	skipLF  bool
	width   int
	height  int
	// above is the number of physical rows the last draw put above the
	// cursor row, so the next draw moves up exactly that many. drawn is the
	// number of rows the last draw wrote.
	above  int
	drawn  int
	closed bool
	// inserts counts the insertions into the line, so a test bounds how often a
	// paste is inserted.
	inserts int
}

// newEditor returns an editor drawing to out, with prompt above the line.
func newEditor(out io.Writer, prompt string) *editor {
	return &editor{out: out, render: true, prompt: prompt, width: fallbackWidth, height: fallbackHeight}
}

// setSize sets the terminal's size, keeping the current value for a dimension
// that is missing.
func (e *editor) setSize(width, height int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.setSizeLocked(width, height)
}

func (e *editor) setSizeLocked(width, height int) {
	if width > 0 {
		e.width = width
	}
	if height > 0 {
		e.height = height
	}
}

// resize applies a new terminal size and redraws the block.
func (e *editor) resize(width, height int) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.setSizeLocked(width, height)
	var b strings.Builder
	if e.render {
		e.drawLocked(&b)
	}
	return e.flushLocked(b.String())
}

// start enables bracketed paste and draws the prompt.
func (e *editor) start() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	var b strings.Builder
	if e.render {
		b.WriteString(enableBracketedPaste)
	}
	e.drawLocked(&b)
	return e.flushLocked(b.String())
}

// close leaves the block on the screen with the cursor below it and disables
// bracketed paste. It is the last write the editor makes.
func (e *editor) close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.render || e.closed {
		return nil
	}
	var b strings.Builder
	if e.drawn > 0 {
		e.moveBelowLocked(&b)
		e.above, e.drawn = 0, 0
	}
	b.WriteString(disableBracketedPaste)
	err := e.flushLocked(b.String())
	e.closed = true
	return err
}

// setPrompt replaces the prompt and redraws the line. It returns a failed
// write to the terminal.
func (e *editor) setPrompt(prompt string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if prompt == e.prompt {
		return nil
	}
	e.prompt = prompt
	var b strings.Builder
	if e.render {
		e.drawLocked(&b)
	}
	return e.flushLocked(b.String())
}

// feed consumes b, returns the lines completed in it and reports whether an
// input asked the program to end.
func (e *editor) feed(b []byte) (lines []string, quit bool, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.pending = append(e.pending, b...)
	var out strings.Builder
	lines, quit = e.processLocked(false, &out)
	e.drawLocked(&out)
	return lines, quit, e.flushLocked(out.String())
}

// finish consumes what is left at end of input.
func (e *editor) finish() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out strings.Builder
	e.processLocked(true, &out)
	e.drawLocked(&out)
	return e.flushLocked(out.String())
}

// writeLines writes lines above the prompt and redraws the prompt and the
// line. It returns the bytes written.
func (e *editor) writeLines(lines []string) (int, error) {
	if len(lines) == 0 {
		return 0, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return 0, nil
	}
	if !e.render {
		return io.WriteString(e.out, strings.Join(lines, "\n")+"\n")
	}
	var b strings.Builder
	e.moveToBlockStart(&b)
	b.WriteString("\x1b[J")
	// A line may carry embedded newlines. In raw mode a bare newline moves
	// down without returning to column 0, so each piece is written as its own
	// row after a carriage return; the prompt is then redrawn on the row below
	// the last piece.
	for _, line := range lines {
		for _, row := range strings.Split(line, "\n") {
			b.WriteString(row)
			b.WriteString("\r\n")
		}
	}
	e.drawRowsLocked(&b)
	n, err := io.WriteString(e.out, b.String())
	return n, err
}

// screen returns the rows the prompt and the line occupy.
func (e *editor) screen() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.screenLocked()
}

func (e *editor) screenLocked() []string {
	segments := bytes.Split(e.line, []byte{'\n'})
	rows := make([]string, len(segments))
	for i, segment := range segments {
		text := escapeText(string(segment))
		if i == 0 {
			text = e.prompt + text
		}
		rows[i] = text
	}
	return rows
}

// processLocked consumes every complete input unit in e.pending, returns the
// lines it completed and writes to out the terminal output the input requires
// (a committed line moves the cursor below the block).
func (e *editor) processLocked(eof bool, out *strings.Builder) (lines []string, quit bool) {
	p := e.pending
	var ins []byte
	flushIns := func() {
		if len(ins) > 0 {
			e.insertLocked(ins)
			ins = ins[:0]
		}
	}
	for len(p) > 0 {
		if e.skipLF {
			e.skipLF = false
			if p[0] == '\n' {
				p = p[1:]
				continue
			}
		}

		if e.paste {
			if bytes.HasPrefix(p, pasteEndBytes) {
				flushIns()
				p = p[len(pasteEndBytes):]
				e.paste = false
				continue
			}
			if !eof && len(p) < len(pasteEndBytes) && bytes.HasPrefix(pasteEndBytes, p) {
				break
			}
			if p[0] == 0x1b {
				ins = utf8.AppendRune(ins, utf8.RuneError)
				p = p[1:]
				continue
			}
			if p[0] == '\r' {
				ins = append(ins, '\n')
				e.skipLF = true
				p = p[1:]
				continue
			}
			end := 0
			for end < len(p) && p[end] != 0x1b && p[end] != '\r' {
				end++
			}
			var rest []byte
			ins, rest = appendUTF8Lossy(ins, p[:end], !eof && end == len(p))
			p = p[end:]
			if rest != nil {
				p = rest
				break
			}
			continue
		}

		flushIns()
		if bytes.HasPrefix(p, pasteStartBytes) {
			p = p[len(pasteStartBytes):]
			e.paste = true
			continue
		}
		if !eof && len(p) < len(pasteStartBytes) && bytes.HasPrefix(pasteStartBytes, p) {
			break
		}

		c := p[0]
		if c == 0x1b {
			n, ok := escapeRunLen(p, eof)
			if !ok {
				break
			}
			e.handleEscapeLocked(p[:n])
			p = p[n:]
			continue
		}
		switch {
		case c == '\r' || c == '\n':
			p = p[1:]
			if c == '\r' {
				e.skipLF = true
			}
			lines = append(lines, string(e.line))
			e.commitLocked(out)
			e.line, e.cursor = nil, 0
		case c == 0x03:
			e.pending = p[1:]
			return lines, true
		case c == 0x04:
			p = p[1:]
			if len(e.line) == 0 {
				e.pending = p
				return lines, true
			}
		case c == 0x7f || c == 0x08:
			p = p[1:]
			e.backspaceLocked()
		case c == 0x01:
			p = p[1:]
			e.cursor = 0
		case c == 0x05:
			p = p[1:]
			e.cursor = len(e.line)
		case c == 0x15:
			p = p[1:]
			e.line, e.cursor = nil, 0
		case c == '\t':
			p = p[1:]
			e.insertLocked([]byte{c})
		case c < 0x20:
			p = p[1:]
		default:
			r, size := utf8.DecodeRune(p)
			if r == utf8.RuneError && size == 1 {
				if !eof && !utf8.FullRune(p) {
					e.pending = p
					return lines, false
				}
				e.insertLocked([]byte("�"))
				p = p[1:]
				continue
			}
			e.insertLocked(p[:size])
			p = p[size:]
		}
	}
	flushIns()
	e.pending = p
	return lines, false
}

// appendUTF8Lossy appends src to dst with every byte that does not begin a
// valid UTF-8 sequence replaced by U+FFFD. When hold is set and src ends in an
// incomplete sequence, the sequence is returned as rest instead, to be held
// until the next read.
func appendUTF8Lossy(dst, src []byte, hold bool) (out, rest []byte) {
	for i := 0; i < len(src); {
		r, size := utf8.DecodeRune(src[i:])
		if r == utf8.RuneError && size == 1 {
			if hold && !utf8.FullRune(src[i:]) {
				return dst, src[i:]
			}
			dst = utf8.AppendRune(dst, utf8.RuneError)
			i++
			continue
		}
		dst = append(dst, src[i:i+size]...)
		i += size
	}
	return dst, nil
}

// escapeRunLen returns the length of the escape sequence at the start of p and
// whether it is complete. An escape sequence consists of ASCII bytes: a byte
// of 0x80 or above ends it and is not consumed by it. It also ends at an ASCII
// letter or '~', at the ESC that starts the next sequence, at the control keys
// that must still act, or at escapeBound. An SS3 sequence (ESC O) takes a third
// byte only when it is an ASCII letter.
func escapeRunLen(p []byte, eof bool) (int, bool) {
	if len(p) < 2 {
		if eof {
			return len(p), true
		}
		return 0, false
	}
	if p[1] == 'O' {
		if len(p) >= 3 {
			if isASCIILetter(p[2]) {
				return 3, true
			}
			return 2, true
		}
		if eof {
			return len(p), true
		}
		return 0, false
	}
	for i := 1; i < len(p); i++ {
		c := p[i]
		if c == 0x1b || c == 0x03 || c == 0x04 || c >= 0x80 {
			return i, true
		}
		if isKeyEnd(c) {
			return i + 1, true
		}
		if i+1 >= escapeBound {
			return i + 1, true
		}
	}
	if len(p) >= escapeBound {
		return escapeBound, true
	}
	if eof {
		return len(p), true
	}
	return 0, false
}

// isASCIILetter reports whether c is an ASCII letter, the only third byte an
// SS3 sequence may take.
func isASCIILetter(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

// isKeyEnd reports whether c ends an unknown escape sequence.
func isKeyEnd(c byte) bool {
	return c == '~' || isASCIILetter(c)
}

// handleEscapeLocked performs the keys the editor recognises and ignores every
// other sequence.
func (e *editor) handleEscapeLocked(seq []byte) {
	switch string(seq) {
	case "\x1b[D", "\x1bOD":
		e.moveLeftLocked()
	case "\x1b[C", "\x1bOC":
		e.moveRightLocked()
	case "\x1b[H", "\x1bOH", "\x1b[1~", "\x1b[7~":
		e.cursor = 0
	case "\x1b[F", "\x1bOF", "\x1b[4~", "\x1b[8~":
		e.cursor = len(e.line)
	case "\x1b[3~":
		e.deleteLocked()
	}
}

func (e *editor) insertLocked(b []byte) {
	e.inserts++
	line := make([]byte, 0, len(e.line)+len(b))
	line = append(line, e.line[:e.cursor]...)
	line = append(line, b...)
	line = append(line, e.line[e.cursor:]...)
	e.line = line
	e.cursor += len(b)
	for e.cursor < len(e.line) {
		r, size := utf8.DecodeRune(e.line[e.cursor:])
		if !zeroWidthRune(r) {
			break
		}
		e.cursor += size
	}
}

// previousClusterStart returns the byte offset where the cluster before cursor
// starts: its base rune together with the zero-width runes that follow it.
func (e *editor) previousClusterStart(cursor int) int {
	start := cursor
	for start > 0 {
		_, size := utf8.DecodeLastRune(e.line[:start])
		start -= size
		r, _ := utf8.DecodeRune(e.line[start : start+size])
		if !zeroWidthRune(r) {
			break
		}
	}
	return start
}

// nextClusterEnd returns the byte offset just after the cluster at cursor: its
// base rune together with the zero-width runes that follow it.
func (e *editor) nextClusterEnd(cursor int) int {
	if cursor >= len(e.line) {
		return cursor
	}
	_, size := utf8.DecodeRune(e.line[cursor:])
	end := cursor + size
	for end < len(e.line) {
		r, size := utf8.DecodeRune(e.line[end:])
		if !zeroWidthRune(r) {
			break
		}
		end += size
	}
	return end
}

func (e *editor) backspaceLocked() {
	if e.cursor == 0 {
		return
	}
	start := e.previousClusterStart(e.cursor)
	e.line = append(e.line[:start], e.line[e.cursor:]...)
	e.cursor = start
}

func (e *editor) deleteLocked() {
	if e.cursor >= len(e.line) {
		return
	}
	end := e.nextClusterEnd(e.cursor)
	e.line = append(e.line[:e.cursor], e.line[end:]...)
}

func (e *editor) moveLeftLocked() {
	if e.cursor == 0 {
		return
	}
	e.cursor = e.previousClusterStart(e.cursor)
}

func (e *editor) moveRightLocked() {
	if e.cursor >= len(e.line) {
		return
	}
	e.cursor = e.nextClusterEnd(e.cursor)
}

// blockLayout is the prompt and the line laid out in physical rows. rows is
// either the whole block or, when the block is taller than the screen, a
// window of rows containing the cursor. start is the whole block's index of
// rows[0]; cursorRow may equal start+len(rows) when the cursor sits just below
// the last row.
type blockLayout struct {
	rows      []string
	start     int
	cursorRow int
	cursorCol int
}

// layoutLocked lays the prompt and the line out in physical rows of the
// terminal's width. With more rows than the screen can hold, only the rows up
// to and including the cursor's row are kept.
func (e *editor) layoutLocked() blockLayout {
	width := e.width
	if width < 1 {
		width = 1
	}
	keep := e.height - 1
	if keep < 1 {
		keep = 1
	}

	var all []string
	allStart := 0
	add := func(text string) {
		all = append(all, text)
		if len(all) > keep {
			all = all[1:]
			allStart++
		}
	}

	row := make([]byte, 0, width)
	col := 0
	marks := 0
	rowIdx := 0
	cursorSeen := false
	cursorAtRow, cursorAtCol := 0, 0
	cursorShownRow := 0
	var snap []string
	snapStart := 0
	haveSnap := false
	newRow := func() {
		add(string(row))
		row = row[:0]
		col = 0
		marks = 0
		if cursorSeen && !haveSnap && rowIdx == cursorShownRow {
			snap = append([]string(nil), all...)
			snapStart = allStart
			haveSnap = true
		}
		rowIdx++
	}
	appendPiece := func(piece []byte, w int) {
		if col > 0 && col+w > width {
			newRow()
		}
		row = append(row, piece...)
		col += w
		if w > 0 {
			marks = 0
		}
	}
	recordCursor := func() {
		if cursorSeen {
			return
		}
		cursorSeen = true
		cursorAtRow, cursorAtCol = rowIdx, col
		cursorShownRow = cursorAtRow
		if cursorAtCol == width {
			cursorShownRow++
		}
	}

	for _, r := range e.prompt {
		appendPiece([]byte(string(r)), displayWidth(r))
	}

	line := e.line
	consumed := 0
	for i := 0; i < len(line); {
		if !cursorSeen && consumed == e.cursor {
			recordCursor()
		}
		if c := line[i]; c == '\n' {
			if col == width {
				newRow()
			}
			newRow()
			i++
			consumed++
			continue
		} else if c >= 0x20 && c < 0x7f {
			appendPiece(line[i:i+1], 1)
			i++
			consumed++
			continue
		}
		r, size := utf8.DecodeRune(line[i:])
		if r == utf8.RuneError && size == 1 {
			piece := []byte(escapeRune(rune(line[i])))
			appendPiece(piece, len(piece))
			i++
			consumed++
			continue
		}
		if zeroWidthRune(r) {
			if marks < maxZeroWidthPerCell {
				appendPiece(line[i:i+size], 0)
				marks++
			}
		} else if needsEscape(r) {
			piece := []byte(escapeRune(r))
			appendPiece(piece, len(piece))
		} else {
			appendPiece(line[i:i+size], displayWidth(r))
		}
		i += size
		consumed += size
	}
	if !cursorSeen {
		recordCursor()
	}
	newRow()
	if cursorSeen && !haveSnap && rowIdx == cursorShownRow {
		snap = append([]string(nil), all...)
		snapStart = allStart
		haveSnap = true
	}

	cursorCol := cursorAtCol
	if cursorCol == width {
		cursorCol = 0
	}
	lay := blockLayout{cursorRow: cursorShownRow, cursorCol: cursorCol}
	if rowIdx <= keep {
		lay.rows = all
		lay.start = allStart
		return lay
	}
	lay.rows = snap
	lay.start = snapStart
	return lay
}

// displayWidth returns the columns r takes: none for a zero-width rune, two for
// East Asian Wide and Fullwidth runes, one otherwise.
func displayWidth(r rune) int {
	if zeroWidthRune(r) {
		return 0
	}
	switch width.LookupRune(r).Kind() {
	case width.EastAsianWide, width.EastAsianFullwidth:
		return 2
	}
	return 1
}

// zeroWidthRune reports whether r takes no column: a combining mark of the
// categories Mn or Me joins the cell of the rune before it. Every other rune,
// including a format character, takes columns, and a format character is drawn
// escaped.
func zeroWidthRune(r rune) bool {
	return unicode.Is(unicode.Mn, r) || unicode.Is(unicode.Me, r)
}

// commitLocked draws the entered line as it stands and moves the cursor to
// column 0 of the row below the block, leaving the line on the screen.
func (e *editor) commitLocked(b *strings.Builder) {
	if !e.render {
		return
	}
	e.drawLocked(b)
	e.moveBelowLocked(b)
	e.above, e.drawn = 0, 0
}

// moveBelowLocked moves the cursor from its row in the drawn block to column 0
// of the row below the block.
func (e *editor) moveBelowLocked(b *strings.Builder) {
	b.WriteString("\r")
	last := e.drawn - 1
	if e.above > last {
		return
	}
	if down := last - e.above; down > 0 {
		fmt.Fprintf(b, "\x1b[%dB", down)
	}
	b.WriteString("\n")
}

// drawLocked moves to the top of the block it drew last time, erases it and
// draws it again at the current size.
func (e *editor) drawLocked(b *strings.Builder) {
	if !e.render || e.closed {
		return
	}
	e.moveToBlockStart(b)
	b.WriteString("\x1b[J")
	e.drawRowsLocked(b)
}

// moveToBlockStart moves the cursor to the first column of the top row of the
// block drawn last time.
func (e *editor) moveToBlockStart(b *strings.Builder) {
	b.WriteString("\r")
	if e.above > 0 {
		fmt.Fprintf(b, "\x1b[%dA", e.above)
	}
}

// drawRowsLocked draws the laid-out rows from the current position and places
// the cursor at the edit position.
func (e *editor) drawRowsLocked(b *strings.Builder) {
	lay := e.layoutLocked()
	for i, row := range lay.rows {
		if i > 0 {
			b.WriteString("\r\n")
		}
		b.WriteString(row)
	}
	cr := lay.cursorRow - lay.start
	cc := lay.cursorCol
	b.WriteString("\r")
	last := len(lay.rows) - 1
	if cr > last {
		b.WriteString("\n")
	} else if up := last - cr; up > 0 {
		fmt.Fprintf(b, "\x1b[%dA", up)
	}
	if cc > 0 {
		fmt.Fprintf(b, "\x1b[%dC", cc)
	}
	e.above = cr
	e.drawn = len(lay.rows)
}

func (e *editor) flushLocked(s string) error {
	if s == "" || e.closed {
		return nil
	}
	n, err := io.WriteString(e.out, s)
	if err == nil && n != len(s) {
		err = io.ErrShortWrite
	}
	return err
}
