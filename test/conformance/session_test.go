//go:build conformance

package conformance

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/test/conformance/lineproto"
)

// driverOptions configures one driver start: the account it runs as in the
// container mode, whether it takes --socket or --forward, its working
// directory and whether it runs isolated.
type driverOptions struct {
	Account string
	Socket  bool
	// Forward starts the driver with --forward naming the account's user Broker
	// socket and gives it a fresh TMPDIR for its own forwarding socket.
	Forward bool
	// Isolated gives the driver its own empty home and working directory.
	Isolated bool
	// Dir is the driver's working directory; empty keeps the mode's default.
	Dir string
}

// driverHandle is one running driver process.
type driverHandle struct {
	t       *testing.T
	s       *scenario
	account string
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	home    string
	work    string

	mu          sync.Mutex
	events      []lineproto.Event
	commands    []lineproto.Command
	results     map[string]lineproto.Event
	sent        map[string]bool
	protocolErr error
	readErr     error
	readerDone  chan struct{}
	exited      bool
	exitCode    int
	seq         int
	// expectedViolation lets the runner's own test exercise a driver that
	// breaks the protocol without the cleanup failing the test for it.
	expectedViolation bool
	// forward records whether the driver was started with Forward; a forwarding
	// driver holds one agent.
	forward    bool
	registered bool
}

// nextID returns an id no earlier command used.
func (d *driverHandle) nextID(prefix string) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.seq++
	return prefix + "-" + strconv.Itoa(d.seq)
}

// StartDriver starts one driver in this scenario.
func (s *scenario) StartDriver(lang *language, opts driverOptions) *driverHandle {
	s.t.Helper()
	dir, err := s.EnsureLanguage(lang)
	if err != nil {
		s.t.Fatalf("preparing the %s driver: %v", lang.name, err)
	}
	spec := s.driverLaunchSpec(lang, dir, opts)
	d := s.launch(spec)
	d.home, d.work = spec.home, spec.work
	d.forward = opts.Forward
	return d
}

// driverLaunchSpec builds the launch spec of one driver start without starting
// it: dir is the language's built program directory.
func (s *scenario) driverLaunchSpec(lang *language, dir string, opts driverOptions) launchSpec {
	command := filepath.Join(dir, lang.driverCommand)
	if lang.driverOnPath {
		// The command is a name the driver's search path resolves, such as the
		// node of the selection's runtime line.
		command = lang.driverCommand
	}
	argv := []string{command}
	for _, arg := range lang.driverArgs {
		argv = append(argv, strings.ReplaceAll(arg, programPlaceholder, dir))
	}
	switch {
	case opts.Forward:
		argv = append(argv, "--forward", s.userSocketPath())
	case opts.Socket:
		socket := s.brokerSocket
		if socket == "" {
			// The host mode always names a socket; a scenario with no Broker
			// names the one it would have started.
			socket = s.userSocketPath()
		}
		argv = append(argv, "--socket", socket)
	}

	account := opts.Account
	if account == "" {
		account = "conformance"
	}
	// lang is the runtime line's selection, so its search path entries are that
	// line's and come before the runtime base.
	path := driverPath(lang, dir, driverPathBase)
	spec := launchSpec{
		account: account,
		home:    "/home/conformance",
		work:    programRoot + "/work",
		env:     []string{"HOME=/home/conformance", "PATH=" + path},
		argv:    argv,
	}
	if s.mode == modeHost {
		home := s.t.TempDir()
		spec = launchSpec{
			home: home,
			work: s.t.TempDir(),
			env:  []string{"HOME=" + home, "PATH=" + driverPath(lang, dir, "/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin")},
			argv: argv,
		}
	}
	if opts.Isolated {
		if s.mode == modeContainer {
			base := "/home/conformance/isolated-" + strconv.FormatInt(time.Now().UnixNano(), 10)
			home, work := base+"/home", base+"/work"
			if out, err := s.containerExec("conformance", "mkdir", "-m", "0700", "-p", home, work); err != nil {
				s.t.Fatalf("creating the driver's isolated directories: %v: %s", err, out)
			}
			spec.home, spec.work = home, work
			spec.env[0] = "HOME=" + home
		} else {
			spec.home, spec.work = s.t.TempDir(), s.t.TempDir()
			spec.env[0] = "HOME=" + spec.home
		}
	}
	if opts.Dir != "" {
		spec.work = opts.Dir
	}
	if opts.Forward {
		spec.env = append(spec.env, "TMPDIR="+s.driverTMPDIR())
	}
	return spec
}

// driverTMPDIR returns a fresh TMPDIR for one forwarding driver.
func (s *scenario) driverTMPDIR() string {
	if s.mode == modeContainer {
		return s.containerForwardTMPDIR()
	}
	return s.hostForwardTMPDIR()
}

// dirEntries returns the names directly inside dir, hidden entries included.
func (s *scenario) dirEntries(account, dir string) ([]string, error) {
	if s.mode == modeContainer {
		out, err := s.containerExec(account, "ls", "-A", dir)
		if err != nil {
			return nil, err
		}
		return nonEmptyLines(out), nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names, nil
}

func nonEmptyLines(text string) []string {
	var lines []string
	for _, line := range strings.Split(text, "\n") {
		if line != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

// driverPathBase is the runtime half of a driver's search path in the
// container mode; it holds neither peers nor go.
const driverPathBase = "/usr/local/bin:/usr/bin:/bin"

// driverPath is the language's search path entries relative to its program
// directory, followed by the runtime entries every driver gets; it holds
// neither peers nor go.
func driverPath(lang *language, program, base string) string {
	entries := make([]string, 0, len(lang.pathEntries)+1)
	for _, entry := range lang.pathEntries {
		if filepath.IsAbs(entry) {
			entries = append(entries, entry)
		} else {
			entries = append(entries, filepath.Join(program, entry))
		}
	}
	entries = append(entries, base)
	return strings.Join(entries, ":")
}

// StartRawDriver starts an arbitrary program with the line protocol's pipes,
// used by the runner's own test.
func (s *scenario) StartRawDriver(argv, env []string) *driverHandle {
	spec := launchSpec{
		account: "conformance",
		work:    programRoot + "/work",
		env:     append([]string{"HOME=/home/conformance", "PATH=/usr/local/bin:/usr/bin:/bin"}, env...),
		argv:    argv,
	}
	if s.mode == modeHost {
		spec = launchSpec{
			work: s.t.TempDir(),
			env:  append([]string{"HOME=" + s.t.TempDir(), "PATH=/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"}, env...),
			argv: argv,
		}
	}
	return s.launch(spec)
}

// launchSpec is one program to run for a driver.
type launchSpec struct {
	account string
	home    string
	work    string
	env     []string
	argv    []string
}

// launch starts the program with the line protocol's pipes and collects its
// events.
func (s *scenario) launch(spec launchSpec) *driverHandle {
	s.t.Helper()
	var cmd *exec.Cmd
	account := spec.account
	if s.mode == modeContainer {
		args := []string{"exec", "-i", "-u", spec.account}
		if spec.work != "" {
			args = append(args, "-w", spec.work)
		}
		for _, e := range spec.env {
			args = append(args, "-e", e)
		}
		args = append(args, s.containerID)
		args = append(args, spec.argv...)
		cmd = exec.Command("docker", args...)
	} else {
		account = ""
		cmd = exec.Command(spec.argv[0], spec.argv[1:]...)
		cmd.Dir = spec.work
		cmd.Env = spec.env
	}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		s.t.Fatalf("opening the driver's standard input: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		s.t.Fatalf("opening the driver's standard output: %v", err)
	}
	stderr := &strings.Builder{}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		s.t.Fatalf("starting the driver: %v", err)
	}

	d := &driverHandle{t: s.t, s: s, account: account, cmd: cmd, stdin: stdin, results: map[string]lineproto.Event{}, sent: map[string]bool{}, readerDone: make(chan struct{})}
	s.t.Cleanup(func() {
		_ = stdin.Close()
		if !d.waitFor(d.hasExited, 10*time.Second) {
			_ = cmd.Process.Kill()
			d.waitFor(d.hasExited, 10*time.Second)
		}
		d.mu.Lock()
		protocolErr := d.protocolErr
		expected := d.expectedViolation
		d.mu.Unlock()
		if protocolErr != nil && !expected {
			// A protocol violation fails the scenario even when no command was
			// waiting for an answer at the time.
			s.t.Errorf("the driver broke the line protocol: %v", protocolErr)
		}
		if s.t.Failed() {
			if stderr.Len() > 0 {
				s.t.Logf("driver standard error:\n%s", stderr.String())
			}
			s.t.Logf("driver commands and events:\n%s", d.log())
		}
	})
	go d.read(stdout)
	go func() {
		// The reader must finish before Wait, because Wait closes the pipe and
		// a line the driver wrote last could otherwise be lost.
		<-d.readerDone
		err := cmd.Wait()
		d.mu.Lock()
		d.exited = true
		if err != nil {
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) {
				d.exitCode = exitErr.ExitCode()
			} else {
				d.exitCode = -1
			}
		}
		d.mu.Unlock()
	}()
	return d
}

func (d *driverHandle) read(stdout io.Reader) {
	defer close(d.readerDone)
	reader := lineproto.NewReader(stdout)
	for {
		ev, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return
		}
		if err != nil {
			d.mu.Lock()
			d.readErr = err
			d.mu.Unlock()
			return
		}
		d.mu.Lock()
		d.events = append(d.events, ev)
		switch ev.Event {
		case "result":
			switch {
			case !d.sent[ev.ID]:
				d.protocolErr = fmt.Errorf("a result names %q, which no command used", ev.ID)
			case d.results[ev.ID].Event == "result":
				d.protocolErr = fmt.Errorf("a second result answers command %q", ev.ID)
			default:
				d.results[ev.ID] = ev
			}
		case "state", "registered", "membership", "session_value", "dropped", "message", "file":
		case "fatal":
			d.protocolErr = fmt.Errorf("the driver wrote a fatal event: %s", ev.Error)
		default:
			d.protocolErr = fmt.Errorf("the driver wrote the unknown event %q", ev.Event)
		}
		d.mu.Unlock()
	}
}

func (d *driverHandle) hasExited() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.exited
}

// Do writes one command and returns its result, failing the scenario when no
// result arrives in time, when the driver exits early, writes a fatal event or
// writes a line that is not one JSON object.
func (d *driverHandle) Do(c lineproto.Command) lineproto.Event {
	d.t.Helper()
	ev, err := d.do(c)
	if err != nil {
		d.t.Fatalf("%v\n%s", err, d.log())
	}
	return ev
}

// do is Do without the test failure, for the runner's own test.
func (d *driverHandle) do(c lineproto.Command) (lineproto.Event, error) {
	d.t.Helper()
	data, err := json.Marshal(c)
	if err != nil {
		return lineproto.Event{}, fmt.Errorf("marshalling the %q command: %w", c.Cmd, err)
	}
	d.mu.Lock()
	if d.forward && c.Cmd == "register" && d.registered {
		d.mu.Unlock()
		return lineproto.Event{}, fmt.Errorf("a forwarding driver holds one agent, and this driver already registered an agent")
	}
	d.commands = append(d.commands, c)
	d.sent[c.ID] = true
	d.mu.Unlock()
	if _, err := d.stdin.Write(append(data, '\n')); err != nil {
		return lineproto.Event{}, fmt.Errorf("writing the %q command: %w", c.Cmd, err)
	}

	bound := 30 * time.Second
	if c.TimeoutMS > 0 {
		bound = time.Duration(c.TimeoutMS)*time.Millisecond + 10*time.Second
	}
	d.waitFor(func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.readErr != nil || d.protocolErr != nil || d.exited {
			return true
		}
		_, ok := d.results[c.ID]
		return ok
	}, bound)
	d.mu.Lock()
	result := d.results[c.ID]
	readErr := d.readErr
	protocolErr := d.protocolErr
	exited := d.exited
	d.mu.Unlock()
	// A result the driver wrote just before exiting is still its answer.
	if result.Event == "result" && result.ID == c.ID {
		if d.forward && c.Cmd == "register" && result.OK {
			d.mu.Lock()
			d.registered = true
			d.mu.Unlock()
		}
		return result, nil
	}
	if protocolErr != nil {
		return lineproto.Event{}, protocolErr
	}
	if readErr != nil {
		return lineproto.Event{}, fmt.Errorf("the driver wrote a line that is not one JSON object: %w", readErr)
	}
	if exited {
		return lineproto.Event{}, fmt.Errorf("the driver exited before answering the %q command", c.Cmd)
	}
	return lineproto.Event{}, fmt.Errorf("the driver answered no %q command within %s", c.Cmd, bound)
}

// protocolError returns the protocol violation the driver wrote, if any.
func (d *driverHandle) protocolError() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.protocolErr
}

// expectProtocolViolation marks a protocol violation as the point of this
// driver, so the cleanup does not report it.
func (d *driverHandle) expectProtocolViolation() {
	d.mu.Lock()
	d.expectedViolation = true
	d.mu.Unlock()
}

// Expect waits for an event matching pred and returns it, failing the scenario
// when the driver has broken the protocol, even if the event arrives.
func (d *driverHandle) Expect(pred func(lineproto.Event) bool, timeout time.Duration) lineproto.Event {
	d.t.Helper()
	ev, err := d.expect(pred, timeout)
	if err != nil {
		d.t.Fatalf("%v\n%s", err, d.log())
	}
	return ev
}

// expect is Expect without the test failure, for the runner's own test.
func (d *driverHandle) expect(pred func(lineproto.Event) bool, timeout time.Duration) (lineproto.Event, error) {
	var found lineproto.Event
	ok := d.waitFor(func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.protocolErr != nil || d.readErr != nil {
			return true
		}
		for _, ev := range d.events {
			if pred(ev) {
				found = ev
				return true
			}
		}
		return false
	}, timeout)
	d.mu.Lock()
	protocolErr := d.protocolErr
	readErr := d.readErr
	d.mu.Unlock()
	if protocolErr != nil {
		return lineproto.Event{}, protocolErr
	}
	if readErr != nil {
		return lineproto.Event{}, fmt.Errorf("the driver wrote a line that is not one JSON object: %w", readErr)
	}
	if !ok {
		return lineproto.Event{}, fmt.Errorf("the expected event did not arrive within %s", timeout)
	}
	return found, nil
}

// Events returns a copy of every event received so far.
func (d *driverHandle) Events() []lineproto.Event {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]lineproto.Event(nil), d.events...)
}

// Exit closes the driver's input and requires exit status 0 and no protocol
// violation.
func (d *driverHandle) Exit() {
	d.t.Helper()
	if err := d.exit(); err != nil {
		d.t.Fatalf("%v\n%s", err, d.log())
	}
}

// exit is Exit without the test failure, for the runner's own test.
func (d *driverHandle) exit() error {
	_ = d.stdin.Close()
	if !d.waitFor(d.hasExited, 30*time.Second) {
		return fmt.Errorf("the driver did not exit within 30s")
	}
	d.mu.Lock()
	code := d.exitCode
	protocolErr := d.protocolErr
	d.mu.Unlock()
	if protocolErr != nil {
		return protocolErr
	}
	if code != 0 {
		return fmt.Errorf("the driver exited with status %d", code)
	}
	return nil
}

// waitFor polls cond until it is true or the timeout passes.
func (d *driverHandle) waitFor(cond func() bool, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// log returns the driver's commands and events, for a failure's test log.
func (d *driverHandle) log() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	var b strings.Builder
	for _, c := range d.commands {
		data, _ := json.Marshal(c)
		b.WriteString("> " + string(data) + "\n")
	}
	for _, ev := range d.events {
		data, _ := json.Marshal(ev)
		b.WriteString("< " + string(data) + "\n")
	}
	if d.readErr != nil {
		b.WriteString("! " + d.readErr.Error() + "\n")
	}
	return b.String()
}
