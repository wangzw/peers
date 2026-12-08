package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"
)

// sigstubHelperEnv marks the re-executed test binary as the sigstub child; its
// value is the log path.
const sigstubHelperEnv = "RSPROBE_SIGSTUB_LOG"

// TestSigstubHelper serves "rsprobe sigstub" as the child half of
// TestSigstubLogsAndIgnoresSignals, and skips otherwise.
func TestSigstubHelper(t *testing.T) {
	logPath := os.Getenv(sigstubHelperEnv)
	if logPath == "" {
		t.Skip("sigstub child process only")
	}
	if err := cmdSigstub([]string{"--log", logPath}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// TestSigstubLogsAndIgnoresSignals checks that the stub logs start and signal
// events and stays alive after them.
func TestSigstubLogsAndIgnoresSignals(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "sigstub.jsonl")
	cmd := exec.Command(os.Args[0], "-test.run=^TestSigstubHelper$")
	cmd.Env = append(os.Environ(),
		sigstubHelperEnv+"="+logPath,
		"CLAUDE_CODE_MESSAGING_SOCKET=/tmp/rs/sigstub.sock",
	)
	// Keep standard input open: a closed stdin would make the stub log
	// stdin-eof before the signals and the test wants the signal sequence only.
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	defer func() { _ = stdin.Close() }()
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start sigstub: %v", err)
	}

	exited := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		select {
		case <-exited:
		case <-time.After(eventTimeout):
			t.Errorf("sigstub did not exit after SIGKILL")
		}
	})

	// The start line is written after the signal handlers are installed, so its
	// appearance also tells us that sending SIGINT at once is safe.
	if !waitUntil(5*time.Second, func() bool {
		events := readSigstubEvents(t, logPath)
		return len(events) > 0 && events[0].Event == "start"
	}) {
		t.Fatalf("no start record in %s", logPath)
	}
	start := readSigstubEvents(t, logPath)[0]
	if start.PID != cmd.Process.Pid {
		t.Errorf("start pid = %d, want %d", start.PID, cmd.Process.Pid)
	}
	if start.PPID != os.Getpid() {
		t.Errorf("start ppid = %d, want %d", start.PPID, os.Getpid())
	}
	if start.MessagingSock == nil || *start.MessagingSock != "/tmp/rs/sigstub.sock" {
		t.Errorf("start messaging_socket = %v, want /tmp/rs/sigstub.sock", start.MessagingSock)
	}
	if start.TMonNs != 0 {
		t.Errorf("start t_mono_ns = %d, want 0", start.TMonNs)
	}

	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM} {
		if err := cmd.Process.Signal(sig); err != nil {
			t.Fatalf("send %s: %v", signalName(sig), err)
		}
		want := signalName(sig)
		if !waitUntil(5*time.Second, func() bool {
			return countSignals(readSigstubEvents(t, logPath), want) > 0
		}) {
			t.Fatalf("no %s record in %s", want, logPath)
		}
	}

	// A stub that exits on a signal would have closed exited by now.
	select {
	case <-exited:
		t.Fatalf("sigstub exited after signals: %v", waitErr)
	case <-time.After(500 * time.Millisecond):
	}

	sigs := signalEvents(readSigstubEvents(t, logPath))
	if len(sigs) != 2 {
		t.Fatalf("got %d signal records, want 2: %+v", len(sigs), sigs)
	}
	if sigs[0].Sig != "SIGINT" || sigs[1].Sig != "SIGTERM" {
		t.Fatalf("signal order = %q, %q, want SIGINT, SIGTERM", sigs[0].Sig, sigs[1].Sig)
	}
	if sigs[0].TMonNs > sigs[1].TMonNs {
		t.Errorf("signal times %d, %d are not monotonic", sigs[0].TMonNs, sigs[1].TMonNs)
	}
}

// startSigstub runs the sigstub child and waits for its start event.
type sigstubProcess struct {
	cmd     *exec.Cmd
	logPath string
	exited  chan struct{}
	waitErr error
}

func startSigstub(t *testing.T) *sigstubProcess {
	t.Helper()
	logPath := filepath.Join(t.TempDir(), "sigstub.jsonl")
	cmd := exec.Command(os.Args[0], "-test.run=^TestSigstubHelper$")
	cmd.Env = append(os.Environ(), sigstubHelperEnv+"="+logPath)
	// Keep standard input open: a closed stdin would make the stub log
	// stdin-eof before the signals and the tests want the signal sequence.
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start sigstub: %v", err)
	}

	p := &sigstubProcess{cmd: cmd, logPath: logPath, exited: make(chan struct{})}
	go func() {
		p.waitErr = cmd.Wait()
		close(p.exited)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		select {
		case <-p.exited:
		case <-time.After(eventTimeout):
			t.Errorf("sigstub did not exit after SIGKILL")
		}
		_ = stdin.Close()
	})

	if !waitUntil(5*time.Second, func() bool {
		events := readSigstubEvents(t, logPath)
		return len(events) > 0 && events[0].Event == "start"
	}) {
		t.Fatalf("no start record in %s", logPath)
	}
	return p
}

// TestSigstubLogsSignalsOutsideTheOldSet checks that a catchable signal the
// stub did not previously handle is logged while the stub keeps running, and
// that a SIGKILLed stub leaves no exit event. A vanished stub without an exit
// event is consistent with SIGKILL; only a trace's killed-by line proves it.
func TestSigstubLogsSignalsOutsideTheOldSet(t *testing.T) {
	p := startSigstub(t)
	// A macOS probe showed that an externally sent SIGPIPE never reaches a
	// signal.Notify channel: the stub kept running and logged none of ten
	// sends, and a SIGPIPE sent to the test process itself, Notify installed,
	// was not delivered either. The runtime ignores SIGPIPE on darwin because
	// macOS does not report the thread it originated on
	// (golang.org/issue/33384). SIGQUIT and SIGUSR1 already prove that a
	// catchable signal outside the stub's old set is recorded.
	signals := []syscall.Signal{syscall.SIGQUIT, syscall.SIGUSR1}
	if runtime.GOOS != "darwin" {
		signals = append(signals, syscall.SIGPIPE)
	}
	for _, sig := range signals {
		if err := p.cmd.Process.Signal(sig); err != nil {
			t.Fatalf("send %s: %v", signalName(sig), err)
		}
	}
	for _, sig := range signals {
		want := signalName(sig)
		if !waitUntil(5*time.Second, func() bool {
			return countSignals(readSigstubEvents(t, p.logPath), want) > 0
		}) {
			t.Fatalf("no %s record in %s", want, p.logPath)
		}
	}
	select {
	case <-p.exited:
		t.Fatalf("sigstub exited after signals: %v", p.waitErr)
	case <-time.After(500 * time.Millisecond):
	}
	if hasSigstubEvent(readSigstubEvents(t, p.logPath), "exit") {
		t.Fatalf("sigstub wrote an exit event without returning")
	}

	if err := p.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill sigstub: %v", err)
	}
	select {
	case <-p.exited:
	case <-time.After(eventTimeout):
		t.Fatalf("sigstub did not exit after SIGKILL")
	}
	if hasSigstubEvent(readSigstubEvents(t, p.logPath), "exit") {
		t.Fatalf("a SIGKILLed sigstub wrote an exit event; a vanished stub would then not be consistent with SIGKILL")
	}
}

// TestSigstubEventsCarryWallClock checks that every event has a wall-clock time
// in the test's own clock and that it measures the same intervals as t_mono_ns.
func TestSigstubEventsCarryWallClock(t *testing.T) {
	before := time.Now()
	p := startSigstub(t)
	if err := p.cmd.Process.Signal(syscall.SIGINT); err != nil {
		t.Fatalf("send SIGINT: %v", err)
	}
	if !waitUntil(5*time.Second, func() bool {
		return countSignals(readSigstubEvents(t, p.logPath), "SIGINT") > 0
	}) {
		t.Fatalf("no SIGINT record in %s", p.logPath)
	}
	after := time.Now()

	events := readSigstubEvents(t, p.logPath)
	if len(events) < 2 {
		t.Fatalf("got %d events, want at least 2", len(events))
	}
	for _, ev := range events {
		if ev.TWallNs == 0 {
			t.Errorf("%s event has no wall-clock time", ev.Event)
			continue
		}
		wall := time.Unix(0, ev.TWallNs)
		if wall.Before(before.Add(-2*time.Second)) || wall.After(after.Add(2*time.Second)) {
			t.Errorf("%s wall clock %v is outside the test's %v..%v", ev.Event, wall, before, after)
		}
	}

	start, sig := events[0], signalEvents(events)[0]
	wallElapsed := time.Duration(sig.TWallNs - start.TWallNs)
	monoElapsed := time.Duration(sig.TMonNs - start.TMonNs)
	if d := wallElapsed - monoElapsed; d < -time.Second || d > time.Second {
		t.Errorf("wall-clock and monotonic intervals differ by %v", d)
	}
}

// TestSigstubSignalSet checks that the stub subscribes to every catchable
// signal a probe reports and not to SIGURG, which the runtime sends itself.
func TestSigstubSignalSet(t *testing.T) {
	have := make(map[syscall.Signal]bool)
	for _, sig := range sigstubSignals() {
		s, ok := sig.(syscall.Signal)
		if !ok {
			t.Fatalf("signal set entry %v is not a syscall.Signal", sig)
		}
		have[s] = true
	}
	if have[syscall.SIGURG] {
		t.Error("signal set includes SIGURG, which the runtime sends itself for preemption")
	}
	want := []syscall.Signal{
		syscall.SIGHUP, syscall.SIGINT, syscall.SIGQUIT, syscall.SIGILL,
		syscall.SIGTRAP, syscall.SIGABRT, syscall.SIGBUS, syscall.SIGFPE,
		syscall.SIGUSR1, syscall.SIGSEGV, syscall.SIGUSR2, syscall.SIGPIPE,
		syscall.SIGALRM, syscall.SIGTERM, syscall.SIGCHLD, syscall.SIGCONT,
		syscall.SIGTSTP, syscall.SIGTTIN, syscall.SIGTTOU, syscall.SIGXCPU,
		syscall.SIGXFSZ, syscall.SIGVTALRM, syscall.SIGPROF, syscall.SIGWINCH,
		syscall.SIGIO, syscall.SIGSYS,
	}
	for _, sig := range want {
		if !have[sig] {
			t.Errorf("signal set does not include %s", signalName(sig))
		}
	}
	checkSigstubPlatformSignals(t, have)
}

// TestSigstubRecordsSIGINTAfterUrgentBurst checks that a burst of SIGURG, the
// signal the Go runtime sends itself to preempt a goroutine, cannot displace an
// externally sent SIGINT from the stub's record. The intermittent missing SIGINT
// in the probe was this race, so the test repeats it.
func TestSigstubRecordsSIGINTAfterUrgentBurst(t *testing.T) {
	const (
		rounds = 200
		burst  = 16
	)
	var dropped []int
	for round := 0; round < rounds; round++ {
		p := startSigstub(t)
		for i := 0; i < burst; i++ {
			if err := p.cmd.Process.Signal(syscall.SIGURG); err != nil {
				t.Fatalf("round %d: send SIGURG: %v", round, err)
			}
		}
		if err := p.cmd.Process.Signal(syscall.SIGINT); err != nil {
			t.Fatalf("round %d: send SIGINT: %v", round, err)
		}
		if !waitUntil(2*time.Second, func() bool {
			return countSignals(readSigstubEvents(t, p.logPath), "SIGINT") > 0
		}) {
			dropped = append(dropped, round)
		}
		_ = p.cmd.Process.Kill()
		select {
		case <-p.exited:
		case <-time.After(eventTimeout):
			t.Fatalf("round %d: sigstub did not exit after SIGKILL", round)
		}
	}
	if len(dropped) > 0 {
		t.Fatalf("SIGINT was not recorded in %d of %d rounds: rounds %v",
			len(dropped), rounds, dropped)
	}
}

func hasSigstubEvent(events []sigstubEvent, name string) bool {
	for _, ev := range events {
		if ev.Event == name {
			return true
		}
	}
	return false
}

func waitUntil(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return cond()
}

func readSigstubEvents(t testing.TB, path string) []sigstubEvent {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer func() { _ = f.Close() }()

	var events []sigstubEvent
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var ev sigstubEvent
		if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
			continue
		}
		events = append(events, ev)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("reading %s: %v", path, err)
		return nil
	}
	return events
}

// TestReadSigstubEventsReportsScannerError is the sigstub counterpart of
// TestReadInboxstubEventsReportsScannerError: a line over the scanner's limit
// fails the read instead of truncating it silently.
func TestReadSigstubEventsReportsScannerError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sigstub.jsonl")
	oversized := `{"event":"oversized","sig":"` + strings.Repeat("x", 70*1024) + `"}`
	content := strings.Join([]string{
		`{"event":"start","t_mono_ns":0}`,
		oversized,
		`{"event":"exit","t_mono_ns":5}`,
	}, "\n") + "\n"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("writing the event file: %v", err)
	}

	rec := &recordingTB{}
	events := readSigstubEvents(rec, path)

	if rec.fatal == "" {
		t.Fatalf("a line over %d bytes was not reported; got %d events", bufio.MaxScanTokenSize, len(events))
	}
	if !strings.Contains(rec.fatal, path) {
		t.Errorf("failure %q does not name %s", rec.fatal, path)
	}
	if !strings.Contains(rec.fatal, bufio.ErrTooLong.Error()) {
		t.Errorf("failure %q does not name %v", rec.fatal, bufio.ErrTooLong)
	}
}

func signalEvents(events []sigstubEvent) []sigstubEvent {
	var out []sigstubEvent
	for _, ev := range events {
		if ev.Event == "signal" {
			out = append(out, ev)
		}
	}
	return out
}

func countSignals(events []sigstubEvent, name string) int {
	n := 0
	for _, ev := range signalEvents(events) {
		if ev.Sig == name {
			n++
		}
	}
	return n
}
