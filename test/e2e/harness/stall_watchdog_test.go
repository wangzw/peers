package harness

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// TestStallWatchdogDelay checks that the watchdog fires before the call's bound
// but after the product's own latest end of it, for every tool.
func TestStallWatchdogDelay(t *testing.T) {
	tools := []string{
		"list_agents", "send_message", "connect_broker",
		"list_topics", "join_topic", "leave_topic",
		"get_config", "set_config", "set_broker_online", "list_brokers",
		"disconnect_broker", "create_pairing_key",
		"send_file", "accept_file", "decline_file", "cancel_transfer", "list_transfers",
	}
	for _, tool := range tools {
		bound := ToolPollBound(tool)
		delay := stallWatchdogDelay(bound)
		if bound-pollBoundMargin >= delay || delay >= bound {
			t.Errorf("%s: trigger %s is not between %s and its %s poll bound",
				tool, delay, bound-pollBoundMargin, bound)
		}
	}
	if got := stallWatchdogDelay(14 * time.Second); got != 13*time.Second+500*time.Millisecond {
		t.Errorf("stallWatchdogDelay(14s) = %s, want 13.5s", got)
	}
	if got := stallWatchdogDelay(60 * time.Second); got != 59*time.Second+500*time.Millisecond {
		t.Errorf("stallWatchdogDelay(60s) = %s, want 59.5s", got)
	}
	if got := stallWatchdogDelay(pollBoundMargin / 2); got != 0 {
		t.Errorf("stallWatchdogDelay(%s) = %s, want no trigger", pollBoundMargin/2, got)
	}
}

// TestStallWatchdogArmsOnlyInsideAConsistencySample checks that a poll call is
// watched inside a ConsistentlyPoll sample and not inside an eventually loop,
// whose later poll can absorb a stall.
func TestStallWatchdogArmsOnlyInsideAConsistencySample(t *testing.T) {
	tb := &recordTB{}
	var armedInSample, armedInEventually bool
	ConsistentlyPoll(tb, 20*time.Millisecond, time.Second, "the invariant", nil, func(time.Time) Observation {
		armedInSample = inStallWatchSample(tb)
		return Observed(true, "")
	})
	eventuallyUntil(tb, time.Now().Add(20*time.Millisecond), 20*time.Millisecond, "the condition", func(time.Time) (bool, string) {
		armedInEventually = inStallWatchSample(tb)
		return true, ""
	})
	if !armedInSample {
		t.Error("a ConsistentlyPoll sample did not arm the stall watchdog")
	}
	if armedInEventually {
		t.Error("an eventually condition armed the stall watchdog, which would end a passing test's server")
	}
	if inStallWatchSample(tb) {
		t.Error("the stall watchdog stayed armed after the sample")
	}
}

type armRecordingBackend struct {
	blockingBackend
	lastArm bool
}

func (b *armRecordingBackend) callErrWithin(_ time.Duration, _ time.Time, _, _ string, _ map[string]any, arm bool) (Result, error) {
	b.lastArm = arm
	return Result{}, nil
}

// TestPollCallArmsOnlyInsideAConsistencySample checks that PollCall passes the
// sample state through to the backend: a ConsistentlyPoll sample arms the
// watchdog and an EventuallyPoll condition does not.
func TestPollCallArmsOnlyInsideAConsistencySample(t *testing.T) {
	backend := &armRecordingBackend{}
	s := &Session{name: "arm", impl: backend}
	tb := &recordTB{}

	EventuallyPoll(tb, TopicCallWaitBound, "the condition", func(deadline time.Time) (bool, string) {
		_, _ = s.PollCallWithin(tb, deadline, time.Second, "list_topics", nil)
		return true, ""
	})
	if backend.lastArm {
		t.Error("PollCall armed the stall watchdog inside an EventuallyPoll condition")
	}

	ConsistentlyPoll(tb, 20*time.Millisecond, time.Second, "the invariant", nil, func(deadline time.Time) Observation {
		_, _ = s.PollCallWithin(tb, deadline, time.Second, "list_topics", nil)
		return Observed(true, "")
	})
	if !backend.lastArm {
		t.Error("PollCall did not arm the stall watchdog inside a ConsistentlyPoll sample")
	}
}

// TestSessionCallArmsTheStallWatchdog checks that a single Session.Call arms the
// watchdog and the call paths whose caller may retry do not.
func TestSessionCallArmsTheStallWatchdog(t *testing.T) {
	backend := &armRecordingBackend{}
	s := &Session{name: "arm", impl: backend}
	tb := &recordTB{}

	s.Call(tb, "list_topics", nil)
	if !backend.lastArm {
		t.Error("Session.Call did not arm the stall watchdog")
	}
	backend.lastArm = true
	_, _ = s.CallErrWithin(time.Second, "list_topics", nil)
	if backend.lastArm {
		t.Error("CallErrWithin armed the stall watchdog, whose caller may retry")
	}
	backend.lastArm = true
	_, _ = s.CallErr("list_topics", nil)
	if backend.lastArm {
		t.Error("CallErr armed the stall watchdog, whose caller may retry")
	}
}

// TestRunStallWatchFires checks that the watchdog dumps once its delay has
// elapsed while the call is still running.
func TestRunStallWatchFires(t *testing.T) {
	dumps := 0
	if !runStallWatch(time.Millisecond, make(chan struct{}), func() { dumps++ }) {
		t.Fatal("runStallWatch reported no fire with an open done channel")
	}
	if dumps != 1 {
		t.Fatalf("dump ran %d times, want 1", dumps)
	}
}

// TestRunStallWatchStopsWhenCallReturns checks that a call that finishes before
// the delay keeps the watchdog from dumping.
func TestRunStallWatchStopsWhenCallReturns(t *testing.T) {
	done := make(chan struct{})
	close(done)
	dumps := 0
	if runStallWatch(time.Hour, done, func() { dumps++ }) {
		t.Fatal("runStallWatch reported a fire after the call finished")
	}
	if dumps != 0 {
		t.Fatalf("dump ran %d times, want 0", dumps)
	}
}

// TestProcStatCommState checks that the command name and state letter survive a
// command name containing spaces and parentheses.
func TestProcStatCommState(t *testing.T) {
	cases := []struct {
		stat string
		comm string
		code string
	}{
		{"1234 (peers) S 1 2 3", "peers", "S"},
		{"1234 (peers mcp) R 1 2 3", "peers mcp", "R"},
		{"1234 (a (b)) D 1 2 3", "a (b)", "D"},
		{"1234 (peers)", "peers", "?"},
		{"no parentheses", "", "?"},
		{"", "", "?"},
	}
	for _, c := range cases {
		comm, code := procStatCommState(c.stat)
		if comm != c.comm || code != c.code {
			t.Errorf("procStatCommState(%q) = (%q, %q), want (%q, %q)", c.stat, comm, code, c.comm, c.code)
		}
	}
}

// TestReadProcStateDir checks that the state and thread lines of a /proc
// directory are formatted for the test log.
func TestReadProcStateDir(t *testing.T) {
	dir := t.TempDir()
	write := func(path, body string) {
		t.Helper()
		full := filepath.Join(dir, path)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("status", "Name:\tpeers\nState:\tS (sleeping)\nThreads:\t2\nPid:\t1234\n")
	write("task/1234/stat", "1234 (peers mcp) R 1 2 3\n")
	write("task/1234/wchan", "futex_wait_queue\n")
	write("task/1234/syscall", "202 0x1 0x2\n")
	write("task/5678/stat", "5678 (peers mcp) S 1 2 3\n")

	states, err := readProcStateDir(dir)
	if err != nil {
		t.Fatalf("readProcStateDir: %v", err)
	}
	for _, want := range []string{
		"State:\tS (sleeping)",
		"Threads:\t2",
		`thread 1234: state R (running) comm "peers mcp" wchan futex_wait_queue syscall 202 0x1 0x2`,
		`thread 5678: state S (sleeping) comm "peers mcp"`,
	} {
		if !strings.Contains(states, want) {
			t.Errorf("states do not contain %q:\n%s", want, states)
		}
	}
}

// TestReadProcStateDirWithoutTask checks that a directory without a task tree
// still reports the status lines and the error.
func TestReadProcStateDirWithoutTask(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "status"), []byte("State:\tR (running)\nThreads:\t1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	states, err := readProcStateDir(dir)
	if err == nil {
		t.Fatal("readProcStateDir returned no error without a task directory")
	}
	if !strings.Contains(states, "State:\tR (running)") {
		t.Errorf("states do not carry the status line:\n%s", states)
	}
}

// TestStallWatchdogDumpsBlockedCall checks that a ConsistentlyPoll sample still
// running at the watchdog trigger ends the MCP server and leaves the crash dump
// in the test log, with the /proc thread states and a busy goroutine on another
// thread on Linux.
func TestStallWatchdogDumpsBlockedCall(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	host := NewLocalHost(t, LocalOptions{Name: "watchdog"})
	s := host.StartSession(t, SessionSpec{
		Name:     "blocked",
		StartMCP: true,
		Path:     executable,
		Env: map[string]string{
			"E2E_HARNESS_STUB": "mcp",
			"STUB_BUSY_LOOPS":  "1",
		},
	})
	defer s.End(t)

	// The dump logs through the session's TB, so inject a recorder to assert the
	// dump content rather than the server's own standard error.
	rec := &recordTB{}
	s.impl.(*localSession).tb = rec

	const (
		window    = 20 * time.Second
		pollBound = 2 * time.Second
	)
	start := time.Now()
	msg := captureFatal(t, rec, func() {
		ConsistentlyPoll(rec, window, pollBound, "the blocked sample", nil, func(deadline time.Time) Observation {
			_, err := s.PollCallWithin(rec, deadline, pollBound, "block", nil)
			if err != nil {
				return Unobservable(err.Error())
			}
			return Observed(true, "")
		})
	})
	elapsed := time.Since(start)

	if msg == "" {
		t.Fatal("the blocked sample returned without failing")
	}
	if !strings.Contains(msg, "sample stalled") {
		t.Fatalf("the sample failure %q does not report the stall", msg)
	}
	if trigger := pollBound - pollBoundMargin/2; elapsed < trigger {
		t.Fatalf("the sample ended after %s, before the watchdog trigger at %s", elapsed, trigger)
	}
	if elapsed > window {
		t.Fatalf("the sample ran for %s, past its %s window", elapsed, window)
	}

	logged := strings.Join(rec.logsSnapshot(), "\n")
	wants := []string{"SIGQUIT: quit", "goroutine "}
	if runtime.GOOS == "linux" {
		// The thread lines come from /proc, which only Linux has.
		wants = append(wants, "thread ")
	}
	if runtime.GOOS == "linux" && !raceEnabled {
		// Linux crash mode shows a busy goroutine on another thread; the
		// detector reschedules it too often to be running at the dump.
		wants = append(wants, "stubBusyLoop")
	}
	for _, want := range wants {
		if !strings.Contains(logged, want) {
			t.Errorf("the watchdog log does not contain %q:\n%s", want, logged)
		}
	}
}

// TestLogStacksKeepsEveryThreadBlock checks that a local session's LogStacks
// logs the first crash block, which holds every goroutine: crash mode starts
// each later thread block with the same marker and logs only that thread.
func TestLogStacksKeepsEveryThreadBlock(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	host := NewLocalHost(t, LocalOptions{Name: "logstacks"})
	marker := filepath.Join(t.TempDir(), "blocked")
	s := host.StartSession(t, SessionSpec{
		Name:     "blocked",
		StartMCP: true,
		Path:     executable,
		Env: map[string]string{
			"E2E_HARNESS_STUB":  "mcp",
			"STUB_BLOCK_MARKER": marker,
		},
	})
	defer s.End(t)

	callDone := make(chan error, 1)
	go func() {
		_, err := s.CallErr("block", nil)
		callDone <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the block tool did not start within 5s")
		}
		time.Sleep(10 * time.Millisecond)
	}

	rec := &recordTB{}
	s.LogStacks(rec)
	logged := strings.Join(rec.logsSnapshot(), "\n")
	t.Logf("SIGQUIT markers in the logged dump: %d", strings.Count(logged, "SIGQUIT: quit"))
	if !strings.Contains(logged, "runHarnessMCPStub.func1") {
		t.Errorf("the logged dump does not hold the blocked handler goroutine:\n%s", tail(logged, 60))
	}

	select {
	case err := <-callDone:
		if err == nil {
			t.Error("the blocked call returned no error after the MCP server exited")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the blocked call did not return after SIGQUIT")
	}
}
