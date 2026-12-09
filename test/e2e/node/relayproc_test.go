package node

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/procsig"
)

// newRelayAgent returns a node agent whose child processes are this test binary
// run as a stand-in.
func newRelayAgent(t *testing.T) *Agent {
	t.Helper()
	path := os.Getenv("PATH")
	if path == "" {
		path = "/usr/bin:/bin"
	}
	env := BaseEnv{Home: t.TempDir(), Path: path}
	tb := NewTB("relay-test", t.TempDir())
	agent := NewAgent(tb, env, os.Args[0], t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })
	return agent
}

// relayStubEnv returns the environment of one relay stand-in writing its files
// under dir. STUB_RELAY_MODE selects the stand-in's behaviour.
func relayStubEnv(dir, mode string) map[string]string {
	return map[string]string{
		"E2E_NODE_STUB":      "relay-proc",
		"STUB_RELAY_MODE":    mode,
		"STUB_RELAY_STATUS":  filepath.Join(dir, "status.json"),
		"STUB_RELAY_ARGV0":   filepath.Join(dir, "argv0.txt"),
		"STUB_RELAY_ARGS":    filepath.Join(dir, "args.txt"),
		"STUB_RELAY_PIDFILE": filepath.Join(dir, "pid.txt"),
		"STUB_RELAY_TAG":     mode,
	}
}

// TestRelayProcReadyStartsInOwnSession checks that a relay writing its own pid
// to the status record is reported running, that its command line starts with
// argv[0] peers-relay followed by "run", and that the handle stops it with
// SIGTERM and refuses a signal afterwards.
func TestRelayProcReadyStartsInOwnSession(t *testing.T) {
	agent := newRelayAgent(t)
	dir := t.TempDir()
	env := relayStubEnv(dir, "ready")

	result, err := agent.StartRelayProc(AgentRelayProcSpec{
		Args:       []string{"--config", "relay.conf"},
		Env:        env,
		StatusFile: env["STUB_RELAY_STATUS"],
		Bound:      5 * time.Second,
	})
	if err != nil {
		t.Fatalf("StartRelayProc: %v", err)
	}
	if !result.Running {
		t.Fatalf("Running = false, want true (exit code %d, stderr %q)", result.ExitCode, result.StderrLast)
	}
	if result.PID <= 0 {
		t.Fatalf("PID = %d, want > 0", result.PID)
	}

	argv0, err := os.ReadFile(env["STUB_RELAY_ARGV0"])
	if err != nil {
		t.Fatalf("reading the stand-in argv[0]: %v", err)
	}
	if got := filepath.Base(string(argv0)); got != "peers-relay" {
		t.Fatalf("argv[0] = %q, want its base name peers-relay", got)
	}
	args, err := os.ReadFile(env["STUB_RELAY_ARGS"])
	if err != nil {
		t.Fatalf("reading the stand-in arguments: %v", err)
	}
	const wantPrefix = "run "
	if got := string(args); !strings.HasPrefix(got, wantPrefix) || !strings.HasSuffix(got, "--config relay.conf") {
		t.Fatalf("argv = %q, want it to start with %q and end with --config relay.conf", got, wantPrefix)
	}

	if runtime.GOOS == "linux" {
		procs, err := ListProcs(func(p Proc) bool { return p.PID == result.PID })
		if err != nil {
			t.Fatalf("ListProcs: %v", err)
		}
		if len(procs) != 1 {
			t.Fatalf("ListProcs found %d processes for PID %d, want 1", len(procs), result.PID)
		}
		if procs[0].SID != result.PID {
			t.Fatalf("SID = %d, want %d: the relay did not start in its own session", procs[0].SID, result.PID)
		}
	}

	if err := agent.SignalRelayProc(syscall.SIGTERM); err != nil {
		t.Fatalf("SignalRelayProc(SIGTERM): %v", err)
	}
	code, err := agent.WaitRelayProc(5 * time.Second)
	if err != nil {
		t.Fatalf("WaitRelayProc: %v", err)
	}
	if code != 0 {
		t.Fatalf("exit code = %d, want 0", code)
	}

	if err := agent.SignalRelayProc(syscall.SIGTERM); err == nil {
		t.Fatal("SignalRelayProc succeeded after the relay was reaped")
	} else if !strings.Contains(err.Error(), "reaped") {
		t.Fatalf("SignalRelayProc after the reap = %v, want it to say the process was reaped", err)
	}
}

// TestRelayProcWaitsForOwnStatusPID checks that a record naming another pid is
// not readiness: the start is reported running only once the stand-in writes
// its own pid.
func TestRelayProcWaitsForOwnStatusPID(t *testing.T) {
	agent := newRelayAgent(t)
	dir := t.TempDir()
	env := relayStubEnv(dir, "later")

	start := time.Now()
	result, err := agent.StartRelayProc(AgentRelayProcSpec{
		Env:        env,
		StatusFile: env["STUB_RELAY_STATUS"],
		Bound:      5 * time.Second,
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("StartRelayProc: %v", err)
	}
	if !result.Running {
		t.Fatalf("Running = false, want true (exit code %d, stderr %q)", result.ExitCode, result.StderrLast)
	}
	if elapsed < 300*time.Millisecond {
		t.Fatalf("reported running after %s, before the stand-in wrote its own pid", elapsed)
	}

	data, err := os.ReadFile(env["STUB_RELAY_STATUS"])
	if err != nil {
		t.Fatalf("reading the status record: %v", err)
	}
	var record struct {
		PID int `json:"pid"`
	}
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatalf("decoding the status record: %v", err)
	}
	if record.PID != result.PID {
		t.Fatalf("status pid = %d, want the process pid %d", record.PID, result.PID)
	}

	stopRelayProc(t, agent)
}

// TestRelayProcHoldingRecordCountsAsReady checks that a relay that holds counts
// as started. A holding relay opens no listener, so its status record names the
// process's pid and carries no listen field; readiness is that pid alone, and
// the record's listen field is what tells holding and serving apart.
func TestRelayProcHoldingRecordCountsAsReady(t *testing.T) {
	agent := newRelayAgent(t)
	dir := t.TempDir()
	env := relayStubEnv(dir, "ready")

	result, err := agent.StartRelayProc(AgentRelayProcSpec{
		Env:        env,
		StatusFile: env["STUB_RELAY_STATUS"],
		Bound:      5 * time.Second,
	})
	if err != nil {
		t.Fatalf("StartRelayProc: %v", err)
	}
	if !result.Running {
		t.Fatalf("Running = false, want true for a record with no listen field (exit code %d, stderr %q)", result.ExitCode, result.StderrLast)
	}

	data, err := os.ReadFile(env["STUB_RELAY_STATUS"])
	if err != nil {
		t.Fatalf("reading the status record: %v", err)
	}
	var record map[string]json.RawMessage
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatalf("decoding the status record: %v", err)
	}
	if _, ok := record["listen"]; ok {
		t.Fatalf("the holding stand-in wrote a listen field: %s", data)
	}
	var pid int
	if err := json.Unmarshal(record["pid"], &pid); err != nil {
		t.Fatalf("decoding the status pid: %v", err)
	}
	if pid != result.PID {
		t.Fatalf("status pid = %d, want the process pid %d", pid, result.PID)
	}

	stopRelayProc(t, agent)
}

// TestRelayProcExitBeforeReady checks that a relay that exits before becoming
// ready is reported with its exit code and last failure line instead of an
// error.
func TestRelayProcExitBeforeReady(t *testing.T) {
	agent := newRelayAgent(t)
	dir := t.TempDir()
	env := relayStubEnv(dir, "fail")

	result, err := agent.StartRelayProc(AgentRelayProcSpec{
		Env:        env,
		StatusFile: env["STUB_RELAY_STATUS"],
		Bound:      5 * time.Second,
	})
	if err != nil {
		t.Fatalf("StartRelayProc returned an error for a relay that exited: %v", err)
	}
	if result.Running {
		t.Fatal("Running = true, want false")
	}
	if result.ExitCode != 1 {
		t.Fatalf("ExitCode = %d, want 1", result.ExitCode)
	}
	if result.StderrLast != "boom" {
		t.Fatalf("StderrLast = %q, want %q", result.StderrLast, "boom")
	}
}

// TestRelayProcBoundExpires checks that a relay that never writes the status
// record is killed when the bound expires and the start fails. The pid comes
// from the start itself, so it does not matter how far the relay got within the
// bound.
func TestRelayProcBoundExpires(t *testing.T) {
	agent := newRelayAgent(t)
	dir := t.TempDir()
	env := relayStubEnv(dir, "never")
	// The stand-in writes its own bookkeeping only after the bound, so the test
	// cannot learn the pid from the stand-in's files.
	env["STUB_RELAY_PID_DELAY"] = "400ms"

	result, err := agent.StartRelayProc(AgentRelayProcSpec{
		Env:        env,
		StatusFile: env["STUB_RELAY_STATUS"],
		Bound:      300 * time.Millisecond,
	})
	if err == nil {
		t.Fatal("StartRelayProc succeeded for a relay that never became ready")
	}
	if result.PID <= 0 {
		t.Fatalf("the failed start reported pid %d, want the started process's pid", result.PID)
	}

	deadline := time.Now().Add(5 * time.Second)
	for procsig.Alive(result.PID) {
		if time.Now().After(deadline) {
			t.Fatalf("relay process %d still alive after the bound expired", result.PID)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestRelayProcSingleInstanceAndLogs checks that a second start while one runs
// fails, that a start on the files of an exited relay succeeds, and that the
// log endpoint returns the latest log or every log in start order.
func TestRelayProcSingleInstanceAndLogs(t *testing.T) {
	agent := newRelayAgent(t)

	firstDir := t.TempDir()
	firstEnv := relayStubEnv(firstDir, "ready")
	firstEnv["STUB_RELAY_TAG"] = "first"
	first := AgentRelayProcSpec{
		Env:        firstEnv,
		StatusFile: firstEnv["STUB_RELAY_STATUS"],
		Bound:      5 * time.Second,
	}
	if result, err := agent.StartRelayProc(first); err != nil || !result.Running {
		t.Fatalf("first StartRelayProc = %+v, %v", result, err)
	}
	// A start reported ready has already written the stand-in's line: the line
	// precedes the record that makes the start ready.
	if log, err := agent.RelayProcLog(false); err != nil {
		t.Fatalf("RelayProcLog(false) after the first start: %v", err)
	} else if !strings.Contains(string(log), "relay-stub:first") {
		t.Fatalf("the log of a relay reported ready = %q, want its start line", log)
	}

	if _, err := agent.StartRelayProc(first); err == nil {
		t.Fatal("StartRelayProc succeeded while a relay process was running")
	} else if !strings.Contains(err.Error(), "already running") {
		t.Fatalf("second start error = %v, want it to say a relay is already running", err)
	}

	stopRelayProc(t, agent)

	secondDir := t.TempDir()
	secondEnv := relayStubEnv(secondDir, "ready")
	secondEnv["STUB_RELAY_TAG"] = "second"
	second := AgentRelayProcSpec{
		Env:        secondEnv,
		StatusFile: secondEnv["STUB_RELAY_STATUS"],
		Bound:      5 * time.Second,
	}
	if result, err := agent.StartRelayProc(second); err != nil || !result.Running {
		t.Fatalf("second StartRelayProc = %+v, %v", result, err)
	}
	if log, err := agent.RelayProcLog(false); err != nil {
		t.Fatalf("RelayProcLog(false) after the second start: %v", err)
	} else if !strings.Contains(string(log), "relay-stub:second") {
		t.Fatalf("the log of the second relay reported ready = %q, want its start line", log)
	}
	stopRelayProc(t, agent)

	latest, err := agent.RelayProcLog(false)
	if err != nil {
		t.Fatalf("RelayProcLog(false): %v", err)
	}
	if !strings.Contains(string(latest), "relay-stub:second") || strings.Contains(string(latest), "relay-stub:first") {
		t.Fatalf("latest log = %q, want only the second relay's line", latest)
	}

	all, err := agent.RelayProcLog(true)
	if err != nil {
		t.Fatalf("RelayProcLog(true): %v", err)
	}
	firstIndex := strings.Index(string(all), "relay-stub:first")
	secondIndex := strings.Index(string(all), "relay-stub:second")
	if firstIndex < 0 || secondIndex < 0 || firstIndex > secondIndex {
		t.Fatalf("all logs = %q, want both lines in start order", all)
	}
}

// TestRelayProcConcurrentStartsStartOne checks that two starts at once leave
// exactly one relay process running: the check and the reservation are one
// critical section.
func TestRelayProcConcurrentStartsStartOne(t *testing.T) {
	agent := newRelayAgent(t)
	dir := t.TempDir()
	env := relayStubEnv(dir, "ready")
	spec := AgentRelayProcSpec{
		Env:        env,
		StatusFile: env["STUB_RELAY_STATUS"],
		Bound:      5 * time.Second,
	}

	type outcome struct {
		result RelayProcStart
		err    error
	}
	start := make(chan struct{})
	outcomes := make(chan outcome, 2)
	for i := 0; i < 2; i++ {
		go func() {
			<-start
			result, err := agent.StartRelayProc(spec)
			outcomes <- outcome{result: result, err: err}
		}()
	}
	close(start)

	var failed, running int
	for i := 0; i < 2; i++ {
		got := <-outcomes
		switch {
		case got.err != nil:
			failed++
		case got.result.Running:
			running++
		}
	}
	if failed != 1 || running != 1 {
		t.Fatalf("two concurrent starts = %d failures and %d running, want exactly one of each", failed, running)
	}
	stopRelayProc(t, agent)
}

// stopRelayProc ends the current relay process with SIGTERM and waits for it.
func stopRelayProc(t *testing.T, agent *Agent) {
	t.Helper()
	if err := agent.SignalRelayProc(syscall.SIGTERM); err != nil {
		t.Fatalf("SignalRelayProc(SIGTERM): %v", err)
	}
	if _, err := agent.WaitRelayProc(5 * time.Second); err != nil {
		t.Fatalf("WaitRelayProc: %v", err)
	}
}
