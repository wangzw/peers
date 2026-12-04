package ctl_test

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// relayScript writes a stand-in for `peers service run --relay`. It writes its
// own pid to $RELAY_STATUS_FILE, prints a line naming $RELAY_TAG, and exits 0
// on SIGTERM.
func relayScript(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "relay-stub")
	script := "#!/bin/sh\n" +
		"printf '{\"pid\":%d}' \"$$\" > \"$RELAY_STATUS_FILE\"\n" +
		"echo \"relay-script-started:$RELAY_TAG\"\n" +
		"trap 'exit 0' TERM\n" +
		"while :; do sleep 0.05; done\n"
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil {
		t.Fatalf("writing the relay stand-in: %v", err)
	}
	return path
}

// newRelayTestAgent returns a control client for an in-process node agent that
// starts child processes from binary.
func newRelayTestAgent(t *testing.T, binary string) (node.BaseEnv, *ctl.Client) {
	t.Helper()

	dir, err := os.MkdirTemp("/tmp", "apctl-relay-")
	if err != nil {
		t.Fatalf("creating the control directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	env := node.BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH")}
	tb := node.NewTB("ctl-relay-test", t.TempDir())
	agent := node.NewAgent(tb, env, binary, t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })

	socket := filepath.Join(dir, "ctl.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listening on %s: %v", socket, err)
	}
	server := &http.Server{Handler: ctl.NewHandler(agent)}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })

	client := ctl.Dial(socket)
	t.Cleanup(client.Close)
	return env, client
}

// TestCtlRelayProcRoundTrip drives start, signal, wait and log through the
// control client and checks the latest and the combined logs.
func TestCtlRelayProcRoundTrip(t *testing.T) {
	_, client := newRelayTestAgent(t, relayScript(t))
	ctx := context.Background()

	startRelay := func(tag string) (ctl.RelayProcStartResult, string) {
		t.Helper()
		dir := t.TempDir()
		status := filepath.Join(dir, "status.json")
		result, err := client.StartRelayProc(ctx, ctl.RelayProcStartRequest{
			Args:       []string{"--config", "relay.conf"},
			Env:        map[string]string{"RELAY_STATUS_FILE": status, "RELAY_TAG": tag, "PATH": "/usr/bin:/bin"},
			StatusFile: status,
			BoundMS:    5000,
		})
		if err != nil {
			t.Fatalf("starting the relay for %q: %v", tag, err)
		}
		return result, status
	}

	first, firstStatus := startRelay("first")
	if !first.Running || first.PID <= 0 {
		t.Fatalf("first start = %+v, want running with a pid", first)
	}
	if _, err := os.Stat(firstStatus); err != nil {
		t.Errorf("status record %s does not exist: %v", firstStatus, err)
	}

	if err := client.SignalRelayProc(ctx, ctl.RelayProcSignalRequest{Signal: "SIGTERM"}); err != nil {
		t.Fatalf("signalling the relay: %v", err)
	}
	wait, err := client.WaitRelayProc(ctx, ctl.RelayProcWaitRequest{BoundMS: 5000})
	if err != nil {
		t.Fatalf("waiting for the relay: %v", err)
	}
	if wait.ExitCode != 0 {
		t.Fatalf("exit code = %d, want 0", wait.ExitCode)
	}

	second, _ := startRelay("second")
	if !second.Running || second.PID <= 0 {
		t.Fatalf("second start = %+v, want running with a pid", second)
	}
	if err := client.SignalRelayProc(ctx, ctl.RelayProcSignalRequest{Signal: "SIGTERM"}); err != nil {
		t.Fatalf("signalling the second relay: %v", err)
	}
	if _, err := client.WaitRelayProc(ctx, ctl.RelayProcWaitRequest{BoundMS: 5000}); err != nil {
		t.Fatalf("waiting for the second relay: %v", err)
	}

	latest, err := client.RelayProcLog(ctx, ctl.RelayProcLogRequest{})
	if err != nil {
		t.Fatalf("reading the latest log: %v", err)
	}
	if !strings.Contains(string(latest.Data), "relay-script-started:second") ||
		strings.Contains(string(latest.Data), "relay-script-started:first") {
		t.Fatalf("latest log = %q, want only the second start's line", latest.Data)
	}

	all, err := client.RelayProcLog(ctx, ctl.RelayProcLogRequest{All: true})
	if err != nil {
		t.Fatalf("reading every log: %v", err)
	}
	firstIndex := strings.Index(string(all.Data), "relay-script-started:first")
	secondIndex := strings.Index(string(all.Data), "relay-script-started:second")
	if firstIndex < 0 || secondIndex < 0 || firstIndex > secondIndex {
		t.Fatalf("all logs = %q, want both lines in start order", all.Data)
	}
}

// TestCtlRelayProcLongBound checks that a readiness bound above the control
// client's default request timeout is honoured: the stand-in writes its status
// record at about second 32 and the start still reports running.
func TestCtlRelayProcLongBound(t *testing.T) {
	path := filepath.Join(t.TempDir(), "relay-slow")
	// The stand-in becomes ready after about 32 seconds of wall-clock time, above
	// the control client's 30-second default request timeout but inside the
	// 35-second bound. Anchoring the wait to the clock rather than counting a
	// fixed number of sleepy steps keeps a loaded runner from stretching the
	// total past the bound: each step's wake is delayed under contention, and
	// the delays add up. The half-second steps still let a signal stop it
	// promptly between them.
	script := "#!/bin/sh\n" +
		"trap 'exit 0' TERM\n" +
		"deadline=$(( $(date +%s) + 32 ))\n" +
		"while [ \"$(date +%s)\" -lt \"$deadline\" ]; do sleep 0.5; done\n" +
		"printf '{\"pid\":%d}' \"$$\" > \"$RELAY_STATUS_FILE\"\n" +
		"while :; do sleep 0.5; done\n"
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil {
		t.Fatalf("writing the slow relay stand-in: %v", err)
	}

	_, client := newRelayTestAgent(t, path)
	status := filepath.Join(t.TempDir(), "status.json")
	result, err := client.StartRelayProc(context.Background(), ctl.RelayProcStartRequest{
		Env:        map[string]string{"RELAY_STATUS_FILE": status, "PATH": "/usr/bin:/bin"},
		StatusFile: status,
		BoundMS:    35000,
	})
	if err != nil {
		t.Fatalf("StartRelayProc with a 35-second bound: %v", err)
	}
	if !result.Running || result.PID <= 0 {
		t.Fatalf("StartRelayProc with a 35-second bound = %+v, want running with a pid", result)
	}
}

// TestCtlRelayProcStartFailureIsResult checks that a relay that exits before
// becoming ready is a result, not a failed request.
func TestCtlRelayProcStartFailureIsResult(t *testing.T) {
	failPath := filepath.Join(t.TempDir(), "relay-fail")
	script := "#!/bin/sh\necho 'peers service run: boom' >&2\nexit 1\n"
	if err := os.WriteFile(failPath, []byte(script), 0o700); err != nil {
		t.Fatalf("writing the failing stand-in: %v", err)
	}

	_, client := newRelayTestAgent(t, failPath)
	ctx := context.Background()

	status := filepath.Join(t.TempDir(), "status.json")
	result, err := client.StartRelayProc(ctx, ctl.RelayProcStartRequest{
		StatusFile: status,
		BoundMS:    5000,
		Env:        map[string]string{"PATH": "/usr/bin:/bin"},
	})
	if err != nil {
		t.Fatalf("StartRelayProc returned an error: %v", err)
	}
	if result.Running {
		t.Fatal("Running = true, want false")
	}
	if result.ExitCode != 1 {
		t.Fatalf("exit code = %d, want 1", result.ExitCode)
	}
	if result.StderrLast != "boom" {
		t.Fatalf("stderr last line = %q, want %q", result.StderrLast, "boom")
	}
}

// TestCtlRelayProcSignalAfterReap checks that a signal after the process was
// waited for is refused by the control endpoint.
func TestCtlRelayProcSignalAfterReap(t *testing.T) {
	_, client := newRelayTestAgent(t, relayScript(t))
	ctx := context.Background()

	status := filepath.Join(t.TempDir(), "status.json")
	result, err := client.StartRelayProc(ctx, ctl.RelayProcStartRequest{
		Env:        map[string]string{"RELAY_STATUS_FILE": status, "PATH": "/usr/bin:/bin"},
		StatusFile: status,
		BoundMS:    5000,
	})
	if err != nil || !result.Running {
		t.Fatalf("StartRelayProc = %+v, %v", result, err)
	}
	if err := client.SignalRelayProc(ctx, ctl.RelayProcSignalRequest{Signal: "SIGTERM"}); err != nil {
		t.Fatalf("signalling the relay: %v", err)
	}
	if _, err := client.WaitRelayProc(ctx, ctl.RelayProcWaitRequest{BoundMS: 5000}); err != nil {
		t.Fatalf("waiting for the relay: %v", err)
	}
	if err := client.SignalRelayProc(ctx, ctl.RelayProcSignalRequest{Signal: "SIGTERM"}); err == nil {
		t.Fatal("signal after the reap succeeded")
	} else if !strings.Contains(err.Error(), "reaped") {
		t.Fatalf("signal after the reap = %v, want it to say the process was reaped", err)
	}
}
