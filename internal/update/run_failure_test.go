package update

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/service"
)

// fastTick shortens the version poll for tests that need more than one poll.
func fastTick(t *testing.T) {
	t.Helper()
	previous := updateWaitTick
	updateWaitTick = 5 * time.Millisecond
	t.Cleanup(func() { updateWaitTick = previous })
}

func TestRunPostUpdateStepFailureRollsBack(t *testing.T) {
	h := newRunHarness(t, runNewVersion, `echo "the definition could not be written" >&2; exit 1`)

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	want := []string{
		"the post-update step failed: exit status 1 (stderr: the definition could not be written)",
		"Rolled back to peers 0.1.0: the binary and the service definitions were restored.",
	}
	if len(lines) != len(want) {
		t.Fatalf("error = %q, want %d lines", err, len(want))
	}
	for i := range want {
		if lines[i] != want[i] {
			t.Errorf("line %d = %q, want %q", i+1, lines[i], want[i])
		}
	}
	if h.saved.calls != 1 {
		t.Errorf("Restore called %d times, want 1", h.saved.calls)
	}
	if h.svc.restarted != 0 {
		t.Errorf("the service was restarted %d times, want 0", h.svc.restarted)
	}
	h.assertOriginalTarget()
	h.assertNoLeftovers()
	if strings.Contains(h.stdout.String(), "Installed peers") {
		t.Errorf("stdout = %q, want no success line", h.stdout.String())
	}
}

func TestRunPostUpdateStepTimeoutRollsBack(t *testing.T) {
	previous := postUpdateTimeout
	postUpdateTimeout = 50 * time.Millisecond
	t.Cleanup(func() { postUpdateTimeout = previous })

	// The shell starts sleep without exec, so sleep is a descendant that keeps
	// the step's pipes open; the deadline must still end the wait promptly.
	h := newRunHarness(t, runNewVersion, "sleep 5")

	started := time.Now()
	_, err := h.run()
	elapsed := time.Since(started)
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	if elapsed > time.Second {
		t.Errorf("Run() returned after %s, want within 1 second", elapsed)
	}
	lines := strings.Split(err.Error(), "\n")
	want := "the post-update step did not finish within 30 seconds"
	if lines[0] != want {
		t.Errorf("first line = %q, want %q", lines[0], want)
	}
	if len(lines) != 2 || lines[1] != "Rolled back to peers 0.1.0: the binary and the service definitions were restored." {
		t.Errorf("error = %q, want the rollback line second", err)
	}
	h.assertOriginalTarget()
}

// TestOwnProcessGroupWaitsForASlowDescendant checks that a command whose main
// process exits normally is not reported as a wait-delay failure while a
// descendant finishes writing to the output pipes. Under load those pipes can
// take longer than a very short WaitDelay to close, and ErrWaitDelay would make
// a successful post-update step look like a failed one.
func TestOwnProcessGroupWaitsForASlowDescendant(t *testing.T) {
	cmd := exec.CommandContext(context.Background(), "/bin/sh", "-c", "(sleep 0.3) & exit 0")
	cmd.Stdout = io.Discard
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	ownProcessGroup(cmd)

	start := time.Now()
	err := cmd.Run()
	if err != nil {
		t.Fatalf("Run() = %v, want nil after the descendant closed the pipes", err)
	}
	if elapsed := time.Since(start); elapsed < 250*time.Millisecond {
		t.Fatalf("Run() returned after %v, want it to wait for the descendant", elapsed)
	}
}

// TestRunPostUpdateStepPanicRollsBack checks that exit status 2 carrying a Go
// runtime panic is a failed step, not an absent one.
func TestRunPostUpdateStepPanicRollsBack(t *testing.T) {
	h := newRunHarness(t, runNewVersion,
		`echo "panic: unexpected call" >&2; echo "goroutine 1 [running]:" >&2; exit 2`)

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	want := "the post-update step failed: exit status 2 (stderr: panic: unexpected call goroutine 1 [running]:)"
	if lines[0] != want {
		t.Errorf("first line = %q, want %q", lines[0], want)
	}
	if len(lines) != 2 || lines[1] != "Rolled back to peers 0.1.0: the binary and the service definitions were restored." {
		t.Errorf("error = %q, want the rollback line second", err)
	}
	if h.saved.calls != 1 {
		t.Errorf("Restore called %d times, want 1", h.saved.calls)
	}
	h.assertOriginalTarget()
	if strings.Contains(h.stdout.String(), "Installed peers") {
		t.Errorf("stdout = %q, want no success line", h.stdout.String())
	}
}

func TestRunPostUpdateStepExitTwoCountsAsNoStep(t *testing.T) {
	h := newRunHarness(t, runNewVersion, `echo "usage: peers internal post-update" >&2; exit 2`)
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}

	_, err := h.run()
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if h.svc.restarted != 1 {
		t.Errorf("the service was restarted %d times, want 1", h.svc.restarted)
	}
	h.assertReplacedTarget()
}

func TestRunLoadedCheckFailureRollsBack(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.loadedErr = errors.New("NeedDaemonReload=yes")

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	want := "the service manager did not load the rewritten definition: NeedDaemonReload=yes"
	if lines[0] != want {
		t.Errorf("first line = %q, want %q", lines[0], want)
	}
	if h.saved.calls != 1 {
		t.Errorf("Restore called %d times, want 1", h.saved.calls)
	}
	if h.svc.restarted != 0 {
		t.Errorf("the service was restarted %d times, want 0", h.svc.restarted)
	}
	h.assertOriginalTarget()
}

func TestRunRestartFailureRollsBack(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.restartErrs = []error{errors.New("systemctl restart peers.service failed")}
	h.svc.after = []fakeRestart{
		{pid: 200, version: runNewVersion, running: true},
		{pid: 300, version: runOldVersion, running: true},
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "restarting the user-level Broker service failed: systemctl restart peers.service failed" {
		t.Errorf("first line = %q", lines[0])
	}
	wantLine := "Rolled back to peers 0.1.0: the binary and the service definitions were restored; the user-level Broker service runs peers 0.1.0 again."
	if len(lines) < 2 {
		t.Fatalf("error = %q, want the rollback line second", err)
	}
	if lines[1] != wantLine {
		t.Errorf("second line = %q, want %q", lines[1], wantLine)
	}
	if h.svc.restarted != 2 {
		t.Errorf("the service was restarted %d times, want 2 (the failed restart and the rollback)", h.svc.restarted)
	}
	if h.saved.calls != 1 {
		t.Errorf("Restore called %d times, want 1", h.saved.calls)
	}
	h.assertOriginalTarget()
}

func TestRunAnotherVersionRollsBack(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.after = []fakeRestart{
		{pid: 200, version: "9.9.9", running: true},
		{pid: 300, version: runOldVersion, running: true},
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "the user-level Broker service started peers 9.9.9, not peers 0.2.0" {
		t.Errorf("first line = %q", lines[0])
	}
	if !strings.HasPrefix(lines[len(lines)-1], "Rolled back to peers 0.1.0: ") {
		t.Errorf("last line = %q, want the rollback line", lines[len(lines)-1])
	}
	h.assertOriginalTarget()
}

func TestRunServiceExitAfterRestartRollsBack(t *testing.T) {
	fastTick(t)
	h := newRunHarness(t, runNewVersion, "")
	restarts := 0
	newPolls := 0
	h.svc.restartFn = func() error {
		restarts++
		return nil
	}
	h.svc.mainPIDFn = func() (int, bool) {
		switch restarts {
		case 0:
			return 100, true
		case 1:
			newPolls++
			if newPolls == 1 {
				return 200, true
			}
			return 200, false
		default:
			return 300, true
		}
	}
	h.svc.probeFn = func(context.Context) (Report, error) {
		switch restarts {
		case 0:
			return Report{PID: 100, Version: runOldVersion}, nil
		case 1:
			return Report{}, errors.New("not ready")
		default:
			return Report{PID: 300, Version: runOldVersion}, nil
		}
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "the user-level Broker service is not running after its restart" {
		t.Errorf("first line = %q", lines[0])
	}
	if !strings.Contains(err.Error(), "Rolled back to peers 0.1.0") {
		t.Errorf("error = %q, want the rollback line", err)
	}
	h.assertOriginalTarget()
}

func TestRunWaitTimeoutRollsBack(t *testing.T) {
	fastTick(t)
	h := newRunHarness(t, runNewVersion, "")
	h.wait = 50 * time.Millisecond
	restarts := 0
	h.svc.restartFn = func() error {
		restarts++
		return nil
	}
	h.svc.mainPIDFn = func() (int, bool) {
		switch restarts {
		case 0:
			return 100, true
		case 1:
			return 200, true
		default:
			return 300, true
		}
	}
	h.svc.probeFn = func(context.Context) (Report, error) {
		switch restarts {
		case 0:
			return Report{PID: 100, Version: runOldVersion}, nil
		case 1:
			return Report{}, errors.New("not ready")
		default:
			return Report{PID: 300, Version: runOldVersion}, nil
		}
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "the user-level Broker service did not report peers 0.2.0 within 1 second" {
		t.Errorf("first line = %q", lines[0])
	}
	if !strings.Contains(err.Error(), "Rolled back to peers 0.1.0") {
		t.Errorf("error = %q, want the rollback line", err)
	}
	h.assertOriginalTarget()
}

// TestRunWaitRejectsAReportFromAnotherProcess checks that the wait accepts a
// report only from the restarted service's main process: another process that
// answers the new version does not complete the update.
func TestRunWaitRejectsAReportFromAnotherProcess(t *testing.T) {
	fastTick(t)
	h := newRunHarness(t, runNewVersion, "")
	h.wait = 100 * time.Millisecond
	restarts := 0
	h.svc.restartFn = func() error {
		restarts++
		if restarts == 1 {
			h.svc.pid, h.svc.version, h.svc.running = 200, runNewVersion, true
		} else {
			h.svc.pid, h.svc.version, h.svc.running = 300, runOldVersion, true
		}
		return nil
	}
	h.svc.probeFn = func(context.Context) (Report, error) {
		switch restarts {
		case 0:
			return Report{PID: 100, Version: runOldVersion}, nil
		case 1:
			return Report{PID: 999, Version: runNewVersion}, nil
		default:
			return Report{PID: 300, Version: runOldVersion}, nil
		}
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want the wait to reject the other process's report")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "the user-level Broker service did not report peers 0.2.0 within 1 second" {
		t.Errorf("first line = %q", lines[0])
	}
	if !strings.Contains(err.Error(), "Rolled back to peers 0.1.0") {
		t.Errorf("error = %q, want the rollback line", err)
	}
	if strings.Contains(h.stdout.String(), "Installed peers") {
		t.Errorf("stdout = %q, want no success line", h.stdout.String())
	}
	h.assertOriginalTarget()
}

func TestRunSignalDuringWaitRollsBack(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	restarts := 0
	h.svc.restartFn = func() error {
		restarts++
		if restarts == 1 {
			h.svc.pid, h.svc.version, h.svc.running = 200, runNewVersion, true
			h.signals <- syscall.SIGINT
			return nil
		}
		h.svc.pid, h.svc.version, h.svc.running = 300, runOldVersion, true
		return nil
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "interrupted by SIGINT" {
		t.Errorf("first line = %q, want the interrupted line", lines[0])
	}
	if lines[len(lines)-1] != "Rolled back to peers 0.1.0: the binary and the service definitions were restored; the user-level Broker service runs peers 0.1.0 again." {
		t.Errorf("last line = %q, want the rollback line", lines[len(lines)-1])
	}
	if h.saved.calls != 1 {
		t.Errorf("Restore called %d times, want 1", h.saved.calls)
	}
	if strings.Contains(h.stdout.String(), "Installed peers") {
		t.Errorf("stdout = %q, want no success line", h.stdout.String())
	}
	h.assertOriginalTarget()
}

func TestRunSecondSignalDuringRollbackIsIgnored(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	restarts := 0
	h.svc.restartFn = func() error {
		restarts++
		if restarts == 1 {
			h.svc.pid, h.svc.version, h.svc.running = 200, runNewVersion, true
			h.signals <- syscall.SIGINT
			return nil
		}
		h.svc.pid, h.svc.version, h.svc.running = 300, runOldVersion, true
		h.signals <- syscall.SIGTERM
		return nil
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "interrupted by SIGINT" {
		t.Errorf("first line = %q, want the first signal", lines[0])
	}
	want := "Rolled back to peers 0.1.0: the binary and the service definitions were restored; the user-level Broker service runs peers 0.1.0 again."
	if lines[len(lines)-1] != want {
		t.Errorf("last line = %q, want the rollback line", lines[len(lines)-1])
	}
}

func TestRunSignalBeforeReplacementChangesNothing(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.signals <- syscall.SIGTERM

	_, err := h.run()
	if err == nil || err.Error() != "interrupted by SIGTERM" {
		t.Fatalf("Run() error = %v, want the interrupted line", err)
	}
	if got := h.server.downloads.Load(); got != 0 {
		t.Errorf("the release server served %d downloads, want 0", got)
	}
	if h.saved.calls != 0 {
		t.Errorf("Restore called %d times, want 0", h.saved.calls)
	}
	h.assertOriginalTarget()
	h.assertNoLeftovers()
}

// TestRunSignalAfterLoadedCheckRollsBack checks that a signal that arrives
// after the loaded check still rolls back when no service is running.
func TestRunSignalAfterLoadedCheckRollsBack(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.running = false
	h.svc.pid = 0
	h.loadedHook = func() { h.signals <- syscall.SIGINT }

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "interrupted by SIGINT" {
		t.Errorf("first line = %q, want %q", lines[0], "interrupted by SIGINT")
	}
	want := "Rolled back to peers 0.1.0: the binary and the service definitions were restored."
	if len(lines) != 2 || lines[1] != want {
		t.Errorf("error = %q, want the rollback line second", err)
	}
	if strings.Contains(h.stdout.String(), "Installed peers") {
		t.Errorf("stdout = %q, want no success line", h.stdout.String())
	}
	h.assertOriginalTarget()
	h.assertNoLeftovers()
}

// TestRunSignalDuringConfirmLeavesNoResidue checks that a signal received at the
// question stops the update before anything is staged and leaves no file behind.
func TestRunSignalDuringConfirmLeavesNoResidue(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.confirmHook = func() { h.signals <- syscall.SIGINT }

	_, err := h.run()
	if err == nil || err.Error() != "interrupted by SIGINT" {
		t.Fatalf("Run() error = %v, want %q", err, "interrupted by SIGINT")
	}
	if h.saved.calls != 0 {
		t.Errorf("Restore called %d times, want 0", h.saved.calls)
	}
	h.assertOriginalTarget()
	h.assertNoLeftovers()
	if strings.Contains(h.stdout.String(), "Installed peers") {
		t.Errorf("stdout = %q, want no success line", h.stdout.String())
	}
}

// TestRunMultiServiceRollbackRestartsBoth checks that a failure restarting the
// second service rolls back both services and names them together.
func TestRunMultiServiceRollbackRestartsBoth(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.after = []fakeRestart{
		{pid: 200, version: runNewVersion, running: true},
		{pid: 300, version: runOldVersion, running: true},
	}
	relay := &fakeService{
		kind:        "relay",
		installed:   true,
		binary:      h.target,
		binaryOK:    true,
		running:     true,
		pid:         400,
		version:     runOldVersion,
		restartErrs: []error{errors.New("relay restart failed")},
		after: []fakeRestart{
			{pid: 401, version: runNewVersion, running: true},
			{pid: 402, version: runOldVersion, running: true},
		},
	}
	h.extra = []*fakeService{relay}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "restarting the user-level relay service failed: relay restart failed" {
		t.Errorf("first line = %q", lines[0])
	}
	want := "Rolled back to peers 0.1.0: the binary and the service definitions were restored; the user-level Broker service and the user-level relay service run peers 0.1.0 again."
	if len(lines) < 2 || lines[1] != want {
		t.Errorf("second line = %q, want %q", lines[1], want)
	}
	if h.svc.restarted != 2 {
		t.Errorf("the Broker service was restarted %d times, want 2", h.svc.restarted)
	}
	if relay.restarted != 2 {
		t.Errorf("the relay service was restarted %d times, want 2", relay.restarted)
	}
	h.assertOriginalTarget()
}

// TestRunRollbackStopsAtTheFailedService checks that when the first service's
// update restart fails, the second is not restarted during the update.
func TestRunRollbackStopsAtTheFailedService(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.restartErrs = []error{errors.New("broker restart failed")}
	h.svc.after = []fakeRestart{
		{pid: 200, version: runNewVersion, running: true},
		{pid: 300, version: runOldVersion, running: true},
	}
	relay := &fakeService{
		kind:      "relay",
		installed: true,
		binary:    h.target,
		binaryOK:  true,
		running:   true,
		pid:       400,
		version:   runOldVersion,
	}
	h.extra = []*fakeService{relay}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	if relay.restarted != 0 {
		t.Errorf("the relay service was restarted %d times, want 0", relay.restarted)
	}
	if h.svc.restarted != 2 {
		t.Errorf("the Broker service was restarted %d times, want 2", h.svc.restarted)
	}
}

func TestRunRollbackFailureReportsState(t *testing.T) {
	h := newRunHarness(t, runNewVersion, `rm -f "{dir}"/.peers-rollback-*; exit 1`)

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	lines := strings.Split(err.Error(), "\n")
	if lines[0] != "the post-update step failed: exit status 1" {
		t.Errorf("first line = %q", lines[0])
	}
	if !strings.HasPrefix(lines[1], "Rollback failed: restoring ") {
		t.Errorf("second line = %q, want the rollback failure", lines[1])
	}
	if !strings.Contains(err.Error(), "The binary at "+h.target+" is peers 0.2.0.") {
		t.Errorf("error = %q, want the actual binary version", err)
	}
	if !strings.Contains(err.Error(), "Every peers service of the user level that was running when the update started is running.") {
		t.Errorf("error = %q, want the actual service state", err)
	}
	if len(lines) != 4 {
		t.Errorf("error has %d lines, want 4:\n%s", len(lines), err)
	}
	if strings.Contains(h.stdout.String(), "Installed peers") {
		t.Errorf("stdout = %q, want no success line", h.stdout.String())
	}
}

func TestRunRollbackFailureReportsNotRunning(t *testing.T) {
	h := newRunHarness(t, runNewVersion, `rm -f "{dir}"/.peers-rollback-*; exit 1`)
	calls := 0
	h.svc.mainPIDFn = func() (int, bool) {
		calls++
		if calls == 1 {
			return 100, true
		}
		return 0, false
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "Not running: the user-level Broker service.") {
		t.Errorf("error = %q, want the not-running line", err)
	}
}

func TestRunRestoreFailureReportsPaths(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "exit 1")
	h.saved.err = &service.RestoreError{
		Paths: []string{"/etc/systemd/system/peers.service"},
		Err:   errors.New("permission denied"),
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "Rollback failed: the service definitions could not be restored: permission denied") {
		t.Errorf("error = %q, want the restore failure", err)
	}
	if !strings.Contains(err.Error(), "The service definition at /etc/systemd/system/peers.service could not be restored.") {
		t.Errorf("error = %q, want the unrestored definition line", err)
	}
}

func TestRunRollbackRestartFailureReportsState(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.after = []fakeRestart{{pid: 200, version: "9.9.9", running: true}}
	h.svc.restartErrs = []error{nil, errors.New("rollback restart failed")}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "Rollback failed: restarting the user-level Broker service failed: rollback restart failed") {
		t.Errorf("error = %q, want the rollback restart failure", err)
	}
	if !strings.Contains(err.Error(), "The binary at "+h.target+" is peers 0.1.0.") {
		t.Errorf("error = %q, want the restored binary's version", err)
	}
	if h.saved.calls != 1 {
		t.Errorf("Restore called %d times, want 1", h.saved.calls)
	}
	if h.svc.restarted != 2 {
		t.Errorf("the service was restarted %d times, want 2 (no retry of the failed rollback restart)", h.svc.restarted)
	}
}

func TestRunRollbackWaitFailureReportsState(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.svc.after = []fakeRestart{
		{pid: 200, version: "9.9.9", running: true},
		{pid: 300, version: runNewVersion, running: true},
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	want := "Rollback failed: the user-level Broker service started peers 0.2.0, not peers 0.1.0"
	if !strings.Contains(err.Error(), want) {
		t.Errorf("error = %q, want %q", err, want)
	}
}

func TestRunRestoreReloadFailureReportsReload(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "exit 1")
	h.saved.err = &service.RestoreError{Reload: errors.New("daemon-reload failed")}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run() = nil, want an error")
	}
	want := "Rollback failed: the service manager did not reload the restored service definitions: daemon-reload failed"
	if !strings.Contains(err.Error(), want) {
		t.Errorf("error = %q, want %q", err, want)
	}
	if got := strings.Count(err.Error(), "did not reload the restored service definitions"); got != 1 {
		t.Errorf("error = %q, want the reload failure reported once", err)
	}
}
