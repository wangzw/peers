package update

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// TestRunSucceedsWhenTheRestartedBrokerSpeaksAnotherProtocolVersion checks that
// when the restarted service's probe reports the new version, Run succeeds
// promptly and prints no rollback line.
func TestRunSucceedsWhenTheRestartedBrokerSpeaksAnotherProtocolVersion(t *testing.T) {
	h := newRunHarness(t, runNewVersion, "")
	h.wait = 30 * time.Second
	h.svc.after = []fakeRestart{{pid: 200, version: runNewVersion, running: true}}
	h.svc.probeFn = func(context.Context) (Report, error) {
		if !h.svc.running {
			return Report{}, errors.New("the service did not answer")
		}
		return Report{PID: h.svc.pid, Version: runNewVersion}, nil
	}

	start := time.Now()
	outcome, err := h.run()
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if outcome.Degraded {
		t.Error("Outcome.Degraded = true, want false")
	}
	want := "Installed peers " + runNewVersion + " at " + h.target + ".\n"
	if got := h.stdout.String(); !strings.Contains(got, want) {
		t.Errorf("stdout = %q, want it to contain %q", got, want)
	}
	if got := h.stdout.String() + h.stderr.String(); strings.Contains(got, "Rolled back") {
		t.Errorf("output = %q, want no rollback line", got)
	}
	if elapsed >= h.wait/2 {
		t.Errorf("Run took %v, want well under the %v wait bound", elapsed, h.wait)
	}
}
