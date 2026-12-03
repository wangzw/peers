package main

import (
	"context"
	"strings"
	"testing"
)

// TestLaunchdReloadIsGone checks that the removed launchd-reload subcommand now
// fails as an unknown command of the hidden internal group.
func TestLaunchdReloadIsGone(t *testing.T) {
	a, stdout, stderr, _ := newDispatchApp("dev")
	if got := a.run(context.Background(), []string{"internal", "launchd-reload"}); got != exitUsage {
		t.Fatalf("run(internal launchd-reload) = %d, want %d", got, exitUsage)
	}
	if !strings.Contains(stderr.String(), `unknown command "launchd-reload"`) {
		t.Errorf("stderr = %q, want it to name the unknown command", stderr.String())
	}
	if strings.Contains(stderr.String(), "usage: peers") {
		t.Errorf("stderr = %q, want the hidden command to print no usage block", stderr.String())
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty", stdout.String())
	}
}
