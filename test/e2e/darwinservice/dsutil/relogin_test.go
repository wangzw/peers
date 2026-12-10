//go:build e2e_darwin || !e2e

package dsutil

import (
	"errors"
	"testing"
	"time"
)

// fakeLaunchd keeps a booted-out job present in launchctl print for two more
// queries and refuses a bootstrap that arrives while it is present.
type fakeLaunchd struct {
	loaded     bool
	pending    int
	bootstraps int
}

func (f *fakeLaunchd) run(name string, args ...string) error {
	if len(args) == 0 {
		return nil
	}
	switch args[0] {
	case "bootout":
		f.loaded = true
		f.pending = 2
	case "bootstrap":
		f.bootstraps++
		if f.loaded {
			return errors.New("exit status 5")
		}
	}
	return nil
}

func (f *fakeLaunchd) query(domain, label string) (string, bool) {
	if !f.loaded {
		return "Could not find service", false
	}
	if f.pending == 0 {
		f.loaded = false
		return "Could not find service", false
	}
	f.pending--
	return "state = running\n\tpid = 4242", true
}

// TestBootstrapAfterBootoutWaitsForTheJobToLeaveLaunchd checks that a simulated
// login does not bootstrap while launchctl print still reports the job, which
// launchctl rejects with exit status 5.
func TestBootstrapAfterBootoutWaitsForTheJobToLeaveLaunchd(t *testing.T) {
	f := &fakeLaunchd{}
	BootstrapAfterBootout(t, f.run, f.query, "gui/501", "io.github.wangzw.peers", "/tmp/io.github.wangzw.peers.plist", 5*time.Second)
	if f.bootstraps != 1 {
		t.Fatalf("bootstrap calls = %d, want 1", f.bootstraps)
	}
}
