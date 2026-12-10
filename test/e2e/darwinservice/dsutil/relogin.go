//go:build e2e_darwin || !e2e

package dsutil

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// RunCommand runs one command and reports its error.
type RunCommand func(name string, args ...string) error

// BootstrapAfterBootout reloads plist in domain as launchd does at login: it
// boots label out, waits until launchd no longer reports the job, and
// bootstraps plist. launchctl bootout returns while the job is still being
// torn down, and an immediate bootstrap fails with exit status 5.
func BootstrapAfterBootout(t *testing.T, run RunCommand, q Query, domain, label, plist string, bound time.Duration) {
	t.Helper()
	_ = run("launchctl", "bootout", domain+"/"+label)
	WaitForUnloaded(t, q, domain, label, bound)
	if err := run("launchctl", "bootstrap", domain, plist); err != nil {
		t.Fatalf("launchctl bootstrap %s %s: %v", domain, plist, err)
	}
}

// WaitForUnloaded waits until q reports that launchd no longer knows the job
// in domain, failing the test with q's last report once bound passes.
func WaitForUnloaded(t *testing.T, q Query, domain, label string, bound time.Duration) {
	t.Helper()
	WaitFor(t, bound, "launchd to unload "+label+" in "+domain, func() (bool, string) {
		out, loaded := q(domain, label)
		return !loaded, fmt.Sprintf("launchctl print %s/%s still reports the job: %s", domain, label, strings.TrimSpace(out))
	})
}
