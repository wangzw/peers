//go:build e2e_darwin

package system

import (
	"context"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
)

// dumpRelayDiagnostics prints what the macOS side knows when the relay fails to
// install or start: launchd's view of the job, the relay's own log, the plist,
// the account and group records, and the owners and modes of the files the
// system level requires. It runs in a cleanup and never fails the test itself.
func dumpRelayDiagnostics(t *testing.T) {
	t.Helper()
	commands := [][]string{
		{"launchctl", "print", "system/" + relayServiceLabel},
		{"id", "_peers-relay"},
		{"dscl", ".", "-read", "/Users/_peers-relay"},
		{"dscl", ".", "-read", "/Groups/_peers-relay"},
		{"dscacheutil", "-q", "user", "-a", "name", "_peers-relay"},
		{"dscacheutil", "-q", "group", "-a", "name", "_peers-relay"},
		{"stat", "-f", "%Su:%Sg %Sp %N", relaySystemConfigPath, relaySystemUsersPath,
			"/var/lib/peers-relay", "/var/lib/peers-relay/run", "/var/log/peers", "/var/log/peers-relay", "/var/log/peers-relay/relay.log",
			installedBinary, "/usr/local/libexec"},
		{"ls", "-la", "/etc/peers", "/var/lib/peers-relay", "/var/lib/peers-relay/run", "/var/log/peers", "/var/log/peers-relay", "/usr/local/libexec"},
		{"plutil", "-lint", relayDaemonPlistPath},
	}
	for _, name := range []string{relayDaemonPlistPath, "/var/log/peers-relay/relay.log", relayStatusPath()} {
		t.Logf("diagnostics: %s:\n%s", name, readIfPresent(t, name))
	}
	for _, argv := range commands {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		out, err := exec.CommandContext(ctx, argv[0], argv[1:]...).CombinedOutput()
		cancel()
		t.Logf("diagnostics: %s:\n%s", strings.Join(argv, " "), dsutil.DiagnosticOutput(out, err))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	out, err := exec.CommandContext(ctx, "log", "show", "--last", "5m", "--style", "compact",
		"--predicate", `process == "xpcproxy" OR (process == "launchd" AND (eventMessage CONTAINS "`+relayServiceLabel+`" OR eventMessage CONTAINS[c] "spawn")) OR eventMessage CONTAINS "relay.log"`).CombinedOutput()
	cancel()
	t.Logf("diagnostics: launchd and xpcproxy's unified log:\n%s", dsutil.DiagnosticOutput(out, err))
}

// readIfPresent returns the file's content, or the read error, for the
// diagnostics.
func readIfPresent(t *testing.T, path string) string {
	t.Helper()
	data, err := exec.Command("cat", path).CombinedOutput()
	if err != nil {
		return err.Error() + "\n" + string(data)
	}
	return string(data)
}
