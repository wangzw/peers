//go:build e2e

package relayreg

import (
	"encoding/json"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

// usageSetAsideLayout is the UTC time in a set-aside usage file's name, as the
// relay names it.
const usageSetAsideLayout = "20060102T150405Z"

// usageSetAsideNames returns the sorted set-aside names of name in the relay's
// data directory dir on node: the regular files named exactly
// <name>.unreadable-<UTC time in usageSetAsideLayout>. A directory with a
// matching name is not one of them.
func usageSetAsideNames(t *testing.T, node *harness.Node, dir, name string) []string {
	t.Helper()
	res := node.Exec(t, []string{"ls", "-1p", "--", dir}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("listing %s: exit code %d: %s%s", dir, res.ExitCode, res.Stdout, res.Stderr)
	}
	prefix := name + ".unreadable-"
	var names []string
	for _, line := range strings.Split(strings.TrimSpace(res.Stdout), "\n") {
		if strings.HasSuffix(line, "/") {
			continue
		}
		stamp, ok := strings.CutPrefix(line, prefix)
		if !ok {
			continue
		}
		if _, err := time.Parse(usageSetAsideLayout, stamp); err != nil {
			continue
		}
		names = append(names, line)
	}
	sort.Strings(names)
	return names
}

// usageSetAsideFromLog returns the set_aside value of the first
// `relay: usage file unreadable` line for file in the relay's run log.
func usageSetAsideFromLog(t *testing.T, log []byte, file string) string {
	t.Helper()
	for _, line := range strings.Split(string(log), "\n") {
		text := strings.TrimSpace(line)
		if text == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(text), &record); err != nil {
			continue
		}
		// The relay's run log writes its message under "event".
		if event, _ := record["event"].(string); event != "relay: usage file unreadable" {
			continue
		}
		if got, _ := record["file"].(string); got != file {
			continue
		}
		if setAside, ok := record["set_aside"].(string); ok {
			return setAside
		}
	}
	t.Fatalf("the relay log has no `relay: usage file unreadable` line for %s:\n%s", file, log)
	return ""
}

// usageHasName reports whether names holds want.
func usageHasName(names []string, want string) bool {
	for _, name := range names {
		if name == want {
			return true
		}
	}
	return false
}

// TestREQRelay112_SetAsideUsageFilesPruned checks that a relay that sets aside
// an unreadable usage.json and usage.json.bak keeps only the three newest
// set-aside files of each name, where the newest is the one its unreadable line
// names, leaves a directory with a matching name in place without counting it,
// and starts from zero showing usage_reset as before.
func TestREQRelay112_SetAsideUsageFilesPruned(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelaySelfSigned(2, 1))
	relayNode := c.Node("relay1")
	paths := relayPaths(t, "relay1", relayNode, nil)
	dataDir := paths.DataDir
	if res := relayNode.Exec(t, []string{"mkdir", "-p", "-m", "0700", "--", dataDir}, nil); res.ExitCode != 0 {
		t.Fatalf("creating the relay's data directory: %s%s", res.Stdout, res.Stderr)
	}

	// Older than any stamp the run writes, so the run's own set-aside is the
	// newest.
	oldStamps := []string{
		"20200101T000000Z", "20200101T000100Z", "20200101T000200Z", "20200101T000300Z",
	}
	for _, name := range []string{"usage.json", "usage.json.bak"} {
		for _, stamp := range oldStamps {
			path := filepath.Join(dataDir, name+".unreadable-"+stamp)
			replaceFileAsAccount(t, relayNode.Exec, path, []byte("old contents"), 0o600)
		}
		replaceFileAsAccount(t, relayNode.Exec, filepath.Join(dataDir, name), []byte("not JSON\n"), 0o600)
	}
	// A directory with a matching name and the oldest stamp: it must not count
	// among the three, and must not be removed when older entries go.
	setAsideDir := filepath.Join(dataDir, "usage.json.unreadable-20190101T000000Z")
	if res := relayNode.Exec(t, []string{"mkdir", "-m", "0700", "--", setAsideDir}, nil); res.ExitCode != 0 {
		t.Fatalf("creating the set-aside directory %s: %s%s", setAsideDir, res.Stdout, res.Stderr)
	}

	rn := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{Mode: harness.RelayModeSelfSigned})
	status := mustStatus(t, rn)
	if status.Listen == "" {
		t.Fatalf("the relay reports no listen address: %+v", status)
	}
	if warningOf(status, "usage_reset") == nil {
		t.Errorf("the relay does not show the usage_reset warning: %v", status.Warnings)
	}

	for _, name := range []string{"usage.json", "usage.json.bak"} {
		names := usageSetAsideNames(t, relayNode, dataDir, name)
		if len(names) != 3 {
			t.Errorf("%s set-asides are %v, want three", name, names)
			continue
		}
		file := filepath.Join(dataDir, name)
		newest := names[len(names)-1]
		if named := usageSetAsideFromLog(t, rn.Log(t), file); named != newest {
			t.Errorf("the set-aside the relay names for %s is %q, want the newest %q", name, named, newest)
		}
		for _, stamp := range oldStamps[:2] {
			if gone := name + ".unreadable-" + stamp; usageHasName(names, gone) {
				t.Errorf("the old set-aside %s survives: %v", gone, names)
			}
		}
	}
	if res := relayNode.Exec(t, []string{"ls", "-1d", "--", setAsideDir}, nil); res.ExitCode != 0 {
		t.Errorf("the set-aside directory %s was removed: %s%s", setAsideDir, res.Stdout, res.Stderr)
	}
}
