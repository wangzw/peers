package config

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// configOwner returns the uid and gid that own path.
func configOwner(t *testing.T, path string) (int, int) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatal("the file has no owner information")
	}
	return int(st.Uid), int(st.Gid)
}

// newRelaysFileCore builds a user-mode core confined to a temporary home, with
// the runtime and data checks replaced, without loading or writing any file. It
// returns the core and the configuration and relays paths.
func newRelaysFileCore(t *testing.T) (*core, string, string) {
	t.Helper()
	home := t.TempDir()
	c := newCore()
	c.skipDataCheck = true
	c.noBackground = true
	c.checkRuntime = func() (string, error) { return filepath.Join(home, "run"), nil }
	c.homeDir = func() (string, error) { return home, nil }
	c.hostname = func() (string, error) { return "hostA", nil }
	c.accountName = func() (string, error) { return "tester", nil }
	c.now = func() time.Time { return time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC) }
	c.routesSrc = watchTestRoutes{}
	dir := filepath.Join(home, ".peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.close)
	return c, filepath.Join(dir, "config.yaml"), filepath.Join(dir, "relays.yaml")
}

func writeRelaysTestFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func readRelaysTestFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("cannot read %s: %v", path, err)
	}
	return data
}

func relaysFileHomeBody() string {
	return "relays:\n  home:\n    address: relay.example.net:17444\n    api_key: " + relayTestSecret + "\n"
}

func countIgnoredWarnings(records []slog.Record, relaysPath string) int {
	n := 0
	for _, r := range records {
		if r.Level == slog.LevelWarn && strings.Contains(r.Message, "ignoring the relays section") && strings.Contains(r.Message, relaysPath) {
			n++
		}
	}
	return n
}
