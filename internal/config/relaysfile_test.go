package config

import (
	"bytes"
	"errors"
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

// TestLoadRelaysFileResolvesAPIKeyEnv checks that Load resolves an entry's
// api_key_env from the process environment through the seam and leaves the
// variable set.
func TestLoadRelaysFileResolvesAPIKeyEnv(t *testing.T) {
	body := "relays:\n  home:\n    address: relay.example.net:17444\n    api_key_env: PEERS_KEY_HOME\n"
	t.Run("through the seam", func(t *testing.T) {
		setRelayLookup(t, func(name string) (string, bool) {
			if name == "PEERS_KEY_HOME" {
				return relayTestSecret, true
			}
			return "", false
		})
		c, _ := newRelayLoadCore(t, body)
		if err := c.load(ModeUser, ""); err != nil {
			t.Fatalf("load error = %v", err)
		}
		entries := relaysWithLock(c)
		want := RelayEntry{Name: "home", Address: "relay.example.net:17444", APIKey: relayTestSecret, APIKeyEnv: "PEERS_KEY_HOME", Register: true}
		if len(entries) != 1 || entries[0] != want {
			t.Errorf("entries = %+v, want %+v", entries, want)
		}
	})

	t.Run("variable left set", func(t *testing.T) {
		t.Setenv("PEERS_KEY_HOME", relayTestSecret)
		c, _ := newRelayLoadCore(t, body)
		if err := c.load(ModeUser, ""); err != nil {
			t.Fatalf("load error = %v", err)
		}
		if got := os.Getenv("PEERS_KEY_HOME"); got != relayTestSecret {
			t.Errorf("PEERS_KEY_HOME after load = %q, want the value left set", got)
		}
		if entries := relaysWithLock(c); len(entries) != 1 || entries[0].APIKey != relayTestSecret {
			t.Errorf("entries = %+v, want the resolved key", entries)
		}
	})

	const badValue = "bad-variable-value-42"
	for _, tc := range []struct {
		name    string
		engine  string
		lookup  func(string) (string, bool)
		wantVar bool
		value   string
	}{
		{name: "unset variable", engine: body, lookup: func(string) (string, bool) { return "", false }, wantVar: true},
		{name: "empty variable", engine: body, lookup: func(string) (string, bool) { return "", true }, wantVar: true},
		{name: "malformed value", engine: body, lookup: func(string) (string, bool) { return badValue, true }, wantVar: true, value: badValue},
		{name: "malformed name", engine: "relays:\n  home:\n    address: relay.example.net:17444\n    api_key_env: PEERS-KEY\n", lookup: func(string) (string, bool) { return relayTestSecret, true }},
		{name: "key-shaped name", engine: "relays:\n  home:\n    address: relay.example.net:17444\n    api_key_env: \"" + relayTestSecret + "\"\n", lookup: func(string) (string, bool) { return relayTestSecret, true }, value: relayTestSecret},
		{name: "both forms", engine: "relays:\n  home:\n    address: relay.example.net:17444\n    api_key: " + relayTestSecret + "\n    api_key_env: PEERS_KEY_HOME\n", lookup: func(string) (string, bool) { return relayTestSecret, true }},
		{name: "neither form", engine: "relays:\n  home:\n    address: relay.example.net:17444\n", lookup: func(string) (string, bool) { return relayTestSecret, true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setRelayLookup(t, tc.lookup)
			c, _ := newRelayLoadCore(t, tc.engine)
			err := c.load(ModeUser, "")
			if err == nil {
				t.Fatal("load succeeded, want a refusal")
			}
			if !errors.Is(err, ErrInvalidValue) {
				t.Errorf("error = %v, want ErrInvalidValue", err)
			}
			if tc.wantVar && !errors.Is(err, ErrRelayKeyVariable) {
				t.Errorf("error = %v, want ErrRelayKeyVariable", err)
			}
			for _, want := range []string{"relays.home", filepath.Join(filepath.Dir(c.paths.ConfigFile), "relays.yaml")} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not name %q", err.Error(), want)
				}
			}
			if tc.wantVar && !strings.Contains(err.Error(), "PEERS_KEY_HOME") {
				t.Errorf("error %q does not name PEERS_KEY_HOME", err.Error())
			}
			if tc.value != "" && strings.Contains(err.Error(), tc.value) {
				t.Errorf("error %q carries the variable's value", err.Error())
			}
		})
	}
}

// TestRelaysReloadResolvesAPIKeyEnv checks that a changed relays.yaml resolves
// its api_key_env at adoption, and that a refusal keeps every current entry,
// leaves the digest unchanged and logs the refusal.
func TestRelaysReloadResolvesAPIKeyEnv(t *testing.T) {
	start := "relays:\n  home:\n    address: relay.example.net:17444\n    api_key: " + relayTestSecret + "\n"
	c, configPath := newRelayCore(t, start)
	installCoreForTest(t, c)
	relaysPath := filepath.Join(filepath.Dir(configPath), "relays.yaml")
	before := relaysWithLock(c)
	beforeDigest := c.relaysDigest
	var logs bytes.Buffer
	c.logger = slog.New(slog.NewTextHandler(&logs, nil))

	unset := func(string) (string, bool) { return "", false }
	setRelayLookup(t, unset)
	writeRelaysTestFile(t, relaysPath, "relays:\n  home:\n    address: relay.example.net:17444\n    api_key_env: PEERS_KEY_HOME\n")
	c.rescanOnce()
	ncDrain(t, c)
	after := relaysWithLock(c)
	if !relaysEqual(after, before) {
		t.Errorf("entries changed from %+v to %+v after a refused reload", before, after)
	}
	if c.relaysDigest != beforeDigest {
		t.Errorf("relays digest changed from %q to %q after a refused reload", beforeDigest, c.relaysDigest)
	}
	for _, want := range []string{"keeping the current relay entries", "relays.home.api_key_env", "PEERS_KEY_HOME"} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("run log %q does not contain %q", logs.String(), want)
		}
	}

	newKey := testRelayKey("other")
	setRelayLookup(t, func(name string) (string, bool) {
		if name == "PEERS_KEY_HOME" {
			return newKey, true
		}
		return "", false
	})
	writeRelaysTestFile(t, relaysPath, "relays:\n  home:\n    address: relay.example.net:17444\n    api_key_env: PEERS_KEY_HOME\n")
	c.rescanOnce()
	ncDrain(t, c)
	got := relaysWithLock(c)
	if len(got) != 1 || got[0].APIKey != newKey || got[0].APIKeyEnv != "PEERS_KEY_HOME" {
		t.Errorf("entries after the reload = %+v, want APIKeyEnv PEERS_KEY_HOME resolved to the new key", got)
	}
}

// TestRelaysReloadRefusesKeyShapedVariableName checks that an adoption of a
// relays.yaml whose api_key_env has the form of a relay API key keeps every
// current entry, logs the refusal naming the entry, and never carries the name.
func TestRelaysReloadRefusesKeyShapedVariableName(t *testing.T) {
	start := "relays:\n  home:\n    address: relay.example.net:17444\n    api_key: " + relayTestSecret + "\n"
	c, configPath := newRelayCore(t, start)
	relaysPath := filepath.Join(filepath.Dir(configPath), "relays.yaml")
	before := relaysWithLock(c)
	var logs bytes.Buffer
	c.logger = slog.New(slog.NewTextHandler(&logs, nil))

	writeRelaysTestFile(t, relaysPath, "relays:\n  home:\n    address: relay.example.net:17444\n    api_key_env: \""+relayTestSecret+"\"\n")
	c.rescanOnce()
	ncDrain(t, c)
	after := relaysWithLock(c)
	if !relaysEqual(after, before) {
		t.Errorf("entries changed from %+v to %+v after a refused reload", before, after)
	}
	for _, want := range []string{"keeping the current relay entries", "relays.home.api_key_env"} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("run log %q does not contain %q", logs.String(), want)
		}
	}
	if strings.Contains(logs.String(), relayTestSecret) {
		t.Errorf("run log carries the key-shaped variable name")
	}
}
