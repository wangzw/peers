package relay

import (
	"bytes"
	"strings"
	"testing"

	"github.com/wangzw/peers/relayserver"
)

// TestChangedNextStartKeys checks that the next-start keys are reported only
// when their effective value changes.
func TestChangedNextStartKeys(t *testing.T) {
	base := defaultConfig()
	base.address = "relay.test:17444"
	base.addressSet = true
	base.listen = ":17444"
	base.listenSet = true

	t.Run("no change", func(t *testing.T) {
		if keys := changedNextStartKeys(base, base); len(keys) != 0 {
			t.Errorf("keys = %v, want none", keys)
		}
	})
	t.Run("address", func(t *testing.T) {
		next := base
		next.address = "relay2.test:17444"
		if keys := changedNextStartKeys(base, next); len(keys) != 1 || keys[0] != "relay.address" {
			t.Errorf("keys = %v, want [relay.address]", keys)
		}
	})
	t.Run("tls", func(t *testing.T) {
		next := base
		next.tls = relayserver.ModeOff
		if keys := changedNextStartKeys(base, next); len(keys) != 1 || keys[0] != "relay.tls" {
			t.Errorf("keys = %v, want [relay.tls]", keys)
		}
	})
	t.Run("listen", func(t *testing.T) {
		next := base
		next.listen = "127.0.0.1:23456"
		next.listenSet = true
		if keys := changedNextStartKeys(base, next); len(keys) != 1 || keys[0] != "relay.listen" {
			t.Errorf("keys = %v, want [relay.listen]", keys)
		}
	})
	t.Run("pending restart compares with the start", func(t *testing.T) {
		next := base
		next.tls = relayserver.ModeOff
		if keys := pendingRestartKeys(base, next); len(keys) != 1 || keys[0] != "relay.tls" {
			t.Errorf("keys = %v, want [relay.tls]", keys)
		}
	})
}

// TestProgramWarningsOrder checks the program warnings in the record's order
// with their texts.
func TestProgramWarningsOrder(t *testing.T) {
	cfg := defaultConfig()
	cfg.address = "relay.test:17444"
	cfg.addressSet = true
	cfg.obsolete = []string{"relay.tls_cert_file"}
	cfg.tls = relayserver.ModeOff
	cfg.listen = ":17444"
	cfg.listenSet = true

	p := &program{startCfg: cfg, configPath: "/p/relay.yaml", usersPath: "/p/users.yaml"}
	p.cfg.Store(&cfg)
	p.plainHTTPExposed = true
	p.setConfigState("relay.example at line 3: unknown key", nil, cfg.obsolete)
	p.setUsersError("/p/users.yaml: line 1: bad")
	p.setUsersWatchFailed("injected", testRevokedTime())

	warnings := p.warnings()
	wantCodes := []string{"plain_http_exposed", "obsolete_keys", "config_not_adopted", "users_not_adopted", "users_watch_failed"}
	if len(warnings) != len(wantCodes) {
		t.Fatalf("warnings = %v, want %v", warnings, wantCodes)
	}
	for i, code := range wantCodes {
		if warnings[i].Code != code {
			t.Errorf("warning %d = %q, want %q", i, warnings[i].Code, code)
		}
	}
	if !strings.Contains(warnings[0].Message, "relay.tls is off and relay.listen :17444 is not a loopback address") {
		t.Errorf("plain_http_exposed message = %q", warnings[0].Message)
	}
	if !strings.Contains(warnings[1].Message, "no longer used and ignored: relay.tls_cert_file; remove them from /p/relay.yaml") {
		t.Errorf("obsolete_keys message = %q", warnings[1].Message)
	}
	if !strings.Contains(warnings[2].Message, "the relay keeps the configuration it adopted before") {
		t.Errorf("config_not_adopted message = %q", warnings[2].Message)
	}
	if !strings.Contains(warnings[3].Message, "the relay keeps the users and keys file it adopted before") {
		t.Errorf("users_not_adopted message = %q", warnings[3].Message)
	}
	if !strings.Contains(warnings[4].Message, "watching the users and keys file has failed since 2026-12-05T09:00:00Z: injected") {
		t.Errorf("users_watch_failed message = %q", warnings[4].Message)
	}
}

// TestSyncWarningLines checks that the program logs a warning line when a
// logged warning is raised and a cleared line when it no longer applies.
func TestSyncWarningLines(t *testing.T) {
	cfg := defaultConfig()
	p := &program{startCfg: cfg, configPath: "/p/relay.yaml", loggedWarnings: make(map[string]string)}
	var buf bytes.Buffer
	p.log = testRelayLog(&buf)

	p.plainHTTPExposed = true
	p.syncWarningLines()
	lines := decodedLines(buf.Bytes())
	if got := countLines(lines, "relay: warning", map[string]string{"code": "plain_http_exposed"}); got != 1 {
		t.Errorf("warning lines = %d, want 1:\n%s", got, buf.String())
	}

	buf.Reset()
	p.plainHTTPExposed = false
	p.syncWarningLines()
	if got := countLines(decodedLines(buf.Bytes()), "relay: warning cleared", map[string]string{"code": "plain_http_exposed"}); got != 1 {
		t.Errorf("cleared lines = %d, want 1:\n%s", got, buf.String())
	}

	// A second sync with nothing changed writes nothing.
	buf.Reset()
	p.syncWarningLines()
	if buf.Len() != 0 {
		t.Errorf("a second sync wrote %q, want nothing", buf.String())
	}
}

// TestPlainHTTPExposedMessage checks the warning text.
func TestPlainHTTPExposedMessage(t *testing.T) {
	got := plainHTTPExposedMessage(":17444")
	want := "relay.tls is off and relay.listen :17444 is not a loopback address: the hop from the gateway must be the loopback interface or a network that encrypts it"
	if got != want {
		t.Errorf("message = %q, want %q", got, want)
	}
}
