package main

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/relay/relayusers"
)

// relaySandboxConfig writes the relay's configuration file under the sandbox
// home.
func relaySandboxConfig(t *testing.T, sb *sandbox, body string) {
	t.Helper()
	dir := filepath.Join(sb.home, ".peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("create relay directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "relay.yaml"), []byte(body), 0o600); err != nil {
		t.Fatalf("write relay configuration: %v", err)
	}
}

// relaySandboxServingConfig writes a version 2 configuration that serves on a
// loopback port and the users file.
func relaySandboxServingConfig(t *testing.T, sb *sandbox) {
	t.Helper()
	relaySandboxConfig(t, sb, "relay:\n  address: \"relay.test:17444\"\n  tls: off\n  listen: \"127.0.0.1:0\"\n")
	if err := os.WriteFile(filepath.Join(sb.home, ".peers", "relay-users.yaml"), relayusers.Template(), 0o600); err != nil {
		t.Fatalf("write users file: %v", err)
	}
}

// TestRelayProcessHoldsWithoutAddress checks that a relay configuration without
// relay.address keeps the process running with no listener, writes the holding
// record naming relay.address, and removes the record on an orderly stop.
func TestRelayProcessHoldsWithoutAddress(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("service run --relay as root reads /etc/peers")
	}
	sb := newSandbox(t)
	relaySandboxConfig(t, sb, "relay:\n  tls: off\n  listen: \"127.0.0.1:0\"\n")

	p := startBrokerTerminal(t, sb, "--relay")
	statusPath := filepath.Join(sb.runtimeDir(), "relay-status.json")
	var st relay.Status
	deadline := time.Now().Add(processTimeout)
	for {
		select {
		case <-p.exited:
			t.Fatalf("the relay exited while holding (stderr: %s)", p.stderr.String())
		default:
		}
		var err error
		st, err = relay.ReadStatus(statusPath)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no holding status record within %s (stderr: %s)", processTimeout, p.stderr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if st.PID != p.cmd.Process.Pid {
		t.Errorf("status pid = %d, want %d", st.PID, p.cmd.Process.Pid)
	}
	if st.Level != "user" {
		t.Errorf("status level = %q, want user", st.Level)
	}
	if st.Listen != "" {
		t.Errorf("status listen = %q, want empty: a holding relay binds nothing", st.Listen)
	}
	found := false
	for _, w := range st.Warnings {
		if w.Code == "address_not_set" {
			found = true
		}
	}
	if !found {
		t.Errorf("status warnings = %v, want address_not_set", st.Warnings)
	}
	select {
	case <-p.exited:
		t.Fatalf("the relay exited while holding (stderr: %s)", p.stderr.String())
	default:
	}

	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}
	if code := p.wait(processTimeout); code != exitOK {
		t.Fatalf("service run --relay exit code after SIGTERM = %d, want %d (stderr: %s)", code, exitOK, p.stderr.String())
	}
	if _, err := os.Stat(statusPath); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the status record survived the orderly stop: %v", err)
	}
}

// TestRelayProcessServesAndStops checks that a version 2 relay serves until
// SIGTERM, reporting its pid and level, and removes its status record on the
// orderly stop.
func TestRelayProcessServesAndStops(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("service run --relay as root reads /etc/peers")
	}
	sb := newSandbox(t)
	relaySandboxServingConfig(t, sb)

	p := startBrokerTerminal(t, sb, "--relay")
	statusPath := filepath.Join(sb.runtimeDir(), "relay-status.json")
	var st relay.Status
	deadline := time.Now().Add(processTimeout)
	for {
		select {
		case <-p.exited:
			t.Fatalf("the relay exited before writing its status record (stderr: %s)", p.stderr.String())
		default:
		}
		var err error
		st, err = relay.ReadStatus(statusPath)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no status record within %s (stderr: %s)", processTimeout, p.stderr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if st.PID != p.cmd.Process.Pid {
		t.Errorf("status pid = %d, want %d", st.PID, p.cmd.Process.Pid)
	}
	if st.Level != "user" {
		t.Errorf("status level = %q, want user", st.Level)
	}
	if st.Listen == "" {
		t.Error("status listen is empty")
	}
	if st.Address != "relay.test:17444" {
		t.Errorf("status address = %q, want relay.test:17444", st.Address)
	}

	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}
	if code := p.wait(processTimeout); code != exitOK {
		t.Fatalf("service run --relay exit code after SIGTERM = %d, want %d (stderr: %s)", code, exitOK, p.stderr.String())
	}
	if _, err := os.Stat(statusPath); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the status record survived the orderly stop: %v", err)
	}
}

// TestRelayProcessKeyIssueReturnsAfterAdoption checks that relay key issue
// returns only once the running relay has adopted the key: at that moment the
// status record counts the key and the last line says the relay adopted it.
func TestRelayProcessKeyIssueReturnsAfterAdoption(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("service run --relay as root reads /etc/peers")
	}
	sb := newSandbox(t)
	relaySandboxServingConfig(t, sb)

	p := startBrokerTerminal(t, sb, "--relay")
	statusPath := filepath.Join(sb.runtimeDir(), "relay-status.json")
	deadline := time.Now().Add(processTimeout)
	for {
		select {
		case <-p.exited:
			t.Fatalf("the relay exited before writing its status record (stderr: %s)", p.stderr.String())
		default:
		}
		if _, err := relay.ReadStatus(statusPath); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no status record within %s (stderr: %s)", processTimeout, p.stderr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}

	if res := runCLI(t, sb, processTimeout, "relay", "user", "add", "alice"); res.code != exitOK {
		t.Fatalf("relay user add exit code = %d, want %d (stdout %q, stderr %q)", res.code, exitOK, res.stdout, res.stderr)
	}

	res := runCLI(t, sb, processTimeout, "relay", "key", "issue", "alice")
	if res.code != exitOK {
		t.Fatalf("relay key issue exit code = %d, want %d (stdout %q, stderr %q)", res.code, exitOK, res.stdout, res.stderr)
	}
	st, err := relay.ReadStatus(statusPath)
	if err != nil {
		t.Fatalf("read the status record: %v", err)
	}
	if st.Keys != 1 {
		t.Errorf("status keys = %d right after the command returned, want 1 (the relay had not adopted the key)", st.Keys)
	}
	lines := strings.Split(strings.TrimSuffix(res.stdout, "\n"), "\n")
	if len(lines) < 6 {
		t.Fatalf("stdout has %d lines, want the three hint lines and the adoption line:\n%s", len(lines), res.stdout)
	}
	wantHint := []string{
		"This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:",
		"  peers config relay add relay --address relay.test:17444 --key-file -",
		"and paste the key when it asks.",
	}
	for i, wantLine := range wantHint {
		if got := lines[2+i]; got != wantLine {
			t.Errorf("line %d = %q, want %q", 3+i, got, wantLine)
		}
	}
	want := "The running user-level relay (pid " + strconv.Itoa(p.cmd.Process.Pid) + ") has adopted the key; it is in effect now."
	if last := lines[len(lines)-1]; last != want {
		t.Errorf("last line = %q, want %q", last, want)
	}
}

// TestRelayProcessKeyIssueWithoutRelay checks that key issue with no relay
// running still prints the key and returns at once with the not-running line.
func TestRelayProcessKeyIssueWithoutRelay(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("the system level reads /etc/peers")
	}
	sb := newSandbox(t)
	dir := filepath.Join(sb.home, ".peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("create relay directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "relay-users.yaml"), relayusers.Template(), 0o600); err != nil {
		t.Fatalf("write users file: %v", err)
	}

	if res := runCLI(t, sb, processTimeout, "relay", "user", "add", "alice"); res.code != exitOK {
		t.Fatalf("relay user add exit code = %d, want %d (stdout %q, stderr %q)", res.code, exitOK, res.stdout, res.stderr)
	}
	res := runCLI(t, sb, processTimeout, "relay", "key", "issue", "alice")
	if res.code != exitOK {
		t.Fatalf("relay key issue exit code = %d, want %d (stdout %q, stderr %q)", res.code, exitOK, res.stdout, res.stderr)
	}
	lines := strings.Split(strings.TrimSuffix(res.stdout, "\n"), "\n")
	if want := "No user-level relay is running; the key takes effect when the relay starts."; lines[len(lines)-1] != want {
		t.Errorf("last line = %q, want %q", lines[len(lines)-1], want)
	}
}
