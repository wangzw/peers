package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"golang.org/x/term"

	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/service"
	"github.com/wangzw/peers/internal/testkit/ptytest"
	"github.com/wangzw/peers/pkg/peers/localclient"
)

const relayCmdSecret = "prk_0123456789abcdefghjkmnpqrstvwxyz0123456789abcdefghjk"

// relayCmdStart is the fake clock's starting instant in these tests.
var relayCmdStart = time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

const relayCmdHome = "relays:\n  home:\n    address: relay.example.net:17444\n    api_key: " + relayCmdSecret + "\n"

// TestConfigRelayDefaultPortDisplay checks that the relay entry command lines
// and the entries table write a relay on port 443 without the port, and that
// the status lookup still compares the canonical form.
func TestConfigRelayDefaultPortDisplay(t *testing.T) {
	var buf bytes.Buffer
	a := &app{stdout: &buf}
	for _, verb := range []string{"add", "change", "remove"} {
		buf.Reset()
		if err := a.reportRelayWrite(verb, "home", "relay.example.net:443", relayTarget{level: "user", files: config.RelayFiles{RelaysFile: "/tmp/relays.yaml"}}); err != nil {
			t.Fatalf("reportRelayWrite(%s): %v", verb, err)
		}
		if strings.Contains(buf.String(), "relay.example.net:443") {
			t.Errorf("%s line keeps the port: %q", verb, buf.String())
		}
		if !strings.Contains(buf.String(), "relay.example.net") {
			t.Errorf("%s line lost the host: %q", verb, buf.String())
		}
	}
	buf.Reset()
	if err := a.reportRelayWrite("add", "home", "relay.example.net:17444", relayTarget{level: "user", files: config.RelayFiles{RelaysFile: "/tmp/relays.yaml"}}); err != nil {
		t.Fatalf("reportRelayWrite: %v", err)
	}
	if want := "Added relay entry home (relay.example.net:17444) to the user-level Broker's relay entries file /tmp/relays.yaml."; !strings.Contains(buf.String(), want) {
		t.Errorf("line = %q, want %q", buf.String(), want)
	}

	buf.Reset()
	entries := []config.RelayEntry{
		{Name: "default", Address: "relay.example.net:443", APIKey: relayCmdSecret},
		{Name: "other", Address: "relay.example.net:17444", APIKey: relayCmdSecret},
	}
	if err := writeRelayEntryTable(&buf, entries, relayTarget{}); err != nil {
		t.Fatalf("writeRelayEntryTable: %v", err)
	}
	out := buf.String()
	if strings.Contains(out, "relay.example.net:443") {
		t.Errorf("the entries table keeps the default port: %q", out)
	}
	if !strings.Contains(out, "relay.example.net:17444") {
		t.Errorf("the entries table lost the non-default port: %q", out)
	}
	if !strings.Contains(out, "default") {
		t.Errorf("the entries table lost the default entry: %q", out)
	}

	statuses := []termcmd.RelayEntryStatus{{Name: "home", Address: "relay.example.net:443"}}
	if got := relayStatusNamed(statuses, "home", "relay.example.net:443"); got == nil {
		t.Error("relayStatusNamed did not match the canonical address")
	}
	if got := relayStatusNamed(statuses, "home", "relay.example.net"); got != nil {
		t.Error("relayStatusNamed matched the display form, want the canonical form only")
	}
}

const relayCmdBody = `# top comment
relays:
  home:
    address: Relay.Example.Net.:17444 # the relay host
    api_key: ` + relayCmdSecret + `
    fingerprint: abc
  backup:
    address: backup.example.net:17446
    api_key: ` + relayCmdSecret + `
    register: false
extra:
  keep: value
`

func relayCmdDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

type relayCmdEnv struct {
	app              *app
	stdout, stderr   *bytes.Buffer
	path             string
	configPath       string
	systemPath       string
	systemConfigPath string
	status           func(call int) (termcmd.RelayStatus, error)
	statusCalls      int
	now              time.Time
	sleeps           int
	euid             int
	stdin            io.Reader
	terminal         bool
	mode             config.Mode
	modeCalls        int
	installed        map[service.Level]bool
	installErr       error
	installCalls     []service.Level
}

// newRelayCmdEnv builds an app whose relay entry commands use the real config
// editor and reader over a temporary file. status answers the Broker queries;
// nil means no Broker is running. The user and system levels have separate
// files, and the body is written to both.
func newRelayCmdEnv(t *testing.T, body string, status func(call int) (termcmd.RelayStatus, error)) *relayCmdEnv {
	t.Helper()
	dir := t.TempDir()
	configPath := filepath.Join(dir, "user", "config.yaml")
	systemConfigPath := filepath.Join(dir, "system", "config.yaml")
	for _, path := range []string{configPath, systemConfigPath} {
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatalf("create the configuration directory: %v", err)
		}
		if err := os.WriteFile(path, []byte("broker:\n  alias: box\n"), 0o600); err != nil {
			t.Fatalf("write configuration file: %v", err)
		}
	}
	path := filepath.Join(dir, "user", "relays.yaml")
	systemPath := filepath.Join(dir, "system", "relays.yaml")
	if body != "" {
		for _, path := range []string{path, systemPath} {
			if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
				t.Fatalf("write relays file: %v", err)
			}
		}
	}
	env := &relayCmdEnv{
		stdout:           new(bytes.Buffer),
		stderr:           new(bytes.Buffer),
		path:             path,
		configPath:       configPath,
		systemPath:       systemPath,
		systemConfigPath: systemConfigPath,
		status:           status,
		now:              relayCmdStart,
		euid:             1000,
		installed:        map[service.Level]bool{},
	}
	env.stdin = strings.NewReader("")
	env.app = &app{
		stdin:  env.stdin,
		stdout: env.stdout,
		stderr: env.stderr,
		deps: deps{
			euid: func() int { return env.euid },
			relayStatus: func(context.Context) (termcmd.RelayStatus, error) {
				env.statusCalls++
				if env.status == nil {
					return termcmd.RelayStatus{}, localclient.ErrNoBroker
				}
				return env.status(env.statusCalls)
			},
			relayRead: config.ReadRelayEntries,
			relayEdit: config.EditRelayEntries,
			relayFiles: func(mode config.Mode) (config.RelayFiles, error) {
				env.mode = mode
				env.modeCalls++
				if mode == config.ModeSystem {
					return config.RelayFiles{ConfigFile: env.systemConfigPath, RelaysFile: env.systemPath}, nil
				}
				return config.RelayFiles{ConfigFile: env.configPath, RelaysFile: env.path}, nil
			},
			serviceInstalled: func(level service.Level) (bool, error) {
				env.installCalls = append(env.installCalls, level)
				if env.installErr != nil {
					return false, env.installErr
				}
				return env.installed[level], nil
			},
			now:           func() time.Time { return env.now },
			sleep:         func(d time.Duration) { env.sleeps++; env.now = env.now.Add(d) },
			terminalInput: func(io.Reader) bool { return env.terminal },
			// Leave readTerminalLine nil so the commands use the real reader, the
			// production fallback, in the prompt test.
		},
	}
	return env
}

func (e *relayCmdEnv) setStdin(r io.Reader) {
	e.stdin = r
	e.app.stdin = r
}

func (e *relayCmdEnv) run(args ...string) int {
	return e.app.runClient(context.Background(), append([]string{"relay"}, args...))
}

// relayStatusFromFile answers the Broker status from the file's current bytes,
// so the command sees the digest of the edit it just wrote. entry is added to
// the relay list from the second call on.
func relayStatusFromFile(t *testing.T, path, level string, entry func(call int) []termcmd.RelayEntryStatus) func(int) (termcmd.RelayStatus, error) {
	t.Helper()
	return func(call int) (termcmd.RelayStatus, error) {
		data, err := os.ReadFile(path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				data = nil
			} else {
				return termcmd.RelayStatus{}, err
			}
		}
		st := termcmd.RelayStatus{Level: level, RelaysDigest: relayCmdDigest(data)}
		if call > 1 {
			st.Relays = entry(call)
		}
		return st, nil
	}
}

func relayStatusError(err error) func(int) (termcmd.RelayStatus, error) {
	return func(int) (termcmd.RelayStatus, error) { return termcmd.RelayStatus{}, err }
}

func readRelayCmdFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ""
		}
		t.Fatalf("read config file: %v", err)
	}
	return string(data)
}

// requireRelayCmdLine checks that stdout carries want as one whole line.
func requireRelayCmdLine(t *testing.T, stdout, want string) {
	t.Helper()
	for _, line := range strings.Split(strings.TrimSuffix(stdout, "\n"), "\n") {
		if line == want {
			return
		}
	}
	t.Errorf("stdout does not carry the line %q:\n%s", want, stdout)
}

// relayCmdStderrLines splits standard error into lines, nil when empty.
func relayCmdStderrLines(stderr string) []string {
	stderr = strings.TrimSuffix(stderr, "\n")
	if stderr == "" {
		return nil
	}
	return strings.Split(stderr, "\n")
}

// relayCmdRow returns the whitespace-separated fields of the table row named
// name.
func relayCmdRow(t *testing.T, stdout, name string) []string {
	t.Helper()
	for _, line := range strings.Split(stdout, "\n") {
		fields := strings.Fields(line)
		if len(fields) > 0 && fields[0] == name {
			return fields
		}
	}
	t.Fatalf("the table has no row for %s:\n%s", name, stdout)
	return nil
}

// TestConfigRelayAddNoBroker checks that add writes the entry, keeps the file's
// mode and prints the file line and the no-Broker line.
func TestConfigRelayAddNoBroker(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdBody, nil)
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "Office.Example.NET.:17447", "--key-file", "-"); code != exitOK {
		t.Fatalf("add returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	first := fmt.Sprintf("Added relay entry office (office.example.net:17447) to the user-level Broker's relay entries file %s.", env.path)
	requireRelayCmdLine(t, env.stdout.String(), first)
	requireRelayCmdLine(t, env.stdout.String(), "No Broker is running; the change applies when the Broker starts.")
	if strings.Contains(env.stdout.String(), relayCmdSecret) || strings.Contains(env.stderr.String(), relayCmdSecret) {
		t.Error("the key reached the output")
	}
	data := readRelayCmdFile(t, env.path)
	for _, want := range []string{"# top comment", "# the relay host", "keep: value", "address: office.example.net:17447", "api_key: " + relayCmdSecret} {
		if !strings.Contains(data, want) {
			t.Errorf("the file lost %q:\n%s", want, data)
		}
	}
	if info, err := os.Stat(env.path); err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("mode = %v (%v), want 0600", info.Mode().Perm(), err)
	}
	if env.mode != config.ModeUser || env.modeCalls != 1 {
		t.Errorf("relayFiles calls = %d mode %v, want one user-level call", env.modeCalls, env.mode)
	}
}

// TestConfigRelayAddRegistered checks that add waits for adoption and the
// registered outcome.
func TestConfigRelayAddRegistered(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = relayStatusFromFile(t, env.path, "user", func(int) []termcmd.RelayEntryStatus {
		return []termcmd.RelayEntryStatus{{Name: "office", Address: "office.example.net:17447", State: "registered"}}
	})
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitOK {
		t.Fatalf("add returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	requireRelayCmdLine(t, env.stdout.String(), "The Broker adopted it; relay office is registered.")
	if env.statusCalls < 2 {
		t.Errorf("status calls = %d, want at least 2", env.statusCalls)
	}
}

// relayRegistrationOffStatus answers with a registration-off entry that reports
// neither the relay user nor a detail until settledFrom, so the wait's repeated
// reads are exercised; from then on it reports user and detail. A detail means
// the Broker stopped using the relay, which is what ends the wait.
func relayRegistrationOffStatus(t *testing.T, path, name, address string, settledFrom int, user, detail string) func(int) (termcmd.RelayStatus, error) {
	t.Helper()
	return relayStatusFromFile(t, path, "user", func(call int) []termcmd.RelayEntryStatus {
		entry := termcmd.RelayEntryStatus{Name: name, Address: address, State: "registration off"}
		if call >= settledFrom {
			entry.User = user
			entry.Detail = detail
			entry.Stopped = detail != ""
		}
		return []termcmd.RelayEntryStatus{entry}
	})
}

// TestConfigRelayAddRegistrationOff checks that add with registration off reads
// Status until the relay user appears and prints the accepted line.
func TestConfigRelayAddRegistrationOff(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = relayRegistrationOffStatus(t, env.path, "office", "office.example.net:17447", 4, "alice", "")
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-", "--register=false"); code != exitOK {
		t.Fatalf("add returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	requireRelayCmdLine(t, env.stdout.String(), "The Broker adopted it; relay office is registration off and the relay accepted its key.")
	if env.statusCalls < 4 {
		t.Errorf("status calls = %d, want the wait to read Status until the user appears", env.statusCalls)
	}
}

// TestConfigRelayAddRegistrationOffDetail checks that add with registration off
// reads Status until a detail appears, prints it and exits 1, the detail
// deciding when the relay user is also reported.
func TestConfigRelayAddRegistrationOffDetail(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = relayRegistrationOffStatus(t, env.path, "office", "office.example.net:17447", 4, "alice", "the relay rejected the key")
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-", "--register=false"); code != exitFailure {
		t.Fatalf("add returned %d, want %d", code, exitFailure)
	}
	requireRelayCmdLine(t, env.stdout.String(), "The Broker adopted it; relay office is registration off: the relay rejected the key.")
	if env.stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", env.stderr.String())
	}
	if env.statusCalls < 4 {
		t.Errorf("status calls = %d, want the wait to read Status until the detail appears", env.statusCalls)
	}
}

// TestConfigRelayAddRegistrationOffNotConfirmed checks the sixty-second failure
// when the relay reports neither its user nor a stop, after repeated reads.
func TestConfigRelayAddRegistrationOffNotConfirmed(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = relayRegistrationOffStatus(t, env.path, "office", "office.example.net:17447", 1<<30, "", "")
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-", "--register=false"); code != exitFailure {
		t.Fatalf("add returned %d, want %d", code, exitFailure)
	}
	requireRelayCmdLine(t, env.stdout.String(), "relay office has not yet confirmed its key; the Broker keeps trying, and peers-broker status shows the outcome")
	if env.stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", env.stderr.String())
	}
	if got := env.now.Sub(relayCmdStart); got < 60*time.Second || got > 61*time.Second {
		t.Errorf("the wait advanced %v, want between 60s and 61s", got)
	}
	if env.statusCalls < 60 {
		t.Errorf("status calls = %d, want the wait to keep reading Status", env.statusCalls)
	}
}

// TestConfigRelayAddRegistersAfterRetry checks that a failed attempt the Broker
// retries does not end the command: it says once on standard error that it waits
// for the next attempt, then reports the registration.
func TestConfigRelayAddRegistersAfterRetry(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = relayStatusFromFile(t, env.path, "user", func(call int) []termcmd.RelayEntryStatus {
		entry := termcmd.RelayEntryStatus{Name: "office", Address: "office.example.net:17447", State: "registering", Detail: "relay unreachable; next attempt at 2026-12-06T12:00:02Z"}
		if call >= 4 {
			entry.State = "registered"
			entry.Detail = ""
		}
		return []termcmd.RelayEntryStatus{entry}
	})
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitOK {
		t.Fatalf("add returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	requireRelayCmdLine(t, env.stdout.String(), "The Broker adopted it; relay office is registered.")
	lines := relayCmdStderrLines(env.stderr.String())
	if len(lines) != 1 {
		t.Fatalf("stderr = %q, want exactly one line", env.stderr.String())
	}
	want := "An attempt to register at relay office failed: relay unreachable; next attempt at 2026-12-06T12:00:02Z; waiting for the next attempt."
	if lines[0] != want {
		t.Errorf("stderr line = %q, want %q", lines[0], want)
	}
}

// TestConfigRelayAddRegistrationFailedAfterRetry checks that a final registration
// failure still ends the command with the failure line and its reason.
func TestConfigRelayAddRegistrationFailedAfterRetry(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = relayStatusFromFile(t, env.path, "user", func(call int) []termcmd.RelayEntryStatus {
		entry := termcmd.RelayEntryStatus{Name: "office", Address: "office.example.net:17447", State: "registering", Detail: "relay unreachable"}
		if call >= 3 {
			entry.State = "registration failed"
			entry.Detail = "the relay rejected the key"
		}
		return []termcmd.RelayEntryStatus{entry}
	})
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitFailure {
		t.Fatalf("add returned %d, want %d", code, exitFailure)
	}
	requireRelayCmdLine(t, env.stdout.String(), "The Broker adopted it; relay office is registration failed: the relay rejected the key.")
}

// TestConfigRelayAddRegistersThroughBound checks the detailed timeout line and the
// one standard error line when the Broker keeps retrying past the bound.
func TestConfigRelayAddRegistersThroughBound(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = relayStatusFromFile(t, env.path, "user", func(int) []termcmd.RelayEntryStatus {
		return []termcmd.RelayEntryStatus{{Name: "office", Address: "office.example.net:17447", State: "registering", Detail: "relay unreachable"}}
	})
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitFailure {
		t.Fatalf("add returned %d, want %d", code, exitFailure)
	}
	requireRelayCmdLine(t, env.stdout.String(), "The Broker adopted it; relay office is registering: relay unreachable; the Broker keeps trying, and peers-broker status shows the outcome.")
	lines := relayCmdStderrLines(env.stderr.String())
	if len(lines) != 1 {
		t.Fatalf("stderr = %q, want exactly one line", env.stderr.String())
	}
	want := "An attempt to register at relay office failed: relay unreachable; waiting for the next attempt."
	if lines[0] != want {
		t.Errorf("stderr line = %q, want %q", lines[0], want)
	}
	if got := env.now.Sub(relayCmdStart); got < 60*time.Second || got > 61*time.Second {
		t.Errorf("the wait advanced %v, want between 60s and 61s", got)
	}
}

// TestConfigRelayOutcomeEndsEarly checks that a next attempt beyond the bound
// ends the command at once with the detailed timeout line and no standard error
// line.
func TestConfigRelayOutcomeEndsEarly(t *testing.T) {
	start := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = relayStatusFromFile(t, env.path, "user", func(int) []termcmd.RelayEntryStatus {
		return []termcmd.RelayEntryStatus{{
			Name:         "office",
			Address:      "office.example.net:17447",
			State:        "registering",
			Detail:       "relay certificate could not be verified",
			WaitingUntil: start.Add(10 * time.Minute),
		}}
	})
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitFailure {
		t.Fatalf("add returned %d, want %d", code, exitFailure)
	}
	requireRelayCmdLine(t, env.stdout.String(), "The Broker adopted it; relay office is registering: relay certificate could not be verified; the Broker keeps trying, and peers-broker status shows the outcome.")
	if env.stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", env.stderr.String())
	}
	if env.sleeps != 0 {
		t.Errorf("sleeps = %d, want the wait to end at the first sight", env.sleeps)
	}
}

// TestConfigRelayRegistrationOffEndsEarly checks that a registration-off entry
// whose next attempt is beyond the bound ends at once with the pending line and
// no standard error line.
func TestConfigRelayRegistrationOffEndsEarly(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = relayStatusFromFile(t, env.path, "user", func(int) []termcmd.RelayEntryStatus {
		return []termcmd.RelayEntryStatus{{
			Name:         "office",
			Address:      "office.example.net:17447",
			State:        "registration off",
			WaitingUntil: relayCmdStart.Add(10 * time.Minute),
		}}
	})
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-", "--register=false"); code != exitFailure {
		t.Fatalf("add returned %d, want %d", code, exitFailure)
	}
	requireRelayCmdLine(t, env.stdout.String(), "relay office has not yet confirmed its key; the Broker keeps trying, and peers-broker status shows the outcome")
	if env.stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", env.stderr.String())
	}
	if env.sleeps != 0 {
		t.Errorf("sleeps = %d, want the wait to end at the first sight", env.sleeps)
	}
}

// TestConfigRelayOutcomeWaitsThroughAPastAttempt checks that a next attempt in
// the past means an attempt runs and the wait continues to the registration.
func TestConfigRelayOutcomeWaitsThroughAPastAttempt(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = relayStatusFromFile(t, env.path, "user", func(call int) []termcmd.RelayEntryStatus {
		if call >= 4 {
			return []termcmd.RelayEntryStatus{{Name: "office", Address: "office.example.net:17447", State: "registered"}}
		}
		return []termcmd.RelayEntryStatus{{
			Name:         "office",
			Address:      "office.example.net:17447",
			State:        "registering",
			WaitingUntil: relayCmdStart.Add(-time.Minute),
		}}
	})
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitOK {
		t.Fatalf("add returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	requireRelayCmdLine(t, env.stdout.String(), "The Broker adopted it; relay office is registered.")
	if env.stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", env.stderr.String())
	}
	if env.sleeps == 0 {
		t.Error("the wait did not keep polling past a next attempt in the past")
	}
}

// TestConfigRelayOutcomeEndsAtTheDeadline checks that a next attempt exactly at
// the bound ends the wait at the first sight.
func TestConfigRelayOutcomeEndsAtTheDeadline(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = relayStatusFromFile(t, env.path, "user", func(int) []termcmd.RelayEntryStatus {
		return []termcmd.RelayEntryStatus{{
			Name:         "office",
			Address:      "office.example.net:17447",
			State:        "registering",
			Detail:       "relay unreachable",
			WaitingUntil: relayCmdStart.Add(relayOutcomeBound),
		}}
	})
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitFailure {
		t.Fatalf("add returned %d, want %d", code, exitFailure)
	}
	requireRelayCmdLine(t, env.stdout.String(), "The Broker adopted it; relay office is registering: relay unreachable; the Broker keeps trying, and peers-broker status shows the outcome.")
	if env.stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", env.stderr.String())
	}
	if env.sleeps != 0 {
		t.Errorf("sleeps = %d, want the wait to end at the first sight", env.sleeps)
	}
}

// TestConfigRelayRegistrationOffWaitingThenUser checks that an entry with
// registration off reports the next attempt once on standard error and then the
// accepted line when the relay user appears.
func TestConfigRelayRegistrationOffWaitingThenUser(t *testing.T) {
	next := time.Date(2026, 12, 6, 12, 0, 5, 0, time.UTC)
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = relayStatusFromFile(t, env.path, "user", func(call int) []termcmd.RelayEntryStatus {
		entry := termcmd.RelayEntryStatus{Name: "office", Address: "office.example.net:17447", State: "registration off", WaitingUntil: next}
		if call >= 4 {
			entry.User = "alice"
		}
		return []termcmd.RelayEntryStatus{entry}
	})
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-", "--register=false"); code != exitOK {
		t.Fatalf("add returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	requireRelayCmdLine(t, env.stdout.String(), "The Broker adopted it; relay office is registration off and the relay accepted its key.")
	lines := relayCmdStderrLines(env.stderr.String())
	if len(lines) != 1 {
		t.Fatalf("stderr = %q, want exactly one line", env.stderr.String())
	}
	want := "An attempt to confirm the key at relay office failed; waiting for the next attempt at 2026-12-06T12:00:05Z."
	if lines[0] != want {
		t.Errorf("stderr line = %q, want %q", lines[0], want)
	}
}

// TestConfigRelayRegistrationOffDialFailureThenUser checks that a dial-failure
// detail no longer ends the wait and the accepted line follows the relay user.
func TestConfigRelayRegistrationOffDialFailureThenUser(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = relayStatusFromFile(t, env.path, "user", func(call int) []termcmd.RelayEntryStatus {
		entry := termcmd.RelayEntryStatus{Name: "office", Address: "office.example.net:17447", State: "registration off", Detail: "dialing through this relay failed: relay unreachable"}
		if call >= 4 {
			entry.User = "alice"
			entry.Detail = ""
		}
		return []termcmd.RelayEntryStatus{entry}
	})
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-", "--register=false"); code != exitOK {
		t.Fatalf("add returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	requireRelayCmdLine(t, env.stdout.String(), "The Broker adopted it; relay office is registration off and the relay accepted its key.")
	if env.stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty without a next attempt time", env.stderr.String())
	}
}

// TestConfigRelayInterruptedWhileWaiting checks the interruption line of the
// outcome wait of add and of the adoption wait of remove, and that the change
// stays in the file.
func TestConfigRelayInterruptedWhileWaiting(t *testing.T) {
	t.Run("outcome", func(t *testing.T) {
		env := newRelayCmdEnv(t, relayCmdHome, nil)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		env.status = relayStatusFromFile(t, env.path, "user", func(int) []termcmd.RelayEntryStatus {
			cancel()
			return []termcmd.RelayEntryStatus{{Name: "office", Address: "office.example.net:17447", State: "registering"}}
		})
		env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

		if code := env.app.runClient(ctx, []string{"relay", "add", "office", "--address", "office.example.net:17447", "--key-file", "-"}); code != exitFailure {
			t.Fatalf("add returned %d, want %d", code, exitFailure)
		}
		want := "peers relay add: interrupted while waiting for the Broker; the change stays in the file, and peers-broker status shows the outcome\n"
		if env.stderr.String() != want {
			t.Errorf("stderr = %q, want %q", env.stderr.String(), want)
		}
		if !strings.Contains(readRelayCmdFile(t, env.path), "office.example.net:17447") {
			t.Error("the change left the file")
		}
	})

	t.Run("remove adoption", func(t *testing.T) {
		env := newRelayCmdEnv(t, relayCmdBody, nil)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		env.status = func(int) (termcmd.RelayStatus, error) {
			return termcmd.RelayStatus{Level: "user", RelaysDigest: "sha256:unmatched"}, nil
		}

		if code := env.app.runClient(ctx, []string{"relay", "remove", "home"}); code != exitFailure {
			t.Fatalf("remove returned %d, want %d", code, exitFailure)
		}
		want := "peers relay remove: interrupted while waiting for the Broker; the change stays in the file, and peers-broker status shows the outcome\n"
		if env.stderr.String() != want {
			t.Errorf("stderr = %q, want %q", env.stderr.String(), want)
		}
		if strings.Contains(readRelayCmdFile(t, env.path), "home:") {
			t.Error("the removal left the file")
		}
	})
}

// TestConfigRelayChangeRegistrationOff checks that change with registration off
// reads Status until the relay user appears and prints the accepted line.
func TestConfigRelayChangeRegistrationOff(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = relayRegistrationOffStatus(t, env.path, "home", "relay.example.net:17444", 4, "alice", "")

	if code := env.run("change", "home", "--register=false"); code != exitOK {
		t.Fatalf("change returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	requireRelayCmdLine(t, env.stdout.String(), "The Broker adopted it; relay home is registration off and the relay accepted its key.")
	if env.statusCalls < 4 {
		t.Errorf("status calls = %d, want the wait to read Status until the user appears", env.statusCalls)
	}
}

// TestConfigRelayChangeRegistrationOffDetail checks that change with registration
// off reads Status until a detail appears, prints it and exits 1.
func TestConfigRelayChangeRegistrationOffDetail(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = relayRegistrationOffStatus(t, env.path, "home", "relay.example.net:17444", 4, "", "the relay rejected the key")

	if code := env.run("change", "home", "--register=false"); code != exitFailure {
		t.Fatalf("change returned %d, want %d", code, exitFailure)
	}
	requireRelayCmdLine(t, env.stdout.String(), "The Broker adopted it; relay home is registration off: the relay rejected the key.")
	if env.stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", env.stderr.String())
	}
	if env.statusCalls < 4 {
		t.Errorf("status calls = %d, want the wait to read Status until the detail appears", env.statusCalls)
	}
}

// TestConfigRelayAddFailureDetail checks the failure outcome line and exit 1,
// written on standard output only.
func TestConfigRelayAddFailureDetail(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = relayStatusFromFile(t, env.path, "user", func(int) []termcmd.RelayEntryStatus {
		return []termcmd.RelayEntryStatus{{Name: "office", Address: "office.example.net:17447", State: "registration failed", Detail: "the relay rejected the key"}}
	})
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitFailure {
		t.Fatalf("add returned %d, want %d", code, exitFailure)
	}
	requireRelayCmdLine(t, env.stdout.String(), "The Broker adopted it; relay office is registration failed: the relay rejected the key.")
	if env.stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", env.stderr.String())
	}
}

// TestConfigRelayAddNotAdopted checks the ten-second adoption failure.
func TestConfigRelayAddNotAdopted(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	before := relayCmdDigest([]byte(relayCmdHome))
	env.status = func(int) (termcmd.RelayStatus, error) {
		return termcmd.RelayStatus{Level: "user", RelaysDigest: before}, nil
	}
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitFailure {
		t.Fatalf("add returned %d, want %d", code, exitFailure)
	}
	requireRelayCmdLine(t, env.stdout.String(), "the running Broker has not adopted the change within 10 seconds; its run log gives the reason")
	if env.stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", env.stderr.String())
	}
	if got := env.now.Sub(time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)); got < 10*time.Second {
		t.Errorf("the wait advanced %v, want at least 10s", got)
	}
}

// TestConfigRelayAddStillRegistering checks the sixty-second pending failure when
// the Broker gives no detail.
func TestConfigRelayAddStillRegistering(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = relayStatusFromFile(t, env.path, "user", func(int) []termcmd.RelayEntryStatus {
		return []termcmd.RelayEntryStatus{{Name: "office", Address: "office.example.net:17447", State: "registering"}}
	})
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitFailure {
		t.Fatalf("add returned %d, want %d", code, exitFailure)
	}
	requireRelayCmdLine(t, env.stdout.String(), "relay office is still registering; the Broker keeps trying, and peers-broker status shows the outcome")
	if env.stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", env.stderr.String())
	}
	if got := env.now.Sub(relayCmdStart); got < 60*time.Second || got > 61*time.Second {
		t.Errorf("the wait advanced %v, want between 60s and 61s", got)
	}
	if env.statusCalls < 60 {
		t.Errorf("status calls = %d, want the wait to keep reading Status", env.statusCalls)
	}
}

// TestConfigRelayAddEarlierRelease checks that a Broker reporting no level is
// refused before writing.
func TestConfigRelayAddEarlierRelease(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	before := readRelayCmdFile(t, env.path)
	env.status = func(int) (termcmd.RelayStatus, error) {
		return termcmd.RelayStatus{Level: "", ConfigDigest: relayCmdDigest([]byte(before))}, nil
	}
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitFailure {
		t.Fatalf("add returned %d, want %d", code, exitFailure)
	}
	want := "peers relay add: the running Broker is of an earlier release and cannot report whether it adopted the change; update it with peers update and run the command again\n"
	if env.stderr.String() != want {
		t.Errorf("stderr = %q, want %q", env.stderr.String(), want)
	}
	if got := readRelayCmdFile(t, env.path); got != before {
		t.Error("the file changed")
	}
}

// TestConfigRelayAddEarlierReleaseDigest checks that a running Broker of an
// earlier release, which reports a configuration digest but no relays digest,
// cannot adopt the change: the command writes, prints the earlier-release text
// and exits 1.
func TestConfigRelayAddEarlierReleaseDigest(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = func(int) (termcmd.RelayStatus, error) {
		return termcmd.RelayStatus{Level: "user", ConfigDigest: relayCmdDigest([]byte(relayCmdHome))}, nil
	}
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitFailure {
		t.Fatalf("add returned %d, want %d", code, exitFailure)
	}
	requireRelayCmdLine(t, env.stdout.String(), earlierReleaseRelayText)
	if !strings.Contains(readRelayCmdFile(t, env.path), "office.example.net:17447") {
		t.Error("the change did not reach the file")
	}
}

// TestConfigRelayIgnoresConfigSection checks that the relay entry commands read
// and write only relays.yaml: the configuration file's relays section is
// neither listed nor changed, and the configuration file keeps its bytes.
func TestConfigRelayIgnoresConfigSection(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	configBody := "broker:\n  alias: box\nrelays:\n  legacy:\n    address: legacy.example.net:17444\n    api_key: " + relayCmdSecret + "\n"
	if err := os.WriteFile(env.configPath, []byte(configBody), 0o600); err != nil {
		t.Fatalf("write configuration file: %v", err)
	}
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("list"); code != exitOK {
		t.Fatalf("list returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	if strings.Contains(env.stdout.String(), "legacy") {
		t.Errorf("list shows the configuration file's section entry:\n%s", env.stdout.String())
	}
	if !strings.Contains(env.stdout.String(), "home") {
		t.Errorf("list does not show the relays file's entry:\n%s", env.stdout.String())
	}

	if code := env.run("change", "legacy", "--register=false"); code != exitFailure {
		t.Fatalf("change legacy returned %d, want %d", code, exitFailure)
	}
	if !strings.Contains(env.stderr.String(), "does not exist") {
		t.Errorf("stderr = %q, want the unknown-entry text", env.stderr.String())
	}
	if got := readRelayCmdFile(t, env.configPath); got != configBody {
		t.Errorf("the configuration file changed:\n%s", got)
	}
}

// TestConfigRelayAddPermissionDenied checks that a permission error is returned
// as it is and nothing is written.
func TestConfigRelayAddPermissionDenied(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	before := readRelayCmdFile(t, env.path)
	env.status = relayStatusError(&localclient.NoPermissionError{Path: "/run/peers/broker.sock", Kind: localclient.KindSystem})
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitFailure {
		t.Fatalf("add returned %d, want %d", code, exitFailure)
	}
	if !strings.Contains(env.stderr.String(), "permission denied") {
		t.Errorf("stderr = %q, want the permission error", env.stderr.String())
	}
	if got := readRelayCmdFile(t, env.path); got != before {
		t.Error("the file changed")
	}
}

// TestConfigRelayKeyFileRefusals checks each key-source refusal and that nothing
// is written.
func TestConfigRelayKeyFileRefusals(t *testing.T) {
	dir := t.TempDir()
	readable := filepath.Join(dir, "key-0644")
	if err := os.WriteFile(readable, []byte(relayCmdSecret+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(readable, 0o644); err != nil {
		t.Fatal(err)
	}
	badKey := filepath.Join(dir, "bad-key")
	if err := os.WriteFile(badKey, []byte("not-a-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	tooLong := filepath.Join(dir, "long-key")
	if err := os.WriteFile(tooLong, []byte(strings.Repeat("a", 1025)), 0o600); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		arg  string
		want string
	}{
		{"other accounts can read it", readable, readable + " can be read or written by other accounts; restrict it with chmod 600 " + readable + " and run the command again"},
		{"directory", dir, dir + " is not a regular file"},
		{"not a key", badKey, badKey + " does not hold a relay API key: a relay API key starts with prk_ and has 56 characters"},
		{"larger than 1 KiB", tooLong, tooLong + " does not hold a relay API key: a relay API key starts with prk_ and has 56 characters"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newRelayCmdEnv(t, relayCmdHome, nil)
			before := readRelayCmdFile(t, env.path)
			if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", tc.arg); code != exitFailure {
				t.Fatalf("add returned %d, want %d", code, exitFailure)
			}
			if !strings.Contains(env.stderr.String(), tc.want) {
				t.Errorf("stderr = %q, want it to contain %q", env.stderr.String(), tc.want)
			}
			if got := readRelayCmdFile(t, env.path); got != before {
				t.Error("the file changed")
			}
		})
	}
}

// TestConfigRelayKeyFromStdinFileRefused checks the permission rule on a regular
// file given as standard input.
func TestConfigRelayKeyFromStdinFileRefused(t *testing.T) {
	dir := t.TempDir()
	f, err := os.CreateTemp(dir, "stdin-*")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(relayCmdSecret + "\n"); err != nil {
		t.Fatal(err)
	}
	if err := f.Chmod(0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })

	env := newRelayCmdEnv(t, relayCmdHome, nil)
	before := readRelayCmdFile(t, env.path)
	env.setStdin(f)

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitFailure {
		t.Fatalf("add returned %d, want %d", code, exitFailure)
	}
	want := "standard input can be read or written by other accounts; restrict the file it reads with chmod 600 and run the command again"
	if !strings.Contains(env.stderr.String(), want) {
		t.Errorf("stderr = %q, want it to contain %q", env.stderr.String(), want)
	}
	if got := readRelayCmdFile(t, env.path); got != before {
		t.Error("the file changed")
	}
}

// TestConfigRelayKeyFromFile checks that a mode-0600 key file is read.
func TestConfigRelayKeyFromFile(t *testing.T) {
	dir := t.TempDir()
	keyFile := filepath.Join(dir, "key")
	if err := os.WriteFile(keyFile, []byte("  "+relayCmdSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	env := newRelayCmdEnv(t, relayCmdHome, nil)

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", keyFile); code != exitOK {
		t.Fatalf("add returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	if data := readRelayCmdFile(t, env.path); !strings.Contains(data, "api_key: "+relayCmdSecret) {
		t.Errorf("the file does not carry the key:\n%s", data)
	}
}

// TestConfigRelayAddPromptNoEcho checks that a terminal keys the prompt on
// standard error and echoes nothing.
func TestConfigRelayAddPromptNoEcho(t *testing.T) {
	master, slave, err := ptytest.Open()
	if err != nil {
		t.Skipf("pseudo-terminals are unavailable: %v", err)
	}
	t.Cleanup(func() { _ = master.Close(); _ = slave.Close() })

	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.terminal = true
	env.setStdin(slave)

	go func() {
		time.Sleep(50 * time.Millisecond)
		_, _ = master.WriteString(relayCmdSecret + "\n")
	}()

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitOK {
		t.Fatalf("add returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	if !strings.Contains(env.stderr.String(), "Relay API key: ") {
		t.Errorf("stderr = %q, want the prompt", env.stderr.String())
	}
	if !strings.Contains(readRelayCmdFile(t, env.path), "api_key: "+relayCmdSecret) {
		t.Error("the key was not read from the terminal")
	}

	echoed := make(chan string, 1)
	go func() {
		buf := make([]byte, 256)
		n, _ := master.Read(buf)
		echoed <- string(buf[:n])
	}()
	select {
	case got := <-echoed:
		if strings.Contains(got, relayCmdSecret) {
			t.Errorf("the terminal echoed the key: %q", got)
		}
	case <-time.After(200 * time.Millisecond):
	}
}

// TestConfigRelayAdoptionRetriedAfterStatusError checks that a status call that
// fails while the adoption is awaited is retried and does not fail the command.
func TestConfigRelayAdoptionRetriedAfterStatusError(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdBody, nil)
	env.status = func(call int) (termcmd.RelayStatus, error) {
		if call == 1 {
			return termcmd.RelayStatus{Level: "user", RelaysDigest: relayCmdDigest([]byte(relayCmdBody))}, nil
		}
		if call == 2 {
			return termcmd.RelayStatus{}, errors.New("status is temporarily unavailable")
		}
		data, err := os.ReadFile(env.path)
		if err != nil {
			return termcmd.RelayStatus{}, err
		}
		return termcmd.RelayStatus{Level: "user", RelaysDigest: relayCmdDigest(data)}, nil
	}

	if code := env.run("remove", "home"); code != exitOK {
		t.Fatalf("remove returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	requireRelayCmdLine(t, env.stdout.String(), "The Broker adopted it.")
	if env.statusCalls < 3 {
		t.Errorf("status calls = %d, want the failed call retried", env.statusCalls)
	}
}

// TestConfigRelayAddNoBrokerAsRoot checks that root with no Broker running
// writes the system-level file.
func TestConfigRelayAddNoBrokerAsRoot(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdBody, nil)
	env.euid = 0
	env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

	if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitOK {
		t.Fatalf("add returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	requireRelayCmdLine(t, env.stdout.String(), fmt.Sprintf("Added relay entry office (office.example.net:17447) to the system-level Broker's relay entries file %s.", env.systemPath))
	if env.mode != config.ModeSystem {
		t.Errorf("mode = %v, want system", env.mode)
	}
	if len(env.installCalls) != 0 {
		t.Errorf("service checks = %v, want none for root", env.installCalls)
	}
}

// TestRelayEntryLevelWithoutBroker checks the file each relay entry command
// acts on when no Broker runs: the user file with a user-level Broker service
// or with none, and the system file as root or with only a system-level one.
func TestRelayEntryLevelWithoutBroker(t *testing.T) {
	const userBody = "relays:\n  fromuser:\n    address: user.example.net:17444\n    api_key: " + relayCmdSecret + "\n"
	const systemBody = "relays:\n  fromsystem:\n    address: system.example.net:17444\n    api_key: " + relayCmdSecret + "\n"
	writeBoth := func(t *testing.T, env *relayCmdEnv) {
		t.Helper()
		if err := os.WriteFile(env.path, []byte(userBody), 0o600); err != nil {
			t.Fatalf("write the user relays file: %v", err)
		}
		if err := os.WriteFile(env.systemPath, []byte(systemBody), 0o600); err != nil {
			t.Fatalf("write the system relays file: %v", err)
		}
	}
	requireEntry := func(t *testing.T, env *relayCmdEnv, name, absent string) {
		t.Helper()
		if code := env.run("list"); code != exitOK {
			t.Fatalf("list returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
		}
		out := env.stdout.String()
		if !strings.Contains(out, name) {
			t.Errorf("the list does not read the %s entry:\n%s", name, out)
		}
		if strings.Contains(out, absent) {
			t.Errorf("the list reads the entry %q of the other file:\n%s", absent, out)
		}
		requireRelayCmdLine(t, out, "No Broker is running; the relay entries are shown with no state.")
	}

	t.Run("a user installation uses the user file", func(t *testing.T) {
		env := newRelayCmdEnv(t, "", nil)
		writeBoth(t, env)
		env.installed[service.LevelUser] = true
		env.installed[service.LevelSystem] = true
		requireEntry(t, env, "fromuser", "fromsystem")
		if env.mode != config.ModeUser {
			t.Errorf("mode = %v, want user", env.mode)
		}
		if want := []service.Level{service.LevelUser}; !reflect.DeepEqual(env.installCalls, want) {
			t.Errorf("service checks = %v, want %v", env.installCalls, want)
		}
	})

	t.Run("a system installation without a user one uses the system file", func(t *testing.T) {
		env := newRelayCmdEnv(t, "", nil)
		writeBoth(t, env)
		env.installed[service.LevelSystem] = true
		requireEntry(t, env, "fromsystem", "fromuser")
		if env.mode != config.ModeSystem {
			t.Errorf("mode = %v, want system", env.mode)
		}
		if want := []service.Level{service.LevelUser, service.LevelSystem}; !reflect.DeepEqual(env.installCalls, want) {
			t.Errorf("service checks = %v, want %v", env.installCalls, want)
		}
	})

	t.Run("nothing installed uses the user file", func(t *testing.T) {
		env := newRelayCmdEnv(t, "", nil)
		writeBoth(t, env)
		requireEntry(t, env, "fromuser", "fromsystem")
		if env.mode != config.ModeUser {
			t.Errorf("mode = %v, want user", env.mode)
		}
		if want := []service.Level{service.LevelUser, service.LevelSystem}; !reflect.DeepEqual(env.installCalls, want) {
			t.Errorf("service checks = %v, want %v", env.installCalls, want)
		}
	})

	t.Run("root uses the system file", func(t *testing.T) {
		env := newRelayCmdEnv(t, "", nil)
		writeBoth(t, env)
		env.euid = 0
		requireEntry(t, env, "fromsystem", "fromuser")
		if env.mode != config.ModeSystem {
			t.Errorf("mode = %v, want system", env.mode)
		}
		if len(env.installCalls) != 0 {
			t.Errorf("service checks = %v, want none for root", env.installCalls)
		}
	})

	t.Run("an unreadable system file fails with the no-Broker error", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("a permission denial is only observable from an unprivileged account")
		}
		env := newRelayCmdEnv(t, "", nil)
		writeBoth(t, env)
		env.installed[service.LevelSystem] = true
		if err := os.Chmod(env.systemPath, 0o000); err != nil {
			t.Fatalf("remove read permission from the system relays file: %v", err)
		}
		if code := env.run("list"); code != exitFailure {
			t.Fatalf("list returned %d, want %d (stderr %q)", code, exitFailure, env.stderr.String())
		}
		if env.stdout.Len() != 0 {
			t.Errorf("stdout = %q, want empty", env.stdout.String())
		}
		if !strings.Contains(env.stderr.String(), "no Broker is available for this account") {
			t.Errorf("stderr = %q, want the no-Broker text", env.stderr.String())
		}
	})

	t.Run("add writes the system file", func(t *testing.T) {
		env := newRelayCmdEnv(t, "", nil)
		writeBoth(t, env)
		env.installed[service.LevelSystem] = true
		env.setStdin(strings.NewReader(relayCmdSecret + "\n"))
		if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitOK {
			t.Fatalf("add returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
		}
		requireRelayCmdLine(t, env.stdout.String(), fmt.Sprintf("Added relay entry office (office.example.net:17447) to the system-level Broker's relay entries file %s.", env.systemPath))
		if !strings.Contains(readRelayCmdFile(t, env.systemPath), "office:") {
			t.Errorf("the system file does not hold the entry:\n%s", readRelayCmdFile(t, env.systemPath))
		}
		if strings.Contains(readRelayCmdFile(t, env.path), "office:") {
			t.Errorf("the user file holds the entry:\n%s", readRelayCmdFile(t, env.path))
		}
	})

	t.Run("add is refused when the system file cannot be written", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("a permission denial is only observable from an unprivileged account")
		}
		env := newRelayCmdEnv(t, "", nil)
		writeBoth(t, env)
		env.installed[service.LevelSystem] = true
		before := readRelayCmdFile(t, env.systemPath)
		if err := os.Chmod(env.systemPath, 0o400); err != nil {
			t.Fatalf("remove write permission from the system relays file: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(env.systemPath, 0o600) })
		env.setStdin(strings.NewReader(relayCmdSecret + "\n"))
		if code := env.run("add", "office", "--address", "office.example.net:17447", "--key-file", "-"); code != exitFailure {
			t.Fatalf("add returned %d, want %d (stderr %q)", code, exitFailure, env.stderr.String())
		}
		if env.mode != config.ModeSystem {
			t.Errorf("mode = %v, want system", env.mode)
		}
		if !strings.Contains(env.stderr.String(), env.systemPath) {
			t.Errorf("stderr = %q, want it to name %s", env.stderr.String(), env.systemPath)
		}
		if got := readRelayCmdFile(t, env.systemPath); got != before {
			t.Error("the system file changed")
		}
		if strings.Contains(readRelayCmdFile(t, env.path), "office:") {
			t.Errorf("the user file holds the entry:\n%s", readRelayCmdFile(t, env.path))
		}
	})

	t.Run("a failed service check stops before reading the file", func(t *testing.T) {
		env := newRelayCmdEnv(t, "", nil)
		writeBoth(t, env)
		env.installErr = errors.New("cannot read the service definitions")
		env.app.deps.relayRead = func(config.RelayFiles) (*config.RelayEntries, error) {
			t.Error("the command read the relays file despite the failed service check")
			return nil, errors.New("unexpected read")
		}
		if code := env.run("list"); code != exitFailure {
			t.Fatalf("list returned %d, want %d (stderr %q)", code, exitFailure, env.stderr.String())
		}
		if env.stdout.Len() != 0 {
			t.Errorf("stdout = %q, want empty", env.stdout.String())
		}
		if !strings.Contains(env.stderr.String(), "cannot read the service definitions") {
			t.Errorf("stderr = %q, want the service check error", env.stderr.String())
		}
	})
}

// TestConfigRelayKeepOwnerErrorText checks the terminal text of a file the
// command cannot keep the owner of.
func TestConfigRelayKeepOwnerErrorText(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdBody, nil)
	env.app.deps.relayEdit = func(config.RelayFiles, func(*config.RelayEntries) error) (string, error) {
		return "", &config.KeepOwnerError{Path: env.path, Owner: "alice", Group: "staff", Mode: 0o640}
	}

	if code := env.run("change", "home", "--register=false"); code != exitFailure {
		t.Fatalf("change returned %d, want %d", code, exitFailure)
	}
	want := fmt.Sprintf("peers relay change: %s is owned by alice:staff with mode 0640, which peers relay change cannot keep when it replaces the file; run the command as alice or as root\n", env.path)
	if env.stderr.String() != want {
		t.Errorf("stderr = %q, want %q", env.stderr.String(), want)
	}
}

// TestConfigRelayWaitStopsOnCancelledContext checks that a canceled context ends
// each wait at once with the interruption error, without a status call or a
// sleep.
func TestConfigRelayWaitStopsOnCancelledContext(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdBody, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	waits := []struct {
		name string
		wait func() error
	}{
		{"adoption", func() error { return env.app.waitRelayAdoption(ctx, "sha256:unmatched") }},
		{"outcome", func() error { return env.app.waitRelayOutcome(ctx, "home", "relay.example.net:17444") }},
		{"registration off", func() error { return env.app.waitRelayRegistrationOff(ctx, "home", "relay.example.net:17444") }},
	}
	for _, tc := range waits {
		t.Run(tc.name, func(t *testing.T) {
			env.statusCalls, env.sleeps = 0, 0
			if err := tc.wait(); !errors.Is(err, errRelayWaitInterrupted) {
				t.Fatalf("%s wait error = %v, want the interruption error", tc.name, err)
			}
			if env.statusCalls != 0 {
				t.Errorf("status calls = %d, want 0", env.statusCalls)
			}
			if env.sleeps != 0 {
				t.Errorf("sleeps = %d, want 0", env.sleeps)
			}
		})
	}
}

// TestConfigRelayFirstLineBeforeWriteError checks that a failure after the edit
// is written still prints the first line, built from the edit's own entries.
func TestConfigRelayFirstLineBeforeWriteError(t *testing.T) {
	failingEdit := func(files config.RelayFiles, edit func(*config.RelayEntries) error) (string, error) {
		entries, err := config.ReadRelayEntries(files)
		if err != nil {
			return "", err
		}
		if err := edit(entries); err != nil {
			return "", err
		}
		return "sha256:written", errors.New("syncing the directory failed")
	}

	t.Run("add", func(t *testing.T) {
		env := newRelayCmdEnv(t, relayCmdHome, nil)
		env.app.deps.relayEdit = failingEdit
		env.setStdin(strings.NewReader(relayCmdSecret + "\n"))

		if code := env.run("add", "office", "--address", "other.example.net:17447", "--key-file", "-"); code != exitFailure {
			t.Fatalf("add returned %d, want %d", code, exitFailure)
		}
		requireRelayCmdLine(t, env.stdout.String(), fmt.Sprintf("Added relay entry office (other.example.net:17447) to the user-level Broker's relay entries file %s.", env.path))
	})

	t.Run("change", func(t *testing.T) {
		env := newRelayCmdEnv(t, relayCmdHome, nil)
		env.app.deps.relayEdit = failingEdit

		if code := env.run("change", "home", "--address", "other.example.net:17445", "--register=false"); code != exitFailure {
			t.Fatalf("change returned %d, want %d", code, exitFailure)
		}
		requireRelayCmdLine(t, env.stdout.String(), fmt.Sprintf("Changed relay entry home (other.example.net:17445) in the user-level Broker's relay entries file %s.", env.path))
		if !strings.Contains(env.stderr.String(), "syncing the directory failed") {
			t.Errorf("stderr = %q, want the write error", env.stderr.String())
		}
	})

	t.Run("remove", func(t *testing.T) {
		env := newRelayCmdEnv(t, relayCmdBody, nil)
		env.app.deps.relayEdit = failingEdit

		if code := env.run("remove", "home"); code != exitFailure {
			t.Fatalf("remove returned %d, want %d", code, exitFailure)
		}
		requireRelayCmdLine(t, env.stdout.String(), fmt.Sprintf("Removed relay entry home (relay.example.net:17444) from the user-level Broker's relay entries file %s.", env.path))
	})
}

// TestConfigRelayPromptSIGINTRestoresEcho runs the command on a pseudo-terminal
// as its controlling terminal and sends Ctrl-C at the prompt; the process exits
// nonzero, and the terminal's saved state, echo included, is restored.
func TestConfigRelayPromptSIGINTRestoresEcho(t *testing.T) {
	master, slave, err := ptytest.Open()
	if err != nil {
		t.Skipf("pseudo-terminals are unavailable: %v", err)
	}
	t.Cleanup(func() { _ = master.Close(); _ = slave.Close() })

	before, err := term.GetState(int(slave.Fd()))
	if err != nil {
		t.Fatalf("read the terminal state: %v", err)
	}

	sb := newSandbox(t)
	cmd := exec.Command(testBinary, "relay", "add", "office", "--address", "office.example.net:17447", "--key-file", "-")
	cmd.Env = sb.env()
	cmd.Stdin, cmd.Stdout, cmd.Stderr = slave, slave, slave
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: true, Ctty: 0}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start the command: %v", err)
	}

	// Wait until the prompt has turned echo off; the command installs its signal
	// handler before it starts that read.
	deadline := time.Now().Add(10 * time.Second)
	for {
		current, err := term.GetState(int(slave.Fd()))
		if err != nil {
			t.Fatalf("read the terminal state: %v", err)
		}
		if !reflect.DeepEqual(before, current) {
			break
		}
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			t.Fatal("the command did not turn echo off at the prompt")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if _, err := master.Write([]byte{0x03}); err != nil {
		t.Fatalf("send Ctrl-C: %v", err)
	}
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()
	select {
	case err := <-waited:
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != exitFailure {
			t.Fatalf("the command returned %v, want exit %d", err, exitFailure)
		}
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("the command did not exit after Ctrl-C")
	}

	after, err := term.GetState(int(slave.Fd()))
	if err != nil {
		t.Fatalf("read the terminal state: %v", err)
	}
	if !reflect.DeepEqual(before, after) {
		t.Error("the terminal state, echo included, was not restored after Ctrl-C")
	}
}

// TestConfigRelayChangeNeedsAnOption checks the usage error when no field is
// named and the entry carries no obsolete field.
func TestConfigRelayChangeNeedsAnOption(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	before := readRelayCmdFile(t, env.path)

	if code := env.run("change", "home"); code != exitUsage {
		t.Fatalf("change returned %d, want %d", code, exitUsage)
	}
	want := "peers relay change: peers relay change needs at least one of --address, --key-file, --key-env, --register and --trust-self-signed\n"
	if !strings.HasPrefix(env.stderr.String(), want) {
		t.Errorf("stderr = %q, want it to start with %q", env.stderr.String(), want)
	}
	if got := readRelayCmdFile(t, env.path); got != before {
		t.Error("the file changed")
	}
}

// TestConfigRelayChangeRemovesObsolete checks that change with no option removes
// an obsolete field and succeeds.
func TestConfigRelayChangeRemovesObsolete(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdBody, nil)

	if code := env.run("change", "home"); code != exitOK {
		t.Fatalf("change returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	data := readRelayCmdFile(t, env.path)
	if strings.Contains(data, "fingerprint") {
		t.Errorf("the fingerprint field is still present:\n%s", data)
	}
	requireRelayCmdLine(t, env.stdout.String(), fmt.Sprintf("Changed relay entry home (relay.example.net:17444) in the user-level Broker's relay entries file %s.", env.path))
}

// TestConfigRelayChangeOptions checks that change applies the named fields.
func TestConfigRelayChangeOptions(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)

	if code := env.run("change", "home", "--address", "Other.Example.NET.:17445", "--register=false", "--trust-self-signed=true"); code != exitOK {
		t.Fatalf("change returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	data := readRelayCmdFile(t, env.path)
	for _, want := range []string{"address: other.example.net:17445", "register: false", "trust_self_signed: true"} {
		if !strings.Contains(data, want) {
			t.Errorf("the file does not hold %q:\n%s", want, data)
		}
	}
	requireRelayCmdLine(t, env.stdout.String(), fmt.Sprintf("Changed relay entry home (other.example.net:17445) in the user-level Broker's relay entries file %s.", env.path))
}

// TestConfigRelayRemove checks the remove line, the no-Broker line and the file.
func TestConfigRelayRemove(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdBody, nil)

	if code := env.run("remove", "home"); code != exitOK {
		t.Fatalf("remove returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	requireRelayCmdLine(t, env.stdout.String(), fmt.Sprintf("Removed relay entry home (relay.example.net:17444) from the user-level Broker's relay entries file %s.", env.path))
	requireRelayCmdLine(t, env.stdout.String(), "No Broker is running; the change applies when the Broker starts.")
	if strings.Contains(readRelayCmdFile(t, env.path), "home:") {
		t.Errorf("the entry was not removed:\n%s", readRelayCmdFile(t, env.path))
	}
}

// TestConfigRelayRemoveAdopted checks that remove waits for adoption and prints
// the adopted line.
func TestConfigRelayRemoveAdopted(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdBody, nil)
	env.status = relayStatusFromFile(t, env.path, "user", func(int) []termcmd.RelayEntryStatus { return nil })

	if code := env.run("remove", "home"); code != exitOK {
		t.Fatalf("remove returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	requireRelayCmdLine(t, env.stdout.String(), "The Broker adopted it.")
}

// TestConfigRelayListNoBroker checks the table columns, the file order and the
// obsolete-field line without a Broker.
func TestConfigRelayListNoBroker(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdBody, nil)

	if code := env.run("list"); code != exitOK {
		t.Fatalf("list returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	out := env.stdout.String()
	for _, want := range []string{"NAME", "ADDRESS", "REGISTER", "TRUST-SELF-SIGNED", "API-KEY", "STATE", "USER", "CONNECTIONS", "DETAIL", "home", "relay.example.net:17444", "backup", "backup.example.net:17446", "true", "false", "set"} {
		if !strings.Contains(out, want) {
			t.Errorf("list output does not contain %q:\n%s", want, out)
		}
	}
	// With no Broker running every live column is "-".
	for _, name := range []string{"home", "backup"} {
		row := relayCmdRow(t, out, name)
		if got := row[len(row)-4:]; len(got) != 4 || got[0] != "-" || got[1] != "-" || got[2] != "-" || got[3] != "-" {
			t.Errorf("%s live cells = %v, want four - cells", name, got)
		}
	}
	requireRelayCmdLine(t, out, "ignored: relays.home.fingerprint is no longer used; remove it with peers relay change home")
	requireRelayCmdLine(t, out, "No Broker is running; the relay entries are shown with no state.")
	if strings.Contains(out, relayCmdSecret) {
		t.Error("the list shows the API key")
	}
}

// TestConfigRelayListUnreadableFile checks that an account that may use the
// Broker but may not read relays.yaml still gets each relay's live columns plus
// one line naming the file and the missing permission, exit 0, with the file
// columns and the ignored lines left out.
func TestConfigRelayListUnreadableFile(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("a permission denial is only observable from an unprivileged account")
	}
	env := newRelayCmdEnv(t, relayCmdBody, nil)
	env.status = func(int) (termcmd.RelayStatus, error) {
		return termcmd.RelayStatus{
			Level: "system",
			Relays: []termcmd.RelayEntryStatus{
				{Name: "home", Address: "relay.example.net:17444", State: "registered", Answered: true, User: "alice", Connections: 1, ConnectionLimit: 32},
				{Name: "backup", Address: "backup.example.net:17446", State: "registration off", Detail: "dialing through this relay has stopped: gone"},
			},
		}, nil
	}
	if err := os.Chmod(env.systemPath, 0o000); err != nil {
		t.Fatalf("remove read permission from the relays file: %v", err)
	}

	if code := env.run("list"); code != exitOK {
		t.Fatalf("list returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	out := env.stdout.String()
	header := strings.Fields(strings.Split(out, "\n")[0])
	if got, want := strings.Join(header, " "), "NAME ADDRESS STATE USER CONNECTIONS DETAIL"; got != want {
		t.Errorf("header = %q, want %q", got, want)
	}
	home := relayCmdRow(t, out, "home")
	if len(home) != 6 || home[2] != "registered" || home[3] != "alice" || home[4] != "1/32" || home[5] != "-" {
		t.Errorf("home row = %v, want the live columns of the matching relay", home)
	}
	for _, want := range []string{"backup", "registration off", "dialing through this relay has stopped: gone"} {
		if !strings.Contains(out, want) {
			t.Errorf("the live table does not carry %q:\n%s", want, out)
		}
	}
	requireRelayCmdLine(t, out, "Cannot read "+env.systemPath+": permission denied; showing the running Broker's relays only.")
	if strings.Contains(out, "ignored:") {
		t.Errorf("the list printed an ignored line without reading the file:\n%s", out)
	}
	if strings.Contains(out, relayCmdSecret) {
		t.Error("the list shows the API key")
	}
}

// TestConfigRelayListUnreadableNoBroker checks that an account without read
// permission on relays.yaml fails as peers broker list does when no Broker
// runs, writing no table and exiting 1.
func TestConfigRelayListUnreadableNoBroker(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("a permission denial is only observable from an unprivileged account")
	}
	env := newRelayCmdEnv(t, relayCmdBody, nil)
	if err := os.Chmod(env.path, 0o000); err != nil {
		t.Fatalf("remove read permission from the relays file: %v", err)
	}

	if code := env.run("list"); code != exitFailure {
		t.Fatalf("list returned %d, want %d (stderr %q)", code, exitFailure, env.stderr.String())
	}
	if env.stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty", env.stdout.String())
	}
	if !strings.Contains(env.stderr.String(), "no Broker is available for this account") {
		t.Errorf("stderr = %q, want the no-Broker text", env.stderr.String())
	}
}

// TestConfigRelayListJSONUnreadableFile checks that the document written
// without read permission on relays.yaml carries the live members only and
// leaves out the file members.
func TestConfigRelayListJSONUnreadableFile(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("a permission denial is only observable from an unprivileged account")
	}
	env := newRelayCmdEnv(t, relayCmdBody, nil)
	env.status = func(int) (termcmd.RelayStatus, error) {
		return termcmd.RelayStatus{
			Level: "system",
			Relays: []termcmd.RelayEntryStatus{
				{Name: "home", Address: "relay.example.net:17444", State: "registered", Answered: true, User: "alice", Connections: 1, ConnectionLimit: 32},
			},
		}, nil
	}
	if err := os.Chmod(env.systemPath, 0o000); err != nil {
		t.Fatalf("remove read permission from the relays file: %v", err)
	}

	if code := env.run("list", "--json"); code != exitOK {
		t.Fatalf("list --json returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	var doc struct {
		Level   string           `json:"level"`
		File    string           `json:"file"`
		Entries []map[string]any `json:"entries"`
	}
	if err := json.Unmarshal(env.stdout.Bytes(), &doc); err != nil {
		t.Fatalf("decode document: %v\n%s", err, env.stdout.String())
	}
	if doc.Level != "system" || doc.File != env.systemPath {
		t.Errorf("document level or file = %q, %q, want system and %q", doc.Level, doc.File, env.systemPath)
	}
	if len(doc.Entries) != 1 {
		t.Fatalf("entries = %+v, want one", doc.Entries)
	}
	entry := doc.Entries[0]
	for _, member := range []string{"register", "trust_self_signed", "api_key_set", "obsolete_fields"} {
		if _, ok := entry[member]; ok {
			t.Errorf("entry carries %q without read permission: %+v", member, entry)
		}
	}
	if entry["name"] != "home" || entry["state"] != "registered" || entry["user"] != "alice" {
		t.Errorf("entry = %+v, want the live members", entry)
	}
	if strings.Contains(env.stdout.String(), relayCmdSecret) {
		t.Error("the document carries the API key")
	}
}

// TestConfigRelayListWithBroker checks that a matching relay supplies STATE,
// USER, CONNECTIONS and DETAIL, that an entry without a matching relay shows
// "-" in all four live columns, and that neither output carries the key.
func TestConfigRelayListWithBroker(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdBody, nil)
	env.status = func(int) (termcmd.RelayStatus, error) {
		return termcmd.RelayStatus{
			Level: "system",
			Relays: []termcmd.RelayEntryStatus{
				{Name: "home", Address: "relay.example.net:17444", State: "registration failed", Detail: "the relay rejected the key", Answered: true, User: "alice", Connections: 1, ConnectionLimit: 32},
				{Name: "other", Address: "other.example.net:17445", State: "registered"},
				{Name: "backup", Address: "backup.example.net:19999", State: "registered"},
			},
		}, nil
	}

	if code := env.run("list"); code != exitOK {
		t.Fatalf("list returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	out := env.stdout.String()
	for _, want := range []string{"registration failed", "alice", "1/32", "the relay rejected the key", "backup.example.net:17446"} {
		if !strings.Contains(out, want) {
			t.Errorf("list output does not contain %q:\n%s", want, out)
		}
	}
	if env.mode != config.ModeSystem {
		t.Errorf("mode = %v, want system", env.mode)
	}
	if len(env.installCalls) != 0 {
		t.Errorf("service checks = %v, want none with a running Broker", env.installCalls)
	}
	// backup has no relay with its name and address; the relay the Broker
	// reports under the same name has another address, so all four live cells
	// stay "-".
	backup := relayCmdRow(t, out, "backup")
	if got := backup[len(backup)-4:]; len(got) != 4 || got[0] != "-" || got[1] != "-" || got[2] != "-" || got[3] != "-" {
		t.Errorf("backup live cells = %v, want four - cells", got)
	}
	if strings.Contains(out, relayCmdSecret) {
		t.Error("the list shows the API key")
	}
	if strings.Contains(out, "No Broker is running") {
		t.Errorf("the list with a running Broker prints the not-running line:\n%s", out)
	}

	env.stdout.Reset()
	if code := env.run("list", "--json"); code != exitOK {
		t.Fatalf("list --json returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	var doc struct {
		Entries []struct {
			Name            string `json:"name"`
			State           string `json:"state"`
			User            string `json:"user"`
			Connections     *int64 `json:"connections"`
			ConnectionLimit *int64 `json:"connection_limit"`
			Detail          string `json:"detail"`
		} `json:"entries"`
	}
	if err := json.Unmarshal(env.stdout.Bytes(), &doc); err != nil {
		t.Fatalf("decode document: %v\n%s", err, env.stdout.String())
	}
	if len(doc.Entries) != 2 {
		t.Fatalf("entries = %+v, want two", doc.Entries)
	}
	home, backupJSON := doc.Entries[0], doc.Entries[1]
	if home.Name != "home" || home.State != "registration failed" || home.User != "alice" || home.Detail != "the relay rejected the key" {
		t.Errorf("home = %+v, want the matching relay's live members", home)
	}
	if home.Connections == nil || *home.Connections != 1 || home.ConnectionLimit == nil || *home.ConnectionLimit != 32 {
		t.Errorf("home connections = %v/%v, want 1/32", home.Connections, home.ConnectionLimit)
	}
	if backupJSON.State != "" || backupJSON.User != "" || backupJSON.Connections != nil || backupJSON.ConnectionLimit != nil || backupJSON.Detail != "" {
		t.Errorf("backup = %+v, want no live members", backupJSON)
	}
	if strings.Contains(env.stdout.String(), relayCmdSecret) {
		t.Error("the document carries the API key")
	}
}

// TestConfigRelayListAnsweredWithoutUser checks that a relay that answered with
// an empty user name still gives the live members, so the list and
// peers-broker status agree: the table shows "-" for the name but 0/0 for the
// connections, and the document carries user, connections and connection_limit.
func TestConfigRelayListAnsweredWithoutUser(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdBody, nil)
	env.status = func(int) (termcmd.RelayStatus, error) {
		return termcmd.RelayStatus{
			Level: "user",
			Relays: []termcmd.RelayEntryStatus{
				{Name: "home", Address: "relay.example.net:17444", State: "registered", Answered: true},
			},
		}, nil
	}

	if code := env.run("list"); code != exitOK {
		t.Fatalf("list returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	home := relayCmdRow(t, env.stdout.String(), "home")
	if len(home) != 9 {
		t.Fatalf("home row = %v, want nine cells", home)
	}
	if got := home[6]; got != "-" {
		t.Errorf("USER cell = %q, want -", got)
	}
	if got := home[7]; got != "0/0" {
		t.Errorf("CONNECTIONS cell = %q, want 0/0", got)
	}

	env.stdout.Reset()
	if code := env.run("list", "--json"); code != exitOK {
		t.Fatalf("list --json returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	var doc struct {
		Entries []struct {
			Name            string  `json:"name"`
			User            *string `json:"user"`
			Connections     *int64  `json:"connections"`
			ConnectionLimit *int64  `json:"connection_limit"`
		} `json:"entries"`
	}
	if err := json.Unmarshal(env.stdout.Bytes(), &doc); err != nil {
		t.Fatalf("decode document: %v\n%s", err, env.stdout.String())
	}
	if len(doc.Entries) != 2 || doc.Entries[0].Name != "home" {
		t.Fatalf("entries = %+v, want home first", doc.Entries)
	}
	homeJSON := doc.Entries[0]
	if homeJSON.User == nil || *homeJSON.User != "" {
		t.Errorf("home user = %v, want a present empty name", homeJSON.User)
	}
	if homeJSON.Connections == nil || *homeJSON.Connections != 0 {
		t.Errorf("home connections = %v, want a present zero", homeJSON.Connections)
	}
	if homeJSON.ConnectionLimit == nil || *homeJSON.ConnectionLimit != 0 {
		t.Errorf("home connection_limit = %v, want a present zero", homeJSON.ConnectionLimit)
	}
}

// TestConfigRelayListEmpty checks the empty-file lines with no Broker running.
func TestConfigRelayListEmpty(t *testing.T) {
	env := newRelayCmdEnv(t, "", nil)

	if code := env.run("list"); code != exitOK {
		t.Fatalf("list returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	want := fmt.Sprintf("No relay entry in %s.\nNo Broker is running; the relay entries are shown with no state.\n", env.path)
	if got := env.stdout.String(); got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
}

// TestConfigRelayListJSON checks the document's members, the file order, the
// obsolete fields and that no key text reaches standard output.
func TestConfigRelayListJSON(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdBody, nil)

	if code := env.run("list", "--json"); code != exitOK {
		t.Fatalf("list --json returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	want := fmt.Sprintf(`{"format":1,"level":"user","file":%q,"entries":[`+
		`{"name":"home","address":"relay.example.net:17444","register":true,"trust_self_signed":false,"api_key_set":true,"state":"","detail":"","obsolete_fields":["relays.home.fingerprint"]},`+
		`{"name":"backup","address":"backup.example.net:17446","register":false,"trust_self_signed":false,"api_key_set":true,"state":"","detail":""}]}`+"\n", env.path)
	if got := env.stdout.String(); got != want {
		t.Errorf("document = %s\nwant %s", got, want)
	}
	if strings.Contains(env.stdout.String(), relayCmdSecret) {
		t.Error("the document carries the API key")
	}
	if env.stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", env.stderr.String())
	}
	if !strings.HasPrefix(env.stdout.String(), `{"format":1,`) {
		t.Errorf("format is not the first member: %s", env.stdout.String())
	}
}

// TestConfigRelayListJSONFileNamesRelaysFile checks that the document's file
// member names relays.yaml, the relay entries file the entries came from, not
// the configuration file beside it.
func TestConfigRelayListJSONFileNamesRelaysFile(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)

	if code := env.run("list", "--json"); code != exitOK {
		t.Fatalf("list --json returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	var doc struct {
		File string `json:"file"`
	}
	if err := json.Unmarshal(env.stdout.Bytes(), &doc); err != nil {
		t.Fatalf("decode document: %v\n%s", err, env.stdout.String())
	}
	if doc.File != env.path {
		t.Errorf("file = %q, want %q, the relay entries file", doc.File, env.path)
	}
	if got, want := filepath.Base(doc.File), "relays.yaml"; got != want {
		t.Errorf("file basename = %q, want %q", got, want)
	}
	if configPath := filepath.Join(filepath.Dir(env.path), "config.yaml"); doc.File == configPath {
		t.Errorf("file = %q, the configuration file, want relays.yaml", doc.File)
	}
}

// TestConfigRelayListJSONDefaultPort checks that a relay on port 443 keeps its
// port in the document, unlike the table's display form.
func TestConfigRelayListJSONDefaultPort(t *testing.T) {
	body := "relays:\n  default:\n    address: Relay.Example.Net.:443\n    api_key: " + relayCmdSecret + "\n"
	env := newRelayCmdEnv(t, body, nil)

	if code := env.run("list", "--json"); code != exitOK {
		t.Fatalf("list --json returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	var doc struct {
		Entries []struct {
			Name    string `json:"name"`
			Address string `json:"address"`
		} `json:"entries"`
	}
	if err := json.Unmarshal(env.stdout.Bytes(), &doc); err != nil {
		t.Fatalf("decode document: %v\n%s", err, env.stdout.String())
	}
	if len(doc.Entries) != 1 || doc.Entries[0].Address != "relay.example.net:443" {
		t.Errorf("entries = %+v, want one entry with address relay.example.net:443", doc.Entries)
	}
}

// TestConfigRelayListJSONRunningBroker checks that a running system Broker sets
// the level, that the file members come from the file and that the live members
// come from the matching relay.
func TestConfigRelayListJSONRunningBroker(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	env.status = func(int) (termcmd.RelayStatus, error) {
		return termcmd.RelayStatus{
			Level:  "system",
			Relays: []termcmd.RelayEntryStatus{{Name: "home", Address: "relay.example.net:17444", State: "registered"}},
		}, nil
	}

	if code := env.run("list", "--json"); code != exitOK {
		t.Fatalf("list --json returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	want := fmt.Sprintf(`{"format":1,"level":"system","file":%q,"entries":[`+
		`{"name":"home","address":"relay.example.net:17444","register":true,"trust_self_signed":false,"api_key_set":true,"state":"registered","detail":""}]}`+"\n", env.systemPath)
	if got := env.stdout.String(); got != want {
		t.Errorf("document = %s\nwant %s", got, want)
	}
	if env.mode != config.ModeSystem {
		t.Errorf("mode = %v, want system", env.mode)
	}
}

// TestConfigRelayListJSONEmpty checks that a file with no entry gives an empty
// list rather than null.
func TestConfigRelayListJSONEmpty(t *testing.T) {
	env := newRelayCmdEnv(t, "", nil)

	if code := env.run("list", "--json"); code != exitOK {
		t.Fatalf("list --json returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	want := fmt.Sprintf(`{"format":1,"level":"user","file":%q,"entries":[]}`+"\n", env.path)
	if got := env.stdout.String(); got != want {
		t.Errorf("document = %s\nwant %s", got, want)
	}
}

// TestConfigRelayListJSONFailures checks that a permission denial and an
// unreadable file leave standard output empty and exit 1 with the text's error.
func TestConfigRelayListJSONFailures(t *testing.T) {
	t.Run("permission denied", func(t *testing.T) {
		env := newRelayCmdEnv(t, relayCmdHome, nil)
		env.status = relayStatusError(&localclient.NoPermissionError{Path: "/run/peers/broker.sock", Kind: localclient.KindSystem})

		if code := env.run("list", "--json"); code != exitFailure {
			t.Fatalf("list --json returned %d, want %d", code, exitFailure)
		}
		if env.stdout.Len() != 0 {
			t.Errorf("stdout = %q, want empty", env.stdout.String())
		}
		if !strings.Contains(env.stderr.String(), "permission denied") {
			t.Errorf("stderr = %q, want the permission error", env.stderr.String())
		}
	})

	t.Run("unreadable file", func(t *testing.T) {
		env := newRelayCmdEnv(t, relayCmdHome, nil)
		env.app.deps.relayRead = func(config.RelayFiles) (*config.RelayEntries, error) {
			return nil, errors.New("cannot read the configuration file")
		}

		if code := env.run("list", "--json"); code != exitFailure {
			t.Fatalf("list --json returned %d, want %d", code, exitFailure)
		}
		if env.stdout.Len() != 0 {
			t.Errorf("stdout = %q, want empty", env.stdout.String())
		}
		if !strings.Contains(env.stderr.String(), "cannot read the configuration file") {
			t.Errorf("stderr = %q, want the read error", env.stderr.String())
		}
	})
}

// TestConfigRelayListJSONFlagLocal checks that --json belongs to list alone.
func TestConfigRelayListJSONFlagLocal(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)
	if code := env.run("add", "home", "--json"); code != exitUsage {
		t.Fatalf("add --json returned %d, want %d (stderr %q)", code, exitUsage, env.stderr.String())
	}
}

// TestConfigRelayUsageErrors checks the usage diagnostics of malformed calls.
func TestConfigRelayUsageErrors(t *testing.T) {
	cases := [][]string{
		{"add"},
		{"add", "home"},
		{"add", "home", "--address", "relay.example.net:17444"},
		{"add", "home", "--address", "relay.example.net:17444", "--key-file", "-", "extra"},
		{"add", "home", "--address", "relay.example.net:17444", "--key-file", "-", "--register=maybe"},
		{"change"},
		{"change", "home", "--bogus"},
		{"remove"},
		{"remove", "home", "extra"},
		{"list", "extra"},
	}
	for _, args := range cases {
		t.Run(strings.Join(args, "_"), func(t *testing.T) {
			env := newRelayCmdEnv(t, relayCmdHome, nil)
			before := readRelayCmdFile(t, env.path)
			if code := env.run(args...); code != exitUsage {
				t.Fatalf("%v returned %d, want %d (stderr %q)", args, code, exitUsage, env.stderr.String())
			}
			if got := readRelayCmdFile(t, env.path); got != before {
				t.Error("the file changed")
			}
		})
	}
}

// TestConfigRelayWaitNeverUsesAnExpiredDeadline checks that neither wait asks
// the Broker for its status with a deadline the wait's own clock has already
// passed.
func TestConfigRelayWaitNeverUsesAnExpiredDeadline(t *testing.T) {
	waits := []struct {
		name string
		wait func(*app) error
	}{
		{"adoption", func(a *app) error { return a.waitRelayAdoption(context.Background(), "sha256:unmatched") }},
		{"outcome", func(a *app) error { return a.waitRelayOutcome(context.Background(), "home", "relay.example.net:17444") }},
		{"registration off", func(a *app) error {
			return a.waitRelayRegistrationOff(context.Background(), "home", "relay.example.net:17444")
		}},
	}
	for _, tc := range waits {
		t.Run(tc.name, func(t *testing.T) {
			env := newRelayCmdEnv(t, relayCmdBody, nil)
			expired := 0
			env.app.deps.relayStatus = func(ctx context.Context) (termcmd.RelayStatus, error) {
				if deadline, ok := ctx.Deadline(); ok && !env.now.Before(deadline) {
					expired++
				}
				return termcmd.RelayStatus{RelaysDigest: "sha256:other"}, nil
			}
			if err := tc.wait(env.app); err == nil {
				t.Fatal("wait returned nil, want the timeout error")
			}
			if expired != 0 {
				t.Errorf("%d status calls used an expired deadline, want 0", expired)
			}
		})
	}
}

// TestConfigRelayReadTerminalKeyCanceledContext checks that reading a key from a
// terminal whose context is already canceled returns at once and leaves the
// terminal's state, echo included, unchanged.
func TestConfigRelayReadTerminalKeyCanceledContext(t *testing.T) {
	master, slave, err := ptytest.Open()
	if err != nil {
		t.Skipf("pseudo-terminals are unavailable: %v", err)
	}
	t.Cleanup(func() { _ = master.Close(); _ = slave.Close() })

	before, err := term.GetState(int(slave.Fd()))
	if err != nil {
		t.Fatalf("read the terminal state: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	a := &app{stdin: slave, stdout: new(bytes.Buffer), stderr: new(bytes.Buffer)}

	done := make(chan error, 1)
	go func() {
		_, err := a.readTerminalKey(ctx, slave)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("readTerminalKey error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("readTerminalKey did not return with a canceled context")
	}

	// A reader left behind by the buggy path turns echo off after the restore;
	// poll briefly so that late change is caught.
	for stop := time.Now().Add(200 * time.Millisecond); time.Now().Before(stop); {
		current, err := term.GetState(int(slave.Fd()))
		if err != nil {
			t.Fatalf("read the terminal state: %v", err)
		}
		if !reflect.DeepEqual(before, current) {
			t.Fatal("the terminal state, echo included, changed after the canceled read")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestRelayEntryCompletion checks that relay change and remove offer the entry
// names of the file they act on, filtered by the typed word, and nothing when
// the file cannot be read.
func TestRelayEntryCompletion(t *testing.T) {
	body := "relays:\n  home:\n    address: relay.example.net:17444\n    api_key: " + relayCmdSecret +
		"\n  office:\n    address: office.example.net:443\n    api_key: " + relayCmdSecret + "\n"
	env := newRelayCmdEnv(t, body, nil)
	root := newClientRoot(env.app)
	for _, verb := range []string{"change", "remove"} {
		cmd, _, err := root.Find([]string{"relay", verb})
		if err != nil {
			t.Fatalf("find relay %s: %v", verb, err)
		}
		if cmd.ValidArgsFunction == nil {
			t.Fatalf("relay %s has no completion", verb)
		}
		cases := []struct {
			name   string
			args   []string
			prefix string
			want   []string
		}{
			{"offers every entry", nil, "", []string{"home", "office"}},
			{"filters by the typed word", nil, "o", []string{"office"}},
			{"offers nothing after the entry", []string{"home"}, "", nil},
		}
		for _, tc := range cases {
			t.Run(verb+"/"+tc.name, func(t *testing.T) {
				got, directive := cmd.ValidArgsFunction(cmd, tc.args, tc.prefix)
				if !slices.Equal(got, tc.want) {
					t.Fatalf("completion(%q) = %v, want %v", tc.prefix, got, tc.want)
				}
				if directive != cobra.ShellCompDirectiveNoFileComp {
					t.Fatalf("directive = %v, want %v", directive, cobra.ShellCompDirectiveNoFileComp)
				}
			})
		}
	}

	env.app.deps.relayRead = func(config.RelayFiles) (*config.RelayEntries, error) {
		return nil, fs.ErrNotExist
	}
	for _, verb := range []string{"change", "remove"} {
		cmd, _, err := root.Find([]string{"relay", verb})
		if err != nil {
			t.Fatalf("find relay %s: %v", verb, err)
		}
		if got, _ := cmd.ValidArgsFunction(cmd, nil, ""); got != nil {
			t.Errorf("relay %s offered %v for a missing file, want nothing", verb, got)
		}
	}
}

// TestConfigRelayAddKeyEnv checks that add --key-env writes api_key_env, reads
// no key and neither writes a key nor consults standard input.
func TestConfigRelayAddKeyEnv(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdBody, nil)

	if code := env.run("add", "office", "--address", "Office.Example.NET.:17447", "--key-env", "PEERS_KEY_OFFICE", "--register=false"); code != exitOK {
		t.Fatalf("add --key-env returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	data := readRelayCmdFile(t, env.path)
	for _, want := range []string{"office:", "address: office.example.net:17447", "api_key_env: PEERS_KEY_OFFICE"} {
		if !strings.Contains(data, want) {
			t.Errorf("the file does not hold %q:\n%s", want, data)
		}
	}
	if !strings.Contains(data, "office:\n    address: office.example.net:17447\n    api_key_env: PEERS_KEY_OFFICE") {
		t.Errorf("the office entry does not hold only api_key_env:\n%s", data)
	}
	r, err := config.ReadRelayEntries(config.RelayFiles{RelaysFile: env.path})
	if err != nil {
		t.Fatalf("ReadRelayEntries: %v", err)
	}
	var office *config.RelayEntry
	for _, e := range r.Entries() {
		if e.Name == "office" {
			e := e
			office = &e
		}
	}
	if office == nil || office.APIKeyEnv != "PEERS_KEY_OFFICE" || office.APIKey != "" {
		t.Errorf("office entry = %+v, want only APIKeyEnv PEERS_KEY_OFFICE", office)
	}
	requireRelayCmdLine(t, env.stdout.String(), fmt.Sprintf("Added relay entry office (office.example.net:17447) to the user-level Broker's relay entries file %s.", env.path))
	requireRelayCmdLine(t, env.stdout.String(), "No Broker is running; the change applies when the Broker starts.")
}

// TestConfigRelayKeyEnvFlagRules checks that add and change refuse --key-env
// with --key-file, add refuses to run with neither, and a malformed variable
// name is a usage error; each writes nothing.
func TestConfigRelayKeyEnvFlagRules(t *testing.T) {
	long := "A" + strings.Repeat("a", 128)
	cases := []struct {
		name    string
		args    []string
		want    []string
		notWant []string
	}{
		{
			name: "add without a key source",
			args: []string{"add", "office", "--address", "office.example.net:17447"},
			want: []string{"--key-file", "--key-env"},
		},
		{
			name: "add with both",
			args: []string{"add", "office", "--address", "office.example.net:17447", "--key-file", "-", "--key-env", "PEERS_KEY_OFFICE"},
			want: []string{"--key-file", "--key-env"},
		},
		{
			name:    "add malformed variable name",
			args:    []string{"add", "office", "--address", "office.example.net:17447", "--key-env", "PEERS-KEY"},
			want:    []string{"--key-env"},
			notWant: []string{"PEERS-KEY"},
		},
		{
			name:    "add too long variable name",
			args:    []string{"add", "office", "--address", "office.example.net:17447", "--key-env", long},
			want:    []string{"--key-env"},
			notWant: []string{long},
		},
		{
			name: "change with both",
			args: []string{"change", "home", "--key-file", "-", "--key-env", "PEERS_KEY_HOME"},
			want: []string{"--key-file", "--key-env"},
		},
		{
			name:    "change malformed variable name",
			args:    []string{"change", "home", "--key-env", "1PEERS"},
			want:    []string{"--key-env"},
			notWant: []string{"1PEERS"},
		},
		{
			name:    "add key-shaped variable name",
			args:    []string{"add", "office", "--address", "office.example.net:17447", "--key-env", relayCmdSecret},
			want:    []string{"--key-env"},
			notWant: []string{relayCmdSecret, "prk_"},
		},
		{
			name:    "change key-shaped variable name",
			args:    []string{"change", "home", "--key-env", relayCmdSecret},
			want:    []string{"--key-env"},
			notWant: []string{relayCmdSecret, "prk_"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newRelayCmdEnv(t, relayCmdHome, nil)
			before := readRelayCmdFile(t, env.path)
			if code := env.run(tc.args...); code != exitUsage {
				t.Fatalf("%v returned %d, want %d (stderr %q)", tc.args, code, exitUsage, env.stderr.String())
			}
			for _, want := range tc.want {
				if !strings.Contains(env.stderr.String(), want) {
					t.Errorf("stderr %q does not name %q", env.stderr.String(), want)
				}
			}
			for _, notWant := range tc.notWant {
				if strings.Contains(env.stderr.String(), notWant) {
					t.Errorf("stderr %q contains %q, want it omitted", env.stderr.String(), notWant)
				}
			}
			if got := readRelayCmdFile(t, env.path); got != before {
				t.Errorf("the file changed after a usage error:\n%s", got)
			}
		})
	}
}

// TestConfigRelayChangeKeyEnvAndKeyFile checks that change --key-env replaces a
// stored key with the variable and change --key-file replaces a variable with
// a key, each writing the file as configured.
func TestConfigRelayChangeKeyEnvAndKeyFile(t *testing.T) {
	env := newRelayCmdEnv(t, relayCmdHome, nil)

	if code := env.run("change", "home", "--key-env", "PEERS_KEY_HOME"); code != exitOK {
		t.Fatalf("change --key-env returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	data := readRelayCmdFile(t, env.path)
	if !strings.Contains(data, "api_key_env: PEERS_KEY_HOME") || strings.Contains(data, "api_key:") || strings.Contains(data, relayCmdSecret) {
		t.Errorf("file after change --key-env = \n%s, want api_key_env and no key", data)
	}
	requireRelayCmdLine(t, env.stdout.String(), fmt.Sprintf("Changed relay entry home (relay.example.net:17444) in the user-level Broker's relay entries file %s.", env.path))

	keyFile := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyFile, []byte(relayCmdSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if code := env.run("change", "home", "--key-file", keyFile); code != exitOK {
		t.Fatalf("change --key-file returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	data = readRelayCmdFile(t, env.path)
	if !strings.Contains(data, "api_key: "+relayCmdSecret) || strings.Contains(data, "api_key_env:") {
		t.Errorf("file after change --key-file = \n%s, want a stored key and no variable", data)
	}

	if code := env.run("change", "home", "--key-env", "CI_RELAY_KEY"); code != exitOK {
		t.Fatalf("change --key-env again returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	data = readRelayCmdFile(t, env.path)
	if !strings.Contains(data, "api_key_env: CI_RELAY_KEY") || strings.Contains(data, "api_key:") || strings.Contains(data, relayCmdSecret) {
		t.Errorf("file after the second change --key-env = \n%s, want api_key_env CI_RELAY_KEY and no key", data)
	}
}

// TestConfigRelayListKeyEnv checks the API-KEY table cell and the api_key_env
// JSON member: an entry naming a variable shows env:<variable> and carries
// api_key_env, while an entry storing a key shows set and leaves api_key_env
// out; api_key_set stays true for both and no key reaches the output.
func TestConfigRelayListKeyEnv(t *testing.T) {
	body := "relays:\n  home:\n    address: relay.example.net:17444\n    api_key: " + relayCmdSecret + "\n  ci:\n    address: ci.example.net:17445\n    api_key_env: CI_RELAY_KEY\n    register: false\n"

	env := newRelayCmdEnv(t, body, nil)
	if code := env.run("list"); code != exitOK {
		t.Fatalf("list returned %d, want %d (stderr %q)", code, exitOK, env.stderr.String())
	}
	out := env.stdout.String()
	if got := relayCmdRow(t, out, "home")[4]; got != "set" {
		t.Errorf("home API-KEY cell = %q, want set", got)
	}
	if got := relayCmdRow(t, out, "ci")[4]; got != "env:CI_RELAY_KEY" {
		t.Errorf("ci API-KEY cell = %q, want env:CI_RELAY_KEY", got)
	}
	if strings.Contains(out, relayCmdSecret) {
		t.Error("the list shows the API key")
	}

	jsonEnv := newRelayCmdEnv(t, body, nil)
	if code := jsonEnv.run("list", "--json"); code != exitOK {
		t.Fatalf("list --json returned %d, want %d (stderr %q)", code, exitOK, jsonEnv.stderr.String())
	}
	var doc struct {
		Entries []map[string]any `json:"entries"`
	}
	if err := json.Unmarshal(jsonEnv.stdout.Bytes(), &doc); err != nil {
		t.Fatalf("decode document: %v\n%s", err, jsonEnv.stdout.String())
	}
	byName := make(map[string]map[string]any, len(doc.Entries))
	for _, e := range doc.Entries {
		name, _ := e["name"].(string)
		byName[name] = e
	}
	home := byName["home"]
	if home["api_key_set"] != true {
		t.Errorf("home api_key_set = %v, want true", home["api_key_set"])
	}
	if _, ok := home["api_key_env"]; ok {
		t.Errorf("home carries api_key_env: %+v", home)
	}
	ci := byName["ci"]
	if ci["api_key_set"] != true {
		t.Errorf("ci api_key_set = %v, want true", ci["api_key_set"])
	}
	if ci["api_key_env"] != "CI_RELAY_KEY" {
		t.Errorf("ci api_key_env = %v, want CI_RELAY_KEY", ci["api_key_env"])
	}
	if strings.Contains(jsonEnv.stdout.String(), relayCmdSecret) {
		t.Error("the JSON document shows the API key")
	}
}

// relayDirEnv drives the relay entry commands with --dir through a fake
// selector and a real relays file in a temporary persistence directory.
type relayDirEnv struct {
	env       *relayCmdEnv
	dir       string
	opened    int
	done      int
	find      int
	gotDir    string
	gotStderr io.Writer
}

func newRelayDirEnv(t *testing.T, body string) *relayDirEnv {
	t.Helper()
	env := newRelayCmdEnv(t, "", nil)
	dir := filepath.Join(t.TempDir(), "persist")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte("broker:\n  alias: box\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if body != "" {
		if err := os.WriteFile(filepath.Join(dir, "relays.yaml"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	rt := &relayDirEnv{env: env, dir: dir}
	env.app.deps.openDir = func(_ context.Context, d string, w io.Writer) (termcmd.Selector, func(), error) {
		rt.opened++
		rt.gotDir = d
		rt.gotStderr = w
		sel := termcmd.Selector(func(context.Context) (string, termcmd.Dialer, error) {
			return d, nil, nil
		})
		return sel, func() { rt.done++ }, nil
	}
	env.app.deps.findBroker = termcmd.Selector(func(context.Context) (string, termcmd.Dialer, error) {
		rt.find++
		return "", nil, errors.New("findBroker called")
	})
	return rt
}

func snapshotRelayDir(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := make(map[string]string)
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if d.IsDir() {
			out[rel] = fmt.Sprintf("dir:%04o", info.Mode().Perm())
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		out[rel] = fmt.Sprintf("file:%04o:%x", info.Mode().Perm(), data)
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot %s: %v", dir, err)
	}
	return out
}

func relayEntriesInDir(t *testing.T, dir string) map[string]config.RelayEntry {
	t.Helper()
	entries, err := config.ReadRelayEntries(config.RelayFilesForDir(dir))
	if err != nil {
		t.Fatalf("ReadRelayEntries(%s): %v", dir, err)
	}
	out := make(map[string]config.RelayEntry)
	for _, e := range entries.Entries() {
		out[e.Name] = e
	}
	return out
}

// TestConfigRelayDirFlagShared checks that every relay entry command carries
// the shared --dir flag help text.
func TestConfigRelayDirFlagShared(t *testing.T) {
	env := newRelayCmdEnv(t, "", nil)
	for _, path := range []struct {
		name string
		args []string
	}{
		{"add", []string{"relay", "add"}},
		{"change", []string{"relay", "change"}},
		{"remove", []string{"relay", "remove"}},
		{"list", []string{"relay", "list"}},
	} {
		cmd := findCommand(t, env.app, path.args...)
		flag := cmd.Flags().Lookup("dir")
		if flag == nil {
			t.Errorf("relay %s has no --dir flag", path.name)
			continue
		}
		if flag.Usage != dirFlagHelp {
			t.Errorf("relay %s --dir help = %q, want %q", path.name, flag.Usage, dirFlagHelp)
		}
	}
}

// TestConfigRelayAddWithDir checks that relay add --dir holds and releases the
// directory, writes api_key_env defaulting to PEERS_RELAY_API_KEY_<NAME>, prints
// the directory's Broker phrase and the second line, and reads no Broker status
// or account-level file.
func TestConfigRelayAddWithDir(t *testing.T) {
	rt := newRelayDirEnv(t, "")
	if code := rt.env.run("add", "r", "--address", "relay.example.net:17444", "--dir", rt.dir); code != exitOK {
		t.Fatalf("relay add --dir returned %d, want %d (stderr %q)", code, exitOK, rt.env.stderr.String())
	}
	if rt.opened != 1 || rt.done != 1 || rt.gotDir != rt.dir || rt.gotStderr != rt.env.app.stderr {
		t.Errorf("openDir opened=%d done=%d dir=%q stderr=%v", rt.opened, rt.done, rt.gotDir, rt.gotStderr)
	}
	if rt.env.statusCalls != 0 || rt.env.modeCalls != 0 || len(rt.env.installCalls) != 0 || rt.find != 0 {
		t.Errorf("--dir read Broker or account state: status=%d mode=%d installs=%d findBroker=%d",
			rt.env.statusCalls, rt.env.modeCalls, len(rt.env.installCalls), rt.find)
	}
	first := fmt.Sprintf("Added relay entry r (relay.example.net:17444) to the Broker of persistence directory %s's relay entries file %s.",
		rt.dir, filepath.Join(rt.dir, "relays.yaml"))
	requireRelayCmdLine(t, rt.env.stdout.String(), first)
	requireRelayCmdLine(t, rt.env.stdout.String(), "No Broker runs on this directory; the change applies when an embedded Broker next starts with it.")
	data := readRelayCmdFile(t, filepath.Join(rt.dir, "relays.yaml"))
	if !strings.Contains(data, "api_key_env: PEERS_RELAY_API_KEY_R") || strings.Contains(data, "api_key:") {
		t.Errorf("relays.yaml = %q, want api_key_env PEERS_RELAY_API_KEY_R and no api_key", data)
	}
	if strings.Contains(rt.env.stdout.String(), relayCmdSecret) || strings.Contains(rt.env.stderr.String(), relayCmdSecret) {
		t.Error("the key reached the output")
	}
	if rt.env.stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", rt.env.stderr.String())
	}
}

// TestConfigRelayDirRefusesKeyFile checks that add and change with --dir refuse
// --key-file before opening the directory, leave it unchanged and name
// --key-env.
func TestConfigRelayDirRefusesKeyFile(t *testing.T) {
	keyPath := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyPath, []byte(relayCmdSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Run("add", func(t *testing.T) {
		rt := newRelayDirEnv(t, "")
		before := snapshotRelayDir(t, rt.dir)
		code := rt.env.run("add", "s", "--address", "s.example.net:17444", "--key-file", keyPath, "--dir", rt.dir)
		if code != exitFailure {
			t.Fatalf("relay add --key-file --dir exit = %d, want %d", code, exitFailure)
		}
		if rt.env.stdout.Len() != 0 {
			t.Errorf("stdout = %q, want empty", rt.env.stdout.String())
		}
		stderr := rt.env.stderr.String()
		if !strings.Contains(stderr, "a persistence directory stores no relay API key") || !strings.Contains(stderr, "--key-env") {
			t.Errorf("stderr = %q, want the stored-key refusal naming --key-env", stderr)
		}
		if !reflect.DeepEqual(before, snapshotRelayDir(t, rt.dir)) {
			t.Errorf("the directory changed:\nbefore: %v\nafter:  %v", before, snapshotRelayDir(t, rt.dir))
		}
		if rt.opened != 0 || rt.done != 0 || rt.env.statusCalls != 0 || rt.find != 0 {
			t.Errorf("refused add opened=%d done=%d status=%d find=%d, want all 0", rt.opened, rt.done, rt.env.statusCalls, rt.find)
		}
	})
	t.Run("change", func(t *testing.T) {
		rt := newRelayDirEnv(t, "relays:\n  r:\n    address: relay.example.net:17444\n    api_key_env: PEERS_RELAY_API_KEY_R\n")
		before := snapshotRelayDir(t, rt.dir)
		code := rt.env.run("change", "r", "--key-file", keyPath, "--dir", rt.dir)
		if code != exitFailure {
			t.Fatalf("relay change --key-file --dir exit = %d, want %d", code, exitFailure)
		}
		if rt.env.stdout.Len() != 0 {
			t.Errorf("stdout = %q, want empty", rt.env.stdout.String())
		}
		stderr := rt.env.stderr.String()
		if !strings.Contains(stderr, "a persistence directory stores no relay API key") || !strings.Contains(stderr, "--key-env") {
			t.Errorf("stderr = %q, want the stored-key refusal naming --key-env", stderr)
		}
		if !reflect.DeepEqual(before, snapshotRelayDir(t, rt.dir)) {
			t.Errorf("the directory changed:\nbefore: %v\nafter:  %v", before, snapshotRelayDir(t, rt.dir))
		}
		if rt.opened != 0 || rt.done != 0 || rt.env.statusCalls != 0 || rt.find != 0 {
			t.Errorf("refused change opened=%d done=%d status=%d find=%d, want all 0", rt.opened, rt.done, rt.env.statusCalls, rt.find)
		}
	})
}

// TestConfigRelayDirUsageRelative checks that a relative --dir is a usage
// error before the directory is opened.
func TestConfigRelayDirUsageRelative(t *testing.T) {
	rt := newRelayDirEnv(t, "")
	code := rt.env.run("add", "r", "--address", "relay.example.net:17444", "--dir", "relative/persist")
	if code != exitUsage {
		t.Fatalf("relay add relative --dir exit = %d, want %d", code, exitUsage)
	}
	if !strings.Contains(rt.env.stderr.String(), "--dir: must be an absolute path") {
		t.Errorf("stderr = %q, want the relative --dir usage error", rt.env.stderr.String())
	}
	if rt.opened != 0 || rt.done != 0 {
		t.Errorf("openDir opened=%d done=%d, want 0", rt.opened, rt.done)
	}
}

// TestConfigRelayDirListChangeRemove checks list (text and JSON), change and
// remove with --dir on a directory whose relays.yaml holds a stored key: list
// shows the entries without live state, edits of the stored-key entry are
// refused until --key-env replaces the key, remove succeeds, and no relay or
// Broker status is read.
func TestConfigRelayDirListChangeRemove(t *testing.T) {
	body := "relays:\n  r:\n    address: relay.example.net:17444\n    api_key_env: PEERS_RELAY_API_KEY_R\n"
	rt := newRelayDirEnv(t, body)
	relaysPath := filepath.Join(rt.dir, "relays.yaml")

	if code := rt.env.run("list", "--dir", rt.dir); code != exitOK {
		t.Fatalf("relay list --dir returned %d, want %d (stderr %q)", code, exitOK, rt.env.stderr.String())
	}
	if rt.env.statusCalls != 0 || rt.env.modeCalls != 0 || len(rt.env.installCalls) != 0 || rt.find != 0 {
		t.Errorf("list --dir read Broker or account state: status=%d mode=%d installs=%d find=%d",
			rt.env.statusCalls, rt.env.modeCalls, len(rt.env.installCalls), rt.find)
	}
	if rt.opened != 1 || rt.done != 1 {
		t.Errorf("list --dir opened=%d done=%d, want 1 and 1", rt.opened, rt.done)
	}
	out := rt.env.stdout.String()
	if strings.Contains(out, relayCmdSecret) {
		t.Error("relay list --dir shows the API key")
	}
	if row := relayCmdRow(t, out, "r"); row[4] != "env:PEERS_RELAY_API_KEY_R" {
		t.Errorf("r API-KEY cell = %q, want env:PEERS_RELAY_API_KEY_R", row[4])
	}
	requireRelayCmdLine(t, out, "No Broker is running; the relay entries are shown with no state.")

	rt.env.stdout.Reset()
	rt.env.stderr.Reset()
	if code := rt.env.run("list", "--json", "--dir", rt.dir); code != exitOK {
		t.Fatalf("relay list --json --dir returned %d, want %d (stderr %q)", code, exitOK, rt.env.stderr.String())
	}
	var doc struct {
		Format  int              `json:"format"`
		Level   string           `json:"level"`
		File    string           `json:"file"`
		Entries []map[string]any `json:"entries"`
	}
	if err := json.Unmarshal(rt.env.stdout.Bytes(), &doc); err != nil {
		t.Fatalf("decode relay list --json --dir: %v\n%s", err, rt.env.stdout.String())
	}
	if doc.Format != 1 || doc.Level != "embedded" || doc.File != relaysPath {
		t.Errorf("document = format %d level %q file %q, want 1, embedded, %s", doc.Format, doc.Level, doc.File, relaysPath)
	}
	if len(doc.Entries) != 1 {
		t.Fatalf("entries = %d, want 1", len(doc.Entries))
	}
	entry := doc.Entries[0]
	for _, key := range []string{"user", "connections", "connection_limit"} {
		if _, ok := entry[key]; ok {
			t.Errorf("JSON carries live member %s: %v", key, entry)
		}
	}
	if entry["state"] != "" || entry["detail"] != "" {
		t.Errorf("JSON state/detail = %v/%v, want empty", entry["state"], entry["detail"])
	}
	if entry["api_key_env"] != "PEERS_RELAY_API_KEY_R" {
		t.Errorf("api_key_env = %v, want PEERS_RELAY_API_KEY_R", entry["api_key_env"])
	}

	rt.env.stdout.Reset()
	rt.env.stderr.Reset()
	if code := rt.env.run("change", "r", "--register=false", "--dir", rt.dir); code != exitOK {
		t.Fatalf("relay change --dir returned %d, want %d (stderr %q)", code, exitOK, rt.env.stderr.String())
	}
	first := fmt.Sprintf("Changed relay entry r (relay.example.net:17444) in the Broker of persistence directory %s's relay entries file %s.",
		rt.dir, relaysPath)
	requireRelayCmdLine(t, rt.env.stdout.String(), first)
	requireRelayCmdLine(t, rt.env.stdout.String(), "No Broker runs on this directory; the change applies when an embedded Broker next starts with it.")
	if rt.env.statusCalls != 0 || rt.env.modeCalls != 0 || rt.find != 0 {
		t.Errorf("change --dir read Broker state: status=%d mode=%d find=%d", rt.env.statusCalls, rt.env.modeCalls, rt.find)
	}
	entries := relayEntriesInDir(t, rt.dir)
	if entries["r"].Register {
		t.Errorf("r register = true after change --register=false")
	}

	rt.env.stdout.Reset()
	rt.env.stderr.Reset()
	if code := rt.env.run("remove", "r", "--dir", rt.dir); code != exitOK {
		t.Fatalf("relay remove --dir returned %d, want %d (stderr %q)", code, exitOK, rt.env.stderr.String())
	}
	first = fmt.Sprintf("Removed relay entry r (relay.example.net:17444) from the Broker of persistence directory %s's relay entries file %s.",
		rt.dir, relaysPath)
	requireRelayCmdLine(t, rt.env.stdout.String(), first)
	requireRelayCmdLine(t, rt.env.stdout.String(), "No Broker runs on this directory; the change applies when an embedded Broker next starts with it.")
	if entries = relayEntriesInDir(t, rt.dir); len(entries) != 0 {
		t.Errorf("entries after remove = %v, want none", entries)
	}
	if rt.env.statusCalls != 0 || rt.env.modeCalls != 0 || rt.find != 0 {
		t.Errorf("remove --dir read Broker state: status=%d mode=%d find=%d", rt.env.statusCalls, rt.env.modeCalls, rt.find)
	}
}

// TestConfigRelayDirStoredKey checks list, change and remove --dir on a
// directory whose entry stores api_key: list and JSON show it as set, any edit
// but --key-env or remove is refused naming the entry, --key-env replaces the
// key, and remove deletes the entry, on a repaired directory and directly.
func TestConfigRelayDirStoredKey(t *testing.T) {
	body := "relays:\n  stored:\n    address: stored.example.net:17444\n    api_key: " + relayCmdSecret + "\n"
	rt := newRelayDirEnv(t, body)
	relaysPath := filepath.Join(rt.dir, "relays.yaml")
	if code := rt.env.run("list", "--dir", rt.dir); code != exitOK {
		t.Fatalf("relay list --dir on stored key returned %d: %s", code, rt.env.stderr.String())
	}
	if row := relayCmdRow(t, rt.env.stdout.String(), "stored"); row[4] != "set" {
		t.Errorf("stored API-KEY cell = %q, want set", row[4])
	}
	if strings.Contains(rt.env.stdout.String(), relayCmdSecret) {
		t.Error("relay list --dir shows the stored API key")
	}
	rt.env.stdout.Reset()
	rt.env.stderr.Reset()
	if code := rt.env.run("list", "--json", "--dir", rt.dir); code != exitOK {
		t.Fatalf("relay list --json --dir on stored key returned %d: %s", code, rt.env.stderr.String())
	}
	var doc struct {
		Entries []map[string]any `json:"entries"`
	}
	if err := json.Unmarshal(rt.env.stdout.Bytes(), &doc); err != nil {
		t.Fatalf("decode stored-key JSON: %v\n%s", err, rt.env.stdout.String())
	}
	if len(doc.Entries) != 1 || doc.Entries[0]["api_key_set"] != true {
		t.Errorf("stored-key JSON entries = %v, want one with api_key_set true", doc.Entries)
	}
	if strings.Contains(rt.env.stdout.String(), relayCmdSecret) {
		t.Error("relay list --json --dir shows the stored API key")
	}
	rt.env.stdout.Reset()
	rt.env.stderr.Reset()

	before := snapshotRelayDir(t, rt.dir)
	code := rt.env.run("change", "stored", "--register=false", "--dir", rt.dir)
	if code != exitFailure {
		t.Fatalf("changing stored-key entry exit = %d, want %d", code, exitFailure)
	}
	stderr := rt.env.stderr.String()
	if !strings.Contains(stderr, "stores its relay API key") || !strings.Contains(stderr, "stored") || !strings.Contains(stderr, "--key-env") {
		t.Errorf("change stored-key stderr = %q, want refusal naming stored and --key-env", stderr)
	}
	if !reflect.DeepEqual(before, snapshotRelayDir(t, rt.dir)) {
		t.Errorf("the directory changed after refused change")
	}
	if strings.Contains(stderr, relayCmdSecret) {
		t.Error("the refusal repeats the stored API key")
	}
	if rt.env.statusCalls != 0 || rt.env.modeCalls != 0 || rt.find != 0 {
		t.Errorf("refused change read Broker state: status=%d mode=%d find=%d", rt.env.statusCalls, rt.env.modeCalls, rt.find)
	}

	rt.env.stdout.Reset()
	rt.env.stderr.Reset()
	if code := rt.env.run("change", "stored", "--key-env", "PEERS_RELAY_API_KEY_S", "--dir", rt.dir); code != exitOK {
		t.Fatalf("change stored --key-env --dir returned %d, want %d (stderr %q)", code, exitOK, rt.env.stderr.String())
	}
	requireRelayCmdLine(t, rt.env.stdout.String(), "No Broker runs on this directory; the change applies when an embedded Broker next starts with it.")
	entries := relayEntriesInDir(t, rt.dir)
	if got := entries["stored"]; got.APIKeyEnv != "PEERS_RELAY_API_KEY_S" || got.APIKey != "" {
		t.Errorf("stored after --key-env = %+v, want api_key_env PEERS_RELAY_API_KEY_S and no api_key", got)
	}
	if data := readRelayCmdFile(t, relaysPath); strings.Contains(data, "api_key:") {
		t.Errorf("relays.yaml still stores a key:\n%s", data)
	}

	rt.env.stdout.Reset()
	rt.env.stderr.Reset()
	if code := rt.env.run("remove", "stored", "--dir", rt.dir); code != exitOK {
		t.Fatalf("relay remove --dir returned %d, want %d (stderr %q)", code, exitOK, rt.env.stderr.String())
	}
	requireRelayCmdLine(t, rt.env.stdout.String(), "No Broker runs on this directory; the change applies when an embedded Broker next starts with it.")
	if entries = relayEntriesInDir(t, rt.dir); len(entries) != 0 {
		t.Errorf("entries after remove = %v, want none", entries)
	}

	t.Run("remove stored key directly", func(t *testing.T) {
		direct := newRelayDirEnv(t, body)
		if code := direct.env.run("remove", "stored", "--dir", direct.dir); code != exitOK {
			t.Fatalf("relay remove --dir on a stored key returned %d, want %d (stderr %q)", code, exitOK, direct.env.stderr.String())
		}
		if entries := relayEntriesInDir(t, direct.dir); len(entries) != 0 {
			t.Errorf("entries after direct remove = %v, want none", entries)
		}
	})
}

// TestConfigRelayDirHeldDirectory checks that relay list, add, change and
// remove with --dir on a held persistence directory fail naming the holder and
// leave P unchanged.
func TestConfigRelayDirHeldDirectory(t *testing.T) {
	p := filepath.Join(t.TempDir(), "persist")
	if _, err := broker.InitDir(p, "relay-held"); err != nil {
		t.Fatalf("InitDir: %v", err)
	}
	held, err := broker.OpenDir(p, io.Discard)
	if err != nil {
		t.Fatalf("holding P: %v", err)
	}
	defer held.Close()
	commands := [][]string{
		{"relay", "list", "--dir", p},
		{"relay", "add", "r", "--address", "relay.example.net:17444", "--dir", p},
		{"relay", "change", "r", "--address", "relay.example.net:17445", "--dir", p},
		{"relay", "remove", "r", "--dir", p},
	}
	for _, args := range commands {
		t.Run(strings.Join(args[1:2], " "), func(t *testing.T) {
			before := snapshotRelayDir(t, p)
			stdout, stderr := new(bytes.Buffer), new(bytes.Buffer)
			a := &app{stdin: strings.NewReader(""), stdout: stdout, stderr: stderr, deps: realDeps("test")}
			code := a.runClient(context.Background(), args)
			if code != exitFailure || stdout.Len() != 0 {
				t.Fatalf("%v on held P = code %d, stdout %q, want 1 and empty", args, code, stdout.String())
			}
			if !strings.Contains(stderr.String(), "is in use by a peers command given --dir") || !strings.Contains(stderr.String(), p) {
				t.Errorf("%v stderr = %q, want the holder text naming P", args, stderr.String())
			}
			if after := snapshotRelayDir(t, p); !reflect.DeepEqual(before, after) {
				t.Errorf("%v changed P:\nbefore: %v\nafter:  %v", args, before, after)
			}
		})
	}
}
