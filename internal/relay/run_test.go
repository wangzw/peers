package relay

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/internal/testkit/relaydatatest"
	relayserver "github.com/wangzw/peers/pkg/relay"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// relayConfig builds a configuration file body for the test relay.
func relayConfig(mode, listen, extra string) string {
	return relayConfigBody(testCanonical, mode, listen, "update:\n  check: false\n"+extra)
}

// newRelayForMode starts a relay in mode on a loopback port and returns it with
// its client and paths.
func newRelayForMode(t *testing.T, mode string) (*startedRun, *v2Client, Paths) {
	t.Helper()
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig(mode, "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{Paths: paths, Version: "0.9.0-test"})
	return run, newV2Client(t, run.addr, mode), paths
}

// TestRunServesVersionTwo checks that the program answers GET /v2/info with
// protocol version 2, lets a listed key register, refuses a disabled user's
// key, and writes a status record naming the address, mode, listen address and
// counts; stop removes the record.
func TestRunServesVersionTwo(t *testing.T) {
	run, client, paths := newRelayForMode(t, "off")

	info := client.info()
	if len(info.Versions) != 1 || info.Versions[0] != 2 {
		t.Fatalf("protocol_versions = %v, want [2]", info.Versions)
	}

	pub, priv := testBrokerIdentity(t)
	expectRegistered(t, client.register(aliceKey, pub, priv))

	if status, _ := client.me(carolKey); status != 401 && status != 403 {
		t.Errorf("GET /v2/me with a disabled user's key = %d, want 401 or 403", status)
	}

	st := readStatus(t, paths.StatusFile)
	if st.Address != testCanonical {
		t.Errorf("address = %q, want %q", st.Address, testCanonical)
	}
	if st.TLS != "off" {
		t.Errorf("tls = %q, want off", st.TLS)
	}
	if st.Listen != run.addr {
		t.Errorf("listen = %q, want %q", st.Listen, run.addr)
	}
	if len(st.ProtocolVersions) != 1 || st.ProtocolVersions[0] != 2 {
		t.Errorf("protocol_versions = %v, want [2]", st.ProtocolVersions)
	}
	if st.Users != 2 || st.Keys != 2 {
		t.Errorf("users, keys = %d, %d; want 2, 2", st.Users, st.Keys)
	}
	if st.SelfSignedNotAfter != nil {
		t.Errorf("self_signed_not_after = %v, want none in off mode", st.SelfSignedNotAfter)
	}

	run.stop(t)
	if _, err := os.Stat(paths.StatusFile); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the status record survived an orderly stop: %v", err)
	}
}

// TestRunSelfSigned checks that self_signed mode serves HTTPS with a generated
// certificate and names its expiry in the status record.
func TestRunSelfSigned(t *testing.T) {
	run, client, paths := newRelayForMode(t, "self_signed")
	info := client.info()
	if len(info.Versions) != 1 || info.Versions[0] != 2 {
		t.Fatalf("protocol_versions = %v, want [2]", info.Versions)
	}
	pub, priv := testBrokerIdentity(t)
	expectRegistered(t, client.register(aliceKey, pub, priv))

	st := readStatus(t, paths.StatusFile)
	if st.TLS != "self_signed" {
		t.Errorf("tls = %q, want self_signed", st.TLS)
	}
	if st.SelfSignedNotAfter == nil || st.SelfSignedNotAfter.IsZero() {
		t.Errorf("self_signed_not_after = %v, want a time", st.SelfSignedNotAfter)
	}
	run.stop(t)
}

// TestRunKeepsCertificateAndTagKey checks that a restart keeps the generated
// certificate and the dialer tag key, and that changing the host of
// relay.address generates a new certificate.
func TestRunKeepsCertificateAndTagKey(t *testing.T) {
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("self_signed", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)

	certPath := filepath.Join(paths.DataDir, selfSignedDir, certPEMName)
	tagPath := filepath.Join(paths.DataDir, tagKeyName)

	run := startTestRun(t, Options{Paths: paths})
	firstCert, err := os.ReadFile(certPath)
	if err != nil {
		t.Fatalf("read the certificate: %v", err)
	}
	firstTag, err := os.ReadFile(tagPath)
	if err != nil {
		t.Fatalf("read the dialer tag key: %v", err)
	}
	run.stop(t)

	run = startTestRun(t, Options{Paths: paths})
	secondCert, _ := os.ReadFile(certPath)
	secondTag, _ := os.ReadFile(tagPath)
	run.stop(t)
	if !bytes.Equal(firstCert, secondCert) {
		t.Error("a restart changed the self-signed certificate")
	}
	if !bytes.Equal(firstTag, secondTag) {
		t.Error("a restart changed the dialer tag key")
	}

	// A changed host of relay.address generates a new certificate.
	changed := relayConfigBody("relay2.test:17444", "self_signed", "127.0.0.1:0", "update:\n  check: false\n")
	if err := os.WriteFile(configPath, []byte(changed), 0o600); err != nil {
		t.Fatal(err)
	}
	run = startTestRun(t, Options{Paths: paths})
	thirdCert, _ := os.ReadFile(certPath)
	run.stop(t)
	if bytes.Equal(secondCert, thirdCert) {
		t.Error("changing the host of relay.address did not generate a new certificate")
	}
}

// TestRunRevokedKeyClosesStream checks that a key revoked by an edit closes the
// registration's stream after the relay adopts the file.
func TestRunRevokedKeyClosesStream(t *testing.T) {
	run, client, paths := newRelayForMode(t, "off")
	pub, priv := testBrokerIdentity(t)
	stream := client.register(aliceKey, pub, priv)
	expectRegistered(t, stream)

	revoked, err := relayusers.RevokeKey(paths.UsersFile, aliceKeyID)
	if err != nil {
		t.Fatalf("RevokeKey: %v", err)
	}
	waitFor(t, 5*time.Second, "the relay to adopt the revoked key", func() bool {
		st, err := ReadStatus(paths.StatusFile)
		return err == nil && st.UsersDigest == revoked.Digest
	})

	name, _, err := stream.next(t, 5*time.Second)
	if err != nil {
		t.Fatalf("read the stream after revoking the key: %v", err)
	}
	if name != relayproto.EventKeyInvalid {
		t.Fatalf("stream event after revocation = %q, want %q", name, relayproto.EventKeyInvalid)
	}
	run.stop(t)
}

// TestRunAdoptsLimitsWithoutRestart checks that a changed limits.registrations
// applies without a restart.
func TestRunAdoptsLimitsWithoutRestart(t *testing.T) {
	run, client, paths := newRelayForMode(t, "off")
	status, me := client.me(aliceKey)
	if status != 200 || me.Limits.Registrations != 64 {
		t.Fatalf("default registrations limit = %d (status %d), want 64", me.Limits.Registrations, status)
	}

	body := relayConfig("off", "127.0.0.1:0", "limits:\n  registrations: 7\n")
	if err := os.WriteFile(paths.ConfigFile, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "the changed limit to apply", func() bool {
		status, me := client.me(aliceKey)
		return status == 200 && me.Limits.Registrations == 7
	})
	run.stop(t)
}

// TestRunPendingRestart checks that a changed relay.listen is listed in
// pending_restart while the relay keeps its bound listener.
func TestRunPendingRestart(t *testing.T) {
	run, client, paths := newRelayForMode(t, "off")
	body := relayConfig("off", "127.0.0.1:23456", "")
	if err := os.WriteFile(paths.ConfigFile, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "relay.listen to appear in pending_restart", func() bool {
		st, err := ReadStatus(paths.StatusFile)
		return err == nil && contains(st.PendingRestart, "relay.listen")
	})
	// The old listener still serves.
	if info := client.info(); len(info.Versions) != 1 || info.Versions[0] != 2 {
		t.Errorf("protocol_versions = %v, want [2]", info.Versions)
	}
	run.stop(t)
}

// TestRunConfigErrorKeepsServing checks that an invalid edit sets config_error
// and the relay keeps serving.
func TestRunConfigErrorKeepsServing(t *testing.T) {
	run, client, paths := newRelayForMode(t, "off")
	if err := os.WriteFile(paths.ConfigFile, []byte("relay:\n  address: \""+testCanonical+"\"\n  bogus: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "config_error to be set", func() bool {
		st, err := ReadStatus(paths.StatusFile)
		return err == nil && st.ConfigError != ""
	})
	if info := client.info(); len(info.Versions) != 1 || info.Versions[0] != 2 {
		t.Errorf("protocol_versions = %v, want [2] while an invalid file is on disk", info.Versions)
	}
	run.stop(t)
}

// TestRunObsoleteKeys checks that a file setting the obsolete keys starts, logs
// a warning per key once, and lists the keys in obsolete_keys.
func TestRunObsoleteKeys(t *testing.T) {
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	body := "relay:\n"
	body += "  address: \"" + testCanonical + "\"\n"
	body += "  tls: off\n"
	body += "  listen: \"127.0.0.1:0\"\n"
	body += "  tls_cert_file: /etc/peers/relay.crt\n"
	body += "  tls_key_file: /etc/peers/relay.key\n"
	body += "update:\n  check: false\n"
	configPath := writeRelayFile(t, dir, "relay.yaml", body)
	logs := new(syncBuffer)
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{Paths: paths, Logger: testRelayLog(logs)})

	waitFor(t, 5*time.Second, "obsolete_keys in the status", func() bool {
		st, err := ReadStatus(paths.StatusFile)
		return err == nil && len(st.ObsoleteKeys) == 2
	})
	st, err := ReadStatus(paths.StatusFile)
	if err != nil {
		t.Fatalf("ReadStatus: %v", err)
	}
	if st.ObsoleteKeys[0] != "relay.tls_cert_file" || st.ObsoleteKeys[1] != "relay.tls_key_file" {
		t.Errorf("obsolete_keys = %v, want both keys", st.ObsoleteKeys)
	}
	// The start writes one line per key; the configuration watch's first
	// adoption of the same content does not write them again.
	lines := decodedLines([]byte(logs.String()))
	if got := countLines(lines, "relay: configuration key no longer used and ignored", nil); got != 2 {
		t.Errorf("obsolete-key warning lines = %d, want 2", got)
	}
	run.stop(t)
}

// TestRunObsoleteKeysAfterChange checks that adopting a changed configuration
// file writes the obsolete-key lines once more.
func TestRunObsoleteKeysAfterChange(t *testing.T) {
	seams := installConfigWatchSeams(t)
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	body := "relay:\n"
	body += "  address: \"" + testCanonical + "\"\n"
	body += "  tls: off\n"
	body += "  listen: \"127.0.0.1:0\"\n"
	body += "  tls_cert_file: /etc/peers/relay.crt\n"
	body += "  tls_key_file: /etc/peers/relay.key\n"
	body += "update:\n  check: false\n"
	configPath := writeRelayFile(t, dir, "relay.yaml", body)
	logs := new(syncBuffer)
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{Paths: paths, Logger: testRelayLog(logs)})

	obsoleteLines := func() int {
		return countLines(decodedLines([]byte(logs.String())), "relay: configuration key no longer used and ignored", nil)
	}
	waitFor(t, 5*time.Second, "the start's obsolete-key lines", func() bool {
		return obsoleteLines() == 2
	})

	if err := os.WriteFile(configPath, []byte(body+"# changed\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	seams.digest <- time.Now()

	waitFor(t, 5*time.Second, "the changed file's obsolete-key lines", func() bool {
		return obsoleteLines() == 4
	})
	run.stop(t)
}

// TestRunPlainHTTPExposed checks that off mode with a non-loopback listen
// address carries plain_http_exposed and a loopback address does not.
func TestRunPlainHTTPExposed(t *testing.T) {
	t.Run("all addresses", func(t *testing.T) {
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", ":0", ""))
		paths := testPaths(dir, configPath, usersPath)
		run := startTestRun(t, Options{Paths: paths})
		waitFor(t, 5*time.Second, "plain_http_exposed", func() bool {
			st, err := ReadStatus(paths.StatusFile)
			return err == nil && hasWarning(st.Warnings, "plain_http_exposed")
		})
		run.stop(t)
	})
	t.Run("loopback", func(t *testing.T) {
		run, _, paths := newRelayForMode(t, "off")
		time.Sleep(50 * time.Millisecond)
		st, err := ReadStatus(paths.StatusFile)
		if err != nil {
			t.Fatalf("ReadStatus: %v", err)
		}
		if hasWarning(st.Warnings, "plain_http_exposed") {
			t.Errorf("plain_http_exposed is present for a loopback listen address: %v", st.Warnings)
		}
		run.stop(t)
	})
}

// TestRunOwnerAndModeChecks checks that a user-level configuration file or
// users file with group permission, and a data directory with mode 0750, refuse
// the start with the check text.
func TestRunOwnerAndModeChecks(t *testing.T) {
	requireUserLevel(t)
	cases := []struct {
		name   string
		mutate func(t *testing.T, cfg, users, data string)
		want   string
	}{
		{"config 0664", func(t *testing.T, cfg, _, _ string) { chmod(t, cfg, 0o664) }, "0664"},
		{"config 0640", func(t *testing.T, cfg, _, _ string) { chmod(t, cfg, 0o640) }, "0640"},
		{"users 0664", func(t *testing.T, _, users, _ string) { chmod(t, users, 0o664) }, "0664"},
		{"data 0750", func(t *testing.T, _, _, data string) {
			if err := os.MkdirAll(data, 0o700); err != nil {
				t.Fatal(err)
			}
			chmod(t, data, 0o750)
		}, "0750"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			usersPath := writeTestUsers(t, dir)
			configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
			paths := testPaths(dir, configPath, usersPath)
			tc.mutate(t, paths.ConfigFile, paths.UsersFile, paths.DataDir)
			err := Run(context.Background(), Options{Paths: paths})
			if err == nil {
				t.Fatal("Run = nil, want an owner and mode refusal")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %q does not name the actual mode %s", err, tc.want)
			}
			if !strings.Contains(err.Error(), "mode 0600") && !strings.Contains(err.Error(), "mode 0700") {
				t.Errorf("error %q does not name the required mode", err)
			}
		})
	}
}

// TestRunStartErrors checks each start failure returns an error naming the item
// or file at fault.
func TestRunStartErrors(t *testing.T) {
	stubRelayMemory(t)
	t.Run("invalid address", func(t *testing.T) {
		requireUserLevel(t)
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  address: \"relay.example.test:0\"\n")
		err := Run(context.Background(), Options{Paths: testPaths(dir, configPath, usersPath)})
		if err == nil || !strings.Contains(err.Error(), "relay.address") {
			t.Fatalf("Run = %v, want an error naming relay.address", err)
		}
	})
	t.Run("missing configuration file", func(t *testing.T) {
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		err := Run(context.Background(), Options{Paths: testPaths(dir, filepath.Join(dir, "nope.yaml"), usersPath)})
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("Run = %v, want os.ErrNotExist", err)
		}
	})
	t.Run("invalid configuration", func(t *testing.T) {
		requireUserLevel(t)
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  address: \"relay.test:17444\"\n  bogus: 1\n")
		err := Run(context.Background(), Options{Paths: testPaths(dir, configPath, usersPath)})
		if err == nil || !strings.Contains(err.Error(), configPath) {
			t.Fatalf("Run = %v, want the configuration path", err)
		}
	})
	t.Run("missing users file", func(t *testing.T) {
		requireUserLevel(t)
		dir := t.TempDir()
		configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
		err := Run(context.Background(), Options{Paths: testPaths(dir, configPath, filepath.Join(dir, "nope-users.yaml"))})
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("Run = %v, want os.ErrNotExist", err)
		}
	})
	t.Run("invalid users file", func(t *testing.T) {
		requireUserLevel(t)
		dir := t.TempDir()
		configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
		usersPath := writeRelayFile(t, dir, "relay-users.yaml", "users: hello\n")
		err := Run(context.Background(), Options{Paths: testPaths(dir, configPath, usersPath)})
		if err == nil || !strings.Contains(err.Error(), usersPath) {
			t.Fatalf("Run = %v, want the users file path", err)
		}
	})
	t.Run("address in use", func(t *testing.T) {
		requireUserLevel(t)
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = listener.Close() }()
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", listener.Addr().String(), ""))
		err = Run(context.Background(), Options{Paths: testPaths(dir, configPath, usersPath)})
		if err == nil || !strings.Contains(err.Error(), "relay.listen") {
			t.Fatalf("Run = %v, want a relay.listen error", err)
		}
	})
}

// TestRunStartFailureClasses checks that each start failure carries the class
// its exit code is chosen from, and that another failure carries none of them.
func TestRunStartFailureClasses(t *testing.T) {
	requireUserLevel(t)
	stubRelayMemory(t)
	t.Run("invalid configuration", func(t *testing.T) {
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  address: \"relay.test:17444\"\n  bogus: 1\n")
		expectFailureClass(t, testPaths(dir, configPath, usersPath), ErrInvalidConfig)
	})
	t.Run("missing configuration file", func(t *testing.T) {
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		expectFailureClass(t, testPaths(dir, filepath.Join(dir, "nope.yaml"), usersPath), ErrInvalidConfig)
	})
	t.Run("invalid address", func(t *testing.T) {
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  address: \"relay.example.test:0\"\n")
		expectFailureClass(t, testPaths(dir, configPath, usersPath), ErrInvalidConfig)
	})
	t.Run("address in use", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = listener.Close() }()
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", listener.Addr().String(), ""))
		expectFailureClass(t, testPaths(dir, configPath, usersPath), ErrListenUnavailable)
	})
	t.Run("lock held", func(t *testing.T) {
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
		paths := testPaths(dir, configPath, usersPath)
		held, err := acquireRelayLock(paths.LockFile)
		if err != nil {
			t.Fatalf("acquire the lock: %v", err)
		}
		defer held.release()
		expectFailureClass(t, paths, ErrAlreadyRunning)
	})
	t.Run("missing data directory", func(t *testing.T) {
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := testDataDirConfig(t, dir, "off", filepath.Join(dir, "missing-data"))
		expectFailureClass(t, testPaths(dir, configPath, usersPath), ErrRuntimeDir)
	})
	t.Run("invalid users file", func(t *testing.T) {
		dir := t.TempDir()
		configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
		usersPath := writeRelayFile(t, dir, "relay-users.yaml", "users: hello\n")
		expectFailureClass(t, testPaths(dir, configPath, usersPath))
	})
}

// expectFailureClass runs Run at paths, checks it fails, and checks errors.Is
// reports exactly the given classes, if any.
func expectFailureClass(t *testing.T, paths Paths, want ...error) {
	t.Helper()
	err := Run(context.Background(), Options{Paths: paths, Logger: testRelayLog(io.Discard)})
	if err == nil {
		t.Fatal("Run = nil, want a startup error")
	}
	for _, class := range []error{ErrAlreadyRunning, ErrListenUnavailable, ErrInvalidConfig, ErrRuntimeDir} {
		if got := errors.Is(err, class); got != containsError(want, class) {
			t.Errorf("errors.Is(%v, %v) = %v, want %v", err, class, got, containsError(want, class))
		}
	}
}

func containsError(errs []error, target error) bool {
	for _, err := range errs {
		if err == target {
			return true
		}
	}
	return false
}

// TestRunStatusWriteFailure checks that a first status write into a missing
// directory fails the run, names the file, logs startup_failed once, and
// releases the listen address.
func TestRunStatusWriteFailure(t *testing.T) {
	requireUserLevel(t)
	stubRelayMemory(t)
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve an address: %v", err)
	}
	addr := probe.Addr().String()
	_ = probe.Close()

	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", addr, ""))
	paths := testPaths(dir, configPath, usersPath)
	paths.StatusFile = filepath.Join(dir, "missing", "relay-status.json")
	logs := new(syncBuffer)
	err = Run(context.Background(), Options{Paths: paths, Logger: slog.New(slog.NewJSONHandler(logs, nil))})
	if err == nil || !strings.Contains(err.Error(), paths.StatusFile) {
		t.Fatalf("Run = %v, want an error naming %s", err, paths.StatusFile)
	}
	if got := countLines(decodedLines([]byte(logs.String())), "startup_failed", nil); got != 1 {
		t.Errorf("startup_failed lines = %d, want 1:\n%s", got, logs.String())
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("net.Listen(%s) after Run returned: %v", addr, err)
	}
	_ = listener.Close()
}

// hasWarning reports whether the record carries a warning with code.
func hasWarning(warnings []Warning, code string) bool {
	for _, warning := range warnings {
		if warning.Code == code {
			return true
		}
	}
	return false
}

// contains reports whether list holds value.
func contains(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}
	return false
}

// chmod sets path's mode.
func chmod(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

// holdingRun is one Run in the holding state driven by a test.
type holdingRun struct {
	cancel context.CancelFunc
	errs   chan error
	done   chan struct{}
}

// startHoldingRun starts Run and waits for its status record at statusPath with
// ReadStatus. It fails the test when Run returns before writing the record.
func startHoldingRun(t *testing.T, opts Options, statusPath string) *holdingRun {
	t.Helper()
	return startHoldingRunRead(t, opts, statusPath, ReadStatus)
}

// startHoldingRunRead is startHoldingRun with the reader the test needs to see
// the record, such as ReadV1SystemStatus for a hold as root.
func startHoldingRunRead(t *testing.T, opts Options, statusPath string, read func(string) (Status, error)) *holdingRun {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	errs := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		errs <- Run(ctx, opts)
		close(done)
	}()
	h := &holdingRun{cancel: cancel, errs: errs, done: done}
	t.Cleanup(func() {
		cancel()
		<-done
	})

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := read(statusPath); err == nil {
			return h
		}
		select {
		case <-done:
			t.Fatalf("Run returned %v before writing the holding status record", <-errs)
		case <-time.After(10 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatalf("no holding status record at %s within 5s", statusPath)
		}
	}
}

// stop cancels the context and checks that Run returned nil.
func (h *holdingRun) stop(t *testing.T) {
	t.Helper()
	h.cancel()
	if err := <-h.errs; err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}
}

// warningMessage returns the message of the warning with code.
func warningMessage(warnings []Warning, code string) (string, bool) {
	for _, warning := range warnings {
		if warning.Code == code {
			return warning.Message, true
		}
	}
	return "", false
}

// TestRunHoldsWithoutAddress checks that a relay whose configuration sets no
// relay.address binds nothing, writes the holding record naming relay.address
// and the command that makes it serve, logs the warning once, and runs until
// its context ends and then removes the record.
func TestRunHoldsWithoutAddress(t *testing.T) {
	requireUserLevel(t)
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  tls: off\n  listen: \"127.0.0.1:0\"\n")
	paths := testPaths(dir, configPath, usersPath)
	logs := new(syncBuffer)

	h := startHoldingRun(t, Options{Paths: paths, Version: "0.9.0-test", Logger: testRelayLog(logs)}, paths.StatusFile)

	st, err := ReadStatus(paths.StatusFile)
	if err != nil {
		t.Fatalf("ReadStatus: %v", err)
	}
	if st.PID != os.Getpid() {
		t.Errorf("pid = %d, want %d", st.PID, os.Getpid())
	}
	if st.Version != "0.9.0-test" {
		t.Errorf("version = %q, want 0.9.0-test", st.Version)
	}
	if st.Level != "user" {
		t.Errorf("level = %q, want user", st.Level)
	}
	if len(st.ProtocolVersions) != 1 || st.ProtocolVersions[0] != 2 {
		t.Errorf("protocol_versions = %v, want [2]", st.ProtocolVersions)
	}
	if st.Listen != "" {
		t.Errorf("listen = %q, want empty: a holding relay binds nothing", st.Listen)
	}
	if st.StartedAt.IsZero() || st.UpdatedAt.IsZero() {
		t.Errorf("started_at, updated_at = %v, %v; want both set", st.StartedAt, st.UpdatedAt)
	}
	msg, ok := warningMessage(st.Warnings, "address_not_set")
	if !ok {
		t.Fatalf("warnings = %v, want address_not_set", st.Warnings)
	}
	for _, want := range []string{configPath, "relay serves nothing", "peers-relay install"} {
		if !strings.Contains(msg, want) {
			t.Errorf("warning %q does not name %q", msg, want)
		}
	}
	if strings.Contains(msg, "sudo ") {
		t.Errorf("the user-level warning names sudo: %q", msg)
	}

	waitFor(t, 5*time.Second, "the address_not_set warning line", func() bool {
		lines := decodedLines([]byte(logs.String()))
		return countLines(lines, "relay: warning", map[string]string{"code": "address_not_set"}) == 1
	})
	if got := countLines(decodedLines([]byte(logs.String())), "relay: warning", map[string]string{"code": "address_not_set"}); got != 1 {
		t.Errorf("address_not_set warning lines = %d, want 1", got)
	}

	// The holding record decodes into release 0.8.0's status type.
	data, err := os.ReadFile(paths.StatusFile)
	if err != nil {
		t.Fatal(err)
	}
	var old statusRelease080
	if err := json.Unmarshal(data, &old); err != nil {
		t.Fatalf("the holding record does not decode into release 0.8.0's type: %v", err)
	}
	if old.PID != st.PID || old.Level != st.Level || old.Version != st.Version {
		t.Errorf("release 0.8.0's type reads %+v, want pid %d level %q version %q", old, st.PID, st.Level, st.Version)
	}

	h.stop(t)
	if _, err := os.Stat(paths.StatusFile); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the status record survived an orderly stop: %v", err)
	}
}

// TestRunHoldsInvalidKeys checks that a file that sets no relay.address but
// holds keys the relay would refuse once the address is set still holds, and
// that the warning names each failing key and its reason and the command.
func TestRunHoldsInvalidKeys(t *testing.T) {
	requireUserLevel(t)
	cases := []struct {
		name string
		body string
		want []string
	}{
		{
			name: "cross-key rule",
			body: "relay:\n  max_connections: 100\n  max_unauthenticated: 200\n",
			want: []string{"relay.max_connections", "relay.max_unauthenticated", "must not exceed"},
		},
		{
			name: "value outside its rule",
			body: "relay:\n  max_connections: 0\n",
			want: []string{"relay.max_connections", "must be greater than 0"},
		},
		{
			name: "unknown key",
			body: "relay:\n  example: 1\n",
			want: []string{"relay.example", "unknown key"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			usersPath := writeTestUsers(t, dir)
			configPath := writeRelayFile(t, dir, "relay.yaml", tc.body)
			paths := testPaths(dir, configPath, usersPath)

			h := startHoldingRun(t, Options{Paths: paths, Version: "0.9.0-test"}, paths.StatusFile)
			st, err := ReadStatus(paths.StatusFile)
			if err != nil {
				t.Fatalf("ReadStatus: %v", err)
			}
			msg, ok := warningMessage(st.Warnings, "address_not_set")
			if !ok {
				t.Fatalf("warnings = %v, want address_not_set", st.Warnings)
			}
			for _, want := range tc.want {
				if !strings.Contains(msg, want) {
					t.Errorf("warning %q does not name %q", msg, want)
				}
			}
			if !strings.Contains(msg, "peers-relay install") {
				t.Errorf("warning %q does not name the command", msg)
			}
			h.stop(t)
		})
	}
}

// TestRunHoldsObsoleteKeys checks that a holding relay whose configuration sets
// an obsolete key lists it in obsolete_keys and carries the obsolete_keys
// warning beside address_not_set.
func TestRunHoldsObsoleteKeys(t *testing.T) {
	requireUserLevel(t)
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  tls_cert_file: /etc/peers/relay.crt\n")
	paths := testPaths(dir, configPath, usersPath)

	h := startHoldingRun(t, Options{Paths: paths, Version: "0.9.0-test"}, paths.StatusFile)
	st, err := ReadStatus(paths.StatusFile)
	if err != nil {
		t.Fatalf("ReadStatus: %v", err)
	}
	if len(st.ObsoleteKeys) != 1 || st.ObsoleteKeys[0] != "relay.tls_cert_file" {
		t.Errorf("obsolete_keys = %v, want [relay.tls_cert_file]", st.ObsoleteKeys)
	}
	if _, ok := warningMessage(st.Warnings, "obsolete_keys"); !ok {
		t.Errorf("warnings = %v, want obsolete_keys", st.Warnings)
	}
	if _, ok := warningMessage(st.Warnings, "address_not_set"); !ok {
		t.Errorf("warnings = %v, want address_not_set", st.Warnings)
	}
	h.stop(t)
}

// statusFileAtLogHook is a run-log sink that reads the status record each time
// a line containing marker is written, so a test can check that a line comes
// before the record carries what the line reports.
type statusFileAtLogHook struct {
	marker     string
	statusPath string

	mu       sync.Mutex
	buf      bytes.Buffer
	obsolete [][]string
	warnings [][]Warning
}

func (h *statusFileAtLogHook) Write(p []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if bytes.Contains(p, []byte(h.marker)) {
		var keys []string
		var ws []Warning
		if st, err := ReadStatus(h.statusPath); err == nil {
			keys = st.ObsoleteKeys
			ws = st.Warnings
		}
		h.obsolete = append(h.obsolete, append([]string(nil), keys...))
		h.warnings = append(h.warnings, append([]Warning(nil), ws...))
	}
	return h.buf.Write(p)
}

func (h *statusFileAtLogHook) statuses() [][]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([][]string(nil), h.obsolete...)
}

func (h *statusFileAtLogHook) warningsAt() [][]Warning {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([][]Warning(nil), h.warnings...)
}

// TestHoldingStartLogsObsoleteKeysBeforeRecording checks that the holding start
// writes the obsolete-key line before the status record carries the key, so a
// reader that sees the key finds its line.
func TestHoldingStartLogsObsoleteKeysBeforeRecording(t *testing.T) {
	requireUserLevel(t)
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  tls_cert_file: /etc/peers/relay.crt\n")
	paths := testPaths(dir, configPath, usersPath)
	hook := &statusFileAtLogHook{marker: "relay: configuration key no longer used and ignored", statusPath: paths.StatusFile}
	h := startHoldingRun(t, Options{Paths: paths, Version: "0.9.0-test", Logger: testRelayLog(hook)}, paths.StatusFile)

	waitFor(t, 5*time.Second, "the holding start's obsolete-key line", func() bool {
		return len(hook.statuses()) > 0
	})
	for _, keys := range hook.statuses() {
		if contains(keys, "relay.tls_cert_file") {
			t.Errorf("obsolete_keys already held the key when the holding start's line was written; the line must come first")
		}
	}
	h.stop(t)
}

// TestHoldingStartLogsAddressNotSetBeforeRecording checks that the holding start
// writes the address_not_set line before the status record carries the warning,
// so a reader that sees the warning finds its line.
func TestHoldingStartLogsAddressNotSetBeforeRecording(t *testing.T) {
	requireUserLevel(t)
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  tls: off\n  listen: \"127.0.0.1:0\"\n")
	paths := testPaths(dir, configPath, usersPath)
	hook := &statusFileAtLogHook{marker: "address_not_set", statusPath: paths.StatusFile}
	h := startHoldingRun(t, Options{Paths: paths, Version: "0.9.0-test", Logger: testRelayLog(hook)}, paths.StatusFile)

	waitFor(t, 5*time.Second, "the holding start's address_not_set line", func() bool {
		return len(hook.warningsAt()) > 0
	})
	for _, warnings := range hook.warningsAt() {
		if hasWarning(warnings, "address_not_set") {
			t.Errorf("the status record already held the address_not_set warning when the holding start's line was written; the line must come first")
		}
	}
	h.stop(t)
}

// TestRunRefusesUnparseable checks that a configuration file that does not
// parse refuses the start even without relay.address.
func TestRunRefusesUnparseable(t *testing.T) {
	cases := map[string]string{
		"an alias":      "relay:\n  tls: &t off\nlog:\n  level: *t\n",
		"two documents": "relay:\n  tls: off\n---\nrelay:\n  tls: on\n",
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			usersPath := writeTestUsers(t, dir)
			configPath := writeRelayFile(t, dir, "relay.yaml", body)
			err := Run(context.Background(), Options{Paths: testPaths(dir, configPath, usersPath)})
			if err == nil {
				t.Fatal("Run = nil, want a parse refusal")
			}
			if !strings.Contains(err.Error(), configPath) {
				t.Errorf("error %q does not name the configuration path", err)
			}
		})
	}
}

// TestRunRefusesInvalidKeysWithAddress checks that the invalid files of
// TestRunHoldsInvalidKeys refuse the start, naming the keys, once relay.address
// is set.
func TestRunRefusesInvalidKeysWithAddress(t *testing.T) {
	requireUserLevel(t)
	cases := []struct {
		name string
		body string
		want []string
	}{
		{
			name: "cross-key rule",
			body: "relay:\n  address: \"relay.test:17444\"\n  max_connections: 100\n  max_unauthenticated: 200\n",
			want: []string{"relay.max_connections", "relay.max_unauthenticated", "must not exceed"},
		},
		{
			name: "value outside its rule",
			body: "relay:\n  address: \"relay.test:17444\"\n  max_connections: 0\n",
			want: []string{"relay.max_connections", "must be greater than 0"},
		},
		{
			name: "unknown key",
			body: "relay:\n  address: \"relay.test:17444\"\n  example: 1\n",
			want: []string{"relay.example", "unknown key"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			usersPath := writeTestUsers(t, dir)
			configPath := writeRelayFile(t, dir, "relay.yaml", tc.body)
			err := Run(context.Background(), Options{Paths: testPaths(dir, configPath, usersPath)})
			if err == nil {
				t.Fatal("Run = nil, want a validation refusal")
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not name %q", err, want)
				}
			}
		})
	}
}

// TestRunHoldsUserFileModes checks that, without relay.address, a configuration
// file with group or other permission holds and its warning carries the check
// text beside any key that fails validation, while the same file with
// relay.address set refuses the start.
func TestRunHoldsUserFileModes(t *testing.T) {
	requireUserLevel(t)
	for _, mode := range []os.FileMode{0o644, 0o640} {
		t.Run("holds "+modeText(mode), func(t *testing.T) {
			dir := t.TempDir()
			usersPath := writeTestUsers(t, dir)
			configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  tls: off\n")
			chmod(t, configPath, mode)
			paths := testPaths(dir, configPath, usersPath)

			h := startHoldingRun(t, Options{Paths: paths, Version: "0.9.0-test"}, paths.StatusFile)
			st, err := ReadStatus(paths.StatusFile)
			if err != nil {
				t.Fatalf("ReadStatus: %v", err)
			}
			msg, ok := warningMessage(st.Warnings, "address_not_set")
			if !ok {
				t.Fatalf("warnings = %v, want address_not_set", st.Warnings)
			}
			for _, want := range []string{modeText(mode), "mode 0600", configPath} {
				if !strings.Contains(msg, want) {
					t.Errorf("warning %q does not name %q", msg, want)
				}
			}
			h.stop(t)
		})
	}

	t.Run("group mode beside a key error", func(t *testing.T) {
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  example: 1\n")
		chmod(t, configPath, 0o644)
		paths := testPaths(dir, configPath, usersPath)

		h := startHoldingRun(t, Options{Paths: paths, Version: "0.9.0-test"}, paths.StatusFile)
		st, err := ReadStatus(paths.StatusFile)
		if err != nil {
			t.Fatalf("ReadStatus: %v", err)
		}
		msg, ok := warningMessage(st.Warnings, "address_not_set")
		if !ok {
			t.Fatalf("warnings = %v, want address_not_set", st.Warnings)
		}
		for _, want := range []string{"relay.example", "0644", "mode 0600"} {
			if !strings.Contains(msg, want) {
				t.Errorf("warning %q does not name %q", msg, want)
			}
		}
		h.stop(t)
	})

	t.Run("refuses another account's file", func(t *testing.T) {
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  tls: off\n")
		previous := fileOwner
		fileOwner = asOwner(uint32(os.Geteuid()) + 1)
		t.Cleanup(func() { fileOwner = previous })
		err := Run(context.Background(), Options{Paths: testPaths(dir, configPath, usersPath)})
		if err == nil {
			t.Fatal("Run = nil, want an owner refusal")
		}
		if want := fmt.Sprint(os.Geteuid() + 1); !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name the actual owner %s", err, want)
		}
	})

	t.Run("refuses with relay.address set", func(t *testing.T) {
		for _, mode := range []os.FileMode{0o644, 0o640} {
			t.Run(modeText(mode), func(t *testing.T) {
				dir := t.TempDir()
				usersPath := writeTestUsers(t, dir)
				configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  address: \"relay.test:17444\"\n  tls: off\n  listen: \"127.0.0.1:0\"\n")
				chmod(t, configPath, mode)
				err := Run(context.Background(), Options{Paths: testPaths(dir, configPath, usersPath)})
				if err == nil {
					t.Fatal("Run = nil, want an owner and mode refusal")
				}
				for _, want := range []string{modeText(mode), "mode 0600"} {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("error %q does not name %q", err, want)
					}
				}
			})
		}
	})
}

// TestRunHoldsAsRoot checks that a run as effective user id 0 holds at the
// version 1 system paths under the test's root, accepts a root-owned
// configuration file whatever its group and mode, and refuses a file not owned
// by root and a symbolic link.
func TestRunHoldsAsRoot(t *testing.T) {
	// setRootSeams simulates effective user id 0, places the version 1 system
	// runtime directory under the test's root, and reports every file as owned
	// by ownerUID.
	setRootSeams := func(t *testing.T, ownerUID uint32) (Paths, string) {
		t.Helper()
		previousEuid := geteuid
		geteuid = func() int { return 0 }
		t.Cleanup(func() { geteuid = previousEuid })

		previousDir := v1SystemDirOverride
		v1SystemDirOverride = filepath.Join(t.TempDir(), "peers")
		t.Cleanup(func() { v1SystemDirOverride = previousDir })
		if err := os.MkdirAll(v1SystemDirOverride, 0o700); err != nil {
			t.Fatalf("create the version 1 runtime directory: %v", err)
		}

		previousOwner := fileOwner
		fileOwner = asOwner(ownerUID)
		t.Cleanup(func() { fileOwner = previousOwner })

		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  tls: off\n")
		return testPaths(dir, configPath, usersPath), configPath
	}

	t.Run("holds at the version 1 system paths", func(t *testing.T) {
		paths, _ := setRootSeams(t, 0)
		h := startHoldingRunRead(t, Options{Paths: paths, Version: "0.9.0-test"}, V1SystemStatusFile(), ReadV1SystemStatus)

		st, err := ReadV1SystemStatus(V1SystemStatusFile())
		if err != nil {
			t.Fatalf("ReadV1SystemStatus: %v", err)
		}
		if st.Level != "system" {
			t.Errorf("level = %q, want system", st.Level)
		}
		if st.PID != os.Getpid() {
			t.Errorf("pid = %d, want %d", st.PID, os.Getpid())
		}
		if _, err := os.Stat(paths.StatusFile); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the holding relay wrote the user-level status record: %v", err)
		}
		h.stop(t)
		if _, err := os.Stat(V1SystemStatusFile()); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the version 1 status record survived an orderly stop: %v", err)
		}
	})

	t.Run("holds a root-owned file and names the group and mode it would need", func(t *testing.T) {
		paths, configPath := setRootSeams(t, 0)
		chmod(t, configPath, 0o644)
		h := startHoldingRunRead(t, Options{Paths: paths, Version: "0.9.0-test"}, V1SystemStatusFile(), ReadV1SystemStatus)
		st, err := ReadV1SystemStatus(V1SystemStatusFile())
		if err != nil {
			t.Fatalf("ReadV1SystemStatus: %v", err)
		}
		msg, ok := warningMessage(st.Warnings, "address_not_set")
		if !ok {
			t.Fatalf("warnings = %v, want address_not_set", st.Warnings)
		}
		for _, want := range []string{"group", "peers-relay", "0640"} {
			if !strings.Contains(msg, want) {
				t.Errorf("warning %q does not name %q", msg, want)
			}
		}
		h.stop(t)
	})

	t.Run("refuses a file not owned by root", func(t *testing.T) {
		paths, _ := setRootSeams(t, 1000)
		err := Run(context.Background(), Options{Paths: paths})
		if err == nil {
			t.Fatal("Run = nil, want an owner refusal")
		}
		if !strings.Contains(err.Error(), "1000") {
			t.Errorf("error %q does not name the actual owner 1000", err)
		}
	})

	t.Run("refuses a symbolic link", func(t *testing.T) {
		paths, configPath := setRootSeams(t, 0)
		link := filepath.Join(filepath.Dir(configPath), "relay-link.yaml")
		if err := os.Symlink(configPath, link); err != nil {
			t.Fatal(err)
		}
		paths.ConfigFile = link
		err := Run(context.Background(), Options{Paths: paths})
		if err == nil || !strings.Contains(err.Error(), "symbolic link") {
			t.Fatalf("Run = %v, want a symbolic link refusal", err)
		}
	})
}

// writeUsageTestUsers writes a users and keys file holding alice's and bob's
// valid keys and returns its path.
func writeUsageTestUsers(t *testing.T, dir string) string {
	t.Helper()
	body := fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: "%s"
  bob:
    keys:
      - id: %s
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey), bobKeyID, relayusers.HashKey(bobKey))
	return writeRelayFile(t, dir, "relay-users.yaml", body)
}

// usageDataDir creates path with the mode the relay data directory must have.
func usageDataDir(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0o700); err != nil {
		t.Fatalf("create the data directory: %v", err)
	}
	if err := os.Chmod(path, 0o700); err != nil {
		t.Fatalf("set the data directory mode: %v", err)
	}
}

// usageWarning returns the warning with code, or nil.
func usageWarning(warnings []Warning, code string) *Warning {
	for i := range warnings {
		if warnings[i].Code == code {
			return &warnings[i]
		}
	}
	return nil
}

// forwardThroughRelay pairs alice's dial with target's registration and
// forwards payload over the relayed connection.
func forwardThroughRelay(t *testing.T, client *v2Client, listen, dialerKey, targetKey string, target *sseStream, targetPub ed25519.PublicKey, payload []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rid, err := relayaddr.ID(testCanonical, relayproto.Fingerprint(targetPub))
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}
	type dialAnswer struct {
		status int
		body   []byte
		err    error
	}
	dialCh := make(chan dialAnswer, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPost, client.base+relayproto.PathDials, strings.NewReader(`{"rendezvous_id":"`+rid+`","purpose":"link"}`))
		if err != nil {
			dialCh <- dialAnswer{err: err}
			return
		}
		req.Header.Set("Authorization", "Bearer "+dialerKey)
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.client.Do(req)
		if err != nil {
			dialCh <- dialAnswer{err: err}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		data, _ := io.ReadAll(resp.Body)
		dialCh <- dialAnswer{status: resp.StatusCode, body: data}
	}()

	name, data, err := target.next(t, 5*time.Second)
	if err != nil {
		t.Fatalf("read the target's dial event: %v", err)
	}
	if name != relayproto.EventDial {
		t.Fatalf("target event = %q, want %q", name, relayproto.EventDial)
	}
	event, err := relayproto.DecodeEvent(relayproto.EventDial, data)
	if err != nil {
		t.Fatalf("decode the dial event: %v", err)
	}
	notification := event.(relayproto.Dial)

	resp, acceptBody := client.request(http.MethodPost, relayproto.PathDials+"/"+notification.DialID+"/accept", targetKey, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("accept = %d: %s", resp.StatusCode, acceptBody)
	}
	accept, err := relayproto.DecodeAcceptResponse(acceptBody)
	if err != nil {
		t.Fatalf("decode the accept answer: %v", err)
	}

	answer := <-dialCh
	if answer.err != nil {
		t.Fatalf("dial: %v", answer.err)
	}
	if answer.status != http.StatusOK {
		t.Fatalf("dial = %d: %s", answer.status, answer.body)
	}
	dialed, err := relayproto.DecodeDialResponse(answer.body)
	if err != nil {
		t.Fatalf("decode the dial answer: %v", err)
	}

	// The engine answers the upgrade only once both data connections of a dial
	// have arrived, so open them concurrently.
	type openResult struct {
		conn *relaydatatest.Conn
		err  error
	}
	dialerCh := make(chan openResult, 1)
	targetCh := make(chan openResult, 1)
	go func() {
		conn, err := relaydatatest.Open(ctx, listen, dialed.Token)
		dialerCh <- openResult{conn, err}
	}()
	go func() {
		conn, err := relaydatatest.Open(ctx, listen, accept.Token)
		targetCh <- openResult{conn, err}
	}()
	dialer := <-dialerCh
	if dialer.err != nil {
		t.Fatalf("open the dialer's data connection: %v", dialer.err)
	}
	targetConn := <-targetCh
	if targetConn.err != nil {
		t.Fatalf("open the target's data connection: %v", targetConn.err)
	}
	t.Cleanup(func() {
		_ = dialer.conn.Close()
		_ = targetConn.conn.Close()
	})

	if err := dialer.conn.WriteBinary(payload); err != nil {
		t.Fatalf("write the payload: %v", err)
	}
	if err := targetConn.conn.ReadBinary(len(payload)); err != nil {
		t.Fatalf("read the payload: %v", err)
	}
}

// TestRunUsageStoreKeepsForwardedCounts checks that counts forwarded before a
// stop are there after a new run.
func TestRunUsageStoreKeepsForwardedCounts(t *testing.T) {
	dir := t.TempDir()
	usersPath := writeUsageTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)

	first := startTestRun(t, Options{Paths: paths})
	client := newV2Client(t, first.addr, "off")
	targetPub, targetPriv := testBrokerIdentity(t)
	target := client.register(bobKey, targetPub, targetPriv)
	expectRegistered(t, target)
	payload := bytes.Repeat([]byte("payload"), 512)
	forwardThroughRelay(t, client, first.addr, aliceKey, bobKey, target, targetPub, payload)
	first.stop(t)

	servers := make(chan *relayserver.Server, 1)
	second := startTestRun(t, Options{Paths: paths, onServer: func(s *relayserver.Server) { servers <- s }})
	server := <-servers
	waitFor(t, 5*time.Second, "the forwarded bytes to be loaded", func() bool {
		return server.Snapshot().BytesForwarded >= int64(len(payload))
	})
	second.stop(t)
}

// TestRunUsageStoreKeepsUserCounts checks that a relay user's bytes sent
// before a stop are counted for that user after a new run.
func TestRunUsageStoreKeepsUserCounts(t *testing.T) {
	dir := t.TempDir()
	usersPath := writeUsageTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)

	first := startTestRun(t, Options{Paths: paths})
	client := newV2Client(t, first.addr, "off")
	targetPub, targetPriv := testBrokerIdentity(t)
	target := client.register(bobKey, targetPub, targetPriv)
	expectRegistered(t, target)
	payload := bytes.Repeat([]byte("payload"), 512)
	forwardThroughRelay(t, client, first.addr, aliceKey, bobKey, target, targetPub, payload)
	first.stop(t)

	servers := make(chan *relayserver.Server, 1)
	second := startTestRun(t, Options{Paths: paths, onServer: func(s *relayserver.Server) { servers <- s }})
	server := <-servers
	waitFor(t, 5*time.Second, "alice's bytes sent to be loaded", func() bool {
		for _, u := range server.Snapshot().Usage {
			if u.User == "alice" {
				return u.BytesSent >= int64(len(payload))
			}
		}
		return false
	})
	second.stop(t)
}

// TestRunUsageStoreSavesReloadedUser checks that a relay user added by a users
// file reload is adopted, can send, and is in the usage file written at the
// stop.
func TestRunUsageStoreSavesReloadedUser(t *testing.T) {
	dir := t.TempDir()
	usersPath := writeUsageTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)

	run := startTestRun(t, Options{Paths: paths})
	client := newV2Client(t, run.addr, "off")

	body := fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: "%s"
  bob:
    keys:
      - id: %s
        hash: "%s"
  carol:
    keys:
      - id: %s
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey), bobKeyID, relayusers.HashKey(bobKey), carolKeyID, relayusers.HashKey(carolKey))
	if err := os.WriteFile(usersPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "the relay to adopt carol", func() bool {
		status, _ := client.me(carolKey)
		return status == 200
	})

	targetPub, targetPriv := testBrokerIdentity(t)
	target := client.register(bobKey, targetPub, targetPriv)
	expectRegistered(t, target)
	payload := bytes.Repeat([]byte("payload"), 256)
	forwardThroughRelay(t, client, run.addr, carolKey, bobKey, target, targetPub, payload)
	run.stop(t)

	saved := readUsageFile(filepath.Join(paths.DataDir, usageName))
	if !saved.existed {
		t.Fatalf("the usage file was not written at %s", filepath.Join(paths.DataDir, usageName))
	}
	carol, ok := saved.file.Users["carol"]
	if !ok || carol.BytesSent <= 0 {
		t.Fatalf("usage.json holds no carol with bytes sent over 0 (found=%v, users=%v)", ok, saved.file.Users)
	}
}

// TestRunUsageStoreRestoredWarning checks that a damaged usage.json does not
// refuse the start and gives the usage_restored warning naming the backup's
// saved_at.
func TestRunUsageStoreRestoredWarning(t *testing.T) {
	dir := t.TempDir()
	usersPath := writeUsageTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	usageDataDir(t, paths.DataDir)

	backup := usageExpectedSample()
	backup.SavedAt = time.Date(2026, 12, 5, 10, 15, 0, 0, time.UTC)
	current := usageExpectedSample()
	current.SavedAt = time.Date(2026, 12, 5, 11, 15, 0, 0, time.UTC)
	usageSaveSnapshot(t, paths.DataDir, backup)
	usageSaveSnapshot(t, paths.DataDir, current)
	usageWrite(t, paths.DataDir, usageName, "not JSON\n")

	run := startTestRun(t, Options{Paths: paths})
	st := readStatus(t, paths.StatusFile)
	warning := usageWarning(st.Warnings, "usage_restored")
	if warning == nil {
		t.Fatalf("warnings = %+v, want usage_restored", st.Warnings)
	}
	if !strings.Contains(warning.Message, "2026-12-05T10:15:00Z") {
		t.Errorf("usage_restored message does not name the backup's saved_at: %q", warning.Message)
	}
	run.stop(t)
}

// TestRunUsageStoreResetWarning checks that two damaged usage files do not
// refuse the start and give the usage_reset warning.
func TestRunUsageStoreResetWarning(t *testing.T) {
	dir := t.TempDir()
	usersPath := writeUsageTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	usageDataDir(t, paths.DataDir)

	usageSaveSnapshot(t, paths.DataDir, usageExpectedSample())
	usageSaveSnapshot(t, paths.DataDir, usageExpectedSample())
	usageWrite(t, paths.DataDir, usageName, "not JSON\n")
	usageWrite(t, paths.DataDir, usageBackupName, "not JSON\n")

	run := startTestRun(t, Options{Paths: paths})
	st := readStatus(t, paths.StatusFile)
	if usageWarning(st.Warnings, "usage_reset") == nil {
		t.Fatalf("warnings = %+v, want usage_reset", st.Warnings)
	}
	run.stop(t)
}

// TestMemoryCheckStartOrder checks that the check runs after the usage file is
// loaded and before the listener is bound: a start that fails to bind has
// already read the memory, and the unusable usage file was set aside by then.
func TestMemoryCheckStartOrder(t *testing.T) {
	requireUserLevel(t)
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	holder, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve an address: %v", err)
	}
	defer func() { _ = holder.Close() }()
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", holder.Addr().String(), ""))
	paths := testPaths(dir, configPath, usersPath)
	usageDataDir(t, paths.DataDir)
	usageWrite(t, paths.DataDir, usageName, "not JSON\n")

	var calls int
	var sawSetAside bool
	stub := &memoryStub{available: 1 << 30, source: "system"}
	stub.onRead = func() {
		calls++
		sawSetAside = len(usageSetAsideFiles(t, paths.DataDir)) > 0
	}
	stubMemory(t, stub)
	stubSoftLimit(t, &softLimitRecorder{})

	err = Run(context.Background(), Options{Paths: paths})
	if err == nil || !strings.Contains(err.Error(), "relay.listen") {
		t.Fatalf("Run = %v, want a relay.listen error", err)
	}
	if calls != 1 {
		t.Errorf("memory readings = %d, want 1 before the bind", calls)
	}
	if !sawSetAside {
		t.Error("the memory check ran before the unusable usage file was set aside; the usage file must be loaded first")
	}
	if _, statErr := os.Stat(paths.StatusFile); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("a status record was written although the bind failed: %v", statErr)
	}
}

// TestNeedsLowPortRemedy checks the condition of the low-port remedy: a user
// level, a port below 1024 and a permission error.
func TestNeedsLowPortRemedy(t *testing.T) {
	for _, tt := range []struct {
		name   string
		level  Level
		listen string
		err    error
		want   bool
	}{
		{"user level low port EACCES", LevelUser, "0.0.0.0:443", syscall.EACCES, true},
		{"user level low port EPERM", LevelUser, "0.0.0.0:80", syscall.EPERM, true},
		{"system level low port EACCES", LevelSystem, "0.0.0.0:443", syscall.EACCES, false},
		{"user level high port EACCES", LevelUser, "0.0.0.0:17444", syscall.EACCES, false},
		{"user level low port address in use", LevelUser, "0.0.0.0:443", syscall.EADDRINUSE, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := needsLowPortRemedy(tt.level, tt.listen, tt.err); got != tt.want {
				t.Fatalf("needsLowPortRemedy(%v, %q, %v) = %v, want %v", tt.level, tt.listen, tt.err, got, tt.want)
			}
		})
	}
}

// TestRunLowPortRemedy checks that a user-level bind failure below 1024 for
// lack of privilege adds the remedy, and another bind failure does not.
func TestRunLowPortRemedy(t *testing.T) {
	requireUserLevel(t)
	t.Run("EACCES below 1024", func(t *testing.T) {
		err := runWithBindError(t, "127.0.0.1:80", syscall.EACCES)
		if err == nil || !strings.Contains(err.Error(), lowPortRemedy) {
			t.Fatalf("Run = %v, want the low-port remedy", err)
		}
	})
	t.Run("address in use below 1024", func(t *testing.T) {
		err := runWithBindError(t, "127.0.0.1:80", syscall.EADDRINUSE)
		if err == nil || !strings.Contains(err.Error(), "relay.listen") {
			t.Fatalf("Run = %v, want a relay.listen error", err)
		}
		if strings.Contains(err.Error(), lowPortRemedy) {
			t.Fatalf("Run = %v, want no low-port remedy", err)
		}
	})
}

// runWithBindError runs the relay with listen and an injected bind error.
func runWithBindError(t *testing.T, listen string, bindErr error) error {
	t.Helper()
	stubRelayMemory(t)
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfigBody("relay.example.test:443", "off", listen, "update:\n  check: false\n"))
	previous := listenTCP
	listenTCP = func(network, address string) (net.Listener, error) {
		return nil, &net.OpError{Op: "listen", Net: network, Err: bindErr}
	}
	t.Cleanup(func() { listenTCP = previous })
	return Run(context.Background(), Options{Paths: testPaths(dir, configPath, usersPath)})
}

// TestRunRefusesRootWithAddress checks that a run as effective user id 0 with
// relay.address set refuses to serve, stating how to start the service and how
// to run it in the foreground as the relay account, and binds nothing.
func TestRunRefusesRootWithAddress(t *testing.T) {
	previousEuid := geteuid
	geteuid = func() int { return 0 }
	t.Cleanup(func() { geteuid = previousEuid })
	previousOwner := fileOwner
	fileOwner = asOwner(0)
	t.Cleanup(func() { fileOwner = previousOwner })

	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  address: \"relay.test:17444\"\n  tls: off\n  listen: \"127.0.0.1:0\"\n")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := Run(ctx, Options{Paths: testPaths(dir, configPath, usersPath)})
	user, _ := Account()
	want := fmt.Sprintf("a system-level relay runs as account %s; start the service with sudo peers-relay start, or run it in the foreground with sudo -u %s peers-relay run", user, user)
	if err == nil || err.Error() != want {
		t.Fatalf("Run = %v, want %q", err, want)
	}
	if _, statErr := os.Stat(testPaths(dir, configPath, usersPath).StatusFile); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("the refused run wrote a status record: %v", statErr)
	}
}

// TestCheckPathsSystemRules checks the rules a serving system-level relay
// applies: its two files owned by root with the relay group and mode 0640, and
// its data directory owned by the relay account with the relay group and mode
// 0700.
func TestCheckPathsSystemRules(t *testing.T) {
	previousLookup := lookupRelayAccountRule
	lookupRelayAccountRule = func() (uint32, uint32, error) { return 997, 998, nil }
	t.Cleanup(func() { lookupRelayAccountRule = previousLookup })

	fileRule, dirRule, err := systemRelayRules()
	if err != nil {
		t.Fatalf("systemRelayRules: %v", err)
	}
	user, group := Account()
	if fileRule.UID != 0 || fileRule.User != "root" || fileRule.GID != 998 || fileRule.Group != group || !fileRule.HasGroup {
		t.Errorf("file rule = %+v, want root:%s 0640 with the group", fileRule, group)
	}
	if dirRule.UID != 997 || dirRule.User != user || dirRule.GID != 998 || dirRule.Group != group || !dirRule.HasGroup {
		t.Errorf("directory rule = %+v, want %s:%s 0700 with the group", dirRule, user, group)
	}

	newPaths := func(t *testing.T) Paths {
		t.Helper()
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  tls: off\n")
		paths := testPaths(dir, configPath, usersPath)
		if err := os.MkdirAll(paths.DataDir, 0o700); err != nil {
			t.Fatal(err)
		}
		return paths
	}

	// fakeOwner reports the relay files as root:peers-relay 0640 and the data
	// directory as peers-relay:peers-relay 0700, replacing either when the
	// test gives it another value for the configuration file.
	fakeOwner := func(configUID, configGID uint32, configMode os.FileMode) func(os.FileInfo) (uint32, uint32, os.FileMode, error) {
		return func(info os.FileInfo) (uint32, uint32, os.FileMode, error) {
			if info.IsDir() {
				return 997, 998, 0o700, nil
			}
			if info.Name() == "relay.yaml" {
				return configUID, configGID, configMode, nil
			}
			return 0, 998, 0o640, nil
		}
	}
	setOwner := func(t *testing.T, owner func(os.FileInfo) (uint32, uint32, os.FileMode, error)) {
		t.Helper()
		previous := fileOwner
		fileOwner = owner
		t.Cleanup(func() { fileOwner = previous })
	}

	t.Run("accepts the required owners, group and modes", func(t *testing.T) {
		paths := newPaths(t)
		setOwner(t, fakeOwner(0, 998, 0o640))
		if err := checkPaths(fileRule, dirRule, paths, false); err != nil {
			t.Fatalf("checkPaths = %v, want nil", err)
		}
	})

	t.Run("refuses a file mode other than 0640", func(t *testing.T) {
		paths := newPaths(t)
		setOwner(t, fakeOwner(0, 998, 0o644))
		err := checkPaths(fileRule, dirRule, paths, false)
		if err == nil || !strings.Contains(err.Error(), "0640") || !strings.Contains(err.Error(), "peers-relay") {
			t.Fatalf("checkPaths = %v, want a refusal naming the group and mode 0640", err)
		}
	})

	t.Run("refuses a group-writable file mode 0660", func(t *testing.T) {
		paths := newPaths(t)
		setOwner(t, fakeOwner(0, 998, 0o660))
		err := checkPaths(fileRule, dirRule, paths, false)
		if err == nil || !strings.Contains(err.Error(), "0640") {
			t.Fatalf("checkPaths = %v, want a refusal naming mode 0640", err)
		}
	})

	t.Run("refuses a file group other than the relay group", func(t *testing.T) {
		paths := newPaths(t)
		setOwner(t, fakeOwner(0, 999, 0o640))
		err := checkPaths(fileRule, dirRule, paths, false)
		if err == nil || !strings.Contains(err.Error(), "peers-relay") {
			t.Fatalf("checkPaths = %v, want a refusal naming the relay group", err)
		}
	})

	t.Run("refuses a data directory not owned by the relay account", func(t *testing.T) {
		paths := newPaths(t)
		previous := fileOwner
		fileOwner = func(info os.FileInfo) (uint32, uint32, os.FileMode, error) {
			if info.IsDir() {
				return 0, 998, 0o700, nil
			}
			return 0, 998, 0o640, nil
		}
		t.Cleanup(func() { fileOwner = previous })
		err := checkPaths(fileRule, dirRule, paths, false)
		if err == nil || !strings.Contains(err.Error(), "peers-relay") {
			t.Fatalf("checkPaths = %v, want a refusal naming the relay account", err)
		}
	})
}

// TestStatusRecordOwner checks that a serving system-level relay's record must
// belong to the relay account, and a user-level record to the account reading
// it.
func TestStatusRecordOwner(t *testing.T) {
	previousLookup := lookupRelayAccountRule
	lookupRelayAccountRule = func() (uint32, uint32, error) { return 997, 998, nil }
	t.Cleanup(func() { lookupRelayAccountRule = previousLookup })

	systemStatus := PathsFor(LevelSystem, "", "").StatusFile
	if !isSystemStatusPath(systemStatus) {
		t.Errorf("%s is not the system status path", systemStatus)
	}
	user, _ := Account()
	uid, text, err := statusRecordOwner(systemStatus)
	if err != nil || uid != 997 || text != "the relay account "+user {
		t.Errorf("statusRecordOwner(system) = (%d, %q, %v), want (997, the relay account %s, nil)", uid, text, err, user)
	}

	userPath := filepath.Join(t.TempDir(), "relay-status.json")
	uid, _, err = statusRecordOwner(userPath)
	if err != nil || uid != uint32(os.Geteuid()) {
		t.Errorf("statusRecordOwner(user) = (%d, %v), want the reading account %d", uid, err, os.Geteuid())
	}

	t.Run("refuses a system record owned by another account", func(t *testing.T) {
		path := writeStatusRecord(t, `{"pid":7,"version":"0.9.0"}`)
		previousOwner := fileOwner
		fileOwner = asOwner(uint32(os.Geteuid()) + 1)
		t.Cleanup(func() { fileOwner = previousOwner })
		previous := statusRecordOwner
		statusRecordOwner = func(string) (uint32, string, error) {
			return uint32(os.Geteuid()), "the relay account peers-relay", nil
		}
		t.Cleanup(func() { statusRecordOwner = previous })

		_, err := ReadStatus(path)
		if err == nil || !strings.Contains(err.Error(), "the relay account peers-relay") {
			t.Fatalf("ReadStatus = %v, want a refusal naming the relay account", err)
		}
	})
}

// TestRunHoldsAsRelayAccount checks that a relay holding as the relay account,
// with relay.address unset, holds under the configured lock and status paths
// rather than the version 1 system paths, names the group and mode a 0644
// configuration would need once the address is set, and refuses a configuration
// file not owned by root.
func TestRunHoldsAsRelayAccount(t *testing.T) {
	const relayUID = 997
	previousEuid := geteuid
	geteuid = func() int { return relayUID }
	t.Cleanup(func() { geteuid = previousEuid })
	previousLookup := lookupRelayAccountRule
	lookupRelayAccountRule = func() (uint32, uint32, error) { return relayUID, 998, nil }
	t.Cleanup(func() { lookupRelayAccountRule = previousLookup })
	previousOwner := fileOwner
	fileOwner = func(info os.FileInfo) (uint32, uint32, os.FileMode, error) {
		uid, gid, mode, err := statOwner(info)
		if info.Name() == "relay.yaml" {
			return 0, gid, mode, err
		}
		return uid, gid, mode, err
	}
	t.Cleanup(func() { fileOwner = previousOwner })
	previousV1 := v1SystemDirOverride
	v1SystemDirOverride = filepath.Join(t.TempDir(), "peers")
	t.Cleanup(func() { v1SystemDirOverride = previousV1 })

	newPaths := func(t *testing.T, mode os.FileMode) Paths {
		t.Helper()
		dir := t.TempDir()
		paths := Paths{
			Level:      LevelSystem,
			ConfigFile: filepath.Join(dir, "relay.yaml"),
			UsersFile:  filepath.Join(dir, "relay-users.yaml"),
			DataDir:    filepath.Join(dir, "data"),
			LockFile:   filepath.Join(dir, "run", "relay.lock"),
			StatusFile: filepath.Join(dir, "run", "relay-status.json"),
		}
		if err := os.MkdirAll(filepath.Dir(paths.LockFile), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(paths.ConfigFile, []byte("relay:\n  tls: off\n"), mode); err != nil {
			t.Fatal(err)
		}
		return paths
	}

	t.Run("holds at the configured lock and status paths", func(t *testing.T) {
		paths := newPaths(t, 0o600)
		h := startHoldingRun(t, Options{Paths: paths, Version: "0.9.0-test"}, paths.StatusFile)
		_ = h
		st, err := ReadStatus(paths.StatusFile)
		if err != nil {
			t.Fatalf("ReadStatus: %v", err)
		}
		if st.Level != "system" {
			t.Errorf("the holding record names level %q, want system", st.Level)
		}
		if _, err := os.Stat(V1SystemStatusFile()); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("a hold as the relay account wrote the version 1 status record: %v", err)
		}
		h.stop(t)
	})

	t.Run("a 0644 configuration warns with the required group and mode", func(t *testing.T) {
		paths := newPaths(t, 0o644)
		h := startHoldingRun(t, Options{Paths: paths, Version: "0.9.0-test"}, paths.StatusFile)
		st, err := ReadStatus(paths.StatusFile)
		if err != nil {
			t.Fatalf("ReadStatus: %v", err)
		}
		msg, ok := warningMessage(st.Warnings, "address_not_set")
		if !ok {
			t.Fatalf("warnings = %v, want address_not_set", st.Warnings)
		}
		for _, want := range []string{"group", "peers-relay", "0640"} {
			if !strings.Contains(msg, want) {
				t.Errorf("warning %q does not name %q", msg, want)
			}
		}
		h.stop(t)
	})

	t.Run("an owner other than root refuses to start", func(t *testing.T) {
		paths := newPaths(t, 0o600)
		fileOwner = func(info os.FileInfo) (uint32, uint32, os.FileMode, error) {
			uid, gid, mode, err := statOwner(info)
			if info.Name() == "relay.yaml" {
				return 1000, gid, mode, err
			}
			return uid, gid, mode, err
		}
		err := Run(context.Background(), Options{Paths: paths})
		if err == nil || !strings.Contains(err.Error(), "1000") {
			t.Fatalf("Run = %v, want an owner refusal naming 1000", err)
		}
	})
}

// TestRunHoldsSystemAdoptedConfig checks the address_not_set warning of a
// system-level relay holding without relay.address. The configuration file the
// installation adopts, root's with mode 0600, and one that already satisfies
// the full rule, root with the relay group and mode 0640, carry no group or
// mode item. Another state names the file's owner, group and mode and the state
// to reach before the installation, root's with mode 0600, and not the relay
// group as one the operator must give the file.
func TestRunHoldsSystemAdoptedConfig(t *testing.T) {
	const relayUID, relayGID = 997, 998
	previousEuid := geteuid
	geteuid = func() int { return relayUID }
	t.Cleanup(func() { geteuid = previousEuid })

	// newHolding holds a system-level relay whose configuration file appears as
	// root's with fileGID and mode.
	newHolding := func(t *testing.T, mode os.FileMode, fileGID uint32, lookup func() (uint32, uint32, error)) (Paths, *holdingRun) {
		t.Helper()
		previousLookup := lookupRelayAccountRule
		lookupRelayAccountRule = lookup
		t.Cleanup(func() { lookupRelayAccountRule = previousLookup })
		previousOwner := fileOwner
		fileOwner = func(info os.FileInfo) (uint32, uint32, os.FileMode, error) {
			uid, gid, mode, err := statOwner(info)
			if info.Name() == "relay.yaml" {
				return 0, fileGID, mode, err
			}
			return uid, gid, mode, err
		}
		t.Cleanup(func() { fileOwner = previousOwner })

		dir := t.TempDir()
		paths := Paths{
			Level:      LevelSystem,
			ConfigFile: filepath.Join(dir, "relay.yaml"),
			UsersFile:  filepath.Join(dir, "relay-users.yaml"),
			DataDir:    filepath.Join(dir, "data"),
			LockFile:   filepath.Join(dir, "run", "relay.lock"),
			StatusFile: filepath.Join(dir, "run", "relay-status.json"),
		}
		if err := os.MkdirAll(filepath.Dir(paths.LockFile), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(paths.ConfigFile, []byte("relay:\n  tls: off\n"), mode); err != nil {
			t.Fatal(err)
		}
		// WriteFile applies the umask, so set the mode the case names.
		chmod(t, paths.ConfigFile, mode)
		return paths, startHoldingRun(t, Options{Paths: paths, Version: "0.9.0-test"}, paths.StatusFile)
	}

	readMessage := func(t *testing.T, paths Paths) string {
		t.Helper()
		st, err := ReadStatus(paths.StatusFile)
		if err != nil {
			t.Fatalf("ReadStatus: %v", err)
		}
		msg, ok := warningMessage(st.Warnings, "address_not_set")
		if !ok {
			t.Fatalf("warnings = %v, want address_not_set", st.Warnings)
		}
		return msg
	}

	noGroup := func() (uint32, uint32, error) { return 0, 0, errors.New("no relay group") }
	withGroup := func() (uint32, uint32, error) { return relayUID, relayGID, nil }

	t.Run("the installation's root 0600 file has no group or mode item", func(t *testing.T) {
		paths, h := newHolding(t, 0o600, 1000, noGroup)
		msg := readMessage(t, paths)
		for _, want := range []string{paths.ConfigFile, "peers-relay install"} {
			if !strings.Contains(msg, want) {
				t.Errorf("warning %q does not name %q", msg, want)
			}
		}
		if strings.Contains(msg, "the group or mode of") || strings.Contains(msg, "chown") {
			t.Errorf("warning %q names a group or mode item for a file the installation adopts", msg)
		}
		h.stop(t)
	})

	t.Run("a root file with the relay group and mode 0640 has no group or mode item", func(t *testing.T) {
		paths, h := newHolding(t, 0o640, relayGID, withGroup)
		msg := readMessage(t, paths)
		if strings.Contains(msg, "the group or mode of") || strings.Contains(msg, "chown") {
			t.Errorf("warning %q names a group or mode item for a file that satisfies the full rule", msg)
		}
		h.stop(t)
	})

	t.Run("another state names the reachable state, not a missing group", func(t *testing.T) {
		paths, h := newHolding(t, 0o644, 1000, noGroup)
		msg := readMessage(t, paths)
		for _, want := range []string{paths.ConfigFile, "root:1000", "mode 0644", "owner root and mode 0600", "run chown root "} {
			if !strings.Contains(msg, want) {
				t.Errorf("warning %q does not name %q", msg, want)
			}
		}
		for _, forbidden := range []string{"chown root:peers-relay", "needs owner root, group peers-relay"} {
			if strings.Contains(msg, forbidden) {
				t.Errorf("warning %q names the missing relay group as the group to give the file", msg)
			}
		}
		h.stop(t)
	})
}

// TestEnsureRuntimeDirDarwinCreates0700 checks that the relay creates a missing
// runtime directory on macOS with mode 0700.
func TestEnsureRuntimeDirDarwinCreates0700(t *testing.T) {
	previousGoos := goos
	goos = "darwin"
	t.Cleanup(func() { goos = previousGoos })

	dir := t.TempDir()
	runtimeDir := filepath.Join(dir, "data", "run")
	if err := ensureRuntimeDir(Paths{LockFile: filepath.Join(runtimeDir, "relay.lock")}); err != nil {
		t.Fatalf("ensureRuntimeDir: %v", err)
	}
	info, err := os.Stat(runtimeDir)
	if err != nil {
		t.Fatalf("the runtime directory was not created: %v", err)
	}
	if mode := info.Mode().Perm(); mode != 0o700 {
		t.Errorf("the runtime directory mode = %v, want 0700", mode)
	}
}

// TestRunDarwinCreatesTheRuntimeDirectory checks that a serving run on macOS
// reaches ensureRuntimeDir through startProgram: the lock's missing directory is
// created with 0700 before the lock is taken, and the run then fails on the
// users file content.
func TestRunDarwinCreatesTheRuntimeDirectory(t *testing.T) {
	const relayUID = 997
	previousEuid := geteuid
	geteuid = func() int { return relayUID }
	t.Cleanup(func() { geteuid = previousEuid })
	previousGoos := goos
	goos = "darwin"
	t.Cleanup(func() { goos = previousGoos })
	previousLookup := lookupRelayAccountRule
	lookupRelayAccountRule = func() (uint32, uint32, error) { return relayUID, 998, nil }
	t.Cleanup(func() { lookupRelayAccountRule = previousLookup })
	previousOwner := fileOwner
	fileOwner = func(info os.FileInfo) (uint32, uint32, os.FileMode, error) {
		_, _, _, err := statOwner(info)
		switch info.Name() {
		case "relay.yaml", "relay-users.yaml":
			return 0, 998, 0o640, err
		}
		return relayUID, 998, 0o700, err
	}
	t.Cleanup(func() { fileOwner = previousOwner })

	dir := t.TempDir()
	paths := Paths{
		Level:      LevelSystem,
		ConfigFile: filepath.Join(dir, "relay.yaml"),
		UsersFile:  filepath.Join(dir, "relay-users.yaml"),
		DataDir:    filepath.Join(dir, "data"),
		LockFile:   filepath.Join(dir, "data", "run", "relay.lock"),
		StatusFile: filepath.Join(dir, "data", "run", "relay-status.json"),
	}
	if err := os.MkdirAll(paths.DataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paths.ConfigFile, []byte("relay:\n  address: \"relay.test:17444\"\n  tls: off\n  listen: \"127.0.0.1:0\"\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paths.UsersFile, []byte("users: not-a-mapping\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	opts := Options{Paths: paths}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := Run(ctx, opts); err == nil {
		t.Fatal("Run = nil, want an invalid users file error")
	}
	info, err := os.Stat(filepath.Join(paths.DataDir, "run"))
	if err != nil {
		t.Fatalf("the runtime directory was not created: %v", err)
	}
	if mode := info.Mode().Perm(); mode != 0o700 {
		t.Errorf("the runtime directory mode = %v, want 0700", mode)
	}
}

// TestRunSystemCheckRefusesAsRelayAccount checks that a serving run as the relay
// account applies the system-level owner, group and mode checks and refuses a
// users file at mode 0644 before binding.
func TestRunSystemCheckRefusesAsRelayAccount(t *testing.T) {
	const relayUID = 997
	previousEuid := geteuid
	geteuid = func() int { return relayUID }
	t.Cleanup(func() { geteuid = previousEuid })
	previousLookup := lookupRelayAccountRule
	lookupRelayAccountRule = func() (uint32, uint32, error) { return relayUID, 998, nil }
	t.Cleanup(func() { lookupRelayAccountRule = previousLookup })
	previousOwner := fileOwner
	fileOwner = func(info os.FileInfo) (uint32, uint32, os.FileMode, error) {
		_, gid, mode, err := statOwner(info)
		switch info.Name() {
		case "relay.yaml":
			return 0, 998, 0o640, err
		case "relay-users.yaml":
			return 0, 998, 0o644, err
		}
		return 0, gid, mode, err
	}
	t.Cleanup(func() { fileOwner = previousOwner })

	dir := t.TempDir()
	paths := Paths{
		Level:      LevelSystem,
		ConfigFile: filepath.Join(dir, "relay.yaml"),
		UsersFile:  filepath.Join(dir, "relay-users.yaml"),
		DataDir:    filepath.Join(dir, "data"),
		LockFile:   filepath.Join(dir, "run", "relay.lock"),
		StatusFile: filepath.Join(dir, "run", "relay-status.json"),
	}
	if err := os.MkdirAll(filepath.Dir(paths.LockFile), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paths.ConfigFile, []byte("relay:\n  address: \"relay.test:17444\"\n  tls: off\n  listen: \"127.0.0.1:0\"\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paths.UsersFile, []byte("users: {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := Run(ctx, Options{Paths: paths})
	if err == nil || !strings.Contains(err.Error(), paths.UsersFile) || !strings.Contains(err.Error(), "0640") {
		t.Fatalf("Run = %v, want a refusal naming the users file and mode 0640", err)
	}
}

// testCanonical is the canonical relay address the test programs serve.
const testCanonical = "relay.test:17444"

// writeRelayFile writes content at dir/name with mode 0600 and returns the
// path.
func writeRelayFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

// relayConfigBody builds a configuration file body with the address, mode and
// listen address set, followed by extra.
func relayConfigBody(address, mode, listen, extra string) string {
	body := "relay:\n  address: \"" + address + "\"\n"
	if mode != "" {
		body += "  tls: \"" + mode + "\"\n"
	}
	if listen != "" {
		body += "  listen: \"" + listen + "\"\n"
	}
	return body + extra
}

// writeTestUsers writes a users and keys file with alice's valid key and
// carol's disabled key and returns its path.
func writeTestUsers(t *testing.T, dir string) string {
	t.Helper()
	body := fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: "%s"
  carol:
    disabled: true
    keys:
      - id: %s
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey), carolKeyID, relayusers.HashKey(carolKey))
	return writeRelayFile(t, dir, "relay-users.yaml", body)
}

// testPaths returns the paths of a user-level relay started for a test, with
// the lock, status and data files under dir.
func testPaths(dir, configPath, usersPath string) Paths {
	return Paths{
		Level:      LevelUser,
		ConfigFile: configPath,
		UsersFile:  usersPath,
		DataDir:    filepath.Join(dir, "relay-data"),
		LockFile:   filepath.Join(dir, "relay.lock"),
		StatusFile: filepath.Join(dir, "relay-status.json"),
	}
}

// startedRun is one Run execution in a test.
type startedRun struct {
	addr   string
	cancel context.CancelFunc
	errs   chan error
	done   chan struct{}
}

// requireUserLevel skips a test that runs a relay at the user level. Root has
// no user level of its own (ADR-level-from-account), and a serving relay
// refuses to run as root, so the user-level behavior can only be observed from
// an unprivileged account.
func requireUserLevel(t *testing.T) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("a run as root is the system level (ADR-level-from-account) and a serving relay refuses to run as root; this behavior is observable only at the user level, from an unprivileged account")
	}
}

// startTestRun starts Run and returns its address.
func startTestRun(t *testing.T, opts Options) *startedRun {
	t.Helper()
	requireUserLevel(t)
	stubRelayMemory(t)
	addrCh := make(chan string, 1)
	opts.onListen = func(addr string) { addrCh <- addr }
	ctx, cancel := context.WithCancel(context.Background())
	errs := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		errs <- Run(ctx, opts)
		close(done)
	}()

	select {
	case addr := <-addrCh:
		run := &startedRun{addr: addr, cancel: cancel, errs: errs, done: done}
		t.Cleanup(func() {
			cancel()
			<-done
		})
		return run
	case err := <-errs:
		cancel()
		t.Fatalf("Run returned %v before listening", err)
	}
	return nil
}

// stop cancels the context and checks that Run returned nil.
func (r *startedRun) stop(t *testing.T) {
	t.Helper()
	r.cancel()
	if err := <-r.errs; err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}
}

// v2Client is a Broker stand-in speaking relay protocol version 2.
type v2Client struct {
	t      *testing.T
	base   string
	client *http.Client
}

// newV2Client returns a client for a relay listening at listen in mode.
func newV2Client(t *testing.T, listen, mode string) *v2Client {
	t.Helper()
	scheme := "http"
	tlsConfig := &tls.Config{}
	if mode == string(relayserver.ModeSelfSigned) {
		scheme = "https"
		// The test trusts the generated certificate and offers the one ALPN the
		// relay serves.
		tlsConfig.InsecureSkipVerify = true
		tlsConfig.NextProtos = []string{"http/1.1"}
	}
	transport := &http.Transport{TLSClientConfig: tlsConfig, DisableKeepAlives: true}
	return &v2Client{
		t:      t,
		base:   scheme + "://" + listen,
		client: &http.Client{Transport: transport, Timeout: 5 * time.Second},
	}
}

// setKey sets the key the client presents.
func (c *v2Client) request(method, path, key string, body io.Reader) (*http.Response, []byte) {
	c.t.Helper()
	req, err := http.NewRequest(method, c.base+path, body)
	if err != nil {
		c.t.Fatalf("build %s %s: %v", method, path, err)
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.client.Do(req)
	if err != nil {
		c.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		c.t.Fatalf("read %s %s: %v", method, path, err)
	}
	return resp, data
}

// info returns GET /v2/info's answer.
func (c *v2Client) info() relayproto.InfoResponse {
	c.t.Helper()
	resp, data := c.request(http.MethodGet, relayproto.PathInfo, "", nil)
	if resp.StatusCode != http.StatusOK {
		c.t.Fatalf("GET %s = %d: %s", relayproto.PathInfo, resp.StatusCode, data)
	}
	info, err := relayproto.DecodeInfo(data)
	if err != nil {
		c.t.Fatalf("decode info: %v", err)
	}
	return info
}

// me returns GET /v2/me's status and, on success, its answer.
func (c *v2Client) me(key string) (int, relayproto.MeResponse) {
	c.t.Helper()
	resp, data := c.request(http.MethodGet, relayproto.PathMe, key, nil)
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, relayproto.MeResponse{}
	}
	value, err := relayproto.DecodeMe(data)
	if err != nil {
		c.t.Fatalf("decode me: %v", err)
	}
	return resp.StatusCode, value
}

// nonce returns a nonce issued to key.
func (c *v2Client) nonce(key string) string {
	c.t.Helper()
	resp, data := c.request(http.MethodPost, relayproto.PathNonces, key, nil)
	if resp.StatusCode != http.StatusCreated {
		c.t.Fatalf("POST %s = %d: %s", relayproto.PathNonces, resp.StatusCode, data)
	}
	var nonce relayproto.NonceResponse
	if err := json.Unmarshal(data, &nonce); err != nil {
		c.t.Fatalf("decode nonce: %v", err)
	}
	return nonce.Nonce
}

// sseStream reads a registration's event stream.
type sseStream struct {
	resp *http.Response
	br   *bufio.Reader
}

// next returns the next event's name and data, or an error when the stream
// ended.
func (s *sseStream) next(t *testing.T, timeout time.Duration) (string, []byte, error) {
	t.Helper()
	type result struct {
		name string
		data []byte
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		name, data, err := s.readEvent()
		ch <- result{name: name, data: data, err: err}
	}()
	select {
	case r := <-ch:
		return r.name, r.data, r.err
	case <-time.After(timeout):
		t.Fatalf("no stream event within %s", timeout)
		return "", nil, nil
	}
}

// readEvent reads one SSE event.
func (s *sseStream) readEvent() (string, []byte, error) {
	var name string
	var data []byte
	for {
		line, err := s.br.ReadString('\n')
		if err != nil {
			return "", nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if name != "" || data != nil {
				return name, data, nil
			}
			continue
		}
		switch {
		case strings.HasPrefix(line, "event: "):
			name = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			data = append(data, strings.TrimPrefix(line, "data: ")...)
		}
	}
}

// close ends the stream.
func (s *sseStream) close() { _ = s.resp.Body.Close() }

// register performs a registration for the identity key pair and returns its
// event stream. It fails the test when the registration is refused.
func (c *v2Client) register(key string, pub ed25519.PublicKey, priv ed25519.PrivateKey) *sseStream {
	c.t.Helper()
	nonce := c.nonce(key)
	nonceBytes, err := base64.RawURLEncoding.DecodeString(nonce)
	if err != nil {
		c.t.Fatalf("decode nonce: %v", err)
	}
	rendezvousID, err := relayaddr.ID(testCanonical, relayproto.Fingerprint(pub))
	if err != nil {
		c.t.Fatalf("derive rendezvous id: %v", err)
	}
	statement := relayproto.RegistrationStatement(nonceBytes, testCanonical, rendezvousID)
	body := relayproto.RegistrationRequest{
		PublicKey:    base64.RawURLEncoding.EncodeToString(pub),
		Address:      testCanonical,
		RendezvousID: rendezvousID,
		Nonce:        nonce,
		Signature:    base64.RawURLEncoding.EncodeToString(ed25519.Sign(priv, statement)),
	}
	payload, err := json.Marshal(body)
	if err != nil {
		c.t.Fatalf("encode registration: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, c.base+relayproto.PathRegistrations, bytes.NewReader(payload))
	if err != nil {
		c.t.Fatalf("build registration request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		c.t.Fatalf("POST registrations: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		c.t.Fatalf("POST registrations = %d: %s", resp.StatusCode, data)
	}
	stream := &sseStream{resp: resp, br: bufio.NewReader(resp.Body)}
	c.t.Cleanup(stream.close)
	return stream
}

// expectRegistered reads the first event of a stream and checks it is
// registered.
func expectRegistered(t *testing.T, stream *sseStream) {
	t.Helper()
	name, data, err := stream.next(t, 5*time.Second)
	if err != nil {
		t.Fatalf("read registration stream: %v (status %d, headers %v)", err, stream.resp.StatusCode, stream.resp.Header)
	}
	if name != relayproto.EventRegistered {
		t.Fatalf("first stream event = %q, want %q", name, relayproto.EventRegistered)
	}
	if _, err := relayproto.DecodeEvent(name, data); err != nil {
		t.Fatalf("decode registered event: %v", err)
	}
}

// testBrokerIdentity returns a fresh Broker identity key pair.
func testBrokerIdentity(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate Broker identity: %v", err)
	}
	return pub, priv
}

// waitFor polls cond until it holds or the timeout passes.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", timeout, what)
}

// syncBuffer is a bytes.Buffer safe for concurrent use.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// fakeRelayTicker is a ticker a test fires on command.
type fakeRelayTicker struct{ ch chan time.Time }

func (t fakeRelayTicker) C() <-chan time.Time { return t.ch }
func (t fakeRelayTicker) Stop()               {}

// testRelayLog returns a logger writing JSON lines to buf.
func testRelayLog(buf io.Writer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(buf, nil))
}

// TestLoadUsersCheckedReadsTheCheckedFile checks that the users and keys file is
// read from the descriptor whose owner was checked. The owner check renames
// another valid file, with one more key, over the path; a loader that reopens
// the path would adopt that file and authenticate its key.
func TestLoadUsersCheckedReadsTheCheckedFile(t *testing.T) {
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	original, err := os.ReadFile(usersPath)
	if err != nil {
		t.Fatal(err)
	}
	malloryKey := "prk_" + strings.Repeat("m", 52)
	replacement := writeRelayFile(t, dir, "replacement.yaml", fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: "%s"
  mallory:
    keys:
      - id: 4m2r7x9k
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey), relayusers.HashKey(malloryKey)))

	previous := fileOwner
	renamed := false
	fileOwner = func(info os.FileInfo) (uint32, uint32, os.FileMode, error) {
		if !renamed && info.Name() == filepath.Base(usersPath) {
			renamed = true
			if err := os.Rename(replacement, usersPath); err != nil {
				t.Fatalf("rename the replacement users file: %v", err)
			}
		}
		return previous(info)
	}
	t.Cleanup(func() { fileOwner = previous })

	f, err := loadUsersChecked(usersPath, fileRuleFor(LevelUser, os.Geteuid()))
	if err != nil {
		t.Fatalf("loadUsersChecked: %v", err)
	}
	if !renamed {
		t.Fatal("the owner check did not see the users file")
	}
	if want := relayusers.Digest(original); f.Digest != want {
		t.Errorf("users_digest = %q, want the digest of the checked file %q", f.Digest, want)
	}
	if _, ok := newRelayUserSource(f).Lookup(keyHash(malloryKey)); ok {
		t.Error("the key of the file renamed over the path authenticates; the file was reopened by path")
	}
}

// TestRunKeepsStatusRecordThroughShutdown checks that the status record stays
// while the engine shuts down and is gone when the lock is released.
func TestRunKeepsStatusRecordThroughShutdown(t *testing.T) {
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)

	previousAfter := afterShutdown
	t.Cleanup(func() { afterShutdown = previousAfter })
	var recordDuringShutdown, lockHeldDuringShutdown bool
	afterShutdown = func() {
		_, err := os.Stat(paths.StatusFile)
		recordDuringShutdown = err == nil
		lock, err := acquireRelayLock(paths.LockFile)
		if err == nil {
			lock.release()
			return
		}
		lockHeldDuringShutdown = true
	}

	var recordAtRelease error
	run := startTestRun(t, Options{
		Paths: paths,
		onProgram: func(p *program) {
			release := p.releaseLockFunc
			p.releaseLockFunc = func() {
				_, recordAtRelease = os.Stat(paths.StatusFile)
				release()
			}
		},
	})
	run.stop(t)

	if !recordDuringShutdown {
		t.Error("the status record was already gone after Shutdown; it must stay until the watchers stop")
	}
	if !lockHeldDuringShutdown {
		t.Error("the lock was already released after Shutdown")
	}
	if !errors.Is(recordAtRelease, os.ErrNotExist) {
		t.Errorf("the status record at lock release = %v, want it removed", recordAtRelease)
	}
}

// certLogHook records the program's certificate expiry each time a line about a
// generated certificate is written.
type certLogHook struct {
	mu    sync.Mutex
	prog  *program
	atLog []*time.Time
	buf   bytes.Buffer
}

func (h *certLogHook) setProgram(p *program) {
	h.mu.Lock()
	h.prog = p
	h.mu.Unlock()
}

func (h *certLogHook) Write(p []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.prog != nil && bytes.Contains(p, []byte("relay: self-signed certificate generated")) {
		h.atLog = append(h.atLog, h.prog.selfSignedNotAfter())
	}
	return h.buf.Write(p)
}

func (h *certLogHook) expiriesAtLog() []*time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*time.Time(nil), h.atLog...)
}

func (h *certLogHook) String() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.buf.String()
}

// TestCertificateCheckRenewsAndLogsBeforeRecording checks that the daily check
// replaces the pair, that a handshake afterwards presents the new one, that the
// generated line is written before the record carries the new expiry, and that
// a failed check logs an error and keeps the pair.
func TestCertificateCheckRenewsAndLogsBeforeRecording(t *testing.T) {
	tick := make(chan time.Time, 1)
	previousTicker, previousNow := newCertificateTicker, certificateCheckNow
	newCertificateTicker = func(time.Duration) relayTicker { return fakeRelayTicker{ch: tick} }
	certificateCheckNow = func() time.Time { return time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC) }
	t.Cleanup(func() { newCertificateTicker, certificateCheckNow = previousTicker, previousNow })

	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("self_signed", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	hook := new(certLogHook)
	run := startTestRun(t, Options{
		Paths:     paths,
		Version:   "0.9.0-test",
		Logger:    testRelayLog(hook),
		onProgram: hook.setProgram,
	})

	old := readStatus(t, paths.StatusFile).SelfSignedNotAfter
	if old == nil {
		t.Fatal("the status record names no self-signed expiry at start")
	}

	tick <- time.Now()
	waitFor(t, 5*time.Second, "the renewed expiry in the status record", func() bool {
		now := readStatusNoFail(paths.StatusFile).SelfSignedNotAfter
		return now != nil && !now.Equal(*old)
	})
	renewed := *readStatus(t, paths.StatusFile).SelfSignedNotAfter

	conn, err := tls.Dial("tcp", run.addr, &tls.Config{InsecureSkipVerify: true, NextProtos: []string{"http/1.1"}})
	if err != nil {
		t.Fatalf("dial the relay after the renewal: %v", err)
	}
	presented := conn.ConnectionState().PeerCertificates[0].NotAfter
	_ = conn.Close()
	if !presented.Equal(renewed) {
		t.Errorf("the handshake presents a certificate expiring %v, the record says %v", presented, renewed)
	}

	expiries := hook.expiriesAtLog()
	if len(expiries) == 0 {
		t.Fatalf("no generated line was written:\n%s", hook.String())
	}
	for _, at := range expiries {
		if at == nil || !at.Equal(*old) {
			t.Errorf("the generated line saw the record at %v, want the previous expiry %v", at, old)
		}
	}

	// A failed check logs an error and keeps the pair in use.
	tlsDir := filepath.Join(paths.DataDir, selfSignedDir)
	chmod(t, tlsDir, 0o500)
	t.Cleanup(func() { _ = os.Chmod(tlsDir, 0o700) })
	certificateCheckNow = func() time.Time { return time.Date(2110, 1, 1, 0, 0, 0, 0, time.UTC) }
	tick <- time.Now()
	waitFor(t, 5*time.Second, "the certificate check failure line", func() bool {
		return countLines(decodedLines([]byte(hook.String())), "relay: cannot check the self-signed certificate", nil) == 1
	})
	if got := readStatus(t, paths.StatusFile).SelfSignedNotAfter; got == nil || !got.Equal(renewed) {
		t.Errorf("a failed check changed the expiry to %v, want it kept at %v", got, renewed)
	}
	run.stop(t)
}

// captureStderr runs f with os.Stderr redirected to a pipe and returns what was
// written.
func captureStderr(t *testing.T, f func()) string {
	t.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = writer
	defer func() { os.Stderr = old }()
	f()
	_ = writer.Close()
	os.Stderr = old
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// TestRunNilLoggerStartupFailure checks that the default run log writes one
// runlog record with event startup_failed and the error's text.
func TestRunNilLoggerStartupFailure(t *testing.T) {
	requireUserLevel(t)
	stubRelayMemory(t)
	dir := t.TempDir()
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	usersPath := filepath.Join(dir, "bad-users.yaml")
	if err := os.WriteFile(usersPath, []byte("users: hello\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	paths := testPaths(dir, configPath, usersPath)

	var runErr error
	out := captureStderr(t, func() {
		runErr = Run(context.Background(), Options{Paths: paths})
	})
	if runErr == nil {
		t.Fatal("Run = nil, want an invalid users file error")
	}
	if !strings.Contains(out, `"event":"startup_failed"`) {
		t.Errorf("the run log has no startup_failed event: %s", out)
	}
	if !strings.Contains(out, `"error":`) || !strings.Contains(out, usersPath) {
		t.Errorf("the startup_failed record does not carry the error: %s", out)
	}
}

// TestRunLoggerGivenIgnoresRunLog checks that a given logger keeps writing to
// its own handler and engages no rotating writer even when PEERS_RUN_LOG names
// a file.
func TestRunLoggerGivenIgnoresRunLog(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "relay.log")
	if err := os.WriteFile(logPath, nil, 0o600); err != nil {
		t.Fatalf("write run log: %v", err)
	}
	t.Setenv("PEERS_RUN_LOG", logPath)

	var buf bytes.Buffer
	given := slog.New(slog.NewJSONHandler(&buf, nil))
	level := new(slog.LevelVar)
	level.Set(slog.LevelInfo)
	runLogger(given, level).Info("relay: check")
	if !strings.Contains(buf.String(), "relay: check") {
		t.Fatalf("the given logger did not receive the record: %q", buf.String())
	}
	if _, err := os.Stat(logPath + ".1"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a given logger created the generation %s.1", logPath)
	}
}

// relayRunLogChild marks the re-executed child of
// TestRunLoggerEngagesForNilLogger.
const relayRunLogChild = "PEERS_RUNLOG_RELAY_CHILD"

// TestRunLoggerEngagesForNilLogger checks in a subprocess, where descriptor 2
// is a file, that runLogger without a given logger engages the rotating writer:
// a file already at the cap rotates when its first record is written. The
// in-process test above only exercises the given-logger case, because go test
// gives the process a pipe as standard error.
func TestRunLoggerEngagesForNilLogger(t *testing.T) {
	if os.Getenv(relayRunLogChild) == "1" {
		level := new(slog.LevelVar)
		level.Set(slog.LevelInfo)
		runLogger(nil, level).Info("relay-run-log-child-probe")
		os.Exit(0)
	}

	logPath := filepath.Join(t.TempDir(), "relay.log")
	logFile, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o640)
	if err != nil {
		t.Fatalf("open run log: %v", err)
	}
	defer func() { _ = logFile.Close() }()
	// Start the child with the file already at the cap, so its first record
	// rotates the file launchd (here, the parent) created.
	if err := logFile.Truncate(10 << 20); err != nil {
		t.Fatalf("fill run log: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRunLoggerEngagesForNilLogger$")
	cmd.Env = append(relayChildRunLogEnvironment(), relayRunLogChild+"=1", "PEERS_RUN_LOG="+logPath)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Run(); err != nil {
		t.Fatalf("child with a nil logger failed: %v", err)
	}
	if _, err := os.Stat(logPath + ".1"); err != nil {
		t.Fatalf("the nil logger did not engage the rotating writer: stat %s.1: %v", logPath, err)
	}
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read %s: %v", logPath, err)
	}
	if !strings.Contains(string(data), "relay-run-log-child-probe") {
		t.Fatalf("the current file does not carry the child's record: %s", data)
	}
}

// relayChildRunLogEnvironment drops the run-log variables the parent may carry
// so the child sees only the ones the test sets.
func relayChildRunLogEnvironment() []string {
	var env []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "PEERS_RUN_LOG=") || strings.HasPrefix(kv, relayRunLogChild+"=") {
			continue
		}
		env = append(env, kv)
	}
	return env
}

// TestRunLoggerLevelGate checks that log.level filters the default run log as
// it filters a given one.
func TestRunLoggerLevelGate(t *testing.T) {
	write := func(level slog.Level) string {
		return captureStderr(t, func() {
			lv := new(slog.LevelVar)
			lv.Set(level)
			log := runLogger(nil, lv)
			log.Debug("a debug line")
			log.Info("an info line")
			log.Warn("a warn line")
		})
	}

	atInfo := write(slog.LevelInfo)
	if strings.Contains(atInfo, "a debug line") {
		t.Errorf("an info run log wrote a debug line: %s", atInfo)
	}
	for _, want := range []string{"an info line", "a warn line"} {
		if !strings.Contains(atInfo, want) {
			t.Errorf("an info run log did not write %q: %s", want, atInfo)
		}
	}

	atWarn := write(slog.LevelWarn)
	if strings.Contains(atWarn, "an info line") {
		t.Errorf("a warn run log wrote an info line: %s", atWarn)
	}
	if !strings.Contains(atWarn, "a warn line") {
		t.Errorf("a warn run log did not write the warn line: %s", atWarn)
	}
}

// TestRunAdoptionDropsRemovedUserCounts checks that adopting a users file that
// no longer holds a relay user drops that user's counters at the adoption, so
// adding the user back starts from zero while the users the file still holds
// keep theirs.
func TestRunAdoptionDropsRemovedUserCounts(t *testing.T) {
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, true)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{Paths: paths})
	client := newV2Client(t, run.addr, "off")

	// alice and bob are both targets, so each sends a payload and both hold
	// counters.
	alicePub, alicePriv := testBrokerIdentity(t)
	aliceTarget := client.register(aliceKey, alicePub, alicePriv)
	expectRegistered(t, aliceTarget)
	bobPub, bobPriv := testBrokerIdentity(t)
	bobTarget := client.register(bobKey, bobPub, bobPriv)
	expectRegistered(t, bobTarget)
	payload := bytes.Repeat([]byte("payload"), 256)
	forwardThroughRelay(t, client, run.addr, bobKey, aliceKey, aliceTarget, alicePub, payload)
	forwardThroughRelay(t, client, run.addr, aliceKey, bobKey, bobTarget, bobPub, payload)
	waitFor(t, 5*time.Second, "bob's and alice's bytes sent in the record", func() bool {
		var bob, alice bool
		for _, u := range readStatusNoFail(paths.StatusFile).Usage {
			if u.BytesSent < int64(len(payload)) {
				continue
			}
			switch u.User {
			case "bob":
				bob = true
			case "alice":
				alice = true
			}
		}
		return bob && alice
	})

	// Removing bob adopts a file that does not hold him; adding him back must
	// not return the counters the meter held for him.
	usersFileWith(t, dir, false)
	waitFor(t, 5*time.Second, "the relay to adopt the file without bob", func() bool {
		status, _ := client.me(bobKey)
		return status == 401 || status == 403
	})
	usersFileWith(t, dir, true)
	waitFor(t, 5*time.Second, "the relay to adopt the file with bob again", func() bool {
		status, _ := client.me(bobKey)
		return status == 200
	})
	waitFor(t, 5*time.Second, "bob's counters to start at zero again", func() bool {
		for _, u := range readStatusNoFail(paths.StatusFile).Usage {
			if u.User == "bob" {
				return u.BytesSent == 0
			}
		}
		return false
	})
	// alice stays through the adoption, so her bytes sent must still be at
	// least the payload she forwarded.
	aliceBytes := int64(-1)
	for _, u := range readStatusNoFail(paths.StatusFile).Usage {
		if u.User == "alice" {
			aliceBytes = u.BytesSent
		}
	}
	if aliceBytes < int64(len(payload)) {
		t.Fatalf("alice's bytes sent = %d after the adoption, want at least %d", aliceBytes, len(payload))
	}
	run.stop(t)
}

// testDataDirConfig writes a configuration file that names dir as the relay's
// data directory, in mode, and serves at a loopback port.
func testDataDirConfig(t *testing.T, dir, mode, name string) string {
	t.Helper()
	body := relayConfigBody(testCanonical, mode, "127.0.0.1:0", "  data_dir: "+name+"\nupdate:\n  check: false\n")
	return writeRelayFile(t, dir, "relay.yaml", body)
}

// TestDataDirNamedAtStart checks that a serving relay with relay.data_dir set
// keeps its dialer tag key, certificate and usage file in the named directory,
// leaves the default directory absent, and names the directory in its status
// record.
func TestDataDirNamedAtStart(t *testing.T) {
	stubRelayMemory(t)

	t.Run("the tag key and the certificate", func(t *testing.T) {
		requireUserLevel(t)
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		named := filepath.Join(dir, "named-data")
		if err := os.Mkdir(named, 0o700); err != nil {
			t.Fatal(err)
		}
		configPath := testDataDirConfig(t, dir, "self_signed", named)
		paths := testPaths(dir, configPath, usersPath)

		run := startTestRun(t, Options{Paths: paths, Version: "0.9.0-test"})
		waitFor(t, 5*time.Second, "the status record to name the data directory", func() bool {
			st, err := ReadStatus(paths.StatusFile)
			return err == nil && st.DataDir == named
		})
		for _, path := range []string{
			filepath.Join(named, tagKeyName),
			filepath.Join(named, selfSignedDir, certPEMName),
			filepath.Join(named, selfSignedDir, keyPEMName),
		} {
			if _, err := os.Stat(path); err != nil {
				t.Errorf("%s does not hold the relay's file: %v", path, err)
			}
		}
		if _, err := os.Stat(paths.DataDir); !os.IsNotExist(err) {
			t.Errorf("the default data directory %s exists, want the named one used instead: %v", paths.DataDir, err)
		}
		run.stop(t)
	})

	t.Run("the usage file", func(t *testing.T) {
		requireUserLevel(t)
		dir := t.TempDir()
		usersPath := writeUsageTestUsers(t, dir)
		named := filepath.Join(dir, "named-data")
		if err := os.Mkdir(named, 0o700); err != nil {
			t.Fatal(err)
		}
		configPath := testDataDirConfig(t, dir, "off", named)
		paths := testPaths(dir, configPath, usersPath)

		run := startTestRun(t, Options{Paths: paths})
		client := newV2Client(t, run.addr, "off")
		targetPub, targetPriv := testBrokerIdentity(t)
		target := client.register(bobKey, targetPub, targetPriv)
		expectRegistered(t, target)
		forwardThroughRelay(t, client, run.addr, aliceKey, bobKey, target, targetPub, bytes.Repeat([]byte("payload"), 512))
		run.stop(t)

		if _, err := os.Stat(filepath.Join(named, usageName)); err != nil {
			t.Errorf("the named directory does not hold the usage file: %v", err)
		}
		if _, err := os.Stat(paths.DataDir); !os.IsNotExist(err) {
			t.Errorf("the default data directory %s exists, want the named one used instead: %v", paths.DataDir, err)
		}
	})
}

// TestDataDirCertificateCheckRenewsInNamedDirectory checks that the daily
// certificate check with relay.data_dir set reads and writes the pair in the
// named directory rather than the default one, so a self-signed certificate is
// renewed where the relay keeps it and the default directory stays absent.
func TestDataDirCertificateCheckRenewsInNamedDirectory(t *testing.T) {
	requireUserLevel(t)
	tick := make(chan time.Time, 1)
	previousTicker, previousNow := newCertificateTicker, certificateCheckNow
	newCertificateTicker = func(time.Duration) relayTicker { return fakeRelayTicker{ch: tick} }
	certificateCheckNow = func() time.Time { return time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC) }
	t.Cleanup(func() { newCertificateTicker, certificateCheckNow = previousTicker, previousNow })

	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	named := filepath.Join(dir, "named-data")
	if err := os.Mkdir(named, 0o700); err != nil {
		t.Fatal(err)
	}
	configPath := testDataDirConfig(t, dir, "self_signed", named)
	paths := testPaths(dir, configPath, usersPath)

	run := startTestRun(t, Options{Paths: paths, Version: "0.9.0-test"})
	old := readStatus(t, paths.StatusFile).SelfSignedNotAfter
	if old == nil {
		t.Fatal("the status record names no self-signed expiry at start")
	}

	tick <- time.Now()
	waitFor(t, 5*time.Second, "the renewed certificate in the status record", func() bool {
		now := readStatusNoFail(paths.StatusFile).SelfSignedNotAfter
		return now != nil && !now.Equal(*old)
	})
	renewed := *readStatus(t, paths.StatusFile).SelfSignedNotAfter

	certData, err := os.ReadFile(filepath.Join(named, selfSignedDir, certPEMName))
	if err != nil {
		t.Fatalf("the named directory does not hold the certificate: %v", err)
	}
	cert, err := parseCertificatePEM(certData)
	if err != nil {
		t.Fatalf("parse the named directory's certificate: %v", err)
	}
	if !cert.NotAfter.Equal(renewed) {
		t.Errorf("the named directory's certificate expires %v, the status record says %v", cert.NotAfter, renewed)
	}
	if _, err := os.Stat(paths.DataDir); !os.IsNotExist(err) {
		t.Errorf("the default data directory %s exists, want the certificate kept in the named one: %v", paths.DataDir, err)
	}
	run.stop(t)
}

// TestDataDirMissingRefused checks that a missing directory relay.data_dir
// names stops the start with the text the plan states and is not created.
func TestDataDirMissingRefused(t *testing.T) {
	requireUserLevel(t)
	stubRelayMemory(t)
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	missing := filepath.Join(dir, "missing-data")
	configPath := testDataDirConfig(t, dir, "off", missing)
	paths := testPaths(dir, configPath, usersPath)

	err := Run(context.Background(), Options{Paths: paths, Logger: testRelayLog(io.Discard)})
	want := fmt.Sprintf("%s does not exist; relay.data_dir names it, and the user-level relay needs a directory there with owner %s, group %s and mode 0700",
		missing, strconv.Itoa(os.Geteuid()), strconv.Itoa(os.Getegid()))
	if err == nil || err.Error() != want {
		t.Fatalf("Run = %v, want %q", err, want)
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Errorf("the named directory exists after the refusal, want it left absent: %v", err)
	}
}

// TestDataDirUnsafeRefused checks that a symbolic link, a regular file and a
// directory of mode 0750 at relay.data_dir stop the start with the default
// data directory's refusals.
func TestDataDirUnsafeRefused(t *testing.T) {
	requireUserLevel(t)
	stubRelayMemory(t)
	rule := dirRuleFor(LevelUser, os.Geteuid())

	cases := []struct {
		name  string
		setup func(t *testing.T, dir string) string
		want  func(path string) string
	}{
		{
			name: "symbolic link",
			setup: func(t *testing.T, dir string) string {
				target := filepath.Join(dir, "target")
				if err := os.Mkdir(target, 0o700); err != nil {
					t.Fatal(err)
				}
				link := filepath.Join(dir, "link")
				if err := os.Symlink(target, link); err != nil {
					t.Fatal(err)
				}
				return link
			},
			want: func(path string) string { return dirSymlinkText(path, rule) },
		},
		{
			name: "dangling symbolic link",
			setup: func(t *testing.T, dir string) string {
				link := filepath.Join(dir, "dangling-link")
				if err := os.Symlink(filepath.Join(dir, "absent"), link); err != nil {
					t.Fatal(err)
				}
				return link
			},
			want: func(path string) string { return dirSymlinkText(path, rule) },
		},
		{
			name: "regular file",
			setup: func(t *testing.T, dir string) string {
				path := filepath.Join(dir, "file")
				if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
					t.Fatal(err)
				}
				return path
			},
			want: func(path string) string { return dirNotText(path, rule) },
		},
		{
			name: "mode 0750",
			setup: func(t *testing.T, dir string) string {
				path := filepath.Join(dir, "mode")
				if err := os.Mkdir(path, 0o750); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(path, 0o750); err != nil {
					t.Fatal(err)
				}
				return path
			},
			want: func(path string) string {
				info, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				uid, gid, mode, err := statOwner(info)
				if err != nil {
					t.Fatal(err)
				}
				return ownerModeText(path, uid, gid, mode, ruleOfDir(rule), 0o700)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			usersPath := writeTestUsers(t, dir)
			named := tc.setup(t, dir)
			configPath := testDataDirConfig(t, dir, "off", named)
			paths := testPaths(dir, configPath, usersPath)

			err := Run(context.Background(), Options{Paths: paths, Logger: testRelayLog(io.Discard)})
			if want := tc.want(named); err == nil || err.Error() != want {
				t.Fatalf("Run = %v, want %q", err, want)
			}
		})
	}
}

// TestDataDirSystemRule checks that a named directory at the system level is
// held to the relay account's group and mode through the seams, and that a
// missing one is refused naming the relay account and group.
func TestDataDirSystemRule(t *testing.T) {
	const relayUID = 997
	const relayGID = 998
	previousLookup := lookupRelayAccountRule
	lookupRelayAccountRule = func() (uint32, uint32, error) { return relayUID, relayGID, nil }
	t.Cleanup(func() { lookupRelayAccountRule = previousLookup })

	fileRule, dirRule, err := systemRelayRules()
	if err != nil {
		t.Fatalf("systemRelayRules: %v", err)
	}
	user, group := Account()

	newPaths := func(t *testing.T) Paths {
		t.Helper()
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  tls: off\n")
		paths := testPaths(dir, configPath, usersPath)
		paths.Level = LevelSystem
		return paths
	}
	fakeOwner := func(dirUID uint32, dirMode os.FileMode) func(os.FileInfo) (uint32, uint32, os.FileMode, error) {
		return func(info os.FileInfo) (uint32, uint32, os.FileMode, error) {
			if info.IsDir() {
				return dirUID, relayGID, dirMode, nil
			}
			return 0, relayGID, 0o640, nil
		}
	}
	setOwner := func(t *testing.T, owner func(os.FileInfo) (uint32, uint32, os.FileMode, error)) {
		t.Helper()
		previous := fileOwner
		fileOwner = owner
		t.Cleanup(func() { fileOwner = previous })
	}

	t.Run("accepts a named directory of the relay account, group and mode", func(t *testing.T) {
		paths := newPaths(t)
		named := filepath.Join(filepath.Dir(paths.DataDir), "named-data")
		if err := os.Mkdir(named, 0o700); err != nil {
			t.Fatal(err)
		}
		paths.DataDir = named
		setOwner(t, fakeOwner(relayUID, 0o700))
		if err := checkPaths(fileRule, dirRule, paths, true); err != nil {
			t.Fatalf("checkPaths = %v, want nil", err)
		}
	})

	t.Run("refuses a named directory of another account", func(t *testing.T) {
		paths := newPaths(t)
		named := filepath.Join(filepath.Dir(paths.DataDir), "named-data")
		if err := os.Mkdir(named, 0o700); err != nil {
			t.Fatal(err)
		}
		paths.DataDir = named
		setOwner(t, fakeOwner(relayUID+1, 0o700))
		err := checkPaths(fileRule, dirRule, paths, true)
		if err == nil || !strings.Contains(err.Error(), user) {
			t.Fatalf("checkPaths = %v, want a refusal naming the relay account %s", err, user)
		}
	})

	t.Run("refuses a missing named directory naming the account and group", func(t *testing.T) {
		paths := newPaths(t)
		missing := filepath.Join(filepath.Dir(paths.DataDir), "missing-data")
		paths.DataDir = missing
		setOwner(t, fakeOwner(relayUID, 0o700))
		err := checkPaths(fileRule, dirRule, paths, true)
		want := fmt.Sprintf("%s does not exist; relay.data_dir names it, and the system-level relay needs a directory there with owner %s, group %s and mode 0700", missing, user, group)
		if err == nil || err.Error() != want {
			t.Fatalf("checkPaths = %v, want %q", err, want)
		}
	})
}

// TestDataDirPendingRestart checks that a changed relay.data_dir is listed in
// pending_restart while the running relay keeps using its directory.
func TestDataDirPendingRestart(t *testing.T) {
	requireUserLevel(t)
	stubRelayMemory(t)
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	first := filepath.Join(dir, "data-one")
	second := filepath.Join(dir, "data-two")
	for _, path := range []string{first, second} {
		if err := os.Mkdir(path, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	configPath := testDataDirConfig(t, dir, "off", first)
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{Paths: paths})
	waitFor(t, 5*time.Second, "the first data directory in the status", func() bool {
		st, err := ReadStatus(paths.StatusFile)
		return err == nil && st.DataDir == first
	})

	body := relayConfigBody(testCanonical, "off", "127.0.0.1:0", "  data_dir: "+second+"\nupdate:\n  check: false\n")
	if err := os.WriteFile(configPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "relay.data_dir to appear in pending_restart", func() bool {
		st, err := ReadStatus(paths.StatusFile)
		return err == nil && contains(st.PendingRestart, "relay.data_dir")
	})
	st, err := ReadStatus(paths.StatusFile)
	if err != nil {
		t.Fatalf("ReadStatus: %v", err)
	}
	if st.DataDir != first {
		t.Errorf("data_dir = %q, want the running relay's directory %q", st.DataDir, first)
	}
	if _, err := os.Stat(filepath.Join(first, tagKeyName)); err != nil {
		t.Errorf("the running relay's directory lost its dialer tag key: %v", err)
	}
	entries, err := os.ReadDir(second)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("the next-start directory holds %v, want nothing written while the relay runs", entries)
	}
	run.stop(t)
}

// TestDataDirOmittedWhileHolding checks that a holding relay's status record
// carries no data_dir, because it uses no data directory.
func TestDataDirOmittedWhileHolding(t *testing.T) {
	requireUserLevel(t)
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	named := filepath.Join(dir, "named-data")
	configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  tls: off\n  data_dir: "+named+"\n")
	paths := testPaths(dir, configPath, usersPath)

	h := startHoldingRun(t, Options{Paths: paths, Version: "0.9.0-test"}, paths.StatusFile)
	st, err := ReadStatus(paths.StatusFile)
	if err != nil {
		t.Fatalf("ReadStatus: %v", err)
	}
	if st.DataDir != "" {
		t.Errorf("data_dir = %q, want none while holding", st.DataDir)
	}
	data, err := os.ReadFile(paths.StatusFile)
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatal(err)
	}
	if _, ok := raw["data_dir"]; ok {
		t.Error("the holding record writes data_dir, want the field omitted")
	}
	h.stop(t)
}
