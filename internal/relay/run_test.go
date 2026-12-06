package relay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/relayproto"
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
	t.Run("no address", func(t *testing.T) {
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  tls: off\n")
		err := Run(context.Background(), Options{Paths: testPaths(dir, configPath, usersPath)})
		want := fmt.Sprintf("relay.address is not set in %s; set it to the host:port Brokers use to reach this relay, then start the relay", configPath)
		if err == nil || err.Error() != want {
			t.Fatalf("Run = %v, want %q", err, want)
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
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := writeRelayFile(t, dir, "relay.yaml", "bogus: 1\n")
		err := Run(context.Background(), Options{Paths: testPaths(dir, configPath, usersPath)})
		if err == nil || !strings.Contains(err.Error(), configPath) {
			t.Fatalf("Run = %v, want the configuration path", err)
		}
	})
	t.Run("missing users file", func(t *testing.T) {
		dir := t.TempDir()
		configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
		err := Run(context.Background(), Options{Paths: testPaths(dir, configPath, filepath.Join(dir, "nope-users.yaml"))})
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("Run = %v, want os.ErrNotExist", err)
		}
	})
	t.Run("invalid users file", func(t *testing.T) {
		dir := t.TempDir()
		configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
		usersPath := writeRelayFile(t, dir, "relay-users.yaml", "users: hello\n")
		err := Run(context.Background(), Options{Paths: testPaths(dir, configPath, usersPath)})
		if err == nil || !strings.Contains(err.Error(), usersPath) {
			t.Fatalf("Run = %v, want the users file path", err)
		}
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
		err = Run(context.Background(), Options{Paths: testPaths(dir, configPath, usersPath)})
		if err == nil || !strings.Contains(err.Error(), "relay.listen") {
			t.Fatalf("Run = %v, want a relay.listen error", err)
		}
	})
}

// TestRunStatusWriteFailure checks that a first status write into a missing
// directory fails the run, names the file, logs startup_failed once, and
// releases the listen address.
func TestRunStatusWriteFailure(t *testing.T) {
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
