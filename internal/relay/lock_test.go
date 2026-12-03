package relay

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/runlog"
)

// startFailureLog returns a run-log logger writing to buf.
func startFailureLog(t *testing.T, buf *bytes.Buffer) *slog.Logger {
	t.Helper()
	return runlog.NewLogger(buf, new(slog.LevelVar))
}

// startupFailures counts the startup_failed records in buf and returns their
// error fields.
func startupFailures(t *testing.T, buf *bytes.Buffer) []string {
	t.Helper()
	var failures []string
	for _, line := range connLogDecode(t, buf) {
		if event, _ := line["event"].(string); event != "startup_failed" {
			continue
		}
		reason, _ := line["error"].(string)
		failures = append(failures, reason)
	}
	return failures
}

// TestRunLockIsExclusive checks that a second Run at the same paths fails on the
// lock, leaves the first serving, and that the lock can be taken again after
// Run returns.
func TestRunLockIsExclusive(t *testing.T) {
	dir := t.TempDir()
	_, certPath, keyPath := writeTestCertificate(t, dir)
	usersPath := writeTestUsers(t, dir)
	configPath := writeTestConfig(t, dir, "127.0.0.1:0", certPath, keyPath)
	paths := testPaths(dir, configPath, usersPath)

	var firstLog bytes.Buffer
	run := startTestRun(t, Options{Paths: paths, Logger: startFailureLog(t, &firstLog)})

	var secondLog bytes.Buffer
	err := Run(context.Background(), Options{Paths: paths, Logger: startFailureLog(t, &secondLog)})
	if err == nil || !strings.Contains(err.Error(), paths.LockFile) || !strings.Contains(err.Error(), "another relay") {
		t.Fatalf("second Run = %v, want an error naming %s and another relay", err, paths.LockFile)
	}
	failures := startupFailures(t, &secondLog)
	if len(failures) != 1 || failures[0] != err.Error() {
		t.Fatalf("startup_failed records = %v, want exactly %q", failures, err.Error())
	}

	pub, priv := testBrokerIdentity(t)
	leg := dialTestClient(t, run.addr)
	hello := testHello(relaypb.ProtocolVersion, aliceKey)
	hello.Request = &relaypb.ClientHello_Register{Register: registrationFor(t, leg, run.addr, pub, priv)}
	leg.sendHello(hello)
	expectRegistered(t, leg.readMessage())

	run.stop(t)

	lock, err := acquireRelayLock(paths.LockFile)
	if err != nil {
		t.Fatalf("acquire the lock after Run returned: %v", err)
	}
	lock.release()
}

// TestRunLockPrecedesUsersFile checks that a held lock is reported before an
// invalid users file is read.
func TestRunLockPrecedesUsersFile(t *testing.T) {
	dir := t.TempDir()
	_, certPath, keyPath := writeTestCertificate(t, dir)
	configPath := writeTestConfig(t, dir, "127.0.0.1:0", certPath, keyPath)
	paths := testPaths(dir, configPath, filepath.Join(dir, "invalid-users.yaml"))
	if err := os.WriteFile(paths.UsersFile, []byte("users: hello\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	held, err := acquireRelayLock(paths.LockFile)
	if err != nil {
		t.Fatalf("acquire the lock: %v", err)
	}
	defer held.release()

	var logs bytes.Buffer
	err = Run(context.Background(), Options{Paths: paths, Logger: startFailureLog(t, &logs)})
	if err == nil || !strings.Contains(err.Error(), paths.LockFile) {
		t.Fatalf("Run = %v, want the lock error, not the users file", err)
	}
	if failures := startupFailures(t, &logs); len(failures) != 1 || failures[0] != err.Error() {
		t.Fatalf("startup_failed records = %v, want exactly %q", failures, err.Error())
	}
}

// TestRunInvalidConfigDoesNotCreateLock checks that the configuration is read
// before the lock file is created.
func TestRunInvalidConfigDoesNotCreateLock(t *testing.T) {
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := filepath.Join(dir, "invalid.yaml")
	if err := os.WriteFile(configPath, []byte("bogus: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	paths := testPaths(dir, configPath, usersPath)

	var logs bytes.Buffer
	err := Run(context.Background(), Options{Paths: paths, Logger: startFailureLog(t, &logs)})
	if err == nil {
		t.Fatal("Run = nil, want an invalid configuration error")
	}
	if _, statErr := os.Stat(paths.LockFile); !errors.Is(statErr, fs.ErrNotExist) {
		t.Fatalf("the lock file was created before the configuration was validated: %v", statErr)
	}
}

// TestRunStartupFailureRecords checks that every start failure writes exactly
// one startup_failed record equal to the returned error, and a successful start
// writes none.
func TestRunStartupFailureRecords(t *testing.T) {
	t.Run("invalid configuration", func(t *testing.T) {
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := filepath.Join(dir, "invalid.yaml")
		if err := os.WriteFile(configPath, []byte("bogus: 1\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		expectStartupFailure(t, testPaths(dir, configPath, usersPath))
	})

	t.Run("certificate not named", func(t *testing.T) {
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := filepath.Join(dir, "no-cert.yaml")
		if err := os.WriteFile(configPath, []byte("relay:\n  listen: \"127.0.0.1:0\"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		expectStartupFailure(t, testPaths(dir, configPath, usersPath))
	})

	t.Run("certificate file missing", func(t *testing.T) {
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		_, _, keyPath := writeTestCertificate(t, dir)
		configPath := writeTestConfig(t, dir, "127.0.0.1:0", filepath.Join(dir, "nope.crt"), keyPath)
		expectStartupFailure(t, testPaths(dir, configPath, usersPath))
	})

	t.Run("key does not match", func(t *testing.T) {
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		_, certPath, _ := writeTestCertificate(t, dir)
		_, _, otherKey := writeTestCertificate(t, t.TempDir())
		configPath := writeTestConfig(t, dir, "127.0.0.1:0", certPath, otherKey)
		expectStartupFailure(t, testPaths(dir, configPath, usersPath))
	})

	t.Run("invalid users file", func(t *testing.T) {
		dir := t.TempDir()
		_, certPath, keyPath := writeTestCertificate(t, dir)
		configPath := writeTestConfig(t, dir, "127.0.0.1:0", certPath, keyPath)
		usersPath := filepath.Join(dir, "bad-users.yaml")
		if err := os.WriteFile(usersPath, []byte("users: hello\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		expectStartupFailure(t, testPaths(dir, configPath, usersPath))
	})

	t.Run("lock held", func(t *testing.T) {
		dir := t.TempDir()
		_, certPath, keyPath := writeTestCertificate(t, dir)
		usersPath := writeTestUsers(t, dir)
		configPath := writeTestConfig(t, dir, "127.0.0.1:0", certPath, keyPath)
		paths := testPaths(dir, configPath, usersPath)
		held, err := acquireRelayLock(paths.LockFile)
		if err != nil {
			t.Fatalf("acquire the lock: %v", err)
		}
		defer held.release()
		expectStartupFailure(t, paths)
	})

	t.Run("address in use", func(t *testing.T) {
		dir := t.TempDir()
		_, certPath, keyPath := writeTestCertificate(t, dir)
		usersPath := writeTestUsers(t, dir)
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = listener.Close() }()
		configPath := writeTestConfig(t, dir, listener.Addr().String(), certPath, keyPath)
		expectStartupFailure(t, testPaths(dir, configPath, usersPath))
	})

	t.Run("successful start writes none", func(t *testing.T) {
		dir := t.TempDir()
		_, certPath, keyPath := writeTestCertificate(t, dir)
		usersPath := writeTestUsers(t, dir)
		configPath := writeTestConfig(t, dir, "127.0.0.1:0", certPath, keyPath)
		var logs bytes.Buffer
		run := startTestRun(t, Options{Paths: testPaths(dir, configPath, usersPath), Logger: startFailureLog(t, &logs)})
		run.stop(t)
		if failures := startupFailures(t, &logs); len(failures) != 0 {
			t.Errorf("startup_failed records = %v, want none", failures)
		}
	})
}

// expectStartupFailure runs Run at paths, checks it fails, and checks exactly
// one startup_failed record carries the returned error's text.
func expectStartupFailure(t *testing.T, paths Paths) {
	t.Helper()
	var logs bytes.Buffer
	err := Run(context.Background(), Options{Paths: paths, Logger: startFailureLog(t, &logs)})
	if err == nil {
		t.Fatal("Run = nil, want a startup error")
	}
	failures := startupFailures(t, &logs)
	if len(failures) != 1 || failures[0] != err.Error() {
		t.Fatalf("startup_failed records = %v, want exactly %q", failures, err.Error())
	}
}
