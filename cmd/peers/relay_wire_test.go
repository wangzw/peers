package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/relay/relayusers"
)

// newRelayWireApp builds an app over a real users and keys file; only
// relayUsersFile is stubbed.
func newRelayWireApp(t *testing.T, lvl relay.Level, path string) (*app, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()

	d := realDeps("dev")
	d.relayUsersFile = func(int) (relay.Level, string, error) { return lvl, path, nil }
	// The key-issuing commands read the connection settings from a
	// configuration file inside the test's directory, never /etc/peers or the
	// home directory.
	configFile := filepath.Join(t.TempDir(), "relay.yaml")
	if err := os.WriteFile(configFile, []byte("relay:\n  address: hub.example.com:17444\n"), 0o600); err != nil {
		t.Fatalf("write the relay configuration: %v", err)
	}
	d.relayConnectSettings = func(int) (string, relay.ConnectSettings, error) {
		settings, err := relay.ReadConnectSettings(configFile)
		return configFile, settings, err
	}
	// The adoption wait reads a status record inside the test's directory that
	// never exists, so no wire test reads the real runtime directory.
	missingStatus := filepath.Join(t.TempDir(), "relay-status.json")
	d.relayStatusFile = func(int) (string, error) { return missingStatus, nil }
	d.relayWaitAdopted = relay.WaitAdopted
	// The user listing reads the status record and the usage file from a
	// temporary data directory, never the real one.
	dataDir := filepath.Join(t.TempDir(), "relay")
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		t.Fatalf("create the data directory: %v", err)
	}
	d.relayPaths = func(int) (relay.Paths, error) {
		return relay.Paths{Level: lvl, DataDir: dataDir, StatusFile: missingStatus}, nil
	}
	d.relayUsage = relay.UsageForListing
	stdout := new(bytes.Buffer)
	stderr := new(bytes.Buffer)
	return &app{
		stdin:   strings.NewReader(""),
		stdout:  stdout,
		stderr:  stderr,
		version: "dev",
		deps:    d,
	}, stdout, stderr
}

// TestRelayUsersFileForLevel checks the file the production relayUsersFile
// selects for each effective uid and its home-directory failures.
func TestRelayUsersFileForLevel(t *testing.T) {
	t.Run("system level reads no home directory", func(t *testing.T) {
		t.Setenv("HOME", "")

		lvl, path, err := realDeps("dev").relayUsersFile(0)
		if err != nil {
			t.Fatalf("relayUsersFile(0): %v", err)
		}
		if lvl != relay.LevelSystem {
			t.Errorf("level = %v, want %v", lvl, relay.LevelSystem)
		}
		if want := "/etc/peers/relay-users.yaml"; path != want {
			t.Errorf("path = %q, want %q", path, want)
		}
	})

	t.Run("user level under the home directory", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("HOME", home)

		lvl, path, err := realDeps("dev").relayUsersFile(1000)
		if err != nil {
			t.Fatalf("relayUsersFile(1000): %v", err)
		}
		if lvl != relay.LevelUser {
			t.Errorf("level = %v, want %v", lvl, relay.LevelUser)
		}
		if want := filepath.Join(home, ".peers", "relay-users.yaml"); path != want {
			t.Errorf("path = %q, want %q", path, want)
		}
	})

	t.Run("empty home", func(t *testing.T) {
		t.Setenv("HOME", "")

		_, _, err := realDeps("dev").relayUsersFile(1000)
		if err == nil || !strings.HasPrefix(err.Error(), "cannot determine the home directory: ") {
			t.Fatalf("relayUsersFile(1000) = %v, want a home-directory failure", err)
		}
	})

	t.Run("relative home", func(t *testing.T) {
		t.Setenv("HOME", "relative/home")

		_, _, err := realDeps("dev").relayUsersFile(1000)
		if err == nil || !strings.HasPrefix(err.Error(), "cannot determine the home directory: ") {
			t.Fatalf("relayUsersFile(1000) = %v, want a home-directory failure", err)
		}
	})
}

// TestRelayWireCommandsOnTheFile runs every relay command in turn on a real file
// at both levels, checking its output, the file's content and the key's
// disappearance from the file and the listings.
func TestRelayWireCommandsOnTheFile(t *testing.T) {
	for _, lvl := range []relay.Level{relay.LevelSystem, relay.LevelUser} {
		t.Run(relayLevelName(lvl), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "relay-users.yaml")
			if err := os.WriteFile(path, relayusers.Template(), 0o600); err != nil {
				t.Fatalf("write template: %v", err)
			}
			a, stdout, stderr := newRelayWireApp(t, lvl, path)
			location := fmt.Sprintf("the %s-level relay's users file %s", relayLevelName(lvl), path)
			noRelay := fmt.Sprintf("No %s-level relay is running; the change takes effect when the relay starts.\n", relayLevelName(lvl))
			run := func(args ...string) string {
				t.Helper()
				stdout.Reset()
				stderr.Reset()
				if code := a.run(context.Background(), args); code != exitOK {
					t.Fatalf("run(%q) = %d, want %d (stderr %q)", args, code, exitOK, stderr.String())
				}
				if stderr.Len() != 0 {
					t.Fatalf("run(%q) wrote stderr %q", args, stderr.String())
				}
				out := stdout.String()
				if !strings.Contains(out, location) {
					t.Fatalf("run(%q) output %q does not name %s", args, out, location)
				}
				return out
			}
			issue := func(args ...string) (id, key string) {
				t.Helper()
				lines := strings.Split(strings.TrimSuffix(run(args...), "\n"), "\n")
				if len(lines) < 2 {
					t.Fatalf("run(%q) wrote %d lines, want the first line and the key", args, len(lines))
				}
				fields := strings.Fields(lines[0])
				if len(fields) < 5 {
					t.Fatalf("run(%q) first line %q is too short", args, lines[0])
				}
				wantLast := "No " + relayLevelName(lvl) + "-level relay is running; the key takes effect when the relay starts."
				if last := lines[len(lines)-1]; last != wantLast {
					t.Fatalf("run(%q) last line = %q, want %q", args, last, wantLast)
				}
				return fields[4], lines[1]
			}

			if got, want := run("relay", "user", "add", "alice", "--note", "home lab"),
				"Created relay user alice in "+location+".\n"; got != want {
				t.Errorf("stdout = %q, want %q", got, want)
			}
			run("relay", "user", "add", "bob")

			key1ID, key1 := issue("relay", "key", "issue", "alice", "--note", "laptop")
			key2ID, key2 := issue("relay", "key", "issue", "alice")
			if key1 == key2 {
				t.Fatalf("both issued keys are %q, want distinct values", key1)
			}

			if data, err := os.ReadFile(path); err != nil {
				t.Fatalf("read users file: %v", err)
			} else {
				for _, key := range []string{key1, key2} {
					if bytes.Contains(data, []byte(key)) {
						t.Errorf("the users file holds the key %q", key)
					}
				}
			}

			users := run("relay", "user", "list")
			for _, key := range []string{key1, key2} {
				if strings.Contains(users, key) {
					t.Errorf("the user listing shows the key %q", key)
				}
			}
			alice := relayRow(users, "alice")
			if alice == "" {
				t.Fatalf("the user listing %q has no alice row", users)
			}
			if fields := strings.Fields(alice); len(fields) < 3 || fields[2] != "2" {
				t.Errorf("alice row = %q, want KEYS 2", alice)
			}
			if !strings.Contains(alice, "home lab") {
				t.Errorf("alice row = %q, want its note", alice)
			}
			if bob := relayRow(users, "bob"); bob == "" || !strings.Contains(bob, "0") {
				t.Errorf("bob row = %q, want it listed with no keys", bob)
			}

			keys := run("relay", "key", "list")
			for _, key := range []string{key1, key2} {
				if strings.Contains(keys, key) {
					t.Errorf("the key listing shows the key %q", key)
				}
			}
			if line := relayRow(keys, key1ID); !strings.Contains(line, "laptop") {
				t.Errorf("key %s row = %q, want its note", key1ID, line)
			}
			if line := relayRow(keys, key2ID); line == "" || strings.Contains(line, "laptop") {
				t.Errorf("key %s row = %q, want it listed without the other key's note", key2ID, line)
			}

			if got, want := run("relay", "user", "disable", "alice"),
				"Disabled relay user alice in "+location+".\n"+noRelay; got != want {
				t.Errorf("stdout = %q, want %q", got, want)
			}
			if got, want := run("relay", "user", "disable", "alice"),
				"Relay user alice is already disabled; "+location+" was not changed.\n"; got != want {
				t.Errorf("stdout = %q, want %q", got, want)
			}
			if got, want := run("relay", "user", "enable", "alice"),
				"Enabled relay user alice in "+location+".\n"+noRelay; got != want {
				t.Errorf("stdout = %q, want %q", got, want)
			}
			if got, want := run("relay", "key", "revoke", key2ID),
				"Revoked relay API key "+key2ID+" of relay user alice in "+location+".\n"+noRelay; got != want {
				t.Errorf("stdout = %q, want %q", got, want)
			}
			revokedKeys := run("relay", "key", "list")
			if line := relayRow(revokedKeys, key2ID); !strings.Contains(line, "revoked ") {
				t.Errorf("revoked key %s row = %q, want its revoked state", key2ID, line)
			}
			if line := relayRow(revokedKeys, key1ID); !strings.Contains(line, "active") {
				t.Errorf("active key %s row = %q, want its active state", key1ID, line)
			}
			if alice := relayRow(run("relay", "user", "list"), "alice"); alice == "" {
				t.Errorf("the user listing has no alice row after a revoke")
			} else if fields := strings.Fields(alice); len(fields) < 3 || fields[2] != "1" {
				t.Errorf("alice row = %q, want KEYS 1 after revoking one of two keys", alice)
			}
			if got, want := run("relay", "user", "remove", "alice"),
				"Removed relay user alice and its 2 relay API keys from "+location+".\n"+noRelay; got != want {
				t.Errorf("stdout = %q, want %q", got, want)
			}

			file, err := relayusers.Load(path)
			if err != nil {
				t.Fatalf("load users file: %v", err)
			}
			if len(file.Users) != 1 || file.Users[0].Name != "bob" || len(file.Users[0].Keys) != 0 {
				t.Errorf("users file holds %+v, want only bob with no keys", file.Users)
			}
		})
	}
}

// TestRelayWirePermissionDenied checks that each changing command refuses a file
// the account may not write and leaves it unchanged.
func TestRelayWirePermissionDenied(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can write a file whose mode denies it")
	}
	for _, lvl := range []relay.Level{relay.LevelSystem, relay.LevelUser} {
		t.Run(relayLevelName(lvl), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "relay-users.yaml")
			if err := os.WriteFile(path, relayusers.Template(), 0o600); err != nil {
				t.Fatalf("write template: %v", err)
			}
			if _, err := relayusers.AddUser(path, "alice", "home lab", nil); err != nil {
				t.Fatalf("add user: %v", err)
			}
			issued, err := relayusers.IssueKey(path, "alice", "", "")
			if err != nil {
				t.Fatalf("issue key: %v", err)
			}
			id := issued.ID
			if err := os.Chmod(path, 0o400); err != nil {
				t.Fatalf("chmod: %v", err)
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read users file: %v", err)
			}

			commands := []struct {
				path string
				args []string
			}{
				{"user add", []string{"relay", "user", "add", "carol"}},
				{"user disable", []string{"relay", "user", "disable", "alice"}},
				{"user enable", []string{"relay", "user", "enable", "alice"}},
				{"user remove", []string{"relay", "user", "remove", "alice"}},
				{"key issue", []string{"relay", "key", "issue", "alice"}},
				{"key revoke", []string{"relay", "key", "revoke", id}},
			}
			for _, tc := range commands {
				t.Run(tc.path, func(t *testing.T) {
					a, stdout, stderr := newRelayWireApp(t, lvl, path)
					if code := a.run(context.Background(), tc.args); code != exitFailure {
						t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, code, exitFailure, stderr.String())
					}
					want := "peers relay " + tc.path + ": cannot change " + path + ": permission denied\n"
					if got := stderr.String(); got != want {
						t.Errorf("stderr = %q, want %q", got, want)
					}
					if stdout.Len() != 0 {
						t.Errorf("stdout = %q, want empty", stdout.String())
					}
					after, err := os.ReadFile(path)
					if err != nil {
						t.Fatalf("read users file: %v", err)
					}
					if !bytes.Equal(before, after) {
						t.Errorf("the users file changed after %q", tc.path)
					}
				})
			}
		})
	}
}

// TestRelayWireMissingFile checks the not-installed text and its sudo prefix at
// the system level only.
func TestRelayWireMissingFile(t *testing.T) {
	for _, lvl := range []relay.Level{relay.LevelSystem, relay.LevelUser} {
		t.Run(relayLevelName(lvl), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "absent.yaml")
			a, stdout, stderr := newRelayWireApp(t, lvl, path)
			install := "peers service install --relay"
			if lvl == relay.LevelSystem {
				install = "sudo " + install
			}
			notInstalled := fmt.Sprintf("no %s-level relay is installed for this account: %s does not exist; install one with %s",
				relayLevelName(lvl), path, install)
			for _, tc := range []struct {
				path string
				args []string
			}{
				{"user add", []string{"relay", "user", "add", "alice"}},
				{"user list", []string{"relay", "user", "list"}},
			} {
				t.Run(tc.path, func(t *testing.T) {
					stdout.Reset()
					stderr.Reset()
					if code := a.run(context.Background(), tc.args); code != exitFailure {
						t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, code, exitFailure, stderr.String())
					}
					want := "peers relay " + tc.path + ": " + notInstalled + "\n"
					if got := stderr.String(); got != want {
						t.Errorf("stderr = %q, want %q", got, want)
					}
					if stdout.Len() != 0 {
						t.Errorf("stdout = %q, want empty", stdout.String())
					}
				})
			}
		})
	}
}

// TestRelayWireSymbolicLink checks that a changing command refuses a symbolic
// link to the users file.
func TestRelayWireSymbolicLink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "real.yaml")
	if err := os.WriteFile(target, relayusers.Template(), 0o600); err != nil {
		t.Fatalf("write target: %v", err)
	}
	link := filepath.Join(dir, "link.yaml")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	a, stdout, stderr := newRelayWireApp(t, relay.LevelUser, link)
	if code := a.run(context.Background(), []string{"relay", "user", "add", "alice"}); code != exitFailure {
		t.Fatalf("run(relay user add) = %d, want %d (stderr %q)", code, exitFailure, stderr.String())
	}
	want := "peers relay user add: cannot change " + link + ": the file is a symbolic link to " + target +
		"; peers relay replaces only a regular file\n"
	if got := stderr.String(); got != want {
		t.Errorf("stderr = %q, want %q", got, want)
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty", stdout.String())
	}
	if data, err := os.ReadFile(target); err != nil {
		t.Fatalf("read target: %v", err)
	} else if !bytes.Equal(data, relayusers.Template()) {
		t.Errorf("the target changed to %q", data)
	}
}

// TestRelayWireRevokeRefusesAKeyValue checks that revoking by a key's value
// fails without echoing it and leaves the users file unchanged.
func TestRelayWireRevokeRefusesAKeyValue(t *testing.T) {
	path := filepath.Join(t.TempDir(), "relay-users.yaml")
	if err := os.WriteFile(path, relayusers.Template(), 0o600); err != nil {
		t.Fatalf("write template: %v", err)
	}
	if _, err := relayusers.AddUser(path, "alice", "", nil); err != nil {
		t.Fatalf("add user: %v", err)
	}
	issued, err := relayusers.IssueKey(path, "alice", "", "")
	if err != nil {
		t.Fatalf("issue key: %v", err)
	}
	key := issued.Key
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read users file: %v", err)
	}

	a, stdout, stderr := newRelayWireApp(t, relay.LevelUser, path)
	if code := a.run(context.Background(), []string{"relay", "key", "revoke", key}); code != exitFailure {
		t.Fatalf("run(relay key revoke <key>) = %d, want %d (stderr %q)", code, exitFailure, stderr.String())
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty", stdout.String())
	}
	if got := stderr.String(); strings.Contains(got, key) || strings.Contains(got, strings.TrimPrefix(key, "prk_")) {
		t.Errorf("stderr %q repeats the key", got)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read users file: %v", err)
	}
	if !bytes.Equal(before, after) {
		t.Error("the users file changed after a key-valued revoke")
	}
}

// TestRelayWireRefusesAKeyValueAsUserName checks that every command taking a
// user name, given a key's value, exits 1 without echoing any of it and leaves
// the users file unchanged.
func TestRelayWireRefusesAKeyValueAsUserName(t *testing.T) {
	key := "prk_" + strings.Repeat("a", 52)
	body := strings.TrimPrefix(key, "prk_")
	commands := [][]string{
		{"relay", "user", "add", key},
		{"relay", "user", "disable", key},
		{"relay", "user", "enable", key},
		{"relay", "user", "remove", key},
		{"relay", "key", "issue", key},
		{"relay", "key", "list", key},
	}
	for _, args := range commands {
		t.Run(strings.Join(args[1:3], " "), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "relay-users.yaml")
			if err := os.WriteFile(path, relayusers.Template(), 0o600); err != nil {
				t.Fatalf("write template: %v", err)
			}
			if _, err := relayusers.AddUser(path, "alice", "", nil); err != nil {
				t.Fatalf("add user: %v", err)
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read users file: %v", err)
			}

			a, stdout, stderr := newRelayWireApp(t, relay.LevelUser, path)
			if code := a.run(context.Background(), args); code != exitFailure {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", args, code, exitFailure, stderr.String())
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if got := stderr.String(); strings.Contains(got, key) || strings.Contains(got, body) {
				t.Errorf("stderr %q repeats the key", got)
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read users file: %v", err)
			}
			if !bytes.Equal(before, after) {
				t.Error("the users file changed after a key-valued user name")
			}
		})
	}
}

// TestRelayWireUserListUsage runs the real peers relay user list over a users
// file and a saved usage file with no relay running, and checks the first line
// and the usage columns.
func TestRelayWireUserListUsage(t *testing.T) {
	for _, lvl := range []relay.Level{relay.LevelSystem, relay.LevelUser} {
		t.Run(relayLevelName(lvl), func(t *testing.T) {
			dir := t.TempDir()
			usersPath := filepath.Join(dir, "relay-users.yaml")
			if err := os.WriteFile(usersPath, relayusers.Template(), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := relayusers.AddUser(usersPath, "alice", "home lab", nil); err != nil {
				t.Fatal(err)
			}
			if _, err := relayusers.AddUser(usersPath, "bob", "", nil); err != nil {
				t.Fatal(err)
			}
			dataDir := filepath.Join(dir, "relay")
			if err := os.MkdirAll(dataDir, 0o700); err != nil {
				t.Fatal(err)
			}
			body := `{"format":1,"saved_at":"2026-12-05T10:15:00Z",` +
				`"relay":{"since":"2026-11-01T08:00:00Z","bytes_forwarded":98765432100,"relayed_connections_opened":4211},` +
				`"users":{"alice":{"since":"2026-11-01T08:00:00Z","bytes_sent":245760,"relayed_connections_opened":37,"throttled_ms":5120,"quota_used":0}}}`
			if err := os.WriteFile(filepath.Join(dataDir, "usage.json"), []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			statusPath := filepath.Join(dir, "relay-status.json")

			d := realDeps("dev")
			d.relayUsersFile = func(int) (relay.Level, string, error) { return lvl, usersPath, nil }
			d.relayStatusFile = func(int) (string, error) { return statusPath, nil }
			d.relayWaitAdopted = relay.WaitAdopted
			d.relayPaths = func(int) (relay.Paths, error) {
				return relay.Paths{Level: lvl, DataDir: dataDir, StatusFile: statusPath}, nil
			}
			// A system-level usage file must belong to the relay account, which a
			// host that never installed the relay service does not have.
			// internal/relay covers that owner rule, so at the system level this
			// test hands the command the listing the usage file describes.
			d.relayUsage = func(p relay.Paths) relay.UsageListing {
				if lvl == relay.LevelSystem {
					return relay.UsageListing{
						SavedAt: time.Date(2026, 12, 5, 10, 15, 0, 0, time.UTC),
						Users: map[string]relay.UserUsage{
							"alice": {User: "alice", BytesSent: 245760},
							"bob":   {User: "bob"},
						},
					}
				}
				return relay.UsageForListing(p)
			}
			stdout := new(bytes.Buffer)
			stderr := new(bytes.Buffer)
			a := &app{stdin: strings.NewReader(""), stdout: stdout, stderr: stderr, version: "dev", deps: d}

			if code := a.run(context.Background(), []string{"relay", "user", "list"}); code != exitOK {
				t.Fatalf("run(relay user list) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
			}
			want := "Relay users in the " + relayLevelName(lvl) + "-level relay's users file " + usersPath +
				" (the relay is not running; usage as saved at 2026-12-05T10:15:00Z):\n" +
				"  NAME   STATE    KEYS  REGISTRATIONS  CONNECTIONS  SENT     QUOTA  NOTE\n" +
				"  alice  enabled  0     -              -            240 KiB  -      home lab\n" +
				"  bob    enabled  0     -              -            0 B      -      -\n"
			if got := stdout.String(); got != want {
				t.Errorf("stdout = %q, want %q", got, want)
			}
			if stderr.Len() != 0 {
				t.Errorf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

func relayRow(out, cell string) string {
	for _, line := range strings.Split(out, "\n") {
		if fields := strings.Fields(line); len(fields) > 0 && fields[0] == cell {
			return line
		}
	}
	return ""
}
