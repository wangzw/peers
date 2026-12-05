package relay

import (
	"errors"
	"path/filepath"
	"testing"
)

// TestPathsForUserLevel checks that the user level places every file under
// home or runtimeDir.
func TestPathsForUserLevel(t *testing.T) {
	home := "/home/alice"
	runtimeDir := "/tmp/peers-1000"
	want := Paths{
		Level:      LevelUser,
		ConfigFile: "/home/alice/.peers/relay.yaml",
		UsersFile:  "/home/alice/.peers/relay-users.yaml",
		DataDir:    "/home/alice/.peers/relay",
		LockFile:   "/tmp/peers-1000/relay.lock",
		StatusFile: "/tmp/peers-1000/relay-status.json",
	}
	if got := PathsFor(LevelUser, home, runtimeDir); got != want {
		t.Errorf("PathsFor(LevelUser, %q, %q) = %+v, want %+v", home, runtimeDir, got, want)
	}
}

// TestV1SystemStatusFile checks that the version 1 system status record path
// follows the platform and, when a test sets the override, the test's root.
func TestV1SystemStatusFile(t *testing.T) {
	old := goos
	oldOverride := v1SystemDirOverride
	t.Cleanup(func() {
		goos = old
		v1SystemDirOverride = oldOverride
	})
	v1SystemDirOverride = ""

	cases := []struct {
		name string
		goos string
		want string
	}{
		{"linux", "linux", "/run/peers/relay-status.json"},
		{"darwin", "darwin", "/var/run/peers/relay-status.json"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			goos = tc.goos
			if got := V1SystemStatusFile(); got != tc.want {
				t.Errorf("V1SystemStatusFile() on %s = %q, want %q", tc.goos, got, tc.want)
			}
		})
	}

	t.Run("override", func(t *testing.T) {
		v1SystemDirOverride = "/tmp/root/peers"
		if got, want := V1SystemStatusFile(), "/tmp/root/peers/relay-status.json"; got != want {
			t.Errorf("V1SystemStatusFile() with the override = %q, want %q", got, want)
		}
	})
}

// TestPathsForSystemLevel checks that the system level uses the fixed system
// paths, ignores both arguments, and spells the runtime directory as Linux or
// macOS does.
func TestPathsForSystemLevel(t *testing.T) {
	old := goos
	t.Cleanup(func() { goos = old })

	cases := []struct {
		name       string
		goos       string
		runtimeDir string
	}{
		{"linux", "linux", "/run/peers-relay"},
		{"darwin", "darwin", "/var/lib/peers-relay/run"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			goos = tc.goos
			want := Paths{
				Level:      LevelSystem,
				ConfigFile: "/etc/peers/relay.yaml",
				UsersFile:  "/etc/peers/relay-users.yaml",
				DataDir:    "/var/lib/peers-relay",
				LockFile:   filepath.Join(tc.runtimeDir, "relay.lock"),
				StatusFile: filepath.Join(tc.runtimeDir, "relay-status.json"),
			}
			if got := PathsFor(LevelSystem, "/home/alice", "/tmp/peers-0"); got != want {
				t.Errorf("PathsFor(LevelSystem, ...) on %s = %+v, want %+v", tc.goos, got, want)
			}
		})
	}
}

// TestAccount checks the relay account and group names of both platforms.
func TestAccount(t *testing.T) {
	old := goos
	t.Cleanup(func() { goos = old })

	cases := []struct {
		goos        string
		user, group string
	}{
		{"linux", "peers-relay", "peers-relay"},
		{"darwin", "_peers-relay", "_peers-relay"},
	}
	for _, tc := range cases {
		t.Run(tc.goos, func(t *testing.T) {
			goos = tc.goos
			user, group := Account()
			if user != tc.user || group != tc.group {
				t.Errorf("Account() on %s = (%q, %q), want (%q, %q)", tc.goos, user, group, tc.user, tc.group)
			}
		})
	}
}

// TestLevelFor checks that root and the relay account select the system level,
// and every other account its user level.
func TestLevelFor(t *testing.T) {
	oldGoos := goos
	oldLookup := lookupAccount
	t.Cleanup(func() {
		goos = oldGoos
		lookupAccount = oldLookup
	})
	goos = "linux"

	const relayUID = 997

	t.Run("root is the system level", func(t *testing.T) {
		lookupAccount = func(string) (uint32, error) {
			t.Error("LevelFor looked up an account for root")
			return 0, nil
		}
		level, err := LevelFor(0)
		if err != nil || level != LevelSystem {
			t.Errorf("LevelFor(0) = (%v, %v), want (LevelSystem, nil)", level, err)
		}
	})

	t.Run("the relay account is the system level", func(t *testing.T) {
		var lookedUp string
		lookupAccount = func(name string) (uint32, error) {
			lookedUp = name
			return relayUID, nil
		}
		level, err := LevelFor(relayUID)
		if err != nil || level != LevelSystem {
			t.Errorf("LevelFor(%d) = (%v, %v), want (LevelSystem, nil)", relayUID, level, err)
		}
		if lookedUp != "peers-relay" {
			t.Errorf("LevelFor looked up %q, want the relay account", lookedUp)
		}
	})

	t.Run("another account is its user level", func(t *testing.T) {
		lookupAccount = func(string) (uint32, error) { return relayUID, nil }
		level, err := LevelFor(1000)
		if err != nil || level != LevelUser {
			t.Errorf("LevelFor(1000) = (%v, %v), want (LevelUser, nil)", level, err)
		}
	})

	t.Run("a missing relay account means the user level", func(t *testing.T) {
		lookupAccount = func(string) (uint32, error) { return 0, errAccountNotFound }
		level, err := LevelFor(1000)
		if err != nil || level != LevelUser {
			t.Errorf("LevelFor(1000) = (%v, %v), want (LevelUser, nil)", level, err)
		}
	})

	t.Run("a failed lookup is returned", func(t *testing.T) {
		boom := errors.New("account database unavailable")
		lookupAccount = func(string) (uint32, error) { return 0, boom }
		level, err := LevelFor(1000)
		if !errors.Is(err, boom) {
			t.Errorf("LevelFor(1000) error = %v, want %v", err, boom)
		}
		if level != LevelUser {
			t.Errorf("LevelFor(1000) level = %v, want LevelUser on failure", level)
		}
	})
}
