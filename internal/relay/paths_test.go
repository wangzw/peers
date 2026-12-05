package relay

import (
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
		{"linux", "linux", "/run/peers"},
		{"darwin", "darwin", "/var/run/peers"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			goos = tc.goos
			want := Paths{
				Level:      LevelSystem,
				ConfigFile: "/etc/peers/relay.yaml",
				UsersFile:  "/etc/peers/relay-users.yaml",
				DataDir:    "/var/lib/peers/relay",
				LockFile:   filepath.Join(tc.runtimeDir, "relay.lock"),
				StatusFile: filepath.Join(tc.runtimeDir, "relay-status.json"),
			}
			if got := PathsFor(LevelSystem, "/home/alice", "/tmp/peers-0"); got != want {
				t.Errorf("PathsFor(LevelSystem, ...) on %s = %+v, want %+v", tc.goos, got, want)
			}
		})
	}
}
