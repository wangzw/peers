package relay

import (
	"path/filepath"
	"testing"
)

// TestPathsForUserLevel checks that a non-root euid selects the user level and
// places every file under home or runtimeDir.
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
	for _, euid := range []int{1, 1000, 65534} {
		if got := PathsFor(euid, home, runtimeDir); got != want {
			t.Errorf("PathsFor(%d, %q, %q) = %+v, want %+v", euid, home, runtimeDir, got, want)
		}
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
			if got := PathsFor(0, "/home/alice", "/tmp/peers-0"); got != want {
				t.Errorf("PathsFor(0, ...) on %s = %+v, want %+v", tc.goos, got, want)
			}
		})
	}
}
