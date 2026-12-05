package service

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/wangzw/peers/internal/config"
)

// TestCreateConfigModes checks the modes, content and result of CreateConfig
// at both levels, under a umask that would narrow them and under none.
//
// os.MkdirAll with 0700 yields 0700 under every umask, so the user-level
// directory cannot show that its mode is set explicitly; the system cases under
// umask 077 and 0 do, and the existing-directory cases show the explicit mode
// is not applied to a directory that was already there.
func TestCreateConfigModes(t *testing.T) {
	for _, umask := range []int{0o077, 0} {
		t.Run(fmt.Sprintf("umask %03o", umask), func(t *testing.T) {
			old := syscall.Umask(umask)
			t.Cleanup(func() { syscall.Umask(old) })

			t.Run("user", func(t *testing.T) {
				opts := baseOptions(t)
				opts.EUID = 1000

				res, err := CreateConfig(opts)
				if err != nil {
					t.Fatalf("CreateConfig: %v", err)
				}
				dir := filepath.Join(opts.Root, "home/alice/.peers")
				assertMode(t, dir, 0o700)
				path := filepath.Join(dir, "config.yaml")
				assertMode(t, path, 0o600)
				if got, want := mustReadFile(t, path), string(config.Template(config.ModeUser)); got != want {
					t.Errorf("config content = %q, want the user template", got)
				}
				if !res.ConfigNew {
					t.Error("ConfigNew = false, want true")
				}
				if res.ConfigPath != "/home/alice/.peers/config.yaml" {
					t.Errorf("ConfigPath = %q", res.ConfigPath)
				}

				again, err := CreateConfig(opts)
				if err != nil {
					t.Fatalf("CreateConfig again: %v", err)
				}
				if again.ConfigNew {
					t.Error("second call ConfigNew = true, want false")
				}
				if got := mustReadFile(t, path); got != string(config.Template(config.ModeUser)) {
					t.Error("the second call changed the configuration file")
				}
			})

			t.Run("system", func(t *testing.T) {
				opts := baseOptions(t)
				opts.Level = LevelSystem
				opts.EUID = 0
				opts.GroupGID = func(string) (int, bool, error) {
					t.Fatal("CreateConfig looked up the admin group")
					return 0, false, nil
				}
				opts.GroupMembers = func(string) ([]string, error) {
					t.Fatal("CreateConfig read the admin group members")
					return nil, nil
				}
				opts.PrimaryGroupAccounts = func(int) ([]string, error) {
					t.Fatal("CreateConfig read the admin group's primary accounts")
					return nil, nil
				}
				opts.Run = func(string, ...string) ([]byte, error) {
					t.Fatal("CreateConfig ran a command")
					return nil, nil
				}
				type chownCall struct {
					path     string
					uid, gid int
				}
				var chowns []chownCall
				opts.Chown = func(path string, uid, gid int) error {
					chowns = append(chowns, chownCall{path, uid, gid})
					return nil
				}
				var chmods []struct {
					path string
					mode fs.FileMode
				}
				opts.Chmod = func(path string, mode fs.FileMode) error {
					chmods = append(chmods, struct {
						path string
						mode fs.FileMode
					}{path, mode})
					return nil
				}

				res, err := CreateConfig(opts)
				if err != nil {
					t.Fatalf("CreateConfig: %v", err)
				}
				dir := filepath.Join(opts.Root, "etc/peers")
				assertMode(t, dir, 0o755)
				path := filepath.Join(dir, "config.yaml")
				if got, want := mustReadFile(t, path), string(config.Template(config.ModeSystem)); got != want {
					t.Errorf("config content = %q, want the system template", got)
				}
				if !res.ConfigNew {
					t.Error("ConfigNew = false, want true")
				}
				if res.ConfigPath != "/etc/peers/config.yaml" {
					t.Errorf("ConfigPath = %q", res.ConfigPath)
				}
				if res.AdminGroup != "" || res.AdminGroupCreated {
					t.Errorf("admin group = %q, created = %v, want none", res.AdminGroup, res.AdminGroupCreated)
				}
				if len(chowns) != 1 {
					t.Fatalf("chown calls = %d, want 1", len(chowns))
				}
				if got := chowns[0]; got.uid != 0 || got.gid != -1 {
					t.Errorf("chown(%q, %d, %d), want uid 0 and gid -1", got.path, got.uid, got.gid)
				}
				if len(chmods) != 1 {
					t.Fatalf("chmod calls = %d, want 1", len(chmods))
				}
				if got := chmods[0]; got.mode != 0o600 {
					t.Errorf("chmod(%q, %o), want %o", got.path, got.mode, 0o600)
				}
				if _, err := os.Lstat(filepath.Join(opts.Root, "var/lib/peers/admin-group")); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("CreateConfig wrote the admin group record: %v", err)
				}
			})

			t.Run("existing directory user", func(t *testing.T) {
				opts := baseOptions(t)
				opts.EUID = 1000
				dir := filepath.Join(opts.Root, "home/alice/.peers")
				createExistingDir(t, dir)
				uid, gid := ownerIDs(t, dir)
				var chmods, chowns []string
				recordModeChanges(&opts, &chmods, &chowns)

				res, err := CreateConfig(opts)
				if err != nil {
					t.Fatalf("CreateConfig: %v", err)
				}
				if !res.ConfigNew {
					t.Error("ConfigNew = false, want true")
				}
				assertMode(t, dir, 0o750)
				assertMode(t, filepath.Join(dir, "config.yaml"), 0o600)
				assertOwnerIDs(t, dir, uid, gid)
				assertUntouched(t, dir, chmods, chowns)
			})

			t.Run("existing directory system", func(t *testing.T) {
				opts := baseOptions(t)
				opts.Level = LevelSystem
				opts.EUID = 0
				opts.GroupGID = func(string) (int, bool, error) {
					t.Fatal("CreateConfig looked up the admin group")
					return 0, false, nil
				}
				opts.GroupMembers = func(string) ([]string, error) {
					t.Fatal("CreateConfig read the admin group members")
					return nil, nil
				}
				opts.PrimaryGroupAccounts = func(int) ([]string, error) {
					t.Fatal("CreateConfig read the admin group's primary accounts")
					return nil, nil
				}
				opts.Run = func(string, ...string) ([]byte, error) {
					t.Fatal("CreateConfig ran a command")
					return nil, nil
				}
				dir := filepath.Join(opts.Root, "etc/peers")
				createExistingDir(t, dir)
				uid, gid := ownerIDs(t, dir)
				var chmods, chowns []string
				recordModeChanges(&opts, &chmods, &chowns)

				res, err := CreateConfig(opts)
				if err != nil {
					t.Fatalf("CreateConfig: %v", err)
				}
				if !res.ConfigNew {
					t.Error("ConfigNew = false, want true")
				}
				assertMode(t, dir, 0o750)
				assertMode(t, filepath.Join(dir, "config.yaml"), 0o600)
				assertOwnerIDs(t, dir, uid, gid)
				assertUntouched(t, dir, chmods, chowns)
			})
		})
	}
}

// TestCreateConfigNamesItsOwnCommandInTheRootError checks that the root error
// names the helper command rather than a service subcommand that does not
// exist.
func TestCreateConfigNamesItsOwnCommandInTheRootError(t *testing.T) {
	cases := []struct {
		name  string
		level Level
		euid  int
		want  string
	}{
		{
			name:  "system",
			level: LevelSystem,
			euid:  1000,
			want:  "peers internal write-config at the system level must run as root; the effective user id is 1000",
		},
		{
			name:  "user",
			level: LevelUser,
			euid:  0,
			want:  "peers internal write-config at the user level must not run as root; the effective user id is 0",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.Level = tc.level
			opts.EUID = tc.euid

			_, err := CreateConfig(opts)
			if err == nil {
				t.Fatal("CreateConfig succeeded, want the root error")
			}
			if got := err.Error(); got != tc.want {
				t.Errorf("error = %q, want %q", got, tc.want)
			}
			path := rooted(opts, configFilePath(opts))
			if _, statErr := os.Stat(path); !errors.Is(statErr, fs.ErrNotExist) {
				t.Errorf("CreateConfig wrote %s before the root check", path)
			}
		})
	}
}

func createExistingDir(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatalf("create %s: %v", dir, err)
	}
	if err := os.Chmod(dir, 0o750); err != nil {
		t.Fatalf("chmod %s: %v", dir, err)
	}
}

func ownerIDs(t *testing.T, path string) (uint32, uint32) {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("no owner information for %s", path)
	}
	return st.Uid, st.Gid
}

func assertOwnerIDs(t *testing.T, path string, uid, gid uint32) {
	t.Helper()
	gotUID, gotGID := ownerIDs(t, path)
	if gotUID != uid || gotGID != gid {
		t.Errorf("%s owner = %d:%d, want %d:%d", path, gotUID, gotGID, uid, gid)
	}
}

func recordModeChanges(opts *Options, chmods, chowns *[]string) {
	opts.Chmod = func(path string, mode fs.FileMode) error {
		*chmods = append(*chmods, path)
		return os.Chmod(path, mode)
	}
	opts.Chown = func(path string, uid, gid int) error {
		*chowns = append(*chowns, path)
		return nil
	}
}

func assertUntouched(t *testing.T, dir string, chmods, chowns []string) {
	t.Helper()
	for _, path := range append(chmods, chowns...) {
		if path == dir {
			t.Errorf("CreateConfig changed the mode or owner of the existing directory %s", dir)
		}
	}
}
