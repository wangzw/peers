package service

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const (
	chatSessionOne = "5f0c1f7e-9a1b-4c2d-8e3f-1a2b3c4d5e6f"
	chatSessionTwo = "7a1d2e3f-4b5c-6d7e-8f90-a1b2c3d4e5f6"
)

// writeChatTree lays out the chat storage of design-chat "Storage Layout"
// under home: the index lock, two sessions with their files, and a session
// left being created and one left being deleted. It returns every path it
// created below home.
func writeChatTree(t *testing.T, root, home string) []string {
	t.Helper()
	chatDir := filepath.Join(home, ".peers", "chat")
	sessionOne := filepath.Join(chatDir, chatSessionOne)
	sessionTwo := filepath.Join(chatDir, chatSessionTwo)
	creating := filepath.Join(chatDir, ".creating-"+chatSessionOne)
	deleting := filepath.Join(chatDir, ".deleting-"+chatSessionTwo)

	dirs := []string{
		filepath.Join(home, ".peers"),
		chatDir,
		sessionOne,
		sessionTwo,
		creating,
		deleting,
	}
	files := map[string]string{
		filepath.Join(chatDir, "index.lock"):      "",
		filepath.Join(sessionOne, "session.json"): `{"format":1,"id":"` + chatSessionOne + `","name":"one"}`,
		filepath.Join(sessionOne, "messages.jsonl"): `{"at":"2026-12-03T00:00:00.000Z","dir":"in","peer":"a@b","text":"hello"}` + "\n" +
			`{"at":"2026-12-03T00:00:01.000Z","dir":"out","peer":"b@a","text":"world","result":"sent"}` + "\n",
		filepath.Join(sessionOne, "run.lock"):       "",
		filepath.Join(sessionTwo, "session.json"):   `{"format":1,"id":"` + chatSessionTwo + `","name":"two"}`,
		filepath.Join(sessionTwo, "messages.jsonl"): `{"at":"2026-12-03T00:00:02.000Z","dir":"in","peer":"b@a","text":"hello"}` + "\n",
		filepath.Join(sessionTwo, "run.lock"):       "",
		filepath.Join(creating, "session.json"):     `{"format":1`,
		filepath.Join(deleting, "messages.jsonl"):   "",
	}
	for path, content := range files {
		writeFileUnder(t, root, path, content)
	}
	for _, dir := range dirs {
		if err := os.Chmod(filepath.Join(root, dir), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	paths := append([]string{}, dirs[1:]...)
	for path := range files {
		if err := os.Chmod(filepath.Join(root, path), 0o600); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, path)
	}
	return paths
}

// TestPurgeDataUserRemovesChatTree checks that a user-level purge, on Linux
// and macOS, removes the whole data directory including every chat session
// and returns it in removed.
func TestPurgeDataUserRemovesChatTree(t *testing.T) {
	cases := []struct {
		name string
		goos string
		home string
	}{
		{name: "linux", goos: "linux", home: "/home/alice"},
		{name: "darwin", goos: "darwin", home: "/Users/alice"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.GOOS = tc.goos
			opts.Home = tc.home

			paths := writeChatTree(t, opts.Root, tc.home)

			removed, err := PurgeData(opts)
			if err != nil {
				t.Fatalf("PurgeData: %v", err)
			}
			dataDir := filepath.Join(tc.home, ".peers")
			if want := []string{dataDir}; !slices.Equal(removed, want) {
				t.Errorf("removed = %q, want %q", removed, want)
			}
			requireGone(t, opts, append([]string{dataDir}, paths...))
		})
	}
}

// TestPurgeDataRemovesTheLinkWhenTheDataDirectoryIsASymlink checks that a
// symbolic link at the data directory is removed by itself and the target is
// kept and named.
func TestPurgeDataRemovesTheLinkWhenTheDataDirectoryIsASymlink(t *testing.T) {
	opts := baseOptions(t)
	target := filepath.Join(opts.Root, "/srv/data/.peers")
	if err := os.MkdirAll(target, 0o700); err != nil {
		t.Fatal(err)
	}
	kept := filepath.Join(target, "config.yaml")
	if err := os.WriteFile(kept, []byte("broker: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(opts.Root, "/home/alice/.peers")
	if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	want := []string{"link /home/alice/.peers (its target " + target + " is kept)"}
	if !slices.Equal(removed, want) {
		t.Errorf("removed = %q, want %q", removed, want)
	}
	if _, err := os.Lstat(link); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the link still exists: %v", err)
	}
	if data, err := os.ReadFile(kept); err != nil {
		t.Errorf("the target was changed: %v", err)
	} else if string(data) != "broker: {}\n" {
		t.Errorf("the target content changed to %q", data)
	}
}

// TestPurgeDataLeavesTheDataDirectoryForARerunAfterAnEarlierFailure checks
// that the data directory is removed last: the first purge fails on an earlier
// path and leaves it, and the second purge removes what is left.
func TestPurgeDataLeavesTheDataDirectoryForARerunAfterAnEarlierFailure(t *testing.T) {
	skipUnlessPermissionDenied(t)
	opts := baseOptions(t)
	writeFileUnder(t, opts.Root, "/home/alice/.peers/config.yaml", "broker: {}\n")
	writeFileUnder(t, opts.Root, "/home/alice/.config/systemd/user/peers.service.d/proxy.conf", "[Service]\n")
	parent := filepath.Join(opts.Root, "/home/alice/.config/systemd/user")
	if err := os.Chmod(parent, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(parent, 0o755) })

	removed, err := PurgeData(opts)
	if err == nil {
		t.Fatal("the first purge succeeded although the drop-in directory could not be removed")
	}
	if len(removed) != 0 {
		t.Errorf("removed = %q, want nothing before the failure", removed)
	}
	if _, err := os.Stat(filepath.Join(opts.Root, "/home/alice/.peers/config.yaml")); err != nil {
		t.Fatalf("the data directory was removed before the failure: %v", err)
	}

	if err := os.Chmod(parent, 0o755); err != nil {
		t.Fatal(err)
	}
	removed, err = PurgeData(opts)
	if err != nil {
		t.Fatalf("the second purge: %v", err)
	}
	want := []string{"/home/alice/.config/systemd/user/peers.service.d", "/home/alice/.peers"}
	if !slices.Equal(removed, want) {
		t.Errorf("removed = %q, want %q", removed, want)
	}
	requireGone(t, opts, want)
}

// TestPurgeDataSystemLeavesAccountChatTrees checks that a system-level purge
// leaves every file and directory of the accounts' homes, their chat trees
// included, in place with its mode and content, and removes no path below
// /home or /root.
func TestPurgeDataSystemLeavesAccountChatTrees(t *testing.T) {
	homes := []string{"/home/u", "/root"}
	for _, goos := range []string{"linux", "darwin"} {
		t.Run(goos, func(t *testing.T) {
			opts := baseOptions(t)
			opts.GOOS = goos
			opts.Level = LevelSystem
			opts.EUID = 0

			writeFileUnder(t, opts.Root, "/etc/peers/config.yaml", "broker: {}\n")
			writeFileUnder(t, opts.Root, "/var/lib/peers/identity.key", "key")
			writeFileUnder(t, opts.Root, "/var/log/peers/audit.log", "audit\n")
			switch goos {
			case "linux":
				writeFileUnder(t, opts.Root, "/etc/systemd/system/peers.service.d/proxy.conf", "[Service]\n")
			case "darwin":
				writeFileUnder(t, opts.Root, "/var/log/peers/broker.log", "log\n")
			}

			gid := configGID(t, opts, "/etc/peers/config.yaml")
			opts.Run = systemGroupCommands(goos, gid)

			for _, home := range homes {
				writeChatTree(t, opts.Root, home)
			}
			before := snapshotHomes(t, opts.Root, homes)

			removed, err := PurgeData(opts)
			if err != nil {
				t.Fatalf("PurgeData: %v", err)
			}

			after := snapshotHomes(t, opts.Root, homes)
			if !reflect.DeepEqual(before, after) {
				t.Errorf("the account homes changed:\nbefore = %#v\nafter = %#v", before, after)
			}
			for _, path := range removed {
				if path == "/home" || strings.HasPrefix(path, "/home/") ||
					path == "/root" || strings.HasPrefix(path, "/root/") {
					t.Errorf("removed names the account path %q", path)
				}
			}
			for _, path := range []string{"/etc/peers", "/var/lib/peers"} {
				if _, err := os.Lstat(filepath.Join(opts.Root, path)); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("%s still exists after the purge: %v", path, err)
				}
			}
		})
	}
}

// systemGroupCommands answers the group lookups a system purge makes, as
// TestPurgeDataLinuxSystem and TestPurgeDataDarwinSystem stub Options.Run.
func systemGroupCommands(goos string, gid int) func(string, ...string) ([]byte, error) {
	return func(name string, args ...string) ([]byte, error) {
		switch goos {
		case "linux":
			if name == "getent" && slices.Equal(args, []string{"passwd"}) {
				return []byte("root:x:0:0:root:/root:/bin/sh\n"), nil
			}
			if name == "getent" && slices.Equal(args, []string{"group", strconv.Itoa(gid)}) {
				return []byte("ops:x:" + strconv.Itoa(gid) + ":\n"), nil
			}
		case "darwin":
			if name == "dscl" && slices.Equal(args, []string{".", "-list", "/Groups", "PrimaryGroupID"}) {
				return []byte("staff 1\nops " + strconv.Itoa(gid) + "\n"), nil
			}
		}
		return nil, nil
	}
}

// requireGone checks that none of the given paths exists below opts.Root.
func requireGone(t *testing.T, opts Options, paths []string) {
	t.Helper()
	for _, path := range paths {
		if _, err := os.Lstat(rooted(opts, path)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s still exists: %v", path, err)
		}
	}
}

type treeEntry struct {
	mode    fs.FileMode
	content string
}

// snapshotHomes records the mode of every entry below the given homes and
// the content of every regular file, keyed by its path below root.
func snapshotHomes(t *testing.T, root string, homes []string) map[string]treeEntry {
	t.Helper()
	snapshot := make(map[string]treeEntry)
	for _, home := range homes {
		err := filepath.WalkDir(filepath.Join(root, home), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			info, err := entry.Info()
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			got := treeEntry{mode: info.Mode()}
			if info.Mode().IsRegular() {
				data, err := os.ReadFile(path)
				if err != nil {
					return err
				}
				got.content = string(data)
			}
			snapshot[rel] = got
			return nil
		})
		if err != nil {
			t.Fatalf("snapshot %s: %v", home, err)
		}
	}
	return snapshot
}
