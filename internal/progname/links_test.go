package progname

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// dirNames returns the sorted names in dir.
func dirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading %s: %v", dir, err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

// mustSymlink creates link with target.
func mustSymlink(t *testing.T, target, link string) {
	t.Helper()
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("creating link %s: %v", link, err)
	}
}

// mustLstat returns the link's own file information.
func mustLstat(t *testing.T, path string) os.FileInfo {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("Lstat(%s): %v", path, err)
	}
	return info
}

// TestEnsureLinksCreatesBoth checks that the first call creates both links as
// relative links named peers and that a second call changes neither.
func TestEnsureLinksCreatesBoth(t *testing.T) {
	dir := clientDir(t)
	client := writeClient(t, dir)
	if err := EnsureLinks(client); err != nil {
		t.Fatalf("EnsureLinks: %v", err)
	}
	for _, name := range []string{Broker, Relay} {
		target, err := os.Readlink(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("Readlink %s: %v", name, err)
		}
		if target != Client {
			t.Errorf("%s link target = %q, want %q", name, target, Client)
		}
	}
	if got := dirNames(t, dir); !slices.Equal(got, []string{Client, Broker, Relay}) {
		t.Fatalf("directory names = %q, want %q", got, []string{Client, Broker, Relay})
	}

	broker := filepath.Join(dir, Broker)
	before := mustLstat(t, broker)
	if err := EnsureLinks(client); err != nil {
		t.Fatalf("second EnsureLinks: %v", err)
	}
	if after := mustLstat(t, broker); !os.SameFile(before, after) {
		t.Fatalf("second EnsureLinks replaced the %s link", Broker)
	}
}

// TestEnsureLinksReplaces checks that a symbolic link pointing elsewhere is
// replaced by a relative link to the client and that no temporary name stays.
func TestEnsureLinksReplaces(t *testing.T) {
	tests := []struct {
		name   string
		target func(client string) string
	}{
		{"another relative target", func(string) string { return "elsewhere" }},
		{"an absolute target", func(client string) string { return client }},
		{"a dangling link", func(string) string { return "missing" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := clientDir(t)
			client := writeClient(t, dir)
			broker := filepath.Join(dir, Broker)
			mustSymlink(t, tt.target(client), broker)
			if err := EnsureLinks(client); err != nil {
				t.Fatalf("EnsureLinks: %v", err)
			}
			target, err := os.Readlink(broker)
			if err != nil {
				t.Fatalf("Readlink %s: %v", Broker, err)
			}
			if target != Client {
				t.Fatalf("%s link target = %q, want %q", Broker, target, Client)
			}
			if got := dirNames(t, dir); !slices.Equal(got, []string{Client, Broker, Relay}) {
				t.Fatalf("directory names = %q, want %q", got, []string{Client, Broker, Relay})
			}
		})
	}
}

// TestEnsureLinksRefusesOtherFile checks that a regular file or a directory at
// a link name is refused with an error naming the path and changes nothing.
func TestEnsureLinksRefusesOtherFile(t *testing.T) {
	t.Run("regular file at the broker name", func(t *testing.T) {
		dir := clientDir(t)
		client := writeClient(t, dir)
		broker := filepath.Join(dir, Broker)
		if err := os.WriteFile(broker, []byte("keep"), 0o644); err != nil {
			t.Fatalf("writing %s: %v", Broker, err)
		}
		err := EnsureLinks(client)
		if err == nil || !strings.Contains(err.Error(), broker) {
			t.Fatalf("EnsureLinks = %v, want an error naming %s", err, broker)
		}
		data, err := os.ReadFile(broker)
		if err != nil || string(data) != "keep" {
			t.Fatalf("%s = %q, %v; want it unchanged", Broker, data, err)
		}
		if _, err := os.Lstat(filepath.Join(dir, Relay)); !os.IsNotExist(err) {
			t.Fatalf("%s was touched: %v", Relay, err)
		}
	})

	t.Run("directory at the relay name", func(t *testing.T) {
		dir := clientDir(t)
		client := writeClient(t, dir)
		relay := filepath.Join(dir, Relay)
		if err := os.Mkdir(relay, 0o755); err != nil {
			t.Fatalf("creating %s: %v", Relay, err)
		}
		err := EnsureLinks(client)
		if err == nil || !strings.Contains(err.Error(), relay) {
			t.Fatalf("EnsureLinks = %v, want an error naming %s", err, relay)
		}
		if info, err := os.Lstat(filepath.Join(dir, Broker)); !os.IsNotExist(err) || info != nil {
			t.Fatalf("%s was touched: %v", Broker, err)
		}
	})

	t.Run("other name is an existing link", func(t *testing.T) {
		dir := clientDir(t)
		client := writeClient(t, dir)
		broker := filepath.Join(dir, Broker)
		mustSymlink(t, "elsewhere", broker)
		relay := filepath.Join(dir, Relay)
		if err := os.WriteFile(relay, []byte("keep"), 0o644); err != nil {
			t.Fatalf("writing %s: %v", Relay, err)
		}
		if err := EnsureLinks(client); err == nil || !strings.Contains(err.Error(), relay) {
			t.Fatalf("EnsureLinks = %v, want an error naming %s", err, relay)
		}
		target, err := os.Readlink(broker)
		if err != nil || target != "elsewhere" {
			t.Fatalf("%s link = %q, %v; want it unchanged", Broker, target, err)
		}
	})
}

// TestEnsureLinksRefusesClientNamedProgram checks that a client named Broker or
// Relay is refused and changes nothing, the client reached through its own link
// included.
func TestEnsureLinksRefusesClientNamedProgram(t *testing.T) {
	for _, name := range []string{Broker, Relay} {
		t.Run(name, func(t *testing.T) {
			dir := clientDir(t)
			client := filepath.Join(dir, name)
			if err := os.WriteFile(client, []byte("binary"), 0o755); err != nil {
				t.Fatalf("writing client: %v", err)
			}
			err := EnsureLinks(client)
			if err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("EnsureLinks = %v, want an error naming %s", err, name)
			}
			if got := dirNames(t, dir); !slices.Equal(got, []string{name}) {
				t.Fatalf("directory names = %q, want only %q", got, name)
			}
		})
	}

	t.Run("client reached through its link", func(t *testing.T) {
		dir := clientDir(t)
		writeClient(t, dir)
		broker := filepath.Join(dir, Broker)
		mustSymlink(t, Client, broker)
		err := EnsureLinks(broker)
		if err == nil || !strings.Contains(err.Error(), Broker) {
			t.Fatalf("EnsureLinks = %v, want an error naming %s", err, Broker)
		}
		if target, err := os.Readlink(broker); err != nil || target != Client {
			t.Fatalf("%s link = %q, %v; want it still pointing at %q", Broker, target, err, Client)
		}
		if _, err := os.Lstat(filepath.Join(dir, Relay)); !os.IsNotExist(err) {
			t.Fatalf("%s was created: %v", Relay, err)
		}
	})
}

// TestEnsureLinksSurvivesUpdateRename checks that a rename of a new client over
// the old one leaves both links pointing at the new file.
func TestEnsureLinksSurvivesUpdateRename(t *testing.T) {
	dir := clientDir(t)
	client := writeClient(t, dir)
	if err := EnsureLinks(client); err != nil {
		t.Fatalf("EnsureLinks: %v", err)
	}
	next := filepath.Join(dir, ".peers-update-1")
	if err := os.WriteFile(next, []byte("new binary"), 0o755); err != nil {
		t.Fatalf("writing the new binary: %v", err)
	}
	if err := os.Rename(next, client); err != nil {
		t.Fatalf("renaming over the client: %v", err)
	}
	clientInfo, err := os.Stat(client)
	if err != nil {
		t.Fatalf("Stat client: %v", err)
	}
	for _, name := range []string{Broker, Relay} {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("Stat %s after the rename: %v", name, err)
		}
		if !os.SameFile(info, clientInfo) {
			t.Fatalf("%s no longer names the new client", name)
		}
	}
}

// TestEnsureLinksReadOnlyDir checks that a failed replacement leaves the old
// link and no temporary name.
func TestEnsureLinksReadOnlyDir(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses the directory permission that makes the replacement fail")
	}
	dir := clientDir(t)
	client := writeClient(t, dir)
	broker := filepath.Join(dir, Broker)
	mustSymlink(t, "elsewhere", broker)
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })

	if err := EnsureLinks(client); err == nil {
		t.Fatalf("EnsureLinks in a read-only directory succeeded")
	}
	target, err := os.Readlink(broker)
	if err != nil || target != "elsewhere" {
		t.Fatalf("%s link = %q, %v; want the old link", Broker, target, err)
	}
	if got := dirNames(t, dir); !slices.Equal(got, []string{Client, Broker}) {
		t.Fatalf("directory names = %q, want %q", got, []string{Client, Broker})
	}
}

// TestEnsureLinksKeepsTheFirstChangeWhenTheSecondFails checks that a failure
// replacing the second link leaves the first link changed, the temporary link
// for peers-relay gone and the error returned: renameLink is made to fail only
// for peers-relay, so peers-broker is replaced first and peers-relay keeps its
// old target.
func TestEnsureLinksKeepsTheFirstChangeWhenTheSecondFails(t *testing.T) {
	dir := clientDir(t)
	client := writeClient(t, dir)
	broker := filepath.Join(dir, Broker)
	relay := filepath.Join(dir, Relay)
	mustSymlink(t, "elsewhere", broker)
	mustSymlink(t, "elsewhere", relay)

	restore := renameLink
	renameLink = func(oldpath, newpath string) error {
		if filepath.Base(newpath) == Relay {
			return errors.New("injected rename failure")
		}
		return os.Rename(oldpath, newpath)
	}
	t.Cleanup(func() { renameLink = restore })

	err := EnsureLinks(client)
	if err == nil || !strings.Contains(err.Error(), "injected rename failure") {
		t.Fatalf("EnsureLinks = %v, want the injected rename failure", err)
	}
	if target, rerr := os.Readlink(broker); rerr != nil || target != Client {
		t.Fatalf("%s link = %q, %v; want %q replaced before the failure", Broker, target, rerr, Client)
	}
	if target, rerr := os.Readlink(relay); rerr != nil || target != "elsewhere" {
		t.Fatalf("%s link = %q, %v; want it unchanged", Relay, target, rerr)
	}
	if got := dirNames(t, dir); !slices.Equal(got, []string{Client, Broker, Relay}) {
		t.Fatalf("directory names = %q, want %q and no temporary name", got, []string{Client, Broker, Relay})
	}
}

// TestRemoveLinksRemovesClientLinks checks that both links to the client are
// removed and the client stays.
func TestRemoveLinksRemovesClientLinks(t *testing.T) {
	dir := clientDir(t)
	client := writeClient(t, dir)
	if err := EnsureLinks(client); err != nil {
		t.Fatalf("EnsureLinks: %v", err)
	}
	if err := RemoveLinks(client); err != nil {
		t.Fatalf("RemoveLinks: %v", err)
	}
	if got := dirNames(t, dir); !slices.Equal(got, []string{Client}) {
		t.Fatalf("directory names = %q, want only %q", got, Client)
	}
}

// TestRemoveLinksKeepsOthers checks that a link to another file, a hard link to
// the client, a regular file named like a link and a dangling link spelled
// otherwise all stay, and a link to another file stays when the client is
// absent.
func TestRemoveLinksKeepsOthers(t *testing.T) {
	tests := []struct {
		name          string
		withoutClient bool
		setup         func(t *testing.T, dir string)
	}{
		{"link to another file", false, func(t *testing.T, dir string) {
			t.Helper()
			if err := os.WriteFile(filepath.Join(dir, "other"), []byte("binary"), 0o755); err != nil {
				t.Fatalf("writing other: %v", err)
			}
			mustSymlink(t, "other", filepath.Join(dir, Broker))
		}},
		{"hard link to the client", false, func(t *testing.T, dir string) {
			t.Helper()
			if err := os.Link(filepath.Join(dir, Client), filepath.Join(dir, Broker)); err != nil {
				t.Fatalf("linking %s: %v", Broker, err)
			}
		}},
		{"regular file named like a link", false, func(t *testing.T, dir string) {
			t.Helper()
			if err := os.WriteFile(filepath.Join(dir, Broker), []byte("binary"), 0o755); err != nil {
				t.Fatalf("writing %s: %v", Broker, err)
			}
		}},
		{"dangling link spelled otherwise", false, func(t *testing.T, dir string) {
			t.Helper()
			mustSymlink(t, "missing", filepath.Join(dir, Broker))
		}},
		{"link to another file without the client", true, func(t *testing.T, dir string) {
			t.Helper()
			if err := os.WriteFile(filepath.Join(dir, "other"), []byte("binary"), 0o755); err != nil {
				t.Fatalf("writing other: %v", err)
			}
			mustSymlink(t, "other", filepath.Join(dir, Broker))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := clientDir(t)
			client := filepath.Join(dir, Client)
			if !tt.withoutClient {
				writeClient(t, dir)
			}
			tt.setup(t, dir)
			want := dirNames(t, dir)
			if err := RemoveLinks(client); err != nil {
				t.Fatalf("RemoveLinks: %v", err)
			}
			if got := dirNames(t, dir); !slices.Equal(got, want) {
				t.Fatalf("directory names = %q, want %q", got, want)
			}
		})
	}
}

// TestRemoveLinksEmptyDirectory checks that RemoveLinks succeeds where no link
// exists and never removes the client.
func TestRemoveLinksEmptyDirectory(t *testing.T) {
	dir := clientDir(t)
	client := writeClient(t, dir)
	if err := RemoveLinks(client); err != nil {
		t.Fatalf("RemoveLinks: %v", err)
	}
	if got := dirNames(t, dir); !slices.Equal(got, []string{Client}) {
		t.Fatalf("directory names = %q, want only %q", got, Client)
	}
}

// TestRemoveLinksByFileIdentity checks that a link to the client spelled
// differently is removed.
func TestRemoveLinksByFileIdentity(t *testing.T) {
	for _, spelling := range []string{"./" + Client, "absolute"} {
		t.Run(spelling, func(t *testing.T) {
			dir := clientDir(t)
			client := writeClient(t, dir)
			target := "./" + Client
			if spelling == "absolute" {
				target = client
			}
			mustSymlink(t, target, filepath.Join(dir, Broker))
			if err := RemoveLinks(client); err != nil {
				t.Fatalf("RemoveLinks: %v", err)
			}
			if got := dirNames(t, dir); !slices.Equal(got, []string{Client}) {
				t.Fatalf("directory names = %q, want only %q", got, Client)
			}
		})
	}
}

// TestRemoveLinksKeepsUnresolvableLink checks that a link that cannot be
// resolved for a reason other than absence is kept, the other name is still
// processed and RemoveLinks returns no error.
func TestRemoveLinksKeepsUnresolvableLink(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, dir string)
	}{
		{"self-loop", func(t *testing.T, dir string) {
			t.Helper()
			mustSymlink(t, Broker, filepath.Join(dir, Broker))
		}},
		{"non-directory in the target's path", func(t *testing.T, dir string) {
			t.Helper()
			if err := os.WriteFile(filepath.Join(dir, "file"), []byte("x"), 0o644); err != nil {
				t.Fatalf("writing file: %v", err)
			}
			mustSymlink(t, filepath.Join("file", "under"), filepath.Join(dir, Broker))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := clientDir(t)
			client := writeClient(t, dir)
			tt.setup(t, dir)
			mustSymlink(t, Client, filepath.Join(dir, Relay))
			if err := RemoveLinks(client); err != nil {
				t.Fatalf("RemoveLinks: %v", err)
			}
			if _, err := os.Lstat(filepath.Join(dir, Broker)); err != nil {
				t.Fatalf("%s was removed: %v", Broker, err)
			}
			if _, err := os.Lstat(filepath.Join(dir, Relay)); !os.IsNotExist(err) {
				t.Fatalf("%s was not processed: %v", Relay, err)
			}
		})
	}
}

// TestRemoveLinksDanglingNamedClient checks that a dangling link whose target
// is spelled as the client's base name is removed.
func TestRemoveLinksDanglingNamedClient(t *testing.T) {
	dir := clientDir(t)
	client := filepath.Join(dir, Client)
	broker := filepath.Join(dir, Broker)
	mustSymlink(t, Client, broker)
	if err := RemoveLinks(client); err != nil {
		t.Fatalf("RemoveLinks: %v", err)
	}
	if _, err := os.Lstat(broker); !os.IsNotExist(err) {
		t.Fatalf("%s was not removed: %v", Broker, err)
	}
}
