package transfer

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// TestNeverSendEntryMatch checks that an entry covers itself and every path
// below it, but not a sibling with a common prefix.
func TestNeverSendEntryMatch(t *testing.T) {
	m := newEntryMatcher([]string{"~/.ssh"}, homes{euid: 1000, home: "/home/u"}, false)
	cases := []struct {
		path  string
		entry string
		ok    bool
	}{
		{"/home/u/.ssh", "~/.ssh", true},
		{"/home/u/.ssh/id_ed25519", "~/.ssh", true},
		{"/home/u/.sshx/file", "", false},
		{"/home/u/other", "", false},
	}
	for _, tc := range cases {
		entry, ok := m.match(tc.path)
		if ok != tc.ok || entry != tc.entry {
			t.Errorf("match(%q) = (%q, %v), want (%q, %v)", tc.path, entry, ok, tc.entry, tc.ok)
		}
	}
}

// TestNeverSendEntryThroughSymlink checks that an entry reached through a
// symbolic link matches the resolved location.
func TestNeverSendEntryThroughSymlink(t *testing.T) {
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	real := filepath.Join(dir, "real")
	if err := os.Mkdir(real, 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	m := newEntryMatcher([]string{link}, homes{euid: 1000, home: dir}, false)
	if entry, ok := m.match(filepath.Join(real, "file")); !ok || entry != link {
		t.Fatalf("match of the resolved location = (%q, %v), want (%q, true)", entry, ok, link)
	}
	// The entry as written covers the lexical path through the link too.
	if entry, ok := m.match(filepath.Join(link, "file")); !ok || entry != link {
		t.Fatalf("match of the written path = (%q, %v), want (%q, true)", entry, ok, link)
	}
}

// TestNeverSendHardLink checks that another link of the file under an entry is
// refused by device and inode.
func TestNeverSendHardLink(t *testing.T) {
	dir := t.TempDir()
	entry := filepath.Join(dir, "entry")
	if err := os.Mkdir(entry, 0o755); err != nil {
		t.Fatal(err)
	}
	inside := filepath.Join(entry, "a")
	if err := os.WriteFile(inside, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(dir, "b")
	if err := os.Link(inside, outside); err != nil {
		t.Fatal(err)
	}
	m := newEntryMatcher([]string{entry}, homes{euid: 1000, home: dir}, false)
	dev, ino := deviceAndInode(t, outside)
	resolvedEntry, err := filepath.EvalSymlinks(entry)
	if err != nil {
		t.Fatal(err)
	}
	if got, link, ok := m.hardLinkMatches(dev, ino, nil); !ok || got != entry || link != filepath.Join(resolvedEntry, "a") {
		t.Fatalf("hardLinkMatches = (%q, %q, %v), want (%q, %q, true)", got, link, ok, entry, filepath.Join(resolvedEntry, "a"))
	}
	other := filepath.Join(dir, "other")
	if err := os.WriteFile(other, []byte("y"), 0o600); err != nil {
		t.Fatal(err)
	}
	dev, ino = deviceAndInode(t, other)
	if _, _, ok := m.hardLinkMatches(dev, ino, nil); ok {
		t.Fatal("a file with no link under the entry was matched")
	}
}

// TestNeverSendHardLinkWalkBound checks that a walk cut short at the bound
// writes exactly one line to the log and reports no match.
func TestNeverSendHardLinkWalkBound(t *testing.T) {
	dir := t.TempDir()
	entry := filepath.Join(dir, "entry")
	if err := os.Mkdir(entry, 0o755); err != nil {
		t.Fatal(err)
	}
	dummy := filepath.Join(dir, "dummy")
	if err := os.WriteFile(dummy, []byte("d"), 0o600); err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= hardLinkWalkMax; i++ {
		if err := os.Link(dummy, filepath.Join(entry, fmt.Sprintf("f%05d", i))); err != nil {
			t.Fatal(err)
		}
	}
	target := filepath.Join(dir, "target")
	if err := os.WriteFile(target, []byte("t"), 0o600); err != nil {
		t.Fatal(err)
	}
	dev, ino := deviceAndInode(t, target)

	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	m := newEntryMatcher([]string{entry}, homes{euid: 1000, home: dir}, false)
	if _, _, ok := m.hardLinkMatches(dev, ino, log); ok {
		t.Fatal("a file outside the entry was matched")
	}
	lines := 0
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if strings.TrimSpace(line) != "" {
			lines++
			if !strings.Contains(line, "incomplete") {
				t.Errorf("log line %q does not report the incomplete check", line)
			}
		}
	}
	if lines != 1 {
		t.Fatalf("log wrote %d lines, want 1: %q", lines, buf.String())
	}
}

// TestNeverSendRootExpansion checks that, as root, a `~/` entry expands to every
// account's home directory.
func TestNeverSendRootExpansion(t *testing.T) {
	h := homes{euid: 0, home: "/root", allHomes: []string{"/home/alice", "/root"}}
	m := newEntryMatcher([]string{"~/.ssh"}, h, false)
	for _, path := range []string{"/home/alice/.ssh/id_ed25519", "/root/.ssh/id_ed25519"} {
		if entry, ok := m.match(path); !ok || entry != "~/.ssh" {
			t.Errorf("match(%q) = (%q, %v), want (~/.ssh, true)", path, entry, ok)
		}
	}
	if _, ok := m.match("/home/bob/.ssh/id_ed25519"); ok {
		t.Error("an account outside the injected list was matched")
	}
}

// TestNeverSendRequestAddition checks that a request entry joins the policy's
// list and that the policy's list may be empty.
func TestNeverSendRequestAddition(t *testing.T) {
	got := effectiveNeverSend(Policy{}, []string{"/persist"})
	if len(got) != 1 || got[0] != "/persist" {
		t.Fatalf("effectiveNeverSend = %v, want [/persist]", got)
	}
	got = effectiveNeverSend(Policy{NeverSend: []string{"/policy"}}, []string{"/persist"})
	if len(got) != 2 || got[0] != "/policy" || got[1] != "/persist" {
		t.Fatalf("effectiveNeverSend = %v, want [/policy /persist]", got)
	}
	m := newEntryMatcher(got, homes{euid: 1000, home: "/home/u"}, false)
	if _, ok := m.match("/persist/key"); !ok {
		t.Fatal("the request's entry did not match")
	}
}

// TestNeverSendCaseFold checks that a case-insensitive volume folds case and a
// case-sensitive one does not.
func TestNeverSendCaseFold(t *testing.T) {
	h := homes{euid: 1000, home: "/home/u"}
	if _, ok := newEntryMatcher([]string{"~/.ssh"}, h, true).match("/home/u/.SSH/id_ed25519"); !ok {
		t.Error("a case-insensitive volume did not fold the entry")
	}
	if _, ok := newEntryMatcher([]string{"~/.ssh"}, h, false).match("/home/u/.SSH/id_ed25519"); ok {
		t.Error("a case-sensitive volume folded the entry")
	}
	if _, ok := newEntryMatcher([]string{".git"}, h, true).match("/repo/.GIT/config"); !ok {
		t.Error("a case-insensitive volume did not fold a component entry")
	}
}

// TestNeverSendComponentEntry checks that an entry with no separator matches a
// path component and not a name with a common prefix.
func TestNeverSendComponentEntry(t *testing.T) {
	m := newEntryMatcher([]string{".git"}, homes{euid: 1000, home: "/home/u"}, false)
	if _, ok := m.match("/repo/.git/config"); !ok {
		t.Error(".git did not match a component")
	}
	if _, ok := m.match("/repo/.github/config"); ok {
		t.Error(".git matched .github")
	}
}

// deviceAndInode returns the device and inode of the file at path.
func deviceAndInode(t *testing.T, path string) (uint64, uint64) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("%s has no stat", path)
	}
	return uint64(st.Dev), uint64(st.Ino)
}

// TestNeverSendPathCoversRoot checks that the root entry covers every absolute
// path, that a dot entry covers none, and that the root has no components.
func TestNeverSendPathCoversRoot(t *testing.T) {
	if !pathCovers("/", "/a/b", false) {
		t.Error("the root entry did not cover an absolute path")
	}
	if pathCovers(".", "/a", false) {
		t.Error("a dot entry covered an absolute path")
	}
	if got := pathComponents("/"); got != nil {
		t.Errorf("pathComponents(/) = %v, want nil", got)
	}
}

// TestNeverSendAccountHomes checks that the account database yields at least one
// home directory.
func TestNeverSendAccountHomes(t *testing.T) {
	homes, err := accountHomes()
	if err != nil {
		t.Skipf("reading the account database: %v", err)
	}
	if len(homes) == 0 {
		t.Fatal("the account database listed no home directory")
	}
}

// TestNeverSendAccountHomesFrom checks that the passwd homes and the /Users
// listing are merged without duplicates.
func TestNeverSendAccountHomesFrom(t *testing.T) {
	passwd := []byte("alice:x:1000:1000::/home/alice:/bin/sh\nroot:x:0:0::/root:/bin/sh\nmalformed\n")
	got := accountHomesFrom(passwd, []string{"/Users/bob", "/root"})
	want := []string{"/home/alice", "/root", "/Users/bob"}
	if len(got) != len(want) {
		t.Fatalf("accountHomesFrom = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("accountHomesFrom = %v, want %v", got, want)
		}
	}
}

// TestNeverSendBareTildeNotExpanded checks that an entry of just `~` names a
// file called `~` and is not expanded.
func TestNeverSendBareTildeNotExpanded(t *testing.T) {
	if got := expandEntry("~", homes{euid: 1000, home: "/home/u"}); len(got) != 1 || got[0] != "~" {
		t.Fatalf("expandEntry(~) = %v, want [~]", got)
	}
}

// TestNeverSendRootHomeSlashIgnored checks that a system account whose home is
// `/` does not stop root's own entries from resolving.
func TestNeverSendRootHomeSlashIgnored(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	rootHome := filepath.Join(base, "root")
	if err := os.MkdirAll(rootHome, 0o755); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(base, "target")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(target, "id"), []byte("k"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(rootHome, ".ssh")); err != nil {
		t.Fatal(err)
	}
	h := homes{euid: 0, home: rootHome, allHomes: []string{"/", rootHome}}
	m := newEntryMatcher([]string{"~/.ssh"}, h, false)
	if entry, ok := m.match(filepath.Join(target, "id")); !ok || entry != "~/.ssh" {
		t.Fatalf("match = (%q, %v), want (~/.ssh, true)", entry, ok)
	}
}

// TestNeverSendRootOtherHomeWrittenOnly checks that, as root, an entry inside
// another account's home is not resolved through a link there.
func TestNeverSendRootOtherHomeWrittenOnly(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	rootHome := filepath.Join(base, "root")
	otherHome := filepath.Join(base, "alice")
	if err := os.MkdirAll(rootHome, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(otherHome, 0o755); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(base, "target")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(target, "id"), []byte("k"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(otherHome, ".ssh")); err != nil {
		t.Fatal(err)
	}
	h := homes{euid: 0, home: rootHome, allHomes: []string{rootHome, otherHome}}
	m := newEntryMatcher([]string{"~/.ssh"}, h, false)
	if _, ok := m.match(filepath.Join(target, "id")); ok {
		t.Fatal("a link inside another account's home was followed")
	}
	if entry, ok := m.match(filepath.Join(otherHome, ".ssh", "id")); !ok || entry != "~/.ssh" {
		t.Fatalf("match of the written path = (%q, %v), want (~/.ssh, true)", entry, ok)
	}
}

// TestNeverSendEntryOrder checks that the first matching entry in the policy
// order is named, `~/` entries before the others.
func TestNeverSendEntryOrder(t *testing.T) {
	h := homes{euid: 1000, home: "/home/u"}
	m := newEntryMatcher([]string{"/home/u", "~/.ssh"}, h, false)
	if entry, ok := m.match("/home/u/.ssh/id"); !ok || entry != "~/.ssh" {
		t.Fatalf("entry = %q, ok = %v; want %q", entry, ok, "~/.ssh")
	}
	m = newEntryMatcher([]string{"~/.ssh", "~/.ssh/id"}, h, false)
	if entry, ok := m.match("/home/u/.ssh/id"); !ok || entry != "~/.ssh" {
		t.Fatalf("entry = %q, ok = %v; want the earlier entry %q", entry, ok, "~/.ssh")
	}
	m = newEntryMatcher([]string{"~/.ssh/id", "~/.ssh"}, h, false)
	if entry, ok := m.match("/home/u/.ssh/id"); !ok || entry != "~/.ssh/id" {
		t.Fatalf("entry = %q, ok = %v; want the earlier entry %q", entry, ok, "~/.ssh/id")
	}
}

// TestOwnHome checks the home the `~/` expansion reads, with the account
// database as the fallback.
func TestOwnHome(t *testing.T) {
	passwd := []byte("root:x:0:0:root:/root:/bin/sh\nu:x:1000:1000:u:/home/u:/bin/sh\n")
	getenv := func(key string) string {
		if key == "HOME" {
			return "/home/abs"
		}
		return ""
	}
	if home, err := ownHome(1000, getenv, passwd); err != nil || home != "/home/abs" {
		t.Fatalf("ownHome = %q, %v; want the absolute HOME", home, err)
	}
	for _, value := range []string{"", "relative/home"} {
		env := func(string) string { return value }
		if home, err := ownHome(1000, env, passwd); err != nil || home != "/home/u" {
			t.Fatalf("ownHome with HOME %q = %q, %v; want the account database entry", value, home, err)
		}
	}
	env := func(string) string { return "" }
	if _, err := ownHome(4242, env, passwd); err == nil {
		t.Fatal("an account with no entry reported a home")
	}
}

// TestResolveDirsThroughKernel checks the two parent cases the never-send
// resolution names: a parent the kernel opens as a directory, and one it
// cannot.
func TestResolveDirsThroughKernel(t *testing.T) {
	base := t.TempDir()
	realDir := filepath.Join(base, "real")
	if err := os.Mkdir(realDir, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	linkDir := filepath.Join(base, "link")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	wantDir, err := filepath.EvalSymlinks(realDir)
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	if got, want := resolveDirs(linkDir+"/part"), wantDir+"/part"; got != want {
		t.Fatalf("resolveDirs = %q, want %q for a parent reached through a link", got, want)
	}
	file := filepath.Join(base, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	fileLink := filepath.Join(base, "filelink")
	if err := os.Symlink(file, fileLink); err != nil {
		t.Fatalf("symlink to a file: %v", err)
	}
	if got, want := resolveDirs(fileLink+"/x"), fileLink+"/x"; got != want {
		t.Fatalf("resolveDirs = %q, want the written path %q for a parent that is not a directory", got, want)
	}
}
