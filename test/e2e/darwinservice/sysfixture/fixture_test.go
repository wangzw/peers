package sysfixture

import (
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// TestEveryReleaseEditMatchesExactlyOnce fails when a source edit no longer
// matches the file it rewrites exactly once: an edit that matches zero times
// would produce an unchanged release, and one that matches twice would depend
// on which occurrence a build happened to hit.
func TestEveryReleaseEditMatchesExactlyOnce(t *testing.T) {
	root := testModuleRoot(t)
	for _, fixture := range fixtures {
		for _, edit := range fixture.edits {
			data, err := os.ReadFile(filepath.Join(root, edit.path))
			if err != nil {
				t.Fatalf("%s: reading %s: %v", fixture.name, edit.path, err)
			}
			if got := strings.Count(string(data), edit.original); got != 1 {
				t.Errorf("%s: %s has %d matches of the text the release build replaces, want exactly 1", fixture.name, edit.path, got)
			}
		}
	}
}

// TestBuildRejectsRelativeOut checks that Build refuses a relative output
// directory, which would otherwise be resolved against the caller's directory
// here but against the module root by the go build that writes into it.
func TestBuildRejectsRelativeOut(t *testing.T) {
	err := Build("relative/dir", "", "")
	if err == nil || !strings.Contains(err.Error(), "absolute") {
		t.Fatalf("Build with a relative out: err = %v, want an error saying the directory must be absolute", err)
	}
}

func TestPath(t *testing.T) {
	t.Run("unset directory", func(t *testing.T) {
		t.Setenv(BinDirEnv, "")
		_, err := Path(Product)
		if err == nil || !strings.Contains(err.Error(), "is not set") {
			t.Fatalf("Path with %s unset: err = %v, want an error saying the variable is not set", BinDirEnv, err)
		}
	})

	t.Run("relative directory", func(t *testing.T) {
		// Without the absolute check Path would find this file relative to the
		// test's directory and succeed, so only that check rejects the call.
		dir := t.TempDir()
		t.Chdir(dir)
		if err := os.MkdirAll(filepath.Join(dir, "relative", "dir"), 0o755); err != nil {
			t.Fatalf("creating the relative fixture directory: %v", err)
		}
		if err := os.WriteFile(filepath.Join(dir, "relative", "dir", Product), []byte("fixture"), 0o755); err != nil {
			t.Fatalf("writing the relative fixture: %v", err)
		}
		t.Setenv(BinDirEnv, "relative/dir")
		_, err := Path(Product)
		if err == nil || !strings.Contains(err.Error(), "is not an absolute path") {
			t.Fatalf("Path with a relative %s: err = %v, want an error saying the path is not absolute", BinDirEnv, err)
		}
	})

	t.Run("missing file", func(t *testing.T) {
		t.Setenv(BinDirEnv, t.TempDir())
		if _, err := Path(Product); err == nil {
			t.Fatalf("Path succeeded for a missing file")
		}
	})

	t.Run("fixture file", func(t *testing.T) {
		dir := t.TempDir()
		t.Setenv(BinDirEnv, dir)
		path := filepath.Join(dir, Product)
		if err := os.WriteFile(path, []byte("fixture"), 0o755); err != nil {
			t.Fatalf("writing the fixture: %v", err)
		}
		got, err := Path(Product)
		if err != nil {
			t.Fatalf("Path: %v", err)
		}
		if got != path {
			t.Errorf("Path = %q, want %q", got, path)
		}
	})
}

func TestTestAccount(t *testing.T) {
	t.Run("unset variable", func(t *testing.T) {
		t.Setenv(TestAccountEnv, "")
		acct, reason := TestAccount()
		if reason == "" {
			t.Fatal("TestAccount returned no reason with the variable unset")
		}
		if acct.Name != "" {
			t.Errorf("TestAccount returned account %q, want an empty record", acct.Name)
		}
	})

	t.Run("unknown account", func(t *testing.T) {
		t.Setenv(TestAccountEnv, "peers-no-such-account-e2e")
		if _, reason := TestAccount(); reason == "" {
			t.Fatal("TestAccount returned no reason for an unknown account")
		}
	})

	t.Run("account with uid 0", func(t *testing.T) {
		t.Setenv(TestAccountEnv, "root")
		if _, reason := TestAccount(); reason == "" {
			t.Fatal("TestAccount returned no reason for an account whose uid is 0")
		}
	})

	t.Run("existing ordinary account", func(t *testing.T) {
		name := ordinaryAccountName(t)
		t.Setenv(TestAccountEnv, name)
		acct, reason := TestAccount()
		if reason != "" {
			t.Fatalf("TestAccount for %q: %s", name, reason)
		}
		want, err := user.Lookup(name)
		if err != nil {
			t.Fatalf("looking up %q: %v", name, err)
		}
		wantUID, err := strconv.Atoi(want.Uid)
		if err != nil {
			t.Fatalf("parsing uid %q: %v", want.Uid, err)
		}
		wantGID, err := strconv.Atoi(want.Gid)
		if err != nil {
			t.Fatalf("parsing gid %q: %v", want.Gid, err)
		}
		if acct.Name != name || acct.UID != wantUID || acct.GID != wantGID || acct.Home != want.HomeDir {
			t.Errorf("TestAccount = %+v, want name %q uid %d gid %d home %q", acct, name, wantUID, wantGID, want.HomeDir)
		}
	})
}

// ordinaryAccountName returns an existing account whose uid is not 0: the
// current account when it is ordinary, otherwise one of the well-known
// unprivileged accounts.
func ordinaryAccountName(t *testing.T) string {
	t.Helper()
	if current, err := user.Current(); err == nil {
		if uid, err := strconv.Atoi(current.Uid); err == nil && uid != 0 {
			return current.Username
		}
	}
	for _, name := range []string{"nobody", "daemon"} {
		acct, err := user.Lookup(name)
		if err != nil {
			continue
		}
		if uid, err := strconv.Atoi(acct.Uid); err == nil && uid != 0 {
			return name
		}
	}
	t.Skip("no ordinary account exists on this host")
	return ""
}

func testModuleRoot(t *testing.T) string {
	t.Helper()
	root, err := moduleRoot()
	if err != nil {
		t.Fatalf("locating the module root: %v", err)
	}
	return root
}
