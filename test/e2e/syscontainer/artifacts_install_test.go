package syscontainer

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
)

// TestInstallFileReplacesRunningBinary checks that replacing a binary while a
// process runs it works. An in-place write fails with ETXTBSY on Linux, so the
// install must write a sibling file and rename it over the target; the running
// process keeps the old file and still runs.
func TestInstallFileReplacesRunningBinary(t *testing.T) {
	sleepBin, err := exec.LookPath("sleep")
	if err != nil {
		t.Skipf("no sleep binary to run in the test: %v", err)
	}
	data, err := os.ReadFile(sleepBin)
	if err != nil {
		t.Fatalf("reading %s: %v", sleepBin, err)
	}
	dir := t.TempDir()
	target := filepath.Join(dir, "peers")
	if err := os.WriteFile(target, data, 0o755); err != nil {
		t.Fatalf("installing the initial binary: %v", err)
	}
	uid, gid := fileOwner(t, target)

	cmd := exec.Command(target, "300")
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the installed binary: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	replacement := []byte("the replacement binary")
	if runtime.GOOS == "linux" {
		err := os.WriteFile(target, replacement, 0o755)
		if !errors.Is(err, syscall.ETXTBSY) {
			t.Fatalf("in-place write error = %v, want ETXTBSY", err)
		}
	}

	if err := installFile(target, replacement, 0o755); err != nil {
		t.Fatalf("replacing the running binary: %v", err)
	}

	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("reading the replaced binary: %v", err)
	}
	if string(got) != string(replacement) {
		t.Fatalf("the replaced file holds %q, want the new contents", got)
	}
	info, err := os.Stat(target)
	if err != nil {
		t.Fatalf("stating the replaced binary: %v", err)
	}
	if mode := info.Mode().Perm(); mode != 0o755 {
		t.Fatalf("mode = %v, want 0755", mode)
	}
	if gotUID, gotGID := fileOwner(t, target); gotUID != uid || gotGID != gid {
		t.Fatalf("owner = %d:%d, want %d:%d", gotUID, gotGID, uid, gid)
	}
	if err := cmd.Process.Signal(syscall.Signal(0)); err != nil {
		t.Fatalf("the running process is gone after the replacement: %v", err)
	}
}

// fileOwner returns the uid and gid that own path.
func fileOwner(t *testing.T, path string) (uint32, uint32) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stating %s: %v", path, err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("stating %s: no syscall.Stat_t", path)
	}
	return st.Uid, st.Gid
}
