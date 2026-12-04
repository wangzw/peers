package node

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// redirectAgentTrustDir points EnsureTrustDir at dir for the rest of the test.
func redirectAgentTrustDir(t *testing.T, dir string) {
	t.Helper()
	old := agentTrustDir
	agentTrustDir = dir
	t.Cleanup(func() { agentTrustDir = old })
}

// TestEnsureTrustDirCreatesASharedDirectory checks that the trust directory is
// created mode 0755, so a process of another uid can read it, and that preparing
// it again is harmless.
func TestEnsureTrustDirCreatesASharedDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "trust")
	redirectAgentTrustDir(t, dir)

	agent := NewAgent(NewTB("trust-dir", t.TempDir()), BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH")}, os.Args[0], t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })

	if err := agent.EnsureTrustDir(); err != nil {
		t.Fatalf("EnsureTrustDir: %v", err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat %s: %v", dir, err)
	}
	if perm := info.Mode().Perm(); perm != 0o755 {
		t.Fatalf("trust directory mode = %04o, want 0755", perm)
	}

	if err := agent.EnsureTrustDir(); err != nil {
		t.Fatalf("EnsureTrustDir on the prepared directory: %v", err)
	}
}

// TestEnsureTrustDirRejectsAnUnsafeDirectory checks that a pre-created
// directory group or others can write fails instead of lending its authorities
// to the test.
func TestEnsureTrustDirRejectsAnUnsafeDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "trust")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatalf("creating the trust directory: %v", err)
	}
	// Mkdir is subject to the umask, so set the unsafe mode explicitly.
	if err := os.Chmod(dir, 0o777); err != nil {
		t.Fatalf("making the trust directory world-writable: %v", err)
	}
	redirectAgentTrustDir(t, dir)

	agent := NewAgent(NewTB("trust-dir", t.TempDir()), BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH")}, os.Args[0], t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })

	err := agent.EnsureTrustDir()
	if err == nil {
		t.Fatal("EnsureTrustDir accepted a directory group and others can write")
	}
	if !strings.Contains(err.Error(), "group or others write") {
		t.Fatalf("EnsureTrustDir error = %v, want it to name the writable mode", err)
	}
}

// TestEnsureTrustDirWidensAPrivateDirectory checks that a directory already
// created mode 0700, as the account's first write would leave it, is set to
// 0755 so a process of another uid can read it.
func TestEnsureTrustDirWidensAPrivateDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "trust")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatalf("creating the trust directory: %v", err)
	}
	// Mkdir is subject to the umask, so set the private mode explicitly.
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatalf("setting the trust directory to 0700: %v", err)
	}
	redirectAgentTrustDir(t, dir)

	agent := NewAgent(NewTB("trust-dir", t.TempDir()), BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH")}, os.Args[0], t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })

	if err := agent.EnsureTrustDir(); err != nil {
		t.Fatalf("EnsureTrustDir: %v", err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat %s: %v", dir, err)
	}
	if perm := info.Mode().Perm(); perm != 0o755 {
		t.Fatalf("trust directory mode = %04o after EnsureTrustDir, want 0755", perm)
	}
}

// TestTrustDirProblemRejectsASymlinkOrAFile checks that a symlink and a regular
// file the test account owns fail validation: neither is a real directory, and
// a symlink would let another target decide what the node trusts.
func TestTrustDirProblemRejectsASymlinkOrAFile(t *testing.T) {
	base := t.TempDir()
	target := filepath.Join(base, "target")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatalf("creating the symlink target: %v", err)
	}
	link := filepath.Join(base, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("creating the symlink: %v", err)
	}
	linkInfo, err := os.Lstat(link)
	if err != nil {
		t.Fatalf("lstat %s: %v", link, err)
	}
	if problem := trustDirProblem(linkInfo, os.Geteuid()); !strings.Contains(problem, "is a symlink") {
		t.Fatalf("trustDirProblem on a symlink owned by the test = %q, want it to report a symlink", problem)
	}

	file := filepath.Join(base, "file")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatalf("creating the regular file: %v", err)
	}
	fileInfo, err := os.Stat(file)
	if err != nil {
		t.Fatalf("stat %s: %v", file, err)
	}
	if problem := trustDirProblem(fileInfo, os.Geteuid()); !strings.Contains(problem, "is not a directory") {
		t.Fatalf("trustDirProblem on a regular file = %q, want it to report not a directory", problem)
	}
}

// TestTrustDirProblemRejectsAnotherOwner checks that a directory another
// account made fails validation even when its mode is otherwise safe.
func TestTrustDirProblemRejectsAnotherOwner(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "trust")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatalf("creating the trust directory: %v", err)
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatalf("setting the trust directory mode: %v", err)
	}
	info, err := os.Lstat(dir)
	if err != nil {
		t.Fatalf("stat %s: %v", dir, err)
	}
	if problem := trustDirProblem(info, os.Geteuid()); problem != "" {
		t.Fatalf("trustDirProblem on the test's own directory = %q, want none", problem)
	}
	problem := trustDirProblem(info, os.Geteuid()+1)
	if !strings.Contains(problem, "not owned by uid") {
		t.Fatalf("trustDirProblem for another owner = %q, want it to name the owner", problem)
	}
}
