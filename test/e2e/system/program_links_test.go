//go:build e2e

package e2e

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// linkTestDir prepares a directory owned by account that holds a copy of the
// installed client binary named peers, so an installation there creates its
// links under a test-owned path. It returns the copy's path.
func linkTestDir(t *testing.T, account string) string {
	t.Helper()
	home := syscontainer.AccountHome(t, account)
	dir := filepath.Join(home, "peers-link-test")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	uid, gid := accountIDs(t, account)
	if err := os.Chown(dir, uid, gid); err != nil {
		t.Fatalf("chown %s: %v", dir, err)
	}
	target := filepath.Join(dir, "peers")
	data, err := os.ReadFile(releaseBinary)
	if err != nil {
		t.Fatalf("reading %s: %v", releaseBinary, err)
	}
	if err := os.WriteFile(target, data, 0o755); err != nil {
		t.Fatalf("writing %s: %v", target, err)
	}
	if err := os.Chown(target, uid, gid); err != nil {
		t.Fatalf("chown %s: %v", target, err)
	}
	return target
}

// runProgramAs runs exe with argv[0] set to prog as account and returns its
// output and exit code.
func runProgramAs(t *testing.T, account string, env []string, exe, prog string, args ...string) syscontainer.Result {
	t.Helper()
	cmd := syscontainer.CommandProgram(account, env, exe, prog, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	res := syscontainer.Result{Stdout: stdout.String(), Stderr: stderr.String()}
	if err == nil {
		return res
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("running %s as %s: %v", prog, account, err)
	}
	res.ExitCode = exitErr.ExitCode()
	return res
}

// removeLink removes path, ignoring a missing file.
func removeLink(t *testing.T, path string) {
	t.Helper()
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		t.Fatalf("removing %s: %v", path, err)
	}
}

// linkTarget returns the target text of the symbolic link at path.
func linkTarget(t *testing.T, path string) string {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("inspecting %s: %v", path, err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("%s is not a symbolic link", path)
	}
	target, err := os.Readlink(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return target
}

// TestREQBrokerConfig150_Links checks that installing either service creates
// both program-name links beside the binary as relative symbolic links,
// replaces a symbolic link that points elsewhere, and refuses a regular file
// without creating or changing any link.
func TestREQBrokerConfig150_Links(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("peer"))
		return
	}
	account := "peer"
	env := relayUserEnv(t, account)
	bin := linkTestDir(t, account)
	brokerLink := filepath.Join(filepath.Dir(bin), progname.Broker)
	relayLink := filepath.Join(filepath.Dir(bin), progname.Relay)
	waitUserManager(t, syscontainer.AccountUID(t, account))
	t.Cleanup(func() {
		_ = runProgramAs(t, account, env, bin, progname.Client, "uninstall", "--yes")
	})

	for _, c := range []struct {
		name    string
		program string
	}{
		{"peers-broker install", progname.Broker},
		{"peers-relay install", progname.Relay},
	} {
		t.Run(c.name, func(t *testing.T) {
			_ = runProgramAs(t, account, env, bin, progname.Broker, "remove")
			_ = runProgramAs(t, account, env, bin, progname.Relay, "remove")
			removeLink(t, brokerLink)
			removeLink(t, relayLink)

			if res := runProgramAs(t, account, env, bin, c.program, "install"); res.ExitCode != 0 {
				t.Fatalf("%s: exit %d\nstdout: %s\nstderr: %s", c.name, res.ExitCode, res.Stdout, res.Stderr)
			}
			for _, path := range []string{brokerLink, relayLink} {
				if target := linkTarget(t, path); target != "peers" {
					t.Errorf("%s points at %q, want the relative target peers", filepath.Base(path), target)
				}
			}

			before, err := os.Lstat(brokerLink)
			if err != nil {
				t.Fatalf("inspecting %s: %v", brokerLink, err)
			}
			if res := runProgramAs(t, account, env, bin, c.program, "install"); res.ExitCode != 0 {
				t.Fatalf("reinstalling: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
			}
			after, err := os.Lstat(brokerLink)
			if err != nil {
				t.Fatalf("inspecting %s after the reinstall: %v", brokerLink, err)
			}
			if !os.SameFile(before, after) || !after.ModTime().Equal(before.ModTime()) {
				t.Errorf("the reinstall rewrote the peers-broker link")
			}

			removeLink(t, brokerLink)
			if err := os.Symlink("/bin/true", brokerLink); err != nil {
				t.Fatalf("writing the other link: %v", err)
			}
			if res := runProgramAs(t, account, env, bin, c.program, "install"); res.ExitCode != 0 {
				t.Fatalf("reinstalling over another link: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
			}
			if target := linkTarget(t, brokerLink); target != "peers" {
				t.Errorf("the replaced peers-broker link points at %q, want peers", target)
			}

			removeLink(t, relayLink)
			const content = "keep this file"
			if err := os.WriteFile(relayLink, []byte(content), 0o644); err != nil {
				t.Fatalf("writing the regular file: %v", err)
			}
			if res := runProgramAs(t, account, env, bin, c.program, "install"); res.ExitCode == 0 {
				t.Fatalf("installing over a regular file succeeded")
			}
			if data, err := os.ReadFile(relayLink); err != nil || string(data) != content {
				t.Errorf("the regular file holds %q (error %v) after the failed install, want %q", data, err, content)
			}

			// The install refuses before changing anything: the missing link stays
			// missing and the regular file stays unchanged.
			removeLink(t, brokerLink)
			if err := os.WriteFile(relayLink, []byte(content), 0o644); err != nil {
				t.Fatalf("writing the regular file: %v", err)
			}
			if res := runProgramAs(t, account, env, bin, c.program, "install"); res.ExitCode == 0 {
				t.Fatalf("installing over a regular file succeeded")
			}
			if _, err := os.Lstat(brokerLink); !os.IsNotExist(err) {
				t.Errorf("the refused install created the peers-broker link (error %v)", err)
			}
			if data, err := os.ReadFile(relayLink); err != nil || string(data) != content {
				t.Errorf("the regular file holds %q (error %v) after the refused install, want %q", data, err, content)
			}
			removeLink(t, relayLink)
		})
	}

	t.Run("a copy named peers-broker is refused", func(t *testing.T) {
		// The copy must sit outside the temporary directory, or the install is
		// refused for that reason before it reaches the program-name check.
		dir := filepath.Join(syscontainer.AccountHome(t, account), "peers-copy-test")
		uid, gid := accountIDs(t, account)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("creating %s: %v", dir, err)
		}
		if err := os.Chown(dir, uid, gid); err != nil {
			t.Fatalf("chown %s: %v", dir, err)
		}
		refused := filepath.Join(dir, progname.Broker)
		t.Cleanup(func() {
			_ = os.Remove(refused)
			_ = os.Remove(dir)
		})
		data, err := os.ReadFile(bin)
		if err != nil {
			t.Fatalf("reading the copy source: %v", err)
		}
		if err := os.WriteFile(refused, data, 0o755); err != nil {
			t.Fatalf("writing the refused copy: %v", err)
		}
		if err := os.Chown(refused, uid, gid); err != nil {
			t.Fatalf("chown %s: %v", refused, err)
		}
		res := runProgramAs(t, account, env, refused, progname.Broker, "install")
		if res.ExitCode == 0 {
			t.Fatalf("installing from a copy named peers-broker succeeded")
		}
		if !strings.Contains(res.Stderr, "cannot link the program name") {
			t.Errorf("the refusal does not name the program-name refusal: %q", res.Stderr)
		}
		if _, err := os.Lstat(filepath.Join(dir, progname.Relay)); err == nil {
			t.Errorf("the refused install created peers-relay beside the copy")
		}
	})
}

// TestREQBrokerConfig152_Uninstall checks that uninstalling removes both
// program-name links beside the removed binary and leaves a regular file of
// either name.
func TestREQBrokerConfig152_Uninstall(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("peer"))
		return
	}
	account := "peer"
	env := relayUserEnv(t, account)
	bin := linkTestDir(t, account)
	brokerLink := filepath.Join(filepath.Dir(bin), progname.Broker)
	relayLink := filepath.Join(filepath.Dir(bin), progname.Relay)
	waitUserManager(t, syscontainer.AccountUID(t, account))

	t.Run("both links go", func(t *testing.T) {
		removeLink(t, brokerLink)
		removeLink(t, relayLink)
		if res := runProgramAs(t, account, env, bin, progname.Broker, "install"); res.ExitCode != 0 {
			t.Fatalf("peers-broker install: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
		}
		if res := runProgramAs(t, account, env, bin, progname.Client, "uninstall", "--yes"); res.ExitCode != 0 {
			t.Fatalf("peers uninstall: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
		}
		for _, path := range []string{bin, brokerLink, relayLink} {
			if _, err := os.Lstat(path); !os.IsNotExist(err) {
				t.Errorf("%s still exists after the uninstall (error %v)", path, err)
			}
		}
	})

	t.Run("a regular peers-relay file stays", func(t *testing.T) {
		// The uninstall above removed the binary; install a fresh copy.
		bin = linkTestDir(t, account)
		brokerLink = filepath.Join(filepath.Dir(bin), progname.Broker)
		relayLink = filepath.Join(filepath.Dir(bin), progname.Relay)
		removeLink(t, brokerLink)
		removeLink(t, relayLink)
		if res := runProgramAs(t, account, env, bin, progname.Broker, "install"); res.ExitCode != 0 {
			t.Fatalf("peers-broker install: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
		}
		const content = "keep this file"
		removeLink(t, relayLink)
		if err := os.WriteFile(relayLink, []byte(content), 0o644); err != nil {
			t.Fatalf("writing the regular file: %v", err)
		}
		if res := runProgramAs(t, account, env, bin, progname.Client, "uninstall", "--yes"); res.ExitCode != 0 {
			t.Fatalf("peers uninstall: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
		}
		if _, err := os.Lstat(bin); !os.IsNotExist(err) {
			t.Errorf("the binary still exists after the uninstall (error %v)", err)
		}
		if _, err := os.Lstat(brokerLink); !os.IsNotExist(err) {
			t.Errorf("peers-broker still exists after the uninstall (error %v)", err)
		}
		if data, err := os.ReadFile(relayLink); err != nil || string(data) != content {
			t.Errorf("the regular peers-relay file holds %q (error %v), want %q", data, err, content)
		}
		removeLink(t, relayLink)
	})
}
