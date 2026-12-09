//go:build e2e_darwin

package darwinservice

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
)

// removeProgramNameLinks removes the two program-name links beside the
// installed binary, so a scenario about creating them starts with none.
func removeProgramNameLinks(t *testing.T) {
	t.Helper()
	for _, name := range []string{"peers-broker", "peers-relay"} {
		if err := os.Remove(filepath.Join(filepath.Dir(installedBinary), name)); err != nil && !os.IsNotExist(err) {
			t.Fatalf("removing the %s link: %v", name, err)
		}
	}
}

// TestREQBrokerConfig150_Links checks that installing either service creates
// both program-name links beside the binary as relative symbolic links,
// replaces a link that points elsewhere, and refuses a regular file.
func TestREQBrokerConfig150_Links(t *testing.T) {
	want := filepath.Base(installedBinary)
	for _, c := range []struct {
		name    string
		program string
	}{
		{"peers-broker install", "peers-broker"},
		{"peers-relay install", "peers-relay"},
	} {
		t.Run(c.name, func(t *testing.T) {
			resetUserService(t)
			t.Cleanup(func() { resetUserService(t) })
			removeProgramNameLinks(t)
			t.Cleanup(func() { removeProgramNameLinks(t) })

			if res := dsutil.RunProgram(t, installedBinary, c.program, "install"); res.ExitCode != 0 {
				t.Fatalf("%s: exit %d\nstdout: %s\nstderr: %s", c.name, res.ExitCode, res.Stdout, res.Stderr)
			}
			brokerLink := filepath.Join(filepath.Dir(installedBinary), "peers-broker")
			relayLink := filepath.Join(filepath.Dir(installedBinary), "peers-relay")
			for _, path := range []string{brokerLink, relayLink} {
				info, err := os.Lstat(path)
				if err != nil {
					t.Fatalf("the %s link does not exist: %v", filepath.Base(path), err)
				}
				if info.Mode()&os.ModeSymlink == 0 {
					t.Fatalf("%s is not a symbolic link", path)
				}
				target, err := os.Readlink(path)
				if err != nil {
					t.Fatalf("reading the %s link: %v", path, err)
				}
				if target != want {
					t.Errorf("%s points at %q, want the relative target %q", path, target, want)
				}
			}

			// A second installation leaves a link whose target already names the
			// binary unchanged.
			before, err := os.Lstat(brokerLink)
			if err != nil {
				t.Fatalf("inspecting the peers-broker link: %v", err)
			}
			if res := dsutil.RunProgram(t, installedBinary, c.program, "install"); res.ExitCode != 0 {
				t.Fatalf("reinstalling: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
			}
			after, err := os.Lstat(brokerLink)
			if err != nil {
				t.Fatalf("inspecting the peers-broker link after the reinstall: %v", err)
			}
			if !os.SameFile(before, after) || !after.ModTime().Equal(before.ModTime()) {
				t.Errorf("the reinstall rewrote the peers-broker link")
			}

			// A symbolic link to another file is replaced.
			if err := os.Remove(brokerLink); err != nil {
				t.Fatalf("removing the peers-broker link: %v", err)
			}
			if err := os.Symlink("/bin/true", brokerLink); err != nil {
				t.Fatalf("writing the other link: %v", err)
			}
			if res := dsutil.RunProgram(t, installedBinary, c.program, "install"); res.ExitCode != 0 {
				t.Fatalf("reinstalling over another link: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
			}
			if target, err := os.Readlink(brokerLink); err != nil || target != want {
				t.Errorf("the replaced peers-broker link points at %q (error %v), want %q", target, err, want)
			}

			// A regular file of the name makes the installation fail and stays as
			// it was.
			if err := os.Remove(relayLink); err != nil {
				t.Fatalf("removing the peers-relay link: %v", err)
			}
			const content = "keep this file"
			if err := os.WriteFile(relayLink, []byte(content), 0o644); err != nil {
				t.Fatalf("writing the regular file: %v", err)
			}
			if res := dsutil.RunProgram(t, installedBinary, c.program, "install"); res.ExitCode == 0 {
				t.Fatalf("installing over a regular file succeeded")
			}
			data, err := os.ReadFile(relayLink)
			if err != nil {
				t.Fatalf("reading the regular file: %v", err)
			}
			if string(data) != content {
				t.Errorf("the regular file holds %q after the failed install, want %q", data, content)
			}

			// With a regular file named peers-relay in place the install refuses
			// before creating any link: peers-broker is not created and the regular
			// file is unchanged.
			if err := os.Remove(brokerLink); err != nil && !os.IsNotExist(err) {
				t.Fatalf("removing the peers-broker link: %v", err)
			}
			if err := os.WriteFile(relayLink, []byte(content), 0o644); err != nil {
				t.Fatalf("writing the regular file: %v", err)
			}
			if res := dsutil.RunProgram(t, installedBinary, c.program, "install"); res.ExitCode == 0 {
				t.Fatalf("installing over a regular file succeeded")
			}
			if _, err := os.Lstat(brokerLink); !os.IsNotExist(err) {
				t.Errorf("the refused install created peers-broker (error %v)", err)
			}
			if data, err := os.ReadFile(relayLink); err != nil || string(data) != content {
				t.Errorf("the regular file holds %q (error %v) after the refused install, want %q", data, err, content)
			}

			// A copy of the binary named peers-broker is refused and neither name is
			// created beside it. The copy must sit outside the temporary directory,
			// or the install is refused for that reason before the program-name check.
			copyDir := filepath.Join(os.Getenv("HOME"), "peers-copy-test")
			if err := os.MkdirAll(copyDir, 0o755); err != nil {
				t.Fatalf("creating %s: %v", copyDir, err)
			}
			copyPath := filepath.Join(copyDir, "peers-broker")
			t.Cleanup(func() {
				_ = os.Remove(copyPath)
				_ = os.Remove(copyDir)
			})
			binary, err := os.ReadFile(installedBinary)
			if err != nil {
				t.Fatalf("reading the binary: %v", err)
			}
			if err := os.WriteFile(copyPath, binary, 0o755); err != nil {
				t.Fatalf("writing the copy: %v", err)
			}
			res := dsutil.RunProgram(t, copyPath, "peers-broker", "install")
			if res.ExitCode == 0 {
				t.Fatalf("installing from a copy named peers-broker succeeded")
			}
			if !strings.Contains(res.Stderr, "cannot link the program name") {
				t.Errorf("the refusal does not name the program-name refusal: %q", res.Stderr)
			}
			if _, err := os.Lstat(filepath.Join(copyDir, "peers-relay")); err == nil {
				t.Errorf("the refused install created peers-relay beside the copy")
			}
		})
	}
}
