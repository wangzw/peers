//go:build e2e

package syscontainer

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/testkit/socktest"
)

const startAndWaitHelperSocket = "SYSCONTAINER_START_AND_WAIT_HELPER_SOCKET"

// TestStartAndWaitRejectsAStaleSocket pins the rule that startAndWait returns
// only once the process it started is accepting on a socket of its own. The
// socket path holds a stale file and the process exits 8 without creating one,
// so the helper must fail with the process's stderr instead of returning a
// Proc. The helper runs in a child test process because startAndWait fails the
// test it is given.
func TestStartAndWaitRejectsAStaleSocket(t *testing.T) {
	socket := socktest.Path(t, "broker.sock")
	if err := os.WriteFile(socket, []byte("stale"), 0o600); err != nil {
		t.Fatalf("placing the stale socket file: %v", err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestStartAndWaitStaleSocketHelper$", "-test.v")
	cmd.Env = append(os.Environ(), startAndWaitHelperSocket+"="+socket)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("startAndWait returned although the process exited without creating %s:\n%s", socket, out)
	}
	for _, want := range []string{"exited before creating", "exit status 8", "the forced Broker stderr"} {
		if !strings.Contains(string(out), want) {
			t.Fatalf("the helper's failure does not carry %q:\n%s", want, out)
		}
	}
}

// TestStartAndWaitStaleSocketHelper is the child process
// TestStartAndWaitRejectsAStaleSocket starts. It exits at once unless the parent
// names the socket path.
func TestStartAndWaitStaleSocketHelper(t *testing.T) {
	socket := os.Getenv(startAndWaitHelperSocket)
	if socket == "" {
		t.Skip("helper process only")
	}
	startAndWait(t, exec.Command("sh", "-c", "echo 'the forced Broker stderr' >&2; exit 8"), socket, "the forced Broker")
}

// TestSocketIdentitySameFile checks that two identities name the same file only
// when the device, inode and modification time all match.
func TestSocketIdentitySameFile(t *testing.T) {
	file := socketIdentity{dev: 1, ino: 42, modNano: 1000, ok: true}
	tests := []struct {
		name   string
		now    socketIdentity
		before socketIdentity
		want   bool
	}{
		{"the same file", file, file, true},
		{"a new modification time", socketIdentity{dev: 1, ino: 42, modNano: 1001, ok: true}, file, false},
		{"a different inode", socketIdentity{dev: 1, ino: 43, modNano: 1000, ok: true}, file, false},
		{"a different device", socketIdentity{dev: 2, ino: 42, modNano: 1000, ok: true}, file, false},
		{"no file now", socketIdentity{}, file, false},
		{"no file before", file, socketIdentity{}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.now.sameFile(tt.before); got != tt.want {
				t.Errorf("sameFile(%+v, %+v) = %v, want %v", tt.now, tt.before, got, tt.want)
			}
		})
	}
}

// TestSudoEnvEntries checks the entries SudoEnv gives a root command for an
// account it resolves. It resolves root, which every host has, so the test needs
// no image.
func TestSudoEnvEntries(t *testing.T) {
	got := SudoEnv(t, "root")
	want := map[string]string{
		"SUDO_USER": "root",
		"SUDO_UID":  "0",
		"SUDO_GID":  "0",
		"PATH":      sudoSecurePath,
	}
	seen := map[string]bool{}
	for _, entry := range got {
		name, value, ok := strings.Cut(entry, "=")
		if !ok {
			t.Fatalf("entry %q is not NAME=value", entry)
		}
		if wantValue, ok := want[name]; ok {
			if value != wantValue {
				t.Errorf("%s = %q, want %q", name, value, wantValue)
			}
			seen[name] = true
		}
	}
	for name := range want {
		if !seen[name] {
			t.Errorf("SudoEnv is missing %s", name)
		}
	}
}
