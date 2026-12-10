//go:build e2e

package syscontainer

import (
	"net"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"

	"github.com/wangzw/peers/internal/testkit/socktest"
)

const startAndWaitHelperSocket = "SYSCONTAINER_START_AND_WAIT_HELPER_SOCKET"

// TestWriteSystemRelays checks that WriteSystemRelays installs
// /etc/peers/relays.yaml owned by root with mode 0600. It runs only inside the
// root system container, where /etc/peers is the test container's own
// directory.
func TestWriteSystemRelays(t *testing.T) {
	if !InContainer() || os.Geteuid() != 0 {
		t.Skip("WriteSystemRelays writes a root-owned /etc/peers/relays.yaml; it runs inside the root system container")
	}
	const body = "relays:\n  home:\n    address: relay.example.net:17444\n"
	WriteSystemRelays(t, body)
	t.Cleanup(func() { _ = os.Remove(systemRelaysPath) })

	info, err := os.Stat(systemRelaysPath)
	if err != nil {
		t.Fatalf("stat %s: %v", systemRelaysPath, err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("mode = %04o, want 0600", info.Mode().Perm())
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st.Uid != 0 || st.Gid != 0 {
		t.Errorf("owner = %v, want root:root", info.Sys())
	}
	data, err := os.ReadFile(systemRelaysPath)
	if err != nil {
		t.Fatalf("read %s: %v", systemRelaysPath, err)
	}
	if string(data) != body {
		t.Errorf("content = %q, want %q", data, body)
	}
}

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

// TestStartAndWaitAcceptsAnAnsweringProcessDespiteAReusedFile pins the rule that
// startAndWait decides readiness by the process that answers, not by the socket
// file: a killed Broker's file lies at the path and the started process answers
// on it.
func TestStartAndWaitAcceptsAnAnsweringProcessDespiteAReusedFile(t *testing.T) {
	socket := socktest.Path(t, "broker.sock")
	if err := os.WriteFile(socket, []byte("stale"), 0o600); err != nil {
		t.Fatalf("placing the stale socket file: %v", err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestStartAndWaitAnsweringHelper$", "-test.v")
	cmd.Env = append(os.Environ(), startAndWaitHelperSocket+"="+socket)
	startAndWaitWith(t, cmd, socket, "the test Broker", socketProbe{answerPID: socketAnswerPID})
}

// TestStartAndWaitAnsweringHelper is the child process
// TestStartAndWaitAcceptsAnAnsweringProcessDespiteAReusedFile starts. It
// replaces the stale file with a listening socket and answers every connection.
func TestStartAndWaitAnsweringHelper(t *testing.T) {
	socket := os.Getenv(startAndWaitHelperSocket)
	if socket == "" {
		t.Skip("helper process only")
	}
	if err := os.Remove(socket); err != nil {
		t.Fatalf("removing the stale socket file: %v", err)
	}
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("binding %s: %v", socket, err)
	}
	defer func() { _ = ln.Close() }()
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		_ = conn.Close()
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
