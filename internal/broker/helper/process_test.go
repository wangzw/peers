package helper

import (
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/helperpb"
)

// processTimeout is the fallback for a wait that will never complete; the success path never spends it, so a larger value costs nothing.
const processTimeout = 30 * time.Second

func testRoleEnv(role string) []string {
	env := make([]string, 0, len(os.Environ())+1)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "PEERS_TEST_HELPER_ROLE=") {
			continue
		}
		env = append(env, kv)
	}
	return append(env, "PEERS_TEST_HELPER_ROLE="+role)
}

type testRoleProcess struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.Reader

	stdinOnce sync.Once
	waitOnce  sync.Once
	waitErr   error
}

func startTestRole(t *testing.T, role string) *testRoleProcess {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	cmd := exec.Command(exe)
	cmd.Env = testRoleEnv(role)
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe for %s child: %v", role, err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe for %s child: %v", role, err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting %s child: %v", role, err)
	}
	p := &testRoleProcess{cmd: cmd, stdin: stdin, stdout: stdout}
	t.Cleanup(func() {
		p.closeStdin()
		_ = cmd.Process.Kill()
		_ = p.wait()
	})
	return p
}

func (p *testRoleProcess) closeStdin() {
	p.stdinOnce.Do(func() { _ = p.stdin.Close() })
}

func (p *testRoleProcess) wait() error {
	p.waitOnce.Do(func() { p.waitErr = p.cmd.Wait() })
	return p.waitErr
}

func (p *testRoleProcess) waitWithin(t *testing.T) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- p.wait() }()
	select {
	case err := <-done:
		return err
	case <-time.After(processTimeout):
		_ = p.cmd.Process.Kill()
		if err := <-done; err != nil {
			t.Logf("test child exited after kill: %v", err)
		}
		t.Fatalf("test child did not exit within %v", processTimeout)
		return nil
	}
}

// TestProcessAccessCheckAllowedAndDenied checks that the access-check child allows the same read-only (0400) file for read and refuses it for write.
func TestProcessAccessCheckAllowedAndDenied(t *testing.T) {
	skipUnlessAccessChecksAreMeaningful(t)

	path := writeAccessTestFile(t, t.TempDir(), "config.yaml", 0o400)
	cases := []struct {
		name   string
		access helperpb.Access
		want   bool
	}{
		{"read", helperpb.Access_ACCESS_READ, true},
		{"write", helperpb.Access_ACCESS_WRITE, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := runAccessCheckChild(t, &helperpb.AccessCheckRequest{
				ProtocolVersion: helperpb.ProtocolVersion,
				Path:            path,
				Access:          tc.access,
			})
			if got := resp.GetAllowed(); got != tc.want {
				t.Errorf("allowed = %v, want %v", got, tc.want)
			}
			if got := resp.GetError(); got != "" {
				t.Errorf("error = %q, want empty", got)
			}
			if got, want := resp.GetUid(), uint32(os.Getuid()); got != want {
				t.Errorf("uid = %d, want %d", got, want)
			}
			if got, want := resp.GetProtocolVersion(), helperpb.ProtocolVersion; got != want {
				t.Errorf("protocol version = %d, want %d", got, want)
			}
		})
	}
}

func runAccessCheckChild(t *testing.T, req *helperpb.AccessCheckRequest) *helperpb.AccessCheckResponse {
	t.Helper()
	child := startTestRole(t, "access-check")
	if err := newMsgWriter(child.stdin).write(req); err != nil {
		t.Fatalf("writing request: %v", err)
	}
	child.closeStdin()

	var resp helperpb.AccessCheckResponse
	done := make(chan error, 1)
	go func() { done <- newMsgReader(child.stdout).read(&resp) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("reading response: %v", err)
		}
	case <-time.After(processTimeout):
		t.Fatal("timed out waiting for the access check response")
	}
	if err := child.waitWithin(t); err != nil {
		t.Fatalf("access check exited with %v", err)
	}
	return &resp
}
