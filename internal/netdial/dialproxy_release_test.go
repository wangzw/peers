//go:build !peers_testenv

package netdial

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	releaseChildEnv  = "PEERS_NETDIAL_RELEASE_CHILD"
	releaseTargetEnv = "PEERS_NETDIAL_RELEASE_TARGET"
	releaseProxyVar  = "PEERS_TEST_DIAL_PROXY"
)

// TestDialContextDialsDirectly checks the release dial in the test process, so
// the dialing path counts toward coverage.
func TestDialContextDialsDirectly(t *testing.T) {
	target, connected := startTarget(t)
	conn, err := DialContext(context.Background(), "tcp", target)
	if err != nil {
		t.Fatalf("DialContext: %v", err)
	}
	_ = conn.Close()
	select {
	case <-connected:
	case <-time.After(5 * time.Second):
		t.Fatal("the dialed listener saw no connection")
	}
}

// TestReleaseBuildIgnoresDialProxy checks that a build without the
// peers_testenv tag dials the named target directly even with the proxy
// variable set, and that the proxy sees nothing.
func TestReleaseBuildIgnoresDialProxy(t *testing.T) {
	if os.Getenv(releaseChildEnv) == "1" {
		conn, err := DialContext(WithPurpose(context.Background(), PurposeRelayRequest), "tcp", os.Getenv(releaseTargetEnv))
		if err != nil {
			t.Fatalf("release dial: %v", err)
		}
		_ = conn.Close()
		return
	}

	target, connected := startTarget(t)
	socket, proxied := startUnixListener(t)

	cmd := exec.Command(os.Args[0], "-test.run=^TestReleaseBuildIgnoresDialProxy$", "-test.v")
	cmd.Env = childEnv(
		releaseChildEnv+"=1",
		releaseProxyVar+"="+socket,
		releaseTargetEnv+"="+target,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("release-build child failed: %v\n%s", err, out)
	}
	// The explicit PASS line catches a -test.run pattern that matches nothing.
	if !strings.Contains(string(out), "--- PASS: TestReleaseBuildIgnoresDialProxy") {
		t.Fatalf("child did not run the test:\n%s", out)
	}
	select {
	case <-connected:
	case <-time.After(5 * time.Second):
		t.Fatal("the release build did not dial the target directly")
	}
	select {
	case <-proxied:
		t.Fatal("the release build dialed the test proxy")
	case <-time.After(100 * time.Millisecond):
	}
}

// startTarget listens on a loopback port and signals on the returned channel
// for the first accepted connection.
func startTarget(t *testing.T) (string, <-chan struct{}) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening on loopback: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	connected := make(chan struct{}, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		connected <- struct{}{}
		_ = conn.Close()
	}()
	return listener.Addr().String(), connected
}

// TestWithPurposeKeepsContext checks that WithPurpose keeps the parent
// context's deadline, cancellation and values.
func TestWithPurposeKeepsContext(t *testing.T) {
	type ctxKey struct{}
	parent, cancel := context.WithTimeout(context.WithValue(context.Background(), ctxKey{}, "value"), time.Minute)
	defer cancel()
	ctx := WithPurpose(parent, PurposeRelayRequest)
	wantDeadline, _ := parent.Deadline()
	gotDeadline, ok := ctx.Deadline()
	if !ok || !gotDeadline.Equal(wantDeadline) {
		t.Fatalf("WithPurpose deadline = (%v, %v), want the parent's %v", gotDeadline, ok, wantDeadline)
	}
	if got := ctx.Value(ctxKey{}); got != "value" {
		t.Fatalf("WithPurpose value = %v, want the parent's value", got)
	}

	parentCancel, cancelParent := context.WithCancel(context.Background())
	defer cancelParent()
	ctx = WithPurpose(parentCancel, PurposeRelayData)
	cancelParent()
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("WithPurpose lost the parent's cancellation")
	}
}

// startUnixListener listens on a short unix socket path standing in for the
// dial proxy and signals on the returned channel if anything connects.
func startUnixListener(t *testing.T) (string, <-chan struct{}) {
	t.Helper()
	socket := filepath.Join(shortTempDir(t), "proxy.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listening on %s: %v", socket, err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	connected := make(chan struct{}, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		connected <- struct{}{}
		_ = conn.Close()
	}()
	return socket, connected
}

// shortTempDir returns a temporary directory rooted at /tmp, because t.TempDir
// sits under /var/folders on macOS and overflows the roughly 104-byte unix
// socket path limit.
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "netdial-test-")
	if err != nil {
		t.Fatalf("creating short temporary directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// childEnv returns the current environment with the given entries replaced, so
// a value present before the test cannot shadow the one the child needs.
func childEnv(overrides ...string) []string {
	blocked := make(map[string]bool, len(overrides))
	for _, kv := range overrides {
		blocked[strings.SplitN(kv, "=", 2)[0]] = true
	}
	env := make([]string, 0, len(os.Environ())+len(overrides))
	for _, kv := range os.Environ() {
		if !blocked[strings.SplitN(kv, "=", 2)[0]] {
			env = append(env, kv)
		}
	}
	return append(env, overrides...)
}
