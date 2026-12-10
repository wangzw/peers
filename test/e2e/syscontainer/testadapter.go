//go:build e2e

package syscontainer

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

const (
	// TestAdapterRole is the value of PEERS_E2E_ROLE that selects the test
	// adapter role.
	TestAdapterRole = "test-adapter"

	testAdapterRoleEnv         = "PEERS_E2E_ROLE"
	testAdapterCtlSocketEnv    = "PEERS_E2E_CTL_SOCKET"
	testAdapterBrokerSocketEnv = "PEERS_E2E_BROKER_SOCKET"
	testAdapterSystemEnv       = "PEERS_E2E_BROKER_SYSTEM"
	testAdapterCopiedPath      = "/tmp/ap-e2e-test-adapter"
	testAdapterStopBound       = 5 * time.Second
)

// StartTestAdapter runs the calling test binary as account in the test-adapter
// role and returns a test adapter driven over that process's control socket.
// An empty brokerSocket lets the process select its Broker by its account.
func StartTestAdapter(t *testing.T, account, brokerSocket string, system bool) *harness.TestAdapter {
	t.Helper()
	if !InContainer() {
		t.Fatalf("syscontainer: StartTestAdapter runs inside the container")
	}
	exe := testAdapterBinary(t)

	dir := socktest.Dir(t)
	if err := os.Chmod(dir, 0o777); err != nil {
		t.Fatalf("syscontainer: opening %s to the test adapter account: %v", dir, err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	ctlSocket := filepath.Join(dir, "ctl.sock")

	env := []string{
		testAdapterRoleEnv + "=" + TestAdapterRole,
		testAdapterCtlSocketEnv + "=" + ctlSocket,
	}
	if brokerSocket != "" {
		env = append(env, testAdapterBrokerSocketEnv+"="+brokerSocket)
	}
	if system {
		env = append(env, testAdapterSystemEnv+"=1")
	}

	cmd := Command(account, env, exe)
	stdinReader, stdinWriter, err := os.Pipe()
	if err != nil {
		t.Fatalf("syscontainer: creating the test adapter's standard input: %v", err)
	}
	cmd.Stdin = stdinReader
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		_ = stdinReader.Close()
		_ = stdinWriter.Close()
		t.Fatalf("syscontainer: starting the test adapter as %s: %v", account, err)
	}
	_ = stdinReader.Close()

	exited := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		_ = stdinWriter.Close()
		select {
		case <-exited:
		case <-time.After(testAdapterStopBound):
			t.Errorf("syscontainer: the test adapter of %s did not exit within %s; killing it", account, testAdapterStopBound)
			if err := procsig.SendSignal(cmd.Process.Pid, syscall.SIGKILL); err != nil {
				t.Logf("syscontainer: killing the test adapter of %s: %v", account, err)
			}
			select {
			case <-exited:
			case <-time.After(testAdapterStopBound):
				t.Errorf("syscontainer: the test adapter of %s did not exit after SIGKILL", account)
			}
		}
		if t.Failed() && stderr.Len() > 0 {
			t.Logf("the test adapter process's stderr:\n%s", strings.TrimSpace(stderr.String()))
		}
	})

	WaitFor(t, "test-adapter control socket "+ctlSocket, func() bool {
		select {
		case <-exited:
			t.Fatalf("syscontainer: the test adapter of %s exited before creating %s: %v\n%s",
				account, ctlSocket, waitErr, strings.TrimSpace(stderr.String()))
		default:
		}
		_, err := os.Stat(ctlSocket)
		return err == nil
	})

	client := ctl.Dial(ctlSocket)
	t.Cleanup(client.Close)
	return harness.ControlTestAdapter(t, client, node.TestAdapterSpec{})
}

// RunTestAdapterRole serves the control protocol for a fresh set of test
// adapters until standard input closes.
func RunTestAdapterRole() int {
	ctlSocket := os.Getenv(testAdapterCtlSocketEnv)
	if ctlSocket == "" {
		fmt.Fprintf(os.Stderr, "test-adapter: %s is not set\n", testAdapterCtlSocketEnv)
		return 2
	}
	spec := node.TestAdapterSpec{
		BrokerSocket: os.Getenv(testAdapterBrokerSocketEnv),
		System:       os.Getenv(testAdapterSystemEnv) != "",
	}
	adapters := node.NewTestAdapters(spec, nil)
	listener, err := net.Listen("unix", ctlSocket)
	if err != nil {
		fmt.Fprintf(os.Stderr, "test-adapter: listening on %s: %v\n", ctlSocket, err)
		return 1
	}
	server := &http.Server{Handler: ctl.NewAdapterHandler(adapters)}
	go func() { _ = server.Serve(listener) }()

	_, _ = io.Copy(io.Discard, os.Stdin)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), testAdapterStopBound)
	defer cancel()
	_ = server.Shutdown(shutdownCtx)
	adapters.Close()
	return 0
}

var (
	testAdapterOnce sync.Once
	testAdapterPath string
	testAdapterErr  error
)

func testAdapterBinary(t *testing.T) string {
	t.Helper()
	testAdapterOnce.Do(func() {
		testAdapterPath, testAdapterErr = copyTestAdapterBinary(os.Args[0], testAdapterCopiedPath)
	})
	if testAdapterErr != nil {
		t.Fatalf("syscontainer: preparing the test adapter binary: %v", testAdapterErr)
	}
	return testAdapterPath
}

func copyTestAdapterBinary(src, dst string) (string, error) {
	in, err := os.Open(src)
	if err != nil {
		return "", fmt.Errorf("opening %s: %w", src, err)
	}
	defer func() { _ = in.Close() }()

	//tmp:allow the adapter binary another account executes inside the container
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
	if err != nil {
		return "", fmt.Errorf("creating %s: %w", dst, err)
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return "", fmt.Errorf("copying the test binary to %s: %w", dst, err)
	}
	if err := out.Close(); err != nil {
		return "", fmt.Errorf("closing %s: %w", dst, err)
	}
	if err := os.Chmod(dst, 0o755); err != nil {
		return "", fmt.Errorf("chmod %s: %w", dst, err)
	}
	return dst, nil
}
