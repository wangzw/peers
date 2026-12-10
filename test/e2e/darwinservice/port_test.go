//go:build e2e_darwin

package darwinservice

import (
	"net"
	"testing"

	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
)

// TestSequentialTestsGetDistinctPorts reproduces the #565 race: a test's
// listener is still alive when the next test starts, so the next test must be
// given another port and must be able to bind it. A shared fixed port fails
// here with "bind: address already in use".
func TestSequentialTestsGetDistinctPorts(t *testing.T) {
	first := dsutil.FreeLoopbackAddr(t)
	firstListener, err := net.Listen("tcp", first)
	if err != nil {
		t.Fatalf("binding the first test's port %s: %v", first, err)
	}
	t.Cleanup(func() { _ = firstListener.Close() })

	second := dsutil.FreeLoopbackAddr(t)
	if second == first {
		t.Fatalf("the second test was given %s, the port the first test still listens on", second)
	}
	secondListener, err := net.Listen("tcp", second)
	if err != nil {
		t.Fatalf("binding the second test's port %s while the first test holds %s: %v", second, first, err)
	}
	_ = secondListener.Close()
}
