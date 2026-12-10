//go:build e2e_darwin

package dsutil

import (
	"net"
	"sync"
	"testing"
)

// handedOutPorts records the loopback ports FreeLoopbackAddr returned in this
// process. Two tests that ask in sequence therefore never share a port even
// when the kernel would hand the same ephemeral port out twice.
var handedOutPorts = struct {
	sync.Mutex
	ports map[int]bool
}{ports: make(map[int]bool)}

// FreeLoopbackAddr returns a free 127.0.0.1:port address the caller can write
// into a service's configuration. It closes the probed listener before
// returning, so the service may bind the address, and it never returns a port
// this process returned before.
func FreeLoopbackAddr(t *testing.T) string {
	t.Helper()
	for {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("finding a free loopback port: %v", err)
		}
		addr := listener.Addr().String()
		port := listener.Addr().(*net.TCPAddr).Port
		if err := listener.Close(); err != nil {
			t.Fatalf("releasing the probed loopback port %s: %v", addr, err)
		}
		handedOutPorts.Lock()
		taken := handedOutPorts.ports[port]
		if !taken {
			handedOutPorts.ports[port] = true
		}
		handedOutPorts.Unlock()
		if !taken {
			return addr
		}
	}
}
