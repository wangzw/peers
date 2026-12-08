package localclient

import (
	"errors"
	"net"
	"os"
	"strings"
	"syscall"
	"testing"
)

// TestSystemPeerUIDRejectsNonUnixConn rejects a connection that is not a Unix
// socket.
func TestSystemPeerUIDRejectsNonUnixConn(t *testing.T) {
	client, server := net.Pipe()
	defer func() { _ = client.Close() }()
	defer func() { _ = server.Close() }()

	if _, err := systemPeerUID(client); err == nil || !strings.Contains(err.Error(), "not a Unix socket") {
		t.Fatalf("systemPeerUID(pipe) error = %v, want it to reject a non-Unix connection", err)
	}
}

// TestPeerUIDFromFDRejectsBadDescriptor reports EBADF for a bad descriptor and
// the account for a real socket.
func TestPeerUIDFromFDRejectsBadDescriptor(t *testing.T) {
	if _, err := peerUIDFromFD(-1); !errors.Is(err, syscall.EBADF) {
		t.Fatalf("peerUIDFromFD(-1) = %v, want EBADF", err)
	}

	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("socketpair: %v", err)
	}
	defer func() {
		_ = syscall.Close(fds[0])
		_ = syscall.Close(fds[1])
	}()
	uid, err := peerUIDFromFD(fds[0])
	if err != nil {
		t.Fatalf("peerUIDFromFD(socket) = %v, want nil", err)
	}
	if uid != uint32(os.Geteuid()) {
		t.Fatalf("peerUIDFromFD(socket) = %d, want %d", uid, os.Geteuid())
	}
}
