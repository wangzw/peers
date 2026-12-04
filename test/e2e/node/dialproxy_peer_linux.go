//go:build linux

package node

import (
	"net"

	"golang.org/x/sys/unix"
)

// peerPIDSupported reports whether peerPID can read the dialing process's pid.
func peerPIDSupported() bool { return true }

// peerPID returns the pid of the process on the other end of a unix
// connection, read with SO_PEERCRED, or 0 when it cannot be read.
func peerPID(conn net.Conn) int {
	unixConn, ok := conn.(*net.UnixConn)
	if !ok {
		return 0
	}
	raw, err := unixConn.SyscallConn()
	if err != nil {
		return 0
	}
	pid := 0
	_ = raw.Control(func(fd uintptr) {
		cred, err := unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
		if err == nil {
			pid = int(cred.Pid)
		}
	})
	return pid
}
