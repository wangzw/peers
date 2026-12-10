//go:build e2e && linux

package syscontainer

import (
	"net"

	"golang.org/x/sys/unix"
)

// socketAnswerPID returns the pid of the process on the other end of conn, read
// with SO_PEERCRED: the Broker that holds the listening socket once conn reached
// it, or the process that connected when the Broker reads its caller. It returns
// 0 when the pid cannot be read.
func socketAnswerPID(conn net.Conn) int {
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
