//go:build e2e && darwin

package syscontainer

import (
	"net"

	"golang.org/x/sys/unix"
)

// socketAnswerPID returns the pid of the process on the other end of conn, read
// with LOCAL_PEERPID: the Broker that holds the listening socket once conn
// reached it, or the process that connected when the Broker reads its caller. It
// returns 0 when the pid cannot be read.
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
		value, err := unix.GetsockoptInt(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERPID)
		if err == nil {
			pid = value
		}
	})
	return pid
}
