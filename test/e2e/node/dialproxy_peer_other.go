//go:build !linux && !darwin

package node

import "net"

// peerPIDSupported reports that peerPID is not available on this platform.
func peerPIDSupported() bool { return false }

// peerPID returns 0 where the dialing process's pid is not read.
func peerPID(net.Conn) int { return 0 }
