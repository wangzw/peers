//go:build e2e && !linux && !darwin

package syscontainer

import "net"

// socketAnswerPID reports 0: this platform has no peer pid, so readiness falls
// back to a successful connection.
func socketAnswerPID(net.Conn) int { return 0 }
