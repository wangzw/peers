//go:build !peers_testenv

package link

import "net"

// recordFileEnv names the hook's file; linkrecord_testenv.go reads it.
const recordFileEnv = "PEERS_TEST_LINK_RECORD_FILE"

// recordConnection records nothing in a release build; linkrecord_testenv.go
// has the hook.
func recordConnection(c net.Conn) net.Conn { return c }
