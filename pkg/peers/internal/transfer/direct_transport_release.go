//go:build !peers_testenv

package transfer

import "github.com/wangzw/peers/pkg/peers/localpb"

func testDirectTransportNoConnect() bool                    { return false }
func testDirectTransportHello(*localpb.DirectTransferHello) {}
func testDirectTransportCapability() bool                   { return true }
func testDirectTransportDropAfter(uint64) bool              { return false }
func testDirectTransportPause(uint64)                       {}
func testDirectTransportCompleted()                         {}
