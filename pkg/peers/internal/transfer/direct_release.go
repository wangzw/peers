//go:build !peers_testenv

package transfer

import "os"

func testDirectCopyChangeSource(*os.File, uint64) {}

func testDirectCopyHashMismatch(*Part) {}
