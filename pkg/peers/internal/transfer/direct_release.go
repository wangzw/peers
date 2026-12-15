//go:build !peers_testenv

package transfer

import "os"

func testDirectCopyChangeSource(*os.File, uint64) {}

func testDirectCopyPause(uint64) {}

func testDirectCopyCompleted() {}

func testDirectCopyHashMismatch(*Part) {}
