//go:build !peers_testenv

package broker

func forceSealedDirectCopy() bool { return false }

func testMaybeDropLocal(dirs []fileDirection) []fileDirection { return dirs }
