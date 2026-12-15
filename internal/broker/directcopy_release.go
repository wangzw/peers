//go:build !peers_testenv

package broker

func forceSealedDirectCopy() bool { return false }

func forceDirectTransport() bool { return false }

func forceHandoffFailure() bool { return false }

func testMaybeDropLocal(dirs []fileDirection) []fileDirection { return dirs }

func testBrokerForwardedRecord() {}
