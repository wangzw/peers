//go:build !peers_testenv

package broker

func forceSealedDirectCopy() bool { return false }

func forceDirectTransport() bool { return false }

func forceHandoffFailure() bool { return false }

func testMaybeDropLocal(dirs []fileDirection) []fileDirection { return dirs }

func testBrokerForwardedRecord([]byte) {}

func testMaybeWrapDirectPair(fd0, fd1 int) (int, int, error) { return fd0, fd1, nil }
