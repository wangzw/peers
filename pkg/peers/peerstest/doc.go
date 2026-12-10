// Package peerstest provides a scriptable fake of the Broker's Local gRPC
// service and socket-path helpers for tests. A Server listens on a Unix socket,
// answers each RPC from a Handlers value, records every unary request and the
// first frame of each RegisterAgent stream, and gives the test control of each
// RegisterAgent stream.
//
// The package is test-only: any package's test files may import it, and no
// non-test file may. The internal testkit is itself imported only by test
// files, so its own files may import it.
//
// The exported interface of this package is unstable: an incompatible change to
// it may come in a minor release, and such a change is listed in CHANGELOG.md.
package peerstest
