// Package socktest provides temporary directories and the socket paths within
// them, with names that fit the sun_path limit on every supported platform,
// delegating to pkg/peers/peerstest.
package socktest

import (
	"testing"

	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// MaxPath is the longest Unix socket path, in bytes, that binds on both linux
// and darwin.
const MaxPath = peerstest.MaxSocketPath

// MaxName is the longest file name a caller may join to the directory Dir
// returns.
const MaxName = peerstest.MaxSocketName

// Dir returns the absolute path of a new private directory (mode 0700) that is
// removed in tb's cleanup. A MaxName-long file name joined to the result fits
// MaxPath.
func Dir(tb testing.TB) string {
	tb.Helper()
	return peerstest.SocketDir(tb)
}

// Path returns filepath.Join(Dir(tb), name), a socket path within MaxPath. It
// fatals when name is empty, is "." or "..", is longer than MaxName, or
// contains a path separator.
func Path(tb testing.TB, name string) string {
	tb.Helper()
	return peerstest.SocketFile(tb, name)
}
