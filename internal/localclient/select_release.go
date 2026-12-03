//go:build !peers_testenv

package localclient

import "context"

// findNamedSocket is a no-op: a release build has no environment variable that
// names a socket, so selection depends only on the calling account.
func (*selector) findNamedSocket(context.Context) (Target, bool, error) {
	return Target{}, false, nil
}
