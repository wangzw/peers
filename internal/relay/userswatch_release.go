//go:build !peers_testenv

package relay

import "errors"

// usersWatchInjection returns no injected mode in a release build, which has no
// injection variable.
func usersWatchInjection() string { return "" }

// usersWatchInjectedFailure is never reached in a release build, whose
// injection returns no mode.
func usersWatchInjectedFailure() error {
	return errors.New("the users watch injection is unavailable in a release build")
}
