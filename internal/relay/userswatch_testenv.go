//go:build peers_testenv

package relay

import (
	"errors"
	"os"
)

// usersWatchInjectionEnv names the variable end-to-end tests set to inject a
// silent or failing users file watch.
const usersWatchInjectionEnv = "PEERS_TEST_RELAY_USERS_WATCH"

// usersWatchInjection returns the injected watch mode, read once at start.
func usersWatchInjection() string { return os.Getenv(usersWatchInjectionEnv) }

// usersWatchInjectedFailure is the reason every injected watch setup fails.
func usersWatchInjectedFailure() error {
	return errors.New("injected by " + usersWatchInjectionEnv)
}
