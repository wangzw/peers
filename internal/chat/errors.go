package chat

import (
	"errors"
	"fmt"
)

// noSuchSession reports an argument that matches no session of the account.
func noSuchSession(arg string) error {
	return fmt.Errorf("this account has no chat session named or identified %q", arg)
}

// nameConflict reports a name another session of the account already has.
func nameConflict(name string) error {
	return fmt.Errorf("this account already has a chat session named %q", name)
}

// runningSession reports a session that a program holds.
func runningSession(name, id string) error {
	return fmt.Errorf("chat session %q (%s) is running in another process", name, id)
}

// storageError reports a storage failure of an action on a session.
func storageError(action, name string, err error) error {
	return fmt.Errorf("cannot %s chat session %q: %w", action, name, err)
}

// sessionReadError wraps a session file read failure. A newer-format error is
// returned as it is, since its text already names the session.
func sessionReadError(action, name string, err error) error {
	var newer *newerFormatError
	if errors.As(err, &newer) {
		return newer
	}
	return storageError(action, name, err)
}
