package config

import "path/filepath"

// ChatDir returns the calling process's account's chat session directory,
// <home>/.peers/chat, with the home directory found as for the user form. It
// does not depend on Load or on whether the account has a user-level
// installation.
func ChatDir() (string, error) {
	home, err := userHomeDir(homeDirSource)
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".peers", "chat"), nil
}
