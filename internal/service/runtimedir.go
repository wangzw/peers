package service

import "github.com/wangzw/peers/internal/config"

// RuntimeDir returns the runtime directory of the account euid, applying the
// fallback rule.
func RuntimeDir(euid int) string {
	return config.RuntimeDir(euid)
}

// CheckRuntimeDir creates and checks the caller's runtime directory.
func CheckRuntimeDir() error {
	return config.CheckRuntimeDir()
}
