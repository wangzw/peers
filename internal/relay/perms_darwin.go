//go:build darwin

package relay

import (
	"errors"
	"os"
)

// readSecurityACL returns the size of the file's macOS security access control
// list attribute; tests replace it and production reads the attribute.
var readSecurityACL = func(f *os.File) (int, error) {
	return 0, errors.New("not implemented")
}

// checkFileACL checks the file's macOS access control list against r.
func checkFileACL(f *os.File, r fileRule) error {
	return errors.New("not implemented")
}

// checkFileACLWith checks the file's macOS access control list against r,
// taking the attribute reader and the effective user id so its tests state a
// non-root read the system refuses without running as root.
func checkFileACLWith(f *os.File, r fileRule, readACL func(*os.File) (int, error), euid int) error {
	return errors.New("not implemented")
}
