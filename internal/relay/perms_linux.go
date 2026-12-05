//go:build linux

package relay

import (
	"errors"
	"os"
)

// readFileACL reads the file's POSIX access control list; tests replace it and
// production reads the system.posix_acl_access attribute.
var readFileACL = func(f *os.File) ([]byte, error) {
	return nil, errors.New("not implemented")
}

// checkFileACL checks the file's POSIX access control list against r.
func checkFileACL(f *os.File, r fileRule) error {
	return errors.New("not implemented")
}
