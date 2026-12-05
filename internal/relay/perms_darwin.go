//go:build darwin

package relay

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// securityACLAttribute is where macOS stores a file's security access control
// list.
const securityACLAttribute = "com.apple.system.Security"

// readSecurityACL returns the size of the file's macOS security access control
// list attribute; tests replace it and production reads the attribute.
var readSecurityACL = func(f *os.File) (int, error) {
	return unix.Fgetxattr(int(f.Fd()), securityACLAttribute, nil)
}

// checkFileACL checks the file's macOS access control list against r.
func checkFileACL(f *os.File, r fileRule) error {
	return checkFileACLWith(f, r, readSecurityACL, os.Geteuid())
}

// checkFileACLWith checks the file's macOS access control list against r,
// taking the attribute reader and the effective user id so its tests state a
// non-root read the system refuses without running as root. A non-zero
// attribute fails at any level; only root may read it, so a non-root EPERM or
// EACCES passes and the owner, group and mode checks still decide.
func checkFileACLWith(f *os.File, r fileRule, readACL func(*os.File) (int, error), euid int) error {
	size, err := readACL(f)
	if err != nil {
		if errors.Is(err, unix.ENOATTR) || errors.Is(err, unix.ENOTSUP) {
			return nil
		}
		if euid != 0 && (errors.Is(err, unix.EPERM) || errors.Is(err, unix.EACCES)) {
			return nil
		}
		return fmt.Errorf("cannot read the access control list of %s: %w", f.Name(), err)
	}
	if size <= 0 {
		return nil
	}
	gid, err := fileGID(f)
	if err != nil {
		return fmt.Errorf("cannot read the access control list of %s: %w", f.Name(), err)
	}
	return errors.New(aclText(f.Name(), ruleOfFile(r), r.expectedMode(), gid, "chmod -N"))
}
