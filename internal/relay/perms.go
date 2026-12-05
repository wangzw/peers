package relay

import (
	"errors"
	"os"
)

// fileRule is the owner, group and mode a relay file must have. HasGroup is
// false when any group is accepted. OwnerOnly checks only that the file is a
// regular file of the required owner, skipping the group, the permission bits
// and the access control list.
type fileRule struct {
	Level     Level
	UID       uint32
	User      string
	GID       uint32
	Group     string
	HasGroup  bool
	OwnerOnly bool
}

// dirRule is the owner, group and mode the relay's data directory must have.
// HasGroup is false when any group is accepted.
type dirRule struct {
	Level    Level
	UID      uint32
	User     string
	GID      uint32
	Group    string
	HasGroup bool
}

// checkFile checks the owner, group, permission bits and access control list
// of the open file f against r.
func checkFile(f *os.File, r fileRule) error {
	return errors.New("not implemented")
}

// openAndCheck opens path without following a symbolic link, checks it against
// r and returns it at offset 0. A missing file returns an error for which
// errors.Is(err, fs.ErrNotExist) holds.
func openAndCheck(path string, r fileRule) (*os.File, error) {
	return nil, errors.New("not implemented")
}

// checkDataDir checks that path is a directory, not a symbolic link, with the
// owner, group and mode r requires. A missing path returns an error for which
// errors.Is(err, fs.ErrNotExist) holds.
func checkDataDir(path string, r dirRule) error {
	return errors.New("not implemented")
}
