//go:build linux

package relay

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// aclAttribute is where Linux stores a file's access control list.
const aclAttribute = "system.posix_acl_access"

// POSIX access control list entry tags.
const (
	aclTagUserObj  = 0x01
	aclTagUser     = 0x02
	aclTagGroupObj = 0x04
	aclTagGroup    = 0x08
	aclTagMask     = 0x10
	aclTagOther    = 0x20
)

// readFileACL reads the file's POSIX access control list; tests replace it and
// production reads the system.posix_acl_access attribute.
var readFileACL = func(f *os.File) ([]byte, error) {
	size, err := unix.Fgetxattr(int(f.Fd()), aclAttribute, nil)
	if err != nil {
		return nil, err
	}
	if size == 0 {
		return nil, nil
	}
	data := make([]byte, size)
	n, err := unix.Fgetxattr(int(f.Fd()), aclAttribute, data)
	if err != nil {
		return nil, err
	}
	return data[:n], nil
}

// checkFileACL checks the file's POSIX access control list against r.
func checkFileACL(f *os.File, r fileRule) error {
	data, err := readFileACL(f)
	if err != nil {
		if errors.Is(err, unix.ENODATA) || errors.Is(err, unix.ENOTSUP) {
			return nil
		}
		return fmt.Errorf("cannot read the access control list of %s: %w", f.Name(), err)
	}
	grants, err := aclGrants(data)
	if err != nil {
		return fmt.Errorf("cannot read the access control list of %s: %w", f.Name(), err)
	}
	if !grants {
		return nil
	}
	gid, err := fileGID(f)
	if err != nil {
		return fmt.Errorf("cannot read the access control list of %s: %w", f.Name(), err)
	}
	return errors.New(aclText(f.Name(), ruleOfFile(r), r.expectedMode(), gid, "setfacl -b"))
}

// aclGrants reports whether a named-user or named-group entry keeps a
// permission after the mask.
func aclGrants(data []byte) (bool, error) {
	if len(data) < 4 || binary.LittleEndian.Uint32(data[:4]) != 2 || (len(data)-4)%8 != 0 {
		return false, errors.New("the attribute is malformed")
	}
	mask := uint16(0o7)
	var named []uint16
	for i := 4; i+8 <= len(data); i += 8 {
		tag := binary.LittleEndian.Uint16(data[i : i+2])
		perm := binary.LittleEndian.Uint16(data[i+2 : i+4])
		switch tag {
		case aclTagMask:
			mask = perm
		case aclTagUser, aclTagGroup:
			named = append(named, perm)
		}
	}
	for _, perm := range named {
		if perm&mask != 0 {
			return true, nil
		}
	}
	return false, nil
}
