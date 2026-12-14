//go:build darwin

package config

import (
	"errors"
	"io/fs"
	"os"
	"syscall"

	"github.com/wangzw/peers/pkg/macacl"
)

// macaclOthersMayWrite is macacl.OthersMayWrite; tests replace it.
var macaclOthersMayWrite = macacl.OthersMayWrite

// aclGrantsOtherWrite reports whether path's macOS access control list grants
// another principal a right in configFileRefusingRights. ownerUID is the file's
// owner uid. It opens the file without following a symbolic link, so the list
// read is the one of the object the check names.
func aclGrantsOtherWrite(path string, ownerUID uint32) (bool, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	return macaclOthersMayWrite(f, ownerUID, configFileRefusingRights)
}

// configFileRootOnlyWritable reports whether path may be written only by root.
func configFileRootOnlyWritable(path string) (bool, error) {
	return configFileRootOnlyWritableWith(path, os.Lstat, aclGrantsOtherWrite)
}

// configFileRootOnlyWritableWith reports whether path may be written only by
// root, taking the file-information and access-control-list readers as
// arguments so a unit test can state the file and its access control list
// without a root-owned file.
//
// A file the group or others may write is refused by its mode. One that only
// root may write by its mode is still refused when its access control list
// grants another principal a write right, because that list can widen the mode.
func configFileRootOnlyWritableWith(path string, lstat func(string) (fs.FileInfo, error), aclGrants func(string, uint32) (bool, error)) (bool, error) {
	info, err := lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return true, nil
		}
		return false, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return false, nil
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return false, errors.New("the file has no owner information")
	}
	if !rootOnlyWritableFor(st.Uid, info.Mode()) {
		return false, nil
	}
	grants, err := aclGrants(path, st.Uid)
	if err != nil {
		return false, err
	}
	return !grants, nil
}
