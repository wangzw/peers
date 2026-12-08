package relay

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strconv"
	"syscall"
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

// permsRule is the owner, group and mode a check enforces.
type permsRule struct {
	level    Level
	uid      uint32
	user     string
	gid      uint32
	group    string
	hasGroup bool
}

// ruleOfFile returns r as a permsRule.
func ruleOfFile(r fileRule) permsRule {
	return permsRule{level: r.Level, uid: r.UID, user: r.User, gid: r.GID, group: r.Group, hasGroup: r.HasGroup}
}

// ruleOfDir returns r as a permsRule.
func ruleOfDir(r dirRule) permsRule {
	return permsRule{level: r.Level, uid: r.UID, user: r.User, gid: r.GID, group: r.Group, hasGroup: r.HasGroup}
}

// expectedMode returns the file mode the rule names.
func (r fileRule) expectedMode() os.FileMode {
	if r.Level == LevelSystem {
		return 0o640
	}
	return 0o600
}

// checkFile checks the owner, group, permission bits and access control list
// of the open file f against r.
func checkFile(f *os.File, r fileRule) error {
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("cannot check %s: %w", f.Name(), err)
	}
	if !info.Mode().IsRegular() {
		return errors.New(notRegularText(f.Name(), r))
	}
	if r.OwnerOnly {
		return checkOwner(f.Name(), info, ruleOfFile(r), r.expectedMode())
	}
	if err := checkInfo(f.Name(), info, ruleOfFile(r), r.expectedMode(), false); err != nil {
		return err
	}
	return checkFileACL(f, r)
}

// openProblem names why openOwned refused a file.
type openProblem int

const (
	// openSymlinkRefused means the path is a symbolic link.
	openSymlinkRefused openProblem = iota + 1
	// openNotRegularRefused means the path is not a regular file.
	openNotRegularRefused
	// openForeignOwnerRefused means the file belongs to another account.
	openForeignOwnerRefused
)

// openOwned opens path for reading without following a symbolic link or
// blocking on a FIFO, and returns it with its stat information once it is a
// regular file owned by owner. refuse builds the refusal of each condition,
// from the path and condition alone and never the file's content; it receives
// the failed condition, the file information when one is available, and the
// account that owns the file. A missing file returns an error for which
// errors.Is(err, fs.ErrNotExist) holds.
func openOwned(path string, owner uint32, refuse func(openProblem, os.FileInfo, uint32) error) (*os.File, os.FileInfo, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, nil, refuse(openSymlinkRefused, nil, 0)
		}
		return nil, nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("cannot check %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, nil, refuse(openNotRegularRefused, info, 0)
	}
	uid, _, _, err := fileOwner(info)
	if err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("cannot check %s: %w", path, err)
	}
	if uid != owner {
		_ = f.Close()
		return nil, nil, refuse(openForeignOwnerRefused, info, uid)
	}
	return f, info, nil
}

// openAndCheck opens path without following a symbolic link, checks it against
// r and returns it at offset 0. A missing file returns an error for which
// errors.Is(err, fs.ErrNotExist) holds.
func openAndCheck(path string, r fileRule) (*os.File, error) {
	f, _, err := openOwned(path, r.UID, func(problem openProblem, info os.FileInfo, uid uint32) error {
		switch problem {
		case openSymlinkRefused:
			return errors.New(symlinkText(path, r))
		case openNotRegularRefused:
			return errors.New(notRegularText(path, r))
		default:
			_, gid, mode, _ := fileOwner(info)
			return errors.New(ownerModeText(path, uid, gid, mode, ruleOfFile(r), r.expectedMode()))
		}
	})
	if err != nil {
		if errors.Is(err, fs.ErrPermission) {
			if info, lerr := os.Lstat(path); lerr == nil {
				var cerr error
				if r.OwnerOnly {
					cerr = checkOwner(path, info, ruleOfFile(r), r.expectedMode())
				} else {
					cerr = checkInfo(path, info, ruleOfFile(r), r.expectedMode(), false)
				}
				if cerr != nil {
					return nil, cerr
				}
			}
		}
		return nil, err
	}
	if err := checkFile(f, r); err != nil {
		_ = f.Close()
		return nil, err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// checkDataDir checks that path is a directory, not a symbolic link, with the
// owner, group and mode r requires. A missing path returns an error for which
// errors.Is(err, fs.ErrNotExist) holds.
func checkDataDir(path string, r dirRule) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return errors.New(dirSymlinkText(path, r))
	}
	if !info.IsDir() {
		return errors.New(dirNotText(path, r))
	}
	return checkInfo(path, info, ruleOfDir(r), 0o700, true)
}

// checkInfo checks the owner, group and permission bits of info against r.
func checkInfo(path string, info os.FileInfo, r permsRule, need os.FileMode, dir bool) error {
	uid, gid, mode, err := fileOwner(info)
	if err != nil {
		return fmt.Errorf("cannot check %s: %w", path, err)
	}
	if !modeAllowed(mode, r.level, dir) || uid != r.uid || (r.hasGroup && gid != r.gid) {
		return errors.New(ownerModeText(path, uid, gid, mode, r, need))
	}
	return nil
}

// checkOwner checks only the owner of info against r.
func checkOwner(path string, info os.FileInfo, r permsRule, need os.FileMode) error {
	uid, gid, mode, err := fileOwner(info)
	if err != nil {
		return fmt.Errorf("cannot check %s: %w", path, err)
	}
	if uid != r.uid {
		return errors.New(ownerModeText(path, uid, gid, mode, r, need))
	}
	return nil
}

// fileOwner returns the owner, group and permission bits of info. Tests replace
// it to present a file owned by another account; production code never replaces
// it.
var fileOwner = statOwner

// statOwner returns the owner, group and permission bits of info.
func statOwner(info os.FileInfo) (uid, gid uint32, mode os.FileMode, err error) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, 0, 0, errors.New("the file has no owner information")
	}
	return st.Uid, st.Gid, info.Mode().Perm(), nil
}

// fileGID returns the group of the open file f.
func fileGID(f *os.File) (uint32, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	_, gid, _, err := statOwner(info)
	return gid, err
}

// modeAllowed reports whether mode grants only what a file or data directory
// at level may grant.
func modeAllowed(mode os.FileMode, level Level, dir bool) bool {
	if dir {
		return mode == 0o700
	}
	if mode&0o100 != 0 {
		return false
	}
	if level == LevelSystem {
		return mode&0o400 != 0 && mode&0o040 != 0 && mode&0o030 == 0 && mode&0o007 == 0
	}
	return mode&0o400 != 0 && mode&0o077 == 0
}

// idName returns name when id equals want, otherwise id in decimal.
func idName(id, want uint32, name string) string {
	if name != "" && id == want {
		return name
	}
	return strconv.FormatUint(uint64(id), 10)
}

// modeText returns mode as the four octal digits the texts use.
func modeText(mode os.FileMode) string {
	return fmt.Sprintf("%04o", mode.Perm())
}

// ownerModeText returns the text of a failed owner, group or mode check.
func ownerModeText(path string, uid, gid uint32, mode os.FileMode, r permsRule, need os.FileMode) string {
	actualOwner := idName(uid, r.uid, r.user)
	actualGroup := idName(gid, r.gid, r.group)
	needGroup := r.group
	if !r.hasGroup {
		needGroup = strconv.FormatUint(uint64(gid), 10)
	}
	return fmt.Sprintf("%s is owned by %s:%s with mode %s; the %s-level relay needs owner %s, group %s and mode %s: run chown %s:%s %s && chmod %s %s",
		path, actualOwner, actualGroup, modeText(mode), levelName(r.level), r.user, needGroup, modeText(need), r.user, needGroup, path, modeText(need), path)
}

// notRegularText returns the refusal of a path that is not a regular file.
func notRegularText(path string, r fileRule) string {
	return fmt.Sprintf("%s is not a regular file; the %s", path, fileNeedText(ruleOfFile(r), "a regular file", r.expectedMode()))
}

// symlinkText returns the refusal of a symbolic link where a file is needed.
func symlinkText(path string, r fileRule) string {
	return fmt.Sprintf("%s is a symbolic link; the %s", path, fileNeedText(ruleOfFile(r), "a regular file", r.expectedMode()))
}

// fileNeedText returns what a file rule needs, omitting an open group.
func fileNeedText(r permsRule, kind string, need os.FileMode) string {
	if r.hasGroup {
		return fmt.Sprintf("%s-level relay needs %s with owner %s, group %s and mode %s", levelName(r.level), kind, r.user, r.group, modeText(need))
	}
	return fmt.Sprintf("%s-level relay needs %s with owner %s and mode %s", levelName(r.level), kind, r.user, modeText(need))
}

// dirNotText returns the refusal of a path that is not a directory.
func dirNotText(path string, r dirRule) string {
	return fmt.Sprintf("%s is not a directory; the %s", path, fileNeedText(ruleOfDir(r), "a directory", 0o700))
}

// dirSymlinkText returns the refusal of a symbolic link where the data
// directory is needed.
func dirSymlinkText(path string, r dirRule) string {
	return fmt.Sprintf("%s is a symbolic link; the %s", path, fileNeedText(ruleOfDir(r), "a directory", 0o700))
}

// dataDirMissingText returns the refusal of a directory relay.data_dir names
// that does not exist. The owner and group are those the level's rule requires,
// the group spelled as ownerModeText spells it: by name when the rule names one,
// and as the running account's group id otherwise.
func dataDirMissingText(path string, r dirRule) string {
	group := r.Group
	if !r.HasGroup {
		group = strconv.FormatUint(uint64(os.Getegid()), 10)
	}
	return fmt.Sprintf("%s does not exist; relay.data_dir names it, and the %s-level relay needs a directory there with owner %s, group %s and mode 0700", path, levelName(r.Level), r.User, group)
}

// aclText returns the refusal of a file whose access control list grants more
// than its mode, with remedy naming the command that removes the list.
func aclText(path string, r permsRule, need os.FileMode, gid uint32, remedy string) string {
	group := r.group
	if !r.hasGroup {
		group = strconv.FormatUint(uint64(gid), 10)
	}
	return fmt.Sprintf("%s has an access control list that grants more than its mode; the %s-level relay needs owner %s, group %s and mode %s and no access control list: run %s %s",
		path, levelName(r.level), r.user, group, modeText(need), remedy, path)
}
