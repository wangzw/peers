package relay

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

// permsFile writes a regular file and gives it the exact mode.
func permsFile(t *testing.T, dir, name string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
	if err := os.Chown(path, -1, os.Getgid()); err != nil {
		t.Fatalf("chown %s: %v", path, err)
	}
	return path
}

// permsModeText returns mode as the four octal digits the texts use.
func permsModeText(mode os.FileMode) string {
	return fmt.Sprintf("%04o", mode.Perm())
}

// permsOwnerModeText returns the text of a failed owner, group or mode check.
func permsOwnerModeText(path, actualOwner, actualGroup, actualMode string, level Level, owner, group, needMode string) string {
	return fmt.Sprintf("%s is owned by %s:%s with mode %s; the %s-level relay needs owner %s, group %s and mode %s: run chown %s:%s %s && chmod %s %s",
		path, actualOwner, actualGroup, actualMode, levelName(level), owner, group, needMode, owner, group, path, needMode, path)
}

// permsUserRule returns a user-level rule naming the test account.
func permsUserRule() fileRule {
	return fileRule{Level: LevelUser, UID: uint32(os.Getuid()), User: "tester", GID: uint32(os.Getgid()), Group: "testers", HasGroup: true}
}

// permsUserRuleNoGroup returns a user-level rule that accepts any group.
func permsUserRuleNoGroup() fileRule {
	return fileRule{Level: LevelUser, UID: uint32(os.Getuid()), User: "tester"}
}

// permsSystemRule returns a system-level rule naming the test account and its
// group.
func permsSystemRule() fileRule {
	return fileRule{Level: LevelSystem, UID: uint32(os.Getuid()), User: "tester", GID: uint32(os.Getgid()), Group: "testers", HasGroup: true}
}

// TestCheckFileUserLevel checks the modes a user-level file accepts and the
// text of the modes it refuses.
func TestCheckFileUserLevel(t *testing.T) {
	dir := t.TempDir()
	rule := permsUserRule()
	for _, mode := range []os.FileMode{0o600, 0o400} {
		path := permsFile(t, dir, "ok-"+permsModeText(mode), mode)
		f, err := openAndCheck(path, rule)
		if err != nil {
			t.Fatalf("mode %s was refused: %v", permsModeText(mode), err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close %s: %v", path, err)
		}
	}
	for _, mode := range []os.FileMode{0o640, 0o620, 0o664} {
		path := permsFile(t, dir, "bad-"+permsModeText(mode), mode)
		_, err := openAndCheck(path, rule)
		if err == nil {
			t.Fatalf("mode %s was accepted at user level", permsModeText(mode))
		}
		want := permsOwnerModeText(path, "tester", "testers", permsModeText(mode), LevelUser, "tester", "testers", "0600")
		if err.Error() != want {
			t.Fatalf("error is %q, want %q", err, want)
		}
	}
}

// TestCheckFileSystemLevel checks the modes a system-level file accepts and
// the text of the modes it refuses.
func TestCheckFileSystemLevel(t *testing.T) {
	dir := t.TempDir()
	rule := permsSystemRule()
	for _, mode := range []os.FileMode{0o640, 0o440} {
		path := permsFile(t, dir, "ok-"+permsModeText(mode), mode)
		f, err := openAndCheck(path, rule)
		if err != nil {
			t.Fatalf("mode %s was refused: %v", permsModeText(mode), err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close %s: %v", path, err)
		}
	}
	for _, mode := range []os.FileMode{0o644, 0o660, 0o600} {
		path := permsFile(t, dir, "bad-"+permsModeText(mode), mode)
		_, err := openAndCheck(path, rule)
		if err == nil {
			t.Fatalf("mode %s was accepted at system level", permsModeText(mode))
		}
		want := permsOwnerModeText(path, "tester", "testers", permsModeText(mode), LevelSystem, "tester", "testers", "0640")
		if err.Error() != want {
			t.Fatalf("error is %q, want %q", err, want)
		}
	}
}

// TestCheckFileOwnerOnly checks that the owner-only rule accepts a
// group-writable file of the right owner, still refuses another owner, and
// that the full rule refuses the file.
func TestCheckFileOwnerOnly(t *testing.T) {
	dir := t.TempDir()
	full := permsUserRule()
	ownerOnly := full
	ownerOnly.OwnerOnly = true
	path := permsFile(t, dir, "group-writable", 0o660)

	if _, err := openAndCheck(path, full); err == nil {
		t.Fatal("the full rule accepted a group-writable file")
	}
	f, err := openAndCheck(path, ownerOnly)
	if err != nil {
		t.Fatalf("the owner-only rule refused a group-writable file: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}

	other := ownerOnly
	other.UID = uint32(os.Getuid()) + 1
	other.User = "otheruser"
	_, err = openAndCheck(path, other)
	if err == nil {
		t.Fatal("the owner-only rule accepted another owner")
	}
	want := permsOwnerModeText(path, fmt.Sprintf("%d", os.Getuid()), "testers", "0660", LevelUser, "otheruser", "testers", "0600")
	if err.Error() != want {
		t.Fatalf("error is %q, want %q", err, want)
	}
}

// TestCheckFileOwnerOnlySkipsGroup checks that the owner-only rule accepts a
// file whose group differs and that the full rule names the group.
func TestCheckFileOwnerOnlySkipsGroup(t *testing.T) {
	dir := t.TempDir()
	full := permsUserRule()
	full.GID = uint32(os.Getgid()) + 1
	full.Group = "other"
	path := permsFile(t, dir, "file", 0o600)

	_, err := openAndCheck(path, full)
	if err == nil {
		t.Fatal("the full rule accepted another group")
	}
	want := permsOwnerModeText(path, "tester", fmt.Sprintf("%d", os.Getgid()), "0600", LevelUser, "tester", "other", "0600")
	if err.Error() != want {
		t.Fatalf("error is %q, want %q", err, want)
	}

	ownerOnly := full
	ownerOnly.OwnerOnly = true
	f, err := openAndCheck(path, ownerOnly)
	if err != nil {
		t.Fatalf("the owner-only rule refused another group: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}
}

// TestOpenAndCheckOwnerOnlyNonRegular checks that the owner-only rule gives a
// directory, a FIFO and a symbolic link their own texts.
func TestOpenAndCheckOwnerOnlyNonRegular(t *testing.T) {
	dir := t.TempDir()
	rule := permsUserRule()
	rule.OwnerOnly = true
	dirPath := filepath.Join(dir, "data")
	if err := os.Mkdir(dirPath, 0o700); err != nil {
		t.Fatalf("create the directory: %v", err)
	}
	_, err := openAndCheck(dirPath, rule)
	want := fmt.Sprintf("%s is not a regular file; the user-level relay needs a regular file with owner tester, group testers and mode 0600", dirPath)
	if err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}

	fifoPath := filepath.Join(dir, "fifo")
	if err := unix.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("create the FIFO: %v", err)
	}
	_, err = openAndCheck(fifoPath, rule)
	want = fmt.Sprintf("%s is not a regular file; the user-level relay needs a regular file with owner tester, group testers and mode 0600", fifoPath)
	if err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}

	target := permsFile(t, dir, "target", 0o600)
	linkPath := filepath.Join(dir, "link")
	if err := os.Symlink(target, linkPath); err != nil {
		t.Fatalf("create the symbolic link: %v", err)
	}
	_, err = openAndCheck(linkPath, rule)
	want = fmt.Sprintf("%s is a symbolic link; the user-level relay needs a regular file with owner tester, group testers and mode 0600", linkPath)
	if err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}
}

// TestOpenAndCheckOwnerOnlyPermissionError checks that a file the account
// cannot open keeps the permission error when the owner is right.
func TestOpenAndCheckOwnerOnlyPermissionError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses file permissions, so a file it cannot open cannot be produced as root")
	}
	dir := t.TempDir()
	path := permsFile(t, dir, "closed", 0o600)
	if err := os.Chmod(path, 0o000); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
	rule := permsUserRule()
	rule.OwnerOnly = true
	_, err := openAndCheck(path, rule)
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("error is %v, want fs.ErrPermission", err)
	}
	if strings.Contains(err.Error(), "is owned by") {
		t.Fatalf("error %q holds the owner text", err)
	}
}

// TestCheckFileNoGroupText checks the owner and mode text when the rule leaves
// the group open.
func TestCheckFileNoGroupText(t *testing.T) {
	dir := t.TempDir()
	path := permsFile(t, dir, "file", 0o644)
	_, err := openAndCheck(path, permsUserRuleNoGroup())
	if err == nil {
		t.Fatal("a 0644 file was accepted")
	}
	gid := fmt.Sprintf("%d", os.Getgid())
	want := permsOwnerModeText(path, "tester", gid, "0644", LevelUser, "tester", gid, "0600")
	if err.Error() != want {
		t.Fatalf("error is %q, want %q", err, want)
	}
}

// TestCheckFileOtherGroup checks that a rule naming another group fails and
// writes the actual group as its id.
func TestCheckFileOtherGroup(t *testing.T) {
	dir := t.TempDir()
	rule := permsSystemRule()
	rule.GID = uint32(os.Getgid()) + 1
	rule.Group = "other"
	path := permsFile(t, dir, "file", 0o640)
	_, err := openAndCheck(path, rule)
	if err == nil {
		t.Fatal("a file of another group was accepted")
	}
	want := permsOwnerModeText(path, "tester", fmt.Sprintf("%d", os.Getgid()), "0640", LevelSystem, "tester", "other", "0640")
	if err.Error() != want {
		t.Fatalf("error is %q, want %q", err, want)
	}
}

// TestCheckFileOtherOwner checks that a rule naming another owner fails at both
// levels and writes the actual owner as its id.
func TestCheckFileOtherOwner(t *testing.T) {
	dir := t.TempDir()
	for _, level := range []Level{LevelUser, LevelSystem} {
		mode := os.FileMode(0o600)
		need := "0600"
		if level == LevelSystem {
			mode, need = 0o640, "0640"
		}
		rule := fileRule{Level: level, UID: uint32(os.Getuid()) + 1, User: "otheruser", GID: uint32(os.Getgid()), Group: "testers", HasGroup: true}
		path := permsFile(t, dir, "file-"+levelName(level), mode)
		_, err := openAndCheck(path, rule)
		if err == nil {
			t.Fatalf("a file of another owner was accepted at %s level", levelName(level))
		}
		want := permsOwnerModeText(path, fmt.Sprintf("%d", os.Getuid()), "testers", permsModeText(mode), level, "otheruser", "testers", need)
		if err.Error() != want {
			t.Fatalf("error is %q, want %q", err, want)
		}
	}
}

// TestOpenAndCheckNotRegular checks the texts for a directory, a FIFO and a
// symbolic link, and the group omission of a rule that accepts any group.
func TestOpenAndCheckNotRegular(t *testing.T) {
	dir := t.TempDir()
	dirPath := filepath.Join(dir, "data")
	if err := os.Mkdir(dirPath, 0o700); err != nil {
		t.Fatalf("create the directory: %v", err)
	}
	_, err := openAndCheck(dirPath, permsUserRuleNoGroup())
	want := fmt.Sprintf("%s is not a regular file; the user-level relay needs a regular file with owner tester and mode 0600", dirPath)
	if err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}
	_, err = openAndCheck(dirPath, permsUserRule())
	want = fmt.Sprintf("%s is not a regular file; the user-level relay needs a regular file with owner tester, group testers and mode 0600", dirPath)
	if err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}

	fifoPath := filepath.Join(dir, "fifo")
	if err := unix.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("create the FIFO: %v", err)
	}
	_, err = openAndCheck(fifoPath, permsUserRuleNoGroup())
	want = fmt.Sprintf("%s is not a regular file; the user-level relay needs a regular file with owner tester and mode 0600", fifoPath)
	if err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}

	target := permsFile(t, dir, "target", 0o600)
	linkPath := filepath.Join(dir, "link")
	if err := os.Symlink(target, linkPath); err != nil {
		t.Fatalf("create the symbolic link: %v", err)
	}
	_, err = openAndCheck(linkPath, permsUserRuleNoGroup())
	want = fmt.Sprintf("%s is a symbolic link; the user-level relay needs a regular file with owner tester and mode 0600", linkPath)
	if err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}
}

// TestOpenAndCheckMissing checks that a missing file reports fs.ErrNotExist.
func TestOpenAndCheckMissing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing")
	_, err := openAndCheck(path, permsUserRuleNoGroup())
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("error is %v, want fs.ErrNotExist", err)
	}
}

// TestOpenAndCheckPermissionError checks that a file the account cannot open
// returns its owner and mode text.
func TestOpenAndCheckPermissionError(t *testing.T) {
	dir := t.TempDir()
	path := permsFile(t, dir, "closed", 0o600)
	if err := os.Chmod(path, 0o000); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
	_, err := openAndCheck(path, permsUserRule())
	want := permsOwnerModeText(path, "tester", "testers", "0000", LevelUser, "tester", "testers", "0600")
	if err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}
}

// TestCheckDataDir checks the data directory's accepted mode, its failed
// texts, the group omission and the missing path.
func TestCheckDataDir(t *testing.T) {
	dir := t.TempDir()
	rule := dirRule{Level: LevelUser, UID: uint32(os.Getuid()), User: "tester", GID: uint32(os.Getgid()), Group: "testers", HasGroup: true}
	dataDir := filepath.Join(dir, "data")
	if err := os.Mkdir(dataDir, 0o700); err != nil {
		t.Fatalf("create the data directory: %v", err)
	}
	if err := os.Chmod(dataDir, 0o700); err != nil {
		t.Fatalf("chmod the data directory: %v", err)
	}
	if err := os.Chown(dataDir, -1, os.Getgid()); err != nil {
		t.Fatalf("chown the data directory: %v", err)
	}
	if err := checkDataDir(dataDir, rule); err != nil {
		t.Fatalf("a 0700 data directory was refused: %v", err)
	}

	if err := os.Chmod(dataDir, 0o750); err != nil {
		t.Fatalf("chmod the data directory: %v", err)
	}
	want := permsOwnerModeText(dataDir, "tester", "testers", "0750", LevelUser, "tester", "testers", "0700")
	if err := checkDataDir(dataDir, rule); err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}

	filePath := permsFile(t, dir, "file", 0o600)
	want = fmt.Sprintf("%s is not a directory; the user-level relay needs a directory with owner tester, group testers and mode 0700", filePath)
	if err := checkDataDir(filePath, rule); err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}

	openRule := dirRule{Level: LevelUser, UID: uint32(os.Getuid()), User: "tester"}
	want = fmt.Sprintf("%s is not a directory; the user-level relay needs a directory with owner tester and mode 0700", filePath)
	if err := checkDataDir(filePath, openRule); err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}

	linkPath := filepath.Join(dir, "link")
	if err := os.Symlink(dataDir, linkPath); err != nil {
		t.Fatalf("create the symbolic link: %v", err)
	}
	want = fmt.Sprintf("%s is a symbolic link; the user-level relay needs a directory with owner tester, group testers and mode 0700", linkPath)
	if err := checkDataDir(linkPath, rule); err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}

	missing := filepath.Join(dir, "missing")
	if err := checkDataDir(missing, rule); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("error is %v, want fs.ErrNotExist", err)
	}
}
