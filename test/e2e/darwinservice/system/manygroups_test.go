//go:build e2e_darwin

package system

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/darwinservice/sysfixture"
)

const (
	manyGroupUser  = "approbe"
	manyGroupUID   = 6501
	manyGroupGID   = 6101
	manyGroupCount = 20
	negativeGroup  = "apneg"
	negativeGID    = 6199

	manyGroupsWaitBound = 30 * time.Second

	accessCheckUIDEnv    = "PEERS_ACCESS_CHECK_UID"
	accessCheckGIDEnv    = "PEERS_ACCESS_CHECK_GID"
	accessCheckGroupsEnv = "PEERS_ACCESS_CHECK_GROUPS"
)

// manyGroupDir is the fixture directory setupManyGroups creates under TMPDIR.
var manyGroupDir string

type manyGroupFixture struct {
	uid     int
	gid     int
	groups  []uint32
	group18 string
	allow   string
	deny    string
	account sysfixture.Account
}

// TestAccessCheckManyGroups checks that the access check allows a path granted
// through the eighteenth group to an account in more groups than NGROUPS, and
// denies one granted to a foreign group. The check runs in the helper the
// system Broker uses, which REQ-broker-config-129 requires to run as root.
func TestAccessCheckManyGroups(t *testing.T) {
	f := setupManyGroups(t)
	env := []string{
		accessCheckUIDEnv + "=" + strconv.Itoa(f.uid),
		accessCheckGIDEnv + "=" + strconv.Itoa(f.gid),
		accessCheckGroupsEnv + "=" + joinGroupIDs(f.groups),
	}

	res := runRoleAsRoot(t, accessCheckRole, env, f.allow)
	if res.ExitCode != 0 {
		t.Fatalf("access check as the %d-group account: exit %d\nstdout: %s\nstderr: %s",
			len(f.groups), res.ExitCode, res.Stdout, res.Stderr)
	}
	if !strings.Contains(res.Stdout, "allowed=true") {
		t.Errorf("access check on the allowed fixture: %s, want allowed=true", res.Stdout)
	}
	if !strings.Contains(res.Stdout, "error=\"\"") {
		t.Errorf("access check on the allowed fixture: %s, want an empty error", res.Stdout)
	}
	if !strings.Contains(res.Stdout, "uid="+strconv.Itoa(f.uid)) {
		t.Errorf("access check on the allowed fixture: %s, want uid=%d", res.Stdout, f.uid)
	}

	res = runRoleAsRoot(t, accessCheckRole, env, f.deny)
	if res.ExitCode != 0 {
		t.Fatalf("access check on the denied fixture: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	if !strings.Contains(res.Stdout, "allowed=false") {
		t.Errorf("access check on the denied fixture: %s, want allowed=false", res.Stdout)
	}
	if !strings.Contains(res.Stdout, "error=\"\"") {
		t.Errorf("access check on the denied fixture: %s, want an empty error, not a failed check", res.Stdout)
	}
}

// TestSystemServiceManyGroups checks that the installed system Broker serves
// get_config to an account in more than NGROUPS when a group's grant gives read
// access, and returns permission_denied once it is removed.
func TestSystemServiceManyGroups(t *testing.T) {
	f := setupManyGroups(t)
	resetSystemService(t)
	t.Cleanup(func() {
		resetSystemService(t)
		restoreSystemConfig(t)
	})

	ensureSystemConfig(t)
	grantSystemConfigRead(t, f.group18)

	res := dsutil.RunProgram(t, installedBinary, "peers-broker", "install")
	if res.ExitCode != 0 {
		t.Fatalf("peers-broker install as root: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	waitForPID(t, "system", serviceStartBound)

	out := runRoleAsUser(t, f.account, getConfigRole)
	if out.ExitCode != 0 {
		t.Fatalf("get_config as the %d-group account: exit %d\nstdout: %s\nstderr: %s",
			len(f.groups), out.ExitCode, out.Stdout, out.Stderr)
	}
	if !strings.Contains(out.Stdout, "RESULT entries=") {
		t.Errorf("get_config as the %d-group account: %s, want a successful response", len(f.groups), out.Stdout)
	}

	if err := os.Chmod(systemConfigPath, 0o600); err != nil {
		t.Fatalf("revoking read of %s: %v", systemConfigPath, err)
	}
	out = runRoleAsUser(t, f.account, getConfigRole)
	if out.ExitCode == 0 {
		t.Fatalf("get_config after revoking read: got success, want permission_denied\nstdout: %s", out.Stdout)
	}
	if !strings.Contains(out.Stdout, "code=PermissionDenied") {
		t.Errorf("get_config after revoking read: %s, want code=PermissionDenied", out.Stdout)
	}
}

func setupManyGroups(t *testing.T) *manyGroupFixture {
	t.Helper()
	preflightManyGroupIDs(t)
	cleanupManyGroups(t)
	t.Cleanup(func() { cleanupManyGroups(t) })
	removeStaleManyGroupDirs(t)
	createManyGroupDir(t)

	for i := 1; i <= manyGroupCount; i++ {
		name := fmt.Sprintf("apg%02d", i)
		gid := 6100 + i
		ignoreRun("dscl", ".", "-create", "/Groups/"+name)
		mustRun(t, "dscl", ".", "-create", "/Groups/"+name, "PrimaryGroupID", strconv.Itoa(gid))
		ignoreRun("dscl", ".", "-create", "/Groups/"+name, "RealName", "peers e2e group")
	}
	ignoreRun("dscl", ".", "-create", "/Groups/"+negativeGroup)
	mustRun(t, "dscl", ".", "-create", "/Groups/"+negativeGroup, "PrimaryGroupID", strconv.Itoa(negativeGID))

	ignoreRun("dscl", ".", "-create", "/Users/"+manyGroupUser)
	mustRun(t, "dscl", ".", "-create", "/Users/"+manyGroupUser, "UniqueID", strconv.Itoa(manyGroupUID))
	mustRun(t, "dscl", ".", "-create", "/Users/"+manyGroupUser, "PrimaryGroupID", strconv.Itoa(manyGroupGID))
	ignoreRun("dscl", ".", "-create", "/Users/"+manyGroupUser, "UserShell", "/bin/bash")
	ignoreRun("dscl", ".", "-create", "/Users/"+manyGroupUser, "NFSHomeDirectory", "/var/empty")

	for i := 1; i <= manyGroupCount; i++ {
		name := fmt.Sprintf("apg%02d", i)
		ignoreRun("dscl", ".", "-delete", "/Groups/"+name, "GroupMembership", manyGroupUser)
		mustRun(t, "dscl", ".", "-append", "/Groups/"+name, "GroupMembership", manyGroupUser)
	}
	ignoreRun("dscacheutil", "-flushcache")

	groups := waitForGroups(t, manyGroupUser, manyGroupCount)
	sort.Slice(groups, func(i, j int) bool { return groups[i] < groups[j] })
	group18 := groupNameForGID(t, groups[17])
	if !strings.HasPrefix(group18, "apg") {
		t.Fatalf("the eighteenth group is %q, not one of the probe groups", group18)
	}

	f := &manyGroupFixture{
		uid:     manyGroupUID,
		gid:     manyGroupGID,
		groups:  groups,
		group18: group18,
		allow:   filepath.Join(manyGroupDir, "allow.txt"),
		deny:    filepath.Join(manyGroupDir, "deny.txt"),
		account: sysfixture.Account{Name: manyGroupUser, UID: manyGroupUID, GID: manyGroupGID, Home: "/var/empty"},
	}
	f.writeFiles(t)
	t.Logf("account %s uid=%d gid=%d groups=%v; eighteenth group %s",
		manyGroupUser, f.uid, f.gid, f.groups, f.group18)
	return f
}

func (f *manyGroupFixture) writeFiles(t *testing.T) {
	t.Helper()
	writeFixtureFile(t, "allowed through the eighteenth group", f.allow, f.group18)
	writeFixtureFile(t, "denied through a foreign group", f.deny, negativeGroup)
}

// removeStaleManyGroupDirs removes the random peers-manygroups-* directories a
// killed run left under TMPDIR, by the names each one holds.
func removeStaleManyGroupDirs(t *testing.T) {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(os.TempDir(), "peers-manygroups-*"))
	if err != nil {
		t.Fatalf("listing the many-groups fixture directories: %v", err)
	}
	for _, dir := range matches {
		for _, name := range []string{"allow.txt", "deny.txt"} {
			path := filepath.Join(dir, name)
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("removing the stale fixture file %s: %v", path, err)
			}
		}
		if err := os.Remove(dir); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("removing the stale fixture directory %s: %v", dir, err)
		}
	}
}

// createManyGroupDir creates manyGroupDir under TMPDIR owned by root:wheel and
// mode 0755, so the simulated account can traverse it to reach the fixture. The
// root suite runs under sudo, whose default environment reset drops TMPDIR, so
// TMPDIR here is /tmp; the test depends on that because the parents under
// /var/folders are not traversable by the simulated account.
func createManyGroupDir(t *testing.T) {
	t.Helper()
	dir, err := os.MkdirTemp(os.TempDir(), "peers-manygroups-")
	if err != nil {
		t.Fatalf("creating the many-groups fixture directory: %v", err)
	}
	manyGroupDir = dir
	if err := os.Remove(dir); err != nil {
		t.Fatalf("removing the placeholder %s: %v", dir, err)
	}
	mustRun(t, "install", "-d", "-o", "root", "-g", "wheel", "-m", "0755", dir)
}

func writeFixtureFile(t *testing.T, content, dest, group string) {
	t.Helper()
	tmp, err := os.CreateTemp("", "peers-manygroups-*")
	if err != nil {
		t.Fatalf("creating a fixture source: %v", err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if _, err := tmp.WriteString(content); err != nil {
		_ = tmp.Close()
		t.Fatalf("writing a fixture source: %v", err)
	}
	if err := tmp.Close(); err != nil {
		t.Fatalf("closing a fixture source: %v", err)
	}
	mustRun(t, "install", "-o", "root", "-g", group, "-m", "0640", tmp.Name(), dest)
}

func cleanupManyGroups(t *testing.T) {
	t.Helper()
	if manyGroupDir != "" {
		for _, name := range []string{"allow.txt", "deny.txt"} {
			_ = os.Remove(filepath.Join(manyGroupDir, name))
		}
		_ = os.Remove(manyGroupDir)
		manyGroupDir = ""
	}
	ignoreRun("dscl", ".", "-delete", "/Users/"+manyGroupUser)
	for i := 1; i <= manyGroupCount; i++ {
		ignoreRun("dscl", ".", "-delete", fmt.Sprintf("/Groups/apg%02d", i))
	}
	ignoreRun("dscl", ".", "-delete", "/Groups/"+negativeGroup)
	ignoreRun("dscacheutil", "-flushcache")
}

func preflightManyGroupIDs(t *testing.T) {
	t.Helper()
	users := dsclList(t, "/Users", "UniqueID")
	groups := dsclList(t, "/Groups", "PrimaryGroupID")
	checkNameID(t, users, manyGroupUser, manyGroupUID, "user", "uid")
	for i := 1; i <= manyGroupCount; i++ {
		checkNameID(t, groups, fmt.Sprintf("apg%02d", i), 6100+i, "group", "gid")
	}
	checkNameID(t, groups, negativeGroup, negativeGID, "group", "gid")
}

func dsclList(t *testing.T, record, attr string) map[string]uint32 {
	t.Helper()
	out, err := exec.Command("dscl", ".", "-list", record, attr).Output()
	if err != nil {
		t.Fatalf("listing %s %s: %v", record, attr, err)
	}
	ids := make(map[string]uint32)
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		v, err := strconv.ParseUint(fields[1], 10, 32)
		if err != nil {
			continue
		}
		ids[fields[0]] = uint32(v)
	}
	return ids
}

func checkNameID(t *testing.T, ids map[string]uint32, name string, want int, kind, attr string) {
	t.Helper()
	for other, id := range ids {
		if id == uint32(want) && other != name {
			t.Fatalf("%s %q already uses %s %d", kind, other, attr, want)
		}
	}
	if got, ok := ids[name]; ok && got != uint32(want) {
		t.Fatalf("%s %q exists with %s %d, want %d", kind, name, attr, got, want)
	}
}

func waitForGroups(t *testing.T, user string, want int) []uint32 {
	t.Helper()
	deadline := time.Now().Add(manyGroupsWaitBound)
	for {
		out, err := exec.Command("id", "-G", user).Output()
		if err == nil {
			ids, parseErr := parseGroupIDs(string(out))
			if parseErr == nil && len(ids) >= want {
				return ids
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the account %s did not reach %d groups: %v", user, want, err)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func parseGroupIDs(s string) ([]uint32, error) {
	fields := strings.Fields(s)
	ids := make([]uint32, 0, len(fields))
	for _, field := range fields {
		v, err := strconv.ParseUint(field, 10, 32)
		if err != nil {
			return nil, fmt.Errorf("%q: %w", field, err)
		}
		ids = append(ids, uint32(v))
	}
	return ids, nil
}

func groupNameForGID(t *testing.T, gid uint32) string {
	t.Helper()
	out, err := exec.Command("dscl", ".", "-list", "/Groups", "PrimaryGroupID").Output()
	if err != nil {
		t.Fatalf("listing groups: %v", err)
	}
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		v, err := strconv.ParseUint(fields[1], 10, 32)
		if err == nil && uint32(v) == gid {
			return fields[0]
		}
	}
	t.Fatalf("no group has gid %d", gid)
	return ""
}

func grantSystemConfigRead(t *testing.T, group string) {
	t.Helper()
	mustRun(t, "chgrp", group, systemConfigPath)
	if err := os.Chmod(systemConfigPath, 0o640); err != nil {
		t.Fatalf("chmod %s: %v", systemConfigPath, err)
	}
}

func restoreSystemConfig(t *testing.T) {
	t.Helper()
	if out, err := exec.Command("chown", "root:wheel", systemConfigPath).CombinedOutput(); err != nil {
		t.Logf("restoring the system configuration owner: %v: %s", err, out)
	}
	if err := os.Chmod(systemConfigPath, 0o600); err != nil {
		t.Logf("restoring the system configuration mode: %v", err)
	}
}

// ensureSystemConfig writes an empty system configuration when none exists, so
// the many-groups test can own its permissions.
func ensureSystemConfig(t *testing.T) {
	t.Helper()
	if _, err := os.Stat(systemConfigPath); err == nil {
		return
	}
	if err := os.MkdirAll(filepath.Dir(systemConfigPath), 0o755); err != nil {
		t.Fatalf("creating the system configuration directory: %v", err)
	}
	tmp, err := os.CreateTemp("", "peers-system-config-*")
	if err != nil {
		t.Fatalf("creating the system configuration: %v", err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if _, err := tmp.WriteString("# system Broker configuration for the end-to-end test\n"); err != nil {
		_ = tmp.Close()
		t.Fatalf("writing the system configuration: %v", err)
	}
	if err := tmp.Close(); err != nil {
		t.Fatalf("closing the system configuration: %v", err)
	}
	mustRun(t, "install", "-o", "root", "-g", "wheel", "-m", "0600", tmp.Name(), systemConfigPath)
}

func runRoleAsRoot(t *testing.T, role string, env []string, args ...string) dsutil.Result {
	t.Helper()
	return dsutil.RunWithinEnv(t, manyGroupsWaitBound, env, e2eBinary, append([]string{role}, args...)...)
}

func runRoleAsUser(t *testing.T, acct sysfixture.Account, role string, args ...string) dsutil.Result {
	t.Helper()
	return runAs(t, acct, e2eBinary, append([]string{role}, args...)...)
}

func joinGroupIDs(ids []uint32) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = strconv.FormatUint(uint64(id), 10)
	}
	return strings.Join(parts, ",")
}
