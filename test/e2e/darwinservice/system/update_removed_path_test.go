//go:build e2e_darwin

package system

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/darwinservice/sysfixture"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	// removedPathStaleAccount's LaunchAgent starts the system binary with the
	// removed "service" command; removedPathFreshAccount's starts the new
	// peers-broker link beside it.
	removedPathStaleAccount = "peerold"
	removedPathStaleUID     = 6531
	removedPathStaleGID     = 6231
	removedPathFreshAccount = "peernew"
	removedPathFreshUID     = 6532
	removedPathFreshGID     = 6232

	// removedPathAccountBound covers the directory service seeing a new record.
	removedPathAccountBound = 30 * time.Second
)

// TestREQUpdate047_UpdateNamesRemovedPathUserServices checks that a system-level
// update names the account whose user-level LaunchAgent starts the system binary
// with the removed "service" command and leaves the account that starts the new
// peers-broker link alone, changing neither definition nor either launchd
// domain.
func TestREQUpdate047_UpdateNamesRemovedPathUserServices(t *testing.T) {
	resetSystemService(t)
	preserveSystemFile(t, installedBinary)
	t.Cleanup(func() { resetSystemService(t) })
	logSystemBrokerOnFailure(t)

	old := fixturePath(t, sysfixture.OldRelease)
	installRootBinary(t, old, installedBinary)
	next := fixturePath(t, sysfixture.NextRelease)
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

	if res := dsutil.RunProgram(t, installedBinary, "peers-broker", "install"); res.ExitCode != 0 {
		t.Fatalf("peers-broker install as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	waitForPID(t, "system", serviceStartBound)
	waitForSystemVersion(t, updateOldVersion)

	brokerLink := progname.Path(installedBinary, progname.Broker)
	if resolved, err := filepath.EvalSymlinks(brokerLink); err != nil || resolved != installedBinary {
		t.Fatalf("the install did not link %s to %s: resolved %q, err %v", brokerLink, installedBinary, resolved, err)
	}

	stale := setupRemovedPathAccount(t, removedPathStaleAccount, removedPathStaleUID, removedPathStaleGID,
		removedPathPlist(installedBinary, "service", "run", "--allow-degraded"))
	fresh := setupRemovedPathAccount(t, removedPathFreshAccount, removedPathFreshUID, removedPathFreshGID,
		removedPathPlist(brokerLink, "run", "--allow-degraded"))

	stalePlist := removedPathPlistPath(stale)
	freshPlist := removedPathPlistPath(fresh)
	staleBefore := snapshotRemovedPathFile(t, stalePlist)
	freshBefore := snapshotRemovedPathFile(t, freshPlist)
	var domainsBefore []removedPathDomainState
	for _, acct := range []sysfixture.Account{stale, fresh} {
		for _, domain := range removedPathDomains(acct) {
			domainsBefore = append(domainsBefore, snapshotRemovedPathDomain(t, domain))
		}
	}

	res := runUpdate(t, updateCommandBound, fake)
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if !strings.Contains(res.Stdout, "Installed peers "+updateNewVersion) {
		t.Fatalf("the update output does not carry the success line:\n%s", res.Stdout)
	}
	want := fmt.Sprintf("The user-level Broker service of account %s starts %s with a command path the installed release no longer accepts; it fails at its next start until %s runs %s install.",
		stale.Name, installedBinary, stale.Name, progname.Broker)
	if !strings.Contains(res.Stdout, want) {
		t.Fatalf("the update output does not name %s with %s install:\n%s", stale.Name, progname.Broker, res.Stdout)
	}
	if strings.Contains(res.Stdout, "service of account "+fresh.Name) {
		t.Errorf("the update output names %s, whose definition starts the peers-broker link:\n%s", fresh.Name, res.Stdout)
	}

	removedPathAssertUnchanged(t, stalePlist, staleBefore)
	removedPathAssertUnchanged(t, freshPlist, freshBefore)
	for _, before := range domainsBefore {
		assertRemovedPathDomainUnchanged(t, before)
	}
}

// removedPathDomains names the launchd domains acct's LaunchAgent could be
// loaded into: its GUI session's and its background session's. An account that
// never logged in has neither, so launchctl print fails for both, and that
// failure itself is compared before and after the update.
func removedPathDomains(acct sysfixture.Account) []string {
	return []string{
		fmt.Sprintf("gui/%d", acct.UID),
		fmt.Sprintf("user/%d", acct.UID),
	}
}

// removedPathDomainState is launchctl print's exit status and output for one
// domain.
type removedPathDomainState struct {
	domain string
	exit   int
	output string
}

// snapshotRemovedPathDomain records launchctl print's exit status and output
// for domain, a missing domain's failure included.
func snapshotRemovedPathDomain(t *testing.T, domain string) removedPathDomainState {
	t.Helper()
	out, err := exec.Command("launchctl", "print", domain).CombinedOutput()
	exit := 0
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("launchctl print %s: %v", domain, err)
		}
		exit = exitErr.ExitCode()
	}
	return removedPathDomainState{domain: domain, exit: exit, output: string(out)}
}

// assertRemovedPathDomainUnchanged checks that the update loaded nothing into
// domain: launchctl print's exit status and output must match the snapshot.
func assertRemovedPathDomainUnchanged(t *testing.T, before removedPathDomainState) {
	t.Helper()
	after := snapshotRemovedPathDomain(t, before.domain)
	if after.exit != before.exit {
		t.Errorf("the update changed launchctl print %s's exit status from %d to %d", before.domain, before.exit, after.exit)
	}
	if after.output != before.output {
		t.Errorf("the update changed launchctl print %s:\nbefore:\n%s\nafter:\n%s", before.domain, before.output, after.output)
	}
}

// removedPathPlistPath is acct's Broker LaunchAgent slot.
func removedPathPlistPath(acct sysfixture.Account) string {
	return filepath.Join(acct.Home, "Library", "LaunchAgents", serviceLabel+".plist")
}

// removedPathPlist renders a user-level LaunchAgent that runs arg0 with args.
// The test never loads it.
func removedPathPlist(arg0 string, args ...string) []byte {
	var b strings.Builder
	b.WriteString("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n")
	b.WriteString("<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n")
	b.WriteString("<plist version=\"1.0\">\n<dict>\n")
	b.WriteString("\t<key>Label</key>\n\t<string>" + serviceLabel + "</string>\n")
	b.WriteString("\t<key>ProgramArguments</key>\n\t<array>\n")
	for _, arg := range append([]string{arg0}, args...) {
		b.WriteString("\t\t<string>" + arg + "</string>\n")
	}
	b.WriteString("\t</array>\n")
	b.WriteString("\t<key>RunAtLoad</key>\n\t<true/>\n")
	b.WriteString("</dict>\n</plist>\n")
	return []byte(b.String())
}

// setupRemovedPathAccount creates a local account whose home holds content at
// its Broker LaunchAgent slot, written and owned by the account itself, and
// removes the account and its home when the test ends.
func setupRemovedPathAccount(t *testing.T, name string, uid, gid int, content []byte) sysfixture.Account {
	t.Helper()
	group := name + "-group"
	checkNameID(t, dsclList(t, "/Users", "UniqueID"), name, uid, "user", "uid")
	checkNameID(t, dsclList(t, "/Groups", "PrimaryGroupID"), group, gid, "group", "gid")

	ignoreRun("dscl", ".", "-create", "/Groups/"+group)
	mustRun(t, "dscl", ".", "-create", "/Groups/"+group, "PrimaryGroupID", strconv.Itoa(gid))
	ignoreRun("dscl", ".", "-create", "/Groups/"+group, "RealName", "peers e2e group")
	ignoreRun("dscl", ".", "-create", "/Users/"+name)
	mustRun(t, "dscl", ".", "-create", "/Users/"+name, "UniqueID", strconv.Itoa(uid))
	mustRun(t, "dscl", ".", "-create", "/Users/"+name, "PrimaryGroupID", strconv.Itoa(gid))
	ignoreRun("dscl", ".", "-create", "/Users/"+name, "UserShell", "/bin/bash")

	home, err := os.MkdirTemp("/private/tmp", "peers-removedpath-")
	if err != nil {
		t.Fatalf("creating the home of %s: %v", name, err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(home) })
	mustRun(t, "dscl", ".", "-create", "/Users/"+name, "NFSHomeDirectory", home)
	ignoreRun("dscacheutil", "-flushcache")
	t.Cleanup(func() {
		ignoreRun("dscl", ".", "-delete", "/Users/"+name)
		ignoreRun("dscl", ".", "-delete", "/Groups/"+group)
		ignoreRun("dscacheutil", "-flushcache")
	})

	if err := os.Chown(home, uid, gid); err != nil {
		t.Fatalf("giving %s its home: %v", name, err)
	}
	if err := os.Chmod(home, 0o755); err != nil {
		t.Fatalf("opening %s's home to it: %v", name, err)
	}
	acct := sysfixture.Account{Name: name, UID: uid, GID: gid, Home: home}
	agentDir := filepath.Dir(removedPathPlistPath(acct))
	if err := os.MkdirAll(agentDir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", agentDir, err)
	}
	for _, dir := range []string{filepath.Dir(agentDir), agentDir} {
		if err := os.Chown(dir, uid, gid); err != nil {
			t.Fatalf("giving %s to %s: %v", dir, name, err)
		}
	}

	src := filepath.Join(home, ".plist-source")
	if err := os.WriteFile(src, content, 0o644); err != nil {
		t.Fatalf("writing the source of %s's definition: %v", name, err)
	}
	plist := removedPathPlistPath(acct)
	if res := runAs(t, acct, "/bin/cp", src, plist); res.ExitCode != 0 {
		t.Fatalf("writing %s as %s: exit %d\nstderr: %s", plist, name, res.ExitCode, res.Stderr)
	}
	if err := os.Remove(src); err != nil {
		t.Fatalf("removing the source of %s's definition: %v", name, err)
	}
	assertOwnedByAccount(t, plist, uid)
	waitForRemovedPathAccountListed(t, name, home)
	return acct
}

// assertOwnedByAccount checks that path is owned by uid, so the definition was
// written as the account and not as root.
func assertOwnedByAccount(t *testing.T, path string, uid int) {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("reading the owner of %s: %v", path, err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("no owner information for %s", path)
	}
	if int(st.Uid) != uid {
		t.Fatalf("%s is owned by uid %d, want the account's %d", path, st.Uid, uid)
	}
}

// waitForRemovedPathAccountListed waits until the directory service lists name
// with home, the way the update's account listing reads it.
func waitForRemovedPathAccountListed(t *testing.T, name, home string) {
	t.Helper()
	deadline := time.Now().Add(removedPathAccountBound)
	for {
		out, err := exec.Command("dscl", ".", "-list", "/Users", "NFSHomeDirectory").Output()
		if err == nil {
			for _, line := range strings.Split(string(out), "\n") {
				if fields := strings.Fields(line); len(fields) == 2 && fields[0] == name && fields[1] == home {
					return
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the account %s with home %s did not appear in dscl -list /Users NFSHomeDirectory", name, home)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

type removedPathSnapshot struct {
	content []byte
	mode    os.FileMode
}

func snapshotRemovedPathFile(t *testing.T, path string) removedPathSnapshot {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("reading the mode of %s: %v", path, err)
	}
	return removedPathSnapshot{content: content, mode: info.Mode().Perm()}
}

func removedPathAssertUnchanged(t *testing.T, path string, before removedPathSnapshot) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("the update removed %s: %v", path, err)
	}
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	if string(content) != string(before.content) {
		t.Errorf("the update changed the bytes of %s", path)
	}
	if info.Mode().Perm() != before.mode {
		t.Errorf("the update changed the mode of %s from %v to %v", path, before.mode, info.Mode().Perm())
	}
}
