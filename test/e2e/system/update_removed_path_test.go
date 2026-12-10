//go:build e2e

package e2e

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// The releases the REQ-update-047 scenarios serve: the first updates this tree's
// old test build to its new one, and both carry the peers_testenv hook so the
// installed release reads the fake API too.
const (
	removedPathNewArtifact  = "update-removed-path-new-" + updateNewVersion + ".tar.gz"
	removedPathNewChecksums = "update-removed-path-new-checksums-" + updateNewVersion + ".txt"
)

// The accounts that hold user-level definitions in the scenarios: peer runs a
// Broker service, alice a relay service, and adminmember a Broker whose
// definition starts the peers-broker link, which the check does not name.
const (
	removedPathBrokerAccount = "peer"
	removedPathRelayAccount  = "alice"
	removedPathLinkAccount   = "adminmember"
)

// TestREQUpdate047_SystemUpdateNamesRemovedPathServices checks that a system-level
// update names the accounts whose user-level definitions start the system binary
// with the removed "service" command, changes neither their definitions nor
// their processes, names the same accounts when the installation is up to date,
// drops an account after it reinstalls its service, and reports an unreadable
// definition without failing.
func TestREQUpdate047_SystemUpdateNamesRemovedPathServices(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		stageInstallArchive(t)
		removedPathStageNewRelease(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-047"))
		return
	}
	updateRequireFeature(t)

	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, removedPathNewArtifact, removedPathNewChecksums))
	selfUpdateInstallSystemServiceFrom(t, fake, updateOldArtifact, updateOldVersion)
	if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+updateOldVersion {
		t.Fatalf("the installed binary reports %q, want %q", got, "peers "+updateOldVersion)
	}

	brokerLink := filepath.Join(filepath.Dir(selfUpdateBinary), progname.Broker)
	peerUnit := brokerUnitPath(t, removedPathBrokerAccount)
	aliceUnit := relayFilesFor(t, removedPathRelayAccount).Unit
	memberUnit := brokerUnitPath(t, removedPathLinkAccount)
	removedPathWriteDefinition(t, removedPathBrokerAccount, peerUnit,
		removedPathUnitContent(selfUpdateBinary+" service run --allow-degraded"))
	removedPathWriteDefinition(t, removedPathRelayAccount, aliceUnit,
		removedPathUnitContent(selfUpdateBinary+" service run --relay"))
	removedPathWriteDefinition(t, removedPathLinkAccount, memberUnit,
		removedPathUnitContent(brokerLink+" run --allow-degraded"))

	units := []struct {
		path string
		was  removedPathUnitSnapshot
	}{
		{peerUnit, removedPathSnapshotUnit(t, peerUnit)},
		{aliceUnit, removedPathSnapshotUnit(t, aliceUnit)},
		{memberUnit, removedPathSnapshotUnit(t, memberUnit)},
	}
	procs := removedPathAccountProcesses(t)
	aliceLine := removedPathNotice("relay", removedPathRelayAccount, selfUpdateBinary, progname.Relay)
	peerLine := removedPathNotice("Broker", removedPathBrokerAccount, selfUpdateBinary, progname.Broker)

	res := relayUpdateRunSystemSuccess(t, fake)
	relayUpdateAssertSuccess(t, res, "Installed peers "+updateNewVersion+" at "+selfUpdateBinary+".")
	removedPathAssertNotices(t, res.Stdout, aliceLine, peerLine)
	if strings.Contains(res.Stdout, "account "+removedPathLinkAccount) {
		t.Errorf("the update names %s, whose definition starts the peers-broker link:\n%s",
			removedPathLinkAccount, res.Stdout)
	}
	removedPathAssertUnitsUnchanged(t, units)
	removedPathAssertProcessesUnchanged(t, procs)

	res = relayUpdateRunSystemSuccess(t, fake)
	relayUpdateAssertSuccess(t, res, "peers "+updateNewVersion+" is up to date")
	removedPathAssertNotices(t, res.Stdout, aliceLine, peerLine)
	removedPathAssertUnitsUnchanged(t, units)
	removedPathAssertProcessesUnchanged(t, procs)

	// peer reinstalls its Broker service, so its definition starts the
	// peers-broker link and no longer qualifies.
	peerEnv := removedPathInstallUserBroker(t, removedPathBrokerAccount)
	procs = removedPathAccountProcesses(t)
	res = relayUpdateRunSystemSuccess(t, fake)
	relayUpdateAssertSuccess(t, res, "peers "+updateNewVersion+" is up to date")
	removedPathAssertNotices(t, res.Stdout, aliceLine)
	removedPathAssertProcessesUnchanged(t, procs)
	if peerPID := selfUpdateUserServiceMainPID(t, removedPathBrokerAccount, peerEnv); peerPID == 0 {
		t.Fatalf("the reinstalled user Broker of %s reports MainPID 0", removedPathBrokerAccount)
	}

	// A FIFO in alice's slot is not read: the update reports it in one note and
	// still succeeds.
	if err := os.Remove(aliceUnit); err != nil {
		t.Fatalf("removing %s: %v", aliceUnit, err)
	}
	if r := runWithEnv(t, removedPathRelayAccount, nil, "mkfifo", aliceUnit); r.ExitCode != 0 {
		t.Fatalf("mkfifo %s as %s: exit %d\nstderr: %s", aliceUnit, removedPathRelayAccount, r.ExitCode, r.Stderr)
	}
	res = relayUpdateRunSystemSuccess(t, fake)
	relayUpdateAssertSuccess(t, res, "peers "+updateNewVersion+" is up to date")
	removedPathAssertNotices(t, res.Stdout)
	wantNote := fmt.Sprintf("peers update: cannot check %s of account %s: the file is not a regular file",
		aliceUnit, removedPathRelayAccount)
	if !strings.Contains(res.Stderr, wantNote) {
		t.Fatalf("the update does not report the unreadable definition %q:\nstderr:\n%s", wantNote, res.Stderr)
	}

	// With no definition left that qualifies, the update has no notice line.
	if err := os.Remove(aliceUnit); err != nil {
		t.Fatalf("removing %s: %v", aliceUnit, err)
	}
	res = relayUpdateRunSystemSuccess(t, fake)
	relayUpdateAssertSuccess(t, res, "peers "+updateNewVersion+" is up to date")
	removedPathAssertNotices(t, res.Stdout)
}

// TestREQUpdate047_UpToDateAfterUpdateFrom0100 checks that an update performed by
// v0.10.0, whose procedure prints no notice, is followed by a run of the
// installed release that reports the installation up to date and names the
// account whose user-level Broker service starts the system binary with the
// removed command path, without touching its definition or process.
func TestREQUpdate047_UpToDateAfterUpdateFrom0100(t *testing.T) {
	if !syscontainer.InContainer() {
		updateFrom0100StageOld(t)
		updateFrom0100StageRelease(t, updateFrom0100SystemArtifact, updateFrom0100SystemChecksums)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-047"))
		return
	}
	updateRequireFeature(t)

	updateFrom0100PrepareSystem(t)
	peerEnv := updateFrom0100InstallUserBrokerOnSystemBinary(t, removedPathBrokerAccount)
	unit := brokerUnitPath(t, removedPathBrokerAccount)
	before := removedPathSnapshotUnit(t, unit)
	beforePID := selfUpdateUserServiceMainPID(t, removedPathBrokerAccount, peerEnv)
	procs := removedPathAccountProcesses(t)

	fake := updateFrom0100Fake(t, updateFrom0100NewVersion, updateFrom0100SystemArtifact, updateFrom0100SystemChecksums)
	res := syscontainer.RunAs(t, "root", selfUpdateAPIEnv(fake), "update", "--yes")
	relayUpdateAssertSuccess(t, res, "Installed peers "+updateFrom0100NewVersion+" at "+selfUpdateBinary+".")
	if lines := removedPathNoticeLines(res.Stdout); len(lines) != 0 {
		t.Errorf("the update performed by v0.10.0 printed a notice:\n%s", strings.Join(lines, "\n"))
	}
	removedPathAssertUnitUnchanged(t, unit, before)
	removedPathAssertProcessesUnchanged(t, procs)
	if pid := selfUpdateUserServiceMainPID(t, removedPathBrokerAccount, peerEnv); pid != beforePID {
		t.Fatalf("the user Broker MainPID changed from %d to %d across the update from v0.10.0", beforePID, pid)
	}

	res = syscontainer.RunAs(t, "root", selfUpdateAPIEnv(fake), "update", "--yes")
	relayUpdateAssertSuccess(t, res, "peers "+updateFrom0100NewVersion+" is up to date")
	removedPathAssertNotices(t, res.Stdout,
		removedPathNotice("Broker", removedPathBrokerAccount, selfUpdateBinary, progname.Broker))
	removedPathAssertUnitUnchanged(t, unit, before)
	removedPathAssertProcessesUnchanged(t, procs)
	if pid := selfUpdateUserServiceMainPID(t, removedPathBrokerAccount, peerEnv); pid != beforePID {
		t.Fatalf("the user Broker MainPID changed from %d to %d across the up-to-date run", beforePID, pid)
	}
}

// removedPathStageNewRelease builds this tree's new test build with the
// peers_testenv tag and stages it as the release the update installs.
func removedPathStageNewRelease(t *testing.T) {
	t.Helper()

	binary := harness.BuildBinaryVersion(t, updateNewVersion, "linux", runtime.GOARCH, "peers_testenv")
	archive := harness.ReleaseTarGz(t, binary)
	syscontainer.StageReleaseArtifact(t, removedPathNewArtifact, archive, 0o644)
	syscontainer.StageReleaseArtifact(t, removedPathNewChecksums,
		harness.ChecksumLine(harness.ReleaseAssetName(updateNewVersion, "linux", runtime.GOARCH), archive), 0o644)
}

// removedPathUnitContent renders a user-level unit whose [Service] section starts
// command. The test never loads it.
func removedPathUnitContent(command string) string {
	return fmt.Sprintf("[Unit]\nDescription=peers e2e user service\n\n[Service]\nExecStart=%s\nRestart=on-failure\n\n[Install]\nWantedBy=default.target\n", command)
}

// removedPathWriteDefinition creates dir and writes content at path as account,
// so the definition belongs to the account and not to root.
func removedPathWriteDefinition(t *testing.T, account, path, content string) {
	t.Helper()

	if res := runWithEnv(t, account, nil, "mkdir", "-p", filepath.Dir(path)); res.ExitCode != 0 {
		t.Fatalf("mkdir %s as %s: exit %d\nstderr: %s", filepath.Dir(path), account, res.ExitCode, res.Stderr)
	}
	source := filepath.Join(os.TempDir(), "removedpath-"+account+"-"+filepath.Base(path))
	if err := os.WriteFile(source, []byte(content), 0o644); err != nil {
		t.Fatalf("writing %s: %v", source, err)
	}
	t.Cleanup(func() { _ = os.Remove(source) })
	if res := runWithEnv(t, account, nil, "cp", source, path); res.ExitCode != 0 {
		t.Fatalf("writing %s as %s: exit %d\nstderr: %s", path, account, res.ExitCode, res.Stderr)
	}
}

// removedPathInstallUserBroker writes peer's configuration, starts its user
// manager and reinstalls the user Broker service from the system binary, so the
// definition starts the peers-broker link instead of the removed command path.
func removedPathInstallUserBroker(t *testing.T, account string) []string {
	t.Helper()

	uid, gid := accountIDs(t, account)
	home := accountHome(t, account)
	env := relayUserEnv(t, account)
	selfUpdateWriteAccountConfig(t, filepath.Join(home, ".peers", "config.yaml"), uint32(uid), uint32(gid),
		fmt.Sprintf("broker:\n  listen: %q\nupdate:\n  check: false\n", relayUpdateUserBrokerListen))
	waitUserManager(t, syscontainer.AccountUID(t, account))

	if res := runProgramAs(t, account, env, selfUpdateBinary, brokerProgram, "install"); res.ExitCode != 0 {
		t.Fatalf("%s install as %s: exit %d\nstdout: %s\nstderr: %s",
			brokerProgram, account, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	return env
}

// removedPathNotice is the line the update prints for one qualifying definition.
func removedPathNotice(kind, account, binary, program string) string {
	return fmt.Sprintf("The user-level %s service of account %s starts %s with a command path the installed release no longer accepts; it fails at its next start until %s runs %s install.",
		kind, account, binary, account, program)
}

// removedPathNoticeLines returns the notice lines of stdout, in print order.
func removedPathNoticeLines(stdout string) []string {
	var lines []string
	for _, line := range strings.Split(stdout, "\n") {
		if strings.HasPrefix(line, "The user-level ") {
			lines = append(lines, line)
		}
	}
	return lines
}

// removedPathAssertNotices checks that stdout carries exactly want, in order.
func removedPathAssertNotices(t *testing.T, stdout string, want ...string) {
	t.Helper()

	got := removedPathNoticeLines(stdout)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("the update printed %d notice line(s), want %d\nwant:\n%s\ngot:\n%s\nstdout:\n%s",
			len(got), len(want), strings.Join(want, "\n"), strings.Join(got, "\n"), stdout)
	}
}

// removedPathUnitSnapshot is a definition's bytes and mode.
type removedPathUnitSnapshot struct {
	content []byte
	mode    os.FileMode
}

func removedPathSnapshotUnit(t *testing.T, path string) removedPathUnitSnapshot {
	t.Helper()

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("reading the mode of %s: %v", path, err)
	}
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return removedPathUnitSnapshot{content: content, mode: info.Mode().Perm()}
}

func removedPathAssertUnitUnchanged(t *testing.T, path string, before removedPathUnitSnapshot) {
	t.Helper()

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("the update removed or replaced %s: %v", path, err)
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

func removedPathAssertUnitsUnchanged(t *testing.T, units []struct {
	path string
	was  removedPathUnitSnapshot
}) {
	t.Helper()

	for _, unit := range units {
		removedPathAssertUnitUnchanged(t, unit.path, unit.was)
	}
}

// removedPathAccountProcesses returns the pids and command lines of the peers
// programs the scenario's accounts run, so that an update that starts or stops
// one shows as a difference.
func removedPathAccountProcesses(t *testing.T) []string {
	t.Helper()

	accounts := []string{removedPathBrokerAccount, removedPathRelayAccount, removedPathLinkAccount}
	uids := make(map[string]string, len(accounts))
	for _, account := range accounts {
		uid, _ := accountIDs(t, account)
		uids[strconv.Itoa(uid)] = account
	}

	entries, err := os.ReadDir("/proc")
	if err != nil {
		t.Fatalf("listing /proc: %v", err)
	}
	var found []string
	for _, entry := range entries {
		if _, err := strconv.Atoi(entry.Name()); err != nil {
			continue
		}
		dir := filepath.Join("/proc", entry.Name())
		status, err := os.ReadFile(filepath.Join(dir, "status"))
		if err != nil {
			continue
		}
		realUID := ""
		for _, line := range strings.Split(string(status), "\n") {
			if strings.HasPrefix(line, "Uid:") {
				if fields := strings.Fields(line); len(fields) >= 2 {
					realUID = fields[1]
				}
				break
			}
		}
		account, ok := uids[realUID]
		if !ok {
			continue
		}
		cmdline, err := os.ReadFile(filepath.Join(dir, "cmdline"))
		if err != nil {
			continue
		}
		argv := strings.Split(strings.TrimRight(string(cmdline), "\x00"), "\x00")
		if len(argv) == 0 || argv[0] == "" {
			continue
		}
		switch filepath.Base(argv[0]) {
		case "peers", progname.Broker, progname.Relay:
			found = append(found, account+":"+entry.Name()+":"+strings.Join(argv, " "))
		}
	}
	sort.Strings(found)
	return found
}

func removedPathAssertProcessesUnchanged(t *testing.T, before []string) {
	t.Helper()

	after := removedPathAccountProcesses(t)
	if strings.Join(after, "\n") != strings.Join(before, "\n") {
		t.Errorf("the update started or stopped a process of %s, %s or %s\nbefore:\n%s\nafter:\n%s",
			removedPathBrokerAccount, removedPathRelayAccount, removedPathLinkAccount,
			strings.Join(before, "\n"), strings.Join(after, "\n"))
	}
}
