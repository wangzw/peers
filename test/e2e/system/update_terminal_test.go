//go:build e2e

package e2e

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

func updateTerminalNextRelease(t *testing.T) *harness.FakeGitHub {
	t.Helper()
	return harness.StartFakeGitHub(t, harness.Release{
		Version:     postUpdateNewVersion,
		ArchiveName: harness.ReleaseAssetName(postUpdateNewVersion, "linux", runtime.GOARCH),
		Archive:     updateReadStaged(t, postUpdateNewReleaseArtifact),
		Checksums:   updateReadStaged(t, postUpdateNewChecksumsArtifact),
	})
}

func updateTerminalRestoreUserBinary(t *testing.T, target string) {
	t.Helper()

	_, uid, gid := updatePeerIDs(t)
	syscontainer.CopyReleaseArtifact(t, postUpdateOldArtifact, target, 0o755)
	if err := os.Chown(target, uid, gid); err != nil {
		t.Fatalf("chown %s to peer: %v", target, err)
	}
}

func updateTerminalRequireOutput(t *testing.T, combined string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(combined, want) {
			t.Fatalf("the update output does not contain %q:\n%s", want, combined)
		}
	}
}

// TestREQUpdate009_UserLevelRewritesAndRestarts checks that a user-level update
// rewrites the account's unit in the next version's format and restarts its
// Broker on the new version.
func TestREQUpdate009_UserLevelRewritesAndRestarts(t *testing.T) {
	if !syscontainer.InContainer() {
		postUpdateStageHostAssets(t)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}
	updateRequireFeature(t)

	fake := updateTerminalNextRelease(t)
	target, userEnv := selfUpdateSetupUserServiceFrom(t, "peer", postUpdateOldArtifact)

	unitPath := userUnitPath(t)
	beforeUnit := postUpdateReadFile(t, unitPath)
	if strings.Contains(beforeUnit, postUpdateNextUnitMarker) {
		t.Fatalf("the installed user unit already carries the next-version marker:\n%s", beforeUnit)
	}
	beforePID := userServiceMainPID(t, userEnv)

	env := append(append([]string(nil), userEnv...), "PEERS_TEST_UPDATE_API="+fake.URL())
	res := runWithEnv(t, "peer", env, target, "update", "--yes")
	combined := res.Stdout + res.Stderr
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes as peer exited %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	updateTerminalRequireOutput(t, combined,
		"peers "+postUpdateOldVersion+" is installed at the user level",
		"Installed peers "+postUpdateNewVersion+" at "+target,
		"Restarted the user-level Broker service; it runs peers "+postUpdateNewVersion,
	)

	if got := updateBinaryVersion(t, target); got != "peers "+postUpdateNewVersion {
		t.Fatalf("the user binary reports %q, want %q", got, "peers "+postUpdateNewVersion)
	}
	afterUnit := postUpdateReadFile(t, unitPath)
	if !strings.Contains(afterUnit, postUpdateNextUnitMarker) {
		t.Fatalf("the user unit was not rewritten in the next version's format:\n%s", afterUnit)
	}
	if want := "ExecStart=" + filepath.Join(filepath.Dir(target), brokerProgram) + " run --allow-degraded"; !strings.Contains(afterUnit, want) {
		t.Fatalf("the rewritten user unit does not contain %q:\n%s", want, afterUnit)
	}
	envRes := runWithEnv(t, "peer", userEnv, "systemctl", "--user", "show", "-p", "Environment", "peers.service")
	if envRes.ExitCode != 0 {
		t.Fatalf("systemctl --user show -p Environment peers.service: exit %d\nstdout:\n%s\nstderr:\n%s",
			envRes.ExitCode, envRes.Stdout, envRes.Stderr)
	}
	if !strings.Contains(envRes.Stdout, postUpdateNextUnitEnv) {
		t.Fatalf("the user service manager did not load %q; the rewritten user unit did not take effect:\n%s",
			postUpdateNextUnitEnv, envRes.Stdout)
	}
	if pid := userServiceMainPID(t, userEnv); pid == beforePID {
		t.Fatalf("the user Broker kept MainPID %d across the update, want a new process", pid)
	}
	selfUpdateWaitUserBrokerVersion(t, "peer", postUpdateNewVersion)
	if state := selfUpdateUnitState(t, "peer", userEnv, "peers.service", "--user"); state != "active" {
		t.Fatalf("peers.service is %q after the update, want active", state)
	}
}

// TestREQUpdate009_StoppedServiceRunsNewDefinitionWhenStarted checks that a
// stopped system Broker service stays stopped across an update that rewrites its
// unit, and that it runs the new definition when next started.
func TestREQUpdate009_StoppedServiceRunsNewDefinitionWhenStarted(t *testing.T) {
	if !syscontainer.InContainer() {
		postUpdateStageHostAssets(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}
	updateRequireFeature(t)

	fake := updateTerminalNextRelease(t)
	updateStoppedSystemScenario(t, fake)
}

// TestREQUpdate009_StoppedUserServiceRunsNewDefinitionWhenStarted checks the same
// for a stopped user Broker service, as the account that owns it.
func TestREQUpdate009_StoppedUserServiceRunsNewDefinitionWhenStarted(t *testing.T) {
	if !syscontainer.InContainer() {
		postUpdateStageHostAssets(t)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}
	updateRequireFeature(t)

	fake := updateTerminalNextRelease(t)
	updateStoppedUserScenario(t, fake)
}

func updateStoppedSystemScenario(t *testing.T, fake *harness.FakeGitHub) {
	t.Helper()

	selfUpdateInstallSystemServiceFrom(t, fake, postUpdateOldArtifact, postUpdateOldVersion)
	mustRun(t, "root", nil, "systemctl", "stop", "peers.service")
	if state := selfUpdateUnitState(t, "root", nil, "peers.service"); state != "inactive" {
		t.Fatalf("peers.service is %q after the stop, want inactive", state)
	}

	res := syscontainer.RunAs(t, "root", selfUpdateAPIEnv(fake), "update", "--yes")
	combined := res.Stdout + res.Stderr
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes as root exited %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	updateTerminalRequireOutput(t, combined,
		"Installed peers "+postUpdateNewVersion+" at "+selfUpdateBinary,
		"The system-level Broker service is not running and was not started; it runs peers "+postUpdateNewVersion+" when next started.",
	)
	if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+postUpdateNewVersion {
		t.Fatalf("the system binary reports %q, want %q", got, "peers "+postUpdateNewVersion)
	}
	if unit := postUpdateReadFile(t, postUpdateUnitPath); !strings.Contains(unit, postUpdateNextUnitMarker) {
		t.Fatalf("the stopped unit was not rewritten in the next version's format:\n%s", unit)
	}
	if state := selfUpdateUnitState(t, "root", nil, "peers.service"); state != "inactive" {
		t.Fatalf("peers.service is %q after the update, want it left stopped", state)
	}
	if pid, ok := systemServiceMainPID(t); !ok || pid != 0 {
		t.Fatalf("the stopped system Broker reports MainPID %d (found %v), want none", pid, ok)
	}

	if res := runProgramAs(t, "root", nil, selfUpdateBinary, brokerProgram, "start"); res.ExitCode != 0 {
		t.Fatalf("peers-broker start as root: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, postUpdateNewVersion)
	env := runWithEnv(t, "root", nil, "systemctl", "show", "-p", "Environment", "peers.service")
	if env.ExitCode != 0 || !strings.Contains(env.Stdout, postUpdateNextUnitEnv) {
		t.Fatalf("the started system service does not carry the next version's environment %q:\n%s\n%s",
			postUpdateNextUnitEnv, env.Stdout, env.Stderr)
	}
}

func updateStoppedUserScenario(t *testing.T, fake *harness.FakeGitHub) {
	t.Helper()

	target, userEnv := selfUpdateSetupUserServiceFrom(t, "peer", postUpdateOldArtifact)
	mustRun(t, "peer", userEnv, "systemctl", "--user", "stop", "peers.service")

	env := append(append([]string(nil), userEnv...), "PEERS_TEST_UPDATE_API="+fake.URL())
	res := runWithEnv(t, "peer", env, target, "update", "--yes")
	combined := res.Stdout + res.Stderr
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes as peer exited %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	updateTerminalRequireOutput(t, combined,
		"Installed peers "+postUpdateNewVersion+" at "+target,
		"The user-level Broker service is not running and was not started; it runs peers "+postUpdateNewVersion+" when next started.",
	)
	if got := updateBinaryVersion(t, target); got != "peers "+postUpdateNewVersion {
		t.Fatalf("the user binary reports %q, want %q", got, "peers "+postUpdateNewVersion)
	}
	if unit := postUpdateReadFile(t, userUnitPath(t)); !strings.Contains(unit, postUpdateNextUnitMarker) {
		t.Fatalf("the stopped user unit was not rewritten in the next version's format:\n%s", unit)
	}
	if state := selfUpdateUnitState(t, "peer", userEnv, "peers.service", "--user"); state != "inactive" {
		t.Fatalf("peers.service is %q after the update, want it left stopped", state)
	}
	if pid := userServiceMainPID(t, userEnv); pid != 0 {
		t.Fatalf("the stopped user Broker reports MainPID %d, want none", pid)
	}

	if res := runProgramAs(t, "peer", userEnv, target, brokerProgram, "start"); res.ExitCode != 0 {
		t.Fatalf("peers-broker start as peer: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	selfUpdateWaitUserBrokerVersion(t, "peer", postUpdateNewVersion)
	envShow := runWithEnv(t, "peer", userEnv, "systemctl", "--user", "show", "-p", "Environment", "peers.service")
	if envShow.ExitCode != 0 || !strings.Contains(envShow.Stdout, postUpdateNextUnitEnv) {
		t.Fatalf("the started user service does not carry the next version's environment %q:\n%s\n%s",
			postUpdateNextUnitEnv, envShow.Stdout, envShow.Stderr)
	}

	mustRun(t, "peer", userEnv, target, "uninstall", "--yes")
	updateTerminalRestoreUserBinary(t, target)
	res = runWithEnv(t, "peer", env, target, "update", "--yes")
	combined = res.Stdout + res.Stderr
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes without a service exited %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	updateTerminalRequireOutput(t, combined, "Installed peers "+postUpdateNewVersion+" at "+target)
	for _, unwanted := range []string{"Restarted the", "not running and was not started"} {
		if strings.Contains(combined, unwanted) {
			t.Fatalf("the update output has %q with no service installed:\n%s", unwanted, combined)
		}
	}
	if got := updateBinaryVersion(t, target); got != "peers "+postUpdateNewVersion {
		t.Fatalf("the binary without a service reports %q, want %q", got, "peers "+postUpdateNewVersion)
	}
}

// TestREQUpdate014_SystemUpdateRestartsBrokerService checks that a system-level
// update restarts the running system Broker under a new process id on the new
// version.
func TestREQUpdate014_SystemUpdateRestartsBrokerService(t *testing.T) {
	if !syscontainer.InContainer() {
		postUpdateStageHostAssets(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}
	updateRequireFeature(t)

	fake := updateTerminalNextRelease(t)
	selfUpdateInstallSystemServiceFrom(t, fake, postUpdateOldArtifact, postUpdateOldVersion)
	beforePID, ok := systemServiceMainPID(t)
	if !ok || beforePID == 0 {
		t.Fatalf("systemctl did not report the system Broker's MainPID before the update")
	}

	res := syscontainer.RunAs(t, "root", selfUpdateAPIEnv(fake), "update", "--yes")
	combined := res.Stdout + res.Stderr
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes as root exited %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	updateTerminalRequireOutput(t, combined,
		"Restarted the system-level Broker service; it runs peers "+postUpdateNewVersion,
	)

	selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, postUpdateNewVersion)
	afterPID, ok := systemServiceMainPID(t)
	if !ok || afterPID == beforePID {
		t.Fatalf("the system Broker MainPID is %d after the update (was %d), want a new process", afterPID, beforePID)
	}
	if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+postUpdateNewVersion {
		t.Fatalf("peers --version reports %q after the update, want %q", got, "peers "+postUpdateNewVersion)
	}
}

// TestREQUpdate031_OtherLevelUntouched checks that an update of one level leaves
// the other level's services running, unchanged and on their old version.
func TestREQUpdate031_OtherLevelUntouched(t *testing.T) {
	if !syscontainer.InContainer() {
		updateFrom0100StageOld(t)
		updateFrom0100StageRelease(t, updateFrom0100OtherLevelArtifact, updateFrom0100OtherLevelChecksums)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}
	updateRequireFeature(t)

	updateFrom0100CheckSystemUpdateLeavesUserBroker(t, updateFrom0100OtherLevelArtifact, updateFrom0100OtherLevelChecksums)
	updateFrom0100CheckUserUpdateLeavesSystem(t, updateFrom0100OtherLevelArtifact, updateFrom0100OtherLevelChecksums)
}

// updateFrom0100CheckSystemUpdateLeavesUserBroker runs the first REQ-update-031
// clause: a 0.10.0 system level with both services running and account's
// user-level Broker service installed through the system binary, then a root
// update to the new release. U's user service keeps its process and definition
// and runs the old version; restarting it fails because the new binary refuses
// the old command path, until U reinstalls it with peers-broker install, after
// which it runs the new version through the program-name link.
func updateFrom0100CheckSystemUpdateLeavesUserBroker(t *testing.T, artifact, checksums string) {
	t.Helper()

	updateFrom0100PrepareSystem(t)
	userEnv := updateFrom0100InstallUserBrokerOnSystemBinary(t, "peer")
	unitPath := brokerUnitPath(t, "peer")
	userUnit := postUpdateReadFile(t, unitPath)
	oldStart := "ExecStart=" + selfUpdateBinary + " service run --allow-degraded"
	if got := strings.Count(userUnit, oldStart); got != 1 {
		t.Fatalf("the user unit has %d matches of %q, want exactly 1:\n%s", got, oldStart, userUnit)
	}
	userPID := userServiceMainPID(t, userEnv)

	systemBrokerPID, systemBrokerRunning := relayUpdateBrokerPID(t, "root")
	if !systemBrokerRunning {
		t.Fatalf("the system Broker is not running before the root update")
	}
	systemRelayPID, systemRelayRunning := relayMainPID(t, "root")
	if !systemRelayRunning {
		t.Fatalf("the system relay is not running before the root update")
	}

	fake := updateFrom0100Fake(t, updateFrom0100NewVersion, artifact, checksums)
	res := relayUpdateRunSystemSuccess(t, fake)
	relayUpdateAssertSuccess(t, res,
		relayV1RestartedLine("system", "Broker", updateFrom0100NewVersion),
		relayV1RestartedLine("system", "relay", updateFrom0100NewVersion))
	relayUpdateWaitBroker(t, "root", updateFrom0100NewVersion)
	waitRelayRunning(t, "root", updateFrom0100NewVersion)
	if after, ok := relayUpdateBrokerPID(t, "root"); !ok || after == systemBrokerPID {
		t.Fatalf("the system Broker MainPID is %d after the update (was %d), want a new process", after, systemBrokerPID)
	}
	if after, ok := relayMainPID(t, "root"); !ok || after == systemRelayPID {
		t.Fatalf("the system relay MainPID is %d after the update (was %d), want a new process", after, systemRelayPID)
	}

	if pid := userServiceMainPID(t, userEnv); pid != userPID {
		t.Fatalf("the user Broker MainPID changed from %d to %d across the system update", userPID, pid)
	}
	if got := postUpdateReadFile(t, unitPath); got != userUnit {
		t.Fatalf("the user unit changed across the system update\nbefore:\n%s\nafter:\n%s", userUnit, got)
	}
	selfUpdateWaitUserBrokerVersion(t, "peer", updateFrom0100OldVersion)
	status := runProgramAs(t, "peer", userEnv, selfUpdateBinary, brokerProgram, "status")
	if status.ExitCode != 0 || !strings.Contains(status.Stdout, updateFrom0100OldVersion) {
		t.Fatalf("peers-broker status as peer after the system update: exit %d, want it to name the running old version %s\nstdout:\n%s\nstderr:\n%s",
			status.ExitCode, updateFrom0100OldVersion, status.Stdout, status.Stderr)
	}
	if got := strings.TrimSpace(runWithEnv(t, "peer", nil, selfUpdateBinary, "--version").Stdout); got != "peers "+updateFrom0100NewVersion {
		t.Fatalf("peers --version as peer prints %q, want %q", got, "peers "+updateFrom0100NewVersion)
	}

	// The user unit starts the system binary with the old command path; the new
	// binary refuses it with the usage error, so the restart fails and no Broker
	// comes back. ExecMainStatus 2 is that refusal's exit code, so waiting for it
	// proves the restart failed rather than a Broker still starting.
	runWithEnv(t, "peer", userEnv, "systemctl", "--user", "restart", "peers.service")
	harness.Eventually(t, selfUpdateRestartBound,
		"the restarted user Broker service to exit with the old command path's usage error",
		func() (bool, string) {
			res := runWithEnv(t, "peer", userEnv, "systemctl", "--user", "show", "--property", "ExecMainStatus", "--value", "peers.service")
			if res.ExitCode != 0 {
				return false, "systemctl show failed: " + strings.TrimSpace(res.Stderr)
			}
			status := strings.TrimSpace(res.Stdout)
			return status == "2", "ExecMainStatus is " + status
		})
	if got, err := updateBrokerVersion(t, "peer"); err == nil {
		t.Fatalf("the user Broker answered %q after a restart through the old command path, want the restart to fail", got)
	}

	// U reinstalls it as that account through the program-name link; it then runs
	// the new version.
	if res := runProgramAs(t, "peer", userEnv, selfUpdateBinary, brokerProgram, "install"); res.ExitCode != 0 {
		t.Fatalf("peers-broker install as peer: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if want := "ExecStart=" + filepath.Join(filepath.Dir(selfUpdateBinary), brokerProgram) + " run --allow-degraded"; !strings.Contains(postUpdateReadFile(t, unitPath), want) {
		t.Fatalf("the reinstalled user unit does not run through the program-name link; want %q in:\n%s", want, postUpdateReadFile(t, unitPath))
	}
	selfUpdateWaitUserBrokerVersion(t, "peer", updateFrom0100NewVersion)
}

// updateFrom0100CheckUserUpdateLeavesSystem runs the second REQ-update-031
// clause: account's own user-level update, made while both system-level services
// run, leaves each system-level service on its process, its definition and its
// version.
func updateFrom0100CheckUserUpdateLeavesSystem(t *testing.T, artifact, checksums string) {
	t.Helper()

	// Remove the service the first clause reinstalled through the system link,
	// then give the account an installation of its own.
	userEnv := relayUserEnv(t, "peer")
	if res := runProgramAs(t, "peer", userEnv, selfUpdateBinary, brokerProgram, "remove"); res.ExitCode != 0 {
		t.Fatalf("peers-broker remove as peer: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	userTarget, userEnv := updateFrom0100PrepareUser(t)

	systemBrokerPID, ok := systemServiceMainPID(t)
	if !ok || systemBrokerPID == 0 {
		t.Fatalf("systemctl did not report the system Broker's MainPID before the user update")
	}
	systemRelayPID, relayRunning := relayMainPID(t, "root")
	if !relayRunning || systemRelayPID == 0 {
		t.Fatalf("the system relay is not running before the user update")
	}
	systemBrokerUnit := postUpdateReadFile(t, postUpdateUnitPath)
	systemRelayUnit := postUpdateReadFile(t, relayFilesFor(t, "root").Unit)
	systemVersion := updateSystemBrokerVersion(t)

	fake := updateFrom0100Fake(t, updateFrom0100NewVersion, artifact, checksums)
	env := append(append([]string(nil), userEnv...), "PEERS_TEST_UPDATE_API="+fake.URL())
	res := runWithEnv(t, "peer", env, userTarget, "update", "--yes")
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes as peer exited %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	selfUpdateWaitUserBrokerVersion(t, "peer", updateFrom0100NewVersion)

	if pid, ok := systemServiceMainPID(t); !ok || pid != systemBrokerPID {
		t.Fatalf("the system Broker MainPID changed from %d to %d (found %v) across the user update", systemBrokerPID, pid, ok)
	}
	if pid, ok := relayMainPID(t, "root"); !ok || pid != systemRelayPID {
		t.Fatalf("the system relay MainPID changed from %d to %d (found %v) across the user update", systemRelayPID, pid, ok)
	}
	if got := postUpdateReadFile(t, postUpdateUnitPath); got != systemBrokerUnit {
		t.Fatalf("the system Broker unit changed across the user update\nbefore:\n%s\nafter:\n%s", systemBrokerUnit, got)
	}
	if got := postUpdateReadFile(t, relayFilesFor(t, "root").Unit); got != systemRelayUnit {
		t.Fatalf("the system relay unit changed across the user update\nbefore:\n%s\nafter:\n%s", systemRelayUnit, got)
	}
	if got := updateSystemBrokerVersion(t); got != systemVersion {
		t.Fatalf("the system Broker reports %q after the user update, want %q", got, systemVersion)
	}
}
