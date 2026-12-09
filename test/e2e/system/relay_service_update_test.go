//go:build e2e

package e2e

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	// The releases the successful-update scenarios serve. relayUpdateOldVersion
	// and relayUpdateNewVersion are the ones the rollback scenarios stage too.
	relayUpdateNextArtifact  = "relay-update-next-" + relayUpdateNewVersion + ".tar.gz"
	relayUpdateNextChecksums = "relay-update-next-checksums-" + relayUpdateNewVersion + ".txt"

	// Artifact names are unique per content so parallel tests stage them
	// harmlessly. The next release with only the Broker user marker, and only
	// the Broker system marker, is content no other scenario stages.
	relayUpdateUserMarkerArtifact    = "relay-update-user-marker-" + relayUpdateNewVersion + ".tar.gz"
	relayUpdateUserMarkerChecksums   = "relay-update-user-marker-checksums-" + relayUpdateNewVersion + ".txt"
	relayUpdateSystemMarkerArtifact  = "relay-update-system-marker-" + relayUpdateNewVersion + ".tar.gz"
	relayUpdateSystemMarkerChecksums = "relay-update-system-marker-checksums-" + relayUpdateNewVersion + ".txt"

	// The next release without the post-update command.
	relayUpdateNoStepArtifact  = "relay-update-nostep-" + relayUpdateNewVersion + ".tar.gz"
	relayUpdateNoStepChecksums = "relay-update-nostep-checksums-" + relayUpdateNewVersion + ".txt"

	// relayUpdateBrokerEnv is an environment assignment only the next release's
	// Broker units carry; systemctl show proves the rewrite.
	relayUpdateBrokerEnv = "PEERS_E2E_BROKER_UPDATE=next-format"

	// relayUpdateKeptEnv is an environment setting the user added in a drop-in
	// before the update; every rewrite must leave it in effect.
	relayUpdateKeptEnv = "PEERS_E2E_KEPT=kept"

	// relayUpdateUserBrokerListen is the user Broker's address when the system
	// Broker also runs in the same container.
	relayUpdateUserBrokerListen = "127.0.0.1:17463"
)

// TestRelayUpdateRewritesDefinitionsUserLevel checks REQ-update-009 and
// REQ-update-030 at the user level: the update rewrites both definitions, a
// running service is restarted onto the new version with the next version's
// setting and the user's drop-in in effect, and a stopped service stays stopped
// on the rewritten definition.
func TestRelayUpdateRewritesDefinitionsUserLevel(t *testing.T) {
	if !syscontainer.InContainer() {
		relayUpdateStageOld(t)
		relayUpdateStageNextRelease(t, relayUpdateUserMarkerArtifact, relayUpdateUserMarkerChecksums,
			relayUpdateBrokerUserMarkerEdit())
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	fake := relayUpdateFake(t, relayUpdateUserMarkerArtifact, relayUpdateUserMarkerChecksums)

	t.Run("REQ-update-009 and REQ-update-030 with the Broker service running and the relay service stopped", func(t *testing.T) {
		relayUpdateCheckRewrites(t, "peer", "user", true, false, fake)
	})

	t.Run("REQ-update-009 and REQ-update-030 with the Broker service stopped and the relay service running", func(t *testing.T) {
		relayUpdateCheckRewrites(t, "peer", "user", false, true, fake)
	})

	t.Run("REQ-update-030 with both services stopped", func(t *testing.T) {
		relayUpdateCheckRewrites(t, "peer", "user", false, false, fake)
	})
}

// TestRelayUpdateRewritesDefinitionsSystemLevel checks the same at the system
// level as root.
func TestRelayUpdateRewritesDefinitionsSystemLevel(t *testing.T) {
	if !syscontainer.InContainer() {
		relayUpdateStageOld(t)
		relayUpdateStageNextRelease(t, relayUpdateSystemMarkerArtifact, relayUpdateSystemMarkerChecksums,
			relayUpdateBrokerSystemMarkerEdit())
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}

	fake := relayUpdateFake(t, relayUpdateSystemMarkerArtifact, relayUpdateSystemMarkerChecksums)

	t.Run("REQ-update-009 and REQ-update-030 with the Broker service running and the relay service stopped", func(t *testing.T) {
		relayUpdateCheckRewrites(t, "root", "system", true, false, fake)
	})

	t.Run("REQ-update-009 and REQ-update-030 with the Broker service stopped and the relay service running", func(t *testing.T) {
		relayUpdateCheckRewrites(t, "root", "system", false, true, fake)
	})

	t.Run("REQ-update-030 with both services stopped", func(t *testing.T) {
		relayUpdateCheckRewrites(t, "root", "system", false, false, fake)
	})
}

// TestRelayUpdateWithoutPostUpdateStep checks REQ-update-010 at both levels: a
// next release that answers the post-update command with the reserved exit code
// completes the update and leaves both services on the new version.
func TestRelayUpdateWithoutPostUpdateStep(t *testing.T) {
	if !syscontainer.InContainer() {
		relayUpdateStageOld(t)
		relayUpdateStageNextRelease(t, relayUpdateNoStepArtifact, relayUpdateNoStepChecksums,
			postUpdateSourceEdit{
				path:        "cmd/peers/internal_cmd.go",
				original:    postUpdateNoStepInternalCmd,
				replacement: "",
			})
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}

	fake := relayUpdateFake(t, relayUpdateNoStepArtifact, relayUpdateNoStepChecksums)

	t.Run("REQ-update-010 at the user level", func(t *testing.T) {
		target, _ := relayUpdatePrepareUser(t, "peer", relayUpdateUserBrokerListen, false, true)
		res := relayUpdateRunUserSuccess(t, "peer", target, fake)
		relayUpdateAssertSuccess(t, res, "Installed peers "+relayUpdateNewVersion+" at "+target+".")

		if got := updateBinaryVersion(t, target); got != "peers "+relayUpdateNewVersion {
			t.Fatalf("the installed binary reports %q, want %q", got, "peers "+relayUpdateNewVersion)
		}
		selfUpdateWaitUserBrokerVersion(t, "peer", relayUpdateNewVersion)
		waitRelayRunning(t, "peer", relayUpdateNewVersion)
		relayUpdateAssertNoStep(t, "peer", target, "user")
	})

	t.Run("REQ-update-010 at the system level", func(t *testing.T) {
		relayUpdatePrepareSystem(t, false)
		res := relayUpdateRunSystemSuccess(t, fake)
		relayUpdateAssertSuccess(t, res, "Installed peers "+relayUpdateNewVersion+" at "+selfUpdateBinary+".")

		if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+relayUpdateNewVersion {
			t.Fatalf("the installed binary reports %q, want %q", got, "peers "+relayUpdateNewVersion)
		}
		relayUpdateWaitBroker(t, "root", relayUpdateNewVersion)
		waitRelayRunning(t, "root", relayUpdateNewVersion)
		relayUpdateAssertNoStep(t, "root", selfUpdateBinary, "system")
	})
}

// TestRelayUpdateRestartsRunningServices checks REQ-update-014 at both levels
// and with only the relay service installed.
func TestRelayUpdateRestartsRunningServices(t *testing.T) {
	if !syscontainer.InContainer() {
		relayUpdateStageOld(t)
		relayUpdateStageNextRelease(t, relayUpdateNextArtifact, relayUpdateNextChecksums,
			relayUpdateBrokerUserMarkerEdit(), relayUpdateBrokerSystemMarkerEdit())
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}

	fake := relayUpdateFake(t, relayUpdateNextArtifact, relayUpdateNextChecksums)

	t.Run("REQ-update-014 at the user level", func(t *testing.T) {
		target, _ := relayUpdatePrepareUser(t, "peer", relayUpdateUserBrokerListen, false, true)
		beforeRelay, _ := relayMainPID(t, "peer")
		beforeBroker, _ := relayUpdateBrokerPID(t, "peer")

		res := relayUpdateRunUserSuccess(t, "peer", target, fake)
		relayUpdateAssertSuccess(t, res,
			relayUpdateRestartedLine("user", "Broker"),
			relayUpdateRestartedLine("user", "relay"))

		if got := updateBinaryVersion(t, target); got != "peers "+relayUpdateNewVersion {
			t.Fatalf("the installed binary reports %q, want %q", got, "peers "+relayUpdateNewVersion)
		}
		relayUpdateWaitBroker(t, "peer", relayUpdateNewVersion)
		waitRelayRunning(t, "peer", relayUpdateNewVersion)
		if after, _ := relayUpdateBrokerPID(t, "peer"); after == beforeBroker {
			t.Errorf("the Broker kept main process id %d, want it restarted on the new version", beforeBroker)
		}
		if after, _ := relayMainPID(t, "peer"); after == beforeRelay {
			t.Errorf("the relay kept main process id %d, want it restarted on the new version", beforeRelay)
		}
	})

	t.Run("REQ-update-014 at the system level", func(t *testing.T) {
		relayUpdatePrepareSystem(t, false)
		beforeRelay, _ := relayMainPID(t, "root")
		beforeBroker, _ := relayUpdateBrokerPID(t, "root")

		res := relayUpdateRunSystemSuccess(t, fake)
		relayUpdateAssertSuccess(t, res,
			relayUpdateRestartedLine("system", "Broker"),
			relayUpdateRestartedLine("system", "relay"))

		if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+relayUpdateNewVersion {
			t.Fatalf("peers --version prints %q, want %q", got, "peers "+relayUpdateNewVersion)
		}
		relayUpdateWaitBroker(t, "root", relayUpdateNewVersion)
		waitRelayRunning(t, "root", relayUpdateNewVersion)
		if after, _ := relayUpdateBrokerPID(t, "root"); after == beforeBroker {
			t.Errorf("the Broker kept main process id %d, want it restarted on the new version", beforeBroker)
		}
		if after, _ := relayMainPID(t, "root"); after == beforeRelay {
			t.Errorf("the relay kept main process id %d, want it restarted on the new version", beforeRelay)
		}
	})

	t.Run("REQ-update-014 with only the relay service installed and running", func(t *testing.T) {
		target, env := relayUpdatePrepareUser(t, "peer", relayUpdateUserBrokerListen, false, true)
		mustRunProgram(t, "peer", env, target, brokerProgram, "remove")
		beforeRelay, _ := relayMainPID(t, "peer")

		res := relayUpdateRunUserSuccess(t, "peer", target, fake)
		combined := relayUpdateAssertSuccess(t, res, relayUpdateRestartedLine("user", "relay"))
		if strings.Contains(combined, "-level Broker service") {
			t.Errorf("the update printed a Broker line although no Broker service is installed:\n%s", combined)
		}

		waitRelayRunning(t, "peer", relayUpdateNewVersion)
		if after, _ := relayMainPID(t, "peer"); after == beforeRelay {
			t.Errorf("the relay kept main process id %d, want it restarted on the new version", beforeRelay)
		}
	})
}

// TestRelayUpdateRootRequired checks REQ-update-028: an account outside root,
// even one in the admin group with write permission on the Broker configuration,
// is refused before any download, and sudo then updates both services.
func TestRelayUpdateRootRequired(t *testing.T) {
	if !syscontainer.InContainer() {
		relayUpdateStageOld(t)
		relayUpdateStageNextRelease(t, relayUpdateSystemMarkerArtifact, relayUpdateSystemMarkerChecksums,
			relayUpdateBrokerSystemMarkerEdit())
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-028"))
		return
	}

	fake := relayUpdateFake(t, relayUpdateSystemMarkerArtifact, relayUpdateSystemMarkerChecksums)
	relayUpdatePrepareSystem(t, false)

	// adminmember is an image member of the admin group, so the refusal is not a
	// generic permission failure.
	mustRun(t, "root", nil, "chgrp", selfUpdateAdminGroup, selfUpdateConfigPath)
	mustRun(t, "root", nil, "chmod", "0660", selfUpdateConfigPath)

	beforeUID, beforeGID, beforeMode := fileOwnerAndMode(t, selfUpdateBinary)
	beforeHash := updateFileHash(t, selfUpdateBinary)
	beforeBroker, _ := relayUpdateBrokerPID(t, "root")
	beforeRelay, running := relayMainPID(t, "root")
	if !running {
		t.Fatalf("the system-level relay is not running before the refused update")
	}
	downloadsBefore := fake.Downloads()

	res := syscontainer.RunAs(t, "adminmember", selfUpdateAPIEnv(fake), "update", "--yes")
	combined := res.Stdout + res.Stderr
	if res.ExitCode == 0 {
		t.Fatalf("peers update --yes as adminmember succeeded against a system-level installation\nstdout:\n%s\nstderr:\n%s",
			res.Stdout, res.Stderr)
	}
	if !strings.Contains(combined, "sudo peers update") {
		t.Errorf("the refusal does not say to run sudo peers update:\n%s", combined)
	}
	if got := fake.Downloads(); got != downloadsBefore {
		t.Errorf("the refused update downloaded %d assets, want none", got-downloadsBefore)
	}

	afterUID, afterGID, afterMode := fileOwnerAndMode(t, selfUpdateBinary)
	if afterUID != beforeUID || afterGID != beforeGID || afterMode != beforeMode {
		t.Errorf("%s owner:mode changed from %d:%d %#o to %d:%d %#o across the refused update",
			selfUpdateBinary, beforeUID, beforeGID, beforeMode, afterUID, afterGID, afterMode)
	}
	if got := updateFileHash(t, selfUpdateBinary); got != beforeHash {
		t.Errorf("the binary at %s changed after the refused update", selfUpdateBinary)
	}
	if after, _ := relayUpdateBrokerPID(t, "root"); after != beforeBroker {
		t.Errorf("the Broker main process id changed from %d to %d across the refused update", beforeBroker, after)
	}
	if after, _ := relayMainPID(t, "root"); after != beforeRelay {
		t.Errorf("the relay main process id changed from %d to %d across the refused update", beforeRelay, after)
	}
	if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+relayUpdateOldVersion {
		t.Errorf("the binary reports %q after the refusal, want %q", got, "peers "+relayUpdateOldVersion)
	}
	relayUpdateWaitBroker(t, "root", relayUpdateOldVersion)
	waitRelayRunning(t, "root", relayUpdateOldVersion)

	updated := selfUpdateRunSudo(t, installAccount, fake.URL(), "update", "--yes")
	relayUpdateAssertSuccess(t, updated)
	if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+relayUpdateNewVersion {
		t.Fatalf("the binary reports %q after the root update, want %q", got, "peers "+relayUpdateNewVersion)
	}
	relayUpdateWaitBroker(t, "root", relayUpdateNewVersion)
	waitRelayRunning(t, "root", relayUpdateNewVersion)
}

// TestRelayUpdateCommandDownloads checks REQ-update-029: the process running
// peers update fetches the release from its own server, while the relay and the
// Broker services, each pointed at a server of its own, download nothing; with
// every service stopped the binary is replaced the same way.
func TestRelayUpdateCommandDownloads(t *testing.T) {
	if !syscontainer.InContainer() {
		relayUpdateStageOld(t)
		relayUpdateStageNextRelease(t, relayUpdateNextArtifact, relayUpdateNextChecksums,
			relayUpdateBrokerUserMarkerEdit(), relayUpdateBrokerSystemMarkerEdit())
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}

	t.Run("REQ-update-029 at the user level with both services running", func(t *testing.T) {
		target, _ := relayUpdatePrepareUser(t, "peer", relayUpdateUserBrokerListen, true, true)
		relayFake := relayUpdateFake(t, relayUpdateNextArtifact, relayUpdateNextChecksums)
		brokerFake := relayUpdateFake(t, relayUpdateNextArtifact, relayUpdateNextChecksums)
		commandFake := relayUpdateFake(t, relayUpdateNextArtifact, relayUpdateNextChecksums)

		relayUpdatePointRelayAt(t, "peer", relayFake)
		relayUpdatePointBrokerAt(t, "peer", brokerFake)
		relayUpdateWaitCheck(t, relayFake, "the relay's version check")
		relayUpdateWaitCheck(t, brokerFake, "the Broker's version check")

		res := relayUpdateRunUserSuccess(t, "peer", target, commandFake)
		relayUpdateAssertSuccess(t, res)
		relayUpdateAssertDownloads(t, commandFake, relayFake, brokerFake)
		if got := updateBinaryVersion(t, target); got != "peers "+relayUpdateNewVersion {
			t.Fatalf("the installed binary reports %q, want %q", got, "peers "+relayUpdateNewVersion)
		}
		selfUpdateWaitUserBrokerVersion(t, "peer", relayUpdateNewVersion)
		waitRelayRunning(t, "peer", relayUpdateNewVersion)
	})

	t.Run("REQ-update-029 at the user level with every service stopped", func(t *testing.T) {
		target, env := relayUpdatePrepareUser(t, "peer", relayUpdateUserBrokerListen, false, true)
		mustRunProgram(t, "peer", env, target, relayProgram, "stop")
		mustRunProgram(t, "peer", env, target, brokerProgram, "stop")
		commandFake := relayUpdateFake(t, relayUpdateNextArtifact, relayUpdateNextChecksums)

		res := relayUpdateRunUserSuccess(t, "peer", target, commandFake)
		relayUpdateAssertSuccess(t, res)
		relayUpdateAssertCommandDownloads(t, commandFake)
		if got := updateBinaryVersion(t, target); got != "peers "+relayUpdateNewVersion {
			t.Fatalf("the installed binary reports %q, want %q", got, "peers "+relayUpdateNewVersion)
		}
		relayUpdateAssertStopped(t, "peer", "Broker")
		relayUpdateAssertStopped(t, "peer", "relay")
	})

	t.Run("REQ-update-029 at the system level with both services running", func(t *testing.T) {
		relayUpdatePrepareSystem(t, true)
		relayFake := relayUpdateFake(t, relayUpdateNextArtifact, relayUpdateNextChecksums)
		brokerFake := relayUpdateFake(t, relayUpdateNextArtifact, relayUpdateNextChecksums)
		commandFake := relayUpdateFake(t, relayUpdateNextArtifact, relayUpdateNextChecksums)

		relayUpdatePointRelayAt(t, "root", relayFake)
		relayUpdatePointBrokerAt(t, "root", brokerFake)
		relayUpdateWaitCheck(t, relayFake, "the relay's version check")
		relayUpdateWaitCheck(t, brokerFake, "the Broker's version check")

		res := relayUpdateRunSystemSuccess(t, commandFake)
		relayUpdateAssertSuccess(t, res)
		relayUpdateAssertDownloads(t, commandFake, relayFake, brokerFake)
		if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+relayUpdateNewVersion {
			t.Fatalf("peers --version prints %q, want %q", got, "peers "+relayUpdateNewVersion)
		}
		relayUpdateWaitBroker(t, "root", relayUpdateNewVersion)
		waitRelayRunning(t, "root", relayUpdateNewVersion)
	})

	t.Run("REQ-update-029 at the system level with every service stopped", func(t *testing.T) {
		relayUpdatePrepareSystem(t, false)
		mustRunProgram(t, "root", nil, selfUpdateBinary, relayProgram, "stop")
		mustRunProgram(t, "root", nil, selfUpdateBinary, brokerProgram, "stop")
		commandFake := relayUpdateFake(t, relayUpdateNextArtifact, relayUpdateNextChecksums)

		res := relayUpdateRunSystemSuccess(t, commandFake)
		relayUpdateAssertSuccess(t, res)
		relayUpdateAssertCommandDownloads(t, commandFake)
		if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+relayUpdateNewVersion {
			t.Fatalf("peers --version prints %q, want %q", got, "peers "+relayUpdateNewVersion)
		}
		relayUpdateAssertStopped(t, "root", "Broker")
		relayUpdateAssertStopped(t, "root", "relay")
	})
}

// TestRelayUpdateOtherLevelUntouched checks REQ-update-031 and REQ-update-038:
// an update of one level leaves the services of the other level, including one
// running the same binary file, untouched.
func TestRelayUpdateOtherLevelUntouched(t *testing.T) {
	if !syscontainer.InContainer() {
		relayUpdateStageOld(t)
		relayUpdateStageNextRelease(t, relayUpdateNextArtifact, relayUpdateNextChecksums,
			relayUpdateBrokerUserMarkerEdit(), relayUpdateBrokerSystemMarkerEdit())
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}

	t.Run("REQ-update-031 and REQ-update-038: root's update leaves the account's user Broker unchanged", func(t *testing.T) {
		relayUpdatePrepareSystem(t, false)
		relayUpdateInstallUserBrokerOnSystemBinary(t, "peer")

		userUnitBefore := string(updateReadFile(t, brokerUnitPath(t, "peer")))
		userPIDBefore, _ := relayUpdateBrokerPID(t, "peer")
		beforeSystemBroker, _ := relayUpdateBrokerPID(t, "root")
		beforeSystemRelay, _ := relayMainPID(t, "root")

		fake := relayUpdateFake(t, relayUpdateNextArtifact, relayUpdateNextChecksums)
		res := relayUpdateRunSystemSuccess(t, fake)
		relayUpdateAssertSuccess(t, res,
			relayUpdateRestartedLine("system", "Broker"),
			relayUpdateRestartedLine("system", "relay"))

		if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+relayUpdateNewVersion {
			t.Fatalf("peers --version prints %q, want %q", got, "peers "+relayUpdateNewVersion)
		}
		relayUpdateWaitBroker(t, "root", relayUpdateNewVersion)
		waitRelayRunning(t, "root", relayUpdateNewVersion)
		if after, _ := relayUpdateBrokerPID(t, "root"); after == beforeSystemBroker {
			t.Errorf("the system Broker kept main process id %d, want it restarted", beforeSystemBroker)
		}
		if after, _ := relayMainPID(t, "root"); after == beforeSystemRelay {
			t.Errorf("the system relay kept main process id %d, want it restarted", beforeSystemRelay)
		}

		if got := string(updateReadFile(t, brokerUnitPath(t, "peer"))); got != userUnitBefore {
			t.Errorf("the account's user Broker definition changed across the system update\nbefore:\n%s\nafter:\n%s",
				userUnitBefore, got)
		}
		if after, _ := relayUpdateBrokerPID(t, "peer"); after != userPIDBefore {
			t.Errorf("the account's user Broker main process id changed from %d to %d across the system update",
				userPIDBefore, after)
		}
		selfUpdateWaitUserBrokerVersion(t, "peer", relayUpdateOldVersion)

		status := runProgramAs(t, "peer", relayUserEnv(t, "peer"), selfUpdateBinary, brokerProgram, "status")
		if status.ExitCode != 0 {
			t.Fatalf("peers-broker status as peer after the system update: exit %d\nstdout:\n%s\nstderr:\n%s",
				status.ExitCode, status.Stdout, status.Stderr)
		}
		if !strings.Contains(status.Stdout, relayUpdateOldVersion) {
			t.Errorf("the account's status does not name the running old version %s:\n%s",
				relayUpdateOldVersion, status.Stdout)
		}
		version := runWithEnv(t, "peer", nil, selfUpdateBinary, "--version")
		if got := strings.TrimSpace(version.Stdout); got != "peers "+relayUpdateNewVersion {
			t.Errorf("peers --version as peer prints %q, want %q", got, "peers "+relayUpdateNewVersion)
		}

		// The user unit starts the system installation's peers-broker link, so a
		// restart after the system update starts the new version through the link.
		runWithEnv(t, "peer", relayUserEnv(t, "peer"), "systemctl", "--user", "restart", "peers.service")
		selfUpdateWaitUserBrokerVersion(t, "peer", relayUpdateNewVersion)
		if state := selfUpdateUnitState(t, "peer", relayUserEnv(t, "peer"), "peers.service", "--user"); state != "active" {
			t.Fatalf("the account's user Broker service is %q after a restart, want active", state)
		}
		if res := runProgramAs(t, "peer", relayUserEnv(t, "peer"), selfUpdateBinary, brokerProgram, "install"); res.ExitCode != 0 {
			t.Fatalf("peers-broker install as peer: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		if want := "ExecStart=" + filepath.Join(filepath.Dir(selfUpdateBinary), brokerProgram) + " run --allow-degraded"; !strings.Contains(string(updateReadFile(t, brokerUnitPath(t, "peer"))), want) {
			t.Fatalf("the reinstalled user unit does not run through the program-name link; want %q in:\n%s",
				want, updateReadFile(t, brokerUnitPath(t, "peer")))
		}
		selfUpdateWaitUserBrokerVersion(t, "peer", relayUpdateNewVersion)
	})

	t.Run("REQ-update-031: the account's own update leaves the system services unchanged", func(t *testing.T) {
		_ = runProgramAs(t, "peer", relayUserEnv(t, "peer"), selfUpdateBinary, brokerProgram, "remove")

		relayUpdatePrepareSystem(t, false)
		userTarget, _ := relayUpdatePrepareUser(t, "peer", relayUpdateUserBrokerListen, false, false)
		snap := relayUpdateSnapshotFor(t, "root", selfUpdateBinary)

		fake := relayUpdateFake(t, relayUpdateNextArtifact, relayUpdateNextChecksums)
		res := relayUpdateRunUserSuccess(t, "peer", userTarget, fake)
		relayUpdateAssertSuccess(t, res)

		if got := updateBinaryVersion(t, userTarget); got != "peers "+relayUpdateNewVersion {
			t.Fatalf("the user binary reports %q, want %q", got, "peers "+relayUpdateNewVersion)
		}
		selfUpdateWaitUserBrokerVersion(t, "peer", relayUpdateNewVersion)
		relayUpdateAssertUnchanged(t, "root", selfUpdateBinary, snap)
	})
}

// relayUpdateCheckRewrites runs one configuration of REQ-update-009 and
// REQ-update-030 at a level: it stops the kinds the case leaves stopped, installs
// the user's earlier drop-in on the kinds that stay running, updates, and checks
// both definitions and both services' states.
func relayUpdateCheckRewrites(t *testing.T, account, level string, brokerRunning, relayRunning bool, fake *harness.FakeGitHub) {
	t.Helper()

	var (
		target string
		env    []string
	)
	if account == "root" {
		relayUpdatePrepareSystem(t, false)
		target = selfUpdateBinary
	} else {
		target, env = relayUpdatePrepareUser(t, account, relayUpdateUserBrokerListen, false, true)
	}
	if env == nil {
		env = relayUserEnv(t, account)
	}

	if !brokerRunning {
		mustRunProgram(t, account, env, target, brokerProgram, "stop")
		relayUpdateAssertStopped(t, account, "Broker")
	}
	if !relayRunning {
		mustRunProgram(t, account, env, target, relayProgram, "stop")
		relayUpdateAssertStopped(t, account, "relay")
	}

	beforeBroker, _ := relayUpdateBrokerPID(t, account)
	beforeRelay, _ := relayMainPID(t, account)

	if brokerRunning {
		relayUpdateWriteDropIn(t, account, relayUpdateUnitPath(t, account, "Broker"), "e2e-kept.conf", "[Service]\nEnvironment="+relayUpdateKeptEnv+"\n")
		relayUpdateRestartUnit(t, account, "peers.service")
		relayUpdateWaitBroker(t, account, relayUpdateOldVersion)
	}
	if relayRunning {
		relayUpdateWriteDropIn(t, account, relayUpdateUnitPath(t, account, "relay"), "e2e-kept.conf", "[Service]\nEnvironment="+relayUpdateKeptEnv+"\n")
		relayUpdateRestartUnit(t, account, relayUnitName)
		waitRelayRunning(t, account, relayUpdateOldVersion)
	}

	var res syscontainer.Result
	if account == "root" {
		res = relayUpdateRunSystemSuccess(t, fake)
	} else {
		res = relayUpdateRunUserSuccess(t, account, target, fake)
	}
	var want []string
	want = append(want, "Installed peers "+relayUpdateNewVersion+" at "+target+".")
	if brokerRunning {
		want = append(want, relayUpdateRestartedLine(level, "Broker"))
	} else {
		want = append(want, relayUpdateLeftStoppedLine(level, "Broker"))
	}
	if relayRunning {
		want = append(want, relayUpdateRestartedLine(level, "relay"))
	} else {
		want = append(want, relayUpdateLeftStoppedLine(level, "relay"))
	}
	relayUpdateAssertSuccess(t, res, want...)

	if got := updateBinaryVersion(t, target); got != "peers "+relayUpdateNewVersion {
		t.Fatalf("the installed binary reports %q, want %q", got, "peers "+relayUpdateNewVersion)
	}

	if brokerRunning {
		relayUpdateWaitBroker(t, account, relayUpdateNewVersion)
		if after, _ := relayUpdateBrokerPID(t, account); after == beforeBroker {
			t.Errorf("the Broker kept main process id %d, want it restarted", beforeBroker)
		}
		relayUpdateAssertProcessEnvironment(t, account, "Broker", relayUpdateBrokerEnv, relayUpdateKeptEnv)
	} else {
		relayUpdateAssertStopped(t, account, "Broker")
		relayUpdateAssertUnitMarker(t, account, "Broker", relayUpdateBrokerEnv)
		relayUpdateStartService(t, account, "Broker")
		relayUpdateWaitBroker(t, account, relayUpdateNewVersion)
		relayUpdateAssertProcessEnvironment(t, account, "Broker", relayUpdateBrokerEnv)
	}

	if relayRunning {
		waitRelayRunning(t, account, relayUpdateNewVersion)
		if after, _ := relayMainPID(t, account); after == beforeRelay {
			t.Errorf("the relay kept main process id %d, want it restarted", beforeRelay)
		}
		relayUpdateAssertProcessEnvironment(t, account, "relay", relayNextUnitEnv, relayUpdateKeptEnv)
	} else {
		relayUpdateAssertStopped(t, account, "relay")
		relayUpdateAssertUnitMarker(t, account, "relay", relayNextUnitEnv)
		relayUpdateStartService(t, account, "relay")
		waitRelayRunning(t, account, relayUpdateNewVersion)
		relayUpdateAssertProcessEnvironment(t, account, "relay", relayNextUnitEnv)
	}
}

// relayUpdateStageNextRelease builds the next release with the relay marker and
// edits, and stages it as the artifact and checksums the fake GitHub API serves.
func relayUpdateStageNextRelease(t *testing.T, artifact, checksums string, edits ...postUpdateSourceEdit) {
	t.Helper()

	all := make([]postUpdateSourceEdit, 0, len(edits)+1)
	all = append(all, relayDefinitionMarkerEdit())
	all = append(all, edits...)
	next := postUpdateBuildEdits(t, relayUpdateNewVersion, all...)
	postUpdateStageNext(t, relayUpdateNewVersion, artifact, checksums, next)
}

// relayUpdateBrokerUserMarkerEdit adds the next release's Broker marker to the
// user Broker unit template.
func relayUpdateBrokerUserMarkerEdit() postUpdateSourceEdit {
	const original = "[Service]\nType=simple\nExecStart=%s run --allow-degraded\nRestart=always\nRestartSec=5\nUMask=0077\n\n[Install]\nWantedBy=default.target"
	return postUpdateSourceEdit{
		path:     "internal/service/units.go",
		original: original,
		replacement: "[Service]\nEnvironment=\"" + relayUpdateBrokerEnv + "\"\n" +
			"Type=simple\nExecStart=%s run --allow-degraded\nRestart=always\nRestartSec=5\nUMask=0077\n\n[Install]\nWantedBy=default.target",
	}
}

// relayUpdateBrokerSystemMarkerEdit adds the next release's Broker marker to the
// system Broker unit template.
func relayUpdateBrokerSystemMarkerEdit() postUpdateSourceEdit {
	const original = "[Service]\nType=simple\nExecStart=%s run --allow-degraded\nRestart=always\nRestartSec=5\nUMask=0022\nNoNewPrivileges=yes"
	return postUpdateSourceEdit{
		path:     "internal/service/units.go",
		original: original,
		replacement: "[Service]\nEnvironment=\"" + relayUpdateBrokerEnv + "\"\n" +
			"Type=simple\nExecStart=%s run --allow-degraded\nRestart=always\nRestartSec=5\nUMask=0022\nNoNewPrivileges=yes",
	}
}

// relayUpdatePrepareUser installs the old release as account's user installation
// with services running. withRelay installs and starts the relay service too;
// check is the Broker's update.check value.
func relayUpdatePrepareUser(t *testing.T, account, brokerListen string, check, withRelay bool) (string, []string) {
	t.Helper()

	env := relayUserEnv(t, account)
	home := accountHome(t, account)
	target := filepath.Join(home, "bin", "peers")

	if _, err := os.Stat(target); err == nil {
		_ = runProgramAs(t, account, env, target, relayProgram, "stop")
		_ = runProgramAs(t, account, env, target, brokerProgram, "stop")
		_ = runProgramAs(t, account, env, target, relayProgram, "remove")
		_ = runProgramAs(t, account, env, target, brokerProgram, "remove")
	}

	uid, gid := accountIDs(t, account)
	syscontainer.CopyReleaseArtifact(t, relayUpdateOldArtifact, target, 0o755)
	for _, path := range []string{filepath.Dir(target), target} {
		if err := os.Chown(path, uid, gid); err != nil {
			t.Fatalf("chown %s to %s: %v", path, account, err)
		}
	}
	if err := os.Chmod(filepath.Dir(target), 0o755); err != nil {
		t.Fatalf("chmod %s: %v", filepath.Dir(target), err)
	}

	selfUpdateWriteAccountConfig(t, filepath.Join(home, ".peers", "config.yaml"), uint32(uid), uint32(gid),
		fmt.Sprintf("broker:\n  listen: %q\nupdate:\n  check: %t\n  check_interval: 1h\n", brokerListen, check))

	if withRelay {
		setRelayConfig(t, account, map[string]string{
			"relay.address":         relayUpdateUserRelayListen,
			"relay.tls":             "self_signed",
			"relay.listen":          relayUpdateUserRelayListen,
			"update.check_interval": "1h",
		})
	}

	waitUserManager(t, uint32(uid))

	mustRunProgram(t, account, env, target, brokerProgram, "install")
	if withRelay {
		mustRunProgram(t, account, env, target, relayProgram, "install")
	}

	selfUpdateWaitUserBrokerVersion(t, account, relayUpdateOldVersion)
	if withRelay {
		waitRelayRunning(t, account, relayUpdateOldVersion)
	}
	return target, env
}

// relayUpdatePrepareSystem installs the old release as the system installation
// with both services running; check is the Broker's update.check value.
func relayUpdatePrepareSystem(t *testing.T, check bool) {
	t.Helper()

	if _, err := os.Stat(selfUpdateBinary); err == nil {
		_ = runProgramAs(t, "root", nil, selfUpdateBinary, relayProgram, "stop")
		_ = runProgramAs(t, "root", nil, selfUpdateBinary, brokerProgram, "stop")
		_ = runProgramAs(t, "root", nil, selfUpdateBinary, relayProgram, "remove")
		_ = runProgramAs(t, "root", nil, selfUpdateBinary, brokerProgram, "remove")
	}

	syscontainer.CopyReleaseArtifact(t, relayUpdateOldArtifact, selfUpdateBinary, 0o755)
	mustRun(t, "root", nil, "chown", "0:0", selfUpdateBinary)
	mustRun(t, "root", nil, "chmod", "0755", selfUpdateBinary)

	writeOwnedFile(t, selfUpdateConfigPath, []byte(fmt.Sprintf(
		"broker:\n  listen: %q\nupdate:\n  check: %t\n  check_interval: 1h\n", ":17443", check)), 0, 0, 0o600)

	setRelayConfig(t, "root", map[string]string{
		"relay.address":         relayInstallDefaultAddress,
		"relay.tls":             "self_signed",
		"update.check_interval": "1h",
	})

	mustRunProgram(t, "root", nil, selfUpdateBinary, brokerProgram, "install")
	mustRunProgram(t, "root", nil, selfUpdateBinary, relayProgram, "install")

	selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, relayUpdateOldVersion)
	waitRelayRunning(t, "root", relayUpdateOldVersion)
}

// relayUpdateInstallUserBrokerOnSystemBinary installs account's user Broker
// service so that its definition starts the system installation's binary.
func relayUpdateInstallUserBrokerOnSystemBinary(t *testing.T, account string) {
	t.Helper()

	uid, gid := accountIDs(t, account)
	home := accountHome(t, account)
	selfUpdateWriteAccountConfig(t, filepath.Join(home, ".peers", "config.yaml"), uint32(uid), uint32(gid),
		fmt.Sprintf("broker:\n  listen: %q\nupdate:\n  check: false\n", relayUpdateUserBrokerListen))

	waitUserManager(t, uint32(uid))

	mustRunProgram(t, account, relayUserEnv(t, account), selfUpdateBinary, brokerProgram, "install")
	selfUpdateWaitUserBrokerVersion(t, account, relayUpdateOldVersion)
}

func relayUpdateBinaryFor(t *testing.T, account string) string {
	t.Helper()

	if account == "root" {
		return selfUpdateBinary
	}
	return filepath.Join(accountHome(t, account), "bin", "peers")
}

// relayUpdateUnitPath is the systemd unit file of a kind at a level.
func relayUpdateUnitPath(t *testing.T, account, kind string) string {
	t.Helper()

	if kind == "relay" {
		return relayFilesFor(t, account).Unit
	}
	return brokerUnitPath(t, account)
}

func relayUpdateWaitBroker(t *testing.T, account, version string) {
	t.Helper()

	if account == "root" {
		selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, version)
		return
	}
	selfUpdateWaitUserBrokerVersion(t, account, version)
}

// relayUpdateWriteDropIn writes content to a drop-in of the unit path at
// account's level and reloads the level's service manager.
func relayUpdateWriteDropIn(t *testing.T, account, unit, name, content string) {
	t.Helper()

	dir := unit + ".d"
	uid, gid := accountIDs(t, account)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	if err := os.Chown(dir, uid, gid); err != nil {
		t.Fatalf("chown %s to %s: %v", dir, account, err)
	}
	writeOwnedFile(t, filepath.Join(dir, name), []byte(content), uid, gid, 0o644)
	relayUpdateDaemonReload(t, account)
}

func relayUpdateDaemonReload(t *testing.T, account string) {
	t.Helper()

	if account == "root" {
		mustRun(t, "root", nil, "systemctl", "daemon-reload")
		return
	}
	mustRun(t, account, relayUserEnv(t, account), "systemctl", "--user", "daemon-reload")
}

func relayUpdateRestartUnit(t *testing.T, account, unit string) {
	t.Helper()

	args := []string{"restart", unit}
	env := relayUserEnv(t, account)
	if account != "root" {
		args = append([]string{"--user"}, args...)
	}
	mustRun(t, account, env, "systemctl", args...)
}

// relayUpdateStartService starts kind at the level.
func relayUpdateStartService(t *testing.T, account, kind string) {
	t.Helper()

	program := brokerProgram
	if kind == "relay" {
		program = relayProgram
	}
	if res := runProgramAs(t, account, relayUserEnv(t, account), relayUpdateBinaryFor(t, account), program, "start"); res.ExitCode != 0 {
		t.Fatalf("%s start as %s: exit %d\nstdout:\n%s\nstderr:\n%s",
			program, account, res.ExitCode, res.Stdout, res.Stderr)
	}
}

func relayUpdateIsActive(t *testing.T, account, kind string) string {
	t.Helper()

	unit := filepath.Base(relayUpdateUnitPath(t, account, kind))
	if account == "root" {
		return selfUpdateUnitState(t, account, nil, unit)
	}
	return selfUpdateUnitState(t, account, relayUserEnv(t, account), unit, "--user")
}

// relayUpdateAssertStopped checks that the service manager reports kind stopped
// and no process of it runs.
func relayUpdateAssertStopped(t *testing.T, account, kind string) {
	t.Helper()

	if state := relayUpdateIsActive(t, account, kind); state == "active" {
		t.Errorf("the %s service is %q, want it stopped", kind, state)
	}
	if kind == "relay" {
		if pid, running := relayMainPID(t, account); running {
			t.Errorf("the relay runs with pid %d, want it stopped", pid)
		}
		return
	}
	if pid, running := relayUpdateBrokerPID(t, account); running {
		t.Errorf("the Broker runs with pid %d, want it stopped", pid)
	}
}

// relayUpdateAssertUnitMarker checks that the on-disk definition carries the
// next release's setting.
func relayUpdateAssertUnitMarker(t *testing.T, account, kind, marker string) {
	t.Helper()

	unit := relayUpdateUnitPath(t, account, kind)
	data := string(updateReadFile(t, unit))
	if !strings.Contains(data, marker) {
		t.Errorf("the %s unit %s was not rewritten in the next version's format:\n%s", kind, unit, data)
	}
}

// relayUpdateAssertProcessEnvironment checks that the running kind service's
// process environment carries each entry, read from /proc/<pid>/environ. The
// next version's marker is in the rewritten definition and the kept entry is in
// the user's drop-in, so both prove the setting took effect on the new process.
func relayUpdateAssertProcessEnvironment(t *testing.T, account, kind string, want ...string) {
	t.Helper()

	var pid int
	if kind == "relay" {
		pid, _ = relayMainPID(t, account)
	} else {
		pid, _ = relayUpdateBrokerPID(t, account)
	}
	if pid <= 0 {
		t.Fatalf("the %s service at the %s level reports no main process", kind, account)
	}
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
	if err != nil {
		t.Fatalf("reading the environment of pid %d: %v", pid, err)
	}
	entries := strings.Split(string(data), "\x00")
	for _, entry := range want {
		found := false
		for _, got := range entries {
			if got == entry {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("the %s service environment (pid %d) does not contain %q:\n%q", kind, pid, entry, entries)
		}
	}
}

// relayUpdateRunUserSuccess runs peers update as account against target; it uses
// the product's wait, so a slow service still fails the update rather than the
// test hiding it.
func relayUpdateRunUserSuccess(t *testing.T, account, target string, fake *harness.FakeGitHub) syscontainer.Result {
	t.Helper()

	env := append(relayUserEnv(t, account), "PEERS_TEST_UPDATE_API="+fake.URL())
	return runWithEnv(t, account, env, target, "update", "--yes")
}

func relayUpdateRunSystemSuccess(t *testing.T, fake *harness.FakeGitHub) syscontainer.Result {
	t.Helper()

	return syscontainer.RunAs(t, "root", selfUpdateAPIEnv(fake), "update", "--yes")
}

func relayUpdateAssertSuccess(t *testing.T, res syscontainer.Result, want ...string) string {
	t.Helper()

	combined := res.Stdout + res.Stderr
	if res.ExitCode != 0 {
		t.Fatalf("peers update exited %d, want 0\nstdout:\n%s\nstderr:\n%s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, text := range want {
		if !strings.Contains(combined, text) {
			t.Errorf("the update output does not contain %q:\n%s", text, combined)
		}
	}
	return combined
}

// relayUpdateAssertNoStep checks that the installed next release answers the
// hidden post-update command with the reserved exit code 2, so the update above
// exercised "no step" rather than a step that happened to succeed.
func relayUpdateAssertNoStep(t *testing.T, account, target, level string) {
	t.Helper()

	res := runWithEnv(t, account, relayUserEnv(t, account), target, "internal", "post-update", "--level", level)
	if res.ExitCode != 2 {
		t.Fatalf("the next binary's internal post-update exited %d, want the reserved 2\nstdout:\n%s\nstderr:\n%s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
}

func relayUpdateRestartedLine(level, kind string) string {
	return "Restarted the " + level + "-level " + kind + " service; it runs peers " + relayUpdateNewVersion + "."
}

func relayUpdateLeftStoppedLine(level, kind string) string {
	return "The " + level + "-level " + kind + " service is not running and was not started; it runs peers " +
		relayUpdateNewVersion + " when next started."
}

func relayUpdatePointRelayAt(t *testing.T, account string, fake *harness.FakeGitHub) {
	t.Helper()

	setRelayUnitEnv(t, account,
		"PEERS_TEST_UPDATE_API="+fake.URL(),
		"PEERS_TEST_UPDATE_INITIAL_DELAY=3s")
	relayUpdateRestartUnit(t, account, relayUnitName)
	waitRelayRunning(t, account, relayUpdateOldVersion)
}

func relayUpdatePointBrokerAt(t *testing.T, account string, fake *harness.FakeGitHub) {
	t.Helper()

	relayUpdateWriteDropIn(t, account, relayUpdateUnitPath(t, account, "Broker"), "e2e-check.conf",
		"[Service]\nEnvironment=PEERS_TEST_UPDATE_API="+fake.URL()+"\nEnvironment=PEERS_TEST_UPDATE_INITIAL_DELAY=3s\n")
	relayUpdateRestartUnit(t, account, "peers.service")
	relayUpdateWaitBroker(t, account, relayUpdateOldVersion)
}

func relayUpdateWaitCheck(t *testing.T, fake *harness.FakeGitHub, what string) {
	t.Helper()

	harness.Eventually(t, updateCheckArrivalBound, what, func() (bool, string) {
		if fake.Requests() > 0 {
			return true, ""
		}
		return false, "no request reached the service's release server"
	})
}

// relayUpdateAssertDownloads checks REQ-update-029 with both services running.
func relayUpdateAssertDownloads(t *testing.T, command, relay, broker *harness.FakeGitHub) {
	t.Helper()

	relayUpdateAssertCommandDownloads(t, command)
	if got := relay.Downloads(); got != 0 {
		t.Errorf("the relay service downloaded %d assets, want none", got)
	}
	if got := broker.Downloads(); got != 0 {
		t.Errorf("the Broker service downloaded %d assets, want none", got)
	}
}

func relayUpdateAssertCommandDownloads(t *testing.T, command *harness.FakeGitHub) {
	t.Helper()

	if got := command.Downloads(); got == 0 {
		t.Errorf("the process running peers update downloaded no assets from its own release server")
	}
}
