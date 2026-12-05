//go:build e2e

package e2e

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// TestREQUpdate028_NonRootRefusedOnSystemInstallation checks that an account
// other than root is refused against a system-level installation before asking
// or downloading, and that the binary and the running Broker stay unchanged.
func TestREQUpdate028_NonRootRefusedOnSystemInstallation(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-028"))
		return
	}
	updateRequireFeature(t)

	serviceFake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	commandFake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	selfUpdateInstallSystemServiceFrom(t, serviceFake, updateOldArtifact, updateOldVersion)

	// The acceptance gives the caller membership in the admin group and write
	// permission on the Broker's configuration file, so the refusal cannot be a
	// generic permission failure.
	selfUpdateRunRoot(t, "usermod", "-aG", selfUpdateAdminGroup, installAccount)
	selfUpdateRunRoot(t, "chgrp", selfUpdateAdminGroup, selfUpdateConfigPath)
	selfUpdateRunRoot(t, "chmod", "0660", selfUpdateConfigPath)

	beforeHash := updateFileHash(t, selfUpdateBinary)
	beforeUID, beforeGID, beforeMode := fileOwnerAndMode(t, selfUpdateBinary)
	beforeVersion := updateSystemBrokerVersion(t)
	beforePID, ok := systemServiceMainPID(t)
	if !ok || beforePID == 0 {
		t.Fatalf("systemctl did not report the system Broker's MainPID before the refusal")
	}

	res := syscontainer.RunAs(t, installAccount, selfUpdateAPIEnv(commandFake), "update", "--yes")
	combined := res.Stdout + res.Stderr
	if res.ExitCode != 1 {
		t.Fatalf("peers update --yes as %s exited %d, want 1\nstdout:\n%s\nstderr:\n%s",
			installAccount, res.ExitCode, res.Stdout, res.Stderr)
	}
	want := "the system-level installation is updated as root; run sudo peers update"
	if !strings.Contains(combined, want) {
		t.Fatalf("the refusal does not contain %q:\n%s", want, combined)
	}
	if strings.Contains(combined, "Update to the latest release?") {
		t.Fatalf("the refused update asked the confirmation question:\n%s", combined)
	}
	if n := commandFake.Requests(); n != 0 {
		t.Fatalf("the refused update sent %d requests to the release server, want none", n)
	}

	if after := updateFileHash(t, selfUpdateBinary); after != beforeHash {
		t.Fatalf("the binary at %s changed after the refusal", selfUpdateBinary)
	}
	afterUID, afterGID, afterMode := fileOwnerAndMode(t, selfUpdateBinary)
	if afterUID != beforeUID || afterGID != beforeGID || afterMode != beforeMode {
		t.Fatalf("%s owner:mode changed from %d:%d %#o to %d:%d %#o after the refusal",
			selfUpdateBinary, beforeUID, beforeGID, beforeMode, afterUID, afterGID, afterMode)
	}
	if after := updateSystemBrokerVersion(t); after != beforeVersion {
		t.Fatalf("the Broker reports version %q after the refusal, want %q", after, beforeVersion)
	}
	if after, ok := systemServiceMainPID(t); !ok || after != beforePID {
		t.Fatalf("the system Broker MainPID changed from %d to %d after the refusal", beforePID, after)
	}
}

// TestREQUpdate029_CommandDownloadsNotTheService checks that the process running
// peers update performs the download and replacement itself at both levels,
// with the level's Broker service running and then stopped.
func TestREQUpdate029_CommandDownloadsNotTheService(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}
	updateRequireFeature(t)

	// Both levels run in one container; the install archive is staged under the
	// top-level test's name, so the levels are not subtests.
	svc := updateSetupUserService(t)
	userServiceFake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	userCommandFake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	selfUpdateSetUserUnitEnv(t, "peer", svc.userEnv, userServiceFake.URL())

	updateCommandDownloadedNotTheUserService(t, svc, userCommandFake, userServiceFake)

	mustRun(t, "peer", svc.userEnv, "systemctl", "--user", "stop", "peers.service")
	updateRestoreUserBinary(t, svc.target)
	updateCommandDownloadedNotTheUserService(t, svc, userCommandFake, userServiceFake)

	serviceFake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	commandFake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	selfUpdateInstallSystemServiceFrom(t, serviceFake, updateOldArtifact, updateOldVersion)

	updateCommandDownloadedNotTheSystemService(t, commandFake, serviceFake)

	mustRun(t, "root", nil, "systemctl", "stop", "peers.service")
	updateRestoreSystemBinary(t)
	updateCommandDownloadedNotTheSystemService(t, commandFake, serviceFake)
}

func updateCommandDownloadedNotTheUserService(t *testing.T, svc updateUserService, commandFake, serviceFake *harness.FakeGitHub) {
	t.Helper()

	commandFake.ResetRequests()
	serviceFake.ResetRequests()
	env := append(append([]string(nil), svc.userEnv...), "PEERS_TEST_UPDATE_API="+commandFake.URL())
	res := runWithEnv(t, "peer", env, svc.target, "update", "--yes")
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes as peer exited %d\nstdout:\n%s\nstderr:\n%s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	updateRequireCommandDownloaded(t, commandFake, serviceFake)
	if got := updateBinaryVersion(t, svc.target); got != "peers "+updateNewVersion {
		t.Fatalf("the user binary reports %q, want %q", got, "peers "+updateNewVersion)
	}
}

func updateCommandDownloadedNotTheSystemService(t *testing.T, commandFake, serviceFake *harness.FakeGitHub) {
	t.Helper()

	commandFake.ResetRequests()
	serviceFake.ResetRequests()
	res := syscontainer.RunAs(t, "root", selfUpdateAPIEnv(commandFake), "update", "--yes")
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes as root exited %d\nstdout:\n%s\nstderr:\n%s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	updateRequireCommandDownloaded(t, commandFake, serviceFake)
	if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+updateNewVersion {
		t.Fatalf("the system binary reports %q, want %q", got, "peers "+updateNewVersion)
	}
}

// updateRequireCommandDownloaded checks that the command's server served the
// archive and checksums.txt, and the service's server served no download; its
// version check may still have reached the service's server.
func updateRequireCommandDownloaded(t *testing.T, commandFake, serviceFake *harness.FakeGitHub) {
	t.Helper()

	if got := commandFake.Downloads(); got != 2 {
		t.Fatalf("the command's release server served %d downloads, want the archive and checksums.txt", got)
	}
	if got := serviceFake.Downloads(); got != 0 {
		t.Fatalf("the service's release server served %d downloads, want none", got)
	}
}

func updateRestoreUserBinary(t *testing.T, target string) {
	t.Helper()

	_, uid, gid := updatePeerIDs(t)
	syscontainer.CopyReleaseArtifact(t, updateOldArtifact, target, 0o755)
	if err := os.Chown(target, uid, gid); err != nil {
		t.Fatalf("chown %s to peer: %v", target, err)
	}
}

func updateRestoreSystemBinary(t *testing.T) {
	t.Helper()

	syscontainer.CopyReleaseArtifact(t, updateOldArtifact, selfUpdateBinary, 0o755)
	selfUpdateRunRoot(t, "chown", "0:0", selfUpdateBinary)
	selfUpdateRunRoot(t, "chmod", "0755", selfUpdateBinary)
}

func updateSystemBrokerVersion(t *testing.T) string {
	t.Helper()

	oracle, err := node.DialOracle(selfUpdateSystemSocket)
	if err != nil {
		t.Fatalf("dialing the system Broker at %s: %v", selfUpdateSystemSocket, err)
	}
	defer func() { _ = oracle.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), selfUpdateStatusRPCTimeout)
	defer cancel()
	resp, err := oracle.UpdateStatus(ctx)
	if err != nil {
		t.Fatalf("reading the system Broker's version: %v", err)
	}
	return resp.GetCurrentVersion()
}
