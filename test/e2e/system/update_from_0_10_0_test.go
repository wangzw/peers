//go:build e2e

package e2e

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// The releases the REQ-update-044 scenarios install and serve: 0.10.0 predates
// the program names, and the new release creates the links and rewrites the
// definitions.
const (
	updateFrom0100OldTag     = "v0.10.0"
	updateFrom0100OldVersion = "0.10.0"
	updateFrom0100NewVersion = "0.11.0"

	// updateFrom0100OldArtifact is the staged 0.10.0 binary both levels install.
	updateFrom0100OldArtifact = "update-from-0100-old-" + updateFrom0100OldVersion

	// The success release's staged files; the names carry the level so parallel
	// tests stage distinct files.
	updateFrom0100UserArtifact    = "update-from-0100-user-" + updateFrom0100NewVersion + ".tar.gz"
	updateFrom0100UserChecksums   = "update-from-0100-user-checksums-" + updateFrom0100NewVersion + ".txt"
	updateFrom0100SystemArtifact  = "update-from-0100-system-" + updateFrom0100NewVersion + ".tar.gz"
	updateFrom0100SystemChecksums = "update-from-0100-system-checksums-" + updateFrom0100NewVersion + ".txt"

	// updateFrom0100UserListen is the user relay's address; the system relay
	// uses the template's default address.
	updateFrom0100UserListen = "127.0.0.1:17464"

	// The rollback release rewrites the definitions and then fails its
	// post-update step, so the links it created stay beside the restored binary.
	updateFrom0100RollbackVersion   = "0.11.1"
	updateFrom0100RollbackReason    = "the post-update step failed after rewriting the definitions: e2e"
	updateFrom0100RollbackArtifact  = "update-from-0100-rollback-" + updateFrom0100RollbackVersion + ".tar.gz"
	updateFrom0100RollbackChecksums = "update-from-0100-rollback-checksums-" + updateFrom0100RollbackVersion + ".txt"

	// The REQ-update-031 scenarios serve the same new release; each test stages
	// its own copy so parallel tests never write the same file.
	updateFrom0100OtherLevelArtifact       = "update-from-0100-other-level-" + updateFrom0100NewVersion + ".tar.gz"
	updateFrom0100OtherLevelChecksums      = "update-from-0100-other-level-checksums-" + updateFrom0100NewVersion + ".txt"
	updateFrom0100RelayOtherLevelArtifact  = "update-from-0100-relay-other-level-" + updateFrom0100NewVersion + ".tar.gz"
	updateFrom0100RelayOtherLevelChecksums = "update-from-0100-relay-other-level-checksums-" + updateFrom0100NewVersion + ".txt"
)

// updateFrom0100PostUpdateTail is the end of RewriteDefinitions on Linux: the
// daemon-reload and the successful return. The rollback release replaces the
// return with a failure after the links were created and the definitions
// rewritten.
const updateFrom0100PostUpdateTail = "\tif opts.GOOS == \"linux\" {\n" +
	"\t\tvar res Result\n" +
	"\t\tif err := runSystemctlCommand(opts, &res, \"daemon-reload\"); err != nil {\n" +
	"\t\t\treturn rollBackRewrite(opts, rewritten, err)\n" +
	"\t\t}\n" +
	"\t}\n" +
	"\treturn nil\n}"

// TestREQUpdate044_UpdateFrom0100UserLevel checks REQ-update-044 at the user
// level on Linux: an update from 0.10.0 creates both program-name links beside
// the binary as relative symbolic links, every definition of the level starts
// its program through its link, both services run the new release, and the
// relay's definition differs only in its start command. A failed post-update
// step leaves the links in place and restores the 0.10.0 binary.
func TestREQUpdate044_UpdateFrom0100UserLevel(t *testing.T) {
	if !syscontainer.InContainer() {
		updateFrom0100StageOld(t)
		updateFrom0100StageRelease(t, updateFrom0100UserArtifact, updateFrom0100UserChecksums)
		updateFrom0100StageRollback(t)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	const account = "peer"

	t.Run("the update creates the links and rewrites the definitions", func(t *testing.T) {
		target, env := updateFrom0100PrepareUser(t)
		fake := updateFrom0100Fake(t, updateFrom0100NewVersion, updateFrom0100UserArtifact, updateFrom0100UserChecksums)
		files := relayFilesFor(t, account)
		beforeUnit := updateReadFile(t, files.Unit)
		relayLink := filepath.Join(filepath.Dir(target), progname.Relay)

		res := runWithEnv(t, account, append(env, "PEERS_TEST_UPDATE_API="+fake.URL()), target, "update", "--yes")
		combined := relayUpdateAssertSuccess(t, res,
			"Installed peers "+updateFrom0100NewVersion+" at "+target+".",
			relayV1RestartedLine("user", "Broker", updateFrom0100NewVersion),
			relayV1RestartedLine("user", "relay", updateFrom0100NewVersion))
		if strings.Contains(combined, "Rolled back") {
			t.Fatalf("the update rolled back:\n%s", combined)
		}
		if got := updateBinaryVersion(t, target); got != "peers "+updateFrom0100NewVersion {
			t.Fatalf("the installed binary reports %q, want %q", got, "peers "+updateFrom0100NewVersion)
		}
		updateFrom0100AssertLinks(t, target)
		updateFrom0100AssertStartCommands(t, account, target)
		relayUpdateWaitBroker(t, account, updateFrom0100NewVersion)
		waitRelayRunning(t, account, updateFrom0100NewVersion)
		updateFrom0100AssertRelayOnlyStartCommand(t, files.Unit, beforeUnit,
			"ExecStart="+target+" service run --relay\n",
			"ExecStart="+relayLink+" run\n")
	})

	t.Run("a rollback leaves the links and the old binary", func(t *testing.T) {
		target, env := updateFrom0100PrepareUser(t)
		fake := updateFrom0100RollbackFake(t)
		files := relayFilesFor(t, account)
		beforeUnit := updateReadFile(t, files.Unit)

		res := runWithEnv(t, account, append(env, "PEERS_TEST_UPDATE_API="+fake.URL()), target, "update", "--yes")
		relayUpdateAssertFailure(t, res,
			"the post-update step failed",
			updateFrom0100RollbackReason,
			"Rolled back to peers "+updateFrom0100OldVersion)
		if got := updateBinaryVersion(t, target); got != "peers "+updateFrom0100OldVersion {
			t.Fatalf("the restored binary reports %q, want %q", got, "peers "+updateFrom0100OldVersion)
		}
		updateFrom0100AssertLinks(t, target)
		if got := updateReadFile(t, files.Unit); string(got) != string(beforeUnit) {
			t.Errorf("the rollback did not restore the relay definition\nbefore:\n%s\nafter:\n%s", beforeUnit, got)
		}
		relayUpdateWaitBroker(t, account, updateFrom0100OldVersion)
		waitRelayRunning(t, account, updateFrom0100OldVersion)
	})
}

// TestREQUpdate044_UpdateFrom0100SystemLevel checks the same at the system
// level as root.
func TestREQUpdate044_UpdateFrom0100SystemLevel(t *testing.T) {
	if !syscontainer.InContainer() {
		updateFrom0100StageOld(t)
		updateFrom0100StageRelease(t, updateFrom0100SystemArtifact, updateFrom0100SystemChecksums)
		updateFrom0100StageRollback(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}

	t.Run("the update creates the links and rewrites the definitions", func(t *testing.T) {
		updateFrom0100PrepareSystem(t)
		fake := updateFrom0100Fake(t, updateFrom0100NewVersion, updateFrom0100SystemArtifact, updateFrom0100SystemChecksums)
		files := relayFilesFor(t, "root")
		beforeUnit := updateReadFile(t, files.Unit)
		relayLink := filepath.Join(filepath.Dir(selfUpdateBinary), progname.Relay)

		res := relayUpdateRunSystemSuccess(t, fake)
		combined := relayUpdateAssertSuccess(t, res,
			"Installed peers "+updateFrom0100NewVersion+" at "+selfUpdateBinary+".",
			relayV1RestartedLine("system", "Broker", updateFrom0100NewVersion),
			relayV1RestartedLine("system", "relay", updateFrom0100NewVersion))
		if strings.Contains(combined, "Rolled back") {
			t.Fatalf("the update rolled back:\n%s", combined)
		}
		if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+updateFrom0100NewVersion {
			t.Fatalf("the installed binary reports %q, want %q", got, "peers "+updateFrom0100NewVersion)
		}
		updateFrom0100AssertLinks(t, selfUpdateBinary)
		updateFrom0100AssertStartCommands(t, "root", selfUpdateBinary)
		relayUpdateWaitBroker(t, "root", updateFrom0100NewVersion)
		waitRelayRunning(t, "root", updateFrom0100NewVersion)
		updateFrom0100AssertRelayOnlyStartCommand(t, files.Unit, beforeUnit,
			"ExecStart="+selfUpdateBinary+" service run --relay\n",
			"ExecStart="+relayLink+" run\n")
	})

	t.Run("a rollback leaves the links and the old binary", func(t *testing.T) {
		updateFrom0100PrepareSystem(t)
		fake := updateFrom0100RollbackFake(t)
		files := relayFilesFor(t, "root")
		beforeUnit := updateReadFile(t, files.Unit)

		res := syscontainer.RunAs(t, "root", selfUpdateAPIEnv(fake), "update", "--yes")
		relayUpdateAssertFailure(t, res,
			"the post-update step failed",
			updateFrom0100RollbackReason,
			"Rolled back to peers "+updateFrom0100OldVersion)
		if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+updateFrom0100OldVersion {
			t.Fatalf("the restored binary reports %q, want %q", got, "peers "+updateFrom0100OldVersion)
		}
		updateFrom0100AssertLinks(t, selfUpdateBinary)
		if got := updateReadFile(t, files.Unit); string(got) != string(beforeUnit) {
			t.Errorf("the rollback did not restore the relay definition\nbefore:\n%s\nafter:\n%s", beforeUnit, got)
		}
		relayUpdateWaitBroker(t, "root", updateFrom0100OldVersion)
		waitRelayRunning(t, "root", updateFrom0100OldVersion)
	})
}

// updateFrom0100StageOld builds 0.10.0 from its tag with the peers_testenv tag
// and stages it as the installation each scenario updates.
func updateFrom0100StageOld(t *testing.T) {
	t.Helper()

	old := harness.ReleaseBinaryFor(t, updateFrom0100OldTag, "linux")
	syscontainer.StageReleaseArtifact(t, updateFrom0100OldArtifact, updateReadFile(t, old), 0o755)
}

// updateFrom0100StageRelease builds the new release from this tree with the
// peers_testenv tag and stages its package and checksums.
func updateFrom0100StageRelease(t *testing.T, artifact, checksums string) {
	t.Helper()

	binary := harness.BuildBinaryVersion(t, updateFrom0100NewVersion, "linux", runtime.GOARCH, "peers_testenv")
	archive := harness.ReleaseTarGz(t, binary)
	syscontainer.StageReleaseArtifact(t, artifact, archive, 0o644)
	syscontainer.StageReleaseArtifact(t, checksums,
		harness.ChecksumLine(harness.ReleaseAssetName(updateFrom0100NewVersion, "linux", runtime.GOARCH), archive), 0o644)
}

// updateFrom0100StageRollback builds the release whose post-update step fails
// after creating the links and rewriting the definitions, and stages it.
func updateFrom0100StageRollback(t *testing.T) {
	t.Helper()

	failed := postUpdateBuildEdits(t, updateFrom0100RollbackVersion, postUpdateSourceEdit{
		path:     "internal/service/postupdate.go",
		original: updateFrom0100PostUpdateTail,
		replacement: strings.Replace(updateFrom0100PostUpdateTail, "\treturn nil\n}",
			"\treturn fmt.Errorf(\""+updateFrom0100RollbackReason+"\")\n}", 1),
	})
	postUpdateStageNext(t, updateFrom0100RollbackVersion,
		updateFrom0100RollbackArtifact, updateFrom0100RollbackChecksums, failed)
}

func updateFrom0100Fake(t *testing.T, version, artifact, checksums string) *harness.FakeGitHub {
	t.Helper()

	return harness.StartFakeGitHub(t, harness.Release{
		Version:     version,
		ArchiveName: harness.ReleaseAssetName(version, "linux", runtime.GOARCH),
		Archive:     updateReadStaged(t, artifact),
		Checksums:   updateReadStaged(t, checksums),
	})
}

func updateFrom0100RollbackFake(t *testing.T) *harness.FakeGitHub {
	t.Helper()

	return updateFrom0100Fake(t, updateFrom0100RollbackVersion,
		updateFrom0100RollbackArtifact, updateFrom0100RollbackChecksums)
}

// updateFrom0100PrepareUser installs 0.10.0 as account's user installation
// with its Broker service and a serving relay service running, and leaves both
// links beside the binary absent.
func updateFrom0100PrepareUser(t *testing.T) (string, []string) {
	t.Helper()

	const account = "peer"
	env := relayUserEnv(t, account)
	home := accountHome(t, account)
	target := filepath.Join(home, "bin", "peers")

	selfUpdateStopAndRemoveServices(t, account, env, target)

	uid, gid := accountIDs(t, account)
	syscontainer.CopyReleaseArtifact(t, updateFrom0100OldArtifact, target, 0o755)
	for _, path := range []string{filepath.Dir(target), target} {
		if err := os.Chown(path, uid, gid); err != nil {
			t.Fatalf("chown %s to %s: %v", path, account, err)
		}
	}
	if err := os.Chmod(filepath.Dir(target), 0o755); err != nil {
		t.Fatalf("chmod %s: %v", filepath.Dir(target), err)
	}

	selfUpdateWriteAccountConfig(t, filepath.Join(home, ".peers", "config.yaml"), uint32(uid), uint32(gid),
		fmt.Sprintf("broker:\n  listen: %q\nupdate:\n  check: false\n  check_interval: 1h\n", relayUpdateUserBrokerListen))
	setRelayConfig(t, account, map[string]string{
		"relay.address":         updateFrom0100UserListen,
		"relay.tls":             "self_signed",
		"relay.listen":          updateFrom0100UserListen,
		"update.check_interval": "1h",
	})
	waitUserManager(t, uint32(uid))

	mustRun(t, account, env, target, "service", "install")
	mustRun(t, account, env, target, "service", "install", "--relay")
	if got := updateBinaryVersion(t, target); got != "peers "+updateFrom0100OldVersion {
		t.Fatalf("the installed binary reports %q, want %q", got, "peers "+updateFrom0100OldVersion)
	}
	selfUpdateWaitUserBrokerVersion(t, account, updateFrom0100OldVersion)
	waitRelayRunning(t, account, updateFrom0100OldVersion)
	updateFrom0100RemoveLinks(t, target)
	return target, env
}

// updateFrom0100InstallUserBrokerOnSystemBinary installs account's user-level
// Broker service by running the system installation's 0.10.0 binary with its own
// `service install`, so the definition starts <system bin> service run: the
// pre-split command path a system update then refuses. It returns the account's
// systemd environment.
func updateFrom0100InstallUserBrokerOnSystemBinary(t *testing.T, account string) []string {
	t.Helper()

	uid, gid := accountIDs(t, account)
	home := accountHome(t, account)
	env := relayUserEnv(t, account)
	selfUpdateWriteAccountConfig(t, filepath.Join(home, ".peers", "config.yaml"), uint32(uid), uint32(gid),
		fmt.Sprintf("broker:\n  listen: %q\nupdate:\n  check: false\n  check_interval: 1h\n", relayUpdateUserBrokerListen))
	waitUserManager(t, uint32(uid))

	mustRun(t, account, env, selfUpdateBinary, "service", "install")
	selfUpdateWaitUserBrokerVersion(t, account, updateFrom0100OldVersion)
	return env
}

// updateFrom0100PrepareSystem installs 0.10.0 as the system installation with
// its Broker service and a serving relay service running, and leaves both links
// beside the binary absent.
func updateFrom0100PrepareSystem(t *testing.T) {
	t.Helper()

	selfUpdateStopAndRemoveServices(t, "root", nil, selfUpdateBinary)

	syscontainer.CopyReleaseArtifact(t, updateFrom0100OldArtifact, selfUpdateBinary, 0o755)
	mustRun(t, "root", nil, "chown", "0:0", selfUpdateBinary)
	mustRun(t, "root", nil, "chmod", "0755", selfUpdateBinary)

	writeOwnedFile(t, selfUpdateConfigPath, []byte(fmt.Sprintf(
		"broker:\n  listen: %q\nupdate:\n  check: false\n  check_interval: 1h\n", ":17443")), 0, 0, 0o600)
	setRelayConfig(t, "root", map[string]string{
		"relay.address":         relayInstallDefaultAddress,
		"relay.tls":             "self_signed",
		"update.check_interval": "1h",
	})

	mustRun(t, "root", nil, selfUpdateBinary, "service", "install")
	mustRun(t, "root", nil, selfUpdateBinary, "service", "install", "--relay")
	if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+updateFrom0100OldVersion {
		t.Fatalf("the installed binary reports %q, want %q", got, "peers "+updateFrom0100OldVersion)
	}
	selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, updateFrom0100OldVersion)
	waitRelayRunning(t, "root", updateFrom0100OldVersion)
	updateFrom0100RemoveLinks(t, selfUpdateBinary)
}

// updateFrom0100RemoveLinks removes the two program-name links beside target
// and fails if one remains.
func updateFrom0100RemoveLinks(t *testing.T, target string) {
	t.Helper()

	dir := filepath.Dir(target)
	for _, name := range []string{progname.Broker, progname.Relay} {
		path := filepath.Join(dir, name)
		removeLink(t, path)
		if _, err := os.Lstat(path); !os.IsNotExist(err) {
			t.Fatalf("%s still exists after its removal (error %v)", path, err)
		}
	}
}

// updateFrom0100AssertLinks checks that both program-name links exist beside
// target as symbolic links whose target text is target's base name.
func updateFrom0100AssertLinks(t *testing.T, target string) {
	t.Helper()

	dir := filepath.Dir(target)
	base := filepath.Base(target)
	for _, name := range []string{progname.Broker, progname.Relay} {
		path := filepath.Join(dir, name)
		if got := linkTarget(t, path); got != base {
			t.Errorf("%s points at %q, want the relative target %q", path, got, base)
		}
	}
}

// updateFrom0100AssertStartCommands checks that the level's Broker and relay
// definitions start their programs through the links beside target.
func updateFrom0100AssertStartCommands(t *testing.T, account, target string) {
	t.Helper()

	dir := filepath.Dir(target)
	brokerUnit := updateReadFile(t, brokerUnitPath(t, account))
	if want := "ExecStart=" + filepath.Join(dir, progname.Broker) + " run --allow-degraded"; !strings.Contains(string(brokerUnit), want) {
		t.Errorf("the Broker definition does not start the Broker through its link, want %q in:\n%s", want, brokerUnit)
	}
	relayUnit := updateReadFile(t, relayFilesFor(t, account).Unit)
	if want := "ExecStart=" + filepath.Join(dir, progname.Relay) + " run"; !strings.Contains(string(relayUnit), want) {
		t.Errorf("the relay definition does not start the relay through its link, want %q in:\n%s", want, relayUnit)
	}
}

// updateFrom0100AssertRelayOnlyStartCommand checks that the relay definition at
// path differs from before only in its start command.
func updateFrom0100AssertRelayOnlyStartCommand(t *testing.T, path string, before []byte, oldStart, newStart string) {
	t.Helper()

	if !strings.Contains(string(before), oldStart) {
		t.Fatalf("the relay definition before the update does not carry the start command %q:\n%s",
			strings.TrimSpace(oldStart), before)
	}
	want := strings.Replace(string(before), oldStart, newStart, 1)
	if got := updateReadFile(t, path); string(got) != want {
		t.Errorf("the relay definition changed beyond its start command across the update\nwant:\n%s\nafter:\n%s", want, got)
	}
}
