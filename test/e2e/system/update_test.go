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

const updateFrameBound = harness.EventTimeout

// TestREQUpdate001_PeriodicCheck checks that an enabled Broker learns a newer
// release, a disabled one sends no request, and a failing check leaves
// messaging working.
func TestREQUpdate001_PeriodicCheck(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Plain)
		return
	}
	updateRequireFeature(t)

	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	exe := updateStagedOldBinary()

	broker := updateStartPeerBroker(t, fake, true)
	updateWaitStatusLine(t, exe, updateStatusLine(updateNewVersion, updateOldVersion))
	broker.Stop(t)

	fake.ResetRequests()
	broker = updateStartPeerBroker(t, fake, false)
	harness.Consistently(t, updateFirstCheckBound, "no update request while checking is disabled", func() (bool, string) {
		if n := fake.Requests(); n != 0 {
			return false, fmt.Sprintf("the fake API received %d requests", n)
		}
		return true, ""
	})
	if res := updateStatus(t, exe); res.ExitCode != 0 {
		t.Fatalf("status after the disabled-check window exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	broker.Stop(t)

	fake.SetFailure(true)
	fake.ResetRequests()
	updateStartPeerBroker(t, fake, true)
	harness.Eventually(t, updateCheckArrivalBound, "the Broker's failed update check", func() (bool, string) {
		return fake.Requests() > 0, fmt.Sprintf("requests: %d", fake.Requests())
	})

	alpha := syscontainer.NewSession(t, "peer", "alpha")
	beta := syscontainer.NewSession(t, "peer", "beta")
	e2eSysWaitRegistered(t, alpha)
	e2eSysWaitRegistered(t, beta)

	const topic = "e2e/update-check-failure"
	e2eSysJoinTopic(t, alpha, topic)
	e2eSysJoinTopic(t, beta, topic)
	alphaSelf := e2eSysSelfAddress(t, alpha)
	betaSelf := e2eSysSelfAddress(t, beta)
	e2eSysWaitVisible(t, alpha, topic, betaSelf)
	e2eSysWaitVisible(t, beta, topic, alphaSelf)

	if text, isError := alpha.Call(t, "send_message", map[string]any{"to": betaSelf, "message": "still-working"}); isError {
		t.Fatalf("send_message after a failed update check reported an error: %s", text)
	}
	if frame, ok := beta.Fake.WaitFrame(updateFrameBound); !ok {
		t.Fatalf("the message did not reach beta within %s", updateFrameBound)
	} else if !strings.Contains(frame.Content, "still-working") {
		t.Fatalf("beta received %q, want the message sent after the failed check", frame.Content)
	}
}

// TestREQUpdate002_StatusShowsAvailableVersion checks that status carries both
// versions and the update command when a newer release exists and no update
// line when it does not.
func TestREQUpdate002_StatusShowsAvailableVersion(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Plain)
		return
	}
	updateRequireFeature(t)

	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	exe := updateStagedOldBinary()

	broker := updateStartPeerBroker(t, fake, true)
	updateWaitStatusLine(t, exe, updateStatusLine(updateNewVersion, updateOldVersion))
	status := updateStatus(t, exe)
	if status.ExitCode != 0 {
		t.Fatalf("status with an available update: exit %d\n%s", status.ExitCode, strings.TrimSpace(status.Stderr))
	}
	if want := "  version:      " + updateBinaryVersion(t, exe); !strings.Contains(status.Stdout, want+"\n") {
		t.Fatalf("status with an available update has no %q line:\n%s", want, status.Stdout)
	}

	// REQ-broker-config-143: available_version is present only when set.
	withUpdate := brokerStatusJSONDoc(t, updateStatusJSON(t, exe), 0)
	for member, want := range map[string]string{"service": "broker", "level": "user"} {
		if got := brokerStatusJSONMemberString(t, withUpdate, member); got != want {
			t.Errorf("status --json: %s = %q, want %q", member, got, want)
		}
	}
	if got := brokerStatusJSONMemberString(t, withUpdate, "available_version"); got != updateNewVersion {
		t.Errorf("status --json: available_version = %q, want %q", got, updateNewVersion)
	}
	if got := brokerStatusJSONMemberString(t, withUpdate, "version"); got != strings.TrimPrefix(updateBinaryVersion(t, exe), "peers ") {
		t.Errorf("status --json: version = %q, want the running Broker's %q", got, strings.TrimPrefix(updateBinaryVersion(t, exe), "peers "))
	}
	broker.Stop(t)

	fake.SetRelease(updateLoadRelease(t, updateOldVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	fake.ResetRequests()
	updateStartPeerBroker(t, fake, true)
	harness.Eventually(t, updateCheckArrivalBound, "the Broker's check against an up-to-date release", func() (bool, string) {
		return fake.Requests() > 0, fmt.Sprintf("requests: %d", fake.Requests())
	})
	harness.Consistently(t, updateCheckSettleWindow, "status without an update hint", func() (bool, string) {
		res := updateStatus(t, exe)
		if res.ExitCode != 0 {
			return false, fmt.Sprintf("status exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if strings.Contains(res.Stdout, "Update:") {
			return false, res.Stdout
		}
		return true, ""
	})
	withoutUpdate := brokerStatusJSONDoc(t, updateStatusJSON(t, exe), 0)
	for member, want := range map[string]string{"service": "broker", "level": "user"} {
		if got := brokerStatusJSONMemberString(t, withoutUpdate, member); got != want {
			t.Errorf("status --json without an available update: %s = %q, want %q", member, got, want)
		}
	}
	if raw, ok := withoutUpdate["available_version"]; ok {
		t.Errorf("status --json without an available update carries available_version: %s", raw)
	}
}

// TestREQUpdate003_SessionHintOncePerSession checks that only the first tool
// call of a session carries the update hint and that a new session gets it
// again.
func TestREQUpdate003_SessionHintOncePerSession(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Plain)
		return
	}
	updateRequireFeature(t)

	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	exe := updateStagedOldBinary()

	// Wait for the Broker to learn the release before starting a session, so the
	// first call always sees the update hint.
	updateStartPeerBroker(t, fake, true)
	updateWaitStatusLine(t, exe, updateStatusLine(updateNewVersion, updateOldVersion))

	hint := updateHint(updateNewVersion, updateOldVersion)

	a := syscontainer.NewSession(t, "peer", "hint-a")
	updateWaitAgentListed(t, "hint-a", exe)
	first, isError := a.Call(t, "list_brokers", nil)
	if isError {
		t.Fatalf("the first list_brokers of session hint-a failed: %s", first)
	}
	if !strings.Contains(first, hint) {
		t.Fatalf("the first tool result does not carry the update hint %q:\n%s", hint, first)
	}
	for _, forbidden := range []string{"update_broker", "call"} {
		if strings.Contains(first, forbidden) {
			t.Fatalf("the update hint names the tool %q, want only the terminal command:\n%s", forbidden, first)
		}
	}
	second, isError := a.Call(t, "list_brokers", nil)
	if isError {
		t.Fatalf("the second list_brokers of session hint-a failed: %s", second)
	}
	if strings.Contains(second, hint) {
		t.Fatalf("the second tool result of session hint-a repeats the update hint:\n%s", second)
	}

	b := syscontainer.NewSession(t, "peer", "hint-b")
	updateWaitAgentListed(t, "hint-b", exe)
	firstB, isError := b.Call(t, "list_brokers", nil)
	if isError {
		t.Fatalf("the first list_brokers of session hint-b failed: %s", firstB)
	}
	if !strings.Contains(firstB, hint) {
		t.Fatalf("the first tool result of a new session does not carry the update hint %q:\n%s", hint, firstB)
	}
}

// TestREQUpdate004_ConfirmedUpdateRestartsUserService checks that a confirmed
// update replaces the binary and restarts the user service on the new version.
func TestREQUpdate004_ConfirmedUpdateRestartsUserService(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}
	updateRequireFeature(t)

	svc := updateSetupUserService(t)
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	env := append(append([]string(nil), svc.userEnv...), "PEERS_TEST_UPDATE_API="+fake.URL())

	beforeHash := updateFileHash(t, svc.target)
	res := updateRunInteractive(t, "peer", env, svc.target, "y\n", "update")
	combined := res.Stdout + res.Stderr
	if res.ExitCode != 0 {
		t.Fatalf("the confirmed update exited %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{updateOldVersion, updateNewVersion} {
		if !strings.Contains(combined, want) {
			t.Fatalf("the update output does not name version %s:\n%s", want, combined)
		}
	}
	for _, want := range []string{
		"is installed at the user level",
		"Installed peers " + updateNewVersion,
		"Restarted the user-level Broker service; it runs peers " + updateNewVersion,
	} {
		if !strings.Contains(combined, want) {
			t.Fatalf("the update output does not contain %q:\n%s", want, combined)
		}
	}
	if fake.Downloads() == 0 {
		t.Errorf("the update reported success without downloading the release")
	}
	if after := updateFileHash(t, svc.target); after == beforeHash {
		t.Errorf("the binary at %s was not replaced", svc.target)
	}
	if got := updateBinaryVersion(t, svc.target); got != "peers "+updateNewVersion {
		t.Fatalf("the installed binary reports %q, want %q", got, "peers "+updateNewVersion)
	}

	harness.Eventually(t, updateServiceBound, "the user Broker to report the new version", func() (bool, string) {
		version, err := updateBrokerVersion(t, "peer")
		if err != nil {
			return false, fmt.Sprintf("querying the Broker's version: %v", err)
		}
		return version == updateNewVersion, fmt.Sprintf("the Broker reports version %q, want %q", version, updateNewVersion)
	})
	if state := updateServiceState(t, svc.userEnv); state != "active" {
		t.Fatalf("the user service is %q after the update, want active", state)
	}
}

// TestREQUpdate004_RefusedUpdateChangesNothing checks that declining the update
// leaves the binary and the running service untouched.
func TestREQUpdate004_RefusedUpdateChangesNothing(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}
	updateRequireFeature(t)

	svc := updateSetupUserService(t)
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	env := append(append([]string(nil), svc.userEnv...), "PEERS_TEST_UPDATE_API="+fake.URL())

	beforeHash := updateFileHash(t, svc.target)
	res := updateRunInteractive(t, "peer", env, svc.target, "n\n", "update")
	combined := res.Stdout + res.Stderr
	if res.ExitCode != 0 {
		t.Fatalf("the refused update exited %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{updateOldVersion, "is installed at the user level", "Update canceled; nothing was changed."} {
		if !strings.Contains(combined, want) {
			t.Fatalf("the update output does not contain %q:\n%s", want, combined)
		}
	}

	if after := updateFileHash(t, svc.target); after != beforeHash {
		t.Fatalf("the binary at %s changed after the update was refused", svc.target)
	}
	if pid := userServiceMainPID(t, svc.userEnv); pid != svc.beforePID {
		t.Fatalf("the user service MainPID changed from %d to %d after the refusal", svc.beforePID, pid)
	}
	if state := updateServiceState(t, svc.userEnv); state != "active" {
		t.Fatalf("the user service is %q after the refusal, want active", state)
	}
	if got := updateBinaryVersion(t, svc.target); got != "peers "+updateOldVersion {
		t.Fatalf("the binary reports %q after the refusal, want %q", got, "peers "+updateOldVersion)
	}
}

// TestREQUpdate004_YesSkipsPrompt checks that --yes completes the update
// without asking, with non-terminal standard input.
func TestREQUpdate004_YesSkipsPrompt(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}
	updateRequireFeature(t)

	svc := updateSetupUserService(t)
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	env := append(append([]string(nil), svc.userEnv...), "PEERS_TEST_UPDATE_API="+fake.URL())

	beforeHash := updateFileHash(t, svc.target)
	res := runWithEnv(t, "peer", env, svc.target, "update", "--yes")
	combined := res.Stdout + res.Stderr
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes exited %d with non-terminal input\nstdout:\n%s\nstderr:\n%s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{
		"Installed peers " + updateNewVersion,
		"Restarted the user-level Broker service; it runs peers " + updateNewVersion,
	} {
		if !strings.Contains(combined, want) {
			t.Fatalf("the update output does not contain %q:\n%s", want, combined)
		}
	}
	if after := updateFileHash(t, svc.target); after == beforeHash {
		t.Errorf("the binary at %s was not replaced", svc.target)
	}
	if got := updateBinaryVersion(t, svc.target); got != "peers "+updateNewVersion {
		t.Fatalf("the installed binary reports %q, want %q", got, "peers "+updateNewVersion)
	}
	harness.Eventually(t, updateServiceBound, "the user Broker to report the new version", func() (bool, string) {
		version, err := updateBrokerVersion(t, "peer")
		if err != nil {
			return false, fmt.Sprintf("querying the Broker's version: %v", err)
		}
		return version == updateNewVersion, fmt.Sprintf("the Broker reports version %q, want %q", version, updateNewVersion)
	})
}

// TestREQUpdate005_FailedUpdateKeepsBinaryAndService checks that a checksum
// mismatch, a corrupt package and a lying binary each fail the update leaving
// the binary and service unchanged.
func TestREQUpdate005_FailedUpdateKeepsBinaryAndService(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}
	updateRequireFeature(t)

	svc := updateSetupUserService(t)
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))

	cases := []struct {
		name      string
		archive   string
		checksums string
	}{
		{"checksum mismatch", updateGoodReleaseArtifact, updateMismatchChecksumsFile},
		{"corrupt package", updateCorruptReleaseArtifact, updateCorruptChecksumsFile},
		{"binary reports another version", updateWrongReleaseArtifact, updateWrongChecksumsFile},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake.SetRelease(updateLoadRelease(t, updateNewVersion, tc.archive, tc.checksums))
			env := append(append([]string(nil), svc.userEnv...), "PEERS_TEST_UPDATE_API="+fake.URL())

			beforeHash := updateFileHash(t, svc.target)
			beforePID := userServiceMainPID(t, svc.userEnv)

			res := runWithEnv(t, "peer", env, svc.target, "update", "--yes")
			if res.ExitCode == 0 {
				t.Fatalf("the update succeeded with %s\nstdout:\n%s\nstderr:\n%s", tc.name, res.Stdout, res.Stderr)
			}
			if after := updateFileHash(t, svc.target); after != beforeHash {
				t.Fatalf("the binary at %s changed after %s", svc.target, tc.name)
			}
			if pid := userServiceMainPID(t, svc.userEnv); pid != beforePID {
				t.Fatalf("the user service MainPID changed from %d to %d after %s", beforePID, pid, tc.name)
			}
			if state := updateServiceState(t, svc.userEnv); state != "active" {
				t.Fatalf("the user service is %q after %s, want active", state, tc.name)
			}
			if got := updateBinaryVersion(t, svc.target); got != "peers "+updateOldVersion {
				t.Fatalf("the binary reports %q after %s, want %q", got, tc.name, "peers "+updateOldVersion)
			}
		})
	}
}

// TestREQUpdate043_SuccessfulUpdateRemovesLeftovers checks that a successful
// update removes the rollback link, staged file and write probe an earlier
// killed update left beside the binary and reports the link it removed.
func TestREQUpdate043_SuccessfulUpdateRemovesLeftovers(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}
	updateRequireFeature(t)

	svc := updateSetupUserService(t)
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	env := append(append([]string(nil), svc.userEnv...), "PEERS_TEST_UPDATE_API="+fake.URL())

	paths := updatePlantLeftovers(t, svc.target)
	res := runWithEnv(t, "peer", env, svc.target, "update", "--yes")
	combined := res.Stdout + res.Stderr
	if res.ExitCode != 0 {
		t.Fatalf("the update exited %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, path := range paths {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("the leftover %s was not removed: %v", path, err)
		}
	}
	wantRemoved := fmt.Sprintf("peers update: %s was left from an earlier peers update that did not finish; removed", paths[0])
	if !strings.Contains(combined, wantRemoved) {
		t.Fatalf("the update output does not report the removed link %q:\n%s", wantRemoved, combined)
	}
	if strings.Contains(combined, "it was left in place") {
		t.Errorf("the successful update reports a leftover as left in place:\n%s", combined)
	}
	for _, path := range paths[1:] {
		if strings.Contains(combined, path) {
			t.Fatalf("the update output names the leftover %s, want only the link reported:\n%s", path, combined)
		}
	}
	if got := updateBinaryVersion(t, svc.target); got != "peers "+updateNewVersion {
		t.Fatalf("the installed binary reports %q, want %q", got, "peers "+updateNewVersion)
	}
	harness.Eventually(t, updateServiceBound, "the user Broker to report the new version", func() (bool, string) {
		version, err := updateBrokerVersion(t, "peer")
		if err != nil {
			return false, fmt.Sprintf("querying the Broker's version: %v", err)
		}
		return version == updateNewVersion, fmt.Sprintf("the Broker reports version %q, want %q", version, updateNewVersion)
	})
}

// TestREQUpdate043_FailedUpdateKeepsLeftovers checks that a failed update leaves
// the leftovers in place and reports the rollback link as left in place.
func TestREQUpdate043_FailedUpdateKeepsLeftovers(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}
	updateRequireFeature(t)

	svc := updateSetupUserService(t)
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateMismatchChecksumsFile))
	env := append(append([]string(nil), svc.userEnv...), "PEERS_TEST_UPDATE_API="+fake.URL())

	beforeHash := updateFileHash(t, svc.target)
	paths := updatePlantLeftovers(t, svc.target)
	res := runWithEnv(t, "peer", env, svc.target, "update", "--yes")
	combined := res.Stdout + res.Stderr
	if res.ExitCode == 0 {
		t.Fatalf("the update with a checksum mismatch succeeded\nstdout:\n%s\nstderr:\n%s", res.Stdout, res.Stderr)
	}
	for _, path := range paths {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("the leftover %s is gone after a failed update: %v", path, err)
		}
	}
	wantLeft := fmt.Sprintf("peers update: %s is left from an earlier peers update that did not finish; it was left in place", paths[0])
	if !strings.Contains(combined, wantLeft) {
		t.Fatalf("the update output does not report the link as left in place %q:\n%s", wantLeft, combined)
	}
	if after := updateFileHash(t, svc.target); after != beforeHash {
		t.Fatalf("the binary at %s changed after a failed update", svc.target)
	}
	if got := updateBinaryVersion(t, svc.target); got != "peers "+updateOldVersion {
		t.Fatalf("the binary reports %q after a failed update, want %q", got, "peers "+updateOldVersion)
	}
}

// TestREQUpdate006_UpdateRequiresWritePermission checks that an ordinary account
// updating a binary in a directory the account cannot write fails before
// downloading and names the write permission the update needs.
func TestREQUpdate006_UpdateRequiresWritePermission(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Plain)
		return
	}
	updateRequireFeature(t)

	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))

	// The requirement is about a directory the account cannot write: install
	// the old release in a directory of the account's own and make the
	// directory read-only, so the update must fail on the write permission
	// before it downloads anything.
	dir := t.TempDir()
	target := filepath.Join(dir, "peers")
	syscontainer.CopyReleaseArtifact(t, updateOldArtifact, target, 0o755)
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatalf("chmod %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })

	beforeHash := updateFileHash(t, target)
	beforeVersion := updateBinaryVersion(t, target)
	env := []string{"PEERS_TEST_UPDATE_API=" + fake.URL()}
	res := runWithEnv(t, "peer", env, target, "update", "--yes")
	combined := res.Stdout + res.Stderr
	if res.ExitCode == 0 {
		t.Fatalf("the update as peer of a binary in a read-only directory succeeded\nstdout:\n%s\nstderr:\n%s", res.Stdout, res.Stderr)
	}
	if !strings.Contains(combined, "run peers update as an account that can write it") {
		t.Fatalf("the permission error does not name the write permission the update needs:\n%s", combined)
	}
	if n := fake.Requests(); n != 0 {
		t.Fatalf("the refused update sent %d requests to the API before failing; it must fail before downloading", n)
	}
	if after := updateFileHash(t, target); after != beforeHash {
		t.Fatalf("the binary at %s changed after the refused update", target)
	}
	if got := updateBinaryVersion(t, target); got != beforeVersion {
		t.Fatalf("the binary reports %q after the refused update, want %q", got, beforeVersion)
	}
}

// TestREQUpdate046_OpencodeRegistrationUnchanged checks that an update leaves
// the account's opencode registration byte for byte unchanged at the user and
// the system level.
func TestREQUpdate046_OpencodeRegistrationUnchanged(t *testing.T) {
	if !syscontainer.InContainer() {
		postUpdateStageHostAssets(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}
	updateRequireFeature(t)
	fake := updateTerminalNextRelease(t)
	peerUID := syscontainer.AccountUID(t, "peer")
	_, peerGID := uninstallAccountIDs(t, "peer")

	target, userEnv := selfUpdateSetupUserServiceFrom(t, "peer", postUpdateOldArtifact)
	resetOpencodeUninstallConfig(t)
	content := `{"theme": "dark", "mcp": {"servers": {"peer": {"type": "local", "command": ["` + target + `", "mcp", "--agent-type", "opencode"]}}}}`
	writeOpencodeUninstallConfig(t, uninstallOpencodeConfig, content, 0o640, peerUID, peerGID)

	env := append(append([]string(nil), userEnv...), "PEERS_TEST_UPDATE_API="+fake.URL())
	res := runWithEnv(t, "peer", env, target, "update", "--yes")
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes as peer: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if out := readOpencodeUninstallConfig(t, uninstallOpencodeConfig); out != content {
		t.Errorf("the user update changed the opencode registration:\nbefore:\n%s\nafter:\n%s", content, out)
	}

	selfUpdateInstallSystemServiceFrom(t, fake, postUpdateOldArtifact, postUpdateOldVersion)
	resetOpencodeUninstallConfig(t)
	content = `{"theme": "dark", "mcp": {"servers": {"peer": {"type": "local", "command": ["` + selfUpdateBinary + `", "mcp", "--agent-type", "opencode"]}}}}`
	writeOpencodeUninstallConfig(t, uninstallOpencodeConfig, content, 0o640, peerUID, peerGID)

	res = syscontainer.RunAs(t, "root", selfUpdateAPIEnv(fake), "update", "--yes")
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes as root: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if out := readOpencodeUninstallConfig(t, uninstallOpencodeConfig); out != content {
		t.Errorf("the system update changed the opencode registration:\nbefore:\n%s\nafter:\n%s", content, out)
	}
}
