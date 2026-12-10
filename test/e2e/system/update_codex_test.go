//go:build e2e

package e2e

import (
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// TestREQUpdate045_UserLevelLeavesCodexRegistration checks that an update of a
// user installation leaves the account's Codex CLI registration of peers byte
// for byte the same.
func TestREQUpdate045_UserLevelLeavesCodexRegistration(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}
	updateRequireFeature(t)

	svc := updateSetupUserService(t)
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	env := append(append([]string(nil), svc.userEnv...), "PEERS_TEST_UPDATE_API="+fake.URL())

	resetImageCodexState(t)
	writeImageCodexRegistration(t, svc.target, "mcp", "--agent-type", "codex")
	before := runWithEnv(t, "peer", env, imageCodexBinary, "mcp", "get", "peer", "--json")
	if before.ExitCode != 0 {
		t.Fatalf("codex mcp get peer --json before the update: exit %d\nstdout: %s\nstderr: %s",
			before.ExitCode, before.Stdout, before.Stderr)
	}

	res := runWithEnv(t, "peer", env, svc.target, "update", "--yes")
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes as peer exited %d\nstdout:\n%s\nstderr:\n%s",
			res.ExitCode, res.Stdout, res.Stderr)
	}

	after := runWithEnv(t, "peer", env, imageCodexBinary, "mcp", "get", "peer", "--json")
	if after.ExitCode != 0 {
		t.Fatalf("codex mcp get peer --json after the update: exit %d\nstdout: %s\nstderr: %s",
			after.ExitCode, after.Stdout, after.Stderr)
	}
	if after.Stdout != before.Stdout {
		t.Errorf("peers update changed the Codex registration:\nbefore:\n%s\nafter:\n%s", before.Stdout, after.Stdout)
	}
}

// TestREQUpdate045_SystemLevelLeavesCodexRegistration checks the same for a
// system installation updated as root.
func TestREQUpdate045_SystemLevelLeavesCodexRegistration(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		// The old release is installed with the install script the system update
		// test stages, as the other system updates do.
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}
	updateRequireFeature(t)

	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	selfUpdateInstallSystemServiceFrom(t, fake, updateOldArtifact, updateOldVersion)

	resetImageCodexState(t)
	writeImageCodexRegistration(t, selfUpdateBinary, "mcp", "--agent-type", "codex")
	before := runWithEnv(t, "root", nil, imageCodexBinary, "mcp", "get", "peer", "--json")
	if before.ExitCode != 0 {
		t.Fatalf("codex mcp get peer --json before the update: exit %d\nstdout: %s\nstderr: %s",
			before.ExitCode, before.Stdout, before.Stderr)
	}

	res := syscontainer.RunAs(t, "root", selfUpdateAPIEnv(fake), "update", "--yes")
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes as root exited %d\nstdout:\n%s\nstderr:\n%s",
			res.ExitCode, res.Stdout, res.Stderr)
	}

	after := runWithEnv(t, "root", nil, imageCodexBinary, "mcp", "get", "peer", "--json")
	if after.ExitCode != 0 {
		t.Fatalf("codex mcp get peer --json after the update: exit %d\nstdout: %s\nstderr: %s",
			after.ExitCode, after.Stdout, after.Stderr)
	}
	if after.Stdout != before.Stdout {
		t.Errorf("peers update changed the Codex registration:\nbefore:\n%s\nafter:\n%s", before.Stdout, after.Stdout)
	}
}
