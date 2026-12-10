//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// TestREQBrokerConfig144_UserLevelSystemRelayJSON checks that a user-level
// peers-relay status --json whose level has no relay but whose host
// has a system-level one writes nothing to standard output and fails on
// standard error as the text does.
func TestREQBrokerConfig144_UserLevelSystemRelayJSON(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-088"))
		return
	}

	const account = "peer"
	configureRelayV2(t, "root", relayInstallDefaultAddress)
	mustRunProgram(t, "root", nil, syscontainer.PeersBinary(), relayProgram, "install")

	text := runProgramAs(t, account, nil, syscontainer.PeersBinary(), relayProgram, "status")
	asJSON := runProgramAs(t, account, nil, syscontainer.PeersBinary(), relayProgram, "status", "--json")
	if text.ExitCode != 1 || asJSON.ExitCode != 1 {
		t.Fatalf("status --relay exits %d (%d with --json), want 1\nstdout: %s\nstderr: %s",
			text.ExitCode, asJSON.ExitCode, strings.TrimSpace(asJSON.Stdout), strings.TrimSpace(asJSON.Stderr))
	}
	if asJSON.Stdout != "" {
		t.Errorf("status --relay --json wrote %q, want nothing", asJSON.Stdout)
	}
	if asJSON.Stderr == "" || asJSON.Stderr != text.Stderr {
		t.Errorf("standard error with --json = %q, want the text's %q", asJSON.Stderr, text.Stderr)
	}
	for _, want := range []string{"installed at the system level", "sudo: sudo peers-relay status"} {
		if !strings.Contains(asJSON.Stderr, want) {
			t.Errorf("standard error with --json does not contain %q: %q", want, asJSON.Stderr)
		}
	}
}

// TestREQBrokerConfig144_AvailableVersionJSON checks that the relay status
// document's record carries available_version when the relay has learned of a
// newer release. The relay service runs the staged release of an earlier
// version against the fake release server, so the check finds a newer one.
func TestREQBrokerConfig144_AvailableVersionJSON(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("peer"))
		return
	}

	account := "peer"
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	env := relayInstallStartUserManager(t, account)

	setRelayConfig(t, account, map[string]string{
		"relay.address": relayInstallDefaultAddress,
		"relay.tls":     "off",
	})
	// The service install writes the program-name links beside the binary, so
	// the staged release is copied to the account's writable directory; the
	// artifact directory is mounted read-only.
	old := filepath.Join(accountHome(t, account), "bin", "peers")
	if err := os.MkdirAll(filepath.Dir(old), 0o755); err != nil {
		t.Fatalf("creating %s: %v", filepath.Dir(old), err)
	}
	uid, gid := accountIDs(t, account)
	if err := os.Chown(filepath.Dir(old), uid, gid); err != nil {
		t.Fatalf("chown %s: %v", filepath.Dir(old), err)
	}
	syscontainer.CopyReleaseArtifact(t, updateOldArtifact, old, 0o755)
	if err := os.Chown(old, uid, gid); err != nil {
		t.Fatalf("chown %s: %v", old, err)
	}
	mustRunProgram(t, account, env, old, relayProgram, "install")
	waitRelayRunning(t, account, updateOldVersion)
	setRelayUnitEnv(t, account, relayUpdateEnv(fake, "3600")...)
	mustRun(t, account, env, "systemctl", "--user", "restart", relayUnitName)
	waitRelayRunning(t, account, updateOldVersion)

	harness.Eventually(t, relayReadyBound, "the relay status document's record to carry the available version", func() (bool, string) {
		res := relayScenarioStatusJSON(t, account, env)
		if res.ExitCode != 0 {
			return false, fmt.Sprintf("status --relay --json exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		var doc struct {
			Record struct {
				AvailableVersion string `json:"available_version"`
				Version          string `json:"version"`
			} `json:"record"`
		}
		if err := json.Unmarshal([]byte(res.Stdout), &doc); err != nil {
			return false, err.Error()
		}
		return doc.Record.AvailableVersion == updateNewVersion,
			fmt.Sprintf("available_version is %q, version %q", doc.Record.AvailableVersion, doc.Record.Version)
	})
}
