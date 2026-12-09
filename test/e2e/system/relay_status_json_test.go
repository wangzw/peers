//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// TestREQBrokerConfig144_UserLevelSystemRelayJSON checks that a user-level
// peers service status --relay --json whose level has no relay but whose host
// has a system-level one writes nothing to standard output and fails on
// standard error as the text does.
func TestREQBrokerConfig144_UserLevelSystemRelayJSON(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-088"))
		return
	}

	const account = "peer"
	configureRelayV2(t, "root", relayInstallDefaultAddress)
	mustRun(t, "root", nil, syscontainer.PeersBinary(), "service", "install", "--relay")

	text := runWithEnv(t, account, nil, syscontainer.PeersBinary(), "service", "status", "--relay")
	asJSON := runWithEnv(t, account, nil, syscontainer.PeersBinary(), "service", "status", "--relay", "--json")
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
	for _, want := range []string{"installed at the system level", "sudo: sudo peers service status --relay"} {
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
	mustRun(t, account, env, updateStagedOldBinary(), "service", "install", "--relay")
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
