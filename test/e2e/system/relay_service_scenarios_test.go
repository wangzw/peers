//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// relayScenarioStatus runs peers service status --relay as account.
func relayScenarioStatus(t *testing.T, account string, env []string) syscontainer.Result {
	t.Helper()
	return runWithEnv(t, account, env, syscontainer.PeersBinary(), "service", "status", "--relay")
}

// waitRelayWarnings waits until the relay's status record holds every marker.
func waitRelayWarnings(t *testing.T, account string, markers ...string) {
	t.Helper()
	path := relayFilesFor(t, account).Status
	harness.Eventually(t, relayReadyBound, "the relay status record to carry "+strings.Join(markers, ", "), func() (bool, string) {
		data, err := os.ReadFile(path)
		if err != nil {
			return false, err.Error()
		}
		for _, marker := range markers {
			if !bytes.Contains(data, []byte(marker)) {
				return false, string(data)
			}
		}
		return true, ""
	})
}

// TestREQRelay060_HoldingInServiceStatus checks that a user-level relay service
// whose configuration does not set relay.address holds: peers service status
// --relay exits 1 and the warning names relay.address, the key a version 2 rule
// refuses beside it, and the install command. The other clauses of REQ-relay-060
// run in relayreg (TestREQRelay060_StartFailures).
func TestREQRelay060_HoldingInServiceStatus(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("peer"))
		return
	}

	const account = "peer"
	env := relayInstallStartUserManager(t, account)
	version := relayInstallVersion(t, account, env)

	// No relay.address is set, so the relay holds at install.
	installed := runWithEnv(t, account, env, syscontainer.PeersBinary(), "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay as %s: exit %d\nstdout: %s\nstderr: %s",
			account, installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, account, version)

	// A key a version 2 rule refuses, set beside the unset address, must not
	// stop the holding relay and must be named in the warning.
	setRelayConfig(t, account, map[string]string{"relay.max_connections": "100"})
	waitRelayWarnings(t, account, "relay.address", "relay.max_connections", "peers service install --relay")

	status := relayScenarioStatus(t, account, env)
	if status.ExitCode != 1 {
		t.Fatalf("peers service status --relay while holding: exit %d, want 1\nstdout: %s\nstderr: %s",
			status.ExitCode, strings.TrimSpace(status.Stdout), strings.TrimSpace(status.Stderr))
	}
	for _, want := range []string{"relay.address", "relay.max_connections", "peers service install --relay"} {
		if !strings.Contains(status.Stdout, want) {
			t.Errorf("holding status does not name %q:\n%s", want, status.Stdout)
		}
	}
}

// TestREQRelay079_WarningInServiceStatus checks that peers service status
// --relay shows the relay.listen warning raised when relay.tls is off and the
// relay listens on a non-loopback address. The relay-level part of
// REQ-relay-079 runs in relayreg.
func TestREQRelay079_WarningInServiceStatus(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("peer"))
		return
	}

	const account = "peer"
	env := relayInstallStartUserManager(t, account)
	version := relayInstallVersion(t, account, env)

	setRelayConfig(t, account, map[string]string{
		"relay.address": "127.0.0.1:17444",
		"relay.tls":     "off",
		"relay.listen":  "0.0.0.0:17444",
	})
	installed := runWithEnv(t, account, env, syscontainer.PeersBinary(), "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay as %s: exit %d\nstdout: %s\nstderr: %s",
			account, installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, account, version)
	waitRelayWarnings(t, account, "relay.tls is off and relay.listen 0.0.0.0:17444 is not a loopback address")

	status := relayScenarioStatus(t, account, env)
	if status.ExitCode != 0 {
		t.Fatalf("peers service status --relay: exit %d\nstdout: %s\nstderr: %s",
			status.ExitCode, strings.TrimSpace(status.Stdout), strings.TrimSpace(status.Stderr))
	}
	if !strings.Contains(status.Stdout, "relay.tls is off and relay.listen 0.0.0.0:17444 is not a loopback address") {
		t.Errorf("status does not show the relay.listen warning:\n%s", status.Stdout)
	}
}

// TestREQRelay104_RemovedKeysInServiceStatus checks that a relay serving with
// the two removed certificate keys in its configuration warns about each, and
// that peers service status --relay shows it. The relay-level start refusal of
// REQ-relay-104 runs in relayreg.
func TestREQRelay104_RemovedKeysInServiceStatus(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("peer"))
		return
	}

	const account = "peer"
	env := relayInstallStartUserManager(t, account)
	version := relayInstallVersion(t, account, env)

	configureRelayV2(t, account, "127.0.0.1:17444")
	setRelayConfig(t, account, map[string]string{
		"relay.tls_cert_file": "/nonexistent/relay.crt",
		"relay.tls_key_file":  "/nonexistent/relay.key",
	})
	installed := runWithEnv(t, account, env, syscontainer.PeersBinary(), "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay as %s: exit %d\nstdout: %s\nstderr: %s",
			account, installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, account, version)
	waitRelayWarnings(t, account, "relay.tls_cert_file", "relay.tls_key_file")

	status := relayScenarioStatus(t, account, env)
	if status.ExitCode != 0 {
		t.Fatalf("peers service status --relay: exit %d\nstdout: %s\nstderr: %s",
			status.ExitCode, strings.TrimSpace(status.Stdout), strings.TrimSpace(status.Stderr))
	}
	for _, key := range []string{"relay.tls_cert_file", "relay.tls_key_file"} {
		if !strings.Contains(status.Stdout, key) {
			t.Errorf("status does not warn about the removed key %q:\n%s", key, status.Stdout)
		}
	}
}

// relayScenarioMemory returns the status record's memory per relayed connection.
func relayScenarioMemory(t *testing.T, account string) int64 {
	t.Helper()
	data, err := os.ReadFile(relayFilesFor(t, account).Status)
	if err != nil {
		t.Fatalf("reading the relay status record: %v", err)
	}
	var rec struct {
		Memory struct {
			PerRelayedConnection int64 `json:"per_relayed_connection"`
		} `json:"memory"`
	}
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Fatalf("decoding the relay status record: %v", err)
	}
	return rec.Memory.PerRelayedConnection
}

// TestREQRelay095_MemoryInServiceStatus checks that peers service status --relay
// shows the status record's memory per relayed connection for the mode. The
// transfer through one relayed connection and the Run a relay pages run in
// relayreg.
func TestREQRelay095_MemoryInServiceStatus(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("peer"))
		return
	}

	const account = "peer"
	env := relayInstallStartUserManager(t, account)
	version := relayInstallVersion(t, account, env)

	configureRelayV2(t, account, "127.0.0.1:17444")
	installed := runWithEnv(t, account, env, syscontainer.PeersBinary(), "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay as %s: exit %d\nstdout: %s\nstderr: %s",
			account, installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, account, version)

	perConn := relayScenarioMemory(t, account)
	if perConn <= 0 {
		t.Fatalf("the status record's memory per relayed connection = %d, want a positive figure", perConn)
	}
	status := relayScenarioStatus(t, account, env)
	if status.ExitCode != 0 {
		t.Fatalf("peers service status --relay: exit %d\nstdout: %s\nstderr: %s",
			status.ExitCode, strings.TrimSpace(status.Stdout), strings.TrimSpace(status.Stderr))
	}
	if !strings.Contains(status.Stdout, "per relayed connection") {
		t.Errorf("status does not show the memory per relayed connection:\n%s", status.Stdout)
	}
	if strings.Contains(status.Stdout, "0 B per relayed connection") {
		t.Errorf("status shows zero memory per relayed connection:\n%s", status.Stdout)
	}
}

// TestREQRelay089_UntrustedForwardingInServiceStatus checks that a forwarding
// header from a peer outside relay.trusted_gateways makes peers service status
// --relay state that the header was not trusted. The per-source counting runs
// in relayreg (TestREQRelay089_TrustedGatewaySource).
func TestREQRelay089_UntrustedForwardingInServiceStatus(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("peer"))
		return
	}

	const account = "peer"
	env := relayInstallStartUserManager(t, account)
	version := relayInstallVersion(t, account, env)

	setRelayConfig(t, account, map[string]string{
		"relay.address": "127.0.0.1:17444",
		"relay.tls":     "off",
		"relay.listen":  "127.0.0.1:17444",
	})
	installed := runWithEnv(t, account, env, syscontainer.PeersBinary(), "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay as %s: exit %d\nstdout: %s\nstderr: %s",
			account, installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, account, version)

	// A control-plane request carrying a forwarding header from a peer that is
	// not a trusted gateway must be counted as untrusted.
	req, err := http.NewRequest(http.MethodGet, "http://127.0.0.1:17444/v2/info", nil)
	if err != nil {
		t.Fatalf("building the forwarded request: %v", err)
	}
	req.Header.Set("X-Forwarded-For", "198.51.100.7")
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("sending a forwarded request to the relay: %v", err)
	}
	_ = resp.Body.Close()

	waitRelayWarnings(t, account, "outside relay.trusted_gateways")
	status := relayScenarioStatus(t, account, env)
	if status.ExitCode != 0 {
		t.Fatalf("peers service status --relay: exit %d\nstdout: %s\nstderr: %s",
			status.ExitCode, strings.TrimSpace(status.Stdout), strings.TrimSpace(status.Stderr))
	}
	if !strings.Contains(status.Stdout, "outside relay.trusted_gateways") {
		t.Errorf("status does not warn about the untrusted forwarding header:\n%s", status.Stdout)
	}
}
