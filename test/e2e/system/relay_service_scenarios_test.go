//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/procsig"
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

const (
	// relayUsageSender, relayUsageTarget and relayUsageIdle are the relay users
	// the usage scenarios issue keys to: the dialing Broker's, the registered
	// target Broker's and one with no traffic.
	relayUsageSender = "sender"
	relayUsageTarget = "target"
	relayUsageIdle   = "idle"

	// relayUsagePayloadSize is the payload of one message in bytes; the relay
	// formats a byte count in IEC units with one decimal, so a power of two
	// keeps the asserted figure exact.
	relayUsagePayloadSize = 4096

	// relayUsageQuietWindow is the traffic-free window REQ-relay-098 asks for
	// before the SIGKILL; the relay saves its counters every minute, so two
	// minutes guarantee a save of the bytes sent before it.
	relayUsageQuietWindow = 2 * time.Minute
)

// relayUsageFixture is a user-level relay service as peer with two Brokers
// paired through it: peer's user Broker registered at the relay under the
// target user, and the system Broker dialing under the sender user.
type relayUsageFixture struct {
	account    string
	env        []string
	version    string
	sender     *syscontainer.Session
	target     *syscontainer.Session
	targetSelf string
	usagePath  string
}

// startRelayUsagePair installs and starts the relay service as peer, issues the
// three relay keys, runs the two Brokers on their entries, pairs them through
// the relay and returns the fixture.
func startRelayUsagePair(t *testing.T) *relayUsageFixture {
	t.Helper()

	const account = "peer"
	env := relayInstallStartUserManager(t, account)
	version := relayInstallVersion(t, account, env)
	configureRelayV2(t, account, relayInstallDefaultAddress)
	installed := runWithEnv(t, account, env, syscontainer.PeersBinary(), "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay as %s: exit %d\nstdout: %s\nstderr: %s",
			account, installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, account, version)
	targetKey := issueRelayKey(t, account, relayUsageTarget)
	senderKey := issueRelayKey(t, account, relayUsageSender)
	issueRelayKey(t, account, relayUsageIdle)

	setConfigValues(t, "peer", brokerConfigFile(t, "peer"), map[string]any{
		"broker.listen":                 "",
		"update.check":                  false,
		"relays.peer.address":           relayInstallDefaultAddress,
		"relays.peer.api_key":           targetKey,
		"relays.peer.trust_self_signed": true,
		"relays.peer.register":          true,
	})
	// The dialing side is the system Broker: run as root, which
	// REQ-broker-config-118 says makes it the system Broker, with the sender's
	// entry in the system configuration. Other's session reaches it because it
	// runs no user Broker of its own.
	systemConfig := fmt.Sprintf(`broker:
  listen: ""
relays:
  sender:
    address: %q
    api_key: %q
    trust_self_signed: true
    register: false
update:
  check: false
`, relayInstallDefaultAddress, senderKey)
	syscontainer.StartSystemBroker(t, systemConfig)
	// connect_broker persists the pair into the system Broker's configuration,
	// so hand that root-owned file to the dialing account's group, writable.
	relayUsageMakeConfigWritable(t, "other")
	syscontainer.StartUserBroker(t, "peer")

	waitRelayState(t, "peer", "peer", "registered", "")

	target := syscontainer.NewSession(t, "peer", "relay-usage-target")
	sender := syscontainer.NewSession(t, "other", "relay-usage-sender")
	e2eSysWaitRegistered(t, target)
	e2eSysWaitRegistered(t, sender)

	pairing, isError := target.Call(t, "create_pairing_key", map[string]any{})
	if isError {
		t.Fatalf("create_pairing_key as %s: %s", target.Account, pairing)
	}
	var pair mcpserver.CreatePairingKeyOut
	if err := json.Unmarshal([]byte(pairing), &pair); err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	address := relayStatusAddressIn(t, pair.Addresses, relayInstallDefaultAddress)
	connectBroker(t, sender, address, pair.Key)
	relayStatusWaitPeer(t, sender)

	// The two agents must share a topic to see each other, so the dialer can
	// address the target.
	const topic = "e2e/relay-usage"
	e2eSysJoinTopic(t, target, topic)
	e2eSysJoinTopic(t, sender, topic)
	targetSelf := e2eSysSelfAddress(t, target)
	senderSelf := e2eSysSelfAddress(t, sender)
	e2eSysWaitVisible(t, target, topic, senderSelf)
	e2eSysWaitVisible(t, sender, topic, targetSelf)

	return &relayUsageFixture{
		account:    account,
		env:        env,
		version:    version,
		sender:     sender,
		target:     target,
		targetSelf: targetSelf,
		usagePath:  filepath.Join(relayFilesFor(t, account).DataDir, "usage.json"),
	}
}

// relayUsageMakeConfigWritable gives account's group write permission on the
// root-owned system Broker configuration file, which the Broker keeps across
// the pairing it persists there.
func relayUsageMakeConfigWritable(t *testing.T, account string) {
	t.Helper()

	out, err := syscontainer.Command("root", nil, "id", "-g", account).Output()
	if err != nil {
		t.Fatalf("reading the group of %s: %v", account, err)
	}
	gid, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		t.Fatalf("parsing the group id %q: %v", strings.TrimSpace(string(out)), err)
	}
	path := brokerConfigFile(t, "root")
	if err := os.Chown(path, 0, gid); err != nil {
		t.Fatalf("chown %s: %v", path, err)
	}
	if err := os.Chmod(path, 0o660); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

// sendPayload sends one message of relayUsagePayloadSize bytes carrying marker
// to the target agent and waits for its delivery, so the relay has forwarded
// every byte the usage counts.
func (f *relayUsageFixture) sendPayload(t *testing.T, marker string) int64 {
	t.Helper()

	payload := marker + strings.Repeat("x", relayUsagePayloadSize-len(marker))
	if text, isError := f.sender.Call(t, "send_message", map[string]any{"to": f.targetSelf, "message": payload}); isError {
		t.Fatalf("send_message over the relay as %s: %s", f.sender.Account, text)
	}
	frame, ok := f.target.Fake.WaitFrame(harness.EventTimeout)
	if !ok {
		t.Fatalf("the target agent received nothing within %s", harness.EventTimeout)
	}
	if !strings.Contains(frame.Content, marker) {
		t.Fatalf("the target agent received %q, want a message carrying %q", frame.Content, marker)
	}
	return int64(len(payload))
}

// waitSenderUsage waits until the relay's status record gives the sender at
// least sent bytes over at least connections relayed connections.
func (f *relayUsageFixture) waitSenderUsage(t *testing.T, sent int64, connections int) {
	t.Helper()

	harness.Eventually(t, relayStateBound, "the relay status record to show the sender's usage", func() (bool, string) {
		status, err := relayStatusRead(t, relayFilesFor(t, f.account).Status)
		if err != nil {
			return false, err.Error()
		}
		for _, user := range status.Usage {
			if user.User == relayUsageSender {
				return user.BytesSent >= sent && user.RelayedConnections >= connections,
					fmt.Sprintf("the sender sent %d bytes over %d relayed connections", user.BytesSent, user.RelayedConnections)
			}
		}
		return false, "the record has no usage for the sender"
	})
}

// waitRelayedConnection waits until the relay counts a live relayed connection,
// which proves the pair's link re-established after a relay restart.
func (f *relayUsageFixture) waitRelayedConnection(t *testing.T) {
	t.Helper()

	harness.Eventually(t, relayReadyBound, "the pair's link through the relay to reconnect", func() (bool, string) {
		status, err := relayStatusRead(t, relayFilesFor(t, f.account).Status)
		if err != nil {
			return false, err.Error()
		}
		return status.RelayedConnections >= 1, fmt.Sprintf("relayed connections = %d", status.RelayedConnections)
	})
}

// stopRelay stops the relay service and waits for the service manager to
// report it stopped.
func (f *relayUsageFixture) stopRelay(t *testing.T) {
	t.Helper()

	mustRun(t, f.account, f.env, syscontainer.PeersBinary(), "service", "stop", "--relay")
	harness.Eventually(t, relayReadyBound, "the relay service to stop", func() (bool, string) {
		if _, running := relayMainPID(t, f.account); running {
			return false, "the service manager still reports a running relay"
		}
		return true, ""
	})
}

// startRelay starts the relay service and waits for it to run with its status
// record naming the new process.
func (f *relayUsageFixture) startRelay(t *testing.T) {
	t.Helper()

	mustRun(t, f.account, f.env, syscontainer.PeersBinary(), "service", "start", "--relay")
	waitRelayRunning(t, f.account, f.version)
}

// serviceStatus runs peers service status --relay for the relay's account.
func (f *relayUsageFixture) serviceStatus(t *testing.T) string {
	t.Helper()

	res := relayScenarioStatus(t, f.account, f.env)
	if res.ExitCode != 0 {
		t.Fatalf("peers service status --relay: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	return res.Stdout
}

// userList runs peers relay user list for the relay's account.
func (f *relayUsageFixture) userList(t *testing.T) string {
	t.Helper()

	res := runWithEnv(t, f.account, f.env, syscontainer.PeersBinary(), "relay", "user", "list")
	if res.ExitCode != 0 {
		t.Fatalf("peers relay user list: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	return res.Stdout
}

// relayUsageRow returns the fields of the table line whose first field is user,
// or fails when the output has no such line.
func relayUsageRow(t *testing.T, output, user string) []string {
	t.Helper()

	for _, line := range strings.Split(output, "\n") {
		fields := strings.Fields(line)
		if len(fields) > 0 && fields[0] == user {
			return fields
		}
	}
	t.Fatalf("the output has no row for %s:\n%s", user, output)
	return nil
}

// relayRowInt reads the integer cell at index at.
func relayRowInt(t *testing.T, fields []string, at int, what string) int {
	t.Helper()

	if at >= len(fields) {
		t.Fatalf("%s: the row has no cell %d: %v", what, at, fields)
	}
	value, err := strconv.Atoi(fields[at])
	if err != nil {
		t.Fatalf("%s: %q is not a number: %v", what, fields[at], err)
	}
	return value
}

// relayRowBytes reads the byte count whose number starts at index at, with the
// IEC unit in the next field, as the relay's tables format it.
func relayRowBytes(t *testing.T, fields []string, at int, what string) int64 {
	t.Helper()

	if at+1 >= len(fields) {
		t.Fatalf("%s: the row has no byte cell at %d: %v", what, at, fields)
	}
	value, err := strconv.ParseFloat(fields[at], 64)
	if err != nil {
		t.Fatalf("%s: %q is not a number: %v", what, fields[at], err)
	}
	units := map[string]float64{
		"B": 1, "KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30,
		"TiB": 1 << 40, "PiB": 1 << 50, "EiB": 1 << 60,
	}
	factor, ok := units[fields[at+1]]
	if !ok {
		t.Fatalf("%s: %q is not an IEC unit: %v", what, fields[at+1], fields)
	}
	return int64(value * factor)
}

// relaySavedUsage is the part of usage.json the restore test reads.
type relaySavedUsage struct {
	Users map[string]relaySavedUser `json:"users"`
}

// relaySavedUser is one relay user's persisted counters.
type relaySavedUser struct {
	BytesSent int64 `json:"bytes_sent"`
}

// readRelaySavedUsage reads the usage file at path; it reports the failure
// instead of failing so a wait can retry.
func readRelaySavedUsage(path string) (relaySavedUsage, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return relaySavedUsage{}, err
	}
	var saved relaySavedUsage
	if err := json.Unmarshal(data, &saved); err != nil {
		return relaySavedUsage{}, err
	}
	return saved, nil
}

// TestREQRelay097_UsageInServiceStatus checks that peers service status --relay
// and peers relay user list show the bytes the sender's Broker sent through the
// relay and its current relayed connection, and zeros for a relay user without
// traffic. Each table's columns differ, so the cells are read by position: the
// status Usage table is USER, REGISTRATIONS, CONNECTIONS, SENT, QUOTA, and the
// user list adds STATE and KEYS before them.
func TestREQRelay097_UsageInServiceStatus(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	f := startRelayUsagePair(t)
	sent := f.sendPayload(t, "relay-097-")
	f.waitSenderUsage(t, sent, 1)

	status := f.serviceStatus(t)
	senderRow := relayUsageRow(t, status, relayUsageSender)
	if got := relayRowInt(t, senderRow, 2, "sender CONNECTIONS in the status"); got < 1 {
		t.Errorf("the status shows %d relayed connections for the sender, want at least 1", got)
	}
	if got := relayRowBytes(t, senderRow, 3, "sender SENT in the status"); got < sent {
		t.Errorf("the status shows %s sent for the sender, want at least %d bytes", strings.Join(senderRow[3:5], " "), sent)
	}
	idleRow := relayUsageRow(t, status, relayUsageIdle)
	if got := relayRowInt(t, idleRow, 2, "idle CONNECTIONS in the status"); got != 0 {
		t.Errorf("the status shows %d relayed connections for the idle user, want 0", got)
	}
	if got := relayRowBytes(t, idleRow, 3, "idle SENT in the status"); got != 0 {
		t.Errorf("the status shows %s sent for the idle user, want 0 B", strings.Join(idleRow[3:5], " "))
	}

	listing := f.userList(t)
	senderRow = relayUsageRow(t, listing, relayUsageSender)
	if got := relayRowInt(t, senderRow, 4, "sender CONNECTIONS in the user list"); got < 1 {
		t.Errorf("the user list shows %d relayed connections for the sender, want at least 1", got)
	}
	if got := relayRowBytes(t, senderRow, 5, "sender SENT in the user list"); got < sent {
		t.Errorf("the user list shows %s sent for the sender, want at least %d bytes", strings.Join(senderRow[5:7], " "), sent)
	}
	idleRow = relayUsageRow(t, listing, relayUsageIdle)
	if got := relayRowInt(t, idleRow, 4, "idle CONNECTIONS in the user list"); got != 0 {
		t.Errorf("the user list shows %d relayed connections for the idle user, want 0", got)
	}
	if got := relayRowBytes(t, idleRow, 5, "idle SENT in the user list"); got != 0 {
		t.Errorf("the user list shows %s sent for the idle user, want 0 B", strings.Join(idleRow[5:7], " "))
	}
}

// TestREQRelay098_UsageSurvivesRestart checks that the sender's cumulative
// bytes survive an orderly stop and start, then a SIGKILL after two
// traffic-free minutes, and finally continue from usage.json's backup with the
// usage_restored warning when usage.json itself cannot be read.
func TestREQRelay098_UsageSurvivesRestart(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	f := startRelayUsagePair(t)
	sent := f.sendPayload(t, "relay-098-first-")
	f.waitSenderUsage(t, sent, 1)

	// An orderly stop saves the counters and the start loads them again.
	f.stopRelay(t)
	f.startRelay(t)
	row := relayUsageRow(t, f.userList(t), relayUsageSender)
	if got := relayRowBytes(t, row, 5, "sender SENT after an orderly restart"); got < sent {
		t.Errorf("the user list after an orderly restart shows %s sent, want at least %d bytes",
			strings.Join(row[5:7], " "), sent)
	}

	f.waitRelayedConnection(t)
	first := sent
	more := f.sendPayload(t, "relay-098-second-")
	total := first + more
	f.waitSenderUsage(t, total, 1)

	// The quiet window spans a minute save, so the total is on disk before the
	// SIGKILL and the kill can lose only a change made in the last minute.
	time.Sleep(relayUsageQuietWindow)
	harness.Eventually(t, time.Minute, "the usage file to hold the bytes sent before the quiet window", func() (bool, string) {
		saved, err := readRelaySavedUsage(f.usagePath)
		if err != nil {
			return false, err.Error()
		}
		user, ok := saved.Users[relayUsageSender]
		if !ok {
			return false, "the usage file has no sender"
		}
		return user.BytesSent >= total, fmt.Sprintf("the usage file holds %d bytes sent", user.BytesSent)
	})

	killed, running := relayMainPID(t, f.account)
	if !running {
		t.Fatalf("the relay service reports no running process before the SIGKILL")
	}
	if err := procsig.SendSignal(killed, syscall.SIGKILL); err != nil {
		t.Fatalf("killing relay process %d: %v", killed, err)
	}
	// The unit restarts after the SIGKILL; start it explicitly as the
	// requirement states, then wait for the new process.
	if res := runWithEnv(t, f.account, f.env, syscontainer.PeersBinary(), "service", "start", "--relay"); res.ExitCode != 0 {
		t.Logf("service start --relay after the SIGKILL exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	waitRelayRunning(t, f.account, f.version)
	f.waitSenderUsage(t, total, 0)
	row = relayUsageRow(t, f.userList(t), relayUsageSender)
	if got := relayRowBytes(t, row, 5, "sender SENT after the SIGKILL restart"); got < total {
		t.Errorf("the user list after the SIGKILL restart shows %s sent, want at least %d bytes",
			strings.Join(row[5:7], " "), total)
	}

	// A damaged usage.json must continue from the backup and say so. The
	// backup holds the save before the last one, which holds the first send's
	// bytes.
	f.stopRelay(t)
	relayStatusWrite(t, f.account, f.usagePath, []byte("not JSON\n"), 0o600)
	f.startRelay(t)
	harness.Eventually(t, relayReadyBound, "the usage_restored warning", func() (bool, string) {
		status, err := relayStatusRead(t, relayFilesFor(t, f.account).Status)
		if err != nil {
			return false, err.Error()
		}
		for _, warning := range status.Warnings {
			if warning.Code == "usage_restored" {
				return true, ""
			}
		}
		return false, fmt.Sprintf("the status record's warnings are %v", status.Warnings)
	})
	row = relayUsageRow(t, f.userList(t), relayUsageSender)
	if got := relayRowBytes(t, row, 5, "sender SENT restored from the backup"); got < sent {
		t.Errorf("the user list restored from the backup shows %s sent, want at least %d bytes",
			strings.Join(row[5:7], " "), sent)
	}
	if status := f.serviceStatus(t); !strings.Contains(status, "usage counters continued from the backup") {
		t.Errorf("the status does not state that the usage came from the backup:\n%s", status)
	}
}
