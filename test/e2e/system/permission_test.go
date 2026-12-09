//go:build e2e

package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	permConfigPath = "/etc/peers/config.yaml"
	permSocketPath = "/run/peers/broker.sock"
	permPeerListen = "127.0.0.1:17444"
)

// TestREQBrokerConfig023_NoPermissionStillWorksOnSystemBroker checks that an
// account with no permission on the configuration file can still register,
// join and leave topics, list what it may see, and exchange messages on the
// system Broker.
func TestREQBrokerConfig023_NoPermissionStillWorksOnSystemBroker(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")

	peer := syscontainer.NewSession(t, "peer", "peeragent")
	permWaitRegistered(t, peer)
	other := syscontainer.NewSession(t, "other", "otheragent", syscontainer.WithoutConfigDir())
	permWaitRegistered(t, other)

	for _, call := range []struct {
		session *syscontainer.Session
		tool    string
		args    map[string]any
	}{
		{other, "list_agents", map[string]any{}},
		{other, "list_topics", map[string]any{}},
		{other, "list_brokers", map[string]any{}},
		{peer, "join_topic", map[string]any{"name": "e2e/p"}},
		{other, "join_topic", map[string]any{"name": "e2e/p"}},
		{other, "leave_topic", map[string]any{"name": "e2e/p"}},
		{other, "join_topic", map[string]any{"name": "e2e/p"}},
	} {
		if text, isError := call.session.Call(t, call.tool, call.args); isError {
			t.Fatalf("%s as %s reported an error: %s", call.tool, call.session.Account, text)
		}
	}

	to := permSelfAddress(t, peer)
	const message = "hello from an account without config permission"
	if text, isError := other.Call(t, "send_message",
		map[string]any{"to": to, "message": message}); isError {
		t.Fatalf("send_message as other reported an error: %s", text)
	}
	frame, ok := peer.Fake.WaitFrame(harness.EventTimeout)
	if !ok {
		t.Fatalf("peer received no message from other")
	}
	if !strings.Contains(frame.Content, message) {
		t.Errorf("peer's frame content = %q, want it to contain %q", frame.Content, message)
	}
}

// TestREQBrokerConfig021_WriteNeedsConfigWritePermission checks that every RPC
// that changes configuration state is refused without write permission on the
// configuration file, and that a grant takes effect without restarting the
// caller's MCP server.
func TestREQBrokerConfig021_WriteNeedsConfigWritePermission(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")
	syscontainer.StartUserBroker(t, "peer", "--listen", ":17444")

	peer := syscontainer.NewSession(t, "peer", "peeragent")
	permWaitRegistered(t, peer)
	other := syscontainer.NewSession(t, "adminmember", "otheragent")
	permWaitConnected(t, other)
	root := syscontainer.NewSession(t, "root", "admin")
	permWaitConnected(t, root)

	deniedKey := permPairingKey(t, peer)
	hashBefore := permFileSHA256(t, permConfigPath)

	for _, call := range []struct {
		tool string
		args map[string]any
	}{
		{"set_config", map[string]any{"key": "broker.alias", "value": "c-alias"}},
		{"set_broker_online", map[string]any{"online": false}},
		{"create_pairing_key", map[string]any{}},
		{"connect_broker", map[string]any{"address": permPeerListen, "key": deniedKey}},
		{"disconnect_broker", map[string]any{"broker": "peer-user"}},
	} {
		text, isError := other.Call(t, call.tool, call.args)
		if !isError {
			t.Errorf("%s as other without write permission succeeded: %s", call.tool, text)
			continue
		}
		if !strings.Contains(text, "(code: permission_denied)") {
			t.Errorf("%s error = %q, want (code: permission_denied)", call.tool, text)
		}
	}

	for _, command := range []string{"offline", "online"} {
		res := syscontainer.RunAsProgram(t, "adminmember", nil, brokerProgram, command)
		if res.ExitCode == 0 {
			t.Errorf("peers %s as other without write permission succeeded: %s", command, res.Stdout)
			continue
		}
		combined := res.Stdout + res.Stderr
		if !strings.Contains(combined, "permission_denied") {
			t.Errorf("peers %s error = %q, want permission_denied", command, combined)
		}
		if !strings.Contains(combined, permConfigPath) {
			t.Errorf("peers %s error = %q, want it to name %s", command, combined, permConfigPath)
		}
	}

	if hashAfter := permFileSHA256(t, permConfigPath); hashAfter != hashBefore {
		t.Errorf("the refused calls changed the configuration file:\nbefore %s\nafter  %s", hashBefore, hashAfter)
	}

	text, isError := root.Call(t, "list_brokers", map[string]any{})
	if isError {
		t.Fatalf("list_brokers as root: %s", text)
	}
	var listed struct {
		Brokers []struct {
			Alias  string `json:"alias"`
			IsPeer bool   `json:"is_peer"`
		} `json:"brokers"`
	}
	if err := json.Unmarshal([]byte(text), &listed); err != nil {
		t.Fatalf("decoding list_brokers result %q: %v", text, err)
	}
	for _, broker := range listed.Brokers {
		if broker.IsPeer {
			t.Errorf("the system Broker lists peer %q after the refused connect", broker.Alias)
		}
	}

	// Pair the system Broker with peer's user Broker as root first, so a
	// refused unpair from other has a visible pair to preserve.
	text, isError = root.Call(t, "connect_broker",
		map[string]any{"address": permPeerListen, "key": permPairingKey(t, peer)})
	if isError {
		t.Fatalf("connect_broker as root: %s", text)
	}
	var paired struct {
		Alias string `json:"alias"`
	}
	if err := json.Unmarshal([]byte(text), &paired); err != nil {
		t.Fatalf("decoding connect_broker result %q: %v", text, err)
	}
	if paired.Alias == "" {
		t.Fatalf("connect_broker as root returned no peer alias: %s", text)
	}
	harness.EventuallyPoll(t, harness.EventTimeout, "the system Broker to report the paired peer as connected",
		func(deadline time.Time) (bool, string) {
			status, isPeer, ok, state := permBrokerStatusPoll(t, deadline, root, paired.Alias)
			if state != "" {
				return false, state
			}
			return ok && isPeer && status == "connected", status
		})

	text, isError = other.Call(t, "disconnect_broker", map[string]any{"broker": paired.Alias})
	if !isError {
		t.Fatalf("disconnect_broker as other without write permission succeeded: %s", text)
	}
	if !strings.Contains(text, "(code: permission_denied)") {
		t.Errorf("disconnect_broker error = %q, want (code: permission_denied)", text)
	}
	if status, isPeer, ok := permBrokerStatus(t, root, paired.Alias); !ok || !isPeer || status != "connected" {
		t.Errorf("after the refused disconnect, peer %q has status %q (is_peer %v, found %v), want connected",
			paired.Alias, status, isPeer, ok)
	}
	if got := permConfigValue(t, root, "broker.alias"); got != "sys" {
		t.Errorf("broker.alias after the refused disconnect = %q, want %q", got, "sys")
	}

	var audit string
	harness.Eventually(t, harness.EventTimeout, "the system Broker's audit log to record the pairing", func() (bool, string) {
		res := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "audit")
		if res.ExitCode != 0 {
			return false, res.Stderr
		}
		audit = res.Stdout
		return strings.Contains(audit, "pairing_succeeded"), audit
	})
	if strings.Contains(audit, "pairing_key_created") {
		t.Errorf("the system Broker's audit log records pairing_key_created:\n%s", audit)
	}

	// The grant changes the configuration file's group and mode; the running MCP
	// server, already a member of peers-admins, sees the new file permission on
	// its next check without a restart.
	permGrantAdmins(t, "0660")

	if text, isError := other.Call(t, "set_config",
		map[string]any{"key": "broker.alias", "value": "c-alias"}); isError {
		t.Fatalf("set_config as other after the grant: %s", text)
	}
	if text, isError := other.Call(t, "create_pairing_key", map[string]any{}); isError {
		t.Fatalf("create_pairing_key as other after the grant: %s", text)
	}

	key := permPairingKey(t, peer)
	text, isError = other.Call(t, "connect_broker",
		map[string]any{"address": permPeerListen, "key": key})
	if isError {
		t.Fatalf("connect_broker as other after the grant: %s", text)
	}
	var connected struct {
		Alias string `json:"alias"`
	}
	if err := json.Unmarshal([]byte(text), &connected); err != nil {
		t.Fatalf("decoding connect_broker result %q: %v", text, err)
	}
	if connected.Alias == "" {
		t.Fatalf("connect_broker returned no peer alias: %s", text)
	}
	if text, isError := other.Call(t, "disconnect_broker",
		map[string]any{"broker": connected.Alias}); isError {
		t.Fatalf("disconnect_broker as other after the grant: %s", text)
	}

	sysPeer := syscontainer.NewSession(t, "peer", "syspeer",
		syscontainer.WithEnv("PEERS_TEST_SOCKET="+permSocketPath))
	permWaitConnected(t, sysPeer)
	text, isError = sysPeer.Call(t, "set_config",
		map[string]any{"key": "broker.alias", "value": "peer-alias"})
	if !isError {
		t.Errorf("set_config as peer after the grant to other succeeded: %s", text)
	} else if !strings.Contains(text, "(code: permission_denied)") {
		t.Errorf("set_config as peer after the grant to other = %q, want (code: permission_denied)", text)
	}
}

// TestREQBrokerConfig022_ReadNeedsConfigReadPermission checks that get_config
// is refused without read permission, that a group grant takes effect without
// a restart, and that an access control list entry is honoured even when the
// permission bits alone would deny it.
func TestREQBrokerConfig022_ReadNeedsConfigReadPermission(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")

	other := syscontainer.NewSession(t, "adminmember", "otheragent")
	permWaitConnected(t, other)

	text, isError := other.Call(t, "get_config", map[string]any{})
	if !isError {
		t.Fatalf("get_config as other without read permission succeeded: %s", text)
	}
	if !strings.Contains(text, "(code: permission_denied)") {
		t.Errorf("get_config as other without read permission = %q, want (code: permission_denied)", text)
	}
	if strings.Contains(text, "broker.alias") || strings.Contains(text, "entries") {
		t.Errorf("the refused get_config result names configuration values: %s", text)
	}

	permGrantAdmins(t, "0640")

	text, isError = other.Call(t, "get_config", map[string]any{})
	if isError {
		t.Fatalf("get_config as other after the grant: %s", text)
	}
	if !strings.Contains(text, "broker.alias") {
		t.Errorf("get_config as other after the grant does not name broker.alias: %s", text)
	}

	peer := syscontainer.NewSession(t, "peer", "peeragent")
	permWaitConnected(t, peer)
	text, isError = peer.Call(t, "get_config", map[string]any{})
	if !isError {
		t.Fatalf("get_config as peer before the ACL entry succeeded: %s", text)
	}
	if !strings.Contains(text, "(code: permission_denied)") {
		t.Errorf("get_config as peer before the ACL entry = %q, want (code: permission_denied)", text)
	}

	permRunRoot(t, "setfacl", "-m", "u:peer:r", permConfigPath)
	if info, err := os.Stat(permConfigPath); err != nil {
		t.Fatalf("syscontainer: stat %s: %v", permConfigPath, err)
	} else if got := info.Mode().Perm(); got != 0o640 {
		t.Errorf("the configuration file mode = %04o after setfacl, want 0640", got)
	}

	text, isError = peer.Call(t, "get_config", map[string]any{})
	if isError {
		t.Fatalf("get_config as peer after the ACL entry: %s", text)
	}
	if !strings.Contains(text, "broker.alias") {
		t.Errorf("get_config as peer after the ACL entry does not name broker.alias: %s", text)
	}
}

// TestREQBrokerConfig010_StatusWithoutReadPermissionShowsOwnAgents checks that
// status without read permission returns only the caller's own agents, while
// broker list still shows the paired peer to that account and to an account
// that may read the configuration.
func TestREQBrokerConfig010_StatusWithoutReadPermissionShowsOwnAgents(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n  advertise: \"127.0.0.1:17443\"\n")
	peerBroker := syscontainer.StartUserBroker(t, "peer", "--listen", ":17444")

	peer := syscontainer.NewSession(t, "peer", "peeragent",
		syscontainer.WithEnv("PEERS_TEST_SOCKET="+permSocketPath))
	permWaitRegistered(t, peer)
	other := syscontainer.NewSession(t, "other", "otheragent")
	permWaitRegistered(t, other)
	pairing := syscontainer.NewSession(t, "peer", "pairing")
	permWaitRegistered(t, pairing)
	for _, call := range []struct {
		session *syscontainer.Session
		topic   string
	}{
		{peer, "e2e/peer"},
		{other, "e2e/other"},
	} {
		if text, isError := call.session.Call(t, "join_topic",
			map[string]any{"name": call.topic}); isError {
			t.Fatalf("join_topic as %s: %s", call.session.Account, text)
		}
	}
	// other's agent reports a status, so the status document's status member is
	// known; peer's agent reports none, so that member must be left out.
	other.Fake.SetBusy(true)
	harness.Eventually(t, harness.EventTimeout, "other's agent to report busy in the status", func() (bool, string) {
		status := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "status")
		return strings.Contains(status.Stdout, "otheragent@") && strings.Contains(status.Stdout, " busy"),
			status.Stdout
	})

	root := syscontainer.NewSession(t, "root", "admin")
	permWaitConnected(t, root)
	text, isError := root.Call(t, "connect_broker",
		map[string]any{"address": permPeerListen, "key": permPairingKey(t, pairing)})
	if isError {
		t.Fatalf("connect_broker as root: %s", text)
	}
	var connected struct {
		Alias string `json:"alias"`
	}
	if err := json.Unmarshal([]byte(text), &connected); err != nil {
		t.Fatalf("decoding connect_broker result %q: %v", text, err)
	}
	if connected.Alias == "" {
		t.Fatalf("connect_broker as root returned no peer alias: %s", text)
	}

	harness.Eventually(t, harness.EventTimeout, "the root status to list both agents and broker list the connected peer", func() (bool, string) {
		status := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "status")
		list := syscontainer.RunAs(t, "root", nil, "broker", "list")
		if status.ExitCode != 0 {
			return false, status.Stderr
		}
		if list.ExitCode != 0 {
			return false, list.Stderr
		}
		line, found := permBrokerListLine(list.Stdout, connected.Alias)
		ok := strings.Contains(status.Stdout, "peeragent@sys") &&
			strings.Contains(status.Stdout, "otheragent@sys") &&
			strings.Contains(status.Stdout, "e2e/peer") &&
			strings.Contains(status.Stdout, "e2e/other") &&
			!strings.Contains(status.Stdout, connected.Alias) &&
			found &&
			strings.Contains(line, "connected") &&
			strings.Contains(line, "established")
		return ok, status.Stdout + list.Stdout + list.Stderr
	})

	peerBroker.Stop(t)

	harness.Eventually(t, harness.EventTimeout, "other's status to show its own agent and broker list the disconnected peer", func() (bool, string) {
		status := syscontainer.RunAsProgram(t, "other", nil, brokerProgram, "status")
		list := syscontainer.RunAs(t, "other", nil, "broker", "list")
		if status.ExitCode != 0 {
			return false, status.Stderr
		}
		if list.ExitCode != 0 {
			return false, list.Stderr
		}
		line, found := permBrokerListLine(list.Stdout, connected.Alias)
		ok := strings.Contains(status.Stdout, "otheragent@sys") &&
			strings.Contains(status.Stdout, "e2e/other") &&
			!strings.Contains(status.Stdout, "peeragent") &&
			!strings.Contains(status.Stdout, "e2e/peer") &&
			!strings.Contains(status.Stdout, connected.Alias) &&
			found &&
			!strings.Contains(line, "connected") &&
			!strings.Contains(line, "established")
		return ok, status.Stdout + list.Stdout + list.Stderr
	})

	// Both agents are registered already, so a one-second observation is enough.
	harness.Consistently(t, time.Second, "other's status never shows peer's agent and broker list keeps the disconnected peer", func() (bool, string) {
		status := syscontainer.RunAsProgram(t, "other", nil, brokerProgram, "status")
		list := syscontainer.RunAs(t, "other", nil, "broker", "list")
		if status.ExitCode != 0 {
			return false, status.Stderr
		}
		if list.ExitCode != 0 {
			return false, list.Stderr
		}
		if strings.Contains(status.Stdout, "peeragent") || strings.Contains(status.Stdout, "e2e/peer") {
			return false, status.Stdout
		}
		line, found := permBrokerListLine(list.Stdout, connected.Alias)
		if !found || strings.Contains(line, "connected") || strings.Contains(line, "established") {
			return false, list.Stdout
		}
		return true, status.Stdout + list.Stdout
	})

	// REQ-broker-config-143: the same runs in JSON. other reaches the socket but
	// cannot read the root-owned configuration file, so its document leaves out
	// peer's agent; root's document carries every agent's fields.
	otherJSON := brokerStatusJSONDoc(t, syscontainer.RunAsProgram(t, "other", nil, brokerProgram, "status", "--json"), 0)
	for member, want := range map[string]string{"service": "broker", "level": "system", "state": "running"} {
		if got := brokerStatusJSONMemberString(t, otherJSON, member); got != want {
			t.Errorf("status --json as other: %s = %q, want %q", member, got, want)
		}
	}
	otherAgents := brokerStatusJSONAgents(t, otherJSON)
	if len(otherAgents) != 1 {
		t.Fatalf("status --json as other lists %d agents, want only its own: %+v", len(otherAgents), otherAgents)
	}
	own := otherAgents[0]
	if !strings.HasPrefix(own.Address, "otheragent@") {
		t.Errorf("status --json as other: agent address = %q, want otheragent@...", own.Address)
	}
	if own.Account != "other" {
		t.Errorf("status --json as other: agent account = %q, want other", own.Account)
	}
	if want := []string{"e2e/other"}; !slices.Equal(own.Topics, want) {
		t.Errorf("status --json as other: agent topics = %v, want %v", own.Topics, want)
	}
	if own.Status == nil || *own.Status != "busy" {
		t.Errorf("status --json as other: agent status = %v, want busy", own.Status)
	}
	if own.PreviousName != nil {
		t.Errorf("status --json as other: agent previous_name = %q, want it left out", *own.PreviousName)
	}
	if strings.Contains(string(otherJSON["agents"]), "peeragent") {
		t.Errorf("status --json as other lists peer's agent: %s", otherJSON["agents"])
	}

	rootJSON := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "status", "--json")
	var addresses []brokerStatusJSONAddress
	harness.Eventually(t, harness.EventTimeout, "the Broker to advertise an address", func() (bool, string) {
		rootJSON = syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "status", "--json")
		if rootJSON.ExitCode != 0 {
			return false, fmt.Sprintf("status --json exited %d: %s", rootJSON.ExitCode, rootJSON.Stderr)
		}
		var doc map[string]json.RawMessage
		if err := json.Unmarshal([]byte(rootJSON.Stdout), &doc); err != nil {
			return false, err.Error()
		}
		addresses = nil
		if err := json.Unmarshal(doc["advertised_addresses"], &addresses); err != nil {
			return false, err.Error()
		}
		return len(addresses) > 0, fmt.Sprintf("advertised_addresses = %s", doc["advertised_addresses"])
	})
	rootDoc := brokerStatusJSONDoc(t, rootJSON, 0)
	if got := brokerStatusJSONMemberString(t, rootDoc, "fingerprint"); !statusFingerprintPattern.MatchString(got) {
		t.Errorf("status --json as root: fingerprint = %q, want 64 lowercase hex digits", got)
	}
	directConfigured := false
	for _, address := range addresses {
		if address.Kind != "direct" && address.Kind != "relay" {
			t.Errorf("status --json as root: address kind = %q, want direct or relay", address.Kind)
		}
		if address.Addr == "" {
			t.Errorf("status --json as root: address %+v has no addr", address)
		}
		if address.Kind == "direct" && address.Addr == "127.0.0.1:17443" {
			directConfigured = true
		}
	}
	if !directConfigured {
		t.Errorf("status --json as root lists no direct entry at the configured 127.0.0.1:17443: %+v", addresses)
	}
	rootAgents := brokerStatusJSONAgents(t, rootDoc)
	apeer, aother := findStatusAgent(rootAgents, "peeragent@"), findStatusAgent(rootAgents, "otheragent@")
	if apeer == nil || aother == nil {
		t.Fatalf("status --json as root does not list both agents: %+v", rootAgents)
	}
	if apeer.Account != "peer" || aother.Account != "other" {
		t.Errorf("status --json as root: agent accounts = %q, %q, want peer and other", apeer.Account, aother.Account)
	}
	if want := []string{"e2e/peer"}; !slices.Equal(apeer.Topics, want) {
		t.Errorf("status --json as root: peer agent topics = %v, want %v", apeer.Topics, want)
	}
	if apeer.Status != nil {
		t.Errorf("status --json as root: peer agent status = %q, want it left out", *apeer.Status)
	}
	if aother.Status == nil || *aother.Status != "busy" {
		t.Errorf("status --json as root: other agent status = %v, want busy", aother.Status)
	}

	permGrantAdmins(t, "0640")
	harness.Eventually(t, harness.EventTimeout, "the member's status to list both agents and broker list the disconnected peer", func() (bool, string) {
		status := syscontainer.RunAsProgram(t, "adminmember", nil, brokerProgram, "status")
		list := syscontainer.RunAs(t, "adminmember", nil, "broker", "list")
		if status.ExitCode != 0 {
			return false, status.Stderr
		}
		if list.ExitCode != 0 {
			return false, list.Stderr
		}
		line, found := permBrokerListLine(list.Stdout, connected.Alias)
		ok := strings.Contains(status.Stdout, "peeragent@sys") &&
			strings.Contains(status.Stdout, "otheragent@sys") &&
			strings.Contains(status.Stdout, "e2e/peer") &&
			strings.Contains(status.Stdout, "e2e/other") &&
			!strings.Contains(status.Stdout, connected.Alias) &&
			found &&
			!strings.Contains(line, "connected") &&
			!strings.Contains(line, "established")
		return ok, status.Stdout + list.Stdout + list.Stderr
	})

	// A renamed agent carries previous_name, and only a renamed one does.
	other.Fake.Rename("otheragent-v2")
	harness.Eventually(t, harness.EventTimeout, "the JSON document to name other's previous name", func() (bool, string) {
		res := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "status", "--json")
		if res.ExitCode != 0 {
			return false, fmt.Sprintf("status --json exited %d: %s", res.ExitCode, res.Stderr)
		}
		var doc map[string]json.RawMessage
		if err := json.Unmarshal([]byte(res.Stdout), &doc); err != nil {
			return false, err.Error()
		}
		var agents []brokerStatusJSONAgent
		if err := json.Unmarshal(doc["agents"], &agents); err != nil {
			return false, err.Error()
		}
		agent := findStatusAgent(agents, "otheragent-v2@")
		if agent == nil {
			return false, "the renamed agent is not listed yet"
		}
		if agent.PreviousName == nil {
			return false, "previous_name is absent"
		}
		return *agent.PreviousName == "otheragent", "previous_name is " + *agent.PreviousName
	})
}

// TestREQBrokerConfig009_AuditNeedsReadPermissionOnSystemBroker checks that an
// account with read permission on the system Broker's configuration file sees
// every audit record in the terminal, an account without it is refused, and a
// grant takes effect without a restart.
func TestREQBrokerConfig009_AuditNeedsReadPermissionOnSystemBroker(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")

	root := syscontainer.NewSession(t, "root", "admin")
	permWaitConnected(t, root)

	// Produce three different event kinds before comparing, so a log with a
	// single record cannot satisfy the record-for-record check.
	if text, isError := root.Call(t, "set_config",
		map[string]any{"key": "broker.alias", "value": "sys2"}); isError {
		t.Fatalf("set_config as root: %s", text)
	}
	permPairingKey(t, root)
	// Nothing listens on 127.0.0.1:1, so the connect fails after dialing
	// started, which records pairing_failed.
	if text, isError := root.Call(t, "connect_broker",
		map[string]any{"address": "127.0.0.1:1", "key": "not-a-pairing-key"}); !isError {
		t.Fatalf("connect_broker to an unreachable address succeeded: %s", text)
	}

	// root's Oracle reads the same records the terminal command reads, so the
	// comparison is against the Broker's log itself.
	var events []*localpb.AuditEvent
	harness.Eventually(t, harness.EventTimeout, "the system Broker's audit log to record the three event kinds", func() (bool, string) {
		events = permAuditRecords(t)
		seen := make(map[localpb.AuditEventKind]bool, len(events))
		for _, event := range events {
			seen[event.GetEvent()] = true
		}
		ok := seen[localpb.AuditEventKind_AUDIT_EVENT_KIND_CONFIG_SET] &&
			seen[localpb.AuditEventKind_AUDIT_EVENT_KIND_PAIRING_KEY_CREATED] &&
			seen[localpb.AuditEventKind_AUDIT_EVENT_KIND_PAIRING_FAILED]
		return ok, fmt.Sprintf("%d records", len(events))
	})

	denied := syscontainer.RunAsProgram(t, "other", nil, brokerProgram, "audit")
	if denied.ExitCode == 0 {
		t.Errorf("audit as other without read permission succeeded:\n%s", denied.Stdout)
	}
	if !strings.Contains(denied.Stderr, "permission_denied") {
		t.Errorf("audit as other without read permission does not explain the denial:\n%s", denied.Stderr)
	}

	permGrantAdmins(t, "0640")

	res := syscontainer.RunAsProgram(t, "adminmember", nil, brokerProgram, "audit")
	if res.ExitCode != 0 {
		t.Fatalf("peers-broker audit as adminmember exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	lines := permNonEmptyLines(res.Stdout)
	if len(lines) != len(events) {
		t.Fatalf("peers-broker audit printed %d lines for %d audit records:\n%s", len(lines), len(events), res.Stdout)
	}
	for i, event := range events {
		if name := permAuditKindName(event.GetEvent()); !strings.Contains(lines[i], name) {
			t.Fatalf("audit line %d is %q, want it to name %s", i+1, lines[i], name)
		}
	}

	peerDenied := syscontainer.RunAsProgram(t, "peer", nil, brokerProgram, "audit")
	if peerDenied.ExitCode == 0 {
		t.Errorf("audit as peer without read permission succeeded:\n%s", peerDenied.Stdout)
	}
	if !strings.Contains(peerDenied.Stderr, "permission_denied") {
		t.Errorf("audit as peer without read permission does not explain the denial:\n%s", peerDenied.Stderr)
	}
}

func permAuditRecords(t *testing.T) []*localpb.AuditEvent {
	t.Helper()
	oracle, err := node.DialOracle(permSocketPath)
	if err != nil {
		t.Fatalf("dialing the system Broker's local interface: %v", err)
	}
	defer func() {
		if err := oracle.Close(); err != nil && t.Failed() {
			t.Logf("closing the system Broker's local interface: %v", err)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	events, err := oracle.Audit(ctx, nil)
	if err != nil {
		t.Fatalf("reading the system Broker's audit log: %v", err)
	}
	return events
}

func permAuditKindName(k localpb.AuditEventKind) string {
	if name, ok := localpb.AuditEventKind_name[int32(k)]; ok {
		return strings.ToLower(strings.TrimPrefix(name, "AUDIT_EVENT_KIND_"))
	}
	return strconv.Itoa(int(k))
}

func permNonEmptyLines(s string) []string {
	var lines []string
	for _, line := range strings.Split(s, "\n") {
		if strings.TrimSpace(line) != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

func permWaitRegistered(t *testing.T, session *syscontainer.Session) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the session "+session.Account+" to register", func(deadline time.Time) (bool, string) {
		text, isError, err := session.PollCall(t, deadline, "list_agents", map[string]any{})
		if err != nil {
			return false, err.Error()
		}
		return !isError, text
	})
}

func permWaitConnected(t *testing.T, session *syscontainer.Session) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "the MCP server of "+session.Account+" to reach its Broker",
		func(deadline time.Time) (bool, string) {
			text, isError, err := session.PollCall(t, deadline, "list_brokers", map[string]any{})
			if err != nil {
				return false, err.Error()
			}
			return !isError, text
		})
}

func permSelfAddress(t *testing.T, session *syscontainer.Session) string {
	t.Helper()
	text, isError := session.Call(t, "list_agents", map[string]any{})
	if isError {
		t.Fatalf("list_agents as %s: %s", session.Account, text)
	}
	var out struct {
		Self string `json:"self_address"`
	}
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatalf("decoding list_agents result %q: %v", text, err)
	}
	if out.Self == "" {
		t.Fatalf("list_agents as %s returned no self_address: %s", session.Account, text)
	}
	return out.Self
}

func permConfigValue(t *testing.T, session *syscontainer.Session, key string) string {
	t.Helper()
	text, isError := session.Call(t, "get_config", map[string]any{"key": key})
	if isError {
		t.Fatalf("get_config %s as %s: %s", key, session.Account, text)
	}
	var out struct {
		Entries []struct {
			Key   string `json:"key"`
			Value string `json:"value"`
		} `json:"entries"`
	}
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatalf("decoding get_config result %q: %v", text, err)
	}
	if len(out.Entries) != 1 || out.Entries[0].Key != key {
		t.Fatalf("get_config %s as %s returned %s", key, session.Account, text)
	}
	return out.Entries[0].Value
}

func permBrokerListLine(stdout, alias string) (string, bool) {
	for _, line := range strings.Split(stdout, "\n") {
		if fields := strings.Fields(line); len(fields) > 0 && fields[0] == alias {
			return line, true
		}
	}
	return "", false
}

func permBrokerStatus(t *testing.T, session *syscontainer.Session, alias string) (status string, isPeer, found bool) {
	t.Helper()
	text, isError := session.Call(t, "list_brokers", map[string]any{})
	if isError {
		t.Fatalf("list_brokers as %s: %s", session.Account, text)
	}
	var out struct {
		Brokers []struct {
			Alias  string `json:"alias"`
			IsPeer bool   `json:"is_peer"`
			Status string `json:"status"`
		} `json:"brokers"`
	}
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatalf("decoding list_brokers result %q: %v", text, err)
	}
	for _, broker := range out.Brokers {
		if broker.Alias == alias {
			return broker.Status, broker.IsPeer, true
		}
	}
	return "", false, false
}

func permBrokerStatusPoll(t *testing.T, deadline time.Time, session *syscontainer.Session, alias string) (status string, isPeer, found bool, state string) {
	t.Helper()
	out, state := sysPollDecode[mcpserver.ListBrokersOut](t, deadline, session, "list_brokers", map[string]any{})
	if state != "" {
		return "", false, false, state
	}
	for _, broker := range out.Brokers {
		if broker.Alias == alias {
			return broker.Status, broker.IsPeer, true, ""
		}
	}
	return "", false, false, ""
}

func permPairingKey(t *testing.T, session *syscontainer.Session) string {
	t.Helper()
	text, isError := session.Call(t, "create_pairing_key", map[string]any{})
	if isError {
		t.Fatalf("create_pairing_key as %s: %s", session.Account, text)
	}
	var out struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatalf("decoding create_pairing_key result %q: %v", text, err)
	}
	if out.Key == "" {
		t.Fatalf("create_pairing_key as %s returned no key: %s", session.Account, text)
	}
	return out.Key
}

func permFileSHA256(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("syscontainer: reading %s: %v", path, err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func permGrantAdmins(t *testing.T, mode string) {
	t.Helper()
	permRunRoot(t, "chgrp", "peers-admins", permConfigPath)
	permRunRoot(t, "chmod", mode, permConfigPath)
}

func permRunRoot(t *testing.T, argv ...string) {
	t.Helper()
	cmd := syscontainer.Command("root", nil, argv[0], argv[1:]...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("syscontainer: %s: %v\n%s", strings.Join(argv, " "), err, strings.TrimSpace(string(out)))
	}
}
