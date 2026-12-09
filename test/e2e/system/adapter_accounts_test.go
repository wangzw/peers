//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// TestREQAgentMessaging059_AdapterRefusedByOtherAccountsUserBroker checks that a
// test adapter under another account is refused by an account's user Broker,
// both while the runtime directory hides the socket and once the socket is
// reachable. It runs as peer on role A, which owns the Broker and checks its
// state, and as other on role B, which runs the adapter.
func TestREQAgentMessaging059_AdapterRefusedByOtherAccountsUserBroker(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.RunAccountPair(t, syscontainer.Plain, e2ePairOptions,
			syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsUser("peer")),
			syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsUser("other")))
		return
	}
	switch syscontainer.PairRole() {
	case syscontainer.RoleA:
		aa059HostA(t)
	case syscontainer.RoleB:
		aa059HostB(t)
	default:
		t.Fatalf("the pair test runs in a pair container as role A or B")
	}
}

const (
	aa059ReadyFile        = "aa-059-broker-ready"
	aa059FSAdapterDone    = "aa-059-fs-adapter-done"
	aa059CredOpen         = "aa-059-cred-open"
	aa059CredAdapterDone  = "aa-059-cred-adapter-done"
	aa059AdapterBound     = harness.EventTimeout
	aa059IntruderStableID = "aa-059"
)

// aa059HostA owns the peer user Broker. It opens the socket directory to the
// other account between the two layers, after other's filesystem-layer adapter
// was refused, and checks the Broker's state and log.
func aa059HostA(t *testing.T) {
	defer syscontainer.PairGuard(t)()

	broker := syscontainer.StartUserBroker(t, "peer")
	socket := syscontainer.UserSocketPath(t, "peer")
	owner := syscontainer.NewSession(t, "peer", "owner")
	e2eSysSelfAddress(t, owner)
	syscontainer.PairWrite(t, aa059ReadyFile, []byte("ready\n"))

	syscontainer.PairAwait(t, aa059FSAdapterDone, aa059AdapterBound)
	aaRequireOnlyOwner(t, "peer", false, "intruder")

	dir := filepath.Dir(socket)
	dirInfo, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat %s: %v", dir, err)
	}
	sockInfo, err := os.Stat(socket)
	if err != nil {
		t.Fatalf("stat %s: %v", socket, err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(dir, dirInfo.Mode().Perm())
		_ = os.Chmod(socket, sockInfo.Mode().Perm())
	})
	if err := os.Chmod(dir, 0o711); err != nil {
		t.Fatalf("opening %s to the other account: %v", dir, err)
	}
	if err := os.Chmod(socket, 0o666); err != nil {
		t.Fatalf("opening %s to the other account: %v", socket, err)
	}
	syscontainer.PairWrite(t, aa059CredOpen, []byte("open\n"))

	syscontainer.PairAwait(t, aa059CredAdapterDone, aa059AdapterBound)
	aaRequireOnlyOwner(t, "peer", false, "intruder")

	// The client's own peer check refuses the dial, so prove the connection
	// still reached the Broker and the Broker rejected it: read the log after
	// the process stopped, when its captured output is complete.
	broker.Stop(t)
	if other := int(syscontainer.AccountUID(t, "other")); !aaLogRecord(broker.Stderr.Bytes(), "local_connection_rejected", other) {
		t.Fatalf("the peer Broker log has no local_connection_rejected record carrying other's uid %d:\n%s", other, broker.Stderr.String())
	}
}

// aa059HostB runs the other account's test adapter in each layer.
func aa059HostB(t *testing.T) {
	defer syscontainer.PairGuard(t)()

	socket := syscontainer.UserSocketPath(t, "peer")
	syscontainer.PairAwait(t, aa059ReadyFile, aa059AdapterBound)

	adapter := syscontainer.StartTestAdapter(t, "other", socket, false)
	agent := adapter.Open(t, harness.AdapterAgentSpec{Name: "intruder", StableID: aa059IntruderStableID + "-fs"})
	aaWaitAdapterReason(t, agent, "")
	aaRequireUnregistered(t, agent)
	syscontainer.PairWrite(t, aa059FSAdapterDone, []byte("fs\n"))

	syscontainer.PairAwait(t, aa059CredOpen, aa059AdapterBound)
	adapter = syscontainer.StartTestAdapter(t, "other", socket, false)
	agent = adapter.Open(t, harness.AdapterAgentSpec{Name: "intruder", StableID: aa059IntruderStableID + "-cred"})
	state := aaWaitAdapterReason(t, agent, "not this account")
	if state.Unavailable == "" {
		t.Fatalf("the reachable socket's refusal is not an Unavailable reason: %+v", state)
	}
	aaRequireUnregistered(t, agent)
	syscontainer.PairWrite(t, aa059CredAdapterDone, []byte("cred\n"))
}

// TestREQAgentMessaging075_AdapterNameOwnershipOnSystemBroker checks that on a
// system Broker the account that holds a name keeps the plain address while a
// test adapter of another account registering the same name carries the
// twelve-character disambiguator of REQ-agent-messaging-047.
func TestREQAgentMessaging075_AdapterNameOwnershipOnSystemBroker(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")

	owner := syscontainer.NewSession(t, "peer", "worker")
	self := e2eSysSelfAddress(t, owner)
	name, ref, alias := aaSplitAddress(self)
	if name != "worker" {
		t.Fatalf("the owning session's address %q does not name worker", self)
	}
	if ref != "" {
		t.Fatalf("the owning session's address %q carries the disambiguator %q", self, ref)
	}
	if alias != "sys" {
		t.Fatalf("the owning session's address %q carries alias %q, want sys", self, alias)
	}

	adapter := syscontainer.StartTestAdapter(t, "other", "", true)
	agent := adapter.Open(t, harness.AdapterAgentSpec{Name: "worker", StableID: "aa-075"})
	state := agent.WaitState(t, harness.AdapterStateMatch{Phase: "registered"}, harness.EventTimeout)

	name, ref, alias = aaSplitAddress(state.Address)
	if name != "worker" {
		t.Fatalf("the other account's adapter registered as %q, want worker", state.Address)
	}
	if len(ref) != 12 || !aaHex(ref) {
		t.Fatalf("the other account's address %q carries %q, want twelve hexadecimal characters", state.Address, ref)
	}
	if alias != "sys" {
		t.Fatalf("the other account's address %q carries alias %q, want sys", state.Address, alias)
	}
}

// TestREQAgentMessaging091_AgentLimitAcrossAdapters checks the per-account agent
// limit across test adapters and a session, and that the limit is read from and
// set through broker.max_agents_per_account.
func TestREQAgentMessaging091_AgentLimitAcrossAdapters(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	broker := syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")
	reader := syscontainer.NewSession(t, "root", "aa-config")
	e2eSysSelfAddress(t, reader)
	if got := aaConfigValue(t, reader, "broker.max_agents_per_account"); got != "256" {
		t.Fatalf("broker.max_agents_per_account before the change = %q, want 256", got)
	}

	broker.Stop(t)
	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n  max_agents_per_account: 3\n")
	reader = syscontainer.NewSession(t, "root", "aa-config-3")
	e2eSysSelfAddress(t, reader)
	if got := aaConfigValue(t, reader, "broker.max_agents_per_account"); got != "3" {
		t.Fatalf("broker.max_agents_per_account after the change = %q, want 3", got)
	}

	first := syscontainer.StartTestAdapter(t, "peer", "", true)
	one := first.Open(t, harness.AdapterAgentSpec{Name: "u-one", StableID: "aa-091-one"})
	two := first.Open(t, harness.AdapterAgentSpec{Name: "u-two", StableID: "aa-091-two"})
	one.WaitState(t, harness.AdapterStateMatch{Phase: "registered"}, harness.EventTimeout)
	two.WaitState(t, harness.AdapterStateMatch{Phase: "registered"}, harness.EventTimeout)

	session := syscontainer.NewSession(t, "peer", "u-session")
	e2eSysSelfAddress(t, session)

	second := syscontainer.StartTestAdapter(t, "peer", "", true)
	three := second.Open(t, harness.AdapterAgentSpec{Name: "u-three", StableID: "aa-091-three"})
	state := three.WaitState(t, harness.AdapterStateMatch{Phase: "connecting", RefusalCode: "quota_exceeded"}, harness.EventTimeout)
	wantRefusal := "cannot register: account peer already holds 3 agents, the limit set by broker.max_agents_per_account"
	if state.RefusalMessage != wantRefusal {
		t.Fatalf("the quota refusal is %q, want %q", state.RefusalMessage, wantRefusal)
	}
	aaRequireAgents(t, "peer", 3, "u-one", "u-two", "u-session")

	other := syscontainer.StartTestAdapter(t, "other", "", true)
	otherAgent := other.Open(t, harness.AdapterAgentSpec{Name: "v-one", StableID: "aa-091-other"})
	otherState := otherAgent.WaitState(t, harness.AdapterStateMatch{Phase: "registered"}, harness.EventTimeout)
	if name, _, _ := aaSplitAddress(otherState.Address); name != "v-one" {
		t.Fatalf("the other account's adapter registered as %q, want v-one", otherState.Address)
	}

	one.Close(t)
	three.WaitState(t, harness.AdapterStateMatch{Phase: "registered"}, harness.EventTimeout)
	aaRequireAgents(t, "peer", 3, "u-two", "u-session", "u-three")
}

// aaWaitAdapterReason waits for the handle to report a reason and returns its
// latest state; contains, when set, must appear in the reason.
func aaWaitAdapterReason(t *testing.T, agent *harness.AdapterAgent, contains string) harness.AdapterState {
	t.Helper()
	var state harness.AdapterState
	syscontainer.WaitFor(t, "the test adapter to report why it cannot register", func() bool {
		state = agent.State(t)
		reason := aaReason(state)
		return reason != "" && (contains == "" || strings.Contains(reason, contains))
	})
	return state
}

func aaRequireUnregistered(t *testing.T, agent *harness.AdapterAgent) {
	t.Helper()
	harness.Consistently(t, time.Second, "the other account's adapter stays unregistered", func() (bool, string) {
		state := agent.State(t)
		if state.Phase == "registered" {
			return false, "the adapter registered as " + state.Address
		}
		if aaReason(state) == "" {
			return false, fmt.Sprintf("the latest state carries no reason: %+v", state)
		}
		return true, ""
	})
}

func aaRequireOnlyOwner(t *testing.T, account string, system bool, name string) {
	t.Helper()
	status := aaStatus(t, account, system)
	if !strings.Contains(status.Stdout, "Agents (1):") {
		t.Fatalf("the Broker of %s holds no single agent:\n%s%s", account, status.Stdout, status.Stderr)
	}
	if strings.Contains(status.Stdout, name) {
		t.Fatalf("the Broker of %s lists %q, which never registered:\n%s", account, name, status.Stdout)
	}
}

func aaRequireAgents(t *testing.T, account string, want int, names ...string) {
	t.Helper()
	status := aaStatus(t, account, true)
	addresses := make(map[string]bool)
	for _, line := range strings.Split(status.Stdout, "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[1] == account {
			addresses[fields[0]] = true
		}
	}
	if len(addresses) != want {
		t.Fatalf("the Broker of %s holds %d agents, want %d:\n%s%s", account, len(addresses), want, status.Stdout, status.Stderr)
	}
	for _, name := range names {
		listed := false
		for address := range addresses {
			if strings.HasPrefix(address, name+"@") {
				listed = true
			}
		}
		if !listed {
			t.Fatalf("the Broker of %s does not list %q:\n%s", account, name, status.Stdout)
		}
	}
}

func aaStatus(t *testing.T, account string, system bool) syscontainer.Result {
	t.Helper()
	runAs := account
	if system {
		runAs = "root"
	}
	result := syscontainer.RunAsProgram(t, runAs, nil, brokerProgram, "status")
	if result.ExitCode != 0 {
		t.Fatalf("peers-broker status as %s: exit %d\n%s\n%s", runAs, result.ExitCode, result.Stdout, result.Stderr)
	}
	return result
}

func aaConfigValue(t *testing.T, session *syscontainer.Session, key string) string {
	t.Helper()
	text, isError := session.Call(t, "get_config", map[string]any{"key": key})
	if isError {
		t.Fatalf("get_config %s: %s", key, text)
	}
	var out struct {
		Entries []struct {
			Key   string `json:"key"`
			Value string `json:"value"`
		} `json:"entries"`
	}
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatalf("decoding get_config %s result %q: %v", key, text, err)
	}
	if len(out.Entries) != 1 {
		t.Fatalf("get_config %s returned %d entries, want one: %q", key, len(out.Entries), text)
	}
	return out.Entries[0].Value
}

func aaReason(state harness.AdapterState) string {
	if state.Unavailable != "" {
		return state.Unavailable
	}
	if state.RefusalCode != "" {
		return state.RefusalCode + ": " + state.RefusalMessage
	}
	return ""
}

// aaLogRecord reports whether the JSON-lines log holds a record of event
// carrying uid.
func aaLogRecord(data []byte, event string, uid int) bool {
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var record struct {
			Event string `json:"event"`
			UID   *int   `json:"uid"`
		}
		if json.Unmarshal([]byte(line), &record) != nil {
			continue
		}
		if record.Event == event && record.UID != nil && *record.UID == uid {
			return true
		}
	}
	return false
}

// aaSplitAddress splits "name [ref]@alias".
func aaSplitAddress(address string) (name, ref, alias string) {
	at := strings.LastIndexByte(address, '@')
	if at < 0 {
		return strings.TrimSpace(address), "", ""
	}
	name, alias = address[:at], address[at+1:]
	if open := strings.LastIndexByte(name, '['); open >= 0 && strings.HasSuffix(name, "]") {
		ref = strings.TrimSpace(name[open+1 : len(name)-1])
		name = name[:open]
	}
	return strings.TrimSpace(name), ref, strings.TrimSpace(alias)
}

func aaHex(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}
