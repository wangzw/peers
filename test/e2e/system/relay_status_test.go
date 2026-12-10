//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// relayStatusRelay is a product relay a system test started as account peer.
type relayStatusRelay struct {
	addr  string
	tls   string
	key   string
	paths relay.Paths
	// start and stop restart the relay on the files it reads.
	start func()
	stop  func()
}

// relay072InfoFile carries the relay address and key from role A to role B, and
// relay072DoneFile tells role A that role B's Broker has finished, so role A
// keeps its relay alive until then.
const (
	relay072InfoFile = "relay-072-info"
	relay072DoneFile = "relay-072-done"
)

const (
	// relay072BadRunBound bounds role B's `peers-broker run` with the
	// ill-formed relay key. The process refuses the configuration and exits, so
	// the bound only stops a Broker that starts instead of refusing.
	relay072BadRunBound = 30 * time.Second
	// relay072InfoBound bounds host B's wait for host A's relay info. Host A
	// writes it after the relay start waits at EventTimeout for its status record
	// and again at EventTimeout for the users file to be adopted; one
	// EventTimeout is margin.
	relay072InfoBound = 2*harness.EventTimeout + harness.EventTimeout
	// relay072DoneBound bounds host A's wait for host B's done marker. Host A
	// writes the relay info before it waits, so host B reads it at once; before
	// host B writes the marker it runs the bounded refused run, starts its Broker
	// at EventTimeout, opens its session at EventTimeout and waits at EventTimeout
	// for the relay states; the Broker stop is bounded by a few seconds inside the
	// margin, and one EventTimeout is margin.
	relay072DoneBound = relay072BadRunBound + 3*harness.EventTimeout + harness.EventTimeout
)

// TestREQBrokerConfig072_RelayEntriesInStatus checks that two relay entries,
// one registered and one unreachable, appear under their names with their
// states in the status output and in the Relays table, and that reading the
// configuration shows the entries with the API key only as set. It runs as peer
// on role A, which owns the relay and its Broker, and as other on role B, which
// runs its own Broker against the relay.
func TestREQBrokerConfig072_RelayEntriesInStatus(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.RunAccountPair(t, syscontainer.Plain, e2ePairOptions,
			syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsUser("peer")),
			syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsUser("other")))
		return
	}
	switch syscontainer.PairRole() {
	case syscontainer.RoleA:
		relayStatus072HostA(t)
	case syscontainer.RoleB:
		relayStatus072HostB(t)
	default:
		t.Fatalf("the pair test runs in a pair container as role A or B")
	}
}

func relayStatus072HostA(t *testing.T) {
	defer syscontainer.PairGuard(t)()

	r := relayStatusStartRelay(t, "")
	syscontainer.PairWrite(t, relay072InfoFile, []byte(r.addr+"\n"+r.key+"\n"))

	dead := relayStatusDeadAddr(t)
	listen := relayStatusFreePort(t)
	config := fmt.Sprintf(`broker:
  listen: "127.0.0.1:%s"
update:
  check: false
`, listen)
	relays := fmt.Sprintf(`relays:
  live:
    address: %q
    api_key: %q
    trust_self_signed: true
    register: true
  unreachable:
    address: %q
    api_key: %q
    register: true
`, r.addr, r.key, dead, r.key)
	writeAccountFile(t, "peer", "/home/peer/.peers/config.yaml", config)
	writeAccountFile(t, "peer", "/home/peer/.peers/relays.yaml", relays)
	syscontainer.StartUserBroker(t, "peer")

	sess := syscontainer.NewSession(t, "peer", "relay-status-072")
	relayStatusWaitRelayStates(t, sess, map[string]string{"live": "registered", "unreachable": "registering"})

	relayStatusWaitStatusTable(t, "peer", func(table string) bool {
		return strings.Contains(table, "live") && strings.Contains(table, "registered") &&
			strings.Contains(table, "unreachable") && strings.Contains(table, "registering")
	})

	text, isError := sess.Call(t, "get_config", map[string]any{})
	if isError {
		t.Fatalf("get_config: %s", text)
	}
	var out mcpserver.GetConfigOut
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatalf("decoding get_config: %v", err)
	}
	values := make(map[string]string, len(out.Entries))
	for _, entry := range out.Entries {
		values[entry.Key] = entry.Value
	}
	for _, want := range []struct{ key, value string }{
		{"relays.live.address", r.addr},
		{"relays.live.trust_self_signed", "true"},
		{"relays.live.register", "true"},
		{"relays.live.api_key", "(set)"},
		{"relays.unreachable.address", dead},
		{"relays.unreachable.trust_self_signed", "false"},
		{"relays.unreachable.register", "true"},
		{"relays.unreachable.api_key", "(set)"},
	} {
		if got := values[want.key]; got != want.value {
			t.Errorf("%s = %q, want %q", want.key, got, want.value)
		}
	}
	if strings.Contains(text, r.key) {
		t.Errorf("get_config returned the relay API key")
	}
	// Keep the relay alive until role B has registered its Broker against it.
	syscontainer.PairAwait(t, relay072DoneFile, relay072DoneBound)
}

func relayStatus072HostB(t *testing.T) {
	defer syscontainer.PairGuard(t)()

	dead := relayStatusDeadAddr(t)
	// A configuration whose relay entry names an ill-formed API key makes the
	// Broker refuse to start, and the error names the key without its value.
	const badKey = "not-a-relay-api-key"
	const otherConfigPath = "/home/other/.peers/config.yaml"
	badConfig := fmt.Sprintf(`broker:
  listen: "127.0.0.1:%s"
update:
  check: false
`, relayStatusFreePort(t))
	badRelays := fmt.Sprintf(`relays:
  badkey:
    address: %q
    api_key: %q
`, dead, badKey)
	writeAccountFile(t, "other", otherConfigPath, badConfig)
	writeAccountFile(t, "other", "/home/other/.peers/relays.yaml", badRelays)
	badRun := relayStatusRunBounded(t, "other", relay072BadRunBound, "run")
	if badRun.ExitCode == 0 {
		t.Fatalf("peers-broker run accepted an ill-formed relay API key: %s%s", badRun.Stdout, badRun.Stderr)
	}
	if output := badRun.Stdout + badRun.Stderr; !strings.Contains(output, "relays.badkey.api_key") || strings.Contains(output, badKey) {
		t.Errorf("the refusal = %q, want it to name relays.badkey.api_key and not the key", output)
	}

	info := strings.Split(strings.TrimRight(string(syscontainer.PairAwait(t, relay072InfoFile, relay072InfoBound)), "\n"), "\n")
	if len(info) != 2 || info[0] == "" || info[1] == "" {
		t.Fatalf("the relay info is %q, want an address line and a key line", info)
	}
	relayAddr, relayKey := info[0], info[1]

	// A configuration that still sets fingerprint starts, logs the warning and
	// lists the ignored key in the status output.
	fingerprintConfig := fmt.Sprintf(`broker:
  listen: "127.0.0.1:%s"
update:
  check: false
`, relayStatusFreePort(t))
	fingerprintRelays := fmt.Sprintf(`relays:
  live:
    address: %q
    api_key: %q
    trust_self_signed: true
    fingerprint: "abc"
    register: true
`, relayAddr, relayKey)
	writeAccountFile(t, "other", otherConfigPath, fingerprintConfig)
	writeAccountFile(t, "other", "/home/other/.peers/relays.yaml", fingerprintRelays)
	other := syscontainer.StartUserBroker(t, "other")
	otherSession := syscontainer.NewSession(t, "other", "relay-status-072-fingerprint")
	relayStatusWaitRelayStates(t, otherSession, map[string]string{"live": "registered"})
	status := syscontainer.RunAsProgram(t, "other", nil, brokerProgram, "status")
	wantIgnored := "ignored: relays.live.fingerprint is no longer used; remove it with peers relay change live"
	if !strings.Contains(status.Stdout, wantIgnored) {
		t.Errorf("the status output does not carry %q:\n%s", wantIgnored, status.Stdout)
	}
	// The process writes to the buffer from its own goroutine; stop it before
	// reading the log.
	other.Stop(t)
	if !strings.Contains(other.Stderr.String(), "relays.live.fingerprint is no longer used and is ignored") {
		t.Errorf("the run log does not carry the ignored key warning:\n%s", other.Stderr.String())
	}
	syscontainer.PairWrite(t, relay072DoneFile, []byte("done\n"))
}

// relayStatusRunBounded runs peers-broker as account and fails the test
// when the process does not exit within bound, so a Broker that starts instead
// of refusing its configuration cannot hang the test.
func relayStatusRunBounded(t *testing.T, account string, bound time.Duration, args ...string) syscontainer.Result {
	t.Helper()
	cmd := syscontainer.CommandProgram(account, nil, syscontainer.PeersBinary(), brokerProgram, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting peers %s as %s: %v", strings.Join(args, " "), account, err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		result := syscontainer.Result{Stdout: stdout.String(), Stderr: stderr.String()}
		if err == nil {
			return result
		}
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("running peers %s as %s: %v", strings.Join(args, " "), account, err)
		}
		result.ExitCode = exitErr.ExitCode()
		return result
	case <-time.After(bound):
		_ = cmd.Process.Kill()
		waitErr := <-done
		t.Fatalf("peers %s as %s did not exit within %s: %v", strings.Join(args, " "), account, bound, waitErr)
		return syscontainer.Result{}
	}
}

// relay109InfoFile carries the relay address, key and other account's key;
// relay109PairFile carries the pairing address and key; relay109CardFile
// carries other's card for the pair.
const (
	relay109InfoFile = "relay-109-info"
	relay109PairFile = "relay-109-pair"
	relay109CardFile = "relay-109-card"
)

const (
	// relay109InfoBound bounds host B's wait for host A's relay info. Before host
	// A writes it, the relay start waits at EventTimeout for the status record and
	// again for the users file, and the second key's adoption waits at
	// EventTimeout; one EventTimeout is margin.
	relay109InfoBound = 3*harness.EventTimeout + harness.EventTimeout
	// relay109PairBound bounds host B's wait for host A's pairing file. After
	// host A writes the relay info it starts its Broker at EventTimeout, opens its
	// session at EventTimeout, waits at EventTimeout for the relay states and
	// waits ListAgentsWaitBound for registration; the single key call is bounded
	// below EventTimeout, and one EventTimeout is margin.
	relay109PairBound = 3*harness.EventTimeout + harness.ListAgentsWaitBound + harness.EventTimeout
	// relay109CardBound bounds host A's wait for host B's card. Host B waits for
	// the relay info, registers and waits for the relay states, waits for the
	// pairing file, connects and waits for the peer link, plus margin.
	relay109CardBound = relay109InfoBound + harness.EventTimeout + harness.ListAgentsWaitBound +
		relay109PairBound + harness.EventTimeout + harness.EventTimeout
)

// TestREQBrokerConfig109_RelayHalf checks that the status output of a Broker
// registered at a relay shows the same alias, fingerprint and advertised
// addresses, relay item included, as its peer's list_brokers result. It runs as
// peer on role A, which owns the relay, and as other on role B, which runs the
// paired Broker.
func TestREQBrokerConfig109_RelayHalf(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.RunAccountPair(t, syscontainer.Plain, e2ePairOptions,
			syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsUser("peer")),
			syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsUser("other")))
		return
	}
	switch syscontainer.PairRole() {
	case syscontainer.RoleA:
		relayStatus109HostA(t)
	case syscontainer.RoleB:
		relayStatus109HostB(t)
	default:
		t.Fatalf("the pair test runs in a pair container as role A or B")
	}
}

func relayStatus109HostA(t *testing.T) {
	defer syscontainer.PairGuard(t)()

	r := relayStatusStartRelay(t, "")
	otherKey := relayStatusIssueKey(t, "alice")
	relayStatusWaitAdopted(t, r.paths.StatusFile, 1, 2)
	peerConfig := `broker:
  listen: ""
update:
  check: false
`
	peerRelays := fmt.Sprintf(`relays:
  home:
    address: %q
    api_key: %q
    trust_self_signed: true
    register: true
`, r.addr, r.key)
	writeAccountFile(t, "peer", "/home/peer/.peers/config.yaml", peerConfig)
	writeAccountFile(t, "peer", "/home/peer/.peers/relays.yaml", peerRelays)
	syscontainer.PairWrite(t, relay109InfoFile, []byte(r.addr+"\n"+r.key+"\n"+otherKey+"\n"))
	syscontainer.StartUserBroker(t, "peer")

	peerSess := syscontainer.NewSession(t, "peer", "relay-status-109-peer")
	relayStatusWaitRelayStates(t, peerSess, map[string]string{"home": "registered"})
	e2eSysWaitRegistered(t, peerSess)

	// Pair the two Brokers through the relay; the peer Broker has no direct
	// address to show.
	pairing, isError := peerSess.Call(t, "create_pairing_key", map[string]any{})
	if isError {
		t.Fatalf("create_pairing_key: %s", pairing)
	}
	var pair mcpserver.CreatePairingKeyOut
	if err := json.Unmarshal([]byte(pairing), &pair); err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	relayAddr := relayStatusAddressIn(t, pair.Addresses, r.addr)
	syscontainer.PairWrite(t, relay109PairFile, []byte(relayAddr+"\n"+pair.Key+"\n"))

	var card mcpserver.BrokerOut
	if err := json.Unmarshal(syscontainer.PairAwait(t, relay109CardFile, relay109CardBound), &card); err != nil {
		t.Fatalf("decoding other's card: %v", err)
	}

	// The peer Broker's own status output.
	status := syscontainer.RunAsProgram(t, "peer", nil, brokerProgram, "status")
	if status.ExitCode != 0 {
		t.Fatalf("service status as peer: exit %d\n%s%s", status.ExitCode, status.Stdout, status.Stderr)
	}
	shownAlias := relayStatusHeaderValue(t, status.Stdout, "  alias:        ")
	shownFingerprint := relayStatusHeaderValue(t, status.Stdout, "  fingerprint:  ")
	shownAddresses := relayStatusHeaderValue(t, status.Stdout, "  addresses:    ")

	if card.Alias != shownAlias {
		t.Errorf("the status alias %q differs from the peer's card %q", shownAlias, card.Alias)
	}
	if card.Fingerprint != shownFingerprint {
		t.Errorf("the status fingerprint %q differs from the peer's card %q", shownFingerprint, card.Fingerprint)
	}
	var parts []string
	for _, item := range card.Addresses {
		if item.Kind == "" {
			parts = append(parts, item.Addr)
			continue
		}
		parts = append(parts, item.Kind+" "+item.Addr)
	}
	if got := strings.Join(parts, ", "); got != shownAddresses {
		t.Errorf("the status addresses %q differ from the peer's card %q", shownAddresses, got)
	}
	if !strings.Contains(shownAddresses, "relay relay://"+r.addr+"/") {
		t.Errorf("the status addresses %q hold no relay address at %s", shownAddresses, r.addr)
	}
}

func relayStatus109HostB(t *testing.T) {
	defer syscontainer.PairGuard(t)()

	info := strings.Split(strings.TrimRight(string(syscontainer.PairAwait(t, relay109InfoFile, relay109InfoBound)), "\n"), "\n")
	if len(info) != 3 || info[0] == "" || info[2] == "" {
		t.Fatalf("the relay info is %q, want an address line, a key line and other's key line", info)
	}
	relayAddr, otherKey := info[0], info[2]
	otherConfig := `broker:
  listen: ""
update:
  check: false
`
	otherRelays := fmt.Sprintf(`relays:
  home:
    address: %q
    api_key: %q
    trust_self_signed: true
    register: true
`, relayAddr, otherKey)
	writeAccountFile(t, "other", "/home/other/.peers/config.yaml", otherConfig)
	writeAccountFile(t, "other", "/home/other/.peers/relays.yaml", otherRelays)
	syscontainer.StartUserBroker(t, "other")

	otherSess := syscontainer.NewSession(t, "other", "relay-status-109-other")
	relayStatusWaitRelayStates(t, otherSess, map[string]string{"home": "registered"})
	e2eSysWaitRegistered(t, otherSess)

	pairing := strings.Split(strings.TrimRight(string(syscontainer.PairAwait(t, relay109PairFile, relay109PairBound)), "\n"), "\n")
	if len(pairing) != 2 || pairing[0] == "" || pairing[1] == "" {
		t.Fatalf("the pairing info is %q, want an address line and a key line", pairing)
	}
	if connected, isError := otherSess.Call(t, "connect_broker", map[string]any{"address": pairing[0], "key": pairing[1]}); isError {
		t.Fatalf("connect_broker through the relay: %s", connected)
	}
	alias := relayStatusWaitPeer(t, otherSess)
	card := relayStatusCard(t, otherSess, alias)
	data, err := json.Marshal(card)
	if err != nil {
		t.Fatalf("encoding other's card: %v", err)
	}
	syscontainer.PairWrite(t, relay109CardFile, data)
}

// TestREQBrokerDiscovery034_SystemBrokerRelays checks that the system Broker's
// Relays table is the same for an account without read permission on its
// configuration file and one with it, and that neither output holds an API key.
func TestREQBrokerDiscovery034_SystemBrokerRelays(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	r := relayStatusStartRelay(t, "")
	secondKey := relayStatusIssueKey(t, "alice")
	dead := relayStatusDeadAddr(t)
	config := `broker:
  alias: relay-sys
update:
  check: false
`
	systemRelays := fmt.Sprintf(`relays:
  r1:
    address: %q
    api_key: %q
    trust_self_signed: true
    register: true
  r2:
    address: %q
    api_key: %q
    register: true
`, r.addr, r.key, dead, secondKey)
	syscontainer.WriteSystemRelays(t, systemRelays)
	syscontainer.StartSystemBroker(t, config)

	// other cannot read the root-owned configuration file; root can.
	if res := syscontainer.RunAsProgram(t, "other", nil, brokerProgram, "config", "get", "broker.alias"); res.ExitCode == 0 {
		t.Fatalf("config get as other without read permission succeeded: %s", res.Stdout)
	}

	var without, with string
	var otherOutput, rootOutput string
	harness.Eventually(t, harness.EventTimeout, "both accounts to show the Relays table", func() (bool, string) {
		other := syscontainer.RunAsProgram(t, "other", nil, brokerProgram, "status")
		root := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "status")
		if other.ExitCode != 0 || root.ExitCode != 0 {
			return false, fmt.Sprintf("status exits %d and %d", other.ExitCode, root.ExitCode)
		}
		otherTable := relayStatusTable(other.Stdout)
		rootTable := relayStatusTable(root.Stdout)
		if !strings.Contains(otherTable, "registered") || !strings.Contains(otherTable, "registering") {
			return false, "the table is " + otherTable
		}
		without, with = otherTable, rootTable
		otherOutput, rootOutput = other.Stdout+other.Stderr, root.Stdout+root.Stderr
		return true, ""
	})
	if without != with {
		t.Errorf("the Relays table without read permission:\n%s\ndiffers from the one with it:\n%s", without, with)
	}
	// The key must appear nowhere in either account's whole output, not only
	// outside the table.
	for _, output := range []string{otherOutput, rootOutput} {
		for _, key := range []string{r.key, secondKey} {
			if strings.Contains(output, key) {
				t.Errorf("the status output holds a relay API key")
			}
		}
	}
	for _, output := range []string{without, with} {
		if !strings.Contains(output, r.addr) {
			t.Errorf("the Relays table names no address at %s:\n%s", r.addr, output)
		}
	}

	// REQ-broker-config-143: the same runs as JSON. The registered entry carries
	// the relay's answer; the other entry names its state and detail; and no
	// document carries an API key or its hash.
	otherJSON := syscontainer.RunAsProgram(t, "other", nil, brokerProgram, "status", "--json")
	rootJSON := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "status", "--json")
	otherDoc := brokerStatusJSONDoc(t, otherJSON, 0)
	doc := brokerStatusJSONDoc(t, rootJSON, 0)
	for _, statused := range []struct {
		who string
		doc map[string]json.RawMessage
	}{{"other", otherDoc}, {"root", doc}} {
		for member, want := range map[string]string{"service": "broker", "level": "system"} {
			if got := brokerStatusJSONMemberString(t, statused.doc, member); got != want {
				t.Errorf("status --json as %s: %s = %q, want %q", statused.who, member, got, want)
			}
		}
	}
	relays := brokerStatusJSONRelays(t, doc)
	registered, registering := findStatusRelay(relays, "r1"), findStatusRelay(relays, "r2")
	if registered == nil || registering == nil {
		t.Fatalf("status --json lists no r1 and r2 entries: %+v", relays)
	}
	if registered.Address != r.addr {
		t.Errorf("status --json: r1 address = %q, want %q", registered.Address, r.addr)
	}
	if registered.State != "registered" {
		t.Errorf("status --json: r1 state = %q, want registered", registered.State)
	}
	if registered.Detail == nil {
		t.Errorf("status --json: r1 has no detail member")
	}
	if registered.User == nil || *registered.User != "alice" {
		t.Errorf("status --json: r1 user = %v, want alice", registered.User)
	}
	if registered.Connections == nil || *registered.Connections < 0 {
		t.Errorf("status --json: r1 connections = %v, want a count", registered.Connections)
	}
	if registered.ConnectionLimit == nil || *registered.ConnectionLimit < 1 {
		t.Errorf("status --json: r1 connection_limit = %v, want a positive limit", registered.ConnectionLimit)
	}
	if registered.BytesSent == nil || *registered.BytesSent < 0 {
		t.Errorf("status --json: r1 bytes_sent = %v, want a byte count", registered.BytesSent)
	}
	if registered.Notice == nil {
		t.Errorf("status --json: r1 has no notice member")
	}
	if registering.State != "registering" {
		t.Errorf("status --json: r2 state = %q, want registering", registering.State)
	}
	if registering.Detail == nil || *registering.Detail == "" {
		t.Errorf("status --json: r2 detail = %v, want the reason it is not registered", registering.Detail)
	}

	secrets := []string{r.key, secondKey, relayusers.HashKey(r.key), relayusers.HashKey(secondKey)}
	for _, res := range []syscontainer.Result{otherJSON, rootJSON} {
		for _, secret := range secrets {
			if strings.Contains(res.Stdout, secret) {
				t.Errorf("status --json carries a relay API key or its hash")
			}
		}
	}
}

// relayStatusStartRelay starts a product relay as account peer on a free
// loopback port with the certificate it generates itself in self-signed mode,
// writes its configuration and users file, and returns the key issued to alice.
// extraConfig is merged into the relay configuration.
func relayStatusStartRelay(t *testing.T, extraConfig string) *relayStatusRelay {
	t.Helper()
	return relayStatusStartRelayAt(t, syscontainer.PeersBinary(), nil, extraConfig)
}

// relayStatusStartRelayAt starts a relay with an explicit binary and extra
// environment.
func relayStatusStartRelayAt(t *testing.T, exe string, env []string, extraConfig string) *relayStatusRelay {
	t.Helper()
	uid := syscontainer.AccountUID(t, "peer")
	home := "/home/peer"
	runtimeDir := filepath.Join("/tmp", "peers-"+strconv.FormatUint(uint64(uid), 10))
	level := relay.LevelUser
	if uid == 0 {
		level = relay.LevelSystem
	}
	paths := relay.PathsFor(level, home, runtimeDir)

	//tmp:allow the product's default runtime directory inside the container
	if err := os.MkdirAll(runtimeDir, 0o700); err != nil {
		t.Fatalf("creating %s: %v", runtimeDir, err)
	}
	relayStatusChown(t, "peer", runtimeDir)

	relayStatusWrite(t, "peer", paths.UsersFile, relayusers.Template(), 0o600)

	port := relayStatusFreePort(t)
	config := fmt.Sprintf("relay:\n  address: \"127.0.0.1:%s\"\n  listen: \"127.0.0.1:%s\"\n  tls: self_signed\n", port, port)
	config = harness.ConfigYAML(config, extraConfig)
	relayStatusWrite(t, "peer", paths.ConfigFile, []byte(config), 0o600)

	start, stop := relayStatusRelayProcess(t, exe, env)
	start()
	relayStatusWaitStatusRecord(t, paths.StatusFile)
	status, err := relayStatusRead(t, paths.StatusFile)
	if err != nil {
		t.Fatalf("reading the relay status record: %v", err)
	}
	if status.TLS != "self_signed" {
		t.Fatalf("the relay status record's tls = %q, want self_signed", status.TLS)
	}

	if res := syscontainer.RunAsProgram(t, "peer", nil, relayProgram, "user", "add", "alice"); res.ExitCode != 0 {
		t.Fatalf("peers-relay user add alice as peer: exit %d\n%s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	key := relayStatusIssueKey(t, "alice")
	relayStatusWaitAdopted(t, paths.StatusFile, 1, 1)
	return &relayStatusRelay{
		addr:  "127.0.0.1:" + port,
		tls:   status.TLS,
		key:   key,
		paths: paths,
		start: start,
		stop:  stop,
	}
}

// relayStatusRelayProcess returns start and stop for the relay process as
// account peer on the files the test wrote. exe is a build of the working tree,
// so it runs peers-relay run. The relay is stopped when the test ends.
func relayStatusRelayProcess(t *testing.T, exe string, env []string) (start func(), stop func()) {
	t.Helper()
	var stderr bytes.Buffer
	var current *exec.Cmd
	start = func() {
		cmd := syscontainer.CommandProgram("peer", env, exe, relayProgram, "run")
		cmd.Stdout = &stderr
		cmd.Stderr = &stderr
		if err := cmd.Start(); err != nil {
			t.Fatalf("starting the relay: %v", err)
		}
		current = cmd
	}
	stop = func() {
		if current == nil {
			return
		}
		_ = current.Process.Signal(syscall.SIGTERM)
		done := make(chan struct{})
		go func() { _ = current.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = current.Process.Kill()
			<-done
		}
		current = nil
		if t.Failed() && stderr.Len() > 0 {
			t.Logf("the relay's output:\n%s", strings.TrimSpace(stderr.String()))
		}
	}
	t.Cleanup(stop)
	return start, stop
}

// relayStatusWaitAdopted waits until the relay's status record reports the
// users and keys of the file it reloaded, so a Broker connecting afterwards
// authenticates against them.
func relayStatusWaitAdopted(t *testing.T, statusFile string, wantUsers, wantKeys int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the relay to adopt the users file", func() (bool, string) {
		status, err := relayStatusRead(t, statusFile)
		if err != nil {
			return false, err.Error()
		}
		return status.Users == wantUsers && status.Keys == wantKeys,
			fmt.Sprintf("users = %d, keys = %d", status.Users, status.Keys)
	})
}

// relayStatusRead reads the relay status record at path. When the test process
// owns the record it reads it through the product, which refuses a record
// owned by another account; a root test process reading a record the relay
// account owns reads the file directly.
func relayStatusRead(t *testing.T, path string) (relay.Status, error) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		return relay.Status{}, err
	}
	if st, ok := info.Sys().(*syscall.Stat_t); ok && int(st.Uid) == os.Geteuid() {
		return relay.ReadStatus(path)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return relay.Status{}, err
	}
	var status relay.Status
	if err := json.Unmarshal(data, &status); err != nil {
		return relay.Status{}, fmt.Errorf("decoding %s: %w", path, err)
	}
	return status, nil
}

// relayStatusWaitStatusRecord waits until the relay wrote its status record.
func relayStatusWaitStatusRecord(t *testing.T, statusFile string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the relay status record", func() (bool, string) {
		if _, err := os.Stat(statusFile); err != nil {
			return false, err.Error()
		}
		return true, ""
	})
}

// relayStatusIssueKey issues a key to user and returns it.
func relayStatusIssueKey(t *testing.T, account string) string {
	t.Helper()
	res := syscontainer.RunAsProgram(t, "peer", nil, relayProgram, "key", "issue", account)
	if res.ExitCode != 0 {
		t.Fatalf("peers-relay key issue %s: exit %d\n%s%s", account, res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, line := range strings.Split(res.Stdout, "\n") {
		if key := strings.TrimSpace(line); strings.HasPrefix(key, "prk_") {
			return key
		}
	}
	t.Fatalf("peers-relay key issue printed no key: %q", res.Stdout)
	return ""
}

// relayStatusFreePort reserves a free loopback port and returns it.
func relayStatusFreePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserving a free port: %v", err)
	}
	defer func() { _ = l.Close() }()
	_, port, err := net.SplitHostPort(l.Addr().String())
	if err != nil {
		t.Fatalf("splitting %s: %v", l.Addr(), err)
	}
	return port
}

// relayStatusDeadAddr returns a loopback address nobody listens on.
func relayStatusDeadAddr(t *testing.T) string {
	t.Helper()
	return "127.0.0.1:" + relayStatusFreePort(t)
}

// relayStatusWrite writes data to path as account with mode.
func relayStatusWrite(t *testing.T, account, path string, data []byte, mode os.FileMode) {
	t.Helper()
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	relayStatusChown(t, account, dir)
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	relayStatusChown(t, account, path)
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

// relayStatusChown makes account own path.
func relayStatusChown(t *testing.T, account, path string) {
	t.Helper()
	u, err := user.Lookup(account)
	if err != nil {
		t.Fatalf("looking up account %q: %v", account, err)
	}
	uid, err := strconv.Atoi(u.Uid)
	if err != nil {
		t.Fatalf("account %q has a non-numeric uid %q", account, u.Uid)
	}
	gid, err := strconv.Atoi(u.Gid)
	if err != nil {
		t.Fatalf("account %q has a non-numeric gid %q", account, u.Gid)
	}
	if err := os.Chown(path, uid, gid); err != nil {
		t.Fatalf("chown %s: %v", path, err)
	}
}

// relayStatusWaitRelayStates waits until the session's list_brokers shows each
// named relay in its state.
func relayStatusWaitRelayStates(t *testing.T, sess *syscontainer.Session, want map[string]string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "the relay states "+fmt.Sprint(want), func(deadline time.Time) (bool, string) {
		out, state := sysPollDecode[mcpserver.ListBrokersOut](t, deadline, sess, "list_brokers", nil)
		if state != "" {
			return false, state
		}
		got := map[string]string{}
		for _, item := range out.Relays {
			got[item.Name] = item.State
		}
		for name, state := range want {
			if got[name] != state {
				return false, fmt.Sprintf("relay %s is %q (states %v)", name, got[name], got)
			}
		}
		return true, ""
	})
}

// relayStatusTable returns the Relays block of a status output.
func relayStatusTable(output string) string {
	index := strings.Index(output, "Relays (")
	if index < 0 {
		return ""
	}
	block := output[index:]
	if end := strings.Index(block, "\n\n"); end >= 0 {
		block = block[:end]
	}
	return strings.TrimSpace(block)
}

// relayStatusWaitStatusTable waits until the account's service status output
// has a Relays block accepted by ok.
func relayStatusWaitStatusTable(t *testing.T, account string, ok func(string) bool) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the Relays table", func() (bool, string) {
		res := syscontainer.RunAsProgram(t, account, nil, brokerProgram, "status")
		if res.ExitCode != 0 {
			return false, fmt.Sprintf("status exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		table := relayStatusTable(res.Stdout)
		return ok(table), table
	})
}

// relayStatusHeaderValue returns the value of a status header line.
func relayStatusHeaderValue(t *testing.T, output, label string) string {
	t.Helper()
	for _, line := range strings.Split(output, "\n") {
		if value, ok := strings.CutPrefix(line, label); ok {
			return value
		}
	}
	t.Fatalf("the status output has no %q line:\n%s", label, output)
	return ""
}

// relayStatusAddressIn returns the shown address that names the relay, bare or
// wrapped in hostname(...).
func relayStatusAddressIn(t *testing.T, addresses []string, relayAddr string) string {
	t.Helper()
	prefix := "relay://" + relayAddr + "/"
	for _, address := range addresses {
		inner := address
		if open := strings.Index(address, "("); open >= 0 && strings.HasSuffix(address, ")") {
			inner = address[open+1 : len(address)-1]
		}
		if strings.HasPrefix(inner, prefix) {
			return address
		}
	}
	t.Fatalf("the shown addresses hold no relay address at %s: %v", relayAddr, addresses)
	return ""
}

// relayStatusWaitPeer waits until the session lists a peer and returns its
// alias.
func relayStatusWaitPeer(t *testing.T, sess *syscontainer.Session) string {
	t.Helper()
	var alias string
	harness.EventuallyPoll(t, harness.EventTimeout, "the peer link to connect", func(deadline time.Time) (bool, string) {
		out, state := sysPollDecode[mcpserver.ListBrokersOut](t, deadline, sess, "list_brokers", nil)
		if state != "" {
			return false, state
		}
		for _, broker := range out.Brokers {
			if broker.IsPeer && broker.LinkState == "established" {
				alias = broker.Alias
				return true, ""
			}
		}
		return false, "no established peer"
	})
	return alias
}

// relayStatusCard returns the card the session's list_brokers shows for alias.
func relayStatusCard(t *testing.T, sess *syscontainer.Session, alias string) mcpserver.BrokerOut {
	t.Helper()
	text, isError := sess.Call(t, "list_brokers", map[string]any{})
	if isError {
		t.Fatalf("list_brokers: %s", text)
	}
	var out mcpserver.ListBrokersOut
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatalf("decoding list_brokers: %v", err)
	}
	for _, broker := range out.Brokers {
		if broker.Alias == alias {
			return broker
		}
	}
	t.Fatalf("the Broker lists no card for %s", alias)
	return mcpserver.BrokerOut{}
}
