package broker

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"os/user"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/runlog"
	"github.com/wangzw/peers/internal/testkit/fakesession"
)

// statusRegisterAgent registers a fake session through RegisterAgent and
// returns its agent id, for a test that needs one agent's identity.
func statusRegisterAgent(t *testing.T, tb *testBroker, name string) (AgentID, *fakesession.Fake) {
	t.Helper()
	fake := fakesession.New(t, fakesession.Options{Name: name})
	agent := registerAgentAs(t, tb, nil, name, withStableID(fake.SocketPath()), withInboxSocket(fake.SocketPath()))
	return agent.id, fake
}

func statusCurrentUsername(t *testing.T) string {
	t.Helper()
	uid := strconv.Itoa(os.Geteuid())
	u, err := user.LookupId(uid)
	if err != nil {
		return uid
	}
	return u.Username
}

// TestStatusConfigDigestEmptyInDiagnosticsOnly checks that a diagnostics-only
// Broker reports no configuration digest even when a loaded configuration has
// one.
func TestStatusConfigDigestEmptyInDiagnosticsOnly(t *testing.T) {
	b := degradedTestBroker(t)
	b.deps.Config.(*fakeConfig).digest = "sha256:" + strings.Repeat("cd", 32)
	b.setDegraded(&localpb.DegradedState{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY,
		Reason: "cannot read identity.key",
	})

	resp, err := b.Status(withReadGranted(context.Background(), true), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if got := resp.GetConfigDigest(); got != "" {
		t.Errorf("config_digest in diagnostics only = %q, want empty", got)
	}
}

// TestStatusListsAgentsAndTopics checks that Status lists each agent with its
// account and topics.
func TestStatusListsAgentsAndTopics(t *testing.T) {
	tb := newTestBroker(t)
	alpha := registerAgentAs(t, tb, nil, "alpha", withStatus(localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED))
	beta := registerAgentAs(t, tb, nil, "beta", withStatus(localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED))
	if err := tb.topics.Join(alpha.id, "t1"); err != nil {
		t.Fatalf("Join(alpha, t1): %v", err)
	}
	if err := tb.topics.Join(beta.id, "t2"); err != nil {
		t.Fatalf("Join(beta, t2): %v", err)
	}

	resp, err := tb.client.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if len(resp.Agents) != 2 {
		t.Fatalf("Status returned %d agents, want 2: %v", len(resp.Agents), resp.Agents)
	}

	byAddress := make(map[string]*localpb.AgentStatusEntry, len(resp.Agents))
	for _, entry := range resp.Agents {
		byAddress[entry.Address] = entry
	}
	account := statusCurrentUsername(t)
	for address, wantTopic := range map[string]string{
		"alpha@hostA": "t1",
		"beta@hostA":  "t2",
	} {
		entry, ok := byAddress[address]
		if !ok {
			t.Fatalf("Status has no entry for %q: %v", address, resp.Agents)
		}
		if len(entry.Topics) != 1 || entry.Topics[0] != wantTopic {
			t.Errorf("%s topics = %v, want [%s]", address, entry.Topics, wantTopic)
		}
		if entry.Account != account {
			t.Errorf("%s account = %q, want %q", address, entry.Account, account)
		}
		if entry.Status != localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED {
			t.Errorf("%s status = %v, want unspecified", address, entry.Status)
		}
	}
}

// TestStatusCarriesOwnHeader checks that Status reports this Broker's effective
// alias, identity fingerprint and advertised addresses in order.
func TestStatusCarriesOwnHeader(t *testing.T) {
	wantFP := fp(7)
	p := &fakePairing{fingerprint: wantFP}
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))
	tb.cfg.setValue("broker.alias", config.Value{Kind: config.KindString, String: "labA"})
	tb.cfg.setAdvertised([]config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "192.0.2.10:17443"},
		{Kind: config.AdvertisedKindDirect, Addr: "a.example:17443"},
	})

	resp, err := tb.client.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if got := resp.GetAlias(); got != "labA" {
		t.Errorf("alias = %q, want labA", got)
	}
	if got := resp.GetFingerprint(); !bytes.Equal(got, wantFP[:]) {
		t.Errorf("fingerprint = %x, want %x", got, wantFP[:])
	}
	addrs := resp.GetAdvertisedAddresses()
	if len(addrs) != 2 {
		t.Fatalf("advertised addresses = %v, want two", addrs)
	}
	if addrs[0].GetAddr() != "192.0.2.10:17443" || addrs[1].GetAddr() != "a.example:17443" {
		t.Errorf("advertised addresses = %v, want the configuration order", addrs)
	}
}

// TestStatusOmitsOtherBrokers checks that a peer and a non-peer card leave no
// alias or fingerprint in the Status reply.
func TestStatusOmitsOtherBrokers(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{
		{Fingerprint: fp(2), Alias: "hostB", Role: pairing.RoleDialer},
	}}
	catalog := &fakeCatalog{nonPeers: []*localpb.BrokerInfo{
		{Alias: "hostD", Fingerprint: fingerprintBytes(4)},
	}}
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}), func(d *Deps) { d.Catalog = catalog })

	resp, err := tb.client.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	raw, err := proto.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal Status: %v", err)
	}
	for _, alias := range []string{"hostB", "hostD"} {
		if bytes.Contains(raw, []byte(alias)) {
			t.Errorf("Status reply contains the other Broker's alias %q", alias)
		}
	}
	for _, fingerprint := range [][]byte{fingerprintBytes(2), fingerprintBytes(4)} {
		if bytes.Contains(raw, fingerprint) {
			t.Errorf("Status reply contains the other Broker's fingerprint %x", fingerprint)
		}
	}
}

// TestStatusListsAllAgents checks that Status does not filter agents by account
// before the permission interceptor decides.
func TestStatusListsAllAgents(t *testing.T) {
	tb := newTestBroker(t)
	mine := registerAgentAs(t, tb, nil, "mine")
	other := registerAgentAs(t, tb, nil, "other")

	tb.b.mu.Lock()
	tb.b.agents[other.id].caller.UID = 4242
	tb.b.mu.Unlock()

	resp, err := tb.client.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if len(resp.Agents) != 2 {
		t.Fatalf("Status returned %d agents, want both accounts' agents: %v", len(resp.Agents), resp.Agents)
	}
	seen := map[string]bool{}
	for _, entry := range resp.Agents {
		seen[entry.AgentId] = true
	}
	if !seen[string(mine.id)] || !seen[string(other.id)] {
		t.Fatalf("Status agents = %v, want IDs %s and %s", resp.Agents, mine.id, other.id)
	}
}

// TestStatusReportsOffline checks that Status carries the current
// broker.offline value.
func TestStatusReportsOffline(t *testing.T) {
	tb := newTestBroker(t)

	resp, err := tb.client.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if resp.GetOffline() {
		t.Fatal("Status reports offline while broker.offline is false")
	}

	tb.cfg.setValue("broker.offline", config.Value{Kind: config.KindBool, Bool: true})
	resp, err = tb.client.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status after going offline: %v", err)
	}
	if !resp.GetOffline() {
		t.Fatal("Status does not report offline while broker.offline is true")
	}
}

// TestBrokerOfflineLogsFailedRead checks that a failed broker.offline read is
// logged and still answers online.
func TestBrokerOfflineLogsFailedRead(t *testing.T) {
	c := newWireConfig(t)
	c.fail("broker.offline", errors.New("read failed"))
	var buf bytes.Buffer
	b := &Broker{deps: Deps{Config: c}, log: runlog.NewLogger(&buf, new(slog.LevelVar))}

	if b.offline() {
		t.Fatal("offline() reports true after a failed read")
	}
	logged := buf.String()
	if !strings.Contains(logged, evConfigRead) || !strings.Contains(logged, "broker.offline") {
		t.Fatalf("log %q does not record the failed read of broker.offline", logged)
	}
}

// TestStatusDiagnosticsOnlySkipsRelays checks that the diagnostics-only branch
// returns no relays and never asks the relay client for its states.
func TestStatusDiagnosticsOnlySkipsRelays(t *testing.T) {
	fake := &fakeRelayStates{states: []relayclient.Status{{
		Name:    "primary",
		Address: "relay.example.net:17444",
		State:   relayclient.Registered,
	}}}
	tb := newTestBroker(t, func(d *Deps) { d.Relays = fake })
	wantKeys := []string{"relays.home.fingerprint", "relays.office.fingerprint"}
	tb.cfg.setObsoleteKeys(wantKeys...)
	tb.b.setDegraded(&localpb.DegradedState{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY,
		Reason: "the data directory is unavailable",
	})

	resp, err := tb.b.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if got := resp.GetRelays(); len(got) != 0 {
		t.Fatalf("Status diagnostics-only relays = %v, want none", got)
	}
	gotKeys := resp.GetObsoleteKeys()
	if len(gotKeys) != len(wantKeys) {
		t.Fatalf("Status diagnostics-only obsolete_keys = %v, want %v", gotKeys, wantKeys)
	}
	for i := range wantKeys {
		if gotKeys[i] != wantKeys[i] {
			t.Errorf("obsolete_keys[%d] = %q, want %q", i, gotKeys[i], wantKeys[i])
		}
	}
	if fake.calls != 0 {
		t.Fatalf("States calls = %d, want none in diagnostics only", fake.calls)
	}
}

// TestStatusAdvertisedAddressesWithRelay checks that Status carries a direct
// and a relay item of the advertised address list in order and unchanged.
func TestStatusAdvertisedAddressesWithRelay(t *testing.T) {
	tb := newTestBroker(t)
	tb.cfg.setAdvertised([]config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "192.0.2.10:17443"},
		{Kind: config.AdvertisedKindRelay, Addr: "relay://relay.example.net:17444/zz"},
	})

	resp, err := tb.b.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	addrs := resp.GetAdvertisedAddresses()
	if len(addrs) != 2 {
		t.Fatalf("advertised addresses = %v, want two", addrs)
	}
	if addrs[0].GetKind() != config.AdvertisedKindDirect || addrs[0].GetAddr() != "192.0.2.10:17443" {
		t.Errorf("address 0 = %v, want the direct item", addrs[0])
	}
	if addrs[1].GetKind() != config.AdvertisedKindRelay || addrs[1].GetAddr() != "relay://relay.example.net:17444/zz" {
		t.Errorf("address 1 = %v, want the relay item unchanged", addrs[1])
	}
}

// TestStatusNeedsNoAgent checks that Status answers on a Broker with no
// registration.
func TestStatusNeedsNoAgent(t *testing.T) {
	tb := newTestBroker(t)

	resp, err := tb.client.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status without any registration: %v", err)
	}
	if len(resp.Agents) != 0 {
		t.Fatalf("Status returned agents on an empty Broker: %v", resp.Agents)
	}
	if got := resp.GetAlias(); got != "hostA" {
		t.Errorf("alias = %q, want the effective hostA", got)
	}
}

// TestStatusCarriesObsoleteKeys checks that Status reports the configuration's
// obsolete relay keys in order and that ListBrokers carries none of them.
func TestStatusCarriesObsoleteKeys(t *testing.T) {
	tb := newTestBroker(t)
	want := []string{"relays.home.fingerprint", "relays.office.fingerprint"}
	tb.cfg.setObsoleteKeys(want...)

	resp, err := tb.client.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	got := resp.GetObsoleteKeys()
	if len(got) != len(want) {
		t.Fatalf("Status obsolete_keys = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("Status obsolete_keys[%d] = %q, want %q", i, got[i], want[i])
		}
	}

	brokers, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	wire, err := proto.Marshal(brokers)
	if err != nil {
		t.Fatalf("marshal ListBrokersResponse: %v", err)
	}
	for _, key := range want {
		if bytes.Contains(wire, []byte(key)) {
			t.Errorf("ListBrokersResponse carries the obsolete key %q", key)
		}
	}
}
