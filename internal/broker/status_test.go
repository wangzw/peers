package broker

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/user"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/runlog"
	"github.com/wangzw/peers/internal/testkit/fakesession"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/relay/relayproto"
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

func degradedTestBroker(t *testing.T) *Broker {
	t.Helper()
	b, err := New(Deps{
		Config: newFakeConfig(t.TempDir()),
		Topics: newFakeTopics(),
		Logger: runlog.NewLogger(io.Discard, new(slog.LevelVar)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(b.Stop)
	return b
}

// TestBrokerStatusAndListBrokersCarryDegraded checks that Status and
// ListBrokers return the local-only degraded state.
func TestBrokerStatusAndListBrokersCarryDegraded(t *testing.T) {
	b := degradedTestBroker(t)
	wantFP := fp(7)
	b.deps.Pairing = &fakePairing{fingerprint: wantFP}
	b.deps.Config.(*fakeConfig).setAdvertised([]config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "192.0.2.10:17443"},
	})
	state := &localpb.DegradedState{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
		Step:   "listen",
		Reason: "listen address :17443 is unavailable: address already in use",
		Fix:    "peers-broker config set broker.listen <free address>",
	}
	b.setDegraded(state)

	status, err := b.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if status.GetDegraded() == nil || status.GetDegraded().GetReason() != state.Reason {
		t.Errorf("Status.Degraded = %+v, want the local-only state", status.GetDegraded())
	}
	if status.GetDegraded().GetLevel() != localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY {
		t.Errorf("Status.Degraded.Level = %v", status.GetDegraded().GetLevel())
	}
	// Local-only degradation keeps the full header.
	if got := status.GetAlias(); got != "hostA" {
		t.Errorf("Status.Alias = %q, want hostA", got)
	}
	if got := status.GetFingerprint(); !bytes.Equal(got, wantFP[:]) {
		t.Errorf("Status.Fingerprint = %x, want %x", got, wantFP[:])
	}
	if addrs := status.GetAdvertisedAddresses(); len(addrs) != 1 || addrs[0].GetAddr() != "192.0.2.10:17443" {
		t.Errorf("Status.AdvertisedAddresses = %v, want the configuration list", addrs)
	}

	list, err := b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	if list.GetLocal() == nil || list.GetLocal().GetDegraded() == nil {
		t.Fatalf("ListBrokers.Local = %+v, want the local state", list.GetLocal())
	}
	if list.GetLocal().GetDegraded().GetReason() != state.Reason {
		t.Errorf("ListBrokers.Local.Degraded = %+v", list.GetLocal().GetDegraded())
	}
}

// TestBrokerNormalOmitsDegraded checks that Status and ListBrokers omit the
// degraded state on a normal Broker.
func TestBrokerNormalOmitsDegraded(t *testing.T) {
	b := degradedTestBroker(t)

	status, err := b.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if status.GetDegraded() != nil {
		t.Errorf("Status.Degraded = %+v, want nil", status.GetDegraded())
	}
	list, err := b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	if list.GetLocal() == nil {
		t.Fatal("ListBrokers.Local is nil on a normal Broker")
	}
	if list.GetLocal().GetDegraded() != nil {
		t.Errorf("ListBrokers.Local.Degraded = %+v, want nil", list.GetLocal().GetDegraded())
	}
}

// TestBrokerDiagnosticsStatusIsMinimal checks that diagnostics-only Status
// returns exactly the version, the fault and the effective alias.
func TestBrokerDiagnosticsStatusIsMinimal(t *testing.T) {
	b := degradedTestBroker(t)
	b.deps.Version = "1.2.3"
	b.setDegraded(&localpb.DegradedState{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY,
		Reason: "cannot read identity.key",
	})

	status, err := b.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	want := &localpb.StatusResponse{
		CurrentVersion: "1.2.3",
		Degraded:       status.GetDegraded(),
		Alias:          "hostA",
	}
	if !proto.Equal(status, want) {
		t.Errorf("diagnostics Status = %v, want only the version, fault and alias %v", status, want)
	}
}

func statusAccessAgents(t *testing.T, tb *testBroker) (mine, other AgentID) {
	t.Helper()
	mine = registerAgentAs(t, tb, nil, "mine").id
	other = registerAgentAs(t, tb, nil, "other").id

	tb.b.mu.Lock()
	tb.b.agents[mine].caller.UID = 1000
	tb.b.agents[other].caller.UID = 1001
	tb.b.mu.Unlock()

	return mine, other
}

// statusHeaderBroker returns a Broker with an alias, a fingerprint and two
// advertised addresses.
func statusHeaderBroker(t *testing.T) (*testBroker, [32]byte) {
	t.Helper()
	wantFP := fp(7)
	tb := newTestBroker(t, withPeers(&fakePairing{fingerprint: wantFP}, &fakePeerLinks{}))
	tb.cfg.setAdvertised([]config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "192.0.2.10:17443"},
		{Kind: config.AdvertisedKindDirect, Addr: "a.example:17443"},
	})
	return tb, wantFP
}

func assertStatusHeader(t *testing.T, resp *localpb.StatusResponse, wantFP [32]byte) {
	t.Helper()
	if got := resp.GetAlias(); got != "hostA" {
		t.Errorf("alias = %q, want hostA", got)
	}
	if got := resp.GetFingerprint(); !bytes.Equal(got, wantFP[:]) {
		t.Errorf("fingerprint = %x, want %x", got, wantFP[:])
	}
	addrs := resp.GetAdvertisedAddresses()
	if len(addrs) != 2 || addrs[0].GetAddr() != "192.0.2.10:17443" || addrs[1].GetAddr() != "a.example:17443" {
		t.Errorf("advertised addresses = %v, want the configuration list", addrs)
	}
}

// TestStatusWithoutReadAccess checks that Status without read permission returns
// only the caller's agents while the header stays complete.
func TestStatusWithoutReadAccess(t *testing.T) {
	tb, wantFP := statusHeaderBroker(t)
	mine, _ := statusAccessAgents(t, tb)

	ctx := withReadGranted(accessCallerContext(1000, "alice"), false)
	resp, err := tb.b.Status(ctx, &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if len(resp.Agents) != 1 || resp.Agents[0].AgentId != string(mine) {
		t.Fatalf("Status agents = %v, want only %s", resp.Agents, mine)
	}
	assertStatusHeader(t, resp, wantFP)

	grantedCtx := withReadGranted(accessCallerContext(1000, "alice"), true)
	granted, err := tb.b.Status(grantedCtx, &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status with read access: %v", err)
	}
	assertStatusHeader(t, granted, wantFP)
	if len(granted.GetAgents()) != 2 {
		t.Fatalf("Status with read access returned %d agents, want 2", len(granted.GetAgents()))
	}
}

// TestStatusWithoutCallerIdentity checks that Status returns no agents when the
// context carries no caller identity, rather than falling back to uid 0, while
// the header stays complete.
func TestStatusWithoutCallerIdentity(t *testing.T) {
	tb, wantFP := statusHeaderBroker(t)
	root, _ := statusRegisterAgent(t, tb, "root")

	tb.b.mu.Lock()
	tb.b.agents[root].caller.UID = 0
	tb.b.mu.Unlock()

	ctx := withReadGranted(context.Background(), false)
	resp, err := tb.b.Status(ctx, &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if len(resp.Agents) != 0 {
		t.Fatalf("Status returned %d agents without caller identity, want 0: %v", len(resp.Agents), resp.Agents)
	}
	assertStatusHeader(t, resp, wantFP)
}

// TestStatusConfigDigestNeedsReadAccess checks that Status reports the
// configuration digest only to a caller with read permission on the
// configuration file.
func TestStatusConfigDigestNeedsReadAccess(t *testing.T) {
	tb := newTestBroker(t)
	want := "sha256:" + strings.Repeat("ab", 32)
	tb.cfg.digest = want

	granted, err := tb.b.Status(withReadGranted(accessCallerContext(1000, "alice"), true), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status with read access: %v", err)
	}
	if got := granted.GetConfigDigest(); got != want {
		t.Errorf("config_digest with read access = %q, want %q", got, want)
	}

	denied, err := tb.b.Status(withReadGranted(accessCallerContext(1000, "alice"), false), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status without read access: %v", err)
	}
	if got := denied.GetConfigDigest(); got != "" {
		t.Errorf("config_digest without read access = %q, want empty", got)
	}
}

// TestStatusRelaysDigestNeedsReadAccess checks that Status reports the relays
// digest only to a caller with read permission on the configuration file, while
// the ignored relays section reaches every caller.
func TestStatusRelaysDigestNeedsReadAccess(t *testing.T) {
	tb := newTestBroker(t)
	digest := "sha256:" + strings.Repeat("ef", 32)
	const ignored = "/home/alice/.peers/config.yaml"
	tb.cfg.setDigests("sha256:"+strings.Repeat("ab", 32), digest, ignored)

	granted, err := tb.b.Status(withReadGranted(accessCallerContext(1000, "alice"), true), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status with read access: %v", err)
	}
	if got := granted.GetRelaysDigest(); got != digest {
		t.Errorf("relays_digest with read access = %q, want %q", got, digest)
	}
	if got := granted.GetIgnoredRelaysSection(); got != ignored {
		t.Errorf("ignored_relays_section with read access = %q, want %q", got, ignored)
	}

	denied, err := tb.b.Status(withReadGranted(accessCallerContext(1000, "alice"), false), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status without read access: %v", err)
	}
	if got := denied.GetRelaysDigest(); got != "" {
		t.Errorf("relays_digest without read access = %q, want empty", got)
	}
	if got := denied.GetIgnoredRelaysSection(); got != ignored {
		t.Errorf("ignored_relays_section without read access = %q, want %q", got, ignored)
	}
}

// TestStatusRelaysDigestEmptyInDiagnosticsOnly checks that a diagnostics-only
// Broker reports no relays digest but still names an ignored relays section.
func TestStatusRelaysDigestEmptyInDiagnosticsOnly(t *testing.T) {
	b := degradedTestBroker(t)
	const ignored = "/etc/peers/config.yaml"
	b.deps.Config.(*fakeConfig).setDigests("", "sha256:"+strings.Repeat("ef", 32), ignored)
	b.setDegraded(&localpb.DegradedState{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY,
		Reason: "cannot read identity.key",
	})

	resp, err := b.Status(withReadGranted(context.Background(), true), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if got := resp.GetRelaysDigest(); got != "" {
		t.Errorf("relays_digest in diagnostics only = %q, want empty", got)
	}
	if got := resp.GetIgnoredRelaysSection(); got != ignored {
		t.Errorf("ignored_relays_section in diagnostics only = %q, want %q", got, ignored)
	}
}

// TestStatusRelaysWithoutReadAccess checks that a caller without read
// permission gets the same relays as one with it.
func TestStatusRelaysWithoutReadAccess(t *testing.T) {
	states := []relayclient.Status{
		{
			Name:        "primary",
			Address:     "relay.example.net:17444",
			State:       relayclient.Registered,
			NextAttempt: time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC),
			Notice:      "a dial to this Broker was refused",
			Facts: &relayclient.RelayFacts{
				User:  "alice",
				KeyID: "k1",
				Limits: relayproto.MeLimits{
					RelayedConnections: 32,
				},
				Usage: relayproto.MeUsage{RelayedConnections: 1},
			},
		},
		{Name: "backup", Address: "relay2.example.net:17444", State: relayclient.Registering, Detail: "waiting for the relay"},
	}
	fake := &fakeRelayStates{states: states}
	tb := newTestBroker(t, func(d *Deps) { d.Relays = fake })
	statusAccessAgents(t, tb)

	without, err := tb.b.Status(withReadGranted(accessCallerContext(1000, "alice"), false), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status without read access: %v", err)
	}
	with, err := tb.b.Status(withReadGranted(accessCallerContext(1000, "alice"), true), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status with read access: %v", err)
	}
	if !proto.Equal(
		&localpb.StatusResponse{Relays: without.GetRelays()},
		&localpb.StatusResponse{Relays: with.GetRelays()},
	) {
		t.Fatalf("relays without read access = %v, with read access = %v", without.GetRelays(), with.GetRelays())
	}
	assertRelays(t, without.GetRelays(), states)
}

// TestStatusFileSecurityEventsReadAccess checks that a caller with read
// permission gets every account's count and one without gets its own, with
// all_accounts saying which.
func TestStatusFileSecurityEventsReadAccess(t *testing.T) {
	tb := newTestBroker(t)
	tb.useFileSecurity()
	tb.b.deps.Config.Audit(config.Event{Event: config.EventFileWriteRefused, Account: "alice"})
	tb.b.deps.Config.Audit(config.Event{Event: config.EventFileTokenRejected, Target: &config.TargetRef{Address: "a", Account: "bob"}})
	tb.b.deps.Config.Audit(config.Event{Event: config.EventFileTransferRefused, Detail: "invalid_argument"})

	granted, err := tb.b.Status(withReadGranted(accessCallerContext(1000, "alice"), true), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status with read access: %v", err)
	}
	events := granted.GetFileSecurityEvents()
	if events == nil || events.GetCount() != 3 || !events.GetAllAccounts() {
		t.Errorf("read-permitted caller = %+v, want count 3 over all accounts", events)
	}
	if want := tb.clock.Now(); events.GetSince().AsTime().After(want) {
		t.Errorf("since = %v, want the Broker's start %v", events.GetSince().AsTime(), want)
	}

	alice, err := tb.b.Status(withReadGranted(accessCallerContext(1000, "alice"), false), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status as alice: %v", err)
	}
	if got := alice.GetFileSecurityEvents(); got == nil || got.GetCount() != 1 || got.GetAllAccounts() {
		t.Errorf("alice = %+v, want count 1 without all_accounts", got)
	}

	bob, err := tb.b.Status(withReadGranted(accessCallerContext(1001, "bob"), false), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status as bob: %v", err)
	}
	if got := bob.GetFileSecurityEvents(); got == nil || got.GetCount() != 1 || got.GetAllAccounts() {
		t.Errorf("bob = %+v, want count 1 without all_accounts", got)
	}
}

// TestStatusFileSecurityEventsDropAfterADay checks that events older than 24
// hours drop out and since moves to the start of the window.
func TestStatusFileSecurityEventsDropAfterADay(t *testing.T) {
	tb := newTestBroker(t)
	tb.useFileSecurity()
	tb.b.deps.Config.Audit(config.Event{Event: config.EventFileWriteRefused, Account: "alice"})

	resp, err := tb.b.Status(withReadGranted(context.Background(), true), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if got := resp.GetFileSecurityEvents().GetCount(); got != 1 {
		t.Fatalf("count = %d, want 1", got)
	}

	tb.clock.Advance(25 * time.Hour)
	resp, err = tb.b.Status(withReadGranted(context.Background(), true), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status after a day: %v", err)
	}
	events := resp.GetFileSecurityEvents()
	if events.GetCount() != 0 {
		t.Errorf("count after 25 hours = %d, want 0", events.GetCount())
	}
	if want := windowSince(tb.clock.Now()); !events.GetSince().AsTime().Equal(want) {
		t.Errorf("since after 25 hours = %v, want the earliest kept minute %v", events.GetSince().AsTime(), want)
	}
}

// TestStatusFileSecurityEventsAbsentInDiagnosticsOnly checks that a
// diagnostics-only Status carries no file security count.
func TestStatusFileSecurityEventsAbsentInDiagnosticsOnly(t *testing.T) {
	tb := newTestBroker(t)
	tb.useFileSecurity()
	tb.b.setDegraded(&localpb.DegradedState{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY,
		Reason: "cannot read identity.key",
	})
	resp, err := tb.b.Status(withReadGranted(context.Background(), true), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if resp.GetFileSecurityEvents() != nil {
		t.Errorf("diagnostics-only Status carries %+v, want no count", resp.GetFileSecurityEvents())
	}
}

// TestStatusWithReadAccess checks that Status returns every account's agents
// and the full header when the caller has read permission.
func TestStatusWithReadAccess(t *testing.T) {
	tb, wantFP := statusHeaderBroker(t)
	mine, other := statusAccessAgents(t, tb)

	ctx := withReadGranted(accessCallerContext(1000, "alice"), true)
	resp, err := tb.b.Status(ctx, &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if len(resp.Agents) != 2 {
		t.Fatalf("Status returned %d agents, want 2: %v", len(resp.Agents), resp.Agents)
	}
	seen := map[string]bool{}
	for _, entry := range resp.Agents {
		seen[entry.AgentId] = true
	}
	if !seen[string(mine)] || !seen[string(other)] {
		t.Fatalf("Status agents = %v, want %s and %s", resp.Agents, mine, other)
	}
	assertStatusHeader(t, resp, wantFP)
}
