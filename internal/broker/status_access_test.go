package broker

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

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
