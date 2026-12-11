package broker

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

func disconnectTestPeer(f pairing.Fingerprint, alias string) pairing.Peer {
	return pairing.Peer{Fingerprint: f, Alias: alias, Role: pairing.RoleDialer}
}

func disconnectPairingCalls(p *fakePairing) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.calls...)
}

func disconnectLinkCalls(l *fakePeerLinks) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.calls...)
}

func disconnectHasCall(calls []string, want string) bool {
	for _, call := range calls {
		if call == want {
			return true
		}
	}
	return false
}

// TestDisconnectByAlias checks that Disconnect by alias unpairs the peer.
func TestDisconnectByAlias(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{disconnectTestPeer(fp(2), "hostB")}}
	l := &fakePeerLinks{}
	tb := newTestBroker(t, withPeers(p, l))

	if _, err := tb.client.Disconnect(context.Background(), &localpb.DisconnectRequest{Broker: "hostB"}); err != nil {
		t.Fatalf("Disconnect: %v", err)
	}
	if !disconnectHasCall(disconnectPairingCalls(p), "Unpair") {
		t.Fatalf("pairing calls = %v, want Unpair", disconnectPairingCalls(p))
	}
	if p.IsPeer(fp(2)) {
		t.Fatal("peer is still paired after Disconnect")
	}
}

// TestDisconnectByFingerprint checks that a full fingerprint identifies the peer
// without its alias.
func TestDisconnectByFingerprint(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{disconnectTestPeer(fp(2), "hostB")}}
	l := &fakePeerLinks{}
	tb := newTestBroker(t, withPeers(p, l))

	ref := strings.ToUpper(fp(2).String())
	if _, err := tb.client.Disconnect(context.Background(), &localpb.DisconnectRequest{Broker: ref}); err != nil {
		t.Fatalf("Disconnect(%q): %v", ref, err)
	}
	if p.IsPeer(fp(2)) {
		t.Fatal("peer is still paired after Disconnect by fingerprint")
	}
}

// TestDisconnectUnknown checks that an unknown alias, fingerprint, prefix or
// non-hex value returns not_found without unpairing.
func TestDisconnectUnknown(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{disconnectTestPeer(fp(2), "hostB")}}
	l := &fakePeerLinks{}
	tb := newTestBroker(t, withPeers(p, l))

	refs := []string{
		"hostZ",                 // no such alias
		fp(9).String(),          // full fingerprint, not a peer
		"0202",                  // a prefix of an existing peer's fingerprint
		strings.Repeat("z", 64), // 64 characters that are not hex
	}
	for _, ref := range refs {
		_, err := tb.client.Disconnect(context.Background(), &localpb.DisconnectRequest{Broker: ref})
		detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_NOT_FOUND)
		if !strings.Contains(detail.GetMessage(), "no peer Broker has the alias or fingerprint") {
			t.Fatalf("Disconnect(%q) message = %q, want the unknown-reference message", ref, detail.GetMessage())
		}
		if strings.Contains(detail.GetMessage(), "list_brokers") {
			t.Fatalf("Disconnect(%q) message = %q, want no MCP tool name", ref, detail.GetMessage())
		}
	}
	if disconnectHasCall(disconnectPairingCalls(p), "Unpair") {
		t.Fatalf("pairing calls = %v, want no Unpair for unknown references", disconnectPairingCalls(p))
	}
}

// TestDisconnectEmpty checks that an empty broker reference returns
// invalid_argument.
func TestDisconnectEmpty(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{disconnectTestPeer(fp(2), "hostB")}}
	l := &fakePeerLinks{}
	tb := newTestBroker(t, withPeers(p, l))

	_, err := tb.client.Disconnect(context.Background(), &localpb.DisconnectRequest{})
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
	if !strings.Contains(detail.GetMessage(), "broker is required") {
		t.Fatalf("message = %q, want a required-argument explanation", detail.GetMessage())
	}
}

// TestDisconnectDoesNotDropDirectly checks that the handler leaves link closing
// to pairing and never drops the link itself.
func TestDisconnectDoesNotDropDirectly(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{disconnectTestPeer(fp(2), "hostB")}}
	l := &fakePeerLinks{}
	tb := newTestBroker(t, withPeers(p, l))

	if _, err := tb.client.Disconnect(context.Background(), &localpb.DisconnectRequest{Broker: "hostB"}); err != nil {
		t.Fatalf("Disconnect: %v", err)
	}
	for _, call := range disconnectLinkCalls(l) {
		if strings.HasPrefix(call, "Drop ") {
			t.Fatalf("link calls = %v, want no direct Drop", disconnectLinkCalls(l))
		}
	}
}

// TestDisconnectAuditsAliasBeforeRemoval checks that the unpaired record names
// the peer by its alias from before removal.
func TestDisconnectAuditsAliasBeforeRemoval(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{
		{Fingerprint: fp(2), Alias: "hostB", Role: pairing.RoleDialer},
	}}
	l := &fakePeerLinks{}
	tb := newTestBroker(t, withPeers(p, l))
	id, _, uniqueAddress := auditRegister(t, tb, "api-worker")

	if _, err := tb.client.Disconnect(context.Background(), &localpb.DisconnectRequest{Broker: "hostB", AgentId: id}); err != nil {
		t.Fatalf("Disconnect: %v", err)
	}

	events := auditsOf(tb.cfg, config.EventUnpaired)
	if len(events) != 1 {
		t.Fatalf("unpaired audit events = %d, want 1", len(events))
	}
	e := events[0]
	if e.Peer == nil {
		t.Fatal("Peer = nil, want the removed peer's reference")
	}
	if e.Peer.Fingerprint != fp(2) {
		t.Fatalf("Peer.Fingerprint = %v, want %v", e.Peer.Fingerprint, fp(2))
	}
	if e.Peer.Alias != "hostB" {
		t.Fatalf("Peer.Alias = %q, want the alias before removal %q", e.Peer.Alias, "hostB")
	}
	if e.Actor != uniqueAddress {
		t.Fatalf("Actor = %q, want the registered agent unique address %q", e.Actor, uniqueAddress)
	}
	if want := usernameFor(uint32(os.Geteuid())); e.Account != want {
		t.Fatalf("Account = %q, want %q", e.Account, want)
	}
}

// TestDisconnectUnpairErrorNotAudited checks that a failed Unpair returns
// internal and writes no unpaired record.
func TestDisconnectUnpairErrorNotAudited(t *testing.T) {
	p := &fakePairing{
		peers:     []pairing.Peer{disconnectTestPeer(fp(2), "hostB")},
		unpairErr: pairing.ErrStore,
	}
	l := &fakePeerLinks{}
	tb := newTestBroker(t, withPeers(p, l))

	_, err := tb.client.Disconnect(context.Background(), &localpb.DisconnectRequest{Broker: "hostB"})
	wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INTERNAL)
	if events := auditsOf(tb.cfg, config.EventUnpaired); len(events) != 0 {
		t.Fatalf("unpaired audit events = %d, want 0 after a failed Unpair", len(events))
	}
}

// TestDisconnectBadAgentNoSideEffect checks that an unknown agent id returns
// not_registered before any pairing call or audit.
func TestDisconnectBadAgentNoSideEffect(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{disconnectTestPeer(fp(2), "hostB")}}
	l := &fakePeerLinks{}
	tb := newTestBroker(t, withPeers(p, l))

	_, err := tb.client.Disconnect(context.Background(), &localpb.DisconnectRequest{Broker: "hostB", AgentId: "nope"})
	wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)
	if calls := disconnectPairingCalls(p); len(calls) != 0 {
		t.Fatalf("pairing calls = %v, want none before the actor is known", calls)
	}
	if events := auditsOf(tb.cfg, config.EventUnpaired); len(events) != 0 {
		t.Fatalf("unpaired audit events = %d, want 0", len(events))
	}
}

// resolveTestBroker builds a Broker whose pairing reports the given peers and
// whose own identity is selfFP.
func resolveTestBroker(t *testing.T, selfFP pairing.Fingerprint, selfAlias string, peers ...pairing.Peer) *Broker {
	t.Helper()
	cfg := newFakeConfig(t.TempDir())
	cfg.setValue("broker.alias", stringValue(selfAlias))
	return &Broker{deps: Deps{
		Config:  cfg,
		Pairing: &fingerprintPairing{fakePairing: &fakePairing{peers: peers}, fingerprint: selfFP},
	}}
}

// TestResolvePeerRef covers alias, prefix and fingerprint forms, the self
// exclusion and the ambiguity of an alias two peers report.
func TestResolvePeerRef(t *testing.T) {
	// Fingerprints whose hex contains letters, so upper-casing the input changes
	// it and a missing case-insensitive prefix comparison is caught.
	selfFP := fp(0x1a)
	peerB := fp(0xab)
	b := resolveTestBroker(t, selfFP, "self",
		disconnectTestPeer(peerB, "hostB"),
		disconnectTestPeer(fp(0xcd), "dup"),
		disconnectTestPeer(fp(0xef), "dup"))

	tests := []struct {
		name     string
		ref      string
		want     pairing.Fingerprint
		wantCode localpb.ErrorCode
		wantText string
	}{
		{name: "alias", ref: "hostB", want: peerB},
		{name: "lower full fingerprint", ref: peerB.String(), want: peerB},
		{name: "upper full fingerprint", ref: strings.ToUpper(peerB.String()), want: peerB},
		{name: "upper prefix", ref: strings.ToUpper(peerB.String()[:8]), want: peerB},
		{name: "empty", ref: "", wantCode: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, wantText: "broker is required"},
		{name: "unknown alias", ref: "hostZ", wantCode: localpb.ErrorCode_ERROR_CODE_NOT_FOUND},
		{name: "unknown fingerprint", ref: fp(0x9a).String(), wantCode: localpb.ErrorCode_ERROR_CODE_NOT_FOUND},
		{name: "short prefix", ref: "0a0a", wantCode: localpb.ErrorCode_ERROR_CODE_NOT_FOUND},
		{name: "64 non-hex", ref: strings.Repeat("z", 64), wantCode: localpb.ErrorCode_ERROR_CODE_NOT_FOUND},
		{name: "own alias", ref: "self", wantCode: localpb.ErrorCode_ERROR_CODE_NOT_FOUND},
		{name: "own prefix", ref: strings.ToUpper(selfFP.String()[:8]), wantCode: localpb.ErrorCode_ERROR_CODE_NOT_FOUND},
		{name: "ambiguous alias", ref: "dup", wantCode: localpb.ErrorCode_ERROR_CODE_AMBIGUOUS},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := b.resolvePeerRef(tt.ref)
			if tt.wantCode != localpb.ErrorCode_ERROR_CODE_UNSPECIFIED {
				if err == nil {
					t.Fatalf("resolvePeerRef(%q) = %v, want code %v", tt.ref, got, tt.wantCode)
				}
				if err.Code != tt.wantCode {
					t.Fatalf("resolvePeerRef(%q) code = %v, want %v", tt.ref, err.Code, tt.wantCode)
				}
				if tt.wantText != "" && !strings.Contains(err.Message, tt.wantText) {
					t.Fatalf("resolvePeerRef(%q) message = %q, want %q", tt.ref, err.Message, tt.wantText)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolvePeerRef(%q): %v", tt.ref, err)
			}
			if got != tt.want {
				t.Fatalf("resolvePeerRef(%q) = %v, want %v", tt.ref, got, tt.want)
			}
		})
	}

	// This Broker's own alias equal to the only peer's alias resolves to that
	// peer: the self entry is excluded before the match count.
	t.Run("own alias equal to the only peer's alias", func(t *testing.T) {
		own := resolveTestBroker(t, selfFP, "hostB", disconnectTestPeer(peerB, "hostB"))
		got, err := own.resolvePeerRef("hostB")
		if err != nil {
			t.Fatalf("resolvePeerRef(hostB): %v", err)
		}
		if got != peerB {
			t.Fatalf("resolvePeerRef(hostB) = %v, want %v", got, peerB)
		}
	})
}

// TestDisconnectAmbiguous checks that an alias two peers report is refused with
// both labels and neither peer is unpaired.
func TestDisconnectAmbiguous(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{
		disconnectTestPeer(fp(3), "dup"),
		disconnectTestPeer(fp(4), "dup"),
	}}
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

	_, err := tb.client.Disconnect(context.Background(), &localpb.DisconnectRequest{Broker: "dup"})
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_AMBIGUOUS)
	for _, want := range []string{"dup (" + fp(3).String() + ")", "dup (" + fp(4).String() + ")"} {
		if !strings.Contains(detail.GetMessage(), want) {
			t.Fatalf("message = %q, want it to name %q", detail.GetMessage(), want)
		}
	}
	if !p.IsPeer(fp(3)) || !p.IsPeer(fp(4)) {
		t.Fatal("an ambiguous disconnect unpaired a peer")
	}
}

// TestDisconnectRecordsReachability checks that a successful Disconnect tells
// the reachability tracker the peer was unpaired.
func TestDisconnectRecordsReachability(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{disconnectTestPeer(fp(2), "hostB")}}
	r := newFakeReachabilityOps()
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}), func(d *Deps) { d.Reachability = r })

	if _, err := tb.client.Disconnect(context.Background(), &localpb.DisconnectRequest{Broker: "hostB"}); err != nil {
		t.Fatalf("Disconnect: %v", err)
	}
	if got := r.Unpaired(); len(got) != 1 || got[0] != fp(2) {
		t.Fatalf("unpaired = %v, want %v once", got, fp(2))
	}
}

// TestDisconnectUnpairErrorDoesNotRecordReachability checks that a failed
// Unpair tells the reachability tracker nothing.
func TestDisconnectUnpairErrorDoesNotRecordReachability(t *testing.T) {
	p := &fakePairing{
		peers:     []pairing.Peer{disconnectTestPeer(fp(2), "hostB")},
		unpairErr: pairing.ErrStore,
	}
	r := newFakeReachabilityOps()
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}), func(d *Deps) { d.Reachability = r })

	if _, err := tb.client.Disconnect(context.Background(), &localpb.DisconnectRequest{Broker: "hostB"}); err == nil {
		t.Fatal("Disconnect succeeded, want an error")
	}
	if got := r.Unpaired(); len(got) != 0 {
		t.Fatalf("unpaired = %v, want none", got)
	}
}

// TestDisconnectForgetsInboundBuckets checks that unpairing a peer clears its
// inbound quota.
func TestDisconnectForgetsInboundBuckets(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{disconnectTestPeer(fp(2), "hostB")}}
	l := &fakePeerLinks{}
	tb := newTestBroker(t, withPeers(p, l))
	d := newDelivery(deliveryDeps{})
	tb.b.deps.Delivery = d

	for i := 0; i < inboundLimitBurst; i++ {
		if ok, _ := d.inbound.take(fp(2), "target"); !ok {
			t.Fatalf("take %d failed, want a full burst", i)
		}
	}
	if ok, _ := d.inbound.take(fp(2), "target"); ok {
		t.Fatal("take after the burst succeeded, want a refusal")
	}

	if _, err := tb.client.Disconnect(context.Background(), &localpb.DisconnectRequest{Broker: "hostB"}); err != nil {
		t.Fatalf("Disconnect: %v", err)
	}
	if ok, _ := d.inbound.take(fp(2), "target"); !ok {
		t.Fatal("unpairing the peer did not forget its buckets")
	}
}
