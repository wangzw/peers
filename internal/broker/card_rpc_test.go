package broker

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory"
	"github.com/wangzw/peers/internal/directory/directorypb"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// cardTestIdentity is a directory.Identity backed by an Ed25519 key generated
// from a seed.
type cardTestIdentity struct {
	priv ed25519.PrivateKey
	pub  ed25519.PublicKey
	fp   directory.Fingerprint
}

var _ directory.Identity = (*cardTestIdentity)(nil)

func newCardTestIdentity(t *testing.T, seed byte) *cardTestIdentity {
	t.Helper()
	var s [ed25519.SeedSize]byte
	for i := range s {
		s[i] = seed
	}
	priv := ed25519.NewKeyFromSeed(s[:])
	pub := priv.Public().(ed25519.PublicKey)
	return &cardTestIdentity{
		priv: priv,
		pub:  pub,
		fp:   pairing.FingerprintOf(pub),
	}
}

func (id *cardTestIdentity) Fingerprint() directory.Fingerprint { return id.fp }

func (id *cardTestIdentity) PublicKey() []byte { return append([]byte(nil), id.pub...) }

func (id *cardTestIdentity) Sign(data []byte) []byte { return ed25519.Sign(id.priv, data) }

func cardTestRelayAddress(t *testing.T, relay string, seed byte) string {
	t.Helper()
	id, err := relayaddr.ID(relay, [32]byte{seed})
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	return relayaddr.Format(relay, id)
}

func callExportCard(t *testing.T, tb *testBroker) (*localpb.ExportCardResponse, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	return tb.client.ExportCard(ctx, &localpb.ExportCardRequest{})
}

// TestExportCardReturnsSignedCard checks that ExportCard returns the card text,
// fingerprint, alias and advertised addresses, and that ParseCard verifies the
// card to this Broker's identity, alias and addresses.
func TestExportCardReturnsSignedCard(t *testing.T) {
	id := newCardTestIdentity(t, 7)
	relay := cardTestRelayAddress(t, "relay.example:17443", 1)
	addrs := []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"},
		{Kind: config.AdvertisedKindRelay, Addr: relay},
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.5:17443"},
	}
	tb := newTestBroker(t, func(d *Deps) { d.DirectoryIdentity = id })
	tb.cfg.setAdvertised(addrs)

	resp, err := callExportCard(t, tb)
	if err != nil {
		t.Fatalf("ExportCard: %v", err)
	}
	if !strings.HasPrefix(resp.GetCard(), "pcard1.") {
		t.Errorf("Card = %q, want a pcard1. card", resp.GetCard())
	}
	if got, want := resp.GetFingerprint(), id.Fingerprint().String(); got != want {
		t.Errorf("Fingerprint = %q, want %q", got, want)
	}
	if got, want := resp.GetAlias(), "hostA"; got != want {
		t.Errorf("Alias = %q, want %q", got, want)
	}
	if got, want := len(resp.GetAddresses()), len(addrs); got != want {
		t.Fatalf("Addresses = %d, want %d", got, want)
	}
	for i, want := range addrs {
		got := resp.GetAddresses()[i]
		if got.GetKind() != want.Kind || got.GetAddr() != want.Addr {
			t.Errorf("Addresses[%d] = %v %q, want %v %q", i, got.GetKind(), got.GetAddr(), want.Kind, want.Addr)
		}
	}

	info, err := directory.ParseCard(resp.GetCard())
	if err != nil {
		t.Fatalf("ParseCard(returned card): %v", err)
	}
	if info.Fingerprint != id.Fingerprint() {
		t.Errorf("parsed Fingerprint = %v, want %v", info.Fingerprint, id.Fingerprint())
	}
	if !bytes.Equal(info.PublicKey, id.PublicKey()) {
		t.Errorf("parsed PublicKey = %x, want %x", info.PublicKey, id.PublicKey())
	}
	if info.Alias != "hostA" {
		t.Errorf("parsed Alias = %q, want hostA", info.Alias)
	}
	if !reflect.DeepEqual(info.Addresses, addrs) {
		t.Errorf("parsed Addresses = %v, want %v", info.Addresses, addrs)
	}
}

// TestExportCardUsesCurrentAlias checks that the card carries the effective
// broker.alias at the time of the call.
func TestExportCardUsesCurrentAlias(t *testing.T) {
	id := newCardTestIdentity(t, 8)
	tb := newTestBroker(t, func(d *Deps) { d.DirectoryIdentity = id })
	tb.cfg.setValue("broker.alias", config.Value{Kind: config.KindString, String: "renamed"})

	resp, err := callExportCard(t, tb)
	if err != nil {
		t.Fatalf("ExportCard: %v", err)
	}
	if got := resp.GetAlias(); got != "renamed" {
		t.Fatalf("Alias = %q, want renamed", got)
	}
	info, err := directory.ParseCard(resp.GetCard())
	if err != nil {
		t.Fatalf("ParseCard: %v", err)
	}
	if info.Alias != "renamed" {
		t.Errorf("parsed Alias = %q, want renamed", info.Alias)
	}
}

// TestExportCardCutsAddressListToTheCaps checks that an advertised list over the
// caps is cut the same way the signed card is cut.
func TestExportCardCutsAddressListToTheCaps(t *testing.T) {
	id := newCardTestIdentity(t, 9)
	var addrs []config.AdvertisedAddr
	for i := 0; i < config.MaxDirectAdvertised+1; i++ {
		addrs = append(addrs, config.AdvertisedAddr{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"})
	}
	for i := 0; i < config.MaxRelayAdvertised+1; i++ {
		addrs = append(addrs, config.AdvertisedAddr{
			Kind: config.AdvertisedKindRelay,
			Addr: cardTestRelayAddress(t, "relay.example:17443", byte(i+1)),
		})
	}
	tb := newTestBroker(t, func(d *Deps) { d.DirectoryIdentity = id })
	tb.cfg.setAdvertised(addrs)

	resp, err := callExportCard(t, tb)
	if err != nil {
		t.Fatalf("ExportCard: %v", err)
	}
	if got, want := len(resp.GetAddresses()), config.MaxDirectAdvertised+config.MaxRelayAdvertised; got != want {
		t.Fatalf("response Addresses = %d, want %d", got, want)
	}
	info, err := directory.ParseCard(resp.GetCard())
	if err != nil {
		t.Fatalf("ParseCard: %v", err)
	}
	if got, want := len(info.Addresses), len(resp.GetAddresses()); got != want {
		t.Fatalf("parsed Addresses = %d, want response Addresses %d", got, want)
	}
	for i, a := range info.Addresses {
		if a.Kind != resp.GetAddresses()[i].GetKind() || a.Addr != resp.GetAddresses()[i].GetAddr() {
			t.Errorf("Addresses[%d] = %v %q, want response %v %q", i, a.Kind, a.Addr,
				resp.GetAddresses()[i].GetKind(), resp.GetAddresses()[i].GetAddr())
		}
	}
}

// TestExportCardWithoutIdentity checks that a Broker without an identity returns
// internal with the peer-management wording.
func TestExportCardWithoutIdentity(t *testing.T) {
	tb := newTestBroker(t)
	_, err := callExportCard(t, tb)
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INTERNAL)
	if got, want := detail.GetMessage(), "peer management is not available in this Broker"; got != want {
		t.Errorf("message = %q, want %q", got, want)
	}
}

// TestExportCardRefusedLocallyOnly checks that a local-only degraded Broker
// returns broker_degraded with the reason and fix, and a normal Broker answers.
func TestExportCardRefusedLocallyOnly(t *testing.T) {
	b := degradedTestBroker(t)
	b.deps.DirectoryIdentity = newCardTestIdentity(t, 10)
	state := &localpb.DegradedState{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
		Step:   "listen",
		Reason: "listen address :17443 is unavailable: address already in use",
		Fix:    "peers-broker config set broker.listen <free address>",
	}
	b.setDegraded(state)

	_, err := b.ExportCard(context.Background(), &localpb.ExportCardRequest{})
	detail := errorDetailOf(t, err)
	if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED {
		t.Errorf("code = %v, want broker_degraded", detail.GetCode())
	}
	for _, want := range []string{":17443", "broker.listen", "peers-broker config set"} {
		if !strings.Contains(detail.GetMessage(), want) {
			t.Errorf("message %q does not contain %q", detail.GetMessage(), want)
		}
	}

	b.setDegraded(nil)
	resp, err := b.ExportCard(context.Background(), &localpb.ExportCardRequest{})
	if err != nil {
		t.Fatalf("ExportCard on a normal Broker: %v", err)
	}
	if resp.GetAlias() != "hostA" {
		t.Errorf("Alias = %q, want hostA", resp.GetAlias())
	}
}

// TestExportCardClockProvidesIssueTime checks that the card is issued at the
// Broker clock's instant, expires seven days later, and carries a signature
// under the card signing context.
func TestExportCardClockProvidesIssueTime(t *testing.T) {
	id := newCardTestIdentity(t, 11)
	tb := newTestBroker(t, func(d *Deps) { d.DirectoryIdentity = id })
	now := tb.clock.Now()

	resp, err := callExportCard(t, tb)
	if err != nil {
		t.Fatalf("ExportCard: %v", err)
	}
	parts := strings.Split(resp.GetCard(), ".")
	if len(parts) != 3 {
		t.Fatalf("card text has %d parts, want 3", len(parts))
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode raw: %v", err)
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		t.Fatalf("decode signature: %v", err)
	}
	signed := make([]byte, 0, len("\x00peers card exchange v1")+len(raw))
	signed = append(signed, "\x00peers card exchange v1"...)
	signed = append(signed, raw...)
	if !ed25519.Verify(id.pub, signed, sig) {
		t.Fatalf("card signature does not verify over the signing context and raw bytes")
	}
	var body directorypb.RecordBody
	if err := proto.Unmarshal(raw, &body); err != nil {
		t.Fatalf("unmarshal record body: %v", err)
	}
	if got, want := body.GetVersion(), uint64(now.UnixMilli()); got != want {
		t.Errorf("version = %d, want %d", got, want)
	}
	if got, want := body.GetExpires().AsTime(), now.Add(7*24*time.Hour); !got.Equal(want) {
		t.Errorf("expires = %v, want %v", got, want)
	}
}

func cardTextFor(t *testing.T, id *cardTestIdentity, alias string, addrs []config.AdvertisedAddr) string {
	t.Helper()
	text, err := directory.ExportCard(id, alias, addrs, time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("ExportCard: %v", err)
	}
	return text
}

func callAddPeer(t *testing.T, tb *testBroker, req *localpb.AddPeerRequest) (*localpb.AddPeerResponse, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	return tb.client.AddPeer(ctx, req)
}

func addFromCardCallsOf(p *fakePairing) []addFromCardCall {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]addFromCardCall(nil), p.addFromCardCall...)
}

func newAddPeerTestBroker(t *testing.T, p *fakePairing, l *fakePeerLinks, reach *fakeReachabilityOps, catalog *fakeCatalog) *testBroker {
	t.Helper()
	return newTestBroker(t, func(d *Deps) {
		d.Pairing = p
		if l != nil {
			d.PeerLinks = l
		}
		d.Reachability = reach
		d.Catalog = catalog
	})
}

// relayKeyCatalog reports every direct item usable and a relay item usable when
// entries names its relay's canonical host:port.
func relayKeyCatalog(entries map[string]bool) *fakeCatalog {
	return &fakeCatalog{usable: func(a config.AdvertisedAddr) bool {
		switch a.Kind {
		case config.AdvertisedKindDirect:
			return true
		case config.AdvertisedKindRelay:
			_, relay, ok := directory.RecognizeRelay(a.Addr)
			return ok && entries[relay]
		default:
			return false
		}
	}}
}

// TestAddPeerRefusals checks that every refused call changes nothing, writes no
// audit record and calls no link method.
func TestAddPeerRefusals(t *testing.T) {
	peerID := newCardTestIdentity(t, 31)
	goodCard := cardTextFor(t, peerID, "hostB", []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"},
	})

	cases := []struct {
		name     string
		req      *localpb.AddPeerRequest
		setup    func(*fakePairing)
		wantCode localpb.ErrorCode
		wantText string
		calls    int
	}{
		{
			name:     "unparseable card",
			req:      &localpb.AddPeerRequest{Card: "not a card", Role: localpb.PeerRole_PEER_ROLE_DIALER},
			wantCode: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			wantText: "prefix",
			calls:    0,
		},
		{
			name: "own card",
			req:  &localpb.AddPeerRequest{Card: goodCard, Role: localpb.PeerRole_PEER_ROLE_DIALER},
			setup: func(p *fakePairing) {
				p.addFromCardErr = pairing.ErrOwnCard
			},
			wantCode: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			wantText: "own card",
			calls:    1,
		},
		{
			name:     "unspecified role",
			req:      &localpb.AddPeerRequest{Card: goodCard},
			wantCode: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			wantText: "role",
			calls:    0,
		},
		{
			name: "invalid card input",
			req:  &localpb.AddPeerRequest{Card: goodCard, Role: localpb.PeerRole_PEER_ROLE_DIALER},
			setup: func(p *fakePairing) {
				p.addFromCardErr = errors.New("card fingerprint does not match public key")
			},
			wantCode: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			wantText: "does not match public key",
			calls:    1,
		},
		{
			name: "store failure",
			req:  &localpb.AddPeerRequest{Card: goodCard, Role: localpb.PeerRole_PEER_ROLE_ACCEPTOR},
			setup: func(p *fakePairing) {
				p.addFromCardErr = fmt.Errorf("%w: disk full", pairing.ErrStore)
			},
			wantCode: localpb.ErrorCode_ERROR_CODE_INTERNAL,
			wantText: "adding the peer failed",
			calls:    1,
		},
		{
			name: "pairing not open",
			req:  &localpb.AddPeerRequest{Card: goodCard, Role: localpb.PeerRole_PEER_ROLE_ACCEPTOR},
			setup: func(p *fakePairing) {
				p.addFromCardErr = pairing.ErrNotOpen
			},
			wantCode: localpb.ErrorCode_ERROR_CODE_INTERNAL,
			wantText: "adding the peer failed",
			calls:    1,
		},
		{
			name:     "bad agent id",
			req:      &localpb.AddPeerRequest{Card: goodCard, Role: localpb.PeerRole_PEER_ROLE_DIALER, AgentId: "nope"},
			wantCode: localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED,
			wantText: "not registered",
			calls:    0,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := &fakePairing{}
			if tc.setup != nil {
				tc.setup(p)
			}
			links := &fakePeerLinks{}
			reach := newFakeReachabilityOps()
			tb := newAddPeerTestBroker(t, p, links, reach, relayKeyCatalog(nil))

			_, err := callAddPeer(t, tb, tc.req)
			detail := wantErrorDetail(t, err, tc.wantCode)
			if !strings.Contains(detail.GetMessage(), tc.wantText) {
				t.Errorf("message = %q, want it to contain %q", detail.GetMessage(), tc.wantText)
			}
			if got := len(addFromCardCallsOf(p)); got != tc.calls {
				t.Errorf("AddFromCard calls = %d, want %d", got, tc.calls)
			}
			p.mu.Lock()
			peers := append([]pairing.Peer(nil), p.peers...)
			p.mu.Unlock()
			if len(peers) != 0 {
				t.Errorf("peer table changed: %v", peers)
			}
			if len(links.calls) != 0 {
				t.Errorf("link calls = %v, want none", links.calls)
			}
			if commits := reach.Commits(); len(commits) != 0 {
				t.Errorf("reachability commits = %v, want none", commits)
			}
			if loaded := reach.Loaded(); len(loaded) != 0 {
				t.Errorf("reachability loads = %v, want none", loaded)
			}
			if evs := auditsOf(tb.cfg, config.EventPeerAdded); len(evs) != 0 {
				t.Errorf("peer_added events = %v, want none", evs)
			}
		})
	}

	t.Run("missing pairing", func(t *testing.T) {
		reach := newFakeReachabilityOps()
		tb := newTestBroker(t, func(d *Deps) {
			d.Reachability = reach
			d.Catalog = relayKeyCatalog(nil)
		})
		_, err := callAddPeer(t, tb, &localpb.AddPeerRequest{Card: goodCard, Role: localpb.PeerRole_PEER_ROLE_DIALER})
		detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INTERNAL)
		if !strings.Contains(detail.GetMessage(), "peer management is not available") {
			t.Errorf("message = %q, want the peer-management wording", detail.GetMessage())
		}
		if loaded := reach.Loaded(); len(loaded) != 0 {
			t.Errorf("reachability loads = %v, want none", loaded)
		}
		if evs := auditsOf(tb.cfg, config.EventPeerAdded); len(evs) != 0 {
			t.Errorf("peer_added events = %v, want none", evs)
		}
	})
}

// TestAddPeerSuccessAsDialerAndAcceptor checks that a successful add parses the
// card, calls AddFromCard with it and the role, tracks the peer, records
// reachability and writes the peer_added audit record.
func TestAddPeerSuccessAsDialerAndAcceptor(t *testing.T) {
	peerID := newCardTestIdentity(t, 32)
	relayHost := "relay.example:17443"
	relay := cardTestRelayAddress(t, relayHost, 1)
	addrs := []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"},
		{Kind: config.AdvertisedKindRelay, Addr: relay},
	}
	cardText := cardTextFor(t, peerID, "hostB", addrs)

	cases := []struct {
		name     string
		role     localpb.PeerRole
		wantRole pairing.Role
		wantWord string
		fromCard bool
	}{
		{"dialer", localpb.PeerRole_PEER_ROLE_DIALER, pairing.RoleDialer, "dialer", true},
		{"acceptor", localpb.PeerRole_PEER_ROLE_ACCEPTOR, pairing.RoleAcceptor, "acceptor", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := &fakePairing{}
			links := &fakePeerLinks{}
			reach := newFakeReachabilityOps()
			tb := newAddPeerTestBroker(t, p, links, reach, relayKeyCatalog(map[string]bool{relayHost: true}))

			resp, err := callAddPeer(t, tb, &localpb.AddPeerRequest{Card: cardText, Role: tc.role})
			if err != nil {
				t.Fatalf("AddPeer: %v", err)
			}
			if got, want := resp.GetFingerprint(), peerID.Fingerprint().String(); got != want {
				t.Errorf("Fingerprint = %q, want %q", got, want)
			}
			if got := resp.GetAlias(); got != "hostB" {
				t.Errorf("Alias = %q, want hostB", got)
			}
			if got := resp.GetRole(); got != tc.role {
				t.Errorf("Role = %v, want %v", got, tc.role)
			}
			if resp.GetReplaced() {
				t.Errorf("Replaced = true, want false")
			}
			if !resp.GetUsable() {
				t.Errorf("Usable = false, want true")
			}
			if got := resp.GetRelaysWithoutEntry(); len(got) != 0 {
				t.Errorf("RelaysWithoutEntry = %v, want empty", got)
			}

			calls := addFromCardCallsOf(p)
			if len(calls) != 1 {
				t.Fatalf("AddFromCard calls = %d, want 1", len(calls))
			}
			if calls[0].role != tc.wantRole {
				t.Errorf("AddFromCard role = %v, want %v", calls[0].role, tc.wantRole)
			}
			card := calls[0].card
			if card.Fingerprint != peerID.Fingerprint() {
				t.Errorf("card Fingerprint = %v, want %v", card.Fingerprint, peerID.Fingerprint())
			}
			if !bytes.Equal(card.PublicKey, peerID.PublicKey()) {
				t.Errorf("card PublicKey = %x, want %x", card.PublicKey, peerID.PublicKey())
			}
			if card.Alias != "hostB" {
				t.Errorf("card Alias = %q, want hostB", card.Alias)
			}
			if !reflect.DeepEqual(card.Addresses, addrs) {
				t.Errorf("card Addresses = %v, want %v", card.Addresses, addrs)
			}

			fp8 := peerID.Fingerprint().String()[:8]
			if want := []string{"Track " + fp8}; !reflect.DeepEqual(links.calls, want) {
				t.Errorf("link calls = %v, want %v", links.calls, want)
			}
			loaded := reach.Loaded()
			if len(loaded) != 1 {
				t.Fatalf("reachability loads = %d, want 1", len(loaded))
			}
			if loaded[0].Fingerprint != peerID.Fingerprint() || loaded[0].Alias != "hostB" ||
				loaded[0].Role != tc.wantRole || loaded[0].FromCard != tc.fromCard {
				t.Errorf("loaded peer = %+v, want fingerprint, hostB, role %v, FromCard %v",
					loaded[0], tc.wantRole, tc.fromCard)
			}

			evs := auditsOf(tb.cfg, config.EventPeerAdded)
			if len(evs) != 1 {
				t.Fatalf("peer_added events = %d, want 1", len(evs))
			}
			ev := evs[0]
			if ev.Peer == nil {
				t.Fatal("Peer = nil, want the peer reference")
			}
			if ev.Peer.Fingerprint != peerID.Fingerprint() || ev.Peer.Alias != "hostB" {
				t.Errorf("Peer = %+v, want fingerprint %v alias hostB", ev.Peer, peerID.Fingerprint())
			}
			if ev.Detail != tc.wantWord {
				t.Errorf("Detail = %q, want %q", ev.Detail, tc.wantWord)
			}
			if ev.Account != usernameFor(uint32(os.Geteuid())) {
				t.Errorf("Account = %q, want %q", ev.Account, usernameFor(uint32(os.Geteuid())))
			}
			if ev.Actor != "" {
				t.Errorf("Actor = %q, want empty without an agent id", ev.Actor)
			}
			if strings.Contains(ev.Detail+ev.Account+ev.Actor+ev.Peer.Alias, cardText) {
				t.Errorf("audit record carries the card text")
			}
			if !ev.Time.IsZero() {
				t.Errorf("Time = %v, want the zero time", ev.Time)
			}
		})
	}
}

// TestAddPeerReplacedTracksPeer checks that a replaced peer's link is closed
// and rebuilt by Track, with no separate Drop call before it.
func TestAddPeerReplacedTracksPeer(t *testing.T) {
	peerID := newCardTestIdentity(t, 33)
	cardText := cardTextFor(t, peerID, "hostB", []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"},
	})
	p := &fakePairing{addFromCardReplaced: true}
	links := &fakePeerLinks{}
	reach := newFakeReachabilityOps()
	tb := newAddPeerTestBroker(t, p, links, reach, relayKeyCatalog(nil))

	resp, err := callAddPeer(t, tb, &localpb.AddPeerRequest{Card: cardText, Role: localpb.PeerRole_PEER_ROLE_ACCEPTOR})
	if err != nil {
		t.Fatalf("AddPeer: %v", err)
	}
	if !resp.GetReplaced() {
		t.Errorf("Replaced = false, want true")
	}
	fp8 := peerID.Fingerprint().String()[:8]
	want := []string{"Track " + fp8}
	if !reflect.DeepEqual(links.calls, want) {
		t.Errorf("link calls = %v, want %v", links.calls, want)
	}
}

// TestAddPeerNilLinksSkipsLinkStep checks that a source whose Links is nil
// commits and audits the peer and calls no link method.
func TestAddPeerNilLinksSkipsLinkStep(t *testing.T) {
	peerID := newCardTestIdentity(t, 34)
	cardText := cardTextFor(t, peerID, "hostB", []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"},
	})
	p := &fakePairing{}
	reach := newFakeReachabilityOps()
	tb := newTestBroker(t, func(d *Deps) {
		d.Pairing = p
		d.PeerLinks = nil
		d.Reachability = reach
		d.Catalog = relayKeyCatalog(nil)
	})

	if _, err := callAddPeer(t, tb, &localpb.AddPeerRequest{Card: cardText, Role: localpb.PeerRole_PEER_ROLE_DIALER}); err != nil {
		t.Fatalf("AddPeer: %v", err)
	}
	if got := len(addFromCardCallsOf(p)); got != 1 {
		t.Errorf("AddFromCard calls = %d, want 1", got)
	}
	if loaded := reach.Loaded(); len(loaded) != 1 {
		t.Errorf("reachability loads = %d, want 1", len(loaded))
	}
	if evs := auditsOf(tb.cfg, config.EventPeerAdded); len(evs) != 1 {
		t.Errorf("peer_added events = %d, want 1", len(evs))
	}
}

// TestAddPeerReplacingConnectedPeerListsReconnecting checks that a dialer
// adding the card of a connected peer closes that link as a loss: the peer is
// listed as reconnecting and the new redial window begins with the offset-only
// first wait of REQ-broker-pairing-018.
func TestAddPeerReplacingConnectedPeerListsReconnecting(t *testing.T) {
	dialerPeers := linktest.NewFakePeers(t)
	acceptorPeers := linktest.NewFakePeers(t)
	linkClock := linktest.NewFakeClock(time.Unix(1_700_000_000, 0))
	dialerSettings := linktest.NewFakeSettings("dialer")
	dialerSettings.SetReconnect(time.Hour, 2*time.Hour)
	dialerSettings.SetReconnectGrace(20 * time.Second)
	dialerSettings.SetRedialFor(24 * time.Hour)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	acceptorLink, err := link.New(link.Options{
		Peers:    acceptorPeers,
		Settings: linktest.NewFakeSettings("acceptor"),
		Clock:    linkClock,
		Logger:   logger,
	})
	if err != nil {
		t.Fatalf("link.New(acceptor): %v", err)
	}
	t.Cleanup(acceptorLink.Close)
	if err := acceptorLink.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	dialerLink, err := link.New(link.Options{
		Peers:    dialerPeers,
		Settings: dialerSettings,
		Clock:    linkClock,
		Logger:   logger,
	})
	if err != nil {
		t.Fatalf("link.New(dialer): %v", err)
	}
	t.Cleanup(dialerLink.Close)
	linktest.Introduce(dialerPeers, acceptorPeers, "dialer", "acceptor", acceptorLink.Addr().String())
	acceptorFP := acceptorPeers.Fingerprint()

	ident := acceptorPeers.Identity()
	priv, ok := ident.Cert.PrivateKey.(ed25519.PrivateKey)
	if !ok {
		t.Fatalf("acceptor identity private key type %T, want ed25519.PrivateKey", ident.Cert.PrivateKey)
	}
	cardID := &cardTestIdentity{priv: priv, pub: ident.PublicKey, fp: pairing.FingerprintOf(ident.PublicKey)}
	if cardID.fp != acceptorFP {
		t.Fatalf("card fingerprint %v, want link peer %v", cardID.fp, acceptorFP)
	}
	cardText := cardTextFor(t, cardID, "acceptor", []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"},
	})

	p := &fakePairing{
		peers: []pairing.Peer{{
			Fingerprint: acceptorFP,
			PublicKey:   append([]byte(nil), ident.PublicKey...),
			Alias:       "acceptor",
			Role:        pairing.RoleDialer,
			FromCard:    true,
		}},
		addFromCardReplaced: true,
	}
	brokerClock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	tr := newReachabilityTracker(reachabilityOptions{
		Pairing:      p,
		Link:         peerLinkAdapter{l: dialerLink},
		Clock:        brokerClock,
		Grace:        func() time.Duration { return 20 * time.Second },
		ReconnectMin: func() time.Duration { return time.Hour },
	})
	t.Cleanup(tr.stop)
	tb := newTestBroker(t, func(d *Deps) {
		d.Clock = brokerClock
		d.Pairing = p
		d.PeerLinks = peerLinkAdapter{l: dialerLink}
		d.Reachability = tr
		d.Catalog = relayKeyCatalog(nil)
	})

	acceptorLink.Start()
	dialerLink.Start()
	waitPaired(t, dialerLink, acceptorLink, dialerPeers.Fingerprint(), acceptorFP)
	waitForReg(t, "the tracker sees the peer connected", func() bool {
		rec, ok := tr.Reachability(acceptorFP)
		return ok && rec.State == ReachConnected
	})

	start := linkClock.Now()
	resp, err := callAddPeer(t, tb, &localpb.AddPeerRequest{Card: cardText, Role: localpb.PeerRole_PEER_ROLE_DIALER})
	if err != nil {
		t.Fatalf("AddPeer: %v", err)
	}
	if !resp.GetReplaced() {
		t.Errorf("Replaced = false, want true")
	}

	st := dialerLink.State(acceptorFP)
	waitForReg(t, "the link-loss window arms its offset wait", func() bool {
		st = dialerLink.State(acceptorFP)
		return st.Phase == link.PhaseBackoff && !st.NextDial.IsZero()
	})
	if d := st.NextDial.Sub(start); d < 0 || d >= dialerSettings.ReconnectMin()/2 {
		t.Fatalf("first wait after replacing the card = %v, want within [0, %v)", d, dialerSettings.ReconnectMin()/2)
	}
	if !st.RedialUntil.Equal(start.Add(dialerSettings.RedialFor())) {
		t.Fatalf("RedialUntil after replacing the card = %v, want %v", st.RedialUntil, start.Add(dialerSettings.RedialFor()))
	}

	waitForReg(t, "the tracker marks the replaced peer reconnecting", func() bool {
		rec, ok := tr.Reachability(acceptorFP)
		return ok && rec.State == ReachReconnecting
	})
	list, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	var entry *localpb.BrokerInfo
	for _, b := range list.GetBrokers() {
		if bytes.Equal(b.GetFingerprint(), acceptorFP[:]) {
			entry = b
			break
		}
	}
	if entry == nil {
		t.Fatalf("ListBrokers does not list the replaced peer")
	}
	if entry.GetReachability() != localpb.PeerReachability_PEER_REACHABILITY_RECONNECTING {
		t.Fatalf("ListBrokers reachability = %v, want RECONNECTING", entry.GetReachability())
	}
}

// TestAddPeerUsabilityAndRelaysWithoutEntry checks usable and
// relays_without_entry for cards with relays without an entry, a direct item,
// mixed relays, and no address, for both roles.
func TestAddPeerUsabilityAndRelaysWithoutEntry(t *testing.T) {
	relay1Host := "relay1.example:17443"
	relay2Host := "relay2.example:17444"
	relay1 := cardTestRelayAddress(t, relay1Host, 1)
	relay2 := cardTestRelayAddress(t, relay2Host, 2)
	direct := "198.51.100.4:17443"
	peerID := newCardTestIdentity(t, 35)

	cases := []struct {
		name      string
		role      localpb.PeerRole
		addrs     []config.AdvertisedAddr
		entries   map[string]bool
		wantOK    bool
		wantRelay []string
	}{
		{
			name:      "only a relay without entry",
			role:      localpb.PeerRole_PEER_ROLE_DIALER,
			addrs:     []config.AdvertisedAddr{{Kind: config.AdvertisedKindRelay, Addr: relay1}},
			entries:   nil,
			wantOK:    false,
			wantRelay: []string{relay1Host},
		},
		{
			name:    "only a relay with entry",
			role:    localpb.PeerRole_PEER_ROLE_DIALER,
			addrs:   []config.AdvertisedAddr{{Kind: config.AdvertisedKindRelay, Addr: relay1}},
			entries: map[string]bool{relay1Host: true},
			wantOK:  true,
		},
		{
			name:   "direct item",
			role:   localpb.PeerRole_PEER_ROLE_ACCEPTOR,
			addrs:  []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: direct}},
			wantOK: true,
		},
		{
			name: "mixed relays deduplicated in card order",
			role: localpb.PeerRole_PEER_ROLE_DIALER,
			addrs: []config.AdvertisedAddr{
				{Kind: config.AdvertisedKindRelay, Addr: relay1},
				{Kind: config.AdvertisedKindDirect, Addr: direct},
				{Kind: config.AdvertisedKindRelay, Addr: relay2},
				{Kind: config.AdvertisedKindRelay, Addr: relay1},
			},
			entries:   map[string]bool{relay1Host: true},
			wantOK:    true,
			wantRelay: []string{relay2Host},
		},
		{
			name:      "mixed relays all without entry",
			role:      localpb.PeerRole_PEER_ROLE_DIALER,
			addrs:     []config.AdvertisedAddr{{Kind: config.AdvertisedKindRelay, Addr: relay2}, {Kind: config.AdvertisedKindRelay, Addr: relay1}, {Kind: config.AdvertisedKindRelay, Addr: relay2}},
			entries:   nil,
			wantOK:    false,
			wantRelay: []string{relay2Host, relay1Host},
		},
		{
			name:   "no address as dialer",
			role:   localpb.PeerRole_PEER_ROLE_DIALER,
			addrs:  nil,
			wantOK: false,
		},
		{
			name:   "no address as acceptor",
			role:   localpb.PeerRole_PEER_ROLE_ACCEPTOR,
			addrs:  nil,
			wantOK: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cardText := cardTextFor(t, peerID, "hostB", tc.addrs)
			p := &fakePairing{}
			links := &fakePeerLinks{}
			reach := newFakeReachabilityOps()
			tb := newAddPeerTestBroker(t, p, links, reach, relayKeyCatalog(tc.entries))

			resp, err := callAddPeer(t, tb, &localpb.AddPeerRequest{Card: cardText, Role: tc.role})
			if err != nil {
				t.Fatalf("AddPeer: %v", err)
			}
			if resp.GetUsable() != tc.wantOK {
				t.Errorf("Usable = %v, want %v", resp.GetUsable(), tc.wantOK)
			}
			if !reflect.DeepEqual(resp.GetRelaysWithoutEntry(), tc.wantRelay) {
				t.Errorf("RelaysWithoutEntry = %v, want %v", resp.GetRelaysWithoutEntry(), tc.wantRelay)
			}
			if got := len(addFromCardCallsOf(p)); got != 1 {
				t.Errorf("AddFromCard calls = %d, want 1", got)
			}
			fp8 := peerID.Fingerprint().String()[:8]
			if want := []string{"Track " + fp8}; !reflect.DeepEqual(links.calls, want) {
				t.Errorf("link calls = %v, want %v", links.calls, want)
			}
			if loaded := reach.Loaded(); len(loaded) != 1 {
				t.Errorf("reachability loads = %d, want 1", len(loaded))
			}
			if evs := auditsOf(tb.cfg, config.EventPeerAdded); len(evs) != 1 {
				t.Errorf("peer_added events = %d, want 1", len(evs))
			}
		})
	}
}

// TestAddPeerRefusedLocallyOnly checks that a local-only degraded Broker returns
// broker_degraded with the reason and fix.
func TestAddPeerRefusedLocallyOnly(t *testing.T) {
	b := degradedTestBroker(t)
	state := &localpb.DegradedState{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
		Step:   "listen",
		Reason: "listen address :17443 is unavailable: address already in use",
		Fix:    "peers-broker config set broker.listen <free address>",
	}
	b.setDegraded(state)

	_, err := b.AddPeer(context.Background(), &localpb.AddPeerRequest{})
	detail := errorDetailOf(t, err)
	if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED {
		t.Errorf("code = %v, want broker_degraded", detail.GetCode())
	}
	for _, want := range []string{":17443", "broker.listen", "peers-broker config set"} {
		if !strings.Contains(detail.GetMessage(), want) {
			t.Errorf("message %q does not contain %q", detail.GetMessage(), want)
		}
	}
}

// TestAddPeerNeverLinkedReachability checks that a peer added from its card to
// a running Broker that never links is listed unreachable with the startup
// reason, whichever this side's role, rather than reconnecting after a lost
// connection.
func TestAddPeerNeverLinkedReachability(t *testing.T) {
	for _, tc := range []struct {
		name string
		role localpb.PeerRole
	}{
		{name: "dialer", role: localpb.PeerRole_PEER_ROLE_DIALER},
		{name: "acceptor", role: localpb.PeerRole_PEER_ROLE_ACCEPTOR},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peerID := newCardTestIdentity(t, 41)
			cardText := cardTextFor(t, peerID, "hostB", []config.AdvertisedAddr{
				{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"},
			})
			clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
			p := &fakePairing{}
			links := &fakePeerLinks{}
			events := newFakeLinkEvents()
			tr := newReachabilityTracker(reachabilityOptions{
				Pairing:      p,
				Link:         events,
				Clock:        clock,
				Grace:        func() time.Duration { return testReconnectGrace },
				ReconnectMin: func() time.Duration { return testReconnectMin },
			})
			tb := newTestBroker(t, func(d *Deps) {
				d.Clock = clock
				d.Pairing = p
				d.PeerLinks = links
				d.Reachability = tr
				d.Catalog = relayKeyCatalog(nil)
			})
			clock.Advance(7 * time.Second)
			addedAt := clock.Now()
			if _, err := callAddPeer(t, tb, &localpb.AddPeerRequest{Card: cardText, Role: tc.role}); err != nil {
				t.Fatalf("AddPeer: %v", err)
			}

			resp, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
			if err != nil {
				t.Fatalf("ListBrokers: %v", err)
			}
			var info *localpb.BrokerInfo
			wantFP := peerID.Fingerprint()
			for _, b := range resp.GetBrokers() {
				if bytes.Equal(b.GetFingerprint(), wantFP[:]) {
					info = b
					break
				}
			}
			if info == nil {
				t.Fatalf("the peer is missing from ListBrokers: %v", resp.GetBrokers())
			}
			if got := info.GetReachability(); got != localpb.PeerReachability_PEER_REACHABILITY_UNREACHABLE {
				t.Errorf("reachability = %v, want UNREACHABLE (detail %q)", got, info.GetStatusDetail())
			}
			if got := info.GetStatusDetail(); got != reachStartupText {
				t.Errorf("status_detail = %q, want %q", got, reachStartupText)
			}
			if got := info.GetReachabilitySince(); got == nil || !got.AsTime().Equal(addedAt) {
				t.Errorf("reachability_since = %v, want %v", got, addedAt)
			}
		})
	}
}
