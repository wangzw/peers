package broker

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory"
	"github.com/wangzw/peers/internal/directory/directorypb"
	"github.com/wangzw/peers/internal/pairing"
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
