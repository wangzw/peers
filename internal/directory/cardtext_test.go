package directory

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory/directorypb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

func cardTestRelay(t *testing.T, relay string, seed byte) string {
	t.Helper()
	id, err := relayaddr.ID(relay, [32]byte{seed})
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	return relayaddr.Format(relay, id)
}

func cardTestText(t *testing.T, body *directorypb.RecordBody, priv ed25519.PrivateKey) string {
	t.Helper()
	raw := recTestMarshal(t, body)
	signed := make([]byte, 0, len(cardSigningContext)+len(raw))
	signed = append(signed, cardSigningContext...)
	signed = append(signed, raw...)
	sig := ed25519.Sign(priv, signed)
	return cardPrefix + base64.RawURLEncoding.EncodeToString(raw) + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func cardTestParseParts(t *testing.T, text string) []string {
	t.Helper()
	parts := strings.Split(text, ".")
	if len(parts) != 3 {
		t.Fatalf("card text has %d parts, want 3", len(parts))
	}
	return parts
}

func cardTestRebuild(parts []string) string {
	return strings.Join(parts, ".")
}

// TestExportCardParseRoundTrip checks that ExportCard produces one line that
// ParseCard verifies back to the identity's fingerprint and public key, the
// alias and the direct and relay items in card order.
func TestExportCardParseRoundTrip(t *testing.T) {
	id := newTestIdentity(3)
	now := time.Date(2026, 12, 22, 11, 0, 0, 0, time.UTC)
	relay := cardTestRelay(t, "relay.example:17443", 1)
	addrs := []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"},
		{Kind: config.AdvertisedKindRelay, Addr: relay},
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.5:17443"},
	}

	text, err := ExportCard(id, "hostA", addrs, now)
	if err != nil {
		t.Fatalf("ExportCard: %v", err)
	}
	if !strings.HasPrefix(text, "pcard1.") {
		t.Fatalf("card text = %q, want the pcard1. prefix", text)
	}
	if strings.ContainsAny(text, "\n\r \t") {
		t.Fatalf("card text = %q, want one line without whitespace", text)
	}
	if strings.Count(text, ".") != 2 {
		t.Fatalf("card text = %q, want three dot-separated parts", text)
	}

	info, err := ParseCard(text)
	if err != nil {
		t.Fatalf("ParseCard: %v", err)
	}
	if info.Fingerprint != id.Fingerprint() {
		t.Errorf("Fingerprint = %v, want %v", info.Fingerprint, id.Fingerprint())
	}
	if !bytes.Equal(info.PublicKey, id.PublicKey()) {
		t.Errorf("PublicKey = %x, want %x", info.PublicKey, id.PublicKey())
	}
	if info.Alias != "hostA" {
		t.Errorf("Alias = %q, want hostA", info.Alias)
	}
	if !reflect.DeepEqual(info.Addresses, addrs) {
		t.Errorf("Addresses = %v, want %v", info.Addresses, addrs)
	}

	parts := cardTestParseParts(t, text)
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode raw: %v", err)
	}
	var body directorypb.RecordBody
	if err := proto.Unmarshal(raw, &body); err != nil {
		t.Fatalf("unmarshal record body: %v", err)
	}
	if got, want := body.GetVersion(), uint64(now.UnixMilli()); got != want {
		t.Errorf("record version = %d, want now in milliseconds %d", got, want)
	}
	if got, want := body.GetExpires().AsTime(), now.Add(7*24*time.Hour); !got.Equal(want) {
		t.Errorf("record expiry = %v, want %v", got, want)
	}
	if body.GetKind() != directorypb.RecordKind_RECORD_KIND_BROKER_CARD || body.GetObject() != "" {
		t.Errorf("record kind/object = %v/%q, want broker card with an empty object", body.GetKind(), body.GetObject())
	}
}

// TestCardSigningContextIsPinned checks the card signing context against its
// literal bytes: ParseCard accepts a text signed with the v1 context, rejects
// one signed with a v2 context, and ExportCard's signature verifies under the
// v1 literal and not the v2 one.
func TestCardSigningContextIsPinned(t *testing.T) {
	const (
		contextV1 = "\x00peers card exchange v1"
		contextV2 = "\x00peers card exchange v2"
	)
	pub, priv := recTestKey(25)
	body := recTestBody(pub, recKindCard, "", 1, recTestExpiry(), recTestCard("hostA",
		&directorypb.AdvertisedAddress{Kind: "direct", Addr: "198.51.100.4:17443"}))
	raw := recTestMarshal(t, body)
	sign := func(context string) string {
		signed := append(append([]byte(nil), []byte(context)...), raw...)
		return "pcard1." + base64.RawURLEncoding.EncodeToString(raw) + "." +
			base64.RawURLEncoding.EncodeToString(ed25519.Sign(priv, signed))
	}

	info, err := ParseCard(sign(contextV1))
	if err != nil {
		t.Fatalf("ParseCard(v1 card): %v", err)
	}
	if info.Alias != "hostA" {
		t.Errorf("Alias = %q, want hostA", info.Alias)
	}
	if _, err := ParseCard(sign(contextV2)); err == nil {
		t.Fatal("ParseCard accepted a card signed under the v2 context")
	}

	id := newTestIdentity(6)
	exported, err := ExportCard(id, "hostA", nil, time.Date(2026, 12, 22, 11, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("ExportCard: %v", err)
	}
	parts := cardTestParseParts(t, exported)
	exportedRaw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode exported raw: %v", err)
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		t.Fatalf("decode exported signature: %v", err)
	}
	v1Signed := append(append([]byte(nil), []byte(contextV1)...), exportedRaw...)
	if !ed25519.Verify(id.PublicKey(), v1Signed, sig) {
		t.Fatal("ExportCard signature does not verify under the v1 signing context")
	}
	v2Signed := append(append([]byte(nil), []byte(contextV2)...), exportedRaw...)
	if ed25519.Verify(id.PublicKey(), v2Signed, sig) {
		t.Fatal("ExportCard signature verifies under the v2 signing context")
	}
}

// TestExportCardCutsAddressListToTheCaps checks that ExportCard keeps at most
// eight direct and four relay items, as an issued card does.
func TestExportCardCutsAddressListToTheCaps(t *testing.T) {
	id := newTestIdentity(4)
	var addrs []config.AdvertisedAddr
	for i := 1; i <= 9; i++ {
		addrs = append(addrs, config.AdvertisedAddr{Kind: config.AdvertisedKindDirect, Addr: "198.51.100." + strconv.Itoa(i) + ":17443"})
	}
	for i := 1; i <= 5; i++ {
		addrs = append(addrs, config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: cardTestRelay(t, "relay.example:17443", byte(i))})
	}

	text, err := ExportCard(id, "hostA", addrs, time.Date(2026, 12, 22, 11, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("ExportCard: %v", err)
	}
	info, err := ParseCard(text)
	if err != nil {
		t.Fatalf("ParseCard: %v", err)
	}
	if len(info.Addresses) != config.MaxDirectAdvertised+config.MaxRelayAdvertised {
		t.Fatalf("addresses = %d, want %d", len(info.Addresses), config.MaxDirectAdvertised+config.MaxRelayAdvertised)
	}
	want := append(append([]config.AdvertisedAddr(nil), addrs[:config.MaxDirectAdvertised]...),
		addrs[9:9+config.MaxRelayAdvertised]...)
	if !reflect.DeepEqual(info.Addresses, want) {
		t.Errorf("addresses = %v, want %v", info.Addresses, want)
	}
}

// TestParseCardKeepsRecognizedAddresses checks that ParseCard keeps only a
// legally spelled direct item and a recognized relay item, in card order, the
// relay item in canonical spelling.
func TestParseCardKeepsRecognizedAddresses(t *testing.T) {
	pub, priv := recTestKey(21)
	id, err := relayaddr.ID("relay.example:17443", [32]byte{2})
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	canonical := relayaddr.Format("relay.example:17443", id)
	body := recTestBody(pub, recKindCard, "", 1, recTestExpiry(), recTestCard("hostA",
		&directorypb.AdvertisedAddress{Kind: "direct", Addr: "198.51.100.4:17443"},
		&directorypb.AdvertisedAddress{Kind: "future", Addr: "future.example:17443"},
		&directorypb.AdvertisedAddress{Kind: "direct", Addr: "bad-address"},
		&directorypb.AdvertisedAddress{Kind: "relay", Addr: relayaddr.Format("RELAY.Example:17443", strings.ToUpper(id))},
		&directorypb.AdvertisedAddress{Kind: "relay", Addr: "relay.example:17443"},
		&directorypb.AdvertisedAddress{Kind: "direct", Addr: "198.51.100.5:17443"},
	))

	info, err := ParseCard(cardTestText(t, body, priv))
	if err != nil {
		t.Fatalf("ParseCard: %v", err)
	}
	want := []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"},
		{Kind: config.AdvertisedKindRelay, Addr: canonical},
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.5:17443"},
	}
	if !reflect.DeepEqual(info.Addresses, want) {
		t.Fatalf("Addresses = %v, want %v", info.Addresses, want)
	}
}

// TestParseCardRefusals checks that each malformed or unverifiable card text is
// refused with an error naming the reason.
func TestParseCardRefusals(t *testing.T) {
	pub, priv := recTestKey(22)
	goodBody := recTestBody(pub, recKindCard, "", 1, recTestExpiry(), recTestCard("hostA",
		&directorypb.AdvertisedAddress{Kind: "direct", Addr: "198.51.100.4:17443"}))
	good := cardTestText(t, goodBody, priv)
	parts := cardTestParseParts(t, good)

	changedSig := append([]string(nil), parts...)
	last := changedSig[2][len(changedSig[2])-1]
	replacement := byte('A')
	if last == 'A' {
		replacement = 'B'
	}
	changedSig[2] = changedSig[2][:len(changedSig[2])-1] + string(replacement)

	alteredRaw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode raw: %v", err)
	}
	alteredRaw = bytes.Replace(alteredRaw, []byte("hostA"), []byte("hostC"), 1)
	alteredAlias := []string{parts[0], base64.RawURLEncoding.EncodeToString(alteredRaw), parts[2]}

	badAlias := recTestBody(pub, recKindCard, "", 1, recTestExpiry(), recTestCard("host A",
		&directorypb.AdvertisedAddress{Kind: "direct", Addr: "198.51.100.4:17443"}))
	withObject := recTestBody(pub, recKindCard, "something", 1, recTestExpiry(), recTestCard("hostA"))
	wrongKind := recTestBody(pub, recKindTopic, "", 1, recTestExpiry(), recTestCard("hostA"))
	cardKindTopicPayload := recTestBody(pub, recKindCard, "news", 1, recTestExpiry(), &directorypb.TopicAnnouncement{Name: "news"})
	noPayload := recTestBody(pub, recKindCard, "", 1, recTestExpiry(), nil)

	pubB, privB := recTestKey(23)
	foreignPublisher := recTestBody(pubB, recKindCard, "", 1, recTestExpiry(), recTestCard("hostA"))
	fpA := pairing.FingerprintOf(pub)
	foreignPublisher.Publisher = fpA[:]

	var manyDirect []*directorypb.AdvertisedAddress
	for i := 0; i < config.MaxDirectAdvertised+1; i++ {
		manyDirect = append(manyDirect, &directorypb.AdvertisedAddress{Kind: "direct", Addr: "198.51.100.4:17443"})
	}
	overDirect := recTestBody(pub, recKindCard, "", 1, recTestExpiry(), recTestCard("hostA", manyDirect...))
	var manyRelay []*directorypb.AdvertisedAddress
	for i := 0; i < config.MaxRelayAdvertised+1; i++ {
		manyRelay = append(manyRelay, &directorypb.AdvertisedAddress{Kind: "relay", Addr: "relay.example:17443"})
	}
	overRelay := recTestBody(pub, recKindCard, "", 1, recTestExpiry(), recTestCard("hostA", manyRelay...))

	huge := strings.Repeat("d", 10*1024)
	var hugeItems []*directorypb.AdvertisedAddress
	for i := 0; i < config.MaxDirectAdvertised; i++ {
		hugeItems = append(hugeItems, &directorypb.AdvertisedAddress{Kind: "direct", Addr: huge})
	}
	oversized := recTestBody(pub, recKindCard, "", 1, recTestExpiry(), recTestCard("hostA", hugeItems...))

	noExpiry := recTestBody(pub, recKindCard, "", 1, recTestExpiry(), recTestCard("hostA"))
	noExpiry.Expires = nil

	shortPub := recTestBody(pub, recKindCard, "", 1, recTestExpiry(), recTestCard("hostA"))
	shortPub.PublicKey = pub[:31]

	signedBadAlias := cardTestText(t, badAlias, priv)
	signedWithObject := cardTestText(t, withObject, priv)
	signedWrongKind := cardTestText(t, wrongKind, priv)
	signedCardKindTopicPayload := cardTestText(t, cardKindTopicPayload, priv)
	signedNoPayload := cardTestText(t, noPayload, priv)
	signedForeignPublisher := cardTestText(t, foreignPublisher, privB)
	signedOverDirect := cardTestText(t, overDirect, priv)
	signedOverRelay := cardTestText(t, overRelay, priv)
	signedOversized := cardTestText(t, oversized, priv)
	signedNoExpiry := cardTestText(t, noExpiry, priv)
	signedShortPub := cardTestText(t, shortPub, priv)

	cases := []struct {
		name string
		text string
		want string
	}{
		{"wrong prefix", strings.Replace(good, "pcard1.", "pcard2.", 1), "prefix"},
		{"two parts", "pcard1." + parts[1], "parts"},
		{"four parts", good + ".", "parts"},
		{"invalid raw base64url", "pcard1." + "!" + "." + parts[2], "base64url"},
		{"invalid signature base64url", parts[0] + "." + parts[1] + ".!", "base64url"},
		{"changed signature", cardTestRebuild(changedSig), "signature"},
		{"alias altered after signing", cardTestRebuild(alteredAlias), "signature"},
		{"truncated text", good[:len(good)/2], "invalid card: "},
		{"arbitrary text", "not a card at all", "prefix"},
		{"empty raw", "pcard1.." + parts[2], "raw bytes are empty"},
		{"empty signature", parts[0] + "." + parts[1] + ".", "signature is empty"},
		{"bad alias", signedBadAlias, "alias"},
		{"card with object", signedWithObject, "object"},
		{"wrong kind", signedWrongKind, "kind"},
		{"topic payload with card kind", signedCardKindTopicPayload, "kind"},
		{"no payload", signedNoPayload, "payload"},
		{"publisher not key fingerprint", signedForeignPublisher, "publisher"},
		{"over direct cap", signedOverDirect, "exceeds 8 direct or 4 relay"},
		{"over relay cap", signedOverRelay, "exceeds 8 direct or 4 relay"},
		{"oversized raw", signedOversized, "raw exceeds 65536 bytes"},
		{"missing expiry", signedNoExpiry, "expiry"},
		{"short public key", signedShortPub, "public key"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseCard(tc.text)
			if err == nil {
				t.Fatalf("ParseCard accepted %q", tc.text[:min(len(tc.text), 40)])
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("ParseCard error = %q, want it to contain %q", err.Error(), tc.want)
			}
		})
	}
}

// TestParseCardAcceptsOldVersionAndExpiredCard checks that version and expiry
// values are not checked by ParseCard.
func TestParseCardAcceptsOldVersionAndExpiredCard(t *testing.T) {
	pub, priv := recTestKey(24)
	now := time.Date(2026, 12, 22, 11, 0, 0, 0, time.UTC)
	body := recTestBody(pub, recKindCard, "", 1, now.Add(-48*time.Hour), recTestCard("hostA",
		&directorypb.AdvertisedAddress{Kind: "direct", Addr: "198.51.100.4:17443"}))

	info, err := ParseCard(cardTestText(t, body, priv))
	if err != nil {
		t.Fatalf("ParseCard(expired old-version card): %v", err)
	}
	if info.Alias != "hostA" {
		t.Errorf("Alias = %q, want hostA", info.Alias)
	}
}

// TestExportCardSigningFailure checks that a signing identity that returns no
// signature makes ExportCard return ErrNoIdentity.
func TestExportCardSigningFailure(t *testing.T) {
	id := &failingIdentity{Identity: newTestIdentity(5)}
	id.SetFailSign(true)

	if _, err := ExportCard(id, "hostA", nil, time.Date(2026, 12, 22, 11, 0, 0, 0, time.UTC)); !errors.Is(err, ErrNoIdentity) {
		t.Fatalf("ExportCard error = %v, want ErrNoIdentity", err)
	}
}

// TestExportCardDoesNotStoreRecordOrVersion checks that ExportCard leaves the
// directory's issued-version state and record set unchanged.
func TestExportCardDoesNotStoreRecordOrVersion(t *testing.T) {
	f := newPubFixture(t)
	if err := f.d.SetPublic(true); err != nil {
		t.Fatalf("SetPublic(true): %v", err)
	}
	f.d.mu.RLock()
	beforeHighest, beforeCount, beforeDirty := f.d.st.highestIssued, len(f.d.st.records), f.d.dirty
	f.d.mu.RUnlock()

	if _, err := ExportCard(f.id, "hostA", []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"},
	}, f.now().Add(48*time.Hour)); err != nil {
		t.Fatalf("ExportCard: %v", err)
	}

	f.d.mu.RLock()
	afterHighest, afterCount, afterDirty := f.d.st.highestIssued, len(f.d.st.records), f.d.dirty
	f.d.mu.RUnlock()
	if afterHighest != beforeHighest {
		t.Errorf("highest issued version = %d, want unchanged %d", afterHighest, beforeHighest)
	}
	if afterCount != beforeCount {
		t.Errorf("record count = %d, want unchanged %d", afterCount, beforeCount)
	}
	if afterDirty != beforeDirty {
		t.Errorf("dirty = %v, want unchanged %v", afterDirty, beforeDirty)
	}
}
