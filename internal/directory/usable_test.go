package directory

import (
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// TestUsableAddress checks the item kinds and spellings UsableAddress accepts
// and whether the relay API key of the item's relay is required.
func TestUsableAddress(t *testing.T) {
	const relay = "relay.example:17443"
	id, err := relayaddr.ID(relay, [32]byte{1})
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	relayAddr := relayaddr.Format(relay, id)
	otherID, err := relayaddr.ID("other.example:17443", [32]byte{2})
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	otherRelayAddr := relayaddr.Format("other.example:17443", otherID)

	settings := newFakeSettings(t.TempDir())
	settings.SetRelayKey(relay)
	d := &Directory{settings: settings}

	cases := []struct {
		name string
		item config.AdvertisedAddr
		want bool
	}{
		{"legal direct", config.AdvertisedAddr{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"}, true},
		{"malformed direct", config.AdvertisedAddr{Kind: config.AdvertisedKindDirect, Addr: "no-port"}, false},
		{"legal relay with a key", config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: relayAddr}, true},
		{"legal relay without a key", config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: otherRelayAddr}, false},
		{"malformed relay", config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: relay}, false},
		{"unknown kind", config.AdvertisedAddr{Kind: "future", Addr: "198.51.100.4:17443"}, false},
	}
	for _, tc := range cases {
		if got := d.UsableAddress(tc.item); got != tc.want {
			t.Errorf("%s: UsableAddress(%+v) = %v, want %v", tc.name, tc.item, got, tc.want)
		}
	}
}

// TestUsableAddressAsksCanonicalRelay checks that UsableAddress asks
// HasRelayKey with the canonical relay host:port for a non-canonical spelling.
func TestUsableAddressAsksCanonicalRelay(t *testing.T) {
	const relay = "relay.example:17443"
	id, err := relayaddr.ID(relay, [32]byte{1})
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	nonCanonical := relayaddr.Format("RELAY.Example:17443", strings.ToUpper(id))

	settings := newFakeSettings(t.TempDir())
	settings.SetRelayKey(relay)
	d := &Directory{settings: settings}

	if !d.UsableAddress(config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: nonCanonical}) {
		t.Fatalf("UsableAddress(%q) = false, want true", nonCanonical)
	}
	asked := settings.RelayKeyQueries()
	if len(asked) != 1 || asked[0] != relay {
		t.Errorf("HasRelayKey asked %v, want [%q]", asked, relay)
	}
}

// TestUsableAddressWithAsksCanonicalRelay checks that UsableAddressWith passes
// hasRelayKey the canonical relay host:port for a non-canonical relay spelling.
func TestUsableAddressWithAsksCanonicalRelay(t *testing.T) {
	const relay = "relay.example:17443"
	id, err := relayaddr.ID(relay, [32]byte{1})
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	nonCanonical := relayaddr.Format("RELAY.Example:17443", strings.ToUpper(id))
	var asked []string
	got := UsableAddressWith(
		config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: nonCanonical},
		func(askedRelay string) bool {
			asked = append(asked, askedRelay)
			return askedRelay == relay
		},
	)
	if !got {
		t.Fatalf("UsableAddressWith(%q) = false, want true", nonCanonical)
	}
	if len(asked) != 1 || asked[0] != relay {
		t.Errorf("hasRelayKey asked %v, want [%q]", asked, relay)
	}
}

// TestRecognizeRelayExported checks that RecognizeRelay returns what the
// recognition helper returns.
func TestRecognizeRelayExported(t *testing.T) {
	const relay = "relay.example:17443"
	id, err := relayaddr.ID(relay, [32]byte{1})
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	inputs := []string{
		relayaddr.Format(relay, id),
		relayaddr.Format("RELAY.Example:17443", strings.ToUpper(id)),
		relay,
		"",
		"not an address",
	}
	for _, in := range inputs {
		wantCanon, wantRelay, wantOK := recognizeRelay(in)
		gotCanon, gotRelay, gotOK := RecognizeRelay(in)
		if gotCanon != wantCanon || gotRelay != wantRelay || gotOK != wantOK {
			t.Errorf("RecognizeRelay(%q) = %q, %q, %v; want %q, %q, %v",
				in, gotCanon, gotRelay, gotOK, wantCanon, wantRelay, wantOK)
		}
	}
}
