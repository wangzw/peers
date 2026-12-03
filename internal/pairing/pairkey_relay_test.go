package pairing

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing/pairingpb"
	"github.com/wangzw/peers/internal/relayaddr"
)

const relayTestRendezvousID = "0123456789abcdefghjkmnpqrstvwxyz"

// TestOneTimeKeyNotListeningWithoutRelayRegistration checks that an empty listen
// address without a relay registration is still ErrNotListening and adds no key.
func TestOneTimeKeyNotListeningWithoutRelayRegistration(t *testing.T) {
	cases := []struct {
		name    string
		install func(*Pairing)
	}{
		{"no query", func(*Pairing) {}},
		{"query false", func(p *Pairing) { p.SetRelayRegistered(func() bool { return false }) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newHSClock()
			s := newHSSettings(t)
			s.listen = ""
			p := hsNewPairing(t, s, &hsTransport{}, clk)
			tc.install(p)

			key, expires, shown, err := p.CreateOneTimeKey()
			if !errors.Is(err, ErrNotListening) {
				t.Fatalf("CreateOneTimeKey error = %v, want ErrNotListening", err)
			}
			if key != "" || !expires.IsZero() || shown != nil {
				t.Fatalf("CreateOneTimeKey returned key=%q expires=%v shown=%v on failure", key, expires, shown)
			}
			if got := len(p.keys.keys); got != 0 {
				t.Fatalf("%d keys were generated while not listening", got)
			}
		})
	}
}

// TestOneTimeKeyNotListeningWithRelayRegistration checks that a held relay
// registration lets an unlistening Broker create a key and shows the relay items
// only, in order and canonical.
func TestOneTimeKeyNotListeningWithRelayRegistration(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	s.listen = ""
	s.hostname = "remote"
	canonical := relayaddr.Format("relay.example:17444", relayTestRendezvousID)
	setAdvertised(s,
		direct("192.0.2.20:17443"),
		config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: "RELAY://Relay.Example:17444/" + strings.ToUpper(relayTestRendezvousID)},
		config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: "relay.example:17444"},
		config.AdvertisedAddr{Kind: "future", Addr: "x.example:17443"},
	)
	p := hsNewPairing(t, s, &hsTransport{}, clk)
	p.SetRelayRegistered(func() bool { return true })

	key, expires, shown, err := p.CreateOneTimeKey()
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	if !validKeyShape(key) {
		t.Fatalf("key = %q, want four groups of four Crockford Base32 characters", key)
	}
	if expires.IsZero() {
		t.Fatal("expires is zero, want a one-time key expiry")
	}
	want := []string{"remote(" + canonical + ")"}
	if len(shown) != len(want) {
		t.Fatalf("shown = %v, want %v", shown, want)
	}
	for i := range want {
		if shown[i] != want[i] {
			t.Fatalf("shown[%d] = %q, want %q", i, shown[i], want[i])
		}
	}
	if got := len(p.keys.keys); got != 1 || p.keys.keys[0].key != key {
		t.Fatalf("key table = %+v, want one entry for %q", p.keys.keys, key)
	}
}

// TestOneTimeKeyListeningShowsDirectAndRelay checks that a listening Broker
// shows its direct and relay items in list order, skipping the items that are
// not showable, and never consults the relay query.
func TestOneTimeKeyListeningShowsDirectAndRelay(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	s.hostname = "nodeA"
	canonical := relayaddr.Format("relay.example:17444", relayTestRendezvousID)
	setAdvertised(s,
		direct("192.0.2.20:17443"),
		config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: "RELAY://Relay.Example:17444/" + relayTestRendezvousID},
		direct(""),
		config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: "relay.example:17444"},
		config.AdvertisedAddr{Kind: "future", Addr: "x.example:17443"},
		direct("[2001:db8::1]:17443"),
	)
	p := hsNewPairing(t, s, &hsTransport{}, clk)
	p.SetRelayRegistered(func() bool {
		t.Fatal("the relay query was consulted while the Broker listens")
		return false
	})

	_, _, shown, err := p.CreateOneTimeKey()
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	want := []string{
		"nodeA(192.0.2.20:17443)",
		"nodeA(" + canonical + ")",
		"nodeA([2001:db8::1]:17443)",
	}
	if len(shown) != len(want) {
		t.Fatalf("shown = %v, want %v", shown, want)
	}
	for i := range want {
		if shown[i] != want[i] {
			t.Fatalf("shown[%d] = %q, want %q", i, shown[i], want[i])
		}
	}
}

// TestOneTimeKeyRelayQueryRunsWithoutLock checks that CreateOneTimeKey calls the
// relay query with none of the pairing locks held.
func TestOneTimeKeyRelayQueryRunsWithoutLock(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	s.listen = ""
	p := hsNewPairing(t, s, &hsTransport{}, clk)

	var relayLockHeld, keyLockHeld, peerLockHeld bool
	p.SetRelayRegistered(func() bool {
		if !p.relayMu.TryLock() {
			relayLockHeld = true
		} else {
			p.relayMu.Unlock()
		}
		if !p.keys.mu.TryLock() {
			keyLockHeld = true
		} else {
			p.keys.mu.Unlock()
		}
		if !p.peers.mu.TryLock() {
			peerLockHeld = true
		} else {
			p.peers.mu.Unlock()
		}
		return true
	})
	if _, _, _, err := p.CreateOneTimeKey(); err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	if relayLockHeld {
		t.Error("the relay query ran while relayMu was held")
	}
	if keyLockHeld {
		t.Error("the relay query ran while keys.mu was held")
	}
	if peerLockHeld {
		t.Error("the relay query ran while peers.mu was held")
	}
}

// TestShownAddressesPairChallengeCarriesEveryItem checks that the acceptor sends
// its advertised list unchanged in PairChallenge, relay items included.
func TestShownAddressesPairChallengeCarriesEveryItem(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	want := []config.AdvertisedAddr{
		direct("192.0.2.20:17443"),
		{Kind: config.AdvertisedKindRelay, Addr: "relay://Relay.Example:17444/" + strings.ToUpper(relayTestRendezvousID)},
		{Kind: "future", Addr: "x.example:17443"},
	}
	setAdvertised(accS, want...)

	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	initTr.raw = aConn
	initTr.afterRun = func(ctx context.Context, raw PairConn) error { return hsSendHello(raw) }
	capture := &challengeCaptureConn{PairConn: bConn}
	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(capture) }()

	if _, _, err := initP.Connect(context.Background(), "127.0.0.1:17443", "STATIC-KEY"); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := awaitAccept(acceptErr); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	got := capture.addresses()
	if len(got) != len(want) {
		t.Fatalf("PairChallenge carries %d addresses, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].GetKind() != want[i].Kind || got[i].GetAddr() != want[i].Addr {
			t.Errorf("address[%d] = kind %q addr %q, want kind %q addr %q", i, got[i].GetKind(), got[i].GetAddr(), want[i].Kind, want[i].Addr)
		}
	}
}

// challengeCaptureConn records the advertised addresses of the PairChallenge an
// acceptor sends.
type challengeCaptureConn struct {
	PairConn
	mu        sync.Mutex
	challenge []*pairingpb.AdvertisedAddress
}

func (c *challengeCaptureConn) Send(ctx context.Context, kind uint32, payload []byte) error {
	if kind == kindPairChallenge {
		var msg pairingpb.PairChallenge
		if err := proto.Unmarshal(payload, &msg); err != nil {
			return err
		}
		c.mu.Lock()
		c.challenge = msg.GetAdvertisedAddresses()
		c.mu.Unlock()
	}
	return c.PairConn.Send(ctx, kind, payload)
}

func (c *challengeCaptureConn) addresses() []*pairingpb.AdvertisedAddress {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.challenge
}
