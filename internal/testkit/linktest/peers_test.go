package linktest

import (
	"context"
	"crypto/ed25519"
	"net"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// TestRelayAddressAndIntroduceRelayed checks that the relay address names the
// acceptor's rendezvous id and that IntroduceRelayed makes it the dialer's only
// candidate.
func TestRelayAddressAndIntroduceRelayed(t *testing.T) {
	dialer := NewFakePeers(t)
	acceptor := NewFakePeers(t)
	const relay = "r1.example:17444"

	if got := RelayAddress(relay, [32]byte(acceptor.Fingerprint())); got == "" {
		t.Fatal("RelayAddress returned an empty address")
	}
	addr := IntroduceRelayed(dialer, acceptor, "d", "a", relay)
	if addr == "" {
		t.Fatal("IntroduceRelayed returned an empty address")
	}
	gotRelay, id, err := relayaddr.Parse(addr)
	if err != nil {
		t.Fatalf("the introduced address does not parse: %v", err)
	}
	wantID, err := relayaddr.ID(relay, [32]byte(acceptor.Fingerprint()))
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	if gotRelay != relay || id != wantID {
		t.Fatalf("address = %q/%q, want %q/%q", gotRelay, id, relay, wantID)
	}

	addrs, relationship, last := dialer.Candidates(acceptor.Fingerprint())
	if len(addrs) != 1 || addrs[0] != addr || relationship != nil || last != "" {
		t.Fatalf("dialer candidates = %v, relationship %v, last %q, want only %q", addrs, relationship, last, addr)
	}
	if role := acceptor.Role(dialer.Fingerprint()); role != pairing.RoleAcceptor {
		t.Fatalf("acceptor role in the pair = %v, want RoleAcceptor", role)
	}
}

// TestIdentityFingerprintMatchesPairing checks that a fake identity's
// fingerprint matches pairing's derivation over both the public key and the
// certificate.
func TestIdentityFingerprintMatchesPairing(t *testing.T) {
	id := NewIdentity(t)
	if len(id.PublicKey) != ed25519.PublicKeySize {
		t.Fatalf("public key length = %d, want %d", len(id.PublicKey), ed25519.PublicKeySize)
	}
	if got := pairing.FingerprintOf(id.PublicKey); got != id.Fingerprint {
		t.Fatalf("FingerprintOf(PublicKey) = %s, want %s", got, id.Fingerprint)
	}
	if got := pairing.FingerprintOf(id.Leaf.RawSubjectPublicKeyInfo); got != id.Fingerprint {
		t.Fatalf("FingerprintOf(subject public key info) = %s, want %s", got, id.Fingerprint)
	}

	other := NewIdentity(t)
	if other.Fingerprint == id.Fingerprint {
		t.Fatal("two identities share a fingerprint")
	}
}

// TestFakePeersCandidatesOrder checks that Candidates orders observed direct
// addresses before static candidates and then observed relay addresses,
// deduplicating them and skipping other kinds and invalid relay addresses.
func TestFakePeersCandidatesOrder(t *testing.T) {
	peers := NewFakePeers(t)
	dialPeer := NewIdentity(t).Fingerprint
	acceptorPeer := NewIdentity(t).Fingerprint
	validRelay := relayaddr.Format("r.example:17444", strings.Repeat("a", relayaddr.IDLength))

	peers.Add(dialPeer, pairing.RoleDialer, "acceptor", "a", "b")
	peers.ObservePeerAddresses(dialPeer, []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "c"},
		{Kind: "future", Addr: "x"},
		{Kind: config.AdvertisedKindDirect, Addr: "a"},
		{Kind: config.AdvertisedKindRelay, Addr: validRelay},
		{Kind: config.AdvertisedKindRelay, Addr: validRelay},
		{Kind: config.AdvertisedKindRelay, Addr: "relay://not a relay"},
	})

	got, relationship, last := peers.Candidates(dialPeer)
	want := []string{"c", "a", "b", validRelay}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Candidates() = %v, want %v", got, want)
	}
	if relationship != nil {
		t.Fatalf("Candidates() relationship = %v, want nil", relationship)
	}
	if last != "" {
		t.Fatalf("Candidates() last = %q, want empty", last)
	}

	peers.ObserveConnected(dialPeer, "192.0.2.7:17443")
	if _, _, last := peers.Candidates(dialPeer); last != "192.0.2.7:17443" {
		t.Fatalf("Candidates() last = %q, want the observed address", last)
	}

	peers.Add(acceptorPeer, pairing.RoleAcceptor, "dialer")
	got, relationship, last = peers.Candidates(acceptorPeer)
	if len(got) != 0 || relationship != nil || last != "" {
		t.Fatalf("acceptor peer Candidates() = %v, %v, %q; want empty", got, relationship, last)
	}
	peers.SetCandidates(acceptorPeer, []string{"acceptor.example:17443"}, []string{"acceptor.example:17443"}, "last.example:17443")
	got, relationship, last = peers.Candidates(acceptorPeer)
	if !reflect.DeepEqual(got, []string{"acceptor.example:17443"}) ||
		!reflect.DeepEqual(relationship, []string{"acceptor.example:17443"}) ||
		last != "last.example:17443" {
		t.Fatalf("acceptor peer Candidates() = %v, %v, %q; want configured values", got, relationship, last)
	}

	unknown := NewIdentity(t).Fingerprint
	if addrs, relationship, last := peers.Candidates(unknown); addrs != nil || relationship != nil || last != "" {
		t.Fatalf("unknown peer Candidates() = %v, %v, %q; want empty", addrs, relationship, last)
	}
}

type memFrame struct {
	kind    uint32
	payload []byte
}

type memPairConn struct {
	fingerprint pairing.Fingerprint
	remote      string

	in  <-chan memFrame
	out chan<- memFrame

	mu     sync.Mutex
	unread []memFrame
	closed chan struct{}
	once   sync.Once
}

func (c *memPairConn) PeerFingerprint() pairing.Fingerprint { return c.fingerprint }

func (c *memPairConn) PeerPublicKey() []byte { return nil }

func (c *memPairConn) RemoteAddr() string { return c.remote }

const memProtocolVersion uint32 = 1

func (c *memPairConn) ProtocolVersion() uint32 { return memProtocolVersion }

func (c *memPairConn) Send(ctx context.Context, kind uint32, payload []byte) error {
	frame := memFrame{kind: kind, payload: append([]byte(nil), payload...)}
	select {
	case c.out <- frame:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.closed:
		return net.ErrClosed
	}
}

func (c *memPairConn) Receive(ctx context.Context) (uint32, []byte, error) {
	c.mu.Lock()
	if n := len(c.unread); n > 0 {
		frame := c.unread[n-1]
		c.unread = c.unread[:n-1]
		c.mu.Unlock()
		return frame.kind, frame.payload, nil
	}
	c.mu.Unlock()
	select {
	case frame := <-c.in:
		return frame.kind, frame.payload, nil
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	case <-c.closed:
		return 0, nil, net.ErrClosed
	}
}

func (c *memPairConn) Unread(kind uint32, payload []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.unread = append(c.unread, memFrame{kind: kind, payload: append([]byte(nil), payload...)})
}

func (c *memPairConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

// TestFakePairAcceptAndRunInterlock checks that the two fake pairing flows
// complete against each other and record each side's role and alias.
func TestFakePairAcceptAndRunInterlock(t *testing.T) {
	dialer := NewFakePeers(t)
	acceptor := NewFakePeers(t)

	dialToAcceptor := make(chan memFrame, 8)
	acceptorToDial := make(chan memFrame, 8)
	dialConn := &memPairConn{
		fingerprint: acceptor.Fingerprint(),
		remote:      "127.0.0.1:1",
		in:          acceptorToDial,
		out:         dialToAcceptor,
		closed:      make(chan struct{}),
	}
	acceptConn := &memPairConn{
		fingerprint: dialer.Fingerprint(),
		remote:      "127.0.0.1:2",
		in:          dialToAcceptor,
		out:         acceptorToDial,
		closed:      make(chan struct{}),
	}

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()

	errs := make(chan error, 2)
	go func() {
		err := FakePairRun(dialer, "acceptor")(dialConn)
		if err == nil {
			err = dialConn.Send(ctx, kindHello, nil)
		}
		errs <- err
	}()
	go func() {
		errs <- FakePairAccept(acceptor, "dialer")(acceptConn)
	}()
	for i := 0; i < 2; i++ {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatalf("fake pairing flow: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("fake pairing flow timed out")
		}
	}

	if got := dialer.Role(acceptor.Fingerprint()); got != pairing.RoleDialer {
		t.Fatalf("dialer peer role = %v, want %v", got, pairing.RoleDialer)
	}
	if got := acceptor.Role(dialer.Fingerprint()); got != pairing.RoleAcceptor {
		t.Fatalf("acceptor peer role = %v, want %v", got, pairing.RoleAcceptor)
	}
	if got, ok := dialer.Alias(acceptor.Fingerprint()); !ok || got != "acceptor" {
		t.Fatalf("dialer-side alias = %q, %v, want %q, true", got, ok, "acceptor")
	}
	if got, ok := acceptor.Alias(dialer.Fingerprint()); !ok || got != "dialer" {
		t.Fatalf("acceptor-side alias = %q, %v, want %q, true", got, ok, "dialer")
	}

	kind, _, err := acceptConn.Receive(ctx)
	if err != nil {
		t.Fatalf("reading the unread Hello: %v", err)
	}
	if kind != kindHello {
		t.Fatalf("unread frame kind = %d, want %d", kind, kindHello)
	}
}

// TestFakePeersAddressLookups checks the peer-table lookups the address
// resolution adds to the fake.
func TestFakePeersAddressLookups(t *testing.T) {
	peers := NewFakePeers(t)
	a := NewIdentity(t).Fingerprint
	b := NewIdentity(t).Fingerprint
	empty := NewIdentity(t).Fingerprint
	c := NewIdentity(t).Fingerprint
	peers.Add(a, pairing.RoleAcceptor, "hostA")
	peers.Add(b, pairing.RoleAcceptor, "hostB")
	peers.Add(empty, pairing.RoleAcceptor, "")
	peers.Add(c, pairing.RoleAcceptor, "hostB")

	if got, ok := peers.Alias(a); !ok || got != "hostA" {
		t.Errorf("Alias(a) = (%q, %v), want (hostA, true)", got, ok)
	}
	if got, ok := peers.Alias(empty); !ok || got != empty.String()[:12] {
		t.Errorf("Alias(empty alias) = (%q, %v), want (%q, true)", got, ok, empty.String()[:12])
	}
	if _, ok := peers.Alias(pairing.Fingerprint{}); ok {
		t.Error("Alias(unknown) returned ok=true")
	}

	wantPeers := []pairing.Fingerprint{b, c}
	sort.Slice(wantPeers, func(i, j int) bool { return wantPeers[i].String() < wantPeers[j].String() })
	if got := peers.PeersWithAlias("hostB"); !reflect.DeepEqual(got, wantPeers) {
		t.Errorf("PeersWithAlias(hostB) = %v, want %v", got, wantPeers)
	}
	if got, want := peers.PeersWithAlias(empty.String()[:12]), []pairing.Fingerprint{empty}; !reflect.DeepEqual(got, want) {
		t.Errorf("PeersWithAlias(prefix) = %v, want %v", got, want)
	}
	if got := peers.PeersWithAlias("nobody"); len(got) != 0 {
		t.Errorf("PeersWithAlias(nobody) = %v, want empty", got)
	}

	if got, want := peers.PeersWithPrefix(a.String()), []pairing.Fingerprint{a}; !reflect.DeepEqual(got, want) {
		t.Errorf("PeersWithPrefix(a) = %v, want %v", got, want)
	}
	if got, want := peers.PeersWithPrefix(strings.ToUpper(b.String())), []pairing.Fingerprint{b}; !reflect.DeepEqual(got, want) {
		t.Errorf("PeersWithPrefix(uppercase b) = %v, want %v", got, want)
	}
	all := peers.PeersWithPrefix("")
	if len(all) != 4 {
		t.Fatalf("PeersWithPrefix(\"\") returned %d peers, want 4", len(all))
	}
	for i := 1; i < len(all); i++ {
		if all[i-1].String() >= all[i].String() {
			t.Errorf("PeersWithPrefix is not sorted: %v", all)
			break
		}
	}
}
