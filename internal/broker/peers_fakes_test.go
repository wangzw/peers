package broker

import (
	"context"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
)

var (
	_ PairingOps    = (*pairing.Pairing)(nil)
	_ PairingOps    = (*fakePairing)(nil)
	_ PeerLinks     = (*fakePeerLinks)(nil)
	_ BrokerCatalog = (*fakeCatalog)(nil)
)

type fakePairing struct {
	mu    sync.Mutex
	peers []pairing.Peer

	connectFn func(ctx context.Context, address, key string) (pairing.Peer, string, error)
	keyFn     func() (string, time.Time, []string, error)
	unpairErr error

	calls        []string
	keys         []string // keys Connect received; kept out of calls so logs stay key-free
	keyLifetimes []time.Duration
	fingerprint  pairing.Fingerprint
}

func (f *fakePairing) recordLocked(call string) { f.calls = append(f.calls, call) }

func (f *fakePairing) Peers() []pairing.Peer {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked("Peers")
	return append([]pairing.Peer(nil), f.peers...)
}

func (f *fakePairing) Fingerprint() pairing.Fingerprint {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked("Fingerprint")
	return f.fingerprint
}

func (f *fakePairing) Alias(fp pairing.Fingerprint) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked("Alias")
	for _, p := range f.peers {
		if p.Fingerprint == fp {
			if p.Alias != "" {
				return p.Alias, true
			}
			return FingerprintPrefix(fp), true
		}
	}
	return "", false
}

func (f *fakePairing) IsPeer(fp pairing.Fingerprint) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked("IsPeer")
	for _, p := range f.peers {
		if p.Fingerprint == fp {
			return true
		}
	}
	return false
}

func (f *fakePairing) Role(fp pairing.Fingerprint) pairing.Role {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked("Role")
	for _, p := range f.peers {
		if p.Fingerprint == fp {
			return p.Role
		}
	}
	return pairing.RoleUnknown
}

func (f *fakePairing) Connect(ctx context.Context, address, key string) (pairing.Peer, string, error) {
	f.mu.Lock()
	f.recordLocked("Connect " + address)
	f.keys = append(f.keys, key)
	fn := f.connectFn
	f.mu.Unlock()
	if fn == nil {
		return pairing.Peer{}, "", pairing.ErrNotOpen
	}
	return fn(ctx, address, key)
}

func (f *fakePairing) CreateOneTimeKey(lifetime time.Duration) (key string, expires time.Time, shown []string, err error) {
	f.mu.Lock()
	f.recordLocked("CreateOneTimeKey")
	f.keyLifetimes = append(f.keyLifetimes, lifetime)
	fn := f.keyFn
	f.mu.Unlock()
	if fn == nil {
		return "", time.Time{}, nil, pairing.ErrNotListening
	}
	return fn()
}

func (f *fakePairing) Unpair(fp pairing.Fingerprint) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked("Unpair")
	if f.unpairErr != nil {
		return f.unpairErr
	}
	kept := f.peers[:0]
	for _, p := range f.peers {
		if p.Fingerprint != fp {
			kept = append(kept, p)
		}
	}
	f.peers = kept
	return nil
}

type fakePeerLinks struct {
	mu         sync.Mutex
	status     map[pairing.Fingerprint]PeerLinkStatus
	statusFn   func(fp pairing.Fingerprint) PeerLinkStatus
	pairDialFn func(ctx context.Context, address string, expect []pairing.Fingerprint, run func(pairing.PairConn) error) error
	calls      []string
}

func (f *fakePeerLinks) PairDial(ctx context.Context, address string, expect []pairing.Fingerprint, run func(pairing.PairConn) error) error {
	f.mu.Lock()
	fn := f.pairDialFn
	f.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(ctx, address, expect, run)
}

func (f *fakePeerLinks) Drop(fp pairing.Fingerprint) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "Drop "+fp.String()[:8])
}

func (f *fakePeerLinks) Kick(fp pairing.Fingerprint) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "Kick "+fp.String()[:8])
}

func (f *fakePeerLinks) Status(fp pairing.Fingerprint) PeerLinkStatus {
	f.mu.Lock()
	fn := f.statusFn
	st, ok := f.status[fp]
	f.mu.Unlock()
	if fn != nil {
		return fn(fp)
	}
	if !ok {
		return PeerLinkStatus{}
	}
	return st
}

type fakeCatalog struct {
	cards    map[pairing.Fingerprint][]config.AdvertisedAddr
	usable   func(config.AdvertisedAddr) bool
	nonPeers []*localpb.BrokerInfo
}

func (f *fakeCatalog) CardAddresses(fp pairing.Fingerprint) []config.AdvertisedAddr {
	addrs, ok := f.cards[fp]
	if !ok {
		return nil
	}
	return append([]config.AdvertisedAddr{}, addrs...)
}

// UsableAddress reports what usable says. Without one it counts a direct item
// usable and a relay item not, like a directory with no relay API key.
func (f *fakeCatalog) UsableAddress(addr config.AdvertisedAddr) bool {
	if f.usable != nil {
		return f.usable(addr)
	}
	return addr.Kind == config.AdvertisedKindDirect
}

func (f *fakeCatalog) NonPeers() []*localpb.BrokerInfo {
	return append([]*localpb.BrokerInfo(nil), f.nonPeers...)
}

func auditsOf(cfg *fakeConfig, kind config.EventKind) []config.Event {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	var out []config.Event
	for _, e := range cfg.audits {
		if e.Event == kind {
			out = append(out, e)
		}
	}
	return out
}

func withPeers(p *fakePairing, l *fakePeerLinks) func(*Deps) {
	return func(d *Deps) {
		d.Pairing = p
		d.PeerLinks = l
	}
}

func fp(b byte) pairing.Fingerprint {
	var f pairing.Fingerprint
	for i := range f {
		f[i] = b
	}
	return f
}

// fakeLinkEvents is the tracker's link seam: it records the callbacks the
// tracker registers and the peers it kicks, and delivers events on request.
type fakeLinkEvents struct {
	mu        sync.Mutex
	status    map[peerID]PeerLinkStatus
	onUp      func(peerID, []byte)
	onDown    func(peerID)
	onFailure func(peerID, PeerFailureReport)
	kicks     []peerID
}

func newFakeLinkEvents() *fakeLinkEvents {
	return &fakeLinkEvents{status: make(map[peerID]PeerLinkStatus)}
}

func (f *fakeLinkEvents) Subscribe(onUp func(peerID, []byte), onDown func(peerID)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onUp, f.onDown = onUp, onDown
}

func (f *fakeLinkEvents) OnFailure(fn func(peerID, PeerFailureReport)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onFailure = fn
}

func (f *fakeLinkEvents) Status(peer peerID) PeerLinkStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.status[peer]
}

func (f *fakeLinkEvents) Kick(peer peerID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.kicks = append(f.kicks, peer)
}

// SetStatus sets the status Status returns for peer.
func (f *fakeLinkEvents) SetStatus(peer peerID, st PeerLinkStatus) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.status[peer] = st
}

// Up delivers an up event. It does nothing when the tracker never subscribed.
func (f *fakeLinkEvents) Up(peer peerID) {
	f.mu.Lock()
	fn := f.onUp
	f.mu.Unlock()
	if fn != nil {
		fn(peer, nil)
	}
}

// Down delivers a down event. It does nothing when the tracker never subscribed.
func (f *fakeLinkEvents) Down(peer peerID) {
	f.mu.Lock()
	fn := f.onDown
	f.mu.Unlock()
	if fn != nil {
		fn(peer)
	}
}

// Report delivers a failure report. It does nothing when the tracker never
// subscribed.
func (f *fakeLinkEvents) Report(peer peerID, r PeerFailureReport) {
	f.mu.Lock()
	fn := f.onFailure
	f.mu.Unlock()
	if fn != nil {
		fn(peer, r)
	}
}

// Kicks returns the peers Kick received.
func (f *fakeLinkEvents) Kicks() []peerID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]peerID(nil), f.kicks...)
}

// fakeReachabilityOps records the hooks the Broker's peer management calls and
// serves reads.
type fakeReachabilityOps struct {
	mu       sync.Mutex
	records  map[peerID]Reachability
	commits  []pairing.Peer
	unpaired []peerID
}

func newFakeReachabilityOps() *fakeReachabilityOps {
	return &fakeReachabilityOps{records: make(map[peerID]Reachability)}
}

func (f *fakeReachabilityOps) Reachability(peer peerID) (Reachability, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.records[peer]
	return r, ok
}

func (f *fakeReachabilityOps) PairingCommitted(peer pairing.Peer) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commits = append(f.commits, peer)
}

func (f *fakeReachabilityOps) PairingUnpaired(peer peerID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unpaired = append(f.unpaired, peer)
}

// Commits returns the peers PairingCommitted received.
func (f *fakeReachabilityOps) Commits() []pairing.Peer {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]pairing.Peer(nil), f.commits...)
}

// Unpaired returns the peers PairingUnpaired received.
func (f *fakeReachabilityOps) Unpaired() []peerID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]peerID(nil), f.unpaired...)
}

var (
	_ reachabilityOps  = (*fakeReachabilityOps)(nil)
	_ reachabilityLink = (*fakeLinkEvents)(nil)
)
