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

	calls       []string
	keys        []string // keys Connect received; kept out of calls so logs stay key-free
	fingerprint pairing.Fingerprint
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

func (f *fakePairing) CreateOneTimeKey() (key string, expires time.Time, shown []string, err error) {
	f.mu.Lock()
	f.recordLocked("CreateOneTimeKey")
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
