package link

import "github.com/wangzw/peers/internal/pairing"

// Track creates or rebuilds the link record for peer from the role the peer
// table gives, closing an existing connection with it and clearing a rejected
// or stopped state. With role dialer, replacing a peer whose link is
// established is a link loss and begins the link-loss window of
// link.redial_for with the reconnect grace period and the waits of an
// interruption; otherwise it begins the card window of link.redial_for with a
// round at once, waits doubling from link.reconnect_min and no reconnect grace
// period. With role acceptor it records the peer and dials nothing; a peer not
// in the peer table removes any record and dials nothing. It does nothing
// before Start or after Close, and is safe for concurrent use like Kick and
// Drop.
func (l *Link) Track(peer Fingerprint) {
	established := false
	for {
		l.mu.Lock()
		if !l.started || l.closed {
			l.mu.Unlock()
			return
		}
		l.mu.Unlock()

		// End what Drop ends for the peer: its dial loop, a direct probe, the
		// current connection, its file-transfer connections and any handshake
		// install in flight; Drop advances the drop generation. An established
		// link it closes is a link loss, kept across a rebuild retry.
		if l.dropPeer(peer) {
			established = true
		}

		role := l.peers.Role(peer)
		cfg := l.readWindowConfig()

		l.mu.Lock()
		if !l.started || l.closed {
			l.mu.Unlock()
			return
		}
		if l.records[peer] != nil {
			// A connection installed or another Track rebuilt the record after
			// Drop removed the old one; end it and rebuild again.
			l.mu.Unlock()
			continue
		}
		switch role {
		case pairing.RoleDialer:
			rec := &record{fp: peer, role: role, phase: PhaseDialing, kick: make(chan struct{}, 1)}
			l.records[peer] = rec
			kind := windowTrack
			if established {
				kind = windowLinkLoss
			}
			l.beginWindowLocked(rec, l.clock.Now(), kind, cfg)
		case pairing.RoleAcceptor:
			l.records[peer] = &record{fp: peer, role: role, phase: PhaseWaiting, kick: make(chan struct{}, 1)}
		}
		l.mu.Unlock()
		return
	}
}
