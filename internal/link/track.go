package link

import "github.com/wangzw/peers/internal/pairing"

// Track creates or rebuilds the link record for peer from the role the peer
// table gives, closing an existing connection with it and clearing a rejected
// state. With role dialer it begins dialing at once; with role acceptor it
// records the peer and dials nothing; a peer not in the peer table removes any
// record and dials nothing. It does nothing before Start or after Close, and is
// safe for concurrent use like Kick and Drop.
func (l *Link) Track(peer Fingerprint) {
	for {
		l.mu.Lock()
		if !l.started || l.closed {
			l.mu.Unlock()
			return
		}
		l.mu.Unlock()

		// End what Drop ends for the peer: its dial loop, a direct probe, the
		// current connection, its file-transfer connections and any handshake
		// install in flight; Drop advances the drop generation.
		l.Drop(peer)

		role := l.peers.Role(peer)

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
			l.records[peer] = &record{fp: peer, role: role, phase: PhaseDialing, kick: make(chan struct{}, 1)}
		case pairing.RoleAcceptor:
			l.records[peer] = &record{fp: peer, role: role, phase: PhaseWaiting, kick: make(chan struct{}, 1)}
		}
		l.mu.Unlock()

		if role == pairing.RoleDialer {
			l.startDialLoop(peer, nil, nil, false)
		}
		return
	}
}
