package pairing

import (
	"fmt"
	"net"
)

// AddFromCard commits c as a peer on which this side has role, with c.Addresses
// as its recorded addresses whichever the role, replacing an entry with the
// same fingerprint, writes peers.json, and records c.Alias as the observed
// alias and, when it meets the alias rules, with the relationship as the alias
// when added. replaced reports a replaced entry; broker then closes its link.
// It returns ErrOwnCard for this Broker's own fingerprint. A card with no direct
// or relay item is committed as any other, with an empty recorded list,
// whichever the role. In an in-memory configuration it commits in memory only.
func (p *Pairing) AddFromCard(c CardInfo, role Role) (replaced bool, err error) {
	if p == nil || p.peers == nil || p.identity == nil {
		return false, ErrNotOpen
	}
	if role != RoleDialer && role != RoleAcceptor {
		return false, fmt.Errorf("invalid role %d", role)
	}
	if c.Fingerprint == p.identity.fingerprint() {
		return false, ErrOwnCard
	}
	if err := checkCardPublicKey(c); err != nil {
		return false, err
	}
	entry := peerEntry{
		rel: peerRelationship{
			fingerprint: c.Fingerprint,
			publicKey:   append([]byte(nil), c.PublicKey...),
			role:        role,
			pairedAt:    p.now(),
			recorded:    adoptKnown(c.Addresses),
		},
		obs: peerObservation{alias: normalizeAlias(c.Alias)},
	}
	if validAlias(c.Alias) {
		entry.rel.aliasWhenAdded = c.Alias
	}
	obsErr := p.prepareObservedWrite()
	return p.peers.putWith(entry, obsErr)
}

func checkCardPublicKey(c CardInfo) error {
	if len(c.PublicKey) != 32 {
		return fmt.Errorf("card public key has length %d, want 32", len(c.PublicKey))
	}
	if got := fingerprintOfPublicKey(c.PublicKey); got != c.Fingerprint {
		return fmt.Errorf("card fingerprint %s does not match public key %s", c.Fingerprint, fingerprintHex(got))
	}
	return nil
}

// PeerAtPairingAddress returns the persisted peer this side paired with by a
// pairing key at the canonical form of address; a peer added from a card has no
// pairing address and never matches. ok is false when there is none, for an
// ephemeral entry, when the address does not parse or when the configuration
// keeps records in memory.
func (p *Pairing) PeerAtPairingAddress(address string) (peer Peer, ok bool) {
	if p == nil || p.peers == nil || p.peers.path == "" {
		return Peer{}, false
	}
	dialAddr, _, err := parseConnectAddress(address)
	if err != nil {
		return Peer{}, false
	}
	if !isRelayAddress(dialAddr) {
		if host, _, splitErr := net.SplitHostPort(dialAddr); splitErr == nil && nonCanonicalNumericHost(host) {
			return Peer{}, false
		}
	}
	entry, ok := p.peers.peerAtPairingAddress(canonicalPairingAddress(dialAddr))
	if !ok {
		return Peer{}, false
	}
	return entry.toPeer(), true
}

func canonicalPairingAddress(addr string) string {
	if isRelayAddress(addr) {
		if canonical, ok := canonicalRelayAddr(addr); ok {
			return canonical
		}
		return addr
	}
	return CanonicalAddress(addr)
}

func (t *peerTable) peerAtPairingAddress(canonical string) (peerEntry, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var matches []Fingerprint
	for fp, e := range t.peers {
		if e.ephemeral || e.rel.pairingAddr == "" {
			continue
		}
		if canonicalPairingAddress(e.rel.pairingAddr) == canonical {
			matches = append(matches, fp)
		}
	}
	if len(matches) == 0 {
		return peerEntry{}, false
	}
	sortFingerprints(matches)
	return t.peers[matches[0]].clone(), true
}
