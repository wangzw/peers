package topic

import "github.com/wangzw/peers/internal/link"

// retainedRoster is one peer's member entries as last known, keyed by this
// side's topic name and then by disambiguator.
type retainedRoster map[string]map[string]Member

// sourceEntries returns the peer's entries for local topic name, and whether
// they come from the current link rather than the retained roster.
func sourceEntries(ps *peerState, retained retainedRoster, name string) (map[string]Member, bool) {
	if ps != nil {
		if d, ok := ps.recv[name]; ok {
			if _, arrived := ps.rostered[d]; arrived {
				return ps.rosters[d], true
			}
		}
	}
	if entries := retained[name]; len(entries) > 0 {
		return entries, false
	}
	if ps != nil {
		if d, ok := ps.sharedTopic(name); ok {
			return ps.rosters[d], true
		}
	}
	return nil, false
}

// retainLocked turns the link's roster into the peer's retained roster. Each
// topic in the intersection keeps the entries the reads were using for it, and
// a link that went down before the peer's TopicDigests arrived leaves the
// retained roster as it was. Callers hold r.mu.Lock.
func (r *Registry) retainLocked(peer link.Fingerprint, ps *peerState) {
	if !r.retainOnDown || !ps.digestsArrived {
		return
	}
	kept := make(retainedRoster, len(ps.shared))
	for d := range ps.shared {
		name := ps.recvName[d]
		if entries, _ := sourceEntries(ps, r.retained[peer], name); len(entries) > 0 {
			kept[name] = entries
		}
	}
	if len(kept) == 0 {
		delete(r.retained, peer)
		return
	}
	r.retained[peer] = kept
	r.enforceRetainedCapLocked(peer, 0)
}

// enforceRetainedCapLocked discards the peer's retained topics, in ascending
// topic-name order, until the retained entries plus current link entries fit
// maxPeerMembers. Entries of the current link are never discarded. Callers hold
// r.mu.Lock.
func (r *Registry) enforceRetainedCapLocked(peer link.Fingerprint, current int) {
	retained := r.retained[peer]
	if retained == nil {
		return
	}
	total := current
	for _, entries := range retained {
		total += len(entries)
	}
	if total <= maxPeerMembers {
		return
	}
	for _, name := range sortedKeys(retained) {
		if total <= maxPeerMembers {
			break
		}
		total -= len(retained[name])
		delete(retained, name)
	}
	if len(retained) == 0 {
		delete(r.retained, peer)
	}
}

// reconcileRetainedLocked deletes the peer's retained topics outside the current
// intersection, once the peer's TopicDigests arrived on this link. Callers hold
// r.mu.Lock.
func (r *Registry) reconcileRetainedLocked(peer link.Fingerprint, ps *peerState) {
	if !r.retainOnDown || !ps.digestsArrived {
		return
	}
	retained := r.retained[peer]
	if retained == nil {
		return
	}
	keep := make(map[string]struct{}, len(ps.shared))
	for d := range ps.shared {
		keep[ps.recvName[d]] = struct{}{}
	}
	for name := range retained {
		if _, ok := keep[name]; !ok {
			delete(retained, name)
		}
	}
	if len(retained) == 0 {
		delete(r.retained, peer)
	}
}

// dropRetainedLocked deletes local topic name's retained entries. Callers hold
// r.mu.Lock.
func (r *Registry) dropRetainedLocked(peer link.Fingerprint, name string) {
	retained := r.retained[peer]
	if retained == nil {
		return
	}
	delete(retained, name)
	if len(retained) == 0 {
		delete(r.retained, peer)
	}
}

// rosterDroppedLocked records that digest d's Roster arrived and was dropped,
// and deletes the topic's retained entries so the topic has none of the peer's
// members until the link is rebuilt. Callers hold r.mu.Lock.
func (r *Registry) rosterDroppedLocked(peer link.Fingerprint, ps *peerState, d [32]byte) {
	ps.rostered[d] = struct{}{}
	r.dropRetainedLocked(peer, ps.recvName[d])
}
