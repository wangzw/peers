package pairing

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/config"
)

// renderedPrefixLen is the number of fingerprint hex digits a peer address
// renders; an empty effective alias is shown and matched under it.
const renderedPrefixLen = 12

const (
	peersFileVersion = 1
	peersFileMode    = 0o600
)

// peerRelationship is the part of a peer entry kept in peers.json in the data
// directory: what a management operation decides and only a management
// operation changes.
type peerRelationship struct {
	fingerprint    Fingerprint
	publicKey      []byte
	role           Role
	pairedAt       time.Time
	aliasWhenAdded string
	pairingAddr    string
	recorded       []config.AdvertisedAddr
}

// peerObservation is the part of a peer entry kept in peers-observed.json in
// the state directory: what a running Broker learns about the peer.
type peerObservation struct {
	alias         string
	peer          []config.AdvertisedAddr
	card          []config.AdvertisedAddr
	lastConnected string
}

type peerEntry struct {
	rel peerRelationship
	obs peerObservation
	// refused is memory only: it is not written to either file, and a change of
	// the mark alone writes nothing.
	refused bool
	// ephemeral reports an entry committed from the other side's ephemeral
	// declaration. It is memory only: an ephemeral entry is not written to
	// either file.
	ephemeral bool
}

func (e *peerEntry) clone() peerEntry {
	c := *e
	c.rel.publicKey = append([]byte(nil), e.rel.publicKey...)
	c.rel.recorded = append([]config.AdvertisedAddr(nil), e.rel.recorded...)
	c.obs.peer = append([]config.AdvertisedAddr(nil), e.obs.peer...)
	c.obs.card = append([]config.AdvertisedAddr(nil), e.obs.card...)
	return c
}

func sameRelationship(a, b *peerRelationship) bool {
	return a.fingerprint == b.fingerprint &&
		bytes.Equal(a.publicKey, b.publicKey) &&
		a.role == b.role &&
		a.pairedAt.Equal(b.pairedAt) &&
		a.aliasWhenAdded == b.aliasWhenAdded &&
		a.pairingAddr == b.pairingAddr &&
		slices.Equal(a.recorded, b.recorded)
}

func sameObservation(a, b *peerObservation) bool {
	return a.alias == b.alias &&
		slices.Equal(a.peer, b.peer) &&
		slices.Equal(a.card, b.card) &&
		a.lastConnected == b.lastConnected
}

func sameEntry(a, b *peerEntry) bool {
	return sameRelationship(&a.rel, &b.rel) &&
		sameObservation(&a.obs, &b.obs) &&
		a.ephemeral == b.ephemeral
}

// clonePeerMap returns a shallow copy of the table map; entries are shared, so
// a caller must clone an entry before changing it.
func clonePeerMap(peers map[Fingerprint]*peerEntry) map[Fingerprint]*peerEntry {
	out := make(map[Fingerprint]*peerEntry, len(peers)+1)
	for fp, e := range peers {
		out[fp] = e
	}
	return out
}

func (e *peerEntry) effectiveAlias() string {
	if e.obs.alias != "" {
		return e.obs.alias
	}
	return e.rel.aliasWhenAdded
}

func (e *peerEntry) toPeer() Peer {
	p := Peer{
		Fingerprint:        e.rel.fingerprint,
		PublicKey:          append([]byte(nil), e.rel.publicKey...),
		Alias:              e.effectiveAlias(),
		Role:               e.rel.role,
		PairedAt:           e.rel.pairedAt,
		AddressListRefused: e.refused,
		Ephemeral:          e.ephemeral,
		FromCard:           e.rel.role == RoleDialer && e.rel.pairingAddr == "",
	}
	p.Candidates = mergeCandidateList(e)
	p.Recorded = make([]string, 0, len(e.rel.recorded))
	for _, a := range e.rel.recorded {
		p.Recorded = append(p.Recorded, a.Addr)
	}
	p.LastConnected = e.obs.lastConnected
	return p
}

// peerTable is the in-memory peer table and its persistence; mu covers the map
// and the file writes.
type peerTable struct {
	mu   sync.Mutex
	path string
	// statePath is the path of peers-observed.json in the state directory; empty
	// when records stay in memory.
	statePath string
	ops       fileOps
	peers     map[Fingerprint]*peerEntry
	// afterRemove is nil in production; tests set it to interleave an update
	// between a removal and the link-drop decision that follows it.
	afterRemove func()
	// afterPut is nil in production; tests set it to interleave a removal
	// between an initiator's commit and the return that reads the committed
	// entry.
	afterPut func(fp Fingerprint)
}

// loadPeerTable reads the relationships from path and the observations from
// statePath; a missing file is empty, and a malformed or inconsistent peers.json
// is ErrStore, never a silent reset. A peers.json written by an earlier release
// is read for the relationship members and addresses.pairing only; its other
// members are ignored and no file is written. A peers-observed.json that cannot
// be parsed or has another format is logged at error level and read as empty.
func loadPeerTable(path, statePath string, ops fileOps) (*peerTable, error) {
	t := &peerTable{
		path:      path,
		statePath: statePath,
		ops:       ops,
		peers:     make(map[Fingerprint]*peerEntry),
	}

	data, missing, err := readFileOrNotExist(path)
	if err != nil {
		return nil, fmt.Errorf("%w: read %s: %w", ErrStore, path, err)
	}
	if missing {
		return t, nil
	}

	var file peersFile
	if err := json.Unmarshal(data, &file); err != nil {
		return nil, fmt.Errorf("%w: parse %s: %v", ErrStore, path, err)
	}
	if file.Version != peersFileVersion {
		return nil, fmt.Errorf("%w: %s has version %d, want %d", ErrStore, path, file.Version, peersFileVersion)
	}

	for i := range file.Peers {
		e, err := file.Peers[i].toEntry()
		if err != nil {
			return nil, fmt.Errorf("%w: %s record %d: %v", ErrStore, path, i, err)
		}
		if _, dup := t.peers[e.rel.fingerprint]; dup {
			return nil, fmt.Errorf("%w: %s has duplicate fingerprint %s", ErrStore, path, fingerprintHex(e.rel.fingerprint))
		}
		t.peers[e.rel.fingerprint] = e
	}

	if statePath != "" {
		obsData, obsMissing, err := readFileOrNotExist(statePath)
		switch {
		case err != nil && errors.Is(err, config.ErrNotOwned):
			return nil, fmt.Errorf("%w: read %s: %w", ErrStore, statePath, err)
		case err != nil:
			slog.Warn(observationsReadFailedEvent, "path", statePath, "error", err)
		case obsMissing:
		default:
			t.loadObserved(obsData)
		}
	}
	return t, nil
}

func (t *peerTable) get(fp Fingerprint) (peerEntry, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	e, ok := t.peers[fp]
	if !ok {
		return peerEntry{}, false
	}
	return e.clone(), true
}

func (t *peerTable) role(fp Fingerprint) Role {
	t.mu.Lock()
	defer t.mu.Unlock()
	if e, ok := t.peers[fp]; ok {
		return e.rel.role
	}
	return RoleUnknown
}

// put inserts or replaces an entry and persists the table before updating
// memory, so a failed write leaves memory unchanged.
func (t *peerTable) put(e peerEntry) (replaced bool, err error) {
	_, replaced, err = t.putCommitted(e)
	return replaced, err
}

// putWith is put with the result of preparing the state directory before the
// table lock was taken.
func (t *peerTable) putWith(e peerEntry, obsErr error) (replaced bool, err error) {
	_, replaced, err = t.putCommittedWith(e, obsErr)
	return replaced, err
}

// putCommitted is put but also returns the entry it committed, so a caller that
// needs the committed values reads them from the same atomic commit rather than
// a second lookup that a concurrent removal could miss.
func (t *peerTable) putCommitted(e peerEntry) (committed peerEntry, replaced bool, err error) {
	return t.putCommittedWith(e, nil)
}

// putCommittedWith is putCommitted with the state directory preparation result
// the caller obtained before taking the table lock.
func (t *peerTable) putCommittedWith(e peerEntry, obsErr error) (committed peerEntry, replaced bool, err error) {
	t.mu.Lock()
	committed, replaced, warn, err := t.putLocked(e, obsErr)
	t.mu.Unlock()
	if err == nil {
		logObservationsWriteFailed(t.statePath, warn)
	}
	if err == nil && t.afterPut != nil {
		t.afterPut(e.rel.fingerprint)
	}
	return committed, replaced, err
}

// putLocked requires t.mu to be held. It returns the entry it committed and any
// failure of the observations write, which never fails the commit.
func (t *peerTable) putLocked(e peerEntry, obsErr error) (committed peerEntry, replaced bool, warn error, err error) {
	if e.rel.role != RoleDialer && e.rel.role != RoleAcceptor {
		return peerEntry{}, false, nil, fmt.Errorf("%w: invalid role %d", ErrStore, e.rel.role)
	}
	if !validAlias(e.rel.aliasWhenAdded) {
		e.rel.aliasWhenAdded = ""
	}
	e.obs.alias = normalizeAlias(e.obs.alias)

	_, replaced = t.peers[e.rel.fingerprint]
	switch e.rel.role {
	case RoleDialer:
		e.rel.recorded = adoptKnown(e.rel.recorded)
		e.obs.peer = adoptKnown(e.obs.peer)
		e.obs.card = adoptKnown(e.obs.card)
		if e.obs.lastConnected == "" && e.rel.pairingAddr != "" {
			e.obs.lastConnected = e.rel.pairingAddr
		}
	case RoleAcceptor:
		e.rel.recorded = adoptKnown(e.rel.recorded)
		e.rel.pairingAddr = ""
		e.obs.peer = adoptKnown(e.obs.peer)
		e.obs.card = nil
		e.obs.lastConnected = ""
	}

	next := clonePeerMap(t.peers)
	entry := e.clone()
	next[e.rel.fingerprint] = &entry
	warn, err = t.commitLocked(next, obsErr)
	if err != nil {
		return peerEntry{}, replaced, nil, err
	}
	return entry, replaced, warn, nil
}

// commitLocked requires t.mu to be held. It writes peers.json first and
// peers-observed.json after it, so a failure between the two leaves the
// relationship authoritative, and then updates memory.
func (t *peerTable) commitLocked(next map[Fingerprint]*peerEntry, obsErr error) (warn error, err error) {
	if err := t.writeRelationshipsLocked(next); err != nil {
		return nil, err
	}
	warn = t.writeObservationsLocked(next, obsErr)
	t.peers = next
	return warn, nil
}

func (t *peerTable) remove(fp Fingerprint) (removed *peerEntry, existed bool, err error) {
	return t.removeWith(fp, nil)
}

// removeWith is remove with the state directory preparation result.
func (t *peerTable) removeWith(fp Fingerprint, obsErr error) (removed *peerEntry, existed bool, err error) {
	t.mu.Lock()
	entry, ok := t.peers[fp]
	if !ok {
		t.mu.Unlock()
		return nil, false, nil
	}
	next := clonePeerMap(t.peers)
	delete(next, fp)
	warn, err := t.commitLocked(next, obsErr)
	t.mu.Unlock()
	if err == nil {
		logObservationsWriteFailed(t.statePath, warn)
	}
	if err != nil {
		return nil, true, err
	}
	return entry, true, nil
}

// entrySuperseded reports whether a different entry replaced the removed one;
// Unpair must then keep the new pairing's link.
func (t *peerTable) entrySuperseded(fp Fingerprint, removed *peerEntry) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	current, ok := t.peers[fp]
	return ok && current != removed
}

// displayAlias is the alias a peer shows and is matched under: its effective
// alias, or the rendered fingerprint prefix when that is empty.
func (e *peerEntry) displayAlias() string {
	if a := e.effectiveAlias(); a != "" {
		return a
	}
	return fingerprintHex(e.rel.fingerprint)[:renderedPrefixLen]
}

// alias returns fp's display alias from the committed peers; ok is false when fp
// is not a peer.
func (t *peerTable) alias(fp Fingerprint) (string, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	e, ok := t.peers[fp]
	if !ok {
		return "", false
	}
	return e.displayAlias(), true
}

// peersWithAlias returns the committed peers whose display alias equals alias,
// sorted by fingerprint.
func (t *peerTable) peersWithAlias(alias string) []Fingerprint {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]Fingerprint, 0)
	for fp, e := range t.peers {
		if e.displayAlias() == alias {
			out = append(out, fp)
		}
	}
	sortFingerprints(out)
	return out
}

// peersWithPrefix returns the committed peers whose fingerprint starts with
// prefix, compared without regard to case, sorted by fingerprint.
func (t *peerTable) peersWithPrefix(prefix string) []Fingerprint {
	t.mu.Lock()
	defer t.mu.Unlock()
	prefix = strings.ToLower(prefix)
	out := make([]Fingerprint, 0)
	for fp := range t.peers {
		if strings.HasPrefix(fingerprintHex(fp), prefix) {
			out = append(out, fp)
		}
	}
	sortFingerprints(out)
	return out
}

func sortFingerprints(fps []Fingerprint) {
	sort.Slice(fps, func(i, j int) bool {
		return bytes.Compare(fps[i][:], fps[j][:]) < 0
	})
}

func (t *peerTable) snapshot() []Peer {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]Peer, 0, len(t.peers))
	for _, e := range t.peers {
		out = append(out, e.toPeer())
	}
	sort.Slice(out, func(i, j int) bool {
		ai, aj := out[i].DisplayAlias(), out[j].DisplayAlias()
		if ai != aj {
			return ai < aj
		}
		return bytes.Compare(out[i].Fingerprint[:], out[j].Fingerprint[:]) < 0
	})
	return out
}

// IsPeer reports whether fp is in the peer table. A zero Pairing has an empty
// table.
func (p *Pairing) IsPeer(fp Fingerprint) bool {
	if p == nil || p.peers == nil {
		return false
	}
	_, ok := p.peers.get(fp)
	return ok
}

// Role returns this Broker's role for fp, or RoleUnknown when fp is not a peer.
func (p *Pairing) Role(fp Fingerprint) Role {
	if p == nil || p.peers == nil {
		return RoleUnknown
	}
	return p.peers.role(fp)
}

// Peer returns a copy of the committed entry for fp; ok is false when fp is not
// a committed peer. It takes the peer-table lock and calls nothing outside
// pairing while holding it. A zero Pairing has no peers.
func (p *Pairing) Peer(fp Fingerprint) (peer Peer, ok bool) {
	if p == nil || p.peers == nil {
		return Peer{}, false
	}
	entry, ok := p.peers.get(fp)
	if !ok {
		return Peer{}, false
	}
	return entry.toPeer(), true
}

// Peers returns a copy of every peer entry, sorted by display alias and then
// fingerprint. A zero Pairing returns an empty, non-nil slice.
func (p *Pairing) Peers() []Peer {
	if p == nil || p.peers == nil {
		return []Peer{}
	}
	return p.peers.snapshot()
}

// Unpair removes fp and closes any link to it; a fingerprint that is not a peer
// returns nil, and a zero Pairing returns ErrNotOpen. A failed write returns
// ErrStore and leaves the entry and its link in place. The link is dropped after
// the table lock is released, so a link callback cannot deadlock against the
// peer table, and the drop is skipped when a re-pairing committed in between so
// the new link survives.
func (p *Pairing) Unpair(fp Fingerprint) error {
	if p == nil || p.peers == nil {
		return ErrNotOpen
	}
	obsErr := p.prepareObservedWrite()
	removed, existed, err := p.peers.removeWith(fp, obsErr)
	if err != nil {
		return err
	}
	if !existed {
		return nil
	}
	if p.peers.afterRemove != nil {
		p.peers.afterRemove()
	}
	if p.transport != nil && !p.peers.entrySuperseded(fp, removed) {
		p.transport.Drop(fp)
	}
	return nil
}

// RemoveEphemeral removes the entry for fp only while it is still the ephemeral
// entry committed at pairedAt, drops its link through Transport.Drop after
// releasing the peer table's lock, writes no file, and reports whether it
// removed an entry. As Unpair does, the drop is skipped when a re-pairing
// committed in between, so the new link survives.
func (p *Pairing) RemoveEphemeral(fp Fingerprint, pairedAt time.Time) bool {
	if p == nil || p.peers == nil {
		return false
	}
	removed, ok := p.peers.removeEphemeral(fp, pairedAt)
	if !ok {
		return false
	}
	if p.peers.afterRemove != nil {
		p.peers.afterRemove()
	}
	if p.transport != nil && !p.peers.entrySuperseded(fp, removed) {
		p.transport.Drop(fp)
	}
	return true
}

// removeEphemeral removes fp only while it is still the ephemeral entry committed
// at pairedAt and returns the removed entry. It changes memory alone and writes
// no file.
func (t *peerTable) removeEphemeral(fp Fingerprint, pairedAt time.Time) (*peerEntry, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	e, ok := t.peers[fp]
	if !ok || !e.ephemeral || !e.rel.pairedAt.Equal(pairedAt) {
		return nil, false
	}
	next := clonePeerMap(t.peers)
	delete(next, fp)
	t.peers = next
	return e, true
}

// prepareObservedWrite gets the state directory and creates it when missing,
// before the peer table's lock is taken: no function of config runs while that
// lock is held. A failure is returned to be logged as a failed observations
// write when one is needed.
func (p *Pairing) prepareObservedWrite() error {
	if p == nil || p.peers == nil || p.peers.statePath == "" || p.settings == nil {
		return nil
	}
	if _, err := p.settings.StateDir(); err != nil {
		return err
	}
	return p.settings.EnsureStateDir()
}

func logObservationsWriteFailed(path string, err error) {
	if err == nil {
		return
	}
	slog.Warn(observationsWriteFailedEvent, "path", path, "error", err)
}

// ObserveAlias records the peer's current self-reported alias, normalized. The
// observations file is written only when the stored value changes; no audit
// record is written. A persistence failure keeps the new value in memory and is
// logged as observations_write_failed.
func (p *Pairing) ObserveAlias(fp Fingerprint, alias string) {
	if p == nil || p.peers == nil {
		slog.Error("pairing: ObserveAlias on an unopened instance", "fingerprint", fingerprintHex(fp))
		return
	}
	obsErr := p.prepareObservedWrite()
	p.peers.observeAliasWith(fp, alias, obsErr)
}

// ObserveConnected records the address on which a link to a peer was opened,
// whichever this side's role. A persistence failure keeps the new value in
// memory and is logged as observations_write_failed.
func (p *Pairing) ObserveConnected(fp Fingerprint, address string) {
	if p == nil || p.peers == nil {
		slog.Error("pairing: ObserveConnected on an unopened instance", "fingerprint", fingerprintHex(fp))
		return
	}
	obsErr := p.prepareObservedWrite()
	p.peers.observeConnectedWith(fp, address, obsErr)
}

func (t *peerTable) observeAlias(fp Fingerprint, alias string) {
	t.observeAliasWith(fp, alias, nil)
}

func (t *peerTable) observeAliasWith(fp Fingerprint, alias string, obsErr error) {
	t.mu.Lock()
	old, ok := t.peers[fp]
	if !ok {
		t.mu.Unlock()
		return
	}
	next := old.clone()
	// Store the normalized form, but keep the entry when the stored value is
	// unchanged.
	next.obs.alias = normalizeAlias(alias)
	if next.obs.alias == old.obs.alias {
		t.mu.Unlock()
		return
	}
	updated := clonePeerMap(t.peers)
	updated[fp] = &next
	warn := t.writeObservationsLocked(updated, obsErr)
	t.peers = updated
	t.mu.Unlock()
	logObservationsWriteFailed(t.statePath, warn)
}

func (t *peerTable) observeConnected(fp Fingerprint, address string) {
	t.observeConnectedWith(fp, address, nil)
}

func (t *peerTable) observeConnectedWith(fp Fingerprint, address string, obsErr error) {
	t.mu.Lock()
	old, ok := t.peers[fp]
	if !ok {
		t.mu.Unlock()
		return
	}
	if old.obs.lastConnected == address {
		t.mu.Unlock()
		return
	}
	next := old.clone()
	next.obs.lastConnected = address
	updated := clonePeerMap(t.peers)
	updated[fp] = &next
	warn := t.writeObservationsLocked(updated, obsErr)
	t.peers = updated
	t.mu.Unlock()
	logObservationsWriteFailed(t.statePath, warn)
}

// updateSourceWith replaces one candidate source of a peer, whichever this
// side's role. A peer list over a cap is refused whole: the previous list stays,
// the refusal mark is set, and refused is returned with the peer's display
// alias. An adopted list clears the mark even when its content equals the
// stored list. Unknown peers are ignored. Observations are written only to
// peers-observed.json, and a failed write keeps the new value in memory and is
// logged.
func (t *peerTable) updateSourceWith(fp Fingerprint, source AddressSource, addrs []config.AdvertisedAddr, obsErr error) (refused bool, alias string, err error) {
	t.mu.Lock()
	old, ok := t.peers[fp]
	if !ok {
		t.mu.Unlock()
		return false, "", nil
	}
	next := old.clone()
	switch source {
	case SourcePeer:
		if overAdvertisedCaps(addrs) {
			refused = true
			next.refused = true
		} else {
			next.obs.peer = adoptKnown(addrs)
			next.refused = false
		}
	case SourceCard:
		next.obs.card = adoptKnown(addrs)
	default:
		t.mu.Unlock()
		return false, "", fmt.Errorf("%w: invalid address source %d", ErrStore, source)
	}
	if sameObservation(&old.obs, &next.obs) {
		// The content is unchanged, so nothing is written; a mark change only
		// lives in memory.
		if old.refused != next.refused {
			t.peers[fp] = &next
		}
		t.mu.Unlock()
		return refused, old.displayAlias(), nil
	}
	updated := clonePeerMap(t.peers)
	updated[fp] = &next
	warn := t.writeObservationsLocked(updated, obsErr)
	t.peers = updated
	t.mu.Unlock()
	logObservationsWriteFailed(t.statePath, warn)
	return refused, next.displayAlias(), nil
}

// writeRelationshipsLocked requires t.mu to be held. It writes peers.json only
// when what it holds changes, so a modification that touches only ephemeral
// entries or observations updates memory alone. A table with no file, whose
// path is empty, writes nothing and keeps every entry in memory.
func (t *peerTable) writeRelationshipsLocked(next map[Fingerprint]*peerEntry) error {
	if t.path == "" {
		return nil
	}
	data, err := marshalPeers(next)
	if err != nil {
		return fmt.Errorf("%w: encode peer table: %v", ErrStore, err)
	}
	prev, err := marshalPeers(t.peers)
	if err != nil {
		return fmt.Errorf("%w: encode peer table: %v", ErrStore, err)
	}
	if err := writeIfChanged(t.ops, t.path, prev, data, peersFileMode); err != nil {
		return fmt.Errorf("%w: write %s: %v", ErrStore, t.path, err)
	}
	return nil
}

// writeObservationsLocked requires t.mu to be held. It writes peers-observed.json
// only when what it holds changes. A failed write is returned to be logged and
// never fails the caller; memory takes the new values. obsErr is a failure of
// preparing the state directory before the lock was taken.
func (t *peerTable) writeObservationsLocked(next map[Fingerprint]*peerEntry, obsErr error) error {
	if t.statePath == "" {
		return nil
	}
	data, err := marshalObserved(next)
	if err != nil {
		return fmt.Errorf("encode observations: %v", err)
	}
	prev, err := marshalObserved(t.peers)
	if err != nil {
		return fmt.Errorf("encode observations: %v", err)
	}
	if bytes.Equal(prev, data) {
		return nil
	}
	if obsErr != nil {
		return obsErr
	}
	return atomicWrite(t.ops, t.statePath, data, peersFileMode)
}

func (p *Pairing) now() time.Time {
	if p != nil && p.clock != nil {
		return p.clock.Now()
	}
	return time.Now()
}

func fingerprintHex(fp Fingerprint) string {
	return fp.String()
}

type peersFile struct {
	Version int          `json:"version"`
	Peers   []peerRecord `json:"peers"`
}

type peerRecord struct {
	Fingerprint    string        `json:"fingerprint"`
	PublicKey      string        `json:"public_key"`
	Role           string        `json:"role"`
	PairedAt       string        `json:"paired_at"`
	AliasWhenAdded string        `json:"alias_when_added,omitempty"`
	Addresses      *addressesDoc `json:"addresses,omitempty"`
}

type addressesDoc struct {
	Pairing  string    `json:"pairing,omitempty"`
	Recorded []addrDoc `json:"recorded,omitempty"`
}

type addrDoc struct {
	Kind string `json:"kind"`
	Addr string `json:"addr"`
}

// marshalPeers sorts by fingerprint so repeated writes produce identical bytes.
// An ephemeral entry is kept in memory only, so it is left out of the file.
func marshalPeers(peers map[Fingerprint]*peerEntry) ([]byte, error) {
	fps := make([]Fingerprint, 0, len(peers))
	for fp, e := range peers {
		if e.ephemeral {
			continue
		}
		fps = append(fps, fp)
	}
	sort.Slice(fps, func(i, j int) bool {
		return bytes.Compare(fps[i][:], fps[j][:]) < 0
	})

	file := peersFile{
		Version: peersFileVersion,
		Peers:   make([]peerRecord, 0, len(fps)),
	}
	for _, fp := range fps {
		file.Peers = append(file.Peers, peers[fp].toRecord())
	}
	return json.MarshalIndent(file, "", "  ")
}

// toRecord maps a relationship to its on-disk form. The addresses object is
// present for a dialer and for an acceptor that holds recorded addresses.
func (e *peerEntry) toRecord() peerRecord {
	r := peerRecord{
		Fingerprint:    fingerprintHex(e.rel.fingerprint),
		PublicKey:      base64.StdEncoding.EncodeToString(e.rel.publicKey),
		Role:           roleName(e.rel.role),
		PairedAt:       e.rel.pairedAt.UTC().Format(time.RFC3339Nano),
		AliasWhenAdded: e.rel.aliasWhenAdded,
	}
	if e.rel.pairingAddr != "" || len(e.rel.recorded) > 0 {
		r.Addresses = &addressesDoc{
			Pairing:  e.rel.pairingAddr,
			Recorded: addrDocs(e.rel.recorded),
		}
	}
	return r
}

func addrDocs(addrs []config.AdvertisedAddr) []addrDoc {
	out := make([]addrDoc, 0, len(addrs))
	for _, a := range addrs {
		out = append(out, addrDoc{Kind: a.Kind, Addr: a.Addr})
	}
	return out
}

func (r *peerRecord) toEntry() (*peerEntry, error) {
	fp, err := parseFingerprint(r.Fingerprint)
	if err != nil {
		return nil, err
	}
	pub, err := base64.StdEncoding.DecodeString(r.PublicKey)
	if err != nil {
		return nil, fmt.Errorf("public key is not base64: %v", err)
	}
	if len(pub) != 32 {
		return nil, fmt.Errorf("public key has length %d, want 32", len(pub))
	}
	if got := fingerprintOfPublicKey(pub); got != fp {
		return nil, fmt.Errorf("fingerprint %s does not match public key %s", r.Fingerprint, fingerprintHex(got))
	}
	role, err := parseRole(r.Role)
	if err != nil {
		return nil, err
	}
	pairedAt, err := time.Parse(time.RFC3339Nano, r.PairedAt)
	if err != nil {
		return nil, fmt.Errorf("paired_at is not RFC 3339: %v", err)
	}

	aliasWhenAdded := ""
	if validAlias(r.AliasWhenAdded) {
		aliasWhenAdded = r.AliasWhenAdded
	}
	e := &peerEntry{
		rel: peerRelationship{
			fingerprint:    fp,
			publicKey:      pub,
			role:           role,
			pairedAt:       pairedAt.UTC(),
			aliasWhenAdded: aliasWhenAdded,
		},
	}
	if role == RoleDialer && r.Addresses != nil {
		e.rel.pairingAddr = r.Addresses.Pairing
		e.rel.recorded = adoptKnown(addrConfigs(r.Addresses.Recorded))
	} else if role == RoleAcceptor && r.Addresses != nil {
		e.rel.recorded = adoptKnown(addrConfigs(r.Addresses.Recorded))
	}
	return e, nil
}

func addrConfigs(docs []addrDoc) []config.AdvertisedAddr {
	out := make([]config.AdvertisedAddr, 0, len(docs))
	for _, d := range docs {
		out = append(out, config.AdvertisedAddr{Kind: d.Kind, Addr: d.Addr})
	}
	return out
}

func parseFingerprint(s string) (Fingerprint, error) {
	var fp Fingerprint
	if len(s) != 2*len(fp) {
		return fp, fmt.Errorf("fingerprint %q does not have %d hex characters", s, 2*len(fp))
	}
	raw, err := hex.DecodeString(s)
	if err != nil {
		return fp, fmt.Errorf("fingerprint %q is not hex: %v", s, err)
	}
	copy(fp[:], raw)
	return fp, nil
}

func roleName(r Role) string {
	switch r {
	case RoleDialer:
		return "dialer"
	case RoleAcceptor:
		return "acceptor"
	default:
		return "unknown"
	}
}

func parseRole(s string) (Role, error) {
	switch s {
	case "dialer":
		return RoleDialer, nil
	case "acceptor":
		return RoleAcceptor, nil
	default:
		return RoleUnknown, fmt.Errorf("role %q is neither dialer nor acceptor", s)
	}
}
