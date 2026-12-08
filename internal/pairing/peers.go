package pairing

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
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
// renders; an empty self-reported alias is shown and matched under it.
const renderedPrefixLen = 12

const (
	peersFileVersion = 1
	peersFileMode    = 0o600
)

type peerEntry struct {
	fingerprint Fingerprint
	publicKey   []byte
	alias       string
	// localAlias and retiredAliases are kept from a peers.json written by a
	// 0.6.x Broker. They are written back verbatim and used for nothing: not for
	// display, resolution, sorting or conflicts. They leave the file with the
	// entry they came with.
	localAlias     string
	retiredAliases []string
	role           Role
	pairedAt       time.Time
	acceptor       []config.AdvertisedAddr
	card           []config.AdvertisedAddr
	pairingAddr    string
	lastConnected  string
	// refused is memory only: it is not written to peers.json, and a change of the
	// mark alone writes nothing.
	refused bool
	// ephemeral reports an entry committed from the other side's ephemeral
	// declaration. It is memory only: an ephemeral entry is not written to
	// peers.json.
	ephemeral bool
}

func (e *peerEntry) clone() peerEntry {
	c := *e
	c.publicKey = append([]byte(nil), e.publicKey...)
	c.retiredAliases = append([]string(nil), e.retiredAliases...)
	c.acceptor = append([]config.AdvertisedAddr(nil), e.acceptor...)
	c.card = append([]config.AdvertisedAddr(nil), e.card...)
	return c
}

func sameEntry(a, b *peerEntry) bool {
	return a.fingerprint == b.fingerprint &&
		bytes.Equal(a.publicKey, b.publicKey) &&
		a.alias == b.alias &&
		a.localAlias == b.localAlias &&
		slices.Equal(a.retiredAliases, b.retiredAliases) &&
		a.role == b.role &&
		a.pairedAt.Equal(b.pairedAt) &&
		slices.Equal(a.acceptor, b.acceptor) &&
		slices.Equal(a.card, b.card) &&
		a.pairingAddr == b.pairingAddr &&
		a.lastConnected == b.lastConnected &&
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

func (e *peerEntry) toPeer() Peer {
	p := Peer{
		Fingerprint:        e.fingerprint,
		PublicKey:          append([]byte(nil), e.publicKey...),
		Alias:              e.alias,
		Role:               e.role,
		PairedAt:           e.pairedAt,
		AddressListRefused: e.refused,
		Ephemeral:          e.ephemeral,
	}
	if e.role == RoleDialer {
		p.Candidates = mergeCandidateList(e)
		p.LastConnected = e.lastConnected
	}
	return p
}

// peerTable is the in-memory peer table and its persistence; mu covers the map
// and the file write.
type peerTable struct {
	mu    sync.Mutex
	path  string
	ops   fileOps
	peers map[Fingerprint]*peerEntry
	// afterRemove is nil in production; tests set it to interleave an update
	// between a removal and the link-drop decision that follows it.
	afterRemove func()
	// afterPut is nil in production; tests set it to interleave a removal
	// between an initiator's commit and the return that reads the committed
	// entry.
	afterPut func(fp Fingerprint)
}

// loadPeerTable reads path; a missing file is an empty table, and a malformed
// or inconsistent file is ErrStore, never a silent reset. The dormant
// local_alias and retired_aliases fields are read as found and checked for
// nothing; the fingerprint and public-key checks stay.
func loadPeerTable(path string, ops fileOps) (*peerTable, error) {
	t := &peerTable{
		path:  path,
		ops:   ops,
		peers: make(map[Fingerprint]*peerEntry),
	}

	data, missing, err := readFileOrNotExist(ops, path)
	if err != nil {
		return nil, fmt.Errorf("%w: read %s: %v", ErrStore, path, err)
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
		if _, dup := t.peers[e.fingerprint]; dup {
			return nil, fmt.Errorf("%w: %s has duplicate fingerprint %s", ErrStore, path, fingerprintHex(e.fingerprint))
		}
		t.peers[e.fingerprint] = e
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
		return e.role
	}
	return RoleUnknown
}

// put inserts or replaces an entry and persists the table before updating
// memory, so a failed write leaves memory unchanged. A replacement starts
// without the dormant local_alias and retired_aliases fields: they belong to
// the entry they were read with.
func (t *peerTable) put(e peerEntry) (replaced bool, err error) {
	_, replaced, err = t.putCommitted(e)
	return replaced, err
}

// putCommitted is put but also returns the entry it committed, so a caller that
// needs the committed values reads them from the same atomic commit rather than
// a second lookup that a concurrent removal could miss.
func (t *peerTable) putCommitted(e peerEntry) (committed peerEntry, replaced bool, err error) {
	t.mu.Lock()
	committed, replaced, err = t.putLocked(e)
	t.mu.Unlock()
	if err == nil && t.afterPut != nil {
		t.afterPut(e.fingerprint)
	}
	return committed, replaced, err
}

// putLocked requires t.mu to be held. It returns the entry it committed.
func (t *peerTable) putLocked(e peerEntry) (committed peerEntry, replaced bool, err error) {
	if e.role != RoleDialer && e.role != RoleAcceptor {
		return peerEntry{}, false, fmt.Errorf("%w: invalid role %d", ErrStore, e.role)
	}
	e.alias = normalizeAlias(e.alias)

	old, existed := t.peers[e.fingerprint]
	replaced = existed
	if replaced {
		switch e.role {
		case RoleDialer:
			// A dialer keeps the card sources already gathered for the peer.
			e.card = append([]config.AdvertisedAddr(nil), old.card...)
		case RoleAcceptor:
			e.acceptor = nil
			e.card = nil
			e.pairingAddr = ""
			e.lastConnected = ""
		}
	}

	if e.role == RoleDialer {
		e.acceptor = adoptKnown(e.acceptor)
		e.card = adoptKnown(e.card)
		if e.lastConnected == "" && e.pairingAddr != "" {
			e.lastConnected = e.pairingAddr
		}
	} else {
		e.acceptor = nil
		e.card = nil
		e.pairingAddr = ""
		e.lastConnected = ""
	}

	next := clonePeerMap(t.peers)
	entry := e.clone()
	next[e.fingerprint] = &entry
	if err := t.writeLocked(next); err != nil {
		return peerEntry{}, replaced, err
	}
	t.peers = next
	return entry, replaced, nil
}

func (t *peerTable) remove(fp Fingerprint) (removed *peerEntry, existed bool, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	entry, ok := t.peers[fp]
	if !ok {
		return nil, false, nil
	}
	next := clonePeerMap(t.peers)
	delete(next, fp)
	if err := t.writeLocked(next); err != nil {
		return nil, true, err
	}
	t.peers = next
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

// displayAlias is the alias a peer shows and is matched under: its normalized
// self-reported alias, or the rendered fingerprint prefix when that is empty.
func (e *peerEntry) displayAlias() string {
	if e.alias != "" {
		return e.alias
	}
	return fingerprintHex(e.fingerprint)[:renderedPrefixLen]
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
		ai, aj := peerDisplayAlias(out[i]), peerDisplayAlias(out[j])
		if ai != aj {
			return ai < aj
		}
		return bytes.Compare(out[i].Fingerprint[:], out[j].Fingerprint[:]) < 0
	})
	return out
}

func peerDisplayAlias(p Peer) string {
	if p.Alias != "" {
		return p.Alias
	}
	return fingerprintHex(p.Fingerprint)[:renderedPrefixLen]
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
	removed, existed, err := p.peers.remove(fp)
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
	if !ok || !e.ephemeral || !e.pairedAt.Equal(pairedAt) {
		return nil, false
	}
	next := clonePeerMap(t.peers)
	delete(next, fp)
	t.peers = next
	return e, true
}

// ObserveAlias records the peer's current self-reported alias, normalized. The
// file is written only when the stored value changes; no audit record is
// written. Persistence failures keep the old value and are logged, since the
// method returns no error.
func (p *Pairing) ObserveAlias(fp Fingerprint, alias string) {
	if p == nil || p.peers == nil {
		slog.Error("pairing: ObserveAlias on an unopened instance", "fingerprint", fingerprintHex(fp))
		return
	}
	if err := p.peers.observeAlias(fp, alias); err != nil {
		slog.Error("pairing: persist observed alias", "fingerprint", fingerprintHex(fp), "error", err)
	}
}

// ObserveConnected records the address on which a link to a dialer peer was
// established; acceptor peers store no address. Persistence failures keep the
// old value and are logged.
func (p *Pairing) ObserveConnected(fp Fingerprint, address string) {
	if p == nil || p.peers == nil {
		slog.Error("pairing: ObserveConnected on an unopened instance", "fingerprint", fingerprintHex(fp))
		return
	}
	if err := p.peers.observeConnected(fp, address); err != nil {
		slog.Error("pairing: persist connected address", "fingerprint", fingerprintHex(fp), "error", err)
	}
}

func (t *peerTable) observeAlias(fp Fingerprint, alias string) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	old, ok := t.peers[fp]
	if !ok {
		return nil
	}
	next := old.clone()
	// Store the normalized form, but keep the entry when the stored value is
	// unchanged.
	next.alias = normalizeAlias(alias)
	if sameEntry(old, &next) {
		return nil
	}
	return t.replaceLocked(fp, &next)
}

func (t *peerTable) observeConnected(fp Fingerprint, address string) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	old, ok := t.peers[fp]
	if !ok || old.role != RoleDialer {
		return nil
	}
	if old.lastConnected == address {
		return nil
	}
	next := old.clone()
	next.lastConnected = address
	return t.replaceLocked(fp, &next)
}

// updateSource replaces one candidate source of a dialer peer. An acceptor list
// over a cap is refused whole: the previous list stays, the refusal mark is set,
// and refused is returned with the peer's display alias. An adopted list clears
// the mark even when its content equals the stored list. Unknown and acceptor
// peers are ignored.
func (t *peerTable) updateSource(fp Fingerprint, source AddressSource, addrs []config.AdvertisedAddr) (refused bool, alias string, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	old, ok := t.peers[fp]
	if !ok || old.role != RoleDialer {
		return false, "", nil
	}
	next := old.clone()
	switch source {
	case SourceAcceptor:
		if overAdvertisedCaps(addrs) {
			refused = true
			next.refused = true
		} else {
			next.acceptor = adoptKnown(addrs)
			next.refused = false
		}
	case SourceCard:
		next.card = adoptKnown(addrs)
	default:
		return false, "", fmt.Errorf("%w: invalid address source %d", ErrStore, source)
	}
	if sameEntry(old, &next) {
		// The content is unchanged, so nothing is written; a mark change only
		// lives in memory.
		if old.refused != next.refused {
			t.peers[fp] = &next
		}
		return refused, old.displayAlias(), nil
	}
	if err := t.replaceLocked(fp, &next); err != nil {
		return false, "", err
	}
	return refused, next.displayAlias(), nil
}

// replaceLocked requires t.mu to be held.
func (t *peerTable) replaceLocked(fp Fingerprint, next *peerEntry) error {
	updated := clonePeerMap(t.peers)
	updated[fp] = next
	if err := t.writeLocked(updated); err != nil {
		return err
	}
	t.peers = updated
	return nil
}

// writeLocked requires t.mu to be held. It writes the table only when what
// peers.json holds changes, so a modification that touches only ephemeral
// entries updates memory alone. A table with no file, whose path is empty,
// writes nothing and keeps every entry in memory.
func (t *peerTable) writeLocked(next map[Fingerprint]*peerEntry) error {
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
	Alias          string        `json:"alias"`
	LocalAlias     string        `json:"local_alias"`
	RetiredAliases []string      `json:"retired_aliases,omitempty"`
	Role           string        `json:"role"`
	PairedAt       string        `json:"paired_at"`
	Addresses      *addressesDoc `json:"addresses,omitempty"`
	LastConnected  string        `json:"last_connected,omitempty"`
}

type addressesDoc struct {
	Acceptor []addrDoc `json:"acceptor"`
	Card     []addrDoc `json:"card"`
	Pairing  string    `json:"pairing"`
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

// toRecord maps an entry to its on-disk form; candidate addresses are written
// for dialer peers only.
func (e *peerEntry) toRecord() peerRecord {
	r := peerRecord{
		Fingerprint:    fingerprintHex(e.fingerprint),
		PublicKey:      base64.StdEncoding.EncodeToString(e.publicKey),
		Alias:          e.alias,
		LocalAlias:     e.localAlias,
		RetiredAliases: append([]string(nil), e.retiredAliases...),
		Role:           roleName(e.role),
		PairedAt:       e.pairedAt.UTC().Format(time.RFC3339Nano),
	}
	if e.role == RoleDialer {
		r.Addresses = &addressesDoc{
			Acceptor: addrDocs(e.acceptor),
			Card:     addrDocs(e.card),
			Pairing:  e.pairingAddr,
		}
		r.LastConnected = e.lastConnected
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

	e := &peerEntry{
		fingerprint: fp,
		publicKey:   pub,
		// Normalize the stored alias so a file whose alias the current rule
		// rejects still loads; the next write persists the normalized value.
		alias:          normalizeAlias(r.Alias),
		localAlias:     r.LocalAlias,
		retiredAliases: append([]string(nil), r.RetiredAliases...),
		role:           role,
		pairedAt:       pairedAt.UTC(),
	}
	if role == RoleDialer && r.Addresses != nil {
		e.acceptor = adoptKnown(addrConfigs(r.Addresses.Acceptor))
		e.card = adoptKnown(addrConfigs(r.Addresses.Card))
		e.pairingAddr = r.Addresses.Pairing
		e.lastConnected = r.LastConnected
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
