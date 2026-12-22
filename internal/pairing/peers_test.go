package pairing

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
)

type peerTestOps struct {
	fileOps

	mu          sync.Mutex
	failWrite   bool
	failRename  bool
	failSyncDir bool
}

func (o *peerTestOps) WriteFile(path string, data []byte, mode os.FileMode) error {
	o.mu.Lock()
	fail := o.failWrite
	o.mu.Unlock()
	if fail {
		return errors.New("injected write failure")
	}
	return o.fileOps.WriteFile(path, data, mode)
}

func (o *peerTestOps) Rename(oldpath, newpath string) error {
	o.mu.Lock()
	fail := o.failRename
	o.mu.Unlock()
	if fail {
		return errors.New("injected rename failure")
	}
	return o.fileOps.Rename(oldpath, newpath)
}

func (o *peerTestOps) SyncDir(dir string) error {
	o.mu.Lock()
	fail := o.failSyncDir
	o.mu.Unlock()
	if fail {
		return errors.New("injected sync failure")
	}
	return o.fileOps.SyncDir(dir)
}

func (o *peerTestOps) set(rename, write, syncDir bool) {
	o.mu.Lock()
	o.failRename = rename
	o.failWrite = write
	o.failSyncDir = syncDir
	o.mu.Unlock()
}

type peerTestSettings struct {
	mu          sync.Mutex
	alias       string
	events      []config.Event
	stateDir    string
	ensureCalls int
	ensureErr   error
	ensureFunc  func() error
}

func (s *peerTestSettings) DataDir() (string, error) { return "", nil }
func (s *peerTestSettings) StateDir() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stateDir == "" {
		return "", nil
	}
	return s.stateDir, nil
}

func (s *peerTestSettings) EnsureStateDir() error {
	s.mu.Lock()
	s.ensureCalls++
	err := s.ensureErr
	f := s.ensureFunc
	s.mu.Unlock()
	if f != nil {
		return f()
	}
	return err
}

func (s *peerTestSettings) Hostname() (string, error)          { return "testhost", nil }
func (s *peerTestSettings) ListenAddress() (string, error)     { return "0.0.0.0:1", nil }
func (s *peerTestSettings) StaticKey() string                  { return "" }
func (s *peerTestSettings) MaxFailures() (int, error)          { return 5, nil }
func (s *peerTestSettings) MaxAttemptsPerMinute() (int, error) { return 10, nil }
func (s *peerTestSettings) Ephemeral() bool                    { return false }
func (s *peerTestSettings) Advertised() ([]config.AdvertisedAddr, error) {
	return nil, nil
}

func (s *peerTestSettings) Alias() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.alias, nil
}

func (s *peerTestSettings) Audit(e config.Event) {
	s.mu.Lock()
	s.events = append(s.events, e)
	s.mu.Unlock()
}

func (s *peerTestSettings) recordedEvents() []config.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]config.Event(nil), s.events...)
}

type peerTestTransport struct {
	mu    sync.Mutex
	drops []Fingerprint
}

func (t *peerTestTransport) PairDial(ctx context.Context, address string, _ []Fingerprint, run func(PairConn) error) error {
	return errors.New("peerTestTransport: unexpected PairDial")
}

func (t *peerTestTransport) Drop(fp Fingerprint) {
	t.mu.Lock()
	t.drops = append(t.drops, fp)
	t.mu.Unlock()
}

func (t *peerTestTransport) dropped() []Fingerprint {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]Fingerprint(nil), t.drops...)
}

func newPeerTestTable(t *testing.T) (*peerTable, string, *peerTestOps) {
	t.Helper()
	dir := t.TempDir()
	stateDir := t.TempDir()
	path := filepath.Join(dir, "peers.json")
	ops := &peerTestOps{fileOps: realFileOps{}}
	table, err := loadPeerTable(path, filepath.Join(stateDir, peersObservedFileName), ops)
	if err != nil {
		t.Fatalf("loadPeerTable: %v", err)
	}
	return table, path, ops
}

// newPeerTestTableIn returns a table whose data and state directories both lie
// in dir, so a test can inspect both files and the state directory path.
func newPeerTestTableIn(t *testing.T, dir string) (*peerTable, *peerTestOps) {
	t.Helper()
	stateDir := filepath.Join(dir, "state")
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatalf("mkdir state dir: %v", err)
	}
	ops := &peerTestOps{fileOps: realFileOps{}}
	table, err := loadPeerTable(filepath.Join(dir, peersFileName), filepath.Join(stateDir, peersObservedFileName), ops)
	if err != nil {
		t.Fatalf("loadPeerTable: %v", err)
	}
	return table, ops
}

func peerTestKey(t *testing.T) (Fingerprint, []byte) {
	t.Helper()
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	return fingerprintOfPublicKey(pub), pub
}

func peerTestEntry(fp Fingerprint, pub []byte, alias string, role Role) peerEntry {
	return peerEntry{
		rel: peerRelationship{
			fingerprint: fp,
			publicKey:   append([]byte(nil), pub...),
			role:        role,
			pairedAt:    time.Date(2026, 11, 18, 12, 0, 0, 123456789, time.UTC),
		},
		obs: peerObservation{alias: alias},
	}
}

func mustPut(t *testing.T, table *peerTable, e peerEntry) bool {
	t.Helper()
	replaced, err := table.put(e)
	if err != nil {
		t.Fatalf("put %s: %v", fingerprintHex(e.rel.fingerprint), err)
	}
	return replaced
}

// TestPeerEntryEphemeralInMemory checks that the entry's ephemeral flag is
// carried into the exported Peer and that two entries differing only in the flag
// are not considered the same.
func TestPeerEntryEphemeralInMemory(t *testing.T) {
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
	entry.ephemeral = true
	mustPut(t, table, entry)

	peers := table.snapshot()
	if len(peers) != 1 {
		t.Fatalf("snapshot has %d peers, want 1", len(peers))
	}
	if !peers[0].Ephemeral {
		t.Fatal("Peer.Ephemeral = false, want true from the entry")
	}

	other := entry
	other.ephemeral = false
	if sameEntry(&entry, &other) {
		t.Fatal("sameEntry treats two entries differing only in the ephemeral flag as equal")
	}
}

// TestEphemeralAliasWhenAddedNotPersisted checks that an ephemeral entry keeps
// its alias when added in memory only and peers.json never holds it.
func TestEphemeralAliasWhenAddedNotPersisted(t *testing.T) {
	t.Parallel()
	table, path, _ := newPeerTestTable(t)
	fpPersisted, pubPersisted := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fpPersisted, pubPersisted, "hostP", RoleAcceptor))
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "", RoleDialer)
	entry.ephemeral = true
	entry.rel.aliasWhenAdded = "ghost-recorded"
	mustPut(t, table, entry)

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}
	if bytes.Contains(data, []byte("alias_when_added")) || bytes.Contains(data, []byte("ghost-recorded")) {
		t.Fatalf("peers.json holds the ephemeral alias when added:\n%s", data)
	}
	if got := len(readPeersFile(t, path).Peers); got != 1 {
		t.Fatalf("persisted records = %d, want 1", got)
	}
	peer, ok := (&Pairing{peers: table}).Peer(fp)
	if !ok || peer.Alias != "ghost-recorded" || peer.DisplayAlias() != "ghost-recorded" {
		t.Fatalf("ephemeral peer = %+v, %v, want alias ghost-recorded in memory", peer, ok)
	}
}

// TestEphemeralEntryNotPersisted checks that an ephemeral entry lives only in
// memory: peers.json holds the persisted entry alone, and a reopened instance
// lists only the persisted peer and does not recognise the ephemeral one
// (REQ-broker-pairing-066's restart step).
func TestEphemeralEntryNotPersisted(t *testing.T) {
	t.Parallel()
	table, path, _ := newPeerTestTable(t)
	fpPersisted, pubPersisted := peerTestKey(t)
	fpEphemeral, pubEphemeral := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fpPersisted, pubPersisted, "hostP", RoleDialer))
	ephemeral := peerTestEntry(fpEphemeral, pubEphemeral, "hostE", RoleDialer)
	ephemeral.ephemeral = true
	mustPut(t, table, ephemeral)

	file := readPeersFile(t, path)
	if len(file.Peers) != 1 {
		t.Fatalf("persisted records = %d, want 1", len(file.Peers))
	}
	if file.Peers[0].Fingerprint != fingerprintHex(fpPersisted) {
		t.Fatalf("persisted record = %s, want the persisted peer", file.Peers[0].Fingerprint)
	}
	if got := len(table.snapshot()); got != 2 {
		t.Fatalf("table holds %d peers, want the persisted and the ephemeral one", got)
	}

	reopened, err := loadPeerTable(path, table.statePath, realFileOps{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	p := &Pairing{peers: reopened}
	if got := len(p.Peers()); got != 1 {
		t.Fatalf("reopened instance lists %d peers, want 1", got)
	}
	if p.IsPeer(fpEphemeral) {
		t.Fatal("the ephemeral peer is a peer after reopen")
	}
	if !p.IsPeer(fpPersisted) {
		t.Fatal("the persisted peer is missing after reopen")
	}
}

// TestEphemeralObservationsWriteNoFile checks that observing an alias, an
// acceptor address list, a card address list or a connection on an ephemeral
// entry changes memory without any file operation.
func TestEphemeralObservationsWriteNoFile(t *testing.T) {
	t.Parallel()
	table, _, ops := newCountingPeerTable(t)
	fpPersisted, pubPersisted := peerTestKey(t)
	fpEphemeral, pubEphemeral := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fpPersisted, pubPersisted, "hostP", RoleDialer))
	ephemeral := peerTestEntry(fpEphemeral, pubEphemeral, "hostE", RoleDialer)
	ephemeral.ephemeral = true
	mustPut(t, table, ephemeral)

	p := &Pairing{peers: table, settings: &peerTestSettings{}}
	base := ops.count()

	p.ObserveAlias(fpEphemeral, "renamed")
	if got := ops.count(); got != base {
		t.Fatalf("ObserveAlias performed %d file operations, want none", got-base)
	}
	if got, ok := p.Alias(fpEphemeral); !ok || got != "renamed" {
		t.Fatalf("alias after ObserveAlias = %q, %v, want renamed, true", got, ok)
	}

	p.ObserveConnected(fpEphemeral, "203.0.113.5:17443")
	if got := ops.count(); got != base {
		t.Fatalf("ObserveConnected performed %d file operations, want none", got-base)
	}

	p.ObservePeerAddresses(fpEphemeral, []config.AdvertisedAddr{direct("198.51.100.7:17443")})
	if got := ops.count(); got != base {
		t.Fatalf("ObservePeerAddresses performed %d file operations, want none", got-base)
	}

	p.UpdateCardAddresses(fpEphemeral, []config.AdvertisedAddr{direct("card.example:17443")})
	if got := ops.count(); got != base {
		t.Fatalf("UpdateCardAddresses performed %d file operations, want none", got-base)
	}

	addrs, relationship, last := p.Candidates(fpEphemeral)
	want := []string{"198.51.100.7:17443", "card.example:17443"}
	if relationship != nil {
		t.Fatalf("relationship = %v, want nil", relationship)
	}
	if strings.Join(addrs, ",") != strings.Join(want, ",") {
		t.Fatalf("candidates = %v, want %v", addrs, want)
	}
	if last != "203.0.113.5:17443" {
		t.Fatalf("last connected = %q, want the observed address", last)
	}
}

// TestEphemeralAcceptorObservationsWriteNoFile checks that an ephemeral
// acceptor peer keeps its recorded list, observations and last connected
// address in memory without any file operation.
func TestEphemeralAcceptorObservationsWriteNoFile(t *testing.T) {
	t.Parallel()
	table, _, ops := newCountingPeerTable(t)
	fpPersisted, pubPersisted := peerTestKey(t)
	fpEphemeral, pubEphemeral := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fpPersisted, pubPersisted, "hostP", RoleAcceptor))
	ephemeral := peerTestEntry(fpEphemeral, pubEphemeral, "hostE", RoleAcceptor)
	ephemeral.ephemeral = true
	ephemeral.rel.recorded = []config.AdvertisedAddr{direct("recorded.example:17443")}
	mustPut(t, table, ephemeral)

	p := &Pairing{peers: table, settings: &peerTestSettings{}}
	base := ops.count()
	p.ObservePeerAddresses(fpEphemeral, []config.AdvertisedAddr{direct("198.51.100.7:17443")})
	p.UpdateCardAddresses(fpEphemeral, []config.AdvertisedAddr{direct("card.example:17443")})
	p.ObserveConnected(fpEphemeral, "203.0.113.5:17443")
	if got := ops.count(); got != base {
		t.Fatalf("ephemeral acceptor observations performed %d file operations, want none", got-base)
	}
	addrs, relationship, last := p.Candidates(fpEphemeral)
	want := []string{"198.51.100.7:17443", "card.example:17443", "recorded.example:17443"}
	if strings.Join(addrs, ",") != strings.Join(want, ",") {
		t.Fatalf("candidates = %v, want %v", addrs, want)
	}
	if strings.Join(relationship, ",") != "recorded.example:17443" {
		t.Fatalf("relationship = %v, want [recorded.example:17443]", relationship)
	}
	if last != "203.0.113.5:17443" {
		t.Fatalf("last connected = %q, want 203.0.113.5:17443", last)
	}
	peer, ok := p.Peer(fpEphemeral)
	if !ok || !peer.Ephemeral {
		t.Fatalf("ephemeral acceptor peer = %+v, %v", peer, ok)
	}
	if len(peer.Candidates) != 3 || peer.LastConnected != "203.0.113.5:17443" {
		t.Fatalf("Peer = Candidates %v, LastConnected %q", peer.Candidates, peer.LastConnected)
	}
	if len(peer.Recorded) != 1 || peer.Recorded[0] != "recorded.example:17443" {
		t.Fatalf("Peer.Recorded = %v, want [recorded.example:17443]", peer.Recorded)
	}
}

// TestEphemeralReplacementRewritesFile checks that replacing a persisted entry
// with an ephemeral one rewrites peers.json without it, and replacing it back
// writes it again.
func TestEphemeralReplacementRewritesFile(t *testing.T) {
	t.Parallel()
	table, path, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)

	mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))
	if got := len(readPeersFile(t, path).Peers); got != 1 {
		t.Fatalf("persisted records after the first put = %d, want 1", got)
	}

	ephemeral := peerTestEntry(fp, pub, "hostA", RoleDialer)
	ephemeral.ephemeral = true
	mustPut(t, table, ephemeral)
	if got := len(readPeersFile(t, path).Peers); got != 0 {
		t.Fatalf("persisted records after replacing with an ephemeral entry = %d, want 0", got)
	}
	if got, ok := table.get(fp); !ok || !got.ephemeral {
		t.Fatalf("entry after the ephemeral replacement = %+v, %v, want an ephemeral entry", got, ok)
	}

	mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))
	if got := len(readPeersFile(t, path).Peers); got != 1 {
		t.Fatalf("persisted records after replacing with a persisted entry = %d, want 1", got)
	}
	if got, ok := table.get(fp); !ok || got.ephemeral {
		t.Fatalf("entry after the persisted replacement = %+v, %v, want a persisted entry", got, ok)
	}
}

// TestUnpairEphemeralWritesNoFile checks that unparing an ephemeral entry
// performs no file operation and still drops its link.
func TestUnpairEphemeralWritesNoFile(t *testing.T) {
	t.Parallel()
	table, _, ops := newCountingPeerTable(t)
	fpPersisted, pubPersisted := peerTestKey(t)
	fpEphemeral, pubEphemeral := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fpPersisted, pubPersisted, "hostP", RoleDialer))
	ephemeral := peerTestEntry(fpEphemeral, pubEphemeral, "hostE", RoleDialer)
	ephemeral.ephemeral = true
	mustPut(t, table, ephemeral)

	transport := &peerTestTransport{}
	p := &Pairing{peers: table, transport: transport}
	base := ops.count()
	if err := p.Unpair(fpEphemeral); err != nil {
		t.Fatalf("Unpair: %v", err)
	}
	if got := ops.count(); got != base {
		t.Fatalf("Unpair performed %d file operations, want none", got-base)
	}
	if p.IsPeer(fpEphemeral) {
		t.Fatal("the ephemeral peer is still visible after Unpair")
	}
	if got := transport.dropped(); len(got) != 1 || got[0] != fpEphemeral {
		t.Fatalf("Drop calls = %v, want one for %s", got, fingerprintHex(fpEphemeral))
	}
	if !p.IsPeer(fpPersisted) {
		t.Fatal("Unpair of the ephemeral peer removed the persisted one")
	}
}

// TestREQBrokerPairing017_PeersSurviveReopen checks that role, reported alias,
// every observed and recorded address source and the last connected address
// survive a restart.
func TestREQBrokerPairing017_PeersSurviveReopen(t *testing.T) {
	t.Parallel()
	table, path, ops := newPeerTestTable(t)
	fp, pub := peerTestKey(t)

	entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
	entry.obs.peer = []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "192.0.2.10:17443"},
	}
	entry.obs.card = []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "card.example:17443"},
	}
	entry.rel.recorded = []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "recorded.example:17443"},
	}
	entry.rel.pairingAddr = "192.0.2.10:17443"
	entry.obs.lastConnected = "192.0.2.10:17443"
	mustPut(t, table, entry)

	reopened, err := loadPeerTable(path, table.statePath, ops)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	got, ok := reopened.get(fp)
	if !ok {
		t.Fatalf("peer missing after reopen")
	}
	if got.rel.role != RoleDialer {
		t.Errorf("role = %v, want dialer", got.rel.role)
	}
	if got.obs.alias != "hostA" {
		t.Errorf("reported alias = %q, want hostA", got.obs.alias)
	}
	if got.rel.pairingAddr != "192.0.2.10:17443" {
		t.Errorf("pairing address = %q", got.rel.pairingAddr)
	}
	if got.obs.lastConnected != "192.0.2.10:17443" {
		t.Errorf("last connected = %q", got.obs.lastConnected)
	}
	addrs, relationship, last := mergeCandidates(&got)
	want := []string{"192.0.2.10:17443", "card.example:17443", "recorded.example:17443"}
	if strings.Join(addrs, ",") != strings.Join(want, ",") {
		t.Errorf("candidates = %v, want %v", addrs, want)
	}
	if strings.Join(relationship, ",") != "192.0.2.10:17443,recorded.example:17443" {
		t.Errorf("relationship = %v, want [192.0.2.10:17443 recorded.example:17443]", relationship)
	}
	if last != "192.0.2.10:17443" {
		t.Errorf("last connected view = %q", last)
	}
}

// TestREQBrokerPairing016_IsPeerAfterReopenWithoutKey checks that a peer is
// still a peer after a restart, without any in-memory state.
func TestREQBrokerPairing016_IsPeerAfterReopenWithoutKey(t *testing.T) {
	t.Parallel()
	table, path, ops := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleAcceptor))

	reopened, err := loadPeerTable(path, table.statePath, ops)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	p := &Pairing{peers: reopened}
	if !p.IsPeer(fp) {
		t.Fatalf("IsPeer = false after reopen")
	}
	if p.Role(fp) != RoleAcceptor {
		t.Fatalf("Role = %v, want acceptor", p.Role(fp))
	}
}

// TestLoadIgnoresEarlierAliasMembers checks that a peers.json written by an
// earlier release loads its relationships and ignores alias and local_alias, so
// the peer shows under its fingerprint prefix until it reports an alias.
func TestLoadIgnoresEarlierAliasMembers(t *testing.T) {
	t.Parallel()
	fp, pub := peerTestKey(t)
	pairedAt := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC).Format(time.RFC3339Nano)
	cases := []struct {
		name       string
		localAlias string
	}{
		{"malformed value", "bad alias"},
		{"the Broker's own alias", "hostA"},
		{"valid alias", "hostB-0123"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := newHSSettings(t)
			s.alias = "hostA"
			doc := fmt.Sprintf(`{"version":1,"peers":[{"fingerprint":%q,"public_key":%q,"alias":"hostB","local_alias":%q,"role":"acceptor","paired_at":%q}]}`,
				fingerprintHex(fp), base64Std(pub), tc.localAlias, pairedAt)
			path := filepath.Join(s.dataDir, peersFileName)
			if err := os.WriteFile(path, []byte(doc), peersFileMode); err != nil {
				t.Fatalf("write fixture: %v", err)
			}

			p, err := newPairing(s, &hsTransport{}, newHSClock(), realFileOps{}, rand.Read)
			if err != nil {
				t.Fatalf("open with earlier peers file: %v", err)
			}
			want := fingerprintHex(fp)[:renderedPrefixLen]
			if got, ok := p.Alias(fp); !ok || got != want {
				t.Fatalf("alias = %q, %v, want prefix %q, true", got, ok, want)
			}
			if got := p.Role(fp); got != RoleAcceptor {
				t.Fatalf("Role = %v, want acceptor", got)
			}
		})
	}
}

// TestAliasWhenAddedDecoding checks that a record with a valid
// alias_when_added loads it, one with an invalid value loads without it and is
// not ErrStore, and that the next management write leaves an ignored value out.
func TestAliasWhenAddedDecoding(t *testing.T) {
	t.Parallel()
	fp, pub := peerTestKey(t)
	pairedAt := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC).Format(time.RFC3339Nano)
	cases := []struct {
		name    string
		value   string
		want    string
		present bool
	}{
		{"valid alias loads", "recorded-1", "recorded-1", true},
		{"invalid alias is ignored", "bad alias!", "", false},
		{"empty value is ignored", "", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			path := filepath.Join(dir, peersFileName)
			doc := fmt.Sprintf(`{"version":1,"peers":[{"fingerprint":%q,"public_key":%q,"role":"acceptor","paired_at":%q,"alias_when_added":%q}]}`,
				fingerprintHex(fp), base64Std(pub), pairedAt, tc.value)
			if err := os.WriteFile(path, []byte(doc), peersFileMode); err != nil {
				t.Fatalf("write fixture: %v", err)
			}
			table, err := loadPeerTable(path, "", realFileOps{})
			if err != nil {
				t.Fatalf("load: %v", err)
			}
			p := &Pairing{peers: table}
			wantAlias := tc.want
			if wantAlias == "" {
				wantAlias = fingerprintHex(fp)[:renderedPrefixLen]
			}
			if got, ok := p.Alias(fp); !ok || got != wantAlias {
				t.Fatalf("Alias = %q, %v, want %q, true", got, ok, wantAlias)
			}
			peers := p.Peers()
			if len(peers) != 1 || peers[0].Alias != tc.want || peers[0].DisplayAlias() != wantAlias {
				t.Fatalf("Peers = %+v, want Alias %q and DisplayAlias %q", peers, tc.want, wantAlias)
			}

			otherFP, otherPub := peerTestKey(t)
			if _, err := table.put(peerTestEntry(otherFP, otherPub, "other", RoleAcceptor)); err != nil {
				t.Fatalf("put second peer: %v", err)
			}
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read rewritten peers.json: %v", err)
			}
			var rewritten struct {
				Peers []map[string]json.RawMessage `json:"peers"`
			}
			if err := json.Unmarshal(data, &rewritten); err != nil {
				t.Fatalf("parse rewritten peers.json: %v", err)
			}
			found := false
			for _, rec := range rewritten.Peers {
				if string(rec["fingerprint"]) != `"`+fingerprintHex(fp)+`"` {
					continue
				}
				found = true
				if tc.present && string(rec["alias_when_added"]) != `"`+tc.want+`"` {
					t.Fatalf("rewritten alias_when_added = %s, want %q", rec["alias_when_added"], tc.want)
				}
				if !tc.present && rec["alias_when_added"] != nil {
					t.Fatalf("rewritten record kept ignored alias_when_added = %s", rec["alias_when_added"])
				}
			}
			if !found {
				t.Fatal("rewritten peers.json does not hold the peer")
			}
		})
	}
}

// TestREQBrokerPairing021_UnpairRemovesAndDrops checks removal persistence and
// that the link is dropped exactly once.
func TestREQBrokerPairing021_UnpairRemovesAndDrops(t *testing.T) {
	t.Parallel()
	table, path, ops := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))

	transport := &peerTestTransport{}
	p := &Pairing{peers: table, transport: transport}
	if err := p.Unpair(fp); err != nil {
		t.Fatalf("Unpair: %v", err)
	}
	if p.IsPeer(fp) {
		t.Fatalf("peer still visible after Unpair")
	}
	if got := transport.dropped(); len(got) != 1 || got[0] != fp {
		t.Fatalf("Drop calls = %v, want one for %s", got, fingerprintHex(fp))
	}

	reopened, err := loadPeerTable(path, table.statePath, ops)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if _, ok := reopened.get(fp); ok {
		t.Fatalf("removed peer reappeared after reopen")
	}
}

// TestREQBrokerPairing021_UnpairIdempotent checks that unpairing a non-peer is
// a successful no-op and does not drop a link.
func TestREQBrokerPairing021_UnpairIdempotent(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, _ := peerTestKey(t)
	transport := &peerTestTransport{}
	p := &Pairing{peers: table, transport: transport}
	if err := p.Unpair(fp); err != nil {
		t.Fatalf("first Unpair: %v", err)
	}
	if err := p.Unpair(fp); err != nil {
		t.Fatalf("second Unpair: %v", err)
	}
	if got := transport.dropped(); len(got) != 0 {
		t.Fatalf("Drop calls = %v, want none", got)
	}
}

// TestREQBrokerPairing022_IsPeerFalseAfterUnpair checks that IsPeer, Role and
// Alias report no peer after Unpair.
func TestREQBrokerPairing022_IsPeerFalseAfterUnpair(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))
	p := &Pairing{peers: table, transport: &peerTestTransport{}}
	if !p.IsPeer(fp) {
		t.Fatalf("IsPeer = false before Unpair")
	}
	if err := p.Unpair(fp); err != nil {
		t.Fatalf("Unpair: %v", err)
	}
	if p.IsPeer(fp) {
		t.Fatalf("IsPeer = true after Unpair")
	}
	if p.Role(fp) != RoleUnknown {
		t.Fatalf("Role = %v after Unpair, want unknown", p.Role(fp))
	}
	if _, ok := p.Alias(fp); ok {
		t.Fatalf("Alias after Unpair = true, want false")
	}
}

// TestPeerTableWriteFailureKeepsMemory checks that a failed write leaves the
// in-memory table unchanged.
func TestPeerTableWriteFailureKeepsMemory(t *testing.T) {
	t.Parallel()
	table, _, ops := newPeerTestTable(t)
	fpA, pubA := peerTestKey(t)
	fpB, pubB := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fpA, pubA, "hostA", RoleDialer))

	ops.set(true, false, false)
	_, err := table.put(peerTestEntry(fpB, pubB, "hostB", RoleDialer))
	if !errors.Is(err, ErrStore) {
		t.Fatalf("put error = %v, want ErrStore", err)
	}
	if _, ok := table.get(fpB); ok {
		t.Fatalf("failed write leaked into memory")
	}
	if got, ok := table.get(fpA); !ok || got.obs.alias != "hostA" {
		t.Fatalf("existing entry changed by failed write: %+v, %v", got, ok)
	}
}

// TestUnpairWriteFailureKeepsMemory checks that a failed removal leaves both the
// entry and the link alone.
func TestUnpairWriteFailureKeepsMemory(t *testing.T) {
	t.Parallel()
	table, _, ops := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))

	ops.set(true, false, false)
	transport := &peerTestTransport{}
	p := &Pairing{peers: table, transport: transport}
	if err := p.Unpair(fp); !errors.Is(err, ErrStore) {
		t.Fatalf("Unpair error = %v, want ErrStore", err)
	}
	if !p.IsPeer(fp) {
		t.Fatalf("entry removed despite write failure")
	}
	if got := transport.dropped(); len(got) != 0 {
		t.Fatalf("Drop called despite write failure: %v", got)
	}
}

// TestUnpairSkipsDropWhenRepairReplacesEntry checks that a re-pairing committed
// between removal and drop keeps its link.
func TestUnpairSkipsDropWhenRepairReplacesEntry(t *testing.T) {
	t.Parallel()

	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "old", RoleDialer))

	transport := &peerTestTransport{}
	p := &Pairing{peers: table, transport: transport}

	var repairErr error
	table.afterRemove = func() {
		_, repairErr = table.put(peerTestEntry(fp, pub, "new", RoleDialer))
	}
	if err := p.Unpair(fp); err != nil {
		t.Fatalf("Unpair: %v", err)
	}
	if repairErr != nil {
		t.Fatalf("re-pairing commit: %v", repairErr)
	}
	if got := transport.dropped(); len(got) != 0 {
		t.Fatalf("Drop called for a superseded entry: %v", got)
	}
	if !p.IsPeer(fp) {
		t.Fatal("the re-paired entry was removed")
	}
	if got, ok := p.Alias(fp); !ok || got != "new" {
		t.Fatalf("alias = %q, %v, want new, true", got, ok)
	}
}

// TestInitiateRepairKeepsCardAndTakesNewSources checks that re-pairing as the
// dialer through dialerEntry keeps the observed card list, takes the new
// alias, recorded list, observed peer list, pairing address and last connected
// address.
func TestInitiateRepairKeepsCardAndTakesNewSources(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)

	first := peerTestEntry(fp, pub, "reported-one", RoleDialer)
	first.obs.card = []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: "card.example:17443"}}
	first.obs.peer = []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: "old.example:17443"}}
	first.rel.pairingAddr = "old.example:17443"
	first.obs.lastConnected = "old.example:17443"
	mustPut(t, table, first)

	p := &Pairing{peers: table, clock: newHSClock()}
	second := p.dialerEntry(fp, pub, "reported-two", "new.example:17443",
		[]config.AdvertisedAddr{direct("new.example:17443")}, false)
	replaced := mustPut(t, table, second)
	if !replaced {
		t.Fatalf("re-pairing did not replace the entry")
	}

	got, _ := table.get(fp)
	if got.obs.alias != "reported-two" {
		t.Errorf("self-reported alias = %q, want reported-two", got.obs.alias)
	}
	if len(got.obs.card) != 1 || got.obs.card[0].Addr != "card.example:17443" {
		t.Errorf("card source = %v, want the original entry", got.obs.card)
	}
	if len(got.obs.peer) != 1 || got.obs.peer[0].Addr != "new.example:17443" {
		t.Errorf("observed peer source = %v, want the new list", got.obs.peer)
	}
	if len(got.rel.recorded) != 1 || got.rel.recorded[0].Addr != "new.example:17443" {
		t.Errorf("recorded source = %v, want the new list", got.rel.recorded)
	}
	if got.rel.pairingAddr != "new.example:17443" || got.obs.lastConnected != "new.example:17443" {
		t.Errorf("pairing/last = %q/%q, want the new address", got.rel.pairingAddr, got.obs.lastConnected)
	}
}

// TestAcceptorRepairDropsCandidates checks that re-pairing as the acceptor
// removes every candidate address.
func TestAcceptorRepairDropsCandidates(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)

	dialer := peerTestEntry(fp, pub, "hostA", RoleDialer)
	dialer.obs.peer = []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: "192.0.2.10:17443"}}
	dialer.obs.card = []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: "card.example:17443"}}
	dialer.rel.recorded = []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: "192.0.2.11:17443"}}
	dialer.rel.pairingAddr = "192.0.2.10:17443"
	dialer.obs.lastConnected = "192.0.2.10:17443"
	mustPut(t, table, dialer)

	acceptor := peerTestEntry(fp, pub, "hostA", RoleAcceptor)
	mustPut(t, table, acceptor)

	got, _ := table.get(fp)
	if got.rel.role != RoleAcceptor {
		t.Fatalf("role = %v, want acceptor", got.rel.role)
	}
	if len(got.rel.recorded) != 0 {
		t.Fatalf("recorded addresses survived acceptor re-pairing: %v", got.rel.recorded)
	}
	if len(got.obs.peer) != 0 || len(got.obs.card) != 0 {
		t.Fatalf("observations survived acceptor re-pairing: %v / %v", got.obs.peer, got.obs.card)
	}
	if got.rel.pairingAddr != "" || got.obs.lastConnected != "" {
		t.Fatalf("addresses survived acceptor re-pairing: %q / %q", got.rel.pairingAddr, got.obs.lastConnected)
	}
}

// TestPutInitialisesLastConnectedFromPairingAddress covers the normal initiator
// commit where the caller only supplies the dialed address.
func TestPutInitialisesLastConnectedFromPairingAddress(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
	entry.rel.pairingAddr = "192.0.2.10:17443"
	mustPut(t, table, entry)
	got, _ := table.get(fp)
	if got.obs.lastConnected != "192.0.2.10:17443" {
		t.Fatalf("last connected = %q, want the pairing address", got.obs.lastConnected)
	}
}

// TestPeersJSONRoundTripFieldNames checks that peers.json holds the
// relationship members and peers-observed.json the observations, with the
// expected field names, and that both reload.
func TestPeersJSONRoundTripFieldNames(t *testing.T) {
	t.Parallel()
	table, path, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
	entry.obs.peer = []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: "192.0.2.10:17443"}}
	entry.obs.card = []config.AdvertisedAddr{}
	entry.rel.recorded = []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: "recorded.example:17443"}}
	entry.rel.pairingAddr = "192.0.2.10:17443"
	entry.obs.lastConnected = "192.0.2.10:17443"
	mustPut(t, table, entry)

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("unmarshal top level: %v", err)
	}
	if string(doc["version"]) != "1" {
		t.Errorf("version = %s, want 1", doc["version"])
	}
	var records []map[string]json.RawMessage
	if err := json.Unmarshal(doc["peers"], &records); err != nil {
		t.Fatalf("unmarshal peers: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("records = %d, want 1", len(records))
	}
	for _, key := range []string{"fingerprint", "public_key", "role", "paired_at", "addresses"} {
		if _, ok := records[0][key]; !ok {
			t.Errorf("record is missing %q", key)
		}
	}
	for _, key := range []string{"alias", "local_alias", "retired_aliases", "last_connected"} {
		if _, ok := records[0][key]; ok {
			t.Errorf("record still holds %q", key)
		}
	}
	var addrs map[string]json.RawMessage
	if err := json.Unmarshal(records[0]["addresses"], &addrs); err != nil {
		t.Fatalf("unmarshal addresses: %v", err)
	}
	for _, key := range []string{"pairing", "recorded"} {
		if _, ok := addrs[key]; !ok {
			t.Errorf("addresses is missing %q", key)
		}
	}
	for _, key := range []string{"acceptor", "card"} {
		if _, ok := addrs[key]; ok {
			t.Errorf("addresses still holds %q", key)
		}
	}
	var recorded []map[string]string
	if err := json.Unmarshal(addrs["recorded"], &recorded); err != nil {
		t.Fatalf("unmarshal recorded: %v", err)
	}
	if recorded[0]["kind"] != config.AdvertisedKindDirect || recorded[0]["addr"] != "recorded.example:17443" {
		t.Errorf("recorded entry = %v", recorded[0])
	}

	obsData, err := os.ReadFile(table.statePath)
	if err != nil {
		t.Fatalf("read peers-observed.json: %v", err)
	}
	var obsDoc struct {
		Format int              `json:"format"`
		Peers  []map[string]any `json:"peers"`
	}
	if err := json.Unmarshal(obsData, &obsDoc); err != nil {
		t.Fatalf("parse peers-observed.json: %v", err)
	}
	if obsDoc.Format != observedFileFormat || len(obsDoc.Peers) != 1 {
		t.Fatalf("observed doc = %+v, want format 1 with one peer", obsDoc)
	}
	for _, key := range []string{"fingerprint", "alias", "peer", "card", "last_connected"} {
		if _, ok := obsDoc.Peers[0][key]; !ok {
			t.Errorf("observed record is missing %q", key)
		}
	}

	reopened, err := loadPeerTable(path, table.statePath, realFileOps{})
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	got, ok := reopened.get(fp)
	if !ok || got.obs.alias != "hostA" {
		t.Fatalf("round trip lost fields: %+v, %v", got, ok)
	}
	if len(got.rel.recorded) != 1 || got.rel.recorded[0].Addr != "recorded.example:17443" {
		t.Fatalf("round trip lost recorded addresses: %+v", got.rel.recorded)
	}
}

// TestPeersJSONUnknownFieldsIgnored checks that unknown top-level and record
// fields, including members an earlier release wrote, do not prevent loading
// and are ignored.
func TestPeersJSONUnknownFieldsIgnored(t *testing.T) {
	t.Parallel()
	fp, pub := peerTestKey(t)
	doc := fmt.Sprintf(`{
	  "version": 1,
	  "future_top_level": true,
	  "peers": [{
	    "fingerprint": %q,
	    "public_key": %q,
	    "alias": "hostA",
	    "local_alias": "",
	    "role": "dialer",
	    "paired_at": "2026-11-18T12:00:00Z",
	    "future_record_field": {"nested": 1},
	    "addresses": {"acceptor": [], "card": [], "pairing": ""}
	  }]
	}`, fingerprintHex(fp), base64Std(pub))
	dir := t.TempDir()
	path := filepath.Join(dir, "peers.json")
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	table, err := loadPeerTable(path, "", realFileOps{})
	if err != nil {
		t.Fatalf("load with unknown fields: %v", err)
	}
	if got, ok := table.get(fp); !ok || got.obs.alias != "" {
		t.Fatalf("record not loaded or alias taken from the ignored member: %+v, %v", got, ok)
	}
}

// TestPeersJSONBadRoleFailsOpen checks that an unknown role rejects the file as
// ErrStore.
func TestPeersJSONBadRoleFailsOpen(t *testing.T) {
	t.Parallel()
	assertPeersLoadFails(t, func(fp Fingerprint, pub []byte) string {
		return fmt.Sprintf(`{"version":1,"peers":[{"fingerprint":%q,"public_key":%q,"alias":"a","local_alias":"","role":"sneaky","paired_at":"2026-11-18T12:00:00Z"}]}`,
			fingerprintHex(fp), base64Std(pub))
	})
}

// TestPeersJSONFingerprintMismatchFailsOpen checks that a fingerprint not
// matching its public key rejects the file as ErrStore.
func TestPeersJSONFingerprintMismatchFailsOpen(t *testing.T) {
	t.Parallel()
	assertPeersLoadFails(t, func(fp Fingerprint, pub []byte) string {
		wrong, _ := peerTestKey(t)
		return fmt.Sprintf(`{"version":1,"peers":[{"fingerprint":%q,"public_key":%q,"alias":"a","local_alias":"","role":"acceptor","paired_at":"2026-11-18T12:00:00Z"}]}`,
			fingerprintHex(wrong), base64Std(pub))
	})
}

// TestPeersJSONDuplicateFingerprintFailsOpen checks that two records with one
// fingerprint reject the file as ErrStore.
func TestPeersJSONDuplicateFingerprintFailsOpen(t *testing.T) {
	t.Parallel()
	fp, pub := peerTestKey(t)
	record := fmt.Sprintf(`{"fingerprint":%q,"public_key":%q,"alias":"a","local_alias":"","role":"acceptor","paired_at":"2026-11-18T12:00:00Z"}`,
		fingerprintHex(fp), base64Std(pub))
	doc := fmt.Sprintf(`{"version":1,"peers":[%s,%s]}`, record, strings.Replace(record, `"alias":"a"`, `"alias":"b"`, 1))
	assertPeersDocFails(t, doc)
}

// TestPeersJSONRepeatedAliasLoads checks that two records reporting one alias
// load: aliases need no longer be unique.
func TestPeersJSONRepeatedAliasLoads(t *testing.T) {
	t.Parallel()
	fpA, pubA := peerTestKey(t)
	fpB, pubB := peerTestKey(t)
	doc := fmt.Sprintf(`{"version":1,"peers":[
	  {"fingerprint":%q,"public_key":%q,"alias":"same","local_alias":"","role":"acceptor","paired_at":"2026-11-18T12:00:00Z"},
	  {"fingerprint":%q,"public_key":%q,"alias":"other","local_alias":"same","role":"acceptor","paired_at":"2026-11-18T12:00:00Z"}
	]}`, fingerprintHex(fpA), base64Std(pubA), fingerprintHex(fpB), base64Std(pubB))
	path := filepath.Join(t.TempDir(), peersFileName)
	if err := os.WriteFile(path, []byte(doc), peersFileMode); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	table, err := loadPeerTable(path, "", realFileOps{})
	if err != nil {
		t.Fatalf("loadPeerTable = %v, want nil", err)
	}
	if got := len(table.snapshot()); got != 2 {
		t.Fatalf("loaded peers = %d, want 2", got)
	}
}

// TestPeersJSONUnknownVersionFailsOpen checks that an unknown file version
// rejects the file as ErrStore.
func TestPeersJSONUnknownVersionFailsOpen(t *testing.T) {
	t.Parallel()
	assertPeersDocFails(t, `{"version":2,"peers":[]}`)
}

// TestPeersJSONMalformedFailsOpen checks that a malformed file is rejected as
// ErrStore.
func TestPeersJSONMalformedFailsOpen(t *testing.T) {
	t.Parallel()
	assertPeersDocFails(t, `not json`)
}

func assertPeersLoadFails(t *testing.T, makeDoc func(Fingerprint, []byte) string) {
	t.Helper()
	fp, pub := peerTestKey(t)
	assertPeersDocFails(t, makeDoc(fp, pub))
}

func assertPeersDocFails(t *testing.T, doc string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "peers.json")
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, err := loadPeerTable(path, "", realFileOps{}); !errors.Is(err, ErrStore) {
		t.Fatalf("load error = %v, want ErrStore", err)
	}
}

func base64Std(b []byte) string {
	return base64.StdEncoding.EncodeToString(b)
}

// TestPeersSortedByAliasThenFingerprint checks that Peers sorts by alias.
func TestPeersSortedByAliasThenFingerprint(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fpA, pubA := peerTestKey(t)
	fpB, pubB := peerTestKey(t)
	fpC, pubC := peerTestKey(t)

	entryA := peerTestEntry(fpA, pubA, "zeta", RoleAcceptor)
	mustPut(t, table, entryA)
	entryB := peerTestEntry(fpB, pubB, "same", RoleAcceptor)
	mustPut(t, table, entryB)
	entryC := peerTestEntry(fpC, pubC, "alpha", RoleAcceptor)
	mustPut(t, table, entryC)

	p := &Pairing{peers: table}
	peers := p.Peers()
	if len(peers) != 3 {
		t.Fatalf("Peers() = %d entries, want 3", len(peers))
	}
	got := []string{peers[0].Alias, peers[1].Alias, peers[2].Alias}
	want := []string{"alpha", "same", "zeta"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

// TestPeersReturnsCopies checks that Peers returns buffers that do not share the
// table's.
func TestPeersReturnsCopies(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
	entry.obs.peer = []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: "192.0.2.10:17443"}}
	mustPut(t, table, entry)

	p := &Pairing{peers: table}
	peers := p.Peers()
	peers[0].PublicKey[0] ^= 0xff
	peers[0].Candidates[0].Addr = "tampered:1"

	got, _ := table.get(fp)
	if got.rel.publicKey[0] == peers[0].PublicKey[0] {
		t.Fatalf("snapshot shares the public key buffer")
	}
	if got.obs.peer[0].Addr == "tampered:1" {
		t.Fatalf("snapshot shares the candidate buffer")
	}
}

// TestZeroPairingAnswersEmpty checks that every query on a zero Pairing answers
// empty and Unpair returns ErrNotOpen.
func TestZeroPairingAnswersEmpty(t *testing.T) {
	t.Parallel()
	var p Pairing
	fp, _ := peerTestKey(t)
	if p.IsPeer(fp) {
		t.Errorf("IsPeer on zero value = true")
	}
	if p.Role(fp) != RoleUnknown {
		t.Errorf("Role on zero value = %v", p.Role(fp))
	}
	if got := p.Peers(); len(got) != 0 {
		t.Errorf("Peers on zero value = %v, want an empty slice", got)
	}
	if _, ok := p.Alias(fp); ok {
		t.Errorf("Alias on zero value = true")
	}
	if addrs, relationship, last := p.Candidates(fp); addrs != nil || relationship != nil || last != "" {
		t.Errorf("Candidates on zero value = %v, %v, %q", addrs, relationship, last)
	}
	if err := p.Unpair(fp); !errors.Is(err, ErrNotOpen) {
		t.Errorf("Unpair on zero value = %v, want ErrNotOpen", err)
	}
}

// TestPeerReturnsCopyAndUnknown checks that Peer returns a copy of the committed
// entry and reports an unknown fingerprint as not a peer.
func TestPeerReturnsCopyAndUnknown(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
	entry.obs.peer = []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: "192.0.2.10:17443"}}
	mustPut(t, table, entry)

	p := &Pairing{peers: table}
	peer, ok := p.Peer(fp)
	if !ok {
		t.Fatalf("Peer(%s) reported not a peer", fingerprintHex(fp))
	}
	if peer.Fingerprint != fp || peer.Alias != "hostA" || peer.Role != RoleDialer {
		t.Fatalf("Peer = %+v, want the committed entry", peer)
	}
	if !peer.PairedAt.Equal(entry.rel.pairedAt) {
		t.Fatalf("PairedAt = %v, want %v", peer.PairedAt, entry.rel.pairedAt)
	}
	peer.Candidates[0].Addr = "tampered:1"
	peer.PublicKey[0] ^= 0xff
	got, _ := table.get(fp)
	if got.obs.peer[0].Addr == "tampered:1" {
		t.Fatal("Peer shares the candidate buffer with the table")
	}
	if got.rel.publicKey[0] == peer.PublicKey[0] {
		t.Fatal("Peer shares the public key buffer with the table")
	}

	unknown, _ := peerTestKey(t)
	if _, ok := p.Peer(unknown); ok {
		t.Fatal("Peer reports an unknown fingerprint as a peer")
	}
	var zero Pairing
	if _, ok := zero.Peer(fp); ok {
		t.Fatal("Peer on a zero Pairing reports a peer")
	}
}

// TestRemoveEphemeralRemovesEntryAndDropsLink checks that RemoveEphemeral removes
// the ephemeral entry committed at pairedAt, calls Drop once, and writes no file.
func TestRemoveEphemeralRemovesEntryAndDropsLink(t *testing.T) {
	t.Parallel()
	table, _, ops := newCountingPeerTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostE", RoleDialer)
	entry.ephemeral = true
	mustPut(t, table, entry)

	transport := &peerTestTransport{}
	p := &Pairing{peers: table, transport: transport}
	base := ops.count()
	if !p.RemoveEphemeral(fp, entry.rel.pairedAt) {
		t.Fatal("RemoveEphemeral returned false for the ephemeral entry")
	}
	if got := ops.count(); got != base {
		t.Fatalf("RemoveEphemeral wrote peers.json %d times, want none", got-base)
	}
	if p.IsPeer(fp) {
		t.Fatal("the ephemeral entry remains after RemoveEphemeral")
	}
	if got := transport.dropped(); len(got) != 1 || got[0] != fp {
		t.Fatalf("Drop calls = %v, want one for %s", got, fingerprintHex(fp))
	}
}

// TestRemoveEphemeralSkipsDropWhenRepairReplacesEntry checks that a re-pairing
// committed between the removal and the drop keeps its link.
func TestRemoveEphemeralSkipsDropWhenRepairReplacesEntry(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "old", RoleDialer)
	entry.ephemeral = true
	mustPut(t, table, entry)

	transport := &peerTestTransport{}
	p := &Pairing{peers: table, transport: transport}

	var repairErr error
	table.afterRemove = func() {
		_, repairErr = table.put(peerTestEntry(fp, pub, "new", RoleDialer))
	}
	if !p.RemoveEphemeral(fp, entry.rel.pairedAt) {
		t.Fatal("RemoveEphemeral returned false for the ephemeral entry")
	}
	if repairErr != nil {
		t.Fatalf("re-pairing commit: %v", repairErr)
	}
	if got := transport.dropped(); len(got) != 0 {
		t.Fatalf("Drop called for a superseded entry: %v", got)
	}
	if !p.IsPeer(fp) {
		t.Fatal("the re-paired entry was removed")
	}
	if got, ok := p.Alias(fp); !ok || got != "new" {
		t.Fatalf("alias = %q, %v, want new, true", got, ok)
	}
}

// TestRemoveEphemeralIgnoresOtherEntries checks that RemoveEphemeral returns
// false, calls no Drop and changes nothing for an unknown fingerprint, a
// persisted entry, a persisted entry replaced at a different pairedAt, and an
// ephemeral entry with a different pairedAt.
func TestRemoveEphemeralIgnoresOtherEntries(t *testing.T) {
	t.Parallel()
	pairedAt := time.Date(2026, 11, 18, 12, 0, 0, 123456789, time.UTC)
	later := pairedAt.Add(time.Hour)

	cases := []struct {
		name      string
		ephemeral bool
		entryAt   time.Time
		queryAt   time.Time
	}{
		{name: "persisted entry", entryAt: pairedAt, queryAt: pairedAt},
		{name: "persisted entry replaced at a different pairedAt", entryAt: later, queryAt: pairedAt},
		{name: "ephemeral entry with a different pairedAt", ephemeral: true, entryAt: later, queryAt: pairedAt},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			table, _, ops := newCountingPeerTable(t)
			fp, pub := peerTestKey(t)
			entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
			entry.rel.pairedAt = tc.entryAt
			entry.ephemeral = tc.ephemeral
			mustPut(t, table, entry)

			transport := &peerTestTransport{}
			p := &Pairing{peers: table, transport: transport}
			base := ops.count()
			if p.RemoveEphemeral(fp, tc.queryAt) {
				t.Fatal("RemoveEphemeral returned true, want false")
			}
			if got := ops.count(); got != base {
				t.Fatalf("RemoveEphemeral wrote peers.json %d times, want none", got-base)
			}
			if got := transport.dropped(); len(got) != 0 {
				t.Fatalf("Drop calls = %v, want none", got)
			}
			if !p.IsPeer(fp) {
				t.Fatal("the entry was removed, want it kept")
			}
		})
	}

	t.Run("unknown fingerprint", func(t *testing.T) {
		t.Parallel()
		table, _, ops := newCountingPeerTable(t)
		fp, pub := peerTestKey(t)
		entry := peerTestEntry(fp, pub, "hostE", RoleDialer)
		entry.ephemeral = true
		mustPut(t, table, entry)

		unknown, _ := peerTestKey(t)
		transport := &peerTestTransport{}
		p := &Pairing{peers: table, transport: transport}
		base := ops.count()
		if p.RemoveEphemeral(unknown, entry.rel.pairedAt) {
			t.Fatal("RemoveEphemeral removed an unknown fingerprint")
		}
		if got := ops.count(); got != base {
			t.Fatalf("RemoveEphemeral wrote peers.json %d times, want none", got-base)
		}
		if got := transport.dropped(); len(got) != 0 {
			t.Fatalf("Drop calls = %v, want none", got)
		}
		if !p.IsPeer(fp) {
			t.Fatal("RemoveEphemeral changed an unrelated entry")
		}
	})
}

// TestRemoveEphemeralDropAfterLock checks that Drop runs after the peer table's
// lock is released: a transport whose Drop queries the table does not deadlock.
func TestRemoveEphemeralDropAfterLock(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostE", RoleDialer)
	entry.ephemeral = true
	mustPut(t, table, entry)

	probe := &lockProbeTransport{pairing: &Pairing{peers: table}, dropped: make(chan Fingerprint, 1)}
	probe.pairing.transport = probe
	p := probe.pairing

	removed := make(chan bool, 1)
	go func() {
		removed <- p.RemoveEphemeral(fp, entry.rel.pairedAt)
	}()
	select {
	case ok := <-removed:
		if !ok {
			t.Fatal("RemoveEphemeral returned false for the ephemeral entry")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RemoveEphemeral deadlocked: Drop runs under the peer table's lock")
	}
	select {
	case got := <-probe.dropped:
		if got != fp {
			t.Fatalf("Drop called for %s, want %s", fingerprintHex(got), fingerprintHex(fp))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Drop was not called")
	}
}

// lockProbeTransport queries the peer table from Drop, which would deadlock if
// Drop ran while the peer table's lock were held.
type lockProbeTransport struct {
	pairing *Pairing
	dropped chan Fingerprint
}

func (t *lockProbeTransport) PairDial(context.Context, string, []Fingerprint, func(PairConn) error) error {
	return errors.New("lockProbeTransport: unexpected PairDial")
}

func (t *lockProbeTransport) Drop(fp Fingerprint) {
	t.pairing.IsPeer(fp)
	t.dropped <- fp
}

// TestUnpairSnapshotsAliasBeforeRemoval checks that Alias reports the alias
// before Unpair and none after.
func TestUnpairSnapshotsAliasBeforeRemoval(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))
	p := &Pairing{peers: table, transport: &peerTestTransport{}}
	if got, ok := p.Alias(fp); !ok || got != "hostA" {
		t.Fatalf("Alias before Unpair = %q, %v", got, ok)
	}
	if err := p.Unpair(fp); err != nil {
		t.Fatalf("Unpair: %v", err)
	}
	if got, ok := p.Alias(fp); ok {
		t.Fatalf("Alias after Unpair = %q, %v, want empty and false", got, ok)
	}
}

// TestPairingAddressLookups checks Alias, PeersWithAlias and PeersWithPrefix over
// committed peers only, including a peer whose self-reported alias is empty and
// a dormant local alias that must be ignored.
func TestPairingAddressLookups(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fpA, pubA := peerTestKey(t)
	fpB, pubB := peerTestKey(t)
	fpC, pubC := peerTestKey(t)

	entryA := peerTestEntry(fpA, pubA, "hostA", RoleDialer)
	mustPut(t, table, entryA)
	mustPut(t, table, peerTestEntry(fpB, pubB, "hostB", RoleAcceptor))
	entryC := peerTestEntry(fpC, pubC, "", RoleAcceptor)
	mustPut(t, table, entryC)

	fpUnknown, _ := peerTestKey(t)
	p := &Pairing{peers: table}

	cases := []struct {
		fp    Fingerprint
		want  string
		found bool
	}{
		{fpA, "hostA", true}, // the reported alias, not the dormant local alias
		{fpB, "hostB", true},
		{fpC, fingerprintHex(fpC)[:renderedPrefixLen], true}, // empty alias shown under the prefix
		{fpUnknown, "", false},
	}
	for _, c := range cases {
		got, ok := p.Alias(c.fp)
		if ok != c.found || got != c.want {
			t.Errorf("Alias(%s) = (%q, %v), want (%q, %v)", fingerprintHex(c.fp), got, ok, c.want, c.found)
		}
	}

	aliasCases := []struct {
		alias string
		want  []Fingerprint
	}{
		{"hostA", []Fingerprint{fpA}},
		{"local-a", []Fingerprint{}},
		{fingerprintHex(fpC)[:renderedPrefixLen], []Fingerprint{fpC}},
		{"nobody", []Fingerprint{}},
	}
	for _, c := range aliasCases {
		if got := p.PeersWithAlias(c.alias); !fingerprintsEqual(got, c.want) {
			t.Errorf("PeersWithAlias(%q) = %v, want %v", c.alias, got, c.want)
		}
	}

	prefixCases := []struct {
		prefix string
		want   []Fingerprint
	}{
		{fingerprintHex(fpA)[:renderedPrefixLen], []Fingerprint{fpA}},
		{strings.ToUpper(fingerprintHex(fpB)[:renderedPrefixLen]), []Fingerprint{fpB}},
		{fingerprintHex(fpUnknown), []Fingerprint{}},
	}
	for _, c := range prefixCases {
		if got := p.PeersWithPrefix(c.prefix); !fingerprintsEqual(got, c.want) {
			t.Errorf("PeersWithPrefix(%q) = %v, want %v", c.prefix, got, c.want)
		}
	}

	all := p.PeersWithPrefix("")
	if len(all) != 3 {
		t.Fatalf("PeersWithPrefix(\"\") returned %d peers, want the 3 committed", len(all))
	}
	for i := 1; i < len(all); i++ {
		if fingerprintHex(all[i-1]) >= fingerprintHex(all[i]) {
			t.Errorf("PeersWithPrefix is not sorted by fingerprint: %v", all)
			break
		}
	}

	var zero Pairing
	if _, ok := zero.Alias(fpA); ok {
		t.Error("zero Pairing Alias returned ok=true")
	}
	if got := zero.PeersWithAlias("hostA"); len(got) != 0 {
		t.Errorf("zero Pairing PeersWithAlias = %v, want empty", got)
	}
	if got := zero.PeersWithPrefix(""); len(got) != 0 {
		t.Errorf("zero Pairing PeersWithPrefix = %v, want empty", got)
	}
}

func fingerprintsEqual(got, want []Fingerprint) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// lockedAliasConfig models config's lock around broker.alias: the validator runs
// under the lock and the subscriber after it is released.
type lockedAliasConfig struct {
	mu        sync.Mutex
	alias     string
	validator func(newAlias string) error
	onCommit  func(newAlias string)
}

func (c *lockedAliasConfig) set(alias string) error {
	c.mu.Lock()
	if c.validator != nil {
		if err := c.validator(alias); err != nil {
			c.mu.Unlock()
			return err
		}
	}
	c.alias = alias
	c.mu.Unlock()
	if c.onCommit != nil {
		c.onCommit(alias)
	}
	return nil
}

func (c *lockedAliasConfig) get() (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.alias, nil
}

const (
	// lockOrderRounds must stay large enough that the two sides overlap on every
	// run, which is what exposes an inverted lock order.
	lockOrderRounds = 100
	roundSamples    = 20
	// stallFactor gives the no-progress window as a multiple of the slower measured round and must leave room for the scheduler and the other side's critical section, so do not shrink it.
	stallFactor = 100
	// minStallWindow floors the window at what the scheduler and timer can
	// resolve; do not shrink it.
	minStallWindow = time.Second
	// maxStallWindow caps the window so an abnormally slow measurement still
	// fails within an acceptable time.
	maxStallWindow = 30 * time.Second
)

// TestAliasValidationKeepsTheConfigPairingLockOrder checks that the broker.alias
// validator holding config's lock and concurrent handshake commits holding the
// pairing lock complete without deadlock.
func TestAliasValidationKeepsTheConfigPairingLockOrder(t *testing.T) {
	// The rule is config lock then pairing lock, never the reverse: pairing must
	// not call config while its table lock is held.
	cfg := &lockedAliasConfig{alias: "self"}
	s := newHSSettings(t)
	s.alias = "self"
	s.aliasFunc = cfg.get // reading the own alias takes config's lock
	p := hsNewPairing(t, s, &hsTransport{}, newHSClock())

	cfg.validator = func(newAlias string) error {
		if got := p.PeersWithAlias(newAlias); len(got) > 0 {
			return fmt.Errorf("alias %q resolves to a peer", newAlias)
		}
		return nil
	}

	type peerKey struct {
		fp    Fingerprint
		pub   []byte
		alias string
	}

	// The no-progress window is derived from measured rounds, so load that only
	// slows each round cannot fail the test.
	measureKeys := make([]peerKey, roundSamples)
	for i := range measureKeys {
		fp, pub := peerTestKey(t)
		measureKeys[i] = peerKey{fp: fp, pub: pub, alias: fmt.Sprintf("measure-%d", i)}
	}
	var measureErr error
	configRound := meanRoundDuration(roundSamples, func() {
		if err := cfg.set("measure-own"); err != nil && measureErr == nil {
			measureErr = err
		}
	})
	if measureErr != nil {
		t.Fatalf("measuring the validator round: %v", measureErr)
	}
	next := 0
	pairingRound := meanRoundDuration(roundSamples, func() {
		k := measureKeys[next]
		next++
		entry := peerTestEntry(k.fp, k.pub, k.alias, RoleAcceptor)
		if _, err := p.peers.put(entry); err != nil && measureErr == nil {
			measureErr = fmt.Errorf("commit %q: %w", k.alias, err)
		}
	})
	if measureErr != nil {
		t.Fatalf("measuring the commit round: %v", measureErr)
	}

	slowest := configRound
	if pairingRound > slowest {
		slowest = pairingRound
	}
	stallWindow := stallFactor * slowest
	if stallWindow < minStallWindow {
		stallWindow = minStallWindow
	}
	if stallWindow > maxStallWindow {
		stallWindow = maxStallWindow
	}
	t.Logf("one uncontended round: config=%s pairing=%s; failing only after %s without progress (%d× the slower round, clamped to [%s, %s])",
		configRound, pairingRound, stallWindow, stallFactor, minStallWindow, maxStallWindow)

	keys := make([]peerKey, lockOrderRounds)
	for i := range keys {
		fp, pub := peerTestKey(t)
		keys[i] = peerKey{fp: fp, pub: pub, alias: fmt.Sprintf("peer-%d", i)}
	}

	var configRounds, pairingRounds atomic.Int64
	start := make(chan struct{})
	errs := make(chan error, 2)

	go func() {
		<-start
		for i := 0; i < lockOrderRounds; i++ {
			if err := cfg.set(fmt.Sprintf("own-%d", i)); err != nil {
				errs <- fmt.Errorf("validator round %d: %w", i, err)
				return
			}
			configRounds.Add(1)
		}
		errs <- nil
	}()

	go func() {
		<-start
		for i := 0; i < lockOrderRounds; i++ {
			entry := peerTestEntry(keys[i].fp, keys[i].pub, keys[i].alias, RoleAcceptor)
			if _, err := p.peers.put(entry); err != nil {
				errs <- fmt.Errorf("commit %q: %w", keys[i].alias, err)
				return
			}
			pairingRounds.Add(1)
		}
		errs <- nil
	}()

	checkEvery := stallWindow / 10
	if checkEvery < 10*time.Millisecond {
		checkEvery = 10 * time.Millisecond
	}
	ticker := time.NewTicker(checkEvery)
	defer ticker.Stop()

	close(start)
	lastConfig, lastPairing := configRounds.Load(), pairingRounds.Load()
	lastProgress := time.Now()
	finished := 0
	for finished < 2 {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatalf("validator or commit failed: %v", err)
			}
			finished++
		case <-ticker.C:
			doneConfig, donePairing := configRounds.Load(), pairingRounds.Load()
			if doneConfig != lastConfig || donePairing != lastPairing {
				lastConfig, lastPairing = doneConfig, donePairing
				lastProgress = time.Now()
				continue
			}
			if since := time.Since(lastProgress); since < stallWindow {
				continue
			}
			t.Fatalf("no round completed for %s (config completed %d/%d rounds, pairing completed %d/%d rounds; one uncontended round measured config=%s pairing=%s, so the window is %d× the slower round clamped to [%s, %s]): config and pairing locks are inverted\nall goroutine stacks:\n%s",
				time.Since(lastProgress).Round(time.Millisecond), doneConfig, lockOrderRounds, donePairing, lockOrderRounds,
				configRound, pairingRound, stallFactor, minStallWindow, maxStallWindow, allGoroutineStacks())
		}
	}
}

func meanRoundDuration(n int, op func()) time.Duration {
	start := time.Now()
	for i := 0; i < n; i++ {
		op()
	}
	return time.Since(start) / time.Duration(n)
}

func allGoroutineStacks() []byte {
	buf := make([]byte, 64<<10)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return buf[:n]
		}
		buf = make([]byte, 2*len(buf))
	}
}

// TestObserveAliasEqualToOwnAliasIsStored checks that a peer reporting the
// Broker's own alias keeps that alias: aliases need not be unique.
func TestObserveAliasEqualToOwnAliasIsStored(t *testing.T) {
	t.Parallel()

	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "gamma", RoleAcceptor))
	p := &Pairing{peers: table, settings: &peerTestSettings{alias: "beta"}}

	p.ObserveAlias(fp, "beta")

	if got, ok := p.Alias(fp); !ok || got != "beta" {
		t.Fatalf("alias = %q, %v, want beta, true", got, ok)
	}
	if entry, ok := p.peers.get(fp); !ok || entry.obs.alias != "beta" {
		t.Fatalf("entry after ObserveAlias = %+v, %v, want alias beta", entry, ok)
	}
}

// TestREQBrokerPairing003_AliasChangeObservedByLink checks that ObserveAlias
// changes the reported alias and resolution.
func TestREQBrokerPairing003_AliasChangeObservedByLink(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	if _, connectErr, acceptErr := pairWithHello(t, initP, accP, initTr, "STATIC-KEY"); connectErr != nil || acceptErr != nil {
		t.Fatalf("pairing: Connect=%v Accept=%v", connectErr, acceptErr)
	}
	fp := accP.Fingerprint()
	if got, ok := initP.Alias(fp); !ok || got != "beta" {
		t.Fatalf("alias before the change = %q, %v, want beta, true", got, ok)
	}

	initP.ObserveAlias(fp, "renamed")
	if got, ok := initP.Alias(fp); !ok || got != "renamed" {
		t.Fatalf("alias after ObserveAlias = %q, %v, want renamed, true", got, ok)
	}
	if got := initP.PeersWithAlias("renamed"); len(got) != 1 || got[0] != fp {
		t.Fatalf("PeersWithAlias(renamed) = %v, want the peer fingerprint", got)
	}
	if got := initP.PeersWithAlias("beta"); len(got) != 0 {
		t.Fatal("the old alias still matches after the change")
	}
}

// countingOps counts every call through the fileOps interface, so a test that
// asserts zero covers writes, renames, directory syncs, reads and removals
// alike rather than WriteFile alone. The separate write count, one per
// peers.json rewrite, backs the tests that expect exactly one rewrite.
type countingOps struct {
	*peerTestOps

	mu         sync.Mutex
	operations int
	writes     int
}

func (o *countingOps) bump() {
	o.mu.Lock()
	o.operations++
	o.mu.Unlock()
}

func (o *countingOps) WriteFile(path string, data []byte, mode os.FileMode) error {
	o.mu.Lock()
	o.operations++
	o.writes++
	o.mu.Unlock()
	return o.peerTestOps.WriteFile(path, data, mode)
}

func (o *countingOps) Rename(oldpath, newpath string) error {
	o.bump()
	return o.peerTestOps.Rename(oldpath, newpath)
}

func (o *countingOps) SyncDir(dir string) error {
	o.bump()
	return o.peerTestOps.SyncDir(dir)
}

func (o *countingOps) ReadFile(path string) ([]byte, error) {
	o.bump()
	return o.peerTestOps.ReadFile(path)
}

func (o *countingOps) Remove(path string) error {
	o.bump()
	return o.peerTestOps.Remove(path)
}

func (o *countingOps) count() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.operations
}

func (o *countingOps) writeCount() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.writes
}

func newCountingPeerTable(t *testing.T) (*peerTable, string, *countingOps) {
	t.Helper()
	dir := t.TempDir()
	stateDir := t.TempDir()
	path := filepath.Join(dir, "peers.json")
	ops := &countingOps{peerTestOps: &peerTestOps{fileOps: realFileOps{}}}
	table, err := loadPeerTable(path, filepath.Join(stateDir, peersObservedFileName), ops)
	if err != nil {
		t.Fatalf("loadPeerTable: %v", err)
	}
	return table, path, ops
}

// TestCountingOpsCountsEveryFileOperation checks that the counter behind the
// no-file-operation tests observes every method of fileOps, not only WriteFile.
func TestCountingOpsCountsEveryFileOperation(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "peers.json")
	renamed := filepath.Join(dir, "renamed.json")
	ops := &countingOps{peerTestOps: &peerTestOps{fileOps: realFileOps{}}}

	steps := []struct {
		name string
		op   func() error
	}{
		{"WriteFile", func() error { return ops.WriteFile(path, []byte("x"), 0o600) }},
		{"ReadFile", func() error { _, err := ops.ReadFile(path); return err }},
		{"Rename", func() error { return ops.Rename(path, renamed) }},
		{"SyncDir", func() error { return ops.SyncDir(dir) }},
		{"Remove", func() error { return ops.Remove(renamed) }},
	}
	for i, step := range steps {
		if err := step.op(); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if got := ops.count(); got != i+1 {
			t.Fatalf("count after %s = %d, want %d", step.name, got, i+1)
		}
	}
}

func readPeersFile(t *testing.T, path string) peersFile {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}
	var file peersFile
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatalf("decode peers.json: %v", err)
	}
	return file
}

func readObservedFile(t *testing.T, path string) observedFile {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read peers-observed.json: %v", err)
	}
	var file observedFile
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatalf("decode peers-observed.json: %v", err)
	}
	return file
}

// TestOversizedSelfReportedAliasStoredNormalized checks that an oversized
// self-reported alias is stored normalized, gets no local alias, and writes no
// audit record.
func TestOversizedSelfReportedAliasStoredNormalized(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleAcceptor))

	settings := &peerTestSettings{}
	p := &Pairing{peers: table, settings: settings}
	p.ObserveAlias(fp, strings.Repeat("A", 1<<20+1))

	got, ok := table.get(fp)
	if !ok {
		t.Fatal("the observed peer disappeared from the table")
	}
	if got.obs.alias == "" {
		t.Fatal("the normalized alias was not stored")
	}
	file := readObservedFile(t, table.statePath)
	if len(file.Peers) != 1 {
		t.Fatalf("observed records = %d, want 1", len(file.Peers))
	}
	if n := len(file.Peers[0].Alias); n > config.AliasMaxLen {
		t.Fatalf("persisted alias length = %d, want at most %d", n, config.AliasMaxLen)
	}
	if events := settings.recordedEvents(); len(events) != 0 {
		t.Fatalf("audit events = %+v, want none", events)
	}
}

// TestPutNormalizesSelfReportedAlias checks that put stores the normalized
// alias in peers-observed.json rather than the raw reported value.
func TestPutNormalizesSelfReportedAlias(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)

	reported := strings.Repeat("A x/", 10)
	entry := peerTestEntry(fp, pub, reported, RoleAcceptor)
	mustPut(t, table, entry)

	file := readObservedFile(t, table.statePath)
	if len(file.Peers) != 1 {
		t.Fatalf("observed records = %d, want 1", len(file.Peers))
	}
	stored := file.Peers[0].Alias
	if n := len(stored); n > config.AliasMaxLen {
		t.Fatalf("persisted alias %q has length %d, want at most %d", stored, n, config.AliasMaxLen)
	}
	if !validAlias(stored) {
		t.Fatalf("persisted alias %q does not satisfy the alias rule", stored)
	}
	if stored == reported {
		t.Fatal("persisted alias is the raw reported value")
	}
}

// TestUnchangedSelfReportedFieldsSkipRewrite checks that repeated identical
// alias, address and connected-address observations write peers-observed.json
// once and level.
func TestUnchangedSelfReportedFieldsSkipRewrite(t *testing.T) {
	t.Parallel()
	table, _, ops := newCountingPeerTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))
	p := &Pairing{peers: table, settings: &peerTestSettings{}}

	base := ops.writeCount()
	p.ObserveAlias(fp, "renamed")
	p.ObserveAlias(fp, "renamed")
	if got := ops.writeCount() - base; got != 1 {
		t.Errorf("observeAlias rewrote peers-observed.json %d times, want 1", got)
	}

	acceptor := []config.AdvertisedAddr{direct("192.0.2.10:17443")}
	base = ops.writeCount()
	p.ObservePeerAddresses(fp, acceptor)
	p.ObservePeerAddresses(fp, acceptor)
	if got := ops.writeCount() - base; got != 1 {
		t.Errorf("ObservePeerAddresses rewrote peers-observed.json %d times, want 1", got)
	}

	card := []config.AdvertisedAddr{direct("card.example:17443")}
	base = ops.writeCount()
	p.UpdateCardAddresses(fp, card)
	p.UpdateCardAddresses(fp, card)
	if got := ops.writeCount() - base; got != 1 {
		t.Errorf("UpdateCardAddresses rewrote peers-observed.json %d times, want 1", got)
	}

	base = ops.writeCount()
	p.ObserveConnected(fp, "192.0.2.10:17443")
	p.ObserveConnected(fp, "192.0.2.10:17443")
	if got := ops.writeCount() - base; got != 1 {
		t.Errorf("ObserveConnected rewrote peers-observed.json %d times, want 1", got)
	}
}

// TestOldObservedFileOversizedAliasLoadsNormalized checks that an oversized
// alias in peers-observed.json loads normalized and the next observation
// persists the normalized value.
func TestOldObservedFileOversizedAliasLoadsNormalized(t *testing.T) {
	t.Parallel()
	fp, pub := peerTestKey(t)
	rec := peerRecord{
		Fingerprint: fingerprintHex(fp),
		PublicKey:   base64Std(pub),
		Role:        "dialer",
		PairedAt:    time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC).Format(time.RFC3339Nano),
	}
	data, err := json.Marshal(peersFile{Version: peersFileVersion, Peers: []peerRecord{rec}})
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "peers.json")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	statePath := filepath.Join(t.TempDir(), peersObservedFileName)
	obsDoc := fmt.Sprintf(`{"format":1,"peers":[{"fingerprint":%q,"alias":%q,"peer":[],"card":[],"last_connected":""}]}`,
		fingerprintHex(fp), strings.Repeat("b", config.AliasMaxLen+10))
	if err := os.WriteFile(statePath, []byte(obsDoc), 0o600); err != nil {
		t.Fatalf("write peers-observed.json: %v", err)
	}

	table, err := loadPeerTable(path, statePath, realFileOps{})
	if err != nil {
		t.Fatalf("loadPeerTable with an oversized alias: %v", err)
	}
	got, ok := table.get(fp)
	if !ok {
		t.Fatal("the peer was not loaded")
	}
	if n := len(got.obs.alias); n > config.AliasMaxLen {
		t.Fatalf("loaded alias length = %d, want at most %d", n, config.AliasMaxLen)
	}

	table.observeConnected(fp, "192.0.2.10:17443")
	file := readObservedFile(t, statePath)
	if len(file.Peers) != 1 {
		t.Fatalf("observed records = %d, want 1", len(file.Peers))
	}
	if n := len(file.Peers[0].Alias); n > config.AliasMaxLen {
		t.Fatalf("persisted alias length = %d, want at most %d", n, config.AliasMaxLen)
	}
}

// TestPeerTableNilAndZeroGuards checks that Alias answers on a nil or zero
// Pairing as if the table were empty.
func TestPeerTableNilAndZeroGuards(t *testing.T) {
	t.Parallel()

	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "taken", RoleAcceptor))
	open := &Pairing{peers: table}
	if alias, ok := open.Alias(fp); !ok || alias != "taken" {
		t.Fatalf("Alias on an open table = (%q, %v), want (taken, true)", alias, ok)
	}

	var nilP *Pairing
	if _, ok := nilP.Alias(fp); ok {
		t.Fatal("Alias on a nil Pairing resolved")
	}
	zero := &Pairing{}
	if _, ok := zero.Alias(fp); ok {
		t.Fatal("Alias on a zero Pairing resolved")
	}
}

// TestPeerTablePutAcceptsRepeatedAlias checks that two peers may report one
// alias and are both stored.
func TestPeerTablePutAcceptsRepeatedAlias(t *testing.T) {
	t.Parallel()

	table, _, _ := newPeerTestTable(t)
	fpA, pubA := peerTestKey(t)
	fpB, pubB := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fpA, pubA, "taken", RoleAcceptor))
	mustPut(t, table, peerTestEntry(fpB, pubB, "taken", RoleAcceptor))

	if _, ok := table.get(fpB); !ok {
		t.Fatal("the second peer reporting the alias was not stored")
	}
	if got := len(table.snapshot()); got != 2 {
		t.Fatalf("table holds %d peers, want 2", got)
	}
}

// TestPeerTablePutAcceptsEmptyAlias checks that a peer reporting no alias is
// stored and shown under its fingerprint prefix.
func TestPeerTablePutAcceptsEmptyAlias(t *testing.T) {
	t.Parallel()

	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)

	mustPut(t, table, peerTestEntry(fp, pub, "", RoleAcceptor))
	if got := len(table.snapshot()); got != 1 {
		t.Fatalf("table holds %d peers, want 1", got)
	}
	want := fingerprintHex(fp)[:renderedPrefixLen]
	if alias, ok := table.alias(fp); !ok || alias != want {
		t.Fatalf("alias = (%q, %v), want (%q, true)", alias, ok, want)
	}
}

// TestPeerTablePeersWithAlias covers an alias that no peer reports and one that
// two peers report.
func TestPeerTablePeersWithAlias(t *testing.T) {
	t.Parallel()

	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "shared", RoleAcceptor))
	fpOther, pubOther := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fpOther, pubOther, "shared", RoleAcceptor))

	if got := table.peersWithAlias(""); len(got) != 0 {
		t.Fatalf("peersWithAlias(\"\") = %v, want no match", got)
	}
	if got := table.peersWithAlias("shared"); len(got) != 2 {
		t.Fatalf("peersWithAlias(shared) = %v, want both peers", got)
	}
	if got := table.peersWithAlias("missing"); len(got) != 0 {
		t.Fatalf("peersWithAlias(missing) = %v, want no match", got)
	}
}

// TestPeerTableObserveAliasUnknownPeer checks that observeAlias leaves an unknown
// peer untouched and lets a known peer take a name another peer reports.
func TestPeerTableObserveAliasUnknownPeer(t *testing.T) {
	t.Parallel()

	table, _, _ := newPeerTestTable(t)
	unknown, _ := peerTestKey(t)
	table.observeAlias(unknown, "namesake")
	if got := len(table.snapshot()); got != 0 {
		t.Fatalf("table holds %d peers, want 0", got)
	}

	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "existing", RoleAcceptor))
	table.observeAlias(fp, "existing")
	got, ok := table.get(fp)
	if !ok {
		t.Fatal("the observed peer is missing from the table")
	}
	if got.obs.alias != "existing" {
		t.Fatalf("entry = %+v, want the reported alias", got)
	}
}

// TestLoadPeerTableSurfacesReadError covers a read failure that is not a missing
// file: a directory in place of peers.json.
func TestLoadPeerTableSurfacesReadError(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), peersFileName)
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatalf("prepare directory: %v", err)
	}
	_, err := loadPeerTable(path, "", realFileOps{})
	if !errors.Is(err, ErrStore) {
		t.Fatalf("loadPeerTable(directory) = %v, want ErrStore", err)
	}
	if !errors.Is(err, config.ErrNotOwned) {
		t.Fatalf("loadPeerTable(directory) = %v, want it to wrap config.ErrNotOwned", err)
	}
	if !strings.Contains(err.Error(), "move it aside or remove it") {
		t.Fatalf("loadPeerTable error = %v, want the move-aside advice", err)
	}
}

// TestPeersRecordValidationErrors checks that a record with a bad fingerprint, a
// bad public key or a bad paired_at timestamp is rejected as ErrStore.
func TestPeersRecordValidationErrors(t *testing.T) {
	t.Parallel()

	fp, pub := peerTestKey(t)
	validFP := fingerprintHex(fp)
	validPub := base64Std(pub)
	shortPub := base64Std(pub[:31])
	record := func(fingerprint, publicKey, pairedAt string) string {
		return fmt.Sprintf(`{"version":1,"peers":[{"fingerprint":%q,"public_key":%q,"alias":"a","local_alias":"","role":"acceptor","paired_at":%q}]}`,
			fingerprint, publicKey, pairedAt)
	}

	cases := []struct {
		name string
		doc  string
		want string
	}{
		{"fingerprint length", record("abcd", validPub, "2026-11-18T12:00:00Z"), "hex characters"},
		{"fingerprint not hex", record(strings.Repeat("z", 64), validPub, "2026-11-18T12:00:00Z"), "not hex"},
		{"public key not base64", record(validFP, "!!!!", "2026-11-18T12:00:00Z"), "not base64"},
		{"public key length", record(validFP, shortPub, "2026-11-18T12:00:00Z"), "want 32"},
		{"paired_at", record(validFP, validPub, "yesterday"), "RFC 3339"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), peersFileName)
			if err := os.WriteFile(path, []byte(tc.doc), 0o600); err != nil {
				t.Fatalf("write: %v", err)
			}
			_, err := loadPeerTable(path, "", realFileOps{})
			if !errors.Is(err, ErrStore) {
				t.Fatalf("loadPeerTable = %v, want ErrStore", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("loadPeerTable error = %v, want it to mention %q", err, tc.want)
			}
		})
	}
}

// TestUnpairRemovesPeerFromBothFiles checks that Unpair removes the peer's
// entry from peers.json and peers-observed.json.
func TestUnpairRemovesPeerFromBothFiles(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	table, _ := newPeerTestTableIn(t, dir)
	fpA, pubA := peerTestKey(t)
	fpB, pubB := peerTestKey(t)
	if _, err := table.put(peerTestEntry(fpA, pubA, "alpha", RoleDialer)); err != nil {
		t.Fatalf("put alpha: %v", err)
	}
	if _, err := table.put(peerTestEntry(fpB, pubB, "beta", RoleAcceptor)); err != nil {
		t.Fatalf("put beta: %v", err)
	}
	p := &Pairing{peers: table, settings: &peerTestSettings{stateDir: filepath.Join(dir, "state")}, transport: &peerTestTransport{}}
	if err := p.Unpair(fpA); err != nil {
		t.Fatalf("Unpair: %v", err)
	}
	peersData, _ := os.ReadFile(filepath.Join(dir, peersFileName))
	if strings.Contains(string(peersData), fpA.String()) {
		t.Fatal("peers.json still holds the unpaired peer")
	}
	obsData, _ := os.ReadFile(table.statePath)
	if strings.Contains(string(obsData), fpA.String()) {
		t.Fatal("peers-observed.json still holds the unpaired peer")
	}
	if !strings.Contains(string(obsData), fpB.String()) {
		t.Fatal("peers-observed.json lost the kept peer")
	}
}

// TestObservationGroupWritesOnlyObservations checks that ObserveAlias,
// ObservePeerAddresses, UpdateCardAddresses and ObserveConnected leave
// peers.json byte for byte unchanged and change peers-observed.json.
func TestObservationGroupWritesOnlyObservations(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	table, _ := newPeerTestTableIn(t, dir)
	dataPath := filepath.Join(dir, peersFileName)
	stateDir := filepath.Join(dir, "state")
	fp, pub := peerTestKey(t)

	entry := peerTestEntry(fp, pub, "old", RoleDialer)
	entry.rel.pairingAddr = "192.0.2.10:17443"
	entry.rel.recorded = []config.AdvertisedAddr{direct("recorded.example:17443")}
	if _, err := table.put(entry); err != nil {
		t.Fatalf("put: %v", err)
	}
	peersBefore, err := os.ReadFile(dataPath)
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}
	obsBefore, err := os.ReadFile(table.statePath)
	if err != nil {
		t.Fatalf("read peers-observed.json: %v", err)
	}

	p := &Pairing{peers: table, settings: &peerTestSettings{stateDir: stateDir}}
	steps := []struct {
		name string
		call func()
	}{
		{"ObserveAlias", func() { p.ObserveAlias(fp, "new") }},
		{"ObservePeerAddresses", func() {
			p.ObservePeerAddresses(fp, []config.AdvertisedAddr{direct("peer.example:17443")})
		}},
		{"UpdateCardAddresses", func() {
			p.UpdateCardAddresses(fp, []config.AdvertisedAddr{direct("card.example:17443")})
		}},
		{"ObserveConnected", func() { p.ObserveConnected(fp, "193.0.2.10:17443") }},
	}
	for _, step := range steps {
		step.call()
		peersNow, err := os.ReadFile(dataPath)
		if err != nil {
			t.Fatalf("%s: read peers.json: %v", step.name, err)
		}
		if !bytes.Equal(peersBefore, peersNow) {
			t.Fatalf("%s rewrote peers.json", step.name)
		}
		obsNow, err := os.ReadFile(table.statePath)
		if err != nil {
			t.Fatalf("%s: read peers-observed.json: %v", step.name, err)
		}
		if bytes.Equal(obsBefore, obsNow) {
			t.Fatalf("%s did not change peers-observed.json", step.name)
		}
		obsBefore = obsNow
	}
}

// TestReopenWithStateDirectoryLost checks that losing or emptying the state
// directory loses no peer or relationship field and leaves Candidates with the
// recorded list and pairing address and an empty last connected address.
func TestReopenWithStateDirectoryLost(t *testing.T) {
	cases := []struct {
		name string
		lose func(stateDir string) error
	}{
		{"removed", func(stateDir string) error {
			if err := os.Remove(filepath.Join(stateDir, peersObservedFileName)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			return os.Remove(stateDir)
		}},
		{"empty", func(stateDir string) error {
			if err := os.Remove(filepath.Join(stateDir, peersObservedFileName)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			return nil
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			stateDir := filepath.Join(dir, "state")
			if err := os.Mkdir(stateDir, 0o700); err != nil {
				t.Fatalf("mkdir state: %v", err)
			}
			dataPath := filepath.Join(dir, peersFileName)
			statePath := filepath.Join(stateDir, peersObservedFileName)
			table, err := loadPeerTable(dataPath, statePath, realFileOps{})
			if err != nil {
				t.Fatalf("loadPeerTable: %v", err)
			}
			fp, pub := peerTestKey(t)
			pairedAt := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
			rRecorded := relay("recorded-relay.example:17444", testRelayID)
			entry := peerEntry{
				rel: peerRelationship{
					fingerprint: fp,
					publicKey:   append([]byte(nil), pub...),
					role:        RoleDialer,
					pairedAt:    pairedAt,
					pairingAddr: "192.0.2.10:17443",
					recorded:    []config.AdvertisedAddr{direct("recorded.example:17443"), rRecorded},
				},
				obs: peerObservation{
					alias:         "hostB",
					peer:          []config.AdvertisedAddr{direct("192.0.2.10:17443")},
					card:          []config.AdvertisedAddr{direct("card.example:17443")},
					lastConnected: "192.0.2.10:17443",
				},
			}
			if _, err := table.put(entry); err != nil {
				t.Fatalf("put: %v", err)
			}
			if err := tc.lose(stateDir); err != nil {
				t.Fatalf("lose state directory: %v", err)
			}

			reopened, err := loadPeerTable(dataPath, statePath, realFileOps{})
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			got, ok := reopened.get(fp)
			if !ok {
				t.Fatal("the peer was lost with the state directory")
			}
			if got.rel.fingerprint != fp || !bytes.Equal(got.rel.publicKey, pub) ||
				got.rel.role != RoleDialer || !got.rel.pairedAt.Equal(pairedAt) {
				t.Fatalf("relationship changed: %+v", got.rel)
			}
			if len(got.rel.recorded) != 2 || got.rel.recorded[0].Addr != "recorded.example:17443" ||
				got.rel.recorded[1].Addr != rRecorded.Addr {
				t.Fatalf("recorded addresses = %+v", got.rel.recorded)
			}
			if got.obs.alias != "" || len(got.obs.peer) != 0 || len(got.obs.card) != 0 || got.obs.lastConnected != "" {
				t.Fatalf("observations survived the lost state directory: %+v", got.obs)
			}
			p := &Pairing{peers: reopened}
			addrs, _, last := p.Candidates(fp)
			want := []string{"recorded.example:17443", "192.0.2.10:17443", rRecorded.Addr}
			if strings.Join(addrs, ",") != strings.Join(want, ",") {
				t.Fatalf("Candidates = %v, want recorded then pairing %v", addrs, want)
			}
			if last != "" {
				t.Fatalf("last connected = %q, want empty", last)
			}
		})
	}
}

// TestEnsureStateDirOutsideTableLock checks that the state directory is created
// through EnsureStateDir before the peer table lock is held and is recreated
// after removal by the next changing observation.
func TestEnsureStateDirOutsideTableLock(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	if err := os.Mkdir(stateDir, 0o700); err != nil {
		t.Fatalf("mkdir state: %v", err)
	}
	dataPath := filepath.Join(dir, peersFileName)
	statePath := filepath.Join(stateDir, peersObservedFileName)
	table, err := loadPeerTable(dataPath, statePath, realFileOps{})
	if err != nil {
		t.Fatalf("loadPeerTable: %v", err)
	}
	fp, pub := peerTestKey(t)
	if _, err := table.put(peerTestEntry(fp, pub, "old", RoleDialer)); err != nil {
		t.Fatalf("put: %v", err)
	}
	settings := &lockCheckingSettings{peerTestSettings: &peerTestSettings{stateDir: stateDir}, table: table}
	id, err := generateIdentityInMemory(newHSClock().Now)
	if err != nil {
		t.Fatalf("identity: %v", err)
	}
	p := &Pairing{peers: table, settings: settings, identity: id, transport: &peerTestTransport{}}

	p.ObserveAlias(fp, "first")
	if settings.locked {
		t.Fatal("StateDir or EnsureStateDir ran while the peer table lock was held")
	}
	if got, _ := table.get(fp); got.obs.alias != "first" {
		t.Fatalf("alias = %q, want first", got.obs.alias)
	}

	if err := os.Remove(statePath); err != nil {
		t.Fatalf("remove observations file: %v", err)
	}
	if err := os.Remove(stateDir); err != nil {
		t.Fatalf("remove state directory: %v", err)
	}
	p.ObserveAlias(fp, "second")
	if settings.locked {
		t.Fatal("StateDir or EnsureStateDir ran while the peer table lock was held during recreation")
	}
	data, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatalf("read recreated observations file: %v", err)
	}
	var file observedFile
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatalf("parse recreated observations file: %v", err)
	}
	if len(file.Peers) != 1 || file.Peers[0].Alias != "second" {
		t.Fatalf("recreated observations = %+v, want alias second", file.Peers)
	}
	if settings.ensureCalls < 2 {
		t.Fatalf("EnsureStateDir calls = %d, want at least 2", settings.ensureCalls)
	}

	p.ObservePeerAddresses(fp, []config.AdvertisedAddr{direct("peer.example:17443")})
	if settings.locked {
		t.Fatal("StateDir or EnsureStateDir ran while the peer table lock was held by ObservePeerAddresses")
	}
	p.UpdateCardAddresses(fp, []config.AdvertisedAddr{direct("card.example:17443")})
	if settings.locked {
		t.Fatal("StateDir or EnsureStateDir ran while the peer table lock was held by UpdateCardAddresses")
	}
	p.ObserveConnected(fp, "192.0.2.99:17443")
	if settings.locked {
		t.Fatal("StateDir or EnsureStateDir ran while the peer table lock was held by ObserveConnected")
	}
	card := newTestCard(t, "other", direct("192.0.2.100:17443"))
	if _, err := p.AddFromCard(card, RoleDialer); err != nil {
		t.Fatalf("AddFromCard: %v", err)
	}
	if settings.locked {
		t.Fatal("StateDir or EnsureStateDir ran while the peer table lock was held by AddFromCard")
	}
	if err := p.Unpair(card.Fingerprint); err != nil {
		t.Fatalf("Unpair: %v", err)
	}
	if settings.locked {
		t.Fatal("StateDir or EnsureStateDir ran while the peer table lock was held by Unpair")
	}
}

// TestCommitAndObservationWriteFailures checks the failure order and logging
// rules: a failed peers.json write fails the commit and changes nothing; a
// failed peers-observed.json write never fails the caller, leaves memory with
// the new values, and logs one observations_write_failed warning.
func TestCommitAndObservationWriteFailures(t *testing.T) {
	logs := captureSlog(t)

	t.Run("failed peers.json write fails the commit", func(t *testing.T) {
		dir := t.TempDir()
		stateDir := filepath.Join(dir, "state")
		if err := os.Mkdir(stateDir, 0o700); err != nil {
			t.Fatalf("mkdir state: %v", err)
		}
		dataPath := filepath.Join(dir, peersFileName)
		statePath := filepath.Join(stateDir, peersObservedFileName)
		ops := &selectiveFailOps{peerTestOps: &peerTestOps{fileOps: realFileOps{}}}
		table, err := loadPeerTable(dataPath, statePath, ops)
		if err != nil {
			t.Fatalf("loadPeerTable: %v", err)
		}
		fpA, pubA := peerTestKey(t)
		if _, err := table.put(peerTestEntry(fpA, pubA, "alpha", RoleDialer)); err != nil {
			t.Fatalf("seed: %v", err)
		}
		peersBefore, _ := os.ReadFile(dataPath)
		obsBefore, _ := os.ReadFile(statePath)
		ops.fail = func(path string) bool {
			return strings.HasPrefix(filepath.Base(path), "."+peersFileName+".tmp-")
		}
		ops.err = errors.New("injected peers.json write failure")
		fpB, pubB := peerTestKey(t)
		if _, err := table.putWith(peerTestEntry(fpB, pubB, "beta", RoleDialer), nil); !errors.Is(err, ErrStore) {
			t.Fatalf("put error = %v, want ErrStore", err)
		}
		if _, ok := table.get(fpB); ok {
			t.Fatal("the failed commit changed memory")
		}
		peersAfter, _ := os.ReadFile(dataPath)
		obsAfter, _ := os.ReadFile(statePath)
		if !bytes.Equal(peersBefore, peersAfter) || !bytes.Equal(obsBefore, obsAfter) {
			t.Fatal("a failed peers.json write changed a file")
		}
	})

	t.Run("failed observations write after a commit succeeds", func(t *testing.T) {
		dir := t.TempDir()
		dataPath := filepath.Join(dir, peersFileName)
		statePath := filepath.Join(dir, peersObservedFileName)
		ops := &selectiveFailOps{peerTestOps: &peerTestOps{fileOps: realFileOps{}}}
		table, err := loadPeerTable(dataPath, statePath, ops)
		if err != nil {
			t.Fatalf("loadPeerTable: %v", err)
		}
		fpA, pubA := peerTestKey(t)
		if _, err := table.put(peerTestEntry(fpA, pubA, "alpha", RoleDialer)); err != nil {
			t.Fatalf("seed: %v", err)
		}
		obsBefore, _ := os.ReadFile(statePath)
		ops.fail = func(path string) bool {
			return strings.HasPrefix(filepath.Base(path), "."+peersObservedFileName+".tmp-")
		}
		ops.err = errors.New("injected observations write failure")
		id, err := generateIdentityInMemory(time.Now)
		if err != nil {
			t.Fatalf("identity: %v", err)
		}
		p := &Pairing{peers: table, identity: id, clock: newHSClock(), settings: &peerTestSettings{}}
		cardFP, cardPub := peerTestKey(t)
		card := CardInfo{Fingerprint: cardFP, PublicKey: cardPub, Alias: "beta", Addresses: []config.AdvertisedAddr{direct("192.0.2.50:17443")}}
		logs.Reset()
		replaced, err := p.AddFromCard(card, RoleDialer)
		if err != nil || replaced {
			t.Fatalf("AddFromCard = replaced=%v err=%v, want false, nil", replaced, err)
		}
		if _, ok := table.get(cardFP); !ok {
			t.Fatal("memory does not hold the committed peer")
		}
		peersData, _ := os.ReadFile(dataPath)
		if !strings.Contains(string(peersData), cardFP.String()) {
			t.Fatal("peers.json does not hold the committed peer")
		}
		obsAfter, _ := os.ReadFile(statePath)
		if !bytes.Equal(obsBefore, obsAfter) {
			t.Fatal("the failed observations write changed peers-observed.json")
		}
		if got := countLogLines(logs, "level=WARN", observationsWriteFailedEvent, statePath, "injected observations write failure"); got != 1 {
			t.Fatalf("observations_write_failed lines = %d, want 1 (logs: %q)", got, logs.String())
		}
	})

	t.Run("failed observation write keeps the new value", func(t *testing.T) {
		dir := t.TempDir()
		dataPath := filepath.Join(dir, peersFileName)
		statePath := filepath.Join(dir, peersObservedFileName)
		ops := &selectiveFailOps{peerTestOps: &peerTestOps{fileOps: realFileOps{}}}
		table, err := loadPeerTable(dataPath, statePath, ops)
		if err != nil {
			t.Fatalf("loadPeerTable: %v", err)
		}
		fp, pub := peerTestKey(t)
		if _, err := table.put(peerTestEntry(fp, pub, "old", RoleDialer)); err != nil {
			t.Fatalf("seed: %v", err)
		}
		ops.fail = func(path string) bool {
			return strings.HasPrefix(filepath.Base(path), "."+peersObservedFileName+".tmp-")
		}
		ops.err = errors.New("injected observation failure")
		p := &Pairing{peers: table, settings: &peerTestSettings{}}
		logs.Reset()
		p.ObserveAlias(fp, "new")
		if got, _ := table.get(fp); got.obs.alias != "new" {
			t.Fatalf("alias in memory = %q, want new", got.obs.alias)
		}
		if got := countLogLines(logs, "level=WARN", observationsWriteFailedEvent, statePath, "injected observation failure"); got != 1 {
			t.Fatalf("observations_write_failed lines = %d, want 1 (logs: %q)", got, logs.String())
		}
	})

	t.Run("failed EnsureStateDir never fails the observation", func(t *testing.T) {
		dir := t.TempDir()
		dataPath := filepath.Join(dir, peersFileName)
		statePath := filepath.Join(dir, peersObservedFileName)
		table, err := loadPeerTable(dataPath, statePath, realFileOps{})
		if err != nil {
			t.Fatalf("loadPeerTable: %v", err)
		}
		fp, pub := peerTestKey(t)
		if _, err := table.put(peerTestEntry(fp, pub, "old", RoleDialer)); err != nil {
			t.Fatalf("seed: %v", err)
		}
		p := &Pairing{peers: table, settings: &peerTestSettings{stateDir: dir, ensureErr: errors.New("cannot create state dir")}}
		logs.Reset()
		p.ObserveConnected(fp, "192.0.2.99:17443")
		if got, _ := table.get(fp); got.obs.lastConnected != "192.0.2.99:17443" {
			t.Fatalf("last connected = %q, want the new value", got.obs.lastConnected)
		}
		if got := countLogLines(logs, "level=WARN", observationsWriteFailedEvent, statePath, "cannot create state dir"); got != 1 {
			t.Fatalf("observations_write_failed lines = %d, want 1 (logs: %q)", got, logs.String())
		}
	})
}

// TestPeerFileModesRepaired checks that loose modes of peers.json and
// peers-observed.json are repaired to 0600 with one mode_repaired warning per
// file.
func TestPeerFileModesRepaired(t *testing.T) {
	baseDir := t.TempDir()
	stateDir := filepath.Join(baseDir, "state")
	if err := os.Mkdir(stateDir, 0o700); err != nil {
		t.Fatalf("mkdir state: %v", err)
	}
	baseTable, err := loadPeerTable(filepath.Join(baseDir, peersFileName), filepath.Join(stateDir, peersObservedFileName), realFileOps{})
	if err != nil {
		t.Fatalf("loadPeerTable: %v", err)
	}
	fp, pub := peerTestKey(t)
	if _, err := baseTable.put(peerTestEntry(fp, pub, "hostA", RoleDialer)); err != nil {
		t.Fatalf("put: %v", err)
	}
	peersBytes, _ := os.ReadFile(filepath.Join(baseDir, peersFileName))
	obsBytes, _ := os.ReadFile(filepath.Join(stateDir, peersObservedFileName))

	for _, mode := range []os.FileMode{0o644, 0o640, 0o604} {
		dir := t.TempDir()
		dataPath := filepath.Join(dir, peersFileName)
		stDir := filepath.Join(dir, "state")
		if err := os.Mkdir(stDir, 0o700); err != nil {
			t.Fatalf("mkdir state: %v", err)
		}
		statePath := filepath.Join(stDir, peersObservedFileName)
		if err := os.WriteFile(dataPath, peersBytes, mode); err != nil {
			t.Fatalf("write peers.json: %v", err)
		}
		if err := os.Chmod(dataPath, mode); err != nil {
			t.Fatalf("chmod peers.json: %v", err)
		}
		if err := os.WriteFile(statePath, obsBytes, mode); err != nil {
			t.Fatalf("write observations: %v", err)
		}
		if err := os.Chmod(statePath, mode); err != nil {
			t.Fatalf("chmod observations: %v", err)
		}
		logs := captureSlog(t)
		if _, err := loadPeerTable(dataPath, statePath, realFileOps{}); err != nil {
			t.Fatalf("load with mode %#o: %v", mode, err)
		}
		for _, p := range []string{dataPath, statePath} {
			info, err := os.Stat(p)
			if err != nil {
				t.Fatalf("stat %s: %v", p, err)
			}
			if got := info.Mode().Perm(); got != 0o600 {
				t.Fatalf("%s mode after load = %#o, want 0600", p, got)
			}
			if got := countLogLines(logs, config.LogEventModeRepaired, p); got != 1 {
				t.Fatalf("mode_repaired lines for %s = %d, want 1 (logs: %q)", p, got, logs.String())
			}
		}
	}
}

// TestPeerFileRefusalsByOpenOwned checks that a symbolic link, a directory, a
// foreign owner and a changed inode in place of either peer file fail with
// ErrStore wrapping config.ErrNotOwned, name the path and leave the files
// unchanged.
func TestPeerFileRefusalsByOpenOwned(t *testing.T) {
	baseDir := t.TempDir()
	stDir := filepath.Join(baseDir, "state")
	if err := os.Mkdir(stDir, 0o700); err != nil {
		t.Fatalf("mkdir state: %v", err)
	}
	baseTable, err := loadPeerTable(filepath.Join(baseDir, peersFileName), filepath.Join(stDir, peersObservedFileName), realFileOps{})
	if err != nil {
		t.Fatalf("loadPeerTable: %v", err)
	}
	fp, pub := peerTestKey(t)
	if _, err := baseTable.put(peerTestEntry(fp, pub, "hostA", RoleDialer)); err != nil {
		t.Fatalf("put: %v", err)
	}
	peersBytes, _ := os.ReadFile(filepath.Join(baseDir, peersFileName))
	obsBytes, _ := os.ReadFile(filepath.Join(stDir, peersObservedFileName))

	targets := []struct {
		name  string
		isObs bool
	}{
		{"peers.json", false},
		{"peers-observed.json", true},
	}
	for _, target := range targets {
		for _, kind := range []string{"symlink", "directory", "foreign owner", "changed inode"} {
			dir := t.TempDir()
			dataPath := filepath.Join(dir, peersFileName)
			stDir := filepath.Join(dir, "state")
			if err := os.Mkdir(stDir, 0o700); err != nil {
				t.Fatalf("mkdir state: %v", err)
			}
			statePath := filepath.Join(stDir, peersObservedFileName)
			if err := os.WriteFile(dataPath, peersBytes, 0o600); err != nil {
				t.Fatalf("write peers.json: %v", err)
			}
			if err := os.WriteFile(statePath, obsBytes, 0o600); err != nil {
				t.Fatalf("write observations: %v", err)
			}
			targetPath := dataPath
			if target.isObs {
				targetPath = statePath
			}
			switch kind {
			case "symlink":
				if err := os.Remove(targetPath); err != nil {
					t.Fatalf("remove target: %v", err)
				}
				other := filepath.Join(dir, "other")
				if err := os.WriteFile(other, []byte("x"), 0o600); err != nil {
					t.Fatalf("write other: %v", err)
				}
				if err := os.Symlink(other, targetPath); err != nil {
					t.Fatalf("symlink: %v", err)
				}
			case "directory":
				if err := os.Remove(targetPath); err != nil {
					t.Fatalf("remove target: %v", err)
				}
				if err := os.Mkdir(targetPath, 0o700); err != nil {
					t.Fatalf("mkdir target: %v", err)
				}
			}
			var restoreOpenOwned func()
			if kind == "foreign owner" || kind == "changed inode" {
				reason := "it is owned by uid 4242, not 1"
				if kind == "changed inode" {
					reason = "it changed while it was being opened"
				}
				old := openOwned
				restoreOpenOwned = func() { openOwned = old }
				openOwned = func(path string, d bool, flag int) (*os.File, error) {
					if path == targetPath {
						return nil, fmt.Errorf("%w: %s: %s; move it aside or remove it", config.ErrNotOwned, path, reason)
					}
					return old(path, d, flag)
				}
			}
			beforeData, _ := os.ReadFile(dataPath)
			beforeState, _ := os.ReadFile(statePath)
			_, err := loadPeerTable(dataPath, statePath, realFileOps{})
			if restoreOpenOwned != nil {
				restoreOpenOwned()
			}
			if !errors.Is(err, ErrStore) {
				t.Fatalf("%s (%s): error = %v, want ErrStore", target.name, kind, err)
			}
			if !errors.Is(err, config.ErrNotOwned) {
				t.Fatalf("%s (%s): error = %v, want config.ErrNotOwned", target.name, kind, err)
			}
			if !strings.Contains(err.Error(), targetPath) {
				t.Fatalf("%s (%s): error = %v, want it to name %s", target.name, kind, err, targetPath)
			}
			if !strings.Contains(err.Error(), "move it aside or remove it") {
				t.Fatalf("%s (%s): error = %v, want the move-aside advice", target.name, kind, err)
			}
			afterData, _ := os.ReadFile(dataPath)
			afterState, _ := os.ReadFile(statePath)
			if !bytes.Equal(beforeData, afterData) || !bytes.Equal(beforeState, afterState) {
				t.Fatalf("%s (%s): refused start changed a file", target.name, kind)
			}
		}
	}
}

// TestPeerFileUnreadable checks that a peer file with no read permission still
// fails as unreadable; it skips under root.
func TestPeerFileUnreadable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read a file with no permission bits")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, peersFileName)
	if err := os.WriteFile(path, []byte(`{"version":1,"peers":[]}`), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := os.Chmod(path, 0o000); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0o600) })
	_, err := loadPeerTable(path, "", realFileOps{})
	if !errors.Is(err, ErrStore) {
		t.Fatalf("load unreadable peers.json = %v, want ErrStore", err)
	}
	if !strings.Contains(err.Error(), "open") || !strings.Contains(err.Error(), path) {
		t.Fatalf("load error = %v, want it to name the open failure and path", err)
	}
}

type lockCheckingSettings struct {
	*peerTestSettings
	table  *peerTable
	mu     sync.Mutex
	locked bool
}

type selectiveFailOps struct {
	*peerTestOps
	fail func(path string) bool
	err  error
}

func captureSlog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &buf
}

func countLogLines(buf *bytes.Buffer, contains ...string) int {
	count := 0
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		ok := true
		for _, s := range contains {
			if !strings.Contains(line, s) {
				ok = false
				break
			}
		}
		if ok {
			count++
		}
	}
	return count
}
