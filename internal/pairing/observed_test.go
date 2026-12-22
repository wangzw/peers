package pairing

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/wangzw/peers/internal/config"
)

// readJSONMap decodes data into a JSON object.
func decodeJSONMap(t *testing.T, data []byte) map[string]json.RawMessage {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("decode JSON object: %v", err)
	}
	return m
}

func recordKeySet(t *testing.T, rec map[string]json.RawMessage) map[string]bool {
	t.Helper()
	out := make(map[string]bool, len(rec))
	for k := range rec {
		out[k] = true
	}
	return out
}

func requireKeys(t *testing.T, m map[string]json.RawMessage, want ...string) {
	t.Helper()
	if len(m) != len(want) {
		t.Fatalf("members = %v, want %v", recordKeySet(t, m), want)
	}
	for _, k := range want {
		if _, ok := m[k]; !ok {
			t.Fatalf("missing member %q in %v", k, recordKeySet(t, m))
		}
	}
}

func (s *lockCheckingSettings) checkTableLock() {
	if s.table.mu.TryLock() {
		s.table.mu.Unlock()
		return
	}
	s.mu.Lock()
	s.locked = true
	s.mu.Unlock()
}

func (s *lockCheckingSettings) StateDir() (string, error) {
	s.checkTableLock()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stateDir, nil
}

func (s *lockCheckingSettings) EnsureStateDir() error {
	s.checkTableLock()
	s.mu.Lock()
	s.ensureCalls++
	dir := s.stateDir
	s.mu.Unlock()
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return nil
}

// TestObservedFileLoadErrors checks that an unparseable or unknown-format
// observations file logs an error and reads as empty, that an entry with an
// unknown fingerprint is ignored, and that the next observation replaces the
// file without the unknown entry.
func TestObservedFileLoadErrors(t *testing.T) {
	logs := captureSlog(t)
	dir := t.TempDir()
	dataPath := filepath.Join(dir, peersFileName)
	statePath := filepath.Join(dir, peersObservedFileName)
	table, err := loadPeerTable(dataPath, statePath, realFileOps{})
	if err != nil {
		t.Fatalf("loadPeerTable: %v", err)
	}
	fp, pub := peerTestKey(t)
	unknownFP, _ := peerTestKey(t)
	if _, err := table.put(peerTestEntry(fp, pub, "old", RoleDialer)); err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := os.WriteFile(statePath, []byte("not json"), 0o600); err != nil {
		t.Fatalf("write broken observations: %v", err)
	}
	logs.Reset()
	reopened, err := loadPeerTable(dataPath, statePath, realFileOps{})
	if err != nil {
		t.Fatalf("load with unparseable observations: %v", err)
	}
	if got, _ := reopened.get(fp); got.obs.alias != "" {
		t.Fatalf("alias = %q, want empty from an unparseable file", got.obs.alias)
	}
	if countLogLines(logs, "level=ERROR", "peers-observed.json") == 0 {
		t.Fatalf("no error log for an unparseable observations file: %q", logs.String())
	}

	if err := os.WriteFile(statePath, []byte(`{"format":2,"peers":[]}`), 0o600); err != nil {
		t.Fatalf("write format 2: %v", err)
	}
	logs.Reset()
	reopened, err = loadPeerTable(dataPath, statePath, realFileOps{})
	if err != nil {
		t.Fatalf("load with format 2: %v", err)
	}
	if got, _ := reopened.get(fp); got.obs.alias != "" {
		t.Fatalf("alias = %q, want empty from format 2", got.obs.alias)
	}
	if countLogLines(logs, "level=ERROR", "peers-observed.json") == 0 {
		t.Fatalf("no error log for format 2: %q", logs.String())
	}

	doc := `{"format":1,"peers":[{"fingerprint":"` + unknownFP.String() + `","alias":"ghost"},{"fingerprint":"` + fp.String() + `","alias":"known"}]}`
	if err := os.WriteFile(statePath, []byte(doc), 0o600); err != nil {
		t.Fatalf("write known and unknown: %v", err)
	}
	reopened, err = loadPeerTable(dataPath, statePath, realFileOps{})
	if err != nil {
		t.Fatalf("load with unknown fingerprint: %v", err)
	}
	if _, ok := reopened.get(unknownFP); ok {
		t.Fatal("an observed entry with an unknown fingerprint created a peer")
	}
	if got, _ := reopened.get(fp); got.obs.alias != "known" {
		t.Fatalf("alias = %q, want known", got.obs.alias)
	}
	p := &Pairing{peers: reopened, settings: &peerTestSettings{}}
	p.ObserveAlias(fp, "changed")
	var file observedFile
	data, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatalf("read observations: %v", err)
	}
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatalf("parse observations: %v", err)
	}
	if len(file.Peers) != 1 || file.Peers[0].Fingerprint != fp.String() {
		t.Fatalf("observations after the write = %+v, want only the known peer", file.Peers)
	}
}

func (o *selectiveFailOps) WriteFile(path string, data []byte, mode os.FileMode) error {
	if o.fail != nil && o.fail(path) {
		return o.err
	}
	return o.peerTestOps.WriteFile(path, data, mode)
}

// TestAcceptorObservedRecordLoadsLists checks that an acceptor's peer list,
// card list and last connected address load from peers-observed.json and stay
// in the next write.
func TestAcceptorObservedRecordLoadsLists(t *testing.T) {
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
	if _, err := table.put(peerTestEntry(fp, pub, "old", RoleAcceptor)); err != nil {
		t.Fatalf("put: %v", err)
	}
	doc := `{"format":1,"peers":[{"fingerprint":"` + fp.String() + `","alias":"kept","peer":[{"kind":"direct","addr":"192.0.2.1:1"}],"card":[{"kind":"direct","addr":"192.0.2.2:1"}],"last_connected":"192.0.2.3:1"}]}`
	if err := os.WriteFile(statePath, []byte(doc), 0o600); err != nil {
		t.Fatalf("write observations: %v", err)
	}
	reopened, err := loadPeerTable(dataPath, statePath, realFileOps{})
	if err != nil {
		t.Fatalf("loadPeerTable: %v", err)
	}
	got, _ := reopened.get(fp)
	if got.obs.alias != "kept" || len(got.obs.peer) != 1 || got.obs.peer[0].Addr != "192.0.2.1:1" ||
		len(got.obs.card) != 1 || got.obs.card[0].Addr != "192.0.2.2:1" || got.obs.lastConnected != "192.0.2.3:1" {
		t.Fatalf("acceptor observations = %+v, want the stored lists and last connected address", got.obs)
	}
	p := &Pairing{peers: reopened, settings: &peerTestSettings{stateDir: stateDir}}
	p.ObserveAlias(fp, "changed")
	data, _ := os.ReadFile(statePath)
	var file struct {
		Peers []map[string]json.RawMessage `json:"peers"`
	}
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatalf("parse observations: %v", err)
	}
	requireKeys(t, file.Peers[0], "fingerprint", "alias", "peer", "card", "last_connected")
	if string(file.Peers[0]["last_connected"]) != `"192.0.2.3:1"` {
		t.Fatalf("last_connected = %s, want 192.0.2.3:1", file.Peers[0]["last_connected"])
	}
}

// TestAcceptorListsAndLastConnectedSurviveReopen checks that an acceptor's
// observations and last connected address written through the three calls
// survive closing and reopening the peer table from disk.
func TestAcceptorListsAndLastConnectedSurviveReopen(t *testing.T) {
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
	if _, err := table.put(peerTestEntry(fp, pub, "hostB", RoleAcceptor)); err != nil {
		t.Fatalf("put: %v", err)
	}
	p := &Pairing{peers: table, settings: &peerTestSettings{stateDir: stateDir}}
	rPeer := relay("r-peer.example:17444", testRelayID)
	rCard := relay("r-card.example:17444", testRelayID)
	p.ObserveAcceptorAddresses(fp, []config.AdvertisedAddr{direct("peer.example:17443"), rPeer})
	p.UpdateCardAddresses(fp, []config.AdvertisedAddr{direct("card.example:17443"), rCard})
	p.ObserveConnected(fp, "192.0.2.9:17443")

	reopened, err := loadPeerTable(dataPath, statePath, realFileOps{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	got, ok := reopened.get(fp)
	if !ok {
		t.Fatal("the acceptor peer was lost on reopen")
	}
	if want := []config.AdvertisedAddr{direct("peer.example:17443"), rPeer}; !slices.Equal(got.obs.peer, want) {
		t.Fatalf("reopened observed peer list = %v, want %v", got.obs.peer, want)
	}
	if want := []config.AdvertisedAddr{direct("card.example:17443"), rCard}; !slices.Equal(got.obs.card, want) {
		t.Fatalf("reopened observed card list = %v, want %v", got.obs.card, want)
	}
	if got.obs.lastConnected != "192.0.2.9:17443" {
		t.Fatalf("reopened last connected = %q, want 192.0.2.9:17443", got.obs.lastConnected)
	}
	rp := &Pairing{peers: reopened}
	addrs, last := rp.Candidates(fp)
	want := []string{"peer.example:17443", "card.example:17443", rPeer.Addr, rCard.Addr}
	if !slices.Equal(addrs, want) || last != "192.0.2.9:17443" {
		t.Fatalf("Candidates after reopen = %v, %q, want %v and 192.0.2.9:17443", addrs, last, want)
	}
	peer, _ := rp.Peer(fp)
	if !slices.Equal(peer.Recorded, []string{}) {
		t.Fatalf("Peer.Recorded = %v, want empty", peer.Recorded)
	}
}

// TestAcceptorRecordedAddressesRoundTrip checks that an acceptor's recorded
// list is written as addresses.recorded in peers.json without a pairing
// address and loads back whole.
func TestAcceptorRecordedAddressesRoundTrip(t *testing.T) {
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
	entry := peerTestEntry(fp, pub, "hostB", RoleAcceptor)
	rRecorded := relay("r-recorded.example:17444", testRelayID)
	entry.rel.recorded = []config.AdvertisedAddr{direct("recorded.example:17443"), rRecorded}
	if _, err := table.put(entry); err != nil {
		t.Fatalf("put: %v", err)
	}

	data, err := os.ReadFile(dataPath)
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}
	var doc struct {
		Peers []map[string]json.RawMessage `json:"peers"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("parse peers.json: %v", err)
	}
	if len(doc.Peers) != 1 {
		t.Fatalf("peers.json records = %d, want 1", len(doc.Peers))
	}
	var addrs map[string]json.RawMessage
	if err := json.Unmarshal(doc.Peers[0]["addresses"], &addrs); err != nil {
		t.Fatalf("decode addresses: %v", err)
	}
	if _, present := addrs["pairing"]; present {
		t.Fatalf("acceptor addresses hold a pairing member: %s", string(doc.Peers[0]["addresses"]))
	}
	var recorded []addrDoc
	if err := json.Unmarshal(addrs["recorded"], &recorded); err != nil {
		t.Fatalf("decode recorded: %v", err)
	}
	if len(recorded) != 2 || recorded[0].Addr != "recorded.example:17443" || recorded[1].Addr != rRecorded.Addr {
		t.Fatalf("recorded = %+v, want the acceptor's list", recorded)
	}

	reopened, err := loadPeerTable(dataPath, statePath, realFileOps{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	got, ok := reopened.get(fp)
	if !ok {
		t.Fatal("the acceptor peer was lost on reopen")
	}
	if want := entry.rel.recorded; !slices.Equal(got.rel.recorded, want) {
		t.Fatalf("reopened recorded = %v, want %v", got.rel.recorded, want)
	}
	if got.rel.pairingAddr != "" {
		t.Fatalf("reopened acceptor pairing address = %q, want empty", got.rel.pairingAddr)
	}
	peer, ok := (&Pairing{peers: reopened}).Peer(fp)
	if !ok {
		t.Fatal("the acceptor peer is missing from the reopened view")
	}
	if want := []string{"recorded.example:17443", rRecorded.Addr}; !slices.Equal(peer.Recorded, want) {
		t.Fatalf("Peer.Recorded = %v, want %v", peer.Recorded, want)
	}
}
