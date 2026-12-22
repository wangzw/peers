package pairing

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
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

// TestAcceptorObservedRecordIgnoresLists checks that lists in an acceptor's
// peers-observed.json record are ignored on load and left out of the next
// write.
func TestAcceptorObservedRecordIgnoresLists(t *testing.T) {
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
	if got.obs.alias != "kept" || len(got.obs.peer) != 0 || len(got.obs.card) != 0 || got.obs.lastConnected != "" {
		t.Fatalf("acceptor observations = %+v, want alias only", got.obs)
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
	requireKeys(t, file.Peers[0], "fingerprint", "alias")
}
