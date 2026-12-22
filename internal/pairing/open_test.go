package pairing

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/config"
)

// TestOpenRejectsNilTransport checks that Open with a nil transport returns
// ErrNoTransport.
func TestOpenRejectsNilTransport(t *testing.T) {
	p, err := Open(nil)
	if !errors.Is(err, ErrNoTransport) {
		t.Fatalf("Open(nil) error = %v, want ErrNoTransport", err)
	}
	if p != nil {
		t.Fatalf("Open(nil) returned %+v, want nil", p)
	}
}

// TestOpenRejectsEmptyDataDir checks that opening with an empty data directory
// returns ErrNotOpen.
func TestOpenRejectsEmptyDataDir(t *testing.T) {
	s := configSettings{paths: func() config.PathSet { return config.PathSet{} }}
	p, err := newPairing(s, &hsTransport{}, newHSClock(), realFileOps{}, nil)
	if !errors.Is(err, ErrNotOpen) {
		t.Fatalf("open with an empty data directory error = %v, want ErrNotOpen", err)
	}
	if p != nil {
		t.Fatalf("open with an empty data directory returned %+v, want nil", p)
	}
}

// TestOpenGeneratesIdentityAndReloadsIt checks that the first open writes the
// identity with the expected mode, a restart keeps the fingerprint, and the
// first open writes no peer table.
func TestOpenGeneratesIdentityAndReloadsIt(t *testing.T) {
	s := newHSSettings(t)
	clk := newHSClock()

	first, err := newPairing(s, &hsTransport{}, clk, realFileOps{}, rand.Read)
	if err != nil {
		t.Fatalf("first open: %v", err)
	}
	fp := first.Fingerprint()
	if fp.IsZero() {
		t.Fatal("first open produced a zero fingerprint")
	}
	for _, name := range []string{identityKeyFileName, identityCertFileName} {
		info, statErr := os.Stat(filepath.Join(s.dataDir, name))
		if statErr != nil {
			t.Fatalf("%s was not created: %v", name, statErr)
		}
		if got := info.Mode().Perm(); got != identityFileMode {
			t.Fatalf("%s mode = %o, want %o", name, got, identityFileMode)
		}
	}

	second, err := newPairing(s, &hsTransport{}, clk, realFileOps{}, rand.Read)
	if err != nil {
		t.Fatalf("second open: %v", err)
	}
	if got := second.Fingerprint(); got != fp {
		t.Fatalf("fingerprint after restart = %s, want %s", got, fp)
	}
	if _, statErr := os.Stat(filepath.Join(s.dataDir, peersFileName)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("first open wrote %s unexpectedly: %v", peersFileName, statErr)
	}
}

// TestREQBrokerPairing001_FingerprintIgnoresAliasAndListen checks that the
// fingerprint stays the same when the alias, listen address and hostname change.
func TestREQBrokerPairing001_FingerprintIgnoresAliasAndListen(t *testing.T) {
	s := newHSSettings(t)
	s.alias = "alpha"
	s.listen = "127.0.0.1:17443"
	clk := newHSClock()

	first, err := newPairing(s, &hsTransport{}, clk, realFileOps{}, rand.Read)
	if err != nil {
		t.Fatalf("first open: %v", err)
	}
	fp := first.Fingerprint()

	s.mu.Lock()
	s.alias = "beta"
	s.listen = "192.0.2.1:47443"
	s.hostname = "renamed-host"
	s.mu.Unlock()

	second, err := newPairing(s, &hsTransport{}, clk, realFileOps{}, rand.Read)
	if err != nil {
		t.Fatalf("second open: %v", err)
	}
	if got := second.Fingerprint(); got != fp {
		t.Fatalf("fingerprint after changing alias and listen address = %s, want %s", got, fp)
	}
}

// TestOpenLoadsExistingPeerTableOnRestart checks that the peer, its role and
// its reported alias survive a restart.
func TestOpenLoadsExistingPeerTableOnRestart(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	s.alias = "alpha"

	tr := &hsTransport{}
	first, err := newPairing(s, tr, clk, realFileOps{}, rand.Read)
	if err != nil {
		t.Fatalf("first open: %v", err)
	}
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	acc := hsNewPairing(t, accS, &hsTransport{}, clk)

	if _, connectErr, acceptErr := pairWithHello(t, first, acc, tr, "STATIC-KEY"); connectErr != nil || acceptErr != nil {
		t.Fatalf("pairing before restart: Connect=%v Accept=%v", connectErr, acceptErr)
	}
	fp := acc.identity.fingerprint()

	restarted, err := newPairing(s, &hsTransport{}, clk, realFileOps{}, rand.Read)
	if err != nil {
		t.Fatalf("restart open: %v", err)
	}
	if !restarted.IsPeer(fp) {
		t.Fatal("the peer table did not survive a restart")
	}
	if got := restarted.Role(fp); got != RoleDialer {
		t.Fatalf("role after restart = %v, want dialer", got)
	}
	if got, ok := restarted.Alias(fp); !ok || got != "beta" {
		t.Fatalf("alias after restart = %q, %v, want beta, true", got, ok)
	}
}

// TestOpenFailsOnBrokenPeerTable checks that a malformed peers.json makes open
// fail with ErrStore.
func TestOpenFailsOnBrokenPeerTable(t *testing.T) {
	s := newHSSettings(t)
	if err := os.WriteFile(filepath.Join(s.dataDir, peersFileName), []byte(`{"version":1,"peers":[`), peersFileMode); err != nil {
		t.Fatalf("write broken peers.json: %v", err)
	}

	p, err := newPairing(s, &hsTransport{}, newHSClock(), realFileOps{}, rand.Read)
	if !errors.Is(err, ErrStore) {
		t.Fatalf("open with a malformed peers.json error = %v, want ErrStore", err)
	}
	if p != nil {
		t.Fatalf("open with a malformed peers.json returned %+v, want nil", p)
	}
}

// TestOpenFailsOnUnknownPeerTableVersion checks that an unknown peers.json
// version makes open fail with ErrStore.
func TestOpenFailsOnUnknownPeerTableVersion(t *testing.T) {
	s := newHSSettings(t)
	doc := `{"version":2,"peers":[]}`
	if err := os.WriteFile(filepath.Join(s.dataDir, peersFileName), []byte(doc), peersFileMode); err != nil {
		t.Fatalf("write peers.json: %v", err)
	}

	if _, err := newPairing(s, &hsTransport{}, newHSClock(), realFileOps{}, rand.Read); !errors.Is(err, ErrStore) {
		t.Fatalf("open with version 2 error = %v, want ErrStore", err)
	}
}

// TestNewPairingSurfacesIdentityErrors checks that newPairing returns ErrIdentity
// for an unreadable data directory.
func TestNewPairingSurfacesIdentityErrors(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	notDir := filepath.Join(base, "not-a-dir")
	if err := os.WriteFile(notDir, nil, 0o600); err != nil {
		t.Fatalf("prepare file: %v", err)
	}
	s := newHSSettings(t)
	s.dataDir = notDir
	if _, err := newPairing(s, &hsTransport{}, realClock{}, realFileOps{}, nil); !errors.Is(err, ErrIdentity) {
		t.Fatalf("newPairing with a file data directory = %v, want ErrIdentity", err)
	}
}

// noFileOps fails the test on any file operation; an in-memory instance must
// perform none.
type noFileOps struct{ t *testing.T }

func (o noFileOps) unexpected(op string) error {
	o.t.Errorf("unexpected file operation: %s", op)
	return errors.New("unexpected file operation")
}

func (o noFileOps) WriteFile(string, []byte, os.FileMode) error { return o.unexpected("WriteFile") }
func (o noFileOps) Rename(string, string) error                 { return o.unexpected("Rename") }
func (o noFileOps) SyncDir(string) error                        { return o.unexpected("SyncDir") }
func (o noFileOps) ReadFile(string) ([]byte, error)             { return nil, o.unexpected("ReadFile") }
func (o noFileOps) Remove(string) error                         { return o.unexpected("Remove") }

// requireNoFiles fails the test when dir holds any file or subdirectory.
func requireNoFiles(t *testing.T, dir string) {
	t.Helper()
	err := filepath.WalkDir(dir, func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path != dir {
			t.Errorf("unexpected file created: %s", path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
}

// TestNewPairingInMemory checks that an in-memory instance opens with a new
// identity at every call, keeps its peer table in memory, and creates no file
// under HOME or TMPDIR through pairing, observing, removal or unpairing.
func TestNewPairingInMemory(t *testing.T) {
	base := t.TempDir()
	home := filepath.Join(base, "home")
	tmp := filepath.Join(base, "tmp")
	for _, dir := range []string{home, tmp} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}
	t.Setenv("HOME", home)
	t.Setenv("TMPDIR", tmp)

	clk := newHSClock()
	initS := newHSSettings(t)
	initS.dataDir = ""
	initS.alias = "alpha"
	initS.setEphemeral(true)
	tr := &hsTransport{}
	initP, err := newPairing(initS, tr, clk, noFileOps{t}, rand.Read)
	if err != nil {
		t.Fatalf("newPairing initiator: %v", err)
	}

	accS := newHSSettings(t)
	accS.dataDir = ""
	accS.staticKey = "STATIC-KEY"
	accS.setEphemeral(true)
	accP, err := newPairing(accS, &hsTransport{}, clk, noFileOps{t}, rand.Read)
	if err != nil {
		t.Fatalf("newPairing acceptor: %v", err)
	}

	if initP.Fingerprint().IsZero() || accP.Fingerprint().IsZero() {
		t.Fatal("an in-memory instance has a zero fingerprint")
	}
	if initP.Fingerprint() == accP.Fingerprint() {
		t.Fatal("two in-memory instances share a fingerprint")
	}

	peer, connectErr, acceptErr := pairWithHello(t, initP, accP, tr, "STATIC-KEY")
	if connectErr != nil || acceptErr != nil {
		t.Fatalf("pairing in memory: Connect=%v Accept=%v", connectErr, acceptErr)
	}
	if !peer.Ephemeral {
		t.Fatal("the peer committed from an ephemeral declaration is not marked ephemeral")
	}

	initP.ObserveAlias(accP.Fingerprint(), "beta")
	initP.ObserveConnected(accP.Fingerprint(), "127.0.0.1:17443")

	accPeer, ok := accP.Peer(initP.Fingerprint())
	if !ok {
		t.Fatal("the acceptor did not commit the initiator")
	}
	if !accP.RemoveEphemeral(initP.Fingerprint(), accPeer.PairedAt) {
		t.Fatal("RemoveEphemeral on an in-memory ephemeral entry returned false")
	}
	if err := initP.Unpair(accP.Fingerprint()); err != nil {
		t.Fatalf("Unpair on an in-memory instance = %v, want nil", err)
	}

	requireNoFiles(t, home)
	requireNoFiles(t, tmp)
}

// TestOpenMissingStateDirDoesNotCreateIt checks that opening with a missing
// state directory is not an error and that pairing creates no state directory.
func TestOpenMissingStateDirDoesNotCreateIt(t *testing.T) {
	base := t.TempDir()
	s := newHSSettings(t)
	s.stateDir = filepath.Join(base, "missing-state")
	p, err := newPairing(s, &hsTransport{}, newHSClock(), realFileOps{}, rand.Read)
	if err != nil {
		t.Fatalf("open with a missing state directory: %v", err)
	}
	if p == nil {
		t.Fatal("open returned no instance")
	}
	if _, err := os.Stat(s.stateDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("state directory after open = %v, want it absent", err)
	}
}

// TestEarlierPeersFileFixture checks that a v0.16.1 peers.json loads its
// relationships and pairing addresses, ignores the other members, stays byte
// for byte unchanged through Open and observations, and is rewritten without
// them by the next management operation.
func TestEarlierPeersFileFixture(t *testing.T) {
	fixture, err := os.ReadFile(filepath.Join("testdata", "peers-v0.16.1.json"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	var raw struct {
		Peers []struct {
			Fingerprint string `json:"fingerprint"`
			Role        string `json:"role"`
			Addresses   *struct {
				Pairing string `json:"pairing"`
			} `json:"addresses"`
		} `json:"peers"`
	}
	if err := json.Unmarshal(fixture, &raw); err != nil {
		t.Fatalf("parse fixture: %v", err)
	}
	if len(raw.Peers) != 3 {
		t.Fatalf("fixture peers = %d, want 3", len(raw.Peers))
	}

	s := newHSSettings(t)
	clk := newHSClock()
	if _, err := generateIdentity(s.dataDir, clk.Now); err != nil {
		t.Fatalf("prepare identity: %v", err)
	}
	path := filepath.Join(s.dataDir, peersFileName)
	if err := os.WriteFile(path, fixture, peersFileMode); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	p, err := newPairing(s, &hsTransport{}, clk, realFileOps{}, rand.Read)
	if err != nil {
		t.Fatalf("open fixture: %v", err)
	}
	if got := len(p.Peers()); got != 3 {
		t.Fatalf("opened peers = %d, want 3", got)
	}
	for _, rec := range raw.Peers {
		fp, err := parseFingerprint(rec.Fingerprint)
		if err != nil {
			t.Fatalf("parse fixture fingerprint: %v", err)
		}
		wantRole := RoleDialer
		if rec.Role == "acceptor" {
			wantRole = RoleAcceptor
		}
		if got := p.Role(fp); got != wantRole {
			t.Errorf("role of %s = %v, want %v", rec.Fingerprint, got, wantRole)
		}
		if got, ok := p.Alias(fp); !ok || got != rec.Fingerprint[:renderedPrefixLen] {
			t.Errorf("alias of %s = %q, %v, want fingerprint prefix", rec.Fingerprint, got, ok)
		}
	}
	var dialerFP, acceptorFP Fingerprint
	for _, rec := range raw.Peers {
		fp, _ := parseFingerprint(rec.Fingerprint)
		if rec.Role == "dialer" {
			dialerFP = fp
			want := []string{rec.Addresses.Pairing}
			addrs, _, last := p.Candidates(fp)
			if strings.Join(addrs, ",") != strings.Join(want, ",") {
				t.Fatalf("dialer candidates = %v, want only the pairing address %v", addrs, want)
			}
			if last != "" {
				t.Fatalf("dialer last connected = %q, want empty after the state directory starts empty", last)
			}
			if peer, ok := p.Peer(fp); !ok || peer.FromCard {
				t.Fatalf("dialer peer = %+v, %v, want paired dialer with FromCard false", peer, ok)
			}
		} else {
			if addrs, _, last := p.Candidates(fp); len(addrs) != 0 || last != "" {
				t.Fatalf("acceptor candidates = %v, %q, want none", addrs, last)
			}
			acceptorFP = fp
		}
	}

	if afterOpen, err := os.ReadFile(path); err != nil || !bytes.Equal(afterOpen, fixture) {
		t.Fatalf("peers.json after Open differs from the fixture: err=%v", err)
	}

	p.ObserveAlias(dialerFP, "hostD")
	p.ObservePeerAddresses(dialerFP, []config.AdvertisedAddr{direct("198.51.100.7:17443")})
	p.ObserveConnected(dialerFP, "198.51.100.7:17443")
	if afterObs, err := os.ReadFile(path); err != nil || !bytes.Equal(afterObs, fixture) {
		t.Fatalf("peers.json after observations differs from the fixture: err=%v", err)
	}
	stateData, err := os.ReadFile(filepath.Join(s.stateDir, peersObservedFileName))
	if err != nil {
		t.Fatalf("read peers-observed.json: %v", err)
	}
	var stateDoc observedFile
	if err := json.Unmarshal(stateData, &stateDoc); err != nil {
		t.Fatalf("parse peers-observed.json: %v", err)
	}
	foundDialer := false
	for _, rec := range stateDoc.Peers {
		if rec.Fingerprint == dialerFP.String() {
			foundDialer = true
			if rec.Alias != "hostD" {
				t.Errorf("observed alias = %q, want hostD", rec.Alias)
			}
		}
	}
	if !foundDialer {
		t.Fatal("observed file does not hold the dialer")
	}

	if err := p.Unpair(acceptorFP); err != nil {
		t.Fatalf("Unpair: %v", err)
	}
	rewritten, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read rewritten peers.json: %v", err)
	}
	doc := decodeJSONMap(t, rewritten)
	var records []map[string]json.RawMessage
	if err := json.Unmarshal(doc["peers"], &records); err != nil {
		t.Fatalf("decode rewritten peers: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("rewritten peers = %d, want 2", len(records))
	}
	for _, rec := range records {
		for _, key := range []string{"alias", "local_alias", "retired_aliases", "last_connected"} {
			if _, ok := rec[key]; ok {
				t.Errorf("rewritten record still holds %q", key)
			}
		}
		if addrsRaw, ok := rec["addresses"]; ok {
			var addrs map[string]json.RawMessage
			if err := json.Unmarshal(addrsRaw, &addrs); err != nil {
				t.Fatalf("decode addresses: %v", err)
			}
			for _, key := range []string{"acceptor", "card"} {
				if _, present := addrs[key]; present {
					t.Errorf("rewritten addresses still holds %q", key)
				}
			}
		}
	}
}

// TestObservedFileUnreadableReadsEmpty checks that an observations file the
// account owns but cannot read (mode 0000) is logged at error level and read as
// empty, the Broker starts, and the next observation replaces the file.
func TestObservedFileUnreadableReadsEmpty(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read a file with no permission bits")
	}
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
	if err := os.Chmod(statePath, 0o000); err != nil {
		t.Fatalf("chmod observations: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(statePath, 0o600) })

	logs := captureSlog(t)
	s := newHSSettings(t)
	s.dataDir = dir
	s.stateDir = stateDir
	p, err := newPairing(s, &hsTransport{}, newHSClock(), realFileOps{}, rand.Read)
	if err != nil {
		t.Fatalf("Open with an unreadable observations file = %v, want it to start", err)
	}
	if !p.IsPeer(fp) {
		t.Fatal("the peer was lost with the unreadable observations file")
	}
	if got, ok := p.Alias(fp); !ok || got != fp.String()[:renderedPrefixLen] {
		t.Fatalf("alias = %q, %v, want the fingerprint prefix", got, ok)
	}
	if got := countLogLines(logs, "level=WARN", observationsReadFailedEvent, statePath, "permission denied"); got != 1 {
		t.Fatalf("observations_read_failed lines for the unreadable file = %d, want 1 (logs: %q)", got, logs.String())
	}

	p.ObserveAlias(fp, "recovered")
	data, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatalf("read replaced observations file: %v", err)
	}
	var file observedFile
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatalf("parse replaced observations file: %v", err)
	}
	if len(file.Peers) != 1 || file.Peers[0].Alias != "recovered" {
		t.Fatalf("replaced observations = %+v, want alias recovered", file.Peers)
	}
	info, err := os.Stat(statePath)
	if err != nil {
		t.Fatalf("stat replaced observations file: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("replaced observations mode = %#o, want 0600", got)
	}
}
