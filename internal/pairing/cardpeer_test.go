package pairing

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/wangzw/peers/internal/config"
)

type cardTestEnv struct {
	p         *Pairing
	table     *peerTable
	dataPath  string
	statePath string
	stateDir  string
}

func newCardTestEnv(t *testing.T) cardTestEnv {
	t.Helper()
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
	id, err := generateIdentityInMemory(newHSClock().Now)
	if err != nil {
		t.Fatalf("generate identity: %v", err)
	}
	p := &Pairing{
		peers:     table,
		identity:  id,
		clock:     newHSClock(),
		settings:  &peerTestSettings{stateDir: stateDir},
		transport: &peerTestTransport{},
	}
	return cardTestEnv{p: p, table: table, dataPath: dataPath, statePath: statePath, stateDir: stateDir}
}

func newTestCard(t *testing.T, alias string, addrs ...config.AdvertisedAddr) CardInfo {
	t.Helper()
	fp, pub := peerTestKey(t)
	return CardInfo{Fingerprint: fp, PublicKey: pub, Alias: alias, Addresses: addrs}
}

func readPeerFileRecord(t *testing.T, path string) map[string]json.RawMessage {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	doc := decodeJSONMap(t, data)
	var records []map[string]json.RawMessage
	if err := json.Unmarshal(doc["peers"], &records); err != nil {
		t.Fatalf("decode peers: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("records = %d, want 1", len(records))
	}
	return records[0]
}

func readObservedRecord(t *testing.T, path string, fp Fingerprint) map[string]json.RawMessage {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var doc struct {
		Format int                          `json:"format"`
		Peers  []map[string]json.RawMessage `json:"peers"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("decode observations: %v", err)
	}
	if doc.Format != observedFileFormat {
		t.Fatalf("observations format = %d, want %d", doc.Format, observedFileFormat)
	}
	for _, rec := range doc.Peers {
		var got string
		if err := json.Unmarshal(rec["fingerprint"], &got); err != nil {
			t.Fatalf("decode fingerprint: %v", err)
		}
		if got == fp.String() {
			return rec
		}
	}
	t.Fatalf("observations hold no record for %s", fp)
	return nil
}

// TestAddFromCardRefusesOwnCardAndInvalidCard checks that this Broker's own
// card, an unknown role and a card whose public key does not match its
// fingerprint are refused and leave the table and files unchanged.
func TestAddFromCardRefusesOwnCardAndInvalidCard(t *testing.T) {
	env := newCardTestEnv(t)
	own := CardInfo{
		Fingerprint: env.p.identity.fingerprint(),
		PublicKey:   env.p.identity.publicKey(),
		Alias:       "self",
	}
	if _, err := env.p.AddFromCard(own, RoleAcceptor); !errors.Is(err, ErrOwnCard) {
		t.Fatalf("AddFromCard(own card) = %v, want ErrOwnCard", err)
	}
	card := newTestCard(t, "hostB", direct("192.0.2.10:17443"))
	if _, err := env.p.AddFromCard(card, RoleUnknown); err == nil || errors.Is(err, ErrStore) {
		t.Fatalf("AddFromCard(unknown role) = %v, want an input error that is not ErrStore", err)
	}
	otherFP, otherPub := peerTestKey(t)
	bad := CardInfo{Fingerprint: card.Fingerprint, PublicKey: otherPub, Alias: "hostB"}
	if _, err := env.p.AddFromCard(bad, RoleDialer); err == nil || errors.Is(err, ErrStore) {
		t.Fatalf("AddFromCard with a mismatched public key = %v, want an input error that is not ErrStore", err)
	}
	short := CardInfo{Fingerprint: card.Fingerprint, PublicKey: []byte{1, 2, 3}, Alias: "hostB"}
	if _, err := env.p.AddFromCard(short, RoleDialer); err == nil || errors.Is(err, ErrStore) {
		t.Fatalf("AddFromCard with a short public key = %v, want an input error that is not ErrStore", err)
	}
	if got := len(env.p.Peers()); got != 0 {
		t.Fatalf("peers = %d, want none after refused cards", got)
	}
	if _, err := os.Stat(env.dataPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("peers.json after refused cards = %v, want absent", err)
	}
	if _, err := os.Stat(env.statePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("peers-observed.json after refused cards = %v, want absent", err)
	}
	_ = otherFP
}

// TestAddFromCardEmptyAndUnrecognizedCards checks that a card with no item and
// a card with only unrecognized items are committed as any other, with an empty
// recorded list and no candidates, for both roles.
func TestAddFromCardEmptyAndUnrecognizedCards(t *testing.T) {
	cases := []struct {
		name  string
		addrs []config.AdvertisedAddr
	}{
		{"no items", nil},
		{"only unrecognized items", []config.AdvertisedAddr{{Kind: "future", Addr: "future:1"}}},
	}
	for _, tc := range cases {
		for _, role := range []Role{RoleDialer, RoleAcceptor} {
			t.Run(tc.name+"/"+role.String(), func(t *testing.T) {
				env := newCardTestEnv(t)
				card := newTestCard(t, "hostB", tc.addrs...)
				replaced, err := env.p.AddFromCard(card, role)
				if err != nil || replaced {
					t.Fatalf("AddFromCard = replaced=%v err=%v, want false, nil", replaced, err)
				}
				peer, ok := env.p.Peer(card.Fingerprint)
				if !ok {
					t.Fatal("the added peer is missing")
				}
				if peer.Role != role || peer.Alias != "hostB" || peer.Ephemeral {
					t.Fatalf("peer = %+v, want role %v alias hostB", peer, role)
				}
				if peer.FromCard != (role == RoleDialer) {
					t.Fatalf("FromCard = %v, want %v", peer.FromCard, role == RoleDialer)
				}
				if len(peer.Candidates) != 0 || peer.LastConnected != "" {
					t.Fatalf("peer candidates = %v, last %q, want none", peer.Candidates, peer.LastConnected)
				}
				entry, _ := env.table.get(card.Fingerprint)
				if len(entry.rel.recorded) != 0 {
					t.Fatalf("recorded = %v, want empty", entry.rel.recorded)
				}
				if rec := readPeerFileRecord(t, env.dataPath); string(rec["role"]) != `"`+role.String()+`"` ||
					len(rec) != 5 || rec["fingerprint"] == nil || rec["public_key"] == nil || rec["paired_at"] == nil ||
					string(rec["alias_when_added"]) != `"hostB"` {
					t.Fatalf("peers.json record = %v, want only fingerprint, public_key, role, paired_at and alias_when_added", recordKeySet(t, rec))
				}
				if rec := readObservedRecord(t, env.statePath, card.Fingerprint); string(rec["alias"]) != `"hostB"` {
					t.Fatalf("observed alias = %s, want hostB", rec["alias"])
				}
				replaced, err = env.p.AddFromCard(card, role)
				if err != nil || !replaced {
					t.Fatalf("second AddFromCard = replaced=%v err=%v, want true, nil", replaced, err)
				}
			})
		}
	}
}

// TestAddFromCardWritesRecordedForBothRoles checks that both a dialer and an
// acceptor commit write recorded addresses to peers.json and the alias to
// peers-observed.json.
func TestAddFromCardWritesRecordedForBothRoles(t *testing.T) {
	addrs := []config.AdvertisedAddr{
		direct("192.0.2.10:17443"),
		relay("relay.example:17444", testRelayID),
	}
	for _, role := range []Role{RoleDialer, RoleAcceptor} {
		t.Run(role.String(), func(t *testing.T) {
			env := newCardTestEnv(t)
			card := newTestCard(t, "hostB", addrs...)
			if _, err := env.p.AddFromCard(card, role); err != nil {
				t.Fatalf("AddFromCard: %v", err)
			}
			rec := readPeerFileRecord(t, env.dataPath)
			requireKeys(t, rec, "fingerprint", "public_key", "role", "paired_at", "alias_when_added", "addresses")
			var addresses map[string]json.RawMessage
			if err := json.Unmarshal(rec["addresses"], &addresses); err != nil {
				t.Fatalf("decode addresses: %v", err)
			}
			requireKeys(t, addresses, "recorded")
			var recorded []map[string]string
			if err := json.Unmarshal(addresses["recorded"], &recorded); err != nil {
				t.Fatalf("decode recorded: %v", err)
			}
			if len(recorded) != 2 || recorded[0]["addr"] != addrs[0].Addr || recorded[1]["addr"] != addrs[1].Addr {
				t.Fatalf("recorded = %v, want %v", recorded, addrs)
			}

			obsRec := readObservedRecord(t, env.statePath, card.Fingerprint)
			requireKeys(t, obsRec, "fingerprint", "alias", "peer", "card", "last_connected")
			if string(obsRec["peer"]) != `[]` || string(obsRec["card"]) != `[]` || string(obsRec["last_connected"]) != `""` {
				t.Fatalf("observed record = %v, want empty lists and last connected", obsRec)
			}

			peer, ok := env.p.Peer(card.Fingerprint)
			if !ok {
				t.Fatal("the peer is missing")
			}
			want := []string{addrs[0].Addr, addrs[1].Addr}
			if len(peer.Candidates) != 2 || peer.Candidates[0].Addr != want[0] || peer.Candidates[1].Addr != want[1] {
				t.Fatalf("Candidates = %v, want %v", peer.Candidates, want)
			}
			if peer.Candidates[0].Source != SourceRecorded || peer.Candidates[1].Source != SourceRecorded {
				t.Fatalf("candidate sources = %v, want recorded", peer.Candidates)
			}
			if peer.LastConnected != "" {
				t.Fatalf("last connected = %q, want empty", peer.LastConnected)
			}
		})
	}
}

// TestAddFromCardReplacesEntry checks that replacing a dialer with an acceptor
// keeps one entry with the new role and card alias and drops the old recorded
// addresses.
func TestAddFromCardReplacesEntry(t *testing.T) {
	env := newCardTestEnv(t)
	first := newTestCard(t, "one", direct("192.0.2.1:17443"))
	if replaced, err := env.p.AddFromCard(first, RoleDialer); err != nil || replaced {
		t.Fatalf("first AddFromCard = replaced=%v err=%v", replaced, err)
	}
	second := CardInfo{
		Fingerprint: first.Fingerprint,
		PublicKey:   first.PublicKey,
		Alias:       "two",
		Addresses:   []config.AdvertisedAddr{direct("192.0.2.2:17443")},
	}
	replaced, err := env.p.AddFromCard(second, RoleAcceptor)
	if err != nil || !replaced {
		t.Fatalf("second AddFromCard = replaced=%v err=%v, want true, nil", replaced, err)
	}
	if got := len(env.p.Peers()); got != 1 {
		t.Fatalf("peers = %d, want 1", got)
	}
	peer, ok := env.p.Peer(first.Fingerprint)
	if !ok {
		t.Fatal("the peer is missing")
	}
	if peer.Role != RoleAcceptor || peer.Alias != "two" || peer.FromCard {
		t.Fatalf("peer = %+v, want acceptor two from card false", peer)
	}
	if len(peer.Candidates) != 1 || peer.Candidates[0].Addr != "192.0.2.2:17443" {
		t.Fatalf("Candidates = %v, want only the new recorded address", peer.Candidates)
	}
	entry, _ := env.table.get(first.Fingerprint)
	if entry.rel.pairingAddr != "" || len(entry.obs.peer) != 0 || len(entry.obs.card) != 0 || entry.obs.lastConnected != "" {
		t.Fatalf("old state survived replacement: %+v", entry)
	}
	obsRec := readObservedRecord(t, env.statePath, first.Fingerprint)
	if string(obsRec["alias"]) != `"two"` {
		t.Fatalf("observed alias = %s, want two", obsRec["alias"])
	}
}

// TestAddFromCardOfEphemeralPeerPersists checks that adding a card for a
// fingerprint held as an ephemeral peer produces a persisted peer present after
// reopening.
func TestAddFromCardOfEphemeralPeerPersists(t *testing.T) {
	env := newCardTestEnv(t)
	fp, pub := peerTestKey(t)
	ephemeral := peerTestEntry(fp, pub, "ghost", RoleDialer)
	ephemeral.ephemeral = true
	if _, err := env.table.put(ephemeral); err != nil {
		t.Fatalf("seed ephemeral: %v", err)
	}
	if _, err := os.Stat(env.dataPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("peers.json after an ephemeral entry = %v, want absent", err)
	}
	card := CardInfo{Fingerprint: fp, PublicKey: pub, Alias: "real", Addresses: []config.AdvertisedAddr{direct("192.0.2.30:17443")}}
	replaced, err := env.p.AddFromCard(card, RoleAcceptor)
	if err != nil || !replaced {
		t.Fatalf("AddFromCard = replaced=%v err=%v, want true, nil", replaced, err)
	}
	entry, ok := env.table.get(fp)
	if !ok || entry.ephemeral {
		t.Fatalf("entry = %+v, %v, want a persisted entry", entry, ok)
	}
	reopened, err := loadPeerTable(env.dataPath, env.statePath, realFileOps{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	peer, ok := (&Pairing{peers: reopened}).Peer(fp)
	if !ok || peer.Role != RoleAcceptor || peer.Alias != "real" || peer.Ephemeral {
		t.Fatalf("reopened peer = %+v, %v", peer, ok)
	}
}

// TestPeerFromCard checks the FromCard flag for card-added and paired peers of
// both roles.
func TestPeerFromCard(t *testing.T) {
	env := newCardTestEnv(t)
	cardDialer := newTestCard(t, "dialer", direct("192.0.2.1:17443"))
	if _, err := env.p.AddFromCard(cardDialer, RoleDialer); err != nil {
		t.Fatalf("AddFromCard dialer: %v", err)
	}
	cardAcceptor := newTestCard(t, "acceptor", direct("192.0.2.2:17443"))
	if _, err := env.p.AddFromCard(cardAcceptor, RoleAcceptor); err != nil {
		t.Fatalf("AddFromCard acceptor: %v", err)
	}
	pairedDialerFP, pairedDialerPub := peerTestKey(t)
	pairedDialer := peerTestEntry(pairedDialerFP, pairedDialerPub, "paired-dialer", RoleDialer)
	pairedDialer.rel.pairingAddr = "192.0.2.3:17443"
	if _, err := env.table.put(pairedDialer); err != nil {
		t.Fatalf("seed paired dialer: %v", err)
	}
	pairedAcceptorFP, pairedAcceptorPub := peerTestKey(t)
	pairedAcceptor := peerTestEntry(pairedAcceptorFP, pairedAcceptorPub, "paired-acceptor", RoleAcceptor)
	pairedAcceptor.rel.pairingAddr = "192.0.2.4:17443"
	if _, err := env.table.put(pairedAcceptor); err != nil {
		t.Fatalf("seed paired acceptor: %v", err)
	}
	cases := []struct {
		name string
		fp   Fingerprint
		want bool
	}{
		{"card-added dialer", cardDialer.Fingerprint, true},
		{"card-added acceptor", cardAcceptor.Fingerprint, false},
		{"paired dialer", pairedDialerFP, false},
		{"paired acceptor", pairedAcceptorFP, false},
	}
	for _, tc := range cases {
		peer, ok := env.p.Peer(tc.fp)
		if !ok {
			t.Fatalf("%s missing", tc.name)
		}
		if peer.FromCard != tc.want {
			t.Errorf("%s FromCard = %v, want %v", tc.name, peer.FromCard, tc.want)
		}
	}
}

// TestPeerAtPairingAddress checks the pairing-address lookup across spellings
// and the entries that must never match.
func TestPeerAtPairingAddress(t *testing.T) {
	env := newCardTestEnv(t)

	directFP, directPub := peerTestKey(t)
	directEntry := peerTestEntry(directFP, directPub, "direct", RoleDialer)
	directEntry.rel.pairingAddr = "Example.COM:17443"
	if _, err := env.table.put(directEntry); err != nil {
		t.Fatalf("seed direct dialer: %v", err)
	}

	relayFP, relayPub := peerTestKey(t)
	relayAddr := relay("relay.example:17444", testRelayID).Addr
	relayEntry := peerTestEntry(relayFP, relayPub, "relay", RoleDialer)
	relayEntry.rel.pairingAddr = relayAddr
	if _, err := env.table.put(relayEntry); err != nil {
		t.Fatalf("seed relay dialer: %v", err)
	}

	cardDialer := newTestCard(t, "card-dialer", direct("192.0.2.50:17443"))
	if _, err := env.p.AddFromCard(cardDialer, RoleDialer); err != nil {
		t.Fatalf("AddFromCard dialer: %v", err)
	}
	cardAcceptor := newTestCard(t, "card-acceptor", direct("192.0.2.51:17443"))
	if _, err := env.p.AddFromCard(cardAcceptor, RoleAcceptor); err != nil {
		t.Fatalf("AddFromCard acceptor: %v", err)
	}

	ephemeralFP, ephemeralPub := peerTestKey(t)
	ephemeral := peerTestEntry(ephemeralFP, ephemeralPub, "ephemeral", RoleDialer)
	ephemeral.rel.pairingAddr = "192.0.2.60:17443"
	ephemeral.ephemeral = true
	if _, err := env.table.put(ephemeral); err != nil {
		t.Fatalf("seed ephemeral: %v", err)
	}

	matches := []struct {
		query string
		fp    Fingerprint
	}{
		{"example.com:17443", directFP},
		{"EXAMPLE.COM:017443", directFP},
		{"buildbox(example.com:17443)", directFP},
		{"Example.COM:17443", directFP},
		{relayAddr, relayFP},
		{strings.ToUpper(relayAddr), relayFP},
		{"buildbox(" + strings.ToUpper(relayAddr) + ")", relayFP},
	}
	for _, tc := range matches {
		peer, ok := env.p.PeerAtPairingAddress(tc.query)
		if !ok || peer.Fingerprint != tc.fp {
			t.Errorf("PeerAtPairingAddress(%q) = %+v, %v, want %s", tc.query, peer, ok, tc.fp)
		}
	}
	misses := []string{
		"not an address",
		"example.com",
		"192.0.2.50:17443",
		"192.0.2.51:17443",
		"192.0.2.60:17443",
		"other.example:17443",
		"relay://other.relay:17444/" + testRelayID,
	}
	for _, query := range misses {
		if peer, ok := env.p.PeerAtPairingAddress(query); ok {
			t.Errorf("PeerAtPairingAddress(%q) = %+v, want no match", query, peer)
		}
	}

	mem := newMemoryPeerTable(realFileOps{})
	mp := &Pairing{peers: mem, settings: &peerTestSettings{}}
	memFP, memPub := peerTestKey(t)
	memEntry := peerTestEntry(memFP, memPub, "mem", RoleDialer)
	memEntry.rel.pairingAddr = "192.0.2.70:17443"
	if _, err := mem.put(memEntry); err != nil {
		t.Fatalf("memory put: %v", err)
	}
	if peer, ok := mp.PeerAtPairingAddress("192.0.2.70:17443"); ok {
		t.Fatalf("PeerAtPairingAddress in memory = %+v, want no match", peer)
	}
}

// TestAddFromCardConcurrentWithUnpair checks that concurrent AddFromCard and
// Unpair of one fingerprint leave the table and both files consistent.
func TestAddFromCardConcurrentWithUnpair(t *testing.T) {
	env := newCardTestEnv(t)
	card := newTestCard(t, "hostB", direct("192.0.2.10:17443"))
	const rounds = 50
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			_, _ = env.p.AddFromCard(card, RoleDialer)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			_ = env.p.Unpair(card.Fingerprint)
		}
	}()
	wg.Wait()

	reopened, err := loadPeerTable(env.dataPath, env.statePath, realFileOps{})
	if err != nil {
		t.Fatalf("reopen after concurrent operations: %v", err)
	}
	_, inFile := reopened.get(card.Fingerprint)
	_, inMemory := env.table.get(card.Fingerprint)
	if inFile != inMemory {
		t.Fatalf("peer presence: file=%v memory=%v, want equal", inFile, inMemory)
	}
	entries, err := os.ReadDir(env.stateDir)
	if err != nil {
		t.Fatalf("read state dir: %v", err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "."+peersObservedFileName+".tmp-") ||
			strings.HasPrefix(entry.Name(), "."+peersFileName+".tmp-") {
			t.Fatalf("temporary file left behind: %s", entry.Name())
		}
	}
}

// TestAddFromCardInMemory checks that an in-memory table commits the peer in
// memory only and performs no file operation.
func TestAddFromCardInMemory(t *testing.T) {
	table := newMemoryPeerTable(noFileOps{t})
	id, err := generateIdentityInMemory(newHSClock().Now)
	if err != nil {
		t.Fatalf("identity: %v", err)
	}
	p := &Pairing{peers: table, identity: id, clock: newHSClock(), settings: &peerTestSettings{}}
	card := newTestCard(t, "hostB", direct("192.0.2.10:17443"))
	if replaced, err := p.AddFromCard(card, RoleDialer); err != nil || replaced {
		t.Fatalf("AddFromCard in memory = replaced=%v err=%v, want false, nil", replaced, err)
	}
	peer, ok := p.Peer(card.Fingerprint)
	if !ok || peer.Alias != "hostB" || peer.Role != RoleDialer || !peer.FromCard {
		t.Fatalf("in-memory peer = %+v, %v", peer, ok)
	}
	if addrs, _, _ := p.Candidates(card.Fingerprint); len(addrs) != 1 || addrs[0] != "192.0.2.10:17443" {
		t.Fatalf("in-memory candidates = %v", addrs)
	}
}

// TestAddFromCardEmptyCardStoredBytes checks that a card with no address writes
// no addresses member at all, byte for byte as the stored format specifies.
func TestAddFromCardEmptyCardStoredBytes(t *testing.T) {
	for _, role := range []Role{RoleDialer, RoleAcceptor} {
		t.Run(role.String(), func(t *testing.T) {
			env := newCardTestEnv(t)
			card := newTestCard(t, "hostB")
			if _, err := env.p.AddFromCard(card, role); err != nil {
				t.Fatalf("AddFromCard: %v", err)
			}
			want := fmt.Sprintf("{\n  \"version\": 1,\n  \"peers\": [\n    {\n      \"fingerprint\": %q,\n      \"public_key\": %q,\n      \"role\": %q,\n      \"paired_at\": \"2026-11-18T12:00:00Z\",\n      \"alias_when_added\": \"hostB\"\n    }\n  ]\n}",
				card.Fingerprint.String(), base64.StdEncoding.EncodeToString(card.PublicKey), role.String())
			data, err := os.ReadFile(env.dataPath)
			if err != nil {
				t.Fatalf("read peers.json: %v", err)
			}
			if string(data) != want {
				t.Fatalf("peers.json =\n%s\nwant\n%s", data, want)
			}
		})
	}
}

// TestAddFromCardReplacesDialerDropsObservations checks that replacing a dialer
// with another dialer drops the old entry's observed peer list, observed card
// list and last connected address.
func TestAddFromCardReplacesDialerDropsObservations(t *testing.T) {
	env := newCardTestEnv(t)
	first := newTestCard(t, "old", direct("192.0.2.1:17443"))
	if _, err := env.p.AddFromCard(first, RoleDialer); err != nil {
		t.Fatalf("first AddFromCard: %v", err)
	}
	env.p.ObservePeerAddresses(first.Fingerprint, directed("peer.example:17443"))
	env.p.UpdateCardAddresses(first.Fingerprint, directed("card.example:17443"))
	env.p.ObserveConnected(first.Fingerprint, "192.0.2.9:17443")
	before, _ := env.table.get(first.Fingerprint)
	if len(before.obs.peer) != 1 || len(before.obs.card) != 1 || before.obs.lastConnected != "192.0.2.9:17443" {
		t.Fatalf("seed observations = %+v, want peer, card and last connected", before.obs)
	}
	second := CardInfo{
		Fingerprint: first.Fingerprint,
		PublicKey:   first.PublicKey,
		Alias:       "new",
		Addresses:   []config.AdvertisedAddr{direct("192.0.2.2:17443")},
	}
	replaced, err := env.p.AddFromCard(second, RoleDialer)
	if err != nil || !replaced {
		t.Fatalf("second AddFromCard = replaced=%v err=%v, want true, nil", replaced, err)
	}
	got, _ := env.table.get(first.Fingerprint)
	if len(got.obs.peer) != 0 || len(got.obs.card) != 0 || got.obs.lastConnected != "" {
		t.Fatalf("replacement kept old observations: %+v", got.obs)
	}
	if got.obs.alias != "new" {
		t.Fatalf("alias = %q, want new", got.obs.alias)
	}
	if addrs, _, last := env.p.Candidates(first.Fingerprint); len(addrs) != 1 || addrs[0] != "192.0.2.2:17443" || last != "" {
		t.Fatalf("Candidates = %v, %q, want only the new recorded address", addrs, last)
	}
	obsRec := readObservedRecord(t, env.statePath, first.Fingerprint)
	if string(obsRec["alias"]) != `"new"` || string(obsRec["peer"]) != `[]` || string(obsRec["card"]) != `[]` || string(obsRec["last_connected"]) != `""` {
		t.Fatalf("observed record after replacement = %v, want alias only", obsRec)
	}
}

// directed returns the address as a single-element advertised list.
func directed(addr string) []config.AdvertisedAddr {
	return []config.AdvertisedAddr{direct(addr)}
}

// TestPeerRecordedForCardRoles checks that Peer.Recorded carries the stored
// recorded addresses in stored order for both a card-added dialer and a
// card-added acceptor, even when direct and relay items are interleaved and
// unordered.
func TestPeerRecordedForCardRoles(t *testing.T) {
	env := newCardTestEnv(t)
	addrs := []config.AdvertisedAddr{
		relay("z.example:17444", testRelayID),
		direct("b.example:17443"),
		relay("a.example:17444", testRelayID),
		direct("a.example:17443"),
	}
	want := []string{addrs[0].Addr, addrs[1].Addr, addrs[2].Addr, addrs[3].Addr}
	for _, role := range []Role{RoleDialer, RoleAcceptor} {
		card := newTestCard(t, "host-"+role.String(), addrs...)
		if _, err := env.p.AddFromCard(card, role); err != nil {
			t.Fatalf("AddFromCard %s: %v", role, err)
		}
		peer, ok := env.p.Peer(card.Fingerprint)
		if !ok {
			t.Fatalf("%s peer is missing", role)
		}
		if !slices.Equal(peer.Recorded, want) {
			t.Fatalf("%s Peer.Recorded = %v, want stored order %v", role, peer.Recorded, want)
		}
	}
}

// TestAddFromCardReplacesAliasWhenAdded checks that adding a card records its
// alias in peers.json as alias_when_added, that adding a card of the same
// Broker again replaces it, and that an alias failing the alias rules removes
// it, for both roles.
func TestAddFromCardReplacesAliasWhenAdded(t *testing.T) {
	for _, role := range []Role{RoleDialer, RoleAcceptor} {
		t.Run(role.String(), func(t *testing.T) {
			env := newCardTestEnv(t)
			card := newTestCard(t, "first", direct("192.0.2.1:17443"))
			if _, err := env.p.AddFromCard(card, role); err != nil {
				t.Fatalf("first AddFromCard: %v", err)
			}
			rec := readPeerFileRecord(t, env.dataPath)
			if string(rec["alias_when_added"]) != `"first"` {
				t.Fatalf("alias_when_added after first add = %s, want first", rec["alias_when_added"])
			}
			if peer, ok := env.p.Peer(card.Fingerprint); !ok || peer.Alias != "first" || peer.DisplayAlias() != "first" {
				t.Fatalf("peer after first add = %+v, %v, want alias first", peer, ok)
			}

			card.Alias = "second"
			if _, err := env.p.AddFromCard(card, role); err != nil {
				t.Fatalf("second AddFromCard: %v", err)
			}
			rec = readPeerFileRecord(t, env.dataPath)
			if string(rec["alias_when_added"]) != `"second"` {
				t.Fatalf("alias_when_added after second add = %s, want second", rec["alias_when_added"])
			}
			if peer, ok := env.p.Peer(card.Fingerprint); !ok || peer.Alias != "second" || peer.DisplayAlias() != "second" {
				t.Fatalf("peer after second add = %+v, %v, want alias second", peer, ok)
			}

			card.Alias = "bad alias!"
			if _, err := env.p.AddFromCard(card, role); err != nil {
				t.Fatalf("third AddFromCard: %v", err)
			}
			rec = readPeerFileRecord(t, env.dataPath)
			if rec["alias_when_added"] != nil {
				t.Fatalf("alias_when_added after an invalid alias = %s, want the member absent", rec["alias_when_added"])
			}
			obsRec := readObservedRecord(t, env.statePath, card.Fingerprint)
			if string(obsRec["alias"]) != `"bad-alias-"` {
				t.Fatalf("observed alias after an invalid alias = %s, want bad-alias-", obsRec["alias"])
			}
		})
	}
}
