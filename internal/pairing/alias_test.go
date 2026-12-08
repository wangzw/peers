package pairing

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
)

func aliasTestFingerprint(seed byte) Fingerprint {
	var fp Fingerprint
	for i := range fp {
		fp[i] = seed
	}
	return fp
}

// TestValidAlias checks that validAlias accepts the allowed byte set and length
// and rejects everything else.
func TestValidAlias(t *testing.T) {
	t.Parallel()
	valid := []string{"a", "A", "0", "host-1", "a.b_c-d", strings.Repeat("x", 24)}
	for _, s := range valid {
		if !validAlias(s) {
			t.Errorf("validAlias(%q) = false, want true", s)
		}
	}
	invalid := []string{"", strings.Repeat("x", 25), "a b", "a/b", "a:b", "é", "a\n"}
	for _, s := range invalid {
		if validAlias(s) {
			t.Errorf("validAlias(%q) = true, want false", s)
		}
	}
}

// TestSanitizeAliasPart checks that every character outside the alias set becomes
// '-'.
func TestSanitizeAliasPart(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"hostA":   "hostA",
		"a b/c":   "a-b-c",
		"a:b@c":   "a-b-c",
		"ümlaut":  "-mlaut",
		"keep._-": "keep._-",
	}
	for in, want := range cases {
		if got := sanitizeAliasPart(in); got != want {
			t.Errorf("sanitizeAliasPart(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestObserveAliasUsesReportedAliasEvenIfTaken checks that a peer may take an
// alias another peer reports and that no audit record is written.
func TestObserveAliasUsesReportedAliasEvenIfTaken(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fpA, pubA := peerTestKey(t)
	fpB, pubB := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fpA, pubA, "shared", RoleAcceptor))
	mustPut(t, table, peerTestEntry(fpB, pubB, "old", RoleAcceptor))

	settings := &peerTestSettings{}
	p := &Pairing{peers: table, settings: settings}
	p.ObserveAlias(fpB, "shared")

	got, ok := table.get(fpB)
	if !ok {
		t.Fatal("the peer disappeared")
	}
	if got.alias != "shared" {
		t.Fatalf("stored alias = %q, want shared", got.alias)
	}
	if got.localAlias != "" {
		t.Fatalf("a local alias was stored: %q", got.localAlias)
	}
	if events := settings.recordedEvents(); len(events) != 0 {
		t.Fatalf("audit events = %+v, want none", events)
	}
	if got, ok := p.Alias(fpB); !ok || got != "shared" {
		t.Fatalf("alias = %q, %v, want shared, true", got, ok)
	}
	// Two peers report one alias, so PeersWithAlias returns both.
	if got := p.PeersWithAlias("shared"); len(got) != 2 {
		t.Fatalf("PeersWithAlias(shared) = %v, want both peers", got)
	}
}

// TestObserveAliasPersistenceFailureKeepsOldValue checks that a failed write
// keeps the old alias and writes no audit event.
func TestObserveAliasPersistenceFailureKeepsOldValue(t *testing.T) {
	t.Parallel()
	table, _, ops := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "old", RoleAcceptor))

	ops.set(true, false, false)
	settings := &peerTestSettings{}
	p := &Pairing{peers: table, settings: settings}
	p.ObserveAlias(fp, "new-name")

	got, _ := table.get(fp)
	if got.alias != "old" {
		t.Fatalf("alias = %q after failed persist, want old", got.alias)
	}
	if events := settings.recordedEvents(); len(events) != 0 {
		t.Fatalf("audit written despite persistence failure: %+v", events)
	}
}

// TestObserveAliasKeepsDormantFields checks that changing a peer's reported
// alias keeps the local_alias and retired_aliases read from a 0.6.x peers.json
// as they were, in memory and in the file written back.
func TestObserveAliasKeepsDormantFields(t *testing.T) {
	t.Parallel()
	table, path, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostA", RoleAcceptor)
	entry.localAlias = "hostB-2"
	entry.retiredAliases = []string{"old"}
	mustPut(t, table, entry)

	(&Pairing{peers: table}).ObserveAlias(fp, "renamed")

	got, ok := table.get(fp)
	if !ok {
		t.Fatal("the peer disappeared")
	}
	if got.alias != "renamed" {
		t.Fatalf("stored alias = %q, want renamed", got.alias)
	}
	if got.localAlias != "hostB-2" {
		t.Fatalf("local_alias = %q after a rename, want hostB-2", got.localAlias)
	}
	if !equalStrings(got.retiredAliases, []string{"old"}) {
		t.Fatalf("retired_aliases = %v after a rename, want [old]", got.retiredAliases)
	}

	rec := findPeerRecord(t, readPeerRecords(t, path), fp)
	if rec.Alias != "renamed" {
		t.Fatalf("alias on disk = %q, want renamed", rec.Alias)
	}
	if rec.LocalAlias != "hostB-2" {
		t.Fatalf("local_alias on disk = %q, want hostB-2", rec.LocalAlias)
	}
	if !equalStrings(rec.RetiredAliases, []string{"old"}) {
		t.Fatalf("retired_aliases on disk = %v, want [old]", rec.RetiredAliases)
	}
}

// TestObserveBeforeOpenIgnored checks that the observe methods are ignored
// without a panic on a zero Pairing.
func TestObserveBeforeOpenIgnored(t *testing.T) {
	t.Parallel()
	var p Pairing
	fp := aliasTestFingerprint(1)
	p.ObserveAlias(fp, "x")
	p.ObserveConnected(fp, "192.0.2.10:1")
	p.ObserveAcceptorAddresses(fp, []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: "192.0.2.10:1"}})
	p.UpdateCardAddresses(fp, []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: "192.0.2.10:1"}})
}

// TestREQBrokerPairing058_DormantLocalAliasFields checks that a peers.json
// written by 0.6.x, with local_alias and retired_aliases and two peers reporting
// one alias, loads, lists each peer under its own alias, keeps both fields
// through an unrelated write, and drops them with the entry on unpair.
func TestREQBrokerPairing058_DormantLocalAliasFields(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "peers.json")

	fpA, pubA := peerTestKey(t)
	fpB, pubB := peerTestKey(t)
	pairedAt := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	file := peersFile{Version: peersFileVersion, Peers: []peerRecord{
		{
			Fingerprint: fpA.String(),
			PublicKey:   base64.StdEncoding.EncodeToString(pubA),
			Alias:       "hostB",
			// Every dormant value here was refused by the pre-0.7.0 loader:
			// an invalid alias, a retired alias equal to another peer's
			// effective alias, an invalid retired alias, a duplicate, and more
			// than eight entries. The 0.7.0 loader keeps them as they are.
			LocalAlias:     "bad alias",
			RetiredAliases: []string{"hostB", "bad alias", "dup", "dup", "r5", "r6", "r7", "r8", "r9"},
			Role:           "dialer",
			PairedAt:       pairedAt.Format(time.RFC3339Nano),
			Addresses:      &addressesDoc{},
		},
		{
			Fingerprint:    fpB.String(),
			PublicKey:      base64.StdEncoding.EncodeToString(pubB),
			Alias:          "hostB",
			RetiredAliases: []string{"old-b"},
			Role:           "acceptor",
			PairedAt:       pairedAt.Format(time.RFC3339Nano),
		},
	}}
	data, err := json.MarshalIndent(file, "", "  ")
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	if err := os.WriteFile(path, data, peersFileMode); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	table, err := loadPeerTable(path, realFileOps{})
	if err != nil {
		t.Fatalf("load 0.6.3-shaped peers.json: %v", err)
	}
	peers := (&Pairing{peers: table}).Peers()
	if len(peers) != 2 {
		t.Fatalf("peers = %d, want 2", len(peers))
	}
	for _, p := range peers {
		if p.Alias != "hostB" {
			t.Fatalf("peer %s listed under %q, want hostB", p.Fingerprint, p.Alias)
		}
	}

	// An unrelated change to the dialer writes the table again.
	if err := table.observeConnected(fpA, "192.0.2.10:17443"); err != nil {
		t.Fatalf("observeConnected: %v", err)
	}
	got := readPeerRecords(t, path)
	recA := findPeerRecord(t, got, fpA)
	if recA.LocalAlias != "bad alias" {
		t.Fatalf("local_alias = %q after an unrelated write, want bad alias", recA.LocalAlias)
	}
	wantRetiredA := []string{"hostB", "bad alias", "dup", "dup", "r5", "r6", "r7", "r8", "r9"}
	if !equalStrings(recA.RetiredAliases, wantRetiredA) {
		t.Fatalf("retired_aliases = %v after an unrelated write, want %v", recA.RetiredAliases, wantRetiredA)
	}
	recB := findPeerRecord(t, got, fpB)
	if !equalStrings(recB.RetiredAliases, []string{"old-b"}) {
		t.Fatalf("retired_aliases = %v after an unrelated write", recB.RetiredAliases)
	}

	// Unpair drops the fields with the entry.
	if _, _, err := table.remove(fpA); err != nil {
		t.Fatalf("remove: %v", err)
	}
	got = readPeerRecords(t, path)
	if len(got) != 1 {
		t.Fatalf("peers after unpair = %d, want 1", len(got))
	}
	recB = findPeerRecord(t, got, fpB)
	if !equalStrings(recB.RetiredAliases, []string{"old-b"}) {
		t.Fatalf("the remaining peer's retired_aliases = %v", recB.RetiredAliases)
	}
}

// TestREQBrokerPairing059_RepairingDropsDormantFields checks that re-pairing a
// peer that replaces its entry drops the dormant fields.
func TestREQBrokerPairing059_RepairingDropsDormantFields(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
	entry.localAlias = "hostA-2"
	entry.retiredAliases = []string{"old"}
	mustPut(t, table, entry)

	replacement := peerTestEntry(fp, pub, "hostA", RoleDialer)
	mustPut(t, table, replacement)

	got, _ := table.get(fp)
	if got.localAlias != "" || len(got.retiredAliases) != 0 {
		t.Fatalf("re-pairing kept dormant fields: local_alias=%q retired=%v", got.localAlias, got.retiredAliases)
	}
}

func readPeerRecords(t *testing.T, path string) []peerRecord {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var file peersFile
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	return file.Peers
}

func findPeerRecord(t *testing.T, records []peerRecord, fp Fingerprint) peerRecord {
	t.Helper()
	for _, r := range records {
		if r.Fingerprint == fp.String() {
			return r
		}
	}
	t.Fatalf("no record for %s", fp)
	return peerRecord{}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestTruncatePartRuneBoundary covers the rune boundary walk: a cut that would
// split a rune backs off to the previous boundary.
func TestTruncatePartRuneBoundary(t *testing.T) {
	t.Parallel()

	if got := truncatePart("é", 1); got != "" {
		t.Fatalf("truncatePart(\"é\", 1) = %q, want an empty string", got)
	}
	if got := truncatePart("aé", 2); got != "a" {
		t.Fatalf("truncatePart(\"aé\", 2) = %q, want \"a\"", got)
	}
}
