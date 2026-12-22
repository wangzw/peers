package pairing

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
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
	if got.obs.alias != "shared" {
		t.Fatalf("stored alias = %q, want shared", got.obs.alias)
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

// TestObserveAliasPersistenceFailureKeepsNewValue checks that a failed
// observations write keeps the new alias in memory and writes no audit event.
func TestObserveAliasPersistenceFailureKeepsNewValue(t *testing.T) {
	t.Parallel()
	table, _, ops := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "old", RoleAcceptor))

	ops.set(true, false, false)
	settings := &peerTestSettings{}
	p := &Pairing{peers: table, settings: settings}
	p.ObserveAlias(fp, "new-name")

	got, _ := table.get(fp)
	if got.obs.alias != "new-name" {
		t.Fatalf("alias = %q after failed write, want new-name", got.obs.alias)
	}
	if events := settings.recordedEvents(); len(events) != 0 {
		t.Fatalf("audit written despite persistence failure: %+v", events)
	}
}

// TestObserveAliasWritesOnlyObservations checks that changing a peer's reported
// alias changes peers-observed.json and leaves peers.json byte for byte
// unchanged, even when the peer holds an alias recorded when it was added.
func TestObserveAliasWritesOnlyObservations(t *testing.T) {
	t.Parallel()
	table, path, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostA", RoleAcceptor)
	entry.rel.aliasWhenAdded = "recorded"
	mustPut(t, table, entry)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}

	p := &Pairing{peers: table}
	p.ObserveAlias(fp, "renamed")

	got, ok := table.get(fp)
	if !ok {
		t.Fatal("the peer disappeared")
	}
	if got.obs.alias != "renamed" {
		t.Fatalf("stored alias = %q, want renamed", got.obs.alias)
	}
	if got.rel.aliasWhenAdded != "recorded" {
		t.Fatalf("alias when added = %q, want recorded", got.rel.aliasWhenAdded)
	}
	if alias, ok := p.Alias(fp); !ok || alias != "renamed" {
		t.Fatalf("Alias = %q, %v, want renamed, true", alias, ok)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}
	if string(before) != string(after) {
		t.Fatal("ObserveAlias rewrote peers.json")
	}
	obs, err := os.ReadFile(table.statePath)
	if err != nil {
		t.Fatalf("read peers-observed.json: %v", err)
	}
	var file observedFile
	if err := json.Unmarshal(obs, &file); err != nil {
		t.Fatalf("parse peers-observed.json: %v", err)
	}
	if len(file.Peers) != 1 || file.Peers[0].Alias != "renamed" {
		t.Fatalf("observed peers = %+v, want one with alias renamed", file.Peers)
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
	p.ObservePeerAddresses(fp, []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: "192.0.2.10:1"}})
	p.UpdateCardAddresses(fp, []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: "192.0.2.10:1"}})
}

// TestREQBrokerPairing058_DormantLocalAliasFields checks that a peers.json
// written by an earlier release, with alias, local_alias and retired_aliases,
// loads its relationship members, ignores the other members, stays unchanged
// through observations, and is rewritten without them by the next management
// operation.
func TestREQBrokerPairing058_DormantLocalAliasFields(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "peers.json")
	statePath := filepath.Join(t.TempDir(), peersObservedFileName)

	fpA, pubA := peerTestKey(t)
	fpB, pubB := peerTestKey(t)
	pairedAt := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	doc := fmt.Sprintf(`{
  "version": 1,
  "peers": [
    {"fingerprint":%q,"public_key":%q,"alias":"hostB","local_alias":"bad alias","retired_aliases":["hostB","old"],"role":"dialer","paired_at":%q,"addresses":{"acceptor":[],"card":[],"pairing":"192.0.2.10:17443"},"last_connected":"192.0.2.10:17443"},
    {"fingerprint":%q,"public_key":%q,"alias":"hostB","local_alias":"","retired_aliases":["old-b"],"role":"acceptor","paired_at":%q}
  ]
}`, fpA.String(), base64.StdEncoding.EncodeToString(pubA), pairedAt.Format(time.RFC3339Nano),
		fpB.String(), base64.StdEncoding.EncodeToString(pubB), pairedAt.Format(time.RFC3339Nano))
	if err := os.WriteFile(path, []byte(doc), peersFileMode); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}

	table, err := loadPeerTable(path, statePath, realFileOps{})
	if err != nil {
		t.Fatalf("load earlier-shaped peers.json: %v", err)
	}
	p := &Pairing{peers: table}
	peers := p.Peers()
	if len(peers) != 2 {
		t.Fatalf("peers = %d, want 2", len(peers))
	}
	for _, peer := range peers {
		if peer.Alias != "" {
			t.Fatalf("peer %s listed under ignored alias %q, want its fingerprint prefix", peer.Fingerprint, peer.Alias)
		}
	}
	if got, ok := p.Alias(fpA); !ok || got != fpA.String()[:renderedPrefixLen] {
		t.Fatalf("Alias = %q, %v, want the fingerprint prefix", got, ok)
	}
	if got := p.Role(fpA); got != RoleDialer {
		t.Fatalf("Role = %v, want dialer", got)
	}
	if got, _, last := p.Candidates(fpA); len(got) != 1 || got[0] != "192.0.2.10:17443" || last != "" {
		t.Fatalf("Candidates = %v, %q, want only the pairing address and no last connected", got, last)
	}

	// An observation writes only the observations file and leaves peers.json
	// byte for byte unchanged.
	p.ObserveConnected(fpA, "192.0.2.11:17443")
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}
	if string(before) != string(after) {
		t.Fatal("an observation changed peers.json")
	}

	// The next management operation rewrites peers.json without the ignored
	// members.
	if _, _, err := table.remove(fpA); err != nil {
		t.Fatalf("remove: %v", err)
	}
	var file map[string]any
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatalf("parse peers.json: %v", err)
	}
	rawPeers, _ := file["peers"].([]any)
	if len(rawPeers) != 1 {
		t.Fatalf("peers after unpair = %d, want 1", len(rawPeers))
	}
	rec, _ := rawPeers[0].(map[string]any)
	for _, key := range []string{"alias", "local_alias", "retired_aliases", "last_connected"} {
		if _, ok := rec[key]; ok {
			t.Errorf("rewritten record still holds %q", key)
		}
	}
	if addrs, ok := rec["addresses"].(map[string]any); ok {
		for _, key := range []string{"acceptor", "card"} {
			if _, present := addrs[key]; present {
				t.Errorf("rewritten addresses still hold %q", key)
			}
		}
	}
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

// TestEffectiveAliasPrecedence checks that the effective alias is the observed
// alias when not empty, otherwise the alias recorded when added, otherwise the
// fingerprint prefix, through Alias, PeersWithAlias, Peers and DisplayAlias.
func TestEffectiveAliasPrecedence(t *testing.T) {
	t.Parallel()

	t.Run("recorded then observed then empty observation", func(t *testing.T) {
		t.Parallel()
		env := newCardTestEnv(t)
		card := newTestCard(t, "recorded", direct("192.0.2.10:17443"))
		if _, err := env.p.AddFromCard(card, RoleDialer); err != nil {
			t.Fatalf("AddFromCard: %v", err)
		}
		fp := card.Fingerprint

		// Move the state file aside and reopen: with no observation the recorded
		// alias is shown and resolved.
		if err := os.Rename(env.statePath, env.statePath+".aside"); err != nil {
			t.Fatalf("move state file aside: %v", err)
		}
		reopened, err := loadPeerTable(env.dataPath, env.statePath, realFileOps{})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		p := &Pairing{peers: reopened, settings: &peerTestSettings{stateDir: env.stateDir}}

		peers := p.Peers()
		if len(peers) != 1 || peers[0].Alias != "recorded" || peers[0].DisplayAlias() != "recorded" {
			t.Fatalf("Peers = %+v, want Alias and DisplayAlias recorded", peers)
		}
		if got, ok := p.Alias(fp); !ok || got != "recorded" {
			t.Fatalf("Alias = %q, %v, want recorded, true", got, ok)
		}
		if got := p.PeersWithAlias("recorded"); len(got) != 1 || got[0] != fp {
			t.Fatalf("PeersWithAlias(recorded) = %v, want the peer", got)
		}

		// An observed alias that differs takes precedence, and the recorded one
		// no longer matches.
		p.ObserveAlias(fp, "observed")
		peers = p.Peers()
		if len(peers) != 1 || peers[0].Alias != "observed" || peers[0].DisplayAlias() != "observed" {
			t.Fatalf("Peers = %+v, want Alias and DisplayAlias observed", peers)
		}
		if got, ok := p.Alias(fp); !ok || got != "observed" {
			t.Fatalf("Alias = %q, %v, want observed, true", got, ok)
		}
		if got := p.PeersWithAlias("observed"); len(got) != 1 || got[0] != fp {
			t.Fatalf("PeersWithAlias(observed) = %v, want the peer", got)
		}
		if got := p.PeersWithAlias("recorded"); len(got) != 0 {
			t.Fatalf("PeersWithAlias(recorded) = %v, want no match", got)
		}

		// An observed empty alias counts as not reported, so the recorded alias is
		// used again.
		p.ObserveAlias(fp, "")
		peers = p.Peers()
		if len(peers) != 1 || peers[0].Alias != "recorded" || peers[0].DisplayAlias() != "recorded" {
			t.Fatalf("Peers after an empty observation = %+v, want Alias and DisplayAlias recorded", peers)
		}
		if got, ok := p.Alias(fp); !ok || got != "recorded" {
			t.Fatalf("Alias after an empty observation = %q, %v, want recorded, true", got, ok)
		}

		// A state file holding an empty observed alias also counts as not reported.
		emptyObs := fmt.Sprintf(`{"format":1,"peers":[{"fingerprint":%q,"alias":"","peer":[],"card":[],"last_connected":""}]}`,
			fp.String())
		if err := os.WriteFile(env.statePath, []byte(emptyObs), 0o600); err != nil {
			t.Fatalf("write empty observation: %v", err)
		}
		loadedEmpty, err := loadPeerTable(env.dataPath, env.statePath, realFileOps{})
		if err != nil {
			t.Fatalf("reload with empty observed alias: %v", err)
		}
		pe := &Pairing{peers: loadedEmpty}
		if got, ok := pe.Alias(fp); !ok || got != "recorded" {
			t.Fatalf("Alias after loading an empty observed alias = %q, %v, want recorded, true", got, ok)
		}
	})

	t.Run("no recorded and no observed alias uses the prefix", func(t *testing.T) {
		t.Parallel()
		env := newCardTestEnv(t)
		card := newTestCard(t, "", direct("192.0.2.11:17443"))
		if _, err := env.p.AddFromCard(card, RoleDialer); err != nil {
			t.Fatalf("AddFromCard: %v", err)
		}
		fp := card.Fingerprint
		if err := os.Rename(env.statePath, env.statePath+".aside"); err != nil {
			t.Fatalf("move state file aside: %v", err)
		}
		table, err := loadPeerTable(env.dataPath, env.statePath, realFileOps{})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		p := &Pairing{peers: table}
		prefix := fingerprintHex(fp)[:renderedPrefixLen]
		peers := p.Peers()
		if len(peers) != 1 || peers[0].Alias != "" || peers[0].DisplayAlias() != prefix {
			t.Fatalf("Peers = %+v, want empty Alias and DisplayAlias %q", peers, prefix)
		}
		if got, ok := p.Alias(fp); !ok || got != prefix {
			t.Fatalf("Alias = %q, %v, want %q, true", got, ok, prefix)
		}
		if got := p.PeersWithAlias(prefix); len(got) != 1 || got[0] != fp {
			t.Fatalf("PeersWithAlias(%q) = %v, want the peer", prefix, got)
		}
	})
}
