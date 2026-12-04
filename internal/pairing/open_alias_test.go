package pairing

import "testing"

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
	entry, ok := p.peers.get(fp)
	if !ok {
		t.Fatal("peer disappeared from the table")
	}
	if entry.localAlias != "" {
		t.Fatalf("a local alias was stored: %q", entry.localAlias)
	}
}
