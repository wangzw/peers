package broker

import (
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/pairing"
)

// withPairingPeers gives the test Broker its own fingerprint and committed
// peers that report the given aliases.
func withPairingPeers(selfFP [32]byte, peers ...pairing.Peer) func(*Deps) {
	return func(d *Deps) {
		d.Pairing = &fingerprintPairing{
			fakePairing: &fakePairing{peers: peers},
			fingerprint: pairing.Fingerprint(selfFP),
		}
	}
}

// TestListAgentsCarriesBothAddresses checks that the caller and every entry
// carry a display address and a unique address under the hosting Broker's
// fingerprint.
func TestListAgentsCarriesBothAddresses(t *testing.T) {
	selfFP := pairing.Fingerprint{0x01}
	remoteFP := mustFP(t, "6e604bee"+strings.Repeat("11", 28))
	tb := newTestBroker(t, withPairingPeers(selfFP, pairing.Peer{Fingerprint: remoteFP, Alias: "hostB"}))

	caller := registerAgentAs(t, tb, nil, "caller")
	local := registerAgentAs(t, tb, nil, "local-worker")
	joinListTopics(t, tb, caller.id, "t1")
	joinListTopics(t, tb, local.id, "t1")
	tb.topics.SetRemote(remoteFP,
		[]Member{{Name: "remote", Ref: "abcdef"}},
		map[string][]string{"remote": {"t1"}})

	resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(caller.id)})

	callerSnap, ok := tb.b.lookupAgent(caller.id)
	if !ok {
		t.Fatal("the caller is not in the agent table")
	}
	if want := FormatUnique("caller", callerSnap.Ref, [32]byte(selfFP)); resp.GetSelfUniqueAddress() != want {
		t.Fatalf("self_unique_address = %q, want %q", resp.GetSelfUniqueAddress(), want)
	}

	localSnap, ok := tb.b.lookupAgent(local.id)
	if !ok {
		t.Fatal("the local worker is not in the agent table")
	}
	localEntry := listEntryByAddress(t, resp, "local-worker@hostA")
	if want := FormatUnique("local-worker", localSnap.Ref, [32]byte(selfFP)); localEntry.GetUniqueAddress() != want {
		t.Fatalf("local unique_address = %q, want %q", localEntry.GetUniqueAddress(), want)
	}

	remoteEntry := listEntryByAddress(t, resp, "remote@hostB")
	if want := "remote [abcdef]@" + FingerprintPrefix([32]byte(remoteFP)); remoteEntry.GetUniqueAddress() != want {
		t.Fatalf("remote unique_address = %q, want %q", remoteEntry.GetUniqueAddress(), want)
	}
}

// TestListAgentsFilterByBrokerReference checks that the broker filter reads an
// alias or a lowercase fingerprint prefix, lists every peer that shares an
// alias, and refuses only a prefix that several Brokers share.
func TestListAgentsFilterByBrokerReference(t *testing.T) {
	selfFP := pairing.Fingerprint{0x01}
	first := mustFP(t, "6e604bee"+strings.Repeat("11", 28))
	second := mustFP(t, "6e604bee"+strings.Repeat("22", 28))
	tb := newTestBroker(t, withPairingPeers(selfFP,
		pairing.Peer{Fingerprint: first, Alias: "hostB"},
		pairing.Peer{Fingerprint: second, Alias: "hostB"}))

	caller := registerAgentAs(t, tb, nil, "caller")
	local := registerAgentAs(t, tb, nil, "local-worker")
	joinListTopics(t, tb, caller.id, "t1")
	joinListTopics(t, tb, local.id, "t1")
	tb.topics.SetRemote(first, []Member{{Name: "alpha", Ref: "aaaaaa"}}, map[string][]string{"alpha": {"t1"}})
	tb.topics.SetRemote(second, []Member{{Name: "beta", Ref: "bbbbbb"}}, map[string][]string{"beta": {"t1"}})

	cases := []struct {
		name   string
		filter string
		want   []string
	}{
		{"alias two peers share", "hostB", []string{"alpha@hostB", "beta@hostB"}},
		{"12-digit prefix", FingerprintPrefix([32]byte(first)), []string{"alpha@hostB"}},
		{"own prefix", FingerprintPrefix([32]byte(selfFP)), []string{"local-worker@hostA"}},
		{"no match", "nowhere", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(caller.id), Broker: tc.filter})
			if got := listAddresses(resp); !slices.Equal(got, tc.want) {
				t.Fatalf("agents = %v, want %v", got, tc.want)
			}
		})
	}

	t.Run("ambiguous prefix", func(t *testing.T) {
		_, err := listCall(t, tb.client, &localpb.ListAgentsRequest{AgentId: string(caller.id), Broker: "6e604bee"})
		if err == nil || !strings.Contains(err.Error(), "matches several Brokers") {
			t.Fatalf("ListAgents by a shared prefix = %v, want the ambiguous error", err)
		}
	})
}

// TestListAgentsFilterAliasEqualToAnotherPrefix checks that a value that is one
// peer's alias and another's fingerprint prefix lists both Brokers.
func TestListAgentsFilterAliasEqualToAnotherPrefix(t *testing.T) {
	selfFP := pairing.Fingerprint{0x01}
	byAlias := mustFP(t, "ab"+strings.Repeat("11", 31))
	byPrefix := mustFP(t, "6e604bee"+strings.Repeat("22", 28))
	tb := newTestBroker(t, withPairingPeers(selfFP,
		pairing.Peer{Fingerprint: byAlias, Alias: "6e604bee"},
		pairing.Peer{Fingerprint: byPrefix, Alias: "hostC"}))

	caller := registerAgentAs(t, tb, nil, "caller")
	joinListTopics(t, tb, caller.id, "t1")
	tb.topics.SetRemote(byAlias, []Member{{Name: "alpha", Ref: "aaaaaa"}}, map[string][]string{"alpha": {"t1"}})
	tb.topics.SetRemote(byPrefix, []Member{{Name: "beta", Ref: "bbbbbb"}}, map[string][]string{"beta": {"t1"}})

	resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(caller.id), Broker: "6e604bee"})
	if got, want := listAddresses(resp), []string{"alpha@6e604bee", "beta@hostC"}; !slices.Equal(got, want) {
		t.Fatalf("agents = %v, want %v", got, want)
	}
}

// TestRegistrationCompleteCarriesUniqueAddress checks that a registering agent
// receives its unique address next to the display address.
func TestRegistrationCompleteCarriesUniqueAddress(t *testing.T) {
	tb := newTestBroker(t, withSelfPairing())
	as := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "api-worker", StableId: "stable-unique-complete"})

	complete := as.complete(eventTimeout)
	snap, ok := tb.b.lookupAgent(AgentID(complete.GetAgentId()))
	if !ok {
		t.Fatal("the registered agent is not in the table")
	}
	if want := FormatUnique("api-worker", snap.Ref, [32]byte(fp(0x01))); complete.GetAgentUniqueAddress() != want {
		t.Fatalf("agent_unique_address = %q, want %q", complete.GetAgentUniqueAddress(), want)
	}
}

// TestAgentChangedCarriesNewUniqueAddress checks that a rename sends the new
// unique address.
func TestAgentChangedCarriesNewUniqueAddress(t *testing.T) {
	tb := newTestBroker(t, withSelfPairing())
	as := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "api-worker", StableId: "stable-unique-change"})
	as.complete(eventTimeout)

	as.sendName("api-v2")
	event := as.changed(eventTimeout)

	snap, ok := tb.b.lookupAgent(AgentID(event.GetAgentId()))
	if !ok {
		t.Fatal("the renamed agent is not in the table")
	}
	if want := FormatUnique("api-v2", snap.Ref, [32]byte(fp(0x01))); event.GetAgentUniqueAddress() != want {
		t.Fatalf("agent_unique_address = %q, want %q", event.GetAgentUniqueAddress(), want)
	}
}
