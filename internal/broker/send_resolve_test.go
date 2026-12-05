package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/pairing"
)

// newResolveFixture builds a send fixture whose peer calls are recorded instead
// of delivered.
func newResolveFixture(t *testing.T) (*sendFixture, *[]peerSend) {
	t.Helper()
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	var calls []peerSend
	f.delivery.toPeer = func(_ context.Context, r peerSend) error {
		calls = append(calls, r)
		return nil
	}
	return f, &calls
}

// TestSendResolvesBrokerByPrefixLengths checks that 8, 12 and 64 lowercase hex
// digits after "@" name a peer by fingerprint prefix.
func TestSendResolvesBrokerByPrefixLengths(t *testing.T) {
	peer := fakenetPeer(20)
	for _, n := range []int{8, 12, 64} {
		t.Run(fmt.Sprintf("%d hex digits", n), func(t *testing.T) {
			f, calls := newResolveFixture(t)
			caller := f.caller("api-worker")
			f.addPeer("hostB", peer)

			err := f.delivery.Send(context.Background(), caller, "frontend@"+peer.String()[:n], "hi")
			if err != nil {
				t.Fatalf("Send by %d-digit prefix: %v", n, err)
			}
			if len(*calls) != 1 || (*calls)[0].Peer != peer {
				t.Fatalf("dispatches = %+v, want one to %x", *calls, peer)
			}
		})
	}
}

// TestSendSevenHexDigitsNameNoBroker checks that a seven-digit prefix is an
// alias, names no Broker and is not found.
func TestSendSevenHexDigitsNameNoBroker(t *testing.T) {
	f, calls := newResolveFixture(t)
	caller := f.caller("api-worker")
	peer := fakenetPeer(20)
	f.addPeer("hostB", peer)

	err := f.delivery.Send(context.Background(), caller, "frontend@"+peer.String()[:7], "hi")
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("code = %v, want not_found", got)
	}
	if len(*calls) != 0 {
		t.Fatalf("dispatches = %d, want 0", len(*calls))
	}
}

// TestSendNonPeerPrefixNotFound checks that a fingerprint prefix of a Broker
// that is not a peer names no Broker.
func TestSendNonPeerPrefixNotFound(t *testing.T) {
	f, calls := newResolveFixture(t)
	caller := f.caller("api-worker")
	f.addPeer("hostB", fakenetPeer(20))
	stranger := fakenetPeer(99)

	err := f.delivery.Send(context.Background(), caller, "frontend@"+stranger.String()[:8], "hi")
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("code = %v, want not_found", got)
	}
	if len(*calls) != 0 {
		t.Fatalf("dispatches = %d, want 0", len(*calls))
	}
}

// TestSendOwnPrefixReachesLocalAgent checks that this Broker's prefix takes the
// local path.
func TestSendOwnPrefixReachesLocalAgent(t *testing.T) {
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	caller := f.caller("api-worker")
	hand := newScriptedHandoff(handWritten)
	target := f.addHandTarget("frontend", hand)
	f.share(caller.ID, "t1")
	f.share(target.ID, "t1")
	self := fakenetPeer(90)

	if err := f.delivery.Send(context.Background(), caller, "frontend@"+self.String()[:8], "hi"); err != nil {
		t.Fatalf("Send to this Broker's prefix: %v", err)
	}
	if hand.Count() != 1 {
		t.Fatalf("hand-off calls = %d, want 1", hand.Count())
	}
}

// TestSendAmbiguousBrokerPrefix checks that a prefix naming two Brokers is
// ambiguous and lists each as alias and full fingerprint.
func TestSendAmbiguousBrokerPrefix(t *testing.T) {
	f, calls := newResolveFixture(t)
	caller := f.caller("api-worker")
	first := mustFP(t, "6e604bee"+strings.Repeat("11", 28))
	second := mustFP(t, "6e604bee"+strings.Repeat("22", 28))
	f.addPeer("hostB", first)
	f.addPeer("hostC", second)

	err := f.delivery.Send(context.Background(), caller, "frontend@6e604bee", "hi")
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_AMBIGUOUS {
		t.Fatalf("code = %v, want ambiguous", got)
	}
	for _, want := range []string{"matches several Brokers", "hostB (" + first.String() + ")", "hostC (" + second.String() + ")"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %q, want it to contain %q", err, want)
		}
	}
	if len(*calls) != 0 {
		t.Fatalf("dispatches = %d, want 0", len(*calls))
	}
}

// TestSendAliasEqualToAnotherPrefixIsAmbiguous checks that a value that is one
// Broker's alias and another's prefix is ambiguous even when only one has the
// agent.
func TestSendAliasEqualToAnotherPrefixIsAmbiguous(t *testing.T) {
	f, calls := newResolveFixture(t)
	caller := f.caller("api-worker")
	byAlias := mustFP(t, "ab"+strings.Repeat("11", 31))
	byPrefix := mustFP(t, "6e604bee"+strings.Repeat("22", 28))
	f.addPeer("6e604bee", byAlias)
	f.addPeer("hostC", byPrefix)
	// Only the Broker matched by prefix hosts the agent; the ambiguity is
	// decided at the Broker reference, before any agent is selected.
	f.share(caller.ID, "t1")
	f.topics.remote[byPrefix] = []deliveryRemoteEntry{{
		Member: remoteMember{Name: "frontend", Ref: "aaaaaa"},
		Topics: []string{"t1"},
	}}

	err := f.delivery.Send(context.Background(), caller, "frontend@6e604bee", "hi")
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_AMBIGUOUS {
		t.Fatalf("code = %v, want ambiguous", got)
	}
	if len(*calls) != 0 {
		t.Fatalf("dispatches = %d, want 0", len(*calls))
	}
}

// TestSendBrokerAfterHash checks that a sender field names its Broker by the
// prefix after "#", and that a non-prefix suffix names no Broker.
func TestSendBrokerAfterHash(t *testing.T) {
	peer := fakenetPeer(20)

	t.Run("prefix reaches the peer", func(t *testing.T) {
		f, calls := newResolveFixture(t)
		caller := f.caller("api-worker")
		f.addPeer("hostB", peer)
		to := "frontend@" + "anything" + "#" + peer.String()[:8]
		if err := f.delivery.Send(context.Background(), caller, to, "hi"); err != nil {
			t.Fatalf("Send(%q): %v", to, err)
		}
		if len(*calls) != 1 || (*calls)[0].Peer != peer {
			t.Fatalf("dispatches = %+v, want one to %x", *calls, peer)
		}
	})

	t.Run("non-prefix names no Broker", func(t *testing.T) {
		f, calls := newResolveFixture(t)
		caller := f.caller("api-worker")
		f.addPeer("hostB", peer)
		err := f.delivery.Send(context.Background(), caller, "frontend@hostB#hostB", "hi")
		if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("code = %v, want not_found", got)
		}
		if !strings.Contains(err.Error(), `no Broker is known as "hostB#hostB"`) {
			t.Fatalf("error = %q, want the whole reference text", err)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})
}

// TestSendDisplayAddressOverSharedAlias checks that a display address whose
// alias names two Brokers delivers when one agent matches, is ambiguous, listing
// unique addresses, when two do, and fails with not_found when no agent matches.
func TestSendDisplayAddressOverSharedAlias(t *testing.T) {
	first := mustFP(t, "6e604bee"+strings.Repeat("11", 28))
	second := mustFP(t, "6e604bee"+strings.Repeat("22", 28))
	newFixture := func(t *testing.T, members map[peerID][]deliveryRemoteEntry) (*sendFixture, *[]peerSend, agentView) {
		t.Helper()
		f, calls := newResolveFixture(t)
		f.peers.effective[first] = "hostB"
		f.peers.effective[second] = "hostB"
		f.peers.roles[first] = pairing.RoleDialer
		f.peers.roles[second] = pairing.RoleDialer
		for peer, entries := range members {
			f.topics.remote[peer] = entries
		}
		caller := f.caller("api-worker")
		f.share(caller.ID, "t1")
		return f, calls, caller
	}
	member := func(ref string) []deliveryRemoteEntry {
		return []deliveryRemoteEntry{{Member: remoteMember{Name: "frontend", Ref: ref}, Topics: []string{"t1"}}}
	}
	// wantOwner, wantByRef and wantPrevName are the descriptions the single-Broker
	// path gives for a visible candidate it skipped, with the shared alias's where.
	wantOwner := `Not sent: no agent named "worker" on the Brokers known as "hostB": the name belongs to another account; an agent of a different account is reached only by its full address with a disambiguator`
	wantByRef := `Not sent: worker does not name the agent with ref abcdef123456 on the Brokers known as "hostB"`
	wantPrevName := `Not sent: worker is now worker3 [abcdef123456]@` + FingerprintPrefix([32]byte(first)) +
		` on the Brokers known as "hostB"`

	t.Run("one agent matches", func(t *testing.T) {
		f, calls, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{first: member("111111")})
		if err := f.delivery.Send(context.Background(), caller, "frontend@hostB", "hi"); err != nil {
			t.Fatalf("Send: %v", err)
		}
		if len(*calls) != 1 || (*calls)[0].Peer != first {
			t.Fatalf("dispatches = %+v, want one to %x", *calls, first)
		}
	})

	t.Run("two agents match", func(t *testing.T) {
		f, calls, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{
			first:  member("111111"),
			second: member("222222"),
		})
		err := f.delivery.Send(context.Background(), caller, "frontend@hostB", "hi")
		if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_AMBIGUOUS {
			t.Fatalf("code = %v, want ambiguous", got)
		}
		var e *Error
		if !errors.As(err, &e) {
			t.Fatalf("error = %T %v, want *Error", err, err)
		}
		want := "Not sent: frontend@hostB is ambiguous: frontend [111111]@" + FingerprintPrefix([32]byte(first)) +
			", frontend [222222]@" + FingerprintPrefix([32]byte(second))
		if e.Message != want {
			t.Fatalf("message = %q, want %q", e.Message, want)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})

	t.Run("no agent matches", func(t *testing.T) {
		f, calls, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{})
		err := f.delivery.Send(context.Background(), caller, "backend@hostB", "hi")
		var e *Error
		if !errors.As(err, &e) {
			t.Fatalf("error = %T %v, want *Error", err, err)
		}
		if e.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("code = %v, want not_found", e.Code)
		}
		want := `Not sent: no agent named "backend" on the Brokers known as "hostB": hostB (` +
			first.String() + `), hostB (` + second.String() + `); agents are visible only to agents they share a topic with`
		if e.Message != want {
			t.Fatalf("message = %q, want %q", e.Message, want)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})

	t.Run("a visible agent of another account", func(t *testing.T) {
		// This Broker and one peer share the alias hostB. The name belongs to
		// account 1001, but the visible worker is account 1002's.
		f, calls := newResolveFixture(t)
		f.peers.selfAlias = "hostB"
		f.peers.effective[first] = "hostB"
		f.peers.roles[first] = pairing.RoleDialer
		caller := f.caller("api-worker")
		f.share(caller.ID, "t1")
		worker := handTestAgent("worker", "target-worker-other", 1002, nil)
		worker.NameOwned = true
		worker.NameOwnerUID = 1001
		f.agents.put(worker)
		f.share(worker.ID, "t1")

		err := f.delivery.Send(context.Background(), caller, "worker@hostB", "hi")
		var e *Error
		if !errors.As(err, &e) {
			t.Fatalf("error = %T %v, want *Error", err, err)
		}
		if e.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("code = %v, want not_found", e.Code)
		}
		if e.Message != wantOwner {
			t.Fatalf("message = %q, want %q", e.Message, wantOwner)
		}
		if !strings.Contains(f.log.String(), EvDeliveryRefusedOwner) {
			t.Fatalf("log = %q, want a %s record", f.log.String(), EvDeliveryRefusedOwner)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})

	t.Run("a visible match that requires a ref", func(t *testing.T) {
		f, calls, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{
			first: {{Member: remoteMember{Name: "worker", Ref: "abcdef123456", RefRequired: true}, Topics: []string{"t1"}}},
		})
		err := f.delivery.Send(context.Background(), caller, "worker@hostB", "hi")
		var e *Error
		if !errors.As(err, &e) {
			t.Fatalf("error = %T %v, want *Error", err, err)
		}
		if e.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("code = %v, want not_found", e.Code)
		}
		if e.Message != wantOwner {
			t.Fatalf("message = %q, want %q", e.Message, wantOwner)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})

	t.Run("a ref a visible candidate holds under another name", func(t *testing.T) {
		f, calls, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{
			first: {{Member: remoteMember{Name: "worker2", Ref: "abcdef123456"}, Topics: []string{"t1"}}},
		})
		err := f.delivery.Send(context.Background(), caller, "worker [abcdef123456]@hostB", "hi")
		var e *Error
		if !errors.As(err, &e) {
			t.Fatalf("error = %T %v, want *Error", err, err)
		}
		if e.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("code = %v, want not_found", e.Code)
		}
		if e.Message != wantByRef {
			t.Fatalf("message = %q, want %q", e.Message, wantByRef)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})

	t.Run("a visible candidate whose previous name is the name sent to", func(t *testing.T) {
		f, calls, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{
			first: {{Member: remoteMember{Name: "worker3", Ref: "abcdef123456", PrevName: "worker"}, Topics: []string{"t1"}}},
		})
		err := f.delivery.Send(context.Background(), caller, "worker@hostB", "hi")
		var e *Error
		if !errors.As(err, &e) {
			t.Fatalf("error = %T %v, want *Error", err, err)
		}
		if e.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("code = %v, want not_found", e.Code)
		}
		if e.Message != wantPrevName {
			t.Fatalf("message = %q, want %q", e.Message, wantPrevName)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})

	t.Run("a visible candidate that requires a ref whose previous name is the name sent to", func(t *testing.T) {
		// The single-Broker path skips a ref-required candidate when it collects
		// previous-name matches, so the shared alias must give the plain text too.
		f, calls, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{
			first: {{Member: remoteMember{Name: "worker3", Ref: "abcdef123456", PrevName: "worker", RefRequired: true}, Topics: []string{"t1"}}},
		})
		err := f.delivery.Send(context.Background(), caller, "worker@hostB", "hi")
		var e *Error
		if !errors.As(err, &e) {
			t.Fatalf("error = %T %v, want *Error", err, err)
		}
		if e.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("code = %v, want not_found", e.Code)
		}
		want := `Not sent: no agent named "worker" on the Brokers known as "hostB": hostB (` +
			first.String() + `), hostB (` + second.String() + `); agents are visible only to agents they share a topic with`
		if e.Message != want {
			t.Fatalf("message = %q, want %q", e.Message, want)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})
}
