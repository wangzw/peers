package broker

import (
	"context"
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
// alias names two Brokers delivers when one agent matches and is ambiguous,
// listing unique addresses, when two do.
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
		for _, want := range []string{
			"frontend [111111]@" + FingerprintPrefix([32]byte(first)),
			"frontend [222222]@" + FingerprintPrefix([32]byte(second)),
		} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("error = %q, want the unique address %q", err, want)
			}
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})
}

// zeroSelfBrokers reports a self match but no fingerprint, the one state in
// which a local send must be refused.
type zeroSelfBrokers struct{}

func (zeroSelfBrokers) Match(BrokerRef) []brokerMatch {
	return []brokerMatch{{Self: true, Alias: "hostA"}}
}

func (zeroSelfBrokers) Self() peerID { return peerID{} }

// TestSendLocalRefusesUnknownFingerprint checks that a local send with no known
// self fingerprint is refused as internal and writes nothing, so a sender field
// never carries the zero fingerprint.
func TestSendLocalRefusesUnknownFingerprint(t *testing.T) {
	f := newSendFixture(t, defaultSendSettings(), "hostA")
	caller := f.caller("api-worker")
	hand := newScriptedHandoff(handWritten)
	target := f.addHandTarget("frontend", hand)
	f.share(caller.ID, "t1")
	f.share(target.ID, "t1")
	f.delivery.deps.Brokers = zeroSelfBrokers{}

	err := f.delivery.Send(context.Background(), caller, "frontend@hostA", "hi")
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_INTERNAL {
		t.Fatalf("code = %v, want internal", got)
	}
	if hand.Count() != 0 {
		t.Fatalf("hand-off calls = %d, want 0", hand.Count())
	}
	if strings.Contains(err.Error(), "#000000000000") {
		t.Fatalf("error = %q must not carry the zero fingerprint", err)
	}
}
