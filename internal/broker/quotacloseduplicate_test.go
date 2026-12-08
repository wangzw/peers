package broker

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// TestPeerStatusDetailQuotaCloseNotRepeated reproduces the defect:
// a relayed link whose data connection the relay closed because the quota is
// used up leaves a link failure with no reset time, while the relay's facts
// carry one. The reachability reason is the quota text without the time; the
// peer's status detail must give the quota text once, with the reset time, in
// the reason's place.
func TestPeerStatusDetailQuotaCloseNotRepeated(t *testing.T) {
	const relay = "relay.example.net:17444"
	peerFP := fp(9)
	resets := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	quota := "relay " + relay + " refused: this relay user's traffic quota is used up"

	tb := newTestBroker(t, func(d *Deps) {
		d.Pairing = &fakePairing{peers: []pairing.Peer{
			{Fingerprint: peerFP, Alias: "peer", Role: pairing.RoleDialer},
		}}
		d.PeerLinks = &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
			peerFP: {
				Phase:        LinkBackoff,
				RelayFailure: RelayFailure{Reason: RelayFailureQuotaExhausted, Relay: relay},
			},
		}}
		d.Relays = &fakeRelayStates{states: []relayclient.Status{{
			Name:    "primary",
			Address: relay,
			State:   relayclient.Registered,
			Facts: &relayclient.RelayFacts{
				Canonical: relay,
				Usage:     relayproto.MeUsage{QuotaResetsAt: &resets},
			},
		}}}
		reach := newFakeReachabilityOps()
		reach.records[peerFP] = Reachability{State: ReachReconnecting, Reason: quota}
		d.Reachability = reach
	})

	list, err := tb.b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	var detail string
	for _, info := range list.GetBrokers() {
		if bytes.Equal(info.GetFingerprint(), peerFP[:]) {
			detail = info.GetStatusDetail()
			break
		}
	}
	if got := strings.Count(detail, quota); got != 1 {
		t.Fatalf("peer status detail = %q, gives the quota text %d times, want once", detail, got)
	}
	if want := quota + " until " + resets.UTC().Format(time.RFC3339); !strings.Contains(detail, want) {
		t.Fatalf("peer status detail = %q, want it to contain %q", detail, want)
	}
}

// TestPeerStatusDetailQuotaTextFollowsAnotherReason checks that a quota text
// filled from the relay's facts follows a reason that is another text, once,
// instead of replacing it.
func TestPeerStatusDetailQuotaTextFollowsAnotherReason(t *testing.T) {
	const relay = "relay.example.net:17444"
	peerFP := fp(9)
	resets := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	quota := "relay " + relay + " refused: this relay user's traffic quota is used up"
	filled := quota + " until " + resets.UTC().Format(time.RFC3339)
	const reason = "the connection was lost"

	tb := newTestBroker(t, func(d *Deps) {
		d.Pairing = &fakePairing{peers: []pairing.Peer{
			{Fingerprint: peerFP, Alias: "peer", Role: pairing.RoleDialer},
		}}
		d.PeerLinks = &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
			peerFP: {
				Phase:        LinkBackoff,
				RelayFailure: RelayFailure{Reason: RelayFailureQuotaExhausted, Relay: relay},
			},
		}}
		d.Relays = &fakeRelayStates{states: []relayclient.Status{{
			Name:    "primary",
			Address: relay,
			State:   relayclient.Registered,
			Facts: &relayclient.RelayFacts{
				Canonical: relay,
				Usage:     relayproto.MeUsage{QuotaResetsAt: &resets},
			},
		}}}
		reach := newFakeReachabilityOps()
		reach.records[peerFP] = Reachability{State: ReachReconnecting, Reason: reason}
		d.Reachability = reach
	})

	list, err := tb.b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	var detail string
	for _, info := range list.GetBrokers() {
		if bytes.Equal(info.GetFingerprint(), peerFP[:]) {
			detail = info.GetStatusDetail()
			break
		}
	}
	if !strings.HasPrefix(detail, reason+"; "+filled) {
		t.Fatalf("peer status detail = %q, want %q first", detail, reason+"; "+filled)
	}
	if n := strings.Count(detail, filled); n != 1 {
		t.Fatalf("peer status detail = %q, gives the quota text %d times, want once", detail, n)
	}
}
