package broker

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/pairing"
)

// brokerClockStart is the time newTestBroker starts its fake clock at.
var brokerClockStart = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func waitText(until time.Time) string {
	return "dials through this relay wait until " + until.UTC().Format(time.RFC3339) + " as the relay asked"
}

// listPeerDetail composes peerFP's status_detail as ListBrokers gives it, with a
// fixed link status and, when reachOK, a reachability record.
func listPeerDetail(t *testing.T, peerFP pairing.Fingerprint, st PeerLinkStatus, rec Reachability, reachOK bool, advance time.Duration) string {
	t.Helper()
	tb := newTestBroker(t, func(d *Deps) {
		d.Pairing = &fakePairing{peers: []pairing.Peer{
			{Fingerprint: peerFP, Alias: "peer", Role: pairing.RoleDialer},
		}}
		d.PeerLinks = &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{peerFP: st}}
		if reachOK {
			reach := newFakeReachabilityOps()
			reach.records[peerFP] = rec
			d.Reachability = reach
		}
	})
	if advance != 0 {
		tb.clock.Advance(advance)
	}
	list, err := tb.b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	for _, info := range list.GetBrokers() {
		if bytes.Equal(info.GetFingerprint(), peerFP[:]) {
			return info.GetStatusDetail()
		}
	}
	t.Fatalf("ListBrokers returned no entry for the peer")
	return ""
}

// TestPeerStatusDetailRelayWaitText checks the wait clause of a peer's status
// detail across the refusals that set a dial wait, and its absence at the wait's
// end.
func TestPeerStatusDetailRelayWaitText(t *testing.T) {
	const relay = "relay.example.net:17444"
	peerFP := fp(5)
	until := brokerClockStart.Add(10 * time.Minute)

	userLimit := PeerLinkStatus{
		Phase: LinkBackoff,
		RelayFailure: RelayFailure{
			Reason: RelayFailureUserLimit, Relay: relay,
			Limit: "relayed connections", LimitValue: 32, DialWaitUntil: until,
		},
	}
	userLimitText := "relay " + relay + " refused: this relay user exceeded a limit: relayed connections (32)"

	t.Run("user limit present before the wait ends", func(t *testing.T) {
		got := listPeerDetail(t, peerFP, userLimit, Reachability{}, false, 0)
		want := userLimitText + "; " + waitText(until)
		if got != want {
			t.Fatalf("status_detail = %q, want %q", got, want)
		}
	})
	t.Run("absent at the wait's end", func(t *testing.T) {
		got := listPeerDetail(t, peerFP, userLimit, Reachability{}, false, 10*time.Minute)
		if got != userLimitText {
			t.Fatalf("status_detail = %q, want %q at the wait's end", got, userLimitText)
		}
	})
	t.Run("dial rate limited with its limit", func(t *testing.T) {
		st := PeerLinkStatus{
			Phase: LinkBackoff,
			RelayFailure: RelayFailure{
				Reason: RelayFailureUserLimit, Relay: relay,
				Limit: "dials to this target per minute", LimitValue: 30, DialWaitUntil: until,
			},
		}
		got := listPeerDetail(t, peerFP, st, Reachability{}, false, 0)
		want := "relay " + relay + " refused: this relay user exceeded a limit: dials to this target per minute (30); " + waitText(until)
		if got != want {
			t.Fatalf("status_detail = %q, want %q", got, want)
		}
	})
	t.Run("capped quota names its time", func(t *testing.T) {
		resets := brokerClockStart.Add(time.Hour)
		st := PeerLinkStatus{
			Phase: LinkBackoff,
			RelayFailure: RelayFailure{
				Reason: RelayFailureQuotaExhausted, Relay: relay, Until: resets, DialWaitUntil: until,
			},
		}
		got := listPeerDetail(t, peerFP, st, Reachability{}, false, 0)
		want := "relay " + relay + " refused: this relay user's traffic quota is used up until " +
			resets.UTC().Format(time.RFC3339) + "; " + waitText(until)
		if got != want {
			t.Fatalf("status_detail = %q, want %q", got, want)
		}
	})
	t.Run("uncapped quota says then", func(t *testing.T) {
		resets := brokerClockStart.Add(3 * time.Minute)
		st := PeerLinkStatus{
			Phase: LinkBackoff,
			RelayFailure: RelayFailure{
				Reason: RelayFailureQuotaExhausted, Relay: relay, Until: resets, DialWaitUntil: resets,
			},
		}
		got := listPeerDetail(t, peerFP, st, Reachability{}, false, 0)
		want := "relay " + relay + " refused: this relay user's traffic quota is used up until " +
			resets.UTC().Format(time.RFC3339) + "; dials through this relay wait until then as the relay asked"
		if got != want {
			t.Fatalf("status_detail = %q, want %q", got, want)
		}
	})
	t.Run("reconnecting reason is the refusal", func(t *testing.T) {
		rec := Reachability{State: ReachReconnecting, Reason: userLimitText}
		got := listPeerDetail(t, peerFP, userLimit, rec, true, 0)
		want := userLimitText + "; " + waitText(until)
		if got != want {
			t.Fatalf("status_detail = %q, want %q", got, want)
		}
		if n := strings.Count(got, userLimitText); n != 1 {
			t.Fatalf("status_detail = %q, gives the refusal %d times, want once", got, n)
		}
	})
	t.Run("wait follows the reason directly", func(t *testing.T) {
		st := PeerLinkStatus{
			Phase:   LinkBackoff,
			Failure: FailureInboundLimit,
			RelayFailure: RelayFailure{
				Reason: RelayFailureUserLimit, Relay: relay,
				Limit: "relayed connections", LimitValue: 32, DialWaitUntil: until,
			},
		}
		got := listPeerDetail(t, peerFP, st, Reachability{State: ReachReconnecting, Reason: userLimitText}, true, 0)
		direct := userLimitText + "; " + waitText(until) + "; "
		if !strings.HasPrefix(got, direct) {
			t.Fatalf("status_detail = %q, want the wait right after the reason: %q", got, direct)
		}
	})
	t.Run("a non-UTC wait is shown in UTC", func(t *testing.T) {
		zone := time.FixedZone("UTC+8", 8*60*60)
		local := time.Date(2026, 1, 1, 8, 10, 0, 0, zone)
		st := PeerLinkStatus{
			Phase: LinkBackoff,
			RelayFailure: RelayFailure{
				Reason: RelayFailureUserLimit, Relay: relay,
				Limit: "relayed connections", LimitValue: 32, DialWaitUntil: local,
			},
		}
		got := listPeerDetail(t, peerFP, st, Reachability{}, false, 0)
		want := userLimitText + "; " + waitText(local)
		if got != want {
			t.Fatalf("status_detail = %q, want %q", got, want)
		}
	})
	t.Run("reason without the reset time keeps the time", func(t *testing.T) {
		resets := brokerClockStart.Add(time.Hour)
		st := PeerLinkStatus{
			Phase:        LinkBackoff,
			RelayFailure: RelayFailure{Reason: RelayFailureQuotaExhausted, Relay: relay, Until: resets},
		}
		plain := "relay " + relay + " refused: this relay user's traffic quota is used up"
		filled := plain + " until " + resets.UTC().Format(time.RFC3339)
		got := listPeerDetail(t, peerFP, st, Reachability{State: ReachReconnecting, Reason: plain}, true, 0)
		if got != filled {
			t.Fatalf("peer status detail = %q, want %q", got, filled)
		}
		if n := strings.Count(got, plain); n != 1 {
			t.Fatalf("peer status detail = %q, gives the quota text %d times, want once", got, n)
		}
	})
	t.Run("reason carries no wait text", func(t *testing.T) {
		if got := reasonText(userLimit); strings.Contains(got, "dials through this relay wait") {
			t.Fatalf("reasonText = %q, want no wait text", got)
		}
	})
}

// TestPeerStatusDetailQuotaReasonWithTimeUnchanged checks that a reason that
// already carries the reset time is unchanged: the text stands once, and no
// second copy is added.
func TestPeerStatusDetailQuotaReasonWithTimeUnchanged(t *testing.T) {
	const relay = "relay.example.net:17444"
	peerFP := fp(9)
	resets := brokerClockStart.Add(3 * time.Minute)
	filled := "relay " + relay + " refused: this relay user's traffic quota is used up until " +
		resets.UTC().Format(time.RFC3339)

	got := listPeerDetail(t, peerFP, PeerLinkStatus{
		Phase:        LinkBackoff,
		RelayFailure: RelayFailure{Reason: RelayFailureQuotaExhausted, Relay: relay, Until: resets},
	}, Reachability{State: ReachReconnecting, Reason: filled}, true, 0)
	if got != filled {
		t.Fatalf("peer status detail = %q, want %q", got, filled)
	}
}

// TestConnectStatusDetailCarriesRelayWait checks that the Connect reply's
// status_detail carries the wait text composed with Deps.Clock.
func TestConnectStatusDetailCarriesRelayWait(t *testing.T) {
	const relay = "relay.example.net:17444"
	until := brokerClockStart.Add(time.Hour)
	st := PeerLinkStatus{
		Phase: LinkBackoff,
		RelayFailure: RelayFailure{
			Reason: RelayFailureUserLimit, Relay: relay,
			Limit: "relayed connections", LimitValue: 32, DialWaitUntil: until,
		},
	}
	links := &fakePeerLinks{statusFn: fixedStatus(st)}
	p := &fakePairing{connectFn: connectFunc(connectSuccessPeer(), "hostA", nil)}
	tb := newTestBroker(t, withPeers(p, links))
	baseCreated := tb.clock.createdTimers()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startConnect(tb, ctx)

	waitForTimers(t, tb.clock, baseCreated+2)
	tb.clock.Advance(16 * time.Second)
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("Connect: %v", r.err)
		}
		if !strings.Contains(r.resp.GetStatusDetail(), waitText(until)) {
			t.Fatalf("status_detail = %q, want it to contain %q", r.resp.GetStatusDetail(), waitText(until))
		}
	case <-time.After(eventTimeout):
		t.Fatal("Connect did not return")
	}
}
