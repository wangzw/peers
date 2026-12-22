package broker

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
)

// TestMapLinkPhase checks the mapping from every link phase, including an
// unknown value.
func TestMapLinkPhase(t *testing.T) {
	tests := []struct {
		name string
		in   link.Phase
		want LinkPhase
	}{
		{"none", link.PhaseNone, LinkNone},
		{"dialing", link.PhaseDialing, LinkDialing},
		{"waiting", link.PhaseWaiting, LinkWaiting},
		{"handshaking", link.PhaseHandshaking, LinkHandshaking},
		{"established", link.PhaseEstablished, LinkEstablished},
		{"backoff", link.PhaseBackoff, LinkBackoff},
		{"rejected", link.PhaseRejected, LinkRejected},
		{"stopped", link.PhaseStopped, LinkStopped},
		{"unknown", link.Phase(200), LinkNone},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := mapLinkPhase(tt.in); got != tt.want {
				t.Fatalf("mapLinkPhase(%d) = %d, want %d", tt.in, got, tt.want)
			}
		})
	}
}

// TestMapLinkFailure checks the mapping from every link failure, with unknown and
// unhandled reasons mapping to none.
func TestMapLinkFailure(t *testing.T) {
	tests := []struct {
		name string
		in   link.FailReason
		want LinkFailure
	}{
		{"none", link.FailNone, FailureNone},
		{"unreachable", link.FailUnreachable, FailureUnreachable},
		{"role mismatch", link.FailRoleMismatch, FailureRoleMismatch},
		{"version incompatible", link.FailVersionIncompatible, FailureVersionIncompatible},
		{"not a peer", link.FailNotAPeer, FailureNotAPeer},
		{"queue full", link.FailQueueFull, FailureQueueFull},
		{"connection lost", link.FailConnectionLost, FailureConnectionLost},
		{"protocol", link.FailProtocol, FailureProtocol},
		{"inbound limit", link.FailInboundLimit, FailureInboundLimit},
		{"both acceptors", link.FailBothAcceptors, FailureBothAcceptors},
		{"unknown", link.FailReason(200), FailureNone},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := mapLinkFailure(tt.in); got != tt.want {
				t.Fatalf("mapLinkFailure(%d) = %d, want %d", tt.in, got, tt.want)
			}
		})
	}
}

// TestPeerLinkStatusLinkPath checks that the status carries the link's relay and
// its latest attempt through a relay.
func TestPeerLinkStatusLinkPath(t *testing.T) {
	tests := []struct {
		name string
		in   link.LinkState
		want PeerLinkStatus
	}{
		{
			name: "direct established link",
			in:   link.LinkState{Phase: link.PhaseEstablished},
			want: PeerLinkStatus{Phase: LinkEstablished},
		},
		{
			name: "relayed established link",
			in:   link.LinkState{Phase: link.PhaseEstablished, Via: "relay.example.net:17444"},
			want: PeerLinkStatus{Phase: LinkEstablished, Via: "relay.example.net:17444"},
		},
		{
			name: "established opened here",
			in:   link.LinkState{Phase: link.PhaseEstablished, OpenedHere: true},
			want: PeerLinkStatus{Phase: LinkEstablished, OpenedHere: true},
		},
		{
			name: "wrong endpoint",
			in: link.LinkState{
				Phase:            link.PhaseBackoff,
				LastRelayFailure: link.RelayFailure{Reason: link.RelayFailWrongEndpoint, Relay: "r.example:17444"},
			},
			want: PeerLinkStatus{
				Phase:        LinkBackoff,
				RelayFailure: RelayFailure{Reason: RelayFailureWrongEndpoint, Relay: "r.example:17444"},
			},
		},
		{
			name: "user limit",
			in: link.LinkState{
				Phase:            link.PhaseRejected,
				LastRelayFailure: link.RelayFailure{Reason: link.RelayFailUserLimit, Relay: "r.example:17444"},
			},
			want: PeerLinkStatus{
				Phase:        LinkRejected,
				RelayFailure: RelayFailure{Reason: RelayFailureUserLimit, Relay: "r.example:17444"},
			},
		},
		{
			name: "cannot join",
			in: link.LinkState{
				Phase:            link.PhaseBackoff,
				LastRelayFailure: link.RelayFailure{Reason: link.RelayFailCannotJoin, Relay: "r.example:17444"},
			},
			want: PeerLinkStatus{
				Phase:        LinkBackoff,
				RelayFailure: RelayFailure{Reason: RelayFailureCannotJoin, Relay: "r.example:17444"},
			},
		},
		{
			name: "target not registered",
			in: link.LinkState{
				Phase:            link.PhaseBackoff,
				LastRelayFailure: link.RelayFailure{Reason: link.RelayFailTargetNotRegistered, Relay: "r.example:17444"},
			},
			want: PeerLinkStatus{
				Phase:        LinkBackoff,
				RelayFailure: RelayFailure{Reason: RelayFailureTargetNotRegistered, Relay: "r.example:17444"},
			},
		},
		{
			name: "relay full",
			in: link.LinkState{
				Phase:            link.PhaseBackoff,
				LastRelayFailure: link.RelayFailure{Reason: link.RelayFailRelayFull, Relay: "r.example:17444"},
			},
			want: PeerLinkStatus{
				Phase:        LinkBackoff,
				RelayFailure: RelayFailure{Reason: RelayFailureRelayFull, Relay: "r.example:17444"},
			},
		},
		{
			name: "quota used up",
			in: link.LinkState{
				Phase:            link.PhaseBackoff,
				LastRelayFailure: link.RelayFailure{Reason: link.RelayFailQuotaExhausted, Relay: "r.example:17444", Until: time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)},
			},
			want: PeerLinkStatus{
				Phase:        LinkBackoff,
				RelayFailure: RelayFailure{Reason: RelayFailureQuotaExhausted, Relay: "r.example:17444", Until: time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)},
			},
		},
		{
			name: "user limit with the limit and its value",
			in: link.LinkState{
				Phase:            link.PhaseBackoff,
				LastRelayFailure: link.RelayFailure{Reason: link.RelayFailUserLimit, Relay: "r.example:17444", Limit: "relayed connections", LimitValue: 32},
			},
			want: PeerLinkStatus{
				Phase:        LinkBackoff,
				RelayFailure: RelayFailure{Reason: RelayFailureUserLimit, Relay: "r.example:17444", Limit: "relayed connections", LimitValue: 32},
			},
		},
		{
			name: "stopped",
			in: link.LinkState{
				Phase:        link.PhaseStopped,
				StoppedSince: time.Date(2026, 1, 1, 0, 5, 0, 0, time.UTC),
			},
			want: PeerLinkStatus{
				Phase:        LinkStopped,
				StoppedSince: time.Date(2026, 1, 1, 0, 5, 0, 0, time.UTC),
			},
		},
		{
			name: "no relay failure",
			in: link.LinkState{
				Phase:            link.PhaseBackoff,
				LastRelayFailure: link.RelayFailure{Reason: link.RelayFailNone},
			},
			want: PeerLinkStatus{Phase: LinkBackoff},
		},
		{
			name: "unknown relay failure",
			in: link.LinkState{
				Phase:            link.PhaseBackoff,
				LastRelayFailure: link.RelayFailure{Reason: link.RelayFailReason(200), Relay: "r.example:17444"},
			},
			want: PeerLinkStatus{Phase: LinkBackoff},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := peerLinkStatus(tt.in); got != tt.want {
				t.Fatalf("peerLinkStatus(%+v) = %+v, want %+v", tt.in, got, tt.want)
			}
		})
	}
}

// TestPeerStatusDetailWithoutText checks that the four failures added for the
// reachability record add no status_detail text.
func TestPeerStatusDetailWithoutText(t *testing.T) {
	for _, failure := range []LinkFailure{
		FailureUnreachable,
		FailureConnectionLost,
		FailureQueueFull,
		FailureProtocol,
	} {
		if got := peerStatusDetail(PeerLinkStatus{Failure: failure}, false); got != "" {
			t.Fatalf("peerStatusDetail(%v) = %q, want no text", failure, got)
		}
	}
}

// TestPeerLinkStatusVersionDetail checks that the detail names the peer's version
// only for an incompatible version.
func TestPeerLinkStatusVersionDetail(t *testing.T) {
	tests := []struct {
		name string
		in   link.LinkState
		want PeerLinkStatus
	}{
		{
			name: "known peer version",
			in:   link.LinkState{Phase: link.PhaseBackoff, LastFailure: link.FailVersionIncompatible, PeerVersion: 2},
			want: PeerLinkStatus{
				Phase:   LinkBackoff,
				Failure: FailureVersionIncompatible,
				Detail:  "peer speaks link protocol version 2",
			},
		},
		{
			name: "unknown peer version",
			in:   link.LinkState{Phase: link.PhaseBackoff, LastFailure: link.FailVersionIncompatible, PeerVersion: 0},
			want: PeerLinkStatus{
				Phase:   LinkBackoff,
				Failure: FailureVersionIncompatible,
			},
		},
		{
			name: "other failure with a peer version",
			in:   link.LinkState{Phase: link.PhaseRejected, LastFailure: link.FailNotAPeer, PeerVersion: 5},
			want: PeerLinkStatus{
				Phase:   LinkRejected,
				Failure: FailureNotAPeer,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := peerLinkStatus(tt.in); got != tt.want {
				t.Fatalf("peerLinkStatus(%+v) = %+v, want %+v", tt.in, got, tt.want)
			}
		})
	}
}

// onFailureRecorder is a peerLink that keeps the failure callback the adapter
// registers, so a test can feed it a link.FailureReport.
type onFailureRecorder struct {
	peerLinkRecorder
	raw func(pairing.Fingerprint, link.FailureReport)
}

func (r *onFailureRecorder) OnFailure(f func(peer pairing.Fingerprint, report link.FailureReport)) {
	r.raw = f
}

// TestPeerLinkAdapterOnFailureMapsReports checks that the adapter translates a
// link failure report into the broker's own vocabulary, keeping the relay
// failure and the not-registered flag.
func TestPeerLinkAdapterOnFailureMapsReports(t *testing.T) {
	rec := &onFailureRecorder{}
	a := peerLinkAdapter{l: rec}

	var gotPeer peerID
	var gotReport PeerFailureReport
	a.OnFailure(func(peer peerID, report PeerFailureReport) {
		gotPeer = peer
		gotReport = report
	})
	if rec.raw == nil {
		t.Fatal("the adapter did not register a failure callback")
	}

	peer := pairing.Fingerprint{7}
	rec.raw(peer, link.FailureReport{
		LastFailure:       link.FailVersionIncompatible,
		LastRelayFailure:  link.RelayFailure{Reason: link.RelayFailUserLimit, Relay: "relay.example:17444"},
		NotRegisteredOnly: true,
	})

	if gotPeer != peer {
		t.Fatalf("peer = %x, want %x", gotPeer, peer)
	}
	want := PeerFailureReport{
		Failure:           FailureVersionIncompatible,
		RelayFailure:      RelayFailure{Reason: RelayFailureUserLimit, Relay: "relay.example:17444"},
		NotRegisteredOnly: true,
	}
	if gotReport != want {
		t.Fatalf("report = %+v, want %+v", gotReport, want)
	}
}

// TestPeerLinkAdapterForwardsOpenData checks that the adapter passes the peer
// and offer id to the link unchanged.
func TestPeerLinkAdapterForwardsOpenData(t *testing.T) {
	rec := &peerLinkRecorder{}
	a := peerLinkAdapter{l: rec}
	peer := fp(5)
	if _, err := a.OpenData(context.Background(), peer, "offer-1"); !errors.Is(err, link.ErrNotEstablished) {
		t.Fatalf("OpenData error = %v, want ErrNotEstablished", err)
	}
	if rec.openPeer != peer || rec.openID != "offer-1" {
		t.Fatalf("link got peer %x offer %q, want %x offer-1", rec.openPeer, rec.openID, peer)
	}
}

// TestPeerLinkAdapterForwardsTrack checks that the adapter passes the peer to
// the link's Track unchanged.
func TestPeerLinkAdapterForwardsTrack(t *testing.T) {
	rec := &peerLinkRecorder{}
	a := peerLinkAdapter{l: rec}
	peer := fp(6)
	a.Track(peer)
	if !slices.Equal(rec.tracked, []pairing.Fingerprint{peer}) {
		t.Fatalf("link Track got %v, want [%v]", rec.tracked, peer)
	}
}
