package broker

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"google.golang.org/protobuf/proto"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"
)

func fingerprintBytes(b byte) []byte {
	f := fp(b)
	return f[:]
}

// peerBrokerInfo builds a peer entry without a peer list, for the tests that
// do not exercise a shared-alias command remedy.
func peerBrokerInfo(p pairing.Peer, st PeerLinkStatus, dirAddrs []config.AdvertisedAddr, usable func(config.AdvertisedAddr) bool, rec Reachability, reachOK bool, now time.Time, stopped ...stoppedDetail) *localpb.BrokerInfo {
	return peerBrokerInfoWithPeers(p, nil, st, dirAddrs, usable, rec, reachOK, now, stopped...)
}

// TestPeerInfoDialerConnected checks a dialer's addresses from the acceptor and
// the card, its connected status and its role.
func TestPeerInfoDialerConnected(t *testing.T) {
	p := pairing.Peer{
		Fingerprint: fp(1),
		Alias:       "hostB",
		Role:        pairing.RoleDialer,
		Candidates: []pairing.Candidate{
			{Source: pairing.SourcePairing, Addr: "192.0.2.10:17443"},
			{Source: pairing.SourcePeer, Addr: "203.0.113.5:17443"},
			{Source: pairing.SourceCard, Addr: "203.0.113.5:17443"},
			{Source: pairing.SourcePeer, Addr: "10.0.0.5:17443"},
		},
	}
	got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkEstablished}, nil, nil, Reachability{}, false, time.Time{})
	want := &localpb.BrokerInfo{
		Alias:       "hostB",
		Fingerprint: fingerprintBytes(1),
		AdvertisedAddresses: []*localpb.AdvertisedAddress{
			{Kind: "direct", Addr: "203.0.113.5:17443"},
			{Kind: "direct", Addr: "10.0.0.5:17443"},
		},
		IsPeer:    true,
		Status:    localpb.BrokerStatus_BROKER_STATUS_CONNECTED,
		Role:      localpb.PeerRole_PEER_ROLE_DIALER,
		LinkState: localpb.LinkState_LINK_STATE_ESTABLISHED,
		LinkPath:  localpb.LinkPath_LINK_PATH_DIRECT,
	}
	if !proto.Equal(got, want) {
		t.Fatalf("peerBrokerInfo = %v, want %v", got, want)
	}

	t.Run("source card only", func(t *testing.T) {
		withCard := pairing.Peer{
			Fingerprint: fp(1),
			Alias:       "hostB",
			Role:        pairing.RoleDialer,
			Candidates: []pairing.Candidate{
				{Source: pairing.SourceCard, Addr: "198.51.100.7:17443"},
			},
		}
		got := peerBrokerInfo(withCard, PeerLinkStatus{Phase: LinkEstablished}, nil, nil, Reachability{}, false, time.Time{})
		if len(got.AdvertisedAddresses) != 0 {
			t.Fatalf("advertised addresses = %v, want none from a SourceCard candidate", got.AdvertisedAddresses)
		}
		if got.AdvertisedAddresses == nil {
			t.Fatal("AdvertisedAddresses is nil, want an empty slice")
		}
	})

	t.Run("directory list taken as is", func(t *testing.T) {
		dirList := []config.AdvertisedAddr{
			{Kind: config.AdvertisedKindDirect, Addr: "203.0.113.5:17443"},
			{Kind: config.AdvertisedKindDirect, Addr: "10.0.0.5:17443"},
			{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.8:17443"},
		}
		got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkEstablished}, dirList, nil, Reachability{}, false, time.Time{})
		want := []*localpb.AdvertisedAddress{
			{Kind: "direct", Addr: "203.0.113.5:17443"},
			{Kind: "direct", Addr: "10.0.0.5:17443"},
			{Kind: "direct", Addr: "198.51.100.8:17443"},
		}
		if !proto.Equal(&localpb.BrokerInfo{AdvertisedAddresses: got.AdvertisedAddresses},
			&localpb.BrokerInfo{AdvertisedAddresses: want}) {
			t.Fatalf("advertised addresses = %v, want %v", got.AdvertisedAddresses, want)
		}
	})
}

// TestPeerInfoEphemeral checks that a peer's entry carries the ephemeral mark
// of its committed pairing entry, and that a peer without the mark does not.
func TestPeerInfoEphemeral(t *testing.T) {
	ephemeral := pairing.Peer{
		Fingerprint: fp(2),
		Alias:       "hostB",
		Role:        pairing.RoleDialer,
		Ephemeral:   true,
	}
	if got := peerBrokerInfo(ephemeral, PeerLinkStatus{Phase: LinkWaiting}, nil, nil, Reachability{}, false, time.Time{}); !got.GetEphemeral() {
		t.Fatalf("ephemeral = %v, want true for a peer that declared itself ephemeral", got.GetEphemeral())
	}

	persistent := pairing.Peer{
		Fingerprint: fp(3),
		Alias:       "hostC",
		Role:        pairing.RoleAcceptor,
	}
	if got := peerBrokerInfo(persistent, PeerLinkStatus{Phase: LinkWaiting}, nil, nil, Reachability{}, false, time.Time{}); got.GetEphemeral() {
		t.Fatalf("ephemeral = %v, want false for a peer without the declaration", got.GetEphemeral())
	}
}

// TestPeerInfoAcceptorWithoutCard checks that an acceptor without a card has no
// addresses and is not directly reachable.
func TestPeerInfoAcceptorWithoutCard(t *testing.T) {
	p := pairing.Peer{Fingerprint: fp(2), Alias: "hostC", Role: pairing.RoleAcceptor}
	got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkWaiting}, nil, nil, Reachability{}, false, time.Time{})
	want := &localpb.BrokerInfo{
		Alias:               "hostC",
		Fingerprint:         fingerprintBytes(2),
		AdvertisedAddresses: []*localpb.AdvertisedAddress{},
		IsPeer:              true,
		Status:              localpb.BrokerStatus_BROKER_STATUS_NOT_DIRECTLY_REACHABLE,
		Role:                localpb.PeerRole_PEER_ROLE_ACCEPTOR,
		LinkState:           localpb.LinkState_LINK_STATE_WAITING,
	}
	if !proto.Equal(got, want) {
		t.Fatalf("peerBrokerInfo = %v, want %v", got, want)
	}
	if got.AdvertisedAddresses == nil {
		t.Fatal("AdvertisedAddresses is nil, want an empty slice")
	}
}

const testRelayAddr = "relay://relay.example:443/0123456789abcdefghjkmnpqrstvwxyz"

// directUsable reports a direct address usable and a relay address not.
func directUsable(a config.AdvertisedAddr) bool {
	return a.Kind == config.AdvertisedKindDirect
}

// TestPeerInfoAcceptorWithCard checks that an acceptor's list is the one the
// directory holds for it, relay items included with their kind, and that a
// usable direct item makes it connectable.
func TestPeerInfoAcceptorWithCard(t *testing.T) {
	p := pairing.Peer{
		Fingerprint: fp(3),
		Alias:       "hostD",
		Role:        pairing.RoleAcceptor,
		Candidates:  []pairing.Candidate{{Source: pairing.SourcePeer, Addr: "192.0.2.99:17443"}},
	}
	dirList := []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"},
		{Kind: config.AdvertisedKindRelay, Addr: testRelayAddr},
	}
	got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkWaiting}, dirList, directUsable, Reachability{}, false, time.Time{})
	want := []*localpb.AdvertisedAddress{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"},
		{Kind: config.AdvertisedKindRelay, Addr: testRelayAddr},
	}
	if !proto.Equal(&localpb.BrokerInfo{AdvertisedAddresses: got.AdvertisedAddresses},
		&localpb.BrokerInfo{AdvertisedAddresses: want}) {
		t.Fatalf("advertised addresses = %v, want %v", got.AdvertisedAddresses, want)
	}
	if got.Status != localpb.BrokerStatus_BROKER_STATUS_CONNECTABLE {
		t.Fatalf("status = %v, want CONNECTABLE", got.Status)
	}
	if got.Role != localpb.PeerRole_PEER_ROLE_ACCEPTOR {
		t.Fatalf("role = %v, want ACCEPTOR", got.Role)
	}
}

// TestPeerInfoDirectoryListStatus checks the status of a peer the directory
// lists: a usable address makes it connectable, an unusable list does not, and
// an established link is connected whatever the usability.
func TestPeerInfoDirectoryListStatus(t *testing.T) {
	p := pairing.Peer{Fingerprint: fp(5), Alias: "hostE", Role: pairing.RoleAcceptor}
	relayOnly := []config.AdvertisedAddr{{Kind: config.AdvertisedKindRelay, Addr: testRelayAddr}}

	t.Run("relay usable", func(t *testing.T) {
		got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkWaiting}, relayOnly, func(config.AdvertisedAddr) bool { return true }, Reachability{}, false, time.Time{})
		if got.Status != localpb.BrokerStatus_BROKER_STATUS_CONNECTABLE {
			t.Fatalf("status = %v, want CONNECTABLE", got.Status)
		}
		want := []*localpb.AdvertisedAddress{{Kind: config.AdvertisedKindRelay, Addr: testRelayAddr}}
		if !proto.Equal(&localpb.BrokerInfo{AdvertisedAddresses: got.AdvertisedAddresses},
			&localpb.BrokerInfo{AdvertisedAddresses: want}) {
			t.Fatalf("advertised addresses = %v, want %v", got.AdvertisedAddresses, want)
		}
	})

	t.Run("relay unusable", func(t *testing.T) {
		got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkWaiting}, relayOnly, directUsable, Reachability{}, false, time.Time{})
		if got.Status != localpb.BrokerStatus_BROKER_STATUS_NOT_DIRECTLY_REACHABLE {
			t.Fatalf("status = %v, want NOT_DIRECTLY_REACHABLE", got.Status)
		}
		if len(got.AdvertisedAddresses) != 1 || got.AdvertisedAddresses[0].Kind != config.AdvertisedKindRelay {
			t.Fatalf("advertised addresses = %v, want the relay item", got.AdvertisedAddresses)
		}
	})

	t.Run("established whatever the usability", func(t *testing.T) {
		got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkEstablished}, relayOnly, directUsable, Reachability{}, false, time.Time{})
		if got.Status != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
			t.Fatalf("status = %v, want CONNECTED", got.Status)
		}
	})
}

// TestPeerInfoFallbackRelayCandidate checks the directory-less fallback: an
// acceptor-source relay candidate is listed after the direct items with kind
// relay in canonical spelling, and only a usable one makes the peer connectable.
func TestPeerInfoFallbackRelayCandidate(t *testing.T) {
	const nonCanonical = "RELAY://RELAY.EXAMPLE:443/0123456789ABCDEFGHJKMNPQRSTVWXYZ"

	t.Run("direct first then canonical relay", func(t *testing.T) {
		p := pairing.Peer{
			Fingerprint: fp(6),
			Alias:       "hostF",
			Role:        pairing.RoleDialer,
			Candidates: []pairing.Candidate{
				{Source: pairing.SourcePeer, Addr: nonCanonical},
				{Source: pairing.SourcePeer, Addr: "203.0.113.7:17443"},
			},
		}
		got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkWaiting}, nil, nil, Reachability{}, false, time.Time{})
		want := []*localpb.AdvertisedAddress{
			{Kind: config.AdvertisedKindDirect, Addr: "203.0.113.7:17443"},
			{Kind: config.AdvertisedKindRelay, Addr: testRelayAddr},
		}
		if !proto.Equal(&localpb.BrokerInfo{AdvertisedAddresses: got.AdvertisedAddresses},
			&localpb.BrokerInfo{AdvertisedAddresses: want}) {
			t.Fatalf("advertised addresses = %v, want %v", got.AdvertisedAddresses, want)
		}
		if got.Status != localpb.BrokerStatus_BROKER_STATUS_CONNECTABLE {
			t.Fatalf("status = %v, want CONNECTABLE from the direct item", got.Status)
		}
	})

	t.Run("relay only without a directory", func(t *testing.T) {
		p := pairing.Peer{
			Fingerprint: fp(7),
			Alias:       "hostG",
			Role:        pairing.RoleDialer,
			Candidates:  []pairing.Candidate{{Source: pairing.SourcePeer, Addr: nonCanonical}},
		}
		got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkWaiting}, nil, nil, Reachability{}, false, time.Time{})
		if got.Status != localpb.BrokerStatus_BROKER_STATUS_NOT_DIRECTLY_REACHABLE {
			t.Fatalf("status = %v, want NOT_DIRECTLY_REACHABLE without a relay API key", got.Status)
		}
		if len(got.AdvertisedAddresses) != 1 || got.AdvertisedAddresses[0].Addr != testRelayAddr {
			t.Fatalf("advertised addresses = %v, want the canonical relay address", got.AdvertisedAddresses)
		}
	})

	t.Run("relay only with a usable directory", func(t *testing.T) {
		p := pairing.Peer{
			Fingerprint: fp(8),
			Alias:       "hostH",
			Role:        pairing.RoleDialer,
			Candidates:  []pairing.Candidate{{Source: pairing.SourcePeer, Addr: nonCanonical}},
		}
		got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkWaiting}, nil, func(config.AdvertisedAddr) bool { return true }, Reachability{}, false, time.Time{})
		if got.Status != localpb.BrokerStatus_BROKER_STATUS_CONNECTABLE {
			t.Fatalf("status = %v, want CONNECTABLE with a usable relay", got.Status)
		}
	})

	t.Run("hostport candidate stays direct", func(t *testing.T) {
		p := pairing.Peer{
			Fingerprint: fp(9),
			Alias:       "hostI",
			Role:        pairing.RoleDialer,
			Candidates:  []pairing.Candidate{{Source: pairing.SourcePeer, Addr: "203.0.113.9:17443"}},
		}
		got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkWaiting}, nil, nil, Reachability{}, false, time.Time{})
		if len(got.AdvertisedAddresses) != 1 || got.AdvertisedAddresses[0].Kind != config.AdvertisedKindDirect {
			t.Fatalf("advertised addresses = %v, want one direct item", got.AdvertisedAddresses)
		}
	})
}

// TestPeerInfoDialerBackoffConnectable checks that a dialer in backoff with a
// known address is connectable.
func TestPeerInfoDialerBackoffConnectable(t *testing.T) {
	p := pairing.Peer{
		Fingerprint: fp(4),
		Alias:       "hostB",
		Role:        pairing.RoleDialer,
		Candidates: []pairing.Candidate{
			{Source: pairing.SourcePeer, Addr: "203.0.113.5:17443"},
		},
	}
	got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkBackoff}, nil, nil, Reachability{}, false, time.Time{})
	if got.Status != localpb.BrokerStatus_BROKER_STATUS_CONNECTABLE {
		t.Fatalf("status = %v, want CONNECTABLE", got.Status)
	}
	if got.LinkState != localpb.LinkState_LINK_STATE_BACKOFF {
		t.Fatalf("link state = %v, want BACKOFF", got.LinkState)
	}
}

// TestPeerInfoLinkPath checks that only an established link carries a link path,
// that a relayed one names its relay, and that other phases carry neither.
func TestPeerInfoLinkPath(t *testing.T) {
	p := pairing.Peer{Fingerprint: fp(5), Alias: "hostE", Role: pairing.RoleDialer}
	tests := []struct {
		name      string
		st        PeerLinkStatus
		wantPath  localpb.LinkPath
		wantRelay string
	}{
		{"established direct", PeerLinkStatus{Phase: LinkEstablished}, localpb.LinkPath_LINK_PATH_DIRECT, ""},
		{
			name:      "established relayed",
			st:        PeerLinkStatus{Phase: LinkEstablished, Via: "relay.example.net:17444"},
			wantPath:  localpb.LinkPath_LINK_PATH_RELAYED,
			wantRelay: "relay.example.net:17444",
		},
		{"dialing", PeerLinkStatus{Phase: LinkDialing, Via: "relay.example.net:17444"}, localpb.LinkPath_LINK_PATH_UNSPECIFIED, ""},
		{"waiting", PeerLinkStatus{Phase: LinkWaiting, Via: "relay.example.net:17444"}, localpb.LinkPath_LINK_PATH_UNSPECIFIED, ""},
		{"backoff", PeerLinkStatus{Phase: LinkBackoff, Via: "relay.example.net:17444"}, localpb.LinkPath_LINK_PATH_UNSPECIFIED, ""},
		{"rejected", PeerLinkStatus{Phase: LinkRejected, Via: "relay.example.net:17444"}, localpb.LinkPath_LINK_PATH_UNSPECIFIED, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := peerBrokerInfo(p, tt.st, nil, nil, Reachability{}, false, time.Time{})
			if got.GetLinkPath() != tt.wantPath {
				t.Fatalf("link_path = %v, want %v", got.GetLinkPath(), tt.wantPath)
			}
			if got.GetRelayAddress() != tt.wantRelay {
				t.Fatalf("relay_address = %q, want %q", got.GetRelayAddress(), tt.wantRelay)
			}
		})
	}
}

// TestPeerStatusDetailRejected checks that a not-a-peer rejection explains
// re-pairing and maps to REJECTED.
func TestPeerStatusDetailRejected(t *testing.T) {
	st := PeerLinkStatus{Phase: LinkRejected, Failure: FailureNotAPeer}
	detail := peerStatusDetail(st, false)
	if !strings.Contains(detail, "no longer recognizes this Broker") || !strings.Contains(detail, "pair again") {
		t.Fatalf("status detail = %q, want it to say the peer no longer recognizes this Broker and to pair again", detail)
	}
	if got := linkStateToProto(st.Phase); got != localpb.LinkState_LINK_STATE_REJECTED {
		t.Fatalf("link state = %v, want REJECTED", got)
	}
}

// TestPeerStatusDetailTable checks the status detail text for each failure
// reason, with and without a refused address list.
func TestPeerStatusDetailTable(t *testing.T) {
	tests := []struct {
		name    string
		st      PeerLinkStatus
		refused bool
		want    string
	}{
		{
			name: "not a peer",
			st:   PeerLinkStatus{Failure: FailureNotAPeer},
			want: "the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect",
		},
		{
			name: "role mismatch",
			st:   PeerLinkStatus{Failure: FailureRoleMismatch},
			want: "both Brokers consider themselves the dialer for this pair; pair again to fix the roles",
		},
		{
			name: "both acceptors",
			st:   PeerLinkStatus{Failure: FailureBothAcceptors},
			want: "both Brokers consider themselves the acceptor for this pair; pair again to fix the roles",
		},
		{
			name: "version incompatible",
			st:   PeerLinkStatus{Failure: FailureVersionIncompatible},
			want: "link protocol version incompatible with this peer; upgrade the older Broker",
		},
		{
			name: "version incompatible with peer version",
			st:   PeerLinkStatus{Failure: FailureVersionIncompatible, Detail: "peer speaks link protocol version 2"},
			want: "link protocol version incompatible with this peer; upgrade the older Broker: peer speaks link protocol version 2",
		},
		{
			name: "inbound limit",
			st:   PeerLinkStatus{Phase: LinkBackoff, Failure: FailureInboundLimit},
			want: "the peer sent more state frames than this Broker's inbound limit allows on one connection; the link was closed and will reconnect after a backoff; check the audit log for the link_down record",
		},
		{
			name: "none",
			st:   PeerLinkStatus{Failure: FailureNone, Detail: "ignored when there is no failure"},
			want: "",
		},
		{
			name:    "refused address list alone",
			refused: true,
			want:    "the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted",
		},
		{
			name:    "not a peer with refused address list",
			st:      PeerLinkStatus{Failure: FailureNotAPeer},
			refused: true,
			want:    "the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect; the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted",
		},
		{
			name:    "role mismatch with refused address list",
			st:      PeerLinkStatus{Failure: FailureRoleMismatch},
			refused: true,
			want:    "both Brokers consider themselves the dialer for this pair; pair again to fix the roles; the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted",
		},
		{
			name:    "version incompatible with refused address list",
			st:      PeerLinkStatus{Failure: FailureVersionIncompatible},
			refused: true,
			want:    "link protocol version incompatible with this peer; upgrade the older Broker; the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted",
		},
		{
			name:    "version incompatible with peer version and refused address list",
			st:      PeerLinkStatus{Failure: FailureVersionIncompatible, Detail: "peer speaks link protocol version 2"},
			refused: true,
			want:    "link protocol version incompatible with this peer; upgrade the older Broker: peer speaks link protocol version 2; the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted",
		},
		{
			name:    "inbound limit with refused address list",
			st:      PeerLinkStatus{Phase: LinkBackoff, Failure: FailureInboundLimit},
			refused: true,
			want:    "the peer sent more state frames than this Broker's inbound limit allows on one connection; the link was closed and will reconnect after a backoff; check the audit log for the link_down record; the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted",
		},
		{
			name: "wrong endpoint through a relay",
			st: PeerLinkStatus{RelayFailure: RelayFailure{
				Reason: RelayFailureWrongEndpoint,
				Relay:  "relay.example.net:17444",
			}},
			want: "the endpoint reached through relay relay.example.net:17444 is not the Broker the address names",
		},
		{
			name: "wrong endpoint through a relay on the default port",
			st: PeerLinkStatus{RelayFailure: RelayFailure{
				Reason: RelayFailureWrongEndpoint,
				Relay:  "relay.example.net:443",
			}},
			want: "the endpoint reached through relay relay.example.net is not the Broker the address names",
		},
		{
			name: "user limit at a relay",
			st: PeerLinkStatus{RelayFailure: RelayFailure{
				Reason: RelayFailureUserLimit,
				Relay:  "relay.example.net:17444",
			}},
			want: "relay relay.example.net:17444 refused: this relay user exceeded a limit",
		},
		{
			name: "cannot join through a relay",
			st: PeerLinkStatus{RelayFailure: RelayFailure{
				Reason: RelayFailureCannotJoin,
				Relay:  "relay.example.net:17444",
			}},
			want: "relay relay.example.net:17444 cannot join the connection at this time",
		},
		{
			name: "target not registered at a relay",
			st: PeerLinkStatus{RelayFailure: RelayFailure{
				Reason: RelayFailureTargetNotRegistered,
				Relay:  "relay.example.net:17444",
			}},
			want: "target not registered at the relay relay.example.net:17444",
		},
		{
			name: "relay full",
			st: PeerLinkStatus{RelayFailure: RelayFailure{
				Reason: RelayFailureRelayFull,
				Relay:  "relay.example.net:17444",
			}},
			want: "relay relay.example.net:17444 is full",
		},
		{
			name: "quota used up until a time",
			st: PeerLinkStatus{RelayFailure: RelayFailure{
				Reason: RelayFailureQuotaExhausted,
				Relay:  "relay.example.net:17444",
				Until:  time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC),
			}},
			want: "relay relay.example.net:17444 refused: this relay user's traffic quota is used up until 2026-12-07T00:00:00Z",
		},
		{
			name: "quota used up without a reset time",
			st: PeerLinkStatus{RelayFailure: RelayFailure{
				Reason: RelayFailureQuotaExhausted,
				Relay:  "relay.example.net:17444",
			}},
			want: "relay relay.example.net:17444 refused: this relay user's traffic quota is used up",
		},
		{
			name: "user limit with limit and value",
			st: PeerLinkStatus{RelayFailure: RelayFailure{
				Reason:     RelayFailureUserLimit,
				Relay:      "relay.example.net:17444",
				Limit:      "relayed connections",
				LimitValue: 32,
			}},
			want: "relay relay.example.net:17444 refused: this relay user exceeded a limit: relayed connections (32)",
		},
		{
			name: "user limit with limit only",
			st: PeerLinkStatus{RelayFailure: RelayFailure{
				Reason: RelayFailureUserLimit,
				Relay:  "relay.example.net:17444",
				Limit:  "relayed connections",
			}},
			want: "relay relay.example.net:17444 refused: this relay user exceeded a limit: relayed connections",
		},
		{
			name: "version incompatible with peer version and wrong endpoint through a relay",
			st: PeerLinkStatus{
				Failure: FailureVersionIncompatible,
				Detail:  "peer speaks link protocol version 2",
				RelayFailure: RelayFailure{
					Reason: RelayFailureWrongEndpoint,
					Relay:  "relay.example.net:17444",
				},
			},
			want: "link protocol version incompatible with this peer; upgrade the older Broker: peer speaks link protocol version 2; the endpoint reached through relay relay.example.net:17444 is not the Broker the address names",
		},
		{
			name: "wrong endpoint with not a peer",
			st: PeerLinkStatus{
				Failure: FailureNotAPeer,
				RelayFailure: RelayFailure{
					Reason: RelayFailureWrongEndpoint,
					Relay:  "relay.example.net:17444",
				},
			},
			want: "the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect; the endpoint reached through relay relay.example.net:17444 is not the Broker the address names",
		},
		{
			name: "user limit with inbound limit",
			st: PeerLinkStatus{
				Phase:   LinkBackoff,
				Failure: FailureInboundLimit,
				RelayFailure: RelayFailure{
					Reason: RelayFailureUserLimit,
					Relay:  "relay.example.net:17444",
				},
			},
			want: "the peer sent more state frames than this Broker's inbound limit allows on one connection; the link was closed and will reconnect after a backoff; check the audit log for the link_down record; relay relay.example.net:17444 refused: this relay user exceeded a limit",
		},
		{
			name: "wrong endpoint with refused address list",
			st: PeerLinkStatus{RelayFailure: RelayFailure{
				Reason: RelayFailureWrongEndpoint,
				Relay:  "relay.example.net:17444",
			}},
			refused: true,
			want:    "the endpoint reached through relay relay.example.net:17444 is not the Broker the address names; the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted",
		},
		{
			name: "cannot join with refused address list",
			st: PeerLinkStatus{RelayFailure: RelayFailure{
				Reason: RelayFailureCannotJoin,
				Relay:  "relay.example.net:17444",
			}},
			refused: true,
			want:    "relay relay.example.net:17444 cannot join the connection at this time; the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted",
		},
		{
			name: "no relay failure adds nothing",
			st:   PeerLinkStatus{RelayFailure: RelayFailure{Relay: "relay.example.net:17444"}},
			want: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := peerStatusDetail(tt.st, tt.refused); got != tt.want {
				t.Fatalf("peerStatusDetail(%+v, %v) = %q, want %q", tt.st, tt.refused, got, tt.want)
			}
		})
	}
}

// TestPeerStatusDetailQuotaResetFromFacts checks that a quota failure with no
// reset time of its own takes the reset time from the relay's latest facts.
func TestPeerStatusDetailQuotaResetFromFacts(t *testing.T) {
	const relay = "relay.example.net:17444"
	resets := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	peer := pairing.Peer{Fingerprint: fp(8), Alias: "hostH", Role: pairing.RoleDialer}
	tb := newTestBroker(t, func(d *Deps) {
		d.Pairing = &fakePairing{peers: []pairing.Peer{peer}}
		d.PeerLinks = &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
			peer.Fingerprint: {Phase: LinkBackoff, RelayFailure: RelayFailure{
				Reason: RelayFailureQuotaExhausted,
				Relay:  relay,
			}},
		}}
		d.Relays = &fakeRelayStates{states: []relayclient.Status{{
			Name:    "primary",
			Address: relay,
			State:   relayclient.Registered,
			Facts: &relayclient.RelayFacts{
				Canonical: relay,
				Limits:    relayproto.MeLimits{Quota: 1},
				Usage:     relayproto.MeUsage{QuotaResetsAt: &resets},
			},
		}}}
	})

	list, err := tb.b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	var entry *localpb.BrokerInfo
	for _, info := range list.GetBrokers() {
		if bytes.Equal(info.GetFingerprint(), peer.Fingerprint[:]) {
			entry = info
		}
	}
	if entry == nil {
		t.Fatal("ListBrokers returned no entry for the peer")
	}
	if want := "relay " + relay + " refused: this relay user's traffic quota is used up until 2026-12-07T00:00:00Z"; entry.GetStatusDetail() != want {
		t.Fatalf("status_detail = %q, want %q", entry.GetStatusDetail(), want)
	}
}

// TestLinkStateToProtoTable checks the mapping from every link phase to the
// local API state.
func TestLinkStateToProtoTable(t *testing.T) {
	tests := []struct {
		phase LinkPhase
		want  localpb.LinkState
	}{
		{LinkNone, localpb.LinkState_LINK_STATE_UNSPECIFIED},
		{LinkDialing, localpb.LinkState_LINK_STATE_DIALING},
		{LinkWaiting, localpb.LinkState_LINK_STATE_WAITING},
		{LinkHandshaking, localpb.LinkState_LINK_STATE_HANDSHAKING},
		{LinkEstablished, localpb.LinkState_LINK_STATE_ESTABLISHED},
		{LinkBackoff, localpb.LinkState_LINK_STATE_BACKOFF},
		{LinkRejected, localpb.LinkState_LINK_STATE_REJECTED},
		{LinkStopped, localpb.LinkState_LINK_STATE_STOPPED},
	}
	for _, tt := range tests {
		if got := linkStateToProto(tt.phase); got != tt.want {
			t.Fatalf("linkStateToProto(%v) = %v, want %v", tt.phase, got, tt.want)
		}
	}
}

// TestPeerViewInfosReadsCatalogEachTime checks that each listing reads the
// catalog, so a later catalog still supplies addresses.
func TestPeerViewInfosReadsCatalogEachTime(t *testing.T) {
	p := pairing.Peer{Fingerprint: fp(2), Alias: "hostC", Role: pairing.RoleAcceptor}
	pr := &fakePairing{peers: []pairing.Peer{p}}
	catalog := &fakeCatalog{cards: map[pairing.Fingerprint][]config.AdvertisedAddr{
		fp(2): {{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"}},
	}}
	calls := 0
	v := peerView{p: pr, l: &fakePeerLinks{}, catalog: func() BrokerCatalog {
		calls++
		if calls == 1 {
			return nil
		}
		return catalog
	}}

	first := v.infos()
	if len(first) != 1 {
		t.Fatalf("first listing has %d entries, want 1", len(first))
	}
	if n := len(first[0].AdvertisedAddresses); n != 0 {
		t.Fatalf("first listing has %d addresses, want 0 before the catalog exists", n)
	}

	second := v.infos()
	if len(second) != 1 {
		t.Fatalf("second listing has %d entries, want 1", len(second))
	}
	if len(second[0].AdvertisedAddresses) != 1 || second[0].AdvertisedAddresses[0].Addr != "198.51.100.4:17443" {
		t.Fatalf("second listing addresses = %v, want the card address", second[0].AdvertisedAddresses)
	}
}

// TestPeerViewRelayStatus checks that the peer view takes a listed peer's
// addresses from the directory and its status from the directory's usability,
// and recognizes a relay candidate in the directory-less fallback.
func TestPeerViewRelayStatus(t *testing.T) {
	p := pairing.Peer{Fingerprint: fp(6), Alias: "hostF", Role: pairing.RoleAcceptor}
	relayOnly := []config.AdvertisedAddr{{Kind: config.AdvertisedKindRelay, Addr: testRelayAddr}}

	tests := []struct {
		name    string
		catalog *fakeCatalog
		status  PeerLinkStatus
		want    localpb.BrokerStatus
	}{
		{
			name:    "listed relay usable",
			catalog: &fakeCatalog{cards: map[pairing.Fingerprint][]config.AdvertisedAddr{fp(6): relayOnly}, usable: func(config.AdvertisedAddr) bool { return true }},
			status:  PeerLinkStatus{Phase: LinkWaiting},
			want:    localpb.BrokerStatus_BROKER_STATUS_CONNECTABLE,
		},
		{
			name:    "listed relay unusable",
			catalog: &fakeCatalog{cards: map[pairing.Fingerprint][]config.AdvertisedAddr{fp(6): relayOnly}, usable: directUsable},
			status:  PeerLinkStatus{Phase: LinkWaiting},
			want:    localpb.BrokerStatus_BROKER_STATUS_NOT_DIRECTLY_REACHABLE,
		},
		{
			name:    "listed relay established",
			catalog: &fakeCatalog{cards: map[pairing.Fingerprint][]config.AdvertisedAddr{fp(6): relayOnly}, usable: directUsable},
			status:  PeerLinkStatus{Phase: LinkEstablished},
			want:    localpb.BrokerStatus_BROKER_STATUS_CONNECTED,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pr := &fakePairing{peers: []pairing.Peer{p}}
			l := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{fp(6): tc.status}}
			v := newPeerView(pr, l, tc.catalog)

			infos := v.infos()
			if len(infos) != 1 {
				t.Fatalf("peers = %d, want 1", len(infos))
			}
			if infos[0].GetStatus() != tc.want {
				t.Fatalf("status = %v, want %v", infos[0].GetStatus(), tc.want)
			}
			addrs := infos[0].GetAdvertisedAddresses()
			if len(addrs) != 1 || addrs[0].GetKind() != config.AdvertisedKindRelay || addrs[0].GetAddr() != testRelayAddr {
				t.Fatalf("advertised addresses = %v, want the relay item", addrs)
			}
		})
	}

	t.Run("fallback relay candidate", func(t *testing.T) {
		dialer := pairing.Peer{
			Fingerprint: fp(7),
			Alias:       "hostG",
			Role:        pairing.RoleDialer,
			Candidates:  []pairing.Candidate{{Source: pairing.SourcePeer, Addr: testRelayAddr}},
		}
		pr := &fakePairing{peers: []pairing.Peer{dialer}}
		l := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{fp(7): {Phase: LinkWaiting}}}
		catalog := &fakeCatalog{usable: func(config.AdvertisedAddr) bool { return true }}
		v := newPeerView(pr, l, catalog)

		infos := v.infos()
		if len(infos) != 1 {
			t.Fatalf("peers = %d, want 1", len(infos))
		}
		if infos[0].GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTABLE {
			t.Fatalf("status = %v, want CONNECTABLE with a usable relay", infos[0].GetStatus())
		}
		addrs := infos[0].GetAdvertisedAddresses()
		if len(addrs) != 1 || addrs[0].GetKind() != config.AdvertisedKindRelay {
			t.Fatalf("advertised addresses = %v, want one relay item", addrs)
		}
	})
}

// TestSortBrokerInfos checks that peers sort first, then alias, then fingerprint
// bytes.
func TestSortBrokerInfos(t *testing.T) {
	infos := []*localpb.BrokerInfo{
		{Alias: "zeta", Fingerprint: fingerprintBytes(9), IsPeer: false},
		{Alias: "bravo", Fingerprint: fingerprintBytes(3), IsPeer: true},
		{Alias: "alpha", Fingerprint: fingerprintBytes(5), IsPeer: true},
		{Alias: "alpha", Fingerprint: fingerprintBytes(2), IsPeer: true},
		{Alias: "aardvark", Fingerprint: fingerprintBytes(4), IsPeer: false},
	}
	sortBrokerInfos(infos)

	wantAliases := []string{"alpha", "alpha", "bravo", "aardvark", "zeta"}
	wantFingerprints := []byte{2, 5, 3, 4, 9}
	for i := range infos {
		if infos[i].Alias != wantAliases[i] || infos[i].Fingerprint[0] != wantFingerprints[i] {
			t.Fatalf("entry %d = %s/%x, want %s/%x; full order %v",
				i, infos[i].Alias, infos[i].Fingerprint[:1], wantAliases[i], wantFingerprints[i], aliasesOf(infos))
		}
	}
}

func aliasesOf(infos []*localpb.BrokerInfo) []string {
	out := make([]string, len(infos))
	for i, info := range infos {
		out[i] = info.GetAlias()
	}
	return out
}

func newPeerView(p PairingOps, l PeerLinks, c BrokerCatalog) peerView {
	return peerView{p: p, l: l, catalog: func() BrokerCatalog { return c }}
}

// TestStatusDetailVersionWithoutPeerVersion checks that a version mismatch
// explains the upgrade even without the peer's version.
func TestStatusDetailVersionWithoutPeerVersion(t *testing.T) {
	want := "link protocol version incompatible with this peer; upgrade the older Broker"
	got := peerStatusDetail(PeerLinkStatus{Phase: LinkBackoff, Failure: FailureVersionIncompatible}, false)
	if got != want {
		t.Fatalf("status detail = %q, want %q", got, want)
	}
}

// TestStatusDetailVersionWithPeerVersion checks that a version mismatch names
// the peer's version when it is known.
func TestStatusDetailVersionWithPeerVersion(t *testing.T) {
	want := "link protocol version incompatible with this peer; upgrade the older Broker: peer speaks link protocol version 2"
	got := peerStatusDetail(peerLinkStatus(link.LinkState{
		Phase:       link.PhaseWaiting,
		LastFailure: link.FailVersionIncompatible,
		PeerVersion: 2,
	}), false)
	if got != want {
		t.Fatalf("status detail = %q, want %q", got, want)
	}
}

// TestListBrokersCarriesVersionDetail checks that ListBrokers shows the version
// detail for a backing-off peer.
func TestListBrokersCarriesVersionDetail(t *testing.T) {
	want := "link protocol version incompatible with this peer; upgrade the older Broker: peer speaks link protocol version 2"
	p := &fakePairing{peers: []pairing.Peer{
		{Fingerprint: fp(5), Alias: "hostB", Role: pairing.RoleDialer},
	}}
	l := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
		fp(5): {
			Phase:   LinkBackoff,
			Failure: FailureVersionIncompatible,
			Detail:  "peer speaks link protocol version 2",
		},
	}}
	tb := newTestBroker(t, withPeers(p, l))

	listed, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	peers := listBrokersPeers(listed.GetBrokers())
	if len(peers) != 1 {
		t.Fatalf("ListBrokers returned %d peers, want 1: %v", len(peers), listed.GetBrokers())
	}
	if got := peers[0].GetStatusDetail(); got != want {
		t.Errorf("ListBrokers status_detail = %q, want %q", got, want)
	}
}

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

// TestPeerStatusDetailRelayLimitName reproduces the defect: a relay refuses a
// dial with user_limit and limit relayed_connections, and the peer's status
// detail, as ListBrokers gives it, must name the limit as the relay client's
// text does, the Broker's name, not the wire value.
func TestPeerStatusDetailRelayLimitName(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})

	peerFP := fp(7)
	cfg := newFakeConfig(t.TempDir())
	cfg.setRelays([]config.RelayEntry{{
		Name:     "home",
		Address:  r.Addr(),
		APIKey:   "prk_" + strings.Repeat("0", 52),
		Register: false,
	}})

	client, err := relayclient.New(relayclient.Options{
		Identity:   relaytest.NewIdentity(t),
		Settings:   relaySettings{cfg: cfg, timings: linktest.NewFakeSettings("")},
		OnAccepted: func(net.Conn, relayclient.Purpose) {},
		RootCAs:    r.RootCAs(),
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("relayclient.New: %v", err)
	}
	t.Cleanup(client.Close)
	client.Start()

	peers := linktest.NewFakePeers(t)
	peers.Add(peerFP, pairing.RoleDialer, "peer", "relay://"+r.Addr()+"/"+rendezvousID(r.Addr(), peerFP))
	lk, err := link.New(link.Options{
		Peers:    peers,
		Settings: linktest.NewFakeSettings(""),
		Clock:    link.RealClock(),
		Relays:   client,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("link.New: %v", err)
	}
	t.Cleanup(lk.Close)

	waitForReg(t, "the relay's facts", func() bool {
		st := client.States()
		return len(st) == 1 && st[0].Facts != nil
	})

	// A stated wait holds the link back from redialing, so no later round
	// overwrites the refusal before the detail is read; ten minutes is the cap.
	retry := int64((24 * time.Hour) / time.Millisecond)
	r.RefuseNext(relayproto.PathDials, relayproto.ErrorBody{Error: relayproto.ErrorObject{
		Code: relayproto.CodeUserLimit, Limit: relayproto.LimitRelayedConnections, RetryAfterMS: &retry,
	}})

	tb := newTestBroker(t, func(d *Deps) {
		d.Pairing = &fakePairing{peers: []pairing.Peer{
			{Fingerprint: peerFP, Alias: "peer", Role: pairing.RoleDialer},
		}}
		d.PeerLinks = peerLinkAdapter{lk}
		d.Relays = client
	})

	lk.Start()

	waitForReg(t, "the dialer's relay failure", func() bool {
		return lk.State(peerFP).LastRelayFailure.Reason == link.RelayFailUserLimit
	})

	var value int64
	waitForReg(t, "the relay's reported limit value", func() bool {
		st := client.States()
		if len(st) != 1 || st[0].Facts == nil {
			return false
		}
		value = st[0].Facts.Limits.RelayedConnections
		return value != 0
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
	want := "exceeded a limit: relayed connections (" + strconv.FormatInt(value, 10) + ")"
	if !strings.Contains(detail, want) {
		t.Fatalf("peer status detail = %q, want it to contain %q", detail, want)
	}
	if strings.Contains(detail, "relayed_connections") {
		t.Fatalf("peer status detail = %q, names the wire limit", detail)
	}
}

// TestPeerStatusDetailRelayDialWait reproduces the defect: a relay refuses a dial
// with a stated wait, so the dialer waits before its next attempt through that
// relay. The peer's status detail, as ListBrokers gives it, must say that it
// waits and until when, naming the same time as the relay entry's own detail.
func TestPeerStatusDetailRelayDialWait(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})

	peerFP := fp(6)
	cfg := newFakeConfig(t.TempDir())
	cfg.setRelays([]config.RelayEntry{{
		Name:     "home",
		Address:  r.Addr(),
		APIKey:   "prk_" + strings.Repeat("0", 52),
		Register: false,
	}})

	client, err := relayclient.New(relayclient.Options{
		Identity:   relaytest.NewIdentity(t),
		Settings:   relaySettings{cfg: cfg, timings: linktest.NewFakeSettings("")},
		OnAccepted: func(net.Conn, relayclient.Purpose) {},
		RootCAs:    r.RootCAs(),
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("relayclient.New: %v", err)
	}
	t.Cleanup(client.Close)
	client.Start()

	peers := linktest.NewFakePeers(t)
	peers.Add(peerFP, pairing.RoleDialer, "peer", "relay://"+r.Addr()+"/"+rendezvousID(r.Addr(), peerFP))
	lk, err := link.New(link.Options{
		Peers:    peers,
		Settings: linktest.NewFakeSettings(""),
		Clock:    link.RealClock(),
		Relays:   client,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("link.New: %v", err)
	}
	t.Cleanup(lk.Close)

	waitForReg(t, "the relay's facts", func() bool {
		st := client.States()
		return len(st) == 1 && st[0].Facts != nil
	})

	// A one-day wait is capped at ten minutes, both by the relay client and in
	// the text: the time the test requires is the one the relay entry shows.
	retry := int64((24 * time.Hour) / time.Millisecond)
	r.RefuseNext(relayproto.PathDials, relayproto.ErrorBody{Error: relayproto.ErrorObject{
		Code: relayproto.CodeUserLimit, Limit: relayproto.LimitRelayedConnections, RetryAfterMS: &retry,
	}})

	tb := newTestBroker(t, func(d *Deps) {
		d.Pairing = &fakePairing{peers: []pairing.Peer{
			{Fingerprint: peerFP, Alias: "peer", Role: pairing.RoleDialer},
		}}
		d.PeerLinks = peerLinkAdapter{lk}
		d.Relays = client
	})

	lk.Start()

	waitForReg(t, "the dialer's relay failure", func() bool {
		return lk.State(peerFP).LastRelayFailure.Reason == link.RelayFailUserLimit
	})

	const prefix = "dials through this relay wait until "
	const suffix = " as the relay asked"
	var relayDetail string
	waitForReg(t, "the relay entry's own dial wait", func() bool {
		states := client.States()
		if len(states) != 1 {
			return false
		}
		relayDetail = states[0].Detail
		return strings.HasPrefix(relayDetail, prefix) && strings.HasSuffix(relayDetail, suffix)
	})
	until := strings.TrimSuffix(strings.TrimPrefix(relayDetail, prefix), suffix)
	untilTime, err := time.Parse(time.RFC3339, until)
	if err != nil {
		t.Fatalf("the relay detail's time %q is not RFC 3339: %v", until, err)
	}
	if now := time.Now(); untilTime.After(now.Add(11*time.Minute)) || !untilTime.After(now) {
		t.Fatalf("the relay detail's time %v is not within the ten-minute cap from now %v", untilTime, now)
	}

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
	want := prefix + until + suffix
	if !strings.Contains(detail, want) {
		t.Fatalf("peer status detail = %q, want it to contain %q", detail, want)
	}
}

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
		if got := reasonText(userLimit, ""); strings.Contains(got, "dials through this relay wait") {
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

// TestPeerInfoFallbackLists checks the advertised address list fallback when
// the directory does not list the peer: the observed peer list when this side
// holds one, whichever its role, otherwise the recorded list; the card and
// pairing sources are excluded; and none without either list.
func TestPeerInfoFallbackLists(t *testing.T) {
	t.Run("dialer observed peer list wins", func(t *testing.T) {
		p := pairing.Peer{
			Fingerprint: fp(20),
			Alias:       "hostT",
			Role:        pairing.RoleDialer,
			Candidates: []pairing.Candidate{
				{Source: pairing.SourcePeer, Addr: "203.0.113.5:17443"},
				{Source: pairing.SourceRecorded, Addr: "198.51.100.5:17443"},
				{Source: pairing.SourceCard, Addr: "198.51.100.6:17443"},
				{Source: pairing.SourcePairing, Addr: "198.51.100.7:17443"},
			},
		}
		got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkWaiting}, nil, nil, Reachability{}, false, time.Time{})
		want := []*localpb.AdvertisedAddress{{Kind: config.AdvertisedKindDirect, Addr: "203.0.113.5:17443"}}
		if !proto.Equal(&localpb.BrokerInfo{AdvertisedAddresses: got.AdvertisedAddresses},
			&localpb.BrokerInfo{AdvertisedAddresses: want}) {
			t.Fatalf("advertised addresses = %v, want %v", got.AdvertisedAddresses, want)
		}
	})

	t.Run("dialer recorded list when observed list is empty", func(t *testing.T) {
		p := pairing.Peer{
			Fingerprint: fp(21),
			Alias:       "hostU",
			Role:        pairing.RoleDialer,
			Candidates: []pairing.Candidate{
				{Source: pairing.SourcePairing, Addr: "198.0.0.1:17443"},
			},
			Recorded: []string{"198.51.100.8:17443", strings.ToUpper(testRelayAddr)},
		}
		got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkWaiting}, nil, nil, Reachability{}, false, time.Time{})
		want := []*localpb.AdvertisedAddress{
			{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.8:17443"},
			{Kind: config.AdvertisedKindRelay, Addr: testRelayAddr},
		}
		if !proto.Equal(&localpb.BrokerInfo{AdvertisedAddresses: got.AdvertisedAddresses},
			&localpb.BrokerInfo{AdvertisedAddresses: want}) {
			t.Fatalf("advertised addresses = %v, want %v", got.AdvertisedAddresses, want)
		}
	})

	t.Run("acceptor recorded list", func(t *testing.T) {
		p := pairing.Peer{
			Fingerprint: fp(22),
			Alias:       "hostV",
			Role:        pairing.RoleAcceptor,
			Recorded:    []string{"198.51.100.9:17443", testRelayAddr},
		}
		got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkWaiting}, nil, nil, Reachability{}, false, time.Time{})
		want := []*localpb.AdvertisedAddress{
			{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.9:17443"},
			{Kind: config.AdvertisedKindRelay, Addr: testRelayAddr},
		}
		if !proto.Equal(&localpb.BrokerInfo{AdvertisedAddresses: got.AdvertisedAddresses},
			&localpb.BrokerInfo{AdvertisedAddresses: want}) {
			t.Fatalf("advertised addresses = %v, want %v", got.AdvertisedAddresses, want)
		}
	})

	t.Run("acceptor observed peer list wins over card and recorded", func(t *testing.T) {
		p := pairing.Peer{
			Fingerprint: fp(24),
			Alias:       "hostX",
			Role:        pairing.RoleAcceptor,
			Candidates: []pairing.Candidate{
				{Source: pairing.SourcePeer, Addr: "203.0.113.6:17443"},
				{Source: pairing.SourcePeer, Addr: strings.ToUpper(testRelayAddr)},
				{Source: pairing.SourceCard, Addr: "198.51.100.6:17443"},
				{Source: pairing.SourceRecorded, Addr: "198.51.100.7:17443"},
			},
			Recorded: []string{"198.51.100.7:17443"},
		}
		got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkWaiting}, nil, nil, Reachability{}, false, time.Time{})
		want := []*localpb.AdvertisedAddress{
			{Kind: config.AdvertisedKindDirect, Addr: "203.0.113.6:17443"},
			{Kind: config.AdvertisedKindRelay, Addr: testRelayAddr},
		}
		if !proto.Equal(&localpb.BrokerInfo{AdvertisedAddresses: got.AdvertisedAddresses},
			&localpb.BrokerInfo{AdvertisedAddresses: want}) {
			t.Fatalf("advertised addresses = %v, want %v", got.AdvertisedAddresses, want)
		}
	})

	t.Run("recorded list for both roles when no peer list", func(t *testing.T) {
		for _, role := range []pairing.Role{pairing.RoleDialer, pairing.RoleAcceptor} {
			t.Run(role.String(), func(t *testing.T) {
				p := pairing.Peer{
					Fingerprint: fp(25),
					Alias:       "hostY",
					Role:        role,
					Candidates: []pairing.Candidate{
						{Source: pairing.SourceCard, Addr: "198.51.100.6:17443"},
						{Source: pairing.SourcePairing, Addr: "198.0.0.1:17443"},
					},
					Recorded: []string{"198.51.100.11:17443", strings.ToUpper(testRelayAddr)},
				}
				got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkWaiting}, nil, nil, Reachability{}, false, time.Time{})
				want := []*localpb.AdvertisedAddress{
					{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.11:17443"},
					{Kind: config.AdvertisedKindRelay, Addr: testRelayAddr},
				}
				if !proto.Equal(&localpb.BrokerInfo{AdvertisedAddresses: got.AdvertisedAddresses},
					&localpb.BrokerInfo{AdvertisedAddresses: want}) {
					t.Fatalf("advertised addresses = %v, want %v", got.AdvertisedAddresses, want)
				}
			})
		}
	})

	t.Run("acceptor without address lists has none", func(t *testing.T) {
		p := pairing.Peer{
			Fingerprint: fp(23),
			Alias:       "hostW",
			Role:        pairing.RoleAcceptor,
		}
		got := peerBrokerInfo(p, PeerLinkStatus{Phase: LinkWaiting}, nil, nil, Reachability{}, false, time.Time{})
		if len(got.AdvertisedAddresses) != 0 {
			t.Fatalf("advertised addresses = %v, want none", got.AdvertisedAddresses)
		}
		if got.AdvertisedAddresses == nil {
			t.Fatal("AdvertisedAddresses is nil, want an empty slice")
		}
	})
}

type noDialTransport struct{}

func (noDialTransport) PairDial(context.Context, string, []pairing.Fingerprint, func(pairing.PairConn) error) error {
	return errors.New("unexpected PairDial")
}

func (noDialTransport) Drop(pairing.Fingerprint) {}

// TestPeerInfoFallbackRecordedHiddenByObservedCard checks that the ListBrokers
// fallback shows the recorded list of a card-added dialer even when every
// recorded address is also in the observed card list and deduplication labels
// it with SourceCard, and that an observed peer list replaces the recorded list.
func TestPeerInfoFallbackRecordedHiddenByObservedCard(t *testing.T) {
	dir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := config.LoadEmbedded(config.EmbeddedOptions{PersistDir: dir, Logger: logger}); err != nil {
		t.Fatalf("LoadEmbedded: %v", err)
	}
	defer config.Close()
	p, err := pairing.Open(noDialTransport{})
	if err != nil {
		t.Fatalf("pairing.Open: %v", err)
	}
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	fp := pairing.FingerprintOf(pub)
	const recordedAddr = "198.51.100.10:17443"
	card := pairing.CardInfo{
		Fingerprint: fp,
		PublicKey:   pub,
		Alias:       "hostB",
		Addresses:   []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: recordedAddr}},
	}
	if replaced, err := p.AddFromCard(card, pairing.RoleDialer); err != nil || replaced {
		t.Fatalf("AddFromCard = replaced=%v err=%v, want false, nil", replaced, err)
	}
	p.UpdateCardAddresses(fp, card.Addresses)
	peer, ok := p.Peer(fp)
	if !ok {
		t.Fatal("the added peer is missing")
	}
	for _, c := range peer.Candidates {
		if c.Source == pairing.SourceRecorded {
			t.Fatalf("test setup: Candidates kept SourceRecorded: %+v", peer.Candidates)
		}
	}
	got := peerAddresses(peer)
	want := []*localpb.AdvertisedAddress{{Kind: config.AdvertisedKindDirect, Addr: recordedAddr}}
	if !proto.Equal(&localpb.BrokerInfo{AdvertisedAddresses: got},
		&localpb.BrokerInfo{AdvertisedAddresses: want}) {
		t.Fatalf("fallback addresses = %v, want the recorded list %v", got, want)
	}

	const peerAddr = "203.0.113.20:17443"
	p.ObservePeerAddresses(fp, []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: peerAddr}})
	peer, ok = p.Peer(fp)
	if !ok {
		t.Fatal("the peer is missing after the observation")
	}
	got = peerAddresses(peer)
	want = []*localpb.AdvertisedAddress{{Kind: config.AdvertisedKindDirect, Addr: peerAddr}}
	if !proto.Equal(&localpb.BrokerInfo{AdvertisedAddresses: got},
		&localpb.BrokerInfo{AdvertisedAddresses: want}) {
		t.Fatalf("fallback addresses with an observed peer list = %v, want %v", got, want)
	}

	pub2, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate acceptor key: %v", err)
	}
	fp2 := pairing.FingerprintOf(pub2)
	const acceptorAddr = "198.51.100.11:17443"
	card2 := pairing.CardInfo{
		Fingerprint: fp2,
		PublicKey:   pub2,
		Alias:       "hostC",
		Addresses:   []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: acceptorAddr}},
	}
	if _, err := p.AddFromCard(card2, pairing.RoleAcceptor); err != nil {
		t.Fatalf("AddFromCard acceptor: %v", err)
	}
	peer2, ok := p.Peer(fp2)
	if !ok {
		t.Fatal("the card-added acceptor is missing")
	}
	got = peerAddresses(peer2)
	want = []*localpb.AdvertisedAddress{{Kind: config.AdvertisedKindDirect, Addr: acceptorAddr}}
	if !proto.Equal(&localpb.BrokerInfo{AdvertisedAddresses: got},
		&localpb.BrokerInfo{AdvertisedAddresses: want}) {
		t.Fatalf("fallback addresses of a card-added acceptor = %v, want %v", got, want)
	}
}

// TestPeerStatusDetailNotHeldForCardPeer checks that the not-held text replaces
// the unpaired text for a card-added peer rejected as not a peer, joins other
// detail texts with "; ", and that the reason is not repeated.
func TestPeerStatusDetailNotHeldForCardPeer(t *testing.T) {
	notHeld := notHeldDetail(pairing.Peer{Alias: "hostB"}, nil)
	st := PeerLinkStatus{Phase: LinkRejected, Failure: FailureNotAPeer}

	t.Run("not-held text", func(t *testing.T) {
		got := peerStatusDetailFor(st, false, notHeld)
		if got != notHeld {
			t.Fatalf("status detail = %q, want %q", got, notHeld)
		}
		if strings.Contains(got, "unpaired") {
			t.Fatalf("status detail = %q, must not say unpaired", got)
		}
	})
	t.Run("paired peer keeps the old text", func(t *testing.T) {
		if got := peerStatusDetailFor(st, false, ""); got != unpairedNotAPeerDetail {
			t.Fatalf("status detail = %q, want %q", got, unpairedNotAPeerDetail)
		}
	})
	t.Run("joins another detail text", func(t *testing.T) {
		got := peerStatusDetailFor(st, true, notHeld)
		if want := notHeld + "; " + addressListRefusedDetail; got != want {
			t.Fatalf("status detail = %q, want %q", got, want)
		}
	})
	t.Run("reason equal to the not-held text is not repeated", func(t *testing.T) {
		got := peerStatusDetailWithReachabilityFor(st, false, notHeld,
			Reachability{State: ReachUnreachable, Reason: notHeld}, true, time.Time{})
		if got != notHeld {
			t.Fatalf("status detail = %q, want %q once", got, notHeld)
		}
	})
}

// TestListBrokersNotHeldDetail checks ListBrokers status_detail for a card-added
// peer rejected as not a peer, a paired peer rejected as not a peer, and the
// alias a peer with none is shown under.
func TestListBrokersNotHeldDetail(t *testing.T) {
	cardPeer := pairing.Peer{
		Fingerprint: fp(2),
		Alias:       "hostB",
		Role:        pairing.RoleDialer,
		FromCard:    true,
		Candidates:  []pairing.Candidate{{Source: pairing.SourceRecorded, Addr: "198.51.100.4:17443"}},
	}
	pairedPeer := pairing.Peer{
		Fingerprint: fp(3),
		Alias:       "hostC",
		Role:        pairing.RoleDialer,
		Candidates:  []pairing.Candidate{{Source: pairing.SourceRecorded, Addr: "198.51.100.5:17443"}},
	}
	noAlias := pairing.Peer{
		Fingerprint: fp(4),
		Role:        pairing.RoleDialer,
		FromCard:    true,
	}
	links := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
		cardPeer.Fingerprint:   {Phase: LinkRejected, Failure: FailureNotAPeer},
		pairedPeer.Fingerprint: {Phase: LinkRejected, Failure: FailureNotAPeer},
		noAlias.Fingerprint:    {Phase: LinkRejected, Failure: FailureNotAPeer},
	}}
	tb := newTestBroker(t, withPeers(&fakePairing{peers: []pairing.Peer{cardPeer, pairedPeer, noAlias}}, links))

	resp, err := tb.b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	byFP := make(map[pairing.Fingerprint]*localpb.BrokerInfo)
	for _, info := range resp.GetBrokers() {
		if len(info.GetFingerprint()) == 32 {
			var fpVal pairing.Fingerprint
			copy(fpVal[:], info.GetFingerprint())
			byFP[fpVal] = info
		}
	}

	card := byFP[cardPeer.Fingerprint]
	if card == nil {
		t.Fatal("ListBrokers returned no entry for the card-added peer")
	}
	if got, want := card.GetStatusDetail(), notHeldDetail(cardPeer, []pairing.Peer{cardPeer, pairedPeer, noAlias}); got != want {
		t.Errorf("card peer status_detail = %q, want %q", got, want)
	}
	if strings.Contains(card.GetStatusDetail(), "unpaired") {
		t.Errorf("card peer status_detail = %q, must not say unpaired", card.GetStatusDetail())
	}

	paired := byFP[pairedPeer.Fingerprint]
	if paired == nil {
		t.Fatal("ListBrokers returned no entry for the paired peer")
	}
	if got := paired.GetStatusDetail(); got != unpairedNotAPeerDetail {
		t.Errorf("paired peer status_detail = %q, want %q", got, unpairedNotAPeerDetail)
	}

	nameless := byFP[noAlias.Fingerprint]
	if nameless == nil {
		t.Fatal("ListBrokers returned no entry for the card-added peer without an alias")
	}
	alias := nameless.GetAlias()
	if alias != FingerprintPrefix(noAlias.Fingerprint) {
		t.Fatalf("alias = %q, want fingerprint prefix %q", alias, FingerprintPrefix(noAlias.Fingerprint))
	}
	if got, want := nameless.GetStatusDetail(), notHeldDetail(noAlias, []pairing.Peer{cardPeer, pairedPeer, noAlias}); got != want {
		t.Errorf("aliasless card peer status_detail = %q, want %q", got, want)
	}
}

// TestNotHeldDetailSharedAliasUsesPrefix checks that the command remedy names
// the 12-digit fingerprint prefix when another peer reports the same alias.
func TestNotHeldDetailSharedAliasUsesPrefix(t *testing.T) {
	p := pairing.Peer{Fingerprint: fp(9), Alias: "hostB", Role: pairing.RoleDialer, FromCard: true}
	other := pairing.Peer{Fingerprint: fp(10), Alias: "hostB", Role: pairing.RoleAcceptor}
	got := notHeldDetail(p, []pairing.Peer{p, other})
	want := "hostB does not hold this Broker as its peer: it has not added this Broker's card, or it removed it; redialing has stopped; after it adds this Broker's card with --role acceptor, add its card here again or run peers broker connect " + FingerprintPrefix(p.Fingerprint)
	if got != want {
		t.Fatalf("notHeldDetail = %q, want %q", got, want)
	}
}

// TestListBrokersNotHeldJoinsAddressListRefusal checks that the not-held text
// joins another detail text with "; " in ListBrokers.
func TestListBrokersNotHeldJoinsAddressListRefusal(t *testing.T) {
	peer := pairing.Peer{
		Fingerprint:        fp(5),
		Alias:              "hostE",
		Role:               pairing.RoleDialer,
		FromCard:           true,
		AddressListRefused: true,
	}
	links := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
		peer.Fingerprint: {Phase: LinkRejected, Failure: FailureNotAPeer},
	}}
	tb := newTestBroker(t, withPeers(&fakePairing{peers: []pairing.Peer{peer}}, links))
	resp, err := tb.b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	if len(resp.GetBrokers()) != 1 {
		t.Fatalf("brokers = %v, want one", resp.GetBrokers())
	}
	want := notHeldDetail(peer, []pairing.Peer{peer}) + "; " + addressListRefusedDetail
	if got := resp.GetBrokers()[0].GetStatusDetail(); got != want {
		t.Errorf("status_detail = %q, want %q", got, want)
	}
}

// TestPeerStatusDetailStopped checks the stopped-redialing status detail in
// ListBrokers: the duration is the current link.redial_for value, the peer name
// is its alias when unique and otherwise its 12-digit fingerprint prefix, and a
// reachability reason comes first.
func TestPeerStatusDetailStopped(t *testing.T) {
	const stopped = "this Broker stopped redialing after link.redial_for (7m0s) without a link; it reconnects when the peer connects, or run peers broker connect "
	p := &fakePairing{peers: []pairing.Peer{
		{Fingerprint: fp(21), Alias: "hostB", Role: pairing.RoleDialer},
		{Fingerprint: fp(22), Alias: "hostC", Role: pairing.RoleDialer},
	}}
	l := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
		fp(21): {Phase: LinkStopped},
		fp(22): {Phase: LinkStopped},
	}}
	reach := newFakeReachabilityOps()
	reach.records[fp(21)] = Reachability{State: ReachUnreachable, Reason: "none of its addresses could be reached"}
	tb := newTestBroker(t, withPeers(p, l), func(d *Deps) { d.Reachability = reach })
	tb.cfg.setValue("link.redial_for", config.Value{Kind: config.KindDuration, Duration: 7 * time.Minute})

	resp, err := tb.b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	byAlias := brokerInfosByAlias(t, resp.GetBrokers())
	if got := byAlias["hostB"].GetLinkState(); got != localpb.LinkState_LINK_STATE_STOPPED {
		t.Fatalf("hostB link_state = %v, want STOPPED", got)
	}
	if want := "none of its addresses could be reached; " + stopped + "hostB"; byAlias["hostB"].GetStatusDetail() != want {
		t.Fatalf("hostB status_detail = %q, want %q", byAlias["hostB"].GetStatusDetail(), want)
	}
	if want := stopped + "hostC"; byAlias["hostC"].GetStatusDetail() != want {
		t.Fatalf("hostC status_detail = %q, want %q", byAlias["hostC"].GetStatusDetail(), want)
	}

	t.Run("duplicate alias uses fingerprint prefix", func(t *testing.T) {
		p := &fakePairing{peers: []pairing.Peer{
			{Fingerprint: fp(23), Alias: "hostD", Role: pairing.RoleDialer},
			{Fingerprint: fp(24), Alias: "hostD", Role: pairing.RoleDialer},
		}}
		l := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
			fp(23): {Phase: LinkStopped},
		}}
		tb := newTestBroker(t, withPeers(p, l))
		tb.cfg.setValue("link.redial_for", config.Value{Kind: config.KindDuration, Duration: 7 * time.Minute})
		resp, err := tb.b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
		if err != nil {
			t.Fatalf("ListBrokers: %v", err)
		}
		var detail string
		for _, info := range resp.GetBrokers() {
			if bytes.Equal(info.GetFingerprint(), fingerprintBytes(23)) {
				detail = info.GetStatusDetail()
			}
		}
		if want := stopped + FingerprintPrefix(fp(23)); detail != want {
			t.Fatalf("status_detail = %q, want %q", detail, want)
		}
	})

	t.Run("default duration", func(t *testing.T) {
		p := &fakePairing{peers: []pairing.Peer{
			{Fingerprint: fp(25), Alias: "hostE", Role: pairing.RoleDialer},
		}}
		l := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
			fp(25): {Phase: LinkStopped},
		}}
		tb := newTestBroker(t, withPeers(p, l))
		resp, err := tb.b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
		if err != nil {
			t.Fatalf("ListBrokers: %v", err)
		}
		want := "this Broker stopped redialing after link.redial_for (10m0s) without a link; it reconnects when the peer connects, or run peers broker connect hostE"
		if got := resp.GetBrokers()[0].GetStatusDetail(); got != want {
			t.Fatalf("status_detail = %q, want %q", got, want)
		}
	})
}

// TestDisplayPeerAlias checks that a peer renders its effective alias, and its
// 12-digit fingerprint prefix when that alias is empty.
func TestDisplayPeerAlias(t *testing.T) {
	named := pairing.Peer{Fingerprint: fp(26), Alias: "recorded-side"}
	if got, want := displayPeerAlias(named), "recorded-side"; got != want {
		t.Errorf("displayPeerAlias(named) = %q, want %q", got, want)
	}
	unnamed := pairing.Peer{Fingerprint: fp(27)}
	if got, want := displayPeerAlias(unnamed), FingerprintPrefix(fp(27)); got != want {
		t.Errorf("displayPeerAlias(unnamed) = %q, want %q", got, want)
	}
}
