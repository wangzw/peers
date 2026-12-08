package broker

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

func fingerprintBytes(b byte) []byte {
	f := fp(b)
	return f[:]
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
			{Source: pairing.SourceAcceptor, Addr: "203.0.113.5:17443"},
			{Source: pairing.SourceCard, Addr: "203.0.113.5:17443"},
			{Source: pairing.SourceAcceptor, Addr: "10.0.0.5:17443"},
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
		Candidates:  []pairing.Candidate{{Source: pairing.SourceAcceptor, Addr: "192.0.2.99:17443"}},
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
				{Source: pairing.SourceAcceptor, Addr: nonCanonical},
				{Source: pairing.SourceAcceptor, Addr: "203.0.113.7:17443"},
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
			Candidates:  []pairing.Candidate{{Source: pairing.SourceAcceptor, Addr: nonCanonical}},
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
			Candidates:  []pairing.Candidate{{Source: pairing.SourceAcceptor, Addr: nonCanonical}},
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
			Candidates:  []pairing.Candidate{{Source: pairing.SourceAcceptor, Addr: "203.0.113.9:17443"}},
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
			{Source: pairing.SourceAcceptor, Addr: "203.0.113.5:17443"},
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
			Candidates:  []pairing.Candidate{{Source: pairing.SourceAcceptor, Addr: testRelayAddr}},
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
