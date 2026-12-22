package broker

import (
	"context"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"sync/atomic"
	"testing"
	"time"
)

func listBrokersPeers(brokers []*localpb.BrokerInfo) []*localpb.BrokerInfo {
	out := make([]*localpb.BrokerInfo, 0, len(brokers))
	for _, info := range brokers {
		if info.GetIsPeer() {
			out = append(out, info)
		}
	}
	return out
}

// TestListBrokersCarriesRelays checks that ListBrokers reports the configured
// relays alongside its Broker entries.
func TestListBrokersCarriesRelays(t *testing.T) {
	states := []relayclient.Status{{
		Name:    "primary",
		Address: "relay.example.net:17444",
		State:   relayclient.Registered,
	}}
	p := &fakePairing{peers: []pairing.Peer{
		{Fingerprint: fp(2), Alias: "hostB", Role: pairing.RoleDialer},
	}}
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}), func(d *Deps) {
		d.Relays = &fakeRelayStates{states: states}
	})

	resp, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	if len(resp.GetBrokers()) != 1 || resp.GetBrokers()[0].GetAlias() != "hostB" {
		t.Fatalf("brokers = %v, want the peer hostB", resp.GetBrokers())
	}
	assertRelays(t, resp.GetRelays(), states)
}

// TestListBrokersReportsLocalOffline checks that ListBrokers always sets local
// and reports the current broker.offline value.
func TestListBrokersReportsLocalOffline(t *testing.T) {
	tb := newTestBroker(t)

	resp, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	if resp.GetLocal() == nil {
		t.Fatal("ListBrokers leaves local unset")
	}
	if resp.GetLocal().GetOffline() {
		t.Fatal("ListBrokers reports offline while broker.offline is false")
	}

	tb.cfg.setValue("broker.offline", config.Value{Kind: config.KindBool, Bool: true})
	resp, err = tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers after going offline: %v", err)
	}
	if !resp.GetLocal().GetOffline() {
		t.Fatal("ListBrokers does not report offline while broker.offline is true")
	}
}

// TestListBrokersMarksEphemeralPeers checks that ListBrokers sets ephemeral
// true for a peer that declared itself ephemeral, false for a non-ephemeral
// peer and false for a Broker known only from a card, while local is unchanged.
func TestListBrokersMarksEphemeralPeers(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{
		{Fingerprint: fp(2), Alias: "hostB", Role: pairing.RoleDialer, Ephemeral: true},
		{Fingerprint: fp(3), Alias: "hostC", Role: pairing.RoleAcceptor},
	}}
	l := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
		fp(2): {Phase: LinkEstablished},
	}}
	catalog := &fakeCatalog{nonPeers: []*localpb.BrokerInfo{
		{Alias: "hostD", Fingerprint: fingerprintBytes(4), Ephemeral: true},
	}}
	tb := newTestBroker(t, withPeers(p, l), func(d *Deps) { d.Catalog = catalog })

	resp, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	byAlias := brokerInfosByAlias(t, resp.GetBrokers())
	if got := byAlias["hostB"].GetEphemeral(); !got {
		t.Fatalf("hostB ephemeral = %v, want true for an ephemeral peer", got)
	}
	if got := byAlias["hostC"].GetEphemeral(); got {
		t.Fatalf("hostC ephemeral = %v, want false for a non-ephemeral peer", got)
	}
	if got := byAlias["hostD"].GetEphemeral(); got {
		t.Fatalf("hostD ephemeral = %v, want false for a Broker known only from a card", got)
	}
	if resp.GetLocal() == nil {
		t.Fatal("local is unset")
	}
}

// TestListBrokersNeedsNoAgent checks that ListBrokers works without an agent
// identity or configuration permission.
func TestListBrokersNeedsNoAgent(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{
		{Fingerprint: fp(2), Alias: "hostB", Role: pairing.RoleDialer},
	}}
	l := &fakePeerLinks{}
	tb := newTestBroker(t, withPeers(p, l))

	resp, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	if len(resp.GetBrokers()) != 1 {
		t.Fatalf("brokers = %v, want the one peer", resp.GetBrokers())
	}
	got := resp.GetBrokers()[0]
	if got.GetAlias() != "hostB" || !got.GetIsPeer() {
		t.Fatalf("broker = %v, want the peer hostB", got)
	}
	if got.GetRole() != localpb.PeerRole_PEER_ROLE_DIALER {
		t.Fatalf("role = %v, want DIALER", got.GetRole())
	}
}

// TestListBrokersDialerAndAcceptor checks that peers carry their addresses,
// role and peer flag.
func TestListBrokersDialerAndAcceptor(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{
		{
			Fingerprint: fp(2),
			Alias:       "hostB",
			Role:        pairing.RoleDialer,
			Candidates: []pairing.Candidate{
				{Source: pairing.SourcePeer, Addr: "203.0.113.5:17443"},
			},
		},
		{Fingerprint: fp(3), Alias: "hostC", Role: pairing.RoleAcceptor},
	}}
	l := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
		fp(2): {Phase: LinkEstablished},
		fp(3): {Phase: LinkWaiting},
	}}
	tb := newTestBroker(t, withPeers(p, l))

	resp, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	brokers := resp.GetBrokers()
	if len(brokers) != 2 {
		t.Fatalf("brokers = %v, want hostB and hostC", brokers)
	}
	dialer, acceptor := brokers[0], brokers[1]
	if dialer.GetAlias() != "hostB" || acceptor.GetAlias() != "hostC" {
		t.Fatalf("order = %q, %q; want hostB, hostC", dialer.GetAlias(), acceptor.GetAlias())
	}
	if dialer.GetRole() != localpb.PeerRole_PEER_ROLE_DIALER || !dialer.GetIsPeer() {
		t.Fatalf("hostB role/is_peer = %v/%v, want DIALER/true", dialer.GetRole(), dialer.GetIsPeer())
	}
	if acceptor.GetRole() != localpb.PeerRole_PEER_ROLE_ACCEPTOR || !acceptor.GetIsPeer() {
		t.Fatalf("hostC role/is_peer = %v/%v, want ACCEPTOR/true", acceptor.GetRole(), acceptor.GetIsPeer())
	}
	if len(dialer.GetAdvertisedAddresses()) == 0 {
		t.Fatal("hostB has no advertised addresses, want the acceptor's")
	}
	if len(acceptor.GetAdvertisedAddresses()) != 0 {
		t.Fatalf("hostC addresses = %v, want none", acceptor.GetAdvertisedAddresses())
	}
	if dialer.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
		t.Fatalf("hostB status = %v, want CONNECTED", dialer.GetStatus())
	}
	if acceptor.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_NOT_DIRECTLY_REACHABLE {
		t.Fatalf("hostC status = %v, want NOT_DIRECTLY_REACHABLE", acceptor.GetStatus())
	}
}

// TestListBrokersLinkPaths checks the link path of a relayed and a direct peer
// side by side and the relay texts of dialers in backoff.
func TestListBrokersLinkPaths(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{
		{Fingerprint: fp(2), Alias: "hostB", Role: pairing.RoleDialer},
		{Fingerprint: fp(3), Alias: "hostC", Role: pairing.RoleAcceptor},
		{Fingerprint: fp(4), Alias: "hostD", Role: pairing.RoleDialer},
		{Fingerprint: fp(5), Alias: "hostE", Role: pairing.RoleDialer},
	}}
	l := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
		fp(2): {Phase: LinkEstablished, Via: "relay.example.net:17444"},
		fp(3): {Phase: LinkEstablished},
		fp(4): {Phase: LinkBackoff, RelayFailure: RelayFailure{
			Reason: RelayFailureWrongEndpoint,
			Relay:  "relay.example.net:17444",
		}},
		fp(5): {Phase: LinkBackoff, RelayFailure: RelayFailure{
			Reason: RelayFailureUserLimit,
			Relay:  "relay.example.net:17444",
		}},
	}}
	tb := newTestBroker(t, withPeers(p, l))

	resp, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	brokers := resp.GetBrokers()
	if len(brokers) != 4 {
		t.Fatalf("brokers = %v, want hostB through hostE", brokers)
	}
	byAlias := make(map[string]*localpb.BrokerInfo, len(brokers))
	for _, info := range brokers {
		byAlias[info.GetAlias()] = info
	}

	relayed := byAlias["hostB"]
	if relayed.GetLinkPath() != localpb.LinkPath_LINK_PATH_RELAYED {
		t.Fatalf("hostB link_path = %v, want RELAYED", relayed.GetLinkPath())
	}
	if relayed.GetRelayAddress() != "relay.example.net:17444" {
		t.Fatalf("hostB relay_address = %q, want the relay", relayed.GetRelayAddress())
	}

	direct := byAlias["hostC"]
	if direct.GetLinkPath() != localpb.LinkPath_LINK_PATH_DIRECT {
		t.Fatalf("hostC link_path = %v, want DIRECT", direct.GetLinkPath())
	}
	if direct.GetRelayAddress() != "" {
		t.Fatalf("hostC relay_address = %q, want none", direct.GetRelayAddress())
	}

	for _, alias := range []string{"hostD", "hostE"} {
		info := byAlias[alias]
		if info.GetLinkPath() != localpb.LinkPath_LINK_PATH_UNSPECIFIED {
			t.Fatalf("%s link_path = %v, want UNSPECIFIED", alias, info.GetLinkPath())
		}
		if info.GetRelayAddress() != "" {
			t.Fatalf("%s relay_address = %q, want none", alias, info.GetRelayAddress())
		}
	}

	if got, want := byAlias["hostD"].GetStatusDetail(),
		"the endpoint reached through relay relay.example.net:17444 is not the Broker the address names"; got != want {
		t.Fatalf("hostD status_detail = %q, want %q", got, want)
	}
	if got, want := byAlias["hostE"].GetStatusDetail(),
		"relay relay.example.net:17444 refused: this relay user exceeded a limit"; got != want {
		t.Fatalf("hostE status_detail = %q, want %q", got, want)
	}
}

// TestListBrokersRefusedAddressListDetail checks that a peer whose advertised
// address list was refused carries the refused-list text in status_detail,
// whichever this side's role.
func TestListBrokersRefusedAddressListDetail(t *testing.T) {
	want := "the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted"
	for _, role := range []pairing.Role{pairing.RoleDialer, pairing.RoleAcceptor} {
		t.Run(role.String(), func(t *testing.T) {
			p := &fakePairing{peers: []pairing.Peer{
				{Fingerprint: fp(2), Alias: "hostB", Role: role, AddressListRefused: true},
			}}
			tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

			resp, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
			if err != nil {
				t.Fatalf("ListBrokers: %v", err)
			}
			if len(resp.GetBrokers()) != 1 {
				t.Fatalf("brokers = %v, want the one peer", resp.GetBrokers())
			}
			if got := resp.GetBrokers()[0].GetStatusDetail(); got != want {
				t.Fatalf("status_detail = %q, want %q", got, want)
			}
		})
	}
}

// TestListBrokersAfterUnpair checks that the list follows the current peer set
// rather than a startup snapshot.
func TestListBrokersAfterUnpair(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{
		{Fingerprint: fp(2), Alias: "hostB", Role: pairing.RoleDialer},
		{Fingerprint: fp(3), Alias: "hostC", Role: pairing.RoleAcceptor},
	}}
	l := &fakePeerLinks{}
	tb := newTestBroker(t, withPeers(p, l))

	if err := p.Unpair(fp(2)); err != nil {
		t.Fatalf("Unpair: %v", err)
	}
	resp, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	for _, info := range resp.GetBrokers() {
		if proto.Equal(&localpb.BrokerInfo{Fingerprint: info.GetFingerprint()},
			&localpb.BrokerInfo{Fingerprint: fingerprintBytes(2)}) {
			t.Fatalf("brokers = %v, still contains the unpaired hostB", resp.GetBrokers())
		}
	}
	if len(resp.GetBrokers()) != 1 || resp.GetBrokers()[0].GetAlias() != "hostC" {
		t.Fatalf("brokers = %v, want only hostC", resp.GetBrokers())
	}
}

// TestListBrokersMergesNonPeers checks that non-peer card holders appear in the
// non-peer shape and a peer never appears twice.
func TestListBrokersMergesNonPeers(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{
		{
			Fingerprint: fp(2),
			Alias:       "hostB",
			Role:        pairing.RoleDialer,
			Candidates: []pairing.Candidate{
				{Source: pairing.SourcePeer, Addr: "203.0.113.5:17443"},
			},
		},
		{Fingerprint: fp(3), Alias: "hostC", Role: pairing.RoleAcceptor},
	}}
	l := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
		fp(2): {Phase: LinkEstablished},
	}}
	catalog := &fakeCatalog{nonPeers: []*localpb.BrokerInfo{
		{
			Alias:        "hostD",
			Fingerprint:  fingerprintBytes(4),
			IsPeer:       true,
			Role:         localpb.PeerRole_PEER_ROLE_DIALER,
			Status:       localpb.BrokerStatus_BROKER_STATUS_CONNECTED,
			LinkState:    localpb.LinkState_LINK_STATE_ESTABLISHED,
			LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
			RelayAddress: "relay.example.net:17444",
		},
		{
			// A stale duplicate of the peer hostB: the peer entry wins.
			Alias:       "hostB",
			Fingerprint: fingerprintBytes(2),
			IsPeer:      true,
			Role:        localpb.PeerRole_PEER_ROLE_DIALER,
			LinkState:   localpb.LinkState_LINK_STATE_HANDSHAKING,
		},
	}}
	tb := newTestBroker(t, withPeers(p, l), func(d *Deps) { d.Catalog = catalog })

	resp, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	brokers := resp.GetBrokers()
	if len(brokers) != 3 {
		t.Fatalf("brokers = %v, want hostB, hostC, hostD", brokers)
	}
	if brokers[0].GetAlias() != "hostB" || brokers[1].GetAlias() != "hostC" || brokers[2].GetAlias() != "hostD" {
		t.Fatalf("order = %q, %q, %q; want hostB, hostC, hostD",
			brokers[0].GetAlias(), brokers[1].GetAlias(), brokers[2].GetAlias())
	}
	var hostBCount int
	for _, info := range brokers {
		if proto.Equal(&localpb.BrokerInfo{Fingerprint: info.GetFingerprint()},
			&localpb.BrokerInfo{Fingerprint: fingerprintBytes(2)}) {
			hostBCount++
		}
	}
	if hostBCount != 1 {
		t.Fatalf("hostB appears %d times, want once", hostBCount)
	}
	if brokers[0].GetLinkState() != localpb.LinkState_LINK_STATE_ESTABLISHED {
		t.Fatalf("hostB link_state = %v, want the peer's ESTABLISHED", brokers[0].GetLinkState())
	}
	nonPeer := brokers[2]
	if nonPeer.GetIsPeer() {
		t.Fatalf("hostD is_peer = true, want false")
	}
	if nonPeer.GetRole() != localpb.PeerRole_PEER_ROLE_UNSPECIFIED {
		t.Fatalf("hostD role = %v, want UNSPECIFIED", nonPeer.GetRole())
	}
	if nonPeer.GetLinkState() != localpb.LinkState_LINK_STATE_UNSPECIFIED {
		t.Fatalf("hostD link_state = %v, want UNSPECIFIED", nonPeer.GetLinkState())
	}
	if nonPeer.GetLinkPath() != localpb.LinkPath_LINK_PATH_UNSPECIFIED {
		t.Fatalf("hostD link_path = %v, want UNSPECIFIED", nonPeer.GetLinkPath())
	}
	if nonPeer.GetRelayAddress() != "" {
		t.Fatalf("hostD relay_address = %q, want none", nonPeer.GetRelayAddress())
	}
}

// TestListBrokersMatchesPeerInfos checks that ListBrokers reports the peer view's
// entries, with card-only brokers left to ListBrokers.
func TestListBrokersMatchesPeerInfos(t *testing.T) {
	p := &fakePairing{peers: []pairing.Peer{
		{
			Fingerprint: fp(2),
			Alias:       "hostB",
			Role:        pairing.RoleDialer,
			Candidates: []pairing.Candidate{
				{Source: pairing.SourcePeer, Addr: "203.0.113.5:17443"},
			},
		},
		{Fingerprint: fp(3), Alias: "hostC", Role: pairing.RoleAcceptor},
	}}
	l := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
		fp(2): {Phase: LinkEstablished},
		fp(3): {Phase: LinkWaiting},
	}}
	catalog := &fakeCatalog{
		cards: map[pairing.Fingerprint][]config.AdvertisedAddr{
			fp(3): {{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"}},
		},
		nonPeers: []*localpb.BrokerInfo{
			{Alias: "hostD", Fingerprint: fingerprintBytes(4)},
		},
	}
	tb := newTestBroker(t,
		withPeers(p, l),
		func(d *Deps) {
			d.Catalog = catalog
		},
	)

	resp, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	listPeers := listBrokersPeers(resp.GetBrokers())
	if len(resp.GetBrokers()) != 3 {
		t.Fatalf("brokers = %v, want the two peers and hostD", resp.GetBrokers())
	}

	infos := tb.b.peerInfos()
	if len(infos) != len(listPeers) {
		t.Fatalf("peer infos = %d, ListBrokers peers = %d", len(infos), len(listPeers))
	}
	for i := range listPeers {
		if !proto.Equal(infos[i], listPeers[i]) {
			t.Fatalf("peer %d: peer infos = %v, ListBrokers = %v", i, infos[i], listPeers[i])
		}
	}

	var hostC *localpb.BrokerInfo
	for _, info := range listPeers {
		if info.GetAlias() == "hostC" {
			hostC = info
		}
	}
	if hostC == nil {
		t.Fatalf("ListBrokers peers = %v, want hostC", listPeers)
	}
	wantAddrs := []*localpb.AdvertisedAddress{{Kind: "direct", Addr: "198.51.100.4:17443"}}
	if !proto.Equal(&localpb.BrokerInfo{AdvertisedAddresses: hostC.GetAdvertisedAddresses()},
		&localpb.BrokerInfo{AdvertisedAddresses: wantAddrs}) {
		t.Fatalf("hostC addresses = %v, want the card address %v", hostC.GetAdvertisedAddresses(), wantAddrs)
	}
	if hostC.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTABLE {
		t.Fatalf("hostC status = %v, want CONNECTABLE", hostC.GetStatus())
	}
	for _, info := range infos {
		if proto.Equal(&localpb.BrokerInfo{Fingerprint: info.GetFingerprint()},
			&localpb.BrokerInfo{Fingerprint: fingerprintBytes(4)}) {
			t.Fatalf("peer infos = %v, contains the non-peer hostD", infos)
		}
	}
}

// TestListBrokersWithoutPairing checks that without pairing the card holders
// still list as non-peers.
func TestListBrokersWithoutPairing(t *testing.T) {
	catalog := &fakeCatalog{nonPeers: []*localpb.BrokerInfo{
		{
			Alias:       "hostD",
			Fingerprint: fingerprintBytes(4),
			IsPeer:      true,
			Role:        localpb.PeerRole_PEER_ROLE_DIALER,
		},
	}}
	tb := newTestBroker(t, func(d *Deps) {
		d.Pairing = nil
		d.PeerLinks = nil
		d.Catalog = catalog
	})

	resp, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	if len(resp.GetBrokers()) != 1 {
		t.Fatalf("brokers = %v, want only hostD", resp.GetBrokers())
	}
	got := resp.GetBrokers()[0]
	if got.GetAlias() != "hostD" || got.GetIsPeer() {
		t.Fatalf("broker = %v, want the non-peer hostD", got)
	}
	if got.GetRole() != localpb.PeerRole_PEER_ROLE_UNSPECIFIED {
		t.Fatalf("role = %v, want UNSPECIFIED", got.GetRole())
	}
}

func brokerInfosByAlias(t *testing.T, infos []*localpb.BrokerInfo) map[string]*localpb.BrokerInfo {
	t.Helper()
	out := make(map[string]*localpb.BrokerInfo, len(infos))
	for _, info := range infos {
		out[info.GetAlias()] = info
	}
	return out
}

// TestListBrokersReachability checks that ListBrokers maps each peer's
// reachability record to the local interface, leaves a peer with no record
// unspecified, and clears a non-peer's fields.
func TestListBrokersReachability(t *testing.T) {
	catalogSince := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	reconnectingSince := time.Date(2026, 1, 1, 0, 0, 30, 0, time.UTC)
	unreachableSince := time.Date(2026, 1, 1, 0, 1, 0, 0, time.UTC)

	p := &fakePairing{peers: []pairing.Peer{
		{Fingerprint: fp(2), Alias: "hostB", Role: pairing.RoleDialer},
		{Fingerprint: fp(3), Alias: "hostC", Role: pairing.RoleDialer},
		{Fingerprint: fp(4), Alias: "hostD", Role: pairing.RoleDialer},
		{Fingerprint: fp(5), Alias: "hostE", Role: pairing.RoleDialer},
	}}
	l := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
		fp(2): {Phase: LinkEstablished},
		fp(5): {Phase: LinkBackoff, Failure: FailureRoleMismatch},
	}}
	reach := newFakeReachabilityOps()
	reach.records[fp(2)] = Reachability{State: ReachConnected}
	reach.records[fp(3)] = Reachability{State: ReachReconnecting, Since: reconnectingSince, Reason: "the connection was lost"}
	reach.records[fp(4)] = Reachability{State: ReachUnreachable, Since: unreachableSince, Reason: "none of its addresses could be reached"}
	catalog := &fakeCatalog{nonPeers: []*localpb.BrokerInfo{{
		Alias:             "hostF",
		Fingerprint:       fingerprintBytes(6),
		Reachability:      localpb.PeerReachability_PEER_REACHABILITY_CONNECTED,
		ReachabilitySince: timestamppb.New(catalogSince),
	}}}
	tb := newTestBroker(t, withPeers(p, l), func(d *Deps) {
		d.Reachability = reach
		d.Catalog = catalog
	})

	resp, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	byAlias := brokerInfosByAlias(t, resp.GetBrokers())

	connected := byAlias["hostB"]
	if got := connected.GetReachability(); got != localpb.PeerReachability_PEER_REACHABILITY_CONNECTED {
		t.Fatalf("hostB reachability = %v, want CONNECTED", got)
	}
	if got := connected.GetReachabilitySince(); got != nil {
		t.Fatalf("hostB reachability_since = %v, want unset for a connected peer", got)
	}

	reconnecting := byAlias["hostC"]
	if got := reconnecting.GetReachability(); got != localpb.PeerReachability_PEER_REACHABILITY_RECONNECTING {
		t.Fatalf("hostC reachability = %v, want RECONNECTING", got)
	}
	if got := reconnecting.GetReachabilitySince(); got == nil || !got.AsTime().Equal(reconnectingSince) {
		t.Fatalf("hostC reachability_since = %v, want %v", got, reconnectingSince)
	}

	unreachable := byAlias["hostD"]
	if got := unreachable.GetReachability(); got != localpb.PeerReachability_PEER_REACHABILITY_UNREACHABLE {
		t.Fatalf("hostD reachability = %v, want UNREACHABLE", got)
	}
	if got := unreachable.GetReachabilitySince(); got == nil || !got.AsTime().Equal(unreachableSince) {
		t.Fatalf("hostD reachability_since = %v, want %v", got, unreachableSince)
	}

	noRecord := byAlias["hostE"]
	if got := noRecord.GetReachability(); got != localpb.PeerReachability_PEER_REACHABILITY_UNSPECIFIED {
		t.Fatalf("hostE reachability = %v, want UNSPECIFIED without a record", got)
	}
	if got := noRecord.GetReachabilitySince(); got != nil {
		t.Fatalf("hostE reachability_since = %v, want unset without a record", got)
	}
	wantDetail := "both Brokers consider themselves the dialer for this pair; pair again to fix the roles"
	if got := noRecord.GetStatusDetail(); got != wantDetail {
		t.Fatalf("hostE status_detail = %q, want today's text %q without a record", got, wantDetail)
	}

	nonPeer := byAlias["hostF"]
	if got := nonPeer.GetReachability(); got != localpb.PeerReachability_PEER_REACHABILITY_UNSPECIFIED {
		t.Fatalf("hostF reachability = %v, want it cleared for a non-peer", got)
	}
	if got := nonPeer.GetReachabilitySince(); got != nil {
		t.Fatalf("hostF reachability_since = %v, want it cleared for a non-peer", got)
	}
}

// TestListBrokersReasonFirstDetail checks that a reconnecting or unreachable
// peer's status detail starts with its reachability reason, adds today's texts
// after it, and lists a text equal to the reason once.
func TestListBrokersReasonFirstDetail(t *testing.T) {
	const (
		roleMismatch     = "both Brokers consider themselves the dialer for this pair; pair again to fix the roles"
		relayWrongEnd    = "the endpoint reached through relay relay.example.net:17444 is not the Broker the address names"
		refusedAddresses = "the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted"
	)

	p := &fakePairing{peers: []pairing.Peer{
		{Fingerprint: fp(2), Alias: "hostB", Role: pairing.RoleDialer, AddressListRefused: true},
		{Fingerprint: fp(3), Alias: "hostC", Role: pairing.RoleDialer},
		{Fingerprint: fp(4), Alias: "hostD", Role: pairing.RoleDialer},
		{Fingerprint: fp(5), Alias: "hostE", Role: pairing.RoleDialer, AddressListRefused: true},
		{Fingerprint: fp(6), Alias: "hostF", Role: pairing.RoleDialer},
		{Fingerprint: fp(7), Alias: "hostG", Role: pairing.RoleDialer, AddressListRefused: true},
	}}
	l := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
		fp(2): {Phase: LinkBackoff},
		fp(3): {Phase: LinkBackoff, Failure: FailureRoleMismatch},
		fp(4): {Phase: LinkBackoff, RelayFailure: RelayFailure{
			Reason: RelayFailureWrongEndpoint,
			Relay:  "relay.example.net:17444",
		}},
		fp(5): {Phase: LinkEstablished},
		fp(6): {Phase: LinkBackoff, Failure: FailureRoleMismatch},
		fp(7): {Phase: LinkBackoff, Failure: FailureRoleMismatch},
	}}
	reach := newFakeReachabilityOps()
	reach.records[fp(2)] = Reachability{State: ReachReconnecting, Reason: "the connection was lost"}
	reach.records[fp(3)] = Reachability{State: ReachUnreachable, Reason: roleMismatch}
	reach.records[fp(4)] = Reachability{State: ReachUnreachable, Reason: relayWrongEnd}
	reach.records[fp(5)] = Reachability{State: ReachConnected}
	reach.records[fp(6)] = Reachability{State: ReachReconnecting}
	reach.records[fp(7)] = Reachability{State: ReachUnreachable, Reason: roleMismatch}
	tb := newTestBroker(t, withPeers(p, l), func(d *Deps) { d.Reachability = reach })

	resp, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	byAlias := brokerInfosByAlias(t, resp.GetBrokers())

	cases := []struct {
		alias string
		want  string
	}{
		{"hostB", "the connection was lost; " + refusedAddresses},
		{"hostC", roleMismatch},
		{"hostD", relayWrongEnd},
		{"hostE", refusedAddresses},
		{"hostF", roleMismatch},
		// The reason equals the first of two texts: a joined-string comparison
		// would drop both or repeat the reason, so the dedupe must be per text.
		{"hostG", roleMismatch + "; " + refusedAddresses},
	}
	for _, tc := range cases {
		if got := byAlias[tc.alias].GetStatusDetail(); got != tc.want {
			t.Fatalf("%s status_detail = %q, want %q", tc.alias, got, tc.want)
		}
	}
}

// TestListBrokersBothAcceptorsDetail checks that a FailBothAcceptors report
// leaves the peer unreachable at once with its reason text in status_detail.
func TestListBrokersBothAcceptorsDetail(t *testing.T) {
	const both = "both Brokers consider themselves the acceptor for this pair; pair again to fix the roles"
	peerFP := fp(2)
	p := &fakePairing{peers: []pairing.Peer{
		{Fingerprint: peerFP, Alias: "hostA", Role: pairing.RoleAcceptor},
	}}
	linkEvents := newFakeLinkEvents()
	linkEvents.SetStatus(peerFP, PeerLinkStatus{Phase: LinkBackoff, Failure: FailureBothAcceptors})
	links := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
		peerFP: {Phase: LinkBackoff, Failure: FailureBothAcceptors},
	}}
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	tr := newReachabilityTracker(reachabilityOptions{
		Pairing:      p,
		Link:         linkEvents,
		Clock:        clock,
		Grace:        func() time.Duration { return testReconnectGrace },
		ReconnectMin: func() time.Duration { return testReconnectMin },
	})
	tb := newTestBroker(t, withPeers(p, links), func(d *Deps) { d.Reachability = tr })
	clock.Advance(3 * time.Second)
	linkEvents.Report(peerFP, PeerFailureReport{Failure: FailureBothAcceptors})

	resp, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	info := brokerInfosByAlias(t, resp.GetBrokers())["hostA"]
	if info == nil {
		t.Fatal("hostA is missing from ListBrokers")
	}
	if got := info.GetReachability(); got != localpb.PeerReachability_PEER_REACHABILITY_UNREACHABLE {
		t.Fatalf("hostA reachability = %v, want UNREACHABLE", got)
	}
	if got := info.GetStatusDetail(); got != both {
		t.Fatalf("hostA status_detail = %q, want %q", got, both)
	}
	if info.GetReachabilitySince() == nil {
		t.Fatal("hostA reachability_since is unset")
	}
}

// TestOtherCallsNeverDial checks that only Connect reaches the network, while
// list, disconnect and key creation never dial.
func TestOtherCallsNeverDial(t *testing.T) {
	var dials, connects atomic.Int32
	p := &fakePairing{
		peers: []pairing.Peer{
			{Fingerprint: fp(2), Alias: "hostB", Role: pairing.RoleDialer},
		},
		connectFn: func(context.Context, string, string) (pairing.Peer, string, error) {
			connects.Add(1)
			return pairing.Peer{}, "", nil
		},
		keyFn: func() (string, time.Time, []string, error) {
			return "K7QF-2M9X-HT4C-PWZ3", time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil, nil
		},
	}
	l := &fakePeerLinks{
		status: map[pairing.Fingerprint]PeerLinkStatus{},
		pairDialFn: func(context.Context, string, []pairing.Fingerprint, func(pairing.PairConn) error) error {
			dials.Add(1)
			return nil
		},
	}
	tb := newTestBroker(t, withPeers(p, l))

	if _, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{}); err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	if _, err := tb.client.Disconnect(context.Background(), &localpb.DisconnectRequest{Broker: "hostB"}); err != nil {
		t.Fatalf("Disconnect: %v", err)
	}
	if _, err := tb.client.CreatePairingKey(context.Background(), &localpb.CreatePairingKeyRequest{}); err != nil {
		t.Fatalf("CreatePairingKey: %v", err)
	}

	if got := dials.Load(); got != 0 {
		t.Errorf("PairDial calls = %d, want 0", got)
	}
	if got := connects.Load(); got != 0 {
		t.Errorf("Connect calls = %d, want 0", got)
	}
}

// TestDirectoryListBrokers checks the persistence directory's ListBrokers
// helper: the observed peer list wins for a dialer that holds one, the recorded
// list supplies the addresses otherwise, a peer accepted at pairing has none,
// roles and statuses follow the fallback rule, and link state and reachability
// stay unspecified.
func TestDirectoryListBrokers(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	cfg := &fakeConfig{}
	p := &fakePairing{peers: []pairing.Peer{
		{
			Fingerprint: fp(1), Alias: "dialer", Role: pairing.RoleDialer,
			Candidates: []pairing.Candidate{
				{Source: pairing.SourcePeer, Addr: "observed.example:17443"},
				{Source: pairing.SourceRecorded, Addr: "recorded.example:17443"},
				{Source: pairing.SourcePairing, Addr: "paired.example:17443"},
			},
			Recorded: []string{"recorded.example:17443"},
		},
		{
			Fingerprint: fp(2), Alias: "card", Role: pairing.RoleAcceptor,
			Candidates: []pairing.Candidate{{Source: pairing.SourceRecorded, Addr: "card.example:17443"}},
			Recorded:   []string{"card.example:17443"},
		},
		{
			Fingerprint: fp(3), Alias: "accepted", Role: pairing.RoleAcceptor,
			Candidates: []pairing.Candidate{{Source: pairing.SourcePairing, Addr: "accepted.example:17443"}},
		},
	}}
	infos := directoryListBrokers(p, cfg, now)
	if len(infos) != 3 {
		t.Fatalf("entries = %d, want 3", len(infos))
	}
	for i, want := range []string{"accepted", "card", "dialer"} {
		if infos[i].GetAlias() != want {
			t.Errorf("entry %d alias = %q, want %q", i, infos[i].GetAlias(), want)
		}
		if !infos[i].GetIsPeer() {
			t.Errorf("%s is_peer = false, want true", want)
		}
		if infos[i].GetLinkState() != localpb.LinkState_LINK_STATE_UNSPECIFIED {
			t.Errorf("%s link_state = %v, want unspecified", want, infos[i].GetLinkState())
		}
		if infos[i].GetReachability() != localpb.PeerReachability_PEER_REACHABILITY_UNSPECIFIED {
			t.Errorf("%s reachability = %v, want unspecified", want, infos[i].GetReachability())
		}
		if infos[i].GetLinkPath() != localpb.LinkPath_LINK_PATH_UNSPECIFIED {
			t.Errorf("%s link_path = %v, want unspecified", want, infos[i].GetLinkPath())
		}
	}
	wantAddrs := map[string][]string{
		"dialer":   {"direct observed.example:17443"},
		"card":     {"direct card.example:17443"},
		"accepted": {},
	}
	wantRoles := map[string]localpb.PeerRole{
		"dialer":   localpb.PeerRole_PEER_ROLE_DIALER,
		"card":     localpb.PeerRole_PEER_ROLE_ACCEPTOR,
		"accepted": localpb.PeerRole_PEER_ROLE_ACCEPTOR,
	}
	wantStatus := map[string]localpb.BrokerStatus{
		"dialer":   localpb.BrokerStatus_BROKER_STATUS_CONNECTABLE,
		"card":     localpb.BrokerStatus_BROKER_STATUS_CONNECTABLE,
		"accepted": localpb.BrokerStatus_BROKER_STATUS_NOT_DIRECTLY_REACHABLE,
	}
	for _, info := range infos {
		alias := info.GetAlias()
		var gotAddrs []string
		for _, a := range info.GetAdvertisedAddresses() {
			gotAddrs = append(gotAddrs, a.GetKind()+" "+a.GetAddr())
		}
		if len(gotAddrs) != len(wantAddrs[alias]) {
			t.Errorf("%s addresses = %v, want %v", alias, gotAddrs, wantAddrs[alias])
		} else {
			for i := range gotAddrs {
				if gotAddrs[i] != wantAddrs[alias][i] {
					t.Errorf("%s addresses = %v, want %v", alias, gotAddrs, wantAddrs[alias])
				}
			}
		}
		if info.GetRole() != wantRoles[alias] {
			t.Errorf("%s role = %v, want %v", alias, info.GetRole(), wantRoles[alias])
		}
		if info.GetStatus() != wantStatus[alias] {
			t.Errorf("%s status = %v, want %v", alias, info.GetStatus(), wantStatus[alias])
		}
	}
}

// TestDirectoryListBrokersRelayAddresses checks that a peer's relay address is
// connectable only when the directory's configuration holds an entry for that
// relay.
func TestDirectoryListBrokersRelayAddresses(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	cfg := &fakeConfig{}
	cfg.setRelays([]config.RelayEntry{{Name: "home", Address: "relay.example:443"}})
	otherRelay := "relay://other.example:443/0123456789abcdefghjkmnpqrstvwxyz"
	p := &fakePairing{peers: []pairing.Peer{
		{
			Fingerprint: fp(1), Alias: "listed", Role: pairing.RoleDialer,
			Candidates: []pairing.Candidate{{Source: pairing.SourceRecorded, Addr: testRelayAddr}},
			Recorded:   []string{testRelayAddr},
		},
		{
			Fingerprint: fp(2), Alias: "unlisted", Role: pairing.RoleDialer,
			Candidates: []pairing.Candidate{{Source: pairing.SourceRecorded, Addr: otherRelay}},
			Recorded:   []string{otherRelay},
		},
	}}
	infos := directoryListBrokers(p, cfg, now)
	if len(infos) != 2 {
		t.Fatalf("entries = %d, want 2", len(infos))
	}
	want := map[string]localpb.BrokerStatus{
		"listed":   localpb.BrokerStatus_BROKER_STATUS_CONNECTABLE,
		"unlisted": localpb.BrokerStatus_BROKER_STATUS_NOT_DIRECTLY_REACHABLE,
	}
	for _, info := range infos {
		if info.GetStatus() != want[info.GetAlias()] {
			t.Errorf("%s status = %v, want %v", info.GetAlias(), info.GetStatus(), want[info.GetAlias()])
		}
	}
}
