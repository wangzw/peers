package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver/pairingprompt"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func newBrokerHandlersForTest(t *testing.T, agentID string, h peerstest.Handlers) (*handlers, *peerstest.Server) {
	t.Helper()
	path := peerstest.SocketPath(t)
	srv := peerstest.Start(t, path, h)

	cc, err := grpc.NewClient("unix://"+path, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dialing the fake Local service: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })

	st := &statusStore{}
	st.Update(func(s *Status) {
		s.Phase = PhaseConnected
		s.Client = localpb.NewLocalClient(cc)
		s.AgentID = agentID
	})
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	return &handlers{st: st, log: log}, srv
}

func statusUnavailable() error {
	return status.Error(codes.Unavailable, "connection lost")
}

// TestListBrokers checks the fields the model reads for each Broker: status,
// is_peer, the local role and link state.
func TestListBrokers(t *testing.T) {
	h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{Local: &localpb.LocalBrokerState{}, Brokers: []*localpb.BrokerInfo{
				{
					Alias:       "peer1",
					Fingerprint: []byte{0xab, 0xcd, 0x01},
					AdvertisedAddresses: []*localpb.AdvertisedAddress{
						{Kind: "lan", Addr: "10.0.0.1:17443"},
						{Kind: "wan", Addr: "peer.example:17443"},
					},
					IsPeer:       true,
					Status:       localpb.BrokerStatus_BROKER_STATUS_CONNECTED,
					Role:         localpb.PeerRole_PEER_ROLE_DIALER,
					StatusDetail: "link is healthy",
					LinkState:    localpb.LinkState_LINK_STATE_ESTABLISHED,
				},
				{
					Alias:       "far",
					Fingerprint: []byte{0x02},
					IsPeer:      false,
					Role:        localpb.PeerRole_PEER_ROLE_ACCEPTOR,
					Status:      localpb.BrokerStatus_BROKER_STATUS_NOT_DIRECTLY_REACHABLE,
				},
			}}, nil
		},
	})

	out, err := h.ListBrokers(context.Background(), NoArgs{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	if len(out.Brokers) != 2 {
		t.Fatalf("got %d brokers, want 2", len(out.Brokers))
	}

	peer := out.Brokers[0]
	if peer.Alias != "peer1" {
		t.Errorf("alias = %q, want peer1", peer.Alias)
	}
	if peer.Fingerprint != "abcd01" {
		t.Errorf("fingerprint = %q, want abcd01", peer.Fingerprint)
	}
	if len(peer.Addresses) != 2 || peer.Addresses[0] != (AddressOut{Kind: "lan", Addr: "10.0.0.1:17443"}) {
		t.Errorf("addresses = %+v", peer.Addresses)
	}
	if !peer.IsPeer {
		t.Error("is_peer = false, want true")
	}
	if peer.Status != "connected" {
		t.Errorf("status = %q, want connected", peer.Status)
	}
	if peer.LocalRole != "dialer" {
		t.Errorf("role = %q, want dialer", peer.LocalRole)
	}
	if peer.LinkState != "established" {
		t.Errorf("link_state = %q, want established", peer.LinkState)
	}
	if peer.StatusDetail != "link is healthy" {
		t.Errorf("status_detail = %q", peer.StatusDetail)
	}

	far := out.Brokers[1]
	if far.Status != "not_directly_reachable" {
		t.Errorf("status = %q, want not_directly_reachable", far.Status)
	}
	if far.LocalRole != "" || far.LinkState != "" {
		t.Errorf("non-peer got role %q and link_state %q, want both empty", far.LocalRole, far.LinkState)
	}
	encoded, err := json.Marshal(far)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var fields map[string]any
	if err := json.Unmarshal(encoded, &fields); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, ok := fields["role"]; ok {
		t.Errorf("non-peer JSON contains role: %s", encoded)
	}
	if _, ok := fields["link_state"]; ok {
		t.Errorf("non-peer JSON contains link_state: %s", encoded)
	}
}

// TestListBrokersEphemeral checks that every Broker entry carries the
// ephemeral key: true for a peer that declared itself ephemeral, false for a
// non-ephemeral peer, a non-peer and an answer without the field.
func TestListBrokersEphemeral(t *testing.T) {
	h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{Local: &localpb.LocalBrokerState{}, Brokers: []*localpb.BrokerInfo{
				{Alias: "ephemeral", IsPeer: true, Ephemeral: true},
				{Alias: "durable", IsPeer: true},
				{Alias: "card", IsPeer: false},
				{Alias: "earlier", IsPeer: true},
			}}, nil
		},
	})

	out, err := h.ListBrokers(context.Background(), NoArgs{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	want := []bool{true, false, false, false}
	if len(out.Brokers) != len(want) {
		t.Fatalf("got %d brokers, want %d", len(out.Brokers), len(want))
	}
	for i, b := range out.Brokers {
		if b.Ephemeral != want[i] {
			t.Errorf("%s Ephemeral = %v, want %v", b.Alias, b.Ephemeral, want[i])
		}
		encoded, err := json.Marshal(b)
		if err != nil {
			t.Fatalf("marshal %s: %v", b.Alias, err)
		}
		var fields map[string]any
		if err := json.Unmarshal(encoded, &fields); err != nil {
			t.Fatalf("unmarshal %s: %v", b.Alias, err)
		}
		got, ok := fields["ephemeral"]
		if !ok {
			t.Errorf("%s JSON has no ephemeral key: %s", b.Alias, encoded)
			continue
		}
		if got != want[i] {
			t.Errorf("%s JSON ephemeral = %v, want %v", b.Alias, got, want[i])
		}
	}
}

// TestListBrokersLinkPath checks that link_path and relay_address appear only
// for an established peer link, relay_address only for a relayed one.
func TestListBrokersLinkPath(t *testing.T) {
	h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{Local: &localpb.LocalBrokerState{}, Brokers: []*localpb.BrokerInfo{
				{
					Alias:     "direct",
					IsPeer:    true,
					LinkState: localpb.LinkState_LINK_STATE_ESTABLISHED,
					LinkPath:  localpb.LinkPath_LINK_PATH_DIRECT,
				},
				{
					Alias:        "relayed",
					IsPeer:       true,
					LinkState:    localpb.LinkState_LINK_STATE_ESTABLISHED,
					LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
					RelayAddress: "relay.example.net:17444",
				},
				{
					Alias:        "backoff",
					IsPeer:       true,
					LinkState:    localpb.LinkState_LINK_STATE_BACKOFF,
					RelayAddress: "relay.example.net:17444",
				},
				{
					Alias:        "far",
					IsPeer:       false,
					LinkPath:     localpb.LinkPath_LINK_PATH_DIRECT,
					RelayAddress: "relay.example.net:17444",
				},
			}}, nil
		},
	})

	out, err := h.ListBrokers(context.Background(), NoArgs{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	if len(out.Brokers) != 4 {
		t.Fatalf("got %d brokers, want 4", len(out.Brokers))
	}

	marshalled := func(b BrokerOut) map[string]any {
		t.Helper()
		encoded, err := json.Marshal(b)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		var fields map[string]any
		if err := json.Unmarshal(encoded, &fields); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		return fields
	}
	direct := marshalled(out.Brokers[0])
	if direct["link_path"] != "direct" {
		t.Errorf("direct peer link_path = %v, want direct", direct["link_path"])
	}
	if _, ok := direct["relay_address"]; ok {
		t.Errorf("direct peer JSON contains relay_address: %v", direct)
	}
	relayed := marshalled(out.Brokers[1])
	if relayed["link_path"] != "relayed" || relayed["relay_address"] != "relay.example.net:17444" {
		t.Errorf("relayed peer = %v, want link_path relayed and the relay address", relayed)
	}
	for _, i := range []int{2, 3} {
		fields := marshalled(out.Brokers[i])
		if _, ok := fields["link_path"]; ok {
			t.Errorf("%s JSON contains link_path: %v", out.Brokers[i].Alias, fields)
		}
		if _, ok := fields["relay_address"]; ok {
			t.Errorf("%s JSON contains relay_address: %v", out.Brokers[i].Alias, fields)
		}
	}
}

// TestListBrokersReachability verifies the reachability fields the model reads
// for each peer: the state name and, for reconnecting and unreachable, the
// time the state began in RFC 3339 UTC to the second. A non-peer and a peer
// with no state carry neither field.
func TestListBrokersReachability(t *testing.T) {
	// A fraction and a non-UTC zone must be rendered UTC without the fraction.
	since := time.Date(2026, 12, 5, 10, 30, 15, 987000000, time.FixedZone("UTC+8", 8*60*60))
	h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{Local: &localpb.LocalBrokerState{}, Brokers: []*localpb.BrokerInfo{
				{
					Alias:             "connected",
					IsPeer:            true,
					Reachability:      localpb.PeerReachability_PEER_REACHABILITY_CONNECTED,
					ReachabilitySince: timestamppb.New(since),
				},
				{
					Alias:             "reconnecting",
					IsPeer:            true,
					Reachability:      localpb.PeerReachability_PEER_REACHABILITY_RECONNECTING,
					ReachabilitySince: timestamppb.New(since),
				},
				{
					Alias:             "unreachable",
					IsPeer:            true,
					Reachability:      localpb.PeerReachability_PEER_REACHABILITY_UNREACHABLE,
					ReachabilitySince: timestamppb.New(since),
				},
				{
					Alias:             "non-peer",
					IsPeer:            false,
					Reachability:      localpb.PeerReachability_PEER_REACHABILITY_UNREACHABLE,
					ReachabilitySince: timestamppb.New(since),
				},
				{
					Alias:             "unspecified",
					IsPeer:            true,
					Reachability:      localpb.PeerReachability_PEER_REACHABILITY_UNSPECIFIED,
					ReachabilitySince: timestamppb.New(since),
				},
			}}, nil
		},
	})

	out, err := h.ListBrokers(context.Background(), NoArgs{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	if len(out.Brokers) != 5 {
		t.Fatalf("got %d brokers, want 5", len(out.Brokers))
	}

	marshalled := func(b BrokerOut) map[string]any {
		t.Helper()
		encoded, err := json.Marshal(b)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		var fields map[string]any
		if err := json.Unmarshal(encoded, &fields); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		return fields
	}
	const wantSince = "2026-12-05T02:30:15Z"

	connected := marshalled(out.Brokers[0])
	if connected["reachability"] != "connected" {
		t.Errorf("connected reachability = %v, want connected", connected["reachability"])
	}
	if _, ok := connected["reachability_since"]; ok {
		t.Errorf("connected JSON contains reachability_since: %v", connected)
	}

	for _, tc := range []struct {
		index int
		state string
	}{{1, "reconnecting"}, {2, "unreachable"}} {
		fields := marshalled(out.Brokers[tc.index])
		if fields["reachability"] != tc.state {
			t.Errorf("%s reachability = %v, want %s", out.Brokers[tc.index].Alias, fields["reachability"], tc.state)
		}
		if fields["reachability_since"] != wantSince {
			t.Errorf("%s reachability_since = %v, want %s", out.Brokers[tc.index].Alias, fields["reachability_since"], wantSince)
		}
	}

	for _, i := range []int{3, 4} {
		fields := marshalled(out.Brokers[i])
		if _, ok := fields["reachability"]; ok {
			t.Errorf("%s JSON contains reachability: %v", out.Brokers[i].Alias, fields)
		}
		if _, ok := fields["reachability_since"]; ok {
			t.Errorf("%s JSON contains reachability_since: %v", out.Brokers[i].Alias, fields)
		}
	}
}

// TestListBrokersRelays checks that relays are returned in reply order with
// their state names and details, and every entry carries all four fields.
func TestListBrokersRelays(t *testing.T) {
	h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{
				Local: &localpb.LocalBrokerState{},
				Relays: []*localpb.RelayInfo{
					{Name: "main", Address: "relay.example.net:17444", State: localpb.RelayState_RELAY_STATE_REGISTERED},
					{Name: "backup", Address: "backup.example.net:17444", State: localpb.RelayState_RELAY_STATE_REGISTERING, Detail: "relay unreachable: connection refused"},
					{Name: "old", Address: "old.example.net:17444", State: localpb.RelayState_RELAY_STATE_REGISTRATION_FAILED, Detail: "relay rejected the API key"},
					{Name: "outbound", Address: "out.example.net:17444", State: localpb.RelayState_RELAY_STATE_REGISTRATION_OFF, Detail: "the latest dial through this relay failed: timeout"},
				},
			}, nil
		},
	})

	out, err := h.ListBrokers(context.Background(), NoArgs{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	want := []RelayOut{
		{Name: "main", Address: "relay.example.net:17444", State: "registered"},
		{Name: "backup", Address: "backup.example.net:17444", State: "registering", Detail: "relay unreachable: connection refused"},
		{Name: "old", Address: "old.example.net:17444", State: "registration failed", Detail: "relay rejected the API key"},
		{Name: "outbound", Address: "out.example.net:17444", State: "registration off", Detail: "the latest dial through this relay failed: timeout"},
	}
	if len(out.Relays) != len(want) {
		t.Fatalf("got %d relays, want %d", len(out.Relays), len(want))
	}
	for i := range want {
		if out.Relays[i] != want[i] {
			t.Errorf("relay %d = %+v, want %+v", i, out.Relays[i], want[i])
		}
	}

	encoded, err := json.Marshal(out.Relays[0])
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var fields map[string]any
	if err := json.Unmarshal(encoded, &fields); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !equalStrings(keys(fields), []string{"name", "address", "state", "detail"}) {
		t.Errorf("registered relay JSON properties = %v", keys(fields))
	}
	if detail, ok := fields["detail"]; !ok || detail != "" {
		t.Errorf("registered relay detail = %v (present %v), want an empty detail", detail, ok)
	}
}

// TestListBrokersNoRelays checks that a reply without relays marshals relays as
// an empty array, not null.
func TestListBrokersNoRelays(t *testing.T) {
	h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{Local: &localpb.LocalBrokerState{}}, nil
		},
	})

	out, err := h.ListBrokers(context.Background(), NoArgs{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	encoded, err := json.Marshal(out)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var fields map[string]any
	if err := json.Unmarshal(encoded, &fields); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	relays, ok := fields["relays"].([]any)
	if !ok {
		t.Fatalf("relays = %T (%s), want an empty array", fields["relays"], encoded)
	}
	if len(relays) != 0 {
		t.Errorf("relays = %v, want empty", relays)
	}
}

// TestListBrokersLocalState checks the local field: the answering Broker's own
// offline and degraded state, and an error when a response omits it.
func TestListBrokersLocalState(t *testing.T) {
	const reason = "listen address :17443 is unavailable"
	const fix = "peers-broker config set broker.listen <free address>"
	cases := []struct {
		name    string
		local   *localpb.LocalBrokerState
		want    LocalBrokerOut
		wantErr bool
	}{
		{
			name:  "online",
			local: &localpb.LocalBrokerState{},
			want:  LocalBrokerOut{},
		},
		{
			name:  "offline",
			local: &localpb.LocalBrokerState{Offline: true},
			want:  LocalBrokerOut{Offline: true},
		},
		{
			name: "local only",
			local: &localpb.LocalBrokerState{Degraded: &localpb.DegradedState{
				Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
				Step:   "listen",
				Reason: reason,
				Fix:    fix,
			}},
			want: LocalBrokerOut{Degraded: &DegradedStateOut{
				Level:  "local_only",
				Reason: reason,
				Fix:    fix,
			}},
		},
		{
			name:    "missing local state",
			local:   nil,
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
				ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
					return &localpb.ListBrokersResponse{Local: tc.local}, nil
				},
			})

			out, err := h.ListBrokers(context.Background(), NoArgs{})
			if tc.wantErr {
				const want = "list_brokers failed: the Broker did not report its local state (code: internal)"
				if err == nil {
					t.Fatal("ListBrokers returned no error without local state")
				}
				if err.Error() != want {
					t.Errorf("error = %q, want %q", err, want)
				}
				return
			}
			if err != nil {
				t.Fatalf("ListBrokers: %v", err)
			}
			if out.Local == nil {
				t.Fatal("local is nil, want the answering Broker's state")
			}
			if out.Local.Offline != tc.want.Offline {
				t.Errorf("offline = %v, want %v", out.Local.Offline, tc.want.Offline)
			}
			if tc.want.Degraded == nil {
				if out.Local.Degraded != nil {
					t.Errorf("degraded = %+v, want none", out.Local.Degraded)
				}
			} else if out.Local.Degraded == nil || *out.Local.Degraded != *tc.want.Degraded {
				t.Errorf("degraded = %+v, want %+v", out.Local.Degraded, tc.want.Degraded)
			}
		})
	}
}

// TestListBrokersBeforeRegistration checks that list_brokers reaches the
// Broker before the session has completed registration.
func TestListBrokersBeforeRegistration(t *testing.T) {
	h, srv := newBrokerHandlersForTest(t, "", peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{Local: &localpb.LocalBrokerState{}}, nil
		},
	})

	if _, err := h.ListBrokers(context.Background(), NoArgs{}); err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}

	calls := srv.Calls()
	if len(calls) != 1 || calls[0].Method != "ListBrokers" {
		t.Fatalf("calls = %+v, want one ListBrokers", calls)
	}
}

// TestConnectBrokerSuccess checks that connect_broker forwards the address, key
// and local alias and reports the alias, fingerprint and shown host it got back.
func TestConnectBrokerSuccess(t *testing.T) {
	var got *localpb.ConnectRequest
	h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
		Connect: func(_ context.Context, req *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
			got = req
			return &localpb.ConnectResponse{
				Alias:       "peer",
				Fingerprint: []byte{0xde, 0xad},
				ShownHost:   "peer.example:17443",
			}, nil
		},
	})

	out, err := h.ConnectBroker(context.Background(), ConnectBrokerIn{
		Address: "peer.example:17443",
		Key:     "one-time-key",
	})
	if err != nil {
		t.Fatalf("ConnectBroker: %v", err)
	}

	if got == nil {
		t.Fatal("the Broker received no Connect request")
	}
	if got.GetAddress() != "peer.example:17443" || got.GetKey() != "one-time-key" {
		t.Errorf("request = %+v", got)
	}
	if got.GetAgentId() != "" {
		t.Errorf("agent_id = %q, want empty while unregistered", got.GetAgentId())
	}

	if out.Alias != "peer" || out.Fingerprint != "dead" || out.Host != "peer.example:17443" {
		t.Errorf("output = %+v", out)
	}
}

// TestConnectBrokerReportsLink checks that connect_broker reports the link
// outcome, its path and the detail, and leaves all four out for a Broker of an
// earlier release.
func TestConnectBrokerReportsLink(t *testing.T) {
	cases := []struct {
		name    string
		resp    *localpb.ConnectResponse
		want    map[string]any
		wantOut []string
	}{
		{
			name: "established direct",
			resp: &localpb.ConnectResponse{
				Alias:        "peer",
				Fingerprint:  []byte{0xde, 0xad},
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:     localpb.LinkPath_LINK_PATH_DIRECT,
				RelayAddress: "relay.example.net:17444",
			},
			want: map[string]any{
				"link_outcome": "established",
				"link_path":    "direct",
			},
			wantOut: []string{"relay_address", "status_detail"},
		},
		{
			name: "established relayed",
			resp: &localpb.ConnectResponse{
				Alias:        "peer",
				Fingerprint:  []byte{0xde, 0xad},
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
				RelayAddress: "relay.example.net:17444",
			},
			want: map[string]any{
				"link_outcome":  "established",
				"link_path":     "relayed",
				"relay_address": "relay.example.net:17444",
			},
			wantOut: []string{"status_detail"},
		},
		{
			name: "failed",
			resp: &localpb.ConnectResponse{
				Alias:        "peer",
				Fingerprint:  []byte{0xde, 0xad},
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED,
				StatusDetail: "both Brokers consider themselves the dialer for this pair; pair again to fix the roles",
			},
			want: map[string]any{
				"link_outcome":  "failed",
				"status_detail": "both Brokers consider themselves the dialer for this pair; pair again to fix the roles",
			},
			wantOut: []string{"link_path", "relay_address"},
		},
		{
			name: "not established",
			resp: &localpb.ConnectResponse{
				Alias:        "peer",
				Fingerprint:  []byte{0xde, 0xad},
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED,
				StatusDetail: "relay relay.example.net:17444 cannot join the connection at this time",
			},
			want: map[string]any{
				"link_outcome":  "not_established",
				"status_detail": "relay relay.example.net:17444 cannot join the connection at this time",
			},
			wantOut: []string{"link_path", "relay_address"},
		},
		{
			name: "earlier release",
			resp: &localpb.ConnectResponse{
				Alias:       "peer",
				Fingerprint: []byte{0xde, 0xad},
			},
			want:    map[string]any{},
			wantOut: []string{"link_outcome", "link_path", "relay_address", "status_detail"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
				Connect: func(context.Context, *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
					return tc.resp, nil
				},
			})
			out, err := h.ConnectBroker(context.Background(), ConnectBrokerIn{Address: "a:1", Key: "k"})
			if err != nil {
				t.Fatalf("ConnectBroker: %v", err)
			}
			encoded, err := json.Marshal(out)
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			var got map[string]any
			if err := json.Unmarshal(encoded, &got); err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			for key, want := range tc.want {
				if got[key] != want {
					t.Errorf("%s = %v, want %v", key, got[key], want)
				}
			}
			for _, key := range tc.wantOut {
				if _, ok := got[key]; ok {
					t.Errorf("%s = %v, want it absent", key, got[key])
				}
			}
		})
	}
}

// TestConnectBrokerErrors checks the error text for a taken alias, a denied
// write and a lost connection.
func TestConnectBrokerErrors(t *testing.T) {
	tests := []struct {
		name    string
		rpcErr  error
		wantHas string
	}{
		{
			name: "permission denied",
			rpcErr: peerstest.ErrorStatus(codes.PermissionDenied, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED,
				Message: "no write permission",
			}),
			wantHas: "write permission",
		},
		{
			name:    "lost contact",
			rpcErr:  statusUnavailable(),
			wantHas: "Not connected:",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
				Connect: func(context.Context, *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
					return nil, tc.rpcErr
				},
			})
			_, err := h.ConnectBroker(context.Background(), ConnectBrokerIn{Address: "a:1", Key: "k"})
			if err == nil {
				t.Fatal("ConnectBroker returned no error")
			}
			if !strings.Contains(err.Error(), tc.wantHas) {
				t.Errorf("error = %q, want %q", err, tc.wantHas)
			}
			if tc.name == "lost contact" && !strings.Contains(err.Error(), "The pairing may still have completed") {
				t.Errorf("error = %q, want the pairing-may-have-completed note", err)
			}
		})
	}
}

// TestConnectBrokerDeadline checks that connect_broker bounds its Broker call by
// 50 seconds when no timeout seam is set.
func TestConnectBrokerDeadline(t *testing.T) {
	type observation struct {
		left time.Duration
		set  bool
	}
	seen := make(chan observation, 1)
	h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
		Connect: func(ctx context.Context, _ *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
			deadline, set := ctx.Deadline()
			seen <- observation{left: time.Until(deadline), set: set}
			return &localpb.ConnectResponse{}, nil
		},
	})

	if _, err := h.ConnectBroker(context.Background(), ConnectBrokerIn{Address: "host:17443", Key: "k"}); err != nil {
		t.Fatalf("ConnectBroker: %v", err)
	}

	var got observation
	select {
	case got = <-seen:
	case <-time.After(eventTimeout):
		t.Fatal("the Connect call did not reach the Broker")
	}
	if !got.set {
		t.Fatal("the Connect call carries no deadline")
	}
	if got.left > 50*time.Second || got.left < 49*time.Second {
		t.Errorf("the Connect deadline is %s away when the Broker receives the call, want between 49s and 50s", got.left)
	}
}

// TestConnectBrokerManagementAgentID checks that the management calls carry the
// registered agent id for the audit log.
func TestConnectBrokerManagementAgentID(t *testing.T) {
	var gotConnect *localpb.ConnectRequest
	var gotDisconnect *localpb.DisconnectRequest
	var gotKey *localpb.CreatePairingKeyRequest
	h, _ := newBrokerHandlersForTest(t, "agent-1", peerstest.Handlers{
		Connect: func(_ context.Context, req *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
			gotConnect = req
			return &localpb.ConnectResponse{}, nil
		},
		Disconnect: func(_ context.Context, req *localpb.DisconnectRequest) (*localpb.DisconnectResponse, error) {
			gotDisconnect = req
			return &localpb.DisconnectResponse{}, nil
		},
		CreatePairingKey: func(_ context.Context, req *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
			gotKey = req
			return &localpb.CreatePairingKeyResponse{Key: "k"}, nil
		},
	})

	if _, err := h.ConnectBroker(context.Background(), ConnectBrokerIn{Address: "a:1", Key: "k"}); err != nil {
		t.Fatalf("ConnectBroker: %v", err)
	}
	if _, err := h.DisconnectBroker(context.Background(), DisconnectBrokerIn{Broker: "peer"}); err != nil {
		t.Fatalf("DisconnectBroker: %v", err)
	}
	if _, err := h.CreatePairingKey(context.Background(), CreatePairingKeyIn{}); err != nil {
		t.Fatalf("CreatePairingKey: %v", err)
	}

	if gotConnect.GetAgentId() != "agent-1" {
		t.Errorf("Connect agent_id = %q, want agent-1", gotConnect.GetAgentId())
	}
	if gotDisconnect.GetAgentId() != "agent-1" {
		t.Errorf("Disconnect agent_id = %q, want agent-1", gotDisconnect.GetAgentId())
	}
	if gotKey.GetAgentId() != "agent-1" {
		t.Errorf("CreatePairingKey agent_id = %q, want agent-1", gotKey.GetAgentId())
	}
}

// TestDisconnectBroker checks that disconnect_broker forwards the alias,
// reports the unpaired result and keeps the not-found code.
func TestDisconnectBroker(t *testing.T) {
	var got *localpb.DisconnectRequest
	h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
		Disconnect: func(_ context.Context, req *localpb.DisconnectRequest) (*localpb.DisconnectResponse, error) {
			got = req
			return &localpb.DisconnectResponse{}, nil
		},
	})

	out, err := h.DisconnectBroker(context.Background(), DisconnectBrokerIn{Broker: "peer1"})
	if err != nil {
		t.Fatalf("DisconnectBroker: %v", err)
	}
	if out.Result != "Unpaired peer1; the link is closed." {
		t.Errorf("result = %q", out.Result)
	}
	if got.GetBroker() != "peer1" {
		t.Errorf("request broker = %q, want peer1", got.GetBroker())
	}

	h, _ = newBrokerHandlersForTest(t, "", peerstest.Handlers{
		Disconnect: func(context.Context, *localpb.DisconnectRequest) (*localpb.DisconnectResponse, error) {
			return nil, peerstest.ErrorStatus(codes.NotFound, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
				Message: "no such peer",
			})
		},
	})
	if _, err := h.DisconnectBroker(context.Background(), DisconnectBrokerIn{Broker: "nobody"}); err == nil {
		t.Fatal("DisconnectBroker returned no error")
	} else if !strings.Contains(err.Error(), "(code: not_found)") {
		t.Errorf("error = %q, want (code: not_found)", err)
	} else if !strings.Contains(err.Error(), "list_brokers shows the paired Brokers") {
		t.Errorf("error = %q, want the list_brokers hint", err)
	}
}

// TestCreatePairingKey checks the key, expiry, shown addresses, note and
// connect prompt of a create_pairing_key result.
func TestCreatePairingKey(t *testing.T) {
	expires := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
		CreatePairingKey: func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
			return &localpb.CreatePairingKeyResponse{
				Key:            "key-123",
				ExpiresAt:      timestamppb.New(expires),
				ShownAddresses: []string{"host.example:17443", "10.0.0.5:17443"},
			}, nil
		},
	})

	out, err := h.CreatePairingKey(context.Background(), CreatePairingKeyIn{})
	if err != nil {
		t.Fatalf("CreatePairingKey: %v", err)
	}
	if out.Key != "key-123" {
		t.Errorf("key = %q", out.Key)
	}
	if out.ExpiresAt != "2026-01-02T03:04:05Z" {
		t.Errorf("expires_at = %q, want 2026-01-02T03:04:05Z", out.ExpiresAt)
	}
	if len(out.Addresses) != 2 {
		t.Fatalf("addresses = %v, want two", out.Addresses)
	}
	for _, addr := range out.Addresses {
		if strings.Contains(out.Key, addr) {
			t.Errorf("key %q contains address %q", out.Key, addr)
		}
	}
	const wantNote = "Show the key and the connect prompt to the user only, and never send either through send_message, Claude Code's built-in session messaging or any other agent-to-agent channel."
	if out.Note != wantNote {
		t.Errorf("note = %q, want %q", out.Note, wantNote)
	}
	if want := pairingprompt.ConnectPrompt(out.Addresses, out.Key); out.ConnectPrompt != want {
		t.Errorf("connect_prompt = %q, want the generator output %q", out.ConnectPrompt, want)
	}
	if !strings.Contains(out.ConnectPrompt, out.Key) {
		t.Errorf("connect_prompt = %q, want it to name the key %q", out.ConnectPrompt, out.Key)
	}
	for _, addr := range out.Addresses {
		if !strings.Contains(out.ConnectPrompt, addr) {
			t.Errorf("connect_prompt = %q, want it to name address %q", out.ConnectPrompt, addr)
		}
	}
}

// TestCreatePairingKeyNoAddress checks the note and empty connect prompt when
// the Broker has no address to show.
func TestCreatePairingKeyNoAddress(t *testing.T) {
	h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
		CreatePairingKey: func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
			return &localpb.CreatePairingKeyResponse{Key: "key-123"}, nil
		},
	})

	out, err := h.CreatePairingKey(context.Background(), CreatePairingKeyIn{})
	if err != nil {
		t.Fatalf("CreatePairingKey: %v", err)
	}
	const wantNote = "This Broker has no address to show; tell the other side this host's address yourself. Show the key to the user only, and never send it through send_message, Claude Code's built-in session messaging or any other agent-to-agent channel."
	if out.Note != wantNote {
		t.Errorf("note = %q, want %q", out.Note, wantNote)
	}
	if out.ConnectPrompt != "" {
		t.Errorf("connect_prompt = %q, want none without an address", out.ConnectPrompt)
	}
}

// TestCreatePairingKeyNotListening checks the error and hint when the Broker
// does not listen.
func TestCreatePairingKeyNotListening(t *testing.T) {
	h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
		CreatePairingKey: func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
			return nil, peerstest.ErrorStatus(codes.InvalidArgument, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
				Message: "this Broker does not listen",
			})
		},
	})

	_, err := h.CreatePairingKey(context.Background(), CreatePairingKeyIn{})
	if err == nil {
		t.Fatal("CreatePairingKey returned no error")
	}
	const wantNote = "Ask the user to get a pairing key from the other host's user, then connect with connect_broker. Do not ask another agent for a pairing key, and pass it only through the user, never through send_message, Claude Code's built-in session messaging or any other agent-to-agent channel."
	if !strings.Contains(err.Error(), wantNote) {
		t.Errorf("error = %q, want %q", err, wantNote)
	}
	if !strings.Contains(err.Error(), "(code: invalid_argument)") {
		t.Errorf("error = %q, want (code: invalid_argument)", err)
	}
}

// TestCreatePairingKeyExpiresIn checks that expires_in reaches the Broker only
// when given, that a malformed value is refused before any call, and that a
// Broker of an earlier release is named in the note after the key is returned.
func TestCreatePairingKeyExpiresIn(t *testing.T) {
	expires := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	reply := func(lifetime *durationpb.Duration) *localpb.CreatePairingKeyResponse {
		return &localpb.CreatePairingKeyResponse{
			Key:            "key-123",
			ExpiresAt:      timestamppb.New(expires),
			ShownAddresses: []string{"host.example:17443"},
			Lifetime:       lifetime,
		}
	}

	t.Run("omitted and empty leave the field unset", func(t *testing.T) {
		var got *localpb.CreatePairingKeyRequest
		h, _ := newBrokerHandlersForTest(t, "agent-1", peerstest.Handlers{
			CreatePairingKey: func(_ context.Context, req *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
				got = req
				return reply(durationpb.New(localpb.DefaultPairingKeyLifetime)), nil
			},
		})
		for _, in := range []CreatePairingKeyIn{{}, {ExpiresIn: ""}} {
			out, err := h.CreatePairingKey(context.Background(), in)
			if err != nil {
				t.Fatalf("CreatePairingKey(%+v): %v", in, err)
			}
			if got.GetLifetime() != nil {
				t.Errorf("request lifetime = %v, want unset", got.GetLifetime())
			}
			if strings.Contains(out.Note, "earlier release") {
				t.Errorf("note = %q, want no earlier-release prefix", out.Note)
			}
		}
	})

	t.Run("a default validity is not an older Broker", func(t *testing.T) {
		h, _ := newBrokerHandlersForTest(t, "agent-1", peerstest.Handlers{
			CreatePairingKey: func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
				return reply(nil), nil
			},
		})
		for _, in := range []CreatePairingKeyIn{{ExpiresIn: "10m"}, {}} {
			out, err := h.CreatePairingKey(context.Background(), in)
			if err != nil {
				t.Fatalf("CreatePairingKey(%+v): %v", in, err)
			}
			if strings.Contains(out.Note, "earlier release") {
				t.Errorf("CreatePairingKey(%+v) note = %q, want no earlier-release prefix", in, out.Note)
			}
		}
	})

	t.Run("2h reaches the Broker", func(t *testing.T) {
		var got *localpb.CreatePairingKeyRequest
		h, _ := newBrokerHandlersForTest(t, "agent-1", peerstest.Handlers{
			CreatePairingKey: func(_ context.Context, req *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
				got = req
				return reply(durationpb.New(2 * time.Hour)), nil
			},
		})
		out, err := h.CreatePairingKey(context.Background(), CreatePairingKeyIn{ExpiresIn: "2h"})
		if err != nil {
			t.Fatalf("CreatePairingKey: %v", err)
		}
		if got.GetLifetime() == nil || got.GetLifetime().AsDuration() != 2*time.Hour {
			t.Errorf("request lifetime = %v, want 2h", got.GetLifetime())
		}
		if strings.Contains(out.Note, "earlier release") {
			t.Errorf("note = %q, want no earlier-release prefix", out.Note)
		}
	})

	for _, value := range []string{"-1m", "0s", "24h1s", "abc"} {
		t.Run("refused "+value, func(t *testing.T) {
			h, srv := newBrokerHandlersForTest(t, "agent-1", peerstest.Handlers{})
			_, err := h.CreatePairingKey(context.Background(), CreatePairingKeyIn{ExpiresIn: value})
			if err == nil {
				t.Fatal("CreatePairingKey accepted a malformed expires_in")
			}
			want := fmt.Sprintf("create_pairing_key failed: invalid expires_in %q: want %s (code: invalid_argument)",
				value, localpb.PairingKeyLifetimeRule)
			if err.Error() != want {
				t.Errorf("error = %q, want %q", err.Error(), want)
			}
			for _, call := range srv.Calls() {
				if call.Method == "CreatePairingKey" {
					t.Errorf("a refused expires_in still called the Broker")
				}
			}
		})
	}

	t.Run("an older Broker is named in the note", func(t *testing.T) {
		h, _ := newBrokerHandlersForTest(t, "agent-1", peerstest.Handlers{
			CreatePairingKey: func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
				return reply(nil), nil
			},
		})
		out, err := h.CreatePairingKey(context.Background(), CreatePairingKeyIn{ExpiresIn: "2h"})
		if err != nil {
			t.Fatalf("CreatePairingKey: %v", err)
		}
		want := "The Broker runs an earlier release and ignored expires_in, so the key expires at " +
			expires.UTC().Format(time.RFC3339) +
			"; restarting the Broker with this peers version lets a key stay valid for the chosen time. " +
			textPairingShare
		if out.Note != want {
			t.Errorf("note = %q, want %q", out.Note, want)
		}
	})
}

// TestBrokerToolCallTimeouts checks that the broker tools return a tool error
// instead of waiting for a Broker that never answers.
func TestBrokerToolCallTimeouts(t *testing.T) {
	t.Parallel()

	blocked := func(ctx context.Context) error {
		<-ctx.Done()
		return status.Error(codes.DeadlineExceeded, "the Broker did not answer")
	}

	t.Run("list_brokers", func(t *testing.T) {
		t.Parallel()
		h, _ := newBrokerHandlersForTest(t, "agent-1", peerstest.Handlers{
			ListBrokers: func(ctx context.Context, _ *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
				return nil, blocked(ctx)
			},
		})
		h.rpcTimeout = handlerTimeoutSeam

		elapsed, err := waitBoundedCall(t, "ListBrokers", func() error {
			_, err := h.ListBrokers(context.Background(), NoArgs{})
			return err
		})
		checkBoundedError(t, "ListBrokers", err, elapsed, "list_brokers failed", "(code: internal)")
	})

	t.Run("disconnect_broker", func(t *testing.T) {
		t.Parallel()
		h, _ := newBrokerHandlersForTest(t, "agent-1", peerstest.Handlers{
			Disconnect: func(ctx context.Context, _ *localpb.DisconnectRequest) (*localpb.DisconnectResponse, error) {
				return nil, blocked(ctx)
			},
		})
		h.rpcTimeout = handlerTimeoutSeam

		elapsed, err := waitBoundedCall(t, "DisconnectBroker", func() error {
			_, err := h.DisconnectBroker(context.Background(), DisconnectBrokerIn{Broker: "peer1"})
			return err
		})
		checkBoundedError(t, "DisconnectBroker", err, elapsed, "disconnect_broker failed", "(code: internal)")
	})

	t.Run("create_pairing_key", func(t *testing.T) {
		t.Parallel()
		h, _ := newBrokerHandlersForTest(t, "agent-1", peerstest.Handlers{
			CreatePairingKey: func(ctx context.Context, _ *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
				return nil, blocked(ctx)
			},
		})
		h.rpcTimeout = handlerTimeoutSeam

		elapsed, err := waitBoundedCall(t, "CreatePairingKey", func() error {
			_, err := h.CreatePairingKey(context.Background(), CreatePairingKeyIn{})
			return err
		})
		checkBoundedError(t, "CreatePairingKey", err, elapsed, "create_pairing_key failed", "(code: internal)")
	})

	t.Run("connect_broker", func(t *testing.T) {
		t.Parallel()
		h, _ := newBrokerHandlersForTest(t, "agent-1", peerstest.Handlers{
			Connect: func(ctx context.Context, _ *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
				return nil, blocked(ctx)
			},
		})
		h.connectTimeout = handlerTimeoutSeam

		elapsed, err := waitBoundedCall(t, "ConnectBroker", func() error {
			_, err := h.ConnectBroker(context.Background(), ConnectBrokerIn{Address: "host:17443", Key: "k"})
			return err
		})
		checkBoundedError(t, "ConnectBroker", err, elapsed, "Not connected", "(code: internal)")
	})
}

// TestCreatePairingKeyEmbeddedRelaySentence checks that an embedded Broker's
// invalid_argument refusal appends the base hint and then the --relay sentence,
// and that a refusal of another code and a success keep their text.
func TestCreatePairingKeyEmbeddedRelaySentence(t *testing.T) {
	const description = "this embedded Broker holds no relay registration, so the other Broker cannot reach it"

	for _, tc := range []struct {
		name     string
		embedded bool
	}{
		{"embedded", true},
		{"not embedded", false},
	} {
		t.Run(tc.name+" refusal", func(t *testing.T) {
			h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
				CreatePairingKey: func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
					return nil, peerstest.ErrorStatus(codes.InvalidArgument, &localpb.ErrorDetail{
						Code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
						Message: description,
					})
				},
			})
			h.embedded = tc.embedded

			_, err := h.CreatePairingKey(context.Background(), CreatePairingKeyIn{})
			if err == nil {
				t.Fatal("CreatePairingKey returned no error")
			}
			text := err.Error()
			atDescription := strings.Index(text, description)
			atHint := strings.Index(text, textPairingNotListen)
			atRelay := strings.Index(text, textPairingRelayEmbedded)
			if atDescription < 0 || atHint < 0 {
				t.Fatalf("error = %q, want the description and the base hint", text)
			}
			if atHint < atDescription {
				t.Fatalf("error = %q, want the base hint after the description", text)
			}
			if !tc.embedded {
				if atRelay >= 0 {
					t.Fatalf("error = %q, want no --relay sentence without an embedded Broker", text)
				}
				return
			}
			if atRelay < atHint {
				t.Fatalf("error = %q, want the --relay sentence after the base hint", text)
			}
			if want := textPairingNotListen + " " + textPairingRelayEmbedded; !strings.HasSuffix(text, want) {
				t.Fatalf("error = %q, want it to end with %q", text, want)
			}
			if strings.Contains(text, "..") {
				t.Fatalf("error = %q, must not contain a doubled period", text)
			}
			if !strings.Contains(err.Error(), "(code: invalid_argument)") {
				t.Fatalf("error = %q, want code invalid_argument", text)
			}
		})
	}

	for _, embedded := range []bool{false, true} {
		h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
			CreatePairingKey: func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
				return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
					Code:    localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED,
					Message: "the Broker is degraded",
				})
			},
		})
		h.embedded = embedded
		_, err := h.CreatePairingKey(context.Background(), CreatePairingKeyIn{})
		if err == nil || strings.Contains(err.Error(), textPairingRelayEmbedded) {
			t.Fatalf("embedded=%v degraded refusal = %v, want no --relay sentence", embedded, err)
		}
	}

	for _, embedded := range []bool{false, true} {
		h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
			CreatePairingKey: func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
				return &localpb.CreatePairingKeyResponse{Key: "k", ShownAddresses: []string{"host:443"}}, nil
			},
		})
		h.embedded = embedded
		out, err := h.CreatePairingKey(context.Background(), CreatePairingKeyIn{})
		if err != nil {
			t.Fatalf("embedded=%v CreatePairingKey: %v", embedded, err)
		}
		if strings.Contains(out.Note, textPairingRelayEmbedded) {
			t.Fatalf("embedded=%v success note = %q, want no --relay sentence", embedded, out.Note)
		}
	}
}

// TestResultBuildersMatchToolResults checks that the exported result builders
// give the same result the tool handlers return for the same reply, so the
// terminal documents and the tool results share one shape.
func TestResultBuildersMatchToolResults(t *testing.T) {
	expires := time.Date(2026, 11, 18, 10, 15, 0, 0, time.UTC)
	brokerInfo := &localpb.BrokerInfo{
		Alias:               "peer1",
		Fingerprint:         []byte{0xab, 0xcd},
		AdvertisedAddresses: []*localpb.AdvertisedAddress{{Kind: "direct", Addr: "peer.example:17443"}},
		IsPeer:              true,
		Status:              localpb.BrokerStatus_BROKER_STATUS_CONNECTED,
		Role:                localpb.PeerRole_PEER_ROLE_DIALER,
		LinkState:           localpb.LinkState_LINK_STATE_ESTABLISHED,
		LinkPath:            localpb.LinkPath_LINK_PATH_RELAYED,
		RelayAddress:        "relay.example:443",
		Reachability:        localpb.PeerReachability_PEER_REACHABILITY_RECONNECTING,
		ReachabilitySince:   timestamppb.New(expires),
		StatusDetail:        "detail",
	}
	connectResp := &localpb.ConnectResponse{
		Alias:        "peer1",
		Fingerprint:  []byte{0xab, 0xcd},
		ShownHost:    "peer",
		LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
		LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
		RelayAddress: "relay.example:443",
		StatusDetail: "detail",
	}
	keyResp := &localpb.CreatePairingKeyResponse{
		Key:            "one-time-key",
		ExpiresAt:      timestamppb.New(expires),
		ShownAddresses: []string{"hostA:17443"},
	}

	h, _ := newBrokerHandlersForTest(t, "", peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{Local: &localpb.LocalBrokerState{}, Brokers: []*localpb.BrokerInfo{brokerInfo}}, nil
		},
		Connect: func(context.Context, *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
			return connectResp, nil
		},
		CreatePairingKey: func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
			return keyResp, nil
		},
	})

	assertEqualJSON := func(t *testing.T, name string, got, want any) {
		t.Helper()
		gotJSON, err := json.Marshal(got)
		if err != nil {
			t.Fatalf("%s: marshal got: %v", name, err)
		}
		wantJSON, err := json.Marshal(want)
		if err != nil {
			t.Fatalf("%s: marshal want: %v", name, err)
		}
		if string(gotJSON) != string(wantJSON) {
			t.Errorf("%s = %s, want %s", name, gotJSON, wantJSON)
		}
	}

	list, err := h.ListBrokers(context.Background(), NoArgs{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	if len(list.Brokers) != 1 {
		t.Fatalf("ListBrokers returned %d Brokers, want 1", len(list.Brokers))
	}
	assertEqualJSON(t, "broker list entry", list.Brokers[0], BrokerOutOf(brokerInfo))

	connect, err := h.ConnectBroker(context.Background(), ConnectBrokerIn{Address: "peer.example:17443", Key: "k"})
	if err != nil {
		t.Fatalf("ConnectBroker: %v", err)
	}
	assertEqualJSON(t, "connect_broker result", connect, ConnectBrokerOutOf(connectResp))

	key, err := h.CreatePairingKey(context.Background(), CreatePairingKeyIn{})
	if err != nil {
		t.Fatalf("CreatePairingKey: %v", err)
	}
	built := PairingKeyOutOf(keyResp)
	if built.Note != "" {
		t.Errorf("PairingKeyOutOf note = %q, want empty", built.Note)
	}
	key.Note = ""
	assertEqualJSON(t, "create_pairing_key result", key, built)
}

// TestListBrokersActsForCallRegistration checks that list_brokers reads through
// the registration the calling tool carries, not the process's other one.
func TestListBrokersActsForCallRegistration(t *testing.T) {
	caller, _ := newBrokerHandlersForTest(t, "agent-1", peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{
				Local:   &localpb.LocalBrokerState{},
				Brokers: []*localpb.BrokerInfo{{Alias: "caller"}},
			}, nil
		},
	})
	fallback, _ := newBrokerHandlersForTest(t, "agent-2", peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{
				Local:   &localpb.LocalBrokerState{},
				Brokers: []*localpb.BrokerInfo{{Alias: "fallback"}},
			}, nil
		},
	})

	out, err := fallback.ListBrokers(callRegistration(caller.st.Get()), NoArgs{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	if len(out.Brokers) != 1 || out.Brokers[0].Alias != "caller" {
		t.Fatalf("list_brokers read %+v, want the caller's registration", out.Brokers)
	}
}

// connectRedialLocal stands in for the Local client in the connect_broker form
// tests: it answers Connect and Redial and records which of them was called.
type connectRedialLocal struct {
	localpb.LocalClient
	connectCalls []*localpb.ConnectRequest
	redialCalls  []*localpb.RedialRequest
	connectResp  *localpb.ConnectResponse
	connectErr   error
	redialResp   *localpb.RedialResponse
	redialErr    error
	redialFn     func(context.Context) (*localpb.RedialResponse, error)
}

func (c *connectRedialLocal) Connect(_ context.Context, in *localpb.ConnectRequest, _ ...grpc.CallOption) (*localpb.ConnectResponse, error) {
	c.connectCalls = append(c.connectCalls, in)
	return c.connectResp, c.connectErr
}

func (c *connectRedialLocal) Redial(ctx context.Context, in *localpb.RedialRequest, _ ...grpc.CallOption) (*localpb.RedialResponse, error) {
	c.redialCalls = append(c.redialCalls, in)
	if c.redialFn != nil {
		return c.redialFn(ctx)
	}
	return c.redialResp, c.redialErr
}

func newBrokerClientHandlers(client localpb.LocalClient, agentID string) *handlers {
	return newHandlers(Status{Phase: PhaseConnected, Client: client, AgentID: agentID})
}

// TestConnectBrokerForms checks that connect_broker accepts address with key as
// the pairing form and broker alone as the peer form, and refuses every other
// combination with invalid_argument before making any call.
func TestConnectBrokerForms(t *testing.T) {
	connectResp := &localpb.ConnectResponse{
		Alias:       "peer",
		Fingerprint: []byte{0xde, 0xad},
		ShownHost:   "peer.example:17443",
	}
	redialResp := &localpb.RedialResponse{
		Alias:       "peer",
		Fingerprint: []byte{0xde, 0xad},
		Role:        localpb.PeerRole_PEER_ROLE_ACCEPTOR,
	}

	t.Run("address with key calls Connect only", func(t *testing.T) {
		client := &connectRedialLocal{connectResp: connectResp}
		h := newBrokerClientHandlers(client, "agent-1")

		out, err := h.ConnectBroker(context.Background(), ConnectBrokerIn{Address: "a:1", Key: "k"})
		if err != nil {
			t.Fatalf("ConnectBroker: %v", err)
		}
		if len(client.connectCalls) != 1 || len(client.redialCalls) != 0 {
			t.Fatalf("calls: Connect %d, Redial %d, want 1 and 0", len(client.connectCalls), len(client.redialCalls))
		}
		if got := client.connectCalls[0]; got.GetAddress() != "a:1" || got.GetKey() != "k" || got.GetAgentId() != "agent-1" {
			t.Errorf("Connect request = %+v, want address a:1, key k, agent agent-1", got)
		}
		if out != ConnectBrokerOutOf(connectResp) {
			t.Errorf("result = %+v, want %+v", out, ConnectBrokerOutOf(connectResp))
		}
	})

	t.Run("broker alone calls Redial only", func(t *testing.T) {
		client := &connectRedialLocal{redialResp: redialResp}
		h := newBrokerClientHandlers(client, "agent-1")

		out, err := h.ConnectBroker(context.Background(), ConnectBrokerIn{Broker: "hostB"})
		if err != nil {
			t.Fatalf("ConnectBroker: %v", err)
		}
		if len(client.redialCalls) != 1 || len(client.connectCalls) != 0 {
			t.Fatalf("calls: Redial %d, Connect %d, want 1 and 0", len(client.redialCalls), len(client.connectCalls))
		}
		if got := client.redialCalls[0]; got.GetBroker() != "hostB" || got.GetAgentId() != "agent-1" {
			t.Errorf("Redial request = %+v, want broker hostB, agent agent-1", got)
		}
		if out != RedialBrokerOutOf(redialResp) {
			t.Errorf("result = %+v, want %+v", out, RedialBrokerOutOf(redialResp))
		}
		if out.Host != "" {
			t.Errorf("peer form result Host = %q, want empty", out.Host)
		}
	})

	t.Run("other combinations are invalid_argument", func(t *testing.T) {
		const want = "Not connected: connect_broker takes either address with key, to pair, or broker alone, to reach a paired peer (code: invalid_argument)"
		cases := []struct {
			name string
			in   ConnectBrokerIn
		}{
			{"address alone", ConnectBrokerIn{Address: "a:1"}},
			{"key alone", ConnectBrokerIn{Key: "k"}},
			{"broker and key", ConnectBrokerIn{Broker: "hostB", Key: "k"}},
			{"broker and address", ConnectBrokerIn{Broker: "hostB", Address: "a:1"}},
			{"all three", ConnectBrokerIn{Broker: "hostB", Address: "a:1", Key: "k"}},
			{"none", ConnectBrokerIn{}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				client := &connectRedialLocal{}
				h := newBrokerClientHandlers(client, "")

				_, err := h.ConnectBroker(context.Background(), tc.in)
				if err == nil || err.Error() != want {
					t.Fatalf("ConnectBroker error = %v, want %q", err, want)
				}
				if len(client.connectCalls) != 0 || len(client.redialCalls) != 0 {
					t.Fatalf("calls: Connect %d, Redial %d, want none", len(client.connectCalls), len(client.redialCalls))
				}
			})
		}
	})
}

// TestConnectBrokerPeerOutcomes checks that the peer form maps each Redial
// outcome to the connect_broker result members, without shown_host or role.
func TestConnectBrokerPeerOutcomes(t *testing.T) {
	cases := []struct {
		name    string
		resp    *localpb.RedialResponse
		want    map[string]any
		wantOut []string
	}{
		{
			name: "established direct",
			resp: &localpb.RedialResponse{
				Alias:       "peer",
				Fingerprint: []byte{0xde, 0xad},
				LinkOutcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:    localpb.LinkPath_LINK_PATH_DIRECT,
				Role:        localpb.PeerRole_PEER_ROLE_DIALER,
			},
			want: map[string]any{
				"alias":        "peer",
				"fingerprint":  "dead",
				"link_outcome": "established",
				"link_path":    "direct",
			},
			wantOut: []string{"shown_host", "role", "relay_address", "status_detail"},
		},
		{
			name: "established relayed",
			resp: &localpb.RedialResponse{
				Alias:        "peer",
				Fingerprint:  []byte{0xde, 0xad},
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
				RelayAddress: "relay.example.net:17444",
				Role:         localpb.PeerRole_PEER_ROLE_ACCEPTOR,
			},
			want: map[string]any{
				"link_outcome":  "established",
				"link_path":     "relayed",
				"relay_address": "relay.example.net:17444",
			},
			wantOut: []string{"shown_host", "role", "status_detail"},
		},
		{
			name: "failed",
			resp: &localpb.RedialResponse{
				Alias:        "peer",
				Fingerprint:  []byte{0xde, 0xad},
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED,
				StatusDetail: "both Brokers consider themselves the acceptor for this pair; pair again to fix the roles",
			},
			want: map[string]any{
				"link_outcome":  "failed",
				"status_detail": "both Brokers consider themselves the acceptor for this pair; pair again to fix the roles",
			},
			wantOut: []string{"shown_host", "role", "link_path", "relay_address"},
		},
		{
			name: "not established",
			resp: &localpb.RedialResponse{
				Alias:        "peer",
				Fingerprint:  []byte{0xde, 0xad},
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED,
				StatusDetail: "none of its addresses could be reached",
				Role:         localpb.PeerRole_PEER_ROLE_ACCEPTOR,
			},
			want: map[string]any{
				"link_outcome":  "not_established",
				"status_detail": "none of its addresses could be reached",
			},
			wantOut: []string{"shown_host", "role", "link_path", "relay_address"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &connectRedialLocal{redialResp: tc.resp}
			h := newBrokerClientHandlers(client, "")
			out, err := h.ConnectBroker(context.Background(), ConnectBrokerIn{Broker: "hostB"})
			if err != nil {
				t.Fatalf("ConnectBroker: %v", err)
			}
			encoded, err := json.Marshal(out)
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			var got map[string]any
			if err := json.Unmarshal(encoded, &got); err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			for key, want := range tc.want {
				if got[key] != want {
					t.Errorf("%s = %v, want %v", key, got[key], want)
				}
			}
			for _, key := range tc.wantOut {
				if _, ok := got[key]; ok {
					t.Errorf("%s = %v, want it absent", key, got[key])
				}
			}
		})
	}
}

// TestConnectBrokerPeerErrors checks that peer-form Broker errors keep their
// code names, permission denials carry the write hint, and lost contact gives
// the peer form's text.
func TestConnectBrokerPeerErrors(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "not found",
			err: detailStatus(codes.NotFound, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
				Message: `no peer Broker has the alias or fingerprint "nosuchpeer"`,
			}),
			want: `Not connected: no peer Broker has the alias or fingerprint "nosuchpeer" (code: not_found)`,
		},
		{
			name: "ambiguous",
			err: detailStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_AMBIGUOUS,
				Message: `"dup" names several Brokers: dup (0303), dup (0404)`,
			}),
			want: `Not connected: "dup" names several Brokers: dup (0303), dup (0404) (code: ambiguous)`,
		},
		{
			name: "peer unreachable",
			err: detailStatus(codes.Unavailable, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE,
				Message: "no address of hostB is known to this Broker; the link returns when hostB connects to it",
			}),
			want: "Not connected: no address of hostB is known to this Broker; the link returns when hostB connects to it (code: peer_unreachable)",
		},
		{
			name: "permission denied",
			err: detailStatus(codes.PermissionDenied, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED,
				Message: "permission denied: account alice cannot write the Broker configuration file /etc/peers/config.yaml",
			}),
			want: "Not connected: permission denied: account alice cannot write the Broker configuration file /etc/peers/config.yaml (code: permission_denied). The calling account needs write permission on the Broker's config file.",
		},
		{
			name: "lost contact",
			err:  statusUnavailable(),
			want: "Not connected: " + textConnectPeerLost + " (code: internal)",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &connectRedialLocal{redialErr: tc.err}
			h := newBrokerClientHandlers(client, "")
			_, err := h.ConnectBroker(context.Background(), ConnectBrokerIn{Broker: "hostB"})
			if err == nil || err.Error() != tc.want {
				t.Fatalf("ConnectBroker error = %v, want %q", err, tc.want)
			}
		})
	}
}

// TestConnectBrokerPeerDeadline checks that the peer form bounds its Broker
// call by 50 seconds as the pairing form does.
func TestConnectBrokerPeerDeadline(t *testing.T) {
	type observation struct {
		left time.Duration
		set  bool
	}
	seen := make(chan observation, 1)
	client := &connectRedialLocal{redialFn: func(ctx context.Context) (*localpb.RedialResponse, error) {
		deadline, set := ctx.Deadline()
		seen <- observation{left: time.Until(deadline), set: set}
		return &localpb.RedialResponse{}, nil
	}}
	h := newBrokerClientHandlers(client, "")

	if _, err := h.ConnectBroker(context.Background(), ConnectBrokerIn{Broker: "hostB"}); err != nil {
		t.Fatalf("ConnectBroker: %v", err)
	}
	var got observation
	select {
	case got = <-seen:
	case <-time.After(eventTimeout):
		t.Fatal("the Redial call did not reach the Broker")
	}
	if !got.set {
		t.Fatal("the Redial call carries no deadline")
	}
	if got.left > 50*time.Second || got.left < 49*time.Second {
		t.Errorf("the Redial deadline is %s away when the Broker receives the call, want between 49s and 50s", got.left)
	}
}
