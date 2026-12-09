package broker

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// fakeRelayStates is a RelayStates returning a fixed list and counting calls.
type fakeRelayStates struct {
	states []relayclient.Status
	calls  int
}

func (f *fakeRelayStates) States() []relayclient.Status {
	f.calls++
	return f.states
}

var _ RelayStates = (*fakeRelayStates)(nil)

func assertRelays(t *testing.T, got []*localpb.RelayInfo, want []relayclient.Status) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("relays = %v, want %d entries", got, len(want))
	}
	states := map[relayclient.State]localpb.RelayState{
		relayclient.Registered:         localpb.RelayState_RELAY_STATE_REGISTERED,
		relayclient.Registering:        localpb.RelayState_RELAY_STATE_REGISTERING,
		relayclient.RegistrationFailed: localpb.RelayState_RELAY_STATE_REGISTRATION_FAILED,
		relayclient.RegistrationOff:    localpb.RelayState_RELAY_STATE_REGISTRATION_OFF,
	}
	for i, w := range want {
		e := got[i]
		if e.GetName() != w.Name || e.GetAddress() != w.Address || e.GetDetail() != w.Detail {
			t.Errorf("relay %d = %+v, want name %q address %q detail %q", i, e, w.Name, w.Address, w.Detail)
		}
		if wantState, ok := states[w.State]; !ok || e.GetState() != wantState {
			t.Errorf("relay %d state = %v, want %v", i, e.GetState(), wantState)
		}
	}
}

// TestStatusCarriesRelayStopped checks that Status marks a stopped relay and
// leaves a relay in use unmarked, and that ListBrokers carries no stop mark.
func TestStatusCarriesRelayStopped(t *testing.T) {
	states := []relayclient.Status{
		{Name: "home", Address: "relay.example.net:17444", State: relayclient.RegistrationFailed, Stopped: relayclient.StoppedKeyRejected},
		{Name: "spare", Address: "relay2.example.net:17444", State: relayclient.Registering, Stopped: relayclient.NotStopped},
	}
	fake := &fakeRelayStates{states: states}
	tb := newTestBroker(t, func(d *Deps) { d.Relays = fake })

	status, err := tb.b.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	relays := status.GetRelays()
	if len(relays) != 2 {
		t.Fatalf("Status relays = %v, want two", relays)
	}
	if !relays[0].GetStopped() {
		t.Errorf("home stopped = false, want true")
	}
	if relays[1].GetStopped() {
		t.Errorf("spare stopped = true, want false")
	}

	list, err := tb.b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	for _, r := range list.GetRelays() {
		if r.GetStopped() {
			t.Errorf("ListBrokers relay %q stopped = true, want false", r.GetName())
		}
	}
}

// TestStatusAndListBrokersRelays checks that Status and ListBrokers carry every
// configured relay in configuration order, map each state and leave the details
// unchanged; an unknown state is UNSPECIFIED and no relay client gives none.
func TestStatusAndListBrokersRelays(t *testing.T) {
	states := []relayclient.Status{
		{Name: "primary", Address: "relay.example.net:17444", State: relayclient.Registered},
		{Name: "backup", Address: "relay2.example.net:17444", State: relayclient.Registering, Detail: "waiting for the relay"},
		{Name: "spare", Address: "relay3.example.net:17444", State: relayclient.RegistrationOff},
	}
	fake := &fakeRelayStates{states: states}
	tb := newTestBroker(t, func(d *Deps) { d.Relays = fake })

	status, err := tb.b.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	assertRelays(t, status.GetRelays(), states)

	list, err := tb.b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	assertRelays(t, list.GetRelays(), states)

	t.Run("unknown state", func(t *testing.T) {
		fake.states = []relayclient.Status{{Name: "odd", Address: "relay4.example.net:17444", State: relayclient.State(99)}}
		status, err := tb.b.Status(context.Background(), &localpb.StatusRequest{})
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		if got := status.GetRelays(); len(got) != 1 || got[0].GetState() != localpb.RelayState_RELAY_STATE_UNSPECIFIED {
			t.Fatalf("relays = %v, want one UNSPECIFIED entry", got)
		}
	})

	t.Run("no relay client", func(t *testing.T) {
		plain := newTestBroker(t)
		status, err := plain.b.Status(context.Background(), &localpb.StatusRequest{})
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		if got := status.GetRelays(); len(got) != 0 {
			t.Errorf("Status relays = %v, want none", got)
		}
		list, err := plain.b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
		if err != nil {
			t.Fatalf("ListBrokers: %v", err)
		}
		if got := list.GetRelays(); len(got) != 0 {
			t.Errorf("ListBrokers relays = %v, want none", got)
		}
	})
}

// TestStatusCarriesRelayProxy checks that Status carries the proxy each relay is
// reached through and that ListBrokers carries none.
func TestStatusCarriesRelayProxy(t *testing.T) {
	states := []relayclient.Status{
		{Name: "home", Address: "relay.example.net:443", State: relayclient.Registering, Proxy: "proxy.example:3128"},
		{Name: "direct", Address: "relay2.example.net:443", State: relayclient.Registering},
	}
	fake := &fakeRelayStates{states: states}
	tb := newTestBroker(t, func(d *Deps) { d.Relays = fake })

	status, err := tb.b.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	relays := status.GetRelays()
	if len(relays) != 2 {
		t.Fatalf("Status relays = %v, want two", relays)
	}
	if got := relays[0].GetProxy(); got != "proxy.example:3128" {
		t.Errorf("home proxy = %q, want %q", got, "proxy.example:3128")
	}
	if got := relays[1].GetProxy(); got != "" {
		t.Errorf("direct proxy = %q, want empty", got)
	}

	list, err := tb.b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	for _, relay := range list.GetRelays() {
		if got := relay.GetProxy(); got != "" {
			t.Errorf("ListBrokers relay %q proxy = %q, want empty", relay.GetName(), got)
		}
	}
}

// TestStatusCarriesRelayFacts checks that Status carries each relay's waits,
// notice and relay user with its limits, usage and read time, and that the
// quota members appear only when the relay imposes a quota. ListBrokers keeps
// name, address, state and detail only.
func TestStatusCarriesRelayFacts(t *testing.T) {
	next := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	asked := next.Add(5 * time.Minute)
	dialWait := next.Add(-time.Minute)
	asOf := time.Date(2026, 12, 6, 9, 59, 0, 0, time.UTC)
	resetsAt := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	quotaUsed := int64(1234)

	states := []relayclient.Status{
		{
			Name:          "primary",
			Address:       "relay.example.net:17444",
			State:         relayclient.Registered,
			NextAttempt:   next,
			RelayAsked:    asked,
			DialWaitUntil: dialWait,
			Notice:        "a dial to this Broker was refused at 2026-12-06T09:00:00Z because this relay user is at its relayed connections limit",
			Facts: &relayclient.RelayFacts{
				Canonical: "relay.example.net:17444",
				User:      "alice",
				KeyID:     "k1",
				Limits: relayproto.MeLimits{
					Registrations:           1,
					RelayedConnections:      32,
					ControlConnections:      2,
					AttemptsPerMinute:       10,
					DialsPerTargetPerMinute: 3,
					Bandwidth:               1048576,
					Quota:                   1 << 30,
					QuotaPeriod:             "month",
				},
				Usage: relayproto.MeUsage{
					Registrations:      1,
					RelayedConnections: 3,
					ControlConnections: 1,
					BytesSent:          2048,
					QuotaUsed:          &quotaUsed,
					QuotaResetsAt:      &resetsAt,
				},
				AsOf: asOf,
			},
		},
		{Name: "spare", Address: "relay3.example.net:17444", State: relayclient.RegistrationOff},
	}
	fake := &fakeRelayStates{states: states}
	tb := newTestBroker(t, func(d *Deps) { d.Relays = fake })

	status, err := tb.b.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	wantFirst := &localpb.RelayInfo{
		Name:             "primary",
		Address:          "relay.example.net:17444",
		State:            localpb.RelayState_RELAY_STATE_REGISTERED,
		WaitingUntil:     timestamppb.New(next),
		RelayAskedUntil:  timestamppb.New(asked),
		DialWaitingUntil: timestamppb.New(dialWait),
		Notice:           states[0].Notice,
		RelayUser: &localpb.RelayUser{
			Name:  "alice",
			KeyId: "k1",
			Limits: &localpb.RelayLimits{
				Registrations:           1,
				RelayedConnections:      32,
				ControlConnections:      2,
				AttemptsPerMinute:       10,
				DialsPerTargetPerMinute: 3,
				Bandwidth:               1048576,
				Quota:                   1 << 30,
				QuotaPeriod:             "month",
			},
			Usage: &localpb.RelayUsage{
				Registrations:      1,
				RelayedConnections: 3,
				ControlConnections: 1,
				BytesSent:          2048,
				QuotaUsed:          quotaUsed,
				QuotaResetsAt:      timestamppb.New(resetsAt),
			},
			AsOf: timestamppb.New(asOf),
		},
	}
	if got := status.GetRelays(); len(got) != 2 || !proto.Equal(got[0], wantFirst) {
		t.Fatalf("Status relays = %v, want first %v", got, wantFirst)
	}
	wantSecond := &localpb.RelayInfo{Name: "spare", Address: "relay3.example.net:17444", State: localpb.RelayState_RELAY_STATE_REGISTRATION_OFF}
	if !proto.Equal(status.GetRelays()[1], wantSecond) {
		t.Fatalf("Status relay without facts = %v, want %v", status.GetRelays()[1], wantSecond)
	}

	list, err := tb.b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	wantList := []*localpb.RelayInfo{
		{Name: "primary", Address: "relay.example.net:17444", State: localpb.RelayState_RELAY_STATE_REGISTERED},
		{Name: "spare", Address: "relay3.example.net:17444", State: localpb.RelayState_RELAY_STATE_REGISTRATION_OFF},
	}
	if got := list.GetRelays(); len(got) != len(wantList) {
		t.Fatalf("ListBrokers relays = %v, want %d entries", got, len(wantList))
	}
	for i, want := range wantList {
		if !proto.Equal(list.GetRelays()[i], want) {
			t.Errorf("ListBrokers relay %d = %v, want %v", i, list.GetRelays()[i], want)
		}
	}

	t.Run("quota members need a quota", func(t *testing.T) {
		fake.states = []relayclient.Status{{
			Name:    "free",
			Address: "relay.example.net:17444",
			State:   relayclient.Registered,
			Facts: &relayclient.RelayFacts{
				User:  "alice",
				KeyID: "k1",
				Limits: relayproto.MeLimits{
					RelayedConnections: 32,
				},
				Usage: relayproto.MeUsage{
					BytesSent:     10,
					QuotaUsed:     &quotaUsed,
					QuotaResetsAt: &resetsAt,
				},
			},
		}}
		status, err := tb.b.Status(context.Background(), &localpb.StatusRequest{})
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		user := status.GetRelays()[0].GetRelayUser()
		if user == nil {
			t.Fatal("relay_user is unset, want the relay user")
		}
		if user.GetUsage().GetQuotaUsed() != 0 || user.GetUsage().GetQuotaResetsAt() != nil {
			t.Fatalf("quota members = (%d, %v), want unset without a quota", user.GetUsage().GetQuotaUsed(), user.GetUsage().GetQuotaResetsAt())
		}
	})

	t.Run("no relay client", func(t *testing.T) {
		plain := newTestBroker(t)
		status, err := plain.b.Status(context.Background(), &localpb.StatusRequest{})
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		if got := status.GetRelays(); len(got) != 0 {
			t.Errorf("Status relays = %v, want none", got)
		}
		list, err := plain.b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
		if err != nil {
			t.Fatalf("ListBrokers: %v", err)
		}
		if got := list.GetRelays(); len(got) != 0 {
			t.Errorf("ListBrokers relays = %v, want none", got)
		}
	})
}
