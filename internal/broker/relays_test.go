package broker

import (
	"context"
	"testing"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/relayclient"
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
