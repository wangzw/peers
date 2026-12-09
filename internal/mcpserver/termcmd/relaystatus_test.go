package termcmd

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/localclient"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
)

func failingSelector(err error) Selector {
	return func(context.Context) (string, Dialer, error) { return "", nil, err }
}

// TestReadRelayStatusMapsAndCleans checks the level, digest and cleaned relay
// entries the command sees, and that Answered follows the relay user the relay
// reported, empty name included.
func TestReadRelayStatusMapsAndCleans(t *testing.T) {
	path := fakelocal.SocketPath(t)
	fakelocal.Start(t, path, fakelocal.Handlers{
		Hello: helloWithLevel(localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM),
		Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
			return &localpb.StatusResponse{
				ConfigDigest: "sha256:abc",
				RelaysDigest: "sha256:def",
				Relays: []*localpb.RelayInfo{
					{Name: "home\n", Address: "relay.example.net:17444", State: localpb.RelayState_RELAY_STATE_REGISTERED, Detail: "tab\there", RelayUser: &localpb.RelayUser{Name: "alice\n"}},
					{Name: "backup", Address: "backup.example.net:17446", State: localpb.RelayState_RELAY_STATE_REGISTRATION_FAILED, Detail: ""},
					{Name: "spare", Address: "spare.example.net:17447", State: localpb.RelayState_RELAY_STATE_REGISTERED, RelayUser: &localpb.RelayUser{}},
				},
			}, nil
		},
	})

	st, err := ReadRelayStatus(t.Context(), fixedSelector(path))
	if err != nil {
		t.Fatalf("ReadRelayStatus: %v", err)
	}
	if st.Level != "system" || st.ConfigDigest != "sha256:abc" || st.RelaysDigest != "sha256:def" {
		t.Errorf("status header = %+v, want level system and both digests", st)
	}
	if len(st.Relays) != 3 {
		t.Fatalf("relays = %+v, want three", st.Relays)
	}
	first := st.Relays[0]
	if first.Name != "home " || first.Address != "relay.example.net:17444" || first.State != "registered" || first.Detail != "tab here" || first.User != "alice " || !first.Answered {
		t.Errorf("first relay = %+v, want cleaned values, the cleaned relay user and answered", first)
	}
	if second := st.Relays[1]; second.State != "registration failed" || second.Detail != "" || second.User != "" || second.Answered {
		t.Errorf("second relay = %+v, want an empty user and not answered", second)
	}
	if third := st.Relays[2]; !third.Answered || third.User != "" {
		t.Errorf("third relay = %+v, want answered with an empty user", third)
	}
}

// TestReadRelayStatusWaitingUntilAndStopped checks that the next attempt time and
// the stopped mark reach the entry, and stay zero and false when the Broker sends
// neither.
func TestReadRelayStatusWaitingUntilAndStopped(t *testing.T) {
	next := time.Date(2026, 12, 6, 12, 0, 30, 0, time.UTC)
	path := fakelocal.SocketPath(t)
	fakelocal.Start(t, path, fakelocal.Handlers{
		Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
			return &localpb.StatusResponse{
				Relays: []*localpb.RelayInfo{
					{Name: "home", Address: "relay.example.net:17444", State: localpb.RelayState_RELAY_STATE_REGISTERING, Detail: "an attempt failed", WaitingUntil: timestamppb.New(next), Stopped: true},
					{Name: "spare", Address: "relay2.example.net:17444", State: localpb.RelayState_RELAY_STATE_REGISTERING},
				},
			}, nil
		},
	})

	st, err := ReadRelayStatus(t.Context(), fixedSelector(path))
	if err != nil {
		t.Fatalf("ReadRelayStatus: %v", err)
	}
	if len(st.Relays) != 2 {
		t.Fatalf("relays = %+v, want two", st.Relays)
	}
	if first := st.Relays[0]; !first.WaitingUntil.Equal(next) || !first.Stopped {
		t.Errorf("first relay = %+v, want the next attempt time and stopped", first)
	}
	if second := st.Relays[1]; !second.WaitingUntil.IsZero() || second.Stopped {
		t.Errorf("second relay = %+v, want a zero time and not stopped", second)
	}
}

// TestReadRelayStatusSelectorErrors checks that the selection errors keep their
// identity.
func TestReadRelayStatusSelectorErrors(t *testing.T) {
	t.Run("no Broker", func(t *testing.T) {
		_, err := ReadRelayStatus(t.Context(), failingSelector(localclient.ErrNoBroker))
		if !errors.Is(err, localclient.ErrNoBroker) {
			t.Fatalf("error = %v, want ErrNoBroker", err)
		}
	})

	t.Run("permission denied", func(t *testing.T) {
		denied := &localclient.NoPermissionError{Path: "/run/peers/broker.sock", Kind: localclient.KindSystem}
		_, err := ReadRelayStatus(t.Context(), failingSelector(denied))
		var got *localclient.NoPermissionError
		if !errors.As(err, &got) {
			t.Fatalf("error = %v, want *NoPermissionError", err)
		}
		if err.Error() != denied.Error() {
			t.Errorf("error = %q, want %q", err.Error(), denied.Error())
		}
	})
}

// TestReadRelayStatusStatusError checks a failed Status call.
func TestReadRelayStatusStatusError(t *testing.T) {
	path := fakelocal.SocketPath(t)
	fakelocal.Start(t, path, fakelocal.Handlers{
		Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
			return nil, errors.New("status failed")
		},
	})
	if _, err := ReadRelayStatus(t.Context(), fixedSelector(path)); err == nil {
		t.Fatal("ReadRelayStatus accepted a failing Status")
	}
}
