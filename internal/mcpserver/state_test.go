package mcpserver

import (
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/localclient"
)

// TestHandlerPreflightErrors checks that the broker, config and update tools fail
// with their opening phrase and the starting text before the Broker is ready.
func TestHandlerPreflightErrors(t *testing.T) {
	h := newHandlers(Status{Phase: PhaseStarting})
	tests := []struct {
		name  string
		run   func() error
		first string
	}{
		{"ListBrokers", func() error { _, err := h.ListBrokers(t.Context(), NoArgs{}); return err }, "list_brokers failed"},
		{"ConnectBroker", func() error {
			_, err := h.ConnectBroker(t.Context(), ConnectBrokerIn{Address: "a", Key: "k"})
			return err
		}, "Not connected"},
		{"DisconnectBroker", func() error { _, err := h.DisconnectBroker(t.Context(), DisconnectBrokerIn{}); return err }, "disconnect_broker failed"},
		{"CreatePairingKey", func() error { _, err := h.CreatePairingKey(t.Context(), CreatePairingKeyIn{}); return err }, "create_pairing_key failed"},
		{"GetConfig", func() error { _, err := h.GetConfig(t.Context(), GetConfigIn{}); return err }, "get_config failed"},
		{"SetConfig", func() error { _, err := h.SetConfig(t.Context(), SetConfigIn{}); return err }, "set_config failed"},
		{"SetBrokerOnline", func() error { _, err := h.SetBrokerOnline(t.Context(), SetBrokerOnlineIn{}); return err }, "set_broker_online failed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.run()
			if err == nil {
				t.Fatalf("%s returned nil error before the Broker is ready", tt.name)
			}
			if !strings.Contains(err.Error(), tt.first) || !strings.Contains(err.Error(), textStarting) {
				t.Fatalf("%s error = %q, want it to start with %q and name the starting state", tt.name, err, tt.first)
			}
		})
	}
}

// handlerTimeoutSeam stands in for the package constant, and
// handlerTimeoutBackstop fails a handler that does not bound its Broker call.
const (
	handlerTimeoutSeam     = 300 * time.Millisecond
	handlerTimeoutBackstop = 5 * time.Second
)

func waitBoundedCall(t *testing.T, name string, call func() error) (time.Duration, error) {
	t.Helper()
	start := time.Now()
	done := make(chan error, 1)
	go func() { done <- call() }()
	select {
	case err := <-done:
		return time.Since(start), err
	case <-time.After(handlerTimeoutBackstop):
		t.Fatalf("%s did not return within %s; the handler does not bound its Broker call", name, handlerTimeoutBackstop)
		return 0, nil
	}
}

func checkBoundedError(t *testing.T, name string, err error, elapsed time.Duration, wants ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s succeeded although the Broker never answered", name)
	}
	if elapsed < handlerTimeoutSeam/2 {
		t.Errorf("%s returned after %s, want about %s", name, elapsed, handlerTimeoutSeam)
	}
	for _, want := range wants {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("%s error = %q, want it to contain %q", name, err, want)
		}
	}
}

// TestHandlerEmbeddedFailureText checks that a failed embedded startup reaches
// the model as an internal error for a tool that needs the agent identity, and
// in the on-demand connection's error for a tool that does not.
func TestHandlerEmbeddedFailureText(t *testing.T) {
	const detail = "the embedded Broker did not start: the persistence directory is in use"

	h := newHandlers(Status{Phase: PhaseEmbeddedFailed, Detail: detail})
	_, err := h.ListAgents(t.Context(), ListAgentsIn{})
	want := "list_agents failed: " + detail + " (code: internal)"
	if err == nil || err.Error() != want {
		t.Fatalf("list_agents error = %v, want %q", err, want)
	}

	got := clientError("get_config failed", &localclient.Unavailable{
		Phase:  localclient.PhaseEmbeddedFailed,
		Detail: detail,
	})
	want = "get_config failed: " + detail + " (code: internal)"
	if got == nil || got.Error() != want {
		t.Fatalf("clientError = %v, want %q", got, want)
	}
}
