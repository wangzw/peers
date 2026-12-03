package broker

import (
	"testing"
)

// TestAgentIDStableAcrossRestartReq037 checks that the same registration
// statement after a Broker restart gets the same agent ID, in both the plain and
// the socket form, and that the socket form's ID is derived from the socket path.
func TestAgentIDStableAcrossRestartReq037(t *testing.T) {
	t.Run("plain form", func(t *testing.T) {
		first := newTestBroker(t)
		a := registerAgentAs(t, first, nil, "stable", withStableID("room-7"))
		id1 := string(a.id)
		if id1 == "" {
			t.Fatal("the first Broker returned an empty agent id")
		}

		first.b.Stop()

		second := newTestBroker(t)
		b := registerAgentAs(t, second, nil, "stable", withStableID("room-7"))
		if got := string(b.id); got != id1 {
			t.Fatalf("agent id after the Broker restart = %q, want %q", got, id1)
		}

		other := registerAgentAs(t, second, nil, "other", withStableID("room-8"))
		if got := string(other.id); got == id1 {
			t.Fatalf("a different statement got the same agent id %q", got)
		}
	})

	t.Run("socket form", func(t *testing.T) {
		socket := testInboxSocket(t)

		first := newTestBroker(t)
		a := registerAgentAs(t, first, nil, "stable", withInboxSocket(socket))
		id1 := string(a.id)
		if id1 == "" {
			t.Fatal("the first Broker returned an empty agent id")
		}
		if want := string(mustAgentID(t, socket)); id1 != want {
			t.Fatalf("agent id = %q, want the ID derived from the socket path, %q", id1, want)
		}

		first.b.Stop()

		second := newTestBroker(t)
		b := registerAgentAs(t, second, nil, "stable", withInboxSocket(socket))
		if got := string(b.id); got != id1 {
			t.Fatalf("agent id after the Broker restart = %q, want %q", got, id1)
		}

		other := registerAgentAs(t, second, nil, "other", withInboxSocket(testInboxSocket(t)))
		if got := string(other.id); got == id1 {
			t.Fatalf("a different socket got the same agent id %q", got)
		}
	})
}
