package broker

import (
	"testing"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

func setLocalAlias(t *testing.T, tb *testBroker, alias string) {
	t.Helper()
	tb.cfg.setValue("broker.alias", config.Value{Kind: config.KindString, String: alias})
}

// TestLocalAliasChangedPushesNewAddress checks that an alias change reaches every
// registration stream once and leaves the topic table alone.
func TestLocalAliasChangedPushesNewAddress(t *testing.T) {
	tb := newTestBroker(t)
	a1 := registerAgentAs(t, tb, nil, "a", withStableID("room-a"))
	a2 := registerAgentAs(t, tb, nil, "a", withStableID("room-a"))
	b1 := registerAgentAs(t, tb, nil, "b", withStableID("room-b"))

	topicsBefore := len(tb.topics.AgentChangedCalls())

	setLocalAlias(t, tb, "hostZ")
	tb.b.localAliasChanged()

	agentA := string(a1.id)
	for _, adapter := range []*testAdapter{a1, a2} {
		changed := adapter.changed(eventTimeout)
		if changed.GetAgentId() != agentA {
			t.Fatalf("agent_id = %q, want %q", changed.GetAgentId(), agentA)
		}
		if changed.GetAgentAddress() != "a@hostZ" {
			t.Fatalf("agent_address = %q, want %q", changed.GetAgentAddress(), "a@hostZ")
		}
	}
	changed := b1.changed(eventTimeout)
	if changed.GetAgentAddress() != "b@hostZ" {
		t.Fatalf("agent_address = %q, want %q", changed.GetAgentAddress(), "b@hostZ")
	}

	setLocalAlias(t, tb, "hostY")
	tb.b.localAliasChanged()
	for _, adapter := range []*testAdapter{a1, a2} {
		if got := adapter.changed(eventTimeout).GetAgentAddress(); got != "a@hostY" {
			t.Fatalf("agent_address after the barrier change = %q, want %q", got, "a@hostY")
		}
	}
	if got := b1.changed(eventTimeout).GetAgentAddress(); got != "b@hostY" {
		t.Fatalf("agent_address after the barrier change = %q, want %q", got, "b@hostY")
	}

	if got := len(tb.topics.AgentChangedCalls()); got != topicsBefore {
		t.Fatalf("AgentChanged calls went from %d to %d, want no new calls", topicsBefore, got)
	}
}

// TestLocalAliasChangedPushesNewSenderField checks that an alias change gives
// every registration's event the new alias in the sender field.
func TestLocalAliasChangedPushesNewSenderField(t *testing.T) {
	tb := newTestBroker(t, withSelfPairing())
	a1 := registerAgentAs(t, tb, nil, "a", withStableID("room-sender-a"))
	a2 := registerAgentAs(t, tb, nil, "a", withStableID("room-sender-a"))
	b1 := registerAgentAs(t, tb, nil, "b", withStableID("room-sender-b"))

	setLocalAlias(t, tb, "hostZ")
	tb.b.localAliasChanged()
	for _, tc := range []struct {
		adapter *testAdapter
		want    string
	}{
		{a1, "a@hostZ#010101010101"},
		{a2, "a@hostZ#010101010101"},
		{b1, "b@hostZ#010101010101"},
	} {
		changed := tc.adapter.changed(eventTimeout)
		if got := changed.GetAgentSenderField(); got != tc.want {
			t.Fatalf("agent_sender_field = %q, want %q", got, tc.want)
		}
	}

	setLocalAlias(t, tb, "hostY")
	tb.b.localAliasChanged()
	for _, tc := range []struct {
		adapter *testAdapter
		want    string
	}{
		{a1, "a@hostY#010101010101"},
		{a2, "a@hostY#010101010101"},
		{b1, "b@hostY#010101010101"},
	} {
		changed := tc.adapter.changed(eventTimeout)
		if got := changed.GetAgentSenderField(); got != tc.want {
			t.Fatalf("agent_sender_field after the second change = %q, want %q", got, tc.want)
		}
	}
}

// TestLocalAliasChangedUpdatesLastAddress checks that the alias push records the
// announced address, so a later recompute does not push it again.
func TestLocalAliasChangedUpdatesLastAddress(t *testing.T) {
	tb := newTestBroker(t)
	first := registerAgentAs(t, tb, nil, "a", withStableID("room-a"))

	setLocalAlias(t, tb, "hostZ")
	tb.b.localAliasChanged()
	if changed := first.changed(eventTimeout); changed.GetAgentAddress() != "a@hostZ" {
		t.Fatalf("agent_address = %q, want a@hostZ", changed.GetAgentAddress())
	}

	registerAgentAs(t, tb, nil, "b", withStableID("room-b"))

	setLocalAlias(t, tb, "hostY")
	tb.b.localAliasChanged()
	if changed := first.changed(eventTimeout); changed.GetAgentAddress() != "a@hostY" {
		t.Fatalf("agent_address = %q, want a@hostY", changed.GetAgentAddress())
	}
}

// TestLocalAliasChangedKeepsPrevName checks that the pushed event carries the
// current previous name and status alongside the new address.
func TestLocalAliasChangedKeepsPrevName(t *testing.T) {
	tb := newTestBroker(t)
	adapter := registerAgentAs(t, tb, nil, "old", withStableID("room-a"))
	adapter.rename("a")
	waitForReg(t, "the rename to reach the table", func() bool {
		snap, ok := tb.b.lookupAgent(adapter.id)
		return ok && snap.Name == "a" && snap.PrevName == "old"
	})
	// The rename pushes an agent_changed event; consume it before the alias push.
	adapter.changed(eventTimeout)

	adapter.setStatus(localpb.AgentStatus_AGENT_STATUS_BUSY)
	waitForReg(t, "the status to reach the table", func() bool {
		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		a, ok := tb.b.agents[adapter.id]
		return ok && a.status == "busy"
	})

	setLocalAlias(t, tb, "hostZ")
	tb.b.localAliasChanged()

	changed := adapter.changed(eventTimeout)
	if changed.GetAgentAddress() != "a@hostZ" {
		t.Fatalf("agent_address = %q, want %q", changed.GetAgentAddress(), "a@hostZ")
	}
	if changed.GetPreviousName() != "old" {
		t.Fatalf("previous_name = %q, want %q", changed.GetPreviousName(), "old")
	}
	if changed.GetStatus() != localpb.AgentStatus_AGENT_STATUS_BUSY {
		t.Fatalf("status = %v, want BUSY", changed.GetStatus())
	}
}
