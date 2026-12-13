//go:build conformance

package conformance

import (
	"testing"
	"time"

	"github.com/wangzw/peers/test/conformance/lineproto"
)

// TestConformanceReconnect runs the Broker-restart scenarios, which need the
// container's accounts and system Broker.
func TestConformanceReconnect(t *testing.T) {
	forEachLanguage(t, "broker-restart", testBrokerRestart)
	forEachLanguage(t, "user-stopped-system-not-used", testUserStoppedSystemNotUsed)
}

func testBrokerRestart(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	broker := s.StartBroker(brokerOptions{})
	driver := startAgent(t, s, lang, "alpha", "accept", []string{"kept"})
	observer := startAgent(t, s, lang, "observer", "accept", []string{"kept"})
	first := driver.Do(lineproto.Command{Cmd: "state", ID: "state-before"})
	if first.Phase != "registered" || first.UniqueAddress == "" {
		t.Fatalf("alpha's state before the restart = %+v, want registered with a unique address", first)
	}

	broker.Restart()

	// The SDK registers again and restores the topic without any driver action.
	driver.Expect(func(ev lineproto.Event) bool { return ev.Event == "registered" && !ev.First }, 60*time.Second)
	again := pollState(t, driver, "a", func(state lineproto.Event) bool {
		return state.Phase == "registered" && state.UniqueAddress == first.UniqueAddress
	}, 30*time.Second)
	pollJoined(t, driver, "kept", 30*time.Second)
	// The observer reconnects on its own too. Wait for it to register again
	// before it lists the topic: a listing made while it is still reconnecting
	// is refused with not_registered, and this wait still fails the scenario if
	// the observer never comes back.
	observer.Expect(func(ev lineproto.Event) bool { return ev.Event == "registered" && !ev.First }, 60*time.Second)
	// Another driver lists the restored agent in the topic, so the rejoin
	// reached the Broker rather than the SDK's own memory.
	pollAgentIn(t, observer, "kept", func(entry agentListing) bool { return entry.address == again.Address }, 30*time.Second)
	driver.Exit()
	observer.Exit()
}

func testUserStoppedSystemNotUsed(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.RequireContainer()
	s.StartBroker(brokerOptions{Level: levelSystem})
	user := s.StartBroker(brokerOptions{})
	driver := startAgent(t, s, lang, "alpha", "accept", nil)
	if state := driver.Do(lineproto.Command{Cmd: "state", ID: "state-before"}); state.Phase != "registered" {
		t.Fatalf("alpha's state = %+v, want registered against the user Broker", state)
	}

	user.Stop()

	pollState(t, driver, "a", func(state lineproto.Event) bool {
		return state.Sentinel == "broker_unavailable"
	}, 30*time.Second)
	// The selected target stays the user Broker: the system Broker, still
	// running, must not take the agent.
	deadline := time.Now().Add(8 * time.Second)
	for {
		state := driver.Do(lineproto.Command{Cmd: "state", ID: driver.nextID("state"), Agent: "a"})
		if state.Phase == "registered" {
			t.Fatalf("the agent registered against the system Broker after its user Broker stopped: %+v", state)
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	driver.Exit()
}
