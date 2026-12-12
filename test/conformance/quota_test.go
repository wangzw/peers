//go:build conformance

package conformance

import (
	"testing"
	"time"

	"github.com/wangzw/peers/test/conformance/lineproto"
)

// TestConformanceQuota checks that an agent beyond the account's agent limit
// waits with quota_exceeded and registers once another agent closes.
func TestConformanceQuota(t *testing.T) {
	forEachLanguage(t, "one-agent-limit", func(t *testing.T, lang *language) {
		s := newScenario(t, lang)
		s.StartBroker(brokerOptions{Config: map[string]string{"broker.max_agents_per_account": "1"}})
		driver := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})

		driver.Do(lineproto.Command{Cmd: "register", ID: "first-register", Agent: "first", Name: "alpha", StableID: "alpha-1", Handler: "accept"})
		driver.Do(lineproto.Command{Cmd: "wait_registered", ID: "first-wait", Agent: "first", TimeoutMS: 15000})

		driver.Do(lineproto.Command{Cmd: "register", ID: "second-register", Agent: "second", Name: "beta", StableID: "beta-1", Handler: "accept"})
		pollState(t, driver, "second", func(state lineproto.Event) bool {
			return state.Phase == "connecting" && state.Sentinel == "quota_exceeded"
		}, 20*time.Second)

		driver.Do(lineproto.Command{Cmd: "close", ID: "first-close", Agent: "first"})
		driver.Do(lineproto.Command{Cmd: "wait_registered", ID: "second-wait", Agent: "second", TimeoutMS: 30000})
		if state := driver.Do(lineproto.Command{Cmd: "state", ID: "second-state", Agent: "second"}); state.Phase != "registered" {
			t.Errorf("the second agent's state = %+v, want registered after the first closed", state)
		}
		driver.Exit()
	})
}
