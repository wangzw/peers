//go:build conformance

package conformance

import (
	"testing"

	"github.com/wangzw/peers/test/conformance/lineproto"
)

// TestConformanceManyAgents registers 65 agents in one driver; the SDK holds 64
// streams per connection, so it opens a second connection.
func TestConformanceManyAgents(t *testing.T) {
	forEachLanguage(t, "register-65", func(t *testing.T, lang *language) {
		s := newScenario(t, lang)
		s.StartBroker(brokerOptions{})
		driver := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})

		const agents = 65
		for i := 0; i < agents; i++ {
			key := "agent-" + itoa(i)
			driver.Do(lineproto.Command{
				Cmd:      "register",
				ID:       key + "-register",
				Agent:    key,
				Name:     "worker-" + itoa(i),
				StableID: "stable-" + itoa(i),
				Handler:  "accept",
			})
		}
		for i := 0; i < agents; i++ {
			key := "agent-" + itoa(i)
			result := driver.Do(lineproto.Command{Cmd: "wait_registered", ID: key + "-wait", Agent: key, TimeoutMS: 20000})
			if !result.OK {
				t.Fatalf("%s did not register: %+v", key, result)
			}
		}
		driver.Exit()
	})
}
