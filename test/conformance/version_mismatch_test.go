//go:build conformance

package conformance

import (
	"testing"

	"github.com/wangzw/peers/test/conformance/lineproto"
)

// TestConformanceVersionMismatch has a Broker speak another local protocol
// version and checks that the agent waits with version_mismatch, that
// wait_registered returns it, and that the driver keeps running.
func TestConformanceVersionMismatch(t *testing.T) {
	forEachLanguage(t, "other-version", func(t *testing.T, lang *language) {
		s := newScenario(t, lang)
		s.StartBroker(brokerOptions{ProtocolVersion: 2})
		driver := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
		driver.Do(lineproto.Command{Cmd: "register", ID: "register", Name: "alpha", StableID: "alpha-1", Handler: "accept"})

		waited := driver.Do(lineproto.Command{Cmd: "wait_registered", ID: "wait", TimeoutMS: 20000})
		if waited.OK || waited.Sentinel != "broker_unavailable" || waited.UnavailablePhase != "version_mismatch" {
			t.Errorf("wait_registered = %+v, want the version mismatch", waited)
		}
		// The full text is localclient's, byte for byte.
		const want = "the running Broker speaks a different local protocol version; this program speaks version 1. " +
			"To fix it, restart the Broker of this account with the same peers version as this program, " +
			"either with `peers-broker install` or by running `peers-broker run` in a terminal; this program reconnects by itself"
		if waited.Error != want {
			t.Errorf("the mismatch text = %q, want %q", waited.Error, want)
		}

		// The driver keeps running and still reports the mismatch.
		state := driver.Do(lineproto.Command{Cmd: "state", ID: "state"})
		if state.Phase != "connecting" || state.UnavailablePhase != "version_mismatch" {
			t.Errorf("the agent's state = %+v, want connecting with version_mismatch", state)
		}
		if state.Error != want {
			t.Errorf("the state's mismatch text = %q, want %q", state.Error, want)
		}
		driver.Exit()
	})
}
