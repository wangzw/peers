//go:build conformance

package conformance

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/conformance/lineproto"
)

// TestConformanceSelection runs the Broker-selection scenarios, which need the
// container's accounts and system Broker.
func TestConformanceSelection(t *testing.T) {
	forEachLanguage(t, "no-broker-then-broker", testNoBrokerThenBroker)
	forEachLanguage(t, "preferred-runtime-dir-occupied", testPreferredRuntimeDirOccupied)
	forEachLanguage(t, "user-socket-other-account", testUserSocketOtherAccount)
	forEachLanguage(t, "system-broker-fallback", testSystemBrokerFallback)
	forEachLanguage(t, "system-socket-denied", testSystemSocketDenied)
}

const noBrokerText = "no Broker is available for this account; if a system Broker is installed on this host, ask the administrator to start it. Otherwise start a user Broker with `peers-broker install`, or run `peers-broker run` in a terminal."

func testNoBrokerThenBroker(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.RequireContainer()
	driver := s.StartDriver(lang, driverOptions{})
	driver.Do(lineproto.Command{Cmd: "register", ID: "register", Name: "alpha", StableID: "alpha-1", Handler: "accept"})

	state := pollState(t, driver, "a", func(state lineproto.Event) bool {
		return state.Sentinel == "broker_unavailable" && state.UnavailablePhase == "no_broker"
	}, 20*time.Second)
	if state.Error != noBrokerText {
		t.Errorf("the no-Broker text = %q, want %q", state.Error, noBrokerText)
	}
	if !strings.Contains(state.Error, "peers-broker install") {
		t.Errorf("the no-Broker text %q does not name `peers-broker install`", state.Error)
	}

	// A Broker started later is used without any action by the driver.
	s.StartBroker(brokerOptions{})
	driver.Do(lineproto.Command{Cmd: "wait_registered", ID: "wait", TimeoutMS: 60000})
	registered := driver.Do(lineproto.Command{Cmd: "state", ID: "state"})
	if registered.Phase != "registered" || registered.Address == "" {
		t.Errorf("the agent's state after the Broker appeared = %+v, want registered", registered)
	}
	driver.Exit()
}

func testPreferredRuntimeDirOccupied(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.RequireContainer()
	uid := s.conformanceUID()
	// Another account takes the preferred runtime directory; the fallback base
	// is usable, so the Broker and the SDK both fall back to it.
	if out, err := s.containerExec("other", "mkdir", "-m", "0700", "/tmp/peers-"+strconv.Itoa(uid)); err != nil {
		t.Fatalf("occupying the preferred runtime directory: %v: %s", err, out)
	}
	if out, err := s.containerExec("conformance", "mkdir", "-m", "0700", "/run/user/"+strconv.Itoa(uid)); err != nil {
		t.Fatalf("creating the fallback base: %v: %s", err, out)
	}
	fallback := "/run/user/" + strconv.Itoa(uid) + "/peers/broker.sock"
	s.StartBroker(brokerOptions{Socket: fallback})

	driver := s.StartDriver(lang, driverOptions{})
	driver.Do(lineproto.Command{Cmd: "register", ID: "register", Name: "alpha", StableID: "alpha-1", Handler: "accept"})
	driver.Do(lineproto.Command{Cmd: "wait_registered", ID: "wait", TimeoutMS: 30000})
	if state := driver.Do(lineproto.Command{Cmd: "state", ID: "state"}); state.Phase != "registered" {
		t.Errorf("the agent's state = %+v, want registered through the fallback", state)
	}
	driver.Exit()
}

func testUserSocketOtherAccount(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.RequireContainer()
	s.StartBroker(brokerOptions{Level: levelSystem})
	uid := s.conformanceUID()
	dir := "/tmp/peers-" + strconv.Itoa(uid)
	if out, err := s.containerExec("conformance", "mkdir", "-m", "0700", dir); err != nil {
		t.Fatalf("creating the preferred runtime directory: %v: %s", err, out)
	}
	// The user socket path answers with the system Broker's root credentials.
	if out, err := s.containerExec("conformance", "ln", "-s", "/run/peers/broker.sock", dir+"/broker.sock"); err != nil {
		t.Fatalf("linking the system socket: %v: %s", err, out)
	}

	driver := s.StartDriver(lang, driverOptions{})
	driver.Do(lineproto.Command{Cmd: "register", ID: "register", Name: "alpha", StableID: "alpha-1", Handler: "accept"})
	state := pollState(t, driver, "a", func(state lineproto.Event) bool {
		return state.Sentinel == "broker_unavailable" && state.UnavailablePhase == "unavailable"
	}, 20*time.Second)
	want := "the user Broker socket " + dir + "/broker.sock is served by uid 0, not this account (" + strconv.Itoa(uid) + ")"
	if state.Error != want {
		t.Errorf("the wrong-peer text = %q, want %q", state.Error, want)
	}
	driver.Exit()
}

func testSystemBrokerFallback(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.RequireContainer()
	s.StartBroker(brokerOptions{Level: levelSystem})
	driver := s.StartDriver(lang, driverOptions{})
	driver.Do(lineproto.Command{Cmd: "register", ID: "register", Name: "alpha", StableID: "alpha-1", Handler: "accept"})
	driver.Do(lineproto.Command{Cmd: "wait_registered", ID: "wait", TimeoutMS: 30000})
	if state := driver.Do(lineproto.Command{Cmd: "state", ID: "state"}); state.Phase != "registered" {
		t.Errorf("the agent's state = %+v, want registered against the system Broker", state)
	}
	driver.Exit()
}

func testSystemSocketDenied(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.RequireContainer()
	s.StartBroker(brokerOptions{Level: levelSystem})
	driver := s.StartDriver(lang, driverOptions{Account: "other"})
	driver.Do(lineproto.Command{Cmd: "register", ID: "register", Name: "alpha", StableID: "alpha-1", Handler: "accept"})
	state := pollState(t, driver, "a", func(state lineproto.Event) bool {
		return state.Sentinel == "broker_unavailable" && state.UnavailablePhase == "no_broker"
	}, 20*time.Second)
	if state.Error != noBrokerText {
		t.Errorf("the denied system socket's text = %q, want %q", state.Error, noBrokerText)
	}
	driver.Exit()
}

// pollState sends state for the agent until pred holds and returns it.
func pollState(t *testing.T, d *driverHandle, agent string, pred func(lineproto.Event) bool, timeout time.Duration) lineproto.Event {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		result := d.Do(lineproto.Command{Cmd: "state", ID: d.nextID("state"), Agent: agent})
		if result.OK && pred(result) {
			return result
		}
		if time.Now().After(deadline) {
			t.Fatalf("the expected state did not appear within %s; last state: %+v", timeout, result)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// conformanceUID returns the conformance account's uid in this scenario's
// container.
func (s *scenario) conformanceUID() int {
	s.t.Helper()
	uid, err := s.uidOf("conformance")
	if err != nil {
		s.t.Fatalf("reading the conformance account's uid: %v", err)
	}
	return uid
}
