//go:build conformance

package conformance

import (
	"fmt"
	"testing"
	"time"

	"github.com/wangzw/peers/test/conformance/lineproto"
)

// TestConformanceReconnect runs the Broker-restart scenarios, which need the
// container's accounts and system Broker.
func TestConformanceReconnect(t *testing.T) {
	forEachLanguage(t, "broker-restart", testBrokerRestart)
	forEachLanguage(t, "user-stopped-system-not-used", testUserStoppedSystemNotUsed)
	forEachLanguage(t, "session-new-session-id-other-process", testSessionNewSessionIDOtherProcess)
	forEachLanguage(t, "session-new-session-id-no-entry", testSessionNewSessionIDNoEntry)
	forEachLanguage(t, "session-continued-from-other-process", testSessionContinuedFromOtherProcess)
	forEachLanguage(t, "session-continued-from-no-entry", testSessionContinuedFromNoEntry)
	forEachLanguage(t, "session-report-and-cut-back", testSessionReportAndCutBack)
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

const (
	reconnectMainPID       = int64(4242)
	reconnectMainStarted   = int64(1_766_200_000_000)
	reconnectOtherXPID     = int64(5150)
	reconnectOtherXStarted = int64(1_766_200_100_000)
	reconnectOtherYPID     = int64(6262)
	reconnectOtherYStarted = int64(1_766_200_200_000)
)

type reconnectOtherEntry struct {
	key       string
	name      string
	stableID  string
	pid       int64
	startedAt int64
	sessionID string
	topic     string
}

func reconnectSessionReport(pid, startedAtMS int64, sessionID, continuedFrom string) lineproto.SessionReport {
	return lineproto.SessionReport{
		PID:           pid,
		StartedAtMS:   startedAtMS,
		SessionID:     sessionID,
		ContinuedFrom: continuedFrom,
	}
}

// reconnectExpectAfter waits for an event at or after mark that matches pred.
func reconnectExpectAfter(t *testing.T, d *driverHandle, mark int, what string, pred func(lineproto.Event) bool, timeout time.Duration) lineproto.Event {
	t.Helper()
	var found lineproto.Event
	foundOK := false
	ok := d.waitFor(func() bool {
		events := d.Events()
		for i := mark; i < len(events); i++ {
			if pred(events[i]) {
				found = events[i]
				foundOK = true
				return true
			}
		}
		d.mu.Lock()
		broken := d.protocolErr != nil || d.readErr != nil
		d.mu.Unlock()
		return broken
	}, timeout)
	d.mu.Lock()
	protocolErr, readErr := d.protocolErr, d.readErr
	d.mu.Unlock()
	if protocolErr != nil {
		t.Fatalf("%s: the driver broke the line protocol: %v\n%s", what, protocolErr, d.log())
	}
	if readErr != nil {
		t.Fatalf("%s: the driver wrote a line that is not one JSON object: %v\n%s", what, readErr, d.log())
	}
	if !ok || !foundOK {
		t.Fatalf("%s did not arrive within %s\n%s", what, timeout, d.log())
	}
	return found
}

func reconnectTopicsMatch(topics []lineproto.SessionTopic, want []string) bool {
	if len(topics) != len(want) {
		return false
	}
	remaining := make(map[string]int, len(want))
	for _, name := range want {
		remaining[name]++
	}
	for _, topic := range topics {
		if remaining[topic.Name] == 0 {
			return false
		}
		remaining[topic.Name]--
	}
	return true
}

func reconnectWaitSessionValue(t *testing.T, d *driverHandle, mark int, sessionID string, topics []string, timeout time.Duration) {
	t.Helper()
	reconnectExpectAfter(t, d, mark, fmt.Sprintf("session_value for session %q with topics %v", sessionID, topics), func(ev lineproto.Event) bool {
		return ev.Event == "session_value" && ev.SessionID == sessionID && reconnectTopicsMatch(ev.SessionTopics, topics)
	}, timeout)
}

func reconnectWaitRegisteredAgain(t *testing.T, d *driverHandle, mark int, timeout time.Duration) {
	t.Helper()
	reconnectExpectAfter(t, d, mark, "registered event after a lost stream", func(ev lineproto.Event) bool {
		return ev.Event == "registered" && !ev.First
	}, timeout)
}

// reconnectStartSecondDriver starts the second driver of a session scenario:
// a plain agent in t1, t2 and t3 that lists the agents of those topics, and
// session-bound agents that create other processes' session entries.
func reconnectStartSecondDriver(t *testing.T, s *scenario, lang *language) *driverHandle {
	t.Helper()
	d := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	if result := d.Do(lineproto.Command{
		Cmd:      "register",
		ID:       "observer-register",
		Agent:    "a",
		Name:     "observer",
		StableID: "observer-1",
		Topics:   []string{"t1", "t2", "t3"},
		Handler:  "accept",
	}); !result.OK {
		t.Fatalf("registering the observer = %+v, want ok", result)
	}
	d.Do(lineproto.Command{Cmd: "wait_registered", ID: "observer-wait", Agent: "a", TimeoutMS: 15000})
	for i, topic := range []string{"t1", "t2", "t3"} {
		joined := d.Do(lineproto.Command{Cmd: "join", ID: "observer-join-" + itoa(i), Agent: "a", Topic: topic, TimeoutMS: 10000})
		if !joined.OK || !contains(joined.Joined, topic) {
			t.Fatalf("the observer joining %q = %+v, want ok and the topic listed", topic, joined)
		}
	}
	return d
}

func reconnectAddSessionEntry(t *testing.T, d *driverHandle, entry reconnectOtherEntry) {
	t.Helper()
	report := reconnectSessionReport(entry.pid, entry.startedAt, entry.sessionID, "")
	if result := d.Do(lineproto.Command{
		Cmd:      "register",
		ID:       entry.key + "-register",
		Agent:    entry.key,
		Name:     entry.name,
		StableID: entry.stableID,
		Handler:  "accept",
		Session:  &report,
	}); !result.OK {
		t.Fatalf("registering the other process %s = %+v, want ok", entry.key, result)
	}
	d.Do(lineproto.Command{Cmd: "wait_registered", ID: entry.key + "-wait", Agent: entry.key, TimeoutMS: 15000})
	joined := d.Do(lineproto.Command{Cmd: "join", ID: entry.key + "-join", Agent: entry.key, Topic: entry.topic, TimeoutMS: 10000})
	if !joined.OK || !contains(joined.Joined, entry.topic) {
		t.Fatalf("the other process %s joining %q = %+v, want ok and the topic listed", entry.key, entry.topic, joined)
	}
}

func reconnectStartForwardSession(t *testing.T, s *scenario, lang *language, report lineproto.SessionReport, topic string) (*driverHandle, string) {
	t.Helper()
	d := s.StartDriver(lang, driverOptions{Forward: true})
	if result := d.Do(lineproto.Command{
		Cmd:      "register",
		ID:       "main-register",
		Agent:    "a",
		Name:     "alpha",
		StableID: "alpha-1",
		Handler:  "accept",
		Session:  &report,
	}); !result.OK {
		t.Fatalf("registering the session-bound agent = %+v, want ok", result)
	}
	d.Do(lineproto.Command{Cmd: "wait_registered", ID: "main-wait", Agent: "a", TimeoutMS: 15000})
	joined := d.Do(lineproto.Command{Cmd: "join", ID: "main-join", Agent: "a", Topic: topic, TimeoutMS: 10000})
	if !joined.OK || !contains(joined.Joined, topic) {
		t.Fatalf("the session-bound agent joining %q = %+v, want ok and the topic listed", topic, joined)
	}
	state := d.Do(lineproto.Command{Cmd: "state", ID: "main-state", Agent: "a"})
	if state.Phase != "registered" || state.Address == "" {
		t.Fatalf("the session-bound agent's state = %+v, want registered with an address", state)
	}
	return d, state.Address
}

func reconnectHasAddress(entries []agentListing, address string) bool {
	for _, entry := range entries {
		if entry.address == address {
			return true
		}
	}
	return false
}

// reconnectPollMembership waits until the observer lists the agent in every
// wantIn topic and in none of the wantOut topics.
func reconnectPollMembership(t *testing.T, observer *driverHandle, address string, wantIn, wantOut []string, timeout time.Duration) {
	t.Helper()
	seen := map[string]bool{}
	topics := make([]string, 0, len(wantIn)+len(wantOut))
	for _, topic := range append(append([]string{}, wantIn...), wantOut...) {
		if !seen[topic] {
			seen[topic] = true
			topics = append(topics, topic)
		}
	}
	deadline := time.Now().Add(timeout)
	var last map[string][]agentListing
	for {
		last = make(map[string][]agentListing, len(topics))
		for _, topic := range topics {
			last[topic] = listAgentsIn(t, observer, topic, "")
		}
		ok := true
		for _, topic := range wantIn {
			if !reconnectHasAddress(last[topic], address) {
				ok = false
				break
			}
		}
		if ok {
			for _, topic := range wantOut {
				if reconnectHasAddress(last[topic], address) {
					ok = false
					break
				}
			}
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the agent %q is not in %v and out of %v within %s; last listings: %v", address, wantIn, wantOut, timeout, last)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// reconnectRunCutCase runs one REQ-sdk-009 case: the session-bound agent in t1
// has its stream cut with a session carrying the change, and registers again
// in wantTopics and in none of forbidden.
func reconnectRunCutCase(t *testing.T, lang *language, entries []reconnectOtherEntry, newSessionID, continuedFrom string, wantTopics, forbidden []string) {
	t.Helper()
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})
	second := reconnectStartSecondDriver(t, s, lang)
	for _, entry := range entries {
		reconnectAddSessionEntry(t, second, entry)
	}

	initial := reconnectSessionReport(reconnectMainPID, reconnectMainStarted, "S", "")
	main, address := reconnectStartForwardSession(t, s, lang, initial, "t1")
	reconnectPollMembership(t, second, address, []string{"t1"}, nil, 15*time.Second)

	mark := len(main.Events())
	changed := reconnectSessionReport(reconnectMainPID, reconnectMainStarted, newSessionID, continuedFrom)
	cut := main.Do(lineproto.Command{Cmd: "cut_stream", ID: "cut-stream", Agent: "a", Session: &changed})
	if !cut.OK {
		t.Fatalf("cut_stream = %+v, want ok", cut)
	}
	reconnectWaitRegisteredAgain(t, main, mark, 30*time.Second)
	reconnectWaitSessionValue(t, main, mark, newSessionID, wantTopics, 30*time.Second)
	reconnectPollMembership(t, second, address, wantTopics, forbidden, 30*time.Second)

	// Topic calls and the recovery round are serialized by the agent's lock, so
	// joining sync after the recovery round gives a value whose topics are
	// exactly wantTopics plus sync; a later forbidden topic would show here.
	mark = len(main.Events())
	joinedSync := main.Do(lineproto.Command{Cmd: "join", ID: "join-sync", Agent: "a", Topic: "sync", TimeoutMS: 10000})
	if !joinedSync.OK || !contains(joinedSync.Joined, "sync") {
		t.Fatalf("joining sync = %+v, want ok and the topic listed", joinedSync)
	}
	withSync := append(append([]string{}, wantTopics...), "sync")
	reconnectWaitSessionValue(t, main, mark, newSessionID, withSync, 20*time.Second)

	main.Exit()
	second.Exit()
}

func testSessionNewSessionIDOtherProcess(t *testing.T, lang *language) {
	reconnectRunCutCase(t, lang, []reconnectOtherEntry{{
		key:       "other-x",
		name:      "other-x",
		stableID:  "other-x-1",
		pid:       reconnectOtherXPID,
		startedAt: reconnectOtherXStarted,
		sessionID: "X",
		topic:     "t2",
	}}, "X", "", []string{"t2"}, []string{"t1"})
}

func testSessionNewSessionIDNoEntry(t *testing.T, lang *language) {
	reconnectRunCutCase(t, lang, nil, "X", "", []string{"t1"}, []string{"t2", "t3"})
}

func testSessionContinuedFromOtherProcess(t *testing.T, lang *language) {
	reconnectRunCutCase(t, lang, []reconnectOtherEntry{
		{
			key:       "other-x",
			name:      "other-x",
			stableID:  "other-x-1",
			pid:       reconnectOtherXPID,
			startedAt: reconnectOtherXStarted,
			sessionID: "X",
			topic:     "t2",
		},
		{
			key:       "other-y",
			name:      "other-y",
			stableID:  "other-y-1",
			pid:       reconnectOtherYPID,
			startedAt: reconnectOtherYStarted,
			sessionID: "Y",
			topic:     "t3",
		},
	}, "X", "Y", []string{"t3"}, []string{"t1", "t2"})
}

func testSessionContinuedFromNoEntry(t *testing.T, lang *language) {
	reconnectRunCutCase(t, lang, []reconnectOtherEntry{{
		key:       "other-x",
		name:      "other-x",
		stableID:  "other-x-1",
		pid:       reconnectOtherXPID,
		startedAt: reconnectOtherXStarted,
		sessionID: "X",
		topic:     "t2",
	}}, "X", "Y", []string{"t1"}, []string{"t2", "t3"})
}

func testSessionReportAndCutBack(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})
	second := reconnectStartSecondDriver(t, s, lang)

	initial := reconnectSessionReport(reconnectMainPID, reconnectMainStarted, "S", "")
	main, address := reconnectStartForwardSession(t, s, lang, initial, "t1")
	reconnectPollMembership(t, second, address, []string{"t1"}, nil, 15*time.Second)

	// Reporting a fresh session id while registered keeps the agent in t1.
	mark := len(main.Events())
	fresh := reconnectSessionReport(reconnectMainPID, reconnectMainStarted, "X", "")
	reported := main.Do(lineproto.Command{Cmd: "report_session", ID: "report-fresh", Agent: "a", Session: &fresh})
	if !reported.OK {
		t.Fatalf("report_session with a fresh session id = %+v, want ok", reported)
	}
	reconnectWaitSessionValue(t, main, mark, "X", []string{"t1"}, 20*time.Second)
	reconnectPollMembership(t, second, address, []string{"t1"}, []string{"t2"}, 15*time.Second)

	// Joining t2 adds it to the fresh key's value.
	mark = len(main.Events())
	joined := main.Do(lineproto.Command{Cmd: "join", ID: "join-t2", Agent: "a", Topic: "t2", TimeoutMS: 10000})
	if !joined.OK || !contains(joined.Joined, "t2") {
		t.Fatalf("joining t2 under the fresh session id = %+v, want ok and the topic listed", joined)
	}
	reconnectWaitSessionValue(t, main, mark, "X", []string{"t1", "t2"}, 20*time.Second)
	reconnectPollMembership(t, second, address, []string{"t1", "t2"}, nil, 15*time.Second)

	// Cutting the stream back to S returns the agent to S's held topics, t1.
	mark = len(main.Events())
	back := reconnectSessionReport(reconnectMainPID, reconnectMainStarted, "S", "")
	cut := main.Do(lineproto.Command{Cmd: "cut_stream", ID: "cut-back", Agent: "a", Session: &back})
	if !cut.OK {
		t.Fatalf("cut_stream back to S = %+v, want ok", cut)
	}
	reconnectWaitRegisteredAgain(t, main, mark, 30*time.Second)
	reconnectWaitSessionValue(t, main, mark, "S", []string{"t1"}, 30*time.Second)
	reconnectPollMembership(t, second, address, []string{"t1"}, []string{"t2"}, 30*time.Second)

	// Joining sync after the cut-back and recovery round gives a value whose
	// topics are exactly t1 plus sync; a later t2 from the recovery round would
	// show here.
	mark = len(main.Events())
	joinedSync := main.Do(lineproto.Command{Cmd: "join", ID: "join-sync", Agent: "a", Topic: "sync", TimeoutMS: 10000})
	if !joinedSync.OK || !contains(joinedSync.Joined, "sync") {
		t.Fatalf("joining sync after the cut-back = %+v, want ok and the topic listed", joinedSync)
	}
	reconnectWaitSessionValue(t, main, mark, "S", []string{"t1", "sync"}, 20*time.Second)

	main.Exit()
	second.Exit()
}
