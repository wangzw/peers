//go:build conformance

package conformance

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/conformance/lineproto"
)

// TestConformanceSession runs the session-bound agent scenarios: the values the
// Broker sends for a session key, the session memory across a Broker restart,
// the configured scan interval, and the SDK program cases of the session topic
// requirements.
func TestConformanceSession(t *testing.T) {
	forEachLanguage(t, "session-values", testSessionValues)
	forEachLanguage(t, "scan-interval", testSessionScanInterval)
	forEachLanguage(t, "topics-036", testSessionTopics036)
	forEachLanguage(t, "topics-038", testSessionTopics038)
	forEachLanguage(t, "topics-039", testSessionTopics039)
	forEachLanguage(t, "topics-040", testSessionTopics040)
	forEachLanguage(t, "topics-041", testSessionTopics041)
}

// testSessionValues checks the session values of an agent bound to its
// session, the report of a changed session id, the value after a Broker
// restart, and the memory a new agent of the same driver brings back.
func testSessionValues(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	broker := s.StartBroker(brokerOptions{Config: map[string]string{
		"topics.auto_join":             "true",
		"broker.session_scan_interval": "5s",
	}})
	driver := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})

	const (
		pid        = int64(41001)
		startedAt  = int64(1700000000100)
		sessionOne = "session-values-one"
		sessionTwo = "session-values-two"
	)
	first := startSessionAgent(t, driver, "a", "alpha", "alpha-1", &lineproto.SessionReport{
		PID: pid, StartedAtMS: startedAt, SessionID: sessionOne,
	})
	checkSessionValue(t, first, "alpha", sessionOne)
	state := agentState(t, driver, "a")
	if state.Phase != "registered" || !state.AutoJoin || state.SessionScanIntervalMS != 5000 {
		t.Errorf("alpha's state = %+v, want registered, auto_join true and session_scan_interval_ms 5000", state)
	}
	if joined := joinedTopics(t, driver, "a"); len(joined) != 0 {
		t.Errorf("alpha's joined topics after registration = %v, want none", joined)
	}
	checkNoDefaultTopic(t, driver, "a", "join")

	mark := len(driver.Events())
	join := driver.Do(lineproto.Command{Cmd: "join", ID: "join-t1", Agent: "a", Topic: "t1", TimeoutMS: 10000})
	if !join.OK || !contains(join.Joined, "t1") {
		t.Fatalf("join t1 = %+v, want ok with t1 joined", join)
	}
	value := waitSessionValue(t, driver, mark, "a", sessionOne, 15*time.Second)
	checkSessionValue(t, value, "alpha", sessionOne, "t1")
	if joined := joinedTopics(t, driver, "a"); !sameStringSet(joined, "t1") {
		t.Errorf("alpha's joined topics after join t1 = %v, want only t1", joined)
	}

	mark = len(driver.Events())
	report := driver.Do(lineproto.Command{
		Cmd:     "report_session",
		ID:      "report-session-two",
		Agent:   "a",
		Session: &lineproto.SessionReport{PID: pid, StartedAtMS: startedAt, SessionID: sessionTwo},
	})
	if !report.OK {
		t.Fatalf("report_session with %s = %+v, want ok", sessionTwo, report)
	}
	value = waitSessionValue(t, driver, mark, "a", sessionTwo, 15*time.Second)
	checkSessionValue(t, value, "alpha", sessionTwo, "t1")
	checkNoReRegistration(t, driver, mark, "a")
	if joined := joinedTopics(t, driver, "a"); !sameStringSet(joined, "t1") {
		t.Errorf("alpha's joined topics after report_session = %v, want only t1", joined)
	}

	mark = len(driver.Events())
	broker.Restart()
	waitEventAfter(t, driver, mark, "alpha's registration after the Broker restart", func(ev lineproto.Event) bool {
		return ev.Event == "registered" && ev.Agent == "a" && !ev.First
	}, 60*time.Second)
	value = waitSessionValue(t, driver, mark, "a", sessionTwo, 30*time.Second)
	checkSessionValue(t, value, "alpha", sessionTwo, "t1")
	if value.UpdatedAtMS <= 0 {
		t.Errorf("the session value after the Broker restart has updated_at_ms %d, want a positive time", value.UpdatedAtMS)
	}
	if joined := joinedTopics(t, driver, "a"); !sameStringSet(joined, "t1") {
		t.Errorf("alpha's joined topics after the Broker restart = %v, want only t1", joined)
	}
	nonRegisteredStates := 0
	for _, ev := range driver.Events()[mark:] {
		if ev.Event == "state" && ev.Agent == "a" && ev.Phase != "registered" {
			nonRegisteredStates++
			if ev.SessionScanIntervalMS != 0 {
				t.Errorf("alpha's %s state event after the Broker restart carries session_scan_interval_ms %d, want 0", ev.Phase, ev.SessionScanIntervalMS)
			}
		}
	}
	if nonRegisteredStates == 0 {
		t.Errorf("alpha had no non-registered state event after the Broker restart, want at least one")
	}

	memory := readSessionMemory(t, driver, "a")
	checkSessionMemory(t, memory, "alpha", sessionTwo, "t1")
	if memory.UpdatedAtMS != value.UpdatedAtMS {
		t.Errorf("session_memory updated_at_ms = %d, want the last value's %d", memory.UpdatedAtMS, value.UpdatedAtMS)
	}

	closeAgent(t, driver, "a")
	broker.Restart()

	mark = len(driver.Events())
	registerAgain := driver.Do(lineproto.Command{
		Cmd:           "register",
		ID:            "register-alpha-again",
		Agent:         "a",
		Name:          "alpha",
		StableID:      "alpha-2",
		Handler:       "accept",
		Session:       &lineproto.SessionReport{PID: pid, StartedAtMS: startedAt, SessionID: sessionTwo},
		SessionMemory: &memory,
	})
	if !registerAgain.OK {
		t.Fatalf("registering alpha again with the session memory = %+v, want ok", registerAgain)
	}
	if wait := driver.Do(lineproto.Command{Cmd: "wait_registered", ID: "wait-alpha-again", Agent: "a", TimeoutMS: 20000}); !wait.OK {
		t.Fatalf("wait_registered for alpha again = %+v, want ok", wait)
	}
	waitEventAfter(t, driver, mark, "alpha's registration with the session memory", func(ev lineproto.Event) bool {
		return ev.Event == "registered" && ev.Agent == "a"
	}, 20*time.Second)
	value = waitSessionValue(t, driver, mark, "a", sessionTwo, 20*time.Second)
	checkSessionValue(t, value, "alpha", sessionTwo, "t1")
	if joined := joinedTopics(t, driver, "a"); !sameStringSet(joined, "t1") {
		t.Errorf("alpha's joined topics with the session memory = %v, want only t1", joined)
	}

	driver.Exit()
}

// testSessionScanInterval checks the scan interval the Broker sends: its
// default, its change through config set for registrations after the change,
// and the refusal of values outside its range.
func testSessionScanInterval(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	broker := s.StartBroker(brokerOptions{})
	driver := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})

	mark := len(driver.Events())
	startSessionAgent(t, driver, "early", "early", "early-1", &lineproto.SessionReport{
		PID: 42001, StartedAtMS: 1700000000200, SessionID: "scan-interval-early",
	})
	if ev := waitStateEvent(t, driver, mark, "early", "registered", 20*time.Second); ev.SessionScanIntervalMS != 30000 {
		t.Errorf("the early agent's registered state event carries session_scan_interval_ms %d, want 30000", ev.SessionScanIntervalMS)
	}
	checkStateInterval(t, driver, "early", 30000)

	if out, err := broker.SetConfig("broker.session_scan_interval", "5s"); err != nil {
		t.Fatalf("setting broker.session_scan_interval to 5s: %v: %s", err, out)
	}

	mark = len(driver.Events())
	startSessionAgent(t, driver, "late", "late", "late-1", &lineproto.SessionReport{
		PID: 42002, StartedAtMS: 1700000000201, SessionID: "scan-interval-late",
	})
	if ev := waitStateEvent(t, driver, mark, "late", "registered", 20*time.Second); ev.SessionScanIntervalMS != 5000 {
		t.Errorf("the late agent's registered state event carries session_scan_interval_ms %d, want 5000", ev.SessionScanIntervalMS)
	}
	checkStateInterval(t, driver, "late", 5000)
	checkStateInterval(t, driver, "early", 30000)

	for _, value := range []string{"4s", "2h"} {
		if out, err := broker.SetConfig("broker.session_scan_interval", value); err == nil {
			t.Errorf("setting broker.session_scan_interval to %s succeeded: %s", value, out)
		}
	}
	checkStateInterval(t, driver, "late", 5000)
	checkStateInterval(t, driver, "early", 30000)

	driver.Exit()
}

// testSessionTopics036 runs the SDK program sentence of REQ-topics-036's
// acceptance: an agent registered with another process's ended session id
// shares that session's topics.
func testSessionTopics036(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})

	other := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	registerPlainAgent(t, other, "a", "observer", "observer-1", "t1")

	const (
		otherPID     = int64(43001)
		otherStarted = int64(1700000000301)
		targetPID    = int64(43002)
		targetStart  = int64(1700000000302)
		sessionID    = "topics-036-session"
	)
	startSessionAgent(t, other, "other", "session-a", "session-a-1", &lineproto.SessionReport{
		PID: otherPID, StartedAtMS: otherStarted, SessionID: sessionID,
	})
	mark := len(other.Events())
	joinTopics(t, other, "other", "t1")
	value := waitSessionValue(t, other, mark, "other", sessionID, 15*time.Second)
	checkSessionValue(t, value, "session-a", sessionID, "t1")
	otherAddress := agentAddress(t, other, "other")
	pollAgentIn(t, other, "t1", func(entry agentListing) bool { return entry.address == otherAddress }, 15*time.Second)
	closeAgent(t, other, "other")
	waitAgentAbsent(t, other, "t1", otherAddress, 20*time.Second)

	program := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	value = startSessionAgent(t, program, "a", "worker", "worker-1", &lineproto.SessionReport{
		PID: targetPID, StartedAtMS: targetStart, SessionID: sessionID,
	})
	checkSessionValue(t, value, "worker", sessionID, "t1")
	if joined := joinedTopics(t, program, "a"); !sameStringSet(joined, "t1") {
		t.Errorf("the agent registered with session A's id is in topics %v, want only t1", joined)
	}
	targetAddress := agentAddress(t, program, "a")
	pollAgentIn(t, other, "t1", func(entry agentListing) bool { return entry.address == targetAddress }, 15*time.Second)

	program.Exit()
	other.Exit()
}

// testSessionTopics038 runs the SDK program sentence of REQ-topics-038's
// acceptance: a registered agent reporting another process's ended session id
// in t1 moves from t2 to t1 while its stream stays open.
func testSessionTopics038(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})

	other := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	registerPlainAgent(t, other, "a", "observer", "observer-1", "t1", "t2")

	const (
		xPID        = int64(43101)
		xStarted    = int64(1700000000311)
		xSession    = "topics-038-x"
		targetPID   = int64(43102)
		targetStart = int64(1700000000312)
		targetSess  = "topics-038-target"
	)
	startSessionAgent(t, other, "other", "session-x", "session-x-1", &lineproto.SessionReport{
		PID: xPID, StartedAtMS: xStarted, SessionID: xSession,
	})
	mark := len(other.Events())
	joinTopics(t, other, "other", "t1")
	value := waitSessionValue(t, other, mark, "other", xSession, 15*time.Second)
	checkSessionValue(t, value, "session-x", xSession, "t1")
	xAddress := agentAddress(t, other, "other")
	pollAgentIn(t, other, "t1", func(entry agentListing) bool { return entry.address == xAddress }, 15*time.Second)
	closeAgent(t, other, "other")
	waitAgentAbsent(t, other, "t1", xAddress, 20*time.Second)

	program := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	value = startSessionAgent(t, program, "a", "worker", "worker-1", &lineproto.SessionReport{
		PID: targetPID, StartedAtMS: targetStart, SessionID: targetSess,
	})
	checkSessionValue(t, value, "worker", targetSess)

	mark = len(program.Events())
	joinTopics(t, program, "a", "t2")
	value = waitSessionValue(t, program, mark, "a", targetSess, 15*time.Second)
	checkSessionValue(t, value, "worker", targetSess, "t2")
	if joined := joinedTopics(t, program, "a"); !sameStringSet(joined, "t2") {
		t.Errorf("the agent's joined topics before reporting session X's id = %v, want only t2", joined)
	}
	targetAddress := agentAddress(t, program, "a")
	pollAgentIn(t, other, "t2", func(entry agentListing) bool { return entry.address == targetAddress }, 15*time.Second)

	mark = len(program.Events())
	report := program.Do(lineproto.Command{
		Cmd:   "report_session",
		ID:    "report-session-x",
		Agent: "a",
		Session: &lineproto.SessionReport{
			PID: targetPID, StartedAtMS: targetStart, SessionID: xSession,
		},
	})
	if !report.OK {
		t.Fatalf("report_session with session X's id = %+v, want ok", report)
	}
	value = waitSessionValue(t, program, mark, "a", xSession, 15*time.Second)
	checkSessionValue(t, value, "worker", xSession, "t1")
	checkNoReRegistration(t, program, mark, "a")
	if joined := joinedTopics(t, program, "a"); !sameStringSet(joined, "t1") {
		t.Errorf("the agent's joined topics after reporting session X's id = %v, want only t1", joined)
	}
	pollAgentIn(t, other, "t1", func(entry agentListing) bool { return entry.address == targetAddress }, 15*time.Second)
	if list := listAgentsIn(t, other, "t2", ""); listedAddress(list, targetAddress) {
		t.Errorf("the agent is still listed in t2 after reporting session X's id")
	}

	program.Exit()
	other.Exit()
}

// testSessionTopics039 runs the SDK program sentence of REQ-topics-039's
// acceptance: a registered agent reporting a fresh session id stays in t1.
func testSessionTopics039(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})

	observer := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	registerPlainAgent(t, observer, "a", "observer", "observer-1", "t1")

	program := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	const (
		pid        = int64(43201)
		startedAt  = int64(1700000000321)
		sessionOne = "topics-039-one"
		sessionTwo = "topics-039-two"
	)
	value := startSessionAgent(t, program, "a", "worker", "worker-1", &lineproto.SessionReport{
		PID: pid, StartedAtMS: startedAt, SessionID: sessionOne,
	})
	checkSessionValue(t, value, "worker", sessionOne)

	mark := len(program.Events())
	joinTopics(t, program, "a", "t1")
	value = waitSessionValue(t, program, mark, "a", sessionOne, 15*time.Second)
	checkSessionValue(t, value, "worker", sessionOne, "t1")
	if joined := joinedTopics(t, program, "a"); !sameStringSet(joined, "t1") {
		t.Errorf("the agent's joined topics before reporting a fresh session id = %v, want only t1", joined)
	}
	targetAddress := agentAddress(t, program, "a")
	pollAgentIn(t, observer, "t1", func(entry agentListing) bool { return entry.address == targetAddress }, 15*time.Second)

	mark = len(program.Events())
	report := program.Do(lineproto.Command{
		Cmd:   "report_session",
		ID:    "report-fresh-session",
		Agent: "a",
		Session: &lineproto.SessionReport{
			PID: pid, StartedAtMS: startedAt, SessionID: sessionTwo,
		},
	})
	if !report.OK {
		t.Fatalf("report_session with the fresh session id = %+v, want ok", report)
	}
	value = waitSessionValue(t, program, mark, "a", sessionTwo, 15*time.Second)
	checkSessionValue(t, value, "worker", sessionTwo, "t1")
	checkNoReRegistration(t, program, mark, "a")
	if joined := joinedTopics(t, program, "a"); !sameStringSet(joined, "t1") {
		t.Errorf("the agent's joined topics after reporting the fresh session id = %v, want only t1", joined)
	}
	pollAgentIn(t, observer, "t1", func(entry agentListing) bool { return entry.address == targetAddress }, 15*time.Second)

	program.Exit()
	observer.Exit()
}

// testSessionTopics040 runs the SDK program sentence of REQ-topics-040's
// acceptance: an SDK program in a git repository with an origin joins no
// default topic, and topic calls without a name fail locally.
func testSessionTopics040(t *testing.T, lang *language) {
	const (
		repoOrigin = "https://github.com/org/repo"
		repoTopic  = "github.com/org/repo"
	)
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{Config: map[string]string{"topics.auto_join": "true"}})
	repo := s.storePath("topics-040-repo")
	createRepository(t, s, repo, repoOrigin)

	observer := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	registerPlainAgent(t, observer, "a", "observer", "observer-1", repoTopic)

	program := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost, Dir: repo})
	value := startSessionAgent(t, program, "a", "worker", "worker-1", &lineproto.SessionReport{
		PID: 43301, StartedAtMS: 1700000000331, SessionID: "topics-040-fresh",
	})
	checkSessionValue(t, value, "worker", "topics-040-fresh")
	state := agentState(t, program, "a")
	if state.Phase != "registered" || !state.AutoJoin {
		t.Errorf("the agent's state = %+v, want registered with auto_join on", state)
	}
	if state.Address == "" {
		t.Fatalf("the agent has no address")
	}
	if joined := joinedTopics(t, program, "a"); len(joined) != 0 {
		t.Errorf("the agent's joined topics = %v, want none", joined)
	}
	if list := listAgentsIn(t, observer, repoTopic, ""); listedAddress(list, state.Address) {
		t.Errorf("the observer sees the agent in %q, want the agent in no topic", repoTopic)
	}
	checkNoDefaultTopic(t, program, "a", "join", "leave")
	if joined := joinedTopics(t, program, "a"); len(joined) != 0 {
		t.Errorf("the agent's joined topics after the refused calls = %v, want none", joined)
	}

	program.Exit()
	observer.Exit()
}

// testSessionTopics041 runs the SDK program sentence of REQ-topics-041's
// acceptance: a session entry with the same process id and another start time
// is not the same process, while the same process's ended session key gives
// its topics to a fresh session id.
func testSessionTopics041(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})

	observer := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	registerPlainAgent(t, observer, "a", "observer", "observer-1", "t1")

	program := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	const (
		pid       = int64(43401)
		startedAt = int64(1700000000341)
		otherTime = int64(1700000000342)
		sessionA  = "topics-041-a"
		sessionB  = "topics-041-b"
		sessionC  = "topics-041-c"
	)
	startSessionAgent(t, program, "a", "worker-a", "worker-a-1", &lineproto.SessionReport{
		PID: pid, StartedAtMS: startedAt, SessionID: sessionA,
	})
	mark := len(program.Events())
	joinTopics(t, program, "a", "t1")
	value := waitSessionValue(t, program, mark, "a", sessionA, 15*time.Second)
	checkSessionValue(t, value, "worker-a", sessionA, "t1")
	aAddress := agentAddress(t, program, "a")
	pollAgentIn(t, observer, "t1", func(entry agentListing) bool { return entry.address == aAddress }, 15*time.Second)
	closeAgent(t, program, "a")
	waitAgentAbsent(t, observer, "t1", aAddress, 20*time.Second)

	value = startSessionAgent(t, program, "b", "worker-b", "worker-b-1", &lineproto.SessionReport{
		PID: pid, StartedAtMS: otherTime, SessionID: sessionB,
	})
	checkSessionValue(t, value, "worker-b", sessionB)
	if joined := joinedTopics(t, program, "b"); len(joined) != 0 {
		t.Errorf("the agent with another start time joined %v, want no topic", joined)
	}
	bAddress := agentAddress(t, program, "b")
	if list := listAgentsIn(t, observer, "t1", ""); listedAddress(list, bAddress) {
		t.Errorf("the observer sees the agent with another start time in t1, want it in no topic")
	}

	value = startSessionAgent(t, program, "c", "worker-c", "worker-c-1", &lineproto.SessionReport{
		PID: pid, StartedAtMS: startedAt, SessionID: sessionC,
	})
	checkSessionValue(t, value, "worker-c", sessionC, "t1")
	if joined := joinedTopics(t, program, "c"); !sameStringSet(joined, "t1") {
		t.Errorf("the agent with the same process joined %v, want only t1", joined)
	}
	cAddress := agentAddress(t, program, "c")
	pollAgentIn(t, observer, "t1", func(entry agentListing) bool { return entry.address == cAddress }, 15*time.Second)

	program.Exit()
	observer.Exit()
}

// checkNoDefaultTopic checks that each topic call without a name fails locally
// with the no-default-topic error.
func checkNoDefaultTopic(t *testing.T, d *driverHandle, agent string, cmds ...string) {
	t.Helper()
	for _, cmd := range cmds {
		result := d.Do(lineproto.Command{Cmd: cmd, ID: d.nextID(agent + "-" + cmd + "-without-name"), Agent: agent})
		if result.OK || result.Sentinel != "invalid_argument" || !strings.HasSuffix(result.Error, "this agent has no default topic; pass a topic name") {
			t.Errorf("%s without a name = %+v, want a local invalid_argument refusal stating there is no default topic", cmd, result)
		}
	}
}

// startSessionAgent registers a session-bound agent, waits until it is
// registered, and returns its first session value event.
func startSessionAgent(t *testing.T, d *driverHandle, agent, name, stableID string, report *lineproto.SessionReport) lineproto.Event {
	t.Helper()
	mark := len(d.Events())
	result := d.Do(lineproto.Command{
		Cmd: "register", ID: d.nextID(agent + "-register"), Agent: agent,
		Name: name, StableID: stableID, Handler: "accept", Session: report,
	})
	if !result.OK {
		t.Fatalf("registering session-bound agent %q = %+v, want ok", agent, result)
	}
	wait := d.Do(lineproto.Command{Cmd: "wait_registered", ID: d.nextID(agent + "-wait"), Agent: agent, TimeoutMS: 15000})
	if !wait.OK {
		t.Fatalf("wait_registered for agent %q = %+v, want ok", agent, wait)
	}
	waitEventAfter(t, d, mark, "the registered event of agent "+agent, func(ev lineproto.Event) bool {
		return ev.Event == "registered" && ev.Agent == agent && ev.First
	}, 20*time.Second)
	return waitSessionValue(t, d, mark, agent, report.SessionID, 20*time.Second)
}

// registerPlainAgent registers a plain agent, waits until it is registered,
// joins the topics and returns the agent's address.
func registerPlainAgent(t *testing.T, d *driverHandle, agent, name, stableID string, topics ...string) string {
	t.Helper()
	mark := len(d.Events())
	result := d.Do(lineproto.Command{
		Cmd: "register", ID: d.nextID(agent + "-register"), Agent: agent,
		Name: name, StableID: stableID, Handler: "accept",
	})
	if !result.OK {
		t.Fatalf("registering plain agent %q = %+v, want ok", agent, result)
	}
	wait := d.Do(lineproto.Command{Cmd: "wait_registered", ID: d.nextID(agent + "-wait"), Agent: agent, TimeoutMS: 15000})
	if !wait.OK {
		t.Fatalf("wait_registered for agent %q = %+v, want ok", agent, wait)
	}
	waitEventAfter(t, d, mark, "the registered event of agent "+agent, func(ev lineproto.Event) bool {
		return ev.Event == "registered" && ev.Agent == agent
	}, 20*time.Second)
	joinTopics(t, d, agent, topics...)
	return agentAddress(t, d, agent)
}

// joinTopics joins each topic for an agent.
func joinTopics(t *testing.T, d *driverHandle, agent string, topics ...string) {
	t.Helper()
	for _, topic := range topics {
		result := d.Do(lineproto.Command{Cmd: "join", ID: d.nextID(agent + "-join"), Agent: agent, Topic: topic, TimeoutMS: 10000})
		if !result.OK || !contains(result.Joined, topic) {
			t.Fatalf("joining %q for agent %q = %+v, want ok with %q joined", topic, agent, result, topic)
		}
	}
}

// joinedTopics returns the topics list_topics reports for an agent.
func joinedTopics(t *testing.T, d *driverHandle, agent string) []string {
	t.Helper()
	result := d.Do(lineproto.Command{Cmd: "list_topics", ID: d.nextID(agent + "-list-topics"), Agent: agent, TimeoutMS: 10000})
	if !result.OK {
		t.Fatalf("list_topics for agent %q = %+v, want ok", agent, result)
	}
	return result.Joined
}

// agentState sends the state command for an agent and returns its result.
func agentState(t *testing.T, d *driverHandle, agent string) lineproto.Event {
	t.Helper()
	result := d.Do(lineproto.Command{Cmd: "state", ID: d.nextID(agent + "-state"), Agent: agent})
	if !result.OK {
		t.Fatalf("state for agent %q = %+v, want ok", agent, result)
	}
	return result
}

// agentAddress returns the agent's address.
func agentAddress(t *testing.T, d *driverHandle, agent string) string {
	t.Helper()
	state := agentState(t, d, agent)
	if state.Address == "" {
		t.Fatalf("agent %q has no address", agent)
	}
	return state.Address
}

// closeAgent closes an agent.
func closeAgent(t *testing.T, d *driverHandle, agent string) {
	t.Helper()
	result := d.Do(lineproto.Command{Cmd: "close", ID: d.nextID(agent + "-close"), Agent: agent})
	if !result.OK {
		t.Fatalf("close for agent %q = %+v, want ok", agent, result)
	}
}

// checkStateInterval checks the phase and scan interval of an agent's state.
func checkStateInterval(t *testing.T, d *driverHandle, agent string, wantMS int64) {
	t.Helper()
	state := agentState(t, d, agent)
	if state.Phase != "registered" {
		t.Errorf("agent %q is in phase %q, want registered", agent, state.Phase)
	}
	if state.SessionScanIntervalMS != wantMS {
		t.Errorf("agent %q carries session_scan_interval_ms %d, want %d", agent, state.SessionScanIntervalMS, wantMS)
	}
}

// waitEventAfter waits until an event at or after start matches pred and
// returns it.
func waitEventAfter(t *testing.T, d *driverHandle, start int, what string, pred func(lineproto.Event) bool, timeout time.Duration) lineproto.Event {
	t.Helper()
	var found lineproto.Event
	ok := d.waitFor(func() bool {
		events := d.Events()
		for i := start; i < len(events); i++ {
			if pred(events[i]) {
				found = events[i]
				return true
			}
		}
		return driverStopped(d)
	}, timeout)
	if err := d.protocolError(); err != nil {
		t.Fatalf("waiting for the %s: %v\n%s", what, err, d.log())
	}
	if !ok || found.Event == "" {
		t.Fatalf("the %s did not arrive within %s\n%s", what, timeout, d.log())
	}
	return found
}

// driverStopped reports whether the driver exited or failed protocol reading.
func driverStopped(d *driverHandle) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.protocolErr != nil || d.readErr != nil || d.exited
}

// waitSessionValue waits for a session_value event of an agent and session id.
func waitSessionValue(t *testing.T, d *driverHandle, start int, agent, sessionID string, timeout time.Duration) lineproto.Event {
	t.Helper()
	return waitEventAfter(t, d, start, "session value for agent "+agent+" and session "+sessionID, func(ev lineproto.Event) bool {
		return ev.Event == "session_value" && ev.Agent == agent && ev.SessionID == sessionID
	}, timeout)
}

// checkNoReRegistration checks that after mark the agent had no registered
// event and no state event in a phase other than registered, so a
// report_session did not cut the stream and register the agent again.
func checkNoReRegistration(t *testing.T, d *driverHandle, mark int, agent string) {
	t.Helper()
	for _, ev := range d.Events()[mark:] {
		if ev.Agent != agent {
			continue
		}
		if ev.Event == "registered" {
			t.Errorf("agent %q got a registered event after report_session, want its stream not cut", agent)
		}
		if ev.Event == "state" && ev.Phase != "registered" {
			t.Errorf("agent %q got a %s state event after report_session, want its stream not cut", agent, ev.Phase)
		}
	}
}

// waitStateEvent waits for a state event of an agent in a phase.
func waitStateEvent(t *testing.T, d *driverHandle, start int, agent, phase string, timeout time.Duration) lineproto.Event {
	t.Helper()
	return waitEventAfter(t, d, start, phase+" state event of agent "+agent, func(ev lineproto.Event) bool {
		return ev.Event == "state" && ev.Agent == agent && ev.Phase == phase
	}, timeout)
}

// checkSessionValue compares a session_value event with the expected name,
// session id and topic names.
func checkSessionValue(t *testing.T, ev lineproto.Event, wantName, wantSessionID string, wantTopics ...string) {
	t.Helper()
	if ev.Event != "session_value" {
		t.Errorf("event = %q, want session_value", ev.Event)
		return
	}
	if ev.SessionID != wantSessionID {
		t.Errorf("session_value session_id = %q, want %q", ev.SessionID, wantSessionID)
	}
	if ev.Name != wantName {
		t.Errorf("session_value name = %q, want %q", ev.Name, wantName)
	}
	if !sameTopicSet(ev.SessionTopics, wantTopics...) {
		t.Errorf("session_value topics = %+v, want topics %v", ev.SessionTopics, wantTopics)
	}
}

// checkSessionMemory compares a session memory with the expected name, session
// id and topic names.
func checkSessionMemory(t *testing.T, memory lineproto.SessionValue, wantName, wantSessionID string, wantTopics ...string) {
	t.Helper()
	if memory.SessionID != wantSessionID {
		t.Errorf("session_memory session_id = %q, want %q", memory.SessionID, wantSessionID)
	}
	if memory.Name != wantName {
		t.Errorf("session_memory name = %q, want %q", memory.Name, wantName)
	}
	if !sameTopicSet(memory.Topics, wantTopics...) {
		t.Errorf("session_memory topics = %+v, want topics %v", memory.Topics, wantTopics)
	}
}

// readSessionMemory reads an agent's session memory through the driver.
func readSessionMemory(t *testing.T, d *driverHandle, agent string) lineproto.SessionValue {
	t.Helper()
	result := d.Do(lineproto.Command{Cmd: "session_memory", ID: d.nextID(agent + "-session-memory"), Agent: agent})
	if !result.OK {
		t.Fatalf("session_memory for agent %q = %+v, want ok", agent, result)
	}
	if len(result.Memory) == 0 || string(result.Memory) == "null" {
		t.Fatalf("session_memory for agent %q = %s, want a memory value", agent, result.Memory)
	}
	var memory lineproto.SessionValue
	if err := json.Unmarshal(result.Memory, &memory); err != nil {
		t.Fatalf("decoding session_memory for agent %q from %s: %v", agent, result.Memory, err)
	}
	return memory
}

// waitAgentAbsent waits until the agent is no longer listed in a topic.
func waitAgentAbsent(t *testing.T, d *driverHandle, topic, address string, timeout time.Duration) {
	t.Helper()
	ok := d.waitFor(func() bool {
		return !listedAddress(listAgentsIn(t, d, topic, ""), address)
	}, timeout)
	if !ok {
		t.Fatalf("agent %s is still listed in topic %q after %s", address, topic, timeout)
	}
}

// listedAddress reports whether an agent listing holds address.
func listedAddress(list []agentListing, address string) bool {
	for _, entry := range list {
		if entry.address == address {
			return true
		}
	}
	return false
}

// sameTopicSet reports whether the topics carry exactly the wanted names.
func sameTopicSet(topics []lineproto.SessionTopic, want ...string) bool {
	if len(topics) != len(want) {
		return false
	}
	counts := make(map[string]int, len(want))
	for _, name := range want {
		counts[name]++
	}
	for _, topic := range topics {
		if counts[topic.Name] == 0 {
			return false
		}
		counts[topic.Name]--
	}
	return true
}

// sameStringSet reports whether values hold exactly the wanted strings.
func sameStringSet(values []string, want ...string) bool {
	if len(values) != len(want) {
		return false
	}
	counts := make(map[string]int, len(want))
	for _, value := range want {
		counts[value]++
	}
	for _, value := range values {
		if counts[value] == 0 {
			return false
		}
		counts[value]--
	}
	return true
}

// createRepository writes a git repository layout in dir whose origin is
// origin, without running git so the container image needs no git binary.
func createRepository(t *testing.T, s *scenario, dir, origin string) {
	t.Helper()
	config := "[core]\n\trepositoryformatversion = 0\n\tfilemode = true\n\tbare = false\n\tlogallrefupdates = true\n" +
		"[remote \"origin\"]\n\turl = " + origin + "\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n"
	if err := s.WriteFile("conformance", filepath.Join(dir, ".git", "config"), []byte(config)); err != nil {
		t.Fatalf("writing the repository configuration: %v", err)
	}
	if err := s.WriteFile("conformance", filepath.Join(dir, ".git", "HEAD"), []byte("ref: refs/heads/main\n")); err != nil {
		t.Fatalf("writing the repository HEAD: %v", err)
	}
	if out, err := s.Exec("conformance", "mkdir", "-p", filepath.Join(dir, ".git", "objects"), filepath.Join(dir, ".git", "refs", "heads")); err != nil {
		t.Fatalf("creating the repository directories: %v: %s", err, strings.TrimSpace(out))
	}
}
