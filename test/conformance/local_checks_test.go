//go:build conformance

package conformance

import (
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/conformance/lineproto"
)

// TestConformanceLocalChecks runs the checks that need no other agent: the
// shared vectors, an empty topic name, operations before registration, and the
// stable identifier's identity.
func TestConformanceLocalChecks(t *testing.T) {
	forEachLanguage(t, "name-vectors", testNameVectorsThroughDriver)
	forEachLanguage(t, "stable-id-vectors", testStableIDVectorsThroughDriver)
	forEachLanguage(t, "empty-topic-name", testEmptyTopicName)
	forEachLanguage(t, "before-registration", testBeforeRegistration)
	forEachLanguage(t, "stable-id-identity", testStableIDIdentity)
	forEachLanguage(t, "raw-transfer-go-only", testRawTransferGoOnly)
	forEachLanguage(t, "session-local-checks", testSessionLocalChecks)
}

func testNameVectorsThroughDriver(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})
	driver := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	observer := startAgent(t, s, lang, "observer", "accept", []string{"names"})

	driver.Do(lineproto.Command{Cmd: "register", ID: "worker-register", Name: "worker", StableID: "worker-1", Topics: []string{"names"}, Handler: "accept"})
	driver.Do(lineproto.Command{Cmd: "wait_registered", ID: "worker-wait", TimeoutMS: 15000})
	workerAddress := driver.Do(lineproto.Command{Cmd: "state", ID: "worker-state"}).Address

	vectors := readVectors[nameVector](t, "testdata/names.json")
	for i, v := range vectors {
		result := driver.Do(lineproto.Command{Cmd: "check_name", ID: "check-" + itoa(i), Name: v.Name})
		if v.Error == "" {
			if !result.OK {
				t.Errorf("check_name(%q) = %+v, want a compliant name", v.Name, result)
			}
			continue
		}
		if result.OK {
			t.Errorf("check_name(%q) accepted a name the vectors refuse with %q", v.Name, v.Error)
		} else if result.Sentinel != "invalid_name" || result.Error != v.Error {
			t.Errorf("check_name(%q) = %+v, want invalid_name and %q", v.Name, result, v.Error)
		}

		// Register refuses the name locally, before anything reaches the Broker.
		registered := driver.Do(lineproto.Command{Cmd: "register", ID: "register-" + itoa(i), Name: v.Name, StableID: "candidate-" + itoa(i)})
		if registered.OK || registered.Sentinel != "invalid_name" || registered.Error != v.Error {
			t.Errorf("register(%q) = %+v, want a local invalid_name refusal with %q", v.Name, registered, v.Error)
		}
		// Rename refuses it too, and the agent keeps its address.
		renamed := driver.Do(lineproto.Command{Cmd: "rename", ID: "rename-" + itoa(i), Name: v.Name})
		if renamed.OK || renamed.Sentinel != "invalid_name" || renamed.Error != v.Error {
			t.Errorf("rename(%q) = %+v, want a local invalid_name refusal with %q", v.Name, renamed, v.Error)
		}
		if state := driver.Do(lineproto.Command{Cmd: "state", ID: "state-" + itoa(i)}); state.Address != workerAddress {
			t.Errorf("the agent's address after the refused renames = %q, want %q", state.Address, workerAddress)
		}
	}

	// The observer sees the valid agent and no agent named by a refused vector.
	pollAgentIn(t, observer, "names", func(entry agentListing) bool { return entry.address == workerAddress }, 15*time.Second)
	listed := listAgentsIn(t, observer, "names", "")
	for _, v := range vectors {
		if v.Error == "" {
			continue
		}
		for _, entry := range listed {
			if addressName(entry.address) == v.Name {
				t.Errorf("the Broker lists an agent named %q, which the vectors refuse", v.Name)
			}
		}
	}
	driver.Exit()
	observer.Exit()
}

func testStableIDVectorsThroughDriver(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	driver := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	vectors := readVectors[stableIDVector](t, "testdata/stable_ids.json")
	for i, v := range vectors {
		result := driver.Do(lineproto.Command{Cmd: "register", ID: "register-" + itoa(i), Name: "worker", StableID: v.StableID})
		if !v.OK {
			if result.OK {
				t.Errorf("Register accepted the stable identifier %q, want a refusal", v.StableID)
			} else if result.Sentinel != "invalid_argument" {
				t.Errorf("Register(%q) sentinel = %q, want invalid_argument", v.StableID, result.Sentinel)
			} else if !strings.HasSuffix(result.Error, "the stable identifier string must be 1 to 512 bytes of UTF-8 without control or format characters") {
				t.Errorf("Register(%q) error = %q, want the stable identifier rule's text", v.StableID, result.Error)
			}
			continue
		}
		if !result.OK {
			t.Errorf("Register refused the stable identifier %q: %+v", v.StableID, result)
			continue
		}
		driver.Do(lineproto.Command{Cmd: "close", ID: "close-" + itoa(i)})
	}
	driver.Exit()
}

func testEmptyTopicName(t *testing.T, lang *language) {
	s := newScenario(t, lang)

	// With no Broker the agent never registers, so a local empty-name refusal is
	// told apart from the Broker's not_registered answer: an SDK that forwards
	// the empty name gets not_registered, and the Go SDK refuses it locally.
	local := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	local.Do(lineproto.Command{Cmd: "register", ID: "register", Name: "alpha", StableID: "alpha-1", Handler: "accept"})
	if state := local.Do(lineproto.Command{Cmd: "state", ID: "state"}); state.Phase != "connecting" {
		t.Fatalf("the agent's phase = %q, want connecting with no Broker", state.Phase)
	}
	const noTopic = "this agent has no default topic; pass a topic name"
	for _, cmd := range []lineproto.Command{
		{Cmd: "join", ID: "join", Topic: ""},
		{Cmd: "join_if", ID: "join-if", Topic: ""},
		{Cmd: "leave", ID: "leave", Topic: ""},
	} {
		result := local.Do(cmd)
		if result.OK || result.Sentinel != "invalid_argument" || !strings.HasSuffix(result.Error, noTopic) {
			t.Errorf("%s with an empty topic name before registration = %+v, want a local invalid_argument refusal", cmd.Cmd, result)
		}
	}
	local.Exit()

	// A registered agent's topic send refuses an empty name locally.
	s.StartBroker(brokerOptions{})
	driver := startAgent(t, s, lang, "alpha", "accept", nil)
	sent := driver.Do(lineproto.Command{Cmd: "send_topic", ID: "send-topic", Topic: "", Text: "hi", TimeoutMS: 10000})
	if sent.OK || sent.Sentinel != "invalid_argument" || !strings.HasSuffix(sent.Error, "the topic name must not be empty") {
		t.Errorf("send_topic with an empty topic name = %+v, want invalid_argument and the topic-name text", sent)
	}
	driver.Exit()
}

func testBeforeRegistration(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	driver := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	driver.Do(lineproto.Command{Cmd: "register", ID: "register", Name: "alpha", StableID: "alpha-1", Handler: "accept"})
	state := driver.Do(lineproto.Command{Cmd: "state", ID: "state"})
	if state.Phase != "connecting" {
		t.Fatalf("the agent's phase = %q, want connecting before it registers", state.Phase)
	}

	const text = "the agent is not registered with the Broker"
	commands := []lineproto.Command{
		{Cmd: "send", ID: "send", To: "beta@hostB#abc", Text: "hi", TimeoutMS: 1000},
		{Cmd: "send_topic", ID: "send-topic", Topic: "t", Text: "hi", TimeoutMS: 1000},
		{Cmd: "join", ID: "join", Topic: "t", TimeoutMS: 1000},
		{Cmd: "join_if", ID: "join-if", Topic: "t"},
		{Cmd: "leave", ID: "leave", Topic: "t", TimeoutMS: 1000},
		{Cmd: "leave_joined", ID: "leave-joined", Topics: []string{"t"}, TimeoutMS: 1000},
		{Cmd: "list_agents", ID: "list-agents", TimeoutMS: 1000},
		{Cmd: "list_topics", ID: "list-topics", TimeoutMS: 1000},
	}
	for _, cmd := range commands {
		result := driver.Do(cmd)
		if result.OK || result.Sentinel != "not_registered" || !strings.HasSuffix(result.Error, text) {
			t.Errorf("%s before registration = %+v, want not_registered and %q", cmd.Cmd, result, text)
		}
	}
	driver.Exit()
}

func testStableIDIdentity(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})

	// Each run is a new driver process: the same stable identifier must give the
	// same unique address across runs, and a different one another address.
	run := func(id, stableID string) string {
		driver := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
		driver.Do(lineproto.Command{Cmd: "register", ID: id, Name: "alpha", StableID: stableID, Handler: "accept"})
		driver.Do(lineproto.Command{Cmd: "wait_registered", ID: id + "-wait", TimeoutMS: 15000})
		address := driver.Do(lineproto.Command{Cmd: "state", ID: id + "-state"}).UniqueAddress
		driver.Exit()
		return address
	}
	first := run("first", "same-1")
	again := run("again", "same-1")
	if first == "" || again != first {
		t.Errorf("the same stable identifier gave %q and then %q, want one non-empty unique address", first, again)
	}
	other := run("other", "other-1")
	if other == "" || other == first {
		t.Errorf("a different stable identifier gave %q, the same as %q, want another unique address", other, first)
	}
}

// testRawTransferGoOnly checks that the drivers other than the Go driver refuse
// raw_transfer, the Go driver's own command.
func testRawTransferGoOnly(t *testing.T, lang *language) {
	if lang.name == "go" {
		t.Skip("the Go driver implements raw_transfer")
	}
	s := newScenario(t, lang)
	driver := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	result := driver.Do(lineproto.Command{
		Cmd:     "raw_transfer",
		ID:      "raw",
		OfferID: "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47",
		Peer:    "peer@hostB",
		Path:    "/work/report.txt",
		Plan:    "honest",
	})
	if result.OK || !strings.Contains(result.Error, "Go") {
		t.Errorf("raw_transfer = %+v, want a refusal naming the Go driver", result)
	}
	driver.Exit()
}

const (
	localSessionIDText            = "the session id must be 1 to 256 bytes of UTF-8 without control or format characters"
	localEarlierSessionIDText     = "the earlier session id must be 1 to 256 bytes of UTF-8 without control or format characters"
	localRememberedSessionIDText  = "the remembered session id must be 1 to 256 bytes of UTF-8 without control or format characters"
	localSessionProcessText       = "the session report must give a positive process id and start time"
	localSessionSameProcessText   = "every registration of this agent must report the same process"
	localSessionWithTopicsText    = "an agent registered with its session takes its topics from the Broker; give it no topics to join"
	localMemoryWithoutSessionText = "an agent registered without its session takes no session memory"
	localNotSessionBoundText      = "this agent was registered without its session"
	localInvalidArgumentPrefix    = "invalid_argument: "
)

const (
	localSessionPID       = 4242
	localSessionStartedMS = int64(1_766_200_000_000)
)

type localSessionReportCase struct {
	name   string
	report lineproto.SessionReport
	text   string
}

func localSessionBaseReport() lineproto.SessionReport {
	return lineproto.SessionReport{PID: localSessionPID, StartedAtMS: localSessionStartedMS, SessionID: "session-S"}
}

// localSessionIDOver256Bytes is 86 three-byte characters: 258 bytes over fewer
// than 256 characters and UTF-16 code units.
var localSessionIDOver256Bytes = strings.Repeat("\u20ac", 86)

// localSessionID256Bytes is 85 three-byte characters and one ASCII character:
// exactly 256 bytes with multibyte characters.
var localSessionID256Bytes = strings.Repeat("\u20ac", 85) + "x"

func localSessionReportCases() []localSessionReportCase {
	long := strings.Repeat("x", 257)
	base := localSessionBaseReport()
	variant := func(mutate func(*lineproto.SessionReport)) lineproto.SessionReport {
		r := base
		mutate(&r)
		return r
	}
	return []localSessionReportCase{
		{"session-id-empty", variant(func(r *lineproto.SessionReport) { r.SessionID = "" }), localSessionIDText},
		{"session-id-long", variant(func(r *lineproto.SessionReport) { r.SessionID = long }), localSessionIDText},
		{"session-id-long-utf8", variant(func(r *lineproto.SessionReport) { r.SessionID = localSessionIDOver256Bytes }), localSessionIDText},
		{"session-id-control", variant(func(r *lineproto.SessionReport) { r.SessionID = "a\x01b" }), localSessionIDText},
		{"session-id-format", variant(func(r *lineproto.SessionReport) { r.SessionID = "a\u200bb" }), localSessionIDText},
		{"earlier-session-id-long", variant(func(r *lineproto.SessionReport) { r.ContinuedFrom = long }), localEarlierSessionIDText},
		{"earlier-session-id-long-utf8", variant(func(r *lineproto.SessionReport) { r.ContinuedFrom = localSessionIDOver256Bytes }), localEarlierSessionIDText},
		{"earlier-session-id-control", variant(func(r *lineproto.SessionReport) { r.ContinuedFrom = "a\x01b" }), localEarlierSessionIDText},
		{"earlier-session-id-format", variant(func(r *lineproto.SessionReport) { r.ContinuedFrom = "a\u200bb" }), localEarlierSessionIDText},
		{"process-id-zero", variant(func(r *lineproto.SessionReport) { r.PID = 0 }), localSessionProcessText},
		{"process-id-negative", variant(func(r *lineproto.SessionReport) { r.PID = -1 }), localSessionProcessText},
		{"process-id-over-uint32", variant(func(r *lineproto.SessionReport) { r.PID = 4294967296 }), localSessionProcessText},
		{"started-at-zero", variant(func(r *lineproto.SessionReport) { r.StartedAtMS = 0 }), localSessionProcessText},
		{"started-at-negative", variant(func(r *lineproto.SessionReport) { r.StartedAtMS = -1 }), localSessionProcessText},
	}
}

func localSessionMemoryCases() []struct {
	name      string
	sessionID string
} {
	return []struct {
		name      string
		sessionID string
	}{
		{"remembered-session-id-empty", ""},
		{"remembered-session-id-long", strings.Repeat("m", 257)},
		{"remembered-session-id-long-utf8", localSessionIDOver256Bytes},
		{"remembered-session-id-control", "m\x01n"},
		{"remembered-session-id-format", "m\u200bn"},
	}
}

func localSessionInvalidText(text string) string {
	return localInvalidArgumentPrefix + text
}

func expectLocalSessionRefusal(t *testing.T, label string, result lineproto.Event, text string) {
	t.Helper()
	if result.OK || result.Sentinel != "invalid_argument" || result.Error != localSessionInvalidText(text) {
		t.Errorf("%s = %+v, want invalid_argument with text %q", label, result, text)
	}
}

func localSessionRegisteredState(t *testing.T, driver *driverHandle, key, address string) {
	t.Helper()
	state := driver.Do(lineproto.Command{Cmd: "state", ID: driver.nextID("check-state"), Agent: key})
	if !state.OK || state.Phase != "registered" || state.Address != address {
		t.Errorf("after a refused report_session the agent's state = %+v, want still registered at %q", state, address)
	}
}

// localWaitSessionValue waits for a session_value event of key with sessionID.
func localWaitSessionValue(t *testing.T, d *driverHandle, start int, key, sessionID string, timeout time.Duration) lineproto.Event {
	t.Helper()
	var found lineproto.Event
	ok := d.waitFor(func() bool {
		events := d.Events()
		for i := start; i < len(events); i++ {
			if events[i].Event == "session_value" && events[i].Agent == key && events[i].SessionID == sessionID {
				found = events[i]
				return true
			}
		}
		return false
	}, timeout)
	if err := d.protocolError(); err != nil {
		t.Fatalf("waiting for the session value of agent %q and session %q: %v\n%s", key, sessionID, err, d.log())
	}
	if !ok {
		t.Fatalf("the session value of agent %q and session %q did not arrive within %s\n%s", key, sessionID, timeout, d.log())
	}
	return found
}

// testSessionLocalChecks checks the session report's local checks and the
// session-specific refusals at register and report_session.
func testSessionLocalChecks(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})
	driver := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})

	// The report the Session callback returns is checked after the agent
	// starts, so the check shows as the Connecting state and no Registration
	// frame is sent.
	reports := localSessionReportCases()
	for i, tc := range reports {
		key := "register-refused-" + itoa(i)
		report := tc.report
		result := driver.Do(lineproto.Command{
			Cmd:      "register",
			ID:       driver.nextID("register-refused"),
			Agent:    key,
			Name:     "candidate",
			StableID: "candidate-" + itoa(i),
			Handler:  "accept",
			Session:  &report,
		})
		if !result.OK {
			t.Errorf("register with the %s report = %+v, want the agent to start with the check in its state", tc.name, result)
			continue
		}
		pollState(t, driver, key, func(state lineproto.Event) bool {
			return state.Phase == "connecting" && state.Sentinel == "invalid_argument" && state.Error == localSessionInvalidText(tc.text)
		}, 15*time.Second)
		if closed := driver.Do(lineproto.Command{Cmd: "close", ID: driver.nextID("close-refused"), Agent: key}); !closed.OK {
			t.Errorf("closing the agent refused at register (%s) = %+v, want ok", tc.name, closed)
		}
	}

	// A session id of exactly 256 bytes with multibyte characters is accepted:
	// the length check counts UTF-8 bytes, not characters or UTF-16 code units.
	exactIDReport := localSessionBaseReport()
	exactIDReport.SessionID = localSessionID256Bytes
	mark := len(driver.Events())
	if result := driver.Do(lineproto.Command{
		Cmd:      "register",
		ID:       "register-session-id-256-bytes",
		Agent:    "session-id-256-bytes",
		Name:     "candidate-bytes",
		StableID: "candidate-bytes-1",
		Handler:  "accept",
		Session:  &exactIDReport,
	}); !result.OK {
		t.Errorf("register with a 256-byte multibyte session id = %+v, want ok", result)
	} else {
		driver.Do(lineproto.Command{Cmd: "wait_registered", ID: "wait-session-id-256-bytes", Agent: "session-id-256-bytes", TimeoutMS: 15000})
		localWaitSessionValue(t, driver, mark, "session-id-256-bytes", localSessionID256Bytes, 15*time.Second)
		if closed := driver.Do(lineproto.Command{Cmd: "close", ID: "close-session-id-256-bytes", Agent: "session-id-256-bytes"}); !closed.OK {
			t.Errorf("closing the agent registered with a 256-byte session id = %+v, want ok", closed)
		}
	}

	valid := localSessionBaseReport()
	withTopics := valid
	result := driver.Do(lineproto.Command{
		Cmd:      "register",
		ID:       "register-session-topics",
		Agent:    "register-session-topics",
		Name:     "candidate-topics",
		StableID: "candidate-topics-1",
		Handler:  "accept",
		Session:  &withTopics,
		Topics:   []string{"some-topic"},
	})
	expectLocalSessionRefusal(t, "register with a session and topics", result, localSessionWithTopicsText)

	memory := lineproto.SessionValue{SessionID: "remembered-S", Name: "remembered", Topics: []lineproto.SessionTopic{}, UpdatedAtMS: localSessionStartedMS}
	result = driver.Do(lineproto.Command{
		Cmd:           "register",
		ID:            "register-memory-no-session",
		Agent:         "register-memory-no-session",
		Name:          "candidate-memory",
		StableID:      "candidate-memory-1",
		Handler:       "accept",
		SessionMemory: &memory,
	})
	expectLocalSessionRefusal(t, "register with a session_memory and no session", result, localMemoryWithoutSessionText)

	for i, tc := range localSessionMemoryCases() {
		badMemory := lineproto.SessionValue{SessionID: tc.sessionID, Name: "remembered", Topics: []lineproto.SessionTopic{}, UpdatedAtMS: localSessionStartedMS}
		report := valid
		result := driver.Do(lineproto.Command{
			Cmd:           "register",
			ID:            driver.nextID("register-memory-id"),
			Agent:         "register-memory-id-" + itoa(i),
			Name:          "candidate-memory-id",
			StableID:      "candidate-memory-id-" + itoa(i),
			Handler:       "accept",
			Session:       &report,
			SessionMemory: &badMemory,
		})
		expectLocalSessionRefusal(t, "register with a "+tc.name, result, localRememberedSessionIDText)
	}

	// A remembered session id of exactly 256 bytes with multibyte characters is
	// accepted.
	exactMemory := lineproto.SessionValue{SessionID: localSessionID256Bytes, Name: "remembered", Topics: []lineproto.SessionTopic{}, UpdatedAtMS: localSessionStartedMS}
	if result := driver.Do(lineproto.Command{
		Cmd:           "register",
		ID:            "register-memory-256-bytes",
		Agent:         "memory-256-bytes",
		Name:          "candidate-memory-bytes",
		StableID:      "candidate-memory-bytes-1",
		Handler:       "accept",
		Session:       &valid,
		SessionMemory: &exactMemory,
	}); !result.OK {
		t.Errorf("register with a 256-byte multibyte remembered session id = %+v, want ok", result)
	} else {
		if wait := driver.Do(lineproto.Command{Cmd: "wait_registered", ID: "wait-memory-256-bytes", Agent: "memory-256-bytes", TimeoutMS: 15000}); !wait.OK {
			t.Errorf("wait_registered for the agent with a 256-byte remembered session id = %+v, want ok", wait)
		}
		if closed := driver.Do(lineproto.Command{Cmd: "close", ID: "close-memory-256-bytes", Agent: "memory-256-bytes"}); !closed.OK {
			t.Errorf("closing the agent with a 256-byte remembered session id = %+v, want ok", closed)
		}
	}

	report := valid
	if result := driver.Do(lineproto.Command{
		Cmd:      "register",
		ID:       "register-session-bound",
		Agent:    "session-bound",
		Name:     "session-bound",
		StableID: "session-bound-1",
		Handler:  "accept",
		Session:  &report,
	}); !result.OK {
		t.Fatalf("registering the session-bound agent = %+v, want ok", result)
	}
	driver.Do(lineproto.Command{Cmd: "wait_registered", ID: "wait-session-bound", Agent: "session-bound", TimeoutMS: 15000})
	address := driver.Do(lineproto.Command{Cmd: "state", ID: "state-session-bound", Agent: "session-bound"}).Address
	if address == "" {
		t.Fatalf("the session-bound agent has no address")
	}

	for _, tc := range reports {
		bad := tc.report
		result := driver.Do(lineproto.Command{Cmd: "report_session", ID: driver.nextID("report-refused"), Agent: "session-bound", Session: &bad})
		expectLocalSessionRefusal(t, "report_session with the "+tc.name+" report", result, tc.text)
		localSessionRegisteredState(t, driver, "session-bound", address)
	}
	for _, tc := range []struct {
		name   string
		report lineproto.SessionReport
	}{
		{"another pid", lineproto.SessionReport{PID: localSessionPID + 1, StartedAtMS: localSessionStartedMS, SessionID: valid.SessionID}},
		{"another start time", lineproto.SessionReport{PID: localSessionPID, StartedAtMS: localSessionStartedMS + 1, SessionID: valid.SessionID}},
	} {
		other := tc.report
		result := driver.Do(lineproto.Command{Cmd: "report_session", ID: driver.nextID("report-refused-process"), Agent: "session-bound", Session: &other})
		expectLocalSessionRefusal(t, "report_session naming another process by "+tc.name, result, localSessionSameProcessText)
		localSessionRegisteredState(t, driver, "session-bound", address)
	}

	// A report_session whose earlier session id is exactly 256 bytes with
	// multibyte characters is accepted.
	earlierExact := lineproto.SessionReport{PID: localSessionPID, StartedAtMS: localSessionStartedMS, SessionID: valid.SessionID, ContinuedFrom: localSessionID256Bytes}
	if result := driver.Do(lineproto.Command{Cmd: "report_session", ID: "report-earlier-256-bytes", Agent: "session-bound", Session: &earlierExact}); !result.OK {
		t.Errorf("report_session with a 256-byte multibyte earlier session id = %+v, want ok", result)
	}

	// A valid report_session after the refused ones gives a session value under
	// the new session id.
	renewedID := "session-renewed"
	mark = len(driver.Events())
	renewed := lineproto.SessionReport{PID: localSessionPID, StartedAtMS: localSessionStartedMS, SessionID: renewedID}
	if result := driver.Do(lineproto.Command{Cmd: "report_session", ID: "report-renewed", Agent: "session-bound", Session: &renewed}); !result.OK {
		t.Fatalf("report_session with a new session id after the refused ones = %+v, want ok", result)
	}
	renewedValue := localWaitSessionValue(t, driver, mark, "session-bound", renewedID, 15*time.Second)
	if renewedValue.Name != "session-bound" {
		t.Errorf("the renewed session value's name = %q, want session-bound", renewedValue.Name)
	}
	if len(renewedValue.SessionTopics) != 0 {
		t.Errorf("the renewed session value's topics = %+v, want none", renewedValue.SessionTopics)
	}

	if result := driver.Do(lineproto.Command{Cmd: "register", ID: "register-plain", Agent: "plain", Name: "plain-session", StableID: "plain-session-1", Handler: "accept"}); !result.OK {
		t.Fatalf("registering the plain agent = %+v, want ok", result)
	}
	driver.Do(lineproto.Command{Cmd: "wait_registered", ID: "wait-plain", Agent: "plain", TimeoutMS: 15000})
	plainAddress := driver.Do(lineproto.Command{Cmd: "state", ID: "state-plain", Agent: "plain"}).Address
	if plainAddress == "" {
		t.Fatalf("the plain agent has no address")
	}
	plainReport := valid
	result = driver.Do(lineproto.Command{Cmd: "report_session", ID: "report-plain", Agent: "plain", Session: &plainReport})
	expectLocalSessionRefusal(t, "report_session on a plain agent", result, localNotSessionBoundText)
	// A round trip that needs a registered agent shows the refused report_session
	// did not cut the stream or change the plain agent's registration.
	plainJoined := driver.Do(lineproto.Command{Cmd: "join", ID: "plain-join", Agent: "plain", Topic: "plain-topic", TimeoutMS: 10000})
	if !plainJoined.OK || !contains(plainJoined.Joined, "plain-topic") {
		t.Fatalf("the plain agent joining after the refused report_session = %+v, want ok and the topic listed", plainJoined)
	}
	localSessionRegisteredState(t, driver, "plain", plainAddress)

	driver.Exit()
}

// startAgent starts one driver, registers the agent and waits for it. The
// topics are joined before the wait, so a registration that restores them does
// not race the assertions.
func startAgent(t *testing.T, s *scenario, lang *language, name, handler string, topics []string) *driverHandle {
	t.Helper()
	return startAgentMS(t, s, lang, name, handler, topics, 0)
}

// startAgentMS is startAgent with the handler's wait in milliseconds.
func startAgentMS(t *testing.T, s *scenario, lang *language, name, handler string, topics []string, handlerMS int) *driverHandle {
	t.Helper()
	d := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	d.Do(lineproto.Command{Cmd: "register", ID: name + "-register", Name: name, StableID: name + "-1", Handler: handler, HandlerMS: handlerMS})
	d.Do(lineproto.Command{Cmd: "wait_registered", ID: name + "-wait", TimeoutMS: 15000})
	if len(topics) > 0 {
		for i, topic := range topics {
			d.Do(lineproto.Command{Cmd: "join", ID: name + "-join-" + itoa(i), Topic: topic, TimeoutMS: 10000})
		}
	}
	return d
}

// addressName returns the text before the address's last "@".
func addressName(address string) string {
	if i := strings.LastIndexByte(address, '@'); i >= 0 {
		return address[:i]
	}
	return address
}

// itoa names commands and agents by an index.
func itoa(i int) string {
	const digits = "0123456789"
	if i == 0 {
		return "0"
	}
	var b []byte
	for i > 0 {
		b = append([]byte{digits[i%10]}, b...)
		i /= 10
	}
	return string(b)
}
