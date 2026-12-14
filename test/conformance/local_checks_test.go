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
