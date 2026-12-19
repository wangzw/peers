//go:build conformance

package conformance

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/wangzw/peers/test/conformance/lineproto"
)

// TestConformanceStore runs the store scenarios: no store writes no file, a
// file store restores topics and records every send and accepted message, and
// a failing store changes no result.
func TestConformanceStore(t *testing.T) {
	forEachLanguage(t, "no-store", testNoStore)
	forEachLanguage(t, "file-store", testFileStore)
	forEachLanguage(t, "failing-store", testFailingStore)
	forEachLanguage(t, "session-load-failing-store", testSessionLoadFailingStore)
}

func (s *scenario) storePath(name string) string {
	if s.mode == modeContainer {
		return "/home/conformance/" + name
	}
	return filepath.Join(s.home, name)
}

func testNoStore(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})
	peer := startAgent(t, s, lang, "peer", "accept", []string{"nostore"})

	// The driver gets its own empty home and working directory, and joins, sends
	// and receives before either is checked.
	clean := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost, Isolated: true})
	clean.Do(lineproto.Command{Cmd: "register", ID: "register", Name: "clean", StableID: "clean-1", Handler: "accept"})
	clean.Do(lineproto.Command{Cmd: "wait_registered", ID: "wait", TimeoutMS: 15000})
	clean.Do(lineproto.Command{Cmd: "join", ID: "join", Topic: "nostore", TimeoutMS: 10000})
	cleanAddress := clean.Do(lineproto.Command{Cmd: "state", ID: "state"}).Address
	if cleanAddress == "" {
		t.Fatalf("the driver with no store has no address")
	}
	peerAddress := peer.Do(lineproto.Command{Cmd: "state", ID: "peer-state"}).Address

	out := "outgoing-without-store"
	if result := clean.Do(lineproto.Command{Cmd: "send", ID: "send-out", To: peerAddress, Text: out, TimeoutMS: 20000}); !result.OK {
		t.Fatalf("the send from the driver with no store = %+v, want ok", result)
	}
	peer.Expect(func(ev lineproto.Event) bool { return ev.Event == "message" && ev.Text == out }, 15*time.Second)
	in := "incoming-without-store"
	if result := peer.Do(lineproto.Command{Cmd: "send", ID: "send-in", To: cleanAddress, Text: in, TimeoutMS: 20000}); !result.OK {
		t.Fatalf("the send to the driver with no store = %+v, want ok", result)
	}
	clean.Expect(func(ev lineproto.Event) bool { return ev.Event == "message" && ev.Text == in }, 15*time.Second)

	for _, dir := range []string{clean.home, clean.work} {
		entries, err := s.dirEntries("conformance", dir)
		if err != nil {
			t.Fatalf("listing %s: %v", dir, err)
		}
		if len(entries) != 0 {
			t.Errorf("a driver with no store wrote %v in %s, want the directory empty", entries, dir)
		}
	}
	clean.Exit()
	peer.Exit()
}

func testFileStore(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})
	path := s.storePath("store.json")

	first := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	first.Do(lineproto.Command{Cmd: "register", ID: "register", Name: "alpha", StableID: "alpha-1", Handler: "accept", Store: "file", StorePath: path, Topics: []string{"kept"}})
	first.Do(lineproto.Command{Cmd: "wait_registered", ID: "wait", TimeoutMS: 15000})
	first.Exit()

	// A new process with the same stable identifier loads the stored topics.
	second := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	second.Do(lineproto.Command{Cmd: "register", ID: "register", Name: "alpha", StableID: "alpha-1", Handler: "accept", Store: "file", StorePath: path})
	second.Do(lineproto.Command{Cmd: "wait_registered", ID: "wait", TimeoutMS: 15000})
	pollJoined(t, second, "kept", 15*time.Second)

	alphaAddress := second.Do(lineproto.Command{Cmd: "state", ID: "state"}).Address
	peer := startAgent(t, s, lang, "beta", "accept", []string{"kept"})
	betaAddress := peer.Do(lineproto.Command{Cmd: "state", ID: "peer-state"}).Address
	// The topic is restored at the Broker, not only in the SDK's memory: another
	// agent lists the restored agent in that topic.
	pollAgentIn(t, peer, "kept", func(entry agentListing) bool { return entry.address == alphaAddress }, 15*time.Second)

	// One record per send and per accepted message.
	if result := second.Do(lineproto.Command{Cmd: "send", ID: "send-out", To: betaAddress, Text: "outgoing", TimeoutMS: 20000}); !result.OK {
		t.Fatalf("the send to beta = %+v, want ok", result)
	}
	if result := peer.Do(lineproto.Command{Cmd: "send", ID: "send-in", To: alphaAddress, Text: "incoming", TimeoutMS: 20000}); !result.OK {
		t.Fatalf("beta's send = %+v, want ok", result)
	}
	// The accepted message is recorded before its delivery report, so it is in
	// the file as soon as the sender sees success, while the driver still runs.
	if findRecord(readStore(t, s, path).Records, "incoming", "incoming") == nil {
		t.Errorf("the accepted message is not recorded before the driver exits")
	}

	// An outgoing record is written for every send, whatever its result.
	broker := brokerPart(t, alphaAddress)
	if result := second.Do(lineproto.Command{Cmd: "send", ID: "send-missing", To: "nobody@" + broker, Text: "missing", TimeoutMS: 10000}); !result.OK && result.Sentinel != "not_found" {
		t.Fatalf("the send to a missing agent = %+v, want not_found", result)
	}
	uncertain := startAgent(t, s, lang, "uncertain", "uncertain", []string{"kept"})
	uncertainAddress := uncertain.Do(lineproto.Command{Cmd: "state", ID: "uncertain-state"}).Address
	if result := second.Do(lineproto.Command{Cmd: "send", ID: "send-uncertain", To: uncertainAddress, Text: "uncertain", TimeoutMS: 20000}); result.OK || result.Sentinel != "delivery_unknown" {
		t.Fatalf("the send to an uncertain handler = %+v, want delivery_unknown", result)
	}

	// A message a handler refuses is not recorded.
	refusePath := s.storePath("refuse.json")
	refuser := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	refuser.Do(lineproto.Command{Cmd: "register", ID: "register", Name: "refuser", StableID: "refuser-1", Handler: "refuse", Store: "file", StorePath: refusePath, Topics: []string{"kept"}})
	refuser.Do(lineproto.Command{Cmd: "wait_registered", ID: "wait", TimeoutMS: 15000})
	// The registration's topic restore is asynchronous; join explicitly so the
	// refusing agent is a member before the send.
	refuser.Do(lineproto.Command{Cmd: "join", ID: "join-kept", Topic: "kept", TimeoutMS: 10000})
	refuserAddress := refuser.Do(lineproto.Command{Cmd: "state", ID: "state"}).Address
	if result := second.Do(lineproto.Command{Cmd: "send", ID: "send-refused", To: refuserAddress, Text: "refused", TimeoutMS: 20000}); result.OK || result.Sentinel != "inbox_unwritable" {
		t.Fatalf("the send to a refusing agent = %+v, want inbox_unwritable", result)
	}
	if incoming := countRecords(readStore(t, s, refusePath).Records, "incoming"); incoming != 0 {
		t.Errorf("a refusing agent's store holds %d incoming records, want none", incoming)
	}

	// Joining saves the membership, and leaving saves it again.
	joined := second.Do(lineproto.Command{Cmd: "join", ID: "join-extra", Topic: "extra", TimeoutMS: 10000})
	if !joined.OK || !contains(joined.Joined, "extra") {
		t.Fatalf("join extra = %+v, want ok and the topic listed", joined)
	}
	if left := second.Do(lineproto.Command{Cmd: "leave", ID: "leave-kept", Topic: "kept", TimeoutMS: 10000}); !left.OK {
		t.Fatalf("leave kept = %+v, want ok", left)
	}
	stored := readStore(t, s, path)
	if len(stored.Topics) != 1 || stored.Topics[0].Name != "extra" {
		t.Errorf("the store's topics after join extra and leave kept = %+v, want extra", stored.Topics)
	}
	if sent := countResult(stored.Records, "outgoing", "sent"); sent != 1 {
		t.Errorf("the store holds %d sent outgoing records, want one", sent)
	}
	if notSent := countResult(stored.Records, "outgoing", "not_sent"); notSent != 2 {
		t.Errorf("the store holds %d not-sent outgoing records, want two", notSent)
	}
	if unknown := countResult(stored.Records, "outgoing", "unknown"); unknown != 1 {
		t.Errorf("the store holds %d unknown outgoing records, want one", unknown)
	}
	if incoming := countRecords(stored.Records, "incoming"); incoming != 1 {
		t.Errorf("the store holds %d incoming records, want one", incoming)
	}

	uncertain.Exit()
	refuser.Exit()
	peer.Exit()
	second.Exit()
}

func testFailingStore(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})
	path := s.storePath("store.json")
	document := `{"topics":[{"name":"kept","public":false,"description":""}],"records":[]}`
	if err := s.WriteFile("conformance", path, []byte(document)); err != nil {
		t.Fatalf("writing the store: %v", err)
	}

	alpha := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	alpha.Do(lineproto.Command{Cmd: "register", ID: "register", Name: "alpha", StableID: "alpha-1", Handler: "accept", Store: "failing", StorePath: path})
	alpha.Do(lineproto.Command{Cmd: "wait_registered", ID: "wait", TimeoutMS: 15000})
	pollJoined(t, alpha, "kept", 15*time.Second)

	alphaAddress := alpha.Do(lineproto.Command{Cmd: "state", ID: "state"}).Address
	peer := startAgent(t, s, lang, "beta", "accept", []string{"kept"})
	betaAddress := peer.Do(lineproto.Command{Cmd: "state", ID: "peer-state"}).Address
	pollAgentIn(t, peer, "kept", func(entry agentListing) bool { return entry.address == alphaAddress }, 15*time.Second)

	// A SaveTopics failure changes neither the membership nor the result.
	joined := alpha.Do(lineproto.Command{Cmd: "join", ID: "join-extra", Topic: "extra", TimeoutMS: 10000})
	if !joined.OK || !contains(joined.Joined, "extra") {
		t.Errorf("join extra with a failing store = %+v, want ok and the topic listed", joined)
	}
	if left := alpha.Do(lineproto.Command{Cmd: "leave", ID: "leave-extra", Topic: "extra", TimeoutMS: 10000}); !left.OK {
		t.Errorf("leave extra with a failing store = %+v, want ok", left)
	}

	if result := alpha.Do(lineproto.Command{Cmd: "send", ID: "send-out", To: betaAddress, Text: "outgoing", TimeoutMS: 20000}); !result.OK {
		t.Errorf("a send with a failing store = %+v, want ok", result)
	}
	if result := peer.Do(lineproto.Command{Cmd: "send", ID: "send-in", To: alphaAddress, Text: "incoming", TimeoutMS: 20000}); !result.OK {
		t.Errorf("the send to an agent with a failing store = %+v, want ok", result)
	}
	peer.Exit()
	alpha.Exit()
}

// testSessionLoadFailingStore checks that a session-bound agent whose store
// fails its topic calls registers, joins, leaves, sends and accepts, registers
// again after a Broker restart, and never calls the store's topic methods.
func testSessionLoadFailingStore(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	broker := s.StartBroker(brokerOptions{})
	path := s.storePath("load-failing.json")

	peer := startAgent(t, s, lang, "beta", "accept", []string{"msgs"})
	betaAddress := peer.Do(lineproto.Command{Cmd: "state", ID: "beta-state"}).Address
	if betaAddress == "" {
		t.Fatalf("beta has no address")
	}

	report := lineproto.SessionReport{PID: 4242, StartedAtMS: 1_766_200_000_000, SessionID: "session-load-failing"}
	alpha := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
	registered := alpha.Do(lineproto.Command{
		Cmd:       "register",
		ID:        "alpha-register",
		Agent:     "a",
		Name:      "alpha",
		StableID:  "alpha-1",
		Handler:   "accept",
		Store:     "load_failing",
		StorePath: path,
		Session:   &report,
	})
	if !registered.OK {
		t.Fatalf("registering the session-bound agent with a load_failing store = %+v, want ok", registered)
	}
	alpha.Do(lineproto.Command{Cmd: "wait_registered", ID: "alpha-wait", TimeoutMS: 15000})
	alphaAddress := alpha.Do(lineproto.Command{Cmd: "state", ID: "alpha-state", Agent: "a"}).Address
	if alphaAddress == "" {
		t.Fatalf("alpha has no address")
	}

	joined := alpha.Do(lineproto.Command{Cmd: "join", ID: "join-t1", Agent: "a", Topic: "t1", TimeoutMS: 10000})
	if !joined.OK || !contains(joined.Joined, "t1") {
		t.Fatalf("joining t1 with a load_failing store = %+v, want ok and the topic listed", joined)
	}
	left := alpha.Do(lineproto.Command{Cmd: "leave", ID: "leave-t1", Agent: "a", Topic: "t1"})
	if !left.OK {
		t.Fatalf("leaving t1 with a load_failing store = %+v, want ok", left)
	}
	if joined := alpha.Do(lineproto.Command{Cmd: "join", ID: "join-msgs", Agent: "a", Topic: "msgs", TimeoutMS: 10000}); !joined.OK || !contains(joined.Joined, "msgs") {
		t.Fatalf("joining msgs with a load_failing store = %+v, want ok and the topic listed", joined)
	}

	if sent := alpha.Do(lineproto.Command{Cmd: "send", ID: "send-out", Agent: "a", To: betaAddress, Text: "outgoing", TimeoutMS: 20000}); !sent.OK {
		t.Fatalf("alpha's send with a load_failing store = %+v, want ok", sent)
	}
	peer.Expect(func(ev lineproto.Event) bool { return ev.Event == "message" && ev.Text == "outgoing" }, 15*time.Second)
	if sent := peer.Do(lineproto.Command{Cmd: "send", ID: "send-in", To: alphaAddress, Text: "incoming", TimeoutMS: 20000}); !sent.OK {
		t.Fatalf("beta's send to alpha with a load_failing store = %+v, want ok", sent)
	}
	alpha.Expect(func(ev lineproto.Event) bool { return ev.Event == "message" && ev.Text == "incoming" }, 15*time.Second)

	mark := len(alpha.Events())
	broker.Restart()
	alpha.Expect(func(ev lineproto.Event) bool { return ev.Event == "registered" && !ev.First }, 60*time.Second)
	// Wait for the value of the registration after the restart, then make a
	// topic call: the SDK serializes it with the recovery round, so any store
	// call the round makes has finished before the store is read.
	reconnectExpectAfter(t, alpha, mark, "alpha's session value after the Broker restart", func(ev lineproto.Event) bool {
		return ev.Event == "session_value" && ev.Agent == "a" && ev.SessionID == report.SessionID
	}, 60*time.Second)
	joinedAfterRestart := alpha.Do(lineproto.Command{Cmd: "join", ID: "join-after-restart", Agent: "a", Topic: "sync", TimeoutMS: 10000})
	if !joinedAfterRestart.OK || !contains(joinedAfterRestart.Joined, "sync") {
		t.Fatalf("joining sync after the Broker restart = %+v, want ok and the topic listed", joinedAfterRestart)
	}

	stored := readStore(t, s, path)
	if stored.TopicCalls == nil {
		t.Fatalf("the load_failing store document carries no topic_calls after the registration that follows the restart")
	}
	if *stored.TopicCalls != 0 {
		t.Errorf("the load_failing store's topic_calls = %d, want 0", *stored.TopicCalls)
	}
	if len(stored.Records) != 2 {
		t.Errorf("the load_failing store holds %d records, want one per send and one per accepted message: %+v", len(stored.Records), stored.Records)
	}
	if sent := countResult(stored.Records, "outgoing", "sent"); sent != 1 {
		t.Errorf("the load_failing store holds %d sent outgoing records, want one", sent)
	}
	if incoming := countRecords(stored.Records, "incoming"); incoming != 1 {
		t.Errorf("the load_failing store holds %d incoming records, want one", incoming)
	}
	if findRecord(stored.Records, "outgoing", "outgoing") == nil {
		t.Errorf("the load_failing store holds no outgoing record for the sent message: %+v", stored.Records)
	}
	if findRecord(stored.Records, "incoming", "incoming") == nil {
		t.Errorf("the load_failing store holds no incoming record for the accepted message: %+v", stored.Records)
	}

	peer.Exit()
	alpha.Exit()
}

// readStore reads the driver's file store.
func readStore(t *testing.T, s *scenario, path string) lineproto.StoreDocument {
	t.Helper()
	data, err := s.ReadFile("conformance", path)
	if err != nil {
		t.Fatalf("reading the store %s: %v", path, err)
	}
	var doc lineproto.StoreDocument
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("decoding the store %s: %v", path, err)
	}
	return doc
}

func countRecords(records []lineproto.StoreRecord, dir string) int {
	count := 0
	for _, record := range records {
		if record.Dir == dir {
			count++
		}
	}
	return count
}

func countResult(records []lineproto.StoreRecord, dir, result string) int {
	count := 0
	for _, record := range records {
		if record.Dir == dir && record.Result == result {
			count++
		}
	}
	return count
}

// findRecord returns the record of dir whose text matches, or nil.
func findRecord(records []lineproto.StoreRecord, dir, text string) *lineproto.StoreRecord {
	for i := range records {
		if records[i].Dir == dir && records[i].Text == text {
			return &records[i]
		}
	}
	return nil
}

func brokerPart(t *testing.T, address string) string {
	t.Helper()
	for i := len(address) - 1; i >= 0; i-- {
		if address[i] == '@' {
			return address[i+1:]
		}
	}
	t.Fatalf("the address %q has no Broker part", address)
	return ""
}

// pollJoined waits until the driver's topic listing contains name.
func pollJoined(t *testing.T, d *driverHandle, name string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		result := d.Do(lineproto.Command{Cmd: "list_topics", ID: d.nextID("list-topics"), TimeoutMS: 10000})
		if !result.OK {
			t.Fatalf("list_topics = %+v, want ok", result)
		}
		if contains(result.Joined, name) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the topic %q did not appear in %v within %s", name, result.Joined, timeout)
		}
		time.Sleep(200 * time.Millisecond)
	}
}
