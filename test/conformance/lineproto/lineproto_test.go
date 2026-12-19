package lineproto

import (
	"bytes"
	"encoding/json"
	"io"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

// TestCommandNamesRoundTrip writes one command of every name with every field
// set and reads it back unchanged.
func TestCommandNamesRoundTrip(t *testing.T) {
	commands := []Command{
		{Cmd: "register", ID: "1", Agent: "b", Name: "worker", StableID: "sid", Status: "idle", Topics: []string{"t1"}, Handler: "accept", HandlerMS: 5, Store: "file", StorePath: "/store.json", FileHandler: "record"},
		{Cmd: "wait_registered", ID: "2", Agent: "b", TimeoutMS: 100},
		{Cmd: "state", ID: "3", Agent: "b"},
		{Cmd: "send", ID: "4", Agent: "b", To: "worker@hostB", Text: "hi", TimeoutMS: 200},
		{Cmd: "send_topic", ID: "5", Agent: "b", Topic: "t1", Text: "hi", TimeoutMS: 200},
		{Cmd: "join", ID: "6", Agent: "b", Topic: "t1", Public: true, Description: "d", TimeoutMS: 200},
		{Cmd: "join_if", ID: "7", Agent: "b", Topic: "t1", Public: true, Description: "d", Cond: "false"},
		{Cmd: "leave", ID: "8", Agent: "b", Topic: "t1"},
		{Cmd: "leave_joined", ID: "9", Agent: "b", Topics: []string{"t1", "t2"}},
		{Cmd: "list_agents", ID: "10", Agent: "b", Topic: "t1", Broker: "hostB", FilterName: "worker"},
		{Cmd: "list_topics", ID: "11", Agent: "b"},
		{Cmd: "set_status", ID: "12", Agent: "b", Status: "busy"},
		{Cmd: "rename", ID: "13", Agent: "b", Name: "worker"},
		{Cmd: "close", ID: "14", Agent: "b"},
		{Cmd: "client_close", ID: "15"},
		{Cmd: "check_name", ID: "16", Name: "worker"},
		{Cmd: "exit", ID: "17"},
		{Cmd: "send_file", ID: "18", Agent: "b", To: "worker@hostB", Path: "/work/report.txt", Note: "the report", TimeoutMS: 200},
		{Cmd: "accept_file", ID: "19", Agent: "b", OfferID: "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47", TimeoutMS: 200},
		{Cmd: "decline_file", ID: "20", Agent: "b", OfferID: "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47", Note: "no thanks", TimeoutMS: 200},
		{Cmd: "cancel_transfer", ID: "21", Agent: "b", OfferID: "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47", TimeoutMS: 200},
		{Cmd: "transfers", ID: "22", Agent: "b"},
		{Cmd: "raw_transfer", ID: "23", Agent: "b", OfferID: "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47", Peer: "worker@hostB", Path: "/work/report.txt", Plan: "drop", DropAfter: 4_194_304, PauseMS: 25},
	}
	for _, want := range commands {
		t.Run(want.Cmd, func(t *testing.T) {
			var buf bytes.Buffer
			if err := NewWriter(&buf).Write(want); err != nil {
				t.Fatalf("writing %s: %v", want.Cmd, err)
			}
			var got Command
			if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
				t.Fatalf("reading %s back: %v", want.Cmd, err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("round trip changed the command:\n got %+v\nwant %+v", got, want)
			}
		})
	}
}

// TestEventNamesRoundTrip writes one event of every name with every field set
// and reads it back through the Reader unchanged.
func TestEventNamesRoundTrip(t *testing.T) {
	events := []Event{
		{Event: "result", ID: "1", OK: true, Sentinel: "not_found", Error: "not_found: gone", Agent: "b",
			Phase: "registered", UnavailablePhase: "no_broker", AgentID: "id", Address: "worker@hostB",
			UniqueAddress: "u", SenderField: "worker@hostB#0123456789ab", AutoJoin: true, First: true, Topics: []string{"t1"}, Topic: "t1",
			Joined: []string{"t1"}, Done: true, Self: "me", SelfUnique: "mu", SelfSender: "me@hostB#0123456789ab",
			Agents:    []AgentInfo{{Address: "a", UniqueAddress: "u", PreviousName: "p", Account: "x", SharedTopics: []string{"t"}, Status: "idle"}},
			Public:    []PublicTopic{{Name: "t", Description: "d", PublisherFingerprint: "fp", PublisherAlias: "al", Declarers: 2}},
			Results:   []SendResult{{To: "u", OK: true, Sentinel: "not_found", Error: "e"}},
			MessageID: "m", From: "f", Text: "hi", Handler: "accept"},
		{Event: "state", Agent: "b", Phase: "connecting", Sentinel: "broker_unavailable", Error: "e", UnavailablePhase: "unavailable", AgentID: "id", Address: "a", UniqueAddress: "u", SenderField: "worker@hostB#0123456789ab", AutoJoin: true},
		{Event: "registered", Agent: "b", First: true, AutoJoin: true},
		{Event: "membership", Agent: "b", Topics: []string{"t1"}},
		{Event: "dropped", Agent: "b", Topic: "t1", Sentinel: "not_found", Error: "e"},
		{Event: "message", Agent: "b", MessageID: "m", From: "f", Text: "hi", Handler: "accept"},
		{Event: "fatal", Error: "bad line"},
		{Event: "result", ID: "18", OK: true, OfferID: "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47", Delivery: "channel", Size: 1_048_576, State: "hashing"},
		{Event: "result", ID: "19", OK: true, Directory: "/work/.peers-received"},
		{Event: "result", ID: "20", OK: true, Bytes: 1_048_576, ReadyOffsets: []uint64{0, 4_194_304}, Result: json.RawMessage(`{"state":"checksum_mismatch","reason":"checksum_mismatch","security_warning":true}`)},
		{Event: "result", ID: "22", OK: true, ReadyOffsets: []uint64{0}, Result: json.RawMessage("null")},
		{Event: "result", ID: "21", OK: true,
			Incoming: []TransferInfo{{OfferID: "o1", Peer: "p1", Name: "n1", SHA256: "s1", Size: 700, Bytes: 700, State: "completed", Reason: "", LocalPath: "/work/.peers-received/peers-x", SecurityWarning: false}},
			Outgoing: []TransferInfo{{OfferID: "o2", Peer: "p2", Name: "n2", SHA256: "s2", Size: 900_000, Bytes: 65_536, State: "failed", Reason: "connection_lost", LocalPath: "", SecurityWarning: true}},
		},
		{Event: "file", Agent: "b", Kind: "offered", OfferID: "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47", Peer: "p", Name: "report.txt", SHA256: "abc", Size: 1_048_576, Bytes: 0, State: "offered", Reason: "note", LocalPath: "/work/x", SecurityWarning: true, Notice: "file transfer: notice"},
		{Event: "state", Agent: "b", Phase: "registered", SessionScanIntervalMS: 5000},
		{Event: "session_value", Agent: "b", SessionID: "s-1", Name: "worker", SessionTopics: []SessionTopic{{Name: "t1", Public: true, Description: "d"}, {Name: "t2"}}, UpdatedAtMS: 1_766_200_000_123},
		{Event: "result", ID: "23", OK: true, SessionScanIntervalMS: 5000},
		{Event: "result", ID: "24", OK: true, Memory: json.RawMessage("null")},
		{Event: "result", ID: "25", OK: true, Memory: json.RawMessage(`{"session_id":"s-1","name":"worker","topics":[{"name":"t1","public":true,"description":"d"}],"updated_at_ms":123}`)},
	}
	for _, want := range events {
		t.Run(want.Event, func(t *testing.T) {
			line, err := json.Marshal(want)
			if err != nil {
				t.Fatalf("marshalling the event: %v", err)
			}
			line = append(line, '\n')
			got, err := NewReader(bytes.NewReader(line)).Read()
			if err != nil {
				t.Fatalf("reading %s back: %v", want.Event, err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("round trip changed the event:\n got %+v\nwant %+v", got, want)
			}
		})
	}
}

// TestSessionCommandsRoundTrip writes each session command with its session
// members and reads it back unchanged.
func TestSessionCommandsRoundTrip(t *testing.T) {
	session := &SessionReport{PID: 4242, StartedAtMS: 1_766_200_000_000, SessionID: "s-1", ContinuedFrom: "s-0"}
	memory := &SessionValue{
		SessionID:   "s-1",
		Name:        "worker",
		Topics:      []SessionTopic{{Name: "t1", Public: true, Description: "d"}, {Name: "t2", Public: false, Description: ""}},
		UpdatedAtMS: 1_766_200_000_123,
	}
	tests := []struct {
		name string
		want Command
	}{
		{"register with session", Command{Cmd: "register", ID: "1", Agent: "a", Name: "worker", StableID: "sid", Session: session}},
		{"register with session and memory", Command{Cmd: "register", ID: "2", Agent: "a", Name: "worker", StableID: "sid", Session: session, SessionMemory: memory}},
		{"report_session", Command{Cmd: "report_session", ID: "3", Agent: "a", Session: session}},
		{"session_memory", Command{Cmd: "session_memory", ID: "4", Agent: "a"}},
		{"cut_stream with session", Command{Cmd: "cut_stream", ID: "5", Agent: "a", Session: session}},
		{"cut_stream without session", Command{Cmd: "cut_stream", ID: "6", Agent: "a"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := NewWriter(&buf).Write(tt.want); err != nil {
				t.Fatalf("writing %s: %v", tt.name, err)
			}
			var got Command
			if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
				t.Fatalf("reading %s back: %v", tt.name, err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("round trip changed the command:\n got %+v\nwant %+v", got, tt.want)
			}
		})
	}
}

// TestSessionObjectsWriteEveryMember checks that a session report, a session
// value and its topics write every member, zero values included.
func TestSessionObjectsWriteEveryMember(t *testing.T) {
	var buf bytes.Buffer
	cmd := Command{
		Cmd:           "register",
		ID:            "1",
		Agent:         "a",
		Session:       &SessionReport{},
		SessionMemory: &SessionValue{Topics: []SessionTopic{{}}},
	}
	if err := NewWriter(&buf).Write(cmd); err != nil {
		t.Fatalf("writing the register command: %v", err)
	}
	var raw struct {
		Session       map[string]json.RawMessage `json:"session"`
		SessionMemory struct {
			SessionID   json.RawMessage              `json:"session_id"`
			Name        json.RawMessage              `json:"name"`
			Topics      []map[string]json.RawMessage `json:"topics"`
			UpdatedAtMS json.RawMessage              `json:"updated_at_ms"`
		} `json:"session_memory"`
	}
	if err := json.Unmarshal(buf.Bytes(), &raw); err != nil {
		t.Fatalf("decoding the written command %q: %v", buf.String(), err)
	}
	for _, member := range []string{"pid", "started_at_ms", "session_id", "continued_from"} {
		if value, ok := raw.Session[member]; !ok {
			t.Errorf("the written session has no member %q: %s", member, buf.String())
		} else if string(value) != `0` && string(value) != `""` {
			t.Errorf("the zero-value session member %q = %s, want 0 or an empty string", member, value)
		}
	}
	if len(raw.SessionMemory.SessionID) == 0 || len(raw.SessionMemory.Name) == 0 || len(raw.SessionMemory.UpdatedAtMS) == 0 {
		t.Errorf("the written session memory omits a member: %s", buf.String())
	}
	if len(raw.SessionMemory.Topics) != 1 {
		t.Fatalf("the written session memory has %d topics, want 1: %s", len(raw.SessionMemory.Topics), buf.String())
	}
	topic := raw.SessionMemory.Topics[0]
	for _, member := range []string{"name", "public", "description"} {
		if _, ok := topic[member]; !ok {
			t.Errorf("the written session topic has no member %q: %s", member, buf.String())
		}
	}
	if string(topic["public"]) != "false" || string(topic["description"]) != `""` {
		t.Errorf("the zero-value topic members = public %s, description %s, want false and an empty string", topic["public"], topic["description"])
	}
}

// TestSessionValueWithNoTopicsWritesEmptyArray checks that a session value
// whose Topics is nil writes "topics":[] rather than null.
func TestSessionValueWithNoTopicsWritesEmptyArray(t *testing.T) {
	var buf bytes.Buffer
	if err := NewWriter(&buf).Write(Command{Cmd: "register", SessionMemory: &SessionValue{}}); err != nil {
		t.Fatalf("writing the register command: %v", err)
	}
	if !strings.Contains(buf.String(), `"topics":[]`) {
		t.Errorf("the written command = %s, want it to contain \"topics\":[]", buf.String())
	}
}

// TestEventTopicsRoundTripByKind checks that a session_value event's object
// topics decode into SessionTopics and a membership event's string topics into
// Topics, and that each encodes back to the same JSON.
func TestEventTopicsRoundTripByKind(t *testing.T) {
	tests := []struct {
		name    string
		line    string
		topics  []string
		session []SessionTopic
	}{
		{
			name:    "session_value object topics",
			line:    `{"event":"session_value","agent":"b","session_id":"s-1","name":"worker","topics":[{"name":"t1","public":true,"description":"d"},{"name":"t2","public":false,"description":""}],"updated_at_ms":1766200000123}`,
			session: []SessionTopic{{Name: "t1", Public: true, Description: "d"}, {Name: "t2"}},
		},
		{
			name:    "session_value empty topics",
			line:    `{"event":"session_value","agent":"b","session_id":"s-1","name":"worker","topics":[],"updated_at_ms":1}`,
			session: []SessionTopic{},
		},
		{
			name:   "membership string topics",
			line:   `{"event":"membership","agent":"b","topics":["t1","t2"]}`,
			topics: []string{"t1", "t2"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ev, err := NewReader(strings.NewReader(tt.line + "\n")).Read()
			if err != nil {
				t.Fatalf("reading %q: %v", tt.line, err)
			}
			if !reflect.DeepEqual(ev.Topics, tt.topics) {
				t.Errorf("Topics = %#v, want %#v", ev.Topics, tt.topics)
			}
			if !reflect.DeepEqual(ev.SessionTopics, tt.session) {
				t.Errorf("SessionTopics = %#v, want %#v", ev.SessionTopics, tt.session)
			}
			encoded, err := json.Marshal(ev)
			if err != nil {
				t.Fatalf("re-encoding the event: %v", err)
			}
			if got, want := decodeJSONMap(t, encoded), decodeJSONMap(t, []byte(tt.line)); !reflect.DeepEqual(got, want) {
				t.Errorf("re-encoded event = %s, want the JSON of %s", encoded, tt.line)
			}
		})
	}
}

// TestEventMemoryRoundTrip checks that a memory member written as null and one
// written as an object both decode and encode back unchanged.
func TestEventMemoryRoundTrip(t *testing.T) {
	tests := []struct {
		name string
		line string
	}{
		{"null", `{"event":"result","id":"m1","ok":true,"memory":null}`},
		{"object", `{"event":"result","id":"m2","ok":true,"memory":{"session_id":"s-1","name":"worker","topics":[{"name":"t1","public":true,"description":"d"}],"updated_at_ms":123}}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ev, err := NewReader(strings.NewReader(tt.line + "\n")).Read()
			if err != nil {
				t.Fatalf("reading %q: %v", tt.line, err)
			}
			if len(ev.Memory) == 0 {
				t.Fatalf("the memory member of %s was not decoded", tt.line)
			}
			encoded, err := json.Marshal(ev)
			if err != nil {
				t.Fatalf("re-encoding the event: %v", err)
			}
			if got, want := decodeJSONMap(t, encoded), decodeJSONMap(t, []byte(tt.line)); !reflect.DeepEqual(got, want) {
				t.Errorf("re-encoded event = %s, want the JSON of %s", encoded, tt.line)
			}
		})
	}
}

func decodeJSONMap(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var got map[string]any
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("decoding %s: %v", data, err)
	}
	return got
}

// TestEventDecodesSenderFieldMembers checks that the state event's sender_field
// and the list_agents result's self_sender decode into the Event.
func TestEventDecodesSenderFieldMembers(t *testing.T) {
	tests := []struct {
		name string
		line string
		want func(Event) bool
	}{
		{"state sender_field", `{"event":"state","sender_field":"worker@hostB#0123456789ab"}`, func(ev Event) bool {
			return ev.Event == "state" && ev.SenderField == "worker@hostB#0123456789ab"
		}},
		{"list_agents self_sender", `{"event":"result","self_sender":"worker@hostB#0123456789ab"}`, func(ev Event) bool {
			return ev.Event == "result" && ev.SelfSender == "worker@hostB#0123456789ab"
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ev, err := NewReader(strings.NewReader(tt.line + "\n")).Read()
			if err != nil {
				t.Fatalf("reading %q: %v", tt.line, err)
			}
			if !tt.want(ev) {
				t.Errorf("Read(%q) = %+v, want the sender field member decoded", tt.line, ev)
			}
		})
	}
}

// TestReaderStores checks that only one store document shape decodes: the
// language-neutral one of "Core Data Structures".
func TestReaderStores(t *testing.T) {
	const document = `{"topics":[{"name":"t1","public":false,"description":""}],"records":[{"dir":"outgoing","at":"2026-12-12T08:00:00Z","id":"","peer":"worker@hostB","text":"hello","result":"sent","error":""}]}`
	var doc StoreDocument
	if err := json.Unmarshal([]byte(document), &doc); err != nil {
		t.Fatalf("decoding the store document: %v", err)
	}
	want := StoreDocument{
		Topics:  []StoreTopic{{Name: "t1"}},
		Records: []StoreRecord{{Dir: "outgoing", At: "2026-12-12T08:00:00Z", Peer: "worker@hostB", Text: "hello", Result: "sent"}},
	}
	if !reflect.DeepEqual(doc, want) {
		t.Errorf("store document = %+v, want %+v", doc, want)
	}
}

// TestReaderStoresTopicCalls checks that a store document's topic_calls member
// decodes as a pointer, so 0 is told from a missing member.
func TestReaderStoresTopicCalls(t *testing.T) {
	tests := []struct {
		name     string
		document string
		want     *int64
	}{
		{"zero", `{"topics":[],"records":[],"topic_calls":0}`, int64Ptr(0)},
		{"counted", `{"topics":[],"records":[],"topic_calls":3}`, int64Ptr(3)},
		{"missing", `{"topics":[],"records":[]}`, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var doc StoreDocument
			if err := json.Unmarshal([]byte(tt.document), &doc); err != nil {
				t.Fatalf("decoding the store document: %v", err)
			}
			if (doc.TopicCalls == nil) != (tt.want == nil) {
				t.Fatalf("TopicCalls = %v, want %v", doc.TopicCalls, tt.want)
			}
			if tt.want != nil && *doc.TopicCalls != *tt.want {
				t.Errorf("TopicCalls = %d, want %d", *doc.TopicCalls, *tt.want)
			}
		})
	}
}

func int64Ptr(v int64) *int64 { return &v }

// TestReaderRefusesBadLines checks that a line holding an unknown member, two
// JSON objects, or no JSON object is refused with an error naming the line.
func TestReaderRefusesBadLines(t *testing.T) {
	tests := []struct {
		name string
		line string
	}{
		{"unknown member", `{"event":"state","bogus":1}`},
		{"unknown member beside sender_field", `{"event":"state","sender_field":"worker@hostB#0123456789ab","bogus":1}`},
		{"unknown member on session_value", `{"event":"session_value","session_id":"s-1","bogus":1}`},
		{"string topics on session_value", `{"event":"session_value","topics":["t1"]}`},
		{"object topics on membership", `{"event":"membership","topics":[{"name":"t1"}]}`},
		{"wrong case member", `{"event":"state","Phase":"registered"}`},
		{"upper case member", `{"event":"state","SENTINEL":"x"}`},
		{"two objects", `{"event":"state"}{"event":"state"}`},
		{"array", `["state"]`},
		{"string", `"state"`},
		{"null", `null`},
		{"empty", ``},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewReader(strings.NewReader(tt.line + "\n")).Read()
			if err == nil {
				t.Fatalf("reading %q succeeded", tt.line)
			}
			if !strings.Contains(err.Error(), strconv.Quote(tt.line)) {
				t.Errorf("error %q does not name the line %q", err, tt.line)
			}
			if !strings.Contains(err.Error(), "line 1") {
				t.Errorf("error %q does not name the line number", err)
			}
		})
	}
}

// TestReaderEnds checks that the Reader reports io.EOF at end of input.
func TestReaderEnds(t *testing.T) {
	if _, err := NewReader(strings.NewReader("")).Read(); err != io.EOF {
		t.Errorf("Read at end of input = %v, want io.EOF", err)
	}
}
