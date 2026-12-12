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
		{Cmd: "register", ID: "1", Agent: "b", Name: "worker", StableID: "sid", Status: "idle", Topics: []string{"t1"}, Handler: "accept", HandlerMS: 5, Store: "file", StorePath: "/store.json"},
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
			UniqueAddress: "u", AutoJoin: true, First: true, Topics: []string{"t1"}, Topic: "t1",
			Joined: []string{"t1"}, Done: true, Self: "me", SelfUnique: "mu",
			Agents:    []AgentInfo{{Address: "a", UniqueAddress: "u", PreviousName: "p", Account: "x", SharedTopics: []string{"t"}, Status: "idle"}},
			Public:    []PublicTopic{{Name: "t", Description: "d", PublisherFingerprint: "fp", PublisherAlias: "al", Declarers: 2}},
			Results:   []SendResult{{To: "u", OK: true, Sentinel: "not_found", Error: "e"}},
			MessageID: "m", From: "f", Text: "hi", Handler: "accept"},
		{Event: "state", Agent: "b", Phase: "connecting", Sentinel: "broker_unavailable", Error: "e", UnavailablePhase: "unavailable", AgentID: "id", Address: "a", UniqueAddress: "u", AutoJoin: true},
		{Event: "registered", Agent: "b", First: true, AutoJoin: true},
		{Event: "membership", Agent: "b", Topics: []string{"t1"}},
		{Event: "dropped", Agent: "b", Topic: "t1", Sentinel: "not_found", Error: "e"},
		{Event: "message", Agent: "b", MessageID: "m", From: "f", Text: "hi", Handler: "accept"},
		{Event: "fatal", Error: "bad line"},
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

// TestReaderRefusesBadLines checks that a line holding an unknown member, two
// JSON objects, or no JSON object is refused with an error naming the line.
func TestReaderRefusesBadLines(t *testing.T) {
	tests := []struct {
		name string
		line string
	}{
		{"unknown member", `{"event":"state","bogus":1}`},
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
