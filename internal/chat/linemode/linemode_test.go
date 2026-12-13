package linemode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/chat"
	"github.com/wangzw/peers/pkg/peers/envelope"
)

// safeBuffer is a buffer the line-mode writer and the test goroutine can use
// together.
type safeBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// failingWriter fails every write.
type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("output failed") }

func decodeOutputLines(t *testing.T, out string) []map[string]any {
	t.Helper()
	if out == "" {
		return nil
	}
	if !strings.HasSuffix(out, "\n") {
		t.Fatalf("output does not end in a newline: %q", out)
	}
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	objects := make([]map[string]any, len(lines))
	for i, line := range lines {
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err != nil {
			t.Fatalf("line %d is not one JSON object: %v (%q)", i, err, line)
		}
		objects[i] = obj
	}
	return objects
}

func wantJSONObject(t *testing.T, s string) map[string]any {
	t.Helper()
	var obj map[string]any
	if err := json.Unmarshal([]byte(s), &obj); err != nil {
		t.Fatalf("test expectation is not JSON: %v (%q)", err, s)
	}
	return obj
}

func lineOutput(t *testing.T, write func(*lineMode) error) map[string]any {
	t.Helper()
	var out bytes.Buffer
	l := newLineMode(strings.NewReader(""), &out)
	if err := write(l); err != nil {
		t.Fatalf("write: %v", err)
	}
	objects := decodeOutputLines(t, out.String())
	if len(objects) != 1 {
		t.Fatalf("got %d output lines, want 1: %q", len(objects), out.String())
	}
	return objects[0]
}

// TestLineModeStarted checks the session record that opens the output.
func TestLineModeStarted(t *testing.T) {
	var out bytes.Buffer
	l := newLineMode(strings.NewReader(""), &out)
	writes := []struct {
		name    string
		id      string
		created bool
	}{
		{name: "alice", id: "7f0a", created: true},
		{name: "bob", id: "12bc", created: false},
	}
	for _, w := range writes {
		out.Reset()
		if err := l.Started(w.name, w.id, w.created); err != nil {
			t.Fatalf("started: %v", err)
		}
		want := `{"type":"session","format":1,"name":"` + w.name + `","id":"` + w.id + `","created":` +
			strconv.FormatBool(w.created) + "}\n"
		if got := out.String(); got != want {
			t.Fatalf("started = %q, want %q", got, want)
		}
	}
}

// TestLineModeReplay checks that every stored record becomes one record line
// carrying the message record's fields exactly, and that a torn line writes one
// warning record before them.
func TestLineModeReplay(t *testing.T) {
	var out bytes.Buffer
	l := newLineMode(strings.NewReader(""), &out)
	if err := l.Started("alice", "7f0a", false); err != nil {
		t.Fatalf("started: %v", err)
	}
	out.Reset()
	recs := []chat.Record{
		{At: time.Date(2026, 12, 3, 12, 0, 0, 123_456_789, time.FixedZone("UTC+2", 2*60*60)), Dir: chat.DirIn, Peer: "worker@hostB", Text: "line one\nline two\x00"},
		{At: time.Date(2026, 12, 3, 12, 0, 1, 0, time.UTC), Dir: chat.DirOut, Peer: "worker@hostB", Text: "hello", Result: chat.ResultSent},
	}
	if err := l.Replay(recs, true); err != nil {
		t.Fatalf("replay: %v", err)
	}
	objects := decodeOutputLines(t, out.String())
	if len(objects) != 3 {
		t.Fatalf("got %d output lines, want one warning and two records", len(objects))
	}
	wantWarning := wantJSONObject(t, `{"type":"warning","message":"the message record of chat session \"alice\" has an unreadable line that was skipped"}`)
	if !reflect.DeepEqual(objects[0], wantWarning) {
		t.Fatalf("warning record = %v, want %v", objects[0], wantWarning)
	}
	wantFirst := wantJSONObject(t, `{"type":"record","at":"2026-12-03T10:00:00.123Z","dir":"in","peer":"worker@hostB","text":"line one\nline two\u0000"}`)
	if !reflect.DeepEqual(objects[1], wantFirst) {
		t.Fatalf("first record = %v, want %v", objects[1], wantFirst)
	}
	wantSecond := wantJSONObject(t, `{"type":"record","at":"2026-12-03T12:00:01.000Z","dir":"out","peer":"worker@hostB","text":"hello","result":"sent"}`)
	if !reflect.DeepEqual(objects[2], wantSecond) {
		t.Fatalf("second record = %v, want %v", objects[2], wantSecond)
	}
}

// TestLineModeState checks the registered and the unregistered state record.
func TestLineModeState(t *testing.T) {
	cases := []struct {
		name string
		s    chat.RunState
		want string
	}{
		{name: "registered", s: chat.RunState{Registered: true, Address: "alice@hostA"}, want: `{"type":"state","registered":true,"address":"alice@hostA"}`},
		{name: "unregistered", s: chat.RunState{Registered: false, Reason: "connecting to the Broker"}, want: `{"type":"state","registered":false,"reason":"connecting to the Broker"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := lineOutput(t, func(l *lineMode) error { return l.State(tc.s) })
			if want := wantJSONObject(t, tc.want); !reflect.DeepEqual(got, want) {
				t.Fatalf("state = %v, want %v", got, want)
			}
		})
	}
}

// TestLineModeUnregisteredStateCarriesAReason checks that an unregistered state
// line carries a reason.
func TestLineModeUnregisteredStateCarriesAReason(t *testing.T) {
	out := &safeBuffer{}
	l := newLineMode(strings.NewReader(""), out)
	if err := l.State(chat.RunState{Reason: "connecting to the Broker"}); err != nil {
		t.Fatalf("state: %v", err)
	}
	first := ""
	for _, line := range strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n") {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil || record["type"] != "state" {
			continue
		}
		if first == "" {
			first = line
		}
		if registered, _ := record["registered"].(bool); !registered {
			if reason, _ := record["reason"].(string); reason == "" {
				t.Fatalf("an unregistered state line carries no reason: %q", line)
			}
		}
	}
	want := `{"type":"state","registered":false,"reason":"connecting to the Broker"}`
	if first != want {
		t.Fatalf("first state line = %q, want %q", first, want)
	}
}

// TestLineModeMessage checks the message record, its UTC RFC 3339 time and that
// a multi-line text stays on one output line.
func TestLineModeMessage(t *testing.T) {
	var out bytes.Buffer
	l := newLineMode(strings.NewReader(""), &out)
	at := time.Date(2026, 12, 3, 12, 0, 0, 500_000_000, time.FixedZone("UTC+2", 2*60*60))
	wrote, err := l.Message("worker@hostB", "line one\nline two\x00", at)
	if err != nil {
		t.Fatalf("message: %v", err)
	}
	if !wrote {
		t.Fatalf("message reported no byte written")
	}
	objects := decodeOutputLines(t, out.String())
	if len(objects) != 1 {
		t.Fatalf("got %d output lines, want 1", len(objects))
	}
	want := wantJSONObject(t, `{"type":"message","from":"worker@hostB","text":"line one\nline two\u0000","at":"2026-12-03T10:00:00Z"}`)
	if !reflect.DeepEqual(objects[0], want) {
		t.Fatalf("message = %v, want %v", objects[0], want)
	}
}

// TestLineModeResult checks the result record's data for every operation and
// its error form, including the echoed id.
func TestLineModeResult(t *testing.T) {
	cases := []struct {
		name string
		r    chat.Result
		want string
	}{
		{
			name: "send",
			r:    chat.Result{ID: "1", Kind: chat.OpSend, OK: true, To: "worker@hostB"},
			want: `{"type":"result","id":"1","op":"send","ok":true,"data":{"to":"worker@hostB"}}`,
		},
		{
			name: "send without id",
			r:    chat.Result{Kind: chat.OpSend, OK: true, To: "worker@hostB"},
			want: `{"type":"result","op":"send","ok":true,"data":{"to":"worker@hostB"}}`,
		},
		{
			name: "join",
			r:    chat.Result{ID: "2", Kind: chat.OpJoin, OK: true, Topics: []string{"a", "b"}},
			want: `{"type":"result","id":"2","op":"join","ok":true,"data":{"topics":["a","b"]}}`,
		},
		{
			name: "leave with no topics",
			r:    chat.Result{ID: "3", Kind: chat.OpLeave, OK: true},
			want: `{"type":"result","id":"3","op":"leave","ok":true,"data":{"topics":[]}}`,
		},
		{
			name: "list agents",
			r: chat.Result{ID: "4", Kind: chat.OpListAgents, OK: true, Self: "me@hostA", SelfUnique: "me [abcdef]@6e604beef00d", Agents: []chat.AgentInfo{
				{Address: "worker@hostB", UniqueAddress: "worker [123abc]@6e604beef00d", SharedTopics: []string{"t1"}, Status: "idle", Account: "u", PreviousName: "old"},
				{Address: "other@hostB"},
			}},
			want: `{"type":"result","id":"4","op":"list_agents","ok":true,"data":{"self_address":"me@hostA","self_unique_address":"me [abcdef]@6e604beef00d","agents":[{"address":"worker@hostB","unique_address":"worker [123abc]@6e604beef00d","shared_topics":["t1"],"status":"idle","account":"u","previous_name":"old"},{"address":"other@hostB","unique_address":"","shared_topics":[]}]}}`,
		},
		{
			name: "list topics",
			r: chat.Result{ID: "5", Kind: chat.OpListTopics, OK: true, Joined: []string{"t1"}, Public: []chat.PublicTopic{
				{Name: "p1"},
				{Name: "p2", Description: "second"},
			}},
			want: `{"type":"result","id":"5","op":"list_topics","ok":true,"data":{"joined_topics":["t1"],"public_topics":[{"name":"p1"},{"name":"p2","description":"second"}]}}`,
		},
		{
			name: "failure",
			r:    chat.Result{ID: "6", Kind: chat.OpSend, Code: "not_registered", Message: "Not sent: the agent is not registered"},
			want: `{"type":"result","id":"6","op":"send","ok":false,"error":{"code":"not_registered","message":"Not sent: the agent is not registered"}}`,
		},
		{
			name: "send file",
			r: chat.Result{ID: "7", Kind: chat.OpSendFile, OK: true, OfferID: "o1", Delivery: "inline", Size: 5, State: "hashing",
				Message: "Offered the file to bob@hostB; the offer id is o1."},
			want: `{"type":"result","id":"7","op":"send_file","ok":true,"data":{"offer_id":"o1","delivery":"inline","size":5,"state":"hashing","result":"Offered the file to bob@hostB; the offer id is o1."}}`,
		},
		{
			name: "accept file",
			r: chat.Result{ID: "8", Kind: chat.OpAcceptFile, OK: true, OfferID: "o1", Directory: "/r/.peers-received",
				Message: "Accepted offer o1; receiving into /r/.peers-received."},
			want: `{"type":"result","id":"8","op":"accept_file","ok":true,"data":{"offer_id":"o1","directory":"/r/.peers-received","result":"Accepted offer o1; receiving into /r/.peers-received."}}`,
		},
		{
			name: "decline file",
			r:    chat.Result{ID: "9", Kind: chat.OpDeclineFile, OK: true, OfferID: "o1", Message: "Declined offer o1."},
			want: `{"type":"result","id":"9","op":"decline_file","ok":true,"data":{"result":"Declined offer o1."}}`,
		},
		{
			name: "cancel transfer",
			r:    chat.Result{ID: "10", Kind: chat.OpCancelTransfer, OK: true, OfferID: "o1", Message: "Cancelled transfer o1."},
			want: `{"type":"result","id":"10","op":"cancel_transfer","ok":true,"data":{"result":"Cancelled transfer o1."}}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := lineOutput(t, func(l *lineMode) error { return l.Result(tc.r) })
			if want := wantJSONObject(t, tc.want); !reflect.DeepEqual(got, want) {
				t.Fatalf("result = %v, want %v", got, want)
			}
		})
	}
}

// TestLineModeWarningRecord checks that a warning becomes one warning record
// carrying the text unchanged.
func TestLineModeWarningRecord(t *testing.T) {
	var out bytes.Buffer
	l := newLineMode(strings.NewReader(""), &out)
	if err := l.Warning(`cannot append to the message record of chat session "alice": boom`); err != nil {
		t.Fatalf("warning: %v", err)
	}
	want := `{"type":"warning","message":"cannot append to the message record of chat session \"alice\": boom"}` + "\n"
	if got := out.String(); got != want {
		t.Fatalf("warning = %q, want %q", got, want)
	}
}

// TestLineModeWarningStaysOneLine checks that a warning text with a control
// character and a newline stays one JSON line and round-trips.
func TestLineModeWarningStaysOneLine(t *testing.T) {
	var out bytes.Buffer
	l := newLineMode(strings.NewReader(""), &out)
	text := "line one\nline two\x00"
	if err := l.Warning(text); err != nil {
		t.Fatalf("warning: %v", err)
	}
	objects := decodeOutputLines(t, out.String())
	if len(objects) != 1 {
		t.Fatalf("got %d output lines, want 1: %q", len(objects), out.String())
	}
	want := map[string]any{"type": "warning", "message": text}
	if !reflect.DeepEqual(objects[0], want) {
		t.Fatalf("warning = %v, want %v", objects[0], want)
	}
}

// TestLineModeReplayTornWarning checks that a torn message record writes one
// warning record with the exact text before the record lines, and that a whole
// record writes none.
func TestLineModeReplayTornWarning(t *testing.T) {
	recs := []chat.Record{{At: time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC), Dir: chat.DirIn, Peer: "a@b", Text: "hi"}}
	const wantRecord = `{"type":"record","at":"2026-12-03T12:00:00.000Z","dir":"in","peer":"a@b","text":"hi"}`
	cases := []struct {
		name        string
		torn        bool
		wantWarning bool
	}{
		{name: "torn", torn: true, wantWarning: true},
		{name: "whole", torn: false, wantWarning: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			l := newLineMode(strings.NewReader(""), &out)
			if err := l.Started("alice", "7f0a", false); err != nil {
				t.Fatalf("started: %v", err)
			}
			out.Reset()
			if err := l.Replay(recs, tc.torn); err != nil {
				t.Fatalf("replay: %v", err)
			}
			lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
			if !tc.wantWarning {
				if len(lines) != 1 || lines[0] != wantRecord {
					t.Fatalf("replay wrote %q, want one record line %q", out.String(), wantRecord)
				}
				return
			}
			if len(lines) != 2 {
				t.Fatalf("got %d lines, want 2: %q", len(lines), out.String())
			}
			wantWarning := `{"type":"warning","message":"the message record of chat session \"alice\" has an unreadable line that was skipped"}`
			if lines[0] != wantWarning {
				t.Fatalf("first line = %q, want %q", lines[0], wantWarning)
			}
			if lines[1] != wantRecord {
				t.Fatalf("second line = %q, want %q", lines[1], wantRecord)
			}
		})
	}
}

// TestLineModeNoTopic checks the no_topic record, its empty-array default
// topics and both of its message endings, byte for byte.
func TestLineModeNoTopic(t *testing.T) {
	cases := []struct {
		name     string
		defaults []string
		want     string
	}{
		{
			name: "no default topic",
			want: `{"type":"no_topic","default_topics":[],"message":"In no topic: no other agent can see this session; join one with the join operation and a topic name"}`,
		},
		{
			name:     "default topics",
			defaults: []string{"d1", "d2"},
			want:     `{"type":"no_topic","default_topics":["d1","d2"],"message":"In no topic: no other agent can see this session; join one with the join operation and a topic name, or the default topic with a join without a name"}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			l := newLineMode(strings.NewReader(""), &out)
			if err := l.NoTopic(tc.defaults); err != nil {
				t.Fatalf("noTopic: %v", err)
			}
			if got := out.String(); got != tc.want+"\n" {
				t.Fatalf("noTopic = %q, want %q", got, tc.want+"\n")
			}
		})
	}
}

// TestLineModeCloseDoesNothing checks that closing the front end writes nothing.
func TestLineModeCloseDoesNothing(t *testing.T) {
	var out bytes.Buffer
	l := newLineMode(strings.NewReader(""), &out)
	if err := l.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if out.Len() != 0 {
		t.Fatalf("close wrote %q", out.String())
	}
}

type lineRejectRecord struct {
	id, op, code, message string
}

type fakeLineModeRunner struct {
	ops     []chat.Op
	rejects []lineRejectRecord
}

func (f *fakeLineModeRunner) Do(_ context.Context, op chat.Op) {
	f.ops = append(f.ops, op)
}

func (f *fakeLineModeRunner) Reject(id, op, code, message string) {
	f.rejects = append(f.rejects, lineRejectRecord{id: id, op: op, code: code, message: message})
}

// TestLineModeServeParsesOperations checks each input operation's parsing into
// one operation, in input order, with quit ending the loop.
func TestLineModeServeParsesOperations(t *testing.T) {
	input := strings.Join([]string{
		`{"op":"send","id":"1","to":"worker@hostB","text":"hello"}`,
		`{"op":"join","id":"2","name":"topic-a","public":true,"description":"desc"}`,
		`{"op":"join","id":"3"}`,
		`{"op":"leave","id":"4","name":"topic-a"}`,
		`{"op":"leave","id":"5"}`,
		`{"op":"list_agents","id":"6","topic":"t","broker":"hostB","name":"worker"}`,
		`{"op":"list_topics","id":"7"}`,
		`{"op":"send_file","id":"8","to":"worker@hostB","path":"proj/report.pdf","note":"a note"}`,
		`{"op":"send_file","id":"9","to":"worker@hostB","path":"report.pdf"}`,
		`{"op":"accept_file","id":"10","offer_id":"o1"}`,
		`{"op":"decline_file","id":"11","offer_id":"o2","note":"no thanks"}`,
		`{"op":"cancel_transfer","id":"12","offer_id":"o3"}`,
		`{"op":"list_transfers","id":"13"}`,
		`{"op":"quit"}`,
	}, "\n") + "\n"
	f := &fakeLineModeRunner{}
	l := newLineMode(strings.NewReader(input), io.Discard)
	if err := l.readLoop(context.Background(), f); err != nil {
		t.Fatalf("readLoop: %v", err)
	}
	want := []chat.Op{
		{ID: "1", Kind: chat.OpSend, To: "worker@hostB", Text: "hello"},
		{ID: "2", Kind: chat.OpJoin, Topic: "topic-a", Public: true, Description: "desc"},
		{ID: "3", Kind: chat.OpJoin},
		{ID: "4", Kind: chat.OpLeave, Topic: "topic-a"},
		{ID: "5", Kind: chat.OpLeave},
		{ID: "6", Kind: chat.OpListAgents, FilterTopic: "t", FilterBroker: "hostB", FilterName: "worker"},
		{ID: "7", Kind: chat.OpListTopics},
		{ID: "8", Kind: chat.OpSendFile, To: "worker@hostB", Path: "proj/report.pdf", Note: "a note"},
		{ID: "9", Kind: chat.OpSendFile, To: "worker@hostB", Path: "report.pdf"},
		{ID: "10", Kind: chat.OpAcceptFile, OfferID: "o1"},
		{ID: "11", Kind: chat.OpDeclineFile, OfferID: "o2", Note: "no thanks"},
		{ID: "12", Kind: chat.OpCancelTransfer, OfferID: "o3"},
		{ID: "13", Kind: chat.OpListTransfers},
	}
	if !reflect.DeepEqual(f.ops, want) {
		t.Fatalf("operations = %#v, want %#v", f.ops, want)
	}
	if len(f.rejects) != 0 {
		t.Fatalf("unexpected rejects: %#v", f.rejects)
	}
}

// TestLineModeServeEndsAtEndOfInput checks that the end of input acts as quit,
// including a last line without a newline.
func TestLineModeServeEndsAtEndOfInput(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  int
	}{
		{name: "empty", input: "", want: 0},
		{name: "last line without newline", input: `{"op":"list_topics","id":"1"}`, want: 1},
		{name: "quit first", input: `{"op":"quit"}` + "\n" + `{"op":"list_topics"}` + "\n", want: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeLineModeRunner{}
			l := newLineMode(strings.NewReader(tc.input), io.Discard)
			if err := l.readLoop(context.Background(), f); err != nil {
				t.Fatalf("readLoop: %v", err)
			}
			if len(f.ops) != tc.want {
				t.Fatalf("got %d operations, want %d", len(f.ops), tc.want)
			}
		})
	}
}

// TestLineModeServeRejectsMalformedInput checks that an over-long line, a
// non-object, a missing op and an unknown op each produce one invalid_argument
// rejection and that the next good line is still read.
func TestLineModeServeRejectsMalformedInput(t *testing.T) {
	long := strings.Repeat("a", maxLineBytes+1)
	input := strings.Join([]string{
		long,
		`[1,2]`,
		`{}`,
		`{"op":"bogus","id":"x"}`,
		`{"op":"send","id":"ok","to":"worker@hostB","text":"hello"}`,
		`{"op":"quit"}`,
	}, "\n") + "\n"
	f := &fakeLineModeRunner{}
	l := newLineMode(strings.NewReader(input), io.Discard)
	if err := l.readLoop(context.Background(), f); err != nil {
		t.Fatalf("readLoop: %v", err)
	}
	if len(f.rejects) != 4 {
		t.Fatalf("got %d rejections, want 4: %#v", len(f.rejects), f.rejects)
	}
	for i, r := range f.rejects {
		if r.code != "invalid_argument" {
			t.Fatalf("rejection %d code = %q, want invalid_argument", i, r.code)
		}
	}
	wantRejects := []lineRejectRecord{
		{code: "invalid_argument", message: "input line is longer than 8 MiB"},
		{code: "invalid_argument", message: "input line is not a JSON object"},
		{code: "invalid_argument", message: "input line has no op"},
		{id: "x", op: "bogus", code: "invalid_argument", message: `unknown operation "bogus"`},
	}
	if !reflect.DeepEqual(f.rejects, wantRejects) {
		t.Fatalf("rejections = %#v, want %#v", f.rejects, wantRejects)
	}
	if len(f.ops) != 1 || f.ops[0].ID != "ok" || f.ops[0].Kind != chat.OpSend {
		t.Fatalf("operations after rejections = %#v, want the send with id ok", f.ops)
	}
}

// TestLineModeServeStopsWhenContextEnds checks that an ended context stops the
// loop with no error while input is still open.
func TestLineModeServeStopsWhenContextEnds(t *testing.T) {
	pr, pw := io.Pipe()
	defer func() { _ = pr.Close() }()
	defer func() { _ = pw.Close() }()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	l := newLineMode(pr, io.Discard)
	if err := l.readLoop(ctx, &fakeLineModeRunner{}); err != nil {
		t.Fatalf("readLoop: %v", err)
	}
}

type partialWriter struct{}

func (partialWriter) Write(p []byte) (int, error) { return len(p) / 2, errors.New("output down") }

// TestLineModeReturnsOutputFailures checks that a failed write is returned by
// every output method, and that message reports the bytes that reached output.
func TestLineModeReturnsOutputFailures(t *testing.T) {
	l := newLineMode(strings.NewReader(""), failingWriter{})
	at := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	failures := map[string]func() error{
		"started": func() error { return l.Started("alice", "id", true) },
		"replay":  func() error { return l.Replay([]chat.Record{{At: at, Dir: chat.DirIn, Peer: "a@b", Text: "x"}}, false) },
		"state":   func() error { return l.State(chat.RunState{Registered: true, Address: "a@b"}) },
		"result":  func() error { return l.Result(chat.Result{Kind: chat.OpSend, OK: true, To: "a@b"}) },
		"noTopic": func() error { return l.NoTopic(nil) },
		"warning": func() error { return l.Warning("boom") },
	}
	for name, call := range failures {
		if err := call(); err == nil {
			t.Fatalf("%s returned no error for a failing writer", name)
		}
	}
	if wrote, err := l.Message("a@b", "x", at); wrote || err == nil {
		t.Fatalf("message wrote=%v err=%v, want wrote=false and an error", wrote, err)
	}
	if wrote, err := newLineMode(strings.NewReader(""), partialWriter{}).Message("a@b", "x", at); !wrote || err == nil {
		t.Fatalf("message with a partial write wrote=%v err=%v, want wrote=true and an error", wrote, err)
	}
}

// TestLineModeSessionAndReplayPrecedeState checks the output order the engine
// relies on: the session line first, the replayed records next, the state last.
func TestLineModeSessionAndReplayPrecedeState(t *testing.T) {
	var out bytes.Buffer
	l := newLineMode(strings.NewReader(""), &out)
	if err := l.Started("alice", "id", false); err != nil {
		t.Fatalf("started: %v", err)
	}
	recs := []chat.Record{{At: time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC), Dir: chat.DirIn, Peer: "a@b", Text: "hi"}}
	if err := l.Replay(recs, false); err != nil {
		t.Fatalf("replay: %v", err)
	}
	if err := l.State(chat.RunState{Registered: true, Address: "alice@hostA"}); err != nil {
		t.Fatalf("state: %v", err)
	}
	objects := decodeOutputLines(t, out.String())
	want := []string{"session", "record", "state"}
	if len(objects) != len(want) {
		t.Fatalf("got %d lines, want %d", len(objects), len(want))
	}
	for i, typ := range want {
		if objects[i]["type"] != typ {
			t.Fatalf("line %d type = %v, want %s", i, objects[i]["type"], typ)
		}
	}
}

// TestLineModeTransferList checks the list_transfers data: its members, the
// delivery of each entry, and the other side's strings, whose decoded values
// are the originals and whose empty ones are left out.
func TestLineModeTransferList(t *testing.T) {
	long := strings.Repeat("n", envelope.MaxNoticeFieldBytes)
	peer := "bob@hostB"
	name := "evil\nname" + string(rune(0x202E))
	reason := "declined\nwhy" + string(rune(0x202E))
	r := chat.Result{
		ID:   "1",
		Kind: chat.OpListTransfers,
		OK:   true,
		Incoming: []chat.TransferInfo{{
			OfferID: "o1", Peer: peer, Name: name, Size: 5, Delivery: "inline",
			SHA256: "abc", State: "completed", Bytes: 5, Reason: reason, LocalPath: "/recv/file.txt",
		}},
		Outgoing: []chat.TransferInfo{{
			OfferID: "o2", Peer: "c@hostC", Name: long, Size: 900_000, Delivery: "channel", State: "offered",
		}},
	}
	out := lineOutput(t, func(l *lineMode) error { return l.Result(r) })
	if out["op"] != "list_transfers" {
		t.Fatalf("op = %v, want list_transfers", out["op"])
	}
	data, ok := out["data"].(map[string]any)
	if !ok {
		t.Fatalf("data = %v", out["data"])
	}
	if data["truncated"] != false {
		t.Fatalf("truncated = %v, want false", data["truncated"])
	}
	incoming, ok := data["incoming"].([]any)
	if !ok || len(incoming) != 1 {
		t.Fatalf("incoming = %v", data["incoming"])
	}
	entry := incoming[0].(map[string]any)
	for field, want := range map[string]string{
		"offer_id":   "o1",
		"peer":       peer,
		"name":       name,
		"reason":     reason,
		"delivery":   "inline",
		"sha256":     "abc",
		"state":      "completed",
		"local_path": "/recv/file.txt",
	} {
		if entry[field] != want {
			t.Fatalf("%s = %v, want %q", field, entry[field], want)
		}
	}
	if entry["size"] != float64(5) || entry["bytes"] != float64(5) {
		t.Fatalf("size = %v, bytes = %v", entry["size"], entry["bytes"])
	}
	outgoing, ok := data["outgoing"].([]any)
	if !ok || len(outgoing) != 1 {
		t.Fatalf("outgoing = %v", data["outgoing"])
	}
	outEntry := outgoing[0].(map[string]any)
	gotName, _ := outEntry["name"].(string)
	if want := decodedLiteral(t, envelope.QuoteUntrustedMax(long, envelope.MaxNoticeFieldBytes)); gotName != want {
		t.Fatalf("outgoing name = %.80q, want the truncated original", gotName)
	}
	if !strings.HasSuffix(gotName, " [truncated]") {
		t.Fatalf("outgoing name %q does not carry the truncation marker", gotName)
	}
	if outEntry["delivery"] != "channel" {
		t.Fatalf("outgoing delivery = %v, want channel", outEntry["delivery"])
	}
	if _, ok := outEntry["reason"]; ok {
		t.Fatalf("outgoing reason = %v, want the member left out when empty", outEntry["reason"])
	}
}

// TestLineTransferFormDecodesLikeAToolResult checks that a line-mode entry and
// a tool result carrying the same string decode to the same value, which is
// the original string.
func TestLineTransferFormDecodesLikeAToolResult(t *testing.T) {
	value := "evil\nname" + string(rune(0x202E))
	// A tool result writes the same literal directly as the JSON value.
	var tool struct {
		Name string `json:"name"`
	}
	doc := []byte(`{"name":` + envelope.QuoteUntrustedMax(value, envelope.MaxNoticeFieldBytes) + `}`)
	if err := json.Unmarshal(doc, &tool); err != nil {
		t.Fatalf("decode the tool result: %v", err)
	}
	if tool.Name != value {
		t.Fatalf("the tool result decodes to %q, want the original %q", tool.Name, value)
	}

	out := lineOutput(t, func(l *lineMode) error {
		return l.Result(chat.Result{Kind: chat.OpListTransfers, OK: true,
			Incoming: []chat.TransferInfo{{OfferID: "o1", Name: value, State: "offered"}}})
	})
	data := out["data"].(map[string]any)
	entry := data["incoming"].([]any)[0].(map[string]any)
	if entry["name"] != tool.Name {
		t.Fatalf("line mode decodes name %v, the tool result %v", entry["name"], tool.Name)
	}
}

// decodedLiteral returns the string a JSON decoder reads from literal.
func decodedLiteral(t *testing.T, literal string) string {
	t.Helper()
	var s string
	if err := json.Unmarshal([]byte(literal), &s); err != nil {
		t.Fatalf("decode %q: %v", literal, err)
	}
	return s
}

// TestLineModeNoticeRecord checks that a file-transfer notice is written as one
// message record whose from is the fixed notice sender.
func TestLineModeNoticeRecord(t *testing.T) {
	at := time.Date(2026, 12, 3, 14, 5, 6, 0, time.UTC)
	out := lineOutput(t, func(l *lineMode) error {
		_, err := l.Message(envelope.FileNoticeSender, "notice", at)
		return err
	})
	if out["type"] != "message" || out["from"] != envelope.FileNoticeSender || out["text"] != "notice" {
		t.Fatalf("record = %v", out)
	}
	if out["at"] != "2026-12-03T14:05:06Z" {
		t.Fatalf("at = %v", out["at"])
	}
}

// TestLineModeFileOperationFieldTypes checks that a file operation whose field
// has the wrong type is rejected with invalid_argument and the field's name.
func TestLineModeFileOperationFieldTypes(t *testing.T) {
	input := strings.Join([]string{
		`{"op":"send_file","to":1,"path":"p"}`,
		`{"op":"accept_file","offer_id":1}`,
		`{"op":"decline_file","offer_id":"o","note":1}`,
		`{"op":"cancel_transfer","offer_id":1}`,
	}, "\n") + "\n"
	f := &fakeLineModeRunner{}
	l := newLineMode(strings.NewReader(input), io.Discard)
	if err := l.readLoop(context.Background(), f); err != nil {
		t.Fatalf("readLoop: %v", err)
	}
	want := []lineRejectRecord{
		{op: "send_file", code: "invalid_argument", message: `field "to" is not a string`},
		{op: "accept_file", code: "invalid_argument", message: `field "offer_id" is not a string`},
		{op: "decline_file", code: "invalid_argument", message: `field "note" is not a string`},
		{op: "cancel_transfer", code: "invalid_argument", message: `field "offer_id" is not a string`},
	}
	if !reflect.DeepEqual(f.rejects, want) {
		t.Fatalf("rejections = %#v, want %#v", f.rejects, want)
	}
	if len(f.ops) != 0 {
		t.Fatalf("operations = %#v, want none", f.ops)
	}
}
