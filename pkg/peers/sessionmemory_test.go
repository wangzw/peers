package peers

import (
	"context"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

func sessionValueMessage(sessionID, name string, updatedAt time.Time, topics ...Topic) *localpb.SessionValue {
	v := &localpb.SessionValue{SessionId: sessionID, Name: name}
	if !updatedAt.IsZero() {
		v.UpdatedAtMs = updatedAt.UnixMilli()
	}
	for _, t := range topics {
		v.Topics = append(v.Topics, &localpb.SessionTopic{
			Name: t.Name, IsPublic: t.Public, Description: t.Description,
		})
	}
	return v
}

func topicSummary(topics []Topic) string {
	parts := make([]string, len(topics))
	for i, t := range topics {
		mark := "-"
		if t.Public {
			mark = "p"
		}
		parts[i] = t.Name + mark + t.Description
	}
	return strings.Join(parts, ",")
}

// TestSessionValueReplacesMemoryAndCallsCallbacks checks that a session value
// replaces the memory, calls OnSessionValue then OnMembership for each value in
// arrival order, returns a deep copy from SessionMemory, and keeps answering
// after Close.
func TestSessionValueReplacesMemoryAndCallsCallbacks(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	events := make(chan string, 16)
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session:  func(context.Context) SessionReport { return sessionTestValidReport() },
		OnSessionValue: func(v SessionValue) {
			events <- "value:" + v.SessionID + ":" + v.Name + ":" + topicSummary(v.Topics)
		},
		OnMembership: func(topics []Topic) {
			events <- "membership:" + topicSummary(topics)
		},
	}, h)
	t.Cleanup(r.Close)

	if _, ok := r.SessionMemory(); ok {
		t.Fatal("SessionMemory reported a memory before any value")
	}

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	at := sessionTestBaseTime()
	v1 := sessionValueMessage("s1", "bot", at, Topic{Name: "t1", Public: true, Description: "first"})
	v2 := sessionValueMessage("s2", "bot2", at.Add(time.Second), Topic{Name: "t2"}, Topic{Name: "t3", Public: true, Description: "third"})
	if err := conn.SendSessionValue(v1); err != nil {
		t.Fatalf("SendSessionValue v1: %v", err)
	}
	if err := conn.SendSessionValue(v2); err != nil {
		t.Fatalf("SendSessionValue v2: %v", err)
	}

	wantEvents := []string{
		"value:s1:bot:t1pfirst",
		"membership:t1pfirst",
		"value:s2:bot2:t2-,t3pthird",
		"membership:t2-,t3pthird",
	}
	for i, want := range wantEvents {
		select {
		case got := <-events:
			if got != want {
				t.Fatalf("event %d = %q, want %q", i, got, want)
			}
		case <-time.After(testTimeout):
			t.Fatalf("event %d did not arrive", i)
		}
	}

	wantMemory := SessionValue{
		SessionID: "s2",
		Name:      "bot2",
		Topics:    []Topic{{Name: "t2"}, {Name: "t3", Public: true, Description: "third"}},
		UpdatedAt: time.UnixMilli(at.Add(time.Second).UnixMilli()).UTC(),
	}
	got, ok := r.SessionMemory()
	if !ok {
		t.Fatal("SessionMemory = false after a value")
	}
	if !reflect.DeepEqual(got, wantMemory) {
		t.Fatalf("SessionMemory = %+v, want %+v", got, wantMemory)
	}
	got.Topics[0].Name = "changed"
	again, _ := r.SessionMemory()
	if again.Topics[0].Name != "t2" || again.Topics[1].Name != "t3" {
		t.Fatalf("SessionMemory returned the internal slice: %+v", again)
	}

	r.Close()
	afterClose, ok := r.SessionMemory()
	if !ok || !reflect.DeepEqual(afterClose, wantMemory) {
		t.Fatalf("SessionMemory after Close = %+v, %v, want %+v", afterClose, ok, wantMemory)
	}
}

// TestSessionValueReplacesTopicMemory checks that a value replaces the topic
// memory, that a session-bound Join calls no OnMembership and saves nothing,
// and that the following value's membership callback runs once.
func TestSessionValueReplacesTopicMemory(t *testing.T) {
	path := peerstest.SocketPath(t)
	var leaveMu sync.Mutex
	var leaves []string
	s := peerstest.Start(t, path, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
		LeaveTopic: func(_ context.Context, req *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			leaveMu.Lock()
			leaves = append(leaves, req.GetName())
			leaveMu.Unlock()
			return &localpb.LeaveTopicResponse{}, nil
		},
	})
	store := &recordingStore{}
	memberships := make(chan []Topic, 8)
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:         "bot",
		StableID:     "room-7",
		Store:        store,
		Session:      func(context.Context) SessionReport { return sessionTestValidReport() },
		OnMembership: func(topics []Topic) { memberships <- topicCopy(topics) },
	}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	if _, err := r.Join(context.Background(), Topic{Name: "t1"}); err != nil {
		t.Fatalf("Join: %v", err)
	}
	select {
	case got := <-memberships:
		t.Fatalf("OnMembership called for Join: %+v", got)
	case <-time.After(50 * time.Millisecond):
	}
	_, saves, _, _, _, _ := store.snapshot()
	if len(saves) != 0 {
		t.Fatalf("SaveTopics called for Join: %+v", saves)
	}

	if err := conn.SendSessionValue(sessionValueMessage("s1", "bot", sessionTestBaseTime(), Topic{Name: "t2"})); err != nil {
		t.Fatalf("SendSessionValue: %v", err)
	}
	select {
	case got := <-memberships:
		want := []Topic{{Name: "t2"}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("OnMembership = %+v, want %+v", got, want)
		}
	case <-time.After(testTimeout):
		t.Fatal("OnMembership did not run for the session value")
	}
	select {
	case got := <-memberships:
		t.Fatalf("OnMembership ran more than once for one value: %+v", got)
	case <-time.After(30 * time.Millisecond):
	}

	topics, err := r.LeaveJoined(context.Background(), []string{"t1"})
	if err != nil {
		t.Fatalf("LeaveJoined t1: %v", err)
	}
	if !reflect.DeepEqual(topics, []string{"t2"}) {
		t.Fatalf("LeaveJoined topics after replacing memory = %v, want [t2]", topics)
	}
	leaveMu.Lock()
	gotLeaves := append([]string(nil), leaves...)
	leaveMu.Unlock()
	if len(gotLeaves) != 0 {
		t.Fatalf("LeaveTopic called for a topic only the old memory held: %v", gotLeaves)
	}

	if _, err := r.LeaveJoined(context.Background(), []string{"t2"}); err != nil {
		t.Fatalf("LeaveJoined t2: %v", err)
	}
	leaveMu.Lock()
	gotLeaves = append([]string(nil), leaves...)
	leaveMu.Unlock()
	if !reflect.DeepEqual(gotLeaves, []string{"t2"}) {
		t.Fatalf("LeaveTopic calls = %v, want [t2]", gotLeaves)
	}
	_, saves, _, _, _, _ = store.snapshot()
	if len(saves) != 0 {
		t.Fatalf("SaveTopics called for session-bound leaves: %+v", saves)
	}
}

// TestSessionValueCarriedToNextRegistration checks that a lost stream's next
// Registration carries the latest memory, and that a new Agent given the
// memory as SessionMemory carries it in its first Registration.
func TestSessionValueCarriedToNextRegistration(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	gotValues := make(chan struct{}, 4)
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	report := sessionTestValidReport()
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session:  func(context.Context) SessionReport { return report },
		OnSessionValue: func(SessionValue) {
			select {
			case gotValues <- struct{}{}:
			default:
			}
		},
	}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	at := sessionTestBaseTime()
	if err := conn.SendSessionValue(sessionValueMessage("S1", "bot", at, Topic{Name: "t1", Public: true, Description: "d"})); err != nil {
		t.Fatalf("SendSessionValue: %v", err)
	}
	select {
	case <-gotValues:
	case <-time.After(testTimeout):
		t.Fatal("OnSessionValue did not run")
	}
	memory, ok := r.SessionMemory()
	if !ok {
		t.Fatal("SessionMemory = false after a value")
	}

	conn.End()
	second := nextAgent(t, s)
	assertRegistrationSession(t, second.First, report, &memory)
	if err := second.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete on the second stream: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the second registered state")

	r.Close()
	next := register(t, c, AgentOptions{
		Name:          "bot",
		StableID:      "room-7",
		Session:       func(context.Context) SessionReport { return report },
		SessionMemory: &memory,
	}, &testHandler{})
	t.Cleanup(next.Close)
	third := nextAgent(t, s)
	assertRegistrationSession(t, third.First, report, &memory)
	if err := third.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete on the new agent's stream: %v", err)
	}
}

// TestSessionValueIgnoredByPlainAgent checks that a plain agent ignores a
// session_value, keeping no memory and calling no callback.
func TestSessionValueIgnoredByPlainAgent(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	var callbacks atomic.Int32
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		OnSessionValue: func(SessionValue) {
			callbacks.Add(1)
		},
		OnMembership: func([]Topic) {
			callbacks.Add(1)
		},
	}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	if err := conn.SendSessionValue(sessionValueMessage("s1", "bot", sessionTestBaseTime(), Topic{Name: "t1"})); err != nil {
		t.Fatalf("SendSessionValue: %v", err)
	}
	if err := conn.Deliver(&localpb.Delivery{
		DeliveryId: 1, MessageId: "uuid-1", Sender: "alice@hostA", Text: "hi", TimeLimitMs: 5000,
	}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if got := recvAgentUp(t, conn).GetDeliveryReport(); got.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
		t.Fatalf("delivery report = %+v, want ACCEPTED", got)
	}
	if _, ok := r.SessionMemory(); ok {
		t.Fatal("a plain agent holds a session memory")
	}
	time.Sleep(30 * time.Millisecond)
	if got := callbacks.Load(); got != 0 {
		t.Fatalf("callbacks called for a plain agent's session_value: %d", got)
	}
}

// TestReportSessionPlainAgentRefused checks that ReportSession on a plain
// agent returns its text and sends nothing.
func TestReportSessionPlainAgentRefused(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)
	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	err := r.ReportSession(sessionTestValidReport())
	assertSessionLocalError(t, err, notSessionBoundText)
	if reports := conn.SessionReports(); len(reports) != 0 {
		t.Fatalf("a plain agent sent session reports: %v", reports)
	}
}

// TestReportSessionNotRegistered checks that ReportSession sends nothing and
// returns the check result while the agent is not registered.
func TestReportSessionNotRegistered(t *testing.T) {
	t.Run("before the first stream", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		s := peerstest.Start(t, path, peerstest.Handlers{})
		c := newFakeClient(t, path, fastWait)
		c.gate <- struct{}{}
		atGate := make(chan struct{}, 1)
		c.onGateWait = func() {
			select {
			case atGate <- struct{}{}:
			default:
			}
		}
		h := &testHandler{}
		r := register(t, c, AgentOptions{
			Name:     "bot",
			StableID: "room-7",
			Session:  func(context.Context) SessionReport { return sessionTestValidReport() },
		}, h)
		select {
		case <-atGate:
		case <-time.After(testTimeout):
			t.Fatal("the agent did not reach the gate")
		}
		if err := r.ReportSession(sessionTestValidReport()); err != nil {
			t.Fatalf("ReportSession before the first stream = %v, want nil", err)
		}
		err := r.ReportSession(sessionTestWith(func(r *SessionReport) { r.SessionID = "" }))
		assertSessionLocalError(t, err, sessionIDText)
		err = r.ReportSession(sessionTestWith(func(r *SessionReport) { r.PID = 0 }))
		assertSessionLocalError(t, err, sessionProcessText)
		expectNoAgent(t, s)
		r.Close()
		<-c.gate
	})

	t.Run("after a lost stream", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		s := peerstest.Start(t, path, peerstest.Handlers{})
		wp := newStepWait()
		c := newFakeClient(t, path, wp.record)
		h := &testHandler{}
		r := register(t, c, AgentOptions{
			Name:     "bot",
			StableID: "room-7",
			Session:  func(context.Context) SessionReport { return sessionTestValidReport() },
		}, h)
		t.Cleanup(r.Close)

		conn := nextAgent(t, s)
		if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")
		conn.End()
		wantLastState(t, h, func(st State) bool { return st.Phase == Connecting && hasUnavailable(st.Err) }, "the lost-stream state")

		if err := r.ReportSession(sessionTestWith(func(r *SessionReport) { r.SessionID = "S2" })); err != nil {
			t.Fatalf("ReportSession while not registered = %v, want nil", err)
		}
		err := r.ReportSession(sessionTestWith(func(r *SessionReport) { r.PID = sessionTestValidPID + 1 }))
		assertSessionLocalError(t, err, sessionSameProcessText)
		err = r.ReportSession(sessionTestWith(func(r *SessionReport) { r.SessionID = "" }))
		assertSessionLocalError(t, err, sessionIDText)
		expectNoAgent(t, s)
		if reports := conn.SessionReports(); len(reports) != 1 {
			t.Fatalf("session reports = %v, want only the registration's", reports)
		}
	})
}

// TestReportSessionOutsideRegisteredLiveRegistration checks that ReportSession
// sends nothing and returns nil on a live registration before completion and
// after not_registered puts the agent in Waiting.
func TestReportSessionOutsideRegisteredLiveRegistration(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session:  func(context.Context) SessionReport { return sessionTestValidReport() },
	}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	waitUntil(t, "the open registration stream", func() bool { return r.Local() != nil })
	if st := r.State(); st.Phase != Connecting {
		t.Fatalf("state before completion = %+v, want Connecting", st)
	}
	if err := r.ReportSession(sessionTestWith(func(r *SessionReport) { r.SessionID = "S2" })); err != nil {
		t.Fatalf("ReportSession before completion = %v, want nil", err)
	}
	if reports := conn.SessionReports(); len(reports) != 1 {
		t.Fatalf("session reports before completion = %d, want 1", len(reports))
	}

	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")
	before := conn.SessionReports()
	if len(before) != 1 {
		t.Fatalf("session reports after completion = %d, want 1", len(before))
	}
	if err := r.ReportSession(sessionTestWith(func(r *SessionReport) { r.SessionID = "S2" })); err != nil {
		t.Fatalf("ReportSession after completion = %v, want nil", err)
	}
	waitUntil(t, "the session report for S2", func() bool { return len(conn.SessionReports()) >= len(before)+1 })
	after := conn.SessionReports()
	if len(after) != len(before)+1 || after[len(after)-1].GetSessionId() != "S2" {
		t.Fatalf("session reports after reporting S2 = %v, want exactly one more with session id S2", after)
	}

	if err := conn.Send(&localpb.AgentDown{Event: &localpb.AgentDown_NotRegistered{
		NotRegistered: &localpb.RegistrationProblem{
			Reason: localpb.NotRegisteredReason_NOT_REGISTERED_REASON_BROKER_DEGRADED,
			Detail: "waiting",
		},
	}}); err != nil {
		t.Fatalf("NotRegistered: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Waiting }, "the waiting state")
	if err := r.ReportSession(sessionTestWith(func(r *SessionReport) { r.SessionID = "S3" })); err != nil {
		t.Fatalf("ReportSession in Waiting = %v, want nil", err)
	}
	if reports := conn.SessionReports(); len(reports) != len(after) {
		t.Fatalf("session reports in Waiting = %d, want %d", len(reports), len(after))
	}

	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("second Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the second registered state")
	before = conn.SessionReports()
	if len(before) != len(after) {
		t.Fatalf("session reports after the second completion = %d, want %d", len(before), len(after))
	}
	if err := r.ReportSession(sessionTestWith(func(r *SessionReport) { r.SessionID = "S3" })); err != nil {
		t.Fatalf("ReportSession after the second completion = %v, want nil", err)
	}
	waitUntil(t, "the session report for S3", func() bool { return len(conn.SessionReports()) >= len(before)+1 })
	after = conn.SessionReports()
	if len(after) != len(before)+1 || after[len(after)-1].GetSessionId() != "S3" {
		t.Fatalf("session reports after reporting S3 = %v, want exactly one more with session id S3", after)
	}
}

// TestReportSessionSendsOnSessionIDChange checks that ReportSession sends a
// session_report with the memory only when the normalized ids differ from what
// the stream last carried, and updates that record.
func TestReportSessionSendsOnSessionIDChange(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	report := sessionTestWith(func(r *SessionReport) { r.ContinuedFrom = r.SessionID })
	memory := sessionTestMemory()
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:          "bot",
		StableID:      "room-7",
		Session:       func(context.Context) SessionReport { return report },
		SessionMemory: memory,
	}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	base := sessionTestBaseTime()
	withIDs := func(id, continuedFrom string) SessionReport {
		return SessionReport{
			PID: sessionTestValidPID, StartedAt: base, SessionID: id, ContinuedFrom: continuedFrom,
		}
	}

	// The registration carried sessionTestSessionID with its continued-from
	// normalized away.
	if err := r.ReportSession(withIDs(sessionTestSessionID, "")); err != nil {
		t.Fatalf("ReportSession with the same ids = %v", err)
	}
	if err := r.ReportSession(withIDs(sessionTestSessionID, sessionTestSessionID)); err != nil {
		t.Fatalf("ReportSession with the same normalized ids = %v", err)
	}
	if err := r.ReportSession(withIDs("S2", "S1")); err != nil {
		t.Fatalf("ReportSession S2: %v", err)
	}
	waitUntil(t, "the first session_report", func() bool { return len(conn.SessionReports()) >= 2 })
	reports := conn.SessionReports()
	if len(reports) != 2 {
		t.Fatalf("session reports = %d, want 2 (unchanged reports send nothing)", len(reports))
	}
	got := reports[1]
	if got.GetSessionId() != "S2" || got.GetContinuedFrom() != "S1" || got.GetPid() != sessionTestValidPID ||
		got.GetStartedAtMs() != base.UnixMilli() {
		t.Fatalf("session_report = %+v, want S2 continued from S1", got)
	}
	wantMemory := sessionValueProto(memory)
	if !proto.Equal(got.GetMemory(), wantMemory) {
		t.Fatalf("session_report memory = %+v, want %+v", got.GetMemory(), wantMemory)
	}

	if err := r.ReportSession(withIDs("S2", "S1")); err != nil {
		t.Fatalf("ReportSession with the same S2 ids = %v", err)
	}
	if err := r.ReportSession(withIDs("S2", "S2")); err != nil {
		t.Fatalf("ReportSession with normalized S2 ids = %v", err)
	}
	waitUntil(t, "the second session_report", func() bool { return len(conn.SessionReports()) >= 3 })
	reports = conn.SessionReports()
	if len(reports) != 3 {
		t.Fatalf("session reports = %d, want 3", len(reports))
	}
	got = reports[2]
	if got.GetSessionId() != "S2" || got.GetContinuedFrom() != "" {
		t.Fatalf("normalized session_report = %+v, want S2 with empty continued_from", got)
	}

	if err := r.ReportSession(withIDs("S2", "")); err != nil {
		t.Fatalf("ReportSession with the updated record = %v", err)
	}
	if err := r.ReportSession(withIDs("S3", "")); err != nil {
		t.Fatalf("ReportSession S3: %v", err)
	}
	waitUntil(t, "the third session_report", func() bool { return len(conn.SessionReports()) >= 4 })
	reports = conn.SessionReports()
	if len(reports) != 4 {
		t.Fatalf("session reports = %d, want 4", len(reports))
	}
	if got := reports[3].GetSessionId(); got != "S3" {
		t.Fatalf("third session_report session id = %q, want S3", got)
	}
}

// TestReportSessionFailuresSendNothing checks that a report naming another
// process, or failing a check, returns the error, sends nothing and leaves the
// registration unchanged.
func TestReportSessionFailuresSendNothing(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session:  func(context.Context) SessionReport { return sessionTestValidReport() },
	}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	cases := []struct {
		name   string
		report SessionReport
		want   string
	}{
		{"another process id", sessionTestWith(func(r *SessionReport) { r.PID++ }), sessionSameProcessText},
		{"another start time", sessionTestWith(func(r *SessionReport) { r.StartedAt = r.StartedAt.Add(time.Millisecond) }), sessionSameProcessText},
		{"empty session id", sessionTestWith(func(r *SessionReport) { r.SessionID = "" }), sessionIDText},
		{"bad continued from", sessionTestWith(func(r *SessionReport) { r.ContinuedFrom = "bad\x01" }), earlierSessionIDText},
		{"too large pid", sessionTestWith(func(r *SessionReport) { r.PID = maxSessionPID + 1 }), sessionProcessText},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := r.ReportSession(tc.report)
			assertSessionLocalError(t, err, tc.want)
		})
	}
	if reports := conn.SessionReports(); len(reports) != 1 {
		t.Fatalf("failed ReportSession calls sent reports: %v", reports)
	}

	if err := r.ReportSession(sessionTestWith(func(r *SessionReport) { r.SessionID = "S2" })); err != nil {
		t.Fatalf("valid ReportSession: %v", err)
	}
	waitUntil(t, "the valid session_report", func() bool { return len(conn.SessionReports()) >= 2 })
	reports := conn.SessionReports()
	if len(reports) != 2 || reports[1].GetSessionId() != "S2" {
		t.Fatalf("session reports = %v, want the registration and S2", reports)
	}
	st := r.State()
	if st.Phase != Registered || st.AgentID != "agent-1" {
		t.Fatalf("state after a failed ReportSession = %+v, want still Registered", st)
	}
}

// TestReportSessionFaultyMemoryRefused checks that a memory from a faulty
// Broker failing check 5 makes ReportSession return the error, and that a
// later valid value replaces it.
func TestReportSessionFaultyMemoryRefused(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session:  func(context.Context) SessionReport { return sessionTestValidReport() },
	}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	if err := conn.SendSessionValue(sessionValueMessage("", "bot", sessionTestBaseTime())); err != nil {
		t.Fatalf("SendSessionValue: %v", err)
	}
	waitUntil(t, "the faulty memory", func() bool {
		memory, ok := r.SessionMemory()
		return ok && memory.SessionID == ""
	})
	err := r.ReportSession(sessionTestWith(func(r *SessionReport) { r.SessionID = "S2" }))
	assertSessionLocalError(t, err, rememberedSessionIDText)
	if reports := conn.SessionReports(); len(reports) != 1 {
		t.Fatalf("a faulty memory sent reports: %v", reports)
	}

	if err := conn.SendSessionValue(sessionValueMessage("S1", "bot", sessionTestBaseTime())); err != nil {
		t.Fatalf("SendSessionValue valid: %v", err)
	}
	waitUntil(t, "the valid memory", func() bool {
		memory, ok := r.SessionMemory()
		return ok && memory.SessionID == "S1"
	})
	if err := r.ReportSession(sessionTestWith(func(r *SessionReport) { r.SessionID = "S2" })); err != nil {
		t.Fatalf("ReportSession after a valid value = %v", err)
	}
	waitUntil(t, "the session_report", func() bool { return len(conn.SessionReports()) >= 2 })
	reports := conn.SessionReports()
	if len(reports) != 2 || reports[1].GetSessionId() != "S2" {
		t.Fatalf("session reports = %v, want S2", reports)
	}
}

// TestReportSessionCarriesLatestMemory checks that a session_report sent after
// a session value arrives carries that value as the memory.
func TestReportSessionCarriesLatestMemory(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session:  func(context.Context) SessionReport { return sessionTestValidReport() },
	}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	v := sessionValueMessage("S1", "bot", sessionTestBaseTime(), Topic{Name: "t1"})
	if err := conn.SendSessionValue(v); err != nil {
		t.Fatalf("SendSessionValue: %v", err)
	}
	waitUntil(t, "the session memory S1", func() bool {
		memory, ok := r.SessionMemory()
		return ok && memory.SessionID == "S1"
	})
	if err := r.ReportSession(sessionTestWith(func(r *SessionReport) { r.SessionID = "S2" })); err != nil {
		t.Fatalf("ReportSession: %v", err)
	}
	waitUntil(t, "the session_report", func() bool { return len(conn.SessionReports()) >= 2 })
	reports := conn.SessionReports()
	got := reports[len(reports)-1].GetMemory()
	if !proto.Equal(got, v) {
		t.Fatalf("session_report memory = %+v, want %+v", got, v)
	}
}

// TestSessionValueCallbacksNotAfterClose checks that a value whose callbacks
// wait for the topic-operation lock is dropped without callbacks when Close
// begins, while SessionMemory still answers.
func TestSessionValueCallbacksNotAfterClose(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	var callbacks atomic.Int32
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session:  func(context.Context) SessionReport { return sessionTestValidReport() },
		OnSessionValue: func(SessionValue) {
			callbacks.Add(1)
		},
		OnMembership: func([]Topic) {
			callbacks.Add(1)
		},
	}, h)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	if err := r.memory.lock(context.Background()); err != nil {
		t.Fatalf("taking the topic-operation lock: %v", err)
	}
	if err := conn.SendSessionValue(sessionValueMessage("S1", "bot", sessionTestBaseTime(), Topic{Name: "t1"})); err != nil {
		t.Fatalf("SendSessionValue: %v", err)
	}
	waitUntil(t, "the memory replacement", func() bool {
		memory, ok := r.SessionMemory()
		return ok && memory.SessionID == "S1"
	})

	closed := make(chan struct{})
	go func() {
		r.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(testTimeout):
		t.Fatal("Close did not return while the topic-operation lock was held")
	}
	r.memory.unlock()
	time.Sleep(30 * time.Millisecond)
	if got := callbacks.Load(); got != 0 {
		t.Fatalf("callbacks ran after Close: %d", got)
	}
	memory, ok := r.SessionMemory()
	if !ok || memory.SessionID != "S1" {
		t.Fatalf("SessionMemory after Close = %+v, %v, want S1", memory, ok)
	}
}

// TestReportSessionConcurrent checks under -race that concurrent ReportSession
// calls send only the distinct session ids in order and update the record.
func TestReportSessionConcurrent(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session:  func(context.Context) SessionReport { return sessionTestValidReport() },
	}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	const n = 8
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			report := sessionTestWith(func(r *SessionReport) { r.SessionID = "S-" + string(rune('A'+i)) })
			if err := r.ReportSession(report); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("ReportSession: %v", err)
	}
	waitUntil(t, "the session reports", func() bool { return len(conn.SessionReports()) >= n+1 })
	reports := conn.SessionReports()
	seen := map[string]bool{reports[0].GetSessionId(): true}
	for _, rep := range reports[1:] {
		id := rep.GetSessionId()
		if seen[id] {
			t.Fatalf("duplicate session_report for %q in %v", id, reports)
		}
		seen[id] = true
	}
	if len(reports) != n+1 {
		t.Fatalf("session reports = %d, want %d", len(reports), n+1)
	}

	lastID := reports[len(reports)-1].GetSessionId()
	if err := r.ReportSession(sessionTestWith(func(r *SessionReport) { r.SessionID = lastID })); err != nil {
		t.Fatalf("ReportSession with the last sent id: %v", err)
	}
	if got := len(conn.SessionReports()); got != n+1 {
		t.Fatalf("session reports after reporting the last sent id = %d, want %d", got, n+1)
	}

	earlierID := reports[1].GetSessionId()
	if earlierID == lastID {
		t.Fatalf("last sent id %q is not distinct from earlier id %q", lastID, earlierID)
	}
	if err := r.ReportSession(sessionTestWith(func(r *SessionReport) { r.SessionID = earlierID })); err != nil {
		t.Fatalf("ReportSession with an earlier sent id: %v", err)
	}
	waitUntil(t, "the session_report for the earlier id", func() bool { return len(conn.SessionReports()) >= n+2 })
	reports = conn.SessionReports()
	if len(reports) != n+2 {
		t.Fatalf("session reports after reporting an earlier id = %d, want %d", len(reports), n+2)
	}
	if got := reports[len(reports)-1].GetSessionId(); got != earlierID {
		t.Fatalf("last session_report session id = %q, want %q", got, earlierID)
	}
}

// TestReportSessionBlockingEnqueueDoesNotHoldAgentLock checks that
// ReportSession blocked on a full stream send queue does not hold Agent.mu:
// State answers, and clearStream plus the stream's cancel release the pending
// ReportSession and Close.
func TestReportSessionBlockingEnqueueDoesNotHoldAgentLock(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session:  func(context.Context) SessionReport { return sessionTestValidReport() },
	}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	sctx, scancel := context.WithCancel(context.Background())
	defer scancel()
	fake := newStreamState(sctx, scancel, nil, "", nil)
	r.mu.Lock()
	fake.sessionCarried = r.stream.sessionCarried
	r.stream = fake
	r.mu.Unlock()
	for i := 0; i < cap(fake.sendCh); i++ {
		fake.sendCh <- &localpb.AgentUp{}
	}

	started := make(chan struct{})
	reported := make(chan error, 1)
	changed := sessionTestWith(func(r *SessionReport) { r.SessionID = "S2" })
	go func() {
		close(started)
		reported <- r.ReportSession(changed)
	}()
	select {
	case <-started:
	case <-time.After(testTimeout):
		t.Fatal("ReportSession did not start")
	}

	stateDone := make(chan struct{})
	go func() {
		r.State()
		close(stateDone)
	}()
	select {
	case <-stateDone:
	case <-time.After(time.Second):
		t.Fatal("State blocked while ReportSession waited on a full send queue")
	}

	waitUntil(t, "ReportSession to record the carried session id", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return fake.sessionCarried.id == "S2" && fake.sessionCarried.continuedFrom == ""
	})

	select {
	case err := <-reported:
		t.Fatalf("ReportSession returned while the send queue was full: %v", err)
	default:
	}

	r.clearStream(fake)
	scancel()
	select {
	case err := <-reported:
		if err != nil {
			t.Fatalf("ReportSession = %v, want nil", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("ReportSession did not return after clearStream and cancel")
	}

	closed := make(chan struct{})
	go func() {
		r.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(testTimeout):
		t.Fatal("Close did not return after clearStream and cancel")
	}
}
