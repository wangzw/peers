package broker

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// registerSessionTestAdapter registers a plain adapter and returns its agent
// record so session key change tests can drive E2 on it directly.
func registerSessionTestAdapter(t *testing.T, tb *testBroker, name string) *agent {
	t.Helper()
	a := registerAgentAs(t, tb, nil, name)
	tb.b.mu.Lock()
	defer tb.b.mu.Unlock()
	ag := tb.b.agents[a.id]
	if ag == nil {
		t.Fatalf("agent %s is not in the table after registration", a.id)
	}
	return ag
}

// startSessionTestStream registers a plain adapter stream and returns its
// stream and agent record, for tests that read session_value events.
func startSessionTestStream(t *testing.T, tb *testBroker, name string) (*agentStream, *agent) {
	t.Helper()
	as := startAgentRegistration(t, tb.client, &localpb.Registration{
		Name:     name,
		StableId: fmt.Sprintf("session-stream-%d", testAdapterSeq.Add(1)),
	})
	complete := as.complete(eventTimeout)
	tb.b.mu.Lock()
	ag := tb.b.agents[AgentID(complete.GetAgentId())]
	tb.b.mu.Unlock()
	if ag == nil {
		t.Fatalf("agent %s is not in the table after registration", complete.GetAgentId())
	}
	return as, ag
}

// makePublicBroker turns the test Broker public in both the config fake and
// the directory fake.
func makePublicBroker(t *testing.T, tb *testBroker) {
	t.Helper()
	setDirectoryPublic(t, tb.dir, true)
	tb.cfg.setValue("broker.public", config.Value{Kind: config.KindBool, Bool: true})
}

// setAgentSessionTopicsLocked replaces a's membership and PublicTopics with
// topics. Callers must hold Broker.mu.
func setAgentSessionTopicsLocked(t *testing.T, tb *testBroker, a *agent, topics []sessionTopic) {
	t.Helper()
	for _, name := range tb.topics.TopicsOf(a.id) {
		if err := tb.topics.Leave(a.id, name); err != nil {
			t.Fatalf("Leave(%s): %v", name, err)
		}
	}
	for name := range a.public {
		delete(a.public, name)
	}
	for _, topic := range topics {
		if err := tb.topics.Join(a.id, topic.name); err != nil {
			t.Fatalf("Join(%s): %v", topic.name, err)
		}
		if topic.public {
			a.public[topic.name] = topic.description
		}
	}
}

// installLiveSession installs a live session entry for a with the given
// membership and public flags, at updatedAt.
func installLiveSession(t *testing.T, tb *testBroker, a *agent, k sessionKey, topics []sessionTopic, updatedAt time.Time) *sessionEntry {
	t.Helper()
	tb.b.mu.Lock()
	defer tb.b.mu.Unlock()
	setAgentSessionTopicsLocked(t, tb, a, topics)
	return tb.b.sessions.newLiveLocked(a.caller.UID, k, a, topics, updatedAt)
}

// addEndedSessionSource adds an ended entry, not attached to any agent, for
// rule 1 or rule 2 to copy from.
func addEndedSessionSource(t *testing.T, tb *testBroker, uid uint32, k sessionKey, topics []sessionTopic, updatedAt, endedAt time.Time) *sessionEntry {
	t.Helper()
	tb.b.mu.Lock()
	defer tb.b.mu.Unlock()
	a := testSessionAgent("source-"+k.sessionID, uid)
	e := tb.b.sessions.newLiveLocked(uid, k, a, topics, updatedAt)
	tb.b.sessions.endLocked(e, topics, endedAt)
	return e
}

// runSessionKeyChange drives changeSessionKeyLocked under accountTopicMu and
// Broker.mu, then finishSessionKeyChange after releasing Broker.mu, as E2
// requires.
func runSessionKeyChange(t *testing.T, tb *testBroker, a *agent, in sessionKeyInputs, now time.Time) *sessionDirectoryWork {
	t.Helper()
	tb.b.accountTopicMu.Lock()
	defer tb.b.accountTopicMu.Unlock()
	tb.b.mu.Lock()
	w := tb.b.changeSessionKeyLocked(a, in, now)
	tb.b.mu.Unlock()
	tb.b.finishSessionKeyChange(a, w)
	return w
}

func sessionValueTopics(v *localpb.SessionValue) map[string]*localpb.SessionTopic {
	out := make(map[string]*localpb.SessionTopic, len(v.GetTopics()))
	for _, t := range v.GetTopics() {
		out[t.GetName()] = t
	}
	return out
}

func retireCallNames(tb *testBroker) []string {
	var names []string
	for _, c := range directoryCallsOf(tb.dir, "retire") {
		names = append(names, c.Name)
	}
	return names
}

func sessionTopicDropLogs(t *testing.T, tb *testBroker) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, rec := range tb.logLines(t) {
		if rec["event"] == EvSessionTopicDropped {
			out = append(out, rec)
		}
	}
	return out
}

func assertMembership(t *testing.T, tb *testBroker, a *agent, want ...string) {
	t.Helper()
	got := tb.topics.TopicsOf(a.id)
	if len(got) != len(want) {
		t.Fatalf("membership of %s = %v, want %v", a.name, got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("membership of %s = %v, want %v", a.name, got, want)
		}
	}
}

// TestSessionKeyChangeDirectoryOutsideBrokerMu checks that a key change calls
// the directory only after releasing Broker.mu, retiring a left public topic
// and declaring stayed and joined public topics with the value's description.
func TestSessionKeyChangeDirectoryOutsideBrokerMu(t *testing.T) {
	tb := newTestBroker(t)
	makePublicBroker(t, tb)
	a := registerSessionTestAdapter(t, tb, "worker")
	now := tb.clock.Now()

	oldKey := testSessionKey(10, 100, "old")
	installLiveSession(t, tb, a, oldKey, []sessionTopic{
		{name: "left", public: true, description: "left desc"},
		{name: "stayed", public: true, description: "old desc"},
		{name: "private"},
	}, now.Add(-time.Hour))
	addEndedSessionSource(t, tb, a.caller.UID, testSessionKey(20, 200, "target"), []sessionTopic{
		{name: "stayed", public: true, description: "new desc"},
		{name: "joined", public: true, description: "join desc"},
	}, now.Add(-time.Hour), now.Add(-time.Minute))

	violations := make(chan string, 8)
	checkFree := func(op, name string) {
		if !tb.b.mu.TryLock() {
			select {
			case violations <- op + ":" + name:
			default:
			}
			return
		}
		tb.b.mu.Unlock()
	}
	tb.dir.setDeclareRetireHooks(
		func(name, _ string) error {
			checkFree("declare", name)
			return nil
		},
		func(name string) {
			checkFree("retire", name)
		},
	)
	tb.dir.ResetCalls()

	runSessionKeyChange(t, tb, a, sessionKeyInputs{
		key:           testSessionKey(10, 100, "new"),
		continuedFrom: "target",
	}, now)

	select {
	case v := <-violations:
		t.Fatalf("directory call %s ran while Broker.mu was held", v)
	default:
	}
	if got := retireCallNames(tb); len(got) != 1 || got[0] != "left" {
		t.Fatalf("retire calls = %v, want [left]", got)
	}
	declares := directoryCallsOf(tb.dir, "declare")
	wantDeclares := []directoryCall{
		{Method: "declare", Name: "stayed", Description: "new desc"},
		{Method: "declare", Name: "joined", Description: "join desc"},
	}
	if len(declares) != len(wantDeclares) {
		t.Fatalf("declare calls = %+v, want %+v", declares, wantDeclares)
	}
	for i := range wantDeclares {
		if declares[i] != wantDeclares[i] {
			t.Fatalf("declare call %d = %+v, want %+v", i, declares[i], wantDeclares[i])
		}
	}
	assertMembership(t, tb, a, "joined", "stayed")
	if got := a.public; len(got) != 2 || got["stayed"] != "new desc" || got["joined"] != "join desc" {
		t.Fatalf("PublicTopics = %v, want stayed=new desc and joined=join desc", got)
	}
	if _, ok := a.public["left"]; ok {
		t.Fatal("PublicTopics still holds the left topic")
	}
}

// TestSessionKeyChangeFailedDeclaration checks that a failed public declaration
// leaves the topic joined and non-public in PublicTopics and in the value sent,
// and retires its name when no agent holds it publicly.
func TestSessionKeyChangeFailedDeclaration(t *testing.T) {
	tb := newTestBroker(t)
	makePublicBroker(t, tb)
	as, a := startSessionTestStream(t, tb, "worker")
	now := tb.clock.Now()
	addEndedSessionSource(t, tb, a.caller.UID, testSessionKey(20, 200, "S"), []sessionTopic{
		{name: "pub", public: true, description: "desc"},
		{name: "stay"},
	}, now.Add(-time.Hour), now.Add(-time.Minute))

	tb.dir.setDeclareRetireHooks(func(name, _ string) error {
		if name == "pub" {
			return Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL, "declaration failed")
		}
		return nil
	}, nil)
	tb.dir.ResetCalls()

	runSessionKeyChange(t, tb, a, sessionKeyInputs{key: testSessionKey(10, 100, "S")}, now)

	down := as.next(eventTimeout)
	value := down.GetSessionValue()
	if value == nil {
		t.Fatalf("downstream event = %v, want session_value", down)
	}
	if value.GetSessionId() != "S" || value.GetName() != "worker" {
		t.Fatalf("session value = %+v, want session id S and name worker", value)
	}
	topics := sessionValueTopics(value)
	if pub := topics["pub"]; pub == nil || pub.GetIsPublic() || pub.GetDescription() != "" {
		t.Fatalf("session value topic pub = %+v, want non-public without description", pub)
	}
	if stay := topics["stay"]; stay == nil || stay.GetIsPublic() {
		t.Fatalf("session value topic stay = %+v, want non-public", stay)
	}
	assertMembership(t, tb, a, "pub", "stay")
	if _, ok := a.public["pub"]; ok {
		t.Fatal("PublicTopics still holds pub after its declaration failed")
	}
	if got := directoryCallsOf(tb.dir, "declare"); len(got) != 1 || got[0].Name != "pub" {
		t.Fatalf("declare calls = %+v, want one for pub", got)
	}
	if got := retireCallNames(tb); len(got) != 1 || got[0] != "pub" {
		t.Fatalf("retire calls = %v, want [pub]", got)
	}
}

// joinPublicSessionTestTopic joins id publicly to topic name through the RPC,
// bypassing the topic-change rate limiter by refilling the clock.
func joinPublicSessionTestTopic(t *testing.T, tb *testBroker, id AgentID, name, description string) {
	t.Helper()
	tb.clock.Advance(time.Second)
	if _, err := tb.client.JoinTopic(topicCallContext(t), &localpb.JoinTopicRequest{
		AgentId: string(id), Name: name, IsPublic: true, Description: description,
	}); err != nil {
		t.Fatalf("JoinTopic(%s, public): %v", name, err)
	}
}

// TestSessionKeyChangeDeclarationSurvivesRetirement checks that while a key
// change's declaration is in flight, another agent leaving the topic does not
// retire the declaration because the key change recorded its PublicTopics
// entry first.
func TestSessionKeyChangeDeclarationSurvivesRetirement(t *testing.T) {
	tb := newTestBroker(t)
	makePublicBroker(t, tb)
	plain := registerSessionTestAdapter(t, tb, "plain-holder")
	joinPublicSessionTestTopic(t, tb, plain.id, "t", "plain desc")

	a := registerSessionTestAdapter(t, tb, "worker")
	now := tb.clock.Now()
	installLiveSession(t, tb, a, testSessionKey(10, 100, "old"), nil, now.Add(-time.Hour))
	addEndedSessionSource(t, tb, a.caller.UID, testSessionKey(20, 200, "S"), []sessionTopic{
		{name: "t", public: true, description: "session desc"},
	}, now.Add(-time.Hour), now.Add(-time.Minute))
	tb.dir.ResetCalls()

	entered := make(chan struct{}, 1)
	releaseCh := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseCh) }) }
	defer release()
	tb.dir.setDeclareRetireHooks(func(name, _ string) error {
		if name == "t" {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-releaseCh
		}
		return nil
	}, nil)

	done := make(chan struct{})
	go func() {
		defer close(done)
		runSessionKeyChange(t, tb, a, sessionKeyInputs{key: testSessionKey(10, 100, "S")}, now)
	}()

	select {
	case <-entered:
	case <-done:
		release()
		t.Fatal("the key change finished without entering the declaration")
	case <-time.After(eventTimeout):
		release()
		t.Fatal("the key change did not reach the declaration within the timeout")
	}

	if _, err := tb.client.LeaveTopic(topicCallContext(t), &localpb.LeaveTopicRequest{
		AgentId: string(plain.id), Name: "t",
	}); err != nil {
		release()
		<-done
		t.Fatalf("LeaveTopic of the other holder: %v", err)
	}
	if got := retireCallNames(tb); len(got) != 0 {
		release()
		<-done
		t.Fatalf("retire calls while the declaration was in flight = %v, want none", got)
	}

	release()
	<-done

	if got := a.public["t"]; got != "session desc" {
		t.Fatalf("key change agent PublicTopics[t] = %q, want session desc", got)
	}
	if _, ok := plain.public["t"]; ok {
		t.Fatal("the plain holder still has t in PublicTopics after leaving it")
	}
	if got := tb.topics.TopicsOf(a.id); len(got) != 1 || got[0] != "t" {
		t.Fatalf("key change agent membership = %v, want [t]", got)
	}
	if declares := directoryCallsOf(tb.dir, "declare"); len(declares) != 1 || declares[0].Name != "t" || declares[0].Description != "session desc" {
		t.Fatalf("declare calls = %+v, want one for t with session desc", declares)
	}
	if got := retireCallNames(tb); len(got) != 0 {
		t.Fatalf("retire calls = %v, want none for t", got)
	}
}

// TestSessionKeyChangePublicReadErrorKeepsPublicState checks that a failed read
// of broker.public logs a Warn naming the key and leaves the PublicTopics
// entries and declarations of retained topics untouched.
func TestSessionKeyChangePublicReadErrorKeepsPublicState(t *testing.T) {
	tb := newTestBroker(t)
	makePublicBroker(t, tb)
	a := registerSessionTestAdapter(t, tb, "worker")
	now := tb.clock.Now()
	installLiveSession(t, tb, a, testSessionKey(10, 100, "old"), []sessionTopic{
		{name: "T", public: true, description: "old desc"},
	}, now.Add(-time.Hour))
	addEndedSessionSource(t, tb, a.caller.UID, testSessionKey(20, 200, "target"), []sessionTopic{
		{name: "T", public: true, description: "new desc"},
	}, now.Add(-time.Hour), now.Add(-time.Minute))
	tb.dir.ResetCalls()
	tb.cfg.getErrs["broker.public"] = errors.New("boom")
	t.Cleanup(func() { delete(tb.cfg.getErrs, "broker.public") })

	runSessionKeyChange(t, tb, a, sessionKeyInputs{
		key:           testSessionKey(10, 100, "new"),
		continuedFrom: "target",
	}, now)

	if got := a.public["T"]; got != "old desc" {
		t.Fatalf("PublicTopics[T] after the failed read = %q, want old desc unchanged", got)
	}
	assertMembership(t, tb, a, "T")
	if got := retireCallNames(tb); len(got) != 0 {
		t.Fatalf("retire calls after the failed read = %v, want none", got)
	}
	if got := directoryCallsOf(tb.dir, "declare"); len(got) != 0 {
		t.Fatalf("declare calls after the failed read = %+v, want none", got)
	}
	found := false
	for _, rec := range tb.logLines(t) {
		if rec["level"] == "WARN" && rec["key"] == "broker.public" {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("no Warn naming broker.public was logged")
	}
}

// TestSessionKeyChangePublicTopics checks that a left public topic and a topic
// the new value makes non-public lose their PublicTopics entries and are
// retired only when no other agent holds them publicly.
func TestSessionKeyChangePublicTopics(t *testing.T) {
	tb := newTestBroker(t)
	makePublicBroker(t, tb)
	plain := registerSessionTestAdapter(t, tb, "plain-holder")
	joinPublicSessionTestTopic(t, tb, plain.id, "leftHeld", "plain left")
	joinPublicSessionTestTopic(t, tb, plain.id, "madePrivateHeld", "plain private")

	a := registerSessionTestAdapter(t, tb, "worker")
	now := tb.clock.Now()
	installLiveSession(t, tb, a, testSessionKey(10, 100, "old"), []sessionTopic{
		{name: "leftHeld", public: true, description: "a left held"},
		{name: "leftSolo", public: true, description: "a left solo"},
		{name: "madePrivateHeld", public: true, description: "a private held"},
		{name: "madePrivateSolo", public: true, description: "a private solo"},
	}, now.Add(-time.Hour))
	addEndedSessionSource(t, tb, a.caller.UID, testSessionKey(20, 200, "target"), []sessionTopic{
		{name: "madePrivateHeld"},
		{name: "madePrivateSolo"},
	}, now.Add(-time.Hour), now.Add(-time.Minute))
	tb.dir.ResetCalls()

	runSessionKeyChange(t, tb, a, sessionKeyInputs{
		key:           testSessionKey(10, 100, "new"),
		continuedFrom: "target",
	}, now)

	assertMembership(t, tb, a, "madePrivateHeld", "madePrivateSolo")
	assertMembership(t, tb, plain, "leftHeld", "madePrivateHeld")
	if len(a.public) != 0 {
		t.Fatalf("PublicTopics after key change = %v, want empty", a.public)
	}
	if got := plain.public["leftHeld"]; got != "plain left" {
		t.Fatalf("plain PublicTopics[leftHeld] = %q, want plain left", got)
	}
	if got := plain.public["madePrivateHeld"]; got != "plain private" {
		t.Fatalf("plain PublicTopics[madePrivateHeld] = %q, want plain private", got)
	}
	if got := retireCallNames(tb); len(got) != 2 || got[0] != "leftSolo" || got[1] != "madePrivateSolo" {
		t.Fatalf("retire calls = %v, want [leftSolo madePrivateSolo]", got)
	}
	if declares := directoryCallsOf(tb.dir, "declare"); len(declares) != 0 {
		t.Fatalf("declare calls = %+v, want none", declares)
	}
	value := tb.b.sessionValueLocked(a)
	if value == nil {
		t.Fatal("sessionValueLocked returned nil")
	}
	for _, st := range value.GetTopics() {
		if st.GetIsPublic() {
			t.Fatalf("session value topic %s is public, want all non-public", st.GetName())
		}
	}

	// The held topic is retired once its other public holder leaves it.
	tb.dir.ResetCalls()
	tb.clock.Advance(time.Second)
	if _, err := tb.client.LeaveTopic(topicCallContext(t), &localpb.LeaveTopicRequest{
		AgentId: string(plain.id), Name: "leftHeld",
	}); err != nil {
		t.Fatalf("LeaveTopic(leftHeld): %v", err)
	}
	if got := retireCallNames(tb); len(got) != 1 || got[0] != "leftHeld" {
		t.Fatalf("retire calls after the last holder left = %v, want [leftHeld]", got)
	}
}

// TestSessionKeyChangeKeepsSharedTopic checks that a topic both values hold is
// neither left nor joined, for a copied value and for a return to a held key.
func TestSessionKeyChangeKeepsSharedTopic(t *testing.T) {
	now := func(tb *testBroker) time.Time { return tb.clock.Now() }

	t.Run("copied value", func(t *testing.T) {
		tb := newTestBroker(t)
		a := registerSessionTestAdapter(t, tb, "worker")
		base := now(tb)
		installLiveSession(t, tb, a, testSessionKey(10, 100, "old"), []sessionTopic{
			{name: "t1"}, {name: "t2"},
		}, base.Add(-time.Hour))
		addEndedSessionSource(t, tb, a.caller.UID, testSessionKey(20, 200, "target"), []sessionTopic{
			{name: "t1"}, {name: "t3"},
		}, base.Add(-time.Hour), base.Add(-time.Minute))
		tb.topics.ResetCalls()

		runSessionKeyChange(t, tb, a, sessionKeyInputs{
			key:           testSessionKey(10, 100, "new"),
			continuedFrom: "target",
		}, base)

		calls := tb.topics.JoinLeaveCalls()
		if len(calls) != 2 || calls[0].Method != "leave" || calls[0].Name != "t2" ||
			calls[1].Method != "join" || calls[1].Name != "t3" {
			t.Fatalf("topic calls during the key change = %+v, want only leave t2 and join t3", calls)
		}
		assertMembership(t, tb, a, "t1", "t3")
	})

	t.Run("return to held key", func(t *testing.T) {
		tb := newTestBroker(t)
		a := registerSessionTestAdapter(t, tb, "worker")
		base := now(tb)
		heldKey := testSessionKey(10, 100, "held")
		installLiveSession(t, tb, a, heldKey, []sessionTopic{{name: "t1"}, {name: "t3"}}, base.Add(-2*time.Hour))

		tb.b.mu.Lock()
		b := tb.b
		b.sessions.endLocked(a.session, b.entryTopicsLocked(a.session), base.Add(-time.Hour))
		setAgentSessionTopicsLocked(t, tb, a, []sessionTopic{{name: "t1"}, {name: "t2"}})
		b.sessions.newLiveLocked(a.caller.UID, testSessionKey(10, 100, "current"), a, []sessionTopic{{name: "t1"}, {name: "t2"}}, base.Add(-time.Hour))
		tb.b.mu.Unlock()
		tb.topics.ResetCalls()

		runSessionKeyChange(t, tb, a, sessionKeyInputs{key: heldKey}, base)

		calls := tb.topics.JoinLeaveCalls()
		if len(calls) != 2 || calls[0].Method != "leave" || calls[0].Name != "t2" ||
			calls[1].Method != "join" || calls[1].Name != "t3" {
			t.Fatalf("topic calls during the return = %+v, want only leave t2 and join t3", calls)
		}
		assertMembership(t, tb, a, "t1", "t3")
		if a.session == nil || a.session.key != heldKey {
			t.Fatalf("agent session = %+v, want revived held key %+v", a.session, heldKey)
		}
	})
}

// TestSessionKeyChangeReturnToHeldKeyAfterLeavingTopic checks REQ-topics-044
// after a session leaves a topic under a later key: returning to its held key
// joins only the topic that key holds and the current key lacks, and neither
// removes nor adds the topic both keys hold.
func TestSessionKeyChangeReturnToHeldKeyAfterLeavingTopic(t *testing.T) {
	tb := newTestBroker(t)
	a := registerSessionTestAdapter(t, tb, "worker")
	base := tb.clock.Now()
	heldKey := testSessionKey(10, 100, "held")
	installLiveSession(t, tb, a, heldKey, []sessionTopic{{name: "t1"}, {name: "t3"}}, base.Add(-2*time.Hour))

	tb.b.mu.Lock()
	b := tb.b
	b.sessions.endLocked(a.session, b.entryTopicsLocked(a.session), base.Add(-time.Hour))
	setAgentSessionTopicsLocked(t, tb, a, []sessionTopic{{name: "t3"}})
	b.sessions.newLiveLocked(a.caller.UID, testSessionKey(10, 100, "current"), a, []sessionTopic{{name: "t3"}}, base.Add(-time.Hour))
	tb.b.mu.Unlock()
	tb.topics.ResetCalls()

	runSessionKeyChange(t, tb, a, sessionKeyInputs{key: heldKey}, base)

	calls := tb.topics.JoinLeaveCalls()
	if len(calls) != 1 || calls[0].Method != "join" || calls[0].Name != "t1" {
		t.Fatalf("topic calls during the return = %+v, want only join t1", calls)
	}
	for _, call := range calls {
		if call.Name == "t3" {
			t.Fatalf("the shared topic t3 was %sed during the return", call.Method)
		}
	}
	assertMembership(t, tb, a, "t1", "t3")
	if a.session == nil || a.session.key != heldKey {
		t.Fatalf("agent session = %+v, want revived held key %+v", a.session, heldKey)
	}
}

// TestSessionKeyChangeInProcessResumeOfEndedSession checks REQ-topics-038: a
// session-bound agent that changes its session id in process to the session id
// of another process's ended entry is in the ended entry's topics, and a topic
// both keys hold is neither left nor joined.
func TestSessionKeyChangeInProcessResumeOfEndedSession(t *testing.T) {
	tb := newTestBroker(t)
	base := tb.clock.Now()
	a, _ := registerSessionAgent(t, tb, nil, "worker", "resume-038", testSessionReport(10, 100, "SA"))
	sessionJoinTopic(t, tb, nil, a, "t2")
	sessionJoinTopic(t, tb, nil, a, "t3")
	tb.b.mu.Lock()
	uid := tb.b.agents[a.id].caller.UID
	tb.b.mu.Unlock()
	addEndedSessionSource(t, tb, uid, testSessionKey(20, 200, "SX"), []sessionTopic{
		{name: "t1"},
		{name: "t3"},
	}, base.Add(-time.Hour), base.Add(-time.Minute))
	tb.topics.ResetCalls()

	a.sendSessionReport(testSessionReport(10, 100, "SX"))
	value := a.nextSessionValue(eventTimeout)
	if got := value.GetSessionId(); got != "SX" {
		t.Fatalf("session value session id = %q, want SX", got)
	}
	topics := sessionValueTopics(value)
	if len(topics) != 2 || topics["t1"] == nil || topics["t3"] == nil || topics["t2"] != nil {
		t.Fatalf("session value topics = %v, want t1 and t3", value.GetTopics())
	}
	calls := tb.topics.JoinLeaveCalls()
	if len(calls) != 2 || calls[0].Method != "leave" || calls[0].Name != "t2" ||
		calls[1].Method != "join" || calls[1].Name != "t1" {
		t.Fatalf("topic calls during the key change = %+v, want only leave t2 and join t1", calls)
	}
	for _, call := range calls {
		if call.Name == "t3" {
			t.Fatalf("the shared topic t3 was %sed during the key change", call.Method)
		}
	}
	tb.b.mu.Lock()
	ag := tb.b.agents[a.id]
	tb.b.mu.Unlock()
	assertMembership(t, tb, ag, "t1", "t3")
	if ag.session == nil || ag.session.key != testSessionKey(10, 100, "SX") {
		t.Fatalf("agent session = %+v, want the new key with session id SX", ag.session)
	}
}

// TestSessionKeyChangeBackToEvictedHeldKey checks that returning to a key whose
// ended entry was evicted while the old key ended does not revive an unindexed
// entry: the live entry stays indexed, its value is copied from the ended old
// key by rule 2, and another agent reporting the key is refused.
func TestSessionKeyChangeBackToEvictedHeldKey(t *testing.T) {
	tb := newTestBroker(t)
	tb.b.mu.Lock()
	tb.b.sessions.endedPerUIDLimit = 1
	tb.b.mu.Unlock()
	uid := uint32(os.Geteuid())
	const stable = "evict-held"
	a, _ := registerSessionAgent(t, tb, nil, "worker", stable, testSessionReport(10, 100, "S1"))

	a.sendSessionReport(testSessionReport(10, 100, "S2"))
	if got := a.nextSessionValue(eventTimeout).GetSessionId(); got != "S2" {
		t.Fatalf("session value after switch to S2 = %q, want S2", got)
	}
	sessionJoinTopic(t, tb, nil, a, "t2")
	a.sendSessionReport(testSessionReport(10, 100, "S1"))
	value := a.nextSessionValue(eventTimeout)
	if got := value.GetSessionId(); got != "S1" {
		t.Fatalf("session value after return to S1 = %q, want S1", got)
	}
	if got := sessionValueTopicNames(value); len(got) != 1 || got[0] != "t2" {
		t.Fatalf("session value topics after return to S1 = %v, want [t2] copied from S2", got)
	}
	if got := tb.topics.TopicsOf(a.id); len(got) != 1 || got[0] != "t2" {
		t.Fatalf("membership after return to S1 = %v, want [t2]", got)
	}

	tb.b.mu.Lock()
	ag := tb.b.agents[a.id]
	if ag == nil || ag.session == nil {
		tb.b.mu.Unlock()
		t.Fatal("agent has no live session entry after returning to S1")
	}
	live := ag.session
	if got := tb.b.sessions.byKey[sessionTableKey{uid: uid, key: live.key}]; got != live {
		tb.b.mu.Unlock()
		t.Fatalf("byKey[%+v] = %v, want live entry %v", live.key, got, live)
	}
	for _, e := range tb.b.sessions.ended {
		if got := tb.b.sessions.byKey[sessionTableKey{uid: e.uid, key: e.key}]; got != e {
			tb.b.mu.Unlock()
			t.Fatalf("ended entry %+v has byKey %v, want itself", e, got)
		}
		if e == live {
			tb.b.mu.Unlock()
			t.Fatal("the live entry is still in ended")
		}
	}
	if _, ok := tb.b.sessions.bySession[sessionIDIndex{uid: uid, sessionID: live.key.sessionID}][live]; !ok {
		tb.b.mu.Unlock()
		t.Fatal("the live entry is not in bySession")
	}
	if _, ok := tb.b.sessions.byProcess[sessionProcessIndex{uid: uid, pid: live.key.pid, startedAtMs: live.key.startedAtMs}][live]; !ok {
		tb.b.mu.Unlock()
		t.Fatal("the live entry is not in byProcess")
	}
	tb.b.mu.Unlock()

	other := startAgentRegistration(t, tb.client, &localpb.Registration{
		Name: "other", StableId: stable + "-other",
		Session: testSessionReport(10, 100, "S1"),
	})
	assertAgentRefusal(t, other.closeErr(eventTimeout), localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, sessionReportKeyLiveText)
}

// TestSessionKeyChangeDropsCapRefusedJoin checks that a join refused by a topic
// cap or the account topic limit drops that topic from the value with a Warn
// and declares nothing.
func TestSessionKeyChangeDropsCapRefusedJoin(t *testing.T) {
	t.Run("topic cap", func(t *testing.T) {
		tb := newTestBroker(t)
		makePublicBroker(t, tb)
		a := registerSessionTestAdapter(t, tb, "worker")
		base := tb.clock.Now()
		addEndedSessionSource(t, tb, a.caller.UID, testSessionKey(20, 200, "S"), []sessionTopic{
			{name: "droppedcap", public: true, description: "cap desc"},
			{name: "kept"},
		}, base.Add(-time.Hour), base.Add(-time.Minute))
		tb.topics.FailJoin("droppedcap", ErrTopicQuotaExceeded)
		tb.dir.ResetCalls()

		runSessionKeyChange(t, tb, a, sessionKeyInputs{key: testSessionKey(10, 100, "S")}, base)

		assertMembership(t, tb, a, "kept")
		value := tb.b.sessionValueLocked(a)
		if value == nil {
			t.Fatal("sessionValueLocked returned nil")
		}
		topics := sessionValueTopics(value)
		if _, ok := topics["droppedcap"]; ok {
			t.Fatalf("session value still holds droppedcap: %+v", value.GetTopics())
		}
		if _, ok := topics["kept"]; !ok {
			t.Fatalf("session value lacks kept: %+v", value.GetTopics())
		}
		if _, ok := a.public["droppedcap"]; ok {
			t.Fatal("PublicTopics holds a topic whose join was refused")
		}
		if declares := directoryCallsOf(tb.dir, "declare"); len(declares) != 0 {
			t.Fatalf("declare calls = %+v, want none for a refused join", declares)
		}
		warns := sessionTopicDropLogs(t, tb)
		if len(warns) != 1 {
			t.Fatalf("session_topic_dropped records = %d, want 1: %v", len(warns), warns)
		}
		if got := warns[0]["topic"]; got != "droppedcap" {
			t.Fatalf("Warn topic = %v, want droppedcap", got)
		}
		if got := warns[0]["reason"]; got != ErrTopicQuotaExceeded.Error() {
			t.Fatalf("Warn reason = %v, want %q", got, ErrTopicQuotaExceeded.Error())
		}
		if got := warns[0]["uid"]; got != float64(a.caller.UID) {
			t.Fatalf("Warn uid = %v, want %d", got, a.caller.UID)
		}
	})

	t.Run("account topic limit", func(t *testing.T) {
		tb := newTestBroker(t, func(d *Deps) { d.System = true })
		makePublicBroker(t, tb)
		holder := registerSessionTestAdapter(t, tb, "holder")
		a := registerSessionTestAdapter(t, tb, "worker")
		for i := 0; i < maxAccountTopics; i++ {
			if err := tb.topics.Join(holder.id, fmt.Sprintf("acct-%d", i)); err != nil {
				t.Fatalf("Join holder topic %d: %v", i, err)
			}
		}
		base := tb.clock.Now()
		addEndedSessionSource(t, tb, a.caller.UID, testSessionKey(20, 200, "S"), []sessionTopic{
			{name: "newcap", public: true, description: "desc"},
		}, base.Add(-time.Hour), base.Add(-time.Minute))
		tb.topics.ResetCalls()
		tb.dir.ResetCalls()

		runSessionKeyChange(t, tb, a, sessionKeyInputs{key: testSessionKey(10, 100, "S")}, base)

		assertMembership(t, tb, a)
		if calls := tb.topics.JoinLeaveCalls(); len(calls) != 0 {
			t.Fatalf("topic calls for the account-refused join = %+v, want none", calls)
		}
		if len(a.public) != 0 || len(directoryCallsOf(tb.dir, "declare")) != 0 {
			t.Fatalf("account-refused join recorded public state: %v, declares %+v", a.public, directoryCallsOf(tb.dir, "declare"))
		}
		warns := sessionTopicDropLogs(t, tb)
		if len(warns) != 1 || warns[0]["topic"] != "newcap" || warns[0]["reason"] != ErrTopicQuotaExceeded.Error() {
			t.Fatalf("session_topic_dropped records = %v, want one for newcap with %q", warns, ErrTopicQuotaExceeded.Error())
		}
	})
}

// TestSessionKeyChangeTakesNoToken checks that a key change and the joins it
// makes take no token of the topic-change rate limiter.
func TestSessionKeyChangeTakesNoToken(t *testing.T) {
	tb := newTestBroker(t)
	a := registerSessionTestAdapter(t, tb, "worker")
	base := tb.clock.Now()
	addEndedSessionSource(t, tb, a.caller.UID, testSessionKey(20, 200, "S"), []sessionTopic{
		{name: "tok1"}, {name: "tok2"},
	}, base.Add(-time.Hour), base.Add(-time.Minute))

	if !tb.b.topicRate.allow(a.caller.UID, base) {
		t.Fatal("the first rate-limiter token was refused")
	}
	runSessionKeyChange(t, tb, a, sessionKeyInputs{key: testSessionKey(10, 100, "S")}, base)
	assertMembership(t, tb, a, "tok1", "tok2")

	for i := 0; i < topicRateBurst-1; i++ {
		if !tb.b.topicRate.allow(a.caller.UID, base) {
			t.Fatalf("token %d after the key change was refused; the key change consumed a token", i+1)
		}
	}
	if tb.b.topicRate.allow(a.caller.UID, base) {
		t.Fatal("the rate limiter granted a token past its burst after the key change")
	}
}

// TestSessionKeyChangeLiveSourceTopics checks that a copy from a live entry
// takes the source agent's current membership and public flags, not the stale
// topics stored when its entry was created.
func TestSessionKeyChangeLiveSourceTopics(t *testing.T) {
	tb := newTestBroker(t)
	makePublicBroker(t, tb)
	source, _ := registerSessionAgent(t, tb, nil, "source", "live-source", testSessionReport(10, 100, "shared"))
	sessionJoinTopic(t, tb, nil, source, "t1")
	tb.dir.ResetCalls()
	sessionJoinPublicTopic(t, tb, nil, source, "t2", "shared desc")

	tb.b.mu.Lock()
	sourceAgent := tb.b.agents[source.id]
	sourceEntry := sourceAgent.session
	sourceUpdated := sourceEntry.updatedAt
	sourceStored := append([]sessionTopic(nil), sourceEntry.topics...)
	tb.b.mu.Unlock()
	if len(sourceStored) != 0 {
		t.Fatalf("source stored topics = %+v, want the stale empty creation snapshot", sourceStored)
	}

	target := registerSessionTestAdapter(t, tb, "target")
	tb.dir.ResetCalls()
	runSessionKeyChange(t, tb, target, sessionKeyInputs{key: testSessionKey(20, 200, "shared")}, tb.clock.Now())

	assertMembership(t, tb, target, "t1", "t2")
	if got := target.public["t2"]; got != "shared desc" {
		t.Fatalf("target PublicTopics[t2] = %q, want shared desc", got)
	}
	value := tb.b.sessionValueLocked(target)
	if value == nil {
		t.Fatal("sessionValueLocked returned nil")
	}
	topics := sessionValueTopics(value)
	if t1 := topics["t1"]; t1 == nil || t1.GetIsPublic() {
		t.Fatalf("value topic t1 = %+v, want non-public", t1)
	}
	if t2 := topics["t2"]; t2 == nil || !t2.GetIsPublic() || t2.GetDescription() != "shared desc" {
		t.Fatalf("value topic t2 = %+v, want public with shared desc", t2)
	}
	if got := value.GetUpdatedAtMs(); got != sourceUpdated.UnixMilli() {
		t.Fatalf("updated_at_ms = %d, want source updatedAt %d", got, sourceUpdated.UnixMilli())
	}
	if declares := directoryCallsOf(tb.dir, "declare"); len(declares) != 1 || declares[0].Name != "t2" || declares[0].Description != "shared desc" {
		t.Fatalf("declare calls = %+v, want one for t2 with shared desc", declares)
	}
	// The source entry's stale stored topics were not changed by the copy.
	tb.b.mu.Lock()
	sourceTopics := append([]sessionTopic(nil), tb.b.agents[source.id].session.topics...)
	tb.b.mu.Unlock()
	if len(sourceTopics) != 0 {
		t.Fatalf("source stored topics after the copy = %+v, want unchanged empty snapshot", sourceTopics)
	}
}

// TestSessionKeyChangeSerializesTopicCalls checks that a session-bound agent's
// JoinTopic and LeaveTopic land wholly before or after a key change's leaves
// and joins, never between them.
func TestSessionKeyChangeSerializesTopicCalls(t *testing.T) {
	t.Run("key change does not yield between its leaves and joins", func(t *testing.T) {
		tb := newTestBroker(t)
		_, a := startSessionTestStream(t, tb, "worker")
		now := tb.clock.Now()
		installLiveSession(t, tb, a, testSessionKey(10, 100, "old"), []sessionTopic{
			{name: "t1"}, {name: "t2"},
		}, now.Add(-time.Hour))
		addEndedSessionSource(t, tb, a.caller.UID, testSessionKey(20, 200, "target"), []sessionTopic{
			{name: "t2"}, {name: "t3"},
		}, now.Add(-time.Hour), now.Add(-time.Minute))
		in := sessionKeyInputs{key: testSessionKey(10, 100, "new"), continuedFrom: "target"}
		tb.topics.ResetCalls()

		entered := make(chan string, 1)
		releaseCh := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseCh) }) }
		defer release()
		var blockOnce sync.Once
		tb.topics.setJoinLeaveHooks(nil, func(id AgentID, name string) {
			if id != a.id {
				return
			}
			blockOnce.Do(func() {
				entered <- "leave:" + name
				<-releaseCh
			})
		})

		changeDone := make(chan struct{})
		go func() {
			defer close(changeDone)
			tb.b.accountTopicMu.Lock()
			tb.b.mu.Lock()
			w := tb.b.changeSessionKeyLocked(a, in, now)
			tb.b.mu.Unlock()
			tb.b.finishSessionKeyChange(a, w)
			tb.b.accountTopicMu.Unlock()
		}()
		select {
		case got := <-entered:
			if got != "leave:t1" {
				release()
				<-changeDone
				t.Fatalf("key change blocked on %q, want leave:t1", got)
			}
		case <-time.After(eventTimeout):
			release()
			<-changeDone
			t.Fatal("key change did not reach its first leave")
		}

		enteredMu := make(chan string, 2)
		agentCallMuWaitHook = func(site string) { enteredMu <- site }
		t.Cleanup(func() { agentCallMuWaitHook = nil })
		ctx := topicCallContext(t)
		joinErr := make(chan error, 1)
		leaveErr := make(chan error, 1)
		go func() {
			_, err := tb.client.JoinTopic(ctx, &localpb.JoinTopicRequest{AgentId: string(a.id), Name: "t4"})
			joinErr <- err
		}()
		go func() {
			_, err := tb.client.LeaveTopic(ctx, &localpb.LeaveTopicRequest{AgentId: string(a.id), Name: "t2"})
			leaveErr <- err
		}()
		for i := 0; i < 2; i++ {
			select {
			case <-enteredMu:
			case <-time.After(eventTimeout):
				release()
				<-changeDone
				t.Fatal("a topic call did not reach agentFor")
			}
		}
		agentCallMuWaitHook = nil
		calls := tb.topics.JoinLeaveCalls()
		if len(calls) != 1 || calls[0].Method != "leave" || calls[0].Name != "t1" {
			release()
			<-changeDone
			t.Fatalf("topic calls while the key change was blocked = %+v, want only leave t1", calls)
		}

		release()
		select {
		case <-changeDone:
		case <-time.After(eventTimeout):
			t.Fatal("the key change did not finish")
		}
		for name, ch := range map[string]chan error{"JoinTopic": joinErr, "LeaveTopic": leaveErr} {
			select {
			case err := <-ch:
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
			case <-time.After(eventTimeout):
				t.Fatalf("%s did not finish", name)
			}
		}
		finalCalls := tb.topics.JoinLeaveCalls()
		if len(finalCalls) != 4 {
			t.Fatalf("topic calls = %+v, want the key change's two calls then the two RPC calls", finalCalls)
		}
		if finalCalls[0].Method != "leave" || finalCalls[0].Name != "t1" ||
			finalCalls[1].Method != "join" || finalCalls[1].Name != "t3" {
			t.Fatalf("first two topic calls = %+v, want the key change's leave t1 then join t3", finalCalls[:2])
		}
		rest := make(map[string]bool)
		for _, c := range finalCalls[2:] {
			rest[c.Method+":"+c.Name] = true
		}
		if len(rest) != 2 || !rest["join:t4"] || !rest["leave:t2"] {
			t.Fatalf("topic calls after the key change = %+v, want join t4 and leave t2", finalCalls[2:])
		}
	})

	t.Run("topic call holds accountTopicMu before a key change", func(t *testing.T) {
		tb := newTestBroker(t)
		_, a := startSessionTestStream(t, tb, "worker")
		now := tb.clock.Now()
		installLiveSession(t, tb, a, testSessionKey(10, 100, "old"), []sessionTopic{
			{name: "t1"}, {name: "t2"},
		}, now.Add(-time.Hour))
		addEndedSessionSource(t, tb, a.caller.UID, testSessionKey(20, 200, "target"), []sessionTopic{
			{name: "t2"}, {name: "t3"},
		}, now.Add(-time.Hour), now.Add(-time.Minute))
		in := sessionKeyInputs{key: testSessionKey(10, 100, "new"), continuedFrom: "target"}
		tb.topics.ResetCalls()

		entered := make(chan string, 1)
		releaseCh := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseCh) }) }
		defer release()
		var blockOnce sync.Once
		tb.topics.setJoinLeaveHooks(func(id AgentID, name string) {
			if id != a.id || name != "t4" {
				return
			}
			blockOnce.Do(func() {
				entered <- "join:" + name
				<-releaseCh
			})
		}, nil)

		ctx := topicCallContext(t)
		joinErr := make(chan error, 1)
		go func() {
			_, err := tb.client.JoinTopic(ctx, &localpb.JoinTopicRequest{AgentId: string(a.id), Name: "t4"})
			joinErr <- err
		}()
		select {
		case got := <-entered:
			if got != "join:t4" {
				release()
				t.Fatalf("JoinTopic blocked on %q, want join:t4", got)
			}
		case <-time.After(eventTimeout):
			release()
			t.Fatal("JoinTopic did not reach its join")
		}

		changeWaiting := make(chan struct{})
		changeDone := make(chan struct{})
		go func() {
			defer close(changeDone)
			close(changeWaiting)
			tb.b.accountTopicMu.Lock()
			tb.b.mu.Lock()
			w := tb.b.changeSessionKeyLocked(a, in, now)
			tb.b.mu.Unlock()
			tb.b.finishSessionKeyChange(a, w)
			tb.b.accountTopicMu.Unlock()
		}()
		select {
		case <-changeWaiting:
		case <-time.After(eventTimeout):
			release()
			t.Fatal("the key change did not start")
		}
		calls := tb.topics.JoinLeaveCalls()
		if len(calls) != 1 || calls[0].Method != "join" || calls[0].Name != "t4" {
			release()
			<-changeDone
			t.Fatalf("topic calls while JoinTopic was blocked = %+v, want only join t4", calls)
		}

		release()
		select {
		case err := <-joinErr:
			if err != nil {
				t.Fatalf("JoinTopic: %v", err)
			}
		case <-time.After(eventTimeout):
			t.Fatal("JoinTopic did not finish")
		}
		select {
		case <-changeDone:
		case <-time.After(eventTimeout):
			t.Fatal("the key change did not finish")
		}
		want := []topicCall{
			{Method: "join", Agent: a.id, Name: "t4"},
			{Method: "leave", Agent: a.id, Name: "t1"},
			{Method: "leave", Agent: a.id, Name: "t4"},
			{Method: "join", Agent: a.id, Name: "t3"},
		}
		got := tb.topics.JoinLeaveCalls()
		if len(got) != len(want) {
			t.Fatalf("topic calls = %+v, want %+v", got, want)
		}
		for i := range want {
			if got[i].Method != want[i].Method || got[i].Name != want[i].Name {
				t.Fatalf("topic call %d = %+v, want %+v", i, got[i], want[i])
			}
		}
	})

	t.Run("key change directory call holds accountTopicMu", func(t *testing.T) {
		tb := newTestBroker(t)
		makePublicBroker(t, tb)
		_, a := startSessionTestStream(t, tb, "worker")
		now := tb.clock.Now()
		installLiveSession(t, tb, a, testSessionKey(10, 100, "old"), []sessionTopic{
			{name: "tkeep"},
		}, now.Add(-time.Hour))
		addEndedSessionSource(t, tb, a.caller.UID, testSessionKey(20, 200, "target"), []sessionTopic{
			{name: "tkeep"},
			{name: "kept", public: true, description: "kept desc"},
		}, now.Add(-time.Hour), now.Add(-time.Minute))
		in := sessionKeyInputs{key: testSessionKey(10, 100, "new"), continuedFrom: "target"}
		tb.topics.ResetCalls()
		tb.dir.ResetCalls()

		declaring := make(chan struct{}, 1)
		releaseCh := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseCh) }) }
		defer release()
		tb.dir.setDeclareRetireHooks(func(name, _ string) error {
			if name == "kept" {
				select {
				case declaring <- struct{}{}:
				default:
				}
				<-releaseCh
			}
			return nil
		}, nil)

		changeDone := make(chan struct{})
		go func() {
			defer close(changeDone)
			tb.b.accountTopicMu.Lock()
			tb.b.mu.Lock()
			w := tb.b.changeSessionKeyLocked(a, in, now)
			tb.b.mu.Unlock()
			tb.b.finishSessionKeyChange(a, w)
			tb.b.accountTopicMu.Unlock()
		}()
		stopChange := func() {
			release()
			select {
			case <-changeDone:
			case <-time.After(eventTimeout):
			}
		}
		select {
		case <-declaring:
		case <-time.After(eventTimeout):
			stopChange()
			t.Fatal("the key change did not reach its directory declaration")
		}

		waitCh := make(chan string, 2)
		accountTopicWaitHook = func(path string) {
			if path == "join" || path == "leave" {
				waitCh <- path
			}
		}
		t.Cleanup(func() { accountTopicWaitHook = nil })

		tb.clock.Advance(time.Second)
		ctx := topicCallContext(t)
		joinDone := make(chan error, 1)
		go func() {
			_, err := tb.client.JoinTopic(ctx, &localpb.JoinTopicRequest{
				AgentId: string(a.id), Name: "joinpub", IsPublic: true, Description: "jd",
			})
			joinDone <- err
		}()
		leaveDone := make(chan error, 1)
		go func() {
			_, err := tb.client.LeaveTopic(ctx, &localpb.LeaveTopicRequest{AgentId: string(a.id), Name: "tkeep"})
			leaveDone <- err
		}()
		waited := map[string]bool{}
		for i := 0; i < 2; i++ {
			select {
			case path := <-waitCh:
				waited[path] = true
			case <-time.After(eventTimeout):
				stopChange()
				t.Fatal("a session topic call did not reach accountTopicMu")
			}
		}
		accountTopicWaitHook = nil
		if !waited["join"] || !waited["leave"] {
			stopChange()
			t.Fatalf("topic calls waiting on accountTopicMu = %v, want join and leave", waited)
		}
		select {
		case err := <-joinDone:
			stopChange()
			t.Fatalf("JoinTopic finished while the key change held accountTopicMu: %v", err)
		case err := <-leaveDone:
			stopChange()
			t.Fatalf("LeaveTopic finished while the key change held accountTopicMu: %v", err)
		case <-time.After(100 * time.Millisecond):
		}

		if calls := tb.topics.JoinLeaveCalls(); len(calls) != 1 || calls[0].Method != "join" || calls[0].Name != "kept" {
			stopChange()
			t.Fatalf("topic calls while the key change's directory call was blocked = %+v, want only join kept", calls)
		}
		tb.b.mu.Lock()
		pub := make(map[string]string, len(a.public))
		for name, desc := range a.public {
			pub[name] = desc
		}
		tb.b.mu.Unlock()
		if len(pub) != 1 || pub["kept"] != "kept desc" {
			stopChange()
			t.Fatalf("PublicTopics while the key change's directory call was blocked = %v, want only kept", pub)
		}

		release()
		select {
		case <-changeDone:
		case <-time.After(eventTimeout):
			t.Fatal("the key change did not finish")
		}
		for name, ch := range map[string]chan error{"JoinTopic": joinDone, "LeaveTopic": leaveDone} {
			select {
			case err := <-ch:
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
			case <-time.After(eventTimeout):
				t.Fatalf("%s did not finish", name)
			}
		}
		assertMembership(t, tb, a, "joinpub", "kept")
		tb.b.mu.Lock()
		finalPub := make(map[string]string, len(a.public))
		for name, desc := range a.public {
			finalPub[name] = desc
		}
		tb.b.mu.Unlock()
		if len(finalPub) != 2 || finalPub["kept"] != "kept desc" || finalPub["joinpub"] != "jd" {
			t.Fatalf("final PublicTopics = %v, want kept=kept desc and joinpub=jd", finalPub)
		}
	})
}
