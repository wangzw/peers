package mcpserver

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/grpc/codes"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/localclient"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
)

const testSetNoIdentityText = "test sent no session id with this tool call"

// callIdentityControllerSpec is the least an agent type needs for the call
// identity entry points: it learns its identity from a tool call, serves one
// registration per identity and supplies the text for a call without one.
func callIdentityControllerSpec(noIdentityText string) agentTypeSpec {
	return agentTypeSpec{
		timing:             registerOnFirstToolCall,
		sessionScope:       sessionPerIdentity,
		noCallIdentityText: noIdentityText,
	}
}

// newTestRegistrationSet returns a set that reaches the fake Local service at
// srv.
func newTestRegistrationSet(t *testing.T, srv *fakelocal.Server, spec agentTypeSpec) *registrationSet {
	t.Helper()
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: srv.Path(), Kind: localclient.KindUser},
	})
	log := runTestLogger()
	set := newRegistrationSet(spec, log, adapter.NewClient(connector, log),
		&sessionTopicList{compute: func(context.Context) adapter.DefaultTopicsResult {
			return adapter.DefaultTopicsResult{Settled: true}
		}},
		&onDemandConn{connector: connector},
		typeEnv{getenv: func(string) string { return "" }},
		func(context.Context, time.Duration) error { return nil })
	t.Cleanup(set.stop)
	return set
}

// TestRegistrationSetSecondIdentityKeepsFirst checks that each identity opens
// its own registration and that a repeated identity opens none.
func TestRegistrationSetSecondIdentityKeepsFirst(t *testing.T) {
	srv := fakelocal.Start(t, fakelocal.SocketPath(t), fakelocal.Handlers{})
	set := newTestRegistrationSet(t, srv, callIdentityControllerSpec(testSetNoIdentityText))

	c1, err := set.resolve(identity{name: "test-agent", stableID: "test:s1"}, nil, false)
	if err != nil {
		t.Fatalf("resolve s1: %v", err)
	}
	conn1 := runNextAgent(t, srv)
	if got := registrationOf(conn1.First).GetStableId(); got != "test:s1" {
		t.Fatalf("first stable id = %q, want test:s1", got)
	}
	if err := conn1.Complete("agent-1", "test-agent@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	same, err := set.resolve(identity{name: "test-agent", stableID: "test:s1"}, nil, false)
	if err != nil {
		t.Fatalf("resolve the same identity: %v", err)
	}
	if same != c1 {
		t.Fatal("the same identity returned a different registration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if _, err := srv.NextAgent(ctx); err == nil {
		t.Fatal("the same identity opened a second registration")
	}

	c2, err := set.resolve(identity{name: "test-agent", stableID: "test:s2"}, nil, false)
	if err != nil {
		t.Fatalf("resolve s2: %v", err)
	}
	if c2 == c1 {
		t.Fatal("a second identity reused the first identity's registration")
	}
	conn2 := runNextAgent(t, srv)
	if got := registrationOf(conn2.First).GetStableId(); got != "test:s2" {
		t.Fatalf("second stable id = %q, want test:s2", got)
	}
	if err := conn2.Complete("agent-2", "test-agent@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	select {
	case <-conn1.Done():
		t.Fatal("the first registration ended when a second identity called")
	default:
	}
}

// TestRegistrationSetConcurrentFirstCallsOpenOnce checks that two calls that
// race to open the same identity's registration end with one registration at
// the Broker and both act for it.
func TestRegistrationSetConcurrentFirstCallsOpenOnce(t *testing.T) {
	srv := fakelocal.Start(t, fakelocal.SocketPath(t), fakelocal.Handlers{})
	set := newTestRegistrationSet(t, srv, callIdentityControllerSpec(testSetNoIdentityText))

	entered := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	set.beforeOpen = func() {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
	}

	id := identity{name: "test-agent", stableID: "test:s1"}
	type result struct {
		c   *registrationController
		err error
	}
	first := make(chan result, 1)
	go func() {
		c, err := set.resolve(id, nil, false)
		first <- result{c: c, err: err}
	}()
	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("the first call never reached the point before opening")
	}

	second := make(chan result, 1)
	go func() {
		c, err := set.resolve(id, nil, false)
		second <- result{c: c, err: err}
	}()
	var r2 result
	select {
	case r2 = <-second:
	case <-time.After(eventTimeout):
		t.Fatal("the second call for the same identity did not resolve while the first was held")
	}
	if r2.err != nil {
		t.Fatalf("second resolve: %v", r2.err)
	}

	close(release)
	var r1 result
	select {
	case r1 = <-first:
	case <-time.After(eventTimeout):
		t.Fatal("the first call did not return after the second resolved")
	}
	if r1.err != nil {
		t.Fatalf("first resolve: %v", r1.err)
	}
	if r1.c != r2.c {
		t.Fatal("two calls for one identity resolved to two registrations")
	}

	conn := runNextAgent(t, srv)
	if got := registrationOf(conn.First).GetStableId(); got != "test:s1" {
		t.Fatalf("stable id = %q, want test:s1", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if _, err := srv.NextAgent(ctx); err == nil {
		t.Fatal("two calls for one identity opened two registrations")
	}
}

// TestRegistrationSetOnlyIsAmbiguousWithTwo checks that a call without an
// identity has a registration to act for only while exactly one exists.
func TestRegistrationSetOnlyIsAmbiguousWithTwo(t *testing.T) {
	srv := fakelocal.Start(t, fakelocal.SocketPath(t), fakelocal.Handlers{})
	set := newTestRegistrationSet(t, srv, callIdentityControllerSpec(testSetNoIdentityText))

	if _, ok := set.only(); ok {
		t.Fatal("only() returned a registration before any opened")
	}
	c1, err := set.resolve(identity{name: "test-agent", stableID: "test:s1"}, nil, false)
	if err != nil {
		t.Fatalf("resolve s1: %v", err)
	}
	if only, ok := set.only(); !ok || only != c1 {
		t.Fatal("only() did not return the single registration")
	}
	if _, err := set.resolve(identity{name: "test-agent", stableID: "test:s2"}, nil, false); err != nil {
		t.Fatalf("resolve s2: %v", err)
	}
	if _, ok := set.only(); ok {
		t.Fatal("only() returned a registration although two exist")
	}
}

// TestRegistrationSetNoIdentityAccess checks that a call without an identity
// opens nothing and reports the agent type's explanation.
func TestRegistrationSetNoIdentityAccess(t *testing.T) {
	srv := fakelocal.Start(t, fakelocal.SocketPath(t), fakelocal.Handlers{})
	set := newTestRegistrationSet(t, srv, callIdentityControllerSpec(testSetNoIdentityText))

	access := set.noIdentityAccess()
	st := access.Status()
	if st.Phase != PhaseNoCallIdentity || st.Detail != testSetNoIdentityText {
		t.Fatalf("status = %+v, want phase %v with detail %q", st, PhaseNoCallIdentity, testSetNoIdentityText)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if _, err := srv.NextAgent(ctx); err == nil {
		t.Fatal("a call without an identity opened a registration")
	}
}

// TestRegistrationSetCheckFailureOpensNothing checks that a failing
// reachability check opens no registration and leaves other identities alone.
func TestRegistrationSetCheckFailureOpensNothing(t *testing.T) {
	srv := fakelocal.Start(t, fakelocal.SocketPath(t), fakelocal.Handlers{})
	set := newTestRegistrationSet(t, srv, callIdentityControllerSpec(testSetNoIdentityText))

	wantErr := errors.New("this session is not reachable")
	_, err := set.resolve(identity{name: "test-agent", stableID: "test:s1"}, func() error { return wantErr }, false)
	if !errors.Is(err, wantErr) {
		t.Fatalf("resolve error = %v, want %v", err, wantErr)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if _, err := srv.NextAgent(ctx); err == nil {
		t.Fatal("a failing check opened a registration")
	}

	if _, err := set.resolve(identity{name: "test-agent", stableID: "test:s2"}, nil, false); err != nil {
		t.Fatalf("resolve s2: %v", err)
	}
	conn := runNextAgent(t, srv)
	if got := registrationOf(conn.First).GetStableId(); got != "test:s2" {
		t.Fatalf("stable id = %q, want test:s2", got)
	}
}

// TestRegistrationSetStopClosesEveryRegistration checks that every
// registration ends with the process.
func TestRegistrationSetStopClosesEveryRegistration(t *testing.T) {
	srv := fakelocal.Start(t, fakelocal.SocketPath(t), fakelocal.Handlers{})
	set := newTestRegistrationSet(t, srv, callIdentityControllerSpec(testSetNoIdentityText))

	if _, err := set.resolve(identity{name: "test-agent", stableID: "test:s1"}, nil, false); err != nil {
		t.Fatalf("resolve s1: %v", err)
	}
	conn1 := runNextAgent(t, srv)
	if _, err := set.resolve(identity{name: "test-agent", stableID: "test:s2"}, nil, false); err != nil {
		t.Fatalf("resolve s2: %v", err)
	}
	conn2 := runNextAgent(t, srv)

	set.stop()
	waitConnDone(t, conn1, "the first registration")
	waitConnDone(t, conn2, "the second registration")
}

// recordingWriter records the text of every delivery it accepts.
type recordingWriter struct {
	mu   sync.Mutex
	text []string
}

func (w *recordingWriter) Write(_ context.Context, d adapter.Delivery) adapter.Outcome {
	w.mu.Lock()
	w.text = append(w.text, d.Text)
	w.mu.Unlock()
	return adapter.Accepted
}

func (w *recordingWriter) texts() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.text...)
}

// writerRegistry builds one recording writer per registration.
type writerRegistry struct {
	mu   sync.Mutex
	byID map[string]*recordingWriter
}

func newWriterRegistry() *writerRegistry {
	return &writerRegistry{byID: make(map[string]*recordingWriter)}
}

func (r *writerRegistry) newWriter(_ typeEnv, id identity, _ *slog.Logger) deliveryWriter {
	w := &recordingWriter{}
	r.mu.Lock()
	r.byID[id.stableID] = w
	r.mu.Unlock()
	return w
}

func (r *writerRegistry) writer(stableID string) *recordingWriter {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.byID[stableID]
}

// testSetSpec is the agent type the registration set tests run: it learns its
// identity from _meta[testSessionMetaKey], serves one registration per identity
// and records the writer of each registration. act, when set, is the spec's
// per-call acting identity hook.
func testSetSpec(registry *writerRegistry, act func(typeEnv, identity) (identity, error)) agentTypeSpec {
	return agentTypeSpec{
		name:         "test-per-call",
		timing:       registerOnFirstToolCall,
		sessionScope: sessionPerIdentity,
		instructions: func(bool) string { return "test instructions" },
		identityFromCall: func(meta map[string]any, _ typeEnv) (identity, bool) {
			v, _ := meta[testSessionMetaKey].(string)
			if v == "" {
				return identity{}, false
			}
			return identity{name: "test-agent", stableID: "test:" + v}, true
		},
		actingIdentity:     act,
		newWriter:          registry.newWriter,
		noCallIdentityText: testSetNoIdentityText,
	}
}

// startSetRun starts the MCP server for spec over the in-memory transport,
// with a fake Local service at srv.
func startSetRun(t *testing.T, spec agentTypeSpec, handlers fakelocal.Handlers) (*runHandle, *fakelocal.Server) {
	t.Helper()
	sock := fakelocal.SocketPath(t)
	srv := fakelocal.Start(t, sock, handlers)
	return startRunClient(t, callIdentityOptions(t, sock, spec)), srv
}

// registerTestSession opens the registration of session with a tool call that
// does not need the agent identity, then completes it with agentID.
func registerTestSession(t *testing.T, h *runHandle, srv *fakelocal.Server, session, agentID string) *fakelocal.AgentConn {
	t.Helper()
	res := callToolWithMeta(t, h.cs, "get_config", nil, mcp.Meta{testSessionMetaKey: session})
	if res.IsError {
		t.Fatalf("get_config for %s: %s", session, textContent(t, res))
	}
	conn := runNextAgent(t, srv)
	if got := registrationOf(conn.First).GetStableId(); got != "test:"+session {
		t.Fatalf("stable id = %q, want test:%s", got, session)
	}
	if err := conn.Complete(agentID, "test-agent@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	return conn
}

// waitCallMetaOK retries a tool call until its registration is connected.
func waitCallMetaOK(t *testing.T, h *runHandle, tool string, args map[string]any, session string) *mcp.CallToolResult {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		res := callToolWithMeta(t, h.cs, tool, args, mcp.Meta{testSessionMetaKey: session})
		if !res.IsError {
			return res
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s for %s never succeeded: %s", tool, session, textContent(t, res))
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func listAgentsRequests(srv *fakelocal.Server) []*localpb.ListAgentsRequest {
	var out []*localpb.ListAgentsRequest
	for _, call := range srv.Calls() {
		if call.Method == "ListAgents" {
			out = append(out, call.Request.(*localpb.ListAgentsRequest))
		}
	}
	return out
}

func leaveTopicRequests(srv *fakelocal.Server) []*localpb.LeaveTopicRequest {
	var out []*localpb.LeaveTopicRequest
	for _, call := range srv.Calls() {
		if call.Method == "LeaveTopic" {
			out = append(out, call.Request.(*localpb.LeaveTopicRequest))
		}
	}
	return out
}

// TestRegistrationSetCallsRunUnderTheirSessionAgent checks that each tool call
// sends the agent ID of its own session's registration.
func TestRegistrationSetCallsRunUnderTheirSessionAgent(t *testing.T) {
	registry := newWriterRegistry()
	h, srv := startSetRun(t, testSetSpec(registry, nil), fakelocal.Handlers{
		GetConfig: emptyGetConfig,
		ListAgents: func(_ context.Context, req *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: req.GetAgentId() + "@hostA"}, nil
		},
	})
	registerTestSession(t, h, srv, "s1", "agent-1")
	registerTestSession(t, h, srv, "s2", "agent-2")

	if res := waitCallMetaOK(t, h, "list_agents", nil, "s1"); res.IsError {
		t.Fatalf("list_agents for s1: %s", textContent(t, res))
	}
	if res := waitCallMetaOK(t, h, "list_agents", nil, "s2"); res.IsError {
		t.Fatalf("list_agents for s2: %s", textContent(t, res))
	}
	reqs := listAgentsRequests(srv)
	if len(reqs) < 2 {
		t.Fatalf("ListAgents calls = %d, want at least 2", len(reqs))
	}
	got := []string{reqs[len(reqs)-2].GetAgentId(), reqs[len(reqs)-1].GetAgentId()}
	if got[0] != "agent-1" || got[1] != "agent-2" {
		t.Fatalf("ListAgents agent IDs = %v, want [agent-1 agent-2]", got)
	}
}

// TestRegistrationSetNamedTopicsUseCallerRegistration checks that a topic call
// without a name acts on the calling session's registration only.
func TestRegistrationSetNamedTopicsUseCallerRegistration(t *testing.T) {
	registry := newWriterRegistry()
	sock := fakelocal.SocketPath(t)
	srv := fakelocal.Start(t, sock, fakelocal.Handlers{
		GetConfig: emptyGetConfig,
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
		ListTopics: func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
			return &localpb.ListTopicsResponse{JoinedTopics: []string{"team"}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{}, nil
		},
	})
	opts := callIdentityOptions(t, sock, testSetSpec(registry, nil))
	opts.defaultTopics = func(context.Context, string) adapter.DefaultTopicsResult {
		return adapter.DefaultTopicsResult{Topics: []string{"team"}, Settled: true}
	}
	h := startRunClient(t, opts)
	registerTestSession(t, h, srv, "s1", "agent-1")
	registerTestSession(t, h, srv, "s2", "agent-2")

	if res := waitCallMetaOK(t, h, "join_topic", map[string]any{}, "s1"); res.IsError {
		t.Fatalf("join_topic for s1: %s", textContent(t, res))
	}
	if res := waitCallMetaOK(t, h, "join_topic", map[string]any{}, "s2"); res.IsError {
		t.Fatalf("join_topic for s2: %s", textContent(t, res))
	}
	joins := topicsJoinRequests(srv)
	if len(joins) < 2 {
		t.Fatalf("JoinTopic calls = %d, want at least 2", len(joins))
	}
	if got := joins[len(joins)-2].GetAgentId(); got != "agent-1" {
		t.Errorf("first join agent ID = %q, want agent-1", got)
	}
	if got := joins[len(joins)-1].GetAgentId(); got != "agent-2" {
		t.Errorf("second join agent ID = %q, want agent-2", got)
	}

	if res := waitCallMetaOK(t, h, "leave_topic", map[string]any{}, "s1"); res.IsError {
		t.Fatalf("leave_topic for s1: %s", textContent(t, res))
	}
	leaves := leaveTopicRequests(srv)
	if len(leaves) == 0 {
		t.Fatal("leave_topic sent no LeaveTopic call")
	}
	if got := leaves[len(leaves)-1].GetAgentId(); got != "agent-1" {
		t.Errorf("leave agent ID = %q, want agent-1", got)
	}
}

// TestRegistrationSetDeliveryUsesItsWriter checks that a delivery reaches the
// writer of its own registration only.
func TestRegistrationSetDeliveryUsesItsWriter(t *testing.T) {
	registry := newWriterRegistry()
	h, srv := startSetRun(t, testSetSpec(registry, nil), fakelocal.Handlers{GetConfig: emptyGetConfig})
	conn1 := registerTestSession(t, h, srv, "s1", "agent-1")
	registerTestSession(t, h, srv, "s2", "agent-2")

	if err := conn1.Deliver(&localpb.Delivery{
		DeliveryId: 1, MessageId: "m1", Sender: "bob@hostB#abc", Text: "for s1", TimeLimitMs: 5000,
	}); err != nil {
		t.Fatalf("Deliver to s1: %v", err)
	}
	waitWriterText(t, registry.writer("test:s1"), "for s1")
	if got := registry.writer("test:s2").texts(); len(got) != 0 {
		t.Fatalf("the s2 writer received %v, want nothing", got)
	}
}

func waitWriterText(t *testing.T, w *recordingWriter, want string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		for _, got := range w.texts() {
			if got == want {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the writer never received %q; got %v", want, w.texts())
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestRegistrationSetNoIdentityChangesNeither checks that a call without an
// identity after two registrations changes neither and reports the agent
// type's explanation.
func TestRegistrationSetNoIdentityChangesNeither(t *testing.T) {
	registry := newWriterRegistry()
	h, srv := startSetRun(t, testSetSpec(registry, nil), fakelocal.Handlers{
		GetConfig: emptyGetConfig,
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "test-agent@hostA"}, nil
		},
	})
	conn1 := registerTestSession(t, h, srv, "s1", "agent-1")
	conn2 := registerTestSession(t, h, srv, "s2", "agent-2")

	res := callToolWithMeta(t, h.cs, "list_agents", nil, nil)
	if !res.IsError {
		t.Fatal("list_agents without an identity succeeded although two registrations exist")
	}
	want := "list_agents failed: " + testSetNoIdentityText + " (code: not_registered)"
	if got := textContent(t, res); got != want {
		t.Fatalf("list_agents error = %q, want %q", got, want)
	}
	select {
	case <-conn1.Done():
		t.Fatal("the first registration ended because one call carried no identity")
	default:
	}
	select {
	case <-conn2.Done():
		t.Fatal("the second registration ended because one call carried no identity")
	default:
	}
}

// TestRegistrationSetEndsWithTransport checks that every registration ends when
// the MCP transport does.
func TestRegistrationSetEndsWithTransport(t *testing.T) {
	registry := newWriterRegistry()
	h, srv := startSetRun(t, testSetSpec(registry, nil), fakelocal.Handlers{GetConfig: emptyGetConfig})
	conn1 := registerTestSession(t, h, srv, "s1", "agent-1")
	conn2 := registerTestSession(t, h, srv, "s2", "agent-2")

	h.stop(t)
	waitConnDone(t, conn1, "the first registration")
	waitConnDone(t, conn2, "the second registration")
}

// TestRegistrationSetQuotaRefusalIsScoped checks that a Broker's quota refusal
// of one registration reaches that session's calls only.
func TestRegistrationSetQuotaRefusalIsScoped(t *testing.T) {
	registry := newWriterRegistry()
	h, srv := startSetRun(t, testSetSpec(registry, nil), fakelocal.Handlers{
		GetConfig: emptyGetConfig,
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "test-agent@hostA"}, nil
		},
	})
	conn1 := registerTestSession(t, h, srv, "s1", "agent-1")

	// Open the second registration and refuse it for quota.
	if res := callToolWithMeta(t, h.cs, "get_config", nil, mcp.Meta{testSessionMetaKey: "s2"}); res.IsError {
		t.Fatalf("get_config for s2: %s", textContent(t, res))
	}
	conn2 := runNextAgent(t, srv)
	conn2.Refuse(codes.ResourceExhausted, &localpb.ErrorDetail{
		Code:    localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
		Message: "cannot register: account u already holds 256 agents",
	})

	deadline := time.Now().Add(eventTimeout)
	for {
		res := callToolWithMeta(t, h.cs, "list_agents", nil, mcp.Meta{testSessionMetaKey: "s2"})
		if res.IsError && strings.Contains(textContent(t, res), "quota_exceeded") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("list_agents for s2 never reported the quota refusal")
		}
		time.Sleep(2 * time.Millisecond)
	}
	if res := waitCallMetaOK(t, h, "list_agents", nil, "s1"); res.IsError {
		t.Fatalf("list_agents for s1 failed after s2's quota refusal: %s", textContent(t, res))
	}
	select {
	case <-conn1.Done():
		t.Fatal("the first registration ended on the second registration's refusal")
	default:
	}
}

// TestRegistrationSetCheckRunsOnLaterCalls checks that the acting-identity hook
// runs on every call that carries an identity: a failing hook answers that call
// and leaves the open registration as it is, and the calls that follow a passing
// hook run under the same registration.
func TestRegistrationSetCheckRunsOnLaterCalls(t *testing.T) {
	registry := newWriterRegistry()
	var failing atomic.Bool
	var checks atomic.Int32
	unreachable := errors.New("this session is not reachable")
	check := func(_ typeEnv, id identity) (identity, error) {
		checks.Add(1)
		if failing.Load() {
			return identity{}, unreachable
		}
		return id, nil
	}
	h, srv := startSetRun(t, testSetSpec(registry, check), fakelocal.Handlers{
		GetConfig: emptyGetConfig,
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "test-agent@hostA"}, nil
		},
	})
	conn := registerTestSession(t, h, srv, "s1", "agent-1")
	if res := waitCallMetaOK(t, h, "list_agents", nil, "s1"); res.IsError {
		t.Fatalf("list_agents for s1: %s", textContent(t, res))
	}

	failing.Store(true)
	res := callToolWithMeta(t, h.cs, "list_agents", nil, mcp.Meta{testSessionMetaKey: "s1"})
	want := "list_agents failed: " + unreachable.Error() + " (code: not_registered)"
	if !res.IsError || textContent(t, res) != want {
		t.Fatalf("list_agents with a failing hook = %q, want %q", textContent(t, res), want)
	}
	select {
	case <-conn.Done():
		t.Fatal("a failing hook ended the open registration")
	default:
	}

	before := checks.Load()
	res = callToolWithMeta(t, h.cs, "get_config", nil, mcp.Meta{testSessionMetaKey: "s1"})
	if !res.IsError || textContent(t, res) != "get_config failed: "+unreachable.Error()+" (code: not_registered)" {
		t.Fatalf("get_config with a failing hook = %q, want the hook's error", textContent(t, res))
	}
	if got := checks.Load(); got != before+1 {
		t.Fatalf("get_config ran the hook %d times, want once", got-before)
	}

	failing.Store(false)
	if res := waitCallMetaOK(t, h, "list_agents", nil, "s1"); res.IsError {
		t.Fatalf("list_agents did not recover after the hook passed again: %s", textContent(t, res))
	}
	select {
	case <-conn.Done():
		t.Fatal("the registration ended although its hook passed again")
	default:
	}
}

// TestRegistrationSetCheckRetriedOnNextCall checks that a first call whose
// acting-identity hook fails opens nothing, and the next call that passes the
// hook registers the agent.
func TestRegistrationSetCheckRetriedOnNextCall(t *testing.T) {
	registry := newWriterRegistry()
	var failing atomic.Bool
	failing.Store(true)
	unreachable := errors.New("this session is not reachable")
	check := func(_ typeEnv, id identity) (identity, error) {
		if failing.Load() {
			return identity{}, unreachable
		}
		return id, nil
	}
	h, srv := startSetRun(t, testSetSpec(registry, check), fakelocal.Handlers{
		GetConfig: emptyGetConfig,
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "test-agent@hostA"}, nil
		},
	})

	res := callToolWithMeta(t, h.cs, "list_agents", nil, mcp.Meta{testSessionMetaKey: "s1"})
	want := "list_agents failed: " + unreachable.Error() + " (code: not_registered)"
	if !res.IsError || textContent(t, res) != want {
		t.Fatalf("list_agents with a failing check = %q, want %q", textContent(t, res), want)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if _, err := srv.NextAgent(ctx); err == nil {
		t.Fatal("a failing check opened a registration")
	}

	failing.Store(false)
	done := make(chan callResult, 1)
	go callInBackground(h.cs, "list_agents", nil, mcp.Meta{testSessionMetaKey: "s1"}, done)
	conn := runNextAgent(t, srv)
	if got := registrationOf(conn.First).GetStableId(); got != "test:s1" {
		t.Fatalf("stable id = %q, want test:s1", got)
	}
	if err := conn.Complete("agent-1", "test-agent@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	r := <-done
	if r.err != nil {
		t.Fatalf("list_agents after the check passed: %v", r.err)
	}
	if r.res.IsError {
		t.Fatalf("list_agents after the check passed: %s", textContent(t, r.res))
	}
}

// TestRegistrationSetCheckFailureIsScoped checks that a failing acting-identity
// hook opens no registration and its error reaches that call only.
func TestRegistrationSetCheckFailureIsScoped(t *testing.T) {
	registry := newWriterRegistry()
	unreachable := errors.New("this session is not reachable")
	check := func(_ typeEnv, id identity) (identity, error) {
		if id.stableID == "test:bad" {
			return identity{}, unreachable
		}
		return id, nil
	}
	h, srv := startSetRun(t, testSetSpec(registry, check), fakelocal.Handlers{
		GetConfig: emptyGetConfig,
	})

	res := callToolWithMeta(t, h.cs, "list_agents", nil, mcp.Meta{testSessionMetaKey: "bad"})
	if !res.IsError {
		t.Fatal("list_agents succeeded for an unreachable session")
	}
	want := "list_agents failed: " + unreachable.Error() + " (code: not_registered)"
	if got := textContent(t, res); got != want {
		t.Fatalf("list_agents error = %q, want %q", got, want)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if _, err := srv.NextAgent(ctx); err == nil {
		t.Fatal("a failing check opened a registration")
	}

	conn := registerTestSession(t, h, srv, "good", "agent-1")
	select {
	case <-conn.Done():
		t.Fatal("a failing check ended another session's registration")
	default:
	}
}
