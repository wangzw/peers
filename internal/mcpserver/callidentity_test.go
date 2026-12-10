package mcpserver

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/localclient"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
	"github.com/wangzw/peers/internal/testkit/socktest"
)

// testSessionMetaKey is the _meta key the test-only agent type reads. No real
// agent type uses it.
const testSessionMetaKey = "test/session"

// testPerCallSpec returns an agent type that learns its identity from a tool
// call, reading _meta[testSessionMetaKey] as its stable identifier.
func testPerCallSpec(noIdentityText string) agentTypeSpec {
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
		noCallIdentityText: noIdentityText,
	}
}

func callIdentityOptions(t *testing.T, path string, spec agentTypeSpec) Options {
	t.Helper()
	opts := runTestOptions(t, nil)
	opts.target = &localclient.Target{Path: path, Kind: localclient.KindUser}
	opts.spec = &spec
	return opts
}

// testActingSpec returns testPerCallSpec with act as its acting-identity hook.
func testActingSpec(noIdentityText string, act func(typeEnv, identity) (identity, error)) agentTypeSpec {
	spec := testPerCallSpec(noIdentityText)
	spec.actingIdentity = act
	return spec
}

// TestCallIdentityActingIdentityMapsToOther checks that a call whose identity
// the acting-identity hook maps to another one opens that other registration
// and none for the call's own identity.
func TestCallIdentityActingIdentityMapsToOther(t *testing.T) {
	sock := fakelocal.SocketPath(t)
	srv := fakelocal.Start(t, sock, fakelocal.Handlers{
		GetConfig: func(context.Context, *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
			return &localpb.GetConfigResponse{}, nil
		},
	})
	act := func(_ typeEnv, id identity) (identity, error) {
		if id.stableID == "test:child" {
			id.stableID = "test:parent"
		}
		return id, nil
	}
	h := startRunClient(t, callIdentityOptions(t, sock, testActingSpec("test sent no session id with this tool call", act)))

	res := callToolWithMeta(t, h.cs, "get_config", nil, mcp.Meta{testSessionMetaKey: "child"})
	if res.IsError {
		t.Fatalf("get_config failed: %s", textContent(t, res))
	}
	conn := runNextAgent(t, srv)
	if got := registrationOf(conn.First).GetStableId(); got != "test:parent" {
		t.Fatalf("stable id = %q, want the mapped identity test:parent", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if other, err := srv.NextAgent(ctx); err == nil {
		t.Fatalf("a registration opened for the call's own identity: %q", registrationOf(other.First).GetStableId())
	}
}

// TestCallIdentityActingIdentityReusesRegistration checks that a later call
// carrying the identity the first call's hook mapped to runs under the same
// registration, so fakelocal sees one agent for the two calls.
func TestCallIdentityActingIdentityReusesRegistration(t *testing.T) {
	sock := fakelocal.SocketPath(t)
	srv := fakelocal.Start(t, sock, fakelocal.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "test-agent@hostA"}, nil
		},
	})
	act := func(_ typeEnv, id identity) (identity, error) {
		if id.stableID == "test:child" {
			id.stableID = "test:parent"
		}
		return id, nil
	}
	h := startRunClient(t, callIdentityOptions(t, sock, testActingSpec("test sent no session id with this tool call", act)))

	done := make(chan callResult, 1)
	go callInBackground(h.cs, "list_agents", nil, mcp.Meta{testSessionMetaKey: "child"}, done)
	conn := runNextAgent(t, srv)
	if got := registrationOf(conn.First).GetStableId(); got != "test:parent" {
		t.Fatalf("stable id = %q, want the mapped identity test:parent", got)
	}
	if err := conn.Complete("agent-1", "test-agent@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if r := <-done; r.err != nil || r.res.IsError {
		t.Fatalf("list_agents for the child session: %v %s", r.err, textContent(t, r.res))
	}

	res := callToolWithMeta(t, h.cs, "list_agents", nil, mcp.Meta{testSessionMetaKey: "parent"})
	if res.IsError {
		t.Fatalf("list_agents for the mapped identity: %s", textContent(t, res))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if other, err := srv.NextAgent(ctx); err == nil {
		t.Fatalf("a second registration opened: %q", registrationOf(other.First).GetStableId())
	}
	select {
	case <-conn.Done():
		t.Fatal("the registration ended between the two calls")
	default:
	}
}

func callToolWithMeta(t *testing.T, cs *mcp.ClientSession, name string, args map[string]any, meta mcp.Meta) *mcp.CallToolResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args, Meta: meta})
	if err != nil {
		t.Fatalf("CallTool(%s): %v", name, err)
	}
	return res
}

// callResult is one tool call's result, delivered from a goroutine.
type callResult struct {
	res *mcp.CallToolResult
	err error
}

// callInBackground makes one tool call and sends its result to done; it never
// calls testing methods, so it may run in a goroutine.
func callInBackground(cs *mcp.ClientSession, name string, args map[string]any, meta mcp.Meta, done chan<- callResult) {
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args, Meta: meta})
	done <- callResult{res: res, err: err}
}

// TestCallIdentityFirstCallRegisters checks that the first call that carries an
// identity registers the agent, and that the statement names that identity.
func TestCallIdentityFirstCallRegisters(t *testing.T) {
	sock := fakelocal.SocketPath(t)
	srv := fakelocal.Start(t, sock, fakelocal.Handlers{
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	opts := callIdentityOptions(t, sock, testPerCallSpec("test sent no session id with this tool call"))
	h := startRunClient(t, opts)

	done := make(chan callResult, 1)
	go callInBackground(h.cs, "send_message",
		map[string]any{"to": "bob@hostB", "message": "ping"},
		mcp.Meta{testSessionMetaKey: "s1"}, done)

	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "test-agent@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	r := <-done
	if r.err != nil {
		t.Fatalf("send_message: %v", r.err)
	}
	if r.res.IsError {
		t.Fatalf("send_message failed: %s", textContent(t, r.res))
	}
	reg := conn.First.GetRegistration()
	if got := reg.GetName(); got != "test-agent" {
		t.Errorf("registration name = %q, want test-agent", got)
	}
	if got := reg.GetStableId(); got != "test:s1" {
		t.Errorf("stable id = %q, want test:s1", got)
	}
}

// TestCallIdentityListBeforeAnyCallHasNoEntry checks that a process that
// received no tool call has registered nothing.
func TestCallIdentityListBeforeAnyCallHasNoEntry(t *testing.T) {
	sock := fakelocal.SocketPath(t)
	srv := fakelocal.Start(t, sock, fakelocal.Handlers{})
	h := startRunClient(t, callIdentityOptions(t, sock, testPerCallSpec("test sent no session id with this tool call")))

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if conn, err := srv.NextAgent(ctx); err == nil {
		t.Fatalf("a registration opened before any tool call: %q", registrationOf(conn.First).GetStableId())
	}
	if h.finished() {
		t.Fatalf("Run returned before any tool call: %v", h.errValue())
	}
}

// TestCallIdentityGetConfigFirstCallRegisters checks that a tool that does not
// need the agent identity still opens the registration on its first call.
func TestCallIdentityGetConfigFirstCallRegisters(t *testing.T) {
	sock := fakelocal.SocketPath(t)
	srv := fakelocal.Start(t, sock, fakelocal.Handlers{
		GetConfig: func(context.Context, *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
			return &localpb.GetConfigResponse{}, nil
		},
	})
	h := startRunClient(t, callIdentityOptions(t, sock, testPerCallSpec("test sent no session id with this tool call")))

	res := callToolWithMeta(t, h.cs, "get_config", nil, mcp.Meta{testSessionMetaKey: "s1"})
	if res.IsError {
		t.Fatalf("get_config failed: %s", textContent(t, res))
	}
	conn := runNextAgent(t, srv)
	if got := registrationOf(conn.First).GetStableId(); got != "test:s1" {
		t.Errorf("stable id = %q, want test:s1", got)
	}
}

// TestCallIdentityGetConfigDoesNotWaitForRegistration checks that a tool that
// does not need the agent identity returns before its registration completes,
// well under firstCallRegisterWait.
func TestCallIdentityGetConfigDoesNotWaitForRegistration(t *testing.T) {
	sock := fakelocal.SocketPath(t)
	srv := fakelocal.Start(t, sock, fakelocal.Handlers{
		GetConfig: func(context.Context, *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
			return &localpb.GetConfigResponse{}, nil
		},
	})
	h := startRunClient(t, callIdentityOptions(t, sock, testPerCallSpec("test sent no session id with this tool call")))

	start := time.Now()
	res := callToolWithMeta(t, h.cs, "get_config", nil, mcp.Meta{testSessionMetaKey: "s1"})
	elapsed := time.Since(start)
	if res.IsError {
		t.Fatalf("get_config failed: %s", textContent(t, res))
	}
	if elapsed > firstCallRegisterWait/2 {
		t.Fatalf("get_config returned after %s, want well under %s", elapsed, firstCallRegisterWait)
	}
	conn := runNextAgent(t, srv)
	if got := registrationOf(conn.First).GetStableId(); got != "test:s1" {
		t.Fatalf("stable id = %q, want test:s1", got)
	}
	// The call did not need the registration to complete; it is still open.
	select {
	case <-conn.Done():
		t.Fatal("the registration ended before the test completed it")
	default:
	}
}

// TestCallIdentityListAgentsFirstCallWaits checks that a tool that needs the
// agent identity waits for its first call's registration instead of reporting
// the starting state.
func TestCallIdentityListAgentsFirstCallWaits(t *testing.T) {
	sock := fakelocal.SocketPath(t)
	srv := fakelocal.Start(t, sock, fakelocal.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "test-agent@hostA"}, nil
		},
	})
	h := startRunClient(t, callIdentityOptions(t, sock, testPerCallSpec("test sent no session id with this tool call")))

	done := make(chan callResult, 1)
	go callInBackground(h.cs, "list_agents", nil, mcp.Meta{testSessionMetaKey: "s1"}, done)

	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "test-agent@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("list_agents: %v", r.err)
		}
		if got := structuredMap(t, r.res)["self_address"]; got != "test-agent@hostA" {
			t.Fatalf("self_address = %v, want test-agent@hostA", got)
		}
	case <-time.After(eventTimeout):
		t.Fatal("list_agents did not return after the registration completed")
	}
}

// TestCallIdentityNoBrokerReturnsAtMostTheWait checks that a first call that
// needs the agent identity reports the no-Broker state instead of hanging or
// reporting the starting state.
func TestCallIdentityNoBrokerReturnsAtMostTheWait(t *testing.T) {
	opts := callIdentityOptions(t, socktest.Path(t, "missing.sock"),
		testPerCallSpec("test sent no session id with this tool call"))
	h := startRunClient(t, opts)

	start := time.Now()
	res := callToolWithMeta(t, h.cs, "list_agents", nil, mcp.Meta{testSessionMetaKey: "s1"})
	elapsed := time.Since(start)
	text := textContent(t, res)
	if !res.IsError {
		t.Fatalf("list_agents succeeded with no Broker")
	}
	if !strings.Contains(text, "no Broker is available") {
		t.Fatalf("list_agents error = %q, want the no-Broker text", text)
	}
	if strings.Contains(text, textStarting) {
		t.Fatalf("list_agents error = %q, want the registration's outcome, not the starting state", text)
	}
	if elapsed > firstCallRegisterWait+2*time.Second {
		t.Fatalf("list_agents returned after %s, want at most %s", elapsed, firstCallRegisterWait)
	}
}

// TestCallIdentityNoIdentityBeforeRegistration checks that a call without an
// identity, before anything registered, reports the agent type's explanation
// and opens nothing.
func TestCallIdentityNoIdentityBeforeRegistration(t *testing.T) {
	const detail = "test sent no session id with this tool call"
	sock := fakelocal.SocketPath(t)
	srv := fakelocal.Start(t, sock, fakelocal.Handlers{})
	h := startRunClient(t, callIdentityOptions(t, sock, testPerCallSpec(detail)))

	res := callToolWithMeta(t, h.cs, "list_agents", nil, nil)
	text := textContent(t, res)
	want := "list_agents failed: " + detail + " (code: not_registered)"
	if !res.IsError || text != want {
		t.Fatalf("list_agents error = %q, want %q", text, want)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if _, err := srv.NextAgent(ctx); err == nil {
		t.Fatal("a call without an identity opened a registration")
	}
}

// TestCallIdentityMissingIdentityKeepsRegistration checks that one call without
// an identity does not drop a registered agent.
func TestCallIdentityMissingIdentityKeepsRegistration(t *testing.T) {
	sock := fakelocal.SocketPath(t)
	srv := fakelocal.Start(t, sock, fakelocal.Handlers{
		GetConfig: func(context.Context, *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
			return &localpb.GetConfigResponse{}, nil
		},
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "test-agent@hostA"}, nil
		},
	})
	h := startRunClient(t, callIdentityOptions(t, sock, testPerCallSpec("test sent no session id with this tool call")))

	if res := callToolWithMeta(t, h.cs, "get_config", nil, mcp.Meta{testSessionMetaKey: "s1"}); res.IsError {
		t.Fatalf("get_config failed: %s", textContent(t, res))
	}
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "test-agent@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	// Wait until the registration is in effect before the call without meta.
	deadline := time.Now().Add(eventTimeout)
	for {
		res := callToolWithMeta(t, h.cs, "list_agents", nil, mcp.Meta{testSessionMetaKey: "s1"})
		if !res.IsError {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("list_agents never succeeded after registration: %s", textContent(t, res))
		}
		time.Sleep(2 * time.Millisecond)
	}

	res := callToolWithMeta(t, h.cs, "list_agents", nil, nil)
	if res.IsError {
		t.Fatalf("list_agents without an identity failed after registration: %s", textContent(t, res))
	}
	select {
	case <-conn.Done():
		t.Fatal("the registration ended because one call carried no identity")
	default:
	}
}
