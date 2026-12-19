package peers

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/connectivity"

	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

const testTimeout = 5 * time.Second

func fastWait(context.Context, time.Duration) error { return nil }

type waitRecorder struct {
	mu    sync.Mutex
	waits []time.Duration
}

func (w *waitRecorder) record(_ context.Context, d time.Duration) error {
	w.mu.Lock()
	w.waits = append(w.waits, d)
	w.mu.Unlock()
	return nil
}

func (w *waitRecorder) snapshot() []time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]time.Duration(nil), w.waits...)
}

type testHandler struct {
	mu      sync.Mutex
	states  []State
	deliver func(ctx context.Context, m Message) Outcome
}

func (h *testHandler) Deliver(ctx context.Context, m Message) Outcome {
	h.mu.Lock()
	deliver := h.deliver
	h.mu.Unlock()
	if deliver != nil {
		return deliver(ctx, m)
	}
	return Accepted
}

// recordState is wired into AgentOptions.OnState by register.
func (h *testHandler) recordState(s State) {
	h.mu.Lock()
	h.states = append(h.states, s)
	h.mu.Unlock()
}

func (h *testHandler) last() (State, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.states) == 0 {
		return State{}, false
	}
	return h.states[len(h.states)-1], true
}

func (h *testHandler) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.states)
}

// register starts an agent and wires a testHandler's state recorder when the
// options name none.
func register(t *testing.T, c *Client, o AgentOptions, h Handler) *Agent {
	t.Helper()
	if o.OnState == nil {
		if th, ok := h.(*testHandler); ok {
			o.OnState = th.recordState
		}
	}
	a, err := c.Register(o, h)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	return a
}

func newFakeClient(t *testing.T, path string, wait func(context.Context, time.Duration) error) *Client {
	t.Helper()
	conn := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: path, Kind: localclient.KindUser},
	})
	c := NewClient(ClientOptions{Connector: conn, Logger: slog.New(slog.DiscardHandler)})
	if wait != nil {
		c.wait = wait
	}
	return c
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func nextAgent(t *testing.T, s *peerstest.Server) *peerstest.AgentConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	conn, err := s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent: %v", err)
	}
	return conn
}

func recvUp(t *testing.T, c *peerstest.AgentConn) *localpb.AgentUp {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	up, err := c.Recv(ctx)
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	return up
}

func expectNoAgent(t *testing.T, s *peerstest.Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if conn, err := s.NextAgent(ctx); err == nil {
		t.Fatalf("unexpected RegisterAgent stream with first frame %v", conn.First)
	}
}

func wantLastState(t *testing.T, h *testHandler, cond func(State) bool, what string) State {
	t.Helper()
	waitUntil(t, what, func() bool {
		s, ok := h.last()
		return ok && cond(s)
	})
	s, _ := h.last()
	return s
}

// unavailableOf returns the state's Connector reason, failing the test when it
// carries none.
func unavailableOf(t *testing.T, st State) *localclient.Unavailable {
	t.Helper()
	var u *localclient.Unavailable
	if !errors.As(st.Err, &u) {
		t.Fatalf("state %+v carries no *localclient.Unavailable", st)
	}
	return u
}

// peerErrorOf returns the state's *Error, failing the test when it carries
// none.
func peerErrorOf(t *testing.T, st State) *Error {
	t.Helper()
	var e *Error
	if !errors.As(st.Err, &e) {
		t.Fatalf("state %+v carries no *Error", st)
	}
	return e
}

// TestProgramNamesTheConnectorText checks that a reason from the Connector the
// SDK builds names ClientOptions.Program, or "this program" when it is empty.
func TestProgramNamesTheConnectorText(t *testing.T) {
	for _, tc := range []struct {
		name    string
		program string
		want    string
	}{
		{"named", "demo", "demo"},
		{"empty", "", "this program"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			peerstest.Start(t, path, peerstest.Handlers{
				Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
					return &localpb.HelloResponse{ProtocolVersion: localpb.ProtocolVersion + 1}, nil
				},
			})
			c := NewClient(ClientOptions{
				Program: tc.program,
				Dial: func(ctx context.Context) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, "unix", path)
				},
				Logger: slog.New(slog.DiscardHandler),
			})
			h := &testHandler{}
			a := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
			t.Cleanup(a.Close)

			st := wantLastState(t, h, func(s State) bool { return s.Phase == Connecting && s.Err != nil }, "the connecting state")
			if !strings.Contains(st.Err.Error(), tc.want) {
				t.Fatalf("reason = %q, want it to name %q", st.Err, tc.want)
			}
			if tc.program == "" && strings.Contains(st.Err.Error(), "MCP") {
				t.Fatalf("reason = %q, want no MCP wording", st.Err)
			}
		})
	}
}

// TestNewAgentStartsConnecting checks that a new agent reports Connecting before
// its start routine runs.
func TestNewAgentStartsConnecting(t *testing.T) {
	c := NewClient(ClientOptions{Connector: localclient.NewConnectorWith(localclient.ConnectorOptions{})})
	a := newAgent(c, AgentOptions{Name: "bot", StableID: "room-7"}, &testHandler{})

	if st := a.State(); st.Phase != Connecting || st.Err != nil {
		t.Fatalf("State = %+v, want Connecting with no reason", st)
	}
}

// TestRegisterStartsTheAgentUnderTheClientLock checks that the agent's
// goroutines start while the client lock is held, so a concurrent Close cannot
// return before they do.
func TestRegisterStartsTheAgentUnderTheClientLock(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	locked := false
	c.beforeStart = func() {
		if c.mu.TryLock() {
			c.mu.Unlock()
			return
		}
		locked = true
	}
	a := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, &testHandler{})
	t.Cleanup(a.Close)

	if !locked {
		t.Fatal("the agent started after the client lock was released")
	}
}

// TestClientNilLogDiscards checks that a nil logger is replaced by a discard
// logger.
func TestClientNilLogDiscards(t *testing.T) {
	c := NewClient(ClientOptions{Connector: localclient.NewConnectorWith(localclient.ConnectorOptions{})})
	if c.log == nil || c.log.Enabled(context.Background(), slog.LevelError) {
		t.Fatalf("log = %v, want a logger that discards", c.log)
	}
}

// TestRegisterReportsConnectingWithoutBlocking checks that Register returns at
// once, the first State is Connecting without a reason, and no agent ID or
// local client is reported before a stream opens.
func TestRegisterReportsConnectingWithoutBlocking(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)

	// Hold the Connector gate so the run goroutine stops before opening a
	// stream; it reports Connecting before it waits on the gate. The checks
	// below then run while no stream can have opened, instead of racing the run
	// goroutine to the first frame.
	c.gate <- struct{}{}
	atGate := make(chan struct{}, 1)
	c.onGateWait = func() {
		select {
		case atGate <- struct{}{}:
		default:
		}
	}

	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)

	select {
	case <-atGate:
	case <-time.After(testTimeout):
		t.Fatal("the agent did not reach the gate before opening a stream")
	}
	got := wantLastState(t, h, func(st State) bool { return st.Phase == Connecting }, "the connecting state")
	if got.Err != nil {
		t.Errorf("first connecting state carries a reason: %+v", got)
	}
	if st := r.State(); st.Phase != Connecting || st.AgentID != "" {
		t.Errorf("State = %+v before registration, want Connecting with no agent ID", st)
	}
	if r.Local() != nil {
		t.Errorf("Local = %v, want nil before a stream opens", r.Local())
	}
	<-c.gate
	_ = nextAgent(t, s)
}

// TestFirstFrameStatesOptions checks that the first frame states the options'
// name, stable identifier, inbox socket path and status, omitting the status
// when the options state none.
func TestFirstFrameStatesOptions(t *testing.T) {
	t.Run("without status", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		s := peerstest.Start(t, path, peerstest.Handlers{})
		c := newFakeClient(t, path, fastWait)
		r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7", InboxSocketPath: "/tmp/inbox.sock"}, &testHandler{})
		t.Cleanup(r.Close)

		first := nextAgent(t, s).First
		reg := first.GetRegistration()
		if reg == nil {
			t.Fatalf("first frame = %v, want a registration", first)
		}
		if reg.GetName() != "bot" || reg.GetStableId() != "room-7" || reg.GetInboxSocketPath() != "/tmp/inbox.sock" {
			t.Errorf("registration = %+v, want name bot, stable room-7, inbox /tmp/inbox.sock", reg)
		}
		if reg.Status != nil {
			t.Errorf("status = %v, want absent", reg.Status)
		}
	})

	t.Run("with status", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		s := peerstest.Start(t, path, peerstest.Handlers{})
		c := newFakeClient(t, path, fastWait)
		r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7", Status: StatusBusy}, &testHandler{})
		t.Cleanup(r.Close)

		reg := nextAgent(t, s).First.GetRegistration()
		if reg.GetStatus() != localpb.AgentStatus_AGENT_STATUS_BUSY {
			t.Errorf("status = %v, want busy", reg.GetStatus())
		}
	})
}

// TestConnectionSplit checks that 64 agents share one connection and the 65th
// opens a second one.
func TestConnectionSplit(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)

	var agents []*Agent
	for range 64 {
		r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, &testHandler{})
		agents = append(agents, r)
	}
	t.Cleanup(func() {
		for _, r := range agents {
			r.Close()
		}
	})

	var firstConn uint64
	for i := range 64 {
		conn := nextAgent(t, s)
		if i == 0 {
			firstConn = conn.ConnID()
			continue
		}
		if conn.ConnID() != firstConn {
			t.Fatalf("stream %d is on connection %d, want %d", i, conn.ConnID(), firstConn)
		}
	}

	extra := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, &testHandler{})
	agents = append(agents, extra)
	if got := nextAgent(t, s).ConnID(); got == firstConn {
		t.Fatalf("the 65th stream is on connection %d, want a second connection", got)
	}
}

// TestCloseReleasesTheConnection checks that closing a registered agent
// releases its stream's connection and shuts the connection down when it
// carries no other stream.
func TestCloseReleasesTheConnection(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	c.mu.Lock()
	if len(c.conns) != 1 {
		c.mu.Unlock()
		t.Fatalf("connections after registration = %d, want 1", len(c.conns))
	}
	cc := c.conns[0].conn.CC
	c.mu.Unlock()

	r.Close()

	waitUntil(t, "the connection to be released", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return len(c.conns) == 0
	})
	waitUntil(t, "the connection to shut down", func() bool {
		return cc.GetState() == connectivity.Shutdown
	})
}

// TestRegisterCloseCyclesKeepOneConnection checks that 65 open-and-close cycles
// never leave more than one connection open at a time.
func TestRegisterCloseCyclesKeepOneConnection(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)

	for i := range 65 {
		r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, &testHandler{})
		nextAgent(t, s)
		c.mu.Lock()
		open := len(c.conns)
		c.mu.Unlock()
		if open > 1 {
			t.Fatalf("cycle %d: %d connections open, want at most 1", i+1, open)
		}
		r.Close()
	}
}

// TestRegisterRefusesABadStatementLocally checks that Register refuses a name or
// stable identifier the Broker would reject, without opening a stream.
func TestRegisterRefusesABadStatementLocally(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)

	t.Run("name", func(t *testing.T) {
		_, err := c.Register(AgentOptions{Name: "Bad Name", StableID: "room-7"}, &testHandler{})
		var nameErr *envelope.NameError
		if !errors.As(err, &nameErr) {
			t.Fatalf("Register = %v, want *envelope.NameError", err)
		}
	})

	for _, tc := range []struct {
		name string
		id   string
	}{
		{"empty", ""},
		{"too long", strings.Repeat("a", 513)},
		{"invalid UTF-8", "a\xffb"},
		{"control character", "a\x01b"},
		{"format character", "a" + string(rune(0x200b)) + "b"},
	} {
		t.Run("stable id "+tc.name, func(t *testing.T) {
			_, err := c.Register(AgentOptions{Name: "bot", StableID: tc.id}, &testHandler{})
			var e *Error
			if !errors.As(err, &e) || e.Code != CodeInvalidArgument {
				t.Fatalf("Register = %v, want an invalid_argument *Error", err)
			}
		})
	}
	expectNoAgent(t, s)
}

// TestRegisterAcceptsTheLimits checks that a 128-byte name and a 512-byte
// stable identifier are accepted.
func TestRegisterAcceptsTheLimits(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)

	a := register(t, c, AgentOptions{Name: strings.Repeat("a", envelope.MaxNameBytes), StableID: strings.Repeat("b", 512)}, &testHandler{})
	t.Cleanup(a.Close)
	nextAgent(t, s)
}

// TestRegisterSessionRefusals checks each local session refusal's text, code
// and order, and that a refused registration starts nothing or calls a store.
func TestRegisterSessionRefusals(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	session := func(context.Context) SessionReport { return sessionTestValidReport() }
	badMemory := sessionTestMemoryWith(func(v *SessionValue) { v.SessionID = "" })

	t.Run("name wins", func(t *testing.T) {
		store := &recordingStore{}
		_, err := c.Register(AgentOptions{
			Name: "Bad Name", StableID: "\x01", Session: session, Topics: []Topic{{Name: "t1"}},
			SessionMemory: badMemory, Store: store,
		}, &testHandler{})
		var nameErr *envelope.NameError
		if !errors.As(err, &nameErr) {
			t.Fatalf("Register = %v, want *envelope.NameError", err)
		}
		wantNoStoreCalls(t, store)
	})

	t.Run("stable id wins", func(t *testing.T) {
		store := &recordingStore{}
		_, err := c.Register(AgentOptions{
			Name: "bot", StableID: "", Session: session, Topics: []Topic{{Name: "t1"}},
			SessionMemory: badMemory, Store: store,
		}, &testHandler{})
		assertSessionLocalError(t, err, stableIDRuleText)
		wantNoStoreCalls(t, store)
	})

	t.Run("session with topics", func(t *testing.T) {
		store := &recordingStore{}
		_, err := c.Register(AgentOptions{
			Name: "bot", StableID: "room-7", Session: session, Topics: []Topic{{Name: "t1"}},
			SessionMemory: badMemory, Store: store,
		}, &testHandler{})
		assertSessionLocalError(t, err, sessionWithTopicsText)
		wantNoStoreCalls(t, store)
	})

	t.Run("memory without session", func(t *testing.T) {
		store := &recordingStore{}
		_, err := c.Register(AgentOptions{
			Name: "bot", StableID: "room-7", Topics: []Topic{{Name: "t1"}},
			SessionMemory: sessionTestMemory(), Store: store,
		}, &testHandler{})
		assertSessionLocalError(t, err, memoryWithoutSessionText)
		wantNoStoreCalls(t, store)
	})

	t.Run("memory failing check 5", func(t *testing.T) {
		store := &recordingStore{}
		_, err := c.Register(AgentOptions{
			Name: "bot", StableID: "room-7", Session: session, SessionMemory: badMemory, Store: store,
		}, &testHandler{})
		assertSessionLocalError(t, err, rememberedSessionIDText)
		wantNoStoreCalls(t, store)
	})

	expectNoAgent(t, s)

	t.Run("session refusals win over a closed client", func(t *testing.T) {
		closedPath := peerstest.SocketPath(t)
		closedServer := peerstest.Start(t, closedPath, peerstest.Handlers{})
		closed := newFakeClient(t, closedPath, fastWait)
		if err := closed.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		legal := func(context.Context) SessionReport { return sessionTestValidReport() }

		_, err := closed.Register(AgentOptions{
			Name: "bot", StableID: "room-7", Session: legal, Topics: []Topic{{Name: "t1"}},
		}, &testHandler{})
		assertSessionLocalError(t, err, sessionWithTopicsText)

		_, err = closed.Register(AgentOptions{
			Name: "bot", StableID: "room-7", SessionMemory: sessionTestMemory(),
		}, &testHandler{})
		assertSessionLocalError(t, err, memoryWithoutSessionText)

		_, err = closed.Register(AgentOptions{
			Name: "bot", StableID: "room-7", Session: legal, SessionMemory: badMemory,
		}, &testHandler{})
		assertSessionLocalError(t, err, rememberedSessionIDText)

		_, err = closed.Register(AgentOptions{
			Name: "bot", StableID: "room-7", Session: legal, SessionMemory: sessionTestMemory(),
		}, &testHandler{})
		if !errors.Is(err, errClientClosed) {
			t.Fatalf("Register on a closed client = %v, want %v", err, errClientClosed)
		}
		expectNoAgent(t, closedServer)
	})
}

// TestRegisterCopiesSessionMemory checks that a later change to the caller's
// memory value does not reach the agent.
func TestRegisterCopiesSessionMemory(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	memory := sessionTestMemory()
	r := register(t, c, AgentOptions{
		Name:          "bot",
		StableID:      "room-7",
		Session:       func(context.Context) SessionReport { return sessionTestValidReport() },
		SessionMemory: memory,
	}, &testHandler{})
	t.Cleanup(r.Close)

	memory.SessionID = "changed"
	memory.Topics[0].Name = "changed"

	got := r.opts.SessionMemory
	if got == nil {
		t.Fatal("the agent holds no session memory")
	}
	if got.SessionID != sessionTestSessionID || got.Name != "bot" {
		t.Fatalf("agent memory = %+v, want the registered value", got)
	}
	if len(got.Topics) != 1 || got.Topics[0].Name != "t1" {
		t.Fatalf("agent memory topics = %+v, want t1 unchanged", got.Topics)
	}
}

// TestClientCloseClosesAgents checks that Client.Close closes every agent and
// makes a later Register fail.
func TestClientCloseClosesAgents(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	nextAgent(t, s)
	t.Cleanup(r.Close)

	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if st := r.State(); st.Phase != Closed {
		t.Fatalf("agent state after Client.Close = %+v, want Closed", st)
	}
	if _, err := c.Register(AgentOptions{Name: "bot", StableID: "room-7"}, &testHandler{}); err == nil {
		t.Fatal("Register after Client.Close = nil error")
	}
}
