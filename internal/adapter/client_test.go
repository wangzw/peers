package adapter

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/connectivity"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/localclient"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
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
	deliver func(ctx context.Context, d Delivery) Outcome
}

func (h *testHandler) Deliver(ctx context.Context, d Delivery) Outcome {
	h.mu.Lock()
	deliver := h.deliver
	h.mu.Unlock()
	if deliver != nil {
		return deliver(ctx, d)
	}
	return Accepted
}

func (h *testHandler) State(s State) {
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

func newFakeClient(t *testing.T, path string, wait func(context.Context, time.Duration) error) *Client {
	t.Helper()
	conn := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: path, Kind: localclient.KindUser},
	})
	c := NewClient(conn, slog.New(slog.DiscardHandler))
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

func nextAgent(t *testing.T, s *fakelocal.Server) *fakelocal.AgentConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	conn, err := s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent: %v", err)
	}
	return conn
}

func recvUp(t *testing.T, c *fakelocal.AgentConn) *localpb.AgentUp {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	up, err := c.Recv(ctx)
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	return up
}

func expectNoAgent(t *testing.T, s *fakelocal.Server) {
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

func statusPtr(s localpb.AgentStatus) *localpb.AgentStatus { return &s }

// TestClientNilLogUsesDefault checks that a nil logger is replaced by
// slog.Default().
func TestClientNilLogUsesDefault(t *testing.T) {
	c := NewClient(localclient.NewConnectorWith(localclient.ConnectorOptions{}), nil)
	if c.log != slog.Default() {
		t.Fatalf("log = %v, want slog.Default()", c.log)
	}
}

// TestOpenReportsConnectingWithoutBlocking checks that Open returns at once,
// the first State is Connecting without a reason, and no agent ID or local
// client is reported before a stream opens.
func TestOpenReportsConnectingWithoutBlocking(t *testing.T) {
	path := fakelocal.SocketPath(t)
	s := fakelocal.Start(t, path, fakelocal.Handlers{})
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
	r := c.Open(Statement{Name: "bot", StableID: "room-7"}, h, Options{})
	t.Cleanup(r.Close)

	select {
	case <-atGate:
	case <-time.After(testTimeout):
		t.Fatal("the handle did not reach the gate before opening a stream")
	}
	got := wantLastState(t, h, func(st State) bool { return st.Phase == Connecting }, "the connecting state")
	if got.Unavailable != nil || got.Refusal != nil || got.Problem != nil {
		t.Errorf("first connecting state carries a reason: %+v", got)
	}
	if id, ok := r.AgentID(); ok {
		t.Errorf("AgentID = %q, true before registration", id)
	}
	if r.Local() != nil {
		t.Errorf("Local = %v, want nil before a stream opens", r.Local())
	}
	<-c.gate
	_ = nextAgent(t, s)
}

// TestFirstFrameStatesStatement checks that the first frame states the
// statement's name, stable identifier, inbox socket path and status, omitting
// the status when the statement has none.
func TestFirstFrameStatesStatement(t *testing.T) {
	t.Run("without status", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		s := fakelocal.Start(t, path, fakelocal.Handlers{})
		c := newFakeClient(t, path, fastWait)
		r := c.Open(Statement{Name: "bot", StableID: "room-7", InboxSocketPath: "/tmp/inbox.sock"}, &testHandler{}, Options{})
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
		path := fakelocal.SocketPath(t)
		s := fakelocal.Start(t, path, fakelocal.Handlers{})
		c := newFakeClient(t, path, fastWait)
		r := c.Open(Statement{Name: "bot", StableID: "room-7", Status: statusPtr(localpb.AgentStatus_AGENT_STATUS_BUSY)}, &testHandler{}, Options{})
		t.Cleanup(r.Close)

		reg := nextAgent(t, s).First.GetRegistration()
		if reg.GetStatus() != localpb.AgentStatus_AGENT_STATUS_BUSY {
			t.Errorf("status = %v, want busy", reg.GetStatus())
		}
	})
}

// TestConnectionSplit checks that 64 handles share one connection and the 65th
// opens a second one.
func TestConnectionSplit(t *testing.T) {
	path := fakelocal.SocketPath(t)
	s := fakelocal.Start(t, path, fakelocal.Handlers{})
	c := newFakeClient(t, path, fastWait)

	var registrations []*Registration
	for range 64 {
		r := c.Open(Statement{Name: "bot", StableID: "room-7"}, &testHandler{}, Options{})
		registrations = append(registrations, r)
	}
	t.Cleanup(func() {
		for _, r := range registrations {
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

	extra := c.Open(Statement{Name: "bot", StableID: "room-7"}, &testHandler{}, Options{})
	registrations = append(registrations, extra)
	if got := nextAgent(t, s).ConnID(); got == firstConn {
		t.Fatalf("the 65th stream is on connection %d, want a second connection", got)
	}
}

// TestCloseReleasesTheConnection checks that closing a registered handle
// releases its stream's connection and shuts the connection down when it
// carries no other stream.
func TestCloseReleasesTheConnection(t *testing.T) {
	path := fakelocal.SocketPath(t)
	s := fakelocal.Start(t, path, fakelocal.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := c.Open(Statement{Name: "bot", StableID: "room-7"}, h, Options{})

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

// TestOpenCloseCyclesKeepOneConnection checks that 65 open-and-close cycles
// never leave more than one connection open at a time.
func TestOpenCloseCyclesKeepOneConnection(t *testing.T) {
	path := fakelocal.SocketPath(t)
	s := fakelocal.Start(t, path, fakelocal.Handlers{})
	c := newFakeClient(t, path, fastWait)

	for i := range 65 {
		r := c.Open(Statement{Name: "bot", StableID: "room-7"}, &testHandler{}, Options{})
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
