package mcpserver

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/localclient"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
)

func loopTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

const loopWaitLimit = eventTimeout

// loopFakeConnector stands in for a localclient.Connector in loop tests; a nil
// field falls back to a failure or a no-op.
type loopFakeConnector struct {
	connect func(context.Context) (*localclient.Conn, error)
	lost    func(context.Context) *localclient.Unavailable
	wait    func(context.Context)
}

func (f *loopFakeConnector) Connect(ctx context.Context) (*localclient.Conn, error) {
	return f.connect(ctx)
}

func (f *loopFakeConnector) Lost(ctx context.Context) *localclient.Unavailable {
	if f.lost == nil {
		return &localclient.Unavailable{Phase: localclient.PhaseUnavailable, Detail: unavailableText(loopLostText)}
	}
	return f.lost(ctx)
}

func (f *loopFakeConnector) WaitMismatchEnd(ctx context.Context) {
	if f.wait != nil {
		f.wait(ctx)
	}
}

func loopConnectorAt(path string, kind localclient.Kind) *localclient.Connector {
	return localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: path, Kind: kind},
	})
}

type loopClock struct {
	mu      sync.Mutex
	waits   []time.Duration
	pending chan time.Time
	queued  int
	auto    bool
	changed chan struct{}
}

func newLoopClock() *loopClock {
	return &loopClock{changed: make(chan struct{})}
}

func (c *loopClock) after(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.waits = append(c.waits, d)
	ch := make(chan time.Time, 1)
	switch {
	case c.queued > 0:
		c.queued--
		ch <- time.Now()
	case c.auto:
		ch <- time.Now()
	default:
		c.pending = ch
	}
	close(c.changed)
	c.changed = make(chan struct{})
	return ch
}

func (c *loopClock) advance() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pending != nil {
		c.pending <- time.Now()
		c.pending = nil
		return
	}
	c.queued++
}

func (c *loopClock) autoAdvance() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.auto = true
	if c.pending != nil {
		c.pending <- time.Now()
		c.pending = nil
	}
}

func (c *loopClock) durations() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]time.Duration, len(c.waits))
	copy(out, c.waits)
	return out
}

func loopWaitCount(t *testing.T, c *loopClock, n int) []time.Duration {
	t.Helper()
	deadline := time.NewTimer(loopWaitLimit)
	defer deadline.Stop()
	for {
		c.mu.Lock()
		if len(c.waits) >= n {
			out := append([]time.Duration(nil), c.waits...)
			c.mu.Unlock()
			return out
		}
		changed := c.changed
		c.mu.Unlock()

		select {
		case <-changed:
		case <-deadline.C:
			t.Fatalf("timed out waiting for %d backoff waits; saw %v", n, c.durations())
			return nil
		}
	}
}

func loopWaitStatus(t *testing.T, st *statusStore, what string, cond func(Status) bool) Status {
	t.Helper()
	deadline := time.Now().Add(loopWaitLimit)
	for time.Now().Before(deadline) {
		s := st.Get()
		if cond(s) {
			return s
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s; last status %+v", what, st.Get())
	return Status{}
}

func loopNextRegister(t *testing.T, srv *fakelocal.Server) *fakelocal.RegisterConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), loopWaitLimit)
	defer cancel()
	conn, err := srv.NextRegister(ctx)
	if err != nil {
		t.Fatalf("waiting for a Register stream: %v", err)
	}
	return conn
}

func loopAwaitString(t *testing.T, ch <-chan string, what string) string {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(loopWaitLimit):
		t.Fatalf("timed out waiting for %s", what)
		return ""
	}
}

func loopCountCalls(srv *fakelocal.Server, method string) int {
	n := 0
	for _, c := range srv.Calls() {
		if c.Method == method {
			n++
		}
	}
	return n
}

func loopWaitCalls(t *testing.T, calls func() int, want int, what string) {
	t.Helper()
	deadline := time.Now().Add(loopWaitLimit)
	for time.Now().Before(deadline) {
		if calls() >= want {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s to be called %d times; saw %d", what, want, calls())
}

func loopRetryPaused(t *testing.T, calls func() int, what string, clock *loopClock) {
	t.Helper()
	waits := loopWaitCount(t, clock, 1)
	if got := calls(); got != 1 {
		t.Fatalf("%s calls when the loop paused on the timer = %d, want 1", what, got)
	}
	if waits[0] != 250*time.Millisecond {
		t.Fatalf("first wait = %v, want 250ms", waits[0])
	}
	clock.advance()
	loopWaitCalls(t, calls, 2, what)
}

func loopBaseDeps(st *statusStore, clock *loopClock) loopDeps {
	return loopDeps{
		register:   runRegistration,
		first:      &localpb.RegisterRequest{InboxSocketPath: "/s", ClaudeConfigDir: "/c"},
		st:         st,
		onComplete: func(context.Context, localpb.LocalClient, string, bool) {},
		after:      clock.after,
		log:        loopTestLogger(),
	}
}

func loopStart(t *testing.T, deps loopDeps) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runLoop(ctx, deps)
	}()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(loopWaitLimit):
				t.Errorf("runLoop did not return within %v of cancelling its context", loopWaitLimit)
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

// TestRunLoop exercises the background connection loop against a fake Local
// service.
func TestRunLoop(t *testing.T) {
	t.Run("user reconnects to the same Broker and registers again", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		srv := fakelocal.Start(t, path, fakelocal.Handlers{})
		completed := make(chan string, 8)

		st := &statusStore{}
		clock := newLoopClock()
		deps := loopBaseDeps(st, clock)
		deps.connector = loopConnectorAt(path, localclient.KindUser)
		deps.onComplete = func(_ context.Context, _ localpb.LocalClient, agentID string, _ bool) {
			completed <- agentID
		}
		stop := loopStart(t, deps)

		first := loopNextRegister(t, srv)
		if got := first.First.GetInboxSocketPath(); got != "/s" {
			t.Fatalf("first frame inbox_socket_path = %q, want %q", got, "/s")
		}
		if err := first.Complete("id1", "me@h", false); err != nil {
			t.Fatalf("sending registration_complete: %v", err)
		}
		if got := loopAwaitString(t, completed, "the first completion"); got != "id1" {
			t.Fatalf("onComplete agent ID = %q, want id1", got)
		}

		srv.Stop()

		replacement := fakelocal.Start(t, path, fakelocal.Handlers{})
		clock.autoAdvance()

		second := loopNextRegister(t, replacement)
		if waits := clock.durations(); len(waits) == 0 || waits[0] != 250*time.Millisecond {
			t.Fatalf("reconnect waits before the second Register = %v, want the first one to be 250ms", waits)
		}
		if got, want := second.First.GetInboxSocketPath(), first.First.GetInboxSocketPath(); got != want {
			t.Errorf("second first frame inbox_socket_path = %q, want %q", got, want)
		}
		if got, want := second.First.GetClaudeConfigDir(), first.First.GetClaudeConfigDir(); got != want {
			t.Errorf("second first frame claude_config_dir = %q, want %q", got, want)
		}
		if err := second.Complete("id1", "me@h", false); err != nil {
			t.Fatalf("sending the second registration_complete: %v", err)
		}
		if got := loopAwaitString(t, completed, "the second completion"); got != "id1" {
			t.Fatalf("second onComplete agent ID = %q, want id1", got)
		}
		stop()
	})

	t.Run("a reconnect retries after a transient dial failure", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		srv := fakelocal.Start(t, path, fakelocal.Handlers{})
		completed := make(chan string, 8)
		real := loopConnectorAt(path, localclient.KindUser)
		var connects atomic.Int32

		st := &statusStore{}
		clock := newLoopClock()
		deps := loopBaseDeps(st, clock)
		deps.connector = &loopFakeConnector{
			connect: func(ctx context.Context) (*localclient.Conn, error) {
				if connects.Add(1) == 2 {
					return nil, &localclient.Unavailable{
						Phase:  localclient.PhaseUnavailable,
						Detail: unavailableText("transient dial failure"),
					}
				}
				return real.Connect(ctx)
			},
			lost: real.Lost,
			wait: real.WaitMismatchEnd,
		}
		deps.onComplete = func(_ context.Context, _ localpb.LocalClient, agentID string, _ bool) {
			completed <- agentID
		}
		stop := loopStart(t, deps)

		first := loopNextRegister(t, srv)
		if err := first.Complete("id1", "me@h", false); err != nil {
			t.Fatalf("sending registration_complete: %v", err)
		}
		if got := loopAwaitString(t, completed, "the first completion"); got != "id1" {
			t.Fatalf("onComplete agent ID = %q, want id1", got)
		}

		srv.Stop()
		replacement := fakelocal.Start(t, path, fakelocal.Handlers{})
		clock.autoAdvance()

		second := loopNextRegister(t, replacement)
		if waits := clock.durations(); len(waits) < 2 ||
			waits[0] != 250*time.Millisecond || waits[1] != 500*time.Millisecond {
			t.Fatalf("waits before the second Register = %v, want 250ms then 500ms", waits)
		}
		if err := second.Complete("id2", "me@h", false); err != nil {
			t.Fatalf("sending the second registration_complete: %v", err)
		}
		stop()
	})

	t.Run("a system Broker whose registration stream ends without an error is reported as running", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		fakelocal.Start(t, path, fakelocal.Handlers{})

		st := &statusStore{}
		clock := newLoopClock()
		deps := loopBaseDeps(st, clock)
		deps.connector = loopConnectorAt(path, localclient.KindSystem)
		deps.register = func(context.Context, localpb.LocalClient, *localpb.RegisterRequest,
			*statusStore, completeFunc, *slog.Logger) error {
			return errors.New("the Register stream ended")
		}
		loopStart(t, deps)

		snapshot := loopWaitStatus(t, st, "PhaseUnavailable", func(s Status) bool {
			return s.Phase == PhaseUnavailable
		})
		want := "the system Broker is running but is not answering: " + loopLostText +
			"; this session retries in the background, and if this persists, ask the administrator to check it."
		if snapshot.Detail != want {
			t.Fatalf("Detail = %q, want %q", snapshot.Detail, want)
		}
		h := &handlers{st: st}
		_, err := h.preflight("list_agents", callGeneric, false)
		if err == nil {
			t.Fatal("preflight returned nil for an answering system Broker")
		}
		wantErr := "list_agents failed: " + want + " (code: internal)"
		if got := err.Error(); got != wantErr {
			t.Fatalf("error = %q, want %q", got, wantErr)
		}
		if strings.Contains(err.Error(), "ask the administrator to start it") {
			t.Fatalf("error = %q, want no advice to start a running Broker", err)
		}
		if waits := loopWaitCount(t, clock, 1); waits[0] != 250*time.Millisecond {
			t.Fatalf("first retry wait = %v, want 250ms", waits[0])
		}
	})

	t.Run("a registration refused by the Broker passes its sentence to the model", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		fakelocal.Start(t, path, fakelocal.Handlers{})
		const brokerText = "cannot register: account alice already has 1 open registrations"

		st := &statusStore{}
		clock := newLoopClock()
		deps := loopBaseDeps(st, clock)
		deps.connector = loopConnectorAt(path, localclient.KindSystem)
		deps.register = func(context.Context, localpb.LocalClient, *localpb.RegisterRequest,
			*statusStore, completeFunc, *slog.Logger) error {
			return fakelocal.ErrorStatus(codes.ResourceExhausted, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
				Message: brokerText,
			})
		}
		loopStart(t, deps)

		status := loopWaitStatus(t, st, "PhaseBrokerRejected", func(s Status) bool {
			return s.Phase == PhaseBrokerRejected
		})
		if status.RejectCode != localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED {
			t.Fatalf("RejectCode = %v, want QUOTA_EXCEEDED", status.RejectCode)
		}
		h := &handlers{st: st}
		_, err := h.preflight("list_agents", callGeneric, false)
		if err == nil {
			t.Fatal("preflight returned nil for a refused registration")
		}
		want := "list_agents failed: " + brokerText + " (code: quota_exceeded)"
		if got := err.Error(); got != want {
			t.Fatalf("error = %q, want %q", got, want)
		}
		if strings.Contains(err.Error(), "ask the administrator to start it") {
			t.Fatalf("error = %q, want no advice to start a running Broker", err)
		}
	})

	t.Run("version mismatch waits for the Broker instead of polling", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		var brokerVersion atomic.Uint32
		brokerVersion.Store(2)
		handlers := fakelocal.Handlers{
			Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
				return &localpb.HelloResponse{ProtocolVersion: brokerVersion.Load()}, nil
			},
		}
		srv := fakelocal.Start(t, path, handlers)

		st := &statusStore{}
		clock := newLoopClock()
		deps := loopBaseDeps(st, clock)
		deps.connector = loopConnectorAt(path, localclient.KindUser)
		stop := loopStart(t, deps)

		status := loopWaitStatus(t, st, "PhaseVersionMismatch", func(s Status) bool {
			return s.Phase == PhaseVersionMismatch
		})
		if !strings.Contains(status.Remedy, "restart the Broker") {
			t.Fatalf("Remedy = %q, want it to say restart the Broker", status.Remedy)
		}
		if !strings.Contains(status.Remedy, "peers service install") || !strings.Contains(status.Remedy, "peers service run") {
			t.Fatalf("Remedy = %q, want it to name both ways to start a Broker", status.Remedy)
		}
		if !strings.HasPrefix(status.Detail, "the running Broker speaks local protocol version 2") {
			t.Fatalf("Detail = %q, want both versions", status.Detail)
		}

		if waits := clock.durations(); len(waits) != 0 {
			t.Fatalf("waits during the version mismatch = %v, want none", waits)
		}
		if got := loopCountCalls(srv, "Hello"); got != 1 {
			t.Fatalf("Hello calls at the version mismatch = %d, want 1 (no polling)", got)
		}
		if got := loopCountCalls(srv, "Register"); got != 0 {
			t.Fatalf("Register streams at the version mismatch = %d, want 0", got)
		}

		brokerVersion.Store(1)
		srv.Stop()
		srv = fakelocal.Start(t, path, handlers)

		clock.autoAdvance()

		conn := loopNextRegister(t, srv)
		if waits := clock.durations(); len(waits) == 0 || waits[0] != 250*time.Millisecond {
			t.Fatalf("reconnect waits before the Register = %v, want the first one to be 250ms", waits)
		}
		if err := conn.Complete("id1", "me@h", false); err != nil {
			t.Fatalf("sending registration_complete: %v", err)
		}
		if got := loopCountCalls(srv, "Hello"); got != 1 {
			t.Fatalf("Hello calls on the replacement listener = %d, want 1", got)
		}
		if got := loopCountCalls(srv, "Register"); got != 1 {
			t.Fatalf("Register streams = %d after the second registration, want 1 (the post-mismatch attempt only)", got)
		}
		stop()
	})

	t.Run("a Hello failure on a user Broker waits before retrying", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		srv := fakelocal.Start(t, path, fakelocal.Handlers{
			Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
				return nil, errors.New("the Broker is shutting down")
			},
		})

		st := &statusStore{}
		clock := newLoopClock()
		deps := loopBaseDeps(st, clock)
		deps.connector = loopConnectorAt(path, localclient.KindUser)
		loopStart(t, deps)

		loopRetryPaused(t, func() int { return loopCountCalls(srv, "Hello") }, "Hello", clock)
		if got := st.Get().Phase; got != PhaseUnavailable {
			t.Fatalf("Phase while Hello keeps failing = %v, want PhaseUnavailable", got)
		}
	})

	t.Run("a Register failure right after Hello waits before retrying", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		fakelocal.Start(t, path, fakelocal.Handlers{})
		var registers atomic.Int32

		st := &statusStore{}
		clock := newLoopClock()
		deps := loopBaseDeps(st, clock)
		deps.connector = loopConnectorAt(path, localclient.KindUser)
		deps.register = func(context.Context, localpb.LocalClient, *localpb.RegisterRequest,
			*statusStore, completeFunc, *slog.Logger) error {
			registers.Add(1)
			return errors.New("the Register stream was rejected at once")
		}
		loopStart(t, deps)

		loopRetryPaused(t, func() int { return int(registers.Load()) }, "Register", clock)
	})

	t.Run("a version mismatch retries after the kept connection ends", func(t *testing.T) {
		var connects atomic.Int32

		st := &statusStore{}
		clock := newLoopClock()
		deps := loopBaseDeps(st, clock)
		deps.connector = &loopFakeConnector{
			connect: func(context.Context) (*localclient.Conn, error) {
				connects.Add(1)
				return nil, &localclient.Unavailable{
					Phase:  localclient.PhaseVersionMismatch,
					Detail: "the running Broker speaks local protocol version 2; this MCP server speaks version 1",
					Remedy: "restart the Broker of this account with the same peers version as this MCP server; this session reconnects by itself",
				}
			},
			wait: func(context.Context) {},
		}
		loopStart(t, deps)

		loopRetryPaused(t, func() int { return int(connects.Load()) }, "Connect", clock)
	})

	t.Run("a panic in one iteration does not end the loop", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		srv := fakelocal.Start(t, path, fakelocal.Handlers{})
		real := loopConnectorAt(path, localclient.KindUser)
		var connects atomic.Int32

		st := &statusStore{}
		clock := newLoopClock()
		deps := loopBaseDeps(st, clock)
		deps.connector = &loopFakeConnector{
			connect: func(ctx context.Context) (*localclient.Conn, error) {
				if connects.Add(1) == 1 {
					panic("boom")
				}
				return real.Connect(ctx)
			},
			lost: real.Lost,
			wait: real.WaitMismatchEnd,
		}
		loopStart(t, deps)

		clock.autoAdvance()

		conn := loopNextRegister(t, srv)
		if waits := clock.durations(); len(waits) == 0 || waits[0] != 250*time.Millisecond {
			t.Fatalf("waits after the panic = %v, want the first one to be 250ms", waits)
		}
		if err := conn.Complete("id1", "me@h", false); err != nil {
			t.Fatalf("sending registration_complete: %v", err)
		}
	})

	t.Run("cancelling the context closes the Register stream and returns", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		srv := fakelocal.Start(t, path, fakelocal.Handlers{})

		st := &statusStore{}
		clock := newLoopClock()
		deps := loopBaseDeps(st, clock)
		deps.connector = loopConnectorAt(path, localclient.KindUser)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan struct{})
		go func() {
			defer close(done)
			runLoop(ctx, deps)
		}()

		conn := loopNextRegister(t, srv)
		if err := conn.Complete("id1", "me@h", false); err != nil {
			t.Fatalf("sending registration_complete: %v", err)
		}
		loopWaitStatus(t, st, "the registered agent", func(s Status) bool { return s.AgentID == "id1" })

		cancel()
		select {
		case <-done:
		case <-time.After(loopWaitLimit):
			t.Fatalf("runLoop did not return within %v of cancelling its context", loopWaitLimit)
		}
		select {
		case <-conn.Done():
		case <-time.After(loopWaitLimit):
			t.Fatal("the Register stream stayed open after the context was cancelled")
		}
	})

	t.Run("the connection backoff doubles up to 5s", func(t *testing.T) {
		path := fakelocal.SocketPath(t)

		st := &statusStore{}
		clock := newLoopClock()
		deps := loopBaseDeps(st, clock)
		deps.connector = loopConnectorAt(path, localclient.KindUser)
		loopStart(t, deps)

		want := []time.Duration{
			250 * time.Millisecond,
			500 * time.Millisecond,
			time.Second,
			2 * time.Second,
			4 * time.Second,
			5 * time.Second,
			5 * time.Second,
		}
		for i, w := range want {
			waits := loopWaitCount(t, clock, i+1)
			if waits[i] != w {
				t.Fatalf("wait %d = %v, want %v", i+1, waits[i], w)
			}
			if i < len(want)-1 {
				clock.advance()
			}
		}
	})
}

// TestLoopStatusForUnavailablePhase checks that each phase of a
// localclient.Unavailable becomes the status and the tool-error text preflight
// builds for it.
func TestLoopStatusForUnavailablePhase(t *testing.T) {
	noBroker := localclient.ErrNoBroker.Error()
	mismatchDetail := "the running Broker speaks local protocol version 2; this MCP server speaks version 1"
	remedy := "restart the Broker of this account with the same peers version as this MCP server; this session reconnects by itself"
	refused := "the Broker is running but refused this connection; this account or the whole host may have reached its connection limit, so retry shortly."

	cases := []struct {
		name        string
		unavailable *localclient.Unavailable
		wantPhase   Phase
		wantCode    localpb.ErrorCode
		wantText    string
	}{
		{
			name:        "no Broker",
			unavailable: &localclient.Unavailable{Phase: localclient.PhaseNoBroker, Detail: noBroker},
			wantPhase:   PhaseNoBroker,
			wantCode:    localpb.ErrorCode_ERROR_CODE_UNSPECIFIED,
			wantText:    "list_agents failed: " + noBroker + " (code: internal)",
		},
		{
			name:        "unavailable",
			unavailable: &localclient.Unavailable{Phase: localclient.PhaseUnavailable, Detail: unavailableText("boom")},
			wantPhase:   PhaseUnavailable,
			wantCode:    localpb.ErrorCode_ERROR_CODE_UNSPECIFIED,
			wantText:    "list_agents failed: " + unavailableText("boom") + " (code: internal)",
		},
		{
			name:        "rejected",
			unavailable: &localclient.Unavailable{Phase: localclient.PhaseRejected, Detail: refused},
			wantPhase:   PhaseBrokerRejected,
			wantCode:    localpb.ErrorCode_ERROR_CODE_INTERNAL,
			wantText:    "list_agents failed: " + refused + " (code: internal)",
		},
		{
			name: "version mismatch",
			unavailable: &localclient.Unavailable{
				Phase: localclient.PhaseVersionMismatch, Detail: mismatchDetail, Remedy: remedy,
			},
			wantPhase: PhaseVersionMismatch,
			wantCode:  localpb.ErrorCode_ERROR_CODE_UNSPECIFIED,
			wantText:  "list_agents failed: " + mismatchDetail + ". To fix it, " + remedy + " (code: version_mismatch)",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := &statusStore{}
			clock := newLoopClock()
			deps := loopBaseDeps(st, clock)
			u := tc.unavailable
			deps.connector = &loopFakeConnector{
				connect: func(context.Context) (*localclient.Conn, error) { return nil, u },
				wait:    func(context.Context) {},
			}
			stop := loopStart(t, deps)

			status := loopWaitStatus(t, st, tc.name, func(s Status) bool { return s.Phase == tc.wantPhase })
			if status.Detail != u.Detail || status.Remedy != u.Remedy {
				t.Fatalf("status = %+v, want Detail %q and Remedy %q", status, u.Detail, u.Remedy)
			}
			if status.RejectCode != tc.wantCode {
				t.Fatalf("RejectCode = %v, want %v", status.RejectCode, tc.wantCode)
			}
			h := &handlers{st: st}
			_, err := h.preflight("list_agents", callGeneric, false)
			if err == nil {
				t.Fatal("preflight returned nil")
			}
			if got := err.Error(); got != tc.wantText {
				t.Fatalf("error = %q, want %q", got, tc.wantText)
			}
			stop()
		})
	}
}
