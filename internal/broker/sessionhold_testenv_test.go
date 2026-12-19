//go:build peers_testenv

package broker

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"
)

// runHold starts holdSessionMemory in a goroutine and returns a channel closed
// when it returns.
func runHold(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		holdSessionMemory(ctx)
		close(done)
	}()
	return done
}

// TestHoldSessionMemoryWaitsUntilFileRemoved checks that a named existing file
// holds the call until the file is removed.
func TestHoldSessionMemoryWaitsUntilFileRemoved(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hold")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("write hold file: %v", err)
	}
	t.Setenv(testHoldSessionMemoryEnv, path)

	done := runHold(context.Background())
	select {
	case <-done:
		t.Fatal("holdSessionMemory returned while its file existed")
	case <-time.After(50 * time.Millisecond):
	}

	if err := os.Remove(path); err != nil {
		t.Fatalf("remove hold file: %v", err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("holdSessionMemory did not return after its file was removed")
	}
}

// TestHoldSessionMemoryReturnsAtOnce checks that an unset variable, a missing
// path and a directory path do not hold.
func TestHoldSessionMemoryReturnsAtOnce(t *testing.T) {
	t.Run("unset", func(t *testing.T) {
		t.Setenv(testHoldSessionMemoryEnv, "")
		waitHoldReturns(t, context.Background(), "unset variable")
	})

	t.Run("missing path", func(t *testing.T) {
		t.Setenv(testHoldSessionMemoryEnv, filepath.Join(t.TempDir(), "missing"))
		waitHoldReturns(t, context.Background(), "missing path")
	})

	t.Run("directory path", func(t *testing.T) {
		t.Setenv(testHoldSessionMemoryEnv, t.TempDir())
		waitHoldReturns(t, context.Background(), "directory path")
	})

	t.Run("missing path then existing file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "hold")
		t.Setenv(testHoldSessionMemoryEnv, path)
		waitHoldReturns(t, context.Background(), "missing path at first call")

		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatalf("write hold file: %v", err)
		}
		done := runHold(context.Background())
		select {
		case <-done:
			t.Fatal("a later call did not read the variable again and hold on the created file")
		case <-time.After(50 * time.Millisecond):
		}
		if err := os.Remove(path); err != nil {
			t.Fatalf("remove hold file: %v", err)
		}
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("holdSessionMemory did not return after its file was removed")
		}
	})
}

// TestHoldSessionMemoryReturnsWhenContextEnds checks that a held call returns
// when its context is cancelled while the file still exists.
func TestHoldSessionMemoryReturnsWhenContextEnds(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hold")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("write hold file: %v", err)
	}
	t.Setenv(testHoldSessionMemoryEnv, path)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runHold(ctx)
	select {
	case <-done:
		t.Fatal("holdSessionMemory returned before its context ended")
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("holdSessionMemory did not return after its context ended")
	}
}

// waitHoldReturns checks that a hold call that should not wait returns
// promptly.
func waitHoldReturns(t *testing.T, ctx context.Context, what string) {
	t.Helper()
	done := runHold(ctx)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("holdSessionMemory blocked for %s", what)
	}
}

// cancelHoldAgentStream is a Local_RegisterAgentServer whose first Recv returns
// one registration frame and whose later Recv blocks until the context ends.
type cancelHoldAgentStream struct {
	grpc.ServerStream

	ctx       context.Context
	first     *localpb.AgentUp
	firstRead chan struct{}
}

func (s *cancelHoldAgentStream) Context() context.Context { return s.ctx }

func (s *cancelHoldAgentStream) Recv() (*localpb.AgentUp, error) {
	if s.first != nil {
		first := s.first
		s.first = nil
		close(s.firstRead)
		return first, nil
	}
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

func (s *cancelHoldAgentStream) Send(*localpb.AgentDown) error { return nil }

// TestRegisterAgentCancelledHeldRegistrationInsertsNoMemory checks that a held
// registration whose stream context ends neither attaches nor inserts memory.
func TestRegisterAgentCancelledHeldRegistrationInsertsNoMemory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hold")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("write hold file: %v", err)
	}
	t.Setenv(testHoldSessionMemoryEnv, path)
	tb := newTestBroker(t)
	t.Cleanup(func() { _ = os.Remove(path) })

	base, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ctx := peer.NewContext(base, &peer.Peer{
		AuthInfo: &callerAuthInfo{caller: Caller{UID: uint32(os.Geteuid()), Username: "alice"}},
	})
	stream := &cancelHoldAgentStream{
		ctx:       ctx,
		firstRead: make(chan struct{}),
		first: &localpb.AgentUp{Event: &localpb.AgentUp_Registration{
			Registration: &localpb.Registration{
				Name: "held", StableId: "hold-cancel",
				Session: &localpb.SessionReport{
					Pid: 10, StartedAtMs: 100, SessionId: "S1",
					Memory: &localpb.SessionValue{SessionId: "M", Name: "held"},
				},
			},
		}},
	}
	handlerErr := make(chan error, 1)
	go func() { handlerErr <- tb.b.RegisterAgent(stream) }()
	select {
	case <-stream.firstRead:
	case <-time.After(eventTimeout):
		t.Fatal("RegisterAgent did not read the registration frame")
	}
	cancel()
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove hold file: %v", err)
	}
	select {
	case err := <-handlerErr:
		if err == nil {
			t.Fatal("RegisterAgent returned nil after its context ended")
		}
	case <-time.After(eventTimeout):
		t.Fatal("RegisterAgent did not return after its context ended")
	}

	tb.b.mu.Lock()
	_, present := tb.b.sessions.byKey[sessionTableKey{
		uid: uint32(os.Geteuid()), key: testSessionKey(10, 100, "M"),
	}]
	tableLen := len(tb.b.sessions.byKey)
	tb.b.mu.Unlock()
	if present || tableLen != 0 {
		t.Fatalf("cancelled held registration inserted session state: memory present %v, entries %d", present, tableLen)
	}
	if n := tb.lockedAgentCount(); n != 0 {
		t.Fatalf("agent count after the cancelled held registration = %d, want 0", n)
	}
}

// TestRegisterAgentHoldsSessionMemoryRegistration checks that a registration
// carrying a session memory waits before attaching while its file exists, and
// that a registration without a memory completes meanwhile.
func TestRegisterAgentHoldsSessionMemoryRegistration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hold")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("write hold file: %v", err)
	}
	t.Setenv(testHoldSessionMemoryEnv, path)
	tb := newTestBroker(t)
	t.Cleanup(func() { _ = os.Remove(path) })

	uid := uint32(os.Geteuid())
	heldID, _, err := checkStatement(uid, "held", "hold-mem-reg", "")
	if err != nil {
		t.Fatalf("checkStatement: %v", err)
	}
	held := startAgentRegistration(t, tb.client, &localpb.Registration{
		Name: "held", StableId: "hold-mem-reg",
		Session: &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S1",
			Memory: &localpb.SessionValue{SessionId: "S1", Name: "held"},
		},
	})
	memoryless := startAgentRegistration(t, tb.client, &localpb.Registration{
		Name: "memoryless", StableId: "hold-less-reg",
		Session: testSessionReport(20, 200, "S2"),
	})
	memoryless.complete(eventTimeout)

	held.expectNoEvent(150 * time.Millisecond)
	tb.b.mu.Lock()
	_, present := tb.b.agents[heldID]
	count := len(tb.b.agents)
	tb.b.mu.Unlock()
	if present {
		t.Fatalf("agent %s attached while its registration was held", heldID)
	}
	if count != 1 {
		t.Fatalf("agent count while held = %d, want only the memory-less agent", count)
	}

	if err := os.Remove(path); err != nil {
		t.Fatalf("remove hold file: %v", err)
	}
	complete := held.complete(eventTimeout)
	if got := complete.GetAgentId(); got != string(heldID) {
		t.Fatalf("held agent_id = %q, want %q", got, heldID)
	}
	waitForReg(t, "the held registration to attach", func() bool {
		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		return len(tb.b.agents) == 2 && tb.b.agents[heldID] != nil
	})
}
