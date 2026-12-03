package mcpserver

import (
	"context"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/localclient"
)

// TestLoopOnceStopsWhenContextEndsDuringConnect stops without recording a
// status when the context ends before a connection is made.
func TestLoopOnceStopsWhenContextEndsDuringConnect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	st := &statusStore{}
	connected := false
	d := loopDeps{
		connector: &loopFakeConnector{
			connect: func(context.Context) (*localclient.Conn, error) {
				connected = true
				return nil, ctx.Err()
			},
		},
		st: st,
	}
	if stop := loopOnce(ctx, d, &loopConnBackoff{}); !stop {
		t.Fatal("loopOnce = false, want it to stop with the context")
	}
	if !connected {
		t.Fatal("loopOnce never reached Connect")
	}
	if got := st.Get(); got.Phase != PhaseStarting || got.Detail != "" {
		t.Fatalf("status = %+v, want the starting state unchanged", got)
	}
}

// TestLoopOnceStopsWhenContextEndsBeforeConnect stops without recording a
// status when the context ends as the connection is attempted.
func TestLoopOnceStopsWhenContextEndsBeforeConnect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	st := &statusStore{}
	d := loopDeps{
		connector: &loopFakeConnector{
			connect: func(context.Context) (*localclient.Conn, error) {
				cancel()
				return nil, ctx.Err()
			},
		},
		st: st,
	}
	if stop := loopOnce(ctx, d, &loopConnBackoff{}); !stop {
		t.Fatal("loopOnce = false, want it to stop with the context")
	}
	if got := st.Get(); got.Phase != PhaseStarting || got.Detail != "" {
		t.Fatalf("status = %+v, want the starting state unchanged", got)
	}
}

// TestLoopOnceStopsWhenConnectFailsAndContextEnds records the failure's phase
// and detail and stops when the context ends.
func TestLoopOnceStopsWhenConnectFailsAndContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	st := &statusStore{}
	d := loopDeps{
		connector: &loopFakeConnector{
			connect: func(context.Context) (*localclient.Conn, error) {
				cancel()
				return nil, &localclient.Unavailable{
					Phase:  localclient.PhaseUnavailable,
					Detail: unavailableText("dial failed"),
				}
			},
		},
		st: st,
	}
	if stop := loopOnce(ctx, d, &loopConnBackoff{}); !stop {
		t.Fatal("loopOnce = false, want it to stop with the context")
	}
	got := st.Get()
	if got.Phase != PhaseUnavailable {
		t.Fatalf("status phase = %v, want PhaseUnavailable", got.Phase)
	}
	if want := unavailableText("dial failed"); got.Detail != want {
		t.Fatalf("status detail = %q, want %q", got.Detail, want)
	}
}

// TestLoopWaitDefaultsToTimeAfter checks that a nil after function waits the
// full duration on the real timer before reporting completion.
func TestLoopWaitDefaultsToTimeAfter(t *testing.T) {
	const d = 20 * time.Millisecond
	start := time.Now()
	if ok := loopWait(context.Background(), nil, d); !ok {
		t.Fatal("loopWait = false, want true after the wait")
	}
	if elapsed := time.Since(start); elapsed < d {
		t.Fatalf("loopWait returned after %v, want at least the %v it was asked to wait", elapsed, d)
	}
}
