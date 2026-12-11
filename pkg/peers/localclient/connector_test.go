package localclient

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/status"
)

const connectorWaitLimit = eventTimeout

func connectorAt(path string, kind Kind) *Connector {
	return NewConnectorWith(ConnectorOptions{Target: &Target{Path: path, Kind: kind}})
}

func closeConn(t *testing.T, conn *Conn) {
	t.Helper()
	if conn != nil && conn.CC != nil {
		_ = conn.CC.Close()
	}
}

func closeMismatch(t *testing.T, c *Connector) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_ = c.WaitMismatchEnd(ctx)
}

func wantUnavailable(t *testing.T, err error, phase Phase, detail, remedy string) {
	t.Helper()
	var u *Unavailable
	if !errors.As(err, &u) {
		t.Fatalf("error = %v, want an *Unavailable", err)
	}
	if u.Phase != phase || u.Detail != detail || u.Remedy != remedy {
		t.Fatalf("Unavailable = %+v, want phase %v, detail %q, remedy %q", u, phase, detail, remedy)
	}
}

// TestConnectorConnect checks that a compatible Hello yields a connection that
// names its target and broker version.
func TestConnectorConnect(t *testing.T) {
	path := peerstest.SocketPath(t)
	srv := peerstest.Start(t, path, peerstest.Handlers{})
	c := connectorAt(path, KindUser)
	c.find = func(context.Context) (Target, error) {
		t.Fatal("Connect selected a Broker although a target was given")
		return Target{}, nil
	}

	conn, err := c.Connect(context.Background())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer closeConn(t, conn)
	if conn.Target != (Target{Path: path, Kind: KindUser}) {
		t.Fatalf("Conn.Target = %+v, want the selected target", conn.Target)
	}
	if conn.Client == nil || conn.CC == nil {
		t.Fatalf("Conn = %+v, want a client and a connection", conn)
	}
	if !conn.Hello.Compatible || conn.Hello.BrokerVersion != localpb.ProtocolVersion {
		t.Fatalf("Conn.Hello = %+v, want a compatible version", conn.Hello)
	}
	if got := srv.Calls(); len(got) != 1 || got[0].Method != "Hello" {
		t.Fatalf("calls = %+v, want one Hello", got)
	}
}

// TestConnectorHelloKeepsItsBound checks that the Connector bounds its own Hello
// at helloTimeout whatever the caller's context.
func TestConnectorHelloKeepsItsBound(t *testing.T) {
	left := make(chan time.Duration, 1)
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		Hello: func(ctx context.Context, _ *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			d, ok := ctx.Deadline()
			if !ok {
				left <- -1
				return &localpb.HelloResponse{ProtocolVersion: localpb.ProtocolVersion}, nil
			}
			left <- time.Until(d)
			return &localpb.HelloResponse{ProtocolVersion: localpb.ProtocolVersion}, nil
		},
	})
	conn, err := connectorAt(path, KindUser).Connect(context.Background())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer closeConn(t, conn)
	select {
	case remaining := <-left:
		if remaining <= 0 || remaining > helloTimeout {
			t.Fatalf("the Broker saw %s left, want at most %s", remaining, helloTimeout)
		}
	case <-time.After(eventTimeout):
		t.Fatal("Connect never reached the fake Broker")
	}
}

// TestConnectorProtocolVersion checks that ConnectorOptions.ProtocolVersion is
// sent in Hello and named in a version mismatch.
func TestConnectorProtocolVersion(t *testing.T) {
	t.Run("sent in Hello", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		srv := peerstest.Start(t, path, peerstest.Handlers{
			Hello: func(_ context.Context, req *localpb.HelloRequest) (*localpb.HelloResponse, error) {
				return &localpb.HelloResponse{ProtocolVersion: req.GetProtocolVersion()}, nil
			},
		})
		c := NewConnectorWith(ConnectorOptions{Target: &Target{Path: path, Kind: KindUser}, ProtocolVersion: 7})
		conn, err := c.Connect(context.Background())
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		defer closeConn(t, conn)
		calls := srv.Calls()
		if len(calls) != 1 {
			t.Fatalf("calls = %+v, want one Hello", calls)
		}
		req, ok := calls[0].Request.(*localpb.HelloRequest)
		if !ok || req.GetProtocolVersion() != 7 {
			t.Fatalf("Hello request = %+v, want protocol version 7", calls[0].Request)
		}
	})

	t.Run("zero means the package version", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		srv := peerstest.Start(t, path, peerstest.Handlers{
			Hello: func(_ context.Context, req *localpb.HelloRequest) (*localpb.HelloResponse, error) {
				return &localpb.HelloResponse{ProtocolVersion: req.GetProtocolVersion()}, nil
			},
		})
		c := connectorAt(path, KindUser)
		conn, err := c.Connect(context.Background())
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		defer closeConn(t, conn)
		calls := srv.Calls()
		if len(calls) != 1 {
			t.Fatalf("calls = %+v, want one Hello", calls)
		}
		req, ok := calls[0].Request.(*localpb.HelloRequest)
		if !ok || req.GetProtocolVersion() != localpb.ProtocolVersion {
			t.Fatalf("Hello request = %+v, want protocol version %d", calls[0].Request, localpb.ProtocolVersion)
		}
	})

	t.Run("named in the mismatch detail", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		peerstest.Start(t, path, peerstest.Handlers{
			Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
				return &localpb.HelloResponse{ProtocolVersion: 2}, nil
			},
		})
		c := NewConnectorWith(ConnectorOptions{Target: &Target{Path: path, Kind: KindUser}, ProtocolVersion: 7})
		t.Cleanup(func() { closeMismatch(t, c) })
		_, err := c.Connect(context.Background())
		wantUnavailable(t, err, PhaseVersionMismatch,
			"the running Broker speaks local protocol version 2; this MCP server speaks version 7",
			loopRemedyUser)
	})
}

// TestConnectorSelectionFailures checks how a failed Find is classified.
func TestConnectorSelectionFailures(t *testing.T) {
	const (
		path = "/run/peers/broker.sock"
		uid  = 4242
	)
	cases := []struct {
		name   string
		err    error
		phase  Phase
		detail string
	}{
		{
			name:   "no Broker",
			err:    ErrNoBroker,
			phase:  PhaseNoBroker,
			detail: ErrNoBroker.Error(),
		},
		{
			name:   "user peer mismatch",
			err:    peerMismatchError(path, KindUser, uid),
			phase:  PhaseUnavailable,
			detail: peerMismatchError(path, KindUser, uid).Error(),
		},
		{
			name:   "system peer mismatch names how to start a Broker",
			err:    peerMismatchError(path, KindSystem, uid),
			phase:  PhaseUnavailable,
			detail: peerMismatchError(path, KindSystem, uid).Error() + "; " + textNoBroker,
		},
		{
			name:   "another selection error",
			err:    errors.New("selection broke"),
			phase:  PhaseUnavailable,
			detail: unavailableText("selection broke"),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := NewConnector()
			c.find = func(context.Context) (Target, error) { return Target{}, tc.err }
			if _, err := c.Connect(context.Background()); err != nil {
				wantUnavailable(t, err, tc.phase, tc.detail, "")
			} else {
				t.Fatal("Connect succeeded, want a selection failure")
			}
		})
	}
}

// TestConnectorSelectionRetries checks that a failed selection is tried again on
// the next Connect and that a target stays fixed once selected.
func TestConnectorSelectionRetries(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{})
	var calls atomic.Int32
	c := NewConnector()
	c.find = func(context.Context) (Target, error) {
		if calls.Add(1) == 1 {
			return Target{}, ErrNoBroker
		}
		return Target{Path: path, Kind: KindUser}, nil
	}

	if _, err := c.Connect(context.Background()); err == nil {
		t.Fatal("first Connect succeeded, want ErrNoBroker")
	} else {
		wantUnavailable(t, err, PhaseNoBroker, ErrNoBroker.Error(), "")
	}
	conn, err := c.Connect(context.Background())
	if err != nil {
		t.Fatalf("second Connect: %v", err)
	}
	defer closeConn(t, conn)
	if got := calls.Load(); got != 2 {
		t.Fatalf("selection ran %d times, want 2", got)
	}
}

// TestConnectorKeepsSelectedTarget checks that reconnects dial the selected
// target for a user and a system Broker without selecting again.
func TestConnectorKeepsSelectedTarget(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind Kind
	}{
		{"user", KindUser},
		{"system", KindSystem},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			srv := peerstest.Start(t, path, peerstest.Handlers{})
			var calls atomic.Int32
			c := NewConnector()
			c.find = func(context.Context) (Target, error) {
				calls.Add(1)
				return Target{Path: path, Kind: tc.kind}, nil
			}

			first, err := c.Connect(context.Background())
			if err != nil {
				t.Fatalf("first Connect: %v", err)
			}
			closeConn(t, first)
			srv.Stop()
			peerstest.Start(t, path, peerstest.Handlers{})

			second, err := c.Connect(context.Background())
			if err != nil {
				t.Fatalf("second Connect: %v", err)
			}
			defer closeConn(t, second)
			if got := calls.Load(); got != 1 {
				t.Fatalf("selection ran %d times, want once", got)
			}
			if second.Target != (Target{Path: path, Kind: tc.kind}) {
				t.Fatalf("Conn.Target = %+v, want the first selection", second.Target)
			}
		})
	}
}

// TestConnectorMismatchDoesNotSwitch checks that a version mismatch at the user
// target never moves the Connector to an answering system Broker.
func TestConnectorMismatchDoesNotSwitch(t *testing.T) {
	userPath := peerstest.SocketPath(t)
	systemPath := peerstest.SocketPath(t)
	userSrv := peerstest.Start(t, userPath, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return &localpb.HelloResponse{ProtocolVersion: 2}, nil
		},
	})
	var systemHellos atomic.Int32
	peerstest.Start(t, systemPath, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			systemHellos.Add(1)
			return &localpb.HelloResponse{ProtocolVersion: localpb.ProtocolVersion}, nil
		},
	})

	var calls atomic.Int32
	c := NewConnector()
	c.find = func(context.Context) (Target, error) {
		calls.Add(1)
		return Target{Path: userPath, Kind: KindUser}, nil
	}

	_, err := c.Connect(context.Background())
	if err == nil {
		t.Fatal("Connect succeeded against a mismatched Broker")
	}
	var u *Unavailable
	if !errors.As(err, &u) || u.Phase != PhaseVersionMismatch {
		t.Fatalf("Connect error = %v, want a version mismatch", err)
	}
	if got := systemHellos.Load(); got != 0 {
		t.Fatalf("the system Broker received %d Hello calls after the mismatch", got)
	}

	userSrv.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), connectorWaitLimit)
	defer cancel()
	_ = c.WaitMismatchEnd(ctx)
	peerstest.Start(t, userPath, peerstest.Handlers{})

	conn, err := c.Connect(context.Background())
	if err != nil {
		t.Fatalf("Connect after the mismatch: %v", err)
	}
	defer closeConn(t, conn)
	if conn.Target.Path != userPath || conn.Target.Kind != KindUser {
		t.Fatalf("reconnected target = %+v, want the user Broker", conn.Target)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("selection ran %d times, want once", got)
	}
	if got := systemHellos.Load(); got != 0 {
		t.Fatalf("the system Broker received %d Hello calls, want none", got)
	}
}

// TestConnectorDropsHeldMismatchAfterBrokerRestart checks that a Connect made
// after the held mismatched connection left READY drops it and dials again
// instead of reporting the mismatch until WaitMismatchEnd runs, which a
// Connector without a Connect loop never calls.
func TestConnectorDropsHeldMismatchAfterBrokerRestart(t *testing.T) {
	path := peerstest.SocketPath(t)
	srv := peerstest.Start(t, path, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return &localpb.HelloResponse{ProtocolVersion: 2}, nil
		},
	})
	c := connectorAt(path, KindUser)
	if _, err := c.Connect(context.Background()); err == nil {
		t.Fatal("Connect succeeded against a mismatched Broker")
	}

	c.mu.Lock()
	held := c.mismatchCC
	c.mu.Unlock()
	if held == nil {
		t.Fatal("Connect kept no mismatched connection")
	}

	srv.Stop()
	peerstest.Start(t, path, peerstest.Handlers{})

	deadline := time.Now().Add(connectorWaitLimit)
	for held.GetState() == connectivity.Ready {
		if time.Now().After(deadline) {
			t.Fatal("the held connection stayed READY after the Broker restarted")
		}
		time.Sleep(time.Millisecond)
	}

	ctx, cancel := context.WithTimeout(context.Background(), connectorWaitLimit)
	defer cancel()
	conn, err := c.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect after the Broker restarted with a compatible version = %v, want a connection", err)
	}
	defer closeConn(t, conn)
}

// TestConnectorConnectReturnsHeldMismatchAtOnce checks that a Connect made
// while a mismatched connection is held returns the version-mismatch error at
// once instead of waiting for the connection to leave READY.
func TestConnectorConnectReturnsHeldMismatchAtOnce(t *testing.T) {
	path := peerstest.SocketPath(t)
	srv := peerstest.Start(t, path, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return &localpb.HelloResponse{ProtocolVersion: 2}, nil
		},
	})
	c := connectorAt(path, KindUser)
	t.Cleanup(func() {
		srv.Stop()
		closeMismatch(t, c)
	})

	if _, err := c.Connect(context.Background()); err == nil {
		t.Fatal("Connect succeeded against a mismatched Broker")
	}

	var waited atomic.Int32
	orig := c.waitNotReady
	c.waitNotReady = func(context.Context, *grpc.ClientConn) { waited.Add(1) }
	defer func() { c.waitNotReady = orig }()

	ctx, cancel := context.WithTimeout(context.Background(), connectorWaitLimit)
	defer cancel()
	start := time.Now()
	_, err := c.Connect(ctx)
	elapsed := time.Since(start)

	var u *Unavailable
	if !errors.As(err, &u) || u.Phase != PhaseVersionMismatch {
		t.Fatalf("second Connect error = %v, want the version mismatch", err)
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("second Connect returned after %s, want it at once", elapsed)
	}
	if got := waited.Load(); got != 0 {
		t.Fatalf("Connect waited for the mismatch to end %d times, want 0", got)
	}
	if got := connectorCountCalls(srv, "Hello"); got != 1 {
		t.Fatalf("Hello calls while the mismatch is held = %d, want 1", got)
	}
}

// TestConnectorConnectReturnsHeldMismatchWhileWaitMismatchEndWaits checks that
// a Connect made while WaitMismatchEnd is waiting for the connection to leave
// READY returns the held mismatch at once instead of waiting behind that wait.
func TestConnectorConnectReturnsHeldMismatchWhileWaitMismatchEndWaits(t *testing.T) {
	path := peerstest.SocketPath(t)
	srv := peerstest.Start(t, path, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return &localpb.HelloResponse{ProtocolVersion: 2}, nil
		},
	})
	c := connectorAt(path, KindUser)
	if _, err := c.Connect(context.Background()); err == nil {
		t.Fatal("Connect succeeded against a mismatched Broker")
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	c.waitNotReady = func(context.Context, *grpc.ClientConn) {
		once.Do(func() { close(entered) })
		<-release
	}
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)

	waitDone := make(chan struct{})
	go func() {
		_ = c.WaitMismatchEnd(context.Background())
		close(waitDone)
	}()
	select {
	case <-entered:
	case <-time.After(connectorWaitLimit):
		t.Fatal("WaitMismatchEnd never entered its wait")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	connectFinished := make(chan struct{})
	connectErr := make(chan error, 1)
	start := time.Now()
	go func() {
		_, err := c.Connect(ctx)
		connectErr <- err
		close(connectFinished)
	}()
	t.Cleanup(func() {
		unblock()
		select {
		case <-waitDone:
		case <-time.After(eventTimeout):
		}
		select {
		case <-connectFinished:
		case <-time.After(eventTimeout):
		}
		srv.Stop()
	})

	select {
	case <-connectFinished:
		if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
			t.Fatalf("Connect returned after %s, want within 100ms", elapsed)
		}
		var u *Unavailable
		if err := <-connectErr; !errors.As(err, &u) || u.Phase != PhaseVersionMismatch {
			t.Fatalf("Connect during the mismatch wait = %v, want the version mismatch", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Connect blocked on the held mismatched connection")
	}
}

// TestConnectorConnectEndsWithContextWhileGateHeld checks that a Connect made
// while another Connect is blocked in Hello returns ctx.Err() within 100ms
// instead of waiting for the gate.
func TestConnectorConnectEndsWithContextWhileGateHeld(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{})
	c := connectorAt(path, KindUser)

	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	c.hello = func(context.Context, localpb.LocalClient, uint32) (HelloResult, error) {
		enteredOnce.Do(func() { close(entered) })
		<-release
		return HelloResult{Compatible: true, BrokerVersion: localpb.ProtocolVersion}, nil
	}
	t.Cleanup(unblock)

	type result struct {
		conn *Conn
		err  error
	}
	first := make(chan result, 1)
	go func() {
		conn, err := c.Connect(context.Background())
		first <- result{conn, err}
	}()
	select {
	case <-entered:
	case <-time.After(connectorWaitLimit):
		t.Fatal("the first Connect never entered Hello")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	second := make(chan result, 1)
	go func() {
		conn, err := c.Connect(ctx)
		second <- result{conn, err}
	}()
	select {
	case res := <-second:
		if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
			t.Fatalf("the second Connect returned after %s, want within 100ms", elapsed)
		}
		if !errors.Is(res.err, context.DeadlineExceeded) {
			t.Fatalf("the second Connect error = %v, want context.DeadlineExceeded", res.err)
		}
		if res.conn != nil {
			closeConn(t, res.conn)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the second Connect waited for the gate although its context ended")
	}

	unblock()
	select {
	case res := <-first:
		if res.err != nil {
			t.Fatalf("the first Connect: %v", res.err)
		}
		closeConn(t, res.conn)
	case <-time.After(connectorWaitLimit):
		t.Fatal("the first Connect did not return after Hello was released")
	}
}

// TestConnectorWaitMismatchEnd checks that WaitMismatchEnd returns at once with
// no kept connection and when its context ends.
func TestConnectorWaitMismatchEnd(t *testing.T) {
	t.Run("none kept", func(t *testing.T) {
		c := NewConnector()
		done := make(chan struct{})
		go func() {
			_ = c.WaitMismatchEnd(context.Background())
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(connectorWaitLimit):
			t.Fatal("WaitMismatchEnd blocked although no connection was kept")
		}
	})

	t.Run("context ends", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		srv := peerstest.Start(t, path, peerstest.Handlers{
			Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
				return &localpb.HelloResponse{ProtocolVersion: 2}, nil
			},
		})
		c := connectorAt(path, KindUser)
		t.Cleanup(func() { closeMismatch(t, c) })
		if _, err := c.Connect(context.Background()); err == nil {
			t.Fatal("Connect succeeded against a mismatched Broker")
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		done := make(chan struct{})
		var waitErr error
		go func() {
			waitErr = c.WaitMismatchEnd(ctx)
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(connectorWaitLimit):
			t.Fatal("WaitMismatchEnd ignored its ending context")
		}
		if !errors.Is(waitErr, context.Canceled) {
			t.Fatalf("WaitMismatchEnd error = %v, want context.Canceled", waitErr)
		}

		if _, err := c.Connect(context.Background()); err == nil {
			t.Fatal("Connect succeeded after a mismatch")
		}
		if got := connectorCountCalls(srv, "Hello"); got != 2 {
			t.Fatalf("Hello calls after the kept connection was closed = %d, want 2", got)
		}
	})
}

// TestConnectorCanceledContext checks that an ended context is returned as its
// error rather than as an *Unavailable.
func TestConnectorCanceledContext(t *testing.T) {
	path := peerstest.SocketPath(t)
	c := connectorAt(path, KindUser)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.Connect(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Connect error = %v, want context.Canceled", err)
	}

	c = NewConnector()
	selectCtx, cancelSelect := context.WithCancel(context.Background())
	c.find = func(context.Context) (Target, error) {
		cancelSelect()
		return Target{}, context.Canceled
	}
	if _, err := c.Connect(selectCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Connect error = %v, want context.Canceled from the selection", err)
	}
}

// TestConnectorDialFailureClassifiesByProbe checks the phase, detail and remedy
// for a failed dial under each probe outcome.
func TestConnectorDialFailureClassifiesByProbe(t *testing.T) {
	const (
		path = "/run/peers/broker.sock"
		uid  = 4242
	)
	const dialErr = "dial failed"
	cases := []struct {
		name   string
		kind   Kind
		probe  probeResult
		phase  Phase
		detail string
	}{
		{"user socket missing", KindUser, probeMissing, PhaseNoBroker, textNoBroker},
		{"user socket refusing", KindUser, probeRefused, PhaseNoBroker, textNoBroker},
		{"system socket missing", KindSystem, probeMissing, PhaseNoBroker, textNoSystemBroker},
		{"system socket refusing", KindSystem, probeRefused, PhaseNoBroker, textNoSystemBroker},
		{"user socket with the wrong peer", KindUser, probeWrongPeer, PhaseUnavailable,
			peerMismatchError(path, KindUser, uid).Error()},
		{"system socket with the wrong peer", KindSystem, probeWrongPeer, PhaseUnavailable,
			peerMismatchError(path, KindSystem, uid).Error()},
		{"user socket that denies the account", KindUser, probeDenied, PhaseUnavailable, unavailableText(dialErr)},
		{"user socket with another probe failure", KindUser, probeOther, PhaseUnavailable, unavailableText(dialErr)},
		{"user socket that answers", KindUser, probeOK, PhaseUnavailable, unavailableText(dialErr)},
		{"system socket that denies the account", KindSystem, probeDenied, PhaseUnavailable,
			systemBrokerUnreachableText(path, dialErr)},
		{"system socket with another probe failure", KindSystem, probeOther, PhaseUnavailable,
			systemBrokerUnreachableText(path, dialErr)},
		{"system socket that answers", KindSystem, probeOK, PhaseUnavailable,
			systemBrokerUnresponsiveText(dialErr)},
		{"test target", kindTest, probeOK, PhaseUnavailable, unavailableText(dialErr)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := connectorAt(path, tc.kind)
			c.dial = func(Target) (*grpc.ClientConn, localpb.LocalClient, error) {
				return nil, nil, errors.New(dialErr)
			}
			var probed atomic.Bool
			c.probe = func(context.Context, string) probeInfo {
				probed.Store(true)
				return probeInfo{Outcome: tc.probe, PeerUID: uid, PeerKnown: true}
			}
			_, err := c.Connect(context.Background())
			wantUnavailable(t, err, tc.phase, tc.detail, "")
			if wantProbe := tc.kind == KindUser || tc.kind == KindSystem; probed.Load() != wantProbe {
				t.Fatalf("probe called = %v, want %v", probed.Load(), wantProbe)
			}
		})
	}
}

// TestConnectorHelloFailureClassifiesByProbe checks the phase and detail for a
// failed Hello under each probe outcome.
func TestConnectorHelloFailureClassifiesByProbe(t *testing.T) {
	const (
		helloErr = "the Broker rejected the handshake"
		uid      = 4242
	)
	cases := []struct {
		name   string
		kind   Kind
		probe  probeResult
		phase  Phase
		detail string
	}{
		{"user socket missing", KindUser, probeMissing, PhaseNoBroker, textNoBroker},
		{"user socket refusing", KindUser, probeRefused, PhaseNoBroker, textNoBroker},
		{"system socket missing", KindSystem, probeMissing, PhaseNoBroker, textNoSystemBroker},
		{"system socket refusing", KindSystem, probeRefused, PhaseNoBroker, textNoSystemBroker},
		{"user socket with the wrong peer", KindUser, probeWrongPeer, PhaseUnavailable,
			peerMismatchError(fakelocalSocketPlaceholder, KindUser, uid).Error()},
		{"user socket that denies the account", KindUser, probeDenied, PhaseUnavailable, unavailableText(helloErr)},
		{"user socket with another probe failure", KindUser, probeOther, PhaseUnavailable, unavailableText(helloErr)},
		{"system socket with the wrong peer", KindSystem, probeWrongPeer, PhaseUnavailable,
			peerMismatchError(fakelocalSocketPlaceholder, KindSystem, uid).Error()},
		{"system socket that denies the account", KindSystem, probeDenied, PhaseUnavailable,
			systemBrokerUnreachableText(fakelocalSocketPlaceholder, helloErr)},
		{"system socket with another probe failure", KindSystem, probeOther, PhaseUnavailable,
			systemBrokerUnreachableText(fakelocalSocketPlaceholder, helloErr)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			peerstest.Start(t, path, peerstest.Handlers{})
			c := connectorAt(path, tc.kind)
			c.hello = func(context.Context, localpb.LocalClient, uint32) (HelloResult, error) {
				return HelloResult{}, errors.New(helloErr)
			}
			c.probe = func(context.Context, string) probeInfo {
				return probeInfo{Outcome: tc.probe, PeerUID: uid, PeerKnown: true}
			}
			_, err := c.Connect(context.Background())
			want := strings.ReplaceAll(tc.detail, fakelocalSocketPlaceholder, path)
			wantUnavailable(t, err, tc.phase, want, "")
		})
	}
}

const fakelocalSocketPlaceholder = "<socket>"

// TestConnectorHelloFailureOnAnsweringSocket checks that an answering socket
// whose Hello fails is reported as running, for a user and a system target.
func TestConnectorHelloFailureOnAnsweringSocket(t *testing.T) {
	for _, tc := range []struct {
		name   string
		kind   Kind
		detail func(string) string
	}{
		{
			name:   "user",
			kind:   KindUser,
			detail: func(reason string) string { return unavailableText(reason) },
		},
		{
			name:   "system",
			kind:   KindSystem,
			detail: func(reason string) string { return systemBrokerUnresponsiveText(reason) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			helloErr := status.Error(codes.Unavailable, "the Broker is busy")
			peerstest.Start(t, path, peerstest.Handlers{
				Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
					return nil, helloErr
				},
			})
			c := connectorAt(path, tc.kind)
			_, err := c.Connect(context.Background())
			wantUnavailable(t, err, PhaseUnavailable, tc.detail(helloErr.Error()), "")
			if strings.Contains(err.Error(), "ask the administrator to start it") {
				t.Fatalf("error = %q, want no advice to start a running Broker", err)
			}
		})
	}
}

// TestConnectorSendsHelloOnceConnected checks that Connect lets the dialed
// connection reach READY before sending Hello. grpc-go updates the picker that
// lets an RPC through before the channel's connectivity state, so without the
// wait a Hello answered by the Broker could be read while the state still says
// CONNECTING, and a state that is not READY could no longer mean the Broker
// closed the transport.
func TestConnectorSendsHelloOnceConnected(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{})
	c := connectorAt(path, KindUser)
	dial := c.dial
	var cc *grpc.ClientConn
	c.dial = func(target Target) (*grpc.ClientConn, localpb.LocalClient, error) {
		var client localpb.LocalClient
		var err error
		cc, client, err = dial(target)
		return cc, client, err
	}
	c.hello = func(context.Context, localpb.LocalClient, uint32) (HelloResult, error) {
		if s := cc.GetState(); s != connectivity.Ready {
			t.Errorf("Hello sent while the connection state is %v, want READY", s)
		}
		return HelloResult{Compatible: true, BrokerVersion: localpb.ProtocolVersion}, nil
	}
	conn, err := c.Connect(context.Background())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	closeConn(t, conn)
}

// TestConnectorHandshakeRejection checks that a Broker closing the handshake is
// rejected with the local refusal text.
func TestConnectorHandshakeRejection(t *testing.T) {
	path := peerstest.SocketPath(t)
	connectorClosingSocket(t, path)
	c := connectorAt(path, KindSystem)

	_, err := c.Connect(context.Background())
	wantUnavailable(t, err, PhaseRejected, textBrokerRefusedConnection, "")
	if strings.Contains(err.Error(), "no Broker is available") {
		t.Fatalf("error = %q, want no no-Broker wording", err)
	}
}

// TestConnectorHandshakeRejectionDetail keeps the Broker's sentence from an
// ErrorDetail and falls back to the local refusal text without one.
func TestConnectorHandshakeRejectionDetail(t *testing.T) {
	const message = "another connection is being set up"
	err := peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
		Code:    localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED,
		Message: message,
	})
	if got := handshakeRejectionDetail(err); got != message {
		t.Fatalf("handshakeRejectionDetail = %q, want the Broker's sentence %q", got, message)
	}
	if got := handshakeRejectionDetail(errors.New("closed")); got != textBrokerRefusedConnection {
		t.Fatalf("handshakeRejectionDetail without a detail = %q, want %q", got, textBrokerRefusedConnection)
	}
}

// TestConnectorVersionMismatchRemedies checks the remedy for a user, system and
// test target and the detail that names the versions.
func TestConnectorVersionMismatchRemedies(t *testing.T) {
	cases := []struct {
		name       string
		kind       Kind
		remedy     func(path string) bool
		remedyText func(path string) string
	}{
		{
			name: "user",
			kind: KindUser,
			remedy: func(string) bool {
				return strings.Contains(loopRemedyUser, "peers-broker install") &&
					strings.Contains(loopRemedyUser, "peers-broker run")
			},
			remedyText: func(string) string { return loopRemedyUser },
		},
		{
			name:       "system",
			kind:       KindSystem,
			remedy:     func(string) bool { return strings.Contains(loopRemedySystem, "administrator") },
			remedyText: func(string) string { return loopRemedySystem },
		},
		{
			name:       "test",
			kind:       kindTest,
			remedy:     func(string) bool { return true },
			remedyText: func(path string) string { return strings.ReplaceAll(loopRemedyTest, "%s", path) },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			peerstest.Start(t, path, peerstest.Handlers{
				Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
					return &localpb.HelloResponse{ProtocolVersion: 2}, nil
				},
			})
			c := connectorAt(path, tc.kind)
			t.Cleanup(func() { closeMismatch(t, c) })
			_, err := c.Connect(context.Background())
			want := "the running Broker speaks local protocol version 2; this MCP server speaks version " +
				itoa(localpb.ProtocolVersion)
			wantUnavailable(t, err, PhaseVersionMismatch, want, tc.remedyText(path))
			if !tc.remedy(path) {
				t.Fatalf("remedy = %q, want the %s wording", tc.remedyText(path), tc.name)
			}
		})
	}
}

// TestConnectorMismatchNamesNoBrokerVersion checks that a refusal without a
// version does not name version 0.
func TestConnectorMismatchNamesNoBrokerVersion(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH,
				Message: "protocol version mismatch",
			})
		},
	})
	c := connectorAt(path, KindUser)
	t.Cleanup(func() { closeMismatch(t, c) })

	_, err := c.Connect(context.Background())
	want := "the running Broker speaks a different local protocol version; this MCP server speaks version " +
		itoa(localpb.ProtocolVersion)
	wantUnavailable(t, err, PhaseVersionMismatch, want, loopRemedyUser)
	if strings.Contains(err.Error(), "version 0") {
		t.Fatalf("error = %q, must not name version 0", err)
	}
}

// TestConnectorLost checks that Lost probes the selected target and classifies
// the connection as lost.
func TestConnectorLost(t *testing.T) {
	t.Run("user socket gone", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		srv := peerstest.Start(t, path, peerstest.Handlers{})
		c := connectorAt(path, KindUser)
		conn, err := c.Connect(context.Background())
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		closeConn(t, conn)
		srv.Stop()
		wantUnavailable(t, c.Lost(context.Background()), PhaseNoBroker, textNoBroker, "")
	})

	t.Run("system socket gone", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		srv := peerstest.Start(t, path, peerstest.Handlers{})
		c := connectorAt(path, KindSystem)
		conn, err := c.Connect(context.Background())
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		closeConn(t, conn)
		srv.Stop()
		wantUnavailable(t, c.Lost(context.Background()), PhaseNoBroker, textNoSystemBroker, "")
	})

	t.Run("probing an answering socket reports the lost text", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		peerstest.Start(t, path, peerstest.Handlers{})
		c := connectorAt(path, KindUser)
		conn, err := c.Connect(context.Background())
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		closeConn(t, conn)

		var probedPath string
		c.probe = func(_ context.Context, p string) probeInfo {
			probedPath = p
			return probeInfo{Outcome: probeOK, PeerUID: uint32(os.Geteuid()), PeerKnown: true}
		}
		wantUnavailable(t, c.Lost(context.Background()), PhaseUnavailable, unavailableText(loopLostText), "")
		if probedPath != path {
			t.Fatalf("Lost probed %q, want the selected target %q", probedPath, path)
		}
	})

	t.Run("system socket that answers reports the system lost text", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		peerstest.Start(t, path, peerstest.Handlers{})
		c := connectorAt(path, KindSystem)
		conn, err := c.Connect(context.Background())
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		closeConn(t, conn)
		c.probe = func(context.Context, string) probeInfo {
			return probeInfo{Outcome: probeOK, PeerUID: 0, PeerKnown: true}
		}
		wantUnavailable(t, c.Lost(context.Background()), PhaseUnavailable,
			systemBrokerUnresponsiveText(loopLostText), "")
	})

	t.Run("wrong peer", func(t *testing.T) {
		const uid = 4242
		path := peerstest.SocketPath(t)
		peerstest.Start(t, path, peerstest.Handlers{})
		c := connectorAt(path, KindUser)
		conn, err := c.Connect(context.Background())
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		closeConn(t, conn)
		c.probe = func(context.Context, string) probeInfo {
			return probeInfo{Outcome: probeWrongPeer, PeerUID: uid, PeerKnown: true}
		}
		wantUnavailable(t, c.Lost(context.Background()), PhaseUnavailable,
			peerMismatchError(path, KindUser, uid).Error(), "")
	})

	t.Run("test target is not probed", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		peerstest.Start(t, path, peerstest.Handlers{})
		c := connectorAt(path, kindTest)
		conn, err := c.Connect(context.Background())
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		closeConn(t, conn)
		c.probe = func(context.Context, string) probeInfo {
			t.Fatal("Lost probed a test target")
			return probeInfo{}
		}
		wantUnavailable(t, c.Lost(context.Background()), PhaseUnavailable, unavailableText(loopLostText), "")
	})
}

// TestUnavailableError checks the sentence Unavailable.Error builds.
func TestUnavailableError(t *testing.T) {
	cases := []struct {
		u    Unavailable
		want string
	}{
		{Unavailable{Phase: PhaseNoBroker, Detail: "no Broker"}, "no Broker"},
		{Unavailable{Phase: PhaseVersionMismatch, Detail: "versions differ", Remedy: "restart it"},
			"versions differ. To fix it, restart it"},
	}
	for _, tc := range cases {
		if got := tc.u.Error(); got != tc.want {
			t.Fatalf("Unavailable.Error() = %q, want %q", got, tc.want)
		}
	}
}

// TestConnectorMismatchErrorText checks that Error() joins the mismatch detail
// and remedy the way a tool error shows them.
func TestConnectorMismatchErrorText(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return &localpb.HelloResponse{ProtocolVersion: 2}, nil
		},
	})
	c := connectorAt(path, KindUser)
	t.Cleanup(func() { closeMismatch(t, c) })
	_, err := c.Connect(context.Background())
	var u *Unavailable
	if !errors.As(err, &u) {
		t.Fatalf("error = %v, want an *Unavailable", err)
	}
	want := u.Detail + ". To fix it, " + u.Remedy
	if got := u.Error(); got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	if strings.Contains(u.Detail, ". To fix it") {
		t.Fatalf("Detail = %q, want the version sentence alone", u.Detail)
	}
}

// TestConnectorConnectKeepsTheHeldMismatch checks that a Connect made while a
// mismatched connection is held returns the stored mismatch error and does not
// poll the Broker.
func TestConnectorConnectKeepsTheHeldMismatch(t *testing.T) {
	path := peerstest.SocketPath(t)
	srv := peerstest.Start(t, path, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return &localpb.HelloResponse{ProtocolVersion: 2}, nil
		},
	})
	c := connectorAt(path, KindUser)
	t.Cleanup(func() {
		srv.Stop()
		closeMismatch(t, c)
	})
	if _, err := c.Connect(context.Background()); err == nil {
		t.Fatal("Connect succeeded against a mismatched Broker")
	}
	if got := connectorCountCalls(srv, "Hello"); got != 1 {
		t.Fatalf("Hello calls after the mismatch = %d, want 1", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := c.Connect(ctx)

	var u *Unavailable
	if !errors.As(err, &u) || u.Phase != PhaseVersionMismatch {
		t.Fatalf("Connect during the mismatch = %v, want the version mismatch", err)
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("Connect during the mismatch returned after %s, want at once", elapsed)
	}
	if got := connectorCountCalls(srv, "Hello"); got != 1 {
		t.Fatalf("Hello calls while the mismatch was kept = %d, want 1", got)
	}
}

func connectorCountCalls(srv *peerstest.Server, method string) int {
	n := 0
	for _, c := range srv.Calls() {
		if c.Method == method {
			n++
		}
	}
	return n
}

// connectorClosingSocket accepts and closes every connection, reproducing a
// refusal at gRPC's server handshake.
func connectorClosingSocket(t *testing.T, path string) {
	t.Helper()
	lis, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("listening on %s: %v", path, err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()
}

func itoa(v uint32) string {
	return strconv.FormatUint(uint64(v), 10)
}

const testCaller = "peers chat"

// callerNoBrokerText is the no-Broker text with testCaller named, written out
// so a change to its wording fails the test that shows the Caller form.
const callerNoBrokerText = "no Broker is available for this account; if a system Broker is installed on this host, ask the administrator to start it. Otherwise start a user Broker with `peers-broker install`, or run `peers-broker run` in a terminal."

func callerAt(path string, kind Kind) *Connector {
	return NewConnectorWith(ConnectorOptions{
		Target: &Target{Path: path, Kind: kind},
		Caller: testCaller,
	})
}

// TestCallerNoBrokerText checks the no-Broker text a Connector returns for a
// user and a system target when the caller is named.
func TestCallerNoBrokerText(t *testing.T) {
	t.Run("user target claims no Claude Code session", func(t *testing.T) {
		c := NewConnectorWith(ConnectorOptions{Caller: testCaller})
		c.find = func(context.Context) (Target, error) { return Target{}, ErrNoBroker }
		_, err := c.Connect(context.Background())
		wantUnavailable(t, err, PhaseNoBroker, callerNoBrokerText, "")
		if strings.Contains(err.Error(), "Claude Code session") {
			t.Fatalf("error = %q, want no Claude Code session clause", err)
		}
	})

	t.Run("user target whose socket is missing", func(t *testing.T) {
		c := callerAt("/run/peers/broker.sock", KindUser)
		c.dial = func(Target) (*grpc.ClientConn, localpb.LocalClient, error) {
			return nil, nil, errors.New("dial failed")
		}
		c.probe = func(context.Context, string) probeInfo {
			return probeInfo{Outcome: probeMissing, PeerKnown: true}
		}
		_, err := c.Connect(context.Background())
		wantUnavailable(t, err, PhaseNoBroker, callerNoBrokerText, "")
	})

	t.Run("system target keeps its text", func(t *testing.T) {
		c := callerAt("/run/peers/broker.sock", KindSystem)
		c.dial = func(Target) (*grpc.ClientConn, localpb.LocalClient, error) {
			return nil, nil, errors.New("dial failed")
		}
		c.probe = func(context.Context, string) probeInfo {
			return probeInfo{Outcome: probeMissing, PeerKnown: true}
		}
		_, err := c.Connect(context.Background())
		wantUnavailable(t, err, PhaseNoBroker, textNoSystemBroker, "")
	})
}

// TestCallerSystemBrokerText checks that the system Broker texts name the
// caller.
func TestCallerSystemBrokerText(t *testing.T) {
	const (
		path     = "/run/peers/broker.sock"
		dialErr  = "dial failed"
		unwanted = "this session"
	)
	t.Run("unresponsive", func(t *testing.T) {
		c := callerAt(path, KindSystem)
		c.dial = func(Target) (*grpc.ClientConn, localpb.LocalClient, error) {
			return nil, nil, errors.New(dialErr)
		}
		c.probe = func(context.Context, string) probeInfo {
			return probeInfo{Outcome: probeOK, PeerKnown: true}
		}
		_, err := c.Connect(context.Background())
		want := fmt.Sprintf("the system Broker is running but is not answering: %s; %s retries in the background, and if this persists, ask the administrator to check it.", dialErr, testCaller)
		wantUnavailable(t, err, PhaseUnavailable, want, "")
		if strings.Contains(err.Error(), unwanted) {
			t.Fatalf("error = %q, want the caller's name instead of %q", err, unwanted)
		}
	})

	for _, outcome := range []struct {
		name   string
		result probeResult
	}{
		{"denied", probeDenied},
		{"other", probeOther},
	} {
		t.Run("unreachable when "+outcome.name, func(t *testing.T) {
			c := callerAt(path, KindSystem)
			c.dial = func(Target) (*grpc.ClientConn, localpb.LocalClient, error) {
				return nil, nil, errors.New(dialErr)
			}
			c.probe = func(context.Context, string) probeInfo {
				return probeInfo{Outcome: outcome.result, PeerKnown: true}
			}
			_, err := c.Connect(context.Background())
			want := fmt.Sprintf("cannot reach the system Broker at %s: %s; %s retries in the background.", path, dialErr, testCaller)
			wantUnavailable(t, err, PhaseUnavailable, want, "")
			if strings.Contains(err.Error(), unwanted) {
				t.Fatalf("error = %q, want the caller's name instead of %q", err, unwanted)
			}
		})
	}
}

// TestCallerVersionMismatchText checks the detail and remedy of a version
// mismatch for a user, system and test target when the caller is named.
func TestCallerVersionMismatchText(t *testing.T) {
	cases := []struct {
		name   string
		kind   Kind
		remedy func(path string) string
	}{
		{"user", KindUser, func(string) string {
			return fmt.Sprintf("restart the Broker of this account with the same peers version as %s, either with `peers-broker install` or by running `peers-broker run` in a terminal; %s reconnects by itself", testCaller, testCaller)
		}},
		{"system", KindSystem, func(string) string {
			return fmt.Sprintf("ask the administrator to restart the Broker system service with the same peers version as %s; %s reconnects by itself", testCaller, testCaller)
		}},
		{"test", kindTest, func(path string) string {
			return fmt.Sprintf("restart the Broker at %s with the same peers version as %s; %s reconnects by itself", path, testCaller, testCaller)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			peerstest.Start(t, path, peerstest.Handlers{
				Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
					return &localpb.HelloResponse{ProtocolVersion: 2}, nil
				},
			})
			c := callerAt(path, tc.kind)
			t.Cleanup(func() { closeMismatch(t, c) })

			_, err := c.Connect(context.Background())
			want := fmt.Sprintf("the running Broker speaks local protocol version %d; %s speaks version %d", 2, testCaller, localpb.ProtocolVersion)
			wantUnavailable(t, err, PhaseVersionMismatch, want, tc.remedy(path))
			if strings.Contains(err.Error(), "this MCP server") || strings.Contains(err.Error(), "this session") {
				t.Fatalf("error = %q, want the caller's name", err)
			}
			if tc.kind == KindUser && strings.Contains(tc.remedy(path), "outside the session") {
				t.Fatalf("remedy = %q, want no outside-the-session clause", tc.remedy(path))
			}
		})
	}
}

// TestCallerVersionMismatchWithoutBrokerVersion checks the detail when the
// Broker's refusal names no version.
func TestCallerVersionMismatchWithoutBrokerVersion(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH,
				Message: "protocol version mismatch",
			})
		},
	})
	c := callerAt(path, KindUser)
	t.Cleanup(func() { closeMismatch(t, c) })

	_, err := c.Connect(context.Background())
	want := fmt.Sprintf("the running Broker speaks a different local protocol version; %s speaks version %d", testCaller, localpb.ProtocolVersion)
	wantRemedy := fmt.Sprintf("restart the Broker of this account with the same peers version as %s, either with `peers-broker install` or by running `peers-broker run` in a terminal; %s reconnects by itself", testCaller, testCaller)
	wantUnavailable(t, err, PhaseVersionMismatch, want, wantRemedy)
	if strings.Contains(err.Error(), "version 0") {
		t.Fatalf("error = %q, must not name version 0", err)
	}
}

// embeddedDialerFor returns an EmbeddedDial backed by the fake Local service at
// path.
func embeddedDialerFor(t *testing.T, path string) func(context.Context) (net.Conn, error) {
	t.Helper()
	return func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", path)
	}
}

// failOnSelection makes Find and the socket probe fail the test, so a Connect
// that selects or probes on an embedded target is caught.
func failOnSelection(t *testing.T, c *Connector) {
	t.Helper()
	c.find = func(context.Context) (Target, error) {
		t.Fatal("Connect selected a Broker although an embedded dialer was set")
		return Target{}, nil
	}
	c.probe = func(context.Context, string) probeInfo {
		t.Fatal("Connect probed a socket although an embedded dialer was set")
		return probeInfo{}
	}
}

// TestConnectorEmbeddedUsesOnlyTheDialer checks that an injected dialer fixes
// the target to the embedded Broker and that Connect never selects or probes.
func TestConnectorEmbeddedUsesOnlyTheDialer(t *testing.T) {
	path := peerstest.SocketPath(t)
	srv := peerstest.Start(t, path, peerstest.Handlers{})
	var dials atomic.Int32
	c := NewConnectorWith(ConnectorOptions{EmbeddedDial: func(ctx context.Context) (net.Conn, error) {
		dials.Add(1)
		var d net.Dialer
		return d.DialContext(ctx, "unix", path)
	}})
	failOnSelection(t, c)

	first, err := c.Connect(context.Background())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if first.Target != (Target{Kind: KindEmbedded}) {
		t.Fatalf("Conn.Target = %+v, want the embedded target", first.Target)
	}
	if !first.Hello.Compatible || first.Hello.BrokerVersion != localpb.ProtocolVersion {
		t.Fatalf("Conn.Hello = %+v, want a compatible version", first.Hello)
	}
	closeConn(t, first)

	if target, ok := c.Target(); !ok || target != (Target{Kind: KindEmbedded}) {
		t.Fatalf("Connector.Target() = %+v, %v, want the embedded target", target, ok)
	}

	second, err := c.Connect(context.Background())
	if err != nil {
		t.Fatalf("second Connect: %v", err)
	}
	closeConn(t, second)
	if got := dials.Load(); got < 2 {
		t.Fatalf("EmbeddedDial was called %d times, want once per Connect", got)
	}
	if got := connectorCountCalls(srv, "Hello"); got != 2 {
		t.Fatalf("Hello calls = %d, want 2", got)
	}
}

// TestConnectorEmbeddedStillStarting checks that every Connect made while the
// test holds the embedded Broker's startup yields the still-starting text, and
// that a Connect succeeds once the test lets the dialer return a connection.
func TestConnectorEmbeddedStillStarting(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{})
	// release holds the embedded Broker's startup until the test opens it, so
	// the Connects before that observe the starting state instead of racing the
	// Broker's own progress.
	release := make(chan struct{})
	c := NewConnectorWith(ConnectorOptions{EmbeddedDial: func(ctx context.Context) (net.Conn, error) {
		select {
		case <-release:
			var d net.Dialer
			return d.DialContext(ctx, "unix", path)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}})
	c.helloBound = 50 * time.Millisecond
	failOnSelection(t, c)

	start := time.Now()
	_, err := c.Connect(context.Background())
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Connect blocked for %s, want it bounded by the Hello bound", elapsed)
	}
	wantUnavailable(t, err, PhaseUnavailable, textEmbeddedStarting, "")

	_, err = c.Connect(context.Background())
	wantUnavailable(t, err, PhaseUnavailable, textEmbeddedStarting, "")

	// Let the embedded Broker finish starting; the next Connect must succeed
	// without racing the handshake against the Hello bound.
	close(release)
	c.helloBound = helloTimeout
	conn, err := c.Connect(context.Background())
	if err != nil {
		t.Fatalf("Connect after the embedded Broker started: %v", err)
	}
	closeConn(t, conn)
}

// TestConnectorEmbeddedDialFailure checks that a dialer error is a failed
// startup, reported with its cause and no remedy.
func TestConnectorEmbeddedDialFailure(t *testing.T) {
	const cause = "the persistence directory is in use by another process"
	c := NewConnectorWith(ConnectorOptions{EmbeddedDial: func(context.Context) (net.Conn, error) {
		return nil, errors.New(cause)
	}})
	failOnSelection(t, c)

	_, err := c.Connect(context.Background())
	wantUnavailable(t, err, PhaseEmbeddedFailed, textEmbeddedFailedPrefix+cause, "")
	for _, unwanted := range []string{"peers service", "install", "start a Broker"} {
		if strings.Contains(err.Error(), unwanted) {
			t.Fatalf("error = %q, must not mention %q", err, unwanted)
		}
	}
}

// TestConnectorEmbeddedVersionMismatch checks that a version mismatch on the
// embedded target is a failed startup with both versions in the cause.
func TestConnectorEmbeddedVersionMismatch(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return &localpb.HelloResponse{ProtocolVersion: 2}, nil
		},
	})
	c := NewConnectorWith(ConnectorOptions{EmbeddedDial: embeddedDialerFor(t, path)})
	failOnSelection(t, c)

	_, err := c.Connect(context.Background())
	want := textEmbeddedFailedPrefix + versionMismatchDetail(2, localpb.ProtocolVersion)
	wantUnavailable(t, err, PhaseEmbeddedFailed, want, "")
	for _, unwanted := range []string{"peers service", "To fix it"} {
		if strings.Contains(err.Error(), unwanted) {
			t.Fatalf("error = %q, must not mention %q", err, unwanted)
		}
	}
}

// TestConnectorEmbeddedLost checks that Lost probes no socket on an embedded
// target and classifies by the dialer's last error.
func TestConnectorEmbeddedLost(t *testing.T) {
	noProbe := func(context.Context, string) probeInfo {
		t.Fatal("Lost probed an embedded target")
		return probeInfo{}
	}

	t.Run("startup failure", func(t *testing.T) {
		const cause = "startup failed"
		c := NewConnectorWith(ConnectorOptions{EmbeddedDial: func(context.Context) (net.Conn, error) {
			return nil, errors.New(cause)
		}})
		c.probe = noProbe
		if _, err := c.Connect(context.Background()); err == nil {
			t.Fatal("Connect succeeded against a failing dialer")
		}
		wantUnavailable(t, c.Lost(context.Background()), PhaseEmbeddedFailed, textEmbeddedFailedPrefix+cause, "")
	})

	t.Run("still starting", func(t *testing.T) {
		c := NewConnectorWith(ConnectorOptions{EmbeddedDial: func(context.Context) (net.Conn, error) {
			return nil, context.Canceled
		}})
		c.probe = noProbe
		if _, err := c.Connect(context.Background()); err == nil {
			t.Fatal("Connect succeeded although the dialer ended with its context")
		}
		wantUnavailable(t, c.Lost(context.Background()), PhaseUnavailable, textEmbeddedStarting, "")
	})

	t.Run("accepted connection", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		peerstest.Start(t, path, peerstest.Handlers{})
		c := NewConnectorWith(ConnectorOptions{EmbeddedDial: embeddedDialerFor(t, path)})
		c.probe = noProbe
		conn, err := c.Connect(context.Background())
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		wantUnavailable(t, c.Lost(context.Background()), PhaseUnavailable, textEmbeddedStopping, "")
		closeConn(t, conn)
	})

	t.Run("accepted connection then failed redial", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		peerstest.Start(t, path, peerstest.Handlers{})
		var redial atomic.Bool
		c := NewConnectorWith(ConnectorOptions{EmbeddedDial: func(ctx context.Context) (net.Conn, error) {
			if redial.Load() {
				return nil, errors.New("the embedded Broker stopped")
			}
			var d net.Dialer
			return d.DialContext(ctx, "unix", path)
		}})
		c.probe = noProbe
		conn, err := c.Connect(context.Background())
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		redial.Store(true)
		_, err = c.Connect(context.Background())
		wantUnavailable(t, err, PhaseEmbeddedFailed, textEmbeddedFailedPrefix+"the embedded Broker stopped", "")
		// The lost connection was accepted, so it is the Broker stopping, not a
		// startup the later dial's error describes.
		wantUnavailable(t, c.Lost(context.Background()), PhaseUnavailable, textEmbeddedStopping, "")
		closeConn(t, conn)
	})
}

// TestConnectorEmbeddedHelloFailsAfterDial checks that Hello failing for another
// reason after the dialer returned a connection is reported as the embedded
// Broker stopping, with no remedy and no gRPC status text.
func TestConnectorEmbeddedHelloFailsAfterDial(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return nil, status.Error(codes.Unavailable, "the handshake is going away")
		},
	})
	c := NewConnectorWith(ConnectorOptions{EmbeddedDial: embeddedDialerFor(t, path)})
	failOnSelection(t, c)

	_, err := c.Connect(context.Background())
	wantUnavailable(t, err, PhaseUnavailable, textEmbeddedStopping, "")
	for _, unwanted := range []string{"rpc error", "code =", "the handshake is going away"} {
		if strings.Contains(err.Error(), unwanted) {
			t.Fatalf("error = %q, must not contain %q", err, unwanted)
		}
	}
}

// TestConnectorEmbeddedLateDialDoesNotLeak checks that a dial returning after a
// later attempt started changes nothing about the later attempt's
// classification.
func TestConnectorEmbeddedLateDialDoesNotLeak(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{})
	var startedOnce sync.Once
	var phase atomic.Int32
	c := NewConnectorWith(ConnectorOptions{EmbeddedDial: func(context.Context) (net.Conn, error) {
		if phase.Load() == 0 {
			startedOnce.Do(func() { close(started) })
			<-release
			return nil, context.Canceled
		}
		return nil, errors.New("startup failed")
	}})
	c.helloBound = 50 * time.Millisecond
	failOnSelection(t, c)

	// The first attempt's dial is still running, so its result arrives only
	// after the attempts below.
	first, _, err := c.dialEmbedded(Target{})
	if err != nil {
		t.Fatalf("dialEmbedded: %v", err)
	}
	first.Connect()
	<-started

	// The second attempt fails at its dial.
	phase.Store(1)
	_, err = c.Connect(context.Background())
	wantUnavailable(t, err, PhaseEmbeddedFailed, textEmbeddedFailedPrefix+"startup failed", "")

	// The first dial now returns its context error. Waiting for its connection
	// to leave CONNECTING waits until that result has been recorded.
	close(release)
	waitTransientFailure(t, first)

	// The late Canceled must not replace the second attempt's startup failure.
	wantUnavailable(t, c.Lost(context.Background()), PhaseEmbeddedFailed, textEmbeddedFailedPrefix+"startup failed", "")
	_ = first.Close()
}

// waitTransientFailure blocks until cc's current attempt fails, which happens
// after the dialer's result for it is recorded.
func waitTransientFailure(t *testing.T, cc *grpc.ClientConn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	for {
		s := cc.GetState()
		if s == connectivity.TransientFailure || s == connectivity.Shutdown {
			return
		}
		if !cc.WaitForStateChange(ctx, s) {
			t.Fatalf("connection stayed in %s for %s", s, eventTimeout)
		}
	}
}

// TestNewConnectorWithPanicsOnTargetAndEmbeddedDial checks the refusal to
// combine an explicit target with an embedded dialer.
func TestNewConnectorWithPanicsOnTargetAndEmbeddedDial(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("NewConnectorWith did not panic with both Target and EmbeddedDial set")
		}
	}()
	NewConnectorWith(ConnectorOptions{
		Target:       &Target{Path: "/run/peers/broker.sock", Kind: KindUser},
		EmbeddedDial: func(context.Context) (net.Conn, error) { return nil, nil },
	})
}

const eventTimeout = 30 * time.Second
