package localclient

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
	"github.com/wangzw/peers/internal/testkit/socktest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func dialFakeConn(t *testing.T, h fakelocal.Handlers) (*fakelocal.Server, *connPair) {
	t.Helper()
	path := fakelocal.SocketPath(t)
	srv := fakelocal.Start(t, path, h)
	cc, c, err := Dial(Target{Path: path, Kind: KindUser})
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return srv, &connPair{cc: cc, c: c}
}

type connPair struct {
	cc *grpc.ClientConn
	c  localpb.LocalClient
}

// TestProbeSocket checks that a raw probe classifies each socket state as the
// matching probe result.
func TestProbeSocket(t *testing.T) {
	t.Run("answers when a server listens", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		fakelocal.Start(t, path, fakelocal.Handlers{})
		if got := probeSocket(context.Background(), path); got != probeOK {
			t.Fatalf("probeSocket = %v, want probeOK", got)
		}
	})

	t.Run("missing path", func(t *testing.T) {
		if got := probeSocket(context.Background(), socktest.Path(t, "absent.sock")); got != probeMissing {
			t.Fatalf("probeSocket = %v, want probeMissing", got)
		}
	})

	t.Run("regular file at the path", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		if err := os.WriteFile(path, []byte("not a socket"), 0o644); err != nil {
			t.Fatalf("write placeholder: %v", err)
		}
		if got := probeSocket(context.Background(), path); got != probeRefused {
			t.Fatalf("probeSocket = %v, want probeRefused", got)
		}
	})

	t.Run("stale socket file", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		lis, err := net.Listen("unix", path)
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		lis.(*net.UnixListener).SetUnlinkOnClose(false)
		if err := lis.Close(); err != nil {
			t.Fatalf("close listener: %v", err)
		}
		t.Cleanup(func() { _ = os.Remove(path) })
		if got := probeSocket(context.Background(), path); got != probeRefused {
			t.Fatalf("probeSocket = %v, want probeRefused", got)
		}
	})

	t.Run("permission denied", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root can traverse a directory regardless of its mode")
		}
		dir := socktest.Dir(t)
		if err := os.Chmod(dir, 0o000); err != nil {
			t.Fatalf("chmod: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

		got := probeSocket(context.Background(), filepath.Join(dir, "broker.sock"))
		if got != probeDenied {
			t.Fatalf("probeSocket = %v, want probeDenied", got)
		}
	})
}

// TestInspectSocketReportsForeignPeer checks that a raw probe reports the
// account of the peer that answered.
func TestInspectSocketReportsForeignPeer(t *testing.T) {
	path := fakelocal.SocketPath(t)
	fakelocal.Start(t, path, fakelocal.Handlers{})

	foreign := uint32(os.Geteuid()) + 1
	old := peerUID
	peerUID = func(net.Conn) (uint32, error) { return foreign, nil }
	t.Cleanup(func() { peerUID = old })

	got := inspectSocket(context.Background(), path)
	if got.Outcome != probeWrongPeer {
		t.Fatalf("inspectSocket outcome = %v, want probeWrongPeer", got.Outcome)
	}
	if !got.PeerKnown || got.PeerUID != foreign {
		t.Fatalf("inspectSocket = %+v, want the peer uid %d", got, foreign)
	}
}

// TestDialLocalRefusesForeignPeer checks that the dialer refuses a socket taken
// over by another account after selection.
func TestDialLocalRefusesForeignPeer(t *testing.T) {
	path := fakelocal.SocketPath(t)
	fakelocal.Start(t, path, fakelocal.Handlers{})

	old := peerUID
	peerUID = func(net.Conn) (uint32, error) { return uint32(os.Geteuid()) + 1, nil }
	t.Cleanup(func() { peerUID = old })

	cc, c, err := Dial(Target{Path: path, Kind: KindUser})
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	if _, err := Hello(ctx, c); err == nil {
		t.Fatal("Hello succeeded on a connection served by another account")
	} else if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Hello timed out instead of refusing the foreign peer: %v", err)
	}
}

// TestDialLocal checks that a dialed connection completes a compatible Hello
// with the fake Broker.
func TestDialLocal(t *testing.T) {
	srv, conn := dialFakeConn(t, fakelocal.Handlers{})
	if got := srv.Path(); got == "" {
		t.Fatal("fake server has no path")
	}
	res, err := Hello(context.Background(), conn.c)
	if err != nil {
		t.Fatalf("Hello over the dialed connection: %v", err)
	}
	if !res.Compatible {
		t.Fatalf("Hello over the dialed connection is incompatible: %+v", res)
	}
}

// TestHello checks the Hello handshake for compatible, mismatched and failed
// versions.
func TestHello(t *testing.T) {
	t.Run("compatible version", func(t *testing.T) {
		_, conn := dialFakeConn(t, fakelocal.Handlers{})
		res, err := Hello(context.Background(), conn.c)
		if err != nil {
			t.Fatalf("Hello: %v", err)
		}
		if !res.Compatible || res.BrokerVersion != localpb.ProtocolVersion {
			t.Fatalf("Hello = %+v, want compatible version %d", res, localpb.ProtocolVersion)
		}
	})

	t.Run("reports the level", func(t *testing.T) {
		cases := []struct {
			name  string
			level localpb.ServiceLevel
			hello func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error)
		}{
			{
				name:  "user",
				level: localpb.ServiceLevel_SERVICE_LEVEL_USER,
				hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
					return &localpb.HelloResponse{
						ProtocolVersion: localpb.ProtocolVersion,
						Level:           localpb.ServiceLevel_SERVICE_LEVEL_USER,
					}, nil
				},
			},
			{
				name:  "system",
				level: localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM,
				hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
					return &localpb.HelloResponse{
						ProtocolVersion: localpb.ProtocolVersion,
						Level:           localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM,
					}, nil
				},
			},
			{
				name:  "none from an earlier release",
				level: localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, conn := dialFakeConn(t, fakelocal.Handlers{Hello: tc.hello})
				res, err := Hello(context.Background(), conn.c)
				if err != nil {
					t.Fatalf("Hello: %v", err)
				}
				if !res.Compatible {
					t.Fatalf("Hello = %+v, want compatible", res)
				}
				if res.Level != tc.level {
					t.Fatalf("Level = %v, want %v", res.Level, tc.level)
				}
				if res.Refusal != "" {
					t.Fatalf("Refusal = %q, want empty", res.Refusal)
				}
			})
		}
	})

	t.Run("different version in the response", func(t *testing.T) {
		_, conn := dialFakeConn(t, fakelocal.Handlers{
			Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
				return &localpb.HelloResponse{ProtocolVersion: 2}, nil
			},
		})
		res, err := Hello(context.Background(), conn.c)
		if err != nil {
			t.Fatalf("Hello: %v", err)
		}
		if res.Compatible {
			t.Fatalf("Hello = %+v, want incompatible", res)
		}
		if res.BrokerVersion != 2 {
			t.Fatalf("BrokerVersion = %d, want 2", res.BrokerVersion)
		}
		if res.Refusal != "" {
			t.Fatalf("Refusal = %q, want empty", res.Refusal)
		}
	})

	t.Run("sends the injected version", func(t *testing.T) {
		srv, conn := dialFakeConn(t, fakelocal.Handlers{
			Hello: func(_ context.Context, req *localpb.HelloRequest) (*localpb.HelloResponse, error) {
				return &localpb.HelloResponse{ProtocolVersion: req.GetProtocolVersion()}, nil
			},
		})
		res, err := hello(context.Background(), conn.c, 7)
		if err != nil {
			t.Fatalf("hello: %v", err)
		}
		if !res.Compatible || res.BrokerVersion != 7 {
			t.Fatalf("hello = %+v, want compatible version 7", res)
		}
		calls := srv.Calls()
		if len(calls) != 1 || calls[0].Method != "Hello" {
			t.Fatalf("calls = %+v, want one Hello", calls)
		}
		req, ok := calls[0].Request.(*localpb.HelloRequest)
		if !ok {
			t.Fatalf("Hello request has type %T", calls[0].Request)
		}
		if req.GetProtocolVersion() != 7 {
			t.Fatalf("HelloRequest.protocol_version = %d, want 7", req.GetProtocolVersion())
		}
	})

	t.Run("version mismatch as an error detail", func(t *testing.T) {
		_, conn := dialFakeConn(t, fakelocal.Handlers{
			Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
				return nil, fakelocal.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
					Code:    localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH,
					Message: "protocol version mismatch",
				})
			},
		})
		res, err := Hello(context.Background(), conn.c)
		if err != nil {
			t.Fatalf("Hello returned %v, want nil for a reported mismatch", err)
		}
		if res.Compatible {
			t.Fatalf("Hello = %+v, want incompatible", res)
		}
		if res.BrokerVersion != 0 {
			t.Fatalf("BrokerVersion = %d, want 0", res.BrokerVersion)
		}
		if res.Level != localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED {
			t.Fatalf("Level = %v, want unspecified", res.Level)
		}
		if res.Refusal != "protocol version mismatch" {
			t.Fatalf("Refusal = %q, want the Broker's message", res.Refusal)
		}
	})

	t.Run("other error is a connection failure", func(t *testing.T) {
		_, conn := dialFakeConn(t, fakelocal.Handlers{
			Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
				return nil, errors.New("unavailable")
			},
		})
		if _, err := Hello(context.Background(), conn.c); err == nil {
			t.Fatal("Hello returned nil, want an error")
		}
	})

	t.Run("respects the caller context", func(t *testing.T) {
		started := make(chan struct{})
		_, conn := dialFakeConn(t, fakelocal.Handlers{
			Hello: func(ctx context.Context, _ *localpb.HelloRequest) (*localpb.HelloResponse, error) {
				close(started)
				<-ctx.Done()
				return nil, ctx.Err()
			},
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := Hello(ctx, conn.c)
			done <- err
		}()
		select {
		case <-started:
		case <-time.After(eventTimeout):
			t.Fatalf("Hello never reached the fake Broker within %s", eventTimeout)
		}
		cancel()
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("Hello returned nil, want an error")
			}
			if code := status.Code(err); code != codes.Canceled {
				t.Fatalf("Hello returned %v (code %s), want Canceled from the caller context", err, code)
			}
		case <-time.After(eventTimeout):
			t.Fatalf("Hello did not return within %s of the caller context being cancelled", eventTimeout)
		}
	})
}

// TestHelloKeepsTheCallerDeadline checks that Hello passes the caller's own
// deadline to the Broker rather than capping it at the Connector's bound.
func TestHelloKeepsTheCallerDeadline(t *testing.T) {
	left := make(chan time.Duration, 1)
	_, conn := dialFakeConn(t, fakelocal.Handlers{
		Hello: func(ctx context.Context, _ *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			d, ok := ctx.Deadline()
			if !ok {
				left <- 0
				return &localpb.HelloResponse{ProtocolVersion: localpb.ProtocolVersion}, nil
			}
			left <- time.Until(d)
			return &localpb.HelloResponse{ProtocolVersion: localpb.ProtocolVersion}, nil
		},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := Hello(ctx, conn.c); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	select {
	case remaining := <-left:
		if remaining <= helloTimeout {
			t.Fatalf("the Broker saw %s left of the caller's deadline, want more than %s", remaining, helloTimeout)
		}
	case <-time.After(eventTimeout):
		t.Fatal("Hello never reached the fake Broker")
	}
}

// TestWaitNotReady checks that waitNotReady returns when the connection leaves
// READY or the context ends.
func TestWaitNotReady(t *testing.T) {
	t.Run("waits while the connection is ready", func(t *testing.T) {
		_, conn := dialFakeConn(t, fakelocal.Handlers{})
		if _, err := Hello(context.Background(), conn.c); err != nil {
			t.Fatalf("Hello: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		start := time.Now()
		waitNotReady(ctx, conn.cc)
		elapsed := time.Since(start)

		if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			t.Fatalf("ctx.Err() = %v, want DeadlineExceeded", ctx.Err())
		}
		if elapsed < 200*time.Millisecond {
			t.Fatalf("waitNotReady returned after %v, before the context deadline", elapsed)
		}
	})

	t.Run("returns when the Broker goes away", func(t *testing.T) {
		srv, conn := dialFakeConn(t, fakelocal.Handlers{})
		if _, err := Hello(context.Background(), conn.c); err != nil {
			t.Fatalf("Hello: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
		defer cancel()

		srv.Stop()
		done := make(chan struct{})
		go func() {
			waitNotReady(ctx, conn.cc)
			close(done)
		}()
		select {
		case <-done:
			if ctx.Err() != nil {
				t.Fatalf("waitNotReady returned on ctx ending (%v), want the Broker stopping", ctx.Err())
			}
		case <-time.After(eventTimeout):
			t.Fatalf("waitNotReady did not return within %s of the Broker stopping", eventTimeout)
		}
	})
}

// TestClassifyDialError maps each dial failure onto its probe outcome.
func TestClassifyDialError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want probeResult
	}{
		{"missing", syscall.ENOENT, probeMissing},
		{"not a directory", syscall.ENOTDIR, probeMissing},
		{"refused", syscall.ECONNREFUSED, probeRefused},
		{"not a socket", syscall.ENOTSOCK, probeRefused},
		{"denied", syscall.EACCES, probeDenied},
		{"operation not permitted", syscall.EPERM, probeDenied},
		{"other", errors.New("something else"), probeOther},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := classifyDialError(tt.err); got != tt.want {
				t.Fatalf("classifyDialError(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

// TestUnixPathFromAddress strips the unix scheme from a dial address.
func TestUnixPathFromAddress(t *testing.T) {
	tests := []struct {
		in   string
		want string
	}{
		{"unix:///tmp/broker.sock", "/tmp/broker.sock"},
		{"unix:/tmp/broker.sock", "/tmp/broker.sock"},
		{"/tmp/broker.sock", "/tmp/broker.sock"},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			if got := unixPathFromAddress(tt.in); got != tt.want {
				t.Fatalf("unixPathFromAddress(%q) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}

// listenUnixProbe starts a Unix listener that answers nothing, because the
// kernel completes the connection a credential probe needs.
func listenUnixProbe(t *testing.T) string {
	t.Helper()
	path := filepath.Join(shortTempDir(t), "probe.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("listening on a Unix socket: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return path
}

// TestInspectSocketPeerUIDError reports a socket whose credentials cannot be read
// as an unusable one.
func TestInspectSocketPeerUIDError(t *testing.T) {
	path := listenUnixProbe(t)
	old := peerUID
	peerUID = func(net.Conn) (uint32, error) { return 0, errors.New("no credentials") }
	t.Cleanup(func() { peerUID = old })

	if got := inspectSocket(context.Background(), path); got.Outcome != probeOther {
		t.Fatalf("inspectSocket = %+v, want outcome probeOther", got)
	}
}

// TestDialUnixCheckedPeerUIDError refuses a connection whose peer credentials
// cannot be read.
func TestDialUnixCheckedPeerUIDError(t *testing.T) {
	path := listenUnixProbe(t)
	old := peerUID
	peerUID = func(net.Conn) (uint32, error) { return 0, errors.New("no credentials") }
	t.Cleanup(func() { peerUID = old })

	conn, err := dialUnixChecked(context.Background(), "unix://"+path)
	if err == nil {
		_ = conn.Close()
		t.Fatal("dialUnixChecked accepted a peer whose credentials could not be read")
	}
	if !strings.Contains(err.Error(), "cannot read the peer credentials") {
		t.Fatalf("error = %q, want it to name the failed credential read", err)
	}
}
