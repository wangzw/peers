package termcmd

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"

	"google.golang.org/grpc"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/testkit/socktest"
)

type fakeLocal struct {
	localpb.UnimplementedLocalServer
	degraded *localpb.DegradedState
}

func (f *fakeLocal) Hello(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
	return &localpb.HelloResponse{ProtocolVersion: localpb.ProtocolVersion}, nil
}

func (f *fakeLocal) Status(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
	return &localpb.StatusResponse{Degraded: f.degraded}, nil
}

func startFakeLocal(t *testing.T, degraded *localpb.DegradedState) string {
	t.Helper()
	sock := socktest.Path(t, "broker.sock")
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen on %s: %v", sock, err)
	}
	srv := grpc.NewServer()
	localpb.RegisterLocalServer(srv, &fakeLocal{degraded: degraded})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return sock
}

// failingStatusLocal answers Hello but fails Status, standing in for a Broker
// that is up enough to greet the probe but cannot serve the status call.
type failingStatusLocal struct {
	localpb.UnimplementedLocalServer
}

func (failingStatusLocal) Hello(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
	return &localpb.HelloResponse{ProtocolVersion: localpb.ProtocolVersion}, nil
}

func (failingStatusLocal) Status(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
	return nil, errors.New("status unavailable")
}

// startLocalServer serves srv on a temporary local socket and returns its path.
func startLocalServer(t *testing.T, srv localpb.LocalServer) string {
	t.Helper()
	sock := socktest.Path(t, "local.sock")
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen on %s: %v", sock, err)
	}
	server := grpc.NewServer()
	localpb.RegisterLocalServer(server, srv)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)
	return sock
}

// TestStatusProbeNormal checks that the status probe reports a normal Broker as
// not degraded.
func TestStatusProbeNormal(t *testing.T) {
	sock := startFakeLocal(t, nil)

	state, degraded, err := ProbeDegraded(sock, false)
	if err != nil {
		t.Fatalf("ProbeDegraded: %v", err)
	}
	if degraded {
		t.Errorf("degraded = true, want false for a normal Broker")
	}
	if state != (DegradedStatus{}) {
		t.Errorf("state = %+v, want the zero value", state)
	}
}

// TestStatusProbeLocalOnly checks that the status probe returns a local-only
// degraded state unchanged.
func TestStatusProbeLocalOnly(t *testing.T) {
	sock := startFakeLocal(t, &localpb.DegradedState{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
		Step:   "listen",
		Reason: "broker.listen :17443 is in use",
		Fix:    "change broker.listen",
	})

	state, degraded, err := ProbeDegraded(sock, false)
	if err != nil {
		t.Fatalf("ProbeDegraded: %v", err)
	}
	if !degraded {
		t.Fatal("degraded = false, want true")
	}
	want := DegradedStatus{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
		Step:   "listen",
		Reason: "broker.listen :17443 is in use",
		Fix:    "change broker.listen",
	}
	if state != want {
		t.Errorf("state = %+v, want %+v", state, want)
	}
}

// TestStatusProbeDiagnosticsOnly checks that the status probe returns a
// diagnostics-only degraded state unchanged.
func TestStatusProbeDiagnosticsOnly(t *testing.T) {
	sock := startFakeLocal(t, &localpb.DegradedState{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY,
		Step:   "data directory",
		Reason: "data directory is not writable",
		Fix:    "fix the ownership of the data directory",
	})

	state, degraded, err := ProbeDegraded(sock, false)
	if err != nil {
		t.Fatalf("ProbeDegraded: %v", err)
	}
	if !degraded {
		t.Fatal("degraded = false, want true")
	}
	want := DegradedStatus{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY,
		Step:   "data directory",
		Reason: "data directory is not writable",
		Fix:    "fix the ownership of the data directory",
	}
	if state != want {
		t.Errorf("state = %+v, want %+v", state, want)
	}
}

// TestStatusProbeNoAnswer checks that the status probe fails when nothing
// answers on the socket.
func TestStatusProbeNoAnswer(t *testing.T) {
	sock := socktest.Path(t, "not-listening.sock")

	state, degraded, err := ProbeDegraded(sock, false)
	if err == nil {
		t.Fatal("ProbeDegraded succeeded although nothing answers on the socket")
	}
	if degraded {
		t.Error("degraded = true without an answer")
	}
	if state != (DegradedStatus{}) {
		t.Errorf("state = %+v, want the zero value without an answer", state)
	}
}

// TestStatusProbeReportsAStatusFailure checks that a Broker that answers Hello
// but fails Status is an error, not a successful healthy reading.
func TestStatusProbeReportsAStatusFailure(t *testing.T) {
	sock := startLocalServer(t, failingStatusLocal{})

	state, degraded, err := ProbeDegraded(sock, false)
	if err == nil || !strings.Contains(err.Error(), "status unavailable") {
		t.Fatalf("ProbeDegraded error = %v, want the Status failure", err)
	}
	if degraded {
		t.Error("degraded = true although Status failed")
	}
	if state != (DegradedStatus{}) {
		t.Errorf("state = %+v, want the zero value when Status fails", state)
	}
}
