package termcmd

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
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

// TestProbeStatusReportsVersion checks that the status probe returns the
// version the Broker runs without the v prefix.
func TestProbeStatusReportsVersion(t *testing.T) {
	path := fakelocal.SocketPath(t)
	fakelocal.Start(t, path, fakelocal.Handlers{
		Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
			return &localpb.StatusResponse{CurrentVersion: "v0.7.1"}, nil
		},
	})

	report, err := ProbeStatus(path)
	if err != nil {
		t.Fatalf("ProbeStatus: %v", err)
	}
	if report.CurrentVersion != "0.7.1" {
		t.Errorf("CurrentVersion = %q, want %q", report.CurrentVersion, "0.7.1")
	}
	if report.Degraded {
		t.Error("Degraded = true for a normally running Broker")
	}
	if report.Status != (DegradedStatus{}) {
		t.Errorf("Status = %+v, want the zero value", report.Status)
	}
}

// TestProbeStatusCarriesDegraded checks that the status probe carries the
// Broker's degraded state beside its version.
func TestProbeStatusCarriesDegraded(t *testing.T) {
	path := fakelocal.SocketPath(t)
	fakelocal.Start(t, path, fakelocal.Handlers{
		Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
			return &localpb.StatusResponse{
				CurrentVersion: "v0.7.1",
				Degraded: &localpb.DegradedState{
					Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
					Step:   "listen",
					Reason: "broker.listen :17443 is in use",
					Fix:    "change broker.listen",
				},
			}, nil
		},
	})

	report, err := ProbeStatus(path)
	if err != nil {
		t.Fatalf("ProbeStatus: %v", err)
	}
	want := StatusReport{
		CurrentVersion: "0.7.1",
		Degraded:       true,
		Status: DegradedStatus{
			Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
			Step:   "listen",
			Reason: "broker.listen :17443 is in use",
			Fix:    "change broker.listen",
		},
	}
	if report != want {
		t.Errorf("report = %+v, want %+v", report, want)
	}
}

// TestProbeStatusRefusedPeer checks that the status probe fails when nothing
// answers on the socket.
func TestProbeStatusRefusedPeer(t *testing.T) {
	path := fakelocal.SocketPath(t)

	report, err := ProbeStatus(path)
	if err == nil {
		t.Fatal("ProbeStatus succeeded although nothing answers on the socket")
	}
	if report != (StatusReport{}) {
		t.Errorf("report = %+v, want the zero value without an answer", report)
	}
}

// TestProbeStatusReportsARefusedHello checks that a Broker that refuses the
// Hello exchange is an error.
func TestProbeStatusReportsARefusedHello(t *testing.T) {
	path := fakelocal.SocketPath(t)
	fakelocal.Start(t, path, fakelocal.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return nil, errors.New("peer refused")
		},
	})

	report, err := ProbeStatus(path)
	if err == nil || !strings.Contains(err.Error(), "peer refused") {
		t.Fatalf("ProbeStatus error = %v, want the Hello refusal", err)
	}
	if report != (StatusReport{}) {
		t.Errorf("report = %+v, want the zero value when Hello fails", report)
	}
}

// TestProbeStatusReportsAStatusFailure checks that a Broker that answers Hello
// but fails Status is an error, not a successful reading.
func TestProbeStatusReportsAStatusFailure(t *testing.T) {
	path := fakelocal.SocketPath(t)
	fakelocal.Start(t, path, fakelocal.Handlers{
		Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
			return nil, errors.New("status unavailable")
		},
	})

	report, err := ProbeStatus(path)
	if err == nil || !strings.Contains(err.Error(), "status unavailable") {
		t.Fatalf("ProbeStatus error = %v, want the Status failure", err)
	}
	if report != (StatusReport{}) {
		t.Errorf("report = %+v, want the zero value when Status fails", report)
	}
}

// TestProbeStatusNoHelloReadsStatusWithoutHello checks that the Hello-less probe
// reads the version from Status and sends no Hello, so a Broker that would
// refuse the Hello still answers it.
func TestProbeStatusNoHelloReadsStatusWithoutHello(t *testing.T) {
	path := fakelocal.SocketPath(t)
	var hellos atomic.Int64
	fakelocal.Start(t, path, fakelocal.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			hellos.Add(1)
			return nil, fakelocal.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH,
				Message: "local protocol version 1 is not supported by this Broker (version 2); restart the Broker",
			})
		},
		Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
			return &localpb.StatusResponse{CurrentVersion: "v0.7.2"}, nil
		},
	})

	report, err := ProbeStatusNoHello(path)
	if err != nil {
		t.Fatalf("ProbeStatusNoHello: %v", err)
	}
	if report.CurrentVersion != "0.7.2" {
		t.Errorf("CurrentVersion = %q, want %q", report.CurrentVersion, "0.7.2")
	}
	if report.Degraded {
		t.Error("Degraded = true for a normally running Broker")
	}
	if got := hellos.Load(); got != 0 {
		t.Errorf("the Broker received %d Hello calls, want none", got)
	}
}

// TestProbeStatusNoHelloReportsAStatusFailure checks that a failed Status read
// is an error, not a successful reading.
func TestProbeStatusNoHelloReportsAStatusFailure(t *testing.T) {
	path := fakelocal.SocketPath(t)
	fakelocal.Start(t, path, fakelocal.Handlers{
		Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
			return nil, errors.New("status unavailable")
		},
	})

	report, err := ProbeStatusNoHello(path)
	if err == nil || !strings.Contains(err.Error(), "status unavailable") {
		t.Fatalf("ProbeStatusNoHello error = %v, want the Status failure", err)
	}
	if report != (StatusReport{}) {
		t.Errorf("report = %+v, want the zero value when Status fails", report)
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
