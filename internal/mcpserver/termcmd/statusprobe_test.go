package termcmd

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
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

// TestStatusProbeRejectsForeignPeer checks that the status probe rejects a
// socket served by another account.
func TestStatusProbeRejectsForeignPeer(t *testing.T) {
	sock := startFakeLocal(t, nil)
	me := uint32(os.Geteuid())
	statusPeerUID = func(net.Conn) (uint32, error) { return me + 1, nil }
	t.Cleanup(func() { statusPeerUID = systemPeerUID })

	state, degraded, err := ProbeDegraded(sock, false)
	if err == nil {
		t.Fatal("ProbeDegraded accepted a socket served by another account")
	}
	if degraded {
		t.Error("degraded = true for a socket that must be rejected")
	}
	if state != (DegradedStatus{}) {
		t.Errorf("state = %+v, want the zero value for a rejected socket", state)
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

// TestStatusPeerAllowed checks which accounts may answer the status probe on
// system and user sockets.
func TestStatusPeerAllowed(t *testing.T) {
	me := uint32(os.Geteuid())
	foreign := me + 1
	tests := []struct {
		name   string
		system bool
		uid    uint32
		want   bool
	}{
		{"system socket served by root", true, 0, true},
		{"system socket served by another account", true, foreign, false},
		{"darwin system socket served by root", true, 0, true},
		{"darwin system socket served by this account", true, me, me == 0},
		{"user socket served by this account", false, me, true},
		{"user socket served by another account", false, foreign, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := statusPeerAllowed(tt.system, tt.uid); got != tt.want {
				t.Errorf("statusPeerAllowed(%t, %d) = %t, want %t", tt.system, tt.uid, got, tt.want)
			}
		})
	}
}

// TestDialStatusSocketReportsUnreadablePeerCredentials checks that a socket
// whose peer account cannot be read is closed and reported, not handed to gRPC.
func TestDialStatusSocketReportsUnreadablePeerCredentials(t *testing.T) {
	sock := socktest.Path(t, "unreadable.sock")
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen on %s: %v", sock, err)
	}
	t.Cleanup(func() { _ = lis.Close() })

	credErr := errors.New("no peer credentials")
	statusPeerUID = func(net.Conn) (uint32, error) { return 0, credErr }
	t.Cleanup(func() { statusPeerUID = systemPeerUID })

	conn, err := dialStatusSocket(context.Background(), "unix://"+sock, false)
	if conn != nil {
		_ = conn.Close()
		t.Error("dialStatusSocket returned a connection whose peer account could not be read")
	}
	if !errors.Is(err, credErr) {
		t.Fatalf("dialStatusSocket error = %v, want %v", err, credErr)
	}
	if !strings.Contains(err.Error(), "cannot read the peer credentials of "+sock) {
		t.Errorf("dialStatusSocket error = %q, want it to name the socket", err)
	}
}

// TestSocketPathFromAddress covers every shape gRPC may hand the dialer: the
// two Unix prefixes are stripped, and anything else is already a path.
func TestSocketPathFromAddress(t *testing.T) {
	cases := []struct{ in, want string }{
		{"unix:///tmp/peers/broker.sock", "/tmp/peers/broker.sock"},
		{"unix:/tmp/peers/broker.sock", "/tmp/peers/broker.sock"},
		{"/tmp/peers/broker.sock", "/tmp/peers/broker.sock"},
		{"dns:///broker:17443", "dns:///broker:17443"},
	}
	for _, tc := range cases {
		if got := socketPathFromAddress(tc.in); got != tc.want {
			t.Errorf("socketPathFromAddress(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// TestStatusPeerWantNamesTheExpectedAccount pins the account named in the
// rejection error: root for a system socket, the effective account otherwise.
func TestStatusPeerWantNamesTheExpectedAccount(t *testing.T) {
	if got := statusPeerWant(true); got != "root" {
		t.Errorf("statusPeerWant(system) = %q, want root", got)
	}
	if got, want := statusPeerWant(false), fmt.Sprintf("this account (%d)", os.Geteuid()); got != want {
		t.Errorf("statusPeerWant(user) = %q, want %q", got, want)
	}
}

// TestProbeDegradedRefusesNonRootOnASystemSocket checks that a system socket
// served by this non-root account is refused with the not-root text.
func TestProbeDegradedRefusesNonRootOnASystemSocket(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("this test needs a non-root account")
	}
	sock := startFakeLocal(t, nil)

	state, degraded, err := ProbeDegraded(sock, true)
	if err == nil {
		t.Fatal("ProbeDegraded accepted a system socket served by this account")
	}
	if !strings.Contains(err.Error(), "not root") {
		t.Errorf("ProbeDegraded error = %q, want it to name root", err)
	}
	if degraded {
		t.Error("degraded = true for a socket that must be rejected")
	}
	if state != (DegradedStatus{}) {
		t.Errorf("state = %+v, want the zero value for a rejected socket", state)
	}
}

// TestProbeDegradedRefusesAnotherAccountOnAUserSocket checks that a user socket
// served by another uid is refused with the this-account text.
func TestProbeDegradedRefusesAnotherAccountOnAUserSocket(t *testing.T) {
	sock := startFakeLocal(t, nil)
	me := uint32(os.Geteuid())
	statusPeerUID = func(net.Conn) (uint32, error) { return me + 1, nil }
	t.Cleanup(func() { statusPeerUID = systemPeerUID })

	state, degraded, err := ProbeDegraded(sock, false)
	if err == nil {
		t.Fatal("ProbeDegraded accepted a user socket served by another account")
	}
	if want := fmt.Sprintf("not this account (%d)", me); !strings.Contains(err.Error(), want) {
		t.Errorf("ProbeDegraded error = %q, want it to contain %q", err, want)
	}
	if degraded {
		t.Error("degraded = true for a socket that must be rejected")
	}
	if state != (DegradedStatus{}) {
		t.Errorf("state = %+v, want the zero value for a rejected socket", state)
	}
}
