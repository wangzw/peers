package termcmd

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func addressFingerprint(b []byte) [32]byte {
	var fp [32]byte
	copy(fp[:], b)
	return fp
}

// TestLocalAddressBrokerReturnsStatusIdentity checks that LocalAddressBroker
// performs the version handshake and returns the alias and fingerprint Status
// reports.
func TestLocalAddressBrokerReturnsStatusIdentity(t *testing.T) {
	path := peerstest.SocketPath(t)
	fp := bytes.Repeat([]byte{0xab}, 32)
	srv := peerstest.Start(t, path, peerstest.Handlers{
		Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
			return &localpb.StatusResponse{Alias: "host-a", Fingerprint: fp}, nil
		},
	})

	got, err := LocalAddressBroker(t.Context(), fixedSelector(path))
	if err != nil {
		t.Fatalf("LocalAddressBroker: %v", err)
	}
	want := AddressBroker{Alias: "host-a", Fingerprint: addressFingerprint(fp)}
	if got != want {
		t.Errorf("LocalAddressBroker = %+v, want %+v", got, want)
	}
	if n := methodCalls(srv, "Hello"); n != 1 {
		t.Errorf("Hello calls = %d, want 1", n)
	}
	if n := methodCalls(srv, "Status"); n != 1 {
		t.Errorf("Status calls = %d, want 1", n)
	}
}

// TestLocalAddressBrokerAcceptsLocalOnlyDegradedStatus checks that a local-only
// degraded Status reply carries a 32-byte fingerprint and succeeds.
func TestLocalAddressBrokerAcceptsLocalOnlyDegradedStatus(t *testing.T) {
	path := peerstest.SocketPath(t)
	fp := bytes.Repeat([]byte{0xcd}, 32)
	peerstest.Start(t, path, peerstest.Handlers{
		Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
			return &localpb.StatusResponse{
				Alias:       "host-a",
				Fingerprint: fp,
				Degraded: &localpb.DegradedState{
					Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
					Reason: "listen address unavailable",
					Fix:    "change broker.listen",
				},
			}, nil
		},
	})

	got, err := LocalAddressBroker(t.Context(), fixedSelector(path))
	if err != nil {
		t.Fatalf("LocalAddressBroker: %v", err)
	}
	want := AddressBroker{Alias: "host-a", Fingerprint: addressFingerprint(fp)}
	if got != want {
		t.Errorf("LocalAddressBroker = %+v, want %+v", got, want)
	}
}

// TestLocalAddressBrokerStatusKeepsTheUnaryTimeout checks that LocalAddressBroker
// answers Status under UnaryTimeout, so the Broker sees more than 3 seconds left.
func TestLocalAddressBrokerStatusKeepsTheUnaryTimeout(t *testing.T) {
	path := peerstest.SocketPath(t)
	remaining := make(chan time.Duration, 1)
	peerstest.Start(t, path, peerstest.Handlers{
		Status: func(ctx context.Context, _ *localpb.StatusRequest) (*localpb.StatusResponse, error) {
			deadline, ok := ctx.Deadline()
			if !ok {
				remaining <- -1
			} else {
				remaining <- time.Until(deadline)
			}
			return &localpb.StatusResponse{Alias: "host-a", Fingerprint: bytes.Repeat([]byte{0xab}, 32)}, nil
		},
	})

	if _, err := LocalAddressBroker(t.Context(), fixedSelector(path)); err != nil {
		t.Fatalf("LocalAddressBroker: %v", err)
	}
	if got := <-remaining; got <= 3*time.Second {
		t.Errorf("Status reached the Broker with %s left, want more than 3s", got)
	}
}

// TestLocalAddressBrokerStopsBeforeStatusOnVersionMismatch checks that a
// mismatched local protocol version is reported and Status is not called.
func TestLocalAddressBrokerStopsBeforeStatusOnVersionMismatch(t *testing.T) {
	path := peerstest.SocketPath(t)
	srv := peerstest.Start(t, path, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return &localpb.HelloResponse{ProtocolVersion: 2}, nil
		},
	})

	got, err := LocalAddressBroker(t.Context(), fixedSelector(path))
	var vm *VersionMismatchError
	if !errors.As(err, &vm) {
		t.Fatalf("LocalAddressBroker error = %v, want *VersionMismatchError", err)
	}
	if got != (AddressBroker{}) {
		t.Errorf("LocalAddressBroker = %+v, want zero value", got)
	}
	if n := methodCalls(srv, "Status"); n != 0 {
		t.Errorf("Status calls = %d, want 0", n)
	}
}

// TestLocalAddressBrokerRejectsMissingOrWrongFingerprint checks that a
// degraded reply and a fingerprint other than 32 bytes are errors naming
// peers-broker status.
func TestLocalAddressBrokerRejectsMissingOrWrongFingerprint(t *testing.T) {
	cases := []struct {
		name string
		resp *localpb.StatusResponse
	}{
		{
			name: "degraded diagnostics only",
			resp: &localpb.StatusResponse{
				Alias: "host-a",
				Degraded: &localpb.DegradedState{
					Level:  localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY,
					Reason: "config parse failed",
					Fix:    "fix the config",
				},
			},
		},
		{"no fingerprint", &localpb.StatusResponse{Alias: "host-a"}},
		{"short fingerprint", &localpb.StatusResponse{Alias: "host-a", Fingerprint: bytes.Repeat([]byte{0xab}, 31)}},
		{"long fingerprint", &localpb.StatusResponse{Alias: "host-a", Fingerprint: bytes.Repeat([]byte{0xab}, 33)}},
	}
	want := "the Broker reports no fingerprint; peers-broker status shows why"
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			peerstest.Start(t, path, peerstest.Handlers{
				Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
					return tc.resp, nil
				},
			})

			got, err := LocalAddressBroker(t.Context(), fixedSelector(path))
			if err == nil || err.Error() != want {
				t.Fatalf("LocalAddressBroker error = %v, want %q", err, want)
			}
			if got != (AddressBroker{}) {
				t.Errorf("LocalAddressBroker = %+v, want zero value", got)
			}
		})
	}
}

// TestPairedAddressBrokersKeepsOrderAndSkipsNonPeers checks that
// PairedAddressBrokers returns paired entries with a 32-byte fingerprint in the
// Broker's order rather than fingerprint order, and drops non-peer and
// short-fingerprint entries.
func TestPairedAddressBrokersKeepsOrderAndSkipsNonPeers(t *testing.T) {
	path := peerstest.SocketPath(t)
	fpOne := bytes.Repeat([]byte{0x03}, 32)
	fpTwo := bytes.Repeat([]byte{0x01}, 32)
	fpThree := bytes.Repeat([]byte{0x02}, 32)
	srv := peerstest.Start(t, path, peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{Brokers: []*localpb.BrokerInfo{
				{Alias: "one", Fingerprint: fpOne, IsPeer: true},
				{Alias: "card", Fingerprint: bytes.Repeat([]byte{0x04}, 32), IsPeer: false},
				{Alias: "short", Fingerprint: bytes.Repeat([]byte{0x05}, 8), IsPeer: true},
				{Alias: "two", Fingerprint: fpTwo, IsPeer: true},
				{Alias: "three", Fingerprint: fpThree, IsPeer: true},
			}}, nil
		},
	})

	got, err := PairedAddressBrokers(t.Context(), fixedSelector(path))
	if err != nil {
		t.Fatalf("PairedAddressBrokers: %v", err)
	}
	want := []AddressBroker{
		{Alias: "one", Fingerprint: addressFingerprint(fpOne)},
		{Alias: "two", Fingerprint: addressFingerprint(fpTwo)},
		{Alias: "three", Fingerprint: addressFingerprint(fpThree)},
	}
	if !slices.Equal(got, want) {
		t.Errorf("PairedAddressBrokers = %+v, want %+v", got, want)
	}
	if n := methodCalls(srv, "ListBrokers"); n != 1 {
		t.Errorf("ListBrokers calls = %d, want 1", n)
	}
}

// TestPairedAddressBrokersBrokerDegraded checks that a BROKER_DEGRADED error
// from ListBrokers gives RunPeerList's text.
func TestPairedAddressBrokersBrokerDegraded(t *testing.T) {
	path := peerstest.SocketPath(t)
	fail, err := status.New(codes.FailedPrecondition, "config parse failed").WithDetails(&localpb.ErrorDetail{
		Code:    localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED,
		Message: "config parse failed",
	})
	if err != nil {
		t.Fatalf("building the error detail: %v", err)
	}
	peerstest.Start(t, path, peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return nil, fail.Err()
		},
	})

	got, err := PairedAddressBrokers(t.Context(), fixedSelector(path))
	want := "the Broker cannot list other Brokers while it runs degraded (diagnostics only); run peers-broker status for the reason and the fix"
	if err == nil || err.Error() != want {
		t.Fatalf("PairedAddressBrokers error = %v, want %q", err, want)
	}
	if got != nil {
		t.Errorf("PairedAddressBrokers = %+v, want nil on error", got)
	}
}

func addressBrokerErrorCases() []struct {
	name string
	err  error
	want string
} {
	return []struct {
		name string
		err  error
		want string
	}{
		{
			name: "permission denied",
			err: peerstest.ErrorStatus(codes.PermissionDenied, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED,
				Message: "the test account may not read it",
			}),
			want: "permission_denied: the test account may not read it",
		},
		{
			name: "unavailable",
			err:  status.Error(codes.Unavailable, "the Broker is going away"),
			want: "cannot reach the Broker: the Broker is going away",
		},
	}
}

// TestLocalAddressBrokerBrokerErrors checks that Broker errors from Status are
// described like the other terminal commands.
func TestLocalAddressBrokerBrokerErrors(t *testing.T) {
	for _, tc := range addressBrokerErrorCases() {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			peerstest.Start(t, path, peerstest.Handlers{
				Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
					return nil, tc.err
				},
			})

			got, err := LocalAddressBroker(t.Context(), fixedSelector(path))
			if err == nil || err.Error() != tc.want {
				t.Fatalf("LocalAddressBroker error = %v, want %q", err, tc.want)
			}
			if got != (AddressBroker{}) {
				t.Errorf("LocalAddressBroker = %+v, want zero value", got)
			}
		})
	}
}

// TestPairedAddressBrokersBrokerErrors checks that Broker errors from
// ListBrokers are described like the other terminal commands.
func TestPairedAddressBrokersBrokerErrors(t *testing.T) {
	for _, tc := range addressBrokerErrorCases() {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			peerstest.Start(t, path, peerstest.Handlers{
				ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
					return nil, tc.err
				},
			})

			got, err := PairedAddressBrokers(t.Context(), fixedSelector(path))
			if err == nil || err.Error() != tc.want {
				t.Fatalf("PairedAddressBrokers error = %v, want %q", err, tc.want)
			}
			if got != nil {
				t.Errorf("PairedAddressBrokers = %+v, want nil on error", got)
			}
		})
	}
}

// TestAddressBrokerReadsCannotReachBroker checks that both reads report an
// unreachable Broker with dial's text.
func TestAddressBrokerReadsCannotReachBroker(t *testing.T) {
	const noBroker = "no Broker is available for this account"
	selectorError := func(context.Context) (string, Dialer, error) {
		return "", nil, errors.New(noBroker)
	}
	missingPath := socktest.Path(t, "missing.sock")

	reads := []struct {
		name string
		run  func(ctx context.Context, sel Selector) error
	}{
		{"LocalAddressBroker", func(ctx context.Context, sel Selector) error {
			_, err := LocalAddressBroker(ctx, sel)
			return err
		}},
		{"PairedAddressBrokers", func(ctx context.Context, sel Selector) error {
			_, err := PairedAddressBrokers(ctx, sel)
			return err
		}},
	}
	for _, read := range reads {
		t.Run(read.name+"/selector error", func(t *testing.T) {
			err := read.run(t.Context(), selectorError)
			if want := "cannot reach the Broker: " + noBroker; err == nil || err.Error() != want {
				t.Fatalf("%s error = %v, want %q", read.name, err, want)
			}
		})
		t.Run(read.name+"/missing socket", func(t *testing.T) {
			err := within(t, eventTimeout, func() error {
				return read.run(t.Context(), fixedSelector(missingPath))
			})
			if err == nil {
				t.Fatalf("%s returned nil, want an error", read.name)
			}
			if prefix := "cannot reach the Broker at " + missingPath; !strings.HasPrefix(err.Error(), prefix) {
				t.Errorf("%s error = %q, want it to start with %q", read.name, err, prefix)
			}
		})
	}
}

// TestAddressBrokerReadsCloseConnection checks that both reads close the
// connection they dialed.
func TestAddressBrokerReadsCloseConnection(t *testing.T) {
	fp := bytes.Repeat([]byte{0xab}, 32)
	reads := []struct {
		name   string
		client func() *stubLocalClient
		run    func(ctx context.Context, sel Selector) error
	}{
		{
			name: "LocalAddressBroker",
			client: func() *stubLocalClient {
				return &stubLocalClient{status: &localpb.StatusResponse{Alias: "host-a", Fingerprint: fp}}
			},
			run: func(ctx context.Context, sel Selector) error {
				_, err := LocalAddressBroker(ctx, sel)
				return err
			},
		},
		{
			name: "PairedAddressBrokers",
			client: func() *stubLocalClient {
				return &stubLocalClient{list: &localpb.ListBrokersResponse{Brokers: []*localpb.BrokerInfo{
					{Alias: "one", Fingerprint: fp, IsPeer: true},
				}}}
			},
			run: func(ctx context.Context, sel Selector) error {
				_, err := PairedAddressBrokers(ctx, sel)
				return err
			},
		},
	}
	for _, read := range reads {
		t.Run(read.name, func(t *testing.T) {
			var conn *grpc.ClientConn
			sel := func(context.Context) (string, Dialer, error) {
				return "stub.sock", func() (*grpc.ClientConn, localpb.LocalClient, error) {
					cc, err := grpc.NewClient("unix://"+peerstest.SocketPath(t),
						grpc.WithTransportCredentials(insecure.NewCredentials()))
					if err != nil {
						return nil, nil, err
					}
					conn = cc
					return cc, read.client(), nil
				}, nil
			}
			if err := read.run(t.Context(), sel); err != nil {
				t.Fatalf("%s: %v", read.name, err)
			}
			if conn == nil {
				t.Fatal("the selector's dialer did not run")
			}
			if state := conn.GetState(); state != connectivity.Shutdown {
				t.Errorf("connection state = %s, want %s", state, connectivity.Shutdown)
			}
		})
	}
}
