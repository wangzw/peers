package mcpserver

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/wangzw/peers/internal/broker/localpb"
)

type updateStatusServer struct {
	localpb.UnimplementedLocalServer
	respond func(ctx context.Context) (*localpb.UpdateStatusResponse, error)
}

func (s *updateStatusServer) UpdateStatus(ctx context.Context, _ *localpb.UpdateStatusRequest) (*localpb.UpdateStatusResponse, error) {
	return s.respond(ctx)
}

// startUpdateStatusServer serves the Local service over a buffer connection; a
// nil impl registers no service, so every call returns Unimplemented.
func startUpdateStatusServer(t *testing.T, impl localpb.LocalServer) *bufconn.Listener {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	if impl != nil {
		localpb.RegisterLocalServer(srv, impl)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis
}

func dialUpdateStatusServer(t *testing.T, lis *bufconn.Listener) *grpc.ClientConn {
	t.Helper()
	cc, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return cc
}

// TestQueryUpdateStatus checks that the Broker's update fields are read into
// updateStatus.
func TestQueryUpdateStatus(t *testing.T) {
	lis := startUpdateStatusServer(t, &updateStatusServer{respond: func(context.Context) (*localpb.UpdateStatusResponse, error) {
		return &localpb.UpdateStatusResponse{
			CurrentVersion:   "0.1.0",
			AvailableVersion: "0.1.1",
			ReleaseUrl:       "https://example.test/release",
		}, nil
	}})
	cc := dialUpdateStatusServer(t, lis)

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	got, err := queryUpdateStatus(ctx, localpb.NewLocalClient(cc))
	if err != nil {
		t.Fatalf("queryUpdateStatus: %v", err)
	}
	want := updateStatus{
		CurrentVersion:   "0.1.0",
		AvailableVersion: "0.1.1",
		ReleaseURL:       "https://example.test/release",
	}
	if got != want {
		t.Errorf("updateStatus = %+v, want %+v", got, want)
	}
}

// TestQueryUpdateStatusNoAvailableVersion checks a reply with no available
// version.
func TestQueryUpdateStatusNoAvailableVersion(t *testing.T) {
	lis := startUpdateStatusServer(t, &updateStatusServer{respond: func(context.Context) (*localpb.UpdateStatusResponse, error) {
		return &localpb.UpdateStatusResponse{CurrentVersion: "0.1.0"}, nil
	}})
	cc := dialUpdateStatusServer(t, lis)

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	got, err := queryUpdateStatus(ctx, localpb.NewLocalClient(cc))
	if err != nil {
		t.Fatalf("queryUpdateStatus: %v", err)
	}
	if got.CurrentVersion != "0.1.0" || got.AvailableVersion != "" {
		t.Errorf("updateStatus = %+v, want current 0.1.0 and no available version", got)
	}
}

// TestQueryUpdateStatusUnimplemented checks that a Broker without UpdateStatus
// returns Unimplemented.
func TestQueryUpdateStatusUnimplemented(t *testing.T) {
	lis := startUpdateStatusServer(t, nil)
	cc := dialUpdateStatusServer(t, lis)

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	_, err := queryUpdateStatus(ctx, localpb.NewLocalClient(cc))
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("error = %v, want Unimplemented", err)
	}
}

// TestQueryUpdateStatusDeadline checks that the context deadline reaches the
// Broker call.
func TestQueryUpdateStatusDeadline(t *testing.T) {
	lis := startUpdateStatusServer(t, &updateStatusServer{respond: func(ctx context.Context) (*localpb.UpdateStatusResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}})
	cc := dialUpdateStatusServer(t, lis)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := queryUpdateStatus(ctx, localpb.NewLocalClient(cc))
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("error = %v, want DeadlineExceeded", err)
	}
}

// TestBrokerUpdateStatusCarriesTheSelectedKind checks that the system form
// reaches the hint only for a connection to the system Broker.
func TestBrokerUpdateStatusCarriesTheSelectedKind(t *testing.T) {
	for _, tc := range []struct {
		name   string
		system bool
	}{
		{"system", true},
		{"user", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lis := startUpdateStatusServer(t, &updateStatusServer{respond: func(context.Context) (*localpb.UpdateStatusResponse, error) {
				return &localpb.UpdateStatusResponse{CurrentVersion: "0.1.0", AvailableVersion: "0.1.1"}, nil
			}})
			cc := dialUpdateStatusServer(t, lis)
			source := brokerUpdateStatus(
				func(context.Context) (localpb.LocalClient, error) { return localpb.NewLocalClient(cc), nil },
				func() bool { return tc.system },
			)

			got, err := source(context.Background())
			if err != nil {
				t.Fatalf("brokerUpdateStatus: %v", err)
			}
			if got.System != tc.system || got.AvailableVersion != "0.1.1" {
				t.Errorf("updateStatus = %+v, want System=%t and 0.1.1", got, tc.system)
			}
		})
	}
}

// TestBrokerUpdateStatusWithoutConnection checks that the source fails when no
// connection can be opened.
func TestBrokerUpdateStatusWithoutConnection(t *testing.T) {
	want := errors.New("no connection")
	source := brokerUpdateStatus(func(context.Context) (localpb.LocalClient, error) {
		return nil, want
	}, func() bool { return false })
	_, err := source(context.Background())
	if !errors.Is(err, want) {
		t.Fatalf("query without a connection returned %v, want %v", err, want)
	}
}
