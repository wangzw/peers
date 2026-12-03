package termcmd

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/wangzw/peers/internal/broker/localpb"
)

const (
	statusProbeTimeout = 2 * time.Second
	statusDialTimeout  = 500 * time.Millisecond
)

// DegradedStatus is the degraded state a Broker reports through Status, as the
// service commands print it.
type DegradedStatus struct {
	// Level is the degraded degree: local only or diagnostics only.
	Level localpb.DegradedLevel
	// Step names the startup step that failed.
	Step string
	// Reason is why the step failed.
	Reason string
	// Fix tells the operator how to fix the failure.
	Fix string
}

// ProbeDegraded dials the Broker's local socket at socketPath, requires the peer
// to be root when system is true and this process's effective account otherwise,
// sends Hello with localpb.ProtocolVersion, then Status, and reports the degraded
// state; degraded is false when Status carries none.
func ProbeDegraded(socketPath string, system bool) (status DegradedStatus, degraded bool, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), statusProbeTimeout)
	defer cancel()

	abs, err := filepath.Abs(socketPath)
	if err != nil {
		return DegradedStatus{}, false, err
	}
	conn, err := grpc.NewClient("unix://"+abs,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) {
			return dialStatusSocket(ctx, address, system)
		}),
	)
	if err != nil {
		return DegradedStatus{}, false, err
	}
	defer func() { _ = conn.Close() }()

	client := localpb.NewLocalClient(conn)
	if _, err := client.Hello(ctx, &localpb.HelloRequest{ProtocolVersion: localpb.ProtocolVersion}); err != nil {
		return DegradedStatus{}, false, err
	}
	resp, err := client.Status(ctx, &localpb.StatusRequest{})
	if err != nil {
		return DegradedStatus{}, false, err
	}
	d := resp.GetDegraded()
	if d == nil {
		return DegradedStatus{}, false, nil
	}
	return DegradedStatus{
		Level:  d.GetLevel(),
		Step:   d.GetStep(),
		Reason: d.GetReason(),
		Fix:    d.GetFix(),
	}, true, nil
}

// dialStatusSocket reads the peer's account before gRPC sends a byte, so a
// socket taken over by another account is never asked for its status.
func dialStatusSocket(ctx context.Context, address string, system bool) (net.Conn, error) {
	path := socketPathFromAddress(address)
	d := net.Dialer{Timeout: statusDialTimeout}
	conn, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, err
	}
	uid, err := statusPeerUID(conn)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("cannot read the peer credentials of %s: %w", path, err)
	}
	if !statusPeerAllowed(system, uid) {
		_ = conn.Close()
		return nil, fmt.Errorf("the Broker socket %s is served by uid %d, not %s", path, uid, statusPeerWant(system))
	}
	return conn, nil
}

func socketPathFromAddress(address string) string {
	if path, ok := strings.CutPrefix(address, "unix://"); ok {
		return path
	}
	if path, ok := strings.CutPrefix(address, "unix:"); ok {
		return path
	}
	return address
}

func statusPeerAllowed(system bool, uid uint32) bool {
	if system {
		return uid == 0
	}
	return uid == uint32(os.Geteuid())
}

func statusPeerWant(system bool) string {
	if system {
		return "root"
	}
	return fmt.Sprintf("this account (%d)", os.Geteuid())
}
