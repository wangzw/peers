// Package fakelocal provides Selector, a termcmd-compatible selector for a
// Local server at a Unix socket path, and sample data for terminal tests:
// SampleHandlers answers from SampleStatus and SampleAuditEvents,
// PeerBrokerHandlers answers ListBrokers with one paired Broker entry,
// RecordingHandlers reports the RPCs it serves, SampleStatusText and
// SampleAuditText give the expected terminal output, AuditRequests records the
// Audit limits received, and PermissionDenied builds a permission error.
package fakelocal

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// Selector returns a termcmd-compatible selector for a Server at path. The
// returned value is the unnamed function type the selector interface uses, so
// a test package that may not import localpb can assign it directly.
func Selector(path string) func(context.Context) (string, func() (*grpc.ClientConn, localpb.LocalClient, error), error) {
	return func(context.Context) (string, func() (*grpc.ClientConn, localpb.LocalClient, error), error) {
		return path, func() (*grpc.ClientConn, localpb.LocalClient, error) {
			cc, err := grpc.NewClient("unix://"+path, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return nil, nil, err
			}
			return cc, localpb.NewLocalClient(cc), nil
		}, nil
	}
}
