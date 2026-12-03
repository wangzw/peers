package mcpserver

import (
	"context"

	"github.com/wangzw/peers/internal/broker/localpb"
)

// brokerUpdateStatus builds the update hint's source on the connection rule of a
// tool that needs no agent identity: the registration's open stream, or one
// opened on demand. system reports whether that connection's Broker is the
// system one, whose update is run as root.
func brokerUpdateStatus(client func(ctx context.Context) (localpb.LocalClient, error), system func() bool) updateStatusSource {
	return func(ctx context.Context) (updateStatus, error) {
		c, err := client(ctx)
		if err != nil {
			return updateStatus{}, err
		}
		result, err := queryUpdateStatus(ctx, c)
		if err != nil {
			return updateStatus{}, err
		}
		result.System = system()
		return result, nil
	}
}

func queryUpdateStatus(ctx context.Context, c localpb.LocalClient) (updateStatus, error) {
	resp, err := c.UpdateStatus(ctx, &localpb.UpdateStatusRequest{})
	if err != nil {
		return updateStatus{}, err
	}
	return updateStatus{
		CurrentVersion:   resp.GetCurrentVersion(),
		AvailableVersion: resp.GetAvailableVersion(),
		ReleaseURL:       resp.GetReleaseUrl(),
	}, nil
}
