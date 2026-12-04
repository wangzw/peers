package harness

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/wangzw/peers/test/e2e/ctl"
)

// Interceptor is the TLS-terminating relay a scenario runs in a node's agent.
type Interceptor struct {
	node   string
	client *ctl.Client
}

// StartInterceptor starts the TLS-terminating relay in node's agent on listen
// and forwards every accepted stream to upstream. The relay belongs to the
// agent, which closes it when its process ends, so the cleanup only releases
// the interceptor's own control connection.
func (c *Cluster) StartInterceptor(t testing.TB, node, listen, upstream string) *Interceptor {
	t.Helper()
	client := ctl.Dial(filepath.Join(c.CTLDir(t, node), "ctl.sock"))
	if err := client.RelayStart(context.Background(), ctl.RelayStartRequest{
		Listen:   listen,
		Upstream: upstream,
	}); err != nil {
		client.Close()
		t.Fatalf("harness: node %s: starting the interceptor: %v", node, err)
		return nil
	}
	t.Cleanup(client.Close)
	return &Interceptor{node: node, client: client}
}

// Stats reports how many streams the interceptor accepted and how many frames
// it forwarded in each direction.
func (i *Interceptor) Stats(t testing.TB) (streams, framesUp, framesDown int) {
	t.Helper()
	streams, framesUp, framesDown, err := i.StatsOK()
	if err != nil {
		t.Fatalf("harness: node %s: reading the interceptor's stats: %v", i.node, err)
	}
	return streams, framesUp, framesDown
}

// StatsOK is Stats that returns the control error instead of failing the test,
// so a wait can retry a transient error.
func (i *Interceptor) StatsOK() (streams, framesUp, framesDown int, err error) {
	res, err := i.client.RelayStats(context.Background())
	if err != nil {
		return 0, 0, 0, err
	}
	return res.Streams, res.FramesUp, res.FramesDown, nil
}
