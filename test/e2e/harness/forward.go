package harness

import (
	"context"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
)

// ForwardSpec describes a forwarder to start on a node.
type ForwardSpec struct {
	// Listen is the TCP address the forwarder accepts connections on.
	Listen string
	// Upstream is the TCP address each accepted connection is dialed to.
	Upstream string
}

// ForwardConn is one connection a forwarder accepted.
type ForwardConn struct {
	// Remote is the downstream peer's address.
	Remote string
	// UpstreamLocal is the local address of the upstream connection.
	UpstreamLocal string
	// Accepted is the TCP accept time.
	Accepted time.Time
	// Up is the bytes copied from the downstream to the upstream.
	Up int64
	// Down is the bytes copied from the upstream to the downstream.
	Down int64
	// Open is true while the upstream is being dialed and, once connected,
	// until either direction ends. It is false after a failed dial.
	Open bool
}

// Forward is a forwarder running on a node.
type Forward struct {
	cluster *Cluster
	node    string
	id      string
	addr    string
	stopped bool
}

// forwardKey names one forwarder on the cluster.
type forwardKey struct {
	node string
	id   string
}

// StartForward starts a forwarder on node under id and stops it when the test
// ends.
func (c *Cluster) StartForward(t testing.TB, node, id string, spec ForwardSpec) *Forward {
	t.Helper()
	res, err := c.control(node).ForwardStart(context.Background(), ctl.ForwardStartRequest{
		ID:       id,
		Listen:   spec.Listen,
		Upstream: spec.Upstream,
	})
	if err != nil {
		t.Fatalf("harness: node %s: starting forwarder %q: %v", node, id, err)
		return nil
	}
	f := &Forward{cluster: c, node: node, id: id, addr: res.Addr}
	c.mu.Lock()
	if c.forwards == nil {
		c.forwards = make(map[forwardKey]*Forward)
	}
	c.forwards[forwardKey{node: node, id: id}] = f
	c.mu.Unlock()
	t.Cleanup(func() { f.Stop(t) })
	return f
}

// Forward returns the forwarder started under id on node, failing the cluster's
// test when none was started.
func (c *Cluster) Forward(node, id string) *Forward {
	c.mu.Lock()
	f := c.forwards[forwardKey{node: node, id: id}]
	c.mu.Unlock()
	if f == nil {
		c.t.Fatalf("harness: cluster %s has no forwarder %q on node %q", c.project, id, node)
		return nil
	}
	return f
}

// Addr returns the address the forwarder listens on.
func (f *Forward) Addr() string { return f.addr }

// Conns lists the forwarder's connections in accept order.
func (f *Forward) Conns(t testing.TB) []ForwardConn {
	t.Helper()
	res, err := f.cluster.control(f.node).ForwardConns(context.Background(), ctl.ForwardConnsRequest{ID: f.id})
	if err != nil {
		t.Fatalf("harness: node %s: reading forwarder %q's connections: %v", f.node, f.id, err)
		return nil
	}
	conns := make([]ForwardConn, 0, len(res.Conns))
	for _, conn := range res.Conns {
		conns = append(conns, ForwardConn{
			Remote:        conn.Remote,
			UpstreamLocal: conn.UpstreamLocal,
			Accepted:      conn.Accepted,
			Up:            conn.Up,
			Down:          conn.Down,
			Open:          conn.Open,
		})
	}
	return conns
}

// Reset resets the forwarder's connections whose directions have not both
// ended and returns how many it reset.
func (f *Forward) Reset(t testing.TB) int {
	t.Helper()
	res, err := f.cluster.control(f.node).ForwardReset(context.Background(), ctl.ForwardResetRequest{ID: f.id})
	if err != nil {
		t.Fatalf("harness: node %s: resetting forwarder %q's connections: %v", f.node, f.id, err)
		return 0
	}
	return res.Count
}

// Stop stops the forwarder. It is idempotent and also runs from the test
// cleanup.
func (f *Forward) Stop(t testing.TB) {
	t.Helper()
	if f.stopped {
		return
	}
	f.stopped = true
	// After Down there is no agent left to ask, and the forwarder went with it.
	if !f.cluster.downed() {
		if err := f.cluster.control(f.node).ForwardStop(context.Background(), ctl.ForwardStopRequest{ID: f.id}); err != nil {
			t.Fatalf("harness: node %s: stopping forwarder %q: %v", f.node, f.id, err)
		}
	}
	c := f.cluster
	c.mu.Lock()
	key := forwardKey{node: f.node, id: f.id}
	if c.forwards[key] == f {
		delete(c.forwards, key)
	}
	c.mu.Unlock()
}
