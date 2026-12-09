package harness

import (
	"context"
	"testing"

	"github.com/wangzw/peers/test/e2e/ctl"
)

// TestConnectProxySpec describes a user-space HTTP CONNECT proxy to start on a
// node.
type TestConnectProxySpec struct {
	// Listen is the TCP address the proxy accepts clients on; port 0 picks one.
	Listen string
	// RequireAuth is the user:password the proxy requires; empty requires none.
	RequireAuth string
	// Status answers every CONNECT with this code instead of tunneling; 0
	// tunnels.
	Status int
	// Redirect maps a CONNECT target host:port to another upstream host:port.
	Redirect map[string]string
}

// ConnectProxyRecord is one CONNECT a test proxy received.
type ConnectProxyRecord struct {
	// Target is the host:port the client asked to reach.
	Target string
	// Status is the code the proxy answered; 200 for a tunnel.
	Status int
	// HasCredentials reports whether the request carried a Proxy-Authorization
	// header.
	HasCredentials bool
}

// TestConnectProxy is a user-space HTTP CONNECT proxy running on a node.
type TestConnectProxy struct {
	cluster *Cluster
	node    string
	id      string
	addr    string
	stopped bool
}

// testConnectProxyKey names one test connect proxy on the cluster.
type testConnectProxyKey struct {
	node string
	id   string
}

// StartTestConnectProxy starts a connect proxy on node under id and stops it when
// the test ends.
func (c *Cluster) StartTestConnectProxy(t testing.TB, nodeName, id string, spec TestConnectProxySpec) *TestConnectProxy {
	t.Helper()
	res, err := c.control(nodeName).ConnectProxyStart(context.Background(), ctl.ConnectProxyStartRequest{
		ID:          id,
		Listen:      spec.Listen,
		RequireAuth: spec.RequireAuth,
		Status:      spec.Status,
		Redirect:    spec.Redirect,
	})
	if err != nil {
		t.Fatalf("harness: node %s: starting connect proxy %q: %v", nodeName, id, err)
		return nil
	}
	proxy := &TestConnectProxy{cluster: c, node: nodeName, id: id, addr: res.Addr}
	c.mu.Lock()
	if c.testConnectProxies == nil {
		c.testConnectProxies = make(map[testConnectProxyKey]*TestConnectProxy)
	}
	c.testConnectProxies[testConnectProxyKey{node: nodeName, id: id}] = proxy
	c.mu.Unlock()
	t.Cleanup(func() { proxy.Stop(t) })
	return proxy
}

// TestConnectProxy returns the connect proxy started under id on node, failing
// the cluster's test when none was started.
func (c *Cluster) TestConnectProxy(nodeName, id string) *TestConnectProxy {
	if proxy := c.lookupTestConnectProxy(nodeName, id); proxy != nil {
		return proxy
	}
	c.t.Fatalf("harness: cluster %s has no connect proxy %q on node %q", c.project, id, nodeName)
	return nil
}

func (c *Cluster) lookupTestConnectProxy(nodeName, id string) *TestConnectProxy {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.testConnectProxies[testConnectProxyKey{node: nodeName, id: id}]
}

// Addr returns the address the proxy listens on.
func (p *TestConnectProxy) Addr() string { return p.addr }

// Connects returns the CONNECT records the proxy received, failing the test on an
// error.
func (p *TestConnectProxy) Connects(t testing.TB) []ConnectProxyRecord {
	t.Helper()
	res, err := p.cluster.control(p.node).ConnectProxyConnects(context.Background(), ctl.ConnectProxyIDRequest{ID: p.id})
	if err != nil {
		t.Fatalf("harness: node %s: reading connect proxy %q's records: %v", p.node, p.id, err)
	}
	records := make([]ConnectProxyRecord, 0, len(res.Connects))
	for _, connect := range res.Connects {
		records = append(records, ConnectProxyRecord{Target: connect.Target, Status: connect.Status, HasCredentials: connect.HasCredentials})
	}
	return records
}

// Stop stops the proxy. It is idempotent and also runs from the test cleanup.
func (p *TestConnectProxy) Stop(t testing.TB) {
	t.Helper()
	if p.stopped {
		return
	}
	p.stopped = true
	// After Down there is no agent left to ask, and the proxy went with it.
	if !p.cluster.downed() {
		if err := p.cluster.control(p.node).ConnectProxyStop(context.Background(), ctl.ConnectProxyIDRequest{ID: p.id}); err != nil {
			t.Fatalf("harness: node %s: stopping connect proxy %q: %v", p.node, p.id, err)
		}
	}
	c := p.cluster
	c.mu.Lock()
	key := testConnectProxyKey{node: p.node, id: p.id}
	if c.testConnectProxies[key] == p {
		delete(c.testConnectProxies, key)
	}
	c.mu.Unlock()
}
