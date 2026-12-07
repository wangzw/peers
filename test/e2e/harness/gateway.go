package harness

import (
	"context"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestGatewaySpec describes a test gateway to start on a node.
type TestGatewaySpec struct {
	// Listen is the TLS address the gateway accepts clients on; port 0 picks one.
	Listen string
	// Upstream is the plain HTTP upstream's host:port.
	Upstream string
	// Header is the forwarding header's name; empty means X-Forwarded-For.
	Header string
	// Hosts lists further certificate names beyond the node's address on net
	// and its name.
	Hosts []string
	// Leaf, when non-nil, is the certificate the gateway presents instead of one
	// issued by Cluster.CA.
	Leaf *node.Leaf
}

// TestGatewayMatch selects a gateway's open connections; an empty field matches
// anything.
type TestGatewayMatch struct {
	// Path matches the request path by prefix.
	Path string
	// Remote equals the client's address as the gateway sees it.
	Remote string
}

// TestGateway is a test gateway running on a node.
type TestGateway struct {
	cluster *Cluster
	node    string
	id      string
	addr    string
	stopped bool
}

// testGatewayKey names one test gateway on the cluster.
type testGatewayKey struct {
	node string
	id   string
}

// StartTestGateway starts a test gateway on node under id and stops it when the
// test ends.
func (c *Cluster) StartTestGateway(t testing.TB, nodeName, id string, spec TestGatewaySpec) *TestGateway {
	t.Helper()
	leaf := node.Leaf{}
	if spec.Leaf != nil {
		leaf = *spec.Leaf
	} else {
		hosts := append([]string{c.Addr(nodeName, "net"), nodeName}, spec.Hosts...)
		issued, err := c.CA(t).Issue(node.LeafOptions{Hosts: hosts})
		if err != nil {
			t.Fatalf("harness: node %s: issuing the gateway certificate: %v", nodeName, err)
		}
		leaf = issued
	}
	res, err := c.control(nodeName).GatewayStart(context.Background(), ctl.GatewayStartRequest{
		ID:       id,
		Listen:   spec.Listen,
		Upstream: spec.Upstream,
		CertPEM:  leaf.CertPEM,
		KeyPEM:   leaf.KeyPEM,
		Header:   spec.Header,
	})
	if err != nil {
		t.Fatalf("harness: node %s: starting test gateway %q: %v", nodeName, id, err)
		return nil
	}
	gw := &TestGateway{cluster: c, node: nodeName, id: id, addr: res.Addr}
	c.mu.Lock()
	if c.testGateways == nil {
		c.testGateways = make(map[testGatewayKey]*TestGateway)
	}
	c.testGateways[testGatewayKey{node: nodeName, id: id}] = gw
	c.mu.Unlock()
	t.Cleanup(func() { gw.Stop(t) })
	return gw
}

// TestGateway returns the test gateway started under id on node, failing the
// cluster's test when none was started.
func (c *Cluster) TestGateway(nodeName, id string) *TestGateway {
	if gw := c.lookupTestGateway(nodeName, id); gw != nil {
		return gw
	}
	c.t.Fatalf("harness: cluster %s has no test gateway %q on node %q", c.project, id, nodeName)
	return nil
}

func (c *Cluster) lookupTestGateway(nodeName, id string) *TestGateway {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.testGateways[testGatewayKey{node: nodeName, id: id}]
}

// Addr returns the address the gateway listens on.
func (g *TestGateway) Addr() string { return g.addr }

// RequestLines returns the request lines the gateway read, failing the test on
// an error.
func (g *TestGateway) RequestLines(t testing.TB) []string {
	t.Helper()
	lines, err := g.RequestLinesOK()
	if err != nil {
		t.Fatalf("harness: node %s: reading gateway %q's request lines: %v", g.node, g.id, err)
	}
	return lines
}

// UpstreamLocalAddrs returns the local addresses of the upstream connections the
// gateway dialed, failing the test on an error.
func (g *TestGateway) UpstreamLocalAddrs(t testing.TB) []string {
	t.Helper()
	res, err := g.cluster.control(g.node).GatewayUpstreamLocals(context.Background(), ctl.GatewayIDRequest{ID: g.id})
	if err != nil {
		t.Fatalf("harness: node %s: reading gateway %q's upstream local addresses: %v", g.node, g.id, err)
	}
	return res.Addrs
}

// GatewayRequestUpstream is one request a test gateway forwarded: its request
// line, the client connection it arrived on, and the local address of the
// upstream connection that carried it.
type GatewayRequestUpstream struct {
	Line     string
	Client   string
	Upstream string
}

// RequestUpstreams returns the requests the gateway forwarded, each with the
// client it arrived from and the local address of the upstream connection that
// carried it, failing the test on an error.
func (g *TestGateway) RequestUpstreams(t testing.TB) []GatewayRequestUpstream {
	t.Helper()
	res, err := g.cluster.control(g.node).GatewayRequestUpstreams(context.Background(), ctl.GatewayIDRequest{ID: g.id})
	if err != nil {
		t.Fatalf("harness: node %s: reading gateway %q's forwarded requests: %v", g.node, g.id, err)
	}
	pairs := make([]GatewayRequestUpstream, 0, len(res.Requests))
	for _, request := range res.Requests {
		pairs = append(pairs, GatewayRequestUpstream{Line: request.Line, Client: request.Client, Upstream: request.Upstream})
	}
	return pairs
}

// UpstreamScan returns the bytes the gateway exchanged with its upstream, both
// directions, whether the recording dropped bytes at its limit, and, for each
// needle, whether the recorded prefix holds it.
func (g *TestGateway) UpstreamScan(t testing.TB, needles []string) (int64, bool, []bool) {
	t.Helper()
	return g.upstreamScan(t, needles, false)
}

// UpstreamWebSocketScan is UpstreamScan, also decoding every WebSocket frame
// payload before searching.
func (g *TestGateway) UpstreamWebSocketScan(t testing.TB, needles []string) (int64, bool, []bool) {
	t.Helper()
	return g.upstreamScan(t, needles, true)
}

func (g *TestGateway) upstreamScan(t testing.TB, needles []string, webSockets bool) (int64, bool, []bool) {
	t.Helper()
	res, err := g.cluster.control(g.node).GatewayUpstream(context.Background(), ctl.GatewayUpstreamRequest{ID: g.id, Needles: needles, WebSockets: webSockets})
	if err != nil {
		t.Fatalf("harness: node %s: scanning gateway %q's upstream: %v", g.node, g.id, err)
	}
	return res.Bytes, res.Truncated, res.Found
}

// Log returns the gateway's access log, failing the test on an error.
func (g *TestGateway) Log(t testing.TB) []byte {
	t.Helper()
	res, err := g.cluster.control(g.node).GatewayLog(context.Background(), ctl.GatewayIDRequest{ID: g.id})
	if err != nil {
		t.Fatalf("harness: node %s: reading gateway %q's log: %v", g.node, g.id, err)
	}
	return res.Log
}

// RequestLinesOK returns the request lines the gateway read, for waits that
// poll it.
func (g *TestGateway) RequestLinesOK() ([]string, error) {
	res, err := g.cluster.control(g.node).GatewayRequests(context.Background(), ctl.GatewayIDRequest{ID: g.id})
	if err != nil {
		return nil, err
	}
	return res.Lines, nil
}

// BufferStreams switches stream buffering on the gateway.
func (g *TestGateway) BufferStreams(t testing.TB, on bool) {
	t.Helper()
	g.apply(t, "buffering", g.cluster.control(g.node).GatewayBuffer(context.Background(), ctl.GatewayBufferRequest{ID: g.id, On: on}))
}

// CutStreamsAfter switches the idle cut on the gateway.
func (g *TestGateway) CutStreamsAfter(t testing.TB, d time.Duration) {
	t.Helper()
	g.apply(t, "the idle cut", g.cluster.control(g.node).GatewayCut(context.Background(), ctl.GatewayCutRequest{ID: g.id, IdleMS: d.Milliseconds()}))
}

// ForgeHeader switches the forged forwarding header on the gateway.
func (g *TestGateway) ForgeHeader(t testing.TB, value string) {
	t.Helper()
	g.apply(t, "forging the header", g.cluster.control(g.node).GatewayForge(context.Background(), ctl.GatewayForgeRequest{ID: g.id, Value: value}))
}

// StripHeader switches forwarding-header stripping on the gateway.
func (g *TestGateway) StripHeader(t testing.TB, on bool) {
	t.Helper()
	g.apply(t, "stripping the header", g.cluster.control(g.node).GatewayStrip(context.Background(), ctl.GatewayStripRequest{ID: g.id, On: on}))
}

// DelayUpgrade switches the upgrade-answer delay on the gateway.
func (g *TestGateway) DelayUpgrade(t testing.TB, d time.Duration) {
	t.Helper()
	g.apply(t, "the upgrade delay", g.cluster.control(g.node).GatewayDelayUpgrade(context.Background(), ctl.GatewayDelayUpgradeRequest{ID: g.id, DelayMS: d.Milliseconds()}))
}

// PoolUpstream switches the gateway's upstream pool.
func (g *TestGateway) PoolUpstream(t testing.TB, n int) {
	t.Helper()
	g.apply(t, "the upstream pool", g.cluster.control(g.node).GatewayPool(context.Background(), ctl.GatewayPoolRequest{ID: g.id, Size: n}))
}

// Stall stalls the gateway's connections that match and returns the stall's id.
func (g *TestGateway) Stall(t testing.TB, match TestGatewayMatch) string {
	t.Helper()
	res, err := g.cluster.control(g.node).GatewayStall(context.Background(), ctl.GatewayStallRequest{
		ID:    g.id,
		Match: ctl.GatewayMatch{Path: match.Path, Remote: match.Remote},
	})
	if err != nil {
		t.Fatalf("harness: node %s: stalling gateway %q: %v", g.node, g.id, err)
		return ""
	}
	return res.Stall
}

// Unstall releases a stall of the gateway.
func (g *TestGateway) Unstall(t testing.TB, id string) {
	t.Helper()
	g.apply(t, "unstalling", g.cluster.control(g.node).GatewayUnstall(context.Background(), ctl.GatewayUnstallRequest{ID: g.id, Stall: id}))
}

// DropUntil drops requests matching dropMethod and dropPath until a request
// matching untilMethod and untilPath is recorded after the call.
func (g *TestGateway) DropUntil(t testing.TB, dropMethod, dropPath, untilMethod, untilPath string) {
	t.Helper()
	g.apply(t, "the drop rule", g.cluster.control(g.node).GatewayDrop(context.Background(), ctl.GatewayDropRequest{
		ID:          g.id,
		DropMethod:  dropMethod,
		DropPath:    dropPath,
		UntilMethod: untilMethod,
		UntilPath:   untilPath,
	}))
}

// ClearDrop removes the DropUntil rule.
func (g *TestGateway) ClearDrop(t testing.TB) {
	t.Helper()
	g.apply(t, "the drop rule", g.cluster.control(g.node).GatewayClearDrop(context.Background(), ctl.GatewayIDRequest{ID: g.id}))
}

// apply fails the test when a gateway control returns an error.
func (g *TestGateway) apply(t testing.TB, what string, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("harness: node %s: changing %s on gateway %q: %v", g.node, what, g.id, err)
	}
}

// Stop stops the gateway. It is idempotent and also runs from the test
// cleanup.
func (g *TestGateway) Stop(t testing.TB) {
	t.Helper()
	if g.stopped {
		return
	}
	g.stopped = true
	// After Down there is no agent left to ask, and the gateway went with it.
	if !g.cluster.downed() {
		if err := g.cluster.control(g.node).GatewayStop(context.Background(), ctl.GatewayIDRequest{ID: g.id}); err != nil {
			t.Fatalf("harness: node %s: stopping test gateway %q: %v", g.node, g.id, err)
		}
	}
	c := g.cluster
	c.mu.Lock()
	key := testGatewayKey{node: g.node, id: g.id}
	if c.testGateways[key] == g {
		delete(c.testGateways, key)
	}
	c.mu.Unlock()
}
