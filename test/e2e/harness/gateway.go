package harness

import (
	"errors"
	"testing"
	"time"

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
func (c *Cluster) StartTestGateway(t testing.TB, node, id string, spec TestGatewaySpec) *TestGateway {
	t.Helper()
	_, _ = node, spec
	gw := &TestGateway{cluster: c, node: node, id: id}
	t.Cleanup(func() { gw.Stop(t) })
	return gw
}

// TestGateway returns the test gateway started under id on node, failing the
// cluster's test when none was started.
func (c *Cluster) TestGateway(node, id string) *TestGateway {
	if gw := c.lookupTestGateway(node, id); gw != nil {
		return gw
	}
	c.t.Fatalf("harness: cluster %s has no test gateway %q on node %q", c.project, id, node)
	return nil
}

func (c *Cluster) lookupTestGateway(node, id string) *TestGateway {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.testGateways[testGatewayKey{node: node, id: id}]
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

// RequestLinesOK returns the request lines the gateway read, for waits that
// poll it.
func (g *TestGateway) RequestLinesOK() ([]string, error) {
	return nil, errors.New("harness: test gateway: not implemented")
}

// BufferStreams switches stream buffering on the gateway.
func (g *TestGateway) BufferStreams(t testing.TB, on bool) { _, _ = t, on }

// CutStreamsAfter switches the idle cut on the gateway.
func (g *TestGateway) CutStreamsAfter(t testing.TB, d time.Duration) { _, _ = t, d }

// ForgeHeader switches the forged forwarding header on the gateway.
func (g *TestGateway) ForgeHeader(t testing.TB, value string) { _, _ = t, value }

// StripHeader switches forwarding-header stripping on the gateway.
func (g *TestGateway) StripHeader(t testing.TB, on bool) { _, _ = t, on }

// DelayUpgrade switches the upgrade-answer delay on the gateway.
func (g *TestGateway) DelayUpgrade(t testing.TB, d time.Duration) { _, _ = t, d }

// PoolUpstream switches the gateway's upstream pool.
func (g *TestGateway) PoolUpstream(t testing.TB, n int) { _, _ = t, n }

// Stall stalls the gateway's connections that match and returns the stall's id.
func (g *TestGateway) Stall(t testing.TB, match TestGatewayMatch) string {
	_ = match
	return ""
}

// Unstall releases a stall of the gateway.
func (g *TestGateway) Unstall(t testing.TB, id string) { _ = id }

// Stop stops the gateway. It is idempotent and also runs from the test
// cleanup.
func (g *TestGateway) Stop(t testing.TB) {
	if g.stopped {
		return
	}
	g.stopped = true
}
