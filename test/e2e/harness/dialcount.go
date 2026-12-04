package harness

import (
	"testing"
	"time"
)

// DialCounter returns a function reporting the product dial attempts from's
// dial proxy has received for target since this call. A refused or held attempt
// counts; an attempt made before the call does not. The node agent's own dials
// are not counted. A target is empty (every dial), an IP (any port) or IP:port
// (that endpoint); a refused or held dial by name never connects and so has no
// Remote, which an IP target does not match, so a "never dials" assertion uses
// the empty target.
func (c *Cluster) DialCounter(t testing.TB, from, target string) func() int64 {
	t.Helper()
	proxy := c.DialProxy(t, from)
	known := map[string]bool{}
	for _, conn := range proxy.Conns(target, true) {
		known[conn.ID] = true
	}
	return func() int64 {
		var count int64
		for _, conn := range proxy.Conns(target, true) {
			if !known[conn.ID] {
				count++
			}
		}
		return count
	}
}

// DialBytes returns a function reporting the bytes carried up and down on
// from's dial proxy connections for target, including connections opened before
// the call. Agent dials are included, because the count is of bytes on the wire
// rather than of one process's dials. A target is empty (every dial), an IP (any
// port) or IP:port (that endpoint).
func (c *Cluster) DialBytes(t testing.TB, from, target string) func() (up, down int64) {
	t.Helper()
	proxy := c.DialProxy(t, from)
	return func() (up, down int64) {
		for _, conn := range proxy.ConnsIncludingAgent(target, true) {
			up += conn.BytesUp
			down += conn.BytesDown
		}
		return up, down
	}
}

// ResetConnsTo resets every open connection node's dial proxy holds for target.
// It succeeds when nothing matches and fails the test when a connection it reset
// is still listed as open afterwards; a new connection opened to the target
// after the reset is not one of them. A target is empty (every dial), an IP (any
// port) or IP:port (that endpoint).
func (c *Cluster) ResetConnsTo(t testing.TB, node, target string) {
	t.Helper()
	proxy := c.DialProxy(t, node)
	ids := resetDialConnsTo(t, proxy, []string{target})
	if len(ids) == 0 {
		return
	}
	reset := make(map[string]bool, len(ids))
	for _, id := range ids {
		reset[id] = true
	}
	deadline := time.Now().Add(connGoneBound)
	for {
		open := 0
		for _, conn := range proxy.ConnsIncludingAgent(target, true) {
			if conn.State == "open" && reset[conn.ID] {
				open++
			}
		}
		if open == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("harness: node %s: %d connections to %q are still open after the reset", node, open, target)
		}
		time.Sleep(PollInterval)
	}
}
