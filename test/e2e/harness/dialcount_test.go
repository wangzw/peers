package harness

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestDialCounterCountsNewAttempts checks that DialCounter counts attempts made
// after the call, refused and held ones included, and skips earlier attempts,
// the agent's own dials and other targets.
func TestDialCounterCountsNewAttempts(t *testing.T) {
	f := newFaultFixture(t)
	f.hostA.seed(ctl.DialProxyConn{ID: "old", Target: "10.0.0.2:17443", State: "closed", Outcome: "connected", Origin: "product"})

	counter := f.c.DialCounter(t, "hostA", "10.0.0.2")
	if got := counter(); got != 0 {
		t.Fatalf("the counter saw %d attempts before any new one, want 0", got)
	}
	f.hostA.seed(
		ctl.DialProxyConn{ID: "connected", Target: "10.0.0.2:17443", State: "open", Outcome: "connected", Origin: "product"},
		ctl.DialProxyConn{ID: "refused", Target: "10.0.0.2:17443", State: "closed", Outcome: "refused", Origin: "product"},
		ctl.DialProxyConn{ID: "held", Target: "10.0.0.2:17443", State: "held", Origin: "product"},
		ctl.DialProxyConn{ID: "agent", Target: "10.0.0.2:17443", State: "open", Outcome: "connected", Origin: "agent"},
		ctl.DialProxyConn{ID: "elsewhere", Target: "10.0.0.3:17443", State: "open", Outcome: "connected", Origin: "product"},
	)
	if got := counter(); got != 3 {
		t.Fatalf("the counter saw %d attempts, want the connected, refused and held ones", got)
	}
}

// TestDialCounterCountsAfterABaselineEntryIsForgotten checks that the counter
// compares attempt ids rather than list lengths, so a baseline attempt the
// proxy stops listing cannot hide a new one.
func TestDialCounterCountsAfterABaselineEntryIsForgotten(t *testing.T) {
	f := newFaultFixture(t)
	f.hostA.seed(
		ctl.DialProxyConn{ID: "old-closed", Target: "10.0.0.2:1", State: "closed", Origin: "product"},
		ctl.DialProxyConn{ID: "old-open", Target: "10.0.0.2:1", State: "open", Origin: "product"},
	)
	f.hostA.dropAfterList = []string{"old-closed"}

	counter := f.c.DialCounter(t, "hostA", "10.0.0.2")
	f.hostA.seed(ctl.DialProxyConn{ID: "new", Target: "10.0.0.2:1", State: "open", Origin: "product"})
	if got := counter(); got != 1 {
		t.Fatalf("the counter saw %d new attempts, want 1", got)
	}
}

// TestDialCounterTargetForms checks the three target forms: empty for every
// dial, an IP for any port and IP:port for one endpoint.
func TestDialCounterTargetForms(t *testing.T) {
	f := newFaultFixture(t)
	all := f.c.DialCounter(t, "hostA", "")
	ip := f.c.DialCounter(t, "hostA", "10.0.0.2")
	endpoint := f.c.DialCounter(t, "hostA", "10.0.0.2:2")

	f.hostA.seed(
		ctl.DialProxyConn{ID: "p1", Target: "10.0.0.2:1", State: "open", Origin: "product"},
		ctl.DialProxyConn{ID: "p2", Target: "10.0.0.2:2", State: "open", Origin: "product"},
		ctl.DialProxyConn{ID: "p3", Target: "10.0.0.3:1", State: "open", Origin: "product"},
	)
	if got := all(); got != 3 {
		t.Errorf("the empty target counted %d attempts, want 3", got)
	}
	if got := ip(); got != 2 {
		t.Errorf("the IP target counted %d attempts, want 2", got)
	}
	if got := endpoint(); got != 1 {
		t.Errorf("the IP:port target counted %d attempts, want 1", got)
	}
}

// TestDialBytesIncludesEarlierConnectionsAndAgentDials checks that DialBytes
// reports the bytes of connections opened before the call, as the byte counter
// it replaces did, and that agent dials on the same path are included.
func TestDialBytesIncludesEarlierConnectionsAndAgentDials(t *testing.T) {
	f := newFaultFixture(t)
	f.hostA.seed(
		ctl.DialProxyConn{ID: "early", Target: "10.0.0.2:17443", State: "open", Origin: "product", BytesUp: 100, BytesDown: 50},
		ctl.DialProxyConn{ID: "agent", Target: "10.0.0.2:17443", State: "open", Origin: "agent", BytesUp: 10, BytesDown: 5},
		ctl.DialProxyConn{ID: "other", Target: "10.0.0.3:17443", State: "open", Origin: "product", BytesUp: 1000},
	)

	bytes := f.c.DialBytes(t, "hostA", "10.0.0.2")
	if up, down := bytes(); up != 110 || down != 55 {
		t.Fatalf("DialBytes = %d up, %d down, want 110 and 55", up, down)
	}
	f.hostA.addBytes("early", 7, 3)
	if up, down := bytes(); up != 117 || down != 58 {
		t.Fatalf("DialBytes after more traffic = %d up, %d down, want 117 and 58", up, down)
	}
}

// TestResetConnsToResetsMatchingConnections checks that ResetConnsTo resets the
// open connections to the target and leaves the others alone.
func TestResetConnsToResetsMatchingConnections(t *testing.T) {
	f := newFaultFixture(t)
	f.hostA.seed(
		ctl.DialProxyConn{ID: "a1", Target: "10.0.0.2:17443", State: "open", Origin: "product"},
		ctl.DialProxyConn{ID: "a2", Target: "10.0.0.2:17444", State: "open", Origin: "product"},
		ctl.DialProxyConn{ID: "a3", Target: "10.0.0.3:17443", State: "open", Origin: "product"},
	)

	f.c.ResetConnsTo(t, "hostA", "10.0.0.2")

	if ids := f.hostA.resetIDs(); !slices.Equal(ids, []string{"a1", "a2"}) {
		t.Fatalf("ResetConnsTo reset %v, want a1 and a2", ids)
	}
}

// TestResetConnsToSucceedsWhenNothingMatches checks that ResetConnsTo does not
// fail when the target has no connection.
func TestResetConnsToSucceedsWhenNothingMatches(t *testing.T) {
	f := newFaultFixture(t)
	f.hostA.seed(ctl.DialProxyConn{ID: "a1", Target: "10.0.0.3:17443", State: "open", Origin: "product"})

	f.c.ResetConnsTo(t, "hostA", "10.0.0.2")

	if ids := f.hostA.resetIDs(); len(ids) != 0 {
		t.Fatalf("ResetConnsTo reset %v, want nothing", ids)
	}
}

// TestResetConnsToIgnoresARedial checks that a connection opened to the target
// after the reset is not one of the reset connections, so ResetConnsTo still
// succeeds.
func TestResetConnsToIgnoresARedial(t *testing.T) {
	f := newFaultFixture(t)
	f.hostA.seed(ctl.DialProxyConn{ID: "a1", Target: "10.0.0.2:17443", State: "open", Origin: "product"})
	f.hostA.redialOnReset = []ctl.DialProxyConn{{ID: "redial", Target: "10.0.0.2:17443", State: "open", Origin: "product"}}
	restore := shortenConnGoneBound(t, 300*time.Millisecond)
	defer restore()

	f.c.ResetConnsTo(t, "hostA", "10.0.0.2")

	if ids := f.hostA.resetIDs(); !slices.Equal(ids, []string{"a1"}) {
		t.Fatalf("ResetConnsTo reset %v, want only a1", ids)
	}
}

// TestResetConnsToFailsWhenTheConnectionRemains checks that ResetConnsTo fails
// the test when a matching connection is still listed after the reset.
func TestResetConnsToFailsWhenTheConnectionRemains(t *testing.T) {
	f := newFaultFixture(t)
	f.hostA.seed(ctl.DialProxyConn{ID: "a1", Target: "10.0.0.2:17443", State: "open", Origin: "product"})
	f.hostA.ignoreReset = true
	restore := shortenConnGoneBound(t, 300*time.Millisecond)
	defer restore()

	tb := node.NewTB("resetconns", t.TempDir())
	err := node.Guard(func() { f.c.ResetConnsTo(tb, "hostA", "10.0.0.2") })
	tb.Close()
	if err == nil {
		t.Fatal("ResetConnsTo returned; it should have failed the test when the connection stayed open")
	}
	if !strings.Contains(err.Error(), "still open after the reset") {
		t.Fatalf("ResetConnsTo failed with %q, want a still-open message", err)
	}
}
