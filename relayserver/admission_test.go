package relayserver

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeConn struct {
	remote  net.Addr
	onClose func()

	mu     sync.Mutex
	closes int
}

func newFakeConn(remote string) *fakeConn {
	return &fakeConn{remote: fakeAddr(remote)}
}

func (c *fakeConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (c *fakeConn) Write(b []byte) (int, error)      { return len(b), nil }
func (c *fakeConn) LocalAddr() net.Addr              { return fakeAddr("127.0.0.1:1") }
func (c *fakeConn) RemoteAddr() net.Addr             { return c.remote }
func (c *fakeConn) SetDeadline(time.Time) error      { return nil }
func (c *fakeConn) SetReadDeadline(time.Time) error  { return nil }
func (c *fakeConn) SetWriteDeadline(time.Time) error { return nil }

func (c *fakeConn) Close() error {
	c.mu.Lock()
	c.closes++
	onClose := c.onClose
	c.mu.Unlock()
	if onClose != nil {
		onClose()
	}
	return nil
}

func (c *fakeConn) closeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closes
}

type fakeAddr string

func (a fakeAddr) Network() string { return "tcp" }
func (a fakeAddr) String() string  { return string(a) }

func fixedClock(start time.Time) (func() time.Time, func(time.Duration)) {
	now := start
	return func() time.Time { return now }, func(d time.Duration) { now = now.Add(d) }
}

func slaConfig() admissionConfig {
	return admissionConfig{
		maxConnections:              100,
		maxUnauthenticated:          10,
		maxUnauthenticatedPerSource: 10,
		handshakeTimeout:            10 * time.Second,
	}
}

func summaryOf(t *testing.T, sums []sourceSummary, source string) sourceSummary {
	t.Helper()
	for _, s := range sums {
		if s.source == source {
			return s
		}
	}
	t.Fatalf("no summary for source %q in %+v", source, sums)
	return sourceSummary{}
}

func totalCount(sums []sourceSummary) int {
	n := 0
	for _, s := range sums {
		n += s.count
	}
	return n
}

// TestAdmissionWithinSlots checks that connections are held in slots and that
// one beyond them is refused at accept while all are inside their first second.
func TestAdmissionWithinSlots(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 2
	a := newAdmission(cfg, now)

	for i := 0; i < 2; i++ {
		conn := newFakeConn(fmt.Sprintf("192.0.2.1:%d", i+1))
		tr, ok := a.accept(conn)
		if !ok {
			t.Fatalf("connection %d refused", i)
		}
		if tr.full() {
			t.Fatalf("connection %d marked full", i)
		}
	}
	st := a.state()
	if st.connections != 2 || st.unauthenticated != 2 {
		t.Fatalf("state = %+v, want 2 open and 2 unauthenticated", st)
	}

	third := newFakeConn("192.0.2.1:3")
	if _, ok := a.accept(third); ok {
		t.Fatal("a third connection was admitted with both slots full inside the first second")
	}
	if got := third.closeCount(); got != 1 {
		t.Fatalf("refused connection closed %d times, want 1", got)
	}
	if st := a.state(); st.connections != 2 || st.unauthenticated != 2 {
		t.Fatalf("state after refusal = %+v, want 2 open and 2 unauthenticated", st)
	}
	sc := summaryOf(t, a.summaries(), "192.0.2.1")
	if sc.count != 1 || sc.reasons[reasonRefusedAtAccept] != 1 {
		t.Fatalf("summary = %+v, want one refused_at_accept", sc)
	}
}

// TestEvictionBoundary checks that a connection is refused just under one
// second old and evicted at exactly one second.
func TestEvictionBoundary(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 2
	a := newAdmission(cfg, now)

	first := newFakeConn("192.0.2.1:1")
	if _, ok := a.accept(first); !ok {
		t.Fatal("first connection refused")
	}
	second := newFakeConn("192.0.2.2:1")
	if _, ok := a.accept(second); !ok {
		t.Fatal("second connection refused")
	}

	advance(time.Second - time.Nanosecond)
	justInside := newFakeConn("192.0.2.3:1")
	if _, ok := a.accept(justInside); ok {
		t.Fatal("a connection was evicted before its first second ended")
	}
	if got := justInside.closeCount(); got != 1 {
		t.Fatalf("refused connection closed %d times, want 1", got)
	}

	advance(time.Nanosecond)
	atBoundary := newFakeConn("192.0.2.4:1")
	if _, ok := a.accept(atBoundary); !ok {
		t.Fatal("a connection exactly one second old was not evicted")
	}
	if got := first.closeCount(); got != 1 {
		t.Fatalf("evicted connection closed %d times, want 1", got)
	}
	if got := second.closeCount(); got != 0 {
		t.Fatalf("the later connection was closed %d times, want 0", got)
	}
	if st := a.state(); st.evictions != 1 {
		t.Fatalf("evictions = %d, want 1", st.evictions)
	}
}

// TestEvictionLowestLevel checks that the lowest level holding an evictable
// connection loses one.
func TestEvictionLowestLevel(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 2
	a := newAdmission(cfg, now)

	advanced := newFakeConn("192.0.2.1:1")
	advancedTracked, ok := a.accept(advanced)
	if !ok {
		t.Fatal("first connection refused")
	}
	a.advance(advancedTracked, levelReading)
	low := newFakeConn("192.0.2.2:1")
	a.accept(low)

	advance(2 * time.Second)
	a.accept(newFakeConn("192.0.2.3:1"))
	if got := low.closeCount(); got != 1 {
		t.Fatalf("the connection at the lower level was closed %d times, want 1", got)
	}
	if got := advanced.closeCount(); got != 0 {
		t.Fatalf("the connection at the higher level was closed %d times, want 0", got)
	}
}

// TestAdvanceForwardOnly checks that advancing never moves a connection back
// to a lower level.
func TestAdvanceForwardOnly(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 2
	a := newAdmission(cfg, now)

	high := newFakeConn("192.0.2.1:1")
	highTracked, ok := a.accept(high)
	if !ok {
		t.Fatal("first connection refused")
	}
	low := newFakeConn("192.0.2.2:1")
	lowTracked, ok := a.accept(low)
	if !ok {
		t.Fatal("second connection refused")
	}
	advance(2 * time.Second)
	if !a.headers(highTracked, netip.MustParseAddr("203.0.113.1")) {
		t.Fatal("headers refused the connection")
	}
	a.advance(lowTracked, levelReading)
	a.advance(highTracked, levelTLS)

	advance(time.Second)
	a.accept(newFakeConn("192.0.2.3:1"))
	if got := low.closeCount(); got != 1 {
		t.Fatalf("the connection at the lower level was closed %d times, want 1", got)
	}
	if got := high.closeCount(); got != 0 {
		t.Fatalf("the connection moved back to a lower level was evicted (%d closes)", got)
	}
}

// TestPerSourceLimitAtAccept checks the per-source limit for a peer outside the
// trusted gateways, over IPv4 and an IPv6 /64.
func TestPerSourceLimitAtAccept(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 20
	cfg.maxUnauthenticatedPerSource = 2
	a := newAdmission(cfg, now)

	for i := 0; i < 2; i++ {
		if _, ok := a.accept(newFakeConn(fmt.Sprintf("192.0.2.1:%d", i+1))); !ok {
			t.Fatalf("IPv4 connection %d refused", i)
		}
	}
	over := newFakeConn("192.0.2.1:3")
	if _, ok := a.accept(over); ok {
		t.Fatal("a third connection from one IPv4 source was admitted")
	}
	if got := over.closeCount(); got != 1 {
		t.Fatalf("refused connection closed %d times, want 1", got)
	}
	if _, ok := a.accept(newFakeConn("192.0.2.2:1")); !ok {
		t.Fatal("a connection from another IPv4 source was refused")
	}

	for i := 0; i < 2; i++ {
		if _, ok := a.accept(newFakeConn(fmt.Sprintf("[2001:db8::%d]:1", i+1))); !ok {
			t.Fatalf("IPv6 connection %d refused", i)
		}
	}
	overV6 := newFakeConn("[2001:db8::3]:1")
	if _, ok := a.accept(overV6); ok {
		t.Fatal("a third connection from one IPv6 /64 was admitted")
	}

	sums := a.summaries()
	if sc := summaryOf(t, sums, "192.0.2.1"); sc.reasons[reasonSourceLimit] != 1 {
		t.Fatalf("IPv4 summary = %+v, want one source_limit", sc)
	}
	if sc := summaryOf(t, sums, "2001:db8::/64"); sc.reasons[reasonSourceLimit] != 1 {
		t.Fatalf("IPv6 summary = %+v, want one source_limit", sc)
	}
}

// TestMaxConnections checks that max_connections admits up to 64 further
// connections to be answered relay_full and closes later ones at accept.
func TestMaxConnections(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxConnections = 2
	cfg.maxUnauthenticated = 10
	cfg.maxUnauthenticatedPerSource = 100
	a := newAdmission(cfg, now)

	for i := 0; i < 2; i++ {
		if _, ok := a.accept(newFakeConn(fmt.Sprintf("192.0.2.%d:1", i+1))); !ok {
			t.Fatalf("connection %d refused", i)
		}
	}
	for i := 0; i < maxRelayFull; i++ {
		conn := newFakeConn(fmt.Sprintf("198.51.100.%d:1", i+1))
		tr, ok := a.accept(conn)
		if !ok {
			t.Fatalf("connection %d to be answered relay_full was refused", i)
		}
		if !tr.full() {
			t.Fatalf("connection %d is not marked full", i)
		}
	}
	st := a.state()
	if st.connections != 2+maxRelayFull {
		t.Fatalf("connections = %d, want %d", st.connections, 2+maxRelayFull)
	}
	if st.unauthenticated != 2 {
		t.Fatalf("unauthenticated = %d, want 2", st.unauthenticated)
	}

	beyond := newFakeConn("203.0.113.1:1")
	if _, ok := a.accept(beyond); ok {
		t.Fatal("a connection beyond 64 relay_full connections was admitted")
	}
	if got := beyond.closeCount(); got != 1 {
		t.Fatalf("connection beyond the limit closed %d times, want 1", got)
	}
	sums := a.summaries()
	if got := totalCount(sums); got != 1 {
		t.Fatalf("counts = %d, want 1 relay_full", got)
	}
	for _, s := range sums {
		if s.reasons[reasonRelayFull] != s.count {
			t.Fatalf("summary = %+v, want every close counted relay_full", s)
		}
	}
}

// TestFullConnectionDeadline checks that a connection to be answered relay_full
// is closed by the deadline and counted relay_full.
func TestFullConnectionDeadline(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxConnections = 1
	cfg.maxUnauthenticated = 4
	cfg.maxUnauthenticatedPerSource = 100
	a := newAdmission(cfg, now)

	firstTracked, ok := a.accept(newFakeConn("192.0.2.1:1"))
	if !ok {
		t.Fatal("first connection refused")
	}
	a.authenticated(firstTracked)
	fullConn := newFakeConn("192.0.2.2:1")
	fullTracked, ok := a.accept(fullConn)
	if !ok || !fullTracked.full() {
		t.Fatal("a connection was not admitted to be answered relay_full")
	}

	advance(10*time.Second + time.Millisecond)
	a.sweep(a.now())
	if got := fullConn.closeCount(); got != 1 {
		t.Fatalf("full connection closed %d times, want 1", got)
	}
	sums := a.summaries()
	if got := totalCount(sums); got != 1 {
		t.Fatalf("counts = %d, want 1", got)
	}
	for _, s := range sums {
		if s.reasons[reasonRelayFull] != 1 {
			t.Fatalf("summary = %+v, want relay_full", s)
		}
	}
}

// TestLevel4PerSourceLimit checks that the per-source limit applies at level 4
// to the header's source for a trusted gateway and exempts the gateway's own
// address.
func TestLevel4PerSourceLimit(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	cfg.maxUnauthenticatedPerSource = 1
	cfg.trustedGateways = []netip.Prefix{netip.MustParsePrefix(testTrustedGateways)}
	a := newAdmission(cfg, now)

	first := newFakeConn("10.1.2.3:1")
	firstTracked, ok := a.accept(first)
	if !ok {
		t.Fatal("first gateway connection refused")
	}
	if !a.headers(firstTracked, netip.MustParseAddr("203.0.113.9")) {
		t.Fatal("the first connection for a client source was refused")
	}

	second := newFakeConn("10.1.2.3:2")
	secondTracked, ok := a.accept(second)
	if !ok {
		t.Fatal("second gateway connection refused at accept")
	}
	if a.headers(secondTracked, netip.MustParseAddr("203.0.113.9")) {
		t.Fatal("a second connection for one client source was admitted")
	}
	if got := second.closeCount(); got != 1 {
		t.Fatalf("refused connection closed %d times, want 1", got)
	}
	sc := summaryOf(t, a.summaries(), "203.0.113.9")
	if sc.reasons[reasonSourceLimit] != 1 {
		t.Fatalf("summary = %+v, want one source_limit under the client source", sc)
	}

	own := newFakeConn("10.4.5.6:1")
	ownTracked, ok := a.accept(own)
	if !ok {
		t.Fatal("gateway connection refused at accept")
	}
	if !a.headers(ownTracked, netip.MustParseAddr("10.4.5.6")) {
		t.Fatal("the gateway's own address was not exempt at level 4")
	}
}

// TestUntrustedHeadersChangeNoCount checks that headers changes no source for a
// peer outside the trusted gateways.
func TestUntrustedHeadersChangeNoCount(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	a := newAdmission(cfg, now)

	conn := newFakeConn("192.0.2.9:1")
	tr, ok := a.accept(conn)
	if !ok {
		t.Fatal("connection refused")
	}
	if !a.headers(tr, netip.MustParseAddr("203.0.113.50")) {
		t.Fatal("headers reported a close for an untrusted peer")
	}
	a.closed(tr, reasonPeerClosed)
	sc := summaryOf(t, a.summaries(), "192.0.2.9")
	if sc.count != 1 || sc.reasons[reasonPeerClosed] != 1 {
		t.Fatalf("summary = %+v, want the peer's source", sc)
	}
}

// TestAuthenticatedKeepsOpen checks that an authenticated connection leaves the
// slots but stays among the open connections until it closes, and counts
// nothing when it does.
func TestAuthenticatedKeepsOpen(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	a := newAdmission(cfg, now)

	conn := newFakeConn("192.0.2.1:1")
	tr, ok := a.accept(conn)
	if !ok {
		t.Fatal("connection refused")
	}
	a.authenticated(tr)
	if st := a.state(); st.connections != 1 || st.unauthenticated != 0 {
		t.Fatalf("state after authentication = %+v, want 1 open and 0 unauthenticated", st)
	}
	a.closed(tr, reasonPeerClosed)
	if st := a.state(); st.connections != 0 {
		t.Fatalf("connections after close = %d, want 0", st.connections)
	}
	if sums := a.summaries(); len(sums) != 0 {
		t.Fatalf("an authenticated connection was counted: %+v", sums)
	}

	second := newFakeConn("192.0.2.2:1")
	secondTracked, ok := a.accept(second)
	if !ok {
		t.Fatal("second connection refused")
	}
	a.closed(secondTracked, reasonPeerClosed)
	if got := totalCount(a.summaries()); got != 1 {
		t.Fatalf("counts = %d, want 1", got)
	}
}

// TestFirstReasonWins checks that only the first reason recorded for a
// connection counts.
func TestFirstReasonWins(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	a := newAdmission(cfg, now)

	tr, ok := a.accept(newFakeConn("192.0.2.1:1"))
	if !ok {
		t.Fatal("connection refused")
	}
	a.closed(tr, reasonDeadline)
	a.closed(tr, reasonPeerClosed)
	sc := summaryOf(t, a.summaries(), "192.0.2.1")
	if sc.count != 1 || sc.reasons[reasonDeadline] != 1 || sc.reasons[reasonPeerClosed] != 0 {
		t.Fatalf("summary = %+v, want one deadline and no peer_closed", sc)
	}
}

// TestDeadlineAtMostHalf checks that the base deadline applies while at most
// half of the slots are in use.
func TestDeadlineAtMostHalf(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	a := newAdmission(cfg, now)

	conns := acceptIdle(t, a, 5)
	advance(10*time.Second + 100*time.Millisecond)
	a.sweep(a.now())
	for i, c := range conns {
		if got := c.closeCount(); got != 1 {
			t.Fatalf("connection %d closed %d times at the base deadline, want 1", i, got)
		}
	}
}

// TestDeadlineNotBeforeBase checks that a connection is kept at exactly its
// base deadline.
func TestDeadlineNotBeforeBase(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	a := newAdmission(cfg, now)

	conns := acceptIdle(t, a, 5)
	advance(10*time.Second - 100*time.Millisecond)
	a.sweep(a.now())
	for i, c := range conns {
		if got := c.closeCount(); got != 0 {
			t.Fatalf("connection %d closed %d times before the base deadline", i, got)
		}
	}
}

// TestDeadlineLinearOverHalf checks the linear shortening above half occupancy.
func TestDeadlineLinearOverHalf(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	a := newAdmission(cfg, now)

	conns := acceptIdle(t, a, 7)
	advance(6500 * time.Millisecond)
	a.sweep(a.now())
	for i, c := range conns {
		if got := c.closeCount(); got != 0 {
			t.Fatalf("connection %d closed %d times before 6.8s", i, got)
		}
	}
	advance(400 * time.Millisecond)
	a.sweep(a.now())
	for i, c := range conns {
		if got := c.closeCount(); got != 1 {
			t.Fatalf("connection %d closed %d times after 6.8s, want 1", i, got)
		}
	}
}

// TestDeadlineOneFifthAtFull checks that the deadline reaches one fifth at full
// occupancy.
func TestDeadlineOneFifthAtFull(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	a := newAdmission(cfg, now)

	conns := acceptIdle(t, a, 10)
	advance(2 * time.Second)
	a.sweep(a.now())
	for i, c := range conns {
		if got := c.closeCount(); got != 0 {
			t.Fatalf("connection %d closed %d times before one fifth", i, got)
		}
	}
	advance(100 * time.Millisecond)
	a.sweep(a.now())
	for i, c := range conns {
		if got := c.closeCount(); got != 1 {
			t.Fatalf("connection %d closed %d times at one fifth, want 1", i, got)
		}
	}
}

// TestDeadlineKeptAtFullAfterBatchCloses checks that a connection held when
// every slot filled keeps the full-occupancy allowance after the sweep closes
// the older connections and the occupancy drops again.
func TestDeadlineKeptAtFullAfterBatchCloses(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	a := newAdmission(cfg, now)

	early := acceptIdle(t, a, 5)
	advance(100 * time.Millisecond)
	late := acceptIdle(t, a, 5)

	// At full occupancy the early connections are past their one-fifth
	// allowance and the late ones are not yet, so the sweep closes one batch
	// and the occupancy falls to half.
	advance(1950 * time.Millisecond)
	a.sweep(a.now())
	for i, c := range early {
		if got := c.closeCount(); got != 1 {
			t.Fatalf("early connection %d closed %d times at the full deadline, want 1", i, got)
		}
	}
	for i, c := range late {
		if got := c.closeCount(); got != 0 {
			t.Fatalf("late connection %d closed %d times before its full deadline", i, got)
		}
	}

	// Past its own full-occupancy deadline, a late connection is still closed
	// although the occupancy is now at half and the current allowance is the
	// base deadline.
	advance(100 * time.Millisecond)
	a.sweep(a.now())
	for i, c := range late {
		if got := c.closeCount(); got != 1 {
			t.Fatalf("late connection %d closed %d times after its full deadline, want 1: the allowance grew back when the occupancy dropped", i, got)
		}
	}
}

// TestDeadlineFloor checks that the deadline never falls below one second.
func TestDeadlineFloor(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	cfg.handshakeTimeout = 3 * time.Second
	a := newAdmission(cfg, now)

	conns := acceptIdle(t, a, 10)
	advance(900 * time.Millisecond)
	a.sweep(a.now())
	for i, c := range conns {
		if got := c.closeCount(); got != 0 {
			t.Fatalf("connection %d closed %d times before the floor", i, got)
		}
	}
	advance(200 * time.Millisecond)
	a.sweep(a.now())
	for i, c := range conns {
		if got := c.closeCount(); got != 1 {
			t.Fatalf("connection %d closed %d times at the floor, want 1", i, got)
		}
	}
}

// TestDeadlineKeepsBaseFromAccept checks that a connection keeps the handshake
// timeout in force at its accept.
func TestDeadlineKeepsBaseFromAccept(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	a := newAdmission(cfg, now)

	oldConn := newFakeConn("192.0.2.1:1")
	if _, ok := a.accept(oldConn); !ok {
		t.Fatal("first connection refused")
	}
	cfg.handshakeTimeout = time.Second
	a.reconfigure(cfg)
	newConn := newFakeConn("192.0.2.2:1")
	if _, ok := a.accept(newConn); !ok {
		t.Fatal("second connection refused")
	}

	advance(2 * time.Second)
	a.sweep(a.now())
	if got := oldConn.closeCount(); got != 0 {
		t.Fatalf("the connection accepted with the longer timeout was closed %d times", got)
	}
	if got := newConn.closeCount(); got != 1 {
		t.Fatalf("the connection accepted with the shorter timeout was closed %d times, want 1", got)
	}
}

// TestDeadlineOverOccupancyAsFull checks that occupancy above the slot count is
// treated as full.
func TestDeadlineOverOccupancyAsFull(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	a := newAdmission(cfg, now)

	conns := acceptIdle(t, a, 8)
	cfg.maxUnauthenticated = 4
	a.reconfigure(cfg)

	advance(1500 * time.Millisecond)
	a.sweep(a.now())
	for i, c := range conns {
		if got := c.closeCount(); got != 0 {
			t.Fatalf("connection %d closed %d times before one fifth", i, got)
		}
	}
	advance(600 * time.Millisecond)
	a.sweep(a.now())
	for i, c := range conns {
		if got := c.closeCount(); got != 1 {
			t.Fatalf("connection %d closed %d times at one fifth under over-occupancy", i, got)
		}
	}
}

// TestDeadlineShortensExistingConnections checks that existing connections are
// shortened when occupancy rises.
func TestDeadlineShortensExistingConnections(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	a := newAdmission(cfg, now)

	conns := acceptIdle(t, a, 5)
	more := acceptIdle(t, a, 5)
	advance(2*time.Second + 100*time.Millisecond)
	a.sweep(a.now())
	for i, c := range append(conns, more...) {
		if got := c.closeCount(); got != 1 {
			t.Fatalf("idle connection %d closed %d times when all slots filled, want 1", i, got)
		}
	}
}

// TestDeadlineRequirementCases checks the two acceptance cases of
// REQ-relay-088.
func TestDeadlineRequirementCases(t *testing.T) {
	t.Run("forty held and a further connection", func(t *testing.T) {
		now, advance := fixedClock(time.Unix(1000, 0))
		cfg := slaConfig()
		cfg.maxUnauthenticated = 100
		a := newAdmission(cfg, now)

		conns := acceptIdle(t, a, 40)
		conns = append(conns, acceptIdle(t, a, 1)...)
		advance(10*time.Second - 100*time.Millisecond)
		a.sweep(a.now())
		for i, c := range conns {
			if got := c.closeCount(); got != 0 {
				t.Fatalf("connection %d closed %d times before ten seconds", i, got)
			}
		}
		advance(200 * time.Millisecond)
		a.sweep(a.now())
		for i, c := range conns {
			if got := c.closeCount(); got != 1 {
				t.Fatalf("connection %d closed %d times after ten seconds, want 1", i, got)
			}
		}
	})

	t.Run("every slot filled", func(t *testing.T) {
		now, advance := fixedClock(time.Unix(1000, 0))
		cfg := slaConfig()
		cfg.maxUnauthenticated = 100
		a := newAdmission(cfg, now)

		conns := acceptIdle(t, a, 100)
		advance(2*time.Second + 100*time.Millisecond)
		a.sweep(a.now())
		for i, c := range conns {
			if got := c.closeCount(); got != 1 {
				t.Fatalf("connection %d closed %d times within two seconds of the slots filling, want 1", i, got)
			}
		}
	})
}

// TestDeadlineAtLevelFour checks that the deadline applies to a connection at
// level 4.
func TestDeadlineAtLevelFour(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	a := newAdmission(cfg, now)

	conn := newFakeConn("192.0.2.1:1")
	tr, ok := a.accept(conn)
	if !ok {
		t.Fatal("connection refused")
	}
	if !a.headers(tr, netip.MustParseAddr("192.0.2.1")) {
		t.Fatal("headers refused the connection")
	}
	advance(10*time.Second + 100*time.Millisecond)
	a.sweep(a.now())
	if got := conn.closeCount(); got != 1 {
		t.Fatalf("connection at level 4 closed %d times at the deadline, want 1", got)
	}
}

// TestReconfigure checks that a new configuration applies to the next
// decisions.
func TestReconfigure(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.clientAddressHeader = "X-Forwarded-For"
	a := newAdmission(cfg, now)

	peer := netip.MustParseAddr("10.1.2.3")
	h := http.Header{}
	h.Set("X-Forwarded-For", "203.0.113.9")
	if got, _ := a.clientAddress(peer, h); got != peer {
		t.Fatalf("client address = %v, want the untrusted peer %v", got, peer)
	}
	if st := a.state(); st.untrustedForwarding != 1 {
		t.Fatalf("untrusted forwarding = %d, want 1", st.untrustedForwarding)
	}

	cfg.trustedGateways = []netip.Prefix{netip.MustParsePrefix(testTrustedGateways)}
	cfg.clientAddressHeader = "X-Real-IP"
	a.reconfigure(cfg)
	if !a.trusted(peer) {
		t.Fatal("the reconfigured gateway is not trusted")
	}
	h = http.Header{}
	h.Set("X-Real-IP", "203.0.113.10")
	if got, _ := a.clientAddress(peer, h); got != netip.MustParseAddr("203.0.113.10") {
		t.Fatalf("client address = %v, want the reconfigured header's address", got)
	}
	if st := a.state(); st.untrustedForwarding != 1 {
		t.Fatalf("untrusted forwarding = %d, want the count unchanged at 1", st.untrustedForwarding)
	}

	smaller := slaConfig()
	smaller.maxUnauthenticated = 1
	smaller.maxUnauthenticatedPerSource = 10
	smaller.trustedGateways = []netip.Prefix{netip.MustParsePrefix(testTrustedGateways)}
	a.reconfigure(smaller)
	first := newFakeConn("10.9.9.9:1")
	if _, ok := a.accept(first); !ok {
		t.Fatal("first connection refused after reconfiguration")
	}
	advance(2 * time.Second)
	if _, ok := a.accept(newFakeConn("10.9.9.10:1")); !ok {
		t.Fatal("the new slot count was not applied")
	}
	if got := first.closeCount(); got != 1 {
		t.Fatalf("the first connection was closed %d times, want 1", got)
	}
	if st := a.state(); st.evictions != 1 {
		t.Fatalf("evictions = %d, want 1", st.evictions)
	}
}

// TestRepeatedHeadersNoOp checks that a repeated headers call changes nothing.
func TestRepeatedHeadersNoOp(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	cfg.maxUnauthenticatedPerSource = 1
	cfg.trustedGateways = []netip.Prefix{netip.MustParsePrefix(testTrustedGateways)}
	a := newAdmission(cfg, now)

	first := newFakeConn("10.1.2.3:1")
	firstTracked, ok := a.accept(first)
	if !ok {
		t.Fatal("first connection refused")
	}
	if !a.headers(firstTracked, netip.MustParseAddr("203.0.113.1")) {
		t.Fatal("first headers call refused")
	}
	second := newFakeConn("10.1.2.3:2")
	secondTracked, ok := a.accept(second)
	if !ok {
		t.Fatal("second connection refused")
	}
	if !a.headers(secondTracked, netip.MustParseAddr("203.0.113.2")) {
		t.Fatal("second headers call refused")
	}
	if !a.headers(firstTracked, netip.MustParseAddr("203.0.113.2")) {
		t.Fatal("a repeated headers call closed the connection")
	}
	if got := first.closeCount(); got != 0 {
		t.Fatalf("a repeated headers call closed the connection %d times, want 0", got)
	}
}

// TestEveryReasonCounted checks that each close reason reaches its own field
// once per connection, and that reasonNone counts no reason.
func TestEveryReasonCounted(t *testing.T) {
	reasons := []closeReason{
		reasonNone, reasonEvicted, reasonRefusedAtAccept, reasonDeadline,
		reasonPeerClosed, reasonSourceLimit, reasonRelayFull, reasonTLSAlert,
		reasonTLSRelayV1, reasonTLSFailed, reasonNotHTTP, reasonBadRequest,
		reasonKeyMissing, reasonKeyUnknown, reasonTokenInvalid,
	}
	for _, reason := range reasons {
		name := reason.String()
		if name == "" {
			name = "none"
		}
		t.Run(name, func(t *testing.T) {
			now, _ := fixedClock(time.Unix(1000, 0))
			cfg := slaConfig()
			a := newAdmission(cfg, now)
			tr, ok := a.accept(newFakeConn("192.0.2.1:1"))
			if !ok {
				t.Fatal("connection refused")
			}
			a.closed(tr, reason)
			sc := summaryOf(t, a.summaries(), "192.0.2.1")
			if sc.count != 1 {
				t.Fatalf("count = %d, want 1", sc.count)
			}
			sum := 0
			for i, n := range sc.reasons {
				sum += n
				want := 0
				if closeReason(i) == reason && reason != reasonNone {
					want = 1
				}
				if n != want {
					t.Fatalf("reasons[%d] = %d, want %d", i, n, want)
				}
			}
			if sum > 1 {
				t.Fatalf("a connection added to %d reasons, want at most 1", sum)
			}
		})
	}
}

// TestSummariesHundredSources checks the 100-source bound and the other entry.
func TestSummariesHundredSources(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxConnections = 1000
	cfg.maxUnauthenticated = 1
	a := newAdmission(cfg, now)

	sources := make([]string, 0, 105)
	for i := 1; i <= 105; i++ {
		source := fmt.Sprintf("192.0.2.%d", i)
		sources = append(sources, source)
		tr, ok := a.accept(newFakeConn(source + ":1"))
		if !ok {
			t.Fatalf("connection from %s refused", source)
		}
		a.closed(tr, reasonPeerClosed)
	}
	sums := a.summaries()
	if len(sums) != maxSummarySources+1 {
		t.Fatalf("summaries = %d, want %d", len(sums), maxSummarySources+1)
	}
	last := sums[len(sums)-1]
	if last.source != sourceOther || last.sources != 5 || last.count != 5 {
		t.Fatalf("other entry = %+v, want 5 sources", last)
	}
	if got := totalCount(sums); got != 105 {
		t.Fatalf("counts = %d, want 105", got)
	}
	sort.Strings(sources)
	got := make([]string, 0, maxSummarySources)
	for _, s := range sums[:maxSummarySources] {
		if s.sources != 1 || s.count != 1 {
			t.Fatalf("single entry = %+v, want sources 1 and count 1", s)
		}
		got = append(got, s.source)
	}
	sort.Strings(got)
	for i := range got {
		if got[i] != sources[i] {
			t.Fatalf("entry %d = %q, want %q", i, got[i], sources[i])
		}
	}
}

// TestSummariesUntrustedOnlySource checks that a source with only untrusted
// forwarding is listed and that no header text is kept.
func TestSummariesUntrustedOnlySource(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.clientAddressHeader = "X-Forwarded-For"
	a := newAdmission(cfg, now)

	h := http.Header{}
	h.Set("X-Forwarded-For", "203.0.113.9")
	a.clientAddress(netip.MustParseAddr("192.0.2.200"), h)
	sums := a.summaries()
	sc := summaryOf(t, sums, "192.0.2.200")
	if sc.count != 0 || sc.untrustedForwarding != 1 || sc.sources != 1 {
		t.Fatalf("summary = %+v, want one untrusted forwarding request and no count", sc)
	}
	for _, s := range sums {
		if strings.Contains(s.source, "203.0.113.9") {
			t.Fatalf("summary carries the header text: %+v", s)
		}
	}
}

// TestSummariesReset checks that summaries resets the counts.
func TestSummariesReset(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	a := newAdmission(cfg, now)
	tr, ok := a.accept(newFakeConn("192.0.2.1:1"))
	if !ok {
		t.Fatal("connection refused")
	}
	a.closed(tr, reasonPeerClosed)
	if got := totalCount(a.summaries()); got != 1 {
		t.Fatalf("counts = %d, want 1", got)
	}
	if got := a.summaries(); len(got) != 0 {
		t.Fatalf("second summaries = %+v, want none", got)
	}
}

// TestAdmissionClosesOnceWithoutLock checks that admission closes a connection
// it ends exactly once and outside its lock.
func TestAdmissionClosesOnceWithoutLock(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 1
	a := newAdmission(cfg, now)

	evicted := newFakeConn("192.0.2.1:1")
	evicted.onClose = func() { a.state() }
	evictedTracked, ok := a.accept(evicted)
	if !ok {
		t.Fatal("first connection refused")
	}
	advance(2 * time.Second)

	done := make(chan struct{})
	go func() {
		a.accept(newFakeConn("192.0.2.2:1"))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close called back into admission while its lock was held")
	}
	if got := evicted.closeCount(); got != 1 {
		t.Fatalf("evicted connection closed %d times, want 1", got)
	}
	a.closed(evictedTracked, reasonPeerClosed)
	if got := evicted.closeCount(); got != 1 {
		t.Fatalf("control-plane close added %d closes, want none", got)
	}

	swept := newFakeConn("192.0.2.3:1")
	swept.onClose = func() { a.state() }
	advance(2 * time.Second)
	sweptTracked, ok := a.accept(swept)
	if !ok {
		t.Fatal("swept connection refused")
	}
	advance(11 * time.Second)
	a.sweep(a.now())
	if got := swept.closeCount(); got != 1 {
		t.Fatalf("swept connection closed %d times, want 1", got)
	}
	a.closed(sweptTracked, reasonPeerClosed)
	if got := swept.closeCount(); got != 1 {
		t.Fatalf("control-plane close added %d closes, want none", got)
	}
}

// TestAdmissionConcurrent runs admission under the race detector.
func TestAdmissionConcurrent(t *testing.T) {
	now := func() time.Time { return time.Unix(1000, 0) }
	cfg := slaConfig()
	cfg.maxConnections = 1000
	cfg.maxUnauthenticated = 50
	cfg.maxUnauthenticatedPerSource = 50
	cfg.trustedGateways = []netip.Prefix{netip.MustParsePrefix(testTrustedGateways)}
	a := newAdmission(cfg, now)
	untrusted := cfg
	untrusted.trustedGateways = nil

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				if j%7 == 0 {
					if j%14 == 0 {
						a.reconfigure(cfg)
					} else {
						a.reconfigure(untrusted)
					}
				}
				_ = a.trusted(netip.MustParseAddr("10.1.2.3"))
				conn := newFakeConn(fmt.Sprintf("192.0.2.%d:%d", i+1, j+1))
				tr, ok := a.accept(conn)
				if ok {
					a.advance(tr, levelReading)
					h := http.Header{}
					h.Set("Forwarded", "for=203.0.113.1")
					a.clientAddress(netip.MustParseAddr("10.1.2.3"), h)
					a.headers(tr, netip.MustParseAddr("203.0.113.1"))
					a.closed(tr, reasonPeerClosed)
				}
				a.sweep(now())
				_ = a.state()
				if j%10 == 0 {
					_ = a.summaries()
				}
			}
		}(i)
	}
	wg.Wait()
	st := a.state()
	if st.unauthenticated > st.connections {
		t.Fatalf("state = %+v, want unauthenticated at most connections", st)
	}
}

// TestSweepIntervalClosesIdleConnection checks that a connection past its
// deadline is closed by the first sweep after the control plane's interval.
func TestSweepIntervalClosesIdleConnection(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	a := newAdmission(cfg, now)

	conn := newFakeConn("192.0.2.1:1")
	if _, ok := a.accept(conn); !ok {
		t.Fatal("connection refused")
	}
	advance(10 * time.Second)
	a.sweep(a.now())
	if got := conn.closeCount(); got != 0 {
		t.Fatalf("connection closed %d times at its deadline, want 0", got)
	}
	advance(sweepInterval)
	a.sweep(a.now())
	if got := conn.closeCount(); got != 1 {
		t.Fatalf("connection closed %d times at the next sweep, want 1", got)
	}
}

// TestLevel4SourceLimitExcludesSelf checks that the level-4 limit does not
// count the connection itself when its client shares the gateway's source.
func TestLevel4SourceLimitExcludesSelf(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	cfg.maxUnauthenticatedPerSource = 1
	cfg.trustedGateways = []netip.Prefix{netip.MustParsePrefix("2001:db8:0:1::1/128")}
	a := newAdmission(cfg, now)

	conn := newFakeConn("[2001:db8:0:1::1]:1")
	tr, ok := a.accept(conn)
	if !ok {
		t.Fatal("gateway connection refused")
	}
	if !a.headers(tr, netip.MustParseAddr("2001:db8:0:1::2")) {
		t.Fatal("the connection counted itself in the per-source limit")
	}
	if got := conn.closeCount(); got != 0 {
		t.Fatalf("connection closed %d times, want 0", got)
	}
	a.closed(tr, reasonPeerClosed)
	for _, sc := range a.summaries() {
		if sc.reasons[reasonSourceLimit] != 0 {
			t.Fatalf("source_limit counted: %+v", sc)
		}
	}
}

// TestTrustedGatewayExemptAtAccept checks that a trusted gateway's own address
// is exempt from the per-source limit at accept.
func TestTrustedGatewayExemptAtAccept(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	cfg.maxUnauthenticatedPerSource = 1
	cfg.trustedGateways = []netip.Prefix{netip.MustParsePrefix(testTrustedGateways)}
	a := newAdmission(cfg, now)

	for i := 0; i < 2; i++ {
		conn := newFakeConn(fmt.Sprintf("10.1.2.3:%d", i+1))
		if _, ok := a.accept(conn); !ok {
			t.Fatalf("trusted connection %d refused at accept; the gateway's own address is exempt", i)
		}
	}
}

// TestEvictionEarliestEntry checks that within one level the connection that
// entered it earliest is evicted, even when another was accepted earlier.
func TestEvictionEarliestEntry(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 2
	a := newAdmission(cfg, now)

	earlyAccepted := newFakeConn("192.0.2.1:1")
	earlyAcceptedTracked, ok := a.accept(earlyAccepted)
	if !ok {
		t.Fatal("first connection refused")
	}
	advance(2 * time.Second)
	lateAccepted := newFakeConn("192.0.2.2:1")
	lateAcceptedTracked, ok := a.accept(lateAccepted)
	if !ok {
		t.Fatal("second connection refused")
	}
	advance(time.Second)
	a.advance(lateAcceptedTracked, levelReading)
	advance(time.Second)
	a.advance(earlyAcceptedTracked, levelReading)
	advance(time.Second)

	a.accept(newFakeConn("192.0.2.3:1"))
	if got := lateAccepted.closeCount(); got != 1 {
		t.Fatalf("the connection that entered the level earliest was closed %d times, want 1", got)
	}
	if got := earlyAccepted.closeCount(); got != 0 {
		t.Fatalf("the connection accepted earliest was closed %d times, want 0", got)
	}
}

// TestEvictionProtectsFirstSecondAcrossLevels checks that a protected
// connection at a lower level does not stop an eviction at a higher level.
func TestEvictionProtectsFirstSecondAcrossLevels(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 2
	cfg.maxUnauthenticatedPerSource = 100
	a := newAdmission(cfg, now)

	old := newFakeConn("192.0.2.1:1")
	oldTracked, ok := a.accept(old)
	if !ok {
		t.Fatal("first connection refused")
	}
	a.advance(oldTracked, levelReading)
	advance(2 * time.Second)
	young := newFakeConn("192.0.2.2:1")
	if _, ok := a.accept(young); !ok {
		t.Fatal("second connection refused")
	}
	advance(500 * time.Millisecond)

	if _, ok := a.accept(newFakeConn("192.0.2.3:1")); !ok {
		t.Fatal("a connection was refused while a higher-level connection was evictable")
	}
	if got := old.closeCount(); got != 1 {
		t.Fatalf("the evictable connection was closed %d times, want 1", got)
	}
	if got := young.closeCount(); got != 0 {
		t.Fatalf("the connection inside its first second was closed %d times, want 0", got)
	}
	if st := a.state(); st.evictions != 1 {
		t.Fatalf("evictions = %d, want 1", st.evictions)
	}
}

// TestEvictionProtectsFirstSecondWithinLevel checks that at one level a
// protected connection whose levelSince is earlier than an evictable one is
// skipped for the evictable one.
func TestEvictionProtectsFirstSecondWithinLevel(t *testing.T) {
	now, advance := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 2
	cfg.maxUnauthenticatedPerSource = 100
	a := newAdmission(cfg, now)

	old := newFakeConn("192.0.2.1:1")
	oldTracked, ok := a.accept(old)
	if !ok {
		t.Fatal("first connection refused")
	}
	advance(2 * time.Second)
	young := newFakeConn("192.0.2.2:1")
	youngTracked, ok := a.accept(young)
	if !ok {
		t.Fatal("second connection refused")
	}
	advance(100 * time.Millisecond)
	a.advance(youngTracked, levelTLS)
	advance(100 * time.Millisecond)
	a.advance(oldTracked, levelTLS)
	advance(300 * time.Millisecond)

	if _, ok := a.accept(newFakeConn("192.0.2.3:1")); !ok {
		t.Fatal("a connection was refused while an evictable connection at the same level was skipped for a protected one")
	}
	if got := old.closeCount(); got != 1 {
		t.Fatalf("the evictable connection was closed %d times, want 1", got)
	}
	if got := young.closeCount(); got != 0 {
		t.Fatalf("the connection inside its first second was closed %d times, want 0", got)
	}
}

// TestMaxConnectionsExcludesRelayFull checks that connections to be answered
// relay_full are not counted against max_connections.
func TestMaxConnectionsExcludesRelayFull(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxConnections = 2
	cfg.maxUnauthenticated = 10
	cfg.maxUnauthenticatedPerSource = 100
	a := newAdmission(cfg, now)

	firstTracked, ok := a.accept(newFakeConn("192.0.2.1:1"))
	if !ok {
		t.Fatal("first connection refused")
	}
	if _, ok := a.accept(newFakeConn("192.0.2.2:1")); !ok {
		t.Fatal("second connection refused")
	}
	fullTracked, ok := a.accept(newFakeConn("198.51.100.1:1"))
	if !ok || !fullTracked.full() {
		t.Fatal("a connection was not admitted to be answered relay_full")
	}

	a.closed(firstTracked, reasonPeerClosed)
	next, ok := a.accept(newFakeConn("198.51.100.2:1"))
	if !ok {
		t.Fatal("the connection was refused after a normal connection closed")
	}
	if next.full() {
		t.Fatal("a relay_full connection was counted against max_connections")
	}
}

// TestSummariesTopByCount checks that the single entries are chosen by count,
// not by source text.
func TestSummariesTopByCount(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxConnections = 1000
	cfg.maxUnauthenticated = 1
	cfg.maxUnauthenticatedPerSource = 100
	a := newAdmission(cfg, now)

	for i := 1; i <= 100; i++ {
		tr, ok := a.accept(newFakeConn(fmt.Sprintf("192.0.2.%d:1", i)))
		if !ok {
			t.Fatalf("connection %d refused", i)
		}
		a.closed(tr, reasonPeerClosed)
	}
	for i := 0; i < 2; i++ {
		tr, ok := a.accept(newFakeConn(fmt.Sprintf("[ffff:ffff:ffff:ffff::%d]:1", i+1)))
		if !ok {
			t.Fatalf("IPv6 connection %d refused", i)
		}
		a.closed(tr, reasonPeerClosed)
	}

	sums := a.summaries()
	sc := summaryOf(t, sums, "ffff:ffff:ffff:ffff::/64")
	if sc.sources != 1 || sc.count != 2 {
		t.Fatalf("the highest-count source is not a single entry: %+v", sc)
	}
}

// TestSummariesTableCap checks that the summary table holds at most 4096
// sources and that a source beyond it counts only into other.
func TestSummariesTableCap(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxConnections = 100000
	cfg.maxUnauthenticated = 1
	cfg.maxUnauthenticatedPerSource = 100
	a := newAdmission(cfg, now)

	for i := 0; i < maxSummaryTable; i++ {
		peer := fmt.Sprintf("10.%d.%d.%d:1", (i>>16)&255, (i>>8)&255, i&255)
		tr, ok := a.accept(newFakeConn(peer))
		if !ok {
			t.Fatalf("connection %d refused", i)
		}
		a.closed(tr, reasonPeerClosed)
	}
	lastSource := "10.0.16.0"
	tr, ok := a.accept(newFakeConn(lastSource + ":1"))
	if !ok {
		t.Fatal("the connection beyond the table was refused")
	}
	a.closed(tr, reasonPeerClosed)

	a.mu.Lock()
	held := len(a.sources)
	a.mu.Unlock()
	if held > maxSummaryTable {
		t.Fatalf("the table holds %d sources, want at most %d", held, maxSummaryTable)
	}
	sums := a.summaries()
	if got := totalCount(sums); got != maxSummaryTable+1 {
		t.Fatalf("counts = %d, want %d", got, maxSummaryTable+1)
	}
	other := summaryOf(t, sums, sourceOther)
	if other.sources != maxSummaryTable+1-maxSummarySources {
		t.Fatalf("other sources = %d, want %d", other.sources, maxSummaryTable+1-maxSummarySources)
	}
	for _, s := range sums {
		if s.source == lastSource {
			t.Fatalf("the source beyond the table was listed: %+v", s)
		}
	}
}

// TestSummariesOtherCountsRecords checks that once the summary table is full,
// every record of a source outside it adds one to other's sources, so that
// other's sources counts records rather than distinct sources.
func TestSummariesOtherCountsRecords(t *testing.T) {
	fill := func() *admission {
		now, _ := fixedClock(time.Unix(1000, 0))
		cfg := slaConfig()
		cfg.maxConnections = 100000
		cfg.maxUnauthenticated = 1
		cfg.maxUnauthenticatedPerSource = 100
		a := newAdmission(cfg, now)
		for i := 0; i < maxSummaryTable; i++ {
			peer := fmt.Sprintf("10.%d.%d.%d:1", (i>>16)&255, (i>>8)&255, i&255)
			tr, ok := a.accept(newFakeConn(peer))
			if !ok {
				t.Fatalf("connection %d refused", i)
			}
			a.closed(tr, reasonPeerClosed)
		}
		return a
	}
	outside := func(t *testing.T, a *admission, n int) int {
		t.Helper()
		for i := 0; i < n; i++ {
			tr, ok := a.accept(newFakeConn("10.0.16.0:1"))
			if !ok {
				t.Fatalf("outside connection %d refused", i)
			}
			a.closed(tr, reasonPeerClosed)
		}
		return summaryOf(t, a.summaries(), sourceOther).sources
	}

	one := outside(t, fill(), 1)
	two := outside(t, fill(), 2)
	if two != one+1 {
		t.Fatalf("other sources with two records = %d, want one more than with one record (%d)", two, one)
	}
}

// TestReconfigureTrustedAndHeaders checks that accept's per-source exemption
// and headers' level-4 count follow the reconfiguration.
func TestReconfigureTrustedAndHeaders(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	cfg.maxUnauthenticatedPerSource = 1
	a := newAdmission(cfg, now)

	if _, ok := a.accept(newFakeConn("10.1.2.3:1")); !ok {
		t.Fatal("first untrusted connection refused")
	}
	if _, ok := a.accept(newFakeConn("10.1.2.3:2")); ok {
		t.Fatal("an untrusted connection beyond the per-source limit was admitted")
	}

	cfg.trustedGateways = []netip.Prefix{netip.MustParsePrefix(testTrustedGateways)}
	a.reconfigure(cfg)
	first := newFakeConn("10.1.2.3:3")
	firstTracked, ok := a.accept(first)
	if !ok {
		t.Fatal("a trusted connection was not exempt at accept after reconfiguration")
	}
	second := newFakeConn("10.1.2.3:4")
	secondTracked, ok := a.accept(second)
	if !ok {
		t.Fatal("a second trusted connection was not exempt at accept after reconfiguration")
	}
	if !a.headers(firstTracked, netip.MustParseAddr("203.0.113.1")) {
		t.Fatal("the first level-4 connection was refused")
	}
	if a.headers(secondTracked, netip.MustParseAddr("203.0.113.1")) {
		t.Fatal("the level-4 limit did not follow the reconfiguration")
	}
}

// TestAcceptRefusalClosesOutsideLock checks that each refusal at accept closes
// the connection outside admission's lock.
func TestAcceptRefusalClosesOutsideLock(t *testing.T) {
	t.Run("relay_full beyond the limit", func(t *testing.T) {
		now, _ := fixedClock(time.Unix(1000, 0))
		cfg := slaConfig()
		cfg.maxConnections = 1
		cfg.maxUnauthenticated = 10
		cfg.maxUnauthenticatedPerSource = 100
		a := newAdmission(cfg, now)
		if _, ok := a.accept(newFakeConn("192.0.2.1:1")); !ok {
			t.Fatal("normal connection refused")
		}
		for i := 0; i < maxRelayFull; i++ {
			if _, ok := a.accept(newFakeConn(fmt.Sprintf("198.51.100.%d:1", i+1))); !ok {
				t.Fatalf("relay_full connection %d refused", i)
			}
		}
		conn := newFakeConn("203.0.113.1:1")
		conn.onClose = func() { a.state() }
		done := make(chan struct{})
		go func() {
			a.accept(conn)
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the refusal closed the connection while holding the lock")
		}
		if got := conn.closeCount(); got != 1 {
			t.Fatalf("refused connection closed %d times, want 1", got)
		}
	})

	t.Run("source limit at accept", func(t *testing.T) {
		now, _ := fixedClock(time.Unix(1000, 0))
		cfg := slaConfig()
		cfg.maxUnauthenticatedPerSource = 1
		a := newAdmission(cfg, now)
		if _, ok := a.accept(newFakeConn("192.0.2.1:1")); !ok {
			t.Fatal("first connection refused")
		}
		conn := newFakeConn("192.0.2.1:2")
		conn.onClose = func() { a.state() }
		done := make(chan struct{})
		go func() {
			a.accept(conn)
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the refusal closed the connection while holding the lock")
		}
		if got := conn.closeCount(); got != 1 {
			t.Fatalf("refused connection closed %d times, want 1", got)
		}
	})

	t.Run("refused at accept", func(t *testing.T) {
		now, _ := fixedClock(time.Unix(1000, 0))
		cfg := slaConfig()
		cfg.maxUnauthenticated = 1
		a := newAdmission(cfg, now)
		if _, ok := a.accept(newFakeConn("192.0.2.1:1")); !ok {
			t.Fatal("first connection refused")
		}
		conn := newFakeConn("192.0.2.2:1")
		conn.onClose = func() { a.state() }
		done := make(chan struct{})
		go func() {
			a.accept(conn)
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the refusal closed the connection while holding the lock")
		}
		if got := conn.closeCount(); got != 1 {
			t.Fatalf("refused connection closed %d times, want 1", got)
		}
	})
}

// TestHeadersSourceLimitClosesOutsideLock checks that the level-4 source limit
// closes the connection outside admission's lock.
func TestHeadersSourceLimitClosesOutsideLock(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	cfg.maxUnauthenticatedPerSource = 1
	cfg.trustedGateways = []netip.Prefix{netip.MustParsePrefix(testTrustedGateways)}
	a := newAdmission(cfg, now)

	first := newFakeConn("10.1.2.3:1")
	firstTracked, ok := a.accept(first)
	if !ok {
		t.Fatal("first connection refused")
	}
	if !a.headers(firstTracked, netip.MustParseAddr("203.0.113.1")) {
		t.Fatal("first headers call refused")
	}

	second := newFakeConn("10.1.2.4:1")
	second.onClose = func() { a.state() }
	secondTracked, ok := a.accept(second)
	if !ok {
		t.Fatal("second connection refused")
	}
	done := make(chan struct{})
	var admitted bool
	go func() {
		admitted = a.headers(secondTracked, netip.MustParseAddr("203.0.113.1"))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the level-4 limit closed the connection while holding the lock")
	}
	if admitted {
		t.Fatal("the second connection for one client source was admitted")
	}
	if got := second.closeCount(); got != 1 {
		t.Fatalf("refused connection closed %d times, want 1", got)
	}
}

// TestReconfigureCopiesGateways checks that reconfigure keeps its own copy of
// the trusted gateway prefixes.
func TestReconfigureCopiesGateways(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	prefixes := []netip.Prefix{netip.MustParsePrefix(testTrustedGateways)}
	cfg.trustedGateways = prefixes
	a := newAdmission(slaConfig(), now)
	a.reconfigure(cfg)
	prefixes[0] = netip.MustParsePrefix("192.0.2.0/24")
	if !a.trusted(netip.MustParseAddr("10.1.2.3")) {
		t.Fatal("reconfigure kept the caller's gateway slice")
	}
}

// TestAcceptMappedTCPAddr checks the production path from *net.TCPAddr with an
// IPv4-mapped IPv6 address, and that a mapped trusted gateway's own address is
// exempt from the level-4 per-source limit.
func TestAcceptMappedTCPAddr(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	a := newAdmission(slaConfig(), now)
	conn := newFakeConn("ignored")
	conn.remote = &net.TCPAddr{IP: net.ParseIP("::ffff:192.0.2.1"), Port: 1}
	tr, ok := a.accept(conn)
	if !ok {
		t.Fatal("connection refused")
	}
	a.closed(tr, reasonPeerClosed)
	sc := summaryOf(t, a.summaries(), "192.0.2.1")
	if sc.count != 1 {
		t.Fatalf("summary = %+v, want the IPv4 source", sc)
	}

	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	cfg.maxUnauthenticatedPerSource = 1
	cfg.trustedGateways = []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")}
	g := newAdmission(cfg, now)
	conns := make([]*fakeConn, 2)
	trs := make([]*tracked, 2)
	for i := 0; i < 2; i++ {
		conns[i] = newFakeConn("ignored")
		conns[i].remote = &net.TCPAddr{IP: net.ParseIP("::ffff:192.0.2.1"), Port: i + 1}
		trs[i], ok = g.accept(conns[i])
		if !ok {
			t.Fatalf("gateway connection %d refused", i)
		}
	}
	if !g.headers(trs[0], netip.MustParseAddr("192.0.2.1")) {
		t.Fatal("a mapped gateway's own address was counted in the per-source limit")
	}
	if got := conns[0].closeCount(); got != 0 {
		t.Fatalf("gateway connection closed %d times, want 0", got)
	}
}

// TestAdvanceRejectsLevelHeaders checks that advance cannot bypass the level-4
// per-source check.
func TestAdvanceRejectsLevelHeaders(t *testing.T) {
	now, _ := fixedClock(time.Unix(1000, 0))
	cfg := slaConfig()
	cfg.maxUnauthenticated = 10
	cfg.maxUnauthenticatedPerSource = 1
	cfg.trustedGateways = []netip.Prefix{netip.MustParsePrefix(testTrustedGateways)}
	a := newAdmission(cfg, now)

	other := newFakeConn("10.1.2.4:1")
	otherTracked, ok := a.accept(other)
	if !ok {
		t.Fatal("other connection refused")
	}
	if !a.headers(otherTracked, netip.MustParseAddr("203.0.113.9")) {
		t.Fatal("other headers call refused")
	}

	conn := newFakeConn("10.1.2.3:1")
	connTracked, ok := a.accept(conn)
	if !ok {
		t.Fatal("connection refused")
	}
	a.advance(connTracked, levelHeaders)
	if a.headers(connTracked, netip.MustParseAddr("203.0.113.9")) {
		t.Fatal("advance(levelHeaders) bypassed the level-4 per-source check")
	}
	if got := conn.closeCount(); got != 1 {
		t.Fatalf("connection closed %d times, want 1", got)
	}
}

// BenchmarkSweepClosesManyConnections measures closing many slots in one sweep.
func BenchmarkSweepClosesManyConnections(b *testing.B) {
	const capacity = 4096
	for i := 0; i < b.N; i++ {
		now, advance := fixedClock(time.Unix(1000, 0))
		cfg := slaConfig()
		cfg.maxConnections = capacity + 1
		cfg.maxUnauthenticated = capacity
		cfg.maxUnauthenticatedPerSource = capacity
		a := newAdmission(cfg, now)
		for j := 0; j < capacity; j++ {
			peer := fmt.Sprintf("10.%d.%d.%d:1", (j>>16)&255, (j>>8)&255, j&255)
			if _, ok := a.accept(newFakeConn(peer)); !ok {
				b.Fatalf("connection %d refused", j)
			}
		}
		advance(2*time.Second + 100*time.Millisecond)
		a.sweep(a.now())
	}
}

func acceptIdle(t *testing.T, a *admission, n int) []*fakeConn {
	t.Helper()
	conns := make([]*fakeConn, 0, n)
	for i := 0; i < n; i++ {
		conn := newFakeConn(fmt.Sprintf("192.0.2.%d:1", i+1))
		if _, ok := a.accept(conn); !ok {
			t.Fatalf("idle connection %d refused", i)
		}
		conns = append(conns, conn)
	}
	return conns
}
