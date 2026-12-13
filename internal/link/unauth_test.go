package link

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/pairing/pairingpb"
	"github.com/wangzw/peers/internal/relayclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type manualTimers struct {
	mu     sync.Mutex
	timers []*manualTimer
}

type manualTimer struct {
	f       func()
	fired   bool
	stopped bool
}

func (m *manualTimers) afterFunc(d time.Duration, f func()) func() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := &manualTimer{f: f}
	m.timers = append(m.timers, t)
	return func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		if t.fired || t.stopped {
			return false
		}
		t.stopped = true
		return true
	}
}

func (m *manualTimers) fireAll() {
	m.mu.Lock()
	var fns []func()
	for _, t := range m.timers {
		if t.fired || t.stopped {
			continue
		}
		t.fired = true
		fns = append(fns, t.f)
	}
	m.mu.Unlock()

	for _, f := range fns {
		f()
	}
}

func (m *manualTimers) pending() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, t := range m.timers {
		if !t.fired && !t.stopped {
			n++
		}
	}
	return n
}

func newTrackedPair(t *testing.T, reg *unauthRegistry) (*trackedConn, net.Conn) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	tl := &trackingListener{Listener: ln, reg: reg}

	accepted := make(chan net.Conn, 1)
	acceptErr := make(chan error, 1)
	go func() {
		c, err := tl.Accept()
		if err != nil {
			acceptErr <- err
			return
		}
		accepted <- c
	}()

	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		_ = ln.Close()
		t.Fatalf("dial: %v", err)
	}

	var tc *trackedConn
	select {
	case c := <-accepted:
		tc = c.(*trackedConn)
	case err := <-acceptErr:
		_ = ln.Close()
		_ = client.Close()
		t.Fatalf("accept: %v", err)
	case <-time.After(eventTimeout):
		_ = ln.Close()
		_ = client.Close()
		t.Fatal("timed out waiting for accept")
	}
	_ = ln.Close()

	t.Cleanup(func() {
		_ = tc.Close()
		_ = client.Close()
	})
	return tc, client
}

func expectEOF(t *testing.T, c net.Conn) {
	t.Helper()
	if err := c.SetReadDeadline(time.Now().Add(eventTimeout)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	buf := make([]byte, 1)
	_, err := c.Read(buf)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("client read after server close = %v, want EOF", err)
	}
}

func roundTrip(t *testing.T, tc *trackedConn, client net.Conn) {
	t.Helper()
	msg := []byte("ping")
	if _, err := client.Write(msg); err != nil {
		t.Fatalf("client write: %v", err)
	}
	if err := tc.SetReadDeadline(time.Now().Add(eventTimeout)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	buf := make([]byte, len(msg))
	if _, err := io.ReadFull(tc, buf); err != nil {
		t.Fatalf("server read: %v", err)
	}
	if string(buf) != string(msg) {
		t.Fatalf("server read %q, want %q", buf, msg)
	}
}

func newTestRegistry(max, maxPerSource int, timers *manualTimers) *unauthRegistry {
	return newTestRegistryLogger(max, maxPerSource, timers, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func newTestRegistryLogger(max, maxPerSource int, timers *manualTimers, logger *slog.Logger) *unauthRegistry {
	return newUnauthRegistry(max, maxPerSource, maxUnauthenticatedPerRelay, 10*time.Second, logger, timers.afterFunc)
}

// TestTrackRelayedKeepsPurpose checks that a tracked relayed connection keeps
// the connection type it was accepted with.
func TestTrackRelayedKeepsPurpose(t *testing.T) {
	reg := newTestRegistry(64, 8, &manualTimers{})
	tc := reg.trackRelayed(&fakeSourceConn{remote: "relay://r1.example:17444#tag1"}, relayclient.PurposeFile)
	if tc.purpose != relayclient.PurposeFile {
		t.Fatalf("purpose = %q, want file", tc.purpose)
	}
	if direct := reg.track(&fakeSourceConn{remote: "198.51.100.1:4000"}); direct.purpose != "" {
		t.Fatalf("direct purpose = %q, want empty", direct.purpose)
	}
}

// TestFirstFrameDeadlineClosesSilentConn checks that the deadline closes a
// connection that sends nothing and removes it from the registry.
func TestFirstFrameDeadlineClosesSilentConn(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(64, 8, timers)

	_, client := newTrackedPair(t, reg)
	if got := reg.count(); got != 1 {
		t.Fatalf("count after accept = %d, want 1", got)
	}

	timers.fireAll()

	expectEOF(t, client)
	if got := reg.count(); got != 0 {
		t.Fatalf("count after deadline = %d, want 0", got)
	}
}

// TestFirstFrameSeenStopsDeadline checks that a first frame stops the deadline
// while the connection stays counted.
func TestFirstFrameSeenStopsDeadline(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(64, 8, timers)

	tc, client := newTrackedPair(t, reg)
	tc.firstFrameSeen()

	timers.fireAll()

	roundTrip(t, tc, client)
	if got := reg.count(); got != 1 {
		t.Fatalf("count after first frame = %d, want 1", got)
	}
}

// TestCapEvictsOldest checks that the global cap closes the oldest connection
// when distinct sources fill the pool.
func TestCapEvictsOldest(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(2, 8, timers)

	c1 := &fakeSourceConn{remote: "198.51.100.1:4000"}
	c2 := &fakeSourceConn{remote: "198.51.100.2:4000"}
	c3 := &fakeSourceConn{remote: "198.51.100.3:4000"}
	reg.track(c1)
	reg.track(c2)
	reg.track(c3)

	if !c1.isClosed() {
		t.Fatal("oldest connection is open at the cap, want closed")
	}
	if c2.isClosed() || c3.isClosed() {
		t.Fatalf("survivors closed: c2=%v c3=%v, want both open", c2.isClosed(), c3.isClosed())
	}
	if got := reg.count(); got != 2 {
		t.Fatalf("count at cap = %d, want 2", got)
	}
}

// TestAuthenticatedLeavesRegistry checks that authentication removes the
// connection from the registry and stops its deadline.
func TestAuthenticatedLeavesRegistry(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(2, 8, timers)

	tc1, c1 := newTrackedPair(t, reg)
	tc1.authenticated()
	if got := reg.count(); got != 0 {
		t.Fatalf("count after authentication = %d, want 0", got)
	}
	if got := timers.pending(); got != 0 {
		t.Fatalf("pending deadlines after authentication = %d, want 0", got)
	}

	newTrackedPair(t, reg)
	newTrackedPair(t, reg)
	if got := reg.count(); got != 2 {
		t.Fatalf("count with two unauthenticated conns = %d, want 2", got)
	}

	roundTrip(t, tc1, c1)
}

// TestClaimStreamOnce checks that only the first claimStream call succeeds,
// including under concurrency.
func TestClaimStreamOnce(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(64, 8, timers)

	tc, _ := newTrackedPair(t, reg)
	if !tc.claimStream() {
		t.Fatal("first claimStream = false, want true")
	}
	if tc.claimStream() {
		t.Fatal("second claimStream = true, want false")
	}

	concurrent, _ := newTrackedPair(t, reg)
	var wins atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if concurrent.claimStream() {
				wins.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := wins.Load(); got != 1 {
		t.Fatalf("concurrent claimStream winners = %d, want 1", got)
	}
}

type fakeSourceConn struct {
	remote string
	mu     sync.Mutex
	closed bool
}

func (c *fakeSourceConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (c *fakeSourceConn) Write(b []byte) (int, error)      { return len(b), nil }
func (c *fakeSourceConn) LocalAddr() net.Addr              { return testSourceAddr("127.0.0.1:1") }
func (c *fakeSourceConn) RemoteAddr() net.Addr             { return testSourceAddr(c.remote) }
func (c *fakeSourceConn) SetDeadline(time.Time) error      { return nil }
func (c *fakeSourceConn) SetReadDeadline(time.Time) error  { return nil }
func (c *fakeSourceConn) SetWriteDeadline(time.Time) error { return nil }

func (c *fakeSourceConn) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	return nil
}

func (c *fakeSourceConn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

type testSourceAddr string

func (a testSourceAddr) Network() string { return "tcp" }
func (a testSourceAddr) String() string  { return string(a) }

// TestPerSourceLimitKeepsOtherSources checks that one source filling its
// per-source limit does not close another source's connection.
func TestPerSourceLimitKeepsOtherSources(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(64, 8, timers)

	b := &fakeSourceConn{remote: "198.51.100.7:4000"}
	reg.track(b)

	for i := 0; i < 64; i++ {
		reg.track(&fakeSourceConn{remote: fmt.Sprintf("203.0.113.7:%d", 5000+i)})
	}

	if b.isClosed() {
		t.Fatal("connection from source B was closed while source A filled the pool")
	}
}

// TestPerSourceLimitClosesOldestOfSource checks that a source over its own
// limit loses its oldest connection and nothing from another source.
func TestPerSourceLimitClosesOldestOfSource(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(64, 8, timers)

	other := &fakeSourceConn{remote: "198.51.100.7:4000"}
	reg.track(other)

	var same []*fakeSourceConn
	for i := 0; i < 9; i++ {
		c := &fakeSourceConn{remote: fmt.Sprintf("203.0.113.7:%d", 5000+i)}
		reg.track(c)
		same = append(same, c)
	}

	if !same[0].isClosed() {
		t.Fatal("oldest connection of the flooding source is open, want closed")
	}
	for i := 1; i < len(same); i++ {
		if same[i].isClosed() {
			t.Fatalf("connection %d of the flooding source closed, want open", i)
		}
	}
	if other.isClosed() {
		t.Fatal("connection from another source closed, want open")
	}
	if got := reg.count(); got != 9 {
		t.Fatalf("count = %d, want 9 (8 from the flooding source plus 1 other)", got)
	}
}

// TestGlobalLimitClosesOldestOfBusiestSource checks that the global limit
// closes the earliest connection of the earliest busiest source and keeps the
// newest source's connection.
func TestGlobalLimitClosesOldestOfBusiestSource(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(64, 8, timers)

	var first []*fakeSourceConn // the earliest connection of each source, in order
	for s := 0; s < 8; s++ {
		for i := 0; i < 8; i++ {
			c := &fakeSourceConn{remote: fmt.Sprintf("203.0.113.%d:%d", s+1, 5000+i)}
			reg.track(c)
			if i == 0 {
				first = append(first, c)
			}
		}
	}
	if got := reg.count(); got != 64 {
		t.Fatalf("count after filling the global cap = %d, want 64", got)
	}

	b := &fakeSourceConn{remote: "198.51.100.7:4000"}
	reg.track(b)

	if b.isClosed() {
		t.Fatal("new connection from source B closed, want open")
	}
	if !first[0].isClosed() {
		t.Fatal("earliest connection of the earliest busiest source is open, want closed")
	}
	for _, c := range first[1:] {
		if c.isClosed() {
			t.Fatal("connection of a later source closed, want only the earliest source affected")
		}
	}
	if got := reg.count(); got != 64 {
		t.Fatalf("count after global eviction = %d, want 64", got)
	}
}

// TestGlobalLimitSparesEarlierLighterSource checks that the global limit picks
// its victim by source load, not by age.
func TestGlobalLimitSparesEarlierLighterSource(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(64, 8, timers)

	b := &fakeSourceConn{remote: "198.51.100.7:4000"}
	reg.track(b)

	var first []*fakeSourceConn // the earliest connection of each source, in order
	for s := 0; s < 8; s++ {
		for i := 0; i < 8; i++ {
			c := &fakeSourceConn{remote: fmt.Sprintf("203.0.113.%d:%d", s+1, 5000+i)}
			reg.track(c)
			if i == 0 {
				first = append(first, c)
			}
		}
	}
	if got := reg.count(); got != 64 {
		t.Fatalf("count after filling the global cap = %d, want 64", got)
	}

	if b.isClosed() {
		t.Fatal("earliest connection overall, from the lighter source, was closed, want open")
	}
	if !first[0].isClosed() {
		t.Fatal("earliest connection of the earliest busiest source is open, want closed")
	}
	for _, c := range first[1:] {
		if c.isClosed() {
			t.Fatal("connection of a later busiest source closed, want only the earliest busiest source affected")
		}
	}
}

func findClosedLog(t *testing.T, logs string) map[string]any {
	t.Helper()
	var found map[string]any
	for _, line := range strings.Split(strings.TrimSpace(logs), "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("decode log line %q: %v", line, err)
		}
		if entry["msg"] == "link: closed an unauthenticated connection" {
			found = entry
		}
	}
	return found
}

// TestKnownPeerPoolClosesOldestOfFingerprint checks that a fingerprint keeps at
// most two known-peer connections and a third closes the oldest with cause
// known_peer_limit.
func TestKnownPeerPoolClosesOldestOfFingerprint(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	timers := &manualTimers{}
	reg := newUnauthRegistry(64, 8, maxUnauthenticatedPerRelay, 10*time.Second, logger, timers.afterFunc)
	fp := Fingerprint{0xAB}

	first := &fakeSourceConn{remote: "198.51.100.1:4000"}
	reg.track(first).promoteKnown(fp)
	second := &fakeSourceConn{remote: "198.51.100.2:4000"}
	reg.track(second).promoteKnown(fp)

	if got := reg.count(); got != 0 {
		t.Fatalf("stranger pool count with only known peers = %d, want 0", got)
	}

	third := &fakeSourceConn{remote: "198.51.100.3:4000"}
	reg.track(third).promoteKnown(fp)

	if !first.isClosed() {
		t.Fatal("oldest known-peer connection is open, want closed when a third joins")
	}
	if second.isClosed() || third.isClosed() {
		t.Fatalf("survivors closed: second=%v third=%v, want both open", second.isClosed(), third.isClosed())
	}
	if got := reg.count(); got != 0 {
		t.Fatalf("stranger pool count after promotion = %d, want 0", got)
	}

	entry := findClosedLog(t, buf.String())
	if entry == nil {
		t.Fatalf("no \"link: closed an unauthenticated connection\" record in %q", buf.String())
	}
	if got := entry["source"]; got != "198.51.100.1/32" {
		t.Fatalf("log source = %v, want %q", got, "198.51.100.1/32")
	}
	if got := entry["cause"]; got != "known_peer_limit" {
		t.Fatalf("log cause = %v, want %q", got, "known_peer_limit")
	}
}

// TestKnownPeerKeepsFirstFrameDeadline checks that moving to the known-peer pool
// does not extend the first-frame deadline.
func TestKnownPeerKeepsFirstFrameDeadline(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(64, 8, timers)

	c := &fakeSourceConn{remote: "198.51.100.9:4000"}
	reg.track(c).promoteKnown(Fingerprint{0x01})

	timers.fireAll()

	if !c.isClosed() {
		t.Fatal("known-peer connection outlived its first-frame deadline")
	}
}

// TestAuthenticatedLeavesKnownPool checks that authentication removes a
// known-peer connection and stops its deadline.
func TestAuthenticatedLeavesKnownPool(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(64, 8, timers)

	tc := reg.track(&fakeSourceConn{remote: "198.51.100.9:4000"})
	tc.promoteKnown(Fingerprint{0x01})

	reg.mu.Lock()
	known := reg.known.Len()
	reg.mu.Unlock()
	if known != 1 {
		t.Fatalf("known pool size after promotion = %d, want 1", known)
	}

	tc.authenticated()

	reg.mu.Lock()
	known = reg.known.Len()
	reg.mu.Unlock()
	if known != 0 {
		t.Fatalf("known pool size after authentication = %d, want 0", known)
	}
	if got := timers.pending(); got != 0 {
		t.Fatalf("pending deadlines after authentication = %d, want 0", got)
	}
}

// TestEvictionLogsSourceAndCause checks the Debug record written for a
// source-limit eviction and a global-limit eviction.
func TestEvictionLogsSourceAndCause(t *testing.T) {
	tests := []struct {
		name         string
		max          int
		maxPerSource int
		remote       []string
		wantSource   string
		wantCause    string
	}{
		{
			name:         "source limit",
			max:          64,
			maxPerSource: 2,
			remote:       []string{"203.0.113.7:5000", "203.0.113.7:5001", "203.0.113.7:5002"},
			wantSource:   "203.0.113.7/32",
			wantCause:    "source_limit",
		},
		{
			name:         "global limit",
			max:          2,
			maxPerSource: 8,
			remote:       []string{"198.51.100.1:5000", "198.51.100.2:5000", "198.51.100.3:5000"},
			wantSource:   "198.51.100.1/32",
			wantCause:    "global_limit",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
			timers := &manualTimers{}
			reg := newUnauthRegistry(tt.max, tt.maxPerSource, maxUnauthenticatedPerRelay, 10*time.Second, logger, timers.afterFunc)

			for _, remote := range tt.remote {
				reg.track(&fakeSourceConn{remote: remote})
			}

			var found map[string]any
			for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
				var entry map[string]any
				if err := json.Unmarshal([]byte(line), &entry); err != nil {
					t.Fatalf("decode log line %q: %v", line, err)
				}
				if entry["msg"] == "link: closed an unauthenticated connection" {
					found = entry
				}
			}
			if found == nil {
				t.Fatalf("no \"link: closed an unauthenticated connection\" record in %q", buf.String())
			}
			if got := found["source"]; got != tt.wantSource {
				t.Fatalf("log source = %v, want %q", got, tt.wantSource)
			}
			if got := found["cause"]; got != tt.wantCause {
				t.Fatalf("log cause = %v, want %q", got, tt.wantCause)
			}
		})
	}
}

// TestRelayLimitClosesOldestOfBusiestTag checks that one relay's connections,
// whatever their dialer tag, are limited to the per-relay cap and that the
// closed connection is the oldest of the busiest tag.
func TestRelayLimitClosesOldestOfBusiestTag(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(64, 8, timers)

	var conns []*fakeSourceConn
	for i := 0; i < 17; i++ {
		c := &fakeSourceConn{remote: fmt.Sprintf("relay://r1.example:17444#tag%d", i)}
		reg.track(c)
		conns = append(conns, c)
	}

	if !conns[0].isClosed() {
		t.Fatal("oldest connection of the busiest tag is open, want closed at the relay limit")
	}
	for i := 1; i < len(conns); i++ {
		if conns[i].isClosed() {
			t.Fatalf("connection %d closed, want open", i)
		}
	}
	if got := reg.count(); got != 16 {
		t.Fatalf("count at the relay limit = %d, want 16", got)
	}
}

// TestRelayLimitClosesBusiestTag checks that over the per-relay cap the victim
// belongs to the tag with the most connections, not to a smaller tag, even when
// the smaller tag's connection is the relay's oldest.
func TestRelayLimitClosesBusiestTag(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(64, 8, timers)

	byTag := make(map[string][]*fakeSourceConn)
	// The busiest tag connects last, so the relay's earliest connection belongs
	// to the smallest tag: evicting the relay's oldest connection keeps the
	// busiest tag's oldest one open, which the assertions reject.
	for _, tag := range []struct {
		name string
		n    int
	}{{"d", 1}, {"a", 8}, {"b", 6}, {"c", 2}} {
		for i := 0; i < tag.n; i++ {
			c := &fakeSourceConn{remote: "relay://r1.example:17444#" + tag.name}
			reg.track(c)
			byTag[tag.name] = append(byTag[tag.name], c)
		}
	}

	if !byTag["a"][0].isClosed() {
		t.Fatal("oldest connection of the busiest tag is open, want closed")
	}
	if byTag["d"][0].isClosed() {
		t.Fatal("only connection of the smallest tag closed, want open")
	}
	for _, tag := range []string{"a", "b", "c", "d"} {
		for i, c := range byTag[tag] {
			if tag == "a" && i == 0 {
				continue
			}
			if c.isClosed() {
				t.Fatalf("connection %d of tag %s closed, want open", i, tag)
			}
		}
	}
	if got := reg.count(); got != 16 {
		t.Fatalf("count at the relay limit = %d, want 16", got)
	}
}

// TestRelayLimitTieClosesTagWithOldestConnection checks that when two tags tie
// for the most connections, the tag whose oldest connection is oldest loses its
// oldest connection, even when a smaller tag holds the relay's oldest one.
func TestRelayLimitTieClosesTagWithOldestConnection(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(64, 8, timers)

	// The connection under "c" comes first so the relay's earliest connection is
	// in the smallest tag; "b" and "a" then alternate to 8 each, b first, making
	// 17. "b" holds the oldest connection among the tied tags while "a" is the
	// smaller source string, so a tie broken by name would close the wrong one.
	cFirst := &fakeSourceConn{remote: "relay://r1.example:17444#c"}
	reg.track(cFirst)
	var aConns, bConns []*fakeSourceConn
	for i := 0; i < 8; i++ {
		b := &fakeSourceConn{remote: "relay://r1.example:17444#b"}
		reg.track(b)
		bConns = append(bConns, b)
		a := &fakeSourceConn{remote: "relay://r1.example:17444#a"}
		reg.track(a)
		aConns = append(aConns, a)
	}

	if !bConns[0].isClosed() {
		t.Fatal("oldest connection of the tied tag connected first is open, want closed")
	}
	if aConns[0].isClosed() {
		t.Fatal("oldest connection of the tied tag connected later closed, want open")
	}
	if cFirst.isClosed() {
		t.Fatal("relay's oldest connection in the smallest tag closed, want open")
	}
	if got := reg.count(); got != 16 {
		t.Fatalf("count at the relay limit = %d, want 16", got)
	}
}

// TestRelayLimitSparesOtherRelaysAndDirectSources checks that one relay over
// its limit closes only its own connections.
func TestRelayLimitSparesOtherRelaysAndDirectSources(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(64, 8, timers)

	other := &fakeSourceConn{remote: "relay://r2.example:17444#x"}
	reg.track(other)
	direct := &fakeSourceConn{remote: "198.51.100.7:4000"}
	reg.track(direct)

	var conns []*fakeSourceConn
	for i := 0; i < 17; i++ {
		c := &fakeSourceConn{remote: fmt.Sprintf("relay://r1.example:17444#tag%d", i)}
		reg.track(c)
		conns = append(conns, c)
	}

	if !conns[0].isClosed() {
		t.Fatal("oldest connection of the flooding relay is open, want closed")
	}
	if other.isClosed() {
		t.Fatal("connection through another relay closed, want open")
	}
	if direct.isClosed() {
		t.Fatal("direct connection closed, want open")
	}
	if got := reg.count(); got != 18 {
		t.Fatalf("count = %d, want 16 relayed plus one other relay and one direct", got)
	}
}

// TestRelayPerTagLimitClosesOldestOfTag checks that the per-source cap of 8
// still applies to one dialer tag at a relay.
func TestRelayPerTagLimitClosesOldestOfTag(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(64, 8, timers)

	var same []*fakeSourceConn
	for i := 0; i < 9; i++ {
		c := &fakeSourceConn{remote: "relay://r1.example:17444#same"}
		reg.track(c)
		same = append(same, c)
	}

	if !same[0].isClosed() {
		t.Fatal("oldest connection of the flooding tag is open, want closed")
	}
	for i := 1; i < len(same); i++ {
		if same[i].isClosed() {
			t.Fatalf("connection %d of the flooding tag closed, want open", i)
		}
	}
	if got := reg.count(); got != 8 {
		t.Fatalf("count = %d, want 8", got)
	}
}

// TestRelayLimitsRunInOrderOnUpdatedCounts checks that the source and relay
// checks run one after another on the counts left by the previous one, each
// closing at most one connection.
func TestRelayLimitsRunInOrderOnUpdatedCounts(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(64, 8, timers)

	// Tag "a" reaches its per-source cap of 8, and eight other tags hold one
	// connection each: 16 in all, exactly the per-relay cap.
	var aConns []*fakeSourceConn
	for i := 0; i < 8; i++ {
		c := &fakeSourceConn{remote: "relay://r1.example:17444#a"}
		reg.track(c)
		aConns = append(aConns, c)
	}
	var others []*fakeSourceConn
	for i := 0; i < 8; i++ {
		c := &fakeSourceConn{remote: fmt.Sprintf("relay://r1.example:17444#t%d", i)}
		reg.track(c)
		others = append(others, c)
	}

	// The 17th connection overflows both caps; the relay check must act on the
	// count left after the source check closed one, not on the count before it.
	a := &fakeSourceConn{remote: "relay://r1.example:17444#a"}
	reg.track(a)

	if !aConns[0].isClosed() {
		t.Fatal("oldest connection of the flooding tag is open, want closed")
	}
	if a.isClosed() {
		t.Fatal("new connection closed, want open")
	}
	for i := 1; i < len(aConns); i++ {
		if aConns[i].isClosed() {
			t.Fatalf("connection %d of the flooding tag closed, want open", i)
		}
	}
	for i, c := range others {
		if c.isClosed() {
			t.Fatalf("connection %d of the other tags closed, want open", i)
		}
	}
	if got := reg.count(); got != 16 {
		t.Fatalf("count = %d, want 16", got)
	}
}

// TestRelayGlobalLimitRunsOnUpdatedCounts checks that the global check after the
// relay check sees the count the relay check left, not the count before it.
func TestRelayGlobalLimitRunsOnUpdatedCounts(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(17, 8, timers)

	direct := &fakeSourceConn{remote: "198.51.100.7:4000"}
	reg.track(direct)

	var conns []*fakeSourceConn
	for i := 0; i < 17; i++ {
		c := &fakeSourceConn{remote: fmt.Sprintf("relay://r1.example:17444#tag%d", i)}
		reg.track(c)
		conns = append(conns, c)
	}

	// The 17th relayed connection pushes the registry to 18, over both caps. The
	// relay check closes one, leaving 17, exactly the global cap, so the global
	// check must not close the direct connection that an unupdated count would
	// make it evict.
	if direct.isClosed() {
		t.Fatal("direct connection closed, want open after the relay check freed the slot")
	}
	if !conns[0].isClosed() {
		t.Fatal("oldest connection of the flooding relay is open, want closed at the relay limit")
	}
	if got := reg.count(); got != 17 {
		t.Fatalf("count = %d, want 17", got)
	}
}

// TestRelayLimitCountsTaglessAndTaggedSourcesTogether checks that connections
// through one relay without a dialer tag and with one share the per-relay cap.
func TestRelayLimitCountsTaglessAndTaggedSourcesTogether(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(64, 8, timers)

	var tagless []*fakeSourceConn
	for i := 0; i < 8; i++ {
		c := &fakeSourceConn{remote: "relay://r1.example:17444"}
		reg.track(c)
		tagless = append(tagless, c)
	}
	var tagged []*fakeSourceConn
	for i := 0; i < 8; i++ {
		c := &fakeSourceConn{remote: fmt.Sprintf("relay://r1.example:17444#t%d", i)}
		reg.track(c)
		tagged = append(tagged, c)
	}

	// The tagless group is the busiest source, so the relay's eviction takes the
	// oldest connection of it.
	extra := &fakeSourceConn{remote: "relay://r1.example:17444#new"}
	reg.track(extra)

	if !tagless[0].isClosed() {
		t.Fatal("oldest tagless connection is open, want closed at the relay limit")
	}
	for i := 1; i < len(tagless); i++ {
		if tagless[i].isClosed() {
			t.Fatalf("tagless connection %d closed, want open", i)
		}
	}
	for i, c := range tagged {
		if c.isClosed() {
			t.Fatalf("tagged connection %d closed, want open", i)
		}
	}
	if extra.isClosed() {
		t.Fatal("new tagged connection closed, want open")
	}
	if got := reg.count(); got != 16 {
		t.Fatalf("count at the relay limit = %d, want 16", got)
	}
}

// TestRelayLimitIgnoresKnownPeerPool checks that a known-peer connection does
// not count toward the per-relay cap.
func TestRelayLimitIgnoresKnownPeerPool(t *testing.T) {
	timers := &manualTimers{}
	reg := newTestRegistry(64, 8, timers)

	known := &fakeSourceConn{remote: "relay://r1.example:17444#known"}
	reg.track(known).promoteKnown(Fingerprint{0x5A})

	var conns []*fakeSourceConn
	for i := 0; i < 16; i++ {
		c := &fakeSourceConn{remote: fmt.Sprintf("relay://r1.example:17444#tag%d", i)}
		reg.track(c)
		conns = append(conns, c)
	}

	if known.isClosed() {
		t.Fatal("known-peer connection closed at the relay limit, want open")
	}
	for i, c := range conns {
		if c.isClosed() {
			t.Fatalf("connection %d closed at exactly the relay cap, want open", i)
		}
	}
	if got := reg.count(); got != 16 {
		t.Fatalf("count = %d, want 16", got)
	}
}

// TestRelayLimitLogsSourceAndCause checks the Debug record for a per-relay
// eviction: cause relay_limit and the closed connection's source with its tag.
func TestRelayLimitLogsSourceAndCause(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	timers := &manualTimers{}
	reg := newTestRegistryLogger(64, 8, timers, logger)

	for i := 0; i < 17; i++ {
		reg.track(&fakeSourceConn{remote: fmt.Sprintf("relay://r1.example:17444#tag%d", i)})
	}

	entry := findClosedLog(t, buf.String())
	if entry == nil {
		t.Fatalf("no \"link: closed an unauthenticated connection\" record in %q", buf.String())
	}
	wantSource := "relay://r1.example:17444#tag0"
	if got := entry["source"]; got != wantSource {
		t.Fatalf("log source = %v, want %q", got, wantSource)
	}
	if got := entry["cause"]; got != "relay_limit" {
		t.Fatalf("log cause = %v, want %q", got, "relay_limit")
	}
}

// TestUnauthenticatedReadBudgetClosesLargeFirstFrame checks that a frame above
// the 64 KiB read budget on an unauthenticated connection is never handed to
// serveInbound and the close is logged with cause byte_budget.
func TestUnauthenticatedReadBudgetClosesLargeFirstFrame(t *testing.T) {
	var logs bytes.Buffer
	server := newTransportTestLinkWithLogger(t, slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))

	frameRead := make(chan struct{}, 1)
	server.peers.SetAccept(func(pairing.PairConn) error {
		frameRead <- struct{}{}
		return errors.New("test: pairing is not exercised")
	})

	handlerDone := make(chan struct{})
	addr := startTransportServer(t, server.Link, func(c *conn, tr *trackedConn) {
		defer close(handlerDone)
		_, _ = server.serveInbound(c, tr)
	})

	client := newTransportTestLink(t)
	c, _ := openTestStream(t, client.Link, addr)

	payload, err := proto.Marshal(&pairingpb.PairRequest{
		LookupTag: make([]byte, 1<<20),
	})
	if err != nil {
		t.Fatalf("marshal PairRequest: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	_ = c.sendDirect(ctx, &linkpb.Frame{Kind: pairingpb.KindPairRequest, Payload: payload})

	select {
	case <-handlerDone:
	case <-time.After(eventTimeout):
		t.Fatal("serveInbound did not return after the oversized first frame")
	}
	select {
	case <-frameRead:
		t.Fatal("serveInbound received a first frame above the 64 KiB pre-authentication read budget")
	default:
	}
	if !strings.Contains(logs.String(), `"cause":"byte_budget"`) {
		t.Fatalf("the read-budget close did not log cause byte_budget:\n%s", logs.String())
	}
}

// TestHeaderListLimitRejectsOversizedMetadata checks that a stream carrying 32
// KiB of metadata is rejected before the Connect handler runs.
func TestHeaderListLimitRejectsOversizedMetadata(t *testing.T) {
	server := newTransportTestLink(t)
	started := make(chan struct{}, 1)
	addr := startTransportServer(t, server.Link, func(c *conn, _ *trackedConn) {
		started <- struct{}{}
		<-c.done()
	})

	client := newTransportTestLink(t)
	tc, id := dialTestConnection(t, client.Link, addr)
	cc, err := client.newGRPCClientConn(tc, id, addr)
	if err != nil {
		t.Fatalf("newGRPCClientConn: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	md := metadata.Pairs("x-link-test-padding", strings.Repeat("m", 32<<10))
	stream, err := linkpb.NewLinkClient(cc).Connect(metadata.NewOutgoingContext(ctx, md))

	recvErr := make(chan error, 1)
	if err != nil {
		recvErr <- err
	} else {
		go func() {
			_, recv := stream.Recv()
			recvErr <- recv
		}()
	}

	select {
	case err := <-recvErr:
		if err == nil {
			t.Fatal("a stream carrying 32 KiB of metadata was accepted")
		}
		if code := status.Code(err); code != codes.ResourceExhausted &&
			!strings.Contains(err.Error(), "header list size") {
			t.Fatalf("oversized metadata error = %v, want a header-list rejection", err)
		}
	case <-started:
		t.Fatal("the server accepted a pre-authentication stream carrying 32 KiB of metadata")
	case <-time.After(eventTimeout):
		t.Fatal("the stream carrying 32 KiB of metadata was neither rejected nor accepted")
	}
}
