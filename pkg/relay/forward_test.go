package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

type testFrameKind int

const (
	testBinary testFrameKind = iota
	testPing
	testPong
	testClose
	testText
	testTooBig
	testFragmented
	testProtocol
)

type testFrame struct {
	kind    testFrameKind
	payload []byte
}

var errTestConnectionFailed = errors.New("test connection failed")

// fakeTimerClock is a timerClock whose time moves only through advance.
// Callbacks run synchronously in deadline order once advance passes their
// deadline, outside the clock's lock.
type fakeTimerClock struct {
	mu      sync.Mutex
	current time.Time
	seq     int
	timers  []*fakeClockTimer
}

type fakeClockTimer struct {
	clock   *fakeTimerClock
	at      time.Time
	seq     int
	fn      func()
	stopped bool
	fired   bool
}

func newFakeTimerClock() *fakeTimerClock {
	return &fakeTimerClock{current: time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)}
}

func (c *fakeTimerClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.current
}

func (c *fakeTimerClock) afterFunc(d time.Duration, fn func()) timerStopper {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeClockTimer{clock: c, at: c.current.Add(d), seq: c.seq, fn: fn}
	c.seq++
	c.timers = append(c.timers, t)
	return t
}

func (t *fakeClockTimer) Stop() bool {
	c := t.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	if t.stopped || t.fired {
		return false
	}
	t.stopped = true
	return true
}

func (c *fakeTimerClock) advance(d time.Duration) {
	c.mu.Lock()
	c.current = c.current.Add(d)
	now := c.current
	due := make([]*fakeClockTimer, 0, len(c.timers))
	keep := c.timers[:0]
	for _, t := range c.timers {
		if t.stopped || t.fired {
			continue
		}
		if t.at.After(now) {
			keep = append(keep, t)
			continue
		}
		t.fired = true
		due = append(due, t)
	}
	c.timers = keep
	c.mu.Unlock()

	sort.SliceStable(due, func(i, j int) bool {
		if due[i].at.Equal(due[j].at) {
			return due[i].seq < due[j].seq
		}
		return due[i].at.Before(due[j].at)
	})
	for _, t := range due {
		t.fn()
	}
}

// waitArmedFor fails the test unless, within wait, at least count timers are
// armed to fire exactly d after the clock's current time.
func (c *fakeTimerClock) waitArmedFor(t *testing.T, count int, d, wait time.Duration) {
	t.Helper()
	giveUp := time.Now().Add(wait)
	for {
		c.mu.Lock()
		want := c.current.Add(d)
		armed := 0
		for _, tm := range c.timers {
			if !tm.stopped && !tm.fired && tm.at.Equal(want) {
				armed++
			}
		}
		c.mu.Unlock()
		if armed >= count {
			return
		}
		if time.Now().After(giveUp) {
			t.Fatalf("frame timers rearmed for %v = %d, want %d: activity did not reset the frame timer", d, armed, count)
		}
		time.Sleep(time.Millisecond)
	}
}

type memoryDataConn struct {
	mu          sync.Mutex
	writes      [][]byte
	pings       int
	pongs       [][]byte
	closed      bool
	closeCause  closeCause
	closeCalls  int
	blockWrites bool
	blockPings  bool
	blockPongs  bool
	bufLen      int
	release     chan struct{}
	pingRelease chan struct{}
	pongRelease chan struct{}
	readStarted chan struct{}
	pingStarted chan struct{}
	pongStarted chan struct{}
	pongRead    chan struct{}
	frames      chan testFrame
	fail        chan struct{}
	closedCh    chan struct{}
	written     chan []byte
	pingCh      chan struct{}
	pongCh      chan []byte
}

func newMemoryDataConn() *memoryDataConn {
	return &memoryDataConn{
		frames:      make(chan testFrame, 64),
		fail:        make(chan struct{}),
		closedCh:    make(chan struct{}),
		written:     make(chan []byte, 64),
		pingCh:      make(chan struct{}, 64),
		pongCh:      make(chan []byte, 64),
		release:     make(chan struct{}),
		pingRelease: make(chan struct{}),
		pongRelease: make(chan struct{}),
		readStarted: make(chan struct{}, 64),
		pingStarted: make(chan struct{}, 64),
		pongStarted: make(chan struct{}, 64),
		pongRead:    make(chan struct{}, 64),
	}
}

func (c *memoryDataConn) send(kind testFrameKind, payload []byte) {
	c.frames <- testFrame{kind: kind, payload: payload}
}

func (c *memoryDataConn) failReads() {
	close(c.fail)
}

func (c *memoryDataConn) ReadMessage(buf []byte) (int, error) {
	c.mu.Lock()
	c.bufLen = len(buf)
	c.mu.Unlock()
	select {
	case c.readStarted <- struct{}{}:
	default:
	}
	select {
	case <-c.closedCh:
		return 0, io.ErrClosedPipe
	case <-c.fail:
		return 0, errTestConnectionFailed
	case frame := <-c.frames:
		n := copy(buf, frame.payload)
		switch frame.kind {
		case testBinary:
			return n, nil
		case testPing:
			return n, fmt.Errorf("read: %w", errFramePing)
		case testPong:
			select {
			case c.pongRead <- struct{}{}:
			default:
			}
			return n, fmt.Errorf("read: %w", errFramePong)
		case testClose:
			return n, fmt.Errorf("read: %w", errFrameClose)
		case testText:
			return n, fmt.Errorf("read: %w", errFrameText)
		case testTooBig:
			return n, fmt.Errorf("read: %w", errFrameTooBig)
		case testFragmented:
			return n, fmt.Errorf("read: %w", errFrameFragmented)
		default:
			return n, fmt.Errorf("read: %w", errFrameProtocol)
		}
	}
}

func (c *memoryDataConn) WriteMessage(payload []byte) error {
	c.mu.Lock()
	blocked := c.blockWrites
	c.mu.Unlock()
	if blocked {
		select {
		case <-c.closedCh:
			return io.ErrClosedPipe
		case <-c.release:
		}
	}
	select {
	case <-c.closedCh:
		return io.ErrClosedPipe
	default:
	}
	copied := append([]byte(nil), payload...)
	c.mu.Lock()
	c.writes = append(c.writes, copied)
	c.mu.Unlock()
	select {
	case c.written <- copied:
	default:
	}
	return nil
}

func (c *memoryDataConn) Ping() error {
	c.mu.Lock()
	blocked := c.blockPings
	c.mu.Unlock()
	if blocked {
		select {
		case c.pingStarted <- struct{}{}:
		default:
		}
		<-c.pingRelease
	}
	select {
	case <-c.closedCh:
		return io.ErrClosedPipe
	default:
	}
	c.mu.Lock()
	c.pings++
	c.mu.Unlock()
	select {
	case c.pingCh <- struct{}{}:
	default:
	}
	return nil
}

func (c *memoryDataConn) Pong(payload []byte) error {
	c.mu.Lock()
	blocked := c.blockPongs
	c.mu.Unlock()
	if blocked {
		select {
		case c.pongStarted <- struct{}{}:
		default:
		}
		<-c.pongRelease
	}
	select {
	case <-c.closedCh:
		return io.ErrClosedPipe
	default:
	}
	copied := append([]byte(nil), payload...)
	c.mu.Lock()
	c.pongs = append(c.pongs, copied)
	c.mu.Unlock()
	select {
	case c.pongCh <- copied:
	default:
	}
	return nil
}

func (c *memoryDataConn) Close(cause closeCause) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closeCalls++
	if !c.closed {
		c.closed = true
		c.closeCause = cause
		close(c.closedCh)
	}
	return nil
}

func (c *memoryDataConn) bufferLen() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.bufLen
}

func waitReadStarted(t *testing.T, conn *memoryDataConn, n int) {
	t.Helper()
	for range n {
		select {
		case <-conn.readStarted:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for a ReadMessage call")
		}
	}
}

func (c *memoryDataConn) snapshot() (writes [][]byte, pings int, pongs [][]byte, closeCalls int, cause closeCause) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([][]byte(nil), c.writes...), c.pings, append([][]byte(nil), c.pongs...), c.closeCalls, c.closeCause
}

type bandwidthCall struct {
	user    string
	cost    int
	purpose relayproto.Purpose
	conn    *bucket
}

type fakeBandwidth struct {
	mu      sync.Mutex
	calls   []bandwidthCall
	block   map[string]<-chan struct{}
	entered chan bandwidthCall
	now     func() time.Time
}

func newFakeBandwidth() *fakeBandwidth {
	return &fakeBandwidth{block: make(map[string]<-chan struct{}), entered: make(chan bandwidthCall, 64)}
}

func (b *fakeBandwidth) takeBandwidth(ctx context.Context, user string, purpose relayproto.Purpose, conn *bucket, cost int) (time.Duration, error) {
	call := bandwidthCall{user: user, cost: cost, purpose: purpose, conn: conn}
	b.mu.Lock()
	b.calls = append(b.calls, call)
	release := b.block[user]
	b.mu.Unlock()
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	default:
	}
	now := b.now
	if now == nil {
		now = time.Now
	}
	start := now()
	select {
	case b.entered <- call:
	default:
	}
	if release == nil {
		return 0, nil
	}
	select {
	case <-release:
		return now().Sub(start), nil
	case <-ctx.Done():
		return now().Sub(start), ctx.Err()
	}
}

func (b *fakeBandwidth) recorded() []bandwidthCall {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]bandwidthCall(nil), b.calls...)
}

func testMeter() *meter {
	return newMeter(nil, nil, time.Now)
}

func waitForSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func waitBandwidthUsers(t *testing.T, ch <-chan bandwidthCall, users ...string) {
	t.Helper()
	want := make(map[string]bool, len(users))
	for _, user := range users {
		want[user] = true
	}
	for len(want) > 0 {
		select {
		case call := <-ch:
			delete(want, call.user)
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for bandwidth waits by %v", users)
		}
	}
}

func waitForWrite(t *testing.T, conn *memoryDataConn, what string) []byte {
	t.Helper()
	select {
	case payload := <-conn.written:
		return payload
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		return nil
	}
}

func waitForward(t *testing.T, done <-chan closeResult) closeResult {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-time.After(5 * time.Second):
		t.Fatal("forward did not return")
		return closeResult{}
	}
}

// blockingCloseDataConn holds Close until the test releases it, so the other
// direction keeps running while termination is under way.
type blockingCloseDataConn struct {
	*memoryDataConn
	closeStarted chan struct{}
	releaseClose chan struct{}
	once         sync.Once
}

func newBlockingCloseDataConn() *blockingCloseDataConn {
	return &blockingCloseDataConn{
		memoryDataConn: newMemoryDataConn(),
		closeStarted:   make(chan struct{}),
		releaseClose:   make(chan struct{}),
	}
}

func (c *blockingCloseDataConn) Close(cause closeCause) error {
	c.once.Do(func() { close(c.closeStarted) })
	<-c.releaseClose
	return c.memoryDataConn.Close(cause)
}

// TestForwardPassesMessages checks that messages cross in both directions
// unchanged, that each message takes bandwidth for its sender before the
// write, that the meter counts only the sender's bytes, and that closeResult
// carries the bytes per direction.
func TestForwardPassesMessages(t *testing.T) {
	dialer := newMemoryDataConn()
	target := newMemoryDataConn()
	bw := newFakeBandwidth()
	m := testMeter()
	sides := sideInfo{dialerUser: "alice", targetUser: "bob", purpose: relayproto.PurposeFile, idleTimeout: func() time.Duration { return time.Hour }}
	ctx, cancel := context.WithCancel(context.Background())
	buffersBefore := forwardBufferGets.Load() - forwardBufferPuts.Load()
	getsBefore := forwardBufferGets.Load()
	putsBefore := forwardBufferPuts.Load()
	goroutinesBefore := runtime.NumGoroutine()

	done := make(chan closeResult, 1)
	go func() { done <- forward(ctx, dialer, target, sides, bw, m) }()

	// Several messages each way: the forwarding loop must reuse its one read
	// buffer per direction, so the whole connection takes two buffers, not one
	// per message.
	fromDialer := []byte("from the dialer")
	fromTarget := []byte("from the target")
	const messages = 4
	for i := 0; i < messages; i++ {
		dialer.send(testBinary, fromDialer)
		target.send(testBinary, fromTarget)
		if got := waitForWrite(t, target, "the dialer's message"); string(got) != string(fromDialer) {
			t.Fatalf("target got %q, want %q", got, fromDialer)
		}
		if got := waitForWrite(t, dialer, "the target's message"); string(got) != string(fromTarget) {
			t.Fatalf("dialer got %q, want %q", got, fromTarget)
		}
	}
	dialerBytes := messages * len(fromDialer)
	targetBytes := messages * len(fromTarget)
	cancel()
	result := waitForward(t, done)

	calls := bw.recorded()
	if len(calls) != 2*messages {
		t.Fatalf("bandwidth calls = %d, want %d", len(calls), 2*messages)
	}
	seen := map[string]int{}
	dialerBuckets := map[*bucket]bool{}
	targetBuckets := map[*bucket]bool{}
	for _, call := range calls {
		seen[call.user] += call.cost
		if call.purpose != relayproto.PurposeFile {
			t.Fatalf("bandwidth call purpose = %q, want the connection's %q", call.purpose, relayproto.PurposeFile)
		}
		if call.conn == nil {
			t.Fatal("bandwidth call carried no per-connection bucket")
		}
		if call.user == "alice" {
			dialerBuckets[call.conn] = true
		} else {
			targetBuckets[call.conn] = true
		}
	}
	if seen["alice"] != dialerBytes || seen["bob"] != targetBytes {
		t.Fatalf("bandwidth calls = %v, want alice %d and bob %d", calls, dialerBytes, targetBytes)
	}
	if len(dialerBuckets) != 1 || len(targetBuckets) != 1 {
		t.Fatalf("per-connection buckets = %d dialer, %d target; want one per direction", len(dialerBuckets), len(targetBuckets))
	}
	for b := range dialerBuckets {
		if targetBuckets[b] {
			t.Fatal("the two directions share one per-connection bucket")
		}
	}
	usage := m.usage()
	if got := usage.Users["alice"].BytesSent; got != int64(dialerBytes) {
		t.Fatalf("alice bytes_sent = %d, want %d", got, dialerBytes)
	}
	if got := usage.Users["bob"].BytesSent; got != int64(targetBytes) {
		t.Fatalf("bob bytes_sent = %d, want %d", got, targetBytes)
	}
	if got := usage.Users["alice"].RelayedConnectionsOpened; got != 1 {
		t.Fatalf("alice relayed_connections_opened = %d, want 1", got)
	}
	if got := usage.Relay.RelayedConnectionsOpened; got != 1 {
		t.Fatalf("relay relayed_connections_opened = %d, want 1", got)
	}
	if result.fromDialer != int64(dialerBytes) || result.fromTarget != int64(targetBytes) {
		t.Fatalf("closeResult bytes = %d/%d, want %d/%d", result.fromDialer, result.fromTarget, dialerBytes, targetBytes)
	}
	if result.cause != causeRelayStopping {
		t.Fatalf("closeResult cause = %v, want relay_stopping", result.cause)
	}
	if got := dialer.bufferLen(); got != 32768 {
		t.Fatalf("dialer read buffer length = %d, want 32768", got)
	}
	if got := target.bufferLen(); got != 32768 {
		t.Fatalf("target read buffer length = %d, want 32768", got)
	}
	if got := forwardBufferGets.Load() - getsBefore; got != 2 {
		t.Fatalf("forward buffer gets = %d over the whole connection, want 2: one buffer per direction, allocated once", got)
	}
	if got := forwardBufferPuts.Load() - putsBefore; got != 2 {
		t.Fatalf("forward buffer puts = %d over the whole connection, want 2: one buffer per direction, returned once", got)
	}
	if got := forwardBufferGets.Load() - forwardBufferPuts.Load(); got != buffersBefore {
		t.Fatalf("buffers outstanding = %d, want %d: a buffer was not returned", got, buffersBefore)
	}
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > goroutinesBefore && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > goroutinesBefore {
		t.Fatalf("goroutines after forward = %d, want at most %d", got, goroutinesBefore)
	}
}

// TestForwardPings checks that a Ping is written to each side every ping
// interval.
func TestForwardPings(t *testing.T) {
	dialer := newMemoryDataConn()
	target := newMemoryDataConn()
	sides := sideInfo{
		dialerUser:   "alice",
		targetUser:   "bob",
		idleTimeout:  func() time.Duration { return time.Hour },
		pingInterval: 20 * time.Millisecond,
		frameTimeout: time.Hour,
		writeTimeout: time.Hour,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan closeResult, 1)
	go func() { done <- forward(ctx, dialer, target, sides, newFakeBandwidth(), testMeter()) }()

	waitForSignal(t, dialer.pingCh, "a Ping to the dialer")
	waitForSignal(t, target.pingCh, "a Ping to the target")
	cancel()
	waitForward(t, done)
}

// TestForwardFrameTimeout checks that a side that sends no frame for the frame
// timeout is closed with ping_timeout and the other with peer_closed.
func TestForwardFrameTimeout(t *testing.T) {
	dialer := newMemoryDataConn()
	target := newMemoryDataConn()
	sides := sideInfo{
		dialerUser:   "alice",
		targetUser:   "bob",
		idleTimeout:  func() time.Duration { return time.Hour },
		pingInterval: time.Hour,
		frameTimeout: 100 * time.Millisecond,
		writeTimeout: time.Hour,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan closeResult, 1)
	go func() { done <- forward(ctx, dialer, target, sides, newFakeBandwidth(), testMeter()) }()

	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			case target.frames <- testFrame{kind: testBinary, payload: []byte("keepalive")}:
			}
		}
	}()

	result := waitForward(t, done)
	_, _, _, dialerCloses, dialerCause := dialer.snapshot()
	_, _, _, targetCloses, targetCause := target.snapshot()
	if dialerCloses != 1 || targetCloses != 1 {
		t.Fatalf("close calls = %d/%d, want 1/1", dialerCloses, targetCloses)
	}
	if dialerCause != causePingTimeout {
		t.Fatalf("dialer close cause = %v, want ping_timeout", dialerCause)
	}
	if targetCause != causePeerClosed {
		t.Fatalf("target close cause = %v, want peer_closed", targetCause)
	}
	if result.cause != causePingTimeout {
		t.Fatalf("closeResult cause = %v, want ping_timeout", result.cause)
	}
}

// TestForwardIdleTimeout checks that idleness closes both sides with
// idle_timeout, that Pings are not activity, and that a changed idle timeout
// applies the next time the timer is armed.
func TestForwardIdleTimeout(t *testing.T) {
	dialer := newMemoryDataConn()
	target := newMemoryDataConn()
	var mu sync.Mutex
	idle := time.Hour
	sides := sideInfo{
		dialerUser:   "alice",
		targetUser:   "bob",
		idleTimeout:  func() time.Duration { mu.Lock(); defer mu.Unlock(); return idle },
		pingInterval: 10 * time.Millisecond,
		frameTimeout: time.Hour,
		writeTimeout: time.Hour,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan closeResult, 1)
	go func() { done <- forward(ctx, dialer, target, sides, newFakeBandwidth(), testMeter()) }()

	waitForSignal(t, dialer.pingCh, "a Ping before the idle timeout")
	mu.Lock()
	idle = 60 * time.Millisecond
	mu.Unlock()
	dialer.send(testBinary, []byte("arm the new timeout"))

	result := waitForward(t, done)
	if result.cause != causeIdleTimeout {
		t.Fatalf("closeResult cause = %v, want idle_timeout", result.cause)
	}
	_, _, _, dialerCloses, dialerCause := dialer.snapshot()
	_, _, _, targetCloses, targetCause := target.snapshot()
	if dialerCloses != 1 || targetCloses != 1 {
		t.Fatalf("close calls = %d/%d, want 1/1", dialerCloses, targetCloses)
	}
	if dialerCause != causeIdleTimeout || targetCause != causeIdleTimeout {
		t.Fatalf("close causes = %v/%v, want idle_timeout/idle_timeout", dialerCause, targetCause)
	}
}

// TestForwardBandwidthWaitPauses checks that a wait longer than the frame and
// idle timeouts ends nothing on either side while both directions wait, sends
// the waiting sides no Ping, takes bandwidth before the write, and records the
// wait in the meter and closeResult.
func TestForwardBandwidthWaitPauses(t *testing.T) {
	dialer := newMemoryDataConn()
	target := newMemoryDataConn()
	clock := newFakeTimerClock()
	bw := newFakeBandwidth()
	bw.now = clock.now
	releaseAlice := make(chan struct{})
	releaseBob := make(chan struct{})
	bw.block["alice"] = releaseAlice
	bw.block["bob"] = releaseBob
	sides := sideInfo{
		dialerUser:   "alice",
		targetUser:   "bob",
		idleTimeout:  func() time.Duration { return 40 * time.Millisecond },
		pingInterval: 15 * time.Millisecond,
		frameTimeout: 40 * time.Millisecond,
		writeTimeout: time.Hour,
		clock:        clock,
	}
	m := testMeter()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan closeResult, 1)
	go func() { done <- forward(ctx, dialer, target, sides, bw, m) }()

	dialer.send(testBinary, []byte("dialer payload"))
	target.send(testBinary, []byte("target payload"))
	waitBandwidthUsers(t, bw.entered, "alice", "bob")

	clock.advance(200 * time.Millisecond)
	if got := m.throttledNow(); got != 1 {
		t.Fatalf("throttledNow during the wait = %d, want 1", got)
	}
	for _, side := range []struct {
		name string
		conn *memoryDataConn
	}{{"dialer", dialer}, {"target", target}} {
		writes, pings, _, closes, _ := side.conn.snapshot()
		if len(writes) != 0 || pings != 0 || closes != 0 {
			t.Fatalf("%s during the wait: writes %d, pings %d, closes %d, want 0/0/0", side.name, len(writes), pings, closes)
		}
	}
	close(releaseAlice)
	close(releaseBob)
	if got := waitForWrite(t, target, "the dialer's delayed message"); string(got) != "dialer payload" {
		t.Fatalf("target got %q, want the dialer's message", got)
	}
	if got := waitForWrite(t, dialer, "the target's delayed message"); string(got) != "target payload" {
		t.Fatalf("dialer got %q, want the target's message", got)
	}
	if got := m.throttledNow(); got != 0 {
		t.Fatalf("throttledNow after the wait = %d, want 0", got)
	}
	cancel()
	result := waitForward(t, done)
	if result.throttled < 200*time.Millisecond {
		t.Fatalf("throttled = %v, want at least 200ms", result.throttled)
	}
	for _, user := range []string{"alice", "bob"} {
		if got := m.usage().Users[user].Throttled; got < 200*time.Millisecond {
			t.Fatalf("%s throttled = %v, want at least 200ms", user, got)
		}
	}
}

// TestForwardWriteTimeout checks that a write that does not return within the
// write timeout closes that side with write_timeout and the other with
// peer_closed.
func TestForwardWriteTimeout(t *testing.T) {
	dialer := newMemoryDataConn()
	target := newMemoryDataConn()
	target.blockWrites = true
	sides := sideInfo{
		dialerUser:   "alice",
		targetUser:   "bob",
		idleTimeout:  func() time.Duration { return time.Hour },
		pingInterval: time.Hour,
		frameTimeout: time.Hour,
		writeTimeout: 40 * time.Millisecond,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan closeResult, 1)
	go func() { done <- forward(ctx, dialer, target, sides, newFakeBandwidth(), testMeter()) }()

	dialer.send(testBinary, []byte("stall the write"))
	result := waitForward(t, done)
	if result.cause != causeWriteTimeout {
		t.Fatalf("closeResult cause = %v, want write_timeout", result.cause)
	}
	_, _, _, dialerCloses, dialerCause := dialer.snapshot()
	_, _, _, targetCloses, targetCause := target.snapshot()
	if dialerCloses != 1 || targetCloses != 1 {
		t.Fatalf("close calls = %d/%d, want 1/1", dialerCloses, targetCloses)
	}
	if targetCause != causeWriteTimeout {
		t.Fatalf("target close cause = %v, want write_timeout", targetCause)
	}
	if dialerCause != causePeerClosed {
		t.Fatalf("dialer close cause = %v, want peer_closed", dialerCause)
	}
}

// TestForwardPingWriteTimeout checks that a Ping that does not return within
// the write timeout closes that side with write_timeout and the other with
// peer_closed.
func TestForwardPingWriteTimeout(t *testing.T) {
	dialer := newMemoryDataConn()
	dialer.blockPings = true
	target := newMemoryDataConn()
	sides := sideInfo{
		dialerUser:   "alice",
		targetUser:   "bob",
		idleTimeout:  func() time.Duration { return time.Hour },
		pingInterval: 20 * time.Millisecond,
		frameTimeout: time.Hour,
		writeTimeout: 40 * time.Millisecond,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan closeResult, 1)
	go func() { done <- forward(ctx, dialer, target, sides, newFakeBandwidth(), testMeter()) }()

	waitForSignal(t, dialer.pingStarted, "a Ping")
	waitForSignal(t, dialer.closedCh, "the dialer's Close")
	close(dialer.pingRelease)
	result := waitForward(t, done)
	if result.cause != causeWriteTimeout {
		t.Fatalf("closeResult cause = %v, want write_timeout", result.cause)
	}
	_, _, _, _, dialerCause := dialer.snapshot()
	_, _, _, targetCloses, targetCause := target.snapshot()
	if dialerCause != causeWriteTimeout {
		t.Fatalf("dialer close cause = %v, want write_timeout", dialerCause)
	}
	if targetCloses != 1 || targetCause != causePeerClosed {
		t.Fatalf("target close = %d with cause %v, want 1 with peer_closed", targetCloses, targetCause)
	}
}

// TestForwardWaitsForRunningTimerCallbacks checks that forward does not return
// while a timer callback that has passed its termination check still runs.
func TestForwardWaitsForRunningTimerCallbacks(t *testing.T) {
	dialer := newMemoryDataConn()
	dialer.blockPings = true
	target := newMemoryDataConn()
	sides := sideInfo{
		dialerUser:   "alice",
		targetUser:   "bob",
		idleTimeout:  func() time.Duration { return time.Hour },
		pingInterval: 20 * time.Millisecond,
		frameTimeout: time.Hour,
		writeTimeout: time.Hour,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan closeResult, 1)
	go func() { done <- forward(ctx, dialer, target, sides, newFakeBandwidth(), testMeter()) }()

	waitForSignal(t, dialer.pingStarted, "a Ping")
	cancel()
	select {
	case <-done:
		t.Fatal("forward returned while a Ping callback was still running")
	case <-time.After(100 * time.Millisecond):
	}
	close(dialer.pingRelease)
	waitForward(t, done)
}

// TestForwardSelfClose checks that a side that fails ends the relayed
// connection with peer_closed, closing that side as the one that closed
// itself.
func TestForwardSelfClose(t *testing.T) {
	dialer := newMemoryDataConn()
	target := newMemoryDataConn()
	sides := sideInfo{dialerUser: "alice", targetUser: "bob", idleTimeout: func() time.Duration { return time.Hour }}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan closeResult, 1)
	go func() { done <- forward(ctx, dialer, target, sides, newFakeBandwidth(), testMeter()) }()

	dialer.failReads()
	result := waitForward(t, done)
	if result.cause != causePeerClosed {
		t.Fatalf("closeResult cause = %v, want peer_closed", result.cause)
	}
	_, _, _, dialerCloses, dialerCause := dialer.snapshot()
	_, _, _, targetCloses, targetCause := target.snapshot()
	if dialerCloses != 1 || targetCloses != 1 {
		t.Fatalf("close calls = %d/%d, want 1/1", dialerCloses, targetCloses)
	}
	if dialerCause != causeSelfClosed {
		t.Fatalf("dialer close cause = %v, want the self-closed cause", dialerCause)
	}
	if targetCause != causePeerClosed {
		t.Fatalf("target close cause = %v, want peer_closed", targetCause)
	}
}

// TestForwardContextCause checks that cancelling the context closes both sides
// with its cause, and that a cancellation without one counts as
// relay_stopping.
func TestForwardContextCause(t *testing.T) {
	tests := []struct {
		name  string
		cause closeCause
		want  closeCause
	}{
		{name: "key_invalid", cause: causeKeyInvalid, want: causeKeyInvalid},
		{name: "quota_exhausted", cause: causeQuotaExhausted, want: causeQuotaExhausted},
		{name: "relay_stopping", cause: causeRelayStopping, want: causeRelayStopping},
		{name: "no_cause", want: causeRelayStopping},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dialer := newMemoryDataConn()
			target := newMemoryDataConn()
			sides := sideInfo{dialerUser: "alice", targetUser: "bob", idleTimeout: func() time.Duration { return time.Hour }}
			var cancel context.CancelCauseFunc
			var ctx context.Context
			if test.cause == 0 {
				var plain context.CancelFunc
				ctx, plain = context.WithCancel(context.Background())
				cancel = func(error) { plain() }
			} else {
				ctx, cancel = context.WithCancelCause(context.Background())
			}
			done := make(chan closeResult, 1)
			go func() { done <- forward(ctx, dialer, target, sides, newFakeBandwidth(), testMeter()) }()

			waitForSignal(t, dialer.readStarted, "the dialer direction to read")
			waitForSignal(t, target.readStarted, "the target direction to read")
			cancel(test.cause)
			result := waitForward(t, done)
			if result.cause != test.want {
				t.Fatalf("closeResult cause = %v, want %v", result.cause, test.want)
			}
			_, _, _, dialerCloses, dialerCause := dialer.snapshot()
			_, _, _, targetCloses, targetCause := target.snapshot()
			if dialerCloses != 1 || targetCloses != 1 {
				t.Fatalf("close calls = %d/%d, want 1/1", dialerCloses, targetCloses)
			}
			if dialerCause != test.want || targetCause != test.want {
				t.Fatalf("close causes = %v/%v, want %v/%v", dialerCause, targetCause, test.want, test.want)
			}
		})
	}
}

// TestForwardContextCauseWrapped checks that a cancellation cause wrapped in
// another error still ends the relayed connection with its cause.
func TestForwardContextCauseWrapped(t *testing.T) {
	dialer := newMemoryDataConn()
	target := newMemoryDataConn()
	sides := sideInfo{dialerUser: "alice", targetUser: "bob", idleTimeout: func() time.Duration { return time.Hour }}
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	done := make(chan closeResult, 1)
	go func() { done <- forward(ctx, dialer, target, sides, newFakeBandwidth(), testMeter()) }()

	waitForSignal(t, dialer.readStarted, "the dialer direction to read")
	waitForSignal(t, target.readStarted, "the target direction to read")
	cancel(fmt.Errorf("endpoint: %w", causeKeyInvalid))
	result := waitForward(t, done)
	if result.cause != causeKeyInvalid {
		t.Fatalf("closeResult cause = %v, want key_invalid", result.cause)
	}
	_, _, _, _, dialerCause := dialer.snapshot()
	_, _, _, _, targetCause := target.snapshot()
	if dialerCause != causeKeyInvalid || targetCause != causeKeyInvalid {
		t.Fatalf("close causes = %v/%v, want key_invalid/key_invalid", dialerCause, targetCause)
	}
}

// TestForwardStopsCountingAfterTermination checks that a direction stops
// reading and charging the meter once the relayed connection has terminated,
// even while the other side's Close has not returned.
func TestForwardStopsCountingAfterTermination(t *testing.T) {
	dialer := newBlockingCloseDataConn()
	target := newMemoryDataConn()
	sides := sideInfo{
		dialerUser:   "alice",
		targetUser:   "bob",
		idleTimeout:  func() time.Duration { return time.Hour },
		pingInterval: time.Hour,
		frameTimeout: time.Hour,
		writeTimeout: time.Hour,
	}
	m := testMeter()
	ctx, cancel := context.WithCancelCause(context.Background())
	done := make(chan closeResult, 1)
	go func() { done <- forward(ctx, dialer, target, sides, newFakeBandwidth(), m) }()

	waitForSignal(t, dialer.readStarted, "the dialer direction to read")
	waitForSignal(t, target.readStarted, "the target direction to read")
	cancel(causeKeyInvalid)
	waitForSignal(t, dialer.closeStarted, "the dialer's Close")
	for range 3 {
		target.send(testBinary, []byte("after termination"))
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	if got := m.usage().Users["bob"].BytesSent; got != 0 {
		t.Fatalf("bob bytes_sent = %d after termination, want 0", got)
	}
	close(dialer.releaseClose)
	result := waitForward(t, done)
	if result.fromTarget != 0 {
		t.Fatalf("closeResult fromTarget = %d after termination, want 0", result.fromTarget)
	}
	if got := m.usage().Users["bob"].BytesSent; got != 0 {
		t.Fatalf("bob bytes_sent = %d after the relayed connection ended, want 0", got)
	}
}

// TestForwardBandwidthWaitHoldsIdle checks that a wait holds the idle timer
// while the waiting side's peer answers only the relay's Pings.
func TestForwardBandwidthWaitHoldsIdle(t *testing.T) {
	dialer := newMemoryDataConn()
	target := newMemoryDataConn()
	clock := newFakeTimerClock()
	bw := newFakeBandwidth()
	bw.now = clock.now
	release := make(chan struct{})
	bw.block["alice"] = release
	sides := sideInfo{
		dialerUser:   "alice",
		targetUser:   "bob",
		idleTimeout:  func() time.Duration { return 40 * time.Millisecond },
		pingInterval: 10 * time.Millisecond,
		frameTimeout: time.Hour,
		writeTimeout: time.Hour,
		clock:        clock,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan closeResult, 1)
	go func() { done <- forward(ctx, dialer, target, sides, bw, testMeter()) }()

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-target.pingCh:
				target.send(testPong, nil)
			}
		}
	}()

	dialer.send(testBinary, []byte("wait for tokens"))
	waitBandwidthUsers(t, bw.entered, "alice")
	waitReadStarted(t, target, 1)
	clock.advance(250 * time.Millisecond)
	waitForSignal(t, target.pongRead, "the forwarder to read the Pong")
	// The end of the wait must be observed only after the direction has acted
	// on the Pong: either it went back to reading (no close) or it closed the
	// side that sent it.
	select {
	case <-target.readStarted:
	case <-target.closedCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the forwarder read a Pong and neither closed the side nor read again")
	}
	_, _, _, dialerCloses, _ := dialer.snapshot()
	_, _, _, targetCloses, _ := target.snapshot()
	if dialerCloses != 0 || targetCloses != 0 {
		t.Fatalf("the wait ended the connection: close calls %d/%d, want 0/0", dialerCloses, targetCloses)
	}
	close(release)
	if got := waitForWrite(t, target, "the delayed message"); string(got) != "wait for tokens" {
		t.Fatalf("target got %q, want the delayed message", got)
	}
	cancel()
	waitForward(t, done)
}

// TestForwardFrameTimerResetsOnActivity checks that every frame a side sends,
// a message or an answer to the relay's Ping, resets its frame timer.
func TestForwardFrameTimerResetsOnActivity(t *testing.T) {
	t.Run("answered pings", func(t *testing.T) {
		const (
			frameTimeout = 120 * time.Millisecond
			pingInterval = 50 * time.Millisecond
			rounds       = 6 // six advances span two and a half frame timeouts
		)
		dialer := newMemoryDataConn()
		target := newMemoryDataConn()
		clock := newFakeTimerClock()
		sides := sideInfo{
			dialerUser:   "alice",
			targetUser:   "bob",
			idleTimeout:  func() time.Duration { return time.Hour },
			pingInterval: pingInterval,
			frameTimeout: frameTimeout,
			writeTimeout: time.Hour,
			clock:        clock,
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan closeResult, 1)
		go func() { done <- forward(ctx, dialer, target, sides, newFakeBandwidth(), testMeter()) }()

		stop := make(chan struct{})
		defer close(stop)
		answer := func(conn *memoryDataConn) {
			for {
				select {
				case <-stop:
					return
				case <-conn.pingCh:
					conn.send(testPong, nil)
				}
			}
		}
		go answer(dialer)
		go answer(target)

		// A direction re-enters ReadMessage only after handling the frame it read,
		// so consuming one read per round proves notePong ran before the next
		// advance.
		waitReadStarted(t, dialer, 1)
		waitReadStarted(t, target, 1)
		for round := 0; round < rounds; round++ {
			clock.advance(pingInterval)
			waitReadStarted(t, dialer, 1)
			waitReadStarted(t, target, 1)
			clock.waitArmedFor(t, 2, frameTimeout, 2*time.Second)
			_, _, _, dialerCloses, _ := dialer.snapshot()
			_, _, _, targetCloses, _ := target.snapshot()
			if dialerCloses != 0 || targetCloses != 0 {
				t.Fatalf("round %d: close calls = %d/%d after answering Pings for several frame timeouts, want 0/0", round, dialerCloses, targetCloses)
			}
		}
		cancel()
		waitForward(t, done)
	})

	t.Run("messages", func(t *testing.T) {
		const (
			frameTimeout = 60 * time.Millisecond
			step         = 30 * time.Millisecond
			rounds       = 8 // eight steps span four frame timeouts
		)
		dialer := newMemoryDataConn()
		target := newMemoryDataConn()
		clock := newFakeTimerClock()
		sides := sideInfo{
			dialerUser:   "alice",
			targetUser:   "bob",
			idleTimeout:  func() time.Duration { return time.Hour },
			pingInterval: time.Hour,
			frameTimeout: frameTimeout,
			writeTimeout: time.Hour,
			clock:        clock,
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan closeResult, 1)
		go func() { done <- forward(ctx, dialer, target, sides, newFakeBandwidth(), testMeter()) }()

		for round := 0; round < rounds; round++ {
			clock.advance(step)
			dialer.send(testBinary, []byte("x"))
			target.send(testBinary, []byte("y"))
			// Both writes returned, so this round's messages were read at this
			// clock time; the wait below then observes this round's rearm.
			waitForWrite(t, target, "the dialer's message")
			waitForWrite(t, dialer, "the target's message")
			clock.waitArmedFor(t, 2, frameTimeout, 2*time.Second)
			_, _, _, dialerCloses, _ := dialer.snapshot()
			_, _, _, targetCloses, _ := target.snapshot()
			if dialerCloses != 0 || targetCloses != 0 {
				t.Fatalf("round %d: close calls = %d/%d after sending messages for several frame timeouts, want 0/0", round, dialerCloses, targetCloses)
			}
		}
		cancel()
		waitForward(t, done)
	})
}

// TestForwardPongWriteTimeout checks that a Pong that does not return within
// the write timeout closes that side with write_timeout and the other with
// peer_closed.
func TestForwardPongWriteTimeout(t *testing.T) {
	dialer := newMemoryDataConn()
	dialer.blockPongs = true
	target := newMemoryDataConn()
	sides := sideInfo{
		dialerUser:   "alice",
		targetUser:   "bob",
		idleTimeout:  func() time.Duration { return time.Hour },
		pingInterval: time.Hour,
		frameTimeout: time.Hour,
		writeTimeout: 40 * time.Millisecond,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan closeResult, 1)
	go func() { done <- forward(ctx, dialer, target, sides, newFakeBandwidth(), testMeter()) }()

	dialer.send(testPing, []byte("ping"))
	waitForSignal(t, dialer.pongStarted, "a Pong")
	waitForSignal(t, dialer.closedCh, "the dialer's Close")
	close(dialer.pongRelease)
	result := waitForward(t, done)
	if result.cause != causeWriteTimeout {
		t.Fatalf("closeResult cause = %v, want write_timeout", result.cause)
	}
	_, _, _, _, dialerCause := dialer.snapshot()
	_, _, _, targetCloses, targetCause := target.snapshot()
	if dialerCause != causeWriteTimeout {
		t.Fatalf("dialer close cause = %v, want write_timeout", dialerCause)
	}
	if targetCloses != 1 || targetCause != causePeerClosed {
		t.Fatalf("target close = %d with cause %v, want 1 with peer_closed", targetCloses, targetCause)
	}
}

func runForwardForFrames(t *testing.T, sides sideInfo) (dialer, target *memoryDataConn, bw *fakeBandwidth, m *meter, done <-chan closeResult, cancel context.CancelFunc) {
	t.Helper()
	dialer = newMemoryDataConn()
	target = newMemoryDataConn()
	bw = newFakeBandwidth()
	m = testMeter()
	ctx, cancel := context.WithCancel(context.Background())
	results := make(chan closeResult, 1)
	go func() { results <- forward(ctx, dialer, target, sides, bw, m) }()
	return dialer, target, bw, m, results, cancel
}

func frameSides() sideInfo {
	return sideInfo{
		dialerUser:   "alice",
		targetUser:   "bob",
		idleTimeout:  func() time.Duration { return time.Hour },
		pingInterval: time.Hour,
		frameTimeout: time.Hour,
		writeTimeout: time.Hour,
	}
}

// TestForwardFramingCloses checks that a text, oversized, empty, fragmented or
// otherwise malformed message closes the sending side with its cause and the
// other with peer_closed.
func TestForwardFramingCloses(t *testing.T) {
	tests := []struct {
		name string
		kind testFrameKind
		body []byte
		want closeCause
	}{
		{name: "text", kind: testText, body: []byte("hello"), want: causeTextMessage},
		{name: "too_big", kind: testTooBig, body: []byte("big"), want: causeMessageTooBig},
		{name: "fragmented", kind: testFragmented, body: []byte("part"), want: causeProtocolError},
		{name: "protocol", kind: testProtocol, body: []byte("bad"), want: causeProtocolError},
		{name: "empty_binary", kind: testBinary, body: nil, want: causeProtocolError},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dialer, target, _, _, done, cancel := runForwardForFrames(t, frameSides())
			defer cancel()

			dialer.send(test.kind, test.body)
			result := waitForward(t, done)
			if result.cause != test.want {
				t.Fatalf("closeResult cause = %v, want %v", result.cause, test.want)
			}
			_, _, _, dialerCloses, dialerCause := dialer.snapshot()
			_, _, _, targetCloses, targetCause := target.snapshot()
			if dialerCloses != 1 || targetCloses != 1 {
				t.Fatalf("close calls = %d/%d, want 1/1", dialerCloses, targetCloses)
			}
			if dialerCause != test.want {
				t.Fatalf("dialer close cause = %v, want %v", dialerCause, test.want)
			}
			if targetCause != causePeerClosed {
				t.Fatalf("target close cause = %v, want peer_closed", targetCause)
			}
		})
	}
}

// TestForwardCloseFrame checks that a side that sends a close frame ends the
// relayed connection with peer_closed.
func TestForwardCloseFrame(t *testing.T) {
	dialer, target, _, _, done, cancel := runForwardForFrames(t, frameSides())
	defer cancel()

	dialer.send(testClose, []byte("bye"))
	result := waitForward(t, done)
	if result.cause != causePeerClosed {
		t.Fatalf("closeResult cause = %v, want peer_closed", result.cause)
	}
	_, _, _, _, dialerCause := dialer.snapshot()
	_, _, _, _, targetCause := target.snapshot()
	if dialerCause != causeSelfClosed {
		t.Fatalf("dialer close cause = %v, want the self-closed cause", dialerCause)
	}
	if targetCause != causePeerClosed {
		t.Fatalf("target close cause = %v, want peer_closed", targetCause)
	}
}

// TestForwardAnswersOnePingPerSecond checks that two Pings within one second
// get one Pong carrying the first Ping's payload.
func TestForwardAnswersOnePingPerSecond(t *testing.T) {
	dialer, _, _, _, done, cancel := runForwardForFrames(t, frameSides())

	dialer.send(testPing, []byte("first"))
	dialer.send(testPing, []byte("second"))

	select {
	case payload := <-dialer.pongCh:
		if string(payload) != "first" {
			t.Fatalf("Pong payload = %q, want %q", payload, "first")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no Pong")
	}
	select {
	case payload := <-dialer.pongCh:
		t.Fatalf("second Pong in the same second with payload %q", payload)
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	waitForward(t, done)
}

// TestForwardPongAllowance checks that Pongs answering the relay's own Pings
// do not count, that two counted control frames a second do not close a side,
// and that a third counted control frame within one second does.
func TestForwardPongAllowance(t *testing.T) {
	t.Run("answering relay pings", func(t *testing.T) {
		sides := frameSides()
		sides.pingInterval = 20 * time.Millisecond
		dialer, _, _, _, done, cancel := runForwardForFrames(t, sides)
		defer cancel()

		for range 5 {
			waitForSignal(t, dialer.pingCh, "a relay Ping")
			dialer.send(testPong, nil)
		}
		time.Sleep(50 * time.Millisecond)
		_, _, _, dialerCloses, _ := dialer.snapshot()
		if dialerCloses != 0 {
			t.Fatal("Pongs answering the relay's Pings counted as control frames")
		}
		cancel()
		waitForward(t, done)
	})

	t.Run("third within one second", func(t *testing.T) {
		dialer, target, _, _, done, cancel := runForwardForFrames(t, frameSides())
		defer cancel()

		dialer.send(testPong, nil)
		dialer.send(testPong, nil)
		dialer.send(testPong, nil)
		result := waitForward(t, done)
		if result.cause != causeProtocolError {
			t.Fatalf("closeResult cause = %v, want protocol_error", result.cause)
		}
		_, _, _, _, dialerCause := dialer.snapshot()
		_, _, _, _, targetCause := target.snapshot()
		if dialerCause != causeProtocolError {
			t.Fatalf("dialer close cause = %v, want protocol_error", dialerCause)
		}
		if targetCause != causePeerClosed {
			t.Fatalf("target close cause = %v, want peer_closed", targetCause)
		}
	})

	t.Run("several windows", func(t *testing.T) {
		dialer, _, _, _, done, cancel := runForwardForFrames(t, frameSides())
		defer cancel()

		waitReadStarted(t, dialer, 1)
		for window := 1; window <= 3; window++ {
			dialer.send(testPong, nil)
			dialer.send(testPong, nil)
			waitReadStarted(t, dialer, 2)
			_, _, _, dialerCloses, _ := dialer.snapshot()
			if dialerCloses != 0 {
				t.Fatalf("two control frames in window %d closed the side", window)
			}
			time.Sleep(1100 * time.Millisecond)
		}
		cancel()
		waitForward(t, done)
	})
}

// TestForwardControlFrameAllowance checks that Pings and close frames count
// toward the control-frame allowance, not only Pongs.
func TestForwardControlFrameAllowance(t *testing.T) {
	t.Run("pings", func(t *testing.T) {
		dialer, target, _, _, done, cancel := runForwardForFrames(t, frameSides())
		defer cancel()

		dialer.send(testPing, []byte("one"))
		dialer.send(testPing, []byte("two"))
		dialer.send(testPing, []byte("three"))
		result := waitForward(t, done)
		if result.cause != causeProtocolError {
			t.Fatalf("closeResult cause = %v, want protocol_error", result.cause)
		}
		_, _, _, _, dialerCause := dialer.snapshot()
		_, _, _, _, targetCause := target.snapshot()
		if dialerCause != causeProtocolError {
			t.Fatalf("dialer close cause = %v, want protocol_error", dialerCause)
		}
		if targetCause != causePeerClosed {
			t.Fatalf("target close cause = %v, want peer_closed", targetCause)
		}
	})

	t.Run("close frame", func(t *testing.T) {
		dialer, target, _, _, done, cancel := runForwardForFrames(t, frameSides())
		defer cancel()

		dialer.send(testPong, nil)
		dialer.send(testPong, nil)
		dialer.send(testClose, []byte("bye"))
		result := waitForward(t, done)
		if result.cause != causeProtocolError {
			t.Fatalf("closeResult cause = %v, want protocol_error", result.cause)
		}
		_, _, _, _, dialerCause := dialer.snapshot()
		_, _, _, _, targetCause := target.snapshot()
		if dialerCause != causeProtocolError {
			t.Fatalf("dialer close cause = %v, want protocol_error", dialerCause)
		}
		if targetCause != causePeerClosed {
			t.Fatalf("target close cause = %v, want peer_closed", targetCause)
		}
	})
}

// TestForwardOutstandingPingsCapped checks that pings a side does not answer
// do not accumulate credit for uncounted Pongs.
func TestForwardOutstandingPingsCapped(t *testing.T) {
	sides := frameSides()
	sides.pingInterval = 10 * time.Millisecond
	dialer, _, _, _, done, cancel := runForwardForFrames(t, sides)
	defer cancel()

	for range 5 {
		waitForSignal(t, dialer.pingCh, "a relay Ping")
	}
	for range 5 {
		dialer.send(testPong, nil)
	}
	result := waitForward(t, done)
	if result.cause != causeProtocolError {
		t.Fatalf("closeResult cause = %v, want protocol_error", result.cause)
	}
}

// TestForwardControlFramesCostNothing checks that control frames take no
// bandwidth tokens and add no usage.
func TestForwardControlFramesCostNothing(t *testing.T) {
	dialer, _, bw, m, done, cancel := runForwardForFrames(t, frameSides())

	payload := []byte("payload")
	dialer.send(testBinary, payload)
	dialer.send(testPing, []byte("ping"))
	dialer.send(testPing, []byte("ping"))

	select {
	case <-dialer.pongCh:
	case <-time.After(5 * time.Second):
		t.Fatal("no Pong")
	}
	time.Sleep(50 * time.Millisecond)

	calls := bw.recorded()
	if len(calls) != 1 {
		t.Fatalf("bandwidth calls = %v, want only the payload", calls)
	}
	if calls[0].cost != len(payload) {
		t.Fatalf("bandwidth cost = %d, want %d", calls[0].cost, len(payload))
	}
	if got := m.usage().Users["alice"].BytesSent; got != int64(len(payload)) {
		t.Fatalf("alice bytes_sent = %d, want %d", got, len(payload))
	}
	cancel()
	waitForward(t, done)
}
