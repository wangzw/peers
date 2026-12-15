package relay

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

const (
	forwardBufferSize         = 32 * 1024
	defaultIdleTimeout        = 2 * time.Minute
	defaultPingInterval       = 30 * time.Second
	defaultFrameTimeout       = 60 * time.Second
	defaultDataWriteTimeout   = 30 * time.Second
	controlFrameWindow        = time.Second
	maxControlFramesPerWindow = 2
)

var (
	forwardBufferGets atomic.Int64
	forwardBufferPuts atomic.Int64
)

func getForwardBuffer() *[]byte {
	forwardBufferGets.Add(1)
	return forwardBuffers.Get().(*[]byte)
}

func putForwardBuffer(buf *[]byte) {
	forwardBufferPuts.Add(1)
	forwardBuffers.Put(buf)
}

var (
	errFramePing       = errors.New("relayserver: ping frame")
	errFramePong       = errors.New("relayserver: pong frame")
	errFrameClose      = errors.New("relayserver: close frame")
	errFrameText       = errors.New("relayserver: text message")
	errFrameTooBig     = errors.New("relayserver: message too big")
	errFrameFragmented = errors.New("relayserver: fragmented message")
	errFrameProtocol   = errors.New("relayserver: protocol error")
)

var forwardBuffers = sync.Pool{New: func() any {
	buf := make([]byte, forwardBufferSize)
	return &buf
}}

// dataConn is one data connection of a relayed connection.
//
// ReadMessage reads one frame into buf and returns (n, nil) only for a binary
// message sent as one frame with the final bit set, its payload in buf[:n].
// Every other frame returns an error wrapping one of errFramePing (payload in
// buf[:n]), errFramePong, errFrameClose, errFrameText, errFrameTooBig,
// errFrameFragmented or errFrameProtocol; any other error means the
// connection failed. ReadMessage is called from one goroutine at a time.
//
// WriteMessage, Ping, Pong and Close are safe to call concurrently with each
// other and with that one ReadMessage. Close is idempotent, the first cause
// winning, and makes a pending call return an error.
type dataConn interface {
	ReadMessage(buf []byte) (int, error)
	WriteMessage([]byte) error
	Ping() error
	Pong(payload []byte) error
	Close(closeCause) error
}

// bandwidth takes the tokens a message costs from the direction's own bucket,
// then from the sending relay user's bucket and then from the relay-wide
// bucket. The direction's bucket refills at the rate user sends over one
// connection of purpose. waited is the time it had to wait; its error ends the
// direction that called it.
type bandwidth interface {
	takeBandwidth(ctx context.Context, user string, purpose relayproto.Purpose, conn *bucket, cost int) (waited time.Duration, err error)
}

// closeCause is the reason a data connection closes.
type closeCause int

const (
	causePeerClosed closeCause = iota + 1
	causeIdleTimeout
	causePingTimeout
	causeWriteTimeout
	causeKeyInvalid
	causeQuotaExhausted
	causeProtocolError
	causeMessageTooBig
	causeTextMessage
	causeRelayStopping
	causeSelfClosed
)

// String returns the close reason the relay reports for the cause.
func (c closeCause) String() string {
	switch c {
	case causePeerClosed, causeSelfClosed:
		return "peer_closed"
	case causeIdleTimeout:
		return "idle_timeout"
	case causePingTimeout:
		return "ping_timeout"
	case causeWriteTimeout:
		return "write_timeout"
	case causeKeyInvalid:
		return "key_invalid"
	case causeQuotaExhausted:
		return "quota_exhausted"
	case causeProtocolError:
		return "protocol_error"
	case causeMessageTooBig:
		return "message_too_big"
	case causeTextMessage:
		return "text_message"
	case causeRelayStopping:
		return "relay_stopping"
	default:
		return "unset"
	}
}

// Error returns the close reason, so the cause can be a context cancellation
// cause.
func (c closeCause) Error() string { return c.String() }

// sideInfo describes the two sides of a relayed connection. A zero duration
// takes the fixed rule; a nil idleTimeout takes the default idle timeout; a nil
// clock takes the process clock.
type sideInfo struct {
	dialerUser   string
	targetUser   string
	purpose      relayproto.Purpose
	idleTimeout  func() time.Duration
	pingInterval time.Duration
	frameTimeout time.Duration
	writeTimeout time.Duration
	clock        timerClock
	timeScale    timeScaler
}

// timerClock schedules a timer's expiry and reads the time the pausable timers
// measure against. The product uses realClock; a test injects a fake clock so
// that a timer expires only when the test advances it.
type timerClock interface {
	now() time.Time
	afterFunc(d time.Duration, fn func()) timerStopper
}

// timerStopper is the part of a scheduled timer the pausable timers use.
type timerStopper interface {
	Stop() bool
}

func (s sideInfo) pingEvery() time.Duration {
	if s.pingInterval > 0 {
		return s.timeScale.scale(s.pingInterval)
	}
	return s.timeScale.scale(defaultPingInterval)
}

func (s sideInfo) frameLimit() time.Duration {
	if s.frameTimeout > 0 {
		return s.timeScale.scale(s.frameTimeout)
	}
	return s.timeScale.scale(defaultFrameTimeout)
}

func (s sideInfo) writeLimit() time.Duration {
	if s.writeTimeout > 0 {
		return s.timeScale.scale(s.writeTimeout)
	}
	return s.timeScale.scale(defaultDataWriteTimeout)
}

func (s sideInfo) idleLimit() time.Duration {
	if s.idleTimeout != nil {
		if d := s.idleTimeout(); d > 0 {
			return d
		}
	}
	return defaultIdleTimeout
}

// closeResult is what forward reports when a relayed connection ends.
type closeResult struct {
	fromDialer int64
	fromTarget int64
	throttled  time.Duration
	cause      closeCause
}

type direction struct {
	from   dataConn
	to     dataConn
	buf    []byte
	fromIs bool
	toIs   bool

	fromUser  string
	timeScale timeScaler
	ping      *pausableTimer
	frame     *pausableTimer
	// conn is the direction's own bandwidth bucket, charged before the user's
	// and the relay-wide ones; it lives as long as the relayed connection.
	conn bucket

	ctrlMu           sync.Mutex
	controlFrames    []time.Time
	lastPong         time.Time
	outstandingPings int
}

type forwarding struct {
	parent  context.Context
	connCtx context.Context
	cancel  context.CancelCauseFunc

	dialer dataConn
	target dataConn
	sides  sideInfo
	bw     bandwidth
	m      *meter

	idle      *pausableTimer
	dialerDir *direction
	targetDir *direction

	mu          sync.Mutex
	terminated  bool
	cause       closeCause
	fromDialer  int64
	fromTarget  int64
	throttled   time.Duration
	waitingDirs int

	once      sync.Once
	stopWatch func() bool
}

func forward(ctx context.Context, dialer, target dataConn, sides sideInfo, bw bandwidth, m *meter) closeResult {
	connCtx, cancel := context.WithCancelCause(ctx)
	f := &forwarding{
		parent:  ctx,
		connCtx: connCtx,
		cancel:  cancel,
		dialer:  dialer,
		target:  target,
		sides:   sides,
		bw:      bw,
		m:       m,
	}
	dialerBufPtr := getForwardBuffer()
	targetBufPtr := getForwardBuffer()
	defer putForwardBuffer(dialerBufPtr)
	defer putForwardBuffer(targetBufPtr)
	dialerBuf := *dialerBufPtr
	targetBuf := *targetBufPtr

	dialerDir := &direction{
		from:      dialer,
		to:        target,
		buf:       dialerBuf,
		fromIs:    true,
		toIs:      false,
		fromUser:  sides.dialerUser,
		timeScale: sides.timeScale,
	}
	targetDir := &direction{
		from:      target,
		to:        dialer,
		buf:       targetBuf,
		fromIs:    false,
		toIs:      true,
		fromUser:  sides.targetUser,
		timeScale: sides.timeScale,
	}
	clock := sides.clock
	f.idle = newPausableTimer(clock, sides.idleLimit, false, func() {
		f.terminate(causeIdleTimeout, causeIdleTimeout, causeIdleTimeout)
	})
	dialerDir.ping = newPausableTimer(clock, sides.pingEvery, true, func() { f.ping(dialerDir) })
	dialerDir.frame = newPausableTimer(clock, sides.frameLimit, false, func() { f.endSide(true, causePingTimeout) })
	targetDir.ping = newPausableTimer(clock, sides.pingEvery, true, func() { f.ping(targetDir) })
	targetDir.frame = newPausableTimer(clock, sides.frameLimit, false, func() { f.endSide(false, causePingTimeout) })
	f.dialerDir = dialerDir
	f.targetDir = targetDir

	f.stopWatch = context.AfterFunc(ctx, func() {
		cause := cancellationCause(ctx)
		f.terminate(cause, cause, cause)
	})

	f.m.opened(sides.dialerUser, sides.targetUser)

	dialerDir.ping.start()
	dialerDir.frame.start()
	targetDir.ping.start()
	targetDir.frame.start()
	f.idle.start()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		f.run(targetDir)
	}()
	f.run(dialerDir)
	wg.Wait()

	if f.stopWatch != nil {
		f.stopWatch()
	}
	f.stopTimers()
	f.waitTimers()
	f.terminate(causePeerClosed, causePeerClosed, causePeerClosed)

	f.mu.Lock()
	result := closeResult{
		fromDialer: f.fromDialer,
		fromTarget: f.fromTarget,
		throttled:  f.throttled,
		cause:      f.cause,
	}
	f.mu.Unlock()
	return result
}

func (f *forwarding) run(d *direction) {
	defer d.ping.stop()
	defer d.frame.stop()
	for {
		if f.stopped() {
			f.cancelOnParentCause()
			return
		}
		n, err := d.from.ReadMessage(d.buf)
		if f.stopped() {
			f.cancelOnParentCause()
			return
		}
		if err != nil {
			d.frame.reset()
			if f.handleFrame(d, n, err) {
				return
			}
			continue
		}
		d.frame.reset()
		if n == 0 {
			f.endSide(d.fromIs, causeProtocolError)
			return
		}
		if !f.forwardMessage(d, n) {
			return
		}
	}
}

func (f *forwarding) stopped() bool {
	return f.isTerminated() || f.connCtx.Err() != nil
}

func (f *forwarding) handleFrame(d *direction, n int, err error) bool {
	switch {
	case errors.Is(err, errFramePing):
		if !d.countControl() {
			f.endSide(d.fromIs, causeProtocolError)
			return true
		}
		if !d.takePongAllowance() {
			return false
		}
		if err := f.writeWithTimeout(d.fromIs, func() error { return d.from.Pong(d.buf[:n]) }); err != nil {
			f.cancelOnParentCause()
			if !f.isTerminated() {
				f.endSide(d.fromIs, causeSelfClosed)
			}
			return true
		}
		return false
	case errors.Is(err, errFramePong):
		if d.notePong() {
			f.endSide(d.fromIs, causeProtocolError)
			return true
		}
		return false
	case errors.Is(err, errFrameClose):
		if !d.countControl() {
			f.endSide(d.fromIs, causeProtocolError)
		} else {
			f.endSide(d.fromIs, causeSelfClosed)
		}
		return true
	case errors.Is(err, errFrameText):
		f.endSide(d.fromIs, causeTextMessage)
		return true
	case errors.Is(err, errFrameTooBig):
		f.endSide(d.fromIs, causeMessageTooBig)
		return true
	case errors.Is(err, errFrameFragmented), errors.Is(err, errFrameProtocol):
		f.endSide(d.fromIs, causeProtocolError)
		return true
	default:
		if f.isTerminated() {
			return true
		}
		f.endSide(d.fromIs, causeSelfClosed)
		return true
	}
}

func (d *direction) countControl() bool {
	now := time.Now()
	d.ctrlMu.Lock()
	defer d.ctrlMu.Unlock()
	cutoff := now.Add(-d.timeScale.scale(controlFrameWindow))
	kept := d.controlFrames[:0]
	for _, at := range d.controlFrames {
		if at.After(cutoff) {
			kept = append(kept, at)
		}
	}
	d.controlFrames = append(kept, now)
	return len(d.controlFrames) <= maxControlFramesPerWindow
}

func (d *direction) takePongAllowance() bool {
	now := time.Now()
	d.ctrlMu.Lock()
	defer d.ctrlMu.Unlock()
	if !d.lastPong.IsZero() && now.Sub(d.lastPong) < d.timeScale.scale(controlFrameWindow) {
		return false
	}
	d.lastPong = now
	return true
}

func (d *direction) notePingSent() {
	d.ctrlMu.Lock()
	defer d.ctrlMu.Unlock()
	if d.outstandingPings < 1 {
		d.outstandingPings = 1
	}
}

func (d *direction) notePong() (over bool) {
	d.ctrlMu.Lock()
	if d.outstandingPings > 0 {
		d.outstandingPings--
		d.ctrlMu.Unlock()
		return false
	}
	d.ctrlMu.Unlock()
	return !d.countControl()
}

func (f *forwarding) forwardMessage(d *direction, n int) bool {
	if f.stopped() {
		return false
	}
	lim := f.m.quotaFor(d.fromUser)
	if f.stopped() {
		return false
	}
	res := f.m.addCounted(d.fromUser, int64(n), lim)
	if res.exhaustedBefore {
		f.quotaUsedUp(d.fromUser, res)
		return false
	}
	if d.fromIs {
		f.fromDialer += int64(n)
	} else {
		f.fromTarget += int64(n)
	}
	completed := false
	if res.crossed {
		defer func() {
			if !completed {
				f.finishQuotaCrossing(d.fromUser, res)
			}
		}()
	}

	d.ping.pause()
	d.frame.pause()
	f.idle.pause()
	f.beginWait()
	waited, err := f.bw.takeBandwidth(f.connCtx, d.fromUser, f.sides.purpose, &d.conn, n)
	f.endWait()
	if waited > 0 {
		f.m.throttled(d.fromUser, waited)
		f.mu.Lock()
		f.throttled += waited
		f.mu.Unlock()
	}
	if err != nil {
		f.cancelOnParentCause()
		if f.isTerminated() || res.crossed {
			return false
		}
		f.endSide(d.fromIs, causeSelfClosed)
		return false
	}
	if f.stopped() {
		f.cancelOnParentCause()
		return false
	}

	err = f.writeWithTimeout(d.toIs, func() error { return d.to.WriteMessage(d.buf[:n]) })
	if err != nil {
		f.cancelOnParentCause()
		if f.isTerminated() || res.crossed {
			return false
		}
		f.endSide(d.toIs, causeSelfClosed)
		return false
	}
	if res.crossed {
		completed = true
		f.finishQuotaCrossing(d.fromUser, res)
		return false
	}
	d.ping.resume()
	d.frame.resume()
	f.idle.resume()
	f.idle.reset()
	return true
}

// quotaUsedUp reports that user's quota is already used up and this message is
// dropped. When another counted message is still crossing the quota, it waits
// for that forward to close the user's connections rather than closing one
// before the crossing message is forwarded. Otherwise it declares the quota
// close cause first, then emits and closes the user's other connections.
func (f *forwarding) quotaUsedUp(user string, res addResult) {
	if res.pending {
		if res.emit && f.m.onQuotaExhausted != nil {
			f.m.onQuotaExhausted(user, res.quota, res.resetsAt, true, false)
		}
		<-f.connCtx.Done()
		f.cancelOnParentCause()
		return
	}
	f.terminate(causeQuotaExhausted, causeQuotaExhausted, causeQuotaExhausted)
	if f.m.onQuotaExhausted != nil {
		f.m.onQuotaExhausted(user, res.quota, res.resetsAt, res.emit, true)
	}
}

// finishQuotaCrossing ends this connection with the quota close cause and
// completes the meter's crossing record. It declares the cause with terminate
// before emitting the event and closing the user's other connections, so a
// concurrent close frame or timeout cannot replace quota_exhausted.
func (f *forwarding) finishQuotaCrossing(user string, res addResult) {
	f.terminate(causeQuotaExhausted, causeQuotaExhausted, causeQuotaExhausted)
	quota, resetsAt, emit, closeConnections := f.m.finishCrossing(user, res)
	if f.m.onQuotaExhausted != nil {
		f.m.onQuotaExhausted(user, quota, resetsAt, emit, closeConnections)
	}
}

func (f *forwarding) ping(d *direction) {
	if f.isTerminated() || d.ping.isPaused() {
		return
	}
	d.notePingSent()
	err := f.writeWithTimeout(d.fromIs, func() error { return d.from.Ping() })
	if err == nil {
		return
	}
	f.cancelOnParentCause()
	if f.isTerminated() {
		return
	}
	f.endSide(d.fromIs, causeSelfClosed)
}

func (f *forwarding) writeWithTimeout(isDialer bool, write func() error) error {
	timer := time.AfterFunc(f.sides.writeLimit(), func() {
		f.endSide(isDialer, causeWriteTimeout)
	})
	err := write()
	timer.Stop()
	return err
}

func (f *forwarding) cancelOnParentCause() {
	if f.parent.Err() == nil {
		return
	}
	cause := cancellationCause(f.parent)
	f.terminate(cause, cause, cause)
}

func (f *forwarding) endSide(isDialer bool, sideCause closeCause) {
	if f.isTerminated() {
		return
	}
	if f.parent.Err() != nil {
		cause := cancellationCause(f.parent)
		f.terminate(cause, cause, cause)
		return
	}
	connCause := sideCause
	if sideCause == causeSelfClosed {
		connCause = causePeerClosed
	}
	if isDialer {
		f.terminate(sideCause, causePeerClosed, connCause)
	} else {
		f.terminate(causePeerClosed, sideCause, connCause)
	}
}

func (f *forwarding) terminate(dialerCause, targetCause, cause closeCause) {
	f.once.Do(func() {
		f.mu.Lock()
		f.terminated = true
		f.cause = cause
		f.mu.Unlock()
		f.cancel(cause)
		f.stopTimers()
		_ = f.dialer.Close(dialerCause)
		_ = f.target.Close(targetCause)
	})
}

func (f *forwarding) isTerminated() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.terminated
}

func (f *forwarding) beginWait() {
	f.mu.Lock()
	f.waitingDirs++
	first := f.waitingDirs == 1
	f.mu.Unlock()
	if first {
		f.m.waiting(1)
	}
}

func (f *forwarding) endWait() {
	f.mu.Lock()
	f.waitingDirs--
	last := f.waitingDirs == 0
	f.mu.Unlock()
	if last {
		f.m.waiting(-1)
	}
}

func (f *forwarding) stopTimers() {
	f.mu.Lock()
	dialerDir := f.dialerDir
	targetDir := f.targetDir
	idle := f.idle
	f.mu.Unlock()
	if dialerDir != nil {
		dialerDir.ping.stop()
		dialerDir.frame.stop()
	}
	if targetDir != nil {
		targetDir.ping.stop()
		targetDir.frame.stop()
	}
	if idle != nil {
		idle.stop()
	}
}

func (f *forwarding) waitTimers() {
	f.mu.Lock()
	dialerDir := f.dialerDir
	targetDir := f.targetDir
	idle := f.idle
	f.mu.Unlock()
	if dialerDir != nil {
		dialerDir.ping.wait()
		dialerDir.frame.wait()
	}
	if targetDir != nil {
		targetDir.ping.wait()
		targetDir.frame.wait()
	}
	if idle != nil {
		idle.wait()
	}
}

func cancellationCause(ctx context.Context) closeCause {
	var cause closeCause
	if errors.As(context.Cause(ctx), &cause) {
		return cause
	}
	return causeRelayStopping
}

// realClock is the timerClock of the product: the process clock.
type realClock struct{}

func (realClock) now() time.Time { return time.Now() }

func (realClock) afterFunc(d time.Duration, fn func()) timerStopper {
	return time.AfterFunc(d, fn)
}

// pausableTimer is a one-shot or periodic timer that pause and resume can stop
// and restart with the time it had left. All state is guarded by one mutex.
type pausableTimer struct {
	mu       sync.Mutex
	clock    timerClock
	period   func() time.Duration
	periodic bool
	fn       func()

	timer     timerStopper
	deadline  time.Time
	remaining time.Duration
	pausers   int
	stopped   bool
	fired     bool
	gen       uint64
	callbacks sync.WaitGroup
}

func newPausableTimer(clock timerClock, period func() time.Duration, periodic bool, fn func()) *pausableTimer {
	if clock == nil {
		clock = realClock{}
	}
	return &pausableTimer{clock: clock, period: period, periodic: periodic, fn: fn}
}

func (t *pausableTimer) start() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped || t.pausers > 0 || t.timer != nil || t.fired {
		return
	}
	t.armLocked(t.period())
}

func (t *pausableTimer) armLocked(d time.Duration) {
	if d < 0 {
		d = 0
	}
	t.deadline = t.clock.now().Add(d)
	t.gen++
	gen := t.gen
	t.timer = t.clock.afterFunc(d, func() { t.fire(gen) })
}

func (t *pausableTimer) fire(gen uint64) {
	t.mu.Lock()
	if t.stopped || t.pausers > 0 || gen != t.gen {
		t.mu.Unlock()
		return
	}
	t.timer = nil
	if t.periodic {
		t.armLocked(t.period())
	} else {
		t.fired = true
	}
	t.callbacks.Add(1)
	fn := t.fn
	t.mu.Unlock()
	defer t.callbacks.Done()
	fn()
}

func (t *pausableTimer) reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped {
		return
	}
	if t.pausers > 0 {
		t.remaining = t.period()
		return
	}
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}
	t.fired = false
	t.armLocked(t.period())
}

func (t *pausableTimer) pause() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped || t.fired {
		return
	}
	t.pausers++
	if t.pausers > 1 {
		return
	}
	t.remaining = t.deadline.Sub(t.clock.now())
	if t.remaining < 0 {
		t.remaining = 0
	}
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}
}

func (t *pausableTimer) resume() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped || t.pausers == 0 {
		return
	}
	t.pausers--
	if t.pausers > 0 {
		return
	}
	t.armLocked(t.remaining)
}

func (t *pausableTimer) isPaused() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.stopped || t.pausers > 0
}

// wait blocks until every callback that has started has returned. Call it after
// stop: stop takes the timer's lock, so a fire that passed its stopped check has
// already recorded its callback by the time stop returns.
func (t *pausableTimer) wait() {
	t.callbacks.Wait()
}

func (t *pausableTimer) stop() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.stopped = true
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}
}
