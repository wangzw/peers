package relayclient

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// phase is a record's position in its registration loop.
type phase uint8

const (
	phaseProbe phase = iota
	phaseNonce
	phaseRegister
	phaseLive
	phaseWait
	phaseHalted
)

// probeInterval is how often a record refreshes GET /v2/me while not halted.
// It is a variable so a test can shorten it.
var probeInterval = relayProbeInterval()

// logLimit tracks the Warn lines of one kind a record writes.
type logLimit struct {
	lastLine   time.Time
	suppressed int
}

// record is one configured relay's state and loop.
type record struct {
	client *Client
	entry  config.RelayEntry
	gen    uint64
	route  proxyRoute
	http   *httpClients
	// fileKey is the canonical relay address the client counts this relay's
	// file-transfer connections under, so the count outlives a record that
	// Reconfigure replaces.
	fileKey string

	ctx    context.Context
	cancel context.CancelFunc
	// probeNow wakes the live loop to probe after a 4002 or 4003 close.
	probeNow chan struct{}
	// eventCh signals the live loop that an event arrived, to restart the
	// silence deadline.
	eventCh chan struct{}

	mu                sync.Mutex
	phase             phase
	halted            bool
	regStop           bool
	stop              StopCause
	keyRefusal        KeyRefusal
	facts             *RelayFacts
	failures          int
	loss              time.Time
	probeFlag         bool
	probeDue          time.Time
	nextAttempt       time.Time
	relayAsked        time.Time
	capped            bool
	detail            string
	registrationID    string
	liveToken         uint64
	heartbeat         time.Duration
	registeredAt      time.Time
	lastEvent         time.Time
	noticeAt          time.Time
	noticeLimit       relayproto.Limit
	latestDialFailure *Error
	dialWaitUntil     time.Time
	dialWaitErr       *Error
	dialWaits         map[string]dialWaitEntry
	learnedCanonical  string
	acceptsByTag      map[string]int
	accepts           int
	pendingAccepts    map[string]*pendingAccept
	stopping          bool
	acceptWG          sync.WaitGroup
	declineSem        chan struct{}
	haltCh            chan struct{}
	haltOnce          sync.Once
	logLimits         map[string]*logLimit
}

// dialWaitEntry is the wait before a dial to one rendezvous id may be tried.
type dialWaitEntry struct {
	until time.Time
	err   *Error
	at    time.Time
}

// newRecord returns a record for the entry with a fresh generation.
func (c *Client) newRecord(e config.RelayEntry, gen uint64) *record {
	route := c.route(e.Address)
	if route.addr != "" {
		c.logger.Info("relay_proxy_reached",
			"relay", e.Name,
			"proxy", route.addr,
			"message", "relay "+e.Name+": reached through proxy "+route.addr)
	}
	ctx, cancel := context.WithCancel(c.ctx)
	fileKey := e.Address
	if canonical, err := relayaddr.Canonical(e.Address); err == nil {
		fileKey = canonical
	}
	return &record{
		client:         c,
		entry:          e,
		gen:            gen,
		route:          route,
		fileKey:        fileKey,
		http:           newHTTPClients(e, route, c.rootCAs, c.version, c.settings.DialTimeout(), c.source, c.persistDir),
		ctx:            ctx,
		cancel:         cancel,
		phase:          phaseProbe,
		probeNow:       make(chan struct{}, 1),
		eventCh:        make(chan struct{}, 1),
		dialWaits:      map[string]dialWaitEntry{},
		acceptsByTag:   map[string]int{},
		pendingAccepts: map[string]*pendingAccept{},
		declineSem:     make(chan struct{}, maxDeclinesInFlight),
		haltCh:         make(chan struct{}),
		logLimits:      map[string]*logLimit{},
	}
}

// cancelRun cancels the record's loop and every stream it holds.
func (r *record) cancelRun() {
	r.cancel()
}

// closeIdle closes the record's pooled request and stream connections. It runs
// from shutdown after the record's accept goroutines and its dials in flight
// have stopped, and from the record's loop when it exits, before the loop's
// wait-group entry is released, so a connection returned to a pool after
// shutdown's close cannot stay open.
func (r *record) closeIdle() {
	r.http.stream.CloseIdleConnections()
	r.http.request.CloseIdleConnections()
}

// shutdown stops the record and waits for its accept, decline, probe and
// keepalive goroutines and its dials in flight, so no callback runs after it
// returns, then closes idle connections.
func (r *record) shutdown() {
	r.mu.Lock()
	r.stopping = true
	r.mu.Unlock()
	r.cancelRun()
	r.acceptWG.Wait()
	r.closeIdle()
}

// haltNow signals the live loop that the record halted and cancels every accept
// still in flight, so a halt stops every request to the relay.
func (r *record) haltNow() {
	r.haltOnce.Do(func() {
		close(r.haltCh)
		r.mu.Lock()
		for _, p := range r.pendingAccepts {
			p.cancel()
		}
		r.mu.Unlock()
	})
}

// beginTracked adds one entry to the record's accept group unless the record is
// stopping. The check and the addition are atomic, so no entry is added after
// shutdown's wait has begun.
func (r *record) beginTracked() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopping {
		return false
	}
	r.acceptWG.Add(1)
	return true
}

// startAsync runs fn in a goroutine the record waits for on shutdown, unless the
// record is stopping.
func (r *record) startAsync(fn func()) bool {
	if !r.beginTracked() {
		return false
	}
	go func() {
		defer r.acceptWG.Done()
		fn()
	}()
	return true
}

// boundedContext returns a context cancelled after d on the client's clock and
// a function that stops the timer and releases the context.
func (r *record) boundedContext(parent context.Context, d time.Duration) (context.Context, func()) {
	ctx, cancel := context.WithCancel(parent)
	stop := r.client.clock.AfterFunc(d, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

// run is the record's loop. It closes the record's idle connections when the
// loop returns, before the client's wait group sees the goroutine exit.
func (r *record) run() {
	defer r.closeIdle()
	if r.entry.Register {
		r.runRegistering()
		return
	}
	r.runOff()
}

// runRegistering runs the probe/register/live/wait loop of an entry set to
// register.
func (r *record) runRegistering() {
	for {
		if r.ctx.Err() != nil || r.isHalted() {
			return
		}
		if r.probeNeeded() {
			err := r.probe()
			if r.ctx.Err() != nil {
				return
			}
			if r.isHalted() {
				return
			}
			if err != nil {
				r.waitAfter(err, false)
				continue
			}
		}
		if r.client.onAttemptWait != nil {
			r.client.reportAttempt(r.client.clock.Now())
		}
		res := r.registerAndStay()
		if r.ctx.Err() != nil || r.isHalted() {
			return
		}
		if res.lost {
			r.waitAfter(res.err, true)
			continue
		}
		if res.err != nil {
			r.waitAfter(res.err, false)
			continue
		}
	}
}

// runOff runs the probe loop of an entry not set to register.
func (r *record) runOff() {
	for {
		if r.ctx.Err() != nil || r.isHalted() {
			return
		}
		if r.probeNeeded() {
			err := r.probe()
			if r.ctx.Err() != nil || r.isHalted() {
				return
			}
			if err != nil {
				r.waitAfter(err, false)
				continue
			}
		}
		until := r.timeUntilProbe()
		if until <= 0 {
			continue
		}
		r.sleepUntilProbe(until)
	}
}

// sleepUntilProbe waits for d, until the record is cancelled, or until a probe
// is requested, so a registration-off record probes at once after a data
// connection closes with 4002 or 4003.
func (r *record) sleepUntilProbe(d time.Duration) {
	if d <= 0 {
		return
	}
	ch := make(chan struct{})
	var once sync.Once
	stop := r.client.clock.AfterFunc(d, func() { once.Do(func() { close(ch) }) })
	defer stop()
	select {
	case <-r.ctx.Done():
	case <-r.probeNow:
	case <-ch:
	}
}

// probeNeeded reports whether the record should call GET /v2/me now.
func (r *record) probeNeeded() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.facts == nil || r.probeFlag {
		return true
	}
	return !r.probeDue.IsZero() && !r.client.clock.Now().Before(r.probeDue)
}

// timeUntilProbe returns how long until the next periodic probe.
func (r *record) timeUntilProbe() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.probeDue.IsZero() {
		return probeInterval
	}
	return r.probeDue.Sub(r.client.clock.Now())
}

// sleep waits for d or until the record is cancelled.
func (r *record) sleep(d time.Duration) {
	if d <= 0 {
		return
	}
	ch := make(chan struct{})
	var once sync.Once
	stop := r.client.clock.AfterFunc(d, func() { once.Do(func() { close(ch) }) })
	defer stop()
	select {
	case <-r.ctx.Done():
	case <-ch:
	}
}

// waitAfter schedules the next attempt after err and sleeps until it is due.
// afterLoss reports that this wait follows a lost registration.
func (r *record) waitAfter(err *Error, afterLoss bool) {
	err = r.client.stamp(err)
	now := r.client.clock.Now()
	r.mu.Lock()
	if afterLoss {
		r.loss = now
		r.failures = 0
	}
	failures := r.failures
	loss := r.loss
	r.mu.Unlock()
	stated := time.Duration(0)
	if err != nil {
		stated = err.statedRaw
		if stated == 0 && !err.ResetsAt.IsZero() {
			stated = err.ResetsAt.Sub(now)
		}
	}
	out := r.client.computeWait(waitInput{
		Failures:  failures,
		AfterLoss: afterLoss,
		Loss:      loss,
		Failure:   err,
		Stated:    stated,
		Min:       r.client.settings.ReconnectMin(),
		Max:       r.client.settings.ReconnectMax(),
		Grace:     r.client.settings.ReconnectGrace(),
		Now:       now,
	})
	detail := ""
	if err != nil {
		detail = failureDetail(err)
	}
	r.mu.Lock()
	r.failures = out.Failures
	r.nextAttempt = out.Next
	r.relayAsked = out.RelayAsked
	r.capped = out.Capped
	r.phase = phaseWait
	r.detail = detail + out.text()
	r.mu.Unlock()
	if out.Next.IsZero() {
		return
	}
	r.sleep(out.Next.Sub(now))
}

// isHalted reports whether the record has stopped.
func (r *record) isHalted() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.halted
}

// haltKey stops the record after a key refusal.
func (r *record) haltKey(err *Error) {
	err = r.client.stamp(err)
	r.mu.Lock()
	r.halted = true
	r.phase = phaseHalted
	r.stop = StoppedKeyRejected
	r.keyRefusal = err.KeyRefusal
	detail := stopDetail(err)
	if !r.entry.Register {
		detail = stoppedDialDetail(err)
	}
	r.detail = detail
	r.mu.Unlock()
	r.haltNow()
}

// haltSuperseded stops the record after its registration was superseded.
func (r *record) haltSuperseded() {
	err := r.client.stamp(&Error{Stopped: StoppedSuperseded, Name: r.entry.Name, Relay: r.entry.Address})
	r.mu.Lock()
	r.halted = true
	r.phase = phaseHalted
	r.stop = StoppedSuperseded
	detail := stopDetail(err)
	if !r.entry.Register {
		detail = stoppedDialDetail(err)
	}
	r.detail = detail
	r.mu.Unlock()
	r.haltNow()
}

// setRegistrationStop stops registering because the relay's canonical address
// differs from the entry's. Dialing stays possible, so the record is usable.
func (r *record) setRegistrationStop(canonical string) {
	detail := addressMismatchDetail(r.entry.Name, r.entry.Address, canonical, r.client.source, r.client.persistDir)
	r.mu.Lock()
	r.halted = true
	r.regStop = true
	r.phase = phaseHalted
	r.detail = detail
	r.mu.Unlock()
	r.haltNow()
}

// status returns the record's exported status.
func (r *record) status() Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.client.clock.Now()
	detail := r.detail
	if !r.entry.Register {
		detail = r.offDetailLocked(now)
	}
	st := Status{
		Name:        r.entry.Name,
		Address:     r.entry.Address,
		Proxy:       r.route.addr,
		State:       r.stateLocked(),
		Detail:      detail,
		Stopped:     r.stop,
		NextAttempt: r.nextAttempt,
		RelayAsked:  r.relayAsked,
		Capped:      r.capped,
	}
	if r.phase == phaseLive {
		st.RegisteredSince = r.registeredAt
	}
	if r.dialWaitUntil.After(now) {
		st.DialWaitUntil = r.dialWaitUntil
	}
	if !r.noticeAt.IsZero() && now.Sub(r.noticeAt) <= time.Hour {
		st.Notice = noticeText(r.noticeAt, r.noticeLimit)
	}
	if r.facts != nil {
		facts := *r.facts
		facts.Usage = cloneMeUsage(r.facts.Usage)
		st.Facts = &facts
	}
	return st
}

// cloneMeUsage returns a MeUsage that shares no pointer with in.
func cloneMeUsage(in relayproto.MeUsage) relayproto.MeUsage {
	out := in
	if in.QuotaUsed != nil {
		v := *in.QuotaUsed
		out.QuotaUsed = &v
	}
	if in.QuotaResetsAt != nil {
		v := *in.QuotaResetsAt
		out.QuotaResetsAt = &v
	}
	return out
}

// offDetailLocked returns a registration-off record's detail: the stop, then a
// running dial wait, then the latest dial failure.
func (r *record) offDetailLocked(now time.Time) string {
	if r.stop != NotStopped {
		return r.detail
	}
	if r.dialWaitUntil.After(now) {
		return dialWaitDetail(r.dialWaitUntil)
	}
	if r.latestDialFailure != nil {
		return dialFailureDetail(r.latestDialFailure)
	}
	return ""
}

// stateLocked returns the relay state the user sees.
func (r *record) stateLocked() State {
	if !r.entry.Register {
		return RegistrationOff
	}
	if r.halted {
		return RegistrationFailed
	}
	if r.phase == phaseLive {
		return Registered
	}
	return Registering
}

// dataConnClosed reacts to a data connection's close. A 4002 or 4003 close
// starts a probe, whose answer decides whether the key is refused.
func (r *record) dataConnClosed(code int) {
	if code != int(relayproto.CloseKeyInvalid) && code != int(relayproto.CloseQuotaExhausted) {
		r.client.logger.Debug("relay closed the data connection", "relay", r.entry.Name, "code", code)
		return
	}
	r.mu.Lock()
	r.probeFlag = true
	r.mu.Unlock()
	select {
	case r.probeNow <- struct{}{}:
	default:
	}
}

// noticeLimit is the limit a dial_refused event names.
func (r *record) setNotice(limit relayproto.Limit) {
	r.mu.Lock()
	r.noticeAt = r.client.clock.Now()
	r.noticeLimit = limit
	r.mu.Unlock()
}

// logWarn writes at most one Warn line per minute per kind, counting the lines
// suppressed in between.
func (r *record) logWarn(kind, msg string) {
	now := r.client.clock.Now()
	r.mu.Lock()
	lim := r.logLimits[kind]
	if lim == nil {
		lim = &logLimit{}
		r.logLimits[kind] = lim
	}
	if !lim.lastLine.IsZero() && now.Sub(lim.lastLine) < time.Minute {
		lim.suppressed++
		r.mu.Unlock()
		return
	}
	suppressed := lim.suppressed
	lim.suppressed = 0
	lim.lastLine = now
	r.mu.Unlock()
	if suppressed > 0 {
		msg += " (" + itoa(suppressed) + " similar lines suppressed)"
	}
	r.client.logger.Warn(msg, "relay", r.entry.Name)
}

// logRelayMessage writes the relay's own error message at Debug, with the
// validated code and the entry name; it never reaches a text.
func (r *record) logRelayMessage(e *Error) {
	if e != nil && e.message != "" {
		r.client.logger.Debug("relay refusal", "relay", r.entry.Name, "code", e.Code, "message", e.message)
	}
}

// itoa formats a non-negative int without importing strconv here.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

// fileCapLocked returns the most file-transfer connections this record may
// hold. r.mu must be held.
func (r *record) fileCapLocked() int {
	limit := int64(0)
	if r.facts != nil {
		limit = r.facts.Limits.RelayedConnections
	}
	return fileCap(limit)
}

// fileCap returns the most file-transfer connections this record's relay may
// carry.
func (r *record) fileCap() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.fileCapLocked()
}

// takeFileSlot reserves one file-transfer slot through this record's relay,
// reporting whether it was taken and the number of connections held.
func (r *record) takeFileSlot() (bool, int) {
	return r.client.takeFileSlot(r.fileKey, r.fileCap())
}

// fileAtCap reports whether this Broker holds as many file-transfer
// connections through this record's relay as its cap allows.
func (r *record) fileAtCap() bool {
	return r.client.fileAtCap(r.fileKey, r.fileCap())
}

// releaseFileSlot gives one file-transfer slot through this record's relay back.
func (r *record) releaseFileSlot() {
	r.client.releaseFileSlot(r.fileKey)
}

// fileFullError returns the FileConnectionsFull failure naming held
// connections.
func (r *record) fileFullError(held int) *Error {
	return r.client.stamp(&Error{
		Reason: FileConnectionsFull,
		Name:   r.entry.Name,
		Relay:  r.entry.Address,
		held:   held,
	})
}

// dialedFileConn is a dialed file-transfer connection that holds one slot until
// it closes.
type dialedFileConn struct {
	net.Conn
	release func()
	once    sync.Once
}

// Close releases the connection's slot and closes the connection.
func (c *dialedFileConn) Close() error {
	c.once.Do(c.release)
	return c.Conn.Close()
}

// admittedFileConn is an accepted file-transfer connection that holds a slot
// from AdmitFile until it closes.
type admittedFileConn struct {
	net.Conn
	client   *Client
	rec      *record
	mu       sync.Mutex
	admitted bool
	released bool
	closed   bool
}

// admit counts the connection toward its relay's cap, or returns
// FileConnectionsFull at the cap.
func (c *admittedFileConn) admit() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errNotAFileConnection
	}
	if c.admitted {
		return nil
	}
	ok, held := c.rec.takeFileSlot()
	if !ok {
		return c.rec.fileFullError(held)
	}
	c.admitted = true
	return nil
}

// Close releases the connection's slot, when it was admitted, and closes the
// connection.
func (c *admittedFileConn) Close() error {
	c.mu.Lock()
	c.closed = true
	release := c.admitted && !c.released
	if release {
		c.released = true
	}
	c.mu.Unlock()
	if release {
		c.rec.releaseFileSlot()
	}
	return c.Conn.Close()
}
