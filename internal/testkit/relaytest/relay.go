package relaytest

import (
	"crypto/x509"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// Options configures a fake relay.
type Options struct {
	// Hosts are the names and IP addresses in the relay's certificate; nil
	// means 127.0.0.1.
	Hosts []string
	// SelfSigned makes the relay present a self-signed leaf naming its hosts,
	// signed by its own key.
	SelfSigned bool
	// Manual delivers every request to Next instead of the engine.
	Manual bool
	// Users are the relay users the relay accepts; nil accepts every key as a
	// relay user with the default limits.
	Users []User
	// Durations overrides the engine's timeouts a test needs; a zero field
	// keeps its engine default.
	Durations Durations
	// Clock supplies the engine's time; nil means the system clock. A test
	// that passes a *Clock advances it by hand, so the engine's timers fire
	// when the test says rather than in real time.
	Clock relay.Clock
}

// User is one relay user the fake relay knows.
type User struct {
	// Name is the relay user's name.
	Name string
	// Keys are the user's API keys.
	Keys []Key
	// Limits is the user's limits; a zero field keeps its engine default.
	Limits Limits
}

// Key is one relay API key of a user.
type Key struct {
	// ID is the key's id.
	ID string
	// Secret is the key the Broker presents as its bearer credential.
	Secret string
	// State is the state of the key and its relay user.
	State KeyState
}

// KeyState is the state of a key and its relay user.
type KeyState int

// The key states.
const (
	// KeyValid is a key the relay accepts.
	KeyValid KeyState = iota
	// KeyRevoked is a key the relay marks revoked.
	KeyRevoked
	// UserDisabled is a valid key of a disabled relay user.
	UserDisabled
)

// Limits are the limits in force for one relay user.
type Limits struct {
	// Registrations is the number of live registrations the user may hold.
	Registrations int
	// RelayedConnections is the number of relayed connections the user may hold.
	RelayedConnections int
	// ControlConnections is the number of control-plane connections the user
	// may hold; zero means four times Registrations.
	ControlConnections int
	// AttemptsPerMinute is the number of registration and dial requests the
	// user may make in any 60 seconds.
	AttemptsPerMinute int
	// DialsPerTargetPerMinute is the number of dials the user may make to one
	// rendezvous id in any 60 seconds.
	DialsPerTargetPerMinute int
	// Bandwidth is the rate, in bytes per second, at which the user's sending
	// sides may forward data.
	Bandwidth int64
	// Quota is the payload bytes the user may send in one quota period; zero
	// means no quota.
	Quota int64
	// QuotaPeriod is the calendar period Quota covers.
	QuotaPeriod QuotaPeriod
}

// QuotaPeriod is the calendar period a relay user's traffic quota covers.
type QuotaPeriod string

// The quota periods.
const (
	// QuotaDay is a calendar day, from 00:00 UTC.
	QuotaDay QuotaPeriod = "day"
	// QuotaWeek is a calendar week, from Monday 00:00 UTC.
	QuotaWeek QuotaPeriod = "week"
	// QuotaMonth is a calendar month, from the first day 00:00 UTC.
	QuotaMonth QuotaPeriod = "month"
)

// Durations are the engine timeouts a test may shorten.
type Durations struct {
	// HeartbeatInterval is the interval of a registration stream's heartbeats.
	HeartbeatInterval time.Duration
	// RegistrationTimeout ends a registration after this long without a
	// keepalive.
	RegistrationTimeout time.Duration
	// AcceptTimeout bounds the time a target has to answer a dial notification.
	AcceptTimeout time.Duration
	// TokenLifetime is how long a data-connection token lives.
	TokenLifetime time.Duration
	// PairTimeout bounds how long one data connection waits for its peer.
	PairTimeout time.Duration
	// IdleTimeout ends a relayed connection with no payload byte.
	IdleTimeout time.Duration
}

// Request is one request the fake relay received, with its credentials
// redacted.
type Request struct {
	// Method is the request method.
	Method string
	// Path is the request path, without the query.
	Path string
	// Query is the request's query, with a token's value redacted.
	Query url.Values
	// Header is the request's headers, with the Authorization value redacted.
	Header http.Header
	// HasKey reports whether the request carried a relay API key.
	HasKey bool
	// HasToken reports whether the request carried a data-plane token.
	HasToken bool
	// Body is the request body, at most 64 KiB.
	Body []byte
	// Purpose is the connection type a dial request's body states; empty for
	// other requests or a dial request without a defined one.
	Purpose relayproto.Purpose
}

// RawRequest is one request handed to a test in manual mode.
type RawRequest struct {
	req        *http.Request
	w          http.ResponseWriter
	done       chan struct{}
	once       sync.Once
	served     chan struct{}
	servedOnce sync.Once
}

// Request returns the raw request.
func (r *RawRequest) Request() *http.Request { return r.req }

// Response returns the writer that answers the request.
func (r *RawRequest) Response() http.ResponseWriter { return r.w }

// Close ends the exchange, whether or not an answer was written. When no
// answer was written, the exchange ends with no response rather than the
// server's implicit 200.
func (r *RawRequest) Close() {
	r.once.Do(func() { close(r.done) })
}

// Done returns a channel closed when the handler for the manual request has
// returned, whether the test answered it, closed it or the request ended.
func (r *RawRequest) Done() <-chan struct{} { return r.served }

func (r *RawRequest) finish() { r.servedOnce.Do(func() { close(r.served) }) }

// Clock is a manual clock a test moves by hand. Its method set satisfies both
// the relay engine's Clock, through Now and NewTimer, and the relay client's
// Clock, through Now and AfterFunc, so one instance can drive a fake relay and
// a client together. It is safe for concurrent use. Advance fires every timer
// due at the new reading, in the order the timers were created. A timer armed
// with a non-positive duration is due at once but fires only on the next
// Advance. A stop function reports false once its timer has fired.
type Clock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*clockTimer
	armed  chan struct{}
	arms   chan time.Duration
}

// clockTimer is one timer a Clock holds: it either sends its deadline on ch or
// calls fn, once.
type clockTimer struct {
	clock    *Clock
	deadline time.Time
	ch       chan time.Time
	fn       func()
	stopped  bool
	fired    bool
}

// NewClock returns a manual clock whose time starts at now.
func NewClock(now time.Time) *Clock {
	return &Clock{now: now, armed: make(chan struct{}, 1), arms: make(chan time.Duration, 64)}
}

// Now returns the clock's current time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// NewTimer returns a relay.Timer that delivers on its channel when Advance
// moves the clock past d.
func (c *Clock) NewTimer(d time.Duration) relay.Timer {
	c.mu.Lock()
	t := &clockTimer{clock: c, deadline: c.now.Add(d), ch: make(chan time.Time, 1)}
	c.timers = append(c.timers, t)
	c.mu.Unlock()
	c.signalArm(d)
	return t
}

// AfterFunc calls f when Advance moves the clock past d and returns a function
// that stops the timer, reporting whether it prevented the call.
func (c *Clock) AfterFunc(d time.Duration, f func()) func() bool {
	c.mu.Lock()
	t := &clockTimer{clock: c, deadline: c.now.Add(d), fn: f}
	c.timers = append(c.timers, t)
	c.mu.Unlock()
	c.signalArm(d)
	return func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		if t.stopped || t.fired {
			return false
		}
		t.stopped = true
		return true
	}
}

// signalArm records that a timer of duration d was armed, for WaitArmed and
// WaitArmedFor.
func (c *Clock) signalArm(d time.Duration) {
	select {
	case c.armed <- struct{}{}:
	default:
	}
	select {
	case c.arms <- d:
	default:
	}
}

// Advance moves the clock forward by d and fires every timer that has come
// due. Their channels receive and their functions run before Advance returns.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	var due []*clockTimer
	kept := c.timers[:0]
	for _, t := range c.timers {
		if t.stopped {
			continue
		}
		if !t.fired && !t.deadline.After(c.now) {
			t.fired = true
			due = append(due, t)
			continue
		}
		kept = append(kept, t)
	}
	c.timers = kept
	c.mu.Unlock()
	for _, t := range due {
		if t.fn != nil {
			t.fn()
			continue
		}
		t.ch <- t.deadline
	}
}

// WaitArmed blocks until a timer has been created since the last call, so a
// test advances the clock only after the code under it has armed one. It fails
// the test when none appears within two seconds of real time.
func (c *Clock) WaitArmed(t testing.TB) {
	t.Helper()
	select {
	case <-c.armed:
	case <-time.After(2 * time.Second):
		t.Fatal("relaytest: no timer was armed within 2 seconds")
	}
}

// WaitArmedFor blocks until a timer of duration d has been created since the
// last call. It fails the test when none appears within two seconds of real
// time.
func (c *Clock) WaitArmedFor(t testing.TB, d time.Duration) {
	t.Helper()
	timeout := time.After(2 * time.Second)
	for {
		select {
		case got := <-c.arms:
			if got == d {
				return
			}
		case <-timeout:
			t.Fatalf("relaytest: no timer of %v was armed within 2 seconds", d)
		}
	}
}

// C returns the channel the timer delivers on.
func (t *clockTimer) C() <-chan time.Time { return t.ch }

// Stop reports whether it stopped a timer that had not fired, as
// time.Timer.Stop does.
func (t *clockTimer) Stop() bool {
	c := t.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	if t.stopped || t.fired {
		return false
	}
	t.stopped = true
	return true
}

// Relay is a fake relay listening on a loopback port. New registers its Close
// with the test's cleanup.
type Relay struct {
	srv       *relayServer
	closeOnce sync.Once
}

// New starts a fake relay and closes it at t's cleanup. It listens on
// 127.0.0.1 at a port the operating system chooses and serves a certificate
// for opts.Hosts, or for 127.0.0.1 when Hosts is nil; SelfSigned replaces the
// test authority with a self-signed leaf.
func New(t testing.TB, opts Options) *Relay {
	t.Helper()
	r := &Relay{srv: newRelayServer(t, opts)}
	t.Cleanup(r.Close)
	return r
}

// Addr returns the relay's canonical host:port.
func (r *Relay) Addr() string { return r.srv.address() }

// RootCAs returns the pool that trusts the relay's certificate chain. It is
// empty for a self-signed relay.
func (r *Relay) RootCAs() *x509.CertPool { return r.srv.rootCAs }

// CAPEM returns the PEM encoding of the authority that signed the relay's
// certificate, or of the self-signed leaf, so a test can install it where its
// client reads roots.
func (r *Relay) CAPEM() []byte { return r.srv.caPEM }

// Close stops the relay and closes every connection it accepted. It is
// idempotent.
func (r *Relay) Close() {
	r.closeOnce.Do(func() { r.srv.close() })
}

// Registered reports whether a registration for the rendezvous id is live.
func (r *Relay) Registered(id string) bool { return r.srv.isRegistered(id) }

// WaitRegistered waits until the rendezvous id has a live registration. The
// relay reports the registration once the engine has answered its stream, so a
// dial sent after this returns finds it. It fails t after 30 seconds.
func (r *Relay) WaitRegistered(t testing.TB, id string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if r.srv.isRegistered(id) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("relaytest: no registration for %s within 30 seconds", id)
}

// Requests returns every request the relay received, in arrival order, with
// credentials redacted.
func (r *Relay) Requests() []Request {
	r.srv.mu.Lock()
	defer r.srv.mu.Unlock()
	out := make([]Request, len(r.srv.requests))
	copy(out, r.srv.requests)
	return out
}

// WaitRequests waits until n requests have been received and returns their
// records in arrival order. It fails t after 30 seconds.
func (r *Relay) WaitRequests(t testing.TB, n int) []Request {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		r.srv.mu.Lock()
		got := len(r.srv.requests)
		r.srv.mu.Unlock()
		if got >= n {
			return r.Requests()
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("relaytest: fewer than %d requests within 30 seconds", n)
	return nil
}

// Next returns the next request handed to the test in manual mode. It fails t
// after 30 seconds.
func (r *Relay) Next(t testing.TB) *RawRequest {
	t.Helper()
	select {
	case rr := <-r.srv.manualCh:
		return rr
	case <-time.After(30 * time.Second):
		t.Fatalf("relaytest: no manual request within 30 seconds")
		return nil
	}
}

// RefuseNext makes the relay refuse the next request to the route template path
// with body. The endpoint answers the status the body's code names.
func (r *Relay) RefuseNext(path string, body relayproto.ErrorBody) {
	r.srv.pushScript(path, &script{refuse: &body})
}

// WrongFormNext makes the next answer to path carry value in the top-level JSON
// field named by field, whatever the field's real form is. When path names the
// registration stream and field is of the form <event>.<field>, it rewrites
// that field of the event instead.
func (r *Relay) WrongFormNext(path, field string, value any) {
	if event, sub, ok := strings.Cut(field, "."); ok {
		sc := &script{wrongEvent: map[string]fieldValue{event: {field: sub, value: value}}}
		tpl := path
		if path == "" {
			tpl = tplRegistrations
		}
		r.srv.pushScript(tpl, sc)
		return
	}
	r.srv.pushScript(path, &script{wrongAnswer: map[string]any{field: value}})
}

// OversizeLineNext makes the next registration stream send an event line size
// bytes long, past the client's line bound.
func (r *Relay) OversizeLineNext(size int) {
	r.srv.pushScript(tplRegistrations, &script{oversizeLine: size})
}

// RedirectNext makes the relay answer the next request to path with a 307
// redirect to location.
func (r *Relay) RedirectNext(path, location string) {
	r.srv.pushScript(path, &script{redirect: location})
}

// OversizeHeadersNext makes the next answer to path carry response headers
// about size bytes long.
func (r *Relay) OversizeHeadersNext(path string, size int) {
	r.srv.pushScript(path, &script{oversizeHeaders: size})
}

// OversizeBodyNext makes the next answer to path carry a body of size bytes.
func (r *Relay) OversizeBodyNext(path string, size int) {
	r.srv.pushScript(path, &script{oversizeBody: size})
}

// StallRegistrations stops the heartbeats of every registration stream open
// now and keeps their connections open. Streams opened later are unaffected.
func (r *Relay) StallRegistrations() { r.srv.stallStreams() }

// HoldNextDialAnswer holds the answer to the next dial until the returned
// function is called.
func (r *Relay) HoldNextDialAnswer() func() {
	return r.HoldNextAnswer(tplDials)
}

// HoldNextAnswer holds the next answer to the route template path until the
// returned function is called.
func (r *Relay) HoldNextAnswer(path string) func() {
	release, _ := r.HoldNextAnswerTaken(path)
	return release
}

// HoldNextAnswerTaken holds the next answer to the route template path until
// the returned function is called, and closes the returned channel once a
// request has taken the hold and its answer is withheld.
func (r *Relay) HoldNextAnswerTaken(path string) (release func(), taken <-chan struct{}) {
	releaseCh := make(chan struct{})
	takenCh := make(chan struct{})
	r.srv.pushScript(path, &script{holdDialAnswer: releaseCh, taken: takenCh})
	var once sync.Once
	return func() { once.Do(func() { close(releaseCh) }) }, takenCh
}

// HoldNextKeepaliveAnswer holds the answer to the next keepalive until the
// returned function is called.
func (r *Relay) HoldNextKeepaliveAnswer() func() {
	return r.HoldNextAnswer(tplKeepalive)
}

// HoldNextAcceptAnswer holds the answer to the next accept until the returned
// function is called.
func (r *Relay) HoldNextAcceptAnswer() func() {
	release := make(chan struct{})
	r.srv.pushScript(tplAccept, &script{holdDialAnswer: release})
	var once sync.Once
	return func() { once.Do(func() { close(release) }) }
}

// StallNextRegistration answers the next registration with a 200 event stream
// that sends no event and holds the stream open until the client ends it.
func (r *Relay) StallNextRegistration() {
	r.srv.pushScript(tplRegistrations, &script{stallStream: true})
}

// DropNextDialEvent delivers the next dial's answer but sends no dial
// notification to the target.
func (r *Relay) DropNextDialEvent() {
	r.srv.mu.Lock()
	r.srv.dropDialEvent = true
	r.srv.mu.Unlock()
}

// SetDialEndpoints makes the next dial's answer and its dial notification state
// endpoints, whatever protocol and host they name.
func (r *Relay) SetDialEndpoints(endpoints ...relayproto.Endpoint) {
	r.SetDialAnswerEndpoints(endpoints...)
	r.SetDialEventEndpoints(endpoints...)
}

// SetDialAnswerEndpoints makes the next dial's answer state endpoints.
func (r *Relay) SetDialAnswerEndpoints(endpoints ...relayproto.Endpoint) {
	r.srv.pushScript(tplDials, &script{wrongAnswer: map[string]any{"endpoints": endpoints}})
}

// SetDialEventEndpoints makes the next dial notification state endpoints.
func (r *Relay) SetDialEventEndpoints(endpoints ...relayproto.Endpoint) {
	r.srv.mu.Lock()
	r.srv.dialEventEndpoints = endpoints
	r.srv.mu.Unlock()
}

// Supersede sends a superseded event on the registration for the rendezvous id
// and closes it, reporting whether a registration existed.
func (r *Relay) Supersede(id string) bool { return r.srv.supersede(id) }

// InjectEvent writes one event with data on an open registration stream,
// reporting whether a stream was open.
func (r *Relay) InjectEvent(name string, data any) bool {
	return r.srv.injectEvent(name, data)
}

// CancelDial sends a dial_cancelled event for the dial on an open registration
// stream, reporting whether a stream was open.
func (r *Relay) CancelDial(id string) bool {
	return r.srv.injectEvent(relayproto.EventDialCancelled, relayproto.DialCancelled{
		DialID: id,
		Reason: relayproto.ReasonDialerGone,
	})
}

// SetUsers replaces the relay users, their keys and their limits. It adopts the
// new set through the engine, so counters of a removed user are dropped.
func (r *Relay) SetUsers(users ...User) { r.srv.setUsers(users) }

// SetKeyState sets the state of one key, adopting the change through the
// engine, so an open data connection of the key closes with the matching code.
func (r *Relay) SetKeyState(user, keyID string, state KeyState) {
	r.srv.mu.Lock()
	users := usersWithKeyState(r.srv.usersList, user, keyID, state)
	r.srv.mu.Unlock()
	r.srv.setUsers(users)
}

// Restart closes the relay and starts a new one on the same address for the
// same hosts. Registrations and connections drop, and tokens and dials issued
// before the restart are refused.
func (r *Relay) Restart(t testing.TB) { t.Helper(); r.srv.restart(t) }

// ReplaceCertificate generates a new certificate for the same hosts with its
// own key and restarts the relay on the same address, so registrations and
// connections drop and a client registers again against the new certificate.
func (r *Relay) ReplaceCertificate(t testing.TB) {
	t.Helper()
	r.srv.mu.Lock()
	r.srv.auth = newAuthority(t, r.srv.opts.Hosts, r.srv.opts.SelfSigned)
	r.srv.rootCAs = r.srv.auth.pool
	r.srv.caPEM = r.srv.auth.pem
	r.srv.mu.Unlock()
	r.srv.restart(t)
}

// usersWithKeyState returns users with one key's state changed.
func usersWithKeyState(users []User, user, keyID string, state KeyState) []User {
	out := make([]User, len(users))
	for i, u := range users {
		keys := make([]Key, len(u.Keys))
		copy(keys, u.Keys)
		if u.Name == user {
			for j := range keys {
				if keys[j].ID == keyID {
					keys[j].State = state
				}
			}
		}
		out[i] = User{Name: u.Name, Keys: keys, Limits: u.Limits}
	}
	return out
}
