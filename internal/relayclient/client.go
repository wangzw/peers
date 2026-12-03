package relayclient

import (
	"context"
	crand "crypto/rand"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/relayaddr"
)

const maxAcceptLegs = 8

var errClientClosed = errors.New("relay client closed")

// Options configures New.
type Options struct {
	// Identity is the Broker's relay identity; required.
	Identity Identity
	// Settings supplies the configured relays and the link timings; required.
	Settings Settings
	// OnAccepted receives each joined accept leg; required.
	OnAccepted func(conn net.Conn)
	// RootCAs verifies relay certificates; nil means the system roots.
	RootCAs *x509.CertPool
	// Clock is the time source of every wait and time limit; nil means real time.
	Clock Clock
	// Rand is the source of wait offsets; nil means a source seeded from the
	// operating system. It is not safe for concurrent use.
	Rand *rand.Rand
	// Logger receives diagnostic logs; nil means slog.Default.
	Logger *slog.Logger
}

// Clock is the time source of every wait and time limit of the client.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
	// AfterFunc calls f after d and returns a function that stops the timer and
	// reports whether it prevented the call.
	AfterFunc(d time.Duration, f func()) (stop func() bool)
}

// Identity is the Broker's relay identity.
type Identity interface {
	// PublicKey returns the Ed25519 identity public key.
	PublicKey() []byte
	// Fingerprint returns the identity fingerprint.
	Fingerprint() [32]byte
	// Sign signs data with the identity key.
	Sign(data []byte) []byte
}

// Settings is the configuration view the client depends on.
type Settings interface {
	// Relays returns the configured relay entries in file order.
	Relays() []config.RelayEntry
	// ReconnectMin returns the base wait between registration attempts.
	ReconnectMin() time.Duration
	// ReconnectMax returns the maximum wait between registration attempts.
	ReconnectMax() time.Duration
	// KeepaliveInterval returns the interval between keepalive pings.
	KeepaliveInterval() time.Duration
	// KeepaliveTimeout returns how long a keepalive answer may be missing.
	KeepaliveTimeout() time.Duration
	// DialTimeout returns the TCP and TLS timeout of one leg.
	DialTimeout() time.Duration
}

// Client keeps one record per configured relay.
type Client struct {
	settings   Settings
	identity   Identity
	clock      Clock
	rootCAs    *x509.CertPool
	logger     *slog.Logger
	onAccepted func(net.Conn)
	startLoop  func(e config.RelayEntry, gen uint64, ctx context.Context)
	joinOffer  func(e config.RelayEntry, gen uint64, ctx context.Context, joinID []byte)

	mu       sync.Mutex
	rnd      *rand.Rand
	jitterMu sync.Mutex
	records  []*record
	nextGen  uint64
	started  bool
	closed   bool
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

type record struct {
	entry    config.RelayEntry
	gen      uint64
	state    State
	detail   string
	stop     StopCause
	failures int
	regLeg   io.Closer
	dialWait time.Time
	accepts  int
	ctx      context.Context
	cancel   context.CancelFunc
}

// New constructs a client that has not started; it opens no connection. It
// returns an error when Identity, Settings or OnAccepted is nil.
func New(opts Options) (*Client, error) {
	if opts.Identity == nil {
		return nil, errors.New("relayclient: Options.Identity is required")
	}
	if opts.Settings == nil {
		return nil, errors.New("relayclient: Options.Settings is required")
	}
	if opts.OnAccepted == nil {
		return nil, errors.New("relayclient: Options.OnAccepted is required")
	}
	clock := opts.Clock
	if clock == nil {
		clock = realClock{}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	rnd := opts.Rand
	if rnd == nil {
		var seed [16]byte
		if _, err := crand.Read(seed[:]); err != nil {
			return nil, fmt.Errorf("relayclient: seed the random source: %w", err)
		}
		rnd = rand.New(rand.NewPCG(
			binary.LittleEndian.Uint64(seed[:8]),
			binary.LittleEndian.Uint64(seed[8:]),
		))
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &Client{
		settings:   opts.Settings,
		identity:   opts.Identity,
		clock:      clock,
		rootCAs:    opts.RootCAs,
		logger:     logger,
		onAccepted: opts.OnAccepted,
		rnd:        rnd,
		ctx:        ctx,
		cancel:     cancel,
		nextGen:    1,
	}
	c.startLoop = c.runRegistration
	c.joinOffer = c.answerJoinOffer
	for _, e := range opts.Settings.Relays() {
		c.records = append(c.records, c.newRecord(e))
	}
	return c, nil
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) AfterFunc(d time.Duration, f func()) func() bool {
	return time.AfterFunc(d, f).Stop
}

func (c *Client) newRecord(e config.RelayEntry) *record {
	ctx, cancel := context.WithCancel(c.ctx)
	gen := c.nextGen
	c.nextGen++
	return &record{
		entry:  e,
		gen:    gen,
		state:  stateFor(e),
		ctx:    ctx,
		cancel: cancel,
	}
}

func stateFor(e config.RelayEntry) State {
	if e.Register {
		return Registering
	}
	return RegistrationOff
}

// Start begins registering at every entry set to register. A second call and
// a call after Close do nothing.
func (c *Client) Start() {
	c.mu.Lock()
	if c.started || c.closed {
		c.mu.Unlock()
		return
	}
	c.started = true
	jobs := c.loopsLocked()
	c.mu.Unlock()
	for _, job := range jobs {
		c.spawn(job)
	}
}

func (c *Client) loopsLocked() []func() {
	if c.startLoop == nil {
		return nil
	}
	loop := c.startLoop
	var jobs []func()
	for _, rec := range c.records {
		if rec.entry.Register {
			e, gen, ctx := rec.entry, rec.gen, rec.ctx
			jobs = append(jobs, func() { loop(e, gen, ctx) })
		}
	}
	return jobs
}

// Reconfigure replaces the records with the entries, keeping the record of an
// unchanged entry. It does nothing after Close.
func (c *Client) Reconfigure(entries []config.RelayEntry) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	previous := make(map[string]*record, len(c.records))
	for _, rec := range c.records {
		previous[rec.entry.Name] = rec
	}
	next := make([]*record, 0, len(entries))
	var fresh []*record
	var cancels []context.CancelFunc
	var legs []io.Closer
	for _, e := range entries {
		prev := previous[e.Name]
		if prev != nil && prev.entry == e {
			next = append(next, prev)
			delete(previous, e.Name)
			continue
		}
		if prev != nil {
			delete(previous, e.Name)
			cancels = append(cancels, prev.cancel)
			if prev.regLeg != nil {
				legs = append(legs, prev.regLeg)
			}
		}
		rec := c.newRecord(e)
		next = append(next, rec)
		fresh = append(fresh, rec)
	}
	for _, rec := range previous {
		cancels = append(cancels, rec.cancel)
		if rec.regLeg != nil {
			legs = append(legs, rec.regLeg)
		}
	}
	c.records = next
	var jobs []func()
	if c.started && c.startLoop != nil {
		loop := c.startLoop
		for _, rec := range fresh {
			if rec.entry.Register {
				e, gen, ctx := rec.entry, rec.gen, rec.ctx
				jobs = append(jobs, func() { loop(e, gen, ctx) })
			}
		}
	}
	c.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	for _, leg := range legs {
		_ = leg.Close()
	}
	for _, job := range jobs {
		c.spawn(job)
	}
}

// Usable reports whether relay has an entry, is not stopped and has no dial
// wait running. It is false after Close.
func (c *Client) Usable(relay string) bool {
	_, _, err := c.dialTarget(relay)
	return err == nil
}

// AnyRegistered reports whether some relay is in the registered state; it is
// false after Close.
func (c *Client) AnyRegistered() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, rec := range c.records {
		if rec.state == Registered {
			return true
		}
	}
	return false
}

// States returns every configured relay's name, canonical address, state and
// detail, in file order; after Close it returns nothing.
func (c *Client) States() []Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	states := make([]Status, 0, len(c.records))
	for _, rec := range c.records {
		states = append(states, Status{
			Name:    rec.entry.Name,
			Address: rec.entry.Address,
			State:   rec.state,
			Detail:  rec.detail,
		})
	}
	return states
}

// Close closes every leg and stops every loop and drops every record; it
// returns after the goroutines the client started have exited, so no relay is
// registered afterwards. A second call returns after the same.
func (c *Client) Close() {
	c.mu.Lock()
	already := c.closed
	c.closed = true
	var cancels []context.CancelFunc
	var legs []io.Closer
	if !already {
		cancels = append(cancels, c.cancel)
		for _, rec := range c.records {
			cancels = append(cancels, rec.cancel)
			if rec.regLeg != nil {
				legs = append(legs, rec.regLeg)
				rec.regLeg = nil
			}
		}
		c.records = nil
	}
	c.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	for _, leg := range legs {
		_ = leg.Close()
	}
	c.wg.Wait()
}

func (c *Client) findLocked(name string, gen uint64) *record {
	for _, rec := range c.records {
		if rec.entry.Name == name && rec.gen == gen {
			return rec
		}
	}
	return nil
}

func (c *Client) findByAddressLocked(address string) *record {
	for _, rec := range c.records {
		if rec.entry.Address == address {
			return rec
		}
	}
	return nil
}

func (c *Client) registered(name string, gen uint64, leg io.Closer) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	rec := c.findLocked(name, gen)
	if rec == nil || rec.stop != NotStopped {
		return false
	}
	rec.state = Registered
	rec.failures = 0
	rec.detail = ""
	rec.regLeg = leg
	return true
}

func (c *Client) registrationFailed(name string, gen uint64, leg io.Closer, f *Error) (int, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rec := c.findLocked(name, gen)
	if rec == nil || rec.stop != NotStopped {
		return 0, false
	}
	if leg != nil && rec.regLeg != leg {
		return 0, false
	}
	n := rec.failures
	rec.failures = n + 1
	rec.state = Registering
	rec.detail = registeringDetail(f)
	rec.regLeg = nil
	return n, true
}

func (c *Client) superseded(name string, gen uint64, leg io.Closer) bool {
	c.mu.Lock()
	rec := c.findLocked(name, gen)
	if rec == nil || rec.stop != NotStopped || rec.regLeg == nil || rec.regLeg != leg {
		c.mu.Unlock()
		return false
	}
	cancel, old := c.stopLocked(rec, StoppedSuperseded)
	c.mu.Unlock()
	c.finishRecordChange(cancel, old)
	return true
}

func (c *Client) stop(name string, gen uint64, cause StopCause) bool {
	c.mu.Lock()
	rec := c.findLocked(name, gen)
	if rec == nil {
		c.mu.Unlock()
		return false
	}
	cancel, old := c.stopLocked(rec, cause)
	c.mu.Unlock()
	c.finishRecordChange(cancel, old)
	return true
}

// The caller applies the returned cancellation and leg after releasing the
// mutex.
func (c *Client) stopLocked(rec *record, cause StopCause) (context.CancelFunc, io.Closer) {
	rec.stop = cause
	if rec.entry.Register {
		rec.state = RegistrationFailed
	} else {
		rec.state = RegistrationOff
	}
	rec.detail = stopDetail(cause, rec.entry.Register)
	leg := rec.regLeg
	rec.regLeg = nil
	return rec.cancel, leg
}

func (c *Client) finishRecordChange(cancel context.CancelFunc, leg io.Closer) {
	if cancel != nil {
		cancel()
	}
	if leg != nil {
		_ = leg.Close()
	}
}

func (c *Client) dialFailed(name string, gen uint64, err *Error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rec := c.findLocked(name, gen)
	if rec == nil || rec.stop != NotStopped {
		return
	}
	if err.Reason == UserLimit && err.RetryAfter > 0 {
		rec.dialWait = c.clock.Now().Add(err.RetryAfter)
	}
	if !rec.entry.Register && !errors.Is(err.Cause, context.Canceled) {
		rec.detail = "the latest dial through this relay failed: " + err.Error()
	}
}

func (c *Client) dialSucceeded(name string, gen uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rec := c.findLocked(name, gen)
	if rec == nil || rec.stop != NotStopped {
		return
	}
	if !rec.entry.Register {
		rec.detail = ""
	}
}

func (c *Client) acceptBegin(name string, gen uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	rec := c.findLocked(name, gen)
	if rec == nil || rec.stop != NotStopped || rec.accepts >= maxAcceptLegs {
		return false
	}
	rec.accepts++
	return true
}

func (c *Client) acceptEnd(name string, gen uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rec := c.findLocked(name, gen)
	if rec == nil || rec.accepts == 0 {
		return
	}
	rec.accepts--
}

func (c *Client) dialTarget(relay string) (config.RelayEntry, uint64, *Error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return config.RelayEntry{}, 0, &Error{Reason: Unreachable, Relay: relay, Cause: errClientClosed}
	}
	canonical, err := relayaddr.Canonical(relay)
	if err != nil {
		return config.RelayEntry{}, 0, &Error{Reason: NoKey, Relay: relay}
	}
	rec := c.findByAddressLocked(canonical)
	if rec == nil {
		return config.RelayEntry{}, 0, &Error{Reason: NoKey, Relay: canonical}
	}
	if rec.stop != NotStopped {
		reason := ReasonNone
		if rec.stop == StoppedKeyRejected {
			reason = KeyRejected
		}
		return rec.entry, rec.gen, &Error{
			Reason:  reason,
			Stopped: rec.stop,
			Relay:   rec.entry.Address,
			Name:    rec.entry.Name,
		}
	}
	if !rec.dialWait.IsZero() {
		if remaining := rec.dialWait.Sub(c.clock.Now()); remaining > 0 {
			return rec.entry, rec.gen, &Error{
				Reason:     UserLimit,
				Relay:      rec.entry.Address,
				Name:       rec.entry.Name,
				RetryAfter: remaining,
			}
		}
	}
	return rec.entry, rec.gen, nil
}

func (c *Client) current(name string) (config.RelayEntry, uint64, context.Context, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, rec := range c.records {
		if rec.entry.Name == name {
			return rec.entry, rec.gen, rec.ctx, true
		}
	}
	return config.RelayEntry{}, 0, nil, false
}

// spawn runs f on a goroutine Close waits for; after Close it reports false
// without running f.
func (c *Client) spawn(f func()) bool {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return false
	}
	c.wg.Add(1)
	c.mu.Unlock()
	go func() {
		defer c.wg.Done()
		f()
	}()
	return true
}

// jitter returns a uniform duration in [0, limit), or 0 when limit is not
// positive. Safe for concurrent use.
func (c *Client) jitter(limit time.Duration) time.Duration {
	if limit <= 0 {
		return 0
	}
	c.jitterMu.Lock()
	defer c.jitterMu.Unlock()
	return time.Duration(c.rnd.Int64N(int64(limit)))
}

func registeringDetail(f *Error) string {
	switch f.Reason {
	case UserLimit, CannotJoin:
		return "relay refused: limit exceeded"
	case CertificateUnverified:
		return certificateUnverifiedText("relay certificate could not be verified", f.Cause)
	default:
		return withCause("relay unreachable", f.Cause)
	}
}

func stopDetail(cause StopCause, register bool) string {
	if register {
		if cause == StoppedSuperseded {
			return "registration superseded by another registration under the same identity; this relay is not used until its entry in the configuration file changes or the Broker restarts"
		}
		return "relay rejected the API key; this relay is not used until its entry in the configuration file changes or the Broker restarts"
	}
	if cause == StoppedSuperseded {
		return "dialing through this relay has stopped: its registration was superseded by another registration under the same identity; it resumes when this relay's entry in the configuration file changes or the Broker restarts"
	}
	return "dialing through this relay has stopped: relay rejected the API key; it resumes when this relay's entry in the configuration file changes or the Broker restarts"
}
