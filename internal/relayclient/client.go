package relayclient

import (
	"context"
	crand "crypto/rand"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// Client keeps one record per configured relay.
type Client struct {
	settings      Settings
	identity      Identity
	clock         Clock
	rootCAs       *x509.CertPool
	logger        *slog.Logger
	onAccepted    func(net.Conn, Purpose)
	onRegistered  func(relay string)
	onAttemptWait func(when time.Time)
	version       string
	// route returns how a relay address is reached, directly or through the
	// proxy the environment named at New; it never changes after New.
	route func(address string) proxyRoute
	// source is where the entries came from; every *Error the client returns
	// records it, so its texts give the remedy that fits.
	source EntrySource
	// persistDir is the session's persistence directory when the client keeps
	// one; every *Error records it alongside source.
	persistDir string

	// attemptCh buffers the attempt times handed to onAttemptWait, so the
	// record's loop never waits for the hook.
	attemptCh chan time.Time

	// liveArmed receives a signal each time a record's live loop has armed its
	// timers on the clock. A test sets it before Start, so it advances the clock
	// only after the arm; nil means no test watches it.
	liveArmed chan struct{}

	ctx    context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	rndMu   sync.Mutex
	rnd     *rand.Rand
	records []*record

	// fileMu guards fileConns. The count lives on the client, keyed by the
	// canonical relay address, so it survives Reconfigure replacing a record
	// while the connections it counted are still open.
	fileMu    sync.Mutex
	fileConns map[string]int
	// shuttingDown holds the records a Reconfigure replaced and is still shutting
	// down, guarded by mu. A started record is at every moment in records, in
	// shuttingDown, or fully shut down, so Close takes both.
	shuttingDown map[*record]struct{}
	wg           sync.WaitGroup
	started      bool
	closed       bool

	closedFlag atomic.Bool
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
	lookupEnv := opts.LookupEnv
	if lookupEnv == nil {
		lookupEnv = os.LookupEnv
	}
	env := readProxyEnv(lookupEnv)
	if env.unusable != "" {
		logger.Error("the environment names an unusable relay proxy", "variable", env.variable, "detail", env.unusable)
	}
	route := opts.route
	if route == nil {
		route = env.routeFor
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &Client{
		settings:      opts.Settings,
		identity:      opts.Identity,
		clock:         clock,
		rootCAs:       opts.RootCAs,
		logger:        logger,
		onAccepted:    opts.OnAccepted,
		onRegistered:  opts.OnRegistered,
		onAttemptWait: opts.OnAttemptWait,
		version:       opts.Version,
		route:         route,
		source:        opts.EntrySource,
		persistDir:    opts.PersistDir,
		ctx:           ctx,
		cancel:        cancel,
		rnd:           rnd,
		fileConns:     map[string]int{},
		shuttingDown:  map[*record]struct{}{},
	}
	for _, e := range opts.Settings.Relays() {
		c.records = append(c.records, c.newRecord(e, genID()))
	}
	if c.onAttemptWait != nil {
		c.attemptCh = make(chan time.Time, attemptChanCap)
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			for {
				select {
				case <-c.ctx.Done():
					return
				case when := <-c.attemptCh:
					c.onAttemptWait(when)
				}
			}
		}()
	}
	return c, nil
}

// stamp records the client's entry source on e, so its texts give the remedy
// that fits where the entries came from; nil passes through.
func (c *Client) stamp(e *Error) *Error {
	if e != nil {
		e.source = c.source
		e.persistDir = c.persistDir
	}
	return e
}

// attemptChanCap is the number of attempt times buffered before the oldest is
// dropped; the record's loop reports at most one per backoff wait.
const attemptChanCap = 64

// reportAttempt hands an attempt time to onAttemptWait without blocking the
// record's loop; a full buffer drops it.
func (c *Client) reportAttempt(when time.Time) {
	if c.attemptCh == nil {
		return
	}
	select {
	case c.attemptCh <- when:
	default:
	}
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) AfterFunc(d time.Duration, f func()) func() bool {
	return time.AfterFunc(d, f).Stop
}

// genID returns a fresh generation number.
var genCounter struct {
	mu sync.Mutex
	n  uint64
}

func genID() uint64 {
	genCounter.mu.Lock()
	defer genCounter.mu.Unlock()
	genCounter.n++
	return genCounter.n
}

// computeWait runs one wait computation under the random source's lock.
func (c *Client) computeWait(in waitInput) waitOutcome {
	c.rndMu.Lock()
	defer c.rndMu.Unlock()
	return nextWait(in, c.rnd)
}

// Start makes the records run their loops. A second call and a call after Close
// do nothing.
func (c *Client) Start() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.started {
		return
	}
	c.started = true
	for _, rec := range c.records {
		c.startRecordLocked(rec)
	}
}

// startRecordLocked starts rec's loop; c.mu must be held.
func (c *Client) startRecordLocked(rec *record) {
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		rec.run()
	}()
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
	for _, e := range entries {
		prev := previous[e.Name]
		if prev != nil && prev.entry == e {
			next = append(next, prev)
			delete(previous, e.Name)
			continue
		}
		rec := c.newRecord(e, genID())
		next = append(next, rec)
		if c.started {
			c.startRecordLocked(rec)
		}
	}
	c.records = next
	for _, rec := range previous {
		c.shuttingDown[rec] = struct{}{}
	}
	c.mu.Unlock()
	for _, rec := range previous {
		rec.shutdown()
		c.mu.Lock()
		delete(c.shuttingDown, rec)
		c.mu.Unlock()
	}
}

func (c *Client) deliverAccepted(rec *record, conn net.Conn, purpose Purpose) {
	if c.closedFlag.Load() {
		_ = conn.Close()
		return
	}
	if purpose == PurposeFile {
		conn = &admittedFileConn{Conn: conn, client: c, rec: rec}
	}
	c.onAccepted(conn, purpose)
}

// takeFileSlot reserves one file-transfer slot through the relay at the
// canonical address, up to cap, reporting whether it was taken and the number
// of connections held through that relay.
func (c *Client) takeFileSlot(address string, cap int) (bool, int) {
	c.fileMu.Lock()
	defer c.fileMu.Unlock()
	if c.fileConns[address] >= cap {
		return false, c.fileConns[address]
	}
	c.fileConns[address]++
	return true, c.fileConns[address]
}

// fileAtCap reports whether this Broker holds as many file-transfer
// connections through the relay at the canonical address as cap allows.
func (c *Client) fileAtCap(address string, cap int) bool {
	c.fileMu.Lock()
	defer c.fileMu.Unlock()
	return c.fileConns[address] >= cap
}

// releaseFileSlot gives one file-transfer slot through the relay at the
// canonical address back.
func (c *Client) releaseFileSlot(address string) {
	c.fileMu.Lock()
	if c.fileConns[address] > 0 {
		c.fileConns[address]--
	}
	c.fileMu.Unlock()
}

// AdmitFile counts conn, an accepted connection of type file, toward its
// relay's cap on file-transfer connections until conn closes; it returns a
// FileConnectionsFull error at the cap. A connection this client did not hand
// to OnAccepted as type file is refused and counts nothing.
func (c *Client) AdmitFile(conn net.Conn) error {
	fc, ok := conn.(*admittedFileConn)
	if !ok || fc.client != c {
		return errNotAFileConnection
	}
	return fc.admit()
}

// errNotAFileConnection is returned by AdmitFile for a connection this client
// did not hand to OnAccepted as type file.
var errNotAFileConnection = errors.New("relayclient: AdmitFile takes an accepted file-transfer connection")

// Usable reports whether relay has an entry that is not stopped. It is false
// after Close. A registration stop leaves the record usable.
func (c *Client) Usable(relay string) bool {
	canonical, err := relayaddr.Canonical(relay)
	if err != nil {
		return false
	}
	rec := c.find(canonical)
	if rec == nil {
		return false
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return rec.stop == NotStopped
}

// AnyRegistered reports whether some relay is in the registered state; it is
// false after Close.
func (c *Client) AnyRegistered() bool {
	for _, rec := range c.snapshotRecords() {
		rec.mu.Lock()
		live := rec.phase == phaseLive
		rec.mu.Unlock()
		if live {
			return true
		}
	}
	return false
}

// RegisteredSince returns when the record's current registration began; it is
// zero unless the record is registered.
func (c *Client) RegisteredSince(relay string) time.Time {
	canonical, err := relayaddr.Canonical(relay)
	if err != nil {
		return time.Time{}
	}
	rec := c.find(canonical)
	if rec == nil {
		return time.Time{}
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.phase != phaseLive {
		return time.Time{}
	}
	return rec.registeredAt
}

// States returns every configured relay's name, address, state and detail, in
// file order; after Close it returns nothing.
func (c *Client) States() []Status {
	records := c.snapshotRecords()
	states := make([]Status, 0, len(records))
	for _, rec := range records {
		states = append(states, rec.status())
	}
	return states
}

// Close drops every record; it returns after the client's goroutines have
// exited and no OnAccepted call runs afterwards. Data connections already
// handed out are not closed.
func (c *Client) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	c.closedFlag.Store(true)
	c.cancel()
	records := make([]*record, 0, len(c.records)+len(c.shuttingDown))
	records = append(records, c.records...)
	for rec := range c.shuttingDown {
		records = append(records, rec)
	}
	c.mu.Unlock()
	for _, rec := range records {
		rec.shutdown()
	}
	c.wg.Wait()
	c.mu.Lock()
	c.records = nil
	c.shuttingDown = nil
	c.mu.Unlock()
}

// snapshotRecords returns a copy of the record slice.
func (c *Client) snapshotRecords() []*record {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	out := make([]*record, len(c.records))
	copy(out, c.records)
	return out
}

// find returns the record whose entry address is address, or nil.
func (c *Client) find(address string) *record {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.findByAddressLocked(address)
}

func (c *Client) findByAddressLocked(address string) *record {
	for _, rec := range c.records {
		if rec.entry.Address == address {
			return rec
		}
	}
	return nil
}
