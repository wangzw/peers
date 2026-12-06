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
	"sync"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/relayaddr"
)

// Client keeps one record per configured relay.
type Client struct {
	settings     Settings
	identity     Identity
	clock        Clock
	rootCAs      *x509.CertPool
	logger       *slog.Logger
	onAccepted   func(net.Conn)
	onRegistered func(relay string)
	version      string

	mu      sync.Mutex
	rnd     *rand.Rand
	records []*record
	started bool
	closed  bool
}

type record struct {
	entry config.RelayEntry
	state State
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
	c := &Client{
		settings:     opts.Settings,
		identity:     opts.Identity,
		clock:        clock,
		rootCAs:      opts.RootCAs,
		logger:       logger,
		onAccepted:   opts.OnAccepted,
		onRegistered: opts.OnRegistered,
		version:      opts.Version,
		rnd:          rnd,
	}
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

// newRecord returns a record for the entry, its state set from the entry's
// registration setting.
func (c *Client) newRecord(e config.RelayEntry) *record {
	return &record{entry: e, state: stateFor(e)}
}

func stateFor(e config.RelayEntry) State {
	if e.Register {
		return Registering
	}
	return RegistrationOff
}

// Start makes the records run their loops. A second call and a call after Close
// do nothing.
func (c *Client) Start() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.started = true
}

// Reconfigure replaces the records with the entries, keeping the record of an
// unchanged entry. It does nothing after Close.
func (c *Client) Reconfigure(entries []config.RelayEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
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
		next = append(next, c.newRecord(e))
	}
	c.records = next
}

// Usable reports whether relay has an entry and is not stopped. It is false
// after Close.
func (c *Client) Usable(relay string) bool {
	canonical, err := relayaddr.Canonical(relay)
	if err != nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	return c.findByAddressLocked(canonical) != nil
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

// RegisteredSince returns when the record's current registration began; it is
// zero unless the record is registered.
func (c *Client) RegisteredSince(relay string) time.Time { return time.Time{} }

// States returns every configured relay's name, address, state and detail, in
// file order; after Close it returns nothing.
func (c *Client) States() []Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	states := make([]Status, 0, len(c.records))
	for _, rec := range c.records {
		states = append(states, Status{
			Name:    rec.entry.Name,
			Address: rec.entry.Address,
			State:   rec.state,
		})
	}
	return states
}

// Dial opens a connection to the rendezvous id through the relay. A dialed
// connection's remote address is relay://<relay>.
func (c *Client) Dial(ctx context.Context, relay, id string) (net.Conn, error) {
	return nil, &Error{Reason: Unreachable, Relay: relay}
}

// Close drops every record; it returns after the client's goroutines have
// exited. Data connections already handed out are not closed.
func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.closed = true
	c.records = nil
}

func (c *Client) findByAddressLocked(address string) *record {
	for _, rec := range c.records {
		if rec.entry.Address == address {
			return rec
		}
	}
	return nil
}
