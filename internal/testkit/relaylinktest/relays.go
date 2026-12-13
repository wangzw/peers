// Package relaylinktest provides an in-process relay dialer for tests of the link package and the packages built on it.
// It never imports internal/link, so the link package's own tests can use the fake without an import cycle.
package relaylinktest

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/relayclient"
)

// FakeRelays is an in-process relay: Dial on a relay and rendezvous id returns
// one end of a connection and hands the other end to the accept function
// registered under that pair. It implements the method set link requires of its
// relay dialer, without importing internal/link. Safe for concurrent use.
type FakeRelays struct {
	mu         sync.Mutex
	accepts    map[fakeRelayKey]func(net.Conn)
	acceptsP   map[fakeRelayKey]func(net.Conn, relayclient.Purpose)
	dialErrs   map[string]error
	usable     map[string]bool
	dials      map[string]int
	purposes   []relayclient.Purpose
	usables    map[string]int
	registers  map[string]time.Time
	admitErr   error
	admitCalls int
}

type fakeRelayKey struct {
	relay string
	id    string
}

// NewFakeRelays returns an empty relay dialer whose relays are all usable.
func NewFakeRelays() *FakeRelays {
	return &FakeRelays{
		accepts:   make(map[fakeRelayKey]func(net.Conn)),
		acceptsP:  make(map[fakeRelayKey]func(net.Conn, relayclient.Purpose)),
		dialErrs:  make(map[string]error),
		usable:    make(map[string]bool),
		dials:     make(map[string]int),
		usables:   make(map[string]int),
		registers: make(map[string]time.Time),
	}
}

// Register installs accept as the function called by Dial for the relay and
// rendezvous id, replacing an existing one. Dial runs accept on its own
// goroutine, passing it the far end of the connection it returns. A
// purpose-aware registration from RegisterPurpose takes precedence.
func (r *FakeRelays) Register(relay, id string, accept func(net.Conn)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.accepts[fakeRelayKey{relay: relay, id: id}] = accept
}

// RegisterPurpose installs accept as the function called by Dial for the relay
// and rendezvous id, with the connection type of the Dial that reached it. It
// replaces an existing registration, Register's included, so a test can route
// link and file dials to the same endpoint by their purpose.
func (r *FakeRelays) RegisterPurpose(relay, id string, accept func(net.Conn, relayclient.Purpose)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.acceptsP[fakeRelayKey{relay: relay, id: id}] = accept
	delete(r.accepts, fakeRelayKey{relay: relay, id: id})
}

// SetDialError makes every Dial at relay return err until cleared with nil.
func (r *FakeRelays) SetDialError(relay string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err == nil {
		delete(r.dialErrs, relay)
		return
	}
	r.dialErrs[relay] = err
}

// SetUsable sets what Usable reports for relay; a relay is usable unless set
// false.
func (r *FakeRelays) SetUsable(relay string, usable bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.usable[relay] = usable
}

// DialCount returns how many times Dial was called for relay.
func (r *FakeRelays) DialCount(relay string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.dials[relay]
}

// TotalDials returns how many times Dial was called at any relay.
func (r *FakeRelays) TotalDials() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, c := range r.dials {
		n += c
	}
	return n
}

// Purposes returns the connection type of every Dial, in call order.
func (r *FakeRelays) Purposes() []relayclient.Purpose {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]relayclient.Purpose, len(r.purposes))
	copy(out, r.purposes)
	return out
}

// SetAdmitFileError makes AdmitFile return err until cleared with nil.
func (r *FakeRelays) SetAdmitFileError(err error) {
	r.mu.Lock()
	r.admitErr = err
	r.mu.Unlock()
}

// AdmitFile returns the error SetAdmitFileError set, or nil.
func (r *FakeRelays) AdmitFile(net.Conn) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.admitCalls++
	return r.admitErr
}

// AdmitFileCalls returns how many times AdmitFile was called.
func (r *FakeRelays) AdmitFileCalls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.admitCalls
}

// UsableCount returns how many times Usable was asked about relay.
func (r *FakeRelays) UsableCount(relay string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.usables[relay]
}

// Dial joins the caller to the accept function registered under relay and id.
// It records purpose and returns an error wrapping ctx.Err() when ctx is done,
// the error scripted for relay, or an *relayclient.Error with Reason
// TargetNotRegistered when no accept function is registered for the pair. A
// joined connection's RemoteAddr is relay://<relay>.
func (r *FakeRelays) Dial(ctx context.Context, relay, id string, purpose relayclient.Purpose) (net.Conn, error) {
	r.mu.Lock()
	r.dials[relay]++
	r.purposes = append(r.purposes, purpose)
	err := r.dialErrs[relay]
	accept := r.accepts[fakeRelayKey{relay: relay, id: id}]
	acceptP := r.acceptsP[fakeRelayKey{relay: relay, id: id}]
	r.mu.Unlock()

	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, fmt.Errorf("relaylinktest: dial through relay %s: %w", relay, ctxErr)
	}
	if err != nil {
		return nil, err
	}
	if acceptP == nil && accept == nil {
		return nil, &relayclient.Error{Reason: relayclient.TargetNotRegistered, Relay: relay}
	}
	dialEnd, acceptEnd := net.Pipe()
	if acceptP != nil {
		go acceptP(RelayConn(acceptEnd, relay), purpose)
	} else {
		go accept(RelayConn(acceptEnd, relay))
	}
	return RelayConn(dialEnd, relay), nil
}

// SetRegisteredSince sets the time RegisteredSince reports for relay; every
// relay starts at the zero time.
func (r *FakeRelays) SetRegisteredSince(relay string, t time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.registers[relay] = t
}

// RegisteredSince returns what SetRegisteredSince set for relay, or the zero
// time.
func (r *FakeRelays) RegisteredSince(relay string) time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.registers[relay]
}

// Usable reports whether relay is usable: true unless a test set it false.
func (r *FakeRelays) Usable(relay string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.usables[relay]++
	usable, set := r.usable[relay]
	return !set || usable
}

// RelayConn returns c with its RemoteAddr replaced by a relayed connection's:
// network relay and string relay://<relay>. relay must be a canonical
// host:port.
func RelayConn(c net.Conn, relay string) net.Conn {
	return &relayConn{Conn: c, remote: relayAddr(relay)}
}

type relayConn struct {
	net.Conn
	remote relayAddr
}

// RemoteAddr returns the relay the connection runs through.
func (c *relayConn) RemoteAddr() net.Addr { return c.remote }

type relayAddr string

// Network returns the network of a relayed connection.
func (a relayAddr) Network() string { return "relay" }

// String returns the relay address of a relayed connection.
func (a relayAddr) String() string { return "relay://" + string(a) }
