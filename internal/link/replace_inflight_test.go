package link

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaylinktest"
)

const inflightRequestKind FrameKind = 301

const (
	inflightPerDirection = 500
	inflightHeldPerSide  = 20
)

type inflightResult struct {
	id    uint64
	reply []byte
	sent  bool
	err   error
}

// inflightResponder counts how often it ran for each request id and echoes the
// id. Holding the first heldPerSide ids until release keeps those requests in
// flight across the replacement.
type inflightResponder struct {
	heldPerSide int
	gate        chan struct{}
	entered     chan uint64

	mu     sync.Mutex
	counts map[uint64]int
}

func newInflightResponder(heldPerSide int) *inflightResponder {
	return &inflightResponder{
		heldPerSide: heldPerSide,
		gate:        make(chan struct{}),
		entered:     make(chan uint64, inflightPerDirection),
		counts:      make(map[uint64]int),
	}
}

func (r *inflightResponder) handle(ctx context.Context, _ Fingerprint, f Frame) Frame {
	id := binary.BigEndian.Uint64(f.Payload)

	r.mu.Lock()
	r.counts[id]++
	r.mu.Unlock()

	if id >= 1 && id <= uint64(r.heldPerSide) {
		select {
		case r.entered <- id:
		default:
		}
		select {
		case <-r.gate:
		case <-ctx.Done():
		}
	}
	return Frame{Kind: f.Kind, Payload: append([]byte(nil), f.Payload...)}
}

func (r *inflightResponder) count(id uint64) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.counts[id]
}

func (r *inflightResponder) release() { close(r.gate) }

type inflightEvents struct {
	mu    sync.Mutex
	ups   int
	downs int
}

func newInflightEvents() *inflightEvents { return &inflightEvents{} }

func (e *inflightEvents) onUp(Fingerprint, []byte) {
	e.mu.Lock()
	e.ups++
	e.mu.Unlock()
}

func (e *inflightEvents) onDown(Fingerprint) {
	e.mu.Lock()
	e.downs++
	e.mu.Unlock()
}

func (e *inflightEvents) counts() (ups, downs int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.ups, e.downs
}

func newInflightLink(t *testing.T, peers *linktest.FakePeers, settings *linktest.FakeSettings, relays RelayDialer, clock *linktest.FakeClock) *Link {
	t.Helper()
	l, err := New(Options{
		Peers:    peers,
		Settings: settings,
		Relays:   relays,
		Clock:    clock,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	interceptUnreachable(l)
	l.notifier.start()
	t.Cleanup(l.Close)
	return l
}

// interceptUnreachable makes a dial to unreachableAddr fail without touching a
// host port, as dial_test.go's harness does.
func interceptUnreachable(l *Link) {
	l.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if address == unreachableAddr {
			return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("connection refused")}
		}
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}
}

func listenInflight(t *testing.T, l *Link) string {
	t.Helper()
	if err := l.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	addr := l.Addr()
	if addr == nil {
		t.Fatal("Addr returned nil after Listen")
	}
	return addr.String()
}

type inflightBatch struct {
	results []inflightResult
	wg      sync.WaitGroup
}

func startInflightBatch(ctx context.Context, l *Link, peer Fingerprint, ids []uint64) *inflightBatch {
	b := &inflightBatch{results: make([]inflightResult, len(ids))}
	b.wg.Add(len(ids))
	for i, id := range ids {
		go func(i int, id uint64) {
			defer b.wg.Done()
			payload := make([]byte, 8)
			binary.BigEndian.PutUint64(payload, id)
			reply, sent, err := l.Request(ctx, peer, Frame{Kind: inflightRequestKind, Payload: payload})
			b.results[i] = inflightResult{id: id, reply: reply.Payload, sent: sent, err: err}
		}(i, id)
	}
	return b
}

func (b *inflightBatch) wait() { b.wg.Wait() }

func inflightBounded(t *testing.T, what string, f func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	case <-time.After(eventTimeout):
		t.Fatalf("%s did not finish within %s", what, eventTimeout)
	}
}

func waitInflight(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func waitInflightHeld(t *testing.T, what string, r *inflightResponder, want int) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for got := 0; got < want; {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("timed out waiting for %d held requests of %s; saw %d", want, what, got)
		}
		select {
		case <-r.entered:
			got++
		case <-time.After(remaining):
			t.Fatalf("timed out waiting for %d held requests of %s; saw %d", want, what, got)
		}
	}
}

func classifyInflight(t *testing.T, direction string, results []inflightResult, responder *inflightResponder) (success, notSent, unknown, unknownHandled int) {
	t.Helper()
	for _, r := range results {
		switch {
		case r.err == nil:
			if len(r.reply) != 8 || binary.BigEndian.Uint64(r.reply) != r.id {
				t.Fatalf("%s: reply to %d carried %x, want its own id", direction, r.id, r.reply)
			}
			if n := responder.count(r.id); n != 1 {
				t.Fatalf("%s: request %d succeeded but its handler ran %d times, want 1", direction, r.id, n)
			}
			success++
		case errors.Is(r.err, ErrQueueFull):
			t.Fatalf("%s: request %d hit a full send queue: %v", direction, r.id, r.err)
		case !r.sent && errors.Is(r.err, ErrNotEstablished):
			if n := responder.count(r.id); n != 0 {
				t.Fatalf("%s: request %d was not sent but its handler ran %d times, want 0", direction, r.id, n)
			}
			notSent++
		case r.sent && errors.Is(r.err, ErrLinkDown):
			n := responder.count(r.id)
			if n > 1 {
				t.Fatalf("%s: request %d was handled %d times, want at most 1", direction, r.id, n)
			}
			if n == 1 {
				unknownHandled++
			}
			unknown++
		default:
			t.Fatalf("%s: request %d ended adversely (sent=%v): %v", direction, r.id, r.sent, r.err)
		}
	}
	return success, notSent, unknown, unknownHandled
}

// TestSendsInFlightAcrossRelayedReplacement checks that requests in flight in
// both directions across a probe-driven replacement of a relayed connection end
// as success, not sent or unknown, with each id handled at most once.
func TestSendsInFlightAcrossRelayedReplacement(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialerPeers := linktest.NewFakePeers(t)
	acceptorPeers := linktest.NewFakePeers(t)
	dialerSettings := linktest.NewFakeSettings("dialer")
	dialerSettings.SetDirectProbeInterval(time.Minute)
	clock := linktest.NewFakeClock(time.Unix(1_700_000_000, 0))
	dialer := newInflightLink(t, dialerPeers, dialerSettings, relays, clock)
	acceptor := newInflightLink(t, acceptorPeers, linktest.NewFakeSettings("acceptor"), relays,
		linktest.NewFakeClock(time.Unix(1_700_000_000, 0)))

	dialerFP := dialerPeers.Fingerprint()
	acceptorFP := acceptorPeers.Fingerprint()

	directAddr := listenInflight(t, acceptor)

	dialerEvents := newInflightEvents()
	acceptorEvents := newInflightEvents()
	dialer.Subscribe(dialerEvents.onUp, dialerEvents.onDown)
	acceptor.Subscribe(acceptorEvents.onUp, acceptorEvents.onDown)

	relay := testRelayOne
	relays.Register(relay, relayIDFor(t, relay, acceptorFP), acceptor.AcceptRelayed)
	acceptorPeers.Add(dialerFP, pairing.RoleAcceptor, "dialer")
	dialerPeers.Add(acceptorFP, pairing.RoleDialer, "acceptor",
		unreachableAddr, relayCandidateFor(t, relay, acceptorFP))
	dialer.Start()
	waitInflight(t, "the relayed link on the dialer", func() bool {
		st := dialer.State(acceptorFP)
		return st.Phase == PhaseEstablished && st.Via == relay
	})
	waitInflight(t, "the relayed link on the acceptor", func() bool {
		st := acceptor.State(dialerFP)
		return st.Phase == PhaseEstablished && st.Via == relay
	})

	dialerPeers.SetCandidates(acceptorFP, []string{directAddr}, "")

	responderDialer := newInflightResponder(inflightHeldPerSide)
	responderAcceptor := newInflightResponder(inflightHeldPerSide)
	dialer.HandleRequest(inflightRequestKind, responderDialer.handle)
	acceptor.HandleRequest(inflightRequestKind, responderAcceptor.handle)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	ids := make([]uint64, inflightPerDirection)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	toAcceptor := startInflightBatch(ctx, dialer, acceptorFP, ids)
	toDialer := startInflightBatch(ctx, acceptor, dialerFP, ids)

	waitInflightHeld(t, "the dialer", responderAcceptor, inflightHeldPerSide)
	waitInflightHeld(t, "the acceptor", responderDialer, inflightHeldPerSide)

	// The clock fires the probe, whose replacement crosses the held requests.
	clock.Advance(time.Minute)
	waitInflight(t, "the acceptor to adopt the direct connection", func() bool {
		ups, downs := acceptorEvents.counts()
		return ups >= 2 && downs >= 1
	})
	responderDialer.release()
	responderAcceptor.release()

	inflightBounded(t, "the in-flight requests", func() error {
		toAcceptor.wait()
		toDialer.wait()
		return nil
	})
	dialer.Close()
	acceptor.Close()

	success, notSent, unknown, handled := classifyInflight(t, "dialer to acceptor", toAcceptor.results, responderAcceptor)
	t.Logf("dialer to acceptor: success=%d not_sent=%d unknown=%d unknown_handled=%d", success, notSent, unknown, handled)
	success, notSent, unknown, handled = classifyInflight(t, "acceptor to dialer", toDialer.results, responderDialer)
	t.Logf("acceptor to dialer: success=%d not_sent=%d unknown=%d unknown_handled=%d", success, notSent, unknown, handled)
}
