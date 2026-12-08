package link

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaylinktest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// TestDialRoundRelayFailureCauses checks that each relay client reason leaves
// the matching LastRelayFailure, carrying the limit and the quota reset time it
// names.
func TestDialRoundRelayFailureCauses(t *testing.T) {
	resets := time.Unix(1_700_003_600, 0)
	cases := []struct {
		name string
		err  *relayclient.Error
		want RelayFailure
	}{
		{
			name: "target not registered",
			err:  &relayclient.Error{Reason: relayclient.TargetNotRegistered, Relay: roundRelayOne},
			want: RelayFailure{Reason: RelayFailTargetNotRegistered, Relay: roundRelayOne},
		},
		{
			name: "relay full",
			err:  &relayclient.Error{Reason: relayclient.RelayFull, Relay: roundRelayOne},
			want: RelayFailure{Reason: RelayFailRelayFull, Relay: roundRelayOne},
		},
		{
			name: "quota exhausted",
			err:  &relayclient.Error{Reason: relayclient.QuotaExhausted, Relay: roundRelayOne, ResetsAt: resets},
			want: RelayFailure{Reason: RelayFailQuotaExhausted, Relay: roundRelayOne, Until: resets},
		},
		{
			name: "user limit with its value",
			err:  &relayclient.Error{Reason: relayclient.UserLimit, Relay: roundRelayOne, Limit: "relayed_connections", LimitValue: 32},
			want: RelayFailure{Reason: RelayFailUserLimit, Relay: roundRelayOne, Limit: "relayed connections", LimitValue: 32},
		},
		{
			name: "user limit names dials to this target per minute",
			err:  &relayclient.Error{Reason: relayclient.UserLimit, Relay: roundRelayOne, Limit: "dials_per_target_per_minute", LimitValue: 10},
			want: RelayFailure{Reason: RelayFailUserLimit, Relay: roundRelayOne, Limit: "dials to this target per minute", LimitValue: 10},
		},
		{
			name: "user limit with an unknown limit",
			err:  &relayclient.Error{Reason: relayclient.UserLimit, Relay: roundRelayOne, Limit: "not_a_limit"},
			want: RelayFailure{Reason: RelayFailUserLimit, Relay: roundRelayOne},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			relays := relaylinktest.NewFakeRelays()
			relays.SetDialError(roundRelayOne, tc.err)
			dialer := newAcceptTestLink(t, "b", relays)
			fp := linktest.NewFakePeers(t).Fingerprint()
			dialer.peers.Add(fp, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fp))
			dialer.Start()

			st := waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)
			if st.LastRelayFailure != tc.want {
				t.Fatalf("LastRelayFailure = %+v, want %+v", st.LastRelayFailure, tc.want)
			}
		})
	}
}

// TestRelayDialWaitCarried checks that a relay client error's DialWaitUntil is
// carried in LastRelayFailure and in the posted FailureReport for a user limit
// and a quota refusal, and left out for another reason.
func TestRelayDialWaitCarried(t *testing.T) {
	wait := time.Unix(1_700_000_600, 0)
	resets := time.Unix(1_700_003_600, 0)
	cases := []struct {
		name string
		err  *relayclient.Error
		want time.Time
	}{
		{
			name: "user limit",
			err:  &relayclient.Error{Reason: relayclient.UserLimit, Relay: roundRelayOne, Limit: "relayed_connections", DialWaitUntil: wait},
			want: wait,
		},
		{
			name: "quota exhausted",
			err:  &relayclient.Error{Reason: relayclient.QuotaExhausted, Relay: roundRelayOne, ResetsAt: resets, DialWaitUntil: wait},
			want: wait,
		},
		{
			name: "relay full carries no wait",
			err:  &relayclient.Error{Reason: relayclient.RelayFull, Relay: roundRelayOne, DialWaitUntil: wait},
			want: time.Time{},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			relays := relaylinktest.NewFakeRelays()
			dialer := newAcceptTestLink(t, "b", relays)
			fp := linktest.NewFakePeers(t).Fingerprint()
			relays.SetDialError(roundRelayOne, tc.err)
			rec := newFailureRecorder()
			dialer.OnFailure(rec.onFailure)
			dialer.peers.Add(fp, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fp))
			dialer.Start()

			st := waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)
			if st.LastRelayFailure.DialWaitUntil != tc.want {
				t.Fatalf("state DialWaitUntil = %v, want %v", st.LastRelayFailure.DialWaitUntil, tc.want)
			}
			got := rec.next(t)
			if got.report.LastRelayFailure.DialWaitUntil != tc.want {
				t.Fatalf("report DialWaitUntil = %v, want %v", got.report.LastRelayFailure.DialWaitUntil, tc.want)
			}
		})
	}
}

// closingRelays is a relay dialer whose returned connections report a relay
// close frame with the configured code once a test closes it, as the relay
// client reports a close the relay sent.
type closingRelays struct {
	*relaylinktest.FakeRelays
	code    int
	trigger chan struct{}
	mu      sync.Mutex
	conns   []*closingConn
}

func newClosingRelays(code int) *closingRelays {
	return &closingRelays{FakeRelays: relaylinktest.NewFakeRelays(), code: code, trigger: make(chan struct{})}
}

func (r *closingRelays) Dial(ctx context.Context, relay, id string) (net.Conn, error) {
	c, err := r.FakeRelays.Dial(ctx, relay, id)
	if err != nil {
		return nil, err
	}
	return r.wrap(c), nil
}

// wrap records c so closeAll ends it and its reads report the configured close
// frame. The acceptor's connection comes from Register, not Dial, and is
// wrapped through it as well so both records see the close.
func (r *closingRelays) wrap(c net.Conn) net.Conn {
	cc := &closingConn{Conn: c, relays: r}
	r.mu.Lock()
	r.conns = append(r.conns, cc)
	r.mu.Unlock()
	return cc
}

// closeAll ends every connection Dial returned, whose reads then report the
// configured close frame.
func (r *closingRelays) closeAll() {
	close(r.trigger)
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range r.conns {
		_ = c.Close()
	}
}

type closingConn struct {
	net.Conn
	relays *closingRelays
}

func (c *closingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if err != nil {
		select {
		case <-c.relays.trigger:
			return 0, &relayclient.CloseError{Code: c.relays.code}
		default:
		}
	}
	return n, err
}

// newRelayedPairWith pairs two Links through one relay made with dialer,
// returning them with the dialer's link to the acceptor.
func newRelayedPairWith(t *testing.T, relays *closingRelays) (dialer, acceptor *acceptTestLink, fpDialer, fpAcceptor Fingerprint) {
	t.Helper()
	dialer = newAcceptTestLink(t, "b", relays)
	acceptor = newAcceptTestLink(t, "a", relays)
	acceptor.peers.SetAccept(linktest.FakePairAccept(acceptor.peers, "dialer"))
	acceptor.Start()
	dialer.Start()

	fpDialer = dialer.peers.Fingerprint()
	fpAcceptor = acceptor.peers.Fingerprint()
	id := relayIDFor(t, roundRelayOne, fpAcceptor)
	relays.Register(roundRelayOne, id, func(c net.Conn) { acceptor.AcceptRelayed(relays.wrap(c)) })

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	if err := dialer.PairDial(ctx, relayaddr.Format(roundRelayOne, id), nil, linktest.FakePairRun(dialer.peers, "acceptor")); err != nil {
		t.Fatalf("PairDial through the relay: %v", err)
	}
	waitFor(t, func() bool {
		return dialer.State(fpAcceptor).Phase == PhaseEstablished &&
			acceptor.State(fpDialer).Phase == PhaseEstablished
	})
	return dialer, acceptor, fpDialer, fpAcceptor
}

// TestRelayedLinkQuotaCloseSetsFailure checks that a relayed dialer link the
// relay closes with code 4003 keeps a quota-exhausted failure with no reset
// time, and that other codes and the acceptor leave no failure.
func TestRelayedLinkQuotaCloseSetsFailure(t *testing.T) {
	t.Run("code 4003", func(t *testing.T) {
		relays := newClosingRelays(4003)
		dialer, _, _, fpAcceptor := newRelayedPairWith(t, relays)
		relays.SetUsable(roundRelayOne, false)
		relays.closeAll()

		want := RelayFailure{Reason: RelayFailQuotaExhausted, Relay: roundRelayOne}
		waitFor(t, func() bool { return dialer.State(fpAcceptor).LastRelayFailure == want })
		if got := dialer.State(fpAcceptor).LastRelayFailure; !got.Until.IsZero() {
			t.Fatalf("Until = %v, want the zero time", got.Until)
		}
	})

	t.Run("code 4002", func(t *testing.T) {
		relays := newClosingRelays(4002)
		dialer, _, _, fpAcceptor := newRelayedPairWith(t, relays)
		relays.SetUsable(roundRelayOne, false)
		relays.closeAll()

		waitFor(t, func() bool { return dialer.State(fpAcceptor).Phase != PhaseEstablished })
		if got := dialer.State(fpAcceptor).LastRelayFailure; got != (RelayFailure{}) {
			t.Fatalf("LastRelayFailure = %+v, want none", got)
		}
	})

	t.Run("acceptor record", func(t *testing.T) {
		relays := newClosingRelays(4003)
		_, acceptor, fpDialer, _ := newRelayedPairWith(t, relays)
		relays.SetUsable(roundRelayOne, false)
		relays.closeAll()

		waitFor(t, func() bool { return acceptor.State(fpDialer).Phase != PhaseEstablished })
		if got := acceptor.State(fpDialer).LastRelayFailure; got != (RelayFailure{}) {
			t.Fatalf("acceptor LastRelayFailure = %+v, want none", got)
		}
	})
}

// establishRelayedDial establishes a dialer's link to a fresh acceptor through
// one relay whose proxy cut can end the link, and returns the failure recorder,
// the acceptor and the cut.
func establishRelayedDial(t *testing.T, relays *relaylinktest.FakeRelays) (dialer, acceptor *acceptTestLink, rec *failureRecorder, fp Fingerprint, cut *relayCut) {
	t.Helper()
	dialer = newAcceptTestLink(t, "b", relays)
	rec = newFailureRecorder()
	dialer.OnFailure(rec.onFailure)
	var addr string
	acceptor, addr = newListeningAcceptor(t, "a")
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "b")
	fp = acceptor.peers.Fingerprint()
	cut = &relayCut{}
	cut.register(relays, roundRelayOne, relayIDFor(t, roundRelayOne, fp), addr)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fp))
	dialer.Start()
	waitEstablished(t, dialer.Link, fp)
	return dialer, acceptor, rec, fp, cut
}

// TestFailureReportNotRegisteredOnly checks when a round is reported as having
// found only unregistered targets.
func TestFailureReportNotRegisteredOnly(t *testing.T) {
	t.Run("every relay unregistered since before the interruption", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer, _, rec, _, cut := establishRelayedDial(t, relays)
		relays.SetRegisteredSince(roundRelayOne, dialer.clock.Now().Add(-time.Minute))
		relays.SetDialError(roundRelayOne, &relayclient.Error{Reason: relayclient.TargetNotRegistered, Relay: roundRelayOne})
		cut.cut()

		got := rec.next(t)
		if !got.report.NotRegisteredOnly {
			t.Fatalf("NotRegisteredOnly = false, report = %+v", got.report)
		}
		want := RelayFailure{Reason: RelayFailTargetNotRegistered, Relay: roundRelayOne}
		if got.report.LastRelayFailure != want {
			t.Fatalf("LastRelayFailure = %+v, want %+v", got.report.LastRelayFailure, want)
		}
	})

	twoRelayCases := []struct {
		name  string
		setup func(t *testing.T, dialer *acceptTestLink, relays *relaylinktest.FakeRelays, fp Fingerprint)
	}{
		{
			name: "one registration is zero",
			setup: func(t *testing.T, dialer *acceptTestLink, relays *relaylinktest.FakeRelays, fp Fingerprint) {
				relays.SetRegisteredSince(roundRelayOne, dialer.clock.Now().Add(-time.Minute))
			},
		},
		{
			name: "one registration began after the interruption",
			setup: func(t *testing.T, dialer *acceptTestLink, relays *relaylinktest.FakeRelays, fp Fingerprint) {
				relays.SetRegisteredSince(roundRelayOne, dialer.clock.Now().Add(-time.Minute))
				relays.SetRegisteredSince(roundRelayTwo, dialer.clock.Now().Add(time.Minute))
			},
		},
		{
			name: "one relay fails otherwise",
			setup: func(t *testing.T, dialer *acceptTestLink, relays *relaylinktest.FakeRelays, fp Fingerprint) {
				relays.SetRegisteredSince(roundRelayOne, dialer.clock.Now().Add(-time.Minute))
				relays.SetRegisteredSince(roundRelayTwo, dialer.clock.Now().Add(-time.Minute))
				relays.SetDialError(roundRelayTwo, &relayclient.Error{Reason: relayclient.UserLimit, Relay: roundRelayTwo})
			},
		},
	}
	for _, tc := range twoRelayCases {
		t.Run(tc.name, func(t *testing.T) {
			relays := relaylinktest.NewFakeRelays()
			dialer, _, rec, fp, cut := establishRelayedDial(t, relays)
			dialer.peers.SetCandidates(fp, []string{
				relayCandidateFor(t, roundRelayOne, fp),
				relayCandidateFor(t, roundRelayTwo, fp),
			}, "")
			relays.SetDialError(roundRelayOne, &relayclient.Error{Reason: relayclient.TargetNotRegistered, Relay: roundRelayOne})
			relays.SetDialError(roundRelayTwo, &relayclient.Error{Reason: relayclient.TargetNotRegistered, Relay: roundRelayTwo})
			tc.setup(t, dialer, relays, fp)
			cut.cut()

			got := rec.next(t)
			if got.report.NotRegisteredOnly {
				t.Fatalf("NotRegisteredOnly = true, report = %+v", got.report)
			}
		})
	}

	t.Run("one target is unregistered and another fails after TLS", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer, acceptor, rec, fp, cut := establishRelayedDial(t, relays)
		dialer.peers.SetCandidates(fp, []string{
			relayCandidateFor(t, roundRelayOne, fp),
			relayCandidateFor(t, roundRelayTwo, fp),
		}, "")
		// Both registrations began before the interruption, so only the
		// attempts' outcomes decide the result.
		relays.SetRegisteredSince(roundRelayOne, dialer.clock.Now().Add(-time.Minute))
		relays.SetRegisteredSince(roundRelayTwo, dialer.clock.Now().Add(-time.Minute))
		relays.SetDialError(roundRelayOne, &relayclient.Error{Reason: relayclient.TargetNotRegistered, Relay: roundRelayOne})
		// The second endpoint completes the TLS handshake and reads the client's
		// HTTP/2 preface, then closes before the Connect stream opens, so the
		// attempt gets past TLS and fails afterwards.
		relays.Register(roundRelayTwo, relayIDFor(t, roundRelayTwo, fp), func(c net.Conn) {
			srv := tls.Server(newBufferedWriteConn(c), acceptor.peers.TLSConfig())
			if err := srv.Handshake(); err != nil {
				_ = srv.Close()
				return
			}
			_ = srv.SetReadDeadline(time.Now().Add(eventTimeout))
			_, _ = io.ReadFull(srv, make([]byte, len("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")))
			_ = srv.Close()
		})
		cut.cut()

		got := rec.next(t)
		if got.report.NotRegisteredOnly {
			t.Fatalf("NotRegisteredOnly = true, report = %+v", got.report)
		}
	})

	t.Run("no relay was tried", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer, _, rec, fp, cut := establishRelayedDial(t, relays)
		dialer.peers.SetCandidates(fp, []string{
			relayCandidateFor(t, roundRelayOne, fp),
			relayCandidateFor(t, roundRelayTwo, fp),
		}, "")
		relays.SetUsable(roundRelayOne, false)
		relays.SetUsable(roundRelayTwo, false)
		cut.cut()

		got := rec.next(t)
		if got.report.NotRegisteredOnly {
			t.Fatalf("NotRegisteredOnly = true, report = %+v", got.report)
		}
	})

	t.Run("round before the first link", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer := newAcceptTestLink(t, "b", relays)
		rec := newFailureRecorder()
		dialer.OnFailure(rec.onFailure)
		fp := linktest.NewFakePeers(t).Fingerprint()
		relays.SetRegisteredSince(roundRelayOne, dialer.clock.Now().Add(-time.Minute))
		dialer.peers.Add(fp, pairing.RoleDialer, "a", relayCandidateFor(t, roundRelayOne, fp))
		dialer.Start()

		got := rec.next(t)
		if got.report.NotRegisteredOnly {
			t.Fatalf("NotRegisteredOnly = true, report = %+v", got.report)
		}
		if got.report.LastRelayFailure.Reason != RelayFailTargetNotRegistered {
			t.Fatalf("LastRelayFailure = %+v, want target not registered", got.report.LastRelayFailure)
		}
	})
}
