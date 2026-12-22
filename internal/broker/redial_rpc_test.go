package broker

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

const redialInboundLimitText = "the peer sent more state frames than this Broker's inbound limit allows on one connection; the link was closed and will reconnect after a backoff; check the audit log for the link_down record"

func redialTestPeer(role pairing.Role, alias string) pairing.Peer {
	return pairing.Peer{
		Fingerprint: fp(7),
		Alias:       alias,
		Role:        role,
	}
}

func fakeRedialFPs(l *fakePeerLinks) []pairing.Fingerprint {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]pairing.Fingerprint(nil), l.redialFPs...)
}

func callTestRedial(t *testing.T, tb *testBroker, broker string) (*localpb.RedialResponse, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	return tb.client.Redial(ctx, &localpb.RedialRequest{Broker: broker})
}

type redialResult struct {
	resp *localpb.RedialResponse
	err  error
}

func startRedial(tb *testBroker, ctx context.Context, broker string) <-chan redialResult {
	done := make(chan redialResult, 1)
	go func() {
		resp, err := tb.client.Redial(ctx, &localpb.RedialRequest{Broker: broker})
		done <- redialResult{resp: resp, err: err}
	}()
	return done
}

// redialHandlerDone signals once the Redial handler has returned; a client
// that cancels its own context sees Canceled before the server handler
// finishes, so a test asserting on the wait waits for this signal first.
func redialHandlerDone() (grpc.ServerOption, <-chan struct{}) {
	done := make(chan struct{})
	var once sync.Once
	opt := grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		resp, err := handler(ctx, req)
		if info.FullMethod == localpb.Local_Redial_FullMethodName {
			once.Do(func() { close(done) })
		}
		return resp, err
	})
	return opt, done
}

func waitRedialHandlerDone(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Redial handler did not return in time")
	}
}

func peerRedialLogs(t *testing.T, tb *testBroker) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, rec := range tb.logLines(t) {
		if rec["event"] == EvPeerRedial {
			out = append(out, rec)
		}
	}
	return out
}

func assertOneRedialLog(t *testing.T, tb *testBroker, peer pairing.Peer, outcome string) {
	t.Helper()
	logs := peerRedialLogs(t, tb)
	if len(logs) != 1 {
		t.Fatalf("peer_redial log lines = %d, want 1", len(logs))
	}
	if got := logs[0]["level"]; got != "INFO" {
		t.Errorf("peer_redial level = %v, want INFO", got)
	}
	if got := logs[0]["fingerprint"]; got != peer.Fingerprint.String() {
		t.Errorf("peer_redial fingerprint = %v, want %s", got, peer.Fingerprint.String())
	}
	if got := logs[0]["alias"]; got != displayPeerAlias(peer) {
		t.Errorf("peer_redial alias = %v, want %s", got, displayPeerAlias(peer))
	}
	if got := logs[0]["outcome"]; got != outcome {
		t.Errorf("peer_redial outcome = %v, want %s", got, outcome)
	}
}

func assertNoAuditRecords(t *testing.T, tb *testBroker) {
	t.Helper()
	if events := connectAuditEvents(tb); len(events) != 0 {
		t.Fatalf("audit records = %v, want none", events)
	}
}

// plainPeerLinks is a PeerLinks that does not implement peerRedialer.
type plainPeerLinks struct {
	l *fakePeerLinks
}

func (p plainPeerLinks) PairDial(ctx context.Context, address string, expect []pairing.Fingerprint, run func(pairing.PairConn) error) error {
	return p.l.PairDial(ctx, address, expect, run)
}

func (p plainPeerLinks) Drop(fp pairing.Fingerprint)  { p.l.Drop(fp) }
func (p plainPeerLinks) Track(fp pairing.Fingerprint) { p.l.Track(fp) }
func (p plainPeerLinks) Kick(fp pairing.Fingerprint)  { p.l.Kick(fp) }
func (p plainPeerLinks) Status(fp pairing.Fingerprint) PeerLinkStatus {
	return p.l.Status(fp)
}

var (
	_ PeerLinks    = plainPeerLinks{}
	_ peerRedialer = (*fakePeerLinks)(nil)
)

// TestRedialEstablishedAtOnce checks that Redial reports an already
// established link with its current path, without waiting, for both roles.
func TestRedialEstablishedAtOnce(t *testing.T) {
	cases := []struct {
		name      string
		role      pairing.Role
		via       string
		wantPath  localpb.LinkPath
		wantRelay string
		wantRole  localpb.PeerRole
	}{
		{name: "direct dialer", role: pairing.RoleDialer, wantPath: localpb.LinkPath_LINK_PATH_DIRECT, wantRole: localpb.PeerRole_PEER_ROLE_DIALER},
		{
			name:      "relayed dialer",
			role:      pairing.RoleDialer,
			via:       "relay.example.net:17444",
			wantPath:  localpb.LinkPath_LINK_PATH_RELAYED,
			wantRelay: "relay.example.net:17444",
			wantRole:  localpb.PeerRole_PEER_ROLE_DIALER,
		},
		{name: "direct acceptor", role: pairing.RoleAcceptor, wantPath: localpb.LinkPath_LINK_PATH_DIRECT, wantRole: localpb.PeerRole_PEER_ROLE_ACCEPTOR},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			peer := redialTestPeer(tc.role, "hostA")
			links := &fakePeerLinks{
				redialStart: RedialEstablished,
				status: map[pairing.Fingerprint]PeerLinkStatus{
					peer.Fingerprint: {Phase: LinkEstablished, Via: tc.via},
				},
			}
			p := &fakePairing{peers: []pairing.Peer{peer}}
			tb := newTestBroker(t, withPeers(p, links))
			baseCreated := tb.clock.createdTimers()

			resp, err := callTestRedial(t, tb, "hostA")
			if err != nil {
				t.Fatalf("Redial: %v", err)
			}
			if got := resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED {
				t.Fatalf("LinkOutcome = %v, want ESTABLISHED", got)
			}
			if got := resp.GetLinkPath(); got != tc.wantPath {
				t.Fatalf("LinkPath = %v, want %v", got, tc.wantPath)
			}
			if got := resp.GetRelayAddress(); got != tc.wantRelay {
				t.Fatalf("RelayAddress = %q, want %q", got, tc.wantRelay)
			}
			if got := resp.GetAlias(); got != "hostA" {
				t.Fatalf("Alias = %q, want hostA", got)
			}
			if !bytes.Equal(resp.GetFingerprint(), peer.Fingerprint[:]) {
				t.Fatalf("Fingerprint = %x, want %x", resp.GetFingerprint(), peer.Fingerprint[:])
			}
			if got := resp.GetRole(); got != tc.wantRole {
				t.Fatalf("Role = %v, want %v", got, tc.wantRole)
			}
			if got := tb.clock.createdTimers(); got != baseCreated {
				t.Fatalf("timers created = %d, want %d for an established link", got, baseCreated)
			}
			if got := fakeRedialFPs(links); len(got) != 1 || got[0] != peer.Fingerprint {
				t.Fatalf("redial fingerprints = %v, want [%v]", got, peer.Fingerprint)
			}
			assertNoAuditRecords(t, tb)
			assertOneRedialLog(t, tb, peer, "established")
		})
	}
}

// TestRedialWaitsForLink checks that Redial waits for a link that comes up
// during the wait and reports its path, direct or relayed.
func TestRedialWaitsForLink(t *testing.T) {
	cases := []struct {
		name      string
		via       string
		wantPath  localpb.LinkPath
		wantRelay string
	}{
		{name: "direct", wantPath: localpb.LinkPath_LINK_PATH_DIRECT},
		{
			name:      "relayed",
			via:       "relay.example.net:17444",
			wantPath:  localpb.LinkPath_LINK_PATH_RELAYED,
			wantRelay: "relay.example.net:17444",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			peer := redialTestPeer(pairing.RoleDialer, "hostA")
			var mu sync.Mutex
			reads := 0
			links := &fakePeerLinks{
				redialStart: RedialStarted,
				statusFn: func(pairing.Fingerprint) PeerLinkStatus {
					mu.Lock()
					defer mu.Unlock()
					reads++
					if reads == 1 {
						return PeerLinkStatus{Phase: LinkBackoff}
					}
					return PeerLinkStatus{Phase: LinkEstablished, Via: tc.via}
				},
			}
			p := &fakePairing{peers: []pairing.Peer{peer}}
			tb := newTestBroker(t, withPeers(p, links))
			base := tb.clock.createdTimers()
			basePending := tb.clock.pendingTimers()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := startRedial(tb, ctx, "hostA")
			waitForTimers(t, tb.clock, base+2)
			tb.clock.Advance(10 * time.Second)

			select {
			case r := <-done:
				if r.err != nil {
					t.Fatalf("Redial: %v", r.err)
				}
				if got := r.resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED {
					t.Fatalf("LinkOutcome = %v, want ESTABLISHED", got)
				}
				if got := r.resp.GetLinkPath(); got != tc.wantPath {
					t.Fatalf("LinkPath = %v, want %v", got, tc.wantPath)
				}
				if got := r.resp.GetRelayAddress(); got != tc.wantRelay {
					t.Fatalf("RelayAddress = %q, want %q", got, tc.wantRelay)
				}
				if got := r.resp.GetRole(); got != localpb.PeerRole_PEER_ROLE_DIALER {
					t.Fatalf("Role = %v, want DIALER", got)
				}
			case <-time.After(eventTimeout):
				t.Fatal("Redial did not return after the link came up")
			}
			if got := tb.clock.pendingTimers(); got != basePending {
				t.Fatalf("pending timers = %d, want %d after the wait", got, basePending)
			}
			if got := fakeRedialFPs(links); len(got) != 1 || got[0] != peer.Fingerprint {
				t.Fatalf("redial fingerprints = %v, want [%v]", got, peer.Fingerprint)
			}
			assertNoAuditRecords(t, tb)
			assertOneRedialLog(t, tb, peer, "established")
		})
	}
}

// TestRedialFailedImmediately checks that rejected and stopped links answer
// failed at once, while a stale role-mismatch, both-acceptors or
// version-incompatible failure from a backoff before the call is not read as
// failed until the new round fails with it.
func TestRedialFailedImmediately(t *testing.T) {
	immediate := []struct {
		name       string
		status     PeerLinkStatus
		wantDetail string
	}{
		{
			name:       "rejected",
			status:     PeerLinkStatus{Phase: LinkRejected, Failure: FailureNotAPeer},
			wantDetail: "the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect",
		},
		{
			name:       "stopped",
			status:     PeerLinkStatus{Phase: LinkStopped, Failure: FailureUnreachable},
			wantDetail: "this Broker stopped redialing after link.redial_for (10m0s) without a link; it reconnects when the peer connects, or run peers broker connect hostA",
		},
	}
	for _, tc := range immediate {
		t.Run(tc.name, func(t *testing.T) {
			peer := redialTestPeer(pairing.RoleDialer, "hostA")
			links := &fakePeerLinks{redialStart: RedialStarted, statusFn: fixedStatus(tc.status)}
			p := &fakePairing{peers: []pairing.Peer{peer}}
			tb := newTestBroker(t, withPeers(p, links))
			baseCreated := tb.clock.createdTimers()

			resp, err := callTestRedial(t, tb, "hostA")
			if err != nil {
				t.Fatalf("Redial: %v", err)
			}
			if got := resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED {
				t.Fatalf("LinkOutcome = %v, want FAILED", got)
			}
			if got := resp.GetStatusDetail(); got != tc.wantDetail {
				t.Fatalf("StatusDetail = %q, want %q", got, tc.wantDetail)
			}
			if got := tb.clock.createdTimers(); got != baseCreated {
				t.Fatalf("timers created = %d, want %d for a failed link", got, baseCreated)
			}
			if got := fakeRedialFPs(links); len(got) != 1 || got[0] != peer.Fingerprint {
				t.Fatalf("redial fingerprints = %v, want [%v]", got, peer.Fingerprint)
			}
			assertNoAuditRecords(t, tb)
			assertOneRedialLog(t, tb, peer, "failed")
		})
	}

	stale := []struct {
		name       string
		failure    LinkFailure
		wantDetail string
	}{
		{
			name:       "both acceptors",
			failure:    FailureBothAcceptors,
			wantDetail: "both Brokers consider themselves the acceptor for this pair; pair again to fix the roles",
		},
		{
			name:       "role mismatch",
			failure:    FailureRoleMismatch,
			wantDetail: "both Brokers consider themselves the dialer for this pair; pair again to fix the roles",
		},
		{
			name:       "version incompatible",
			failure:    FailureVersionIncompatible,
			wantDetail: "link protocol version incompatible with this peer; upgrade the older Broker",
		},
	}
	for _, tc := range stale {
		t.Run("stale backoff "+tc.name, func(t *testing.T) {
			peer := redialTestPeer(pairing.RoleDialer, "hostA")
			var mu sync.Mutex
			reads := 0
			links := &fakePeerLinks{
				redialStart: RedialStarted,
				statusFn: func(pairing.Fingerprint) PeerLinkStatus {
					mu.Lock()
					defer mu.Unlock()
					reads++
					if reads == 1 {
						// The link left the pre-call backoff for dialing and
						// still carries the old failure while the new round runs.
						return PeerLinkStatus{Phase: LinkDialing, Failure: tc.failure}
					}
					// The new round failed with the same reason.
					return PeerLinkStatus{Phase: LinkBackoff, Failure: tc.failure}
				},
			}
			p := &fakePairing{peers: []pairing.Peer{peer}}
			tb := newTestBroker(t, withPeers(p, links))
			base := tb.clock.createdTimers()
			basePending := tb.clock.pendingTimers()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := startRedial(tb, ctx, "hostA")
			waitForTimers(t, tb.clock, base+2)
			select {
			case r := <-done:
				t.Fatalf("Redial returned early with %+v, want it to wait for the new round's outcome", r.resp)
			default:
			}
			tb.clock.Advance(connectLinkPollInterval)

			select {
			case r := <-done:
				if r.err != nil {
					t.Fatalf("Redial: %v", r.err)
				}
				if got := r.resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED {
					t.Fatalf("LinkOutcome = %v, want FAILED", got)
				}
				if got := r.resp.GetStatusDetail(); got != tc.wantDetail {
					t.Fatalf("StatusDetail = %q, want %q", got, tc.wantDetail)
				}
			case <-time.After(eventTimeout):
				t.Fatal("Redial did not return after the new round failed")
			}
			if got := tb.clock.pendingTimers(); got != basePending {
				t.Fatalf("pending timers = %d, want %d after the wait", got, basePending)
			}
			if got := fakeRedialFPs(links); len(got) != 1 || got[0] != peer.Fingerprint {
				t.Fatalf("redial fingerprints = %v, want [%v]", got, peer.Fingerprint)
			}
			assertNoAuditRecords(t, tb)
			assertOneRedialLog(t, tb, peer, "failed")
		})
	}
}

// TestRedialAcceptorNotAPeerRefusal checks that an acceptor waiting with a
// not-a-peer refusal answers failed at once, while the same failure while a
// round runs does not end the wait.
func TestRedialAcceptorNotAPeerRefusal(t *testing.T) {
	const detail = "the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect"

	t.Run("waiting", func(t *testing.T) {
		peer := redialTestPeer(pairing.RoleAcceptor, "hostA")
		links := &fakePeerLinks{
			redialStart: RedialStarted,
			statusFn:    fixedStatus(PeerLinkStatus{Phase: LinkWaiting, Failure: FailureNotAPeer}),
		}
		p := &fakePairing{peers: []pairing.Peer{peer}}
		tb := newTestBroker(t, withPeers(p, links))
		baseCreated := tb.clock.createdTimers()

		resp, err := callTestRedial(t, tb, "hostA")
		if err != nil {
			t.Fatalf("Redial: %v", err)
		}
		if got := resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED {
			t.Fatalf("LinkOutcome = %v, want FAILED", got)
		}
		if got := resp.GetStatusDetail(); got != detail {
			t.Fatalf("StatusDetail = %q, want %q", got, detail)
		}
		if got := resp.GetRole(); got != localpb.PeerRole_PEER_ROLE_ACCEPTOR {
			t.Fatalf("Role = %v, want ACCEPTOR", got)
		}
		if got := tb.clock.createdTimers(); got != baseCreated {
			t.Fatalf("timers created = %d, want %d for a not-a-peer refusal", got, baseCreated)
		}
		assertNoAuditRecords(t, tb)
		assertOneRedialLog(t, tb, peer, "failed")
	})

	for _, tc := range []struct {
		name  string
		phase LinkPhase
	}{
		{"dialing", LinkDialing},
		{"handshaking", LinkHandshaking},
		{"backoff", LinkBackoff},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := redialTestPeer(pairing.RoleAcceptor, "hostA")
			links := &fakePeerLinks{
				redialStart: RedialStarted,
				statusFn:    fixedStatus(PeerLinkStatus{Phase: tc.phase, Failure: FailureNotAPeer}),
			}
			p := &fakePairing{peers: []pairing.Peer{peer}}
			tb := newTestBroker(t, withPeers(p, links))
			base := tb.clock.createdTimers()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := startRedial(tb, ctx, "hostA")
			waitForTimers(t, tb.clock, base+2)
			tb.clock.Advance(16 * time.Second)

			select {
			case r := <-done:
				if r.err != nil {
					t.Fatalf("Redial: %v", r.err)
				}
				if got := r.resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED {
					t.Fatalf("LinkOutcome = %v, want NOT_ESTABLISHED", got)
				}
				if got := r.resp.GetStatusDetail(); got != detail {
					t.Fatalf("StatusDetail = %q, want %q", got, detail)
				}
				if got := r.resp.GetRole(); got != localpb.PeerRole_PEER_ROLE_ACCEPTOR {
					t.Fatalf("Role = %v, want ACCEPTOR", got)
				}
			case <-time.After(eventTimeout):
				t.Fatal("Redial did not wait for the limit while a round was running")
			}
			assertNoAuditRecords(t, tb)
			assertOneRedialLog(t, tb, peer, "not_established")
		})
	}
}

// TestRedialNotEstablishedAtLimit checks that links still trying at the limit
// answer not established at the limit, with the ListBrokers detail, for a dialer
// and for an acceptor.
func TestRedialNotEstablishedAtLimit(t *testing.T) {
	cases := []struct {
		name       string
		role       pairing.Role
		status     PeerLinkStatus
		wantDetail string
	}{
		{
			name:       "dialer in backoff",
			role:       pairing.RoleDialer,
			status:     PeerLinkStatus{Phase: LinkBackoff, Failure: FailureInboundLimit},
			wantDetail: redialInboundLimitText,
		},
		{
			name:       "acceptor in backoff",
			role:       pairing.RoleAcceptor,
			status:     PeerLinkStatus{Phase: LinkBackoff, Failure: FailureInboundLimit},
			wantDetail: redialInboundLimitText,
		},
		{
			name:       "acceptor waiting with another failure",
			role:       pairing.RoleAcceptor,
			status:     PeerLinkStatus{Phase: LinkWaiting, Failure: FailureInboundLimit},
			wantDetail: redialInboundLimitText,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			peer := redialTestPeer(tc.role, "hostA")
			links := &fakePeerLinks{redialStart: RedialStarted, statusFn: fixedStatus(tc.status)}
			p := &fakePairing{peers: []pairing.Peer{peer}}
			tb := newTestBroker(t, withPeers(p, links))
			base := tb.clock.createdTimers()
			basePending := tb.clock.pendingTimers()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := startRedial(tb, ctx, "hostA")
			waitForTimers(t, tb.clock, base+2)
			tb.clock.Advance(16 * time.Second)

			select {
			case r := <-done:
				if r.err != nil {
					t.Fatalf("Redial: %v", r.err)
				}
				if got := r.resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED {
					t.Fatalf("LinkOutcome = %v, want NOT_ESTABLISHED", got)
				}
				if got := r.resp.GetStatusDetail(); got != tc.wantDetail {
					t.Fatalf("StatusDetail = %q, want %q", got, tc.wantDetail)
				}
				if got := r.resp.GetLinkPath(); got != localpb.LinkPath_LINK_PATH_UNSPECIFIED {
					t.Fatalf("LinkPath = %v, want unspecified", got)
				}
			case <-time.After(eventTimeout):
				t.Fatal("Redial did not return after the wait limit")
			}
			if got := tb.clock.pendingTimers(); got != basePending {
				t.Fatalf("pending timers = %d, want %d after the wait", got, basePending)
			}
			assertNoAuditRecords(t, tb)
			assertOneRedialLog(t, tb, peer, "not_established")
		})
	}
}

// TestRedialAcceptorWaitsToLimitAfterRoundEnds checks that an acceptor whose
// phase returns to waiting with another failure within the 15 seconds still
// waits to the limit, not to the end of its rounds.
func TestRedialAcceptorWaitsToLimitAfterRoundEnds(t *testing.T) {
	peer := redialTestPeer(pairing.RoleAcceptor, "hostA")
	var reads atomic.Int32
	links := &fakePeerLinks{
		redialStart: RedialStarted,
		statusFn: func(pairing.Fingerprint) PeerLinkStatus {
			if reads.Add(1) == 1 {
				return PeerLinkStatus{Phase: LinkDialing}
			}
			return PeerLinkStatus{Phase: LinkWaiting, Failure: FailureInboundLimit}
		},
	}
	p := &fakePairing{peers: []pairing.Peer{peer}}
	tb := newTestBroker(t, withPeers(p, links))
	base := tb.clock.createdTimers()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startRedial(tb, ctx, "hostA")
	waitForTimers(t, tb.clock, base+2)
	tb.clock.Advance(connectLinkPollInterval)

	deadline := time.Now().Add(eventTimeout)
	for reads.Load() < 2 {
		if !time.Now().Before(deadline) {
			t.Fatalf("status reads = %d, want the poll to read the waiting status", reads.Load())
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case r := <-done:
		t.Fatalf("Redial returned early with %+v, want it to wait for the limit", r.resp)
	default:
	}

	tb.clock.Advance(connectLinkWaitLimit)
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("Redial: %v", r.err)
		}
		if got := r.resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED {
			t.Fatalf("LinkOutcome = %v, want NOT_ESTABLISHED", got)
		}
		if got := r.resp.GetStatusDetail(); got != redialInboundLimitText {
			t.Fatalf("StatusDetail = %q, want %q", got, redialInboundLimitText)
		}
	case <-time.After(eventTimeout):
		t.Fatal("Redial did not return after the wait limit")
	}
	assertNoAuditRecords(t, tb)
	assertOneRedialLog(t, tb, peer, "not_established")
}

// TestRedialNoRecord checks that a peer with no link record answers not
// established with the no-record detail Connect uses.
func TestRedialNoRecord(t *testing.T) {
	peer := redialTestPeer(pairing.RoleDialer, "hostA")
	links := &fakePeerLinks{redialStart: RedialNoRecord}
	p := &fakePairing{peers: []pairing.Peer{peer}}
	tb := newTestBroker(t, withPeers(p, links))

	resp, err := callTestRedial(t, tb, "hostA")
	if err != nil {
		t.Fatalf("Redial: %v", err)
	}
	if got := resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED {
		t.Fatalf("LinkOutcome = %v, want NOT_ESTABLISHED", got)
	}
	if got := resp.GetStatusDetail(); got != noLinkRecordDetail {
		t.Fatalf("StatusDetail = %q, want %q", got, noLinkRecordDetail)
	}
	if got := resp.GetRole(); got != localpb.PeerRole_PEER_ROLE_DIALER {
		t.Fatalf("Role = %v, want DIALER", got)
	}
	if got := fakeRedialFPs(links); len(got) != 1 || got[0] != peer.Fingerprint {
		t.Fatalf("redial fingerprints = %v, want [%v]", got, peer.Fingerprint)
	}
	assertNoAuditRecords(t, tb)
	assertOneRedialLog(t, tb, peer, "not_established")
}

// TestRedialNoCandidates checks that a peer with no known address answers
// peer_unreachable with the description naming the peer's display alias.
func TestRedialNoCandidates(t *testing.T) {
	cases := []struct {
		name      string
		alias     string
		wantAlias string
	}{
		{name: "alias", alias: "hostA", wantAlias: "hostA"},
		{name: "fingerprint prefix", alias: "", wantAlias: FingerprintPrefix(fp(7))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			peer := redialTestPeer(pairing.RoleDialer, tc.alias)
			links := &fakePeerLinks{redialStart: RedialNoCandidates}
			p := &fakePairing{peers: []pairing.Peer{peer}}
			tb := newTestBroker(t, withPeers(p, links))

			ref := "hostA"
			if tc.alias == "" {
				ref = tc.wantAlias
			}
			resp, err := callTestRedial(t, tb, ref)
			if resp != nil {
				t.Fatalf("response = %v, want nil", resp)
			}
			detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE)
			want := "no address of " + tc.wantAlias + " is known to this Broker; the link returns when " + tc.wantAlias + " connects to it"
			if got := detail.GetMessage(); got != want {
				t.Fatalf("message = %q, want %q", got, want)
			}
			if got := status.Code(err); got != codes.Unavailable {
				t.Fatalf("gRPC code = %v, want Unavailable", got)
			}
			if got := fakeRedialFPs(links); len(got) != 1 || got[0] != peer.Fingerprint {
				t.Fatalf("redial fingerprints = %v, want [%v]", got, peer.Fingerprint)
			}
			assertNoAuditRecords(t, tb)
		})
	}
}

// TestRedialWithoutPeerRedialer checks that a PeerLinks that does not
// implement peerRedialer answers unimplemented.
func TestRedialWithoutPeerRedialer(t *testing.T) {
	peer := redialTestPeer(pairing.RoleDialer, "hostA")
	p := &fakePairing{peers: []pairing.Peer{peer}}
	plain := plainPeerLinks{l: &fakePeerLinks{}}
	tb := newTestBroker(t, func(d *Deps) {
		d.Pairing = p
		d.PeerLinks = plain
	})

	_, err := callTestRedial(t, tb, "hostA")
	if err == nil {
		t.Fatal("Redial succeeded, want unimplemented")
	}
	if got := status.Code(err); got != codes.Unimplemented {
		t.Fatalf("gRPC code = %v, want Unimplemented", got)
	}
	assertNoAuditRecords(t, tb)
}

// TestRedialBadReferenceMakesNoCall checks that an ambiguous or unknown peer
// reference makes no Redial call, and that an empty reference is
// invalid_argument.
func TestRedialBadReferenceMakesNoCall(t *testing.T) {
	t.Run("ambiguous", func(t *testing.T) {
		p := &fakePairing{peers: []pairing.Peer{
			disconnectTestPeer(fp(3), "dup"),
			disconnectTestPeer(fp(4), "dup"),
		}}
		links := &fakePeerLinks{}
		tb := newTestBroker(t, withPeers(p, links))

		_, err := callTestRedial(t, tb, "dup")
		detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_AMBIGUOUS)
		for _, want := range []string{"dup (" + fp(3).String() + ")", "dup (" + fp(4).String() + ")"} {
			if !strings.Contains(detail.GetMessage(), want) {
				t.Fatalf("message = %q, want it to name %q", detail.GetMessage(), want)
			}
		}
		if got := fakeRedialFPs(links); len(got) != 0 {
			t.Fatalf("redial fingerprints = %v, want none", got)
		}
		assertNoAuditRecords(t, tb)
	})

	t.Run("not found", func(t *testing.T) {
		p := &fakePairing{peers: []pairing.Peer{redialTestPeer(pairing.RoleDialer, "hostA")}}
		links := &fakePeerLinks{}
		tb := newTestBroker(t, withPeers(p, links))

		_, err := callTestRedial(t, tb, "nosuchpeer")
		detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_NOT_FOUND)
		if !strings.Contains(detail.GetMessage(), "no peer Broker has the alias or fingerprint") {
			t.Fatalf("message = %q, want the unknown-reference message", detail.GetMessage())
		}
		if got := fakeRedialFPs(links); len(got) != 0 {
			t.Fatalf("redial fingerprints = %v, want none", got)
		}
		assertNoAuditRecords(t, tb)
	})

	t.Run("empty", func(t *testing.T) {
		p := &fakePairing{peers: []pairing.Peer{redialTestPeer(pairing.RoleDialer, "hostA")}}
		links := &fakePeerLinks{}
		tb := newTestBroker(t, withPeers(p, links))

		_, err := callTestRedial(t, tb, "")
		wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
		if got := fakeRedialFPs(links); len(got) != 0 {
			t.Fatalf("redial fingerprints = %v, want none", got)
		}
	})
}

// TestRedialStatusDetailMatchesListBrokers checks that the status detail of a
// Redial reply that did not establish the link is the text ListBrokers gives
// the peer at that moment, composed from the reachability record.
func TestRedialStatusDetailMatchesListBrokers(t *testing.T) {
	peer := redialTestPeer(pairing.RoleDialer, "hostA")
	since := time.Date(2026, 1, 1, 0, 0, 30, 0, time.UTC)
	const reason = "the connection was lost"
	links := &fakePeerLinks{
		redialStart: RedialStarted,
		statusFn:    fixedStatus(PeerLinkStatus{Phase: LinkBackoff}),
	}
	p := &fakePairing{peers: []pairing.Peer{peer}}
	reach := newFakeReachabilityOps()
	reach.records[peer.Fingerprint] = Reachability{State: ReachReconnecting, Since: since, Reason: reason}
	tb := newTestBroker(t, withPeers(p, links), func(d *Deps) { d.Reachability = reach })
	base := tb.clock.createdTimers()

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	done := startRedial(tb, ctx, "hostA")
	waitForTimers(t, tb.clock, base+2)
	tb.clock.Advance(16 * time.Second)

	var r redialResult
	select {
	case r = <-done:
	case <-time.After(eventTimeout):
		t.Fatal("Redial did not return after the wait limit passed")
	}
	if r.err != nil {
		t.Fatalf("Redial: %v", r.err)
	}
	if got := r.resp.GetStatusDetail(); got != reason {
		t.Fatalf("Redial status_detail = %q, want %q", got, reason)
	}

	resp, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	var listed *localpb.BrokerInfo
	for _, info := range resp.GetBrokers() {
		if bytes.Equal(info.GetFingerprint(), peer.Fingerprint[:]) {
			listed = info
		}
	}
	if listed == nil {
		t.Fatalf("ListBrokers = %v, want the paired peer", resp.GetBrokers())
	}
	if got, want := listed.GetStatusDetail(), r.resp.GetStatusDetail(); got != want {
		t.Fatalf("ListBrokers status_detail = %q, want the Redial reply's %q", got, want)
	}
}

// TestRedialStaleFailureNotReportedAsFailed checks that a failure left from
// before the call does not end the wait while a round of this call is running,
// and that a failure met after that round is still failed.
func TestRedialStaleFailureNotReportedAsFailed(t *testing.T) {
	cases := []struct {
		name  string
		first PeerLinkStatus
	}{
		{"role mismatch while dialing", PeerLinkStatus{Phase: LinkDialing, Failure: FailureRoleMismatch}},
		{"both acceptors while dialing", PeerLinkStatus{Phase: LinkDialing, Failure: FailureBothAcceptors}},
		{"version incompatible while handshaking", PeerLinkStatus{Phase: LinkHandshaking, Failure: FailureVersionIncompatible}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			peer := redialTestPeer(pairing.RoleDialer, "hostA")
			var mu sync.Mutex
			reads := 0
			links := &fakePeerLinks{
				redialStart: RedialStarted,
				statusFn: func(pairing.Fingerprint) PeerLinkStatus {
					mu.Lock()
					defer mu.Unlock()
					reads++
					if reads == 1 {
						return tc.first
					}
					return PeerLinkStatus{Phase: LinkEstablished}
				},
			}
			p := &fakePairing{peers: []pairing.Peer{peer}}
			tb := newTestBroker(t, withPeers(p, links))
			base := tb.clock.createdTimers()
			basePending := tb.clock.pendingTimers()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := startRedial(tb, ctx, "hostA")
			waitForTimers(t, tb.clock, base+2)
			tb.clock.Advance(10 * time.Second)

			select {
			case r := <-done:
				if r.err != nil {
					t.Fatalf("Redial: %v", r.err)
				}
				if got := r.resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED {
					t.Fatalf("LinkOutcome = %v, want ESTABLISHED", got)
				}
				if got := r.resp.GetLinkPath(); got != localpb.LinkPath_LINK_PATH_DIRECT {
					t.Fatalf("LinkPath = %v, want DIRECT", got)
				}
			case <-time.After(eventTimeout):
				t.Fatal("Redial did not return after the link came up")
			}
			if got := tb.clock.pendingTimers(); got != basePending {
				t.Fatalf("pending timers = %d, want %d after the wait", got, basePending)
			}
			assertOneRedialLog(t, tb, peer, "established")
		})
	}

	t.Run("failure after the round ends", func(t *testing.T) {
		peer := redialTestPeer(pairing.RoleDialer, "hostA")
		var mu sync.Mutex
		reads := 0
		links := &fakePeerLinks{
			redialStart: RedialStarted,
			statusFn: func(pairing.Fingerprint) PeerLinkStatus {
				mu.Lock()
				defer mu.Unlock()
				reads++
				if reads == 1 {
					return PeerLinkStatus{Phase: LinkDialing}
				}
				return PeerLinkStatus{Phase: LinkBackoff, Failure: FailureVersionIncompatible}
			},
		}
		p := &fakePairing{peers: []pairing.Peer{peer}}
		tb := newTestBroker(t, withPeers(p, links))
		base := tb.clock.createdTimers()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := startRedial(tb, ctx, "hostA")
		waitForTimers(t, tb.clock, base+2)
		tb.clock.Advance(connectLinkPollInterval)

		select {
		case r := <-done:
			if r.err != nil {
				t.Fatalf("Redial: %v", r.err)
			}
			if got := r.resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED {
				t.Fatalf("LinkOutcome = %v, want FAILED", got)
			}
			if got := r.resp.GetStatusDetail(); got != "link protocol version incompatible with this peer; upgrade the older Broker" {
				t.Fatalf("StatusDetail = %q, want the version-incompatible text", got)
			}
		case <-time.After(eventTimeout):
			t.Fatal("Redial did not return once the round ended in failure")
		}
		assertOneRedialLog(t, tb, peer, "failed")
	})
}

// TestRedialLinkWaitCanceled checks that canceling the call ends the wait
// without advancing the fake clock and lets the handler return.
func TestRedialLinkWaitCanceled(t *testing.T) {
	peer := redialTestPeer(pairing.RoleDialer, "hostA")
	links := &fakePeerLinks{redialStart: RedialStarted, statusFn: fixedStatus(PeerLinkStatus{Phase: LinkBackoff})}
	p := &fakePairing{peers: []pairing.Peer{peer}}
	opt, handlerDone := redialHandlerDone()
	tb := newTestBroker(t, withPeers(p, links), func(d *Deps) {
		d.ServerOptions = append(d.ServerOptions, opt)
	})
	baseCreated := tb.clock.createdTimers()
	basePending := tb.clock.pendingTimers()

	ctx, cancel := context.WithCancel(context.Background())
	done := startRedial(tb, ctx, "hostA")
	waitForTimers(t, tb.clock, baseCreated+2)
	cancel()
	waitRedialHandlerDone(t, handlerDone)
	select {
	case r := <-done:
		if status.Code(r.err) != codes.Canceled {
			t.Fatalf("gRPC code = %v, want Canceled", status.Code(r.err))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("client Redial did not return after cancellation")
	}
	if got := tb.clock.pendingTimers(); got != basePending {
		t.Fatalf("pending timers = %d, want %d after cancellation", got, basePending)
	}
}

// TestRedialLinkWaitDeadlineMargin checks that a call deadline of 6 seconds
// ends the wait 5 seconds before it, after about one second, without the fake
// clock advancing.
func TestRedialLinkWaitDeadlineMargin(t *testing.T) {
	peer := redialTestPeer(pairing.RoleDialer, "hostA")
	links := &fakePeerLinks{redialStart: RedialStarted, statusFn: fixedStatus(PeerLinkStatus{Phase: LinkBackoff})}
	p := &fakePairing{peers: []pairing.Peer{peer}}
	tb := newTestBroker(t, withPeers(p, links))
	baseCreated := tb.clock.createdTimers()
	basePending := tb.clock.pendingTimers()

	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	start := time.Now()
	resp, err := tb.client.Redial(ctx, &localpb.RedialRequest{Broker: "hostA"})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Redial: %v", err)
	}
	if got := resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED {
		t.Fatalf("LinkOutcome = %v, want NOT_ESTABLISHED", got)
	}
	if elapsed > 4*time.Second {
		t.Fatalf("Redial waited %v, want the wait to end within 4 seconds", elapsed)
	}
	if elapsed < 500*time.Millisecond {
		t.Fatalf("Redial waited %v, want about one second", elapsed)
	}
	if got := tb.clock.createdTimers(); got != baseCreated+2 {
		t.Fatalf("timers created = %d, want %d", got, baseCreated+2)
	}
	if got := tb.clock.pendingTimers(); got != basePending {
		t.Fatalf("pending timers = %d, want %d after the wait", got, basePending)
	}
}

// TestRedialEstablishedRaceReportsCurrentStatus checks that a link that went
// down between Redial answering established and the status read is reported as
// not established with that status's detail, not as a direct established link.
func TestRedialEstablishedRaceReportsCurrentStatus(t *testing.T) {
	peer := redialTestPeer(pairing.RoleDialer, "hostA")
	links := &fakePeerLinks{
		redialStart: RedialEstablished,
		statusFn:    fixedStatus(PeerLinkStatus{Phase: LinkBackoff, Failure: FailureInboundLimit}),
	}
	p := &fakePairing{peers: []pairing.Peer{peer}}
	tb := newTestBroker(t, withPeers(p, links))
	baseCreated := tb.clock.createdTimers()

	resp, err := callTestRedial(t, tb, "hostA")
	if err != nil {
		t.Fatalf("Redial: %v", err)
	}
	if got := resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED {
		t.Fatalf("LinkOutcome = %v, want NOT_ESTABLISHED", got)
	}
	if got := resp.GetLinkPath(); got != localpb.LinkPath_LINK_PATH_UNSPECIFIED {
		t.Fatalf("LinkPath = %v, want unspecified", got)
	}
	if got := resp.GetRelayAddress(); got != "" {
		t.Fatalf("RelayAddress = %q, want empty", got)
	}
	if got := resp.GetStatusDetail(); got != redialInboundLimitText {
		t.Fatalf("StatusDetail = %q, want %q", got, redialInboundLimitText)
	}
	if got := resp.GetRole(); got != localpb.PeerRole_PEER_ROLE_DIALER {
		t.Fatalf("Role = %v, want DIALER", got)
	}
	if got := tb.clock.createdTimers(); got != baseCreated {
		t.Fatalf("timers created = %d, want %d for an established reply", got, baseCreated)
	}
	assertOneRedialLog(t, tb, peer, "not_established")
}
