package broker

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// connectHandlerDone signals once the Connect handler has returned; a client
// that cancels its own context sees Canceled before the server handler
// finishes, so a test asserting on the audit log waits for this signal first.
func connectHandlerDone() (grpc.ServerOption, <-chan struct{}) {
	done := make(chan struct{})
	var once sync.Once
	opt := grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		resp, err := handler(ctx, req)
		if info.FullMethod == localpb.Local_Connect_FullMethodName {
			once.Do(func() { close(done) })
		}
		return resp, err
	})
	return opt, done
}

func waitConnectHandlerDone(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("Connect handler did not return in time")
	}
}

func callTestConnect(t *testing.T, tb *testBroker, req *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	return tb.client.Connect(ctx, req)
}

func connectPairingCalls(p *fakePairing) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.calls...)
}

func connectKeys(p *fakePairing) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.keys...)
}

func connectLinkCalls(l *fakePeerLinks) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.calls...)
}

func connectAuditEvents(tb *testBroker) []config.Event {
	tb.cfg.mu.Lock()
	defer tb.cfg.mu.Unlock()
	return append([]config.Event(nil), tb.cfg.audits...)
}

func connectSuccessPeer() pairing.Peer {
	return pairing.Peer{
		Fingerprint: fp(7),
		Alias:       "hostA",
		Role:        pairing.RoleDialer,
	}
}

func connectFunc(peer pairing.Peer, shownHost string, err error) func(context.Context, string, string) (pairing.Peer, string, error) {
	return func(context.Context, string, string) (pairing.Peer, string, error) {
		return peer, shownHost, err
	}
}

// fixedStatus is a fakePeerLinks status function that always reports st.
func fixedStatus(st PeerLinkStatus) func(pairing.Fingerprint) PeerLinkStatus {
	return func(pairing.Fingerprint) PeerLinkStatus { return st }
}

type connectResult struct {
	resp *localpb.ConnectResponse
	err  error
}

// startConnect calls Connect on ctx in the background and returns its result.
func startConnect(tb *testBroker, ctx context.Context) <-chan connectResult {
	done := make(chan connectResult, 1)
	go func() {
		resp, err := tb.client.Connect(ctx, &localpb.ConnectRequest{Address: "hostA(192.0.2.10:17443)", Key: "K"})
		done <- connectResult{resp: resp, err: err}
	}()
	return done
}

// TestConnectPassesArgumentsThrough checks that the address and the pairing key
// reach pairing unchanged.
func TestConnectPassesArgumentsThrough(t *testing.T) {
	p := &fakePairing{connectFn: connectFunc(connectSuccessPeer(), "", nil)}
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

	_, err := callTestConnect(t, tb, &localpb.ConnectRequest{
		Address: "hostA(192.0.2.10:17443)",
		Key:     "K",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if got, want := connectKeys(p), []string{"K"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("pairing received keys %q, want %q", got, want)
	}
	want := []string{"Connect hostA(192.0.2.10:17443)"}
	if got := connectPairingCalls(p); !reflect.DeepEqual(got, want) {
		t.Fatalf("pairing calls = %q, want %q", got, want)
	}
}

// TestConnectSuccessResponse checks that a successful Connect returns the peer's
// own alias, the fingerprint and the shown host, and kicks the link.
func TestConnectSuccessResponse(t *testing.T) {
	p := &fakePairing{connectFn: connectFunc(connectSuccessPeer(), "hostA", nil)}
	links := &fakePeerLinks{}
	tb := newTestBroker(t, withPeers(p, links))

	resp, err := callTestConnect(t, tb, &localpb.ConnectRequest{Address: "hostA(192.0.2.10:17443)", Key: "K"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if resp.GetAlias() != "hostA" {
		t.Fatalf("Alias = %q, want the peer's own alias %q", resp.GetAlias(), "hostA")
	}
	wantFP := fp(7)
	if !bytes.Equal(resp.GetFingerprint(), wantFP[:]) {
		t.Fatalf("Fingerprint = %x, want %x", resp.GetFingerprint(), wantFP[:])
	}
	if resp.GetShownHost() != "hostA" {
		t.Fatalf("ShownHost = %q, want %q", resp.GetShownHost(), "hostA")
	}
	if got, want := connectLinkCalls(links), []string{"Kick 07070707"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("link calls = %q, want %q", got, want)
	}
}

// TestConnectReportsEstablishedLink checks that an established link is reported
// with its path and, through a relay, the relay's address.
func TestConnectReportsEstablishedLink(t *testing.T) {
	peer := connectSuccessPeer()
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
			p := &fakePairing{connectFn: connectFunc(peer, "hostA", nil)}
			links := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
				peer.Fingerprint: {Phase: LinkEstablished, Via: tc.via},
			}}
			tb := newTestBroker(t, withPeers(p, links))

			resp, err := callTestConnect(t, tb, &localpb.ConnectRequest{
				Address: "hostA(192.0.2.10:17443)",
				Key:     "K",
			})
			if err != nil {
				t.Fatalf("Connect: %v", err)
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
			if got := resp.GetStatusDetail(); got != "" {
				t.Fatalf("StatusDetail = %q, want empty", got)
			}
		})
	}
}

// TestConnectReportsFailedLink checks that a link that only a new pairing or an
// upgrade can fix is reported as failed at once, with the ListBrokers text.
func TestConnectReportsFailedLink(t *testing.T) {
	peer := connectSuccessPeer()
	backoff := func(st PeerLinkStatus) *PeerLinkStatus { return &st }
	cases := []struct {
		name       string
		status     *PeerLinkStatus
		wantDetail string
	}{
		{
			name:       "rejected",
			status:     backoff(PeerLinkStatus{Phase: LinkRejected, Failure: FailureNotAPeer}),
			wantDetail: "the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect",
		},
		{
			name:       "stopped",
			status:     backoff(PeerLinkStatus{Phase: LinkStopped, Failure: FailureUnreachable}),
			wantDetail: "this Broker stopped redialing after link.redial_for (10m0s) without a link; it reconnects when the peer connects, or run peers broker connect hostA",
		},
		{
			name:       "role mismatch",
			status:     backoff(PeerLinkStatus{Phase: LinkBackoff, Failure: FailureRoleMismatch}),
			wantDetail: "both Brokers consider themselves the dialer for this pair; pair again to fix the roles",
		},
		{
			name:       "both acceptors",
			status:     backoff(PeerLinkStatus{Phase: LinkBackoff, Failure: FailureBothAcceptors}),
			wantDetail: "both Brokers consider themselves the acceptor for this pair; pair again to fix the roles",
		},
		{
			name: "version incompatible",
			status: backoff(PeerLinkStatus{
				Phase:   LinkBackoff,
				Failure: FailureVersionIncompatible,
				Detail:  "peer speaks link protocol version 2",
			}),
			wantDetail: "link protocol version incompatible with this peer; upgrade the older Broker: peer speaks link protocol version 2",
		},
		{
			name:       "no record",
			wantDetail: "the link was removed before it was established; pair again to reconnect",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := &fakePairing{connectFn: connectFunc(peer, "hostA", nil)}
			links := &fakePeerLinks{}
			if tc.status != nil {
				links.status = map[pairing.Fingerprint]PeerLinkStatus{peer.Fingerprint: *tc.status}
			}
			tb := newTestBroker(t, withPeers(p, links))
			before := tb.clock.createdTimers()

			resp, err := callTestConnect(t, tb, &localpb.ConnectRequest{
				Address: "hostA(192.0.2.10:17443)",
				Key:     "K",
			})
			if err != nil {
				t.Fatalf("Connect: %v", err)
			}
			if got := resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED {
				t.Fatalf("LinkOutcome = %v, want FAILED", got)
			}
			if got := resp.GetStatusDetail(); got != tc.wantDetail {
				t.Fatalf("StatusDetail = %q, want %q", got, tc.wantDetail)
			}
			if got := resp.GetLinkPath(); got != localpb.LinkPath_LINK_PATH_UNSPECIFIED {
				t.Fatalf("LinkPath = %v, want unspecified", got)
			}
			if got := tb.clock.createdTimers(); got != before {
				t.Fatalf("timers created = %d, want the failed link to end the wait at once (%d)", got, before)
			}
		})
	}
}

// TestConnectLinkOutcomeOnStopped checks that connectLinkOutcome reports a
// stopped dialer as failed, so the pairing form of Connect ends its wait.
func TestConnectLinkOutcomeOnStopped(t *testing.T) {
	if got := connectLinkOutcome(PeerLinkStatus{Phase: LinkStopped}); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED {
		t.Fatalf("connectLinkOutcome(LinkStopped) = %v, want FAILED", got)
	}
}

// TestConnectQuotaResetFromFacts checks that Connect fills a used-up quota's
// reset time from the relay's latest facts before it reports the status detail.
func TestConnectQuotaResetFromFacts(t *testing.T) {
	peer := connectSuccessPeer()
	resets := time.Unix(1_700_003_600, 0).UTC()
	links := &fakePeerLinks{statusFn: func(pairing.Fingerprint) PeerLinkStatus {
		return PeerLinkStatus{
			Phase:        LinkBackoff,
			RelayFailure: RelayFailure{Reason: RelayFailureQuotaExhausted, Relay: "relay.example:17444"},
		}
	}}
	tb := newTestBroker(t, func(d *Deps) {
		withPeers(&fakePairing{connectFn: connectFunc(peer, "hostA", nil)}, links)(d)
		d.Relays = &fakeRelayStates{states: []relayclient.Status{{
			Address: "relay.example:17444",
			Facts:   &relayclient.RelayFacts{Usage: relayproto.MeUsage{QuotaResetsAt: &resets}},
		}}}
	})
	base := tb.clock.createdTimers()
	basePending := tb.clock.pendingTimers()

	type result struct {
		resp *localpb.ConnectResponse
		err  error
	}
	done := make(chan result, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
		defer cancel()
		resp, err := tb.client.Connect(ctx, &localpb.ConnectRequest{Address: "hostA(192.0.2.10:17443)", Key: "K"})
		done <- result{resp: resp, err: err}
	}()

	waitForTimers(t, tb.clock, base+2)
	tb.clock.Advance(16 * time.Second)

	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("Connect: %v, want the committed pairing without an error", r.err)
		}
		want := "relay relay.example:17444 refused: this relay user's traffic quota is used up until " + resets.Format(time.RFC3339)
		if got := r.resp.GetStatusDetail(); got != want {
			t.Fatalf("StatusDetail = %q, want %q", got, want)
		}
	case <-time.After(eventTimeout):
		t.Fatal("Connect did not return after the wait limit passed")
	}
	if got := tb.clock.pendingTimers(); got != basePending {
		t.Fatalf("pending timers = %d, want %d after the wait", got, basePending)
	}
}

// TestConnectWaitsForLink checks that a link still coming up is waited for and
// reported established once it comes up within the limit.
func TestConnectWaitsForLink(t *testing.T) {
	peer := connectSuccessPeer()
	var mu sync.Mutex
	reads := 0
	links := &fakePeerLinks{statusFn: func(pairing.Fingerprint) PeerLinkStatus {
		mu.Lock()
		defer mu.Unlock()
		reads++
		if reads == 1 {
			return PeerLinkStatus{Phase: LinkBackoff}
		}
		return PeerLinkStatus{Phase: LinkEstablished}
	}}
	p := &fakePairing{connectFn: connectFunc(peer, "hostA", nil)}
	tb := newTestBroker(t, withPeers(p, links))
	base := tb.clock.createdTimers()
	basePending := tb.clock.pendingTimers()

	type result struct {
		resp *localpb.ConnectResponse
		err  error
	}
	done := make(chan result, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
		defer cancel()
		resp, err := tb.client.Connect(ctx, &localpb.ConnectRequest{Address: "hostA(192.0.2.10:17443)", Key: "K"})
		done <- result{resp: resp, err: err}
	}()

	waitForTimers(t, tb.clock, base+2)
	tb.clock.Advance(10 * time.Second)

	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("Connect: %v", r.err)
		}
		if got := r.resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED {
			t.Fatalf("LinkOutcome = %v, want ESTABLISHED", got)
		}
		if got := r.resp.GetLinkPath(); got != localpb.LinkPath_LINK_PATH_DIRECT {
			t.Fatalf("LinkPath = %v, want DIRECT", got)
		}
	case <-time.After(eventTimeout):
		t.Fatal("Connect did not return after the link came up")
	}
	if got := tb.clock.pendingTimers(); got != basePending {
		t.Fatalf("pending timers = %d, want %d after the wait", got, basePending)
	}
}

// TestConnectLinkWaitEndsWhenEstablished checks that a poll seeing the link
// established ends the wait at once instead of waiting for the limit.
func TestConnectLinkWaitEndsWhenEstablished(t *testing.T) {
	peer := connectSuccessPeer()
	var mu sync.Mutex
	reads := 0
	links := &fakePeerLinks{statusFn: func(pairing.Fingerprint) PeerLinkStatus {
		mu.Lock()
		defer mu.Unlock()
		reads++
		if reads == 1 {
			return PeerLinkStatus{Phase: LinkBackoff}
		}
		return PeerLinkStatus{Phase: LinkEstablished}
	}}
	p := &fakePairing{connectFn: connectFunc(peer, "hostA", nil)}
	tb := newTestBroker(t, withPeers(p, links))
	baseCreated := tb.clock.createdTimers()
	basePending := tb.clock.pendingTimers()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startConnect(tb, ctx)

	waitForTimers(t, tb.clock, baseCreated+2)
	tb.clock.Advance(connectLinkPollInterval)
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("Connect: %v", r.err)
		}
		if got := r.resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED {
			t.Fatalf("LinkOutcome = %v, want ESTABLISHED", got)
		}
		if got := r.resp.GetLinkPath(); got != localpb.LinkPath_LINK_PATH_DIRECT {
			t.Fatalf("LinkPath = %v, want DIRECT", got)
		}
	case <-time.After(eventTimeout):
		t.Fatal("Connect did not return once a poll saw the link established")
	}
	if got := tb.clock.pendingTimers(); got != basePending {
		t.Fatalf("pending timers = %d, want %d after the wait", got, basePending)
	}
}

// TestConnectLinkNotEstablishedAtLimit checks that a link still trying when the
// limit passes is reported not established, with the relay text, and the
// committed pairing is not turned into an error.
func TestConnectLinkNotEstablishedAtLimit(t *testing.T) {
	peer := connectSuccessPeer()
	links := &fakePeerLinks{statusFn: func(pairing.Fingerprint) PeerLinkStatus {
		return PeerLinkStatus{
			Phase:        LinkBackoff,
			RelayFailure: RelayFailure{Reason: RelayFailureCannotJoin, Relay: "relay.example.net:17444"},
		}
	}}
	p := &fakePairing{connectFn: connectFunc(peer, "hostA", nil)}
	tb := newTestBroker(t, withPeers(p, links))
	base := tb.clock.createdTimers()
	basePending := tb.clock.pendingTimers()

	type result struct {
		resp *localpb.ConnectResponse
		err  error
	}
	done := make(chan result, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
		defer cancel()
		resp, err := tb.client.Connect(ctx, &localpb.ConnectRequest{Address: "hostA(192.0.2.10:17443)", Key: "K"})
		done <- result{resp: resp, err: err}
	}()

	waitForTimers(t, tb.clock, base+2)
	tb.clock.Advance(16 * time.Second)

	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("Connect: %v, want the committed pairing without an error", r.err)
		}
		if got := r.resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED {
			t.Fatalf("LinkOutcome = %v, want NOT_ESTABLISHED", got)
		}
		want := "relay relay.example.net:17444 cannot join the connection at this time"
		if got := r.resp.GetStatusDetail(); got != want {
			t.Fatalf("StatusDetail = %q, want %q", got, want)
		}
	case <-time.After(eventTimeout):
		t.Fatal("Connect did not return after the wait limit passed")
	}
	if got := tb.clock.pendingTimers(); got != basePending {
		t.Fatalf("pending timers = %d, want %d after the wait", got, basePending)
	}
}

// TestConnectLinkWaitEndsBeforeDeadline checks that the wait ends at the call's
// own deadline margin: at once with less than the margin left, and otherwise at
// the child context's deadline, without the fake clock advancing.
func TestConnectLinkWaitEndsBeforeDeadline(t *testing.T) {
	peer := connectSuccessPeer()
	cases := []struct {
		name         string
		timeout      time.Duration
		minWait      time.Duration
		maxWait      time.Duration
		wantNoTimers bool
	}{
		{name: "less than the margin left", timeout: 3 * time.Second, maxWait: 2 * time.Second, wantNoTimers: true},
		{name: "ends at the margin", timeout: 7 * time.Second, minWait: 1500 * time.Millisecond, maxWait: 3500 * time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			links := &fakePeerLinks{statusFn: func(pairing.Fingerprint) PeerLinkStatus {
				return PeerLinkStatus{Phase: LinkBackoff}
			}}
			p := &fakePairing{connectFn: connectFunc(peer, "hostA", nil)}
			tb := newTestBroker(t, withPeers(p, links))
			base := tb.clock.createdTimers()
			basePending := tb.clock.pendingTimers()

			ctx, cancel := context.WithTimeout(context.Background(), tc.timeout)
			defer cancel()
			start := time.Now()
			resp, err := tb.client.Connect(ctx, &localpb.ConnectRequest{Address: "hostA(192.0.2.10:17443)", Key: "K"})
			if err != nil {
				t.Fatalf("Connect: %v", err)
			}
			elapsed := time.Since(start)
			if got := resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED {
				t.Fatalf("LinkOutcome = %v, want NOT_ESTABLISHED", got)
			}
			if elapsed > tc.maxWait {
				t.Fatalf("Connect waited %v, want at most %v", elapsed, tc.maxWait)
			}
			if elapsed < tc.minWait {
				t.Fatalf("Connect waited %v, want at least %v", elapsed, tc.minWait)
			}
			if tc.wantNoTimers {
				if got := tb.clock.createdTimers(); got != base {
					t.Fatalf("timers created = %d, want none because the deadline is within the margin (%d)", got, base)
				}
			}
			if got := tb.clock.pendingTimers(); got != basePending {
				t.Fatalf("pending timers = %d, want %d after the wait", got, basePending)
			}
		})
	}
}

// TestConnectLinkWaitLimit pins the 15-second wait with a call that has no
// deadline, so only the limit can end the wait. The limit is written literally,
// not from connectLinkWaitLimit, so changing the constant breaks this test.
func TestConnectLinkWaitLimit(t *testing.T) {
	const waitLimit = 15 * time.Second
	peer := connectSuccessPeer()
	links := &fakePeerLinks{statusFn: fixedStatus(PeerLinkStatus{Phase: LinkBackoff})}
	p := &fakePairing{connectFn: connectFunc(peer, "hostA", nil)}
	tb := newTestBroker(t, withPeers(p, links))
	baseCreated := tb.clock.createdTimers()
	basePending := tb.clock.pendingTimers()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startConnect(tb, ctx)

	waitForTimers(t, tb.clock, baseCreated+2)
	tb.clock.Advance(waitLimit - time.Millisecond)
	select {
	case r := <-done:
		t.Fatalf("Connect returned before the 15-second limit: outcome %v, err %v", r.resp.GetLinkOutcome(), r.err)
	case <-time.After(200 * time.Millisecond):
	}

	tb.clock.Advance(2 * time.Millisecond)
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("Connect: %v", r.err)
		}
		if got := r.resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED {
			t.Fatalf("LinkOutcome = %v, want NOT_ESTABLISHED", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Connect did not return after the 15-second limit")
	}
	if got := tb.clock.pendingTimers(); got != basePending {
		t.Fatalf("pending timers = %d, want %d after the wait", got, basePending)
	}
}

// TestConnectLinkWaitNoDeadline checks that a call without a deadline registers
// its limit and poll timers on Deps.Clock and returns once the limit fires.
func TestConnectLinkWaitNoDeadline(t *testing.T) {
	peer := connectSuccessPeer()
	links := &fakePeerLinks{statusFn: fixedStatus(PeerLinkStatus{Phase: LinkBackoff})}
	p := &fakePairing{connectFn: connectFunc(peer, "hostA", nil)}
	tb := newTestBroker(t, withPeers(p, links))
	baseCreated := tb.clock.createdTimers()
	basePending := tb.clock.pendingTimers()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startConnect(tb, ctx)

	waitForTimers(t, tb.clock, baseCreated+2)
	tb.clock.Advance(16 * time.Second)
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("Connect: %v", r.err)
		}
		if got := r.resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED {
			t.Fatalf("LinkOutcome = %v, want NOT_ESTABLISHED", got)
		}
	case <-time.After(eventTimeout):
		t.Fatal("Connect did not return after the wait limit")
	}
	if got := tb.clock.pendingTimers(); got != basePending {
		t.Fatalf("pending timers = %d, want %d after the wait", got, basePending)
	}
}

// TestConnectLinkWaitCanceled checks that cancelling the call during the wait
// ends the handler at once instead of leaving it until the limit.
func TestConnectLinkWaitCanceled(t *testing.T) {
	peer := connectSuccessPeer()
	links := &fakePeerLinks{statusFn: fixedStatus(PeerLinkStatus{Phase: LinkBackoff})}
	p := &fakePairing{connectFn: connectFunc(peer, "hostA", nil)}
	opt, handlerDone := connectHandlerDone()
	tb := newTestBroker(t, withPeers(p, links), func(d *Deps) {
		d.ServerOptions = append(d.ServerOptions, opt)
	})
	baseCreated := tb.clock.createdTimers()
	basePending := tb.clock.pendingTimers()

	ctx, cancel := context.WithCancel(context.Background())
	done := startConnect(tb, ctx)

	waitForTimers(t, tb.clock, baseCreated+2)
	cancel()
	waitConnectHandlerDone(t, handlerDone)
	select {
	case r := <-done:
		if status.Code(r.err) != codes.Canceled {
			t.Fatalf("gRPC code = %v, want Canceled", status.Code(r.err))
		}
	case <-time.After(eventTimeout):
		t.Fatal("client Connect did not return after cancellation")
	}
	if got := tb.clock.pendingTimers(); got != basePending {
		t.Fatalf("pending timers = %d, want %d after cancellation", got, basePending)
	}
}

// TestConnectReportsRefusedAddressList checks that a refused advertised address
// list appears in status_detail whether the link is established or still coming
// up.
func TestConnectReportsRefusedAddressList(t *testing.T) {
	const refused = "the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted"

	t.Run("established", func(t *testing.T) {
		peer := connectSuccessPeer()
		peer.AddressListRefused = true
		links := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
			peer.Fingerprint: {Phase: LinkEstablished},
		}}
		p := &fakePairing{peers: []pairing.Peer{peer}, connectFn: connectFunc(peer, "hostA", nil)}
		tb := newTestBroker(t, withPeers(p, links))

		resp, err := callTestConnect(t, tb, &localpb.ConnectRequest{Address: "hostA(192.0.2.10:17443)", Key: "K"})
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		if got := resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED {
			t.Fatalf("LinkOutcome = %v, want ESTABLISHED", got)
		}
		if got := resp.GetStatusDetail(); !strings.Contains(got, refused) {
			t.Fatalf("StatusDetail = %q, want it to contain %q", got, refused)
		}
	})

	t.Run("not established", func(t *testing.T) {
		peer := connectSuccessPeer()
		peer.AddressListRefused = true
		links := &fakePeerLinks{statusFn: fixedStatus(PeerLinkStatus{Phase: LinkBackoff})}
		p := &fakePairing{peers: []pairing.Peer{peer}, connectFn: connectFunc(peer, "hostA", nil)}
		tb := newTestBroker(t, withPeers(p, links))
		baseCreated := tb.clock.createdTimers()
		basePending := tb.clock.pendingTimers()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := startConnect(tb, ctx)
		waitForTimers(t, tb.clock, baseCreated+2)
		tb.clock.Advance(16 * time.Second)
		select {
		case r := <-done:
			if r.err != nil {
				t.Fatalf("Connect: %v", r.err)
			}
			if got := r.resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED {
				t.Fatalf("LinkOutcome = %v, want NOT_ESTABLISHED", got)
			}
			if got := r.resp.GetStatusDetail(); !strings.Contains(got, refused) {
				t.Fatalf("StatusDetail = %q, want it to contain %q", got, refused)
			}
		case <-time.After(eventTimeout):
			t.Fatal("Connect did not return after the wait limit")
		}
		if got := tb.clock.pendingTimers(); got != basePending {
			t.Fatalf("pending timers = %d, want %d after the wait", got, basePending)
		}
	})
}

// TestConnectClassifiesLinkAtLimit checks that a link still dialing, handshaking
// or limited by the peer's inbound frames is reported not established at the
// limit, with the ListBrokers detail.
func TestConnectClassifiesLinkAtLimit(t *testing.T) {
	const inboundLimit = "the peer sent more state frames than this Broker's inbound limit allows on one connection; the link was closed and will reconnect after a backoff; check the audit log for the link_down record"
	cases := []struct {
		name       string
		status     PeerLinkStatus
		wantDetail string
	}{
		{name: "inbound limit", status: PeerLinkStatus{Phase: LinkBackoff, Failure: FailureInboundLimit}, wantDetail: inboundLimit},
		{name: "dialing", status: PeerLinkStatus{Phase: LinkDialing}},
		{name: "handshaking", status: PeerLinkStatus{Phase: LinkHandshaking}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			peer := connectSuccessPeer()
			links := &fakePeerLinks{statusFn: fixedStatus(tc.status)}
			p := &fakePairing{connectFn: connectFunc(peer, "hostA", nil)}
			tb := newTestBroker(t, withPeers(p, links))
			baseCreated := tb.clock.createdTimers()
			basePending := tb.clock.pendingTimers()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := startConnect(tb, ctx)
			waitForTimers(t, tb.clock, baseCreated+2)
			tb.clock.Advance(16 * time.Second)
			select {
			case r := <-done:
				if r.err != nil {
					t.Fatalf("Connect: %v", r.err)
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
				t.Fatal("Connect did not return after the wait limit")
			}
			if got := tb.clock.pendingTimers(); got != basePending {
				t.Fatalf("pending timers = %d, want %d after the wait", got, basePending)
			}
		})
	}
}

// TestConnectLinkRecordRemovedWhileWaiting checks that a link record that
// disappears during the wait gives FAILED with the no-record detail at once.
func TestConnectLinkRecordRemovedWhileWaiting(t *testing.T) {
	peer := connectSuccessPeer()
	var mu sync.Mutex
	reads := 0
	links := &fakePeerLinks{statusFn: func(pairing.Fingerprint) PeerLinkStatus {
		mu.Lock()
		defer mu.Unlock()
		reads++
		if reads == 1 {
			return PeerLinkStatus{Phase: LinkBackoff}
		}
		return PeerLinkStatus{}
	}}
	p := &fakePairing{connectFn: connectFunc(peer, "hostA", nil)}
	tb := newTestBroker(t, withPeers(p, links))
	baseCreated := tb.clock.createdTimers()
	basePending := tb.clock.pendingTimers()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startConnect(tb, ctx)
	waitForTimers(t, tb.clock, baseCreated+2)
	tb.clock.Advance(time.Second)
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("Connect: %v, want the committed pairing without an error", r.err)
		}
		if got := r.resp.GetLinkOutcome(); got != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED {
			t.Fatalf("LinkOutcome = %v, want FAILED", got)
		}
		if got := r.resp.GetStatusDetail(); got != noLinkRecordDetail {
			t.Fatalf("StatusDetail = %q, want %q", got, noLinkRecordDetail)
		}
	case <-time.After(eventTimeout):
		t.Fatal("Connect did not return after the link record disappeared")
	}
	if got := tb.clock.pendingTimers(); got != basePending {
		t.Fatalf("pending timers = %d, want %d after the wait", got, basePending)
	}
}

// TestConnectAddressWithoutHostHasEmptyShownHost checks that an address without
// a host yields an empty shown host.
func TestConnectAddressWithoutHostHasEmptyShownHost(t *testing.T) {
	p := &fakePairing{connectFn: connectFunc(connectSuccessPeer(), "", nil)}
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

	resp, err := callTestConnect(t, tb, &localpb.ConnectRequest{Address: "192.0.2.10:17443", Key: "K"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if resp.GetShownHost() != "" {
		t.Fatalf("ShownHost = %q, want empty", resp.GetShownHost())
	}
}

// TestConnectRejectedCarriesReason checks that a refusal reason reaches the
// caller and the audit record, and the key never reaches the log.
func TestConnectRejectedCarriesReason(t *testing.T) {
	const detailText = "the pairing key is invalid, expired or already used"
	const address = "198.51.100.4:17443"
	const key = "K7QF-2M9X-HT4C-PWZ3"
	p := &fakePairing{connectFn: connectFunc(pairing.Peer{}, "",
		&pairing.PairingError{Reason: pairing.ReasonKeyInvalid, Detail: detailText})}
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

	_, err := callTestConnect(t, tb, &localpb.ConnectRequest{Address: address, Key: key})
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_PAIRING_REJECTED)
	if detail.GetMessage() != detailText {
		t.Fatalf("message = %q, want %q", detail.GetMessage(), detailText)
	}

	failed := auditsOf(tb.cfg, config.EventPairingFailed)
	if len(failed) != 1 {
		t.Fatalf("pairing_failed records = %d, want 1", len(failed))
	}
	if want := "key invalid; address " + address; failed[0].Detail != want {
		t.Fatalf("Detail = %q, want %q", failed[0].Detail, want)
	}
	if strings.Contains(tb.logs.String(), key) {
		t.Fatalf("runtime log carries the pairing key: %s", tb.logs.String())
	}
}

// TestConnectCardMismatch checks that a card mismatch returns pairing_rejected
// with the detail as the description and one card mismatch audit record.
func TestConnectCardMismatch(t *testing.T) {
	const detailText = "the Broker at pub.example:443 presented fingerprint abc, which matches no card this Broker holds for that address"
	const address = "pub.example:443"
	presented := fp(3)
	p := &fakePairing{connectFn: connectFunc(pairing.Peer{}, "",
		&pairing.PairingError{
			Reason:    pairing.ReasonCardMismatch,
			Detail:    detailText,
			Presented: presented,
			Cards:     []pairing.CardRef{{Fingerprint: fp(9), Alias: "hostA"}},
		})}
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

	_, err := callTestConnect(t, tb, &localpb.ConnectRequest{Address: address, Key: "K"})
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_PAIRING_REJECTED)
	if detail.GetMessage() != detailText {
		t.Fatalf("message = %q, want the detail %q", detail.GetMessage(), detailText)
	}

	failed := auditsOf(tb.cfg, config.EventPairingFailed)
	if len(failed) != 1 {
		t.Fatalf("pairing_failed records = %d, want 1", len(failed))
	}
	if want := "card mismatch; address " + address; failed[0].Detail != want {
		t.Fatalf("Detail = %q, want %q", failed[0].Detail, want)
	}
}

// TestConnectUnreachable checks that an unreachable peer returns peer_unreachable
// and one pairing_failed record.
func TestConnectUnreachable(t *testing.T) {
	p := &fakePairing{connectFn: connectFunc(pairing.Peer{}, "", pairing.ErrPeerUnreachable)}
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

	_, err := callTestConnect(t, tb, &localpb.ConnectRequest{Address: "198.51.100.4:17443", Key: "K"})
	wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE)

	failed := auditsOf(tb.cfg, config.EventPairingFailed)
	if len(failed) != 1 {
		t.Fatalf("pairing_failed records = %d, want 1", len(failed))
	}
	if !strings.HasPrefix(failed[0].Detail, "peer unreachable") {
		t.Fatalf("Detail = %q, want a peer unreachable prefix", failed[0].Detail)
	}
}

// TestConnectRelayFailure checks that a pairing through a relay that fails at
// the relay returns relay_failed with the reason and one pairing_failed record.
func TestConnectRelayFailure(t *testing.T) {
	const address = "relay://relay.example:17444/abcdef"
	relayErr := &relayclient.Error{Reason: relayclient.KeyRejected, Name: "lab", Relay: "relay.example:17444"}
	p := &fakePairing{connectFn: connectFunc(pairing.Peer{}, "",
		fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable, relayErr))}
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

	_, err := callTestConnect(t, tb, &localpb.ConnectRequest{Address: address, Key: "K"})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("gRPC code = %v, want Unavailable", status.Code(err))
	}
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_RELAY_FAILED)
	if detail.GetRelayReason() != localpb.RelayFailureReason_RELAY_FAILURE_REASON_KEY_REJECTED {
		t.Errorf("relay reason = %v, want key_rejected", detail.GetRelayReason())
	}
	if detail.GetMessage() != relayErr.Error() {
		t.Errorf("message = %q, want %q", detail.GetMessage(), relayErr.Error())
	}

	failed := auditsOf(tb.cfg, config.EventPairingFailed)
	if len(failed) != 1 {
		t.Fatalf("pairing_failed records = %d, want 1", len(failed))
	}
	if want := "relay failed: key_rejected; address " + address; failed[0].Detail != want {
		t.Fatalf("Detail = %q, want %q", failed[0].Detail, want)
	}

	var failedLogs []map[string]any
	for _, rec := range tb.logLines(t) {
		if rec["event"] == EvPairingFailed {
			failedLogs = append(failedLogs, rec)
		}
	}
	if len(failedLogs) != 1 {
		t.Fatalf("pairing_failed log lines = %d, want 1", len(failedLogs))
	}
	if got := failedLogs[0]["code"]; got != "relay_failed" {
		t.Fatalf("pairing_failed log code = %v, want relay_failed", got)
	}
}

// TestConnectRelayWrongEndpoint checks that an endpoint mismatch behind a relay
// returns wrong_endpoint and one pairing_failed record.
func TestConnectRelayWrongEndpoint(t *testing.T) {
	const address = "relay://relay.example:17444/abcdef"
	p := &fakePairing{connectFn: connectFunc(pairing.Peer{}, "",
		&pairing.EndpointMismatchError{Presented: fp(0x5a), Relay: "relay.example:17444"})}
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

	_, err := callTestConnect(t, tb, &localpb.ConnectRequest{Address: address, Key: "K"})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("gRPC code = %v, want Unavailable", status.Code(err))
	}
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_RELAY_FAILED)
	if detail.GetRelayReason() != localpb.RelayFailureReason_RELAY_FAILURE_REASON_WRONG_ENDPOINT {
		t.Errorf("relay reason = %v, want wrong_endpoint", detail.GetRelayReason())
	}

	failed := auditsOf(tb.cfg, config.EventPairingFailed)
	if len(failed) != 1 {
		t.Fatalf("pairing_failed records = %d, want 1", len(failed))
	}
	if want := "relay failed: wrong_endpoint; address " + address; failed[0].Detail != want {
		t.Fatalf("Detail = %q, want %q", failed[0].Detail, want)
	}
}

// TestConnectRelayStoppedNoAudit checks that a stopped relay returns its reason
// and writes no pairing_failed record.
func TestConnectRelayStoppedNoAudit(t *testing.T) {
	relayErr := &relayclient.Error{
		Stopped: relayclient.StoppedKeyRejected,
		Name:    "lab",
		Relay:   "relay.example:17444",
	}
	p := &fakePairing{connectFn: connectFunc(pairing.Peer{}, "",
		fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable, relayErr))}
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

	_, err := callTestConnect(t, tb, &localpb.ConnectRequest{Address: "relay://relay.example:17444/abcdef", Key: "K"})
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_RELAY_FAILED)
	if detail.GetRelayReason() != localpb.RelayFailureReason_RELAY_FAILURE_REASON_KEY_REJECTED {
		t.Errorf("relay reason = %v, want key_rejected", detail.GetRelayReason())
	}
	if events := connectAuditEvents(tb); len(events) != 0 {
		t.Fatalf("audit events = %v, want none", events)
	}
}

// TestConnectInvalidAddressNotAudited checks that an invalid address returns
// invalid_argument with no audit record or link call.
func TestConnectInvalidAddressNotAudited(t *testing.T) {
	p := &fakePairing{connectFn: connectFunc(pairing.Peer{}, "", pairing.ErrInvalidAddress)}
	links := &fakePeerLinks{}
	tb := newTestBroker(t, withPeers(p, links))

	_, err := callTestConnect(t, tb, &localpb.ConnectRequest{Address: "nonsense", Key: "K"})
	wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)

	if events := connectAuditEvents(tb); len(events) != 0 {
		t.Fatalf("audit events = %v, want none", events)
	}
	if got := connectLinkCalls(links); len(got) != 0 {
		t.Fatalf("link calls = %q, want none", got)
	}
}

// TestConnectBadAgentHasNoSideEffect checks that an unknown agent id returns
// not_registered before pairing is called.
func TestConnectBadAgentHasNoSideEffect(t *testing.T) {
	p := &fakePairing{connectFn: connectFunc(connectSuccessPeer(), "", nil)}
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

	_, err := callTestConnect(t, tb, &localpb.ConnectRequest{
		Address: "198.51.100.4:17443",
		Key:     "K",
		AgentId: "nope",
	})
	wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)

	if got := connectPairingCalls(p); len(got) != 0 {
		t.Fatalf("pairing calls = %q, want none", got)
	}
	if events := connectAuditEvents(tb); len(events) != 0 {
		t.Fatalf("audit events = %v, want none", events)
	}
}

// TestConnectSucceededAudited checks that a successful Connect writes one
// pairing_succeeded record naming the agent, without the pairing key.
func TestConnectSucceededAudited(t *testing.T) {
	const key = "K7QF-2M9X-HT4C-PWZ3"
	p := &fakePairing{connectFn: connectFunc(connectSuccessPeer(), "hostA", nil)}
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))
	id, _, uniqueAddress := auditRegister(t, tb, "api-worker")

	_, err := callTestConnect(t, tb, &localpb.ConnectRequest{
		Address: "hostA(192.0.2.10:17443)",
		Key:     key,
		AgentId: id,
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}

	succeeded := auditsOf(tb.cfg, config.EventPairingSucceeded)
	if len(succeeded) != 1 {
		t.Fatalf("pairing_succeeded records = %d, want 1", len(succeeded))
	}
	e := succeeded[0]
	if e.Peer == nil {
		t.Fatal("Peer = nil, want the peer reference")
	}
	if e.Peer.Fingerprint != fp(7) {
		t.Fatalf("Peer.Fingerprint = %x, want %x", e.Peer.Fingerprint, fp(7))
	}
	if e.Peer.Alias != "hostA" {
		t.Fatalf("Peer.Alias = %q, want the peer's own alias %q", e.Peer.Alias, "hostA")
	}
	if e.Actor != uniqueAddress {
		t.Fatalf("Actor = %q, want the registered unique address %q", e.Actor, uniqueAddress)
	}
	if want := usernameFor(uint32(os.Geteuid())); e.Account != want {
		t.Fatalf("Account = %q, want %q", e.Account, want)
	}

	if events := connectAuditEvents(tb); strings.Contains(fmt.Sprintf("%+v", events), key) {
		t.Fatalf("audit events carry the pairing key: %+v", events)
	}
	if strings.Contains(tb.logs.String(), key) {
		t.Fatalf("runtime log carries the pairing key: %s", tb.logs.String())
	}
}

// TestConnectCanceled checks that a canceled request returns Canceled and writes
// no audit record.
func TestConnectCanceled(t *testing.T) {
	p := &fakePairing{connectFn: connectFunc(pairing.Peer{}, "", context.Canceled)}
	opt, handlerDone := connectHandlerDone()
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}), func(d *Deps) {
		d.ServerOptions = append(d.ServerOptions, opt)
	})

	_, err := callTestConnect(t, tb, &localpb.ConnectRequest{Address: "198.51.100.4:17443", Key: "K"})
	if status.Code(err) != codes.Canceled {
		t.Fatalf("gRPC code = %v, want Canceled", status.Code(err))
	}
	waitConnectHandlerDone(t, handlerDone)
	if events := connectAuditEvents(tb); len(events) != 0 {
		t.Fatalf("audit events = %v, want none", events)
	}
}

// TestConnectCancellationReachesPairing checks that a canceled request context
// reaches pairing instead of dialing on a detached context.
func TestConnectCancellationReachesPairing(t *testing.T) {
	started := make(chan struct{})
	returned := make(chan struct{})
	p := &fakePairing{connectFn: func(ctx context.Context, _, _ string) (pairing.Peer, string, error) {
		close(started)
		<-ctx.Done()
		close(returned)
		return pairing.Peer{}, "", ctx.Err()
	}}
	opt, handlerDone := connectHandlerDone()
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}), func(d *Deps) {
		d.ServerOptions = append(d.ServerOptions, opt)
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errc := make(chan error, 1)
	go func() {
		_, err := tb.client.Connect(ctx, &localpb.ConnectRequest{Address: "198.51.100.4:17443", Key: "K"})
		errc <- err
	}()

	select {
	case <-started:
	case <-time.After(eventTimeout):
		t.Fatal("Connect did not reach pairing in time")
	}
	cancel()

	select {
	case <-returned:
	case <-time.After(eventTimeout):
		t.Fatal("pairing Connect did not return after cancellation; the handler did not pass the request context")
	}
	select {
	case err := <-errc:
		if status.Code(err) != codes.Canceled {
			t.Fatalf("gRPC code = %v, want Canceled", status.Code(err))
		}
	case <-time.After(eventTimeout):
		t.Fatal("client Connect did not return after cancellation")
	}
	waitConnectHandlerDone(t, handlerDone)
	if events := connectAuditEvents(tb); len(events) != 0 {
		t.Fatalf("audit events = %v, want none", events)
	}
}

// TestConnectRecordsReachability checks that a successful Connect commits the
// peer to the reachability tracker.
func TestConnectRecordsReachability(t *testing.T) {
	p := &fakePairing{connectFn: connectFunc(connectSuccessPeer(), "hostA", nil)}
	r := newFakeReachabilityOps()
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}), func(d *Deps) { d.Reachability = r })

	if _, err := callTestConnect(t, tb, &localpb.ConnectRequest{Address: "hostA(192.0.2.10:17443)", Key: "K"}); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	commits := r.Commits()
	if len(commits) != 1 {
		t.Fatalf("commits = %v, want one", commits)
	}
	if commits[0].Fingerprint != fp(7) || commits[0].Alias != "hostA" {
		t.Fatalf("committed peer = %+v, want %v alias hostA", commits[0], fp(7))
	}
}

// TestConnectFailureDoesNotRecordReachability checks that a failed Connect
// commits nothing.
func TestConnectFailureDoesNotRecordReachability(t *testing.T) {
	p := &fakePairing{connectFn: connectFunc(pairing.Peer{}, "", pairing.ErrPeerUnreachable)}
	r := newFakeReachabilityOps()
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}), func(d *Deps) { d.Reachability = r })

	if _, err := callTestConnect(t, tb, &localpb.ConnectRequest{Address: "198.51.100.4:17443", Key: "K"}); err == nil {
		t.Fatal("Connect succeeded, want an error")
	}
	if commits := r.Commits(); len(commits) != 0 {
		t.Fatalf("commits = %v, want none", commits)
	}
}

// TestConnectStatusDetailMatchesListBrokers checks that the status detail of a
// Connect reply that did not establish the link is the text ListBrokers gives
// the peer at that moment, composed from the reachability record.
func TestConnectStatusDetailMatchesListBrokers(t *testing.T) {
	peer := connectSuccessPeer()
	since := time.Date(2026, 1, 1, 0, 0, 30, 0, time.UTC)
	const reason = "the connection was lost"
	links := &fakePeerLinks{statusFn: func(pairing.Fingerprint) PeerLinkStatus {
		return PeerLinkStatus{Phase: LinkBackoff}
	}}
	p := &fakePairing{
		peers:     []pairing.Peer{peer},
		connectFn: connectFunc(peer, "hostA", nil),
	}
	reach := newFakeReachabilityOps()
	reach.records[peer.Fingerprint] = Reachability{State: ReachReconnecting, Since: since, Reason: reason}
	tb := newTestBroker(t, withPeers(p, links), func(d *Deps) { d.Reachability = reach })
	base := tb.clock.createdTimers()

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	done := startConnect(tb, ctx)

	waitForTimers(t, tb.clock, base+2)
	tb.clock.Advance(16 * time.Second)

	var r connectResult
	select {
	case r = <-done:
	case <-time.After(eventTimeout):
		t.Fatal("Connect did not return after the wait limit passed")
	}
	if r.err != nil {
		t.Fatalf("Connect: %v", r.err)
	}
	if got := r.resp.GetStatusDetail(); got != reason {
		t.Fatalf("Connect status_detail = %q, want %q", got, reason)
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
		t.Fatalf("ListBrokers status_detail = %q, want the Connect reply's %q", got, want)
	}
	if got := listed.GetReachability(); got != localpb.PeerReachability_PEER_REACHABILITY_RECONNECTING {
		t.Fatalf("ListBrokers reachability = %v, want RECONNECTING", got)
	}
	if got := listed.GetReachabilitySince(); got == nil || !got.AsTime().Equal(since) {
		t.Fatalf("ListBrokers reachability_since = %v, want %v", got, since)
	}
}

// TestConnectWithoutPairing checks that Connect returns internal when no pairing
// is wired in.
func TestConnectWithoutPairing(t *testing.T) {
	tb := newTestBroker(t, func(d *Deps) { d.PeerLinks = &fakePeerLinks{} })

	_, err := callTestConnect(t, tb, &localpb.ConnectRequest{Address: "198.51.100.4:17443", Key: "K"})
	wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INTERNAL)
}

// TestConnectWithoutPeerLinks checks that Connect returns internal and does not
// call pairing when the link is missing.
func TestConnectWithoutPeerLinks(t *testing.T) {
	p := &fakePairing{}
	tb := newTestBroker(t, func(d *Deps) { d.Pairing = p })

	_, err := callTestConnect(t, tb, &localpb.ConnectRequest{Address: "198.51.100.4:17443", Key: "K"})
	wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INTERNAL)
	if got := connectPairingCalls(p); len(got) != 0 {
		t.Fatalf("pairing calls = %q, want none when the link is missing", got)
	}
}

// TestConnectStatusDetailCarriesRelayWait checks that the Connect reply's
// status_detail carries the wait text composed with Deps.Clock.
func TestConnectStatusDetailCarriesRelayWait(t *testing.T) {
	const relay = "relay.example.net:17444"
	until := brokerClockStart.Add(time.Hour)
	st := PeerLinkStatus{
		Phase: LinkBackoff,
		RelayFailure: RelayFailure{
			Reason: RelayFailureUserLimit, Relay: relay,
			Limit: "relayed connections", LimitValue: 32, DialWaitUntil: until,
		},
	}
	links := &fakePeerLinks{statusFn: fixedStatus(st)}
	p := &fakePairing{connectFn: connectFunc(connectSuccessPeer(), "hostA", nil)}
	tb := newTestBroker(t, withPeers(p, links))
	baseCreated := tb.clock.createdTimers()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startConnect(tb, ctx)

	waitForTimers(t, tb.clock, baseCreated+2)
	tb.clock.Advance(16 * time.Second)
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("Connect: %v", r.err)
		}
		if !strings.Contains(r.resp.GetStatusDetail(), waitText(until)) {
			t.Fatalf("status_detail = %q, want it to contain %q", r.resp.GetStatusDetail(), waitText(until))
		}
	case <-time.After(eventTimeout):
		t.Fatal("Connect did not return")
	}
}
