package broker

import (
	"context"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/deliverpb"
	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
)

// reachSendFixture sends from one Broker to one peer with the reachability and
// roster fakes in place.
type reachSendFixture struct {
	t        *testing.T
	net      *fakeNet
	self     peerID
	peer     peerID
	d        *delivery
	topics   *deliveryTopics
	peers    *deliveryPeers
	settings *fakeSettings
	reach    *fakeReachability
	roster   *fakeRoster
	caller   agentView
	clock    *fakeClock
}

func newReachSendFixture(t *testing.T, role pairing.Role, timeout time.Duration) *reachSendFixture {
	t.Helper()
	net := newFakeNet(t)
	self, peer := fakenetPeer(10), fakenetPeer(20)
	topics := &deliveryTopics{
		local:  make(map[string][]string),
		remote: make(map[peerID][]deliveryRemoteEntry),
	}
	peers := &deliveryPeers{
		aliases:   map[string]peerID{"hostB": peer},
		roles:     map[peerID]pairing.Role{peer: role},
		effective: map[peerID]string{peer: "hostB"},
		self:      self,
		selfAlias: "hostA",
	}
	settings := newFakeSettings(sendSettings{
		RequestTimeout: timeout,
		InboxBackoff:   time.Millisecond,
		InboxTimeout:   time.Second,
		DedupeWindow:   time.Minute,
		InboxRetries:   2,
	}, "hostA")
	reach := newFakeReachability()
	roster := newFakeRoster()
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	d := newDelivery(deliveryDeps{
		Topics:       topics,
		Peers:        peers,
		Link:         net.end(self),
		Settings:     settings,
		Reachability: reach,
		Roster:       roster,
		WaiterClock:  clock,
	})
	caller := agentView{ID: "1a2b3c" + strings.Repeat("0", 58), Name: "api-worker", Ref: "1a2b3c"}
	topics.local[caller.ID] = []string{"t1"}
	return &reachSendFixture{
		t:        t,
		net:      net,
		self:     self,
		peer:     peer,
		d:        d,
		topics:   topics,
		peers:    peers,
		settings: settings,
		reach:    reach,
		roster:   roster,
		caller:   caller,
		clock:    clock,
	}
}

func (f *reachSendFixture) member(m remoteMember, shared ...string) {
	f.topics.remote[f.peer] = append(f.topics.remote[f.peer], deliveryRemoteEntry{
		Member: m,
		Topics: shared,
	})
}

func (f *reachSendFixture) handle(fn func(context.Context, peerID, link.Frame) link.Frame) {
	f.net.end(f.peer).HandleRequest(link.FrameKind(deliverpb.KindDeliver), fn)
}

func (f *reachSendFixture) send() error {
	return f.d.Send(context.Background(), f.caller, "frontend@hostB", "hello")
}

func reachSendSince() time.Time {
	return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
}

func reachSendUnreachable(reason string, refused bool) Reachability {
	return Reachability{State: ReachUnreachable, Since: reachSendSince(), Reason: reason, Refused: refused}
}

func requireReachSendError(t *testing.T, err error) *Error {
	t.Helper()
	if err == nil {
		t.Fatal("Send = nil, want an error")
	}
	return requireSendPeerError(t, err)
}

// TestReachSendUnreachableReturnsAtOnce checks that an unreachable record
// answers at once with the description, suffix and redial the clauses specify.
func TestReachSendUnreachableReturnsAtOnce(t *testing.T) {
	const unreachable = "none of its addresses could be reached"
	tests := []struct {
		name       string
		role       pairing.Role
		reason     string
		refused    bool
		wantSuffix string
		wantKicks  int
	}{
		{"dialer", pairing.RoleDialer, unreachable, false, "; this Broker keeps trying to reconnect", 1},
		{"acceptor", pairing.RoleAcceptor, unreachable, false, "; this Broker is waiting for it to connect", 0},
		{"refusal", pairing.RoleDialer, reachNotAPeerText, true, "", 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newReachSendFixture(t, tc.role, 2*time.Second)
			f.reach.Set(f.peer, reachSendUnreachable(tc.reason, tc.refused))

			start := time.Now()
			err := f.send()
			elapsed := time.Since(start)

			e := requireReachSendError(t, err)
			if e.Code != localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE {
				t.Fatalf("Code = %v, want PEER_UNREACHABLE", e.Code)
			}
			want := "Not sent: Broker hostB has been unreachable since " +
				reachSendSince().Format(time.RFC3339) + "; latest reason: " + tc.reason + tc.wantSuffix
			if e.Message != want {
				t.Fatalf("Message = %q, want %q", e.Message, want)
			}
			if len(e.Origin) != 0 {
				t.Fatalf("Origin = %x, want empty for a local error", e.Origin)
			}
			if elapsed > 500*time.Millisecond {
				t.Fatalf("elapsed = %v, want the send to return at once", elapsed)
			}
			if got := f.reach.Kicks(); len(got) != tc.wantKicks {
				t.Fatalf("redial prompts = %d, want %d", len(got), tc.wantKicks)
			}
			if got := f.clock.createdTimers(); got != 0 {
				t.Fatalf("timers = %d, want none: an unreachable record is not waited for", got)
			}
			if n := len(f.net.requests(f.self, f.peer)); n != 0 {
				t.Fatalf("requests = %d, want 0", n)
			}
		})
	}
}

// TestReachSendRedialPromptRateLimited checks that a real tracker prompts the
// dialer once per link.reconnect_min and never for an acceptor.
func TestReachSendRedialPromptRateLimited(t *testing.T) {
	f := newReachSendFixture(t, pairing.RoleDialer, 2*time.Second)
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	events := newFakeLinkEvents()
	tr := newReachabilityTracker(reachabilityOptions{
		Pairing:      &fakePairing{peers: []pairing.Peer{{Fingerprint: f.peer, Alias: "hostB", Role: pairing.RoleDialer}}},
		Link:         events,
		Clock:        clock,
		Grace:        func() time.Duration { return testReconnectGrace },
		ReconnectMin: func() time.Duration { return testReconnectMin },
	})
	f.d.deps.Reachability = tr

	_ = f.send()
	_ = f.send()
	if got := len(events.Kicks()); got != 1 {
		t.Fatalf("kicks after two sends = %d, want 1 within one reconnect_min", got)
	}
	clock.Advance(testReconnectMin)
	_ = f.send()
	if got := len(events.Kicks()); got != 2 {
		t.Fatalf("kicks after reconnect_min = %d, want 2", got)
	}

	acceptor := newReachSendFixture(t, pairing.RoleAcceptor, 2*time.Second)
	acceptorEvents := newFakeLinkEvents()
	acceptor.d.deps.Reachability = newReachabilityTracker(reachabilityOptions{
		Pairing:      &fakePairing{peers: []pairing.Peer{{Fingerprint: acceptor.peer, Alias: "hostB", Role: pairing.RoleAcceptor}}},
		Link:         acceptorEvents,
		Clock:        newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
		Grace:        func() time.Duration { return testReconnectGrace },
		ReconnectMin: func() time.Duration { return testReconnectMin },
	})
	_ = acceptor.send()
	if got := len(acceptorEvents.Kicks()); got != 0 {
		t.Fatalf("acceptor kicks = %d, want 0", got)
	}
}

// TestReachSendReconnectingLinkReturns checks that a send to a reconnecting peer
// is delivered once the link comes up and never prompts a redial itself.
func TestReachSendReconnectingLinkReturns(t *testing.T) {
	f := newReachSendFixture(t, pairing.RoleDialer, 2*time.Second)
	f.reach.Set(f.peer, Reachability{State: ReachReconnecting, Since: reachSendSince(), Reason: reachConnectionLostText})
	f.member(remoteMember{Name: "frontend", Ref: "abc123"}, "t1")
	f.handle(deliveredAnswer(t, nil))

	done := make(chan error, 1)
	go func() { done <- f.send() }()
	waitForRegistrations(t, f.d.waiter, f.peer, 1)
	f.net.setUp(f.self, f.peer, true)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Send = %v, want nil once the link returns", err)
		}
	case <-time.After(eventTimeout):
		t.Fatal("Send did not finish once the link returned")
	}
	if got := f.reach.Kicks(); len(got) != 0 {
		t.Fatalf("redial prompts = %d, want 0: the send does not prompt a redial", len(got))
	}
	if got := f.net.kicks(f.self, f.peer); got != 0 {
		t.Fatalf("link kicks = %d, want 0", got)
	}
}

// TestReachSendUnreachableWhileWaiting checks that a send waiting for the link
// returns at once when the record turns unreachable, with the unreachable text.
func TestReachSendUnreachableWhileWaiting(t *testing.T) {
	f := newReachSendFixture(t, pairing.RoleAcceptor, 2*time.Second)
	f.reach.Set(f.peer, Reachability{State: ReachReconnecting, Since: reachSendSince(), Reason: reachConnectionLostText})

	done := make(chan error, 1)
	go func() { done <- f.send() }()
	waitForRegistrations(t, f.d.waiter, f.peer, 1)

	f.reach.Set(f.peer, reachSendUnreachable("none of its addresses could be reached", false))
	f.reach.SignalUnreachable(f.peer)

	select {
	case err := <-done:
		e := requireReachSendError(t, err)
		want := "Not sent: Broker hostB has been unreachable since " + reachSendSince().Format(time.RFC3339) +
			"; latest reason: none of its addresses could be reached; this Broker is waiting for it to connect"
		if e.Message != want {
			t.Fatalf("Message = %q, want %q", e.Message, want)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Send did not return when the record turned unreachable")
	}
}

// TestReachSendBudgetNotWritten checks the two descriptions of a budget that
// ends before the request was ever written.
func TestReachSendBudgetNotWritten(t *testing.T) {
	tests := []struct {
		name  string
		state ReachState
		want  string
	}{
		{"reconnecting", ReachReconnecting, "Not sent: the link to Broker hostB is reconnecting and was not restored within 150ms; retry shortly"},
		{"connected", ReachConnected, "Not sent: the link to Broker hostB did not carry the request within 150ms; retry shortly"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newReachSendFixture(t, pairing.RoleAcceptor, 150*time.Millisecond)
			f.reach.Set(f.peer, Reachability{State: tc.state, Since: reachSendSince(), Reason: reachConnectionLostText})

			start := time.Now()
			err := f.send()
			elapsed := time.Since(start)

			e := requireReachSendError(t, err)
			if e.Code != localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE {
				t.Fatalf("Code = %v, want PEER_UNREACHABLE", e.Code)
			}
			if e.Message != tc.want {
				t.Fatalf("Message = %q, want %q", e.Message, tc.want)
			}
			if elapsed < 100*time.Millisecond || elapsed > time.Second {
				t.Fatalf("elapsed = %v, want about the 150ms budget", elapsed)
			}
		})
	}
}

// TestReachSendNoReplyAfterWrite checks that a written request whose budget ends
// without a reply is unknown with the no-reply description.
func TestReachSendNoReplyAfterWrite(t *testing.T) {
	f := newReachSendFixture(t, pairing.RoleAcceptor, 150*time.Millisecond)
	f.net.setUp(f.self, f.peer, true)
	f.reach.Set(f.peer, Reachability{State: ReachConnected})
	f.member(remoteMember{Name: "frontend", Ref: "abc123"}, "t1")
	f.handle(func(ctx context.Context, _ peerID, _ link.Frame) link.Frame {
		<-ctx.Done()
		return link.Frame{}
	})

	err := f.send()
	e := requireReachSendError(t, err)
	if e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		t.Fatalf("Code = %v, want DELIVERY_UNKNOWN", e.Code)
	}
	if !strings.HasPrefix(e.Message, "Delivery unknown: no reply from hostB within ") ||
		!strings.HasSuffix(e.Message, "; the message may have been delivered") {
		t.Fatalf("Message = %q, want the no-reply description", e.Message)
	}
	if strings.Contains(e.Message, "unreadable reply") {
		t.Fatalf("Message = %q, want no unreadable-reply text", e.Message)
	}
}

// TestReachSendUnreachableAfterWrite checks that a written request returns at
// once with the unknown result when the record turns unreachable.
func TestReachSendUnreachableAfterWrite(t *testing.T) {
	f := newReachSendFixture(t, pairing.RoleAcceptor, 2*time.Second)
	f.net.setUp(f.self, f.peer, true)
	f.reach.Set(f.peer, Reachability{State: ReachConnected})
	f.member(remoteMember{Name: "frontend", Ref: "abc123"}, "t1")
	written := make(chan struct{}, 1)
	f.handle(func(ctx context.Context, _ peerID, _ link.Frame) link.Frame {
		written <- struct{}{}
		<-ctx.Done()
		return link.Frame{}
	})

	done := make(chan error, 1)
	go func() { done <- f.send() }()
	select {
	case <-written:
	case <-time.After(eventTimeout):
		t.Fatal("the request was never written")
	}

	f.reach.Set(f.peer, reachSendUnreachable("none of its addresses could be reached", false))
	f.reach.SignalUnreachable(f.peer)

	select {
	case err := <-done:
		e := requireReachSendError(t, err)
		if e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
			t.Fatalf("Code = %v, want DELIVERY_UNKNOWN", e.Code)
		}
		if !strings.HasPrefix(e.Message, "Delivery unknown: no reply from hostB within ") {
			t.Fatalf("Message = %q, want the no-reply description", e.Message)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Send did not return when the record turned unreachable after the write")
	}
}

// gatedTopics withholds the remote members until the test opens the gate.
type gatedTopics struct {
	mu   sync.Mutex
	base *deliveryTopics
	open bool
}

func (g *gatedTopics) VisibleLocal(a, b string) bool { return g.base.VisibleLocal(a, b) }

func (g *gatedTopics) VisibleRemote(local string, peer peerID, name, ref string) bool {
	return g.base.VisibleRemote(local, peer, name, ref)
}

func (g *gatedTopics) RemoteMembers(peer peerID) []remoteMember {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.open {
		return nil
	}
	return g.base.RemoteMembers(peer)
}

func (g *gatedTopics) setOpen(open bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.open = open
}

// TestReachSendWaitsForRoster checks that an established link with no roster
// ready yet waits and then resolves against the arrived roster.
func TestReachSendWaitsForRoster(t *testing.T) {
	f := newReachSendFixture(t, pairing.RoleDialer, 2*time.Second)
	f.net.setUp(f.self, f.peer, true)
	f.reach.Set(f.peer, Reachability{State: ReachConnected})
	f.member(remoteMember{Name: "frontend", Ref: "abc123"}, "t1")
	gate := &gatedTopics{base: f.topics}
	f.d.deps.Topics = gate
	ready := f.roster.SetReady(f.peer)
	f.handle(deliveredAnswer(t, nil))

	go func() {
		time.Sleep(50 * time.Millisecond)
		gate.setOpen(true)
		close(ready)
	}()

	if err := f.send(); err != nil {
		t.Fatalf("Send = %v, want nil once the roster arrives", err)
	}
}

// TestReachSendRosterBudgetResolvesArrived checks that a budget ending while the
// roster has not arrived resolves against what has arrived instead of not_found.
func TestReachSendRosterBudgetResolvesArrived(t *testing.T) {
	f := newReachSendFixture(t, pairing.RoleDialer, 150*time.Millisecond)
	f.net.setUp(f.self, f.peer, true)
	f.reach.Set(f.peer, Reachability{State: ReachConnected})
	f.member(remoteMember{Name: "frontend", Ref: "abc123"}, "t1")
	gate := &gatedTopics{base: f.topics, open: true}
	f.d.deps.Topics = gate
	f.roster.SetReady(f.peer)
	f.handle(deliveredAnswer(t, nil))

	start := time.Now()
	err := f.send()
	elapsed := time.Since(start)

	// The budget ended while the roster was missing, so the send must resolve
	// against what has arrived and write the request: the outcome is delivered
	// or delivery_unknown, never not_found or a not-sent result.
	if err != nil {
		e := requireReachSendError(t, err)
		if e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
			t.Fatalf("Send = %q, want delivery_unknown after resolving against the arrived roster", e.Message)
		}
	}
	if elapsed < 100*time.Millisecond {
		t.Fatalf("elapsed = %v, want the send to wait for the roster within the budget", elapsed)
	}
}

// newReachBroker builds a Broker whose delivery sends to one peer with the given
// role and reachability fake.
func newReachBroker(t *testing.T, role pairing.Role, timeout time.Duration) (*testBroker, *fakeReachability, peerID) {
	t.Helper()
	peer := fp(20)
	reach := newFakeReachability()
	settings := newFakeSettings(sendSettings{
		RequestTimeout: timeout,
		InboxBackoff:   time.Millisecond,
		InboxTimeout:   time.Second,
		DedupeWindow:   time.Minute,
		InboxRetries:   2,
	}, "hostA")
	peers := &deliveryPeers{
		aliases:   map[string]peerID{"hostB": peer},
		roles:     map[peerID]pairing.Role{peer: role},
		effective: map[peerID]string{peer: "hostB"},
		self:      fp(90),
		selfAlias: "hostA",
	}
	tb := newTestBroker(t, func(deps *Deps) {
		deps.Pairing = &fakePairing{
			peers:       []pairing.Peer{{Fingerprint: peer, Alias: "hostB", Role: role}},
			fingerprint: fp(90),
		}
		deps.Delivery = newDelivery(deliveryDeps{
			Agents:       newFakeAgents(),
			Topics:       emptyDeliveryTopics(),
			Peers:        peers,
			Link:         newWaitLink(),
			Settings:     settings,
			Reachability: reach,
		})
	})
	return tb, reach, peer
}

func sendViaBroker(t *testing.T, tb *testBroker, ctx context.Context, callerID string) error {
	t.Helper()
	_, err := tb.client.Send(ctx, &localpb.SendRequest{
		AgentId:   callerID,
		ToAddress: "frontend@hostB",
		Message:   "hello",
	})
	return err
}

// TestReachSendCallDeadline checks that the send ends one second before an
// earlier call deadline and reports that budget.
func TestReachSendCallDeadline(t *testing.T) {
	tb, reach, peer := newReachBroker(t, pairing.RoleAcceptor, 5*time.Second)
	reach.Set(peer, Reachability{State: ReachReconnecting, Since: reachSendSince(), Reason: reachConnectionLostText})
	caller := registerAgentAs(t, tb, nil, "api-worker")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	err := sendViaBroker(t, tb, ctx, string(caller.id))
	elapsed := time.Since(start)

	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE)
	// The server's deadline is a few microseconds earlier than the client's, so
	// the budget rounds to just under one second.
	pattern := regexp.MustCompile(`^Not sent: the link to Broker hostB is reconnecting and was not restored within (1s|9\d\dms|1000ms); retry shortly$`)
	if !pattern.MatchString(detail.GetMessage()) {
		t.Fatalf("Message = %q, want the budget one second before the call deadline", detail.GetMessage())
	}
	if elapsed < 800*time.Millisecond || elapsed > 1500*time.Millisecond {
		t.Fatalf("elapsed = %v, want about one second before the call deadline", elapsed)
	}
}

// TestReachSendDelayCountsTowardBudget checks that time spent before the
// delivery starts, such as waiting for Broker.mu, counts toward the budget.
func TestReachSendDelayCountsTowardBudget(t *testing.T) {
	tb, reach, peer := newReachBroker(t, pairing.RoleAcceptor, time.Second)
	reach.Set(peer, Reachability{State: ReachReconnecting, Since: reachSendSince(), Reason: reachConnectionLostText})
	caller := registerAgentAs(t, tb, nil, "api-worker")

	tb.b.mu.Lock()
	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- sendViaBroker(t, tb, context.Background(), string(caller.id)) }()
	time.Sleep(250 * time.Millisecond)
	tb.b.mu.Unlock()

	err := <-done
	elapsed := time.Since(start)
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE)
	if !strings.HasSuffix(detail.GetMessage(), "within 1s; retry shortly") {
		t.Fatalf("Message = %q, want the 1s budget", detail.GetMessage())
	}
	if elapsed > 1150*time.Millisecond {
		t.Fatalf("elapsed = %v, want the 250ms delay to count toward the 1s budget", elapsed)
	}
}

// TestReachSendSharedAlias checks that an unreachable Broker behind a shared
// alias is skipped and named in a not_found description in fingerprint order.
func TestReachSendSharedAlias(t *testing.T) {
	first := mustFP(t, "6e604bee"+strings.Repeat("11", 28))
	second := mustFP(t, "6e604bee"+strings.Repeat("22", 28))
	entry := func(ref string) []deliveryRemoteEntry {
		return []deliveryRemoteEntry{{Member: remoteMember{Name: "frontend", Ref: ref}, Topics: []string{"t1"}}}
	}
	newFixture := func(t *testing.T, members map[peerID][]deliveryRemoteEntry) (*sendFixture, *[]peerSend, *fakeReachability, agentView) {
		t.Helper()
		f, calls := newResolveFixture(t)
		reach := newFakeReachability()
		f.delivery.deps.Reachability = reach
		f.peers.effective[first] = "hostB"
		f.peers.effective[second] = "hostB"
		f.peers.roles[first] = pairing.RoleDialer
		f.peers.roles[second] = pairing.RoleDialer
		for peer, entries := range members {
			f.topics.remote[peer] = entries
		}
		caller := f.caller("api-worker")
		f.share(caller.ID, "t1")
		return f, calls, reach, caller
	}

	t.Run("candidates skipped", func(t *testing.T) {
		f, calls, reach, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{first: entry("111111")})
		reach.Set(first, reachSendUnreachable("none of its addresses could be reached", false))
		reach.Set(second, Reachability{State: ReachConnected})

		err := f.delivery.Send(context.Background(), caller, "frontend@hostB", "hi")
		e := requireReachSendError(t, err)
		if e.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("Code = %v, want NOT_FOUND", e.Code)
		}
		suffix := "; Broker hostB (" + first.String() + ") has been unreachable since " +
			reachSendSince().Format(time.RFC3339) + ", so its agents are not known"
		if !strings.HasSuffix(e.Message, suffix) {
			t.Fatalf("Message = %q, want the suffix %q", e.Message, suffix)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0: the unreachable Broker's candidates are skipped", len(*calls))
		}
	})

	t.Run("delivered from the reachable one", func(t *testing.T) {
		f, calls, reach, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{
			first:  entry("111111"),
			second: entry("222222"),
		})
		reach.Set(first, reachSendUnreachable("none of its addresses could be reached", false))
		reach.Set(second, Reachability{State: ReachConnected})

		if err := f.delivery.Send(context.Background(), caller, "frontend@hostB", "hi"); err != nil {
			t.Fatalf("Send = %v, want delivery through the reachable Broker", err)
		}
		if len(*calls) != 1 || (*calls)[0].Peer != second {
			t.Fatalf("dispatches = %+v, want one to %x", *calls, second)
		}
	})

	t.Run("one suffix per unreachable Broker in fingerprint order", func(t *testing.T) {
		f, calls, reach, caller := newFixture(t, map[peerID][]deliveryRemoteEntry{})
		reach.Set(first, reachSendUnreachable("none of its addresses could be reached", false))
		reach.Set(second, reachSendUnreachable(reachConnectionLostText, false))

		err := f.delivery.Send(context.Background(), caller, "frontend@hostB", "hi")
		e := requireReachSendError(t, err)
		if e.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			t.Fatalf("Code = %v, want NOT_FOUND", e.Code)
		}
		firstSuffix := "; Broker hostB (" + first.String() + ") has been unreachable since " +
			reachSendSince().Format(time.RFC3339) + ", so its agents are not known"
		secondSuffix := "; Broker hostB (" + second.String() + ") has been unreachable since " +
			reachSendSince().Format(time.RFC3339) + ", so its agents are not known"
		if !strings.HasSuffix(e.Message, firstSuffix+secondSuffix) {
			t.Fatalf("Message = %q, want both suffixes in fingerprint order", e.Message)
		}
		if len(*calls) != 0 {
			t.Fatalf("dispatches = %d, want 0", len(*calls))
		}
	})
}

// TestReachSendDegradedAcceptorReason checks that the local-only reason is still
// appended to a peer_unreachable for an acceptor.
func TestReachSendDegradedAcceptorReason(t *testing.T) {
	tb, reach, peer := newReachBroker(t, pairing.RoleAcceptor, 200*time.Millisecond)
	reach.Set(peer, reachSendUnreachable("none of its addresses could be reached", false))
	caller := registerAgentAs(t, tb, nil, "api-worker")

	const reason = "listen address :17443 is unavailable: address already in use"
	tb.b.setDegraded(&localpb.DegradedState{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
		Reason: reason,
	})

	err := sendViaBroker(t, tb, context.Background(), string(caller.id))
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE)
	want := "Not sent: Broker hostB has been unreachable since " + reachSendSince().Format(time.RFC3339) +
		"; latest reason: none of its addresses could be reached; this Broker is waiting for it to connect; " + reason
	if detail.GetMessage() != want {
		t.Fatalf("Message = %q, want %q", detail.GetMessage(), want)
	}
}
