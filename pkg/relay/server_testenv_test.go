//go:build peers_testenv

package relay

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

// TestDroppedRegistrationAnswersDialNoAnswer checks that a dial that reached a
// registration whose registered write then failed is answered no_answer and
// reported with close_reason no_answer, not queue_full.
func TestDroppedRegistrationAnswersDialNoAnswer(t *testing.T) {
	srv, ts, _, _, sink := newDialServer(t)
	defer ts.Close()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 108)

	reached := make(chan struct{})
	allow := make(chan struct{})
	releaseAllow := onceCloser(allow)
	defer releaseAllow()
	restore := setRegisteredWriteTestHook(func() error {
		close(reached)
		<-allow
		return errors.New("forced registered write failure")
	})
	defer restore()

	body := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), bobKey), f.rid)
	bobCh := openRegistrationAsync(ts.URL, bobKey, body)
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("the registered write was not held")
	}

	dialCh := startDialPerforming(context.Background(), ts, routingKey, f.rid)
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		for _, d := range srv.dials {
			if d.rendezvousID == f.rid {
				return true
			}
		}
		return false
	})

	releaseAllow()
	bob := <-bobCh
	if bob.err == nil && bob.resp != nil {
		_ = bob.resp.Body.Close()
	}

	call := <-dialCh
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	waitFor(t, func() bool { return sinkDialFailed(sink, "no_answer") })
	if sinkDialFailed(sink, "queue_full") {
		t.Fatal("the dropped registration's dial was reported queue_full")
	}
}

// TestDialQueueFullEndedElsewhereReportsOneDialFailed ends the registration
// between the dial's recording and its queue send, and checks that the sink
// holds exactly one DialFailed for the dial and that the dialer is answered with
// the same reason.
func TestDialQueueFullEndedElsewhereReportsOneDialFailed(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, _, rid := env.register(t, 110)
	defer func() { _ = regResp.Body.Close() }()

	// Hold the next stream write and fill the queue so the dial's send fails.
	gate.arm()
	env.clock.Advance(env.srv.config().HeartbeatInterval)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat write was not held")
	}
	env.srv.ledger.mu.Lock()
	reg := env.srv.regsByRendezvous[rid]
	env.srv.ledger.mu.Unlock()
	if reg == nil {
		t.Fatal("the registration is not installed")
	}
	for i := 0; i < cap(reg.queue); i++ {
		if !reg.send(streamEvent{name: relayproto.EventHeartbeat, data: relayproto.Heartbeat{Time: env.clock.Now()}}) {
			t.Fatalf("queue send %d was refused before the queue was full", i)
		}
	}

	var dialID string
	restore := setAfterDialsUnlockTestHook(func() {
		env.srv.ledger.mu.Lock()
		for _, d := range env.srv.dials {
			dialID = d.id
		}
		env.srv.ledger.mu.Unlock()
		env.srv.stopRegistration(reg, regRelayStopping)
	})
	defer restore()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	var call dialCall
	select {
	case call = <-dialCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the dial was not answered")
	}
	if dialID == "" {
		t.Fatal("the dial hook did not see the dial")
	}
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	var body relayproto.ErrorBody
	if err := decodeErrorBody(call.body, &body); err != nil {
		t.Fatalf("decode dial answer: %v", err)
	}
	if body.Error.Code != relayproto.CodeRelayStopping {
		t.Fatalf("code = %q, want relay_stopping", body.Error.Code)
	}
	n := 0
	for _, event := range env.sink.recorded() {
		if ev, ok := event.(DialFailed); ok && ev.DialID == dialID {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("DialFailed lines for the dial = %d, want 1", n)
	}
}

// TestDialAcceptedAfterFinishSnapshotIsEnded checks that a dial the target
// accepts after finish took its snapshot is still ended when a key it recorded
// is revoked, so its tokens cannot pair and forward.
func TestDialAcceptedAfterFinishSnapshotIsEnded(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 104)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	dialData := readSSEEvent(t, reader, relayproto.EventDial)
	event, err := relayproto.DecodeEvent(relayproto.EventDial, dialData)
	if err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	dialID := event.(relayproto.Dial).DialID

	reached := make(chan struct{})
	allow := make(chan struct{})
	releaseAllow := onceCloser(allow)
	defer releaseAllow()
	restore := setAfterFinishSnapshotTestHook(func() {
		close(reached)
		<-allow
	})
	defer restore()

	revoked := newMemUsers()
	revoked.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyRevoked})
	revoked.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	finishDone := make(chan struct{})
	go func() {
		finish := srv.SetUsers(revoked)
		finish()
		close(finishDone)
	}()
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("finish did not reach the after-snapshot hook")
	}

	// The target accepts the waiting dial while finish is held after its
	// snapshot, so the dial is not in the accepted list finish collected.
	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+dialID+"/accept", bobKey, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("accept status = %d: %s", rec.Code, rec.Body.String())
	}
	accept, err := relayproto.DecodeAcceptResponse(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("decode accept: %v", err)
	}
	call := <-dialCh
	if call.status != http.StatusOK {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	dialResp, err := relayproto.DecodeDialResponse(call.body)
	if err != nil {
		t.Fatalf("decode dial answer: %v", err)
	}

	releaseAllow()
	select {
	case <-finishDone:
	case <-time.After(5 * time.Second):
		t.Fatal("finish did not return")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i, token := range []string{dialResp.Token, accept.Token} {
		result := openDataConn(ctx, ts, token)
		if result.err == nil {
			_ = result.conn.Close()
			t.Fatalf("data connection %d paired after the dial's key was revoked", i)
		}
		if result.resp == nil || result.resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("data connection %d status = %v, want 401", i, result.resp)
		}
		_ = result.resp.Body.Close()
	}
	if got := srv.Snapshot().RelayedConnections; got != 0 {
		t.Fatalf("RelayedConnections = %d, want 0", got)
	}
}

// registrationCounts reads the held registration counts of two users.
func registrationCounts(srv *Server, first, second string) (int, int) {
	srv.ledger.mu.Lock()
	defer srv.ledger.mu.Unlock()
	return srv.ledger.held(first).registrations, srv.ledger.held(second).registrations
}

// onceCloser returns a function that closes ch at most once, so a test that
// fails while a hook is holding a handler still releases it before the server
// closes its connections.
func onceCloser(ch chan struct{}) func() {
	var once sync.Once
	return func() { once.Do(func() { close(ch) }) }
}

// asyncRegistration is the result of opening a registration stream.
type asyncRegistration struct {
	resp   *http.Response
	reader *bufio.Reader
	err    error
}

// openRegistrationAsync opens a registration stream in a goroutine. It is used
// when the registered write is held by a hook, so the caller cannot block on the
// response before releasing the hook.
func openRegistrationAsync(tsURL, key string, body []byte) <-chan asyncRegistration {
	ch := make(chan asyncRegistration, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPost, tsURL+relayproto.PathRegistrations, bytes.NewReader(body))
		if err != nil {
			ch <- asyncRegistration{err: err}
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := (&http.Client{}).Do(req)
		if err != nil {
			ch <- asyncRegistration{err: err}
			return
		}
		ch <- asyncRegistration{resp: resp, reader: bufio.NewReader(resp.Body)}
	}()
	return ch
}

// TestSupersessionCrossUserImmediateRelease holds the superseding user's
// registered write and checks that the old user's count is released and the new
// user's count taken while the write is held, not after the old stream ends.
func TestSupersessionCrossUserImmediateRelease(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 91)

	aliceBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	aliceResp, aliceReader := openRegistration(t, ts, routingKey, aliceBody)
	defer func() { _ = aliceResp.Body.Close() }()
	readSSEEvent(t, aliceReader, relayproto.EventRegistered)
	if a, _ := registrationCounts(srv, "alice", "bob"); a != 1 {
		t.Fatalf("alice registrations = %d before the takeover, want 1", a)
	}

	reached := make(chan struct{})
	allow := make(chan struct{})
	releaseAllow := onceCloser(allow)
	defer releaseAllow()
	restore := setRegisteredWriteTestHook(func() error {
		close(reached)
		<-allow
		return nil
	})
	defer restore()

	bobBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), bobKey), f.rid)
	bobCh := openRegistrationAsync(ts.URL, bobKey, bobBody)
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("the superseding registered write was not held")
	}
	if a, b := registrationCounts(srv, "alice", "bob"); a != 0 || b != 1 {
		t.Fatalf("during the takeover alice=%d bob=%d, want alice=0 bob=1", a, b)
	}

	releaseAllow()
	bob := <-bobCh
	if bob.err != nil {
		t.Fatalf("bob registration: %v", bob.err)
	}
	defer func() { _ = bob.resp.Body.Close() }()
	readSSEEvent(t, bob.reader, relayproto.EventRegistered)
	readSSEEvent(t, aliceReader, relayproto.EventSuperseded)
	if a, b := registrationCounts(srv, "alice", "bob"); a != 0 || b != 1 {
		t.Fatalf("after the takeover alice=%d bob=%d, want alice=0 bob=1", a, b)
	}
}

// TestSupersessionFailedWriteRestoresOldCount makes the superseding user's
// registered write fail after the old user's count was released, and checks that
// the rollback restores the old registration's count and releases the new one.
func TestSupersessionFailedWriteRestoresOldCount(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 92)

	aliceBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	aliceResp, aliceReader := openRegistration(t, ts, routingKey, aliceBody)
	defer func() { _ = aliceResp.Body.Close() }()
	readSSEEvent(t, aliceReader, relayproto.EventRegistered)

	reached := make(chan struct{})
	allow := make(chan struct{})
	releaseAllow := onceCloser(allow)
	defer releaseAllow()
	var failWrite bool
	restore := setRegisteredWriteTestHook(func() error {
		close(reached)
		<-allow
		if failWrite {
			return errors.New("forced registered write failure")
		}
		return nil
	})
	defer restore()

	bobBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), bobKey), f.rid)
	bobCh := openRegistrationAsync(ts.URL, bobKey, bobBody)
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("the superseding registered write was not held")
	}
	// The immediate release the failing write must roll back.
	if a, b := registrationCounts(srv, "alice", "bob"); a != 0 || b != 1 {
		t.Fatalf("during the takeover alice=%d bob=%d, want alice=0 bob=1", a, b)
	}

	failWrite = true
	releaseAllow()
	bob := <-bobCh
	if bob.err == nil && bob.resp != nil {
		// A failed write surfaces as an empty 200; the counts are what matter.
		_ = bob.resp.Body.Close()
	}

	waitFor(t, func() bool {
		a, b := registrationCounts(srv, "alice", "bob")
		return a == 1 && b == 0
	})
	if a, b := registrationCounts(srv, "alice", "bob"); a != 1 || b != 0 {
		t.Fatalf("after the failed write alice=%d bob=%d, want alice=1 bob=0", a, b)
	}
	srv.ledger.mu.Lock()
	live := srv.regsByRendezvous[f.rid]
	srv.ledger.mu.Unlock()
	if live == nil || live.user != "alice" {
		t.Fatalf("the restored registration is %+v, want alice's", live)
	}
}

// TestEndAcceptedDialPairedCancels checks that a dial that pairs between the
// finish snapshot and endAcceptedDial is cancelled with key_invalid instead of
// having its in-use reservation released.
func TestEndAcceptedDialPairedCancels(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	dialerToken, targetToken, dialID, cleanup := acceptedDial(t, srv, ts, 93)
	defer cleanup()

	reached := make(chan struct{})
	allow := make(chan struct{})
	releaseAllow := onceCloser(allow)
	defer releaseAllow()
	restore := setAfterFinishSnapshotTestHook(func() {
		close(reached)
		<-allow
	})
	defer restore()

	revoked := newMemUsers()
	revoked.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyRevoked})
	revoked.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	finishDone := make(chan struct{})
	go func() {
		finish := srv.SetUsers(revoked)
		finish()
		close(finishDone)
	}()
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("finish did not reach the after-snapshot hook")
	}

	// Pair both data connections while finish is paused after its snapshot.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	results := make(chan dataResult, 2)
	go func() { results <- openDataConn(ctx, ts, dialerToken) }()
	go func() { results <- openDataConn(ctx, ts, targetToken) }()
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		d := srv.dials[dialID]
		paired := d != nil && d.paired
		srv.ledger.mu.Unlock()
		return paired
	})

	releaseAllow()
	select {
	case <-finishDone:
	case <-time.After(5 * time.Second):
		t.Fatal("finish did not return")
	}

	first, second := <-results, <-results
	if first.err != nil || second.err != nil {
		t.Fatalf("data connections: %v, %v", first.err, second.err)
	}
	defer func() { _ = first.conn.Close() }()
	defer func() { _ = second.conn.Close() }()
	for i, conn := range []*relayws.Conn{first.conn, second.conn} {
		if code := readFrameUntilClose(t, conn); code != relayproto.CloseKeyInvalid {
			t.Fatalf("data connection %d closed with %d, want %d", i, code, relayproto.CloseKeyInvalid)
		}
	}
}

// TestSupersessionWindowOldRegistrationEnds checks that a same-user takeover
// whose old registration ends while the new registered write is held leaves the
// user holding one count and the new registration live.
func TestSupersessionWindowOldRegistrationEnds(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 111)

	oldBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	oldResp, oldReader := openRegistration(t, ts, routingKey, oldBody)
	defer func() { _ = oldResp.Body.Close() }()
	readSSEEvent(t, oldReader, relayproto.EventRegistered)
	srv.ledger.mu.Lock()
	oldID := srv.regsByRendezvous[f.rid].id
	srv.ledger.mu.Unlock()

	reached := make(chan struct{})
	allow := make(chan struct{})
	releaseAllow := onceCloser(allow)
	defer releaseAllow()
	restore := setRegisteredWriteTestHook(func() error {
		close(reached)
		<-allow
		return nil
	})
	defer restore()

	newBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	newCh := openRegistrationAsync(ts.URL, routingKey, newBody)
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("the superseding registered write was not held")
	}

	// End the old registration inside the takeover window.
	_ = oldResp.Body.Close()
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		_, still := srv.regsByID[oldID]
		return !still
	})
	if held, _ := registrationCounts(srv, "alice", "bob"); held != 1 {
		t.Fatalf("alice registrations = %d after the old one ended, want 1", held)
	}

	releaseAllow()
	next := <-newCh
	if next.err != nil {
		t.Fatalf("new registration: %v", next.err)
	}
	defer func() { _ = next.resp.Body.Close() }()
	readSSEEvent(t, next.reader, relayproto.EventRegistered)
	if held, _ := registrationCounts(srv, "alice", "bob"); held != 1 {
		t.Fatalf("alice registrations = %d after the takeover, want 1", held)
	}
	srv.ledger.mu.Lock()
	live := srv.regsByRendezvous[f.rid]
	srv.ledger.mu.Unlock()
	if live == nil || live.stopped {
		t.Fatalf("the live registration is %+v, want the new one", live)
	}
}

// TestSupersessionChainFailedWriteEndsOrphanSameUser checks the same-user
// three-way chain: the middle registered write fails and the first registration
// is superseded, leaving one live registration and one count.
func TestSupersessionChainFailedWriteEndsOrphanSameUser(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 112)

	firstBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	firstResp, firstReader := openRegistration(t, ts, routingKey, firstBody)
	defer func() { _ = firstResp.Body.Close() }()
	readSSEEvent(t, firstReader, relayproto.EventRegistered)
	srv.ledger.mu.Lock()
	firstID := srv.regsByRendezvous[f.rid].id
	srv.ledger.mu.Unlock()

	var calls int32
	reached := make(chan struct{})
	allow := make(chan struct{})
	releaseAllow := onceCloser(allow)
	defer releaseAllow()
	restore := setRegisteredWriteTestHook(func() error {
		if atomic.AddInt32(&calls, 1) == 1 {
			close(reached)
			<-allow
			return errors.New("forced registered write failure")
		}
		return nil
	})
	defer restore()

	secondBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	secondCh := openRegistrationAsync(ts.URL, routingKey, secondBody)
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("the second registered write was not held")
	}

	thirdBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	third := <-openRegistrationAsync(ts.URL, routingKey, thirdBody)
	if third.err != nil {
		t.Fatalf("third registration: %v", third.err)
	}
	defer func() { _ = third.resp.Body.Close() }()
	readSSEEvent(t, third.reader, relayproto.EventRegistered)
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		reg := srv.regsByRendezvous[f.rid]
		return reg != nil && reg.id != firstID
	})

	releaseAllow()
	second := <-secondCh
	if second.err == nil && second.resp != nil {
		_ = second.resp.Body.Close()
	}
	readSSEEvent(t, firstReader, relayproto.EventSuperseded)
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		_, still := srv.regsByID[firstID]
		return !still
	})

	srv.ledger.mu.Lock()
	held := srv.ledger.held("alice").registrations
	live := 0
	for _, r := range srv.regsByID {
		if r.user == "alice" && !r.stopped {
			live++
		}
	}
	srv.ledger.mu.Unlock()
	if held != live || held != 1 {
		t.Fatalf("held registrations = %d for %d live, want 1", held, live)
	}
}

const carolKey = "prk_dddddddddddddddddddddddddddddddddddddddddddddddddddd"

// TestSupersessionChainFailedWriteEndsOrphan checks that when three
// registrations take over one rendezvous id and the middle one's registered
// write fails, the first one is superseded rather than left registered with no
// count and no event.
func TestSupersessionChainFailedWriteEndsOrphan(t *testing.T) {
	srv, ts, users, _, _ := newDialServer(t)
	defer ts.Close()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	users.add(keyHash(carolKey), KeyInfo{User: "carol", KeyID: "cdef3456", State: KeyValid})
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 103)

	aliceBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	aliceResp, aliceReader := openRegistration(t, ts, routingKey, aliceBody)
	defer func() { _ = aliceResp.Body.Close() }()
	readSSEEvent(t, aliceReader, relayproto.EventRegistered)
	srv.ledger.mu.Lock()
	aliceID := srv.regsByRendezvous[f.rid].id
	srv.ledger.mu.Unlock()

	var calls int32
	reached := make(chan struct{})
	allow := make(chan struct{})
	releaseAllow := onceCloser(allow)
	defer releaseAllow()
	restore := setRegisteredWriteTestHook(func() error {
		if atomic.AddInt32(&calls, 1) == 1 {
			close(reached)
			<-allow
			return errors.New("forced registered write failure")
		}
		return nil
	})
	defer restore()

	bobBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), bobKey), f.rid)
	bobCh := openRegistrationAsync(ts.URL, bobKey, bobBody)
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("bob's registered write was not held")
	}

	carolBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), carolKey), f.rid)
	carol := <-openRegistrationAsync(ts.URL, carolKey, carolBody)
	if carol.err != nil {
		t.Fatalf("carol registration: %v", carol.err)
	}
	defer func() { _ = carol.resp.Body.Close() }()
	readSSEEvent(t, carol.reader, relayproto.EventRegistered)
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		reg := srv.regsByRendezvous[f.rid]
		return reg != nil && reg.user == "carol"
	})

	releaseAllow()
	bob := <-bobCh
	if bob.err == nil && bob.resp != nil {
		_ = bob.resp.Body.Close()
	}

	// Alice must learn she was superseded and end, rather than keep answering
	// keepalives and holding no count.
	readSSEEvent(t, aliceReader, relayproto.EventSuperseded)
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		_, still := srv.regsByID[aliceID]
		return !still
	})

	srv.ledger.mu.Lock()
	alice := srv.ledger.held("alice").registrations
	bobHeld := srv.ledger.held("bob").registrations
	carolHeld := srv.ledger.held("carol").registrations
	live := len(srv.regsByID)
	srv.ledger.mu.Unlock()
	if alice != 0 || bobHeld != 0 || carolHeld != 1 {
		t.Fatalf("held registrations alice=%d bob=%d carol=%d, want 0, 0, 1", alice, bobHeld, carolHeld)
	}
	if live != 1 {
		t.Fatalf("live registrations = %d, want 1", live)
	}
}

// TestSupersessionChainEndedSuccessorRestoresCount checks that when a later
// registration has ended before the middle registered write fails, the first
// registration is restored with its user's count.
func TestSupersessionChainEndedSuccessorRestoresCount(t *testing.T) {
	srv, ts, users, _, _ := newDialServer(t)
	defer ts.Close()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	users.add(keyHash(carolKey), KeyInfo{User: "carol", KeyID: "cdef3456", State: KeyValid})
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 113)

	aliceBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	aliceResp, aliceReader := openRegistration(t, ts, routingKey, aliceBody)
	defer func() { _ = aliceResp.Body.Close() }()
	readSSEEvent(t, aliceReader, relayproto.EventRegistered)

	var calls int32
	reached := make(chan struct{})
	allow := make(chan struct{})
	releaseAllow := onceCloser(allow)
	defer releaseAllow()
	restore := setRegisteredWriteTestHook(func() error {
		if atomic.AddInt32(&calls, 1) == 1 {
			close(reached)
			<-allow
			return errors.New("forced registered write failure")
		}
		return nil
	})
	defer restore()

	bobBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), bobKey), f.rid)
	bobCh := openRegistrationAsync(ts.URL, bobKey, bobBody)
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("bob's registered write was not held")
	}

	carolBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), carolKey), f.rid)
	carol := <-openRegistrationAsync(ts.URL, carolKey, carolBody)
	if carol.err != nil {
		t.Fatalf("carol registration: %v", carol.err)
	}
	readSSEEvent(t, carol.reader, relayproto.EventRegistered)
	// End carol before bob's write fails, so the rendezvous id is free.
	_ = carol.resp.Body.Close()
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		return srv.regsByRendezvous[f.rid] == nil
	})

	releaseAllow()
	bob := <-bobCh
	if bob.err == nil && bob.resp != nil {
		_ = bob.resp.Body.Close()
	}

	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		return srv.regsByRendezvous[f.rid] != nil
	})
	srv.ledger.mu.Lock()
	live := srv.regsByRendezvous[f.rid]
	held := srv.ledger.held("alice").registrations
	liveCount := 0
	for _, reg := range srv.regsByID {
		if reg.user == "alice" && !reg.stopped {
			liveCount++
		}
	}
	srv.ledger.mu.Unlock()
	if live == nil || live.user != "alice" || live.stopped {
		t.Fatalf("the restored registration is %+v, want alice's live one", live)
	}
	if held != liveCount || held != 1 {
		t.Fatalf("alice holds %d counts for %d live registrations, want 1", held, liveCount)
	}
}

// TestSupersessionChainEndedSuccessorRestoresCountSameUser checks the same
// timing when the three registrations belong to one relay user.
func TestSupersessionChainEndedSuccessorRestoresCountSameUser(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 114)

	aliceBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	aliceResp, aliceReader := openRegistration(t, ts, routingKey, aliceBody)
	defer func() { _ = aliceResp.Body.Close() }()
	readSSEEvent(t, aliceReader, relayproto.EventRegistered)

	var calls int32
	reached := make(chan struct{})
	allow := make(chan struct{})
	releaseAllow := onceCloser(allow)
	defer releaseAllow()
	restore := setRegisteredWriteTestHook(func() error {
		if atomic.AddInt32(&calls, 1) == 1 {
			close(reached)
			<-allow
			return errors.New("forced registered write failure")
		}
		return nil
	})
	defer restore()

	secondBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	secondCh := openRegistrationAsync(ts.URL, routingKey, secondBody)
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("the second registered write was not held")
	}

	thirdBody := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	third := <-openRegistrationAsync(ts.URL, routingKey, thirdBody)
	if third.err != nil {
		t.Fatalf("third registration: %v", third.err)
	}
	readSSEEvent(t, third.reader, relayproto.EventRegistered)
	// End the third registration before the second write fails.
	_ = third.resp.Body.Close()
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		return srv.regsByRendezvous[f.rid] == nil
	})

	releaseAllow()
	second := <-secondCh
	if second.err == nil && second.resp != nil {
		_ = second.resp.Body.Close()
	}

	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		return srv.regsByRendezvous[f.rid] != nil
	})
	srv.ledger.mu.Lock()
	live := srv.regsByRendezvous[f.rid]
	held := srv.ledger.held("alice").registrations
	liveCount := 0
	for _, reg := range srv.regsByID {
		if reg.user == "alice" && !reg.stopped {
			liveCount++
		}
	}
	srv.ledger.mu.Unlock()
	if live == nil || live.user != "alice" || live.stopped {
		t.Fatalf("the restored registration is %+v, want alice's live one", live)
	}
	if held != liveCount || held != 1 {
		t.Fatalf("alice holds %d counts for %d live registrations, want 1", held, liveCount)
	}
}
