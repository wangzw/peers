//go:build peers_testenv

package relayserver

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/relayproto"
)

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
