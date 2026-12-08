package relayclient

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// TestReconfigureDoesNotHoldTheClientLockWhileItWaits checks that Reconfigure
// releases the map mutex before it waits for a replaced record's accepts, so an
// OnAccepted that calls back into the client completes instead of deadlocking.
func TestReconfigureDoesNotHoldTheClientLockWhileItWaits(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	targetIdentity := relaytest.NewIdentity(t)
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	statesDone := make(chan int, 1)
	var once sync.Once
	var target *Client
	target = newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, targetIdentity,
		func(conn net.Conn) {
			_ = conn.Close()
			once.Do(func() { entered <- struct{}{} })
			<-release
			out := make(chan int, 1)
			go func() { out <- len(target.States()) }()
			select {
			case n := <-out:
				statesDone <- n
			case <-time.After(3 * time.Second):
				t.Errorf("States blocked during Reconfigure: the client lock is held while shutdown waits")
				statesDone <- -1
			}
		}, nil)
	releaseOnce := closeOnce(release)
	t.Cleanup(releaseOnce)
	startTarget(t, target)
	rec := target.find(r.Addr())
	if rec == nil {
		t.Fatal("no record for the target")
	}
	id, err := relayaddr.ID(r.Addr(), targetIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}
	releaseAnswer := r.HoldNextAcceptAnswer()
	t.Cleanup(releaseAnswer)
	dialer := dialerClient(t, r, "dialer")
	go func() { _, _ = dialer.Dial(context.Background(), r.Addr(), id) }()
	waitFor(t, 6*time.Second, "the held accept request", func() bool { return countSuffix(r, "POST", "/accept") > 0 })
	releaseAnswer()
	select {
	case <-entered:
	case <-time.After(6 * time.Second):
		t.Fatal("OnAccepted was not entered")
	}
	reconfigured := make(chan struct{})
	go func() {
		target.Reconfigure(nil)
		close(reconfigured)
	}()
	waitFor(t, 3*time.Second, "the replaced record stopping", func() bool { return rec.isStopping() })
	releaseOnce()
	select {
	case <-statesDone:
	case <-time.After(5 * time.Second):
		t.Fatal("States did not return during Reconfigure")
	}
	select {
	case <-reconfigured:
	case <-time.After(5 * time.Second):
		t.Fatal("Reconfigure did not return")
	}
}
