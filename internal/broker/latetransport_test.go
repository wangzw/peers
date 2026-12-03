package broker

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/wangzw/peers/internal/pairing"
)

type recordingTarget struct {
	mu      sync.Mutex
	address string
	expect  []pairing.Fingerprint
	dials   int
	dropped []pairing.Fingerprint
}

func (r *recordingTarget) PairDial(_ context.Context, address string, expect []pairing.Fingerprint, run func(pairing.PairConn) error) error {
	r.mu.Lock()
	r.address = address
	r.expect = append([]pairing.Fingerprint(nil), expect...)
	r.dials++
	r.mu.Unlock()
	return run(nil)
}

func (r *recordingTarget) Drop(fp pairing.Fingerprint) {
	r.mu.Lock()
	r.dropped = append(r.dropped, fp)
	r.mu.Unlock()
}

func (r *recordingTarget) gotAddress() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.address
}

func (r *recordingTarget) gotDropped() []pairing.Fingerprint {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]pairing.Fingerprint(nil), r.dropped...)
}

func (r *recordingTarget) gotExpect() []pairing.Fingerprint {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]pairing.Fingerprint(nil), r.expect...)
}

// TestLateTransportBeforeSet checks that PairDial fails with ErrDialFailed and Drop does nothing before a target is bound.
func TestLateTransportBeforeSet(t *testing.T) {
	tr := &lateTransport{}

	called := false
	err := tr.PairDial(context.Background(), "h:1", nil, func(pairing.PairConn) error {
		called = true
		return nil
	})
	if !errors.Is(err, pairing.ErrDialFailed) {
		t.Fatalf("PairDial error = %v, want it to wrap %v", err, pairing.ErrDialFailed)
	}
	if called {
		t.Fatal("PairDial ran the dial callback before a target was set")
	}

	tr.Drop(pairing.Fingerprint{3})
}

// TestLateTransportForwards checks that PairDial and Drop reach the bound target.
func TestLateTransportForwards(t *testing.T) {
	tr := &lateTransport{}
	target := &recordingTarget{}
	tr.set(target)

	expect := []pairing.Fingerprint{{1}, {2}}
	ran := false
	err := tr.PairDial(context.Background(), "h:1", expect, func(pairing.PairConn) error {
		ran = true
		return nil
	})
	if err != nil {
		t.Fatalf("PairDial: %v", err)
	}
	if got := target.gotAddress(); got != "h:1" {
		t.Fatalf("target got address %q, want %q", got, "h:1")
	}
	if got := target.gotExpect(); !slices.Equal(got, expect) {
		t.Fatalf("target got expect %v, want %v", got, expect)
	}
	if !ran {
		t.Fatal("target did not run the dial callback")
	}

	fp := pairing.Fingerprint{3}
	tr.Drop(fp)
	dropped := target.gotDropped()
	if len(dropped) != 1 || dropped[0] != fp {
		t.Fatalf("target got drops %v, want one drop of %v", dropped, fp)
	}
}

// TestLateTransportSetTwicePanics checks that binding a target a second time panics.
func TestLateTransportSetTwicePanics(t *testing.T) {
	tr := &lateTransport{}
	tr.set(&recordingTarget{})

	defer func() {
		const want = "broker: transport target set twice"
		got := recover()
		if got != want {
			t.Fatalf("second set panicked with %v, want %q", got, want)
		}
	}()
	tr.set(&recordingTarget{})
}

// TestLateTransportConcurrentSetAndUse checks that the transport may be used while the target is being set.
func TestLateTransportConcurrentSetAndUse(t *testing.T) {
	tr := &lateTransport{}
	target := &recordingTarget{}
	fp := pairing.Fingerprint{3}

	start := make(chan struct{})
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		tr.set(target)
	}()

	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 50; j++ {
				_ = tr.PairDial(context.Background(), "h:1", nil, func(pairing.PairConn) error { return nil })
				tr.Drop(fp)
			}
		}()
	}

	close(start)
	wg.Wait()
}
