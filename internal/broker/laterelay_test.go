package broker

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relayclient"
)

type fakeRelayTarget struct {
	mu         sync.Mutex
	calls      []string
	ctx        context.Context
	relay      string
	id         string
	purpose    relayclient.Purpose
	conn       net.Conn
	err        error
	admitErr   error
	admitCalls int
	usable     map[string]bool
	registers  map[string]time.Time
}

func (f *fakeRelayTarget) Dial(ctx context.Context, relay, id string, purpose relayclient.Purpose) (net.Conn, error) {
	f.mu.Lock()
	f.calls = append(f.calls, "Dial "+relay+" "+id+" "+string(purpose))
	f.ctx = ctx
	f.relay = relay
	f.id = id
	f.purpose = purpose
	f.mu.Unlock()
	return f.conn, f.err
}

func (f *fakeRelayTarget) AdmitFile(net.Conn) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "AdmitFile")
	f.admitCalls++
	return f.admitErr
}

func (f *fakeRelayTarget) Usable(relay string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "Usable "+relay)
	return f.usable[relay]
}

func (f *fakeRelayTarget) RegisteredSince(relay string) time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "RegisteredSince "+relay)
	return f.registers[relay]
}

func (f *fakeRelayTarget) gotCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

// TestLateRelayDialerUnbound checks that an unbound dialer reports no relay
// usable and fails a dial without a connection.
func TestLateRelayDialerUnbound(t *testing.T) {
	d := &lateRelayDialer{}

	if d.Usable("r.example:17444") {
		t.Fatal("Usable = true before a target was set")
	}
	conn, err := d.Dial(context.Background(), "r.example:17444", "rendezvous", relayclient.PurposeLink)
	if err == nil {
		t.Fatal("Dial succeeded before a target was set")
	}
	if conn != nil {
		t.Fatalf("Dial returned a connection before a target was set: %v", conn)
	}
	if err := d.AdmitFile(nil); err == nil {
		t.Fatal("AdmitFile succeeded before a target was set")
	}
}

// TestLateRelayDialerForwards checks that Dial and Usable reach the bound
// target and return its results unchanged.
func TestLateRelayDialerForwards(t *testing.T) {
	client, server := net.Pipe()
	defer func() { _ = client.Close() }()
	defer func() { _ = server.Close() }()

	wantErr := errors.New("relay dial failed")
	admitErr := errors.New("relay file admission failed")
	target := &fakeRelayTarget{
		conn:     server,
		err:      wantErr,
		admitErr: admitErr,
		usable:   map[string]bool{"r.example:17444": true},
	}
	d := &lateRelayDialer{}
	d.set(target)

	ctx := context.Background()
	conn, err := d.Dial(ctx, "r.example:17444", "rendezvous", relayclient.PurposeFile)
	if conn != server {
		t.Fatalf("Dial connection = %v, want the target's %v", conn, server)
	}
	if !errors.Is(err, wantErr) {
		t.Fatalf("Dial error = %v, want %v", err, wantErr)
	}
	if target.ctx != ctx {
		t.Error("Dial did not forward the context")
	}
	if target.relay != "r.example:17444" || target.id != "rendezvous" {
		t.Errorf("target got relay %q id %q, want %q %q", target.relay, target.id, "r.example:17444", "rendezvous")
	}
	if target.purpose != relayclient.PurposeFile {
		t.Errorf("target got purpose %q, want file", target.purpose)
	}
	if err := d.AdmitFile(server); !errors.Is(err, admitErr) {
		t.Fatalf("AdmitFile error = %v, want %v", err, admitErr)
	}
	if target.admitCalls != 1 {
		t.Errorf("target AdmitFile calls = %d, want 1", target.admitCalls)
	}

	if !d.Usable("r.example:17444") {
		t.Fatal("Usable = false for a relay the target reports usable")
	}
	if d.Usable("r.example:17445") {
		t.Fatal("Usable = true for a relay the target does not report usable")
	}

	want := []string{"Dial r.example:17444 rendezvous file", "AdmitFile", "Usable r.example:17444", "Usable r.example:17445"}
	got := target.gotCalls()
	if len(got) != len(want) {
		t.Fatalf("target calls = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("target calls = %v, want %v", got, want)
		}
	}
}

// TestLateRelayDialerRegisteredSince checks that RegisteredSince is the zero
// time before a target is bound and forwards to the bound target afterwards.
func TestLateRelayDialerRegisteredSince(t *testing.T) {
	d := &lateRelayDialer{}
	if got := d.RegisteredSince("r.example:17444"); !got.IsZero() {
		t.Fatalf("RegisteredSince = %v before a target was set, want the zero time", got)
	}

	since := time.Unix(1_700_000_000, 0)
	target := &fakeRelayTarget{registers: map[string]time.Time{"r.example:17444": since}}
	d.set(target)
	if got := d.RegisteredSince("r.example:17444"); !got.Equal(since) {
		t.Fatalf("RegisteredSince = %v, want the target's %v", got, since)
	}
	if got := d.RegisteredSince("r.example:17445"); !got.IsZero() {
		t.Fatalf("RegisteredSince = %v for a relay the target does not hold, want the zero time", got)
	}
}

// TestLateRelayDialerSetTwicePanics checks that binding a target a second time
// panics.
func TestLateRelayDialerSetTwicePanics(t *testing.T) {
	d := &lateRelayDialer{}
	d.set(&fakeRelayTarget{})

	defer func() {
		const want = "broker: relay dialer target set twice"
		got := recover()
		if got != want {
			t.Fatalf("second set panicked with %v, want %q", got, want)
		}
	}()
	d.set(&fakeRelayTarget{})
}

// TestLateRelayDialerConcurrentSetAndUse checks that the dialer may be used
// while the target is being set.
func TestLateRelayDialerConcurrentSetAndUse(t *testing.T) {
	d := &lateRelayDialer{}
	target := &fakeRelayTarget{usable: map[string]bool{"r.example:17444": true}}

	start := make(chan struct{})
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		d.set(target)
	}()

	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 50; j++ {
				_, _ = d.Dial(context.Background(), "r.example:17444", "rendezvous", relayclient.PurposeLink)
				_ = d.Usable("r.example:17444")
			}
		}()
	}

	close(start)
	wg.Wait()
}
