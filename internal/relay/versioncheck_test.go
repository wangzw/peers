package relay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/update"
)

// checkScheduler replaces the checker's timer so a test fires checks on
// command and reads the delay the checker scheduled.
type checkScheduler struct {
	mu     sync.Mutex
	timers []*checkTimer
}

type checkTimer struct {
	d     time.Duration
	f     func()
	fired bool
}

// Stop reports that it stopped nothing; the tests check that a fired timer
// after the context ends makes no lookup instead.
func (t *checkTimer) Stop() bool { return true }

func newCheckScheduler() *checkScheduler { return &checkScheduler{} }

func (s *checkScheduler) afterFunc(d time.Duration, f func()) update.Timer {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := &checkTimer{d: d, f: f}
	s.timers = append(s.timers, t)
	return t
}

// fire runs the most recently scheduled timer, if it has not fired yet. It
// waits briefly for the checker to schedule one, since the relay signals its
// address before it starts the check.
func (s *checkScheduler) fire() bool {
	deadline := time.Now().Add(5 * time.Second)
	for {
		s.mu.Lock()
		var next *checkTimer
		for i := len(s.timers) - 1; i >= 0; i-- {
			if !s.timers[i].fired {
				next = s.timers[i]
				break
			}
		}
		if next != nil {
			next.fired = true
			f := next.f
			s.mu.Unlock()
			f()
			return true
		}
		s.mu.Unlock()
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// scheduled returns the delays of every timer scheduled so far.
func (s *checkScheduler) scheduled() []time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	delays := make([]time.Duration, len(s.timers))
	for i, t := range s.timers {
		delays[i] = t.d
	}
	return delays
}

// versionRelay is one Run with the version check driven by a test scheduler.
type versionRelay struct {
	run        *startedRun
	statusPath string
	configPath string
	certPath   string
	keyPath    string
	logs       *syncBuffer
	sched      *checkScheduler
	lookups    atomic.Int64
}

// newVersionRelay starts a relay whose version check uses lookup and the test
// scheduler. extra is appended to the configuration file.
func newVersionRelay(t *testing.T, extra, version string, lookup func(context.Context) (update.Release, error)) *versionRelay {
	t.Helper()
	return newVersionRelayWithAfter(t, extra, version, lookup, nil)
}

// newVersionRelayWithAfter is newVersionRelay with the timer seam chosen by the
// caller; a nil after uses the test scheduler.
func newVersionRelayWithAfter(t *testing.T, extra, version string, lookup func(context.Context) (update.Release, error), after func(time.Duration, func()) update.Timer) *versionRelay {
	t.Helper()
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	_, certPath, keyPath := writeTestCertificate(t, dir)
	configPath := filepath.Join(dir, "relay.yaml")
	body := fmt.Sprintf("relay:\n  listen: \"127.0.0.1:0\"\n  tls_cert_file: %q\n  tls_key_file: %q\n%s",
		certPath, keyPath, extra)
	if err := os.WriteFile(configPath, []byte(body), 0o600); err != nil {
		t.Fatalf("write configuration: %v", err)
	}
	oldLookup, oldAfter := updateCheckLookup, updateCheckAfterFunc
	sched := newCheckScheduler()
	v := &versionRelay{
		statusPath: filepath.Join(dir, "relay-status.json"),
		configPath: configPath,
		certPath:   certPath,
		keyPath:    keyPath,
		logs:       new(syncBuffer),
		sched:      sched,
	}
	updateCheckLookup = func(ctx context.Context) (update.Release, error) {
		v.lookups.Add(1)
		return lookup(ctx)
	}
	if after == nil {
		after = sched.afterFunc
	}
	updateCheckAfterFunc = after
	t.Cleanup(func() {
		updateCheckLookup, updateCheckAfterFunc = oldLookup, oldAfter
	})
	v.run = startTestRun(t, Options{
		Paths:   testPaths(dir, configPath, usersPath),
		Version: version,
		Logger:  slog.New(slog.NewJSONHandler(v.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	return v
}

// waitAvailable waits until the status record's available_version is want.
func (v *versionRelay) waitAvailable(t *testing.T, want string) {
	t.Helper()
	waitFor(t, 10*time.Second, "available_version "+want, func() bool {
		return readStatusNoFail(v.statusPath).AvailableVersion == want
	})
}

// fixedLookup returns lookup without a dynamic change.
func fixedLookup(release update.Release, err error) func(context.Context) (update.Release, error) {
	return func(context.Context) (update.Release, error) { return release, err }
}

// TestVersionCheckFillsAvailableVersion checks that a newer release appears in
// the status record and the same version leaves it empty.
func TestVersionCheckFillsAvailableVersion(t *testing.T) {
	t.Run("newer", func(t *testing.T) {
		v := newVersionRelay(t, "", "0.8.0", fixedLookup(update.Release{Version: "0.8.1", URL: "https://example.test/0.8.1"}, nil))
		if !v.sched.fire() {
			t.Fatal("the checker scheduled no timer")
		}
		v.waitAvailable(t, "0.8.1")
	})
	t.Run("same", func(t *testing.T) {
		v := newVersionRelay(t, "", "0.8.0", fixedLookup(update.Release{Version: "0.8.0"}, nil))
		if !v.sched.fire() {
			t.Fatal("the checker scheduled no timer")
		}
		time.Sleep(1500 * time.Millisecond)
		if got := readStatusNoFail(v.statusPath).AvailableVersion; got != "" {
			t.Errorf("available_version = %q, want empty", got)
		}
	})
}

// TestVersionCheckFailure checks that a failing lookup is logged at Debug and
// does not stop the relay serving.
func TestVersionCheckFailure(t *testing.T) {
	v := newVersionRelay(t, "log:\n  level: debug\n", "0.8.0", fixedLookup(update.Release{}, errors.New("lookup failed badly")))
	if !v.sched.fire() {
		t.Fatal("the checker scheduled no timer")
	}
	waitFor(t, 5*time.Second, "the update_check_failed line", func() bool {
		return countLines(decodedLines([]byte(v.logs.String())), "update_check_failed", nil) >= 1
	})
	if !bytes.Contains([]byte(v.logs.String()), []byte("lookup failed badly")) {
		t.Errorf("the update_check_failed line does not carry the error: %s", v.logs.String())
	}

	// The relay still serves: a registration, a dial and relayed bytes.
	pubA, privA := testBrokerIdentity(t)
	legA, regA := registerTarget(t, v.run.addr, aliceKey, pubA, privA)
	dial := sendDial(t, v.run.addr, aliceKey, regA.RendezvousId)
	joinID := readJoinOffer(t, legA)
	accept := sendAccept(t, v.run.addr, aliceKey, joinID)
	if msg := accept.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("accept leg answer = %v, want Joined", msg)
	}
	if msg := dial.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("dial leg answer = %v, want Joined", msg)
	}
	payload := []byte("still serving")
	dial.writeBytes(payload)
	if got := accept.readBytes(len(payload)); !bytes.Equal(got, payload) {
		t.Errorf("relayed bytes = %q, want %q", got, payload)
	}
}

// TestVersionCheckDisabled checks that update.check false makes no lookup and
// that turning it off while running empties available_version.
func TestVersionCheckDisabled(t *testing.T) {
	t.Run("off at start", func(t *testing.T) {
		v := newVersionRelay(t, "update:\n  check: false\n", "0.8.0", fixedLookup(update.Release{Version: "0.8.1"}, nil))
		if !v.sched.fire() {
			t.Fatal("the checker scheduled no timer")
		}
		time.Sleep(200 * time.Millisecond)
		if got := v.lookups.Load(); got != 0 {
			t.Errorf("%d lookups ran with update.check false", got)
		}
	})
	t.Run("turned off while running", func(t *testing.T) {
		v := newVersionRelay(t, "", "0.8.0", fixedLookup(update.Release{Version: "0.8.1"}, nil))
		if !v.sched.fire() {
			t.Fatal("the checker scheduled no timer")
		}
		v.waitAvailable(t, "0.8.1")
		body := fmt.Sprintf("relay:\n  listen: \"127.0.0.1:0\"\n  tls_cert_file: %q\n  tls_key_file: %q\nupdate:\n  check: false\n",
			v.certPath, v.keyPath)
		if err := os.WriteFile(v.configPath, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		v.waitAvailable(t, "")
	})
}

// TestVersionCheckInterval checks that a changed update.check_interval is used
// for the next period.
func TestVersionCheckInterval(t *testing.T) {
	v := newVersionRelay(t, "", "0.8.0", fixedLookup(update.Release{Version: "0.8.1"}, nil))
	if !v.sched.fire() {
		t.Fatal("the checker scheduled no timer")
	}
	v.waitAvailable(t, "0.8.1")
	body := fmt.Sprintf("relay:\n  listen: \"127.0.0.1:0\"\n  tls_cert_file: %q\n  tls_key_file: %q\nupdate:\n  check_interval: 2h\n",
		v.certPath, v.keyPath)
	if err := os.WriteFile(v.configPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "the interval to be adopted", func() bool {
		return v.run.srv.cfg.Load().updateCheckInterval == 2*time.Hour
	})
	if !v.sched.fire() {
		t.Fatal("the checker scheduled no next timer")
	}
	delays := v.sched.scheduled()
	if last := delays[len(delays)-1]; last != 2*time.Hour {
		t.Errorf("the next period is %v, want 2h", last)
	}
}

// TestVersionCheckDevelopmentVersion checks that a development build schedules
// no check.
func TestVersionCheckDevelopmentVersion(t *testing.T) {
	v := newVersionRelay(t, "", "dev", fixedLookup(update.Release{Version: "0.8.1"}, nil))
	if delays := v.sched.scheduled(); len(delays) != 0 {
		t.Errorf("a development build scheduled %v, want nothing", delays)
	}
	if got := v.lookups.Load(); got != 0 {
		t.Errorf("%d lookups ran for a development build", got)
	}
}

// TestVersionCheckStopsWithContext checks that no lookup runs after Run
// returns.
func TestVersionCheckStopsWithContext(t *testing.T) {
	v := newVersionRelay(t, "", "0.8.0", fixedLookup(update.Release{Version: "0.8.1"}, nil))
	if !v.sched.fire() {
		t.Fatal("the checker scheduled no timer")
	}
	v.waitAvailable(t, "0.8.1")
	before := v.lookups.Load()
	v.run.stop(t)
	v.sched.fire()
	time.Sleep(200 * time.Millisecond)
	if got := v.lookups.Load(); got != before {
		t.Errorf("%d lookups ran after Run returned", got-before)
	}
}

// immediateTimer is the timer an immediate afterFunc returns; Stop reports that
// it stopped nothing.
type immediateTimer struct{}

func (immediateTimer) Stop() bool { return false }

// TestVersionCheckWaitsForLookup checks that Run waits for an in-flight lookup
// before returning: the lookup finishes first, and the run log stops growing
// once Run returns.
func TestVersionCheckWaitsForLookup(t *testing.T) {
	started := make(chan struct{})
	var startedOnce sync.Once
	var finished atomic.Bool
	lookup := func(context.Context) (update.Release, error) {
		startedOnce.Do(func() { close(started) })
		time.Sleep(300 * time.Millisecond)
		finished.Store(true)
		return update.Release{}, errors.New("lookup failed after the delay")
	}
	after := func(_ time.Duration, f func()) update.Timer {
		go f()
		return immediateTimer{}
	}
	v := newVersionRelayWithAfter(t, "log:\n  level: debug\n", "0.8.0", lookup, after)
	<-started
	v.run.stop(t)
	if !finished.Load() {
		t.Error("Run returned before the in-flight lookup finished")
	}
	size := len(v.logs.String())
	time.Sleep(400 * time.Millisecond)
	if got := len(v.logs.String()); got != size {
		t.Errorf("the run log grew by %d bytes after Run returned:\n%s", got-size, v.logs.String())
	}
}
