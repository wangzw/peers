package relayclient

import (
	"context"
	"errors"
	"net"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
)

// clientCloser is an io.Closer that records whether it was closed.
type clientCloser struct {
	closed atomic.Bool
}

// Close marks the closer closed.
func (c *clientCloser) Close() error {
	c.closed.Store(true)
	return nil
}

// TestClientNewRequiredOptions checks that each missing required option is
// refused with its field named.
func TestClientNewRequiredOptions(t *testing.T) {
	identity := newTestIdentity(t)
	settings := newFakeSettings()
	accepted := newAcceptRecorder()

	tests := []struct {
		name  string
		opts  Options
		field string
	}{
		{"identity", Options{Settings: settings, OnAccepted: accepted.record}, "Identity"},
		{"settings", Options{Identity: identity, OnAccepted: accepted.record}, "Settings"},
		{"on accepted", Options{Identity: identity, Settings: settings}, "OnAccepted"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := New(tt.opts)
			if err == nil {
				t.Fatalf("New(%s missing) returned no error", tt.field)
			}
			if c != nil {
				t.Fatalf("New(%s missing) returned a client", tt.field)
			}
			if !strings.Contains(err.Error(), tt.field) {
				t.Errorf("error %q does not name %s", err, tt.field)
			}
		})
	}
}

// TestClientNewStatesFileOrder checks that New builds one record per entry in
// file order with the state its registration setting implies.
func TestClientNewStatesFileOrder(t *testing.T) {
	settings := newFakeSettings(
		relayEntry("home", "relay.example.net:17444", "k1", true),
		relayEntry("work", "relay2.example.net:17444", "k2", false),
	)
	c, _, _ := newTestClient(t, settings, nil)

	states := c.States()
	if len(states) != 2 {
		t.Fatalf("States() returned %d records, want 2", len(states))
	}
	if states[0].Name != "home" || states[1].Name != "work" {
		t.Errorf("States() order = %q, %q, want home, work", states[0].Name, states[1].Name)
	}
	want := []State{Registering, RegistrationOff}
	for i, s := range states {
		if s.State != want[i] {
			t.Errorf("States()[%d].State = %v, want %v", i, s.State, want[i])
		}
		if s.Detail != "" {
			t.Errorf("States()[%d].Detail = %q, want empty", i, s.Detail)
		}
		if s.Address == "" {
			t.Errorf("States()[%d].Address is empty", i)
		}
	}
	if c.AnyRegistered() {
		t.Error("AnyRegistered() = true before registering")
	}
	for _, rec := range c.records {
		if rec.regLeg != nil {
			t.Errorf("record %q has a registration leg after New", rec.entry.Name)
		}
	}
}

// TestClientNewDefaults checks that nil Clock, Rand and Logger take their
// defaults.
func TestClientNewDefaults(t *testing.T) {
	c, err := New(Options{
		Identity:   newTestIdentity(t),
		Settings:   newFakeSettings(),
		OnAccepted: func(net.Conn) {},
	})
	if err != nil {
		t.Fatalf("New with nil optionals: %v", err)
	}
	defer c.Close()
	if _, ok := c.clock.(realClock); !ok {
		t.Errorf("clock = %T, want realClock", c.clock)
	}
	if c.logger == nil || c.rnd == nil {
		t.Error("logger or random source is nil")
	}
}

// TestClientRealClock checks the real clock's two methods.
func TestClientRealClock(t *testing.T) {
	clock := realClock{}
	if clock.Now().IsZero() {
		t.Error("Now() returned the zero time")
	}
	stop := clock.AfterFunc(time.Hour, func() { t.Error("timer fired") })
	if !stop() {
		t.Error("stop returned false for an unfired timer")
	}
}

// TestClientStartOnce checks that Start runs one loop per registering entry,
// and that a second Start and a Start after Close do nothing.
func TestClientStartOnce(t *testing.T) {
	settings := newFakeSettings(
		relayEntry("on", "relay.example.net:17444", "k1", true),
		relayEntry("off", "relay2.example.net:17444", "k2", false),
	)
	c, _, _ := newTestClient(t, settings, nil)

	var mu sync.Mutex
	counts := map[string]int{}
	loops := make(chan string, 8)
	c.startLoop = func(e config.RelayEntry, gen uint64, ctx context.Context) {
		mu.Lock()
		counts[e.Name]++
		mu.Unlock()
		loops <- e.Name
	}

	c.Start()
	if got := recvString(t, loops); got != "on" {
		t.Errorf("first loop ran for %q, want on", got)
	}

	c.Start()
	mu.Lock()
	on, off := counts["on"], counts["off"]
	mu.Unlock()
	if on != 1 {
		t.Errorf("registration loops for on = %d after a second Start, want 1", on)
	}
	if off != 0 {
		t.Errorf("registration loops for off = %d, want 0", off)
	}

	c.Close()
	c.Start()
	mu.Lock()
	on = counts["on"]
	mu.Unlock()
	if on != 1 {
		t.Errorf("registration loops for on = %d after Start post Close, want 1", on)
	}
}

// TestClientReconfigure checks that unchanged records are kept and changed,
// added and removed entries get the states and contexts Reconfigure promises.
func TestClientReconfigure(t *testing.T) {
	settings := newFakeSettings(
		relayEntry("same", "a.example.net:17444", "k1", true),
		relayEntry("changed", "b.example.net:17444", "k2", false),
		relayEntry("removed", "c.example.net:17444", "k3", false),
	)
	c, _, _ := newTestClient(t, settings, nil)
	loops := make(chan string, 8)
	c.startLoop = func(e config.RelayEntry, gen uint64, ctx context.Context) { loops <- e.Name }
	c.Start()
	if got := recvString(t, loops); got != "same" {
		t.Errorf("first loop ran for %q, want same", got)
	}

	sameEntry, sameGen, sameCtx, _ := c.current("same")
	changedEntry, changedGen, changedCtx, _ := c.current("changed")
	_, _, removedCtx, _ := c.current("removed")
	c.dialFailed("changed", changedGen, &Error{
		Reason:     UserLimit,
		Relay:      changedEntry.Address,
		Name:       changedEntry.Name,
		RetryAfter: 30 * time.Second,
	})
	if statusOf(t, c, "changed").Detail == "" {
		t.Fatal("dial failure did not set a detail")
	}

	changedEntry.APIKey = "k2-new"
	c.Reconfigure([]config.RelayEntry{
		sameEntry,
		changedEntry,
		relayEntry("added", "d.example.net:17444", "k4", true),
	})

	if got := recvString(t, loops); got != "added" {
		t.Errorf("loop after Reconfigure ran for %q, want added", got)
	}
	if _, gen, ctx, ok := c.current("same"); !ok || gen != sameGen || ctx != sameCtx {
		t.Errorf("unchanged record changed: gen %d -> %d, context equal = %v", sameGen, gen, ctx == sameCtx)
	}
	_, gen, ctx, ok := c.current("changed")
	if !ok || gen <= changedGen {
		t.Errorf("changed record generation = %d, want above %d", gen, changedGen)
	}
	if ctx == changedCtx {
		t.Error("changed record kept its old context")
	}
	waitClosed(t, changedCtx, "the replaced record's context")
	state := statusOf(t, c, "changed")
	if state.State != RegistrationOff {
		t.Errorf("changed record state = %v, want registration off", state.State)
	}
	if state.Detail != "" {
		t.Errorf("changed record detail = %q, want empty", state.Detail)
	}
	if _, _, err := c.dialTarget(changedEntry.Address); err != nil {
		t.Errorf("changed record kept a dial wait: %v", err)
	}
	if _, _, _, ok := c.current("removed"); ok {
		t.Error("removed record is still present")
	}
	waitClosed(t, removedCtx, "the removed record's context")

	states := c.States()
	names := make([]string, len(states))
	for i, s := range states {
		names[i] = s.Name
	}
	if !reflect.DeepEqual(names, []string{"same", "changed", "added"}) {
		t.Errorf("States() order = %v, want [same changed added]", names)
	}
	added := statusOf(t, c, "added")
	if added.State != Registering || added.Detail != "" {
		t.Errorf("added record = %+v, want registering with an empty detail", added)
	}
}

// TestClientReconfigureRename checks that a rename is a removal and an
// addition.
func TestClientReconfigureRename(t *testing.T) {
	c, _, _ := newTestClient(t, newFakeSettings(relayEntry("old", "a.example.net:17444", "k", true)), nil)
	_, _, oldCtx, _ := c.current("old")

	c.Reconfigure([]config.RelayEntry{relayEntry("new", "a.example.net:17444", "k", true)})

	if _, _, _, ok := c.current("old"); ok {
		t.Error("renamed record still uses the old name")
	}
	waitClosed(t, oldCtx, "the renamed record's context")
	_, gen, _, ok := c.current("new")
	if !ok || gen == 1 {
		t.Errorf("new record present = %v, generation = %d, want a fresh generation", ok, gen)
	}
}

// TestClientReconfigureBeforeStart checks that Reconfigure before Start
// replaces records without launching loops.
func TestClientReconfigureBeforeStart(t *testing.T) {
	c, _, _ := newTestClient(t, newFakeSettings(relayEntry("a", "a.example.net:17444", "k", true)), nil)
	loops := make(chan string, 4)
	c.startLoop = func(e config.RelayEntry, gen uint64, ctx context.Context) { loops <- e.Name }

	c.Reconfigure([]config.RelayEntry{relayEntry("b", "b.example.net:17444", "k", true)})
	select {
	case name := <-loops:
		t.Fatalf("Reconfigure before Start launched a loop for %q", name)
	default:
	}
	c.Start()
	if got := recvString(t, loops); got != "b" {
		t.Errorf("Start ran a loop for %q, want b", got)
	}
}

// TestClientReconfigureAfterClose checks that Reconfigure after Close does
// nothing.
func TestClientReconfigureAfterClose(t *testing.T) {
	c, _, _ := newTestClient(t, newFakeSettings(relayEntry("a", "a.example.net:17444", "k", true)), nil)
	c.Close()
	before := c.States()
	c.Reconfigure([]config.RelayEntry{relayEntry("b", "b.example.net:17444", "k", true)})
	if after := c.States(); !reflect.DeepEqual(before, after) {
		t.Errorf("States() changed after Reconfigure post Close: %v -> %v", before, after)
	}
}

// TestClientStatesFromCallbacks checks that a start loop and a cancellation
// observer may call States without deadlocking.
func TestClientStatesFromCallbacks(t *testing.T) {
	c, _, _ := newTestClient(t, newFakeSettings(relayEntry("a", "a.example.net:17444", "k", true)), nil)
	loopDone := make(chan struct{}, 8)
	c.startLoop = func(e config.RelayEntry, gen uint64, ctx context.Context) {
		c.States()
		select {
		case loopDone <- struct{}{}:
		default:
		}
	}
	c.Start()
	select {
	case <-loopDone:
	case <-time.After(10 * time.Second):
		t.Fatal("start loop calling States did not finish")
	}

	_, _, ctx, _ := c.current("a")
	observerDone := make(chan struct{})
	context.AfterFunc(ctx, func() {
		c.States()
		close(observerDone)
	})
	c.Reconfigure([]config.RelayEntry{relayEntry("a", "a.example.net:17444", "k2", true)})
	select {
	case <-observerDone:
	case <-time.After(10 * time.Second):
		t.Fatal("cancellation observer calling States did not finish")
	}
}

// TestClientEvents checks that each event applies for the current generation,
// that stale generations are ignored, and that the failure count resets.
func TestClientEvents(t *testing.T) {
	c, _, _ := newTestClient(t, newFakeSettings(relayEntry("a", "a.example.net:17444", "k", true)), nil)

	if c.registered("a", 2, &clientCloser{}) {
		t.Error("registered applied for a stale generation")
	}
	n, ok := c.registrationFailed("a", 1, nil, &Error{Reason: Unreachable, Cause: errors.New("boom")})
	if !ok || n != 0 {
		t.Fatalf("first registrationFailed = (%d, %v), want (0, true)", n, ok)
	}
	if got := statusOf(t, c, "a"); got.State != Registering || got.Detail != "relay unreachable: boom" {
		t.Errorf("after a failure = %+v, want registering with the unreachable detail", got)
	}
	n, ok = c.registrationFailed("a", 1, nil, &Error{Reason: Unreachable, Cause: errors.New("boom")})
	if !ok || n != 1 {
		t.Fatalf("second registrationFailed = (%d, %v), want (1, true)", n, ok)
	}

	leg := &clientCloser{}
	if !c.registered("a", 1, leg) {
		t.Fatal("registered did not apply for the current generation")
	}
	if got := statusOf(t, c, "a"); got.State != Registered || got.Detail != "" {
		t.Errorf("after registered = %+v, want registered with an empty detail", got)
	}
	if !c.AnyRegistered() {
		t.Error("AnyRegistered() = false after registered")
	}

	n, ok = c.registrationFailed("a", 1, nil, &Error{Reason: Unreachable})
	if !ok || n != 0 {
		t.Errorf("failure count after registered = (%d, %v), want (0, true)", n, ok)
	}

	if _, ok := c.registrationFailed("a", 2, nil, &Error{Reason: Unreachable}); ok {
		t.Error("registrationFailed applied for a stale generation")
	}
	c.dialFailed("a", 2, &Error{Reason: Unreachable, Cause: errors.New("late")})
	c.dialSucceeded("a", 2)
	if c.acceptBegin("a", 2) {
		t.Error("acceptBegin applied for a stale generation")
	}
	c.stop("a", 2, StoppedKeyRejected)
	if got := statusOf(t, c, "a"); got.State != Registering {
		t.Errorf("stale events changed the state to %v", got.State)
	}
}

// TestClientRegistrationFailedLeg checks that a lost registration applies only
// for the current leg.
func TestClientRegistrationFailedLeg(t *testing.T) {
	c, _, _ := newTestClient(t, newFakeSettings(relayEntry("a", "a.example.net:17444", "k", true)), nil)
	current := &clientCloser{}
	other := &clientCloser{}
	if !c.registered("a", 1, current) {
		t.Fatal("registered did not apply")
	}
	if _, ok := c.registrationFailed("a", 1, other, &Error{Reason: Unreachable}); ok {
		t.Error("a lost registration on another leg applied")
	}
	if got := statusOf(t, c, "a"); got.State != Registered {
		t.Errorf("state after an ignored loss = %v, want registered", got)
	}
	if _, ok := c.registrationFailed("a", 1, current, &Error{Reason: Unreachable}); !ok {
		t.Error("a lost registration on the current leg was ignored")
	}
	if got := statusOf(t, c, "a"); got.State != Registering {
		t.Errorf("state after a lost registration = %v, want registering", got)
	}
	if _, ok := c.registrationFailed("a", 1, current, &Error{Reason: Unreachable}); ok {
		t.Error("the abandoned leg applied a second time")
	}
}

// TestClientStopDetails checks the stop detail for each state and cause.
func TestClientStopDetails(t *testing.T) {
	const (
		keyDetail        = "relay rejected the API key; this relay is not used until its entry in the configuration file changes or the Broker restarts"
		supersededDetail = "registration superseded by another registration under the same identity; this relay is not used until its entry in the configuration file changes or the Broker restarts"
		dialStoppedKey   = "dialing through this relay has stopped: relay rejected the API key; it resumes when this relay's entry in the configuration file changes or the Broker restarts"
		dialStoppedSuper = "dialing through this relay has stopped: its registration was superseded by another registration under the same identity; it resumes when this relay's entry in the configuration file changes or the Broker restarts"
	)
	tests := []struct {
		name     string
		register bool
		cause    StopCause
		want     State
		detail   string
	}{
		{"key rejected while registering", true, StoppedKeyRejected, RegistrationFailed, keyDetail},
		{"superseded while registering", true, StoppedSuperseded, RegistrationFailed, supersededDetail},
		{"key rejected while off", false, StoppedKeyRejected, RegistrationOff, dialStoppedKey},
		{"superseded while off", false, StoppedSuperseded, RegistrationOff, dialStoppedSuper},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, _, _ := newTestClient(t, newFakeSettings(relayEntry("a", "a.example.net:17444", "k", tt.register)), nil)
			if !c.stop("a", 1, tt.cause) {
				t.Fatal("stop did not apply")
			}
			got := statusOf(t, c, "a")
			if got.State != tt.want {
				t.Errorf("state = %v, want %v", got.State, tt.want)
			}
			if got.Detail != tt.detail {
				t.Errorf("detail = %q, want %q", got.Detail, tt.detail)
			}
			if c.AnyRegistered() {
				t.Error("AnyRegistered() = true after a stop")
			}
		})
	}

	c, _, _ := newTestClient(t, newFakeSettings(relayEntry("a", "a.example.net:17444", "k", true)), nil)
	if c.stop("missing", 1, StoppedKeyRejected) {
		t.Error("stop applied to an unknown record")
	}
	if c.stop("a", 2, StoppedKeyRejected) {
		t.Error("stop applied to a stale generation")
	}
}

// TestClientRegisteringDetails checks the registering detail for every reason
// the table names.
func TestClientRegisteringDetails(t *testing.T) {
	cause := errors.New("boom")
	tests := []struct {
		name string
		err  *Error
		want string
	}{
		{"unreachable with a cause", &Error{Reason: Unreachable, Cause: cause}, "relay unreachable: boom"},
		{"unreachable without a cause", &Error{Reason: Unreachable}, "relay unreachable"},
		{"certificate unverified", &Error{Reason: CertificateUnverified, Cause: cause}, "relay certificate could not be verified: the certificate could not be verified"},
		{"user limit", &Error{Reason: UserLimit, RetryAfter: time.Minute}, "relay refused: limit exceeded"},
		{"cannot join", &Error{Reason: CannotJoin}, "relay refused: limit exceeded"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, _, _ := newTestClient(t, newFakeSettings(relayEntry("a", "a.example.net:17444", "k", true)), nil)
			if _, ok := c.registrationFailed("a", 1, nil, tt.err); !ok {
				t.Fatal("registrationFailed did not apply")
			}
			got := statusOf(t, c, "a")
			if got.State != Registering {
				t.Errorf("state = %v, want registering", got.State)
			}
			if got.Detail != tt.want {
				t.Errorf("detail = %q, want %q", got.Detail, tt.want)
			}
		})
	}
}

// TestClientSuperseded checks that only a supersession on the current
// registration leg stops the record.
func TestClientSuperseded(t *testing.T) {
	c, _, _ := newTestClient(t, newFakeSettings(relayEntry("a", "a.example.net:17444", "k", true)), nil)
	current := &clientCloser{}
	other := &clientCloser{}
	if !c.registered("a", 1, current) {
		t.Fatal("registered did not apply")
	}
	if c.superseded("a", 1, other) {
		t.Error("a supersession on another leg applied")
	}
	if c.superseded("a", 2, current) {
		t.Error("a supersession on a stale generation applied")
	}
	if got := statusOf(t, c, "a"); got.State != Registered {
		t.Fatalf("state after ignored supersessions = %v, want registered", got)
	}
	if !c.superseded("a", 1, current) {
		t.Error("a supersession on the current leg was ignored")
	}
	got := statusOf(t, c, "a")
	if got.State != RegistrationFailed {
		t.Errorf("state after supersession = %v, want registration failed", got)
	}
	wantDetail := "registration superseded by another registration under the same identity; this relay is not used until its entry in the configuration file changes or the Broker restarts"
	if got.Detail != wantDetail {
		t.Errorf("detail after supersession = %q, want %q", got.Detail, wantDetail)
	}
	if !current.closed.Load() {
		t.Error("the superseded registration leg was not closed")
	}
	if c.superseded("a", 1, current) {
		t.Error("a supersession applied again after the record stopped")
	}

	_, _, err := c.dialTarget("a.example.net:17444")
	if err == nil || err.Reason != ReasonNone || err.Stopped != StoppedSuperseded {
		t.Fatalf("dialTarget after supersession = %+v, want ReasonNone with StoppedSuperseded", err)
	}
	wantText := "relay a (a.example.net:17444) is not used: its registration was superseded by another registration under the same identity; it is used again when its entry in the configuration file changes or the Broker restarts"
	if err.Error() != wantText {
		t.Errorf("stop error = %q, want %q", err.Error(), wantText)
	}
}

// TestClientDialFailedDetail checks how a dial result updates the detail of an
// entry with registration off.
func TestClientDialFailedDetail(t *testing.T) {
	off, _, _ := newTestClient(t, newFakeSettings(relayEntry("off", "r.example.net:17444", "k", false)), nil)
	off.dialFailed("off", 1, &Error{Reason: Unreachable, Relay: "r.example.net:17444", Name: "off", Cause: errors.New("connection refused")})
	want := "the latest dial through this relay failed: relay unreachable: relay off (r.example.net:17444): connection refused"
	if got := statusOf(t, off, "off"); got.Detail != want {
		t.Errorf("detail = %q, want %q", got.Detail, want)
	}
	off.dialFailed("off", 1, &Error{Reason: Unreachable, Cause: context.Canceled})
	if got := statusOf(t, off, "off"); got.Detail != want {
		t.Errorf("detail after a cancelled dial = %q, want unchanged %q", got.Detail, want)
	}
	off.dialFailed("off", 2, &Error{Reason: Unreachable, Cause: errors.New("late")})
	if got := statusOf(t, off, "off"); got.Detail != want {
		t.Errorf("stale dial failure changed the detail to %q", got.Detail)
	}
	off.dialSucceeded("off", 1)
	if got := statusOf(t, off, "off"); got.Detail != "" {
		t.Errorf("detail after a successful dial = %q, want empty", got.Detail)
	}

	on, _, _ := newTestClient(t, newFakeSettings(relayEntry("on", "r.example.net:17444", "k", true)), nil)
	on.dialFailed("on", 1, &Error{Reason: Unreachable, Cause: errors.New("connection refused")})
	if got := statusOf(t, on, "on"); got.State != Registering || got.Detail != "" {
		t.Errorf("a dial failure changed a registering record to %+v", got)
	}
	if _, _, err := on.dialTarget("r.example.net:17444"); err != nil {
		t.Errorf("a non-limit dial failure set a dial wait: %v", err)
	}
}

// TestClientDialTarget checks the lookup, stop and dial-wait steps.
func TestClientDialTarget(t *testing.T) {
	t.Run("unknown relays", func(t *testing.T) {
		c, _, _ := newTestClient(t, newFakeSettings(relayEntry("home", "relay.example.net:17444", "k", false)), nil)
		_, _, err := c.dialTarget("other.example.net:17444")
		if err == nil || err.Reason != NoKey || err.Name != "" {
			t.Errorf("unconfigured relay = %+v, want NoKey with an empty name", err)
		}
		if err.Relay != "other.example.net:17444" {
			t.Errorf("unconfigured relay's Relay = %q", err.Relay)
		}
		_, _, err = c.dialTarget("not an address")
		if err == nil || err.Reason != NoKey || err.Name != "" {
			t.Errorf("non-canonicalizable relay = %+v, want NoKey with an empty name", err)
		}
		if c.Usable("other.example.net:17444") {
			t.Error("Usable() = true for an unconfigured relay")
		}
	})

	t.Run("different spelling", func(t *testing.T) {
		c, _, _ := newTestClient(t, newFakeSettings(relayEntry("home", "relay.example.net:17444", "k", false)), nil)
		entry, gen, err := c.dialTarget("RELAY.EXAMPLE.NET:17444")
		if err != nil {
			t.Fatalf("dialTarget of another spelling: %v", err)
		}
		if entry.Name != "home" || gen != 1 {
			t.Errorf("dialTarget = (%q, %d), want (home, 1)", entry.Name, gen)
		}
		if !c.Usable("relay.example.net:17444") {
			t.Error("Usable() = false for a configured relay")
		}
	})

	t.Run("stopped after a rejected key", func(t *testing.T) {
		c, _, _ := newTestClient(t, newFakeSettings(relayEntry("home", "relay.example.net:17444", "k", false)), nil)
		c.stop("home", 1, StoppedKeyRejected)
		_, _, err := c.dialTarget("relay.example.net:17444")
		if err == nil || err.Reason != KeyRejected || err.Stopped != StoppedKeyRejected {
			t.Fatalf("dialTarget after a key stop = %+v, want KeyRejected with StoppedKeyRejected", err)
		}
		want := "relay rejected the API key: relay home (relay.example.net:17444) is not used until its entry in the configuration file changes or the Broker restarts"
		if err.Error() != want {
			t.Errorf("stop error = %q, want %q", err.Error(), want)
		}
		if c.Usable("relay.example.net:17444") {
			t.Error("Usable() = true for a stopped relay")
		}
	})

	t.Run("dial wait", func(t *testing.T) {
		c, clock, _ := newTestClient(t, newFakeSettings(relayEntry("home", "relay.example.net:17444", "k", true)), nil)
		c.dialFailed("home", 1, &Error{Reason: UserLimit, Relay: "relay.example.net:17444", Name: "home", RetryAfter: 30 * time.Second})
		_, _, err := c.dialTarget("relay.example.net:17444")
		if err == nil || err.Reason != UserLimit || err.RetryAfter != 30*time.Second {
			t.Fatalf("dialTarget during a wait = %+v, want UserLimit with 30s", err)
		}
		if c.Usable("relay.example.net:17444") {
			t.Error("Usable() = true during a dial wait")
		}
		clock.Advance(10 * time.Second)
		_, _, err = c.dialTarget("relay.example.net:17444")
		if err == nil || err.RetryAfter != 20*time.Second {
			t.Fatalf("dialTarget after 10s = %+v, want the remaining 20s", err)
		}
		clock.Advance(20 * time.Second)
		if _, _, err := c.dialTarget("relay.example.net:17444"); err != nil {
			t.Errorf("dialTarget after the wait = %v, want no error", err)
		}
		if !c.Usable("relay.example.net:17444") {
			t.Error("Usable() = false after the dial wait ended")
		}
	})

	t.Run("after close", func(t *testing.T) {
		c, _, _ := newTestClient(t, newFakeSettings(relayEntry("home", "relay.example.net:17444", "k", false)), nil)
		c.Close()
		if c.Usable("relay.example.net:17444") {
			t.Error("Usable() = true after Close")
		}
		_, _, err := c.dialTarget("relay.example.net:17444")
		if err == nil || err.Reason != Unreachable {
			t.Fatalf("dialTarget after Close = %+v, want Unreachable", err)
		}
		if err.Cause == nil || err.Cause.Error() != "relay client closed" {
			t.Errorf("cause after Close = %v, want %q", err.Cause, "relay client closed")
		}
	})
}

// TestClientAcceptSlots checks the eight accept leg slots and that a stale
// generation does not release one of a fresh record.
func TestClientAcceptSlots(t *testing.T) {
	c, _, _ := newTestClient(t, newFakeSettings(relayEntry("a", "a.example.net:17444", "k", true)), nil)
	for i := 0; i < maxAcceptLegs; i++ {
		if !c.acceptBegin("a", 1) {
			t.Fatalf("acceptBegin %d = false, want true", i+1)
		}
	}
	if c.acceptBegin("a", 1) {
		t.Fatalf("acceptBegin %d = true, want false", maxAcceptLegs+1)
	}
	c.acceptEnd("a", 1)
	if !c.acceptBegin("a", 1) {
		t.Error("acceptBegin after an acceptEnd = false, want true")
	}

	c.Reconfigure([]config.RelayEntry{relayEntry("a", "a.example.net:17444", "k2", true)})
	_, gen, _, _ := c.current("a")
	if gen != 2 {
		t.Fatalf("generation after Reconfigure = %d, want 2", gen)
	}
	if !c.acceptBegin("a", gen) {
		t.Fatal("acceptBegin on the fresh record = false")
	}
	c.acceptEnd("a", 1)
	for i := 0; i < maxAcceptLegs-1; i++ {
		if !c.acceptBegin("a", gen) {
			t.Fatalf("acceptBegin %d on the fresh record = false", i+2)
		}
	}
	if c.acceptBegin("a", gen) {
		t.Error("a stale acceptEnd released a slot of the fresh record")
	}

	for i := 0; i < maxAcceptLegs; i++ {
		c.acceptEnd("a", gen)
	}
	c.stop("a", gen, StoppedKeyRejected)
	if c.acceptBegin("a", gen) {
		t.Error("acceptBegin = true for a stopped record")
	}
}

// TestClientJitter checks the jitter range, the non-positive limit and
// concurrent use.
func TestClientJitter(t *testing.T) {
	c, _, _ := newTestClient(t, newFakeSettings(), nil)
	for i := 0; i < 1000; i++ {
		if d := c.jitter(time.Second); d < 0 || d >= time.Second {
			t.Fatalf("jitter(1s) = %v, want [0, 1s)", d)
		}
	}
	if d := c.jitter(0); d != 0 {
		t.Errorf("jitter(0) = %v, want 0", d)
	}
	if d := c.jitter(-time.Second); d != 0 {
		t.Errorf("jitter(-1s) = %v, want 0", d)
	}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if d := c.jitter(time.Hour); d < 0 || d >= time.Hour {
					t.Errorf("concurrent jitter = %v, want [0, 1h)", d)
					return
				}
			}
		}()
	}
	wg.Wait()
}

// TestClientWorkedExample checks that the events take the worked example's
// record through the states and details of its table.
func TestClientWorkedExample(t *testing.T) {
	c, _, _ := newTestClient(t, newFakeSettings(relayEntry("home", "relay.example.net:17444", "K", true)), nil)
	loops := make(chan string, 4)
	c.startLoop = func(e config.RelayEntry, gen uint64, ctx context.Context) { loops <- e.Name }

	c.Start()
	if got := recvString(t, loops); got != "home" {
		t.Fatalf("Start ran a loop for %q, want home", got)
	}
	if got := statusOf(t, c, "home"); got.State != Registering || got.Detail != "" {
		t.Fatalf("after Start = %+v, want registering with an empty detail", got)
	}

	leg := &clientCloser{}
	if !c.registered("home", 1, leg) {
		t.Fatal("registered did not apply")
	}
	if got := statusOf(t, c, "home"); got.State != Registered || got.Detail != "" {
		t.Fatalf("after registered = %+v, want registered with an empty detail", got)
	}

	n, ok := c.registrationFailed("home", 1, leg, &Error{
		Reason: Unreachable,
		Relay:  "relay.example.net:17444",
		Name:   "home",
		Cause:  errors.New("the relay closed the connection"),
	})
	if !ok || n != 0 {
		t.Fatalf("lost registration = (%d, %v), want (0, true)", n, ok)
	}
	if got := statusOf(t, c, "home"); got.State != Registering || got.Detail != "relay unreachable: the relay closed the connection" {
		t.Fatalf("after a lost registration = %+v, want the closed-connection detail", got)
	}

	if !c.stop("home", 1, StoppedKeyRejected) {
		t.Fatal("stop after a rejected key did not apply")
	}
	wantStopDetail := "relay rejected the API key; this relay is not used until its entry in the configuration file changes or the Broker restarts"
	if got := statusOf(t, c, "home"); got.State != RegistrationFailed || got.Detail != wantStopDetail {
		t.Fatalf("after a rejected key = %+v, want registration failed with the key detail", got)
	}
	if c.Usable("relay.example.net:17444") {
		t.Error("Usable() = true for a stopped relay")
	}
	_, _, err := c.dialTarget("relay.example.net:17444")
	wantError := "relay rejected the API key: relay home (relay.example.net:17444) is not used until its entry in the configuration file changes or the Broker restarts"
	if err == nil || err.Error() != wantError {
		t.Fatalf("dialTarget after a rejected key = %v, want %q", err, wantError)
	}

	c.Reconfigure([]config.RelayEntry{relayEntry("home", "relay.example.net:17444", "K2", true)})
	if got := recvString(t, loops); got != "home" {
		t.Fatalf("Reconfigure ran a loop for %q, want home", got)
	}
	_, gen, _, _ := c.current("home")
	if gen != 2 {
		t.Fatalf("generation after Reconfigure = %d, want 2", gen)
	}
	if got := statusOf(t, c, "home"); got.State != Registering || got.Detail != "" {
		t.Fatalf("after Reconfigure = %+v, want registering with an empty detail", got)
	}
	if c.stop("home", 1, StoppedKeyRejected) {
		t.Error("a rejected key from generation 1 stopped generation 2")
	}
	if got := statusOf(t, c, "home"); got.State != Registering {
		t.Errorf("state after the stale stop = %v, want registering", got.State)
	}

	if !c.registered("home", gen, &clientCloser{}) {
		t.Fatal("registered did not apply to generation 2")
	}
	if got := statusOf(t, c, "home"); got.State != Registered {
		t.Errorf("after registering generation 2 = %v, want registered", got.State)
	}
}

// TestClientNoAPIKeyInDetails checks that no state detail or error carries the
// API key.
func TestClientNoAPIKeyInDetails(t *testing.T) {
	const apiKey = "super-secret-api-key"
	c, _, _ := newTestClient(t, newFakeSettings(
		relayEntry("home", "relay.example.net:17444", apiKey, true),
		relayEntry("off", "relay2.example.net:17444", apiKey, false),
	), nil)
	c.registrationFailed("home", 1, nil, &Error{Reason: Unreachable, Relay: "relay.example.net:17444", Name: "home", Cause: errors.New("boom")})
	c.stop("home", 1, StoppedKeyRejected)
	c.dialFailed("off", 1, &Error{Reason: UserLimit, Relay: "relay2.example.net:17444", Name: "off", RetryAfter: time.Second})

	for _, state := range c.States() {
		if strings.Contains(state.Detail, apiKey) {
			t.Errorf("detail for %q carries the API key", state.Name)
		}
	}
	if _, _, err := c.dialTarget("relay.example.net:17444"); err != nil && strings.Contains(err.Error(), apiKey) {
		t.Errorf("dial error carries the API key: %v", err)
	}
}

// TestClientClose checks that Close cancels every context, closes legs, waits
// for spawned goroutines, is idempotent and refuses later spawns.
func TestClientClose(t *testing.T) {
	c, _, _ := newTestClient(t, newFakeSettings(
		relayEntry("a", "a.example.net:17444", "k", true),
		relayEntry("b", "b.example.net:17444", "k", false),
	), nil)
	_, _, ctxA, _ := c.current("a")
	_, _, ctxB, _ := c.current("b")
	leg := &clientCloser{}
	if !c.registered("a", 1, leg) {
		t.Fatal("registered did not apply")
	}

	release := make(chan struct{})
	finished := make(chan struct{})
	if !c.spawn(func() { <-release; close(finished) }) {
		t.Fatal("spawn before Close returned false")
	}
	close(release)
	c.Close()

	waitClosed(t, ctxA, "record a's context")
	waitClosed(t, ctxB, "record b's context")
	select {
	case <-finished:
	default:
		t.Error("Close returned before a spawned goroutine finished")
	}
	if !leg.closed.Load() {
		t.Error("Close did not close a registration leg")
	}
	if c.spawn(func() { t.Error("spawned function ran after Close") }) {
		t.Error("spawn after Close returned true")
	}
	c.Close()
}

// TestClientCloseDropsRegistration checks that Close leaves no relay in the
// registered state: a closed client holds no registration anywhere, so
// AnyRegistered is false and States returns nothing.
func TestClientCloseDropsRegistration(t *testing.T) {
	c, _, _ := newTestClient(t, newFakeSettings(
		relayEntry("home", "relay.example.net:17444", "k", true),
		relayEntry("off", "relay2.example.net:17444", "k", false),
	), nil)
	if !c.registered("home", 1, &clientCloser{}) {
		t.Fatal("registered did not apply")
	}
	if !c.AnyRegistered() {
		t.Fatal("AnyRegistered() = false before Close")
	}

	c.Close()

	if c.AnyRegistered() {
		t.Error("AnyRegistered() = true after Close")
	}
	states := c.States()
	for _, s := range states {
		if s.State == Registered {
			t.Errorf("relay %q is registered after Close", s.Name)
		}
	}
	if len(states) != 0 {
		t.Errorf("States() returned %d records after Close, want none", len(states))
	}
}
