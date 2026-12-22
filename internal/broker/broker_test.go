package broker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/runlog"
	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestNewRejectsServerOptionsCreds checks that New refuses Deps.ServerOptions
// that replace the process-credential handshake, while accepting other options.
func TestNewRejectsServerOptionsCreds(t *testing.T) {
	for name, opt := range map[string]grpc.ServerOption{
		"replacement": grpc.Creds(insecure.NewCredentials()),
		"nil":         grpc.Creds(nil),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := New(Deps{
				Config:        newFakeConfig(t.TempDir()),
				Topics:        newFakeTopics(),
				ServerOptions: []grpc.ServerOption{opt},
			})
			if err == nil {
				t.Fatal("New accepted Deps.ServerOptions containing grpc.Creds")
			}
			if !strings.Contains(err.Error(), "credentials") {
				t.Errorf("New error = %q, want it to name the credentials option", err)
			}
		})
	}

	// Other options must still be accepted; the rejection targets credentials
	// only.
	b, err := New(Deps{
		Config: newFakeConfig(t.TempDir()),
		Topics: newFakeTopics(),
		ServerOptions: []grpc.ServerOption{
			grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
				return handler(ctx, req)
			}),
		},
	})
	if err != nil {
		t.Fatalf("New rejected a non-credentials ServerOption: %v", err)
	}
	b.Stop()
}

func errorDetailOf(t *testing.T, err error) *localpb.ErrorDetail {
	t.Helper()
	if err == nil {
		t.Fatal("errorDetailOf: nil error")
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("errorDetailOf: %v is not a gRPC status error", err)
	}
	var found []*localpb.ErrorDetail
	for _, detail := range st.Details() {
		if d, ok := detail.(*localpb.ErrorDetail); ok {
			found = append(found, d)
		}
	}
	if len(found) != 1 {
		t.Fatalf("errorDetailOf: %v carries %d *localpb.ErrorDetail values, want exactly 1", err, len(found))
	}
	return found[0]
}

// TestFakeConfigSecretKey checks that the fake reports a secret key as set
// without returning its value.
func TestFakeConfigSecretKey(t *testing.T) {
	f := newFakeConfig(t.TempDir())
	f.secretKeys["pairing.static_key"] = true
	f.values["pairing.static_key"] = config.Value{Kind: config.KindSecret, String: "K1"}

	v, err := f.Get("pairing.static_key")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if v.Kind != config.KindSecret {
		t.Errorf("Kind = %v, want KindSecret", v.Kind)
	}
	if !v.SecretIsSet {
		t.Error("SecretIsSet = false, want true")
	}
	if v.String != "" {
		t.Errorf("String = %q, want the secret value hidden", v.String)
	}
}

// TestFakeConfigSetReturnsOld checks that the fake records the Set call and
// returns the previous value.
func TestFakeConfigSetReturnsOld(t *testing.T) {
	f := newFakeConfig(t.TempDir())
	actor := config.Actor{Account: "alice", Agent: "w@hostA"}
	newValue := config.Value{Kind: config.KindString, String: "hostB"}

	old, err := f.Set(actor, "broker.alias", newValue)
	if err != nil {
		t.Fatalf("Set: %v", err)
	}
	if old.String != "hostA" {
		t.Errorf("old value = %q, want %q", old.String, "hostA")
	}
	if len(f.setCalls) == 0 {
		t.Fatal("Set recorded no call")
	}
	last := f.setCalls[len(f.setCalls)-1]
	if last.Actor != actor {
		t.Errorf("recorded actor = %+v, want %+v", last.Actor, actor)
	}
	if last.Key != "broker.alias" {
		t.Errorf("recorded key = %q, want %q", last.Key, "broker.alias")
	}
	if !reflect.DeepEqual(last.Value, newValue) {
		t.Errorf("recorded value = %+v, want %+v", last.Value, newValue)
	}

	stored, err := f.Get("broker.alias")
	if err != nil {
		t.Fatalf("Get after Set: %v", err)
	}
	if stored.String != "hostB" {
		t.Errorf("stored value = %q, want %q", stored.String, "hostB")
	}
}

// TestFakeConfigSetErrShortCircuits checks that a failed Set is returned
// without running subscribers or changing the value.
func TestFakeConfigSetErrShortCircuits(t *testing.T) {
	f := newFakeConfig(t.TempDir())
	wantErr := errors.New("injected set failure")
	f.setErr = wantErr
	called := 0
	f.Subscribe("broker.alias", func(old, new config.Value) { called++ })

	_, err := f.Set(config.Actor{Account: "alice"}, "broker.alias",
		config.Value{Kind: config.KindString, String: "hostB"})
	if !errors.Is(err, wantErr) {
		t.Fatalf("Set error = %v, want %v", err, wantErr)
	}
	if called != 0 {
		t.Errorf("subscriber ran %d times, want 0", called)
	}
	stored, err := f.Get("broker.alias")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if stored.String != "hostA" {
		t.Errorf("value after failed Set = %q, want %q", stored.String, "hostA")
	}
}

// TestFakeConfigReadAuditSince checks that ReadAudit filters by time and
// returns an injected read error.
func TestFakeConfigReadAuditSince(t *testing.T) {
	f := newFakeConfig(t.TempDir())
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 3; i++ {
		f.Audit(config.Event{Time: base.Add(time.Duration(i) * time.Minute), Event: config.EventConfigSet})
	}

	events, err := f.ReadAudit(base.Add(time.Minute), 0)
	if err != nil {
		t.Fatalf("ReadAudit: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("ReadAudit returned %d events, want 2", len(events))
	}
	if !events[0].Time.Equal(base.Add(time.Minute)) || !events[1].Time.Equal(base.Add(2*time.Minute)) {
		t.Errorf("ReadAudit times = %v, %v, want the second and third events", events[0].Time, events[1].Time)
	}

	events, err = f.ReadAudit(base, 1)
	if err != nil {
		t.Fatalf("ReadAudit with a limit: %v", err)
	}
	if len(events) != 1 || !events[0].Time.Equal(base.Add(2*time.Minute)) {
		t.Errorf("ReadAudit with limit 1 = %v, want the newest event", events)
	}
	if f.readAuditLimit != 1 {
		t.Errorf("ReadAudit received limit %d, want 1", f.readAuditLimit)
	}

	wantErr := errors.New("injected read failure")
	f.readAuditErr = wantErr
	events, err = f.ReadAudit(base, 0)
	if !errors.Is(err, wantErr) {
		t.Fatalf("ReadAudit error = %v, want %v", err, wantErr)
	}
	if events != nil {
		t.Errorf("ReadAudit returned %d events with an error, want none", len(events))
	}
}

// TestFakeConfigFireHelpers checks that the fire helpers deliver old and new
// values to subscribers without changing stored values.
func TestFakeConfigFireHelpers(t *testing.T) {
	f := newFakeConfig(t.TempDir())

	var keyCalls [][2]config.Value
	f.Subscribe("broker.alias", func(old, new config.Value) {
		keyCalls = append(keyCalls, [2]config.Value{old, new})
	})
	var advertisedCalls [][2][]config.AdvertisedAddr
	f.SubscribeAdvertised(func(old, new []config.AdvertisedAddr) {
		advertisedCalls = append(advertisedCalls, [2][]config.AdvertisedAddr{old, new})
	})

	oldValue := config.Value{Kind: config.KindString, String: "old"}
	newValue := config.Value{Kind: config.KindString, String: "new"}
	f.fireKey("broker.alias", oldValue, newValue)

	oldAddrs := []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: "10.0.0.1:7000"}}
	newAddrs := []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: "10.0.0.2:7000"}}
	f.fireAdvertised(oldAddrs, newAddrs)

	if len(keyCalls) != 1 {
		t.Fatalf("key callback ran %d times, want 1", len(keyCalls))
	}
	if !reflect.DeepEqual(keyCalls[0][0], oldValue) || !reflect.DeepEqual(keyCalls[0][1], newValue) {
		t.Errorf("key callback saw %+v, want %+v then %+v", keyCalls[0], oldValue, newValue)
	}
	if len(advertisedCalls) != 1 {
		t.Fatalf("advertised callback ran %d times, want 1", len(advertisedCalls))
	}
	if !reflect.DeepEqual(advertisedCalls[0][0], oldAddrs) || !reflect.DeepEqual(advertisedCalls[0][1], newAddrs) {
		t.Errorf("advertised callback saw %+v, want %+v then %+v", advertisedCalls[0], oldAddrs, newAddrs)
	}
	if !reflect.DeepEqual(f.subscribedKeys, []string{"broker.alias"}) {
		t.Errorf("subscribedKeys = %v, want [broker.alias]", f.subscribedKeys)
	}

	stored, err := f.Get("broker.alias")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if stored.String != "hostA" {
		t.Errorf("stored value after fireKey = %q, want %q", stored.String, "hostA")
	}
}

func stringValue(s string) config.Value {
	return config.Value{Kind: config.KindString, String: s}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// fakeClock is a Clock whose time only moves through Advance. Callbacks run
// synchronously, in deadline order, outside the clock's lock.
type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	seq     int
	created int
	timers  []*fakeTimer
	changed chan struct{}
}

type fakeTimer struct {
	clock   *fakeClock
	at      time.Time
	seq     int
	f       func()
	stopped bool
	fired   bool
}

func newFakeClock(now time.Time) *fakeClock {
	return &fakeClock{now: now, changed: make(chan struct{})}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) AfterFunc(d time.Duration, f func()) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTimer{clock: c, at: c.now.Add(d), seq: c.seq, f: f}
	c.seq++
	c.created++
	c.timers = append(c.timers, t)
	c.notifyLocked()
	return t
}

func (c *fakeClock) createdTimers() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.created
}

func (c *fakeClock) pendingTimers() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, t := range c.timers {
		if !t.stopped && !t.fired {
			n++
		}
	}
	return n
}

// pendingTimerAt reports whether a timer that has not fired or been stopped is
// scheduled for at.
func (c *fakeClock) pendingTimerAt(at time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pendingTimerAtLocked(at)
}

func (c *fakeClock) pendingTimerAtLocked(at time.Time) bool {
	for _, t := range c.timers {
		if !t.stopped && !t.fired && t.at.Equal(at) {
			return true
		}
	}
	return false
}

// WaitTimerAt blocks until a timer that has not fired or been stopped is
// registered for at, failing the test once eventTimeout passes.
func (c *fakeClock) WaitTimerAt(t testing.TB, at time.Time) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		c.mu.Lock()
		found := c.pendingTimerAtLocked(at)
		changed := c.changed
		if changed == nil {
			changed = make(chan struct{})
			c.changed = changed
		}
		c.mu.Unlock()
		if found {
			return
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("timed out waiting for a timer at %v", at)
		}
		select {
		case <-changed:
		case <-time.After(remaining):
		}
	}
}

// notifyLocked wakes every waiter. The caller must hold c.mu.
func (c *fakeClock) notifyLocked() {
	if c.changed != nil {
		close(c.changed)
	}
	c.changed = make(chan struct{})
}

// createdTimersAt reports how many timers the fake clock has created for at,
// including stopped ones.
func (c *fakeClock) createdTimersAt(at time.Time) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, t := range c.timers {
		if t.at.Equal(at) {
			n++
		}
	}
	return n
}

func (t *fakeTimer) Stop() bool {
	c := t.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	if t.stopped || t.fired {
		return false
	}
	t.stopped = true
	c.notifyLocked()
	return true
}

// Advance moves the clock forward and runs every due callback, earliest deadline
// first.
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	due := make([]*fakeTimer, 0, len(c.timers))
	keep := c.timers[:0]
	for _, t := range c.timers {
		if t.stopped || t.fired {
			continue
		}
		if t.at.After(now) {
			keep = append(keep, t)
			continue
		}
		t.fired = true
		due = append(due, t)
	}
	c.timers = keep
	c.notifyLocked()
	c.mu.Unlock()

	sort.SliceStable(due, func(i, j int) bool {
		if due[i].at.Equal(due[j].at) {
			return due[i].seq < due[j].seq
		}
		return due[i].at.Before(due[j].at)
	})
	for _, t := range due {
		t.f()
	}
}

// TestFakeClockWaitTimerAt checks that WaitTimerAt waits for a pending timer at
// the requested deadline and ignores one at another deadline.
func TestFakeClockWaitTimerAt(t *testing.T) {
	start := time.Unix(0, 0)
	clock := newFakeClock(start)
	clock.AfterFunc(time.Second, func() {})

	done := make(chan struct{})
	go func() {
		clock.WaitTimerAt(t, start.Add(2*time.Second))
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("WaitTimerAt returned before a timer at the requested deadline was registered")
	case <-time.After(20 * time.Millisecond):
	}

	clock.AfterFunc(2*time.Second, func() {})
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("WaitTimerAt did not return once the timer was registered")
	}
}

type fakeLoadCall struct {
	Mode           config.Mode
	ListenOverride string
}

type setCall struct {
	Actor config.Actor
	Key   string
	Value config.Value
}

// relayUnknownError carries the configuration package's unknown-relay message
// for the entry "home" and matches config.ErrUnknownRelay.
type relayUnknownError struct{}

func (relayUnknownError) Error() string {
	return `relay entry "home" does not exist in /fake/relays.yaml; add it with peers relay add home`
}

func (relayUnknownError) Unwrap() error { return config.ErrUnknownRelay }

// relayReadOnlyError carries a relay entry Set refusal and matches
// config.ErrRelayEntryReadOnly.
type relayReadOnlyError struct{ text string }

func (e relayReadOnlyError) Error() string { return e.text }

func (e relayReadOnlyError) Unwrap() error { return config.ErrRelayEntryReadOnly }

// fakeConfig implements ConfigSource without touching the process-wide config
// singleton.
type fakeConfig struct {
	mu              sync.Mutex
	runtime         string
	runtimeFallback *config.RuntimeDirFallback
	lockPath        string
	lockCandidates  []string

	values         map[string]config.Value
	getErrs        map[string]error
	secretKeys     map[string]bool
	validators     map[string][]func(old, new config.Value) error
	subscribers    map[string][]func(old, new config.Value)
	advertised     []func(old, new []config.AdvertisedAddr)
	advertisedList []config.AdvertisedAddr
	relays         []config.RelayEntry
	obsoleteKeys   []string
	relaySubs      []func(old, new []config.RelayEntry)
	fingerprint    [][32]byte
	audits         []config.Event
	setActors      []config.Actor
	setCalls       []setCall
	getCalls       int
	parseCalls     int

	subscribedKeys []string
	configFile     string
	digest         string
	relaysDigest   string
	ignoredRelays  string

	loads        []fakeLoadCall
	loadErr      error
	probeErr     error
	lowPortErr   error
	setErr       error
	parseErr     error
	readAuditErr error
	// readAuditLimit is the limit the last ReadAudit call received.
	readAuditLimit int
	closeCount     int

	embeddedLoads []config.EmbeddedOptions
	sourceCalls   []string
	dataDirSystem string
	dataDirUser   string
	dataDirErr    error
}

var _ ConfigSource = (*fakeConfig)(nil)

func newFakeConfig(runtimeDir string) *fakeConfig {
	f := &fakeConfig{
		runtime:     runtimeDir,
		lockPath:    runtimeDir + "/broker.lock",
		values:      make(map[string]config.Value),
		getErrs:     make(map[string]error),
		secretKeys:  make(map[string]bool),
		validators:  make(map[string][]func(old, new config.Value) error),
		subscribers: make(map[string][]func(old, new config.Value)),
		configFile:  "/fake/config.yaml",
	}
	f.values["broker.alias"] = config.Value{Kind: config.KindString, String: "hostA"}
	f.values["broker.offline"] = config.Value{Kind: config.KindBool, Bool: false}
	f.values["broker.listen"] = config.Value{Kind: config.KindString}
	f.values["broker.max_agents_per_account"] = config.Value{Kind: config.KindInt, Int: 256}
	f.values["broker.session_scan_interval"] = config.Value{Kind: config.KindDuration, Duration: 30 * time.Second}
	f.values["topics.auto_join"] = config.Value{Kind: config.KindBool, Bool: true}
	f.values["log.level"] = config.Value{Kind: config.KindString, String: "info"}
	return f
}

func (f *fakeConfig) setValue(key string, v config.Value) {
	f.mu.Lock()
	old := f.values[key]
	f.values[key] = v
	callbacks := append([]func(old, new config.Value){}, f.subscribers[key]...)
	f.mu.Unlock()
	for _, cb := range callbacks {
		cb(old, v)
	}
}

func (f *fakeConfig) setLoadErr(err error) {
	f.mu.Lock()
	f.loadErr = err
	f.mu.Unlock()
}

func (f *fakeConfig) LoadCalls() []fakeLoadCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeLoadCall(nil), f.loads...)
}

func (f *fakeConfig) LoadEmbedded(o config.EmbeddedOptions) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.embeddedLoads = append(f.embeddedLoads, o)
	f.sourceCalls = append(f.sourceCalls, "LoadEmbedded")
	return f.loadErr
}

func (f *fakeConfig) embeddedLoadCalls() []config.EmbeddedOptions {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]config.EmbeddedOptions(nil), f.embeddedLoads...)
}

func (f *fakeConfig) FlushAudit() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sourceCalls = append(f.sourceCalls, "FlushAudit")
}

func (f *fakeConfig) BrokerDataDirs() (system, user string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dataDirSystem, f.dataDirUser, f.dataDirErr
}

func (f *fakeConfig) sourceCallOrder() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.sourceCalls...)
}

func (f *fakeConfig) CloseCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closeCount
}

func (f *fakeConfig) CheckRuntimeDir() error { return nil }

func (f *fakeConfig) AccountLock() string { return f.lockPath }

func (f *fakeConfig) AccountLockCandidates() []string {
	if len(f.lockCandidates) > 0 {
		return f.lockCandidates
	}
	return []string{f.lockPath}
}

func (f *fakeConfig) Load(mode config.Mode, listenOverride string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.loads = append(f.loads, fakeLoadCall{Mode: mode, ListenOverride: listenOverride})
	return f.loadErr
}

func (f *fakeConfig) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closeCount++
	f.sourceCalls = append(f.sourceCalls, "Close")
}

func (f *fakeConfig) Paths() config.PathSet {
	f.mu.Lock()
	defer f.mu.Unlock()
	return config.PathSet{
		RuntimeDir:         f.runtime,
		RuntimeDirFallback: f.runtimeFallback,
		ConfigFile:         f.configFile,
	}
}

func (f *fakeConfig) Get(key string) (config.Value, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getCalls++
	if err, ok := f.getErrs[key]; ok {
		return config.Value{}, err
	}
	if f.secretKeys[key] {
		return config.Value{Kind: config.KindSecret, SecretIsSet: f.values[key].String != ""}, nil
	}
	v, ok := f.values[key]
	if !ok {
		return config.Value{}, fmt.Errorf("%w: %s", config.ErrUnknownKey, key)
	}
	return copyValue(v), nil
}

func (f *fakeConfig) All() []config.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	keys := make([]string, 0, len(f.values))
	for k := range f.values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]config.Entry, 0, len(keys))
	for _, k := range keys {
		out = append(out, config.Entry{Key: k, Value: copyValue(f.values[k])})
	}
	return out
}

func (f *fakeConfig) Set(actor config.Actor, key string, v config.Value) (config.Value, error) {
	f.mu.Lock()
	f.setCalls = append(f.setCalls, setCall{Actor: actor, Key: key, Value: copyValue(v)})
	if f.setErr != nil {
		err := f.setErr
		f.mu.Unlock()
		return config.Value{}, err
	}
	old, ok := f.values[key]
	if !ok {
		f.mu.Unlock()
		return config.Value{}, fmt.Errorf("%w: %s", config.ErrUnknownKey, key)
	}
	for _, check := range f.validators[key] {
		if err := check(old, v); err != nil {
			f.mu.Unlock()
			return config.Value{}, fmt.Errorf("%w: %v", config.ErrInvalidValue, err)
		}
	}
	f.values[key] = v
	f.setActors = append(f.setActors, actor)
	callbacks := append([]func(old, new config.Value){}, f.subscribers[key]...)
	f.mu.Unlock()

	for _, cb := range callbacks {
		cb(old, v)
	}
	return old, nil
}

func (f *fakeConfig) ParseValue(key, text string) (config.Value, error) {
	f.mu.Lock()
	f.parseCalls++
	err := f.parseErr
	f.mu.Unlock()
	if err != nil {
		return config.Value{}, err
	}
	return config.ParseValue(key, text)
}

func (f *fakeConfig) Validate(key string, check func(old, new config.Value) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.validators[key] = append(f.validators[key], check)
}

func (f *fakeConfig) ProbeListen(string) error { return f.probeErr }

func (f *fakeConfig) CheckLowPort() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lowPortErr
}

func (f *fakeConfig) Subscribe(key string, onChange func(old, new config.Value)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.subscribedKeys = append(f.subscribedKeys, key)
	f.subscribers[key] = append(f.subscribers[key], onChange)
}

func (f *fakeConfig) setValueQuietly(key string, v config.Value) {
	f.mu.Lock()
	f.values[key] = v
	f.mu.Unlock()
}

func (f *fakeConfig) fireKey(key string, old, new config.Value) {
	f.mu.Lock()
	callbacks := append([]func(old, new config.Value){}, f.subscribers[key]...)
	f.mu.Unlock()
	for _, cb := range callbacks {
		cb(old, new)
	}
}

func (f *fakeConfig) fireAdvertised(old, new []config.AdvertisedAddr) {
	f.mu.Lock()
	callbacks := append([]func(old, new []config.AdvertisedAddr){}, f.advertised...)
	f.mu.Unlock()
	for _, cb := range callbacks {
		cb(old, new)
	}
}

func (f *fakeConfig) SubscribeAdvertised(onChange func(old, new []config.AdvertisedAddr)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.advertised = append(f.advertised, onChange)
}

func (f *fakeConfig) Advertised() []config.AdvertisedAddr {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]config.AdvertisedAddr(nil), f.advertisedList...)
}

func (f *fakeConfig) setAdvertised(addrs []config.AdvertisedAddr) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.advertisedList = append([]config.AdvertisedAddr(nil), addrs...)
}

func (f *fakeConfig) Relays() []config.RelayEntry {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]config.RelayEntry(nil), f.relays...)
}

func (f *fakeConfig) ObsoleteKeys() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.obsoleteKeys...)
}

func (f *fakeConfig) setObsoleteKeys(keys ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.obsoleteKeys = append([]string(nil), keys...)
}

func (f *fakeConfig) SubscribeRelays(onChange func(old, new []config.RelayEntry)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.relaySubs = append(f.relaySubs, onChange)
}

func (f *fakeConfig) SetLocalFingerprint(fp [32]byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fingerprint = append(f.fingerprint, fp)
}

func (f *fakeConfig) setRelays(entries []config.RelayEntry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.relays = append([]config.RelayEntry(nil), entries...)
}

func (f *fakeConfig) fireRelays(old, new []config.RelayEntry) {
	f.mu.Lock()
	callbacks := append([]func(old, new []config.RelayEntry){}, f.relaySubs...)
	f.mu.Unlock()
	for _, cb := range callbacks {
		cb(old, new)
	}
}

func (f *fakeConfig) fingerprintCalls() [][32]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][32]byte(nil), f.fingerprint...)
}

func (f *fakeConfig) relaySubscriberCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.relaySubs)
}

func (f *fakeConfig) Audit(e config.Event) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.audits = append(f.audits, e)
}

func (f *fakeConfig) ConfigDigest() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.digest
}

func (f *fakeConfig) RelaysDigest() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.relaysDigest
}

func (f *fakeConfig) IgnoredRelaysSection() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ignoredRelays
}

func (f *fakeConfig) setDigests(configDigest, relaysDigest, ignoredRelays string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.digest = configDigest
	f.relaysDigest = relaysDigest
	f.ignoredRelays = ignoredRelays
}

func (f *fakeConfig) ReadAudit(since time.Time, limit int) ([]config.Event, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.readAuditLimit = limit
	if f.readAuditErr != nil {
		return nil, f.readAuditErr
	}
	var out []config.Event
	for _, e := range f.audits {
		if !e.Time.Before(since) {
			out = append(out, e)
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[len(out)-limit:]
	}
	return out, nil
}

func copyValue(v config.Value) config.Value {
	if v.Strings != nil {
		v.Strings = append([]string(nil), v.Strings...)
	}
	return v
}

type topicCall struct {
	Method   string // "join", "leave", "leave_all" or "agent_changed"
	Agent    AgentID
	Name     string
	PrevName string
	Ref      string
	Status   string
}

// fakeRosterState is one peer's roster availability in fakeTopics: a nil ready
// channel means no link is established, and retained reports a kept roster.
type fakeRosterState struct {
	ready    <-chan struct{}
	retained bool
}

type fakeTopics struct {
	mu           sync.Mutex
	members      map[AgentID]map[string]bool
	introduced   map[AgentID]bool
	roster       map[AgentID]Member
	remote       map[[32]byte][]Member
	remoteShared map[[32]byte]map[string][]string
	rosterStates map[[32]byte]fakeRosterState
	readyClosed  chan struct{}
	joinErrs     map[string]error
	leaveErrs    map[string]error
	calls        []topicCall
	notify       chan struct{}

	// blockAgentChanged, when set, makes AgentChanged signal
	// agentChangedEntered and then wait for blockAgentChanged to close before
	// recording the call.
	blockAgentChanged   chan struct{}
	agentChangedEntered chan struct{}

	// onJoin and onLeave, when set, run after the call is recorded and
	// outside the fake's lock, so a test can block or observe the call order.
	onJoin  func(AgentID, string)
	onLeave func(AgentID, string)
}

var _ TopicTable = (*fakeTopics)(nil)

func newFakeTopics() *fakeTopics {
	closed := make(chan struct{})
	close(closed)
	return &fakeTopics{
		members:      make(map[AgentID]map[string]bool),
		introduced:   make(map[AgentID]bool),
		roster:       make(map[AgentID]Member),
		remote:       make(map[[32]byte][]Member),
		remoteShared: make(map[[32]byte]map[string][]string),
		rosterStates: make(map[[32]byte]fakeRosterState),
		readyClosed:  closed,
		joinErrs:     make(map[string]error),
		leaveErrs:    make(map[string]error),
		notify:       make(chan struct{}, 64),
	}
}

// RosterReady returns the peer's roster-readiness channel; an unset peer has
// its roster ready.
func (f *fakeTopics) RosterReady(peer peerID) <-chan struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s, ok := f.rosterStates[[32]byte(peer)]; ok {
		return s.ready
	}
	return f.readyClosed
}

// HasRetainedRoster reports whether the peer has a retained roster.
func (f *fakeTopics) HasRetainedRoster(peer peerID) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.rosterStates[[32]byte(peer)].retained
}

// setRosterState sets one peer's roster readiness and retained flag.
func (f *fakeTopics) setRosterState(peer peerID, ready <-chan struct{}, retained bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rosterStates[[32]byte(peer)] = fakeRosterState{ready: ready, retained: retained}
}

func (f *fakeTopics) record(c topicCall) {
	f.calls = append(f.calls, c)
	select {
	case f.notify <- struct{}{}:
	default:
	}
}

func (f *fakeTopics) Join(agent AgentID, name string) error {
	f.mu.Lock()
	f.record(topicCall{Method: "join", Agent: agent, Name: name})
	hook := f.onJoin
	f.mu.Unlock()
	if hook != nil {
		hook(agent, name)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if name == "" {
		return ErrInvalidTopicName
	}
	if err, ok := f.joinErrs[name]; ok {
		return err
	}
	if !f.introduced[agent] {
		return ErrUnknownAgent
	}
	if f.members[agent] == nil {
		f.members[agent] = make(map[string]bool)
	}
	f.members[agent][name] = true
	return nil
}

func (f *fakeTopics) Leave(agent AgentID, name string) error {
	f.mu.Lock()
	f.record(topicCall{Method: "leave", Agent: agent, Name: name})
	hook := f.onLeave
	f.mu.Unlock()
	if hook != nil {
		hook(agent, name)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if name == "" {
		return ErrInvalidTopicName
	}
	if err, ok := f.leaveErrs[name]; ok {
		return err
	}
	delete(f.members[agent], name)
	return nil
}

// setJoinLeaveHooks sets callbacks that run after Join or Leave records its
// call, outside the fake's lock.
func (f *fakeTopics) setJoinLeaveHooks(onJoin, onLeave func(AgentID, string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onJoin = onJoin
	f.onLeave = onLeave
}

// JoinLeaveCalls returns the join and leave calls in the order they were made,
// with other topic calls omitted.
func (f *fakeTopics) JoinLeaveCalls() []topicCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []topicCall
	for _, c := range f.calls {
		if c.Method == "join" || c.Method == "leave" {
			out = append(out, c)
		}
	}
	return out
}

func (f *fakeTopics) LeaveAll(agent AgentID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(topicCall{Method: "leave_all", Agent: agent})
	delete(f.members, agent)
	delete(f.introduced, agent)
}

func (f *fakeTopics) TopicsOf(agent AgentID) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.topicsOfLocked(agent)
}

func (f *fakeTopics) topicsOfLocked(agent AgentID) []string {
	topics := make([]string, 0, len(f.members[agent]))
	for name := range f.members[agent] {
		topics = append(topics, name)
	}
	sort.Strings(topics)
	return topics
}

func (f *fakeTopics) AgentChanged(agent AgentID, m Member) {
	if f.agentChangedEntered != nil {
		select {
		case f.agentChangedEntered <- struct{}{}:
		default:
		}
	}
	if f.blockAgentChanged != nil {
		<-f.blockAgentChanged
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.introduced[agent] = true
	f.roster[agent] = m
	f.record(topicCall{Method: "agent_changed", Agent: agent, Name: m.Name, PrevName: m.PrevName, Ref: m.Ref, Status: m.Status})
}

func (f *fakeTopics) Visible(local AgentID, other VisibleAgent) ([]string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if other.Local != "" {
		shared := intersect(f.topicsOfLocked(local), f.topicsOfLocked(other.Local))
		return shared, len(shared) > 0
	}
	shared := append([]string(nil), f.remoteShared[other.Peer][other.Member.Name]...)
	sort.Strings(shared)
	return shared, len(shared) > 0
}

func (f *fakeTopics) VisibleAgents(local AgentID) []VisibleAgent {
	f.mu.Lock()
	defer f.mu.Unlock()

	ids := make([]AgentID, 0, len(f.members))
	for id := range f.members {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	var out []VisibleAgent
	for _, id := range ids {
		if id == local {
			continue
		}
		shared := intersect(f.topicsOfLocked(local), f.topicsOfLocked(id))
		if len(shared) == 0 {
			continue
		}
		out = append(out, VisibleAgent{Local: id, Member: f.roster[id], Shared: shared})
	}

	peers := make([][32]byte, 0, len(f.remote))
	for fp := range f.remote {
		peers = append(peers, fp)
	}
	sort.Slice(peers, func(i, j int) bool {
		return bytes.Compare(peers[i][:], peers[j][:]) < 0
	})
	for _, fp := range peers {
		for _, m := range f.remote[fp] {
			shared := append([]string(nil), f.remoteShared[fp][m.Name]...)
			sort.Strings(shared)
			out = append(out, VisibleAgent{Peer: fp, Member: m, Shared: shared})
		}
	}
	return out
}

func (f *fakeTopics) RemoteMembers(peer [32]byte) []Member {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Member(nil), f.remote[peer]...)
}

func (f *fakeTopics) SetRemote(peer [32]byte, members []Member, shared map[string][]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.remote[peer] = append([]Member(nil), members...)
	f.remoteShared[peer] = make(map[string][]string, len(shared))
	for name, topics := range shared {
		f.remoteShared[peer][name] = append([]string(nil), topics...)
	}
}

func (f *fakeTopics) FailJoin(name string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.joinErrs[name] = err
}

func (f *fakeTopics) FailLeave(name string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.leaveErrs[name] = err
}

func (f *fakeTopics) Calls() []topicCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]topicCall(nil), f.calls...)
}

func (f *fakeTopics) callsOf(method string) []topicCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []topicCall
	for _, c := range f.calls {
		if c.Method == method {
			out = append(out, c)
		}
	}
	return out
}

func (f *fakeTopics) JoinCalls() []topicCall         { return f.callsOf("join") }
func (f *fakeTopics) LeaveCalls() []topicCall        { return f.callsOf("leave") }
func (f *fakeTopics) LeaveAllCalls() []topicCall     { return f.callsOf("leave_all") }
func (f *fakeTopics) AgentChangedCalls() []topicCall { return f.callsOf("agent_changed") }

func (f *fakeTopics) Roster(agent AgentID) (Member, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	m, ok := f.roster[agent]
	return m, ok
}

func (f *fakeTopics) LastAgentChanged(agent AgentID) (topicCall, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := len(f.calls) - 1; i >= 0; i-- {
		c := f.calls[i]
		if c.Method == "agent_changed" && c.Agent == agent {
			return c, true
		}
	}
	return topicCall{}, false
}

func (f *fakeTopics) ResetCalls() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = nil
}

func intersect(a, b []string) []string {
	inB := make(map[string]bool, len(b))
	for _, s := range b {
		inB[s] = true
	}
	shared := make([]string, 0, len(a))
	for _, s := range a {
		if inB[s] {
			shared = append(shared, s)
		}
	}
	sort.Strings(shared)
	return shared
}

type directoryCall struct {
	Method      string // "declare" or "retire"
	Name        string
	Description string
}

type fakeDirectory struct {
	mu     sync.Mutex
	public bool
	known  []PublicTopic
	calls  []directoryCall
	notify chan struct{}

	// declareHook, when set, runs after DeclarePublicTopic records its call and
	// outside the fake's lock, so a test can block, fail or inspect the call.
	// retireHook likewise runs after RetirePublicTopic records its call.
	declareHook func(name, description string) error
	retireHook  func(name string)
}

var _ PublicTopicDirectory = (*fakeDirectory)(nil)

func newFakeDirectory() *fakeDirectory {
	return &fakeDirectory{notify: make(chan struct{}, 64)}
}

func (f *fakeDirectory) record(c directoryCall) {
	f.calls = append(f.calls, c)
	select {
	case f.notify <- struct{}{}:
	default:
	}
}

func (f *fakeDirectory) DeclarePublicTopic(name, description string) error {
	f.mu.Lock()
	f.record(directoryCall{Method: "declare", Name: name, Description: description})
	public := f.public
	hook := f.declareHook
	f.mu.Unlock()
	if hook != nil {
		if err := hook(name, description); err != nil {
			return err
		}
	}
	if !public {
		return Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			"this Broker is not public; set broker.public to true first")
	}
	return nil
}

func (f *fakeDirectory) RetirePublicTopic(name string) {
	f.mu.Lock()
	f.record(directoryCall{Method: "retire", Name: name})
	hook := f.retireHook
	f.mu.Unlock()
	if hook != nil {
		hook(name)
	}
}

// setDeclareRetireHooks sets callbacks that run after the directory fake
// records a declaration or retirement, outside its lock.
func (f *fakeDirectory) setDeclareRetireHooks(declare func(name, description string) error, retire func(name string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.declareHook = declare
	f.retireHook = retire
}

func (f *fakeDirectory) PublicTopics() []PublicTopic {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]PublicTopic(nil), f.known...)
}

func (f *fakeDirectory) Calls() []directoryCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]directoryCall(nil), f.calls...)
}

func (f *fakeDirectory) ResetCalls() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = nil
}

type testBroker struct {
	b      *Broker
	sock   string
	conn   *grpc.ClientConn
	client localpb.LocalClient
	clock  *fakeClock
	cfg    *fakeConfig
	topics *fakeTopics
	dir    *fakeDirectory
	logs   *syncBuffer
}

// newTransferBroker is newTestBroker with a pairing identity, so transfer peer
// addresses can resolve as a send's to does. A caller's mutate runs after the
// default and may replace the pairing.
func newTransferBroker(t *testing.T, mutate ...func(*Deps)) *testBroker {
	t.Helper()
	all := append([]func(*Deps){func(d *Deps) {
		d.Pairing = &fakePairing{fingerprint: fp(0x0a)}
	}}, mutate...)
	return newTestBroker(t, all...)
}

func newTestBroker(t *testing.T, mutate ...func(*Deps)) *testBroker {
	t.Helper()

	dir := socktest.Dir(t)

	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	cfg := newFakeConfig(dir)
	topics := newFakeTopics()
	directory := newFakeDirectory()
	logs := &syncBuffer{}
	level := new(slog.LevelVar)
	level.Set(slog.LevelDebug)

	deps := Deps{
		Config:    cfg,
		Topics:    topics,
		Directory: directory,
		Clock:     clock,
		Logger:    runlog.NewLogger(logs, level),
	}
	for _, m := range mutate {
		m(&deps)
	}

	b, err := New(deps)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	sock := filepath.Join(dir, "b.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen on %s: %v", sock, err)
	}
	go func() { _ = b.Serve(ln) }()

	cc, err := grpc.NewClient("unix://"+sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	// Cleanups run last-in-first-out: the connection closes before the server
	// stops, and the temporary directory goes away last.
	t.Cleanup(b.Stop)
	t.Cleanup(func() { _ = cc.Close() })

	return &testBroker{
		b:      b,
		sock:   sock,
		conn:   cc,
		client: localpb.NewLocalClient(cc),
		clock:  clock,
		cfg:    cfg,
		topics: topics,
		dir:    directory,
		logs:   logs,
	}
}

func (tb *testBroker) newClient(t *testing.T) localpb.LocalClient {
	t.Helper()
	cc, err := grpc.NewClient("unix://"+tb.sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return localpb.NewLocalClient(cc)
}

func (tb *testBroker) logLines(t *testing.T) []map[string]any {
	t.Helper()
	return decodeLogLines(t, tb.logs.String())
}

var (
	_ PairingOps    = (*pairing.Pairing)(nil)
	_ PairingOps    = (*fakePairing)(nil)
	_ PeerLinks     = (*fakePeerLinks)(nil)
	_ BrokerCatalog = (*fakeCatalog)(nil)
)

type addFromCardCall struct {
	card pairing.CardInfo
	role pairing.Role
}

type fakePairing struct {
	mu    sync.Mutex
	peers []pairing.Peer
	// peerAtAddress is the result PeerAtPairingAddress returns for one address;
	// any other address has no match.
	peerAtAddress map[string]pairing.Peer

	connectFn           func(ctx context.Context, address, key string) (pairing.Peer, string, error)
	keyFn               func() (string, time.Time, []string, error)
	unpairErr           error
	addFromCardReplaced bool
	addFromCardErr      error

	calls           []string
	keys            []string // keys Connect received; kept out of calls so logs stay key-free
	keyLifetimes    []time.Duration
	addFromCardCall []addFromCardCall
	fingerprint     pairing.Fingerprint
}

func (f *fakePairing) recordLocked(call string) { f.calls = append(f.calls, call) }

func (f *fakePairing) Peers() []pairing.Peer {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked("Peers")
	return append([]pairing.Peer(nil), f.peers...)
}

func (f *fakePairing) Fingerprint() pairing.Fingerprint {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked("Fingerprint")
	return f.fingerprint
}

func (f *fakePairing) Alias(fp pairing.Fingerprint) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked("Alias")
	for _, p := range f.peers {
		if p.Fingerprint == fp {
			if p.Alias != "" {
				return p.Alias, true
			}
			return FingerprintPrefix(fp), true
		}
	}
	return "", false
}

func (f *fakePairing) IsPeer(fp pairing.Fingerprint) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked("IsPeer")
	for _, p := range f.peers {
		if p.Fingerprint == fp {
			return true
		}
	}
	return false
}

func (f *fakePairing) Role(fp pairing.Fingerprint) pairing.Role {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked("Role")
	for _, p := range f.peers {
		if p.Fingerprint == fp {
			return p.Role
		}
	}
	return pairing.RoleUnknown
}

func (f *fakePairing) Peer(fp pairing.Fingerprint) (pairing.Peer, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked("Peer")
	for _, p := range f.peers {
		if p.Fingerprint == fp {
			return p, true
		}
	}
	return pairing.Peer{}, false
}

func (f *fakePairing) RemoveEphemeral(fp pairing.Fingerprint, pairedAt time.Time) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked("RemoveEphemeral")
	for i, p := range f.peers {
		if p.Fingerprint == fp && p.Ephemeral && p.PairedAt.Equal(pairedAt) {
			f.peers = append(f.peers[:i], f.peers[i+1:]...)
			return true
		}
	}
	return false
}

func (f *fakePairing) PeerAtPairingAddress(address string) (pairing.Peer, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked("PeerAtPairingAddress " + address)
	peer, ok := f.peerAtAddress[address]
	return peer, ok
}

func (f *fakePairing) Connect(ctx context.Context, address, key string) (pairing.Peer, string, error) {
	f.mu.Lock()
	f.recordLocked("Connect " + address)
	f.keys = append(f.keys, key)
	fn := f.connectFn
	f.mu.Unlock()
	if fn == nil {
		return pairing.Peer{}, "", pairing.ErrNotOpen
	}
	return fn(ctx, address, key)
}

func (f *fakePairing) CreateOneTimeKey(lifetime time.Duration) (key string, expires time.Time, shown []string, err error) {
	f.mu.Lock()
	f.recordLocked("CreateOneTimeKey")
	f.keyLifetimes = append(f.keyLifetimes, lifetime)
	fn := f.keyFn
	f.mu.Unlock()
	if fn == nil {
		return "", time.Time{}, nil, pairing.ErrNotListening
	}
	return fn()
}

func (f *fakePairing) Unpair(fp pairing.Fingerprint) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked("Unpair")
	if f.unpairErr != nil {
		return f.unpairErr
	}
	kept := f.peers[:0]
	for _, p := range f.peers {
		if p.Fingerprint != fp {
			kept = append(kept, p)
		}
	}
	f.peers = kept
	return nil
}

func (f *fakePairing) AddFromCard(c pairing.CardInfo, role pairing.Role) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked("AddFromCard")
	f.addFromCardCall = append(f.addFromCardCall, addFromCardCall{card: c, role: role})
	if f.addFromCardErr != nil {
		return false, f.addFromCardErr
	}
	entry := pairing.Peer{
		Fingerprint: c.Fingerprint,
		PublicKey:   append([]byte(nil), c.PublicKey...),
		Alias:       c.Alias,
		Role:        role,
		FromCard:    role == pairing.RoleDialer,
	}
	replaced := false
	for i, p := range f.peers {
		if p.Fingerprint == c.Fingerprint {
			f.peers[i] = entry
			replaced = true
			break
		}
	}
	if !replaced {
		f.peers = append(f.peers, entry)
	}
	return f.addFromCardReplaced || replaced, nil
}

type fakePeerLinks struct {
	mu          sync.Mutex
	status      map[pairing.Fingerprint]PeerLinkStatus
	statusFn    func(fp pairing.Fingerprint) PeerLinkStatus
	pairDialFn  func(ctx context.Context, address string, expect []pairing.Fingerprint, run func(pairing.PairConn) error) error
	redialStart RedialStart
	redialFPs   []pairing.Fingerprint
	calls       []string
}

func (f *fakePeerLinks) PairDial(ctx context.Context, address string, expect []pairing.Fingerprint, run func(pairing.PairConn) error) error {
	f.mu.Lock()
	fn := f.pairDialFn
	f.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(ctx, address, expect, run)
}

func (f *fakePeerLinks) Drop(fp pairing.Fingerprint) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "Drop "+fp.String()[:8])
}

func (f *fakePeerLinks) Track(fp pairing.Fingerprint) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "Track "+fp.String()[:8])
}

func (f *fakePeerLinks) Kick(fp pairing.Fingerprint) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "Kick "+fp.String()[:8])
}

func (f *fakePeerLinks) Redial(fp pairing.Fingerprint) RedialStart {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.redialFPs = append(f.redialFPs, fp)
	return f.redialStart
}

func (f *fakePeerLinks) Status(fp pairing.Fingerprint) PeerLinkStatus {
	f.mu.Lock()
	fn := f.statusFn
	st, ok := f.status[fp]
	f.mu.Unlock()
	if fn != nil {
		return fn(fp)
	}
	if !ok {
		return PeerLinkStatus{}
	}
	return st
}

type fakeCatalog struct {
	cards    map[pairing.Fingerprint][]config.AdvertisedAddr
	usable   func(config.AdvertisedAddr) bool
	nonPeers []*localpb.BrokerInfo
}

func (f *fakeCatalog) CardAddresses(fp pairing.Fingerprint) []config.AdvertisedAddr {
	addrs, ok := f.cards[fp]
	if !ok {
		return nil
	}
	return append([]config.AdvertisedAddr{}, addrs...)
}

// UsableAddress reports what usable says. Without one it counts a direct item
// usable and a relay item not, like a directory with no relay API key.
func (f *fakeCatalog) UsableAddress(addr config.AdvertisedAddr) bool {
	if f.usable != nil {
		return f.usable(addr)
	}
	return addr.Kind == config.AdvertisedKindDirect
}

func (f *fakeCatalog) NonPeers() []*localpb.BrokerInfo {
	return append([]*localpb.BrokerInfo(nil), f.nonPeers...)
}

func auditsOf(cfg *fakeConfig, kind config.EventKind) []config.Event {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	var out []config.Event
	for _, e := range cfg.audits {
		if e.Event == kind {
			out = append(out, e)
		}
	}
	return out
}

func withPeers(p *fakePairing, l *fakePeerLinks) func(*Deps) {
	return func(d *Deps) {
		d.Pairing = p
		d.PeerLinks = l
	}
}

func fp(b byte) pairing.Fingerprint {
	var f pairing.Fingerprint
	for i := range f {
		f[i] = b
	}
	return f
}

// fakeLinkEvents is the tracker's link seam: it records the callbacks the
// tracker registers and the peers it kicks, and delivers events on request.
type fakeLinkEvents struct {
	mu        sync.Mutex
	status    map[peerID]PeerLinkStatus
	onUp      func(peerID, []byte)
	onDown    func(peerID)
	onFailure func(peerID, PeerFailureReport)
	kicks     []peerID
}

func newFakeLinkEvents() *fakeLinkEvents {
	return &fakeLinkEvents{status: make(map[peerID]PeerLinkStatus)}
}

func (f *fakeLinkEvents) Subscribe(onUp func(peerID, []byte), onDown func(peerID)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onUp, f.onDown = onUp, onDown
}

func (f *fakeLinkEvents) OnFailure(fn func(peerID, PeerFailureReport)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onFailure = fn
}

func (f *fakeLinkEvents) Status(peer peerID) PeerLinkStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.status[peer]
}

func (f *fakeLinkEvents) Kick(peer peerID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.kicks = append(f.kicks, peer)
}

// SetStatus sets the status Status returns for peer.
func (f *fakeLinkEvents) SetStatus(peer peerID, st PeerLinkStatus) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.status[peer] = st
}

// Up delivers an up event. It does nothing when the tracker never subscribed.
func (f *fakeLinkEvents) Up(peer peerID) {
	f.mu.Lock()
	fn := f.onUp
	f.mu.Unlock()
	if fn != nil {
		fn(peer, nil)
	}
}

// Down delivers a down event. It does nothing when the tracker never subscribed.
func (f *fakeLinkEvents) Down(peer peerID) {
	f.mu.Lock()
	fn := f.onDown
	f.mu.Unlock()
	if fn != nil {
		fn(peer)
	}
}

// Report delivers a failure report. It does nothing when the tracker never
// subscribed.
func (f *fakeLinkEvents) Report(peer peerID, r PeerFailureReport) {
	f.mu.Lock()
	fn := f.onFailure
	f.mu.Unlock()
	if fn != nil {
		fn(peer, r)
	}
}

// Kicks returns the peers Kick received.
func (f *fakeLinkEvents) Kicks() []peerID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]peerID(nil), f.kicks...)
}

// fakeReachabilityOps records the hooks the Broker's peer management calls and
// serves reads.
type fakeReachabilityOps struct {
	mu       sync.Mutex
	records  map[peerID]Reachability
	commits  []pairing.Peer
	loaded   []pairing.Peer
	unpaired []peerID
}

func newFakeReachabilityOps() *fakeReachabilityOps {
	return &fakeReachabilityOps{records: make(map[peerID]Reachability)}
}

func (f *fakeReachabilityOps) Reachability(peer peerID) (Reachability, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.records[peer]
	return r, ok
}

func (f *fakeReachabilityOps) PairingCommitted(peer pairing.Peer) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commits = append(f.commits, peer)
}

func (f *fakeReachabilityOps) PeerLoaded(peer pairing.Peer) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.loaded = append(f.loaded, peer)
}

func (f *fakeReachabilityOps) PairingUnpaired(peer peerID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unpaired = append(f.unpaired, peer)
}

// Commits returns the peers PairingCommitted received.
func (f *fakeReachabilityOps) Commits() []pairing.Peer {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]pairing.Peer(nil), f.commits...)
}

// Loaded returns the peers PeerLoaded received.
func (f *fakeReachabilityOps) Loaded() []pairing.Peer {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]pairing.Peer(nil), f.loaded...)
}

// Unpaired returns the peers PairingUnpaired received.
func (f *fakeReachabilityOps) Unpaired() []peerID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]peerID(nil), f.unpaired...)
}

var (
	_ reachabilityOps  = (*fakeReachabilityOps)(nil)
	_ reachabilityLink = (*fakeLinkEvents)(nil)
)

// eventTimeout bounds a wait that will never fail on its own: the success path
// selects on the event and never spends this time.
const eventTimeout = 30 * time.Second

// TestFileTransferCallsAnswer checks that GetFilePolicy and ReportFileEvent are
// served and refuse an unregistered agent, and that Transfer is served and
// refuses a stream of an agent that is not registered.
func TestFileTransferCallsAnswer(t *testing.T) {
	tb := newTestBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if _, err := tb.client.GetFilePolicy(ctx, &localpb.FilePolicyRequest{AgentId: "a"}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("GetFilePolicy code = %v, want a not_registered refusal (err %v)", status.Code(err), err)
	}
	if _, err := tb.client.ReportFileEvent(ctx, &localpb.FileEventRequest{AgentId: "a"}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("ReportFileEvent code = %v, want a not_registered refusal (err %v)", status.Code(err), err)
	}

	stream, err := tb.client.Transfer(ctx)
	if err != nil {
		t.Fatalf("opening Transfer: %v", err)
	}
	// A server status that arrives before the client's frame makes Send return
	// io.EOF; the status itself is then read from Recv. Only any other Send
	// error is a failure.
	if sendErr := stream.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Open{
		Open: &localpb.TransferOpen{AgentId: "a", OfferId: "6f1e6c1e-3f2a-4b8c-9d7e-1a2b3c4d5e6f"},
	}}); sendErr != nil && !errors.Is(sendErr, io.EOF) {
		t.Fatalf("Transfer Send: %v (code %v)", sendErr, status.Code(sendErr))
	}
	if _, err := stream.Recv(); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("Transfer Recv code = %v, want FailedPrecondition (err %v)", status.Code(err), err)
	} else if detail := errorDetailOf(t, err); detail.Code != localpb.ErrorCode_ERROR_CODE_REFUSED {
		t.Errorf("Transfer detail code = %v, want refused", detail.Code)
	}
}
