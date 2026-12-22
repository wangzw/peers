package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

const embeddedWait = 5 * time.Second

// embeddedAssembler installs the fake topic table New requires and runs fn, so a
// test chooses the components and state the assemblers would install.
type embeddedAssembler struct {
	name string
	fn   func(ctx context.Context, deps *Deps, asm *Assembly) ([]Component, error)
}

func (a *embeddedAssembler) Name() string { return a.name }

func (a *embeddedAssembler) Assemble(ctx context.Context, _ ConfigSource, deps *Deps, asm *Assembly) ([]Component, error) {
	deps.Topics = newFakeTopics()
	if a.fn == nil {
		return nil, nil
	}
	return a.fn(ctx, deps, asm)
}

// embeddedOrderConfig records the config calls an embedded Stop makes.
type embeddedOrderConfig struct {
	*fakeConfig
	order *orderLog
}

func (c *embeddedOrderConfig) LoadEmbedded(o config.EmbeddedOptions) error {
	c.order.add("LoadEmbedded")
	return c.fakeConfig.LoadEmbedded(o)
}

func (c *embeddedOrderConfig) FlushAudit() {
	c.order.add("FlushAudit")
	c.fakeConfig.FlushAudit()
}

func (c *embeddedOrderConfig) Close() {
	c.order.add("config.Close")
	c.fakeConfig.Close()
}

// startEmbeddedForTest starts an embedded Broker with a fake configuration.
func startEmbeddedForTest(t *testing.T, cfg ConfigSource, o EmbeddedOptions, assemblers ...Assembler) *Embedded {
	t.Helper()
	e := startEmbedded(context.Background(), o, embeddedSeams{Config: cfg, Assemblers: assemblers})
	t.Cleanup(e.Stop)
	return e
}

// waitEmbeddedDial dials the embedded Broker and fails the test if it does not
// start.
func waitEmbeddedDial(t *testing.T, e *Embedded) net.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), embeddedWait)
	defer cancel()
	conn, err := e.DialLocal(ctx)
	if err != nil {
		t.Fatalf("DialLocal: %v", err)
	}
	return conn
}

// embeddedLogEvents returns the event names of the run-log lines in buf.
func embeddedLogEvents(buf *syncBuffer) []string {
	var events []string
	for _, line := range strings.Split(buf.String(), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var rec struct {
			Event string `json:"event"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		events = append(events, rec.Event)
	}
	return events
}

func countEvent(events []string, event string) int {
	n := 0
	for _, e := range events {
		if e == event {
			n++
		}
	}
	return n
}

// embeddedLogRecord is one run-log line with the fields the startup events carry.
type embeddedLogRecord struct {
	Event      string `json:"event"`
	PID        int    `json:"pid"`
	Version    string `json:"version"`
	PersistDir string `json:"persist_dir"`
	Error      string `json:"error"`
}

// findEmbeddedLogRecord returns the first line of buf whose event is name.
func findEmbeddedLogRecord(buf *syncBuffer, name string) (embeddedLogRecord, bool) {
	for _, line := range strings.Split(buf.String(), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var rec embeddedLogRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		if rec.Event == name {
			return rec, true
		}
	}
	return embeddedLogRecord{}, false
}

// TestEmbeddedDialLocalWaitsWhileStarting checks that DialLocal waits for the
// startup and returns the context's error when the context ends first.
func TestEmbeddedDialLocalWaitsWhileStarting(t *testing.T) {
	release := make(chan struct{})
	asm := &embeddedAssembler{name: "blocking", fn: func(ctx context.Context, _ *Deps, _ *Assembly) ([]Component, error) {
		select {
		case <-release:
			return nil, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	cfg := newFakeConfig(t.TempDir())
	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{}, asm)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := e.DialLocal(ctx); err != context.DeadlineExceeded {
		t.Fatalf("DialLocal while starting = %v, want context.DeadlineExceeded unwrapped", err)
	}

	close(release)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()
}

// TestEmbeddedStartupEndedByParentContextIsNotStillStarting checks that a
// startup its parent context ended reports a failed startup, not a context
// error a client would read as still starting.
func TestEmbeddedStartupEndedByParentContextIsNotStillStarting(t *testing.T) {
	cfg := newFakeConfig(t.TempDir())
	// The assembler ends only with the startup's context, so the cancel always
	// lands before the startup can finish and a started Broker never races the
	// assertion below.
	asm := &embeddedAssembler{name: "parent", fn: func(ctx context.Context, _ *Deps, _ *Assembly) ([]Component, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	parent, cancel := context.WithCancel(context.Background())
	e := startEmbedded(parent, EmbeddedOptions{}, embeddedSeams{Config: cfg, Assemblers: []Assembler{asm}})
	t.Cleanup(e.Stop)
	cancel()

	ctx, cancelWait := context.WithTimeout(context.Background(), embeddedWait)
	defer cancelWait()
	_, err := e.DialLocal(ctx)
	if err == nil {
		t.Fatal("DialLocal succeeded after the parent context ended the startup")
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("DialLocal = %v, want an error that is not a context error", err)
	}
	if !strings.Contains(err.Error(), "startup ended") {
		t.Fatalf("DialLocal = %v, want it to name the ended startup", err)
	}
}

// TestEmbeddedDialLocalReturnsTheSameStartupError checks that a failed startup
// is final: every call returns the same error, unchanged.
func TestEmbeddedDialLocalReturnsTheSameStartupError(t *testing.T) {
	cfg := newFakeConfig(t.TempDir())
	startErr := errors.New("the configuration is unreadable")
	cfg.loadErr = startErr
	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{})

	for i := 1; i <= 3; i++ {
		_, err := e.DialLocal(context.Background())
		if err != startErr {
			t.Fatalf("DialLocal call %d = %v, want the startup error unchanged", i, err)
		}
	}
}

// TestEmbeddedPairNoticeWithoutPair checks that PairNotice reports ok false
// when no headless pairing was asked for.
func TestEmbeddedPairNoticeWithoutPair(t *testing.T) {
	cfg := newFakeConfig(t.TempDir())
	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{}, &embeddedAssembler{})
	if text, ok := e.PairNotice(); ok || text != "" {
		t.Fatalf("PairNotice before startup = (%q, %v), want (\"\", false)", text, ok)
	}
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()
	if text, ok := e.PairNotice(); ok || text != "" {
		t.Fatalf("PairNotice after startup = (%q, %v), want (\"\", false)", text, ok)
	}
}

// TestEmbeddedPassesLookupEnvToConfig checks that StartEmbedded gives
// config.LoadEmbedded the LookupEnv and relay entries it was given.
func TestEmbeddedPassesLookupEnvToConfig(t *testing.T) {
	cfg := newFakeConfig(t.TempDir())
	cfg.loadErr = errors.New("config failure")
	lookup := func(name string) (string, bool) {
		if name == "PEERS_RELAY_API_KEY_CI" {
			return "prk_ci", true
		}
		return "", false
	}
	relays := []config.RelayEntry{{Name: "ci", Address: "relay.example.net:443", APIKeyEnv: "PEERS_RELAY_API_KEY_CI", Register: true}}
	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{Relays: relays, LookupEnv: lookup})
	if _, err := e.DialLocal(context.Background()); err == nil {
		t.Fatal("DialLocal succeeded after a LoadEmbedded failure")
	}
	calls := cfg.embeddedLoadCalls()
	if len(calls) != 1 {
		t.Fatalf("LoadEmbedded called %d times, want 1", len(calls))
	}
	if got, ok := calls[0].LookupEnv("PEERS_RELAY_API_KEY_CI"); !ok || got != "prk_ci" {
		t.Errorf("LookupEnv passed to LoadEmbedded = %q, %v; want prk_ci, true", got, ok)
	}
	if !relaysEqualForTest(calls[0].Relays, relays) {
		t.Errorf("Relays passed to LoadEmbedded = %+v, want %+v", calls[0].Relays, relays)
	}
}

// relaysEqualForTest compares relay entries in order.
func relaysEqualForTest(a, b []config.RelayEntry) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestEmbeddedUnsetVariableGetsConfigText checks that an embedded Broker in
// memory with a relay entry whose variable is unset fails with the config
// package's error naming the entry and the variable.
func TestEmbeddedUnsetVariableGetsConfigText(t *testing.T) {
	config.Close()
	t.Cleanup(config.Close)
	variable := config.RelayKeyVariable("home")
	e := startEmbedded(context.Background(), EmbeddedOptions{
		Relays:    []config.RelayEntry{{Name: "home", Address: "relay.example.net", Register: true}},
		LookupEnv: func(string) (string, bool) { return "", false },
	}, embeddedSeams{Config: PackageConfig()})
	t.Cleanup(e.Stop)
	_, err := e.DialLocal(context.Background())
	if err == nil {
		t.Fatal("DialLocal succeeded, want the config startup failure")
	}
	if !errors.Is(err, config.ErrRelayKeyVariable) || !errors.Is(err, config.ErrInvalidValue) {
		t.Fatalf("DialLocal error = %v, want config's ErrRelayKeyVariable and ErrInvalidValue", err)
	}
	for _, want := range []string{"relays.home", variable} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err.Error(), want)
		}
	}
}

// TestEmbeddedLoadFailureReleasesThePersistDir checks that a LoadEmbedded
// failure releases the persistence directory lock and creates no Broker.
func TestEmbeddedLoadFailureReleasesThePersistDir(t *testing.T) {
	cfg := newFakeConfig(t.TempDir())
	cfg.loadErr = errors.New("broken configuration")
	persist := filepath.Join(t.TempDir(), "persist")
	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{PersistDir: persist})

	if _, err := e.DialLocal(context.Background()); err == nil {
		t.Fatal("DialLocal succeeded after a LoadEmbedded failure")
	}
	lock, err := openPersistDir(persist, "", "")
	if err != nil {
		t.Fatalf("the persistence directory is still locked: %v", err)
	}
	lock.Release()
}

// TestEmbeddedStopDoesNotFlushAfterAFailedLoad checks that Stop flushes audit
// windows only when this instance's LoadEmbedded succeeded, so a failed second
// start never flushes the running first instance's windows.
func TestEmbeddedStopDoesNotFlushAfterAFailedLoad(t *testing.T) {
	cfg := newFakeConfig(t.TempDir())
	cfg.loadErr = errors.New("broken configuration")
	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{})
	if _, err := e.DialLocal(context.Background()); err == nil {
		t.Fatal("DialLocal succeeded after a LoadEmbedded failure")
	}
	e.Stop()
	for _, call := range cfg.sourceCallOrder() {
		if call == "FlushAudit" {
			t.Fatalf("config calls = %v, want no FlushAudit after a failed LoadEmbedded", cfg.sourceCallOrder())
		}
	}
}

// TestEmbeddedStopDoesNotFlushAfterAFailedAssembler checks that Stop flushes
// audit windows only for an instance that reached the running state: a startup
// whose LoadEmbedded succeeded but whose assembly failed closed the
// configuration as it unwound, and a later instance may have loaded it since.
func TestEmbeddedStopDoesNotFlushAfterAFailedAssembler(t *testing.T) {
	cfg := newFakeConfig(t.TempDir())
	asmErr := errors.New("broken assembler")
	asm := &embeddedAssembler{name: "failing", fn: func(context.Context, *Deps, *Assembly) ([]Component, error) {
		return nil, asmErr
	}}
	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{}, asm)
	if _, err := e.DialLocal(context.Background()); !errors.Is(err, asmErr) {
		t.Fatalf("DialLocal = %v, want the assembler failure", err)
	}
	e.Stop()
	for _, call := range cfg.sourceCallOrder() {
		if call == "FlushAudit" {
			t.Fatalf("config calls = %v, want no FlushAudit after a failed assembly", cfg.sourceCallOrder())
		}
	}
}

// TestEmbeddedBrokerDataDirs checks R14: an error for the user data directory
// alone goes on with the system directory, and an error for the system
// directory fails the startup naming it.
func TestEmbeddedBrokerDataDirs(t *testing.T) {
	t.Run("user directory unknown", func(t *testing.T) {
		cfg := newFakeConfig(t.TempDir())
		cfg.dataDirSystem = t.TempDir()
		cfg.dataDirErr = errors.New("the account has no home directory")
		persist := filepath.Join(t.TempDir(), "persist")
		e := startEmbeddedForTest(t, cfg, EmbeddedOptions{PersistDir: persist}, &embeddedAssembler{})
		conn := waitEmbeddedDial(t, e)
		_ = conn.Close()
	})

	t.Run("user directory unknown still compares the system directory", func(t *testing.T) {
		cfg := newFakeConfig(t.TempDir())
		persist := newPersistDir(t)
		cfg.dataDirSystem = persist
		cfg.dataDirErr = errors.New("the account has no home directory")
		e := startEmbeddedForTest(t, cfg, EmbeddedOptions{PersistDir: persist}, &embeddedAssembler{})
		_, err := e.DialLocal(context.Background())
		if !errors.Is(err, ErrPersistDirUnusable) {
			t.Fatalf("DialLocal = %v, want ErrPersistDirUnusable", err)
		}
		if !strings.Contains(err.Error(), "system Broker's data directory") {
			t.Fatalf("DialLocal = %v, want it to name the system Broker's data directory", err)
		}
	})

	t.Run("P is the user data directory", func(t *testing.T) {
		cfg := newFakeConfig(t.TempDir())
		persist := newPersistDir(t)
		cfg.dataDirUser = persist
		e := startEmbeddedForTest(t, cfg, EmbeddedOptions{PersistDir: persist}, &embeddedAssembler{})
		_, err := e.DialLocal(context.Background())
		if !errors.Is(err, ErrPersistDirUnusable) {
			t.Fatalf("DialLocal = %v, want ErrPersistDirUnusable", err)
		}
		if !strings.Contains(err.Error(), "user Broker's data directory") {
			t.Fatalf("DialLocal = %v, want it to name the user Broker's data directory", err)
		}
	})

	t.Run("system directory unknown", func(t *testing.T) {
		cfg := newFakeConfig(t.TempDir())
		cfg.dataDirSystem = ""
		cfg.dataDirErr = errors.New("no system directory")
		e := startEmbeddedForTest(t, cfg, EmbeddedOptions{PersistDir: filepath.Join(t.TempDir(), "persist")})
		_, err := e.DialLocal(context.Background())
		if err == nil || !strings.Contains(err.Error(), "no system directory") {
			t.Fatalf("DialLocal = %v, want an error naming the system directory failure", err)
		}
	})
}

// TestEmbeddedStopReturnsErrEmbeddedStopped checks that DialLocal after Stop
// began returns ErrEmbeddedStopped, whatever the startup did.
func TestEmbeddedStopReturnsErrEmbeddedStopped(t *testing.T) {
	cfg := newFakeConfig(t.TempDir())
	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{}, &embeddedAssembler{})
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()
	e.Stop()
	if _, err := e.DialLocal(context.Background()); !errors.Is(err, ErrEmbeddedStopped) {
		t.Fatalf("DialLocal after Stop = %v, want ErrEmbeddedStopped", err)
	}
	e.Stop() // idempotent
}

// TestEmbeddedStopDuringStartup checks that Stop cancels a startup still in
// progress and waits for it.
func TestEmbeddedStopDuringStartup(t *testing.T) {
	block := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(block) })
	asm := &embeddedAssembler{name: "blocking", fn: func(ctx context.Context, _ *Deps, _ *Assembly) ([]Component, error) {
		select {
		case <-block:
			return nil, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	cfg := newFakeConfig(t.TempDir())
	e := startEmbedded(context.Background(), EmbeddedOptions{}, embeddedSeams{Config: cfg, Assemblers: []Assembler{asm}})

	done := make(chan struct{})
	go func() { e.Stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(embeddedWait):
		t.Fatal("Stop did not return after cancelling a startup in progress")
	}
	if _, err := e.DialLocal(context.Background()); !errors.Is(err, ErrEmbeddedStopped) {
		t.Fatalf("DialLocal after Stop = %v, want ErrEmbeddedStopped", err)
	}
}

// TestEmbeddedStopOrder checks that FlushAudit is the first call after the
// startup ended, before the relay client, the delivery, link and the components
// close, and that config.Close comes last.
func TestEmbeddedStopOrder(t *testing.T) {
	order := &orderLog{}
	cfg := &embeddedOrderConfig{fakeConfig: newFakeConfig(t.TempDir()), order: order}
	logs := &syncBuffer{}
	asm := &embeddedAssembler{name: "order", fn: func(_ context.Context, deps *Deps, asm *Assembly) ([]Component, error) {
		asm.Runner = newFakeRunner(order)
		deps.Delivery = &delivery{stopFunc: func() { order.add("delivery.stop") }}
		return []Component{
			&beforeCloseComponent{name: "relay", order: order},
			&orderComponent{name: "other", order: order},
		}, nil
	}}
	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{LogOutput: logs}, asm)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()
	e.Stop()

	got := order.list()
	want := []string{
		"LoadEmbedded",
		"other.Start",
		"Start",
		"FlushAudit",
		"relay.beforeLinkClose",
		"delivery.stop",
		"Close",
		"other.Stop",
		"relay.Stop",
		"config.Close",
	}
	if !equalStrings(got, want) {
		t.Fatalf("Stop order = %v, want %v", got, want)
	}
	if n := countEvent(embeddedLogEvents(logs), EvEmbeddedBrokerStopped); n != 1 {
		t.Errorf("embedded_broker_stopped events = %d, want 1", n)
	}
}

// TestEmbeddedStopFlushesBeforeABlockingRelayClose checks R16: a Stop whose
// relay close never returns has already called FlushAudit.
func TestEmbeddedStopFlushesBeforeABlockingRelayClose(t *testing.T) {
	order := &orderLog{}
	cfg := &embeddedOrderConfig{fakeConfig: newFakeConfig(t.TempDir()), order: order}
	release := make(chan struct{})
	// Release the blocked close on every exit path: a Fatal below would leave
	// the Stop goroutine blocked, and the test's cleanup Stop would then wait
	// on a stopped channel it can never close.
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	asm := &embeddedAssembler{name: "blocking relay", fn: func(_ context.Context, _ *Deps, _ *Assembly) ([]Component, error) {
		return []Component{&blockingCloseComponent{order: order, release: release}}, nil
	}}
	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{}, asm)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()

	done := make(chan struct{})
	go func() { e.Stop(); close(done) }()

	deadline := time.After(embeddedWait)
	for countString(order.list(), "FlushAudit") == 0 {
		select {
		case <-deadline:
			t.Fatal("FlushAudit was not called")
		case <-time.After(5 * time.Millisecond):
		}
	}
	select {
	case <-done:
		t.Fatal("Stop returned while the relay component's close was blocked")
	default:
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case <-done:
	case <-time.After(embeddedWait):
		t.Fatal("Stop did not return after the relay close was released")
	}
	if got := order.list(); got[0] != "LoadEmbedded" || got[1] != "FlushAudit" || got[2] != "blocking.beforeLinkClose" {
		t.Fatalf("order = %v, want FlushAudit before the relay close", got)
	}
}

// blockingCloseComponent blocks its beforeLinkClose until release closes.
type blockingCloseComponent struct {
	order   *orderLog
	release chan struct{}
}

func (c *blockingCloseComponent) Name() string                         { return "blocking" }
func (c *blockingCloseComponent) Start(context.Context, *Broker) error { return nil }
func (c *blockingCloseComponent) Stop()                                { c.order.add("blocking.Stop") }
func (c *blockingCloseComponent) beforeLinkClose() {
	c.order.add("blocking.beforeLinkClose")
	<-c.release
}

// TestEmbeddedSecondStopWaitsForTheFirst checks that a concurrent second Stop
// returns only once the shutdown the first Stop runs has finished.
func TestEmbeddedSecondStopWaitsForTheFirst(t *testing.T) {
	order := &orderLog{}
	cfg := &embeddedOrderConfig{fakeConfig: newFakeConfig(t.TempDir()), order: order}
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	asm := &embeddedAssembler{name: "blocking relay", fn: func(context.Context, *Deps, *Assembly) ([]Component, error) {
		return []Component{&blockingCloseComponent{order: order, release: release}}, nil
	}}
	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{}, asm)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()

	firstDone := make(chan struct{})
	go func() { e.Stop(); close(firstDone) }()
	deadline := time.After(embeddedWait)
	for countString(order.list(), "blocking.beforeLinkClose") == 0 {
		select {
		case <-deadline:
			t.Fatal("the first Stop did not reach the blocking close")
		case <-time.After(5 * time.Millisecond):
		}
	}

	secondDone := make(chan struct{})
	go func() { e.Stop(); close(secondDone) }()
	select {
	case <-secondDone:
		t.Fatal("the second Stop returned before the first shutdown finished")
	case <-time.After(50 * time.Millisecond):
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case <-firstDone:
	case <-time.After(embeddedWait):
		t.Fatal("the first Stop did not return after the release")
	}
	select {
	case <-secondDone:
	case <-time.After(embeddedWait):
		t.Fatal("the second Stop did not return after the first finished")
	}
}

// TestEmbeddedSocketPairCloseOnExec checks the raw descriptors a socket pair
// hands out, before net.FileConn duplicates them.
func TestEmbeddedSocketPairCloseOnExec(t *testing.T) {
	fds, err := embeddedSocketPair()
	if err != nil {
		t.Fatalf("embeddedSocketPair: %v", err)
	}
	defer func() { _ = unix.Close(fds[0]) }()
	defer func() { _ = unix.Close(fds[1]) }()
	for i, fd := range fds {
		flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
		if err != nil {
			t.Fatalf("F_GETFD on descriptor %d: %v", i, err)
		}
		if flags&unix.FD_CLOEXEC == 0 {
			t.Errorf("descriptor %d is not close-on-exec", i)
		}
	}
}

// TestEmbeddedDialLocalHello checks that the in-process local interface answers
// with the embedded level and that it reads this process's own credentials
// without reading the socket pair.
func TestEmbeddedDialLocalHello(t *testing.T) {
	var (
		mu       sync.Mutex
		readCred func(net.Conn) (Caller, error)
	)
	asm := &embeddedAssembler{name: "cred", fn: func(_ context.Context, deps *Deps, _ *Assembly) ([]Component, error) {
		mu.Lock()
		readCred = deps.ReadPeerCred
		mu.Unlock()
		return nil, nil
	}}
	cfg := newFakeConfig(t.TempDir())
	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{}, asm)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()

	mu.Lock()
	cred := readCred
	mu.Unlock()
	if cred == nil {
		t.Fatal("the startup left Deps.ReadPeerCred unset")
	}
	caller, err := cred(nil) // nothing is read from the connection
	if err != nil {
		t.Fatalf("ReadPeerCred: %v", err)
	}
	want := Caller{UID: uint32(os.Geteuid()), GID: uint32(os.Getegid()), PID: int32(os.Getpid())}
	if caller != want {
		t.Fatalf("caller = %+v, want this process's credentials %+v", caller, want)
	}

	cc, err := grpc.NewClient("passthrough:///embedded",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return e.DialLocal(ctx)
		}))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() { _ = cc.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), embeddedWait)
	defer cancel()
	resp, err := localpb.NewLocalClient(cc).Hello(ctx, &localpb.HelloRequest{ProtocolVersion: localpb.ProtocolVersion})
	if err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if resp.GetLevel() != localpb.ServiceLevel_SERVICE_LEVEL_EMBEDDED {
		t.Fatalf("Hello level = %v, want SERVICE_LEVEL_EMBEDDED", resp.GetLevel())
	}
}

// TestEmbeddedStartupEvents checks the E13 startup events and their fields.
func TestEmbeddedStartupEvents(t *testing.T) {
	t.Run("started and stopped", func(t *testing.T) {
		logs := &syncBuffer{}
		persist := filepath.Join(t.TempDir(), "persist")
		cfg := newFakeConfig(t.TempDir())
		e := startEmbeddedForTest(t, cfg, EmbeddedOptions{Version: "0.9.0", PersistDir: persist, LogOutput: logs}, &embeddedAssembler{})
		conn := waitEmbeddedDial(t, e)
		_ = conn.Close()
		e.Stop()

		started, ok := findEmbeddedLogRecord(logs, EvEmbeddedBrokerStarted)
		if !ok {
			t.Fatalf("no embedded_broker_started event: %s", logs.String())
		}
		if started.PID != os.Getpid() {
			t.Errorf("embedded_broker_started pid = %d, want %d", started.PID, os.Getpid())
		}
		if started.Version != "0.9.0" {
			t.Errorf("embedded_broker_started version = %q, want %q", started.Version, "0.9.0")
		}
		if started.PersistDir != persist {
			t.Errorf("embedded_broker_started persist_dir = %q, want %q", started.PersistDir, persist)
		}
		events := embeddedLogEvents(logs)
		if n := countEvent(events, EvEmbeddedBrokerStopped); n != 1 {
			t.Errorf("embedded_broker_stopped events = %d, want 1 (%v)", n, events)
		}
	})

	t.Run("failed", func(t *testing.T) {
		logs := &syncBuffer{}
		loadErr := errors.New("broken configuration")
		cfg := newFakeConfig(t.TempDir())
		cfg.loadErr = loadErr
		e := startEmbeddedForTest(t, cfg, EmbeddedOptions{LogOutput: logs})
		if _, err := e.DialLocal(context.Background()); err == nil {
			t.Fatal("DialLocal succeeded after a startup failure")
		}

		failed, ok := findEmbeddedLogRecord(logs, EvEmbeddedBrokerStartFailed)
		if !ok {
			t.Fatalf("no embedded_broker_start_failed event: %s", logs.String())
		}
		if failed.Error != loadErr.Error() {
			t.Errorf("embedded_broker_start_failed error = %q, want %q", failed.Error, loadErr.Error())
		}
	})
}

// TestEmbeddedStartupReportsListenBoundBetweenStartAndAfterReady checks that the
// embedded startup reports the bound address after the component starts and
// before its AfterReady.
func TestEmbeddedStartupReportsListenBoundBetweenStartAndAfterReady(t *testing.T) {
	order := &orderLog{}
	comp := &listenBoundComponent{name: "x", order: order}
	asm := &embeddedAssembler{name: "listen bound", fn: func(context.Context, *Deps, *Assembly) ([]Component, error) {
		return []Component{comp}, nil
	}}
	e := startEmbeddedForTest(t, newFakeConfig(t.TempDir()), EmbeddedOptions{}, asm)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()

	if got, want := order.list(), []string{"x.Start", "listenBound ", "x.AfterReady"}; !equalStrings(got, want) {
		t.Fatalf("start order = %v, want %v", got, want)
	}
}

// recordingClock records each scheduled callback in an order log.
type recordingClock struct {
	*fakeClock
	order *orderLog
}

func (c recordingClock) AfterFunc(d time.Duration, f func()) Timer {
	c.order.add("timer")
	return c.fakeClock.AfterFunc(d, f)
}

// TestEmbeddedUpdateCheckerLastForRelease checks that the update checker starts
// last and only for a formal release version.
func TestEmbeddedUpdateCheckerLastForRelease(t *testing.T) {
	for _, tc := range []struct {
		version string
		release bool
	}{
		{version: "0.9.0", release: true},
		{version: "dev", release: false},
	} {
		t.Run(tc.version, func(t *testing.T) {
			order := &orderLog{}
			clock := recordingClock{fakeClock: newFakeClock(time.Now()), order: order}
			asm := &embeddedAssembler{name: "ready", fn: func(_ context.Context, _ *Deps, _ *Assembly) ([]Component, error) {
				return []Component{&orderComponent{name: "ready", order: order, afterReady: true}}, nil
			}}
			cfg := newFakeConfig(t.TempDir())
			e := startEmbedded(context.Background(), EmbeddedOptions{Version: tc.version},
				embeddedSeams{Config: cfg, Assemblers: []Assembler{asm}, Deps: Deps{Clock: clock}})
			t.Cleanup(e.Stop)
			conn := waitEmbeddedDial(t, e)
			_ = conn.Close()

			got := order.list()
			// The first timer is the name-owner scan New arms; the update checker
			// follows the post-ready components only for a release.
			want := []string{"timer", "ready.Start", "ready.AfterReady"}
			if tc.release {
				want = append(want, "timer")
			}
			if !equalStrings(got, want) {
				t.Fatalf("start order = %v, want %v", got, want)
			}
		})
	}
}

// TestEmbeddedUpdateCheckerOutlivesTheCallerContext checks that ending the
// StartEmbedded caller's context after the startup does not stop the periodic
// update checks: only Stop ends the Broker's lifetime.
func TestEmbeddedUpdateCheckerOutlivesTheCallerContext(t *testing.T) {
	parent, cancelParent := context.WithCancel(context.Background())
	defer cancelParent()
	clock := newFakeClock(time.Now())
	latest, calls := updateCheckCalls()
	cfg := newFakeConfig(t.TempDir())
	e := startEmbedded(parent, EmbeddedOptions{Version: "0.9.0"},
		embeddedSeams{Config: cfg, Assemblers: []Assembler{&embeddedAssembler{}},
			Deps: Deps{Clock: clock, LatestRelease: latest}})
	t.Cleanup(e.Stop)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()

	// The caller's context ends after startup; the checks must keep running.
	cancelParent()
	clock.Advance(2 * time.Minute)
	expectCheck(t, calls, true)
}

// TestEmbeddedUpdateCheckDisabledStopsLookups checks that set_config
// update.check=false stops the running embedded Broker's periodic release
// lookup for the rest of its run.
func TestEmbeddedUpdateCheckDisabledStopsLookups(t *testing.T) {
	clock := newFakeClock(time.Now())
	latest, calls := updateCheckCalls()
	cfg := newFakeConfig(t.TempDir())
	cfg.setValue("update.check", config.Value{Kind: config.KindBool, Bool: true})
	e := startEmbedded(context.Background(), EmbeddedOptions{Version: "0.9.0"},
		embeddedSeams{Config: cfg, Assemblers: []Assembler{&embeddedAssembler{}},
			Deps: Deps{Clock: clock, LatestRelease: latest}})
	t.Cleanup(e.Stop)

	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()
	cc, err := grpc.NewClient("passthrough:///embedded",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return e.DialLocal(ctx)
		}))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	client := localpb.NewLocalClient(cc)
	ctx, cancel := context.WithTimeout(context.Background(), embeddedWait)
	t.Cleanup(cancel)

	// One check runs after the initial delay; the agent then turns the check
	// off through set_config, and the next period must make no lookup.
	clock.Advance(time.Minute)
	expectCheck(t, calls, true)
	if _, err := client.SetConfig(ctx, &localpb.SetConfigRequest{Key: "update.check", Value: "false"}); err != nil {
		t.Fatalf("SetConfig update.check=false: %v", err)
	}
	clock.Advance(24 * time.Hour)
	expectCheck(t, calls, false)
	clock.Advance(24 * time.Hour)
	expectCheck(t, calls, false)
}

// TestEmbeddedSweepsStaleTemporariesWithPersistDir checks that an embedded
// Broker holding the persistence-directory lock removes the dead process's
// temporaries before the first assembler runs and leaves every near-miss.
func TestEmbeddedSweepsStaleTemporariesWithPersistDir(t *testing.T) {
	persist := newPersistDir(t)
	plantTempFiles(t, persist, staleTempNames)
	plantTempFiles(t, persist, keptTempNames)
	asm := &embeddedAssembler{name: "check", fn: func(context.Context, *Deps, *Assembly) ([]Component, error) {
		for _, name := range staleTempNames {
			if _, err := os.Stat(filepath.Join(persist, name)); err == nil {
				return nil, fmt.Errorf("%s survived the start-path sweep", name)
			}
		}
		return nil, nil
	}}
	cfg := &dataDirConfig{fakeConfig: newFakeConfig(t.TempDir()), dataDir: persist}

	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{PersistDir: persist}, asm)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()

	assertTempFiles(t, persist, keptTempNames, true)
}

// TestEmbeddedWarnsStateFilesBeforeAssemblers checks that an embedded Broker
// warns about a state file left in the persistence directory before the first
// assembler runs.
func TestEmbeddedWarnsStateFilesBeforeAssemblers(t *testing.T) {
	persist := newPersistDir(t)
	leftover := filepath.Join(persist, "directory.json")
	if err := os.WriteFile(leftover, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	stateDir := filepath.Join(persist, "state")
	cfg := &dataDirConfig{fakeConfig: newFakeConfig(t.TempDir()), dataDir: persist, stateDir: stateDir}
	logs := &syncBuffer{}
	asm := &embeddedAssembler{name: "check", fn: func(_ context.Context, deps *Deps, _ *Assembly) ([]Component, error) {
		deps.Logger.Info("first_assembler_started")
		return nil, nil
	}}
	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{PersistDir: persist, LogOutput: logs}, asm)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()

	warnIdx, asmIdx := -1, -1
	for i, rec := range decodeLogLines(t, logs.String()) {
		switch rec["event"] {
		case EvStateFileIgnored:
			if warnIdx < 0 {
				warnIdx = i
			}
			if rec["file"] != leftover {
				t.Errorf("state_file_ignored file = %v, want %s", rec["file"], leftover)
			}
		case "first_assembler_started":
			asmIdx = i
		}
	}
	if warnIdx < 0 {
		t.Fatalf("the run log has no %s event: %s", EvStateFileIgnored, logs.String())
	}
	if asmIdx < 0 {
		t.Fatalf("the run log has no assembler event: %s", logs.String())
	}
	if warnIdx > asmIdx {
		t.Fatalf("state_file_ignored at line %d comes after the first assembler at line %d", warnIdx, asmIdx)
	}
}

// persistPathsConfig exposes the persistence directory's paths to the lifecycle
// while keeping the fake configuration loader.
type persistPathsConfig struct {
	*fakeConfig
	paths config.PathSet
}

func (c *persistPathsConfig) Paths() config.PathSet { return c.paths }

// TestEmbeddedPersistDirRepairsHolderAndWarnsFormerLock checks that an embedded
// start repairs P, P/config.yaml and P/relays.yaml with one mode_repaired line
// each, leaves another file and .git alone, records the holder in
// P/state/lock, warns once about a former P/lock without changing it, and
// releases the lock on Stop.
func TestEmbeddedPersistDirRepairsHolderAndWarnsFormerLock(t *testing.T) {
	previous := slog.Default()

	persist := newPersistDir(t)
	if err := os.Chmod(persist, 0o755); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(persist, "config.yaml")
	relaysPath := filepath.Join(persist, "relays.yaml")
	if err := os.WriteFile(configPath, []byte("broker:\n  alias: x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(relaysPath, []byte("relays: {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(persist, "other.txt")
	if err := os.WriteFile(other, []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitDir := filepath.Join(persist, ".git")
	if err := os.Mkdir(gitDir, 0o755); err != nil {
		t.Fatal(err)
	}
	gitConfig := filepath.Join(gitDir, "config")
	if err := os.WriteFile(gitConfig, []byte("git"), 0o644); err != nil {
		t.Fatal(err)
	}
	formerLock := filepath.Join(persist, "lock")
	const formerLockText = "old lock\n"
	if err := os.WriteFile(formerLock, []byte(formerLockText), 0o644); err != nil {
		t.Fatal(err)
	}

	stateDir := filepath.Join(persist, "state")
	cfg := &persistPathsConfig{
		fakeConfig: newFakeConfig(t.TempDir()),
		paths: config.PathSet{
			DataDir:    persist,
			StateDir:   stateDir,
			ConfigFile: configPath,
			RelaysFile: relaysPath,
			AuditLog:   filepath.Join(stateDir, "audit.log"),
		},
	}
	logs := &syncBuffer{}
	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{PersistDir: persist, LogOutput: logs}, &embeddedAssembler{})
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()
	if slog.Default() != previous {
		t.Fatal("StartEmbedded installed its logger as slog.Default")
	}

	assertPerm(t, persist, 0o700)
	assertPerm(t, stateDir, 0o700)
	assertPerm(t, configPath, 0o600)
	assertPerm(t, relaysPath, 0o600)
	assertPerm(t, other, 0o644)
	assertPerm(t, gitDir, 0o755)
	assertPerm(t, gitConfig, 0o644)
	assertPerm(t, formerLock, 0o644)
	holderPath := filepath.Join(stateDir, "lock")
	assertPerm(t, holderPath, 0o600)
	if data, err := os.ReadFile(holderPath); err != nil {
		t.Fatalf("reading P/state/lock: %v", err)
	} else if got, want := string(data), fmt.Sprintf("mcp %d\n", os.Getpid()); got != want {
		t.Errorf("P/state/lock = %q, want %q", got, want)
	}
	if data, err := os.ReadFile(formerLock); err != nil || string(data) != formerLockText {
		t.Errorf("the former P/lock changed: %q, %v", data, err)
	}

	var repairs []map[string]any
	var ignored []map[string]any
	for _, rec := range decodeLogLines(t, logs.String()) {
		switch rec["event"] {
		case "mode_repaired":
			repairs = append(repairs, rec)
		case EvStateFileIgnored:
			ignored = append(ignored, rec)
		}
	}
	wantRepairs := []string{persist, configPath, relaysPath}
	if len(repairs) != len(wantRepairs) {
		t.Fatalf("mode_repaired records = %d, want %d: %s", len(repairs), len(wantRepairs), logs.String())
	}
	for i, path := range wantRepairs {
		if repairs[i]["path"] != path {
			t.Errorf("mode_repaired %d path = %v, want %s", i, repairs[i]["path"], path)
		}
		if repairs[i]["new_mode"] != "0700" && repairs[i]["new_mode"] != "0600" {
			t.Errorf("mode_repaired %d new_mode = %v", i, repairs[i]["new_mode"])
		}
	}
	if len(ignored) != 1 {
		t.Fatalf("state_file_ignored records = %d, want 1: %s", len(ignored), logs.String())
	}
	if ignored[0]["file"] != formerLock || ignored[0]["state_dir"] != stateDir {
		t.Errorf("state_file_ignored record = %v, want file %s and state_dir %s", ignored[0], formerLock, stateDir)
	}

	e.Stop()
	if slog.Default() != previous {
		t.Fatal("Stop changed slog.Default")
	}
	if f, err := os.Open(persist); err != nil {
		t.Fatalf("open P: %v", err)
	} else {
		if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
			t.Errorf("the lock was not released on Stop: %v", err)
		}
		_ = f.Close()
	}
}

// TestEmbeddedWithoutPersistDirSweepsNothing checks that an embedded Broker
// without a persistence directory calls no module sweep.
func TestEmbeddedWithoutPersistDirSweepsNothing(t *testing.T) {
	var dirs []string
	cfg := &dataDirConfig{fakeConfig: newFakeConfig(t.TempDir()), dataDir: ""}
	probe := []staleTempSweep{{
		module: "probe",
		remove: func(dir string) error {
			dirs = append(dirs, dir)
			return nil
		},
	}}

	e := startEmbedded(context.Background(), EmbeddedOptions{}, embeddedSeams{
		Config: cfg, Assemblers: []Assembler{&embeddedAssembler{}}, StaleTempSweeps: probe,
	})
	t.Cleanup(e.Stop)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()

	if len(dirs) != 0 {
		t.Fatalf("the embedded Broker ran the sweep on %d directories %v without a persistence directory, want none", len(dirs), dirs)
	}
}
