//go:build peers_testenv

package broker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
)

// TestEmbeddedStartHoldWaitsForPath checks that the startup does not serve the
// Broker while PEERS_TEST_EMBEDDED_START_HOLD names a missing path, that it
// holds the persistence directory lock and logs no start while held, and that
// it serves the Broker once the path exists.
func TestEmbeddedStartHoldWaitsForPath(t *testing.T) {
	holdPath := filepath.Join(t.TempDir(), "hold")
	t.Setenv(testHoldEmbeddedStartEnv, holdPath)
	persist := filepath.Join(t.TempDir(), "persist")
	logs := &syncBuffer{}
	cfg := newFakeConfig(t.TempDir())
	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{PersistDir: persist, LogOutput: logs}, &embeddedAssembler{})

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := e.DialLocal(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("DialLocal during the hold = %v, want context.DeadlineExceeded", err)
	}
	for _, event := range embeddedLogEvents(logs) {
		if event == EvEmbeddedBrokerStarted {
			t.Fatalf("the embedded Broker logged started during the hold: %s", logs.String())
		}
	}
	if lock, err := openPersistDir(persist, "", ""); !errors.Is(err, ErrPersistDirInUse) {
		if lock != nil {
			lock.Release()
		}
		t.Fatalf("opening the persistence directory during the hold = (%v, %v), want ErrPersistDirInUse", lock, err)
	}

	if err := os.WriteFile(holdPath, nil, 0o600); err != nil {
		t.Fatalf("write hold path: %v", err)
	}
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()
}

// TestEmbeddedStartHoldStopEndsStartup checks that Stop ends a startup held by
// PEERS_TEST_EMBEDDED_START_HOLD and releases the persistence directory lock.
func TestEmbeddedStartHoldStopEndsStartup(t *testing.T) {
	holdPath := filepath.Join(t.TempDir(), "hold")
	t.Setenv(testHoldEmbeddedStartEnv, holdPath)
	persist := filepath.Join(t.TempDir(), "persist")
	cfg := newFakeConfig(t.TempDir())
	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{PersistDir: persist, LogOutput: &syncBuffer{}}, &embeddedAssembler{})

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := e.DialLocal(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("DialLocal during the hold = %v, want context.DeadlineExceeded", err)
	}

	stopped := make(chan struct{})
	go func() {
		e.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(embeddedWait):
		if err := os.WriteFile(holdPath, nil, 0o600); err != nil {
			t.Fatalf("write hold path: %v", err)
		}
		t.Fatal("Stop did not return after the embedded startup hold")
	}
	if _, err := e.DialLocal(context.Background()); !errors.Is(err, ErrEmbeddedStopped) {
		t.Errorf("DialLocal after Stop = %v, want ErrEmbeddedStopped", err)
	}
	lock, err := openPersistDir(persist, "", "")
	if err != nil {
		t.Fatalf("the persistence directory is still locked after Stop: %v", err)
	}
	lock.Release()
	if got := cfg.CloseCount(); got != 1 {
		t.Errorf("config closes after Stop = %d, want 1", got)
	}
}

// TestEmbeddedStartHoldStopWithPendingPairReleasesWaiter checks that Stop ends a
// startup held by PEERS_TEST_EMBEDDED_START_HOLD with a pending pairing, so
// WaitPairOutcome returns and the pairing ends without a notice.
func TestEmbeddedStartHoldStopWithPendingPairReleasesWaiter(t *testing.T) {
	const address = "192.0.2.10:17443"
	holdPath := filepath.Join(t.TempDir(), "hold")
	t.Setenv(testHoldEmbeddedStartEnv, holdPath)
	cfg := newFakeConfig(t.TempDir())
	cfg.setValue("link.dial_timeout", config.Value{Kind: config.KindDuration, Duration: 30 * time.Second})
	e := startEmbedded(context.Background(), EmbeddedOptions{
		Pair:      &EmbeddedPair{Address: address, Key: "K"},
		LogOutput: &syncBuffer{},
	}, embeddedSeams{Config: cfg, Assemblers: []Assembler{&embeddedAssembler{}}})
	t.Cleanup(e.Stop)

	deadline := time.Now().Add(embeddedWait)
	for len(cfg.embeddedLoadCalls()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the embedded Broker's startup did not load the configuration before holding")
		}
		time.Sleep(time.Millisecond)
	}
	if text, pending := e.PairPending(); !pending || text != wantHeadlessInProgressText(address) {
		t.Fatalf("PairPending during the hold = (%q, %v), want the in-progress notice", text, pending)
	}

	done := make(chan struct{})
	go func() {
		e.WaitPairOutcome(context.Background())
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("WaitPairOutcome returned while the startup was held")
	case <-time.After(50 * time.Millisecond):
	}

	stopped := make(chan struct{})
	go func() {
		e.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(embeddedWait):
		if err := os.WriteFile(holdPath, nil, 0o600); err != nil {
			t.Fatalf("write hold path: %v", err)
		}
		t.Fatal("Stop did not return after the embedded startup hold")
	}
	select {
	case <-done:
	case <-time.After(embeddedWait):
		t.Fatal("WaitPairOutcome did not return after Stop ended the held startup")
	}
	if text, pending := e.PairPending(); pending || text != "" {
		t.Errorf("PairPending after Stop = (%q, %v), want (\"\", false)", text, pending)
	}
	if notice, ok := e.PairNotice(); ok || notice != "" {
		t.Errorf("PairNotice after Stop = (%q, %v), want (\"\", false)", notice, ok)
	}
}

// loadGatedConfig reports link.dial_timeout only after LoadEmbedded has
// returned, as the configuration package does.
type loadGatedConfig struct {
	*fakeConfig
	loaded chan struct{}
}

func newLoadGatedConfig(t *testing.T) *loadGatedConfig {
	t.Helper()
	return &loadGatedConfig{fakeConfig: newFakeConfig(t.TempDir()), loaded: make(chan struct{})}
}

func (c *loadGatedConfig) LoadEmbedded(o config.EmbeddedOptions) error {
	err := c.fakeConfig.LoadEmbedded(o)
	if err == nil {
		select {
		case <-c.loaded:
		default:
			close(c.loaded)
		}
	}
	return err
}

func (c *loadGatedConfig) Get(key string) (config.Value, error) {
	if key == "link.dial_timeout" {
		select {
		case <-c.loaded:
		default:
			return config.Value{}, config.ErrNotLoaded
		}
	}
	return c.fakeConfig.Get(key)
}

// TestEmbeddedStartHoldAfterConfigLoad checks that the startup hold begins
// after the configuration loads, so WaitPairOutcome during the hold uses the
// configured link.dial_timeout rather than the 5-second fallback.
func TestEmbeddedStartHoldAfterConfigLoad(t *testing.T) {
	const address = "192.0.2.10:17443"
	holdPath := filepath.Join(t.TempDir(), "hold")
	t.Setenv(testHoldEmbeddedStartEnv, holdPath)
	timers := recordPairWaitTimers(t)
	cfg := newLoadGatedConfig(t)
	cfg.setValue("link.dial_timeout", config.Value{Kind: config.KindDuration, Duration: 10 * time.Second})
	e := startEmbedded(context.Background(), EmbeddedOptions{
		Pair:      &EmbeddedPair{Address: address, Key: "K"},
		LogOutput: &syncBuffer{},
	}, embeddedSeams{Config: cfg, Assemblers: []Assembler{&embeddedAssembler{}}})
	t.Cleanup(e.Stop)

	select {
	case <-cfg.loaded:
	case <-time.After(embeddedWait):
		t.Fatal("the embedded Broker's startup did not load the configuration before holding")
	}

	dialCtx, dialCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer dialCancel()
	if _, err := e.DialLocal(dialCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("DialLocal during the hold = %v, want context.DeadlineExceeded", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	e.WaitPairOutcome(ctx)
	if got := timers.snapshot(); len(got) != 1 || got[0] != 10*time.Second {
		t.Errorf("WaitPairOutcome timer durations during the hold = %v, want [10s]", got)
	}

	if err := os.WriteFile(holdPath, nil, 0o600); err != nil {
		t.Fatalf("write hold path: %v", err)
	}
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()
}

// TestEmbeddedStartHoldUnsetDoesNotWait checks that an empty
// PEERS_TEST_EMBEDDED_START_HOLD lets the startup serve the Broker without
// waiting.
func TestEmbeddedStartHoldUnsetDoesNotWait(t *testing.T) {
	t.Setenv(testHoldEmbeddedStartEnv, "")
	cfg := newFakeConfig(t.TempDir())
	e := startEmbeddedForTest(t, cfg, EmbeddedOptions{LogOutput: &syncBuffer{}}, &embeddedAssembler{})
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()
}
