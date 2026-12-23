package broker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/runlog"
)

// Run-log events of an embedded Broker.
const (
	EvEmbeddedBrokerStarted     = "embedded_broker_started"
	EvEmbeddedBrokerStartFailed = "embedded_broker_start_failed"
	EvEmbeddedBrokerStopped     = "embedded_broker_stopped"
	EvEmbeddedBrokerPairing     = "embedded_broker_pairing"
)

// ErrEmbeddedStopped is returned by DialLocal once Stop has begun.
var ErrEmbeddedStopped = errors.New("the embedded Broker stopped")

// errEmbeddedStartupEnded reports a startup ended by its parent context before
// the Broker started. It matches neither context.Canceled nor
// context.DeadlineExceeded, so a client reads it as a failed startup rather than
// one still in progress.
var errEmbeddedStartupEnded = errors.New("the embedded Broker's startup ended before the Broker started")

// EmbeddedOptions configures StartEmbedded.
type EmbeddedOptions struct {
	// PersistDir is an absolute path; empty keeps every record in memory.
	PersistDir string
	// Relays are the --relay entries, each with APIKeyEnv set and APIKey empty;
	// addresses as typed.
	Relays []config.RelayEntry
	// LookupEnv resolves an api_key_env; cmd/peers gives one that removes each
	// variable it reads.
	LookupEnv func(name string) (string, bool)
	// Pair is the headless pairing from PEERS_PAIR_ADDRESS and PEERS_PAIR_KEY;
	// nil when neither is set.
	Pair *EmbeddedPair
	// Version is the version this process reports.
	Version string
	// LogOutput receives the run log; nil means standard error. The run-log
	// level follows log.level.
	LogOutput io.Writer
	// LocalProtocolVersion is the local protocol version; 0 means
	// localpb.ProtocolVersion.
	LocalProtocolVersion uint32
	// LinkProtocolVersion is the link protocol version; 0 means
	// linkpb.ProtocolVersion.
	LinkProtocolVersion uint32
}

// EmbeddedPair is the headless pairing a session's environment asks for.
// Problem is set instead of Address and Key when only one variable was set or
// one was empty.
type EmbeddedPair struct {
	Address, Key string
	Problem      string
}

// embeddedSeams are the unexported injection points StartEmbedded's unit tests
// use; the exported StartEmbedded passes an empty value.
type embeddedSeams struct {
	// Config replaces the config package's singleton access when set.
	Config ConfigSource
	// Assemblers replaces DefaultAssemblers when set.
	Assemblers []Assembler
	// Deps are base dependencies; the startup fills in Config, Logger,
	// Embedded, System, Version, the protocol version and ReadPeerCred.
	Deps Deps
	// StaleTempSweeps replaces the lifecycle's module sweeps when set.
	StaleTempSweeps []staleTempSweep
}

// embeddedRun is the state a started embedded Broker shuts down.
type embeddedRun struct {
	cfg        ConfigSource
	deps       Deps
	b          *Broker
	asm        *Assembly
	components []Component
	lock       *persistDirLock
}

// Embedded is a running or failed embedded Broker.
type Embedded struct {
	done      chan struct{}
	stopBegun chan struct{}
	stopped   chan struct{}
	stopOnce  sync.Once

	cancelStart context.CancelFunc
	cancelLife  context.CancelFunc
	listener    *embeddedListener

	mu       sync.Mutex
	stopping bool
	err      error
	running  *embeddedRun
	cfg      ConfigSource
	lock     *persistDirLock
	logger   *slog.Logger

	// pairWG tracks the headless pairing goroutine Stop waits for.
	pairWG sync.WaitGroup
	// pairMu protects the headless pairing's notice and in-progress state.
	pairMu          sync.Mutex
	pairNotice      string
	pairNoticeOK    bool
	pairPending     bool
	pairPendingText string
	pairDone        chan struct{}
}

// StartEmbedded starts an embedded Broker in its own goroutine and returns at
// once. ctx is the startup's parent context: ending it fails a startup still in
// progress, and never stops a started Broker.
func StartEmbedded(ctx context.Context, o EmbeddedOptions) *Embedded {
	return startEmbedded(ctx, o, embeddedSeams{})
}

// startEmbedded is StartEmbedded with the test seams.
func startEmbedded(ctx context.Context, o EmbeddedOptions, seams embeddedSeams) *Embedded {
	cfg := seams.Config
	if cfg == nil {
		cfg = PackageConfig()
	}
	startCtx, cancelStart := context.WithCancel(ctx)
	// The Broker's lifetime is its own: ending the caller's context after the
	// startup finished must not stop the periodic checks. Only Stop cancels it.
	lifeCtx, cancelLife := context.WithCancel(context.Background())
	e := &Embedded{
		done:        make(chan struct{}),
		stopBegun:   make(chan struct{}),
		stopped:     make(chan struct{}),
		cancelStart: cancelStart,
		cancelLife:  cancelLife,
		listener:    newEmbeddedListener(),
		cfg:         cfg,
	}
	// Set the pairing state before the startup goroutine starts: a tool call
	// that arrives during the startup must already see it.
	if o.Pair != nil {
		if o.Pair.Problem != "" {
			e.setPairNotice(notAttemptedPairNotice(o.Pair.Problem))
		} else {
			e.pairMu.Lock()
			e.pairPending = true
			e.pairPendingText = headlessPairInProgressNotice(o.Pair.Address)
			e.pairDone = make(chan struct{})
			e.pairMu.Unlock()
		}
	}
	go e.run(startCtx, lifeCtx, o, seams)
	return e
}

// run is the startup goroutine. It logs the startup's outcome and records a
// failure for DialLocal; a success leaves the running state for Stop.
func (e *Embedded) run(ctx, lifeCtx context.Context, o EmbeddedOptions, seams embeddedSeams) {
	defer close(e.done)

	level := new(slog.LevelVar)
	level.Set(slog.LevelInfo)
	out := o.LogOutput
	if out == nil {
		out = os.Stderr
	}
	logger := runlog.NewLogger(out, level)
	e.mu.Lock()
	e.logger = logger
	e.mu.Unlock()

	if err := e.startup(ctx, lifeCtx, o, seams, logger, level); err != nil {
		// A startup the parent context ended reads as a failed startup, never as
		// one still in progress: a caller cannot tell a context error of the
		// startup from its own.
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			err = errEmbeddedStartupEnded
		}
		e.mu.Lock()
		e.err = err
		e.mu.Unlock()
		e.finishHeadlessPairing()
		logger.Error(EvEmbeddedBrokerStartFailed, "error", err.Error())
	}
}

// startup acquires the persistence directory lock and the configuration, builds
// and starts the Broker, and returns nil once it serves its in-process listener;
// every failure has already unwound what it acquired.
func (e *Embedded) startup(ctx, lifeCtx context.Context, o EmbeddedOptions, seams embeddedSeams, logger *slog.Logger, level *slog.LevelVar) error {
	cfg := e.cfg
	var lock *persistDirLock
	if o.PersistDir != "" {
		systemDir, userDir, dirErr := cfg.BrokerDataDirs()
		if dirErr != nil && systemDir == "" {
			return fmt.Errorf("cannot determine the system Broker's data directory: %w", dirErr)
		}
		var err error
		lock, err = openPersistDirAsLogged(o.PersistDir, systemDir, userDir, persistHolderSession, true, logger)
		if err != nil {
			return err
		}
		e.mu.Lock()
		e.lock = lock
		e.mu.Unlock()
	}
	releaseLock := func() {
		if lock != nil {
			lock.Release()
			e.mu.Lock()
			e.lock = nil
			e.mu.Unlock()
		}
	}

	if err := cfg.LoadEmbedded(config.EmbeddedOptions{
		PersistDir: o.PersistDir,
		Relays:     o.Relays,
		LookupEnv:  o.LookupEnv,
		Logger:     logger,
	}); err != nil {
		releaseLock()
		return err
	}
	if !holdEmbeddedStart(ctx) {
		cfg.Close()
		releaseLock()
		return ctx.Err()
	}

	deps := seams.Deps
	deps.Config = cfg
	deps.Logger = logger
	deps.Version = o.Version
	deps.Embedded = true
	deps.System = false
	deps.LocalProtocolVersion = o.LocalProtocolVersion
	deps.ReadPeerCred = embeddedReadPeerCred
	if deps.Clock == nil {
		deps.Clock = SystemClock()
	}
	asm := &Assembly{LinkProtocolVersion: o.LinkProtocolVersion}
	lc := newBrokerLifecycle(cfg, deps, asm)
	lc.loaded = true
	lc.staleTempSweeps = seams.StaleTempSweeps

	// The run-log level follows log.level, as it does in Run.
	if v, err := cfg.Get("log.level"); err == nil && v.Kind == config.KindString {
		if lv, err := runlog.ParseLogLevel(v.String); err == nil {
			level.Set(lv)
		}
	}
	cfg.Subscribe("log.level", func(_, newVal config.Value) {
		if newVal.Kind != config.KindString {
			return
		}
		lv, err := runlog.ParseLogLevel(newVal.String)
		if err != nil {
			return
		}
		level.Set(lv)
		logger.Info(EvLogLevelChanged, "level", newVal.String)
	})

	unwind := func() {
		lc.unwind()
		releaseLock()
	}
	assemblers := seams.Assemblers
	if assemblers == nil {
		assemblers = DefaultAssemblers()
	}

	// Only the persistence-directory lock holder reaches here, so it owns any
	// temporary files an interrupted write of the previous process left behind.
	lc.warnStateFiles()
	lc.sweepStaleTemps()

	if err := ctx.Err(); err != nil {
		unwind()
		return err
	}
	if _, err := lc.assemble(ctx, assemblers); err != nil {
		unwind()
		return err
	}

	if err := ctx.Err(); err != nil {
		unwind()
		return err
	}
	if err := lc.startComponents(ctx, nil); err != nil {
		unwind()
		return err
	}
	if asm.Runner != nil {
		lc.runnerRan = true
	}
	notifyListenBound(lc.started, "")
	logger.Info(EvEmbeddedBrokerStarted, "pid", os.Getpid(), "version", o.Version, "persist_dir", o.PersistDir)
	serveBroker(lc.broker, asm, logger, e.listener)

	shutdownFailed := func() {
		shutdownBroker(cfg, lc.deps, lc.broker, asm, lc.started, nil)
		_ = e.listener.Close()
		releaseLock()
	}
	if err := ctx.Err(); err != nil {
		shutdownFailed()
		return err
	}
	if err := afterReadyComponents(ctx, lifeCtx, lc.broker, lc.deps, lc.started); err != nil {
		shutdownFailed()
		return err
	}

	e.mu.Lock()
	e.running = &embeddedRun{cfg: cfg, deps: lc.deps, b: lc.broker, asm: asm, components: lc.started, lock: lock}
	e.mu.Unlock()
	e.startHeadlessPairing(lifeCtx, o.Pair, lc.deps.Pairing, logger)
	return nil
}

// PairNotice returns the text reporting the headless pairing's outcome once it
// is known. ok is false before the outcome is known, after a startup that
// failed or stopped before the outcome was known, and when Pair was nil.
func (e *Embedded) PairNotice() (text string, ok bool) {
	e.pairMu.Lock()
	defer e.pairMu.Unlock()
	return e.pairNotice, e.pairNoticeOK
}

// DialLocal waits, bounded by ctx, for the startup to end, then returns one end
// of a close-on-exec Unix socket pair served by the Broker's local interface, or
// the startup error.
func (e *Embedded) DialLocal(ctx context.Context) (net.Conn, error) {
	select {
	case <-e.done:
	case <-e.stopBegun:
		return nil, ErrEmbeddedStopped
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	e.mu.Lock()
	stopping := e.stopping
	startErr := e.err
	e.mu.Unlock()
	if stopping {
		return nil, ErrEmbeddedStopped
	}
	if startErr != nil {
		return nil, startErr
	}

	server, client, err := newEmbeddedConnPair()
	if err != nil {
		return nil, err
	}
	if err := e.listener.enqueue(server); err != nil {
		_ = server.Close()
		_ = client.Close()
		return nil, ErrEmbeddedStopped
	}
	return client, nil
}

// Stop cancels a startup in progress and waits for it, then has config write
// every open audit merge window, shuts the Broker down in Run's order and
// releases the P lock. It is idempotent: every call returns once the shutdown
// has finished.
func (e *Embedded) Stop() {
	e.stopOnce.Do(func() {
		e.mu.Lock()
		e.stopping = true
		close(e.stopBegun)
		e.mu.Unlock()

		e.cancelStart()
		// End the Broker's lifetime so the periodic update checks and a
		// headless pairing still running stop.
		e.cancelLife()
		<-e.done
		// Wait for the headless pairing goroutine before writing the audit
		// windows it may still touch; an attempt ended by Stop sets no notice.
		e.pairWG.Wait()

		// Stop's first step, once the startup has ended: write every open audit
		// merge window before the relay client, any link or any component closes.
		// Only a startup that reached the running state has windows of this
		// instance's to write: a failed or cancelled startup closed the
		// configuration as it unwound, and another instance may have loaded it
		// since, so this Stop must not flush that instance's windows.
		e.mu.Lock()
		run := e.running
		logger := e.logger
		e.mu.Unlock()
		if run != nil {
			e.cfg.FlushAudit()
			shutdownBroker(run.cfg, run.deps, run.b, run.asm, run.components, nil)
			logger.Info(EvEmbeddedBrokerStopped)
		}
		_ = e.listener.Close()

		e.mu.Lock()
		lock := e.lock
		e.lock = nil
		e.mu.Unlock()
		if lock != nil {
			lock.Release()
		}
		close(e.stopped)
	})
	<-e.stopped
}

// embeddedReadPeerCred answers every connection with this process's own
// credentials: only this process holds both ends of the in-process socket pair,
// so there is nothing to read from it.
func embeddedReadPeerCred(net.Conn) (Caller, error) {
	return Caller{
		UID: uint32(os.Geteuid()),
		GID: uint32(os.Getegid()),
		PID: int32(os.Getpid()),
	}, nil
}

// embeddedSocketPair returns the two descriptors of a close-on-exec Unix stream
// socket pair. SOCK_CLOEXEC is not portable, so the descriptors are created and
// marked close-on-exec while ForkLock is read-held: os/exec's fork holds the
// write lock, so no fork runs between the two steps and no descriptor reaches a
// child.
func embeddedSocketPair() ([2]int, error) {
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		return [2]int{-1, -1}, err
	}
	unix.CloseOnExec(fds[0])
	unix.CloseOnExec(fds[1])
	return fds, nil
}

// newEmbeddedConnPair returns the two ends of a close-on-exec Unix stream socket
// pair; the caller serves one and dials the other.
func newEmbeddedConnPair() (server, client net.Conn, err error) {
	fds, err := embeddedSocketPair()
	if err != nil {
		return nil, nil, fmt.Errorf("creating the in-process socket pair: %w", err)
	}
	f0 := os.NewFile(uintptr(fds[0]), "embedded-broker-local-server")
	f1 := os.NewFile(uintptr(fds[1]), "embedded-broker-local-client")
	defer func() { _ = f0.Close() }()
	defer func() { _ = f1.Close() }()
	server, err = net.FileConn(f0)
	if err != nil {
		return nil, nil, fmt.Errorf("wrapping the in-process socket pair: %w", err)
	}
	client, err = net.FileConn(f1)
	if err != nil {
		_ = server.Close()
		return nil, nil, fmt.Errorf("wrapping the in-process socket pair: %w", err)
	}
	return server, client, nil
}

// embeddedListener is the in-process net.Listener DialLocal feeds. Accept blocks
// until a connection is enqueued or the listener closes.
type embeddedListener struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newEmbeddedListener() *embeddedListener {
	return &embeddedListener{conns: make(chan net.Conn), closed: make(chan struct{})}
}

func (l *embeddedListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		// A connection queued while Close races Accept is refused, not served.
		select {
		case <-l.closed:
			_ = c.Close()
			return nil, net.ErrClosed
		default:
		}
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *embeddedListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *embeddedListener) Addr() net.Addr { return embeddedAddr{} }

// enqueue hands c to the listener; it fails once the listener has closed.
func (l *embeddedListener) enqueue(c net.Conn) error {
	select {
	case <-l.closed:
		return net.ErrClosed
	default:
	}
	select {
	case l.conns <- c:
		return nil
	case <-l.closed:
		return net.ErrClosed
	}
}

// embeddedAddr names the in-process listener's address in errors and logs.
type embeddedAddr struct{}

func (embeddedAddr) Network() string { return "unix" }
func (embeddedAddr) String() string  { return "embedded" }
