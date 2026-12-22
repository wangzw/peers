package broker

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory"
	"github.com/wangzw/peers/internal/pairing"
)

// brokerLifecycle drives one Broker through the assemble, start and shutdown
// sequences Run and Embedded.Stop share. It accumulates what a failed startup
// must undo, so both callers unwind in one order.
type brokerLifecycle struct {
	cfg  ConfigSource
	deps Deps
	asm  *Assembly

	broker    *Broker
	assembled []Component // components the assemblers returned, in start order
	started   []Component // components that started successfully
	pending   []Component // components not started yet in the start sequence

	startPhase bool // the start sequence began, so a failure stops started and pending
	loaded     bool // the configuration loaded, so a failure closes it
	runnerRan  bool // the link runner was asked to listen
	failed     bool // the startup was already undone

	// staleTempSweeps overrides the module sweeps; nil selects the defaults. A
	// test sets it to observe that an empty data directory calls none.
	staleTempSweeps []staleTempSweep
}

// staleTempSweep is one module's removal of the temporary files an interrupted
// atomic write leaves in the data directory.
type staleTempSweep struct {
	module string
	remove func(string) error
}

// staleTempSweeps are the module sweeps a start runs.
var staleTempSweeps = []staleTempSweep{
	{"directory", directory.RemoveStaleTemps},
	{"pairing", pairing.RemoveStaleTemps},
	{"name-owner", RemoveStaleTemps},
}

// newBrokerLifecycle returns a lifecycle for a configuration the caller is
// loading, with the dependencies the caller assembled and the Assembly the
// assemblers fill. The assemblers may replace fields of deps through the
// pointer assemble hands them.
func newBrokerLifecycle(cfg ConfigSource, deps Deps, asm *Assembly) *brokerLifecycle {
	// Wrap the configuration before the assemblers run, so the peer assembler
	// can count the file events link audits and every file event the Broker
	// records through its own ConfigSource is counted too.
	var now = time.Now
	if deps.Clock != nil {
		now = deps.Clock.Now
	}
	wrapped := countingConfigSource{ConfigSource: cfg, state: newFileSecurityState(now)}
	cfg = wrapped
	deps.Config = wrapped
	return &brokerLifecycle{cfg: cfg, deps: deps, asm: asm}
}

// warnStateFiles writes one Warn line state_file_ignored for each state file an
// earlier release left directly in the data directory: directory.json and
// name-owners.json at every level, at the user level and in a persistence
// directory audit.log and its generations, and in a persistence directory the
// former lock file lock. The files are neither read, moved nor changed.
func (l *brokerLifecycle) warnStateFiles() {
	warnStateFilesIn(l.cfg.Paths(), l.deps.Embedded, l.deps.Logger)
}

func warnStateFilesIn(paths config.PathSet, embedded bool, logger *slog.Logger) {
	if paths.InMemory || paths.DataDir == "" {
		return
	}
	auditInDataDir := paths.StateDir != "" && filepath.Dir(paths.AuditLog) == paths.StateDir
	entries, err := os.ReadDir(paths.DataDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		warn := name == "directory.json" || name == "name-owners.json" ||
			(auditInDataDir && (name == "audit.log" || isStateAuditGeneration(name))) ||
			(embedded && name == "lock")
		if !warn {
			continue
		}
		logger.Warn(EvStateFileIgnored,
			"file", filepath.Join(paths.DataDir, name),
			"state_dir", paths.StateDir)
	}
}

// isStateAuditGeneration reports whether name is audit.log followed by a
// positive decimal generation number without a leading zero.
func isStateAuditGeneration(name string) bool {
	const prefix = "audit.log."
	if !strings.HasPrefix(name, prefix) {
		return false
	}
	digits := name[len(prefix):]
	if digits == "" || digits[0] < '1' || digits[0] > '9' {
		return false
	}
	for i := 1; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return false
		}
	}
	return true
}

// sweepStaleTemps removes the temporary files an interrupted atomic write left
// in the data directory and in the state directory. The caller holds the
// account lock or the persistence-directory lock, so no other Broker owns
// them. A missing state directory is skipped, a failure is logged and does not
// fail the start, and an embedded Broker without a persistence directory
// sweeps nothing.
func (l *brokerLifecycle) sweepStaleTemps() {
	sweepStaleTempsIn(l.cfg.Paths(), l.deps.Logger, l.staleTempSweeps)
}

// sweepStaleTempsIn removes the stale atomic-write temporary files from the
// data directory and state directory of paths, logging failures to logger.
// sweeps nil selects the default module sweeps.
func sweepStaleTempsIn(paths config.PathSet, logger *slog.Logger, sweeps []staleTempSweep) {
	dataDir := paths.DataDir
	stateDir := paths.StateDir
	if dataDir == "" && stateDir == "" {
		return
	}
	if sweeps == nil {
		sweeps = staleTempSweeps
	}
	sweep := func(dir string) {
		for _, s := range sweeps {
			if err := s.remove(dir); err != nil {
				logger.Warn(EvStaleTempsSweepFailed, "module", s.module, "dir", dir, "error", err)
			}
		}
	}
	if dataDir != "" {
		sweep(dataDir)
	}
	if stateDir != "" && stateDir != dataDir {
		if _, err := os.Stat(stateDir); !errors.Is(err, fs.ErrNotExist) {
			sweep(stateDir)
		}
	}
}

// assemble runs the assemblers in order, checks the system wiring and builds
// the Broker through New. It returns the step that failed, for the startup
// failure, and the error; the caller unwinds the lifecycle on an error.
func (l *brokerLifecycle) assemble(ctx context.Context, assemblers []Assembler) (string, error) {
	for _, a := range assemblers {
		comps, err := a.Assemble(ctx, l.cfg, &l.deps, l.asm)
		if err != nil {
			return "assemblers", fmt.Errorf("%s: %w", a.Name(), err)
		}
		l.assembled = append(l.assembled, comps...)
	}
	if l.asm.System {
		if err := systemWiringError(l.asm); err != nil {
			return "assemblers", err
		}
	}
	b, err := New(l.deps)
	if err != nil {
		return "broker", err
	}
	l.broker = b
	return "", nil
}

// startComponents starts the assembled components and extra in order. A failing
// component stops the started ones and the remaining pending ones here, in
// reverse, so each stops exactly once before the caller's unwind stops the
// delivery handlers, as Run does.
func (l *brokerLifecycle) startComponents(ctx context.Context, extra []Component) error {
	components := make([]Component, 0, len(l.assembled)+len(extra))
	components = append(components, l.assembled...)
	components = append(components, extra...)
	l.startPhase = true
	l.pending = append([]Component(nil), components...)
	for len(l.pending) > 0 {
		c := l.pending[0]
		if err := c.Start(ctx, l.broker); err != nil {
			stopComponents(l.started)
			stopComponents(l.pending)
			l.started, l.pending = nil, nil
			return fmt.Errorf("%s: %w", c.Name(), err)
		}
		l.started = append(l.started, c)
		l.pending = l.pending[1:]
	}
	return nil
}

// unwind undoes a failed startup in Run's order: the delivery handlers, the link
// runner when it listened, the components and the configuration. It runs once.
func (l *brokerLifecycle) unwind() {
	if l.failed {
		return
	}
	l.failed = true
	if l.deps.Delivery != nil {
		l.deps.Delivery.stop()
	}
	if l.asm != nil && l.asm.Runner != nil && l.runnerRan {
		l.asm.Runner.Close()
	}
	if l.startPhase {
		stopComponents(l.started)
	} else {
		stopComponents(l.assembled)
	}
	l.started, l.pending, l.assembled = nil, nil, nil
	if l.broker != nil {
		l.broker.Stop()
		l.broker = nil
	}
	if l.loaded {
		l.cfg.Close()
	}
}

// systemWiringError makes system mode fail closed: without the system
// assembler's checker every local call would be unguarded.
func systemWiringError(asm *Assembly) error {
	switch {
	case !asm.configAssembled:
		return errSystemWiring("no config assembler ran; every local call would be unguarded")
	case asm.Access == nil:
		return errSystemWiring("the system assembler installed no access checker")
	case asm.effectiveAccess != asm.Access:
		return errSystemWiring("the effective access checker is not the system assembler's")
	}
	return nil
}

// serveBroker serves ln on the Broker's local interface and starts the link. It
// reports no listen address: the caller that binds one reports it as soon as the
// bind succeeds, before the local socket and the readiness line.
func serveBroker(b *Broker, asm *Assembly, logger *slog.Logger, ln net.Listener) {
	go serveLocal(b, ln, logger)
	// Link starts after the local socket is ready; a local-only Broker still
	// starts it because it may be the dialing side of a peer.
	if asm != nil && asm.Runner != nil {
		asm.Runner.Start()
	}
}

// afterReadyComponents runs each started post-ready component's AfterReady in
// order and, for a formal release, starts the update checker last. checkCtx is
// the Broker's lifetime: ending it stops the periodic checks.
func afterReadyComponents(ctx, checkCtx context.Context, b *Broker, deps Deps, components []Component) error {
	for _, c := range components {
		pc, ok := c.(PostReadyComponent)
		if !ok {
			continue
		}
		if err := pc.AfterReady(ctx); err != nil {
			deps.Logger.Error("after_ready_failed", "component", c.Name(), "error", err)
			return err
		}
	}
	if isReleaseVersion(deps.Version) {
		b.startUpdateChecks(checkCtx)
	}
	return nil
}

// shutdownBroker runs the shutdown order Run and Embedded.Stop share: the relay
// client first, the deliveries, link, the local server, the components in
// reverse start order and the configuration. closeLocal, when set, deletes the
// local socket after the local server stops.
func shutdownBroker(cfg ConfigSource, deps Deps, b *Broker, asm *Assembly, components []Component, closeLocal func()) {
	// Close the relay client before link: it hands accepted connections to link.
	notifyBeforeLinkClose(components)
	// Cancel requests before link Close waits for its handlers, so a blocked
	// inbox write does not hold shutdown open. This also answers each delivery
	// whose adapter has already reported NOT_ACCEPTED as not delivered before
	// the link that carries it closes.
	if deps.Delivery != nil {
		deps.Delivery.stop()
	}
	if asm != nil && asm.Runner != nil {
		asm.Runner.Close()
	}
	b.Stop()
	stopComponents(components)
	if closeLocal != nil {
		closeLocal()
	}
	// The configuration must close after the link has stopped and its handlers
	// returned: the offline reply reads broker.alias afresh and would see an
	// empty string.
	cfg.Close()
}
