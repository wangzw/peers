package main

import (
	"context"
	"io"
	"net"
	"testing"

	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/service"
	"github.com/wangzw/peers/internal/update"
)

type stubStatusCall struct {
	stdout io.Writer
	asJSON bool
}

type stubAuditCall struct {
	stdout io.Writer
	limit  uint32
	asJSON bool
}

type stubDeps struct {
	euid              func() int
	runBroker         func(ctx context.Context, o brokerOptions) error
	runRelay          func(ctx context.Context, version string) error
	classifyBrokerErr func(err error) startFailure
	protocolVersions  func() (local, link uint32)
	startEmbedded     func(ctx context.Context, o broker.EmbeddedOptions) mcpEmbeddedBroker
	runMCP            func(ctx context.Context, o mcpRunOptions) error
	runStatus         func(ctx context.Context, stdout io.Writer, asJSON bool) error
	runAudit          func(ctx context.Context, stdout io.Writer, limit uint32, asJSON bool) error
	serviceInstalled  func(level service.Level) (bool, error)

	localAddressBroker   func(ctx context.Context) (termcmd.AddressBroker, error)
	pairedAddressBrokers func(ctx context.Context) ([]termcmd.AddressBroker, error)

	updateAPIBase func() string
	updateRun     func(ctx context.Context, o update.RunOptions) (update.Outcome, error)

	brokerErr      error
	relayErr       error
	classifyResult startFailure
	mcpErr         error
	statusErr      error
	auditErr       error

	runOutcome update.Outcome
	runErr     error

	brokerCalls   []brokerOptions
	relayCalls    []string
	startCalls    []broker.EmbeddedOptions
	mcpCalls      int
	mcpRunOptions []mcpRunOptions
	statusCalls   []stubStatusCall
	auditCalls    []stubAuditCall
	runCalls      []update.RunOptions

	localAddressCalls  int
	pairedAddressCalls int
}

// stubEmbeddedBroker is the embedded Broker the start seam returns unless a
// test supplies its own.
type stubEmbeddedBroker struct {
	dial    func(ctx context.Context) (net.Conn, error)
	notice  func() (string, bool)
	pending func() (string, bool)
	wait    func(ctx context.Context)
	stopped bool
}

func (b *stubEmbeddedBroker) DialLocal(ctx context.Context) (net.Conn, error) {
	if b.dial != nil {
		return b.dial(ctx)
	}
	return nil, nil
}

func (b *stubEmbeddedBroker) PairNotice() (string, bool) {
	if b.notice != nil {
		return b.notice()
	}
	return "", false
}

func (b *stubEmbeddedBroker) PairPending() (string, bool) {
	if b.pending != nil {
		return b.pending()
	}
	return "", false
}

func (b *stubEmbeddedBroker) WaitPairOutcome(ctx context.Context) {
	if b.wait != nil {
		b.wait(ctx)
	}
}

func (b *stubEmbeddedBroker) Stop() { b.stopped = true }

func (s *stubDeps) deps() deps {
	return deps{
		euid: func() int {
			if s.euid != nil {
				return s.euid()
			}
			// A non-root account keeps the default-level tests independent of
			// the account running them.
			return 1000
		},
		runBroker: func(ctx context.Context, o brokerOptions) error {
			s.brokerCalls = append(s.brokerCalls, o)
			if s.runBroker != nil {
				return s.runBroker(ctx, o)
			}
			return s.brokerErr
		},
		runRelay: func(ctx context.Context, version string) error {
			s.relayCalls = append(s.relayCalls, version)
			if s.runRelay != nil {
				return s.runRelay(ctx, version)
			}
			return s.relayErr
		},
		classifyBrokerErr: func(err error) startFailure {
			if s.classifyBrokerErr != nil {
				return s.classifyBrokerErr(err)
			}
			return s.classifyResult
		},
		protocolVersions: func() (uint32, uint32) {
			if s.protocolVersions != nil {
				return s.protocolVersions()
			}
			return 0, 0
		},
		startEmbedded: func(ctx context.Context, o broker.EmbeddedOptions) mcpEmbeddedBroker {
			s.startCalls = append(s.startCalls, o)
			if s.startEmbedded != nil {
				return s.startEmbedded(ctx, o)
			}
			return &stubEmbeddedBroker{}
		},
		runMCP: func(ctx context.Context, o mcpRunOptions) error {
			s.mcpCalls++
			s.mcpRunOptions = append(s.mcpRunOptions, o)
			if s.runMCP != nil {
				return s.runMCP(ctx, o)
			}
			return s.mcpErr
		},
		runStatus: func(ctx context.Context, stdout io.Writer, asJSON bool) error {
			s.statusCalls = append(s.statusCalls, stubStatusCall{stdout: stdout, asJSON: asJSON})
			if s.runStatus != nil {
				return s.runStatus(ctx, stdout, asJSON)
			}
			return s.statusErr
		},
		runAudit: func(ctx context.Context, stdout io.Writer, limit uint32, asJSON bool) error {
			s.auditCalls = append(s.auditCalls, stubAuditCall{stdout: stdout, limit: limit, asJSON: asJSON})
			if s.runAudit != nil {
				return s.runAudit(ctx, stdout, limit, asJSON)
			}
			return s.auditErr
		},
		serviceInstalled: func(level service.Level) (bool, error) {
			if s.serviceInstalled != nil {
				return s.serviceInstalled(level)
			}
			return false, nil
		},
		peerNames: func(context.Context) ([]string, error) { return nil, nil },
		localAddressBroker: func(ctx context.Context) (termcmd.AddressBroker, error) {
			s.localAddressCalls++
			if s.localAddressBroker != nil {
				return s.localAddressBroker(ctx)
			}
			return termcmd.AddressBroker{}, nil
		},
		pairedAddressBrokers: func(ctx context.Context) ([]termcmd.AddressBroker, error) {
			s.pairedAddressCalls++
			if s.pairedAddressBrokers != nil {
				return s.pairedAddressBrokers(ctx)
			}
			return nil, nil
		},
		updateAPIBase: func() string {
			if s.updateAPIBase != nil {
				return s.updateAPIBase()
			}
			return "https://api.example"
		},
		updateRun: func(ctx context.Context, o update.RunOptions) (update.Outcome, error) {
			s.runCalls = append(s.runCalls, o)
			if s.updateRun != nil {
				return s.updateRun(ctx, o)
			}
			return s.runOutcome, s.runErr
		},
	}
}

// assertNoCalls fails when any broker, relay, MCP, status, audit or update seam
// was reached.
func (s *stubDeps) assertNoCalls(t *testing.T) {
	t.Helper()

	if len(s.brokerCalls)+len(s.relayCalls)+len(s.startCalls)+s.mcpCalls+
		len(s.statusCalls)+len(s.auditCalls)+len(s.runCalls)+s.localAddressCalls+s.pairedAddressCalls > 0 {
		t.Fatalf("a command reached a dependency: broker %v, relay %v, embedded %v, mcp %d, status %d, audit %d, update %d, local address %d, paired address %d",
			s.brokerCalls, s.relayCalls, s.startCalls, s.mcpCalls,
			len(s.statusCalls), len(s.auditCalls), len(s.runCalls),
			s.localAddressCalls, s.pairedAddressCalls)
	}
}

// TestExitCodeForIsDistinctPerStartupFailure checks that each startup failure
// maps to a dedicated exit code.
func TestExitCodeForIsDistinctPerStartupFailure(t *testing.T) {
	failures := []startFailure{
		failAlreadyRunning,
		failListenUnavailable,
		failInvalidConfig,
		failRuntimeDir,
	}
	seen := make(map[int]startFailure, len(failures))
	for _, f := range failures {
		code := exitCodeFor(f)
		if code == 0 || code == 1 || code == 2 {
			t.Errorf("exitCodeFor(%v) = %d, want a dedicated startup failure code", f, code)
		}
		if prev, ok := seen[code]; ok {
			t.Errorf("exitCodeFor(%v) and exitCodeFor(%v) both return %d", f, prev, code)
		}
		seen[code] = f
	}
}

// TestExitCodeForTable checks exitCodeFor's mapping for every failure,
// including an unclassified value.
func TestExitCodeForTable(t *testing.T) {
	tests := []struct {
		failure startFailure
		want    int
	}{
		{failOther, 1},
		{failAlreadyRunning, 3},
		{failListenUnavailable, 4},
		{failInvalidConfig, 5},
		{failRuntimeDir, 8},
		{failInvalidListen, 2},
		{startFailure(99), 1},
	}
	for _, tt := range tests {
		if got := exitCodeFor(tt.failure); got != tt.want {
			t.Errorf("exitCodeFor(%v) = %d, want %d", tt.failure, got, tt.want)
		}
	}
}

// TestExitCodeSixUnassigned checks that no startup failure maps to exit code 6.
func TestExitCodeSixUnassigned(t *testing.T) {
	for f := failOther; f <= failInvalidListen; f++ {
		if got := exitCodeFor(f); got == 6 {
			t.Errorf("exitCodeFor(%v) = 6, want code 6 unassigned", f)
		}
	}
}

// TestExitServiceDegraded checks that exitServiceDegraded is 3, shared only
// with exitAlreadyRunning, and distinct from the generic and usage codes.
func TestExitServiceDegraded(t *testing.T) {
	if exitServiceDegraded != 3 {
		t.Fatalf("exitServiceDegraded = %d, want 3", exitServiceDegraded)
	}
	for _, other := range []struct {
		name string
		code int
	}{
		{"exitFailure", exitFailure},
		{"exitUsage", exitUsage},
	} {
		if exitServiceDegraded == other.code {
			t.Errorf("exitServiceDegraded shares %d with %s", other.code, other.name)
		}
	}
	if exitServiceDegraded != exitAlreadyRunning {
		t.Errorf("exitServiceDegraded = %d, want the documented shared value %d of exitAlreadyRunning", exitServiceDegraded, exitAlreadyRunning)
	}
	for f := failOther; f <= failInvalidListen; f++ {
		if got := exitCodeFor(f); got == exitServiceDegraded && f != failAlreadyRunning {
			t.Errorf("exitCodeFor(%d) = %d, want only failAlreadyRunning to share %d", f, got, exitServiceDegraded)
		}
	}
}
