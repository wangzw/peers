package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/chat/cli"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
	"github.com/wangzw/peers/pkg/peers/peerstest"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// TestRelayUsersFileForLevel checks the file the production relayUsersFile
// selects for each effective uid and its home-directory failures.
func TestRelayUsersFileForLevel(t *testing.T) {
	t.Run("system level reads no home directory", func(t *testing.T) {
		t.Setenv("HOME", "")

		lvl, path, err := realDeps("dev").relayUsersFile(0)
		if err != nil {
			t.Fatalf("relayUsersFile(0): %v", err)
		}
		if lvl != relay.LevelSystem {
			t.Errorf("level = %v, want %v", lvl, relay.LevelSystem)
		}
		if want := "/etc/peers/relay-users.yaml"; path != want {
			t.Errorf("path = %q, want %q", path, want)
		}
	})

	t.Run("user level under the home directory", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("HOME", home)

		lvl, path, err := realDeps("dev").relayUsersFile(1000)
		if err != nil {
			t.Fatalf("relayUsersFile(1000): %v", err)
		}
		if lvl != relay.LevelUser {
			t.Errorf("level = %v, want %v", lvl, relay.LevelUser)
		}
		if want := filepath.Join(home, ".peers", "relay-users.yaml"); path != want {
			t.Errorf("path = %q, want %q", path, want)
		}
	})

	t.Run("empty home", func(t *testing.T) {
		t.Setenv("HOME", "")

		_, _, err := realDeps("dev").relayUsersFile(1000)
		if err == nil || !strings.HasPrefix(err.Error(), "cannot determine the home directory: ") {
			t.Fatalf("relayUsersFile(1000) = %v, want a home-directory failure", err)
		}
	})

	t.Run("relative home", func(t *testing.T) {
		t.Setenv("HOME", "relative/home")

		_, _, err := realDeps("dev").relayUsersFile(1000)
		if err == nil || !strings.HasPrefix(err.Error(), "cannot determine the home directory: ") {
			t.Fatalf("relayUsersFile(1000) = %v, want a home-directory failure", err)
		}
	})
}

// TestRealDepsAllWired checks that realDeps fills the Broker, MCP, config,
// pairing and update dependencies.
func TestRealDepsAllWired(t *testing.T) {
	t.Parallel()

	d := realDeps("v")
	if d.runBroker == nil {
		t.Error("runBroker is nil")
	}
	if d.classifyBrokerErr == nil {
		t.Error("classifyBrokerErr is nil")
	}
	if d.protocolVersions == nil {
		t.Error("protocolVersions is nil")
	}
	if d.startEmbedded == nil {
		t.Error("startEmbedded is nil")
	}
	if d.runMCP == nil {
		t.Error("runMCP is nil")
	}
	if d.runStatus == nil {
		t.Error("runStatus is nil")
	}
	if d.runAudit == nil {
		t.Error("runAudit is nil")
	}
	if d.findBroker == nil {
		t.Error("findBroker is nil")
	}
	if d.openDir == nil {
		t.Error("openDir is nil")
	}
	if d.initDir == nil {
		t.Error("initDir is nil")
	}
	if d.runConfigGet == nil {
		t.Error("runConfigGet is nil")
	}
	if d.runConfigSet == nil {
		t.Error("runConfigSet is nil")
	}
	if d.runPairingKeyCreate == nil {
		t.Error("runPairingKeyCreate is nil")
	}
	if d.runPeerList == nil {
		t.Error("runPeerList is nil")
	}
	if d.runPeerConnect == nil {
		t.Error("runPeerConnect is nil")
	}
	if d.runPeerRedial == nil {
		t.Error("runPeerRedial is nil")
	}
	if d.runPeerDisconnect == nil {
		t.Error("runPeerDisconnect is nil")
	}
	if d.findBroker == nil {
		t.Error("findBroker is nil")
	}
	if d.runCardExport == nil {
		t.Error("runCardExport is nil")
	}
	if d.runPeerAdd == nil {
		t.Error("runPeerAdd is nil")
	}
	if d.localAddressBroker == nil {
		t.Error("localAddressBroker is nil")
	}
	if d.pairedAddressBrokers == nil {
		t.Error("pairedAddressBrokers is nil")
	}
	if d.updateAPIBase == nil {
		t.Error("updateAPIBase is nil")
	}
	if d.updateRun == nil {
		t.Error("updateRun is nil")
	}
	if d.chatNew == nil {
		t.Error("chatNew is nil")
	}
	if d.chatResume == nil {
		t.Error("chatResume is nil")
	}
	if d.chatList == nil {
		t.Error("chatList is nil")
	}
	if d.chatRename == nil {
		t.Error("chatRename is nil")
	}
	if d.chatDelete == nil {
		t.Error("chatDelete is nil")
	}
}

// TestRealDepsRunMCPPassesAgentType checks that the MCP runner realDeps builds
// hands Run the agent type it receives, so an unknown value is refused by name.
func TestRealDepsRunMCPPassesAgentType(t *testing.T) {
	t.Parallel()

	err := realDeps("v").runMCP(context.Background(), mcpRunOptions{AgentType: "gemini"})
	if err == nil {
		t.Fatal("runMCP accepted an unknown agent type")
	}
	if !strings.Contains(err.Error(), "gemini") {
		t.Fatalf("runMCP error = %q, want it to name the value", err)
	}
}

// TestRealDepsRunMCPWiresStartupWait checks that the MCP runner realDeps builds
// passes the startup pending and wait sources to mcpserver.Run.
func TestRealDepsRunMCPWiresStartupWait(t *testing.T) {
	// The mcpServerRun variable is package state; keep this test serial.
	original := mcpServerRun
	t.Cleanup(func() { mcpServerRun = original })

	var got []mcpserver.Options
	mcpServerRun = func(_ context.Context, opts mcpserver.Options) error {
		got = append(got, opts)
		return nil
	}

	pending := func() (string, bool) { return "pending text", true }
	type ctxKey struct{}
	var waitedCtx context.Context
	wait := func(ctx context.Context) { waitedCtx = ctx }
	err := realDeps("v").runMCP(context.Background(), mcpRunOptions{
		AgentType:      "claude-code",
		StartupPending: pending,
		StartupWait:    wait,
	})
	if err != nil {
		t.Fatalf("runMCP: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("mcpserver.Run called %d times, want 1", len(got))
	}
	if got[0].StartupPending == nil {
		t.Fatal("Options.StartupPending = nil, want the run option")
	}
	if text, ok := got[0].StartupPending(); text != "pending text" || !ok {
		t.Errorf("Options.StartupPending() = (%q, %v), want (%q, true)", text, ok, "pending text")
	}
	if got[0].StartupWait == nil {
		t.Fatal("Options.StartupWait = nil, want the run option")
	}
	ctx := context.WithValue(context.Background(), ctxKey{}, "marker")
	got[0].StartupWait(ctx)
	if waitedCtx != ctx {
		t.Errorf("Options.StartupWait did not pass its context to the run option")
	}
}

// TestChatCommandError checks that a reported chat failure becomes a silent
// failure exit and every other error is returned unchanged.
func TestChatCommandError(t *testing.T) {
	t.Parallel()

	reported := fmt.Errorf("%w: standard output failed", cli.ErrReported)
	err := chatCommandError(reported)
	var exit *exitError
	if !errors.As(err, &exit) {
		t.Fatalf("chatCommandError(reported) = %v, want an *exitError", err)
	}
	if exit.code != exitFailure {
		t.Fatalf("chatCommandError(reported) code = %d, want %d", exit.code, exitFailure)
	}
	if exit.err != nil {
		t.Fatalf("chatCommandError(reported) carries the cause %v; app.run would print it", exit.err)
	}

	plain := errors.New("plain failure")
	if got := chatCommandError(plain); !errors.Is(got, plain) {
		t.Fatalf("chatCommandError(plain) = %v, want the error unchanged", got)
	}
	if chatCommandError(nil) != nil {
		t.Fatal("chatCommandError(nil) is not nil")
	}
}

// TestClassifyBrokerErr checks that each Broker sentinel maps to its startup
// failure through wrapping, and an unclassified error to failOther.
func TestClassifyBrokerErr(t *testing.T) {
	t.Parallel()

	tests := []struct {
		sentinel error
		want     startFailure
	}{
		{broker.ErrAlreadyRunning, failAlreadyRunning},
		{broker.ErrListenUnavailable, failListenUnavailable},
		{broker.ErrInvalidConfig, failInvalidConfig},
		{broker.ErrRuntimeDir, failRuntimeDir},
		{broker.ErrInvalidListen, failInvalidListen},
		{broker.ErrLockLost, failOther},
	}
	for _, tt := range tests {
		t.Run(tt.sentinel.Error(), func(t *testing.T) {
			t.Parallel()

			err := fmt.Errorf("%w: reason", tt.sentinel)
			if got := classifyBrokerErr(err); got != tt.want {
				t.Fatalf("classifyBrokerErr(%v) = %v, want %v", err, got, tt.want)
			}
		})
	}

	if got := classifyBrokerErr(errors.New("x")); got != failOther {
		t.Fatalf("classifyBrokerErr(unclassified) = %v, want failOther", got)
	}
	lowPort := fmt.Errorf("%w: a listen port below 1024 requires root", broker.ErrListenUnavailable)
	if got := classifyBrokerErr(lowPort); got != failListenUnavailable {
		t.Fatalf("classifyBrokerErr(low port) = %v, want failListenUnavailable", got)
	}
	if got := exitCodeFor(failListenUnavailable); got != 4 {
		t.Fatalf("the listen failure exit code = %d, want 4", got)
	}
	if got := classifyBrokerErr(nil); got != failOther {
		t.Fatalf("classifyBrokerErr(nil) = %v, want failOther", got)
	}
}

// TestRealDepsBrokerOptions checks that runBroker passes the listen and
// allow-degraded options to broker.Run and leaves Ready nil.
func TestRealDepsBrokerOptions(t *testing.T) {
	// The brokerRun variable is package state; keep this test serial.
	original := brokerRun
	t.Cleanup(func() { brokerRun = original })

	var got []broker.RunOptions
	brokerRun = func(_ context.Context, opts broker.RunOptions) error {
		got = append(got, opts)
		return nil
	}

	d := realDeps("v")
	if err := d.runBroker(context.Background(), brokerOptions{}); err != nil {
		t.Fatalf("runBroker: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("broker.Run called %d times, want 1", len(got))
	}
	if got[0].Ready != nil {
		t.Fatalf("RunOptions.Ready = %#v, want a nil interface", got[0].Ready)
	}

	if err := d.runBroker(context.Background(), brokerOptions{Listen: ":17444"}); err != nil {
		t.Fatalf("runBroker with a listen address: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("broker.Run called %d times, want 2", len(got))
	}
	if got[1].Listen != ":17444" {
		t.Fatalf("RunOptions = %+v, want :17444", got[1])
	}

	if err := d.runBroker(context.Background(), brokerOptions{AllowDegraded: true}); err != nil {
		t.Fatalf("runBroker with allow-degraded: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("broker.Run called %d times, want 3", len(got))
	}
	if !got[2].AllowDegraded {
		t.Fatal("RunOptions.AllowDegraded = false, want true")
	}
}

// TestRealDepsCallTheirTermcmdFunction checks that each configuration and
// pairing dep reaches its own termcmd function.
func TestRealDepsCallTheirTermcmdFunction(t *testing.T) {
	path := peerstest.SocketPath(t)
	srv := peerstest.Start(t, path, peerstest.AdminHandlers())

	original := findBroker
	findBroker = fakelocal.Selector(path)
	t.Cleanup(func() { findBroker = original })

	d := realDeps("v")
	ctx := t.Context()

	tests := []struct {
		name     string
		method   string
		wantHead string
		run      func(w io.Writer) error
	}{
		{
			name: "runConfigGet", method: "GetConfig", wantHead: "broker.alias = hostA\n",
			run: func(w io.Writer) error { return d.runConfigGet(ctx, d.findBroker, "broker.alias", w, false) },
		},
		{
			name: "runConfigSet", method: "SetConfig", wantHead: "Changed broker.alias on the Broker: old -> new\n",
			run: func(w io.Writer) error { return d.runConfigSet(ctx, d.findBroker, "broker.alias", "new", w) },
		},
		{
			name: "runPairingKeyCreate", method: "CreatePairingKey", wantHead: "One-time pairing key of the Broker:\n",
			run: func(w io.Writer) error { return d.runPairingKeyCreate(ctx, 0, w, false) },
		},
		{
			name: "runPairingKeyCreate as JSON", method: "CreatePairingKey", wantHead: `{"format":1,`,
			run: func(w io.Writer) error { return d.runPairingKeyCreate(ctx, 0, w, true) },
		},
		{
			name: "runPeerList", method: "ListBrokers", wantHead: "Brokers: none\n",
			run: func(w io.Writer) error { return d.runPeerList(ctx, d.findBroker, w, false) },
		},
		{
			name: "runPeerList as JSON", method: "ListBrokers", wantHead: `{"format":1,"brokers":[]}`,
			run: func(w io.Writer) error { return d.runPeerList(ctx, d.findBroker, w, true) },
		},
		{
			name: "runPeerConnect", method: "Connect", wantHead: "Paired the Broker with hostB (",
			run: func(w io.Writer) error {
				return d.runPeerConnect(ctx, "hostb.example:17443", "one-time-key", w, false)
			},
		},
		{
			name: "runPeerConnect as JSON", method: "Connect", wantHead: `{"format":1,`,
			run: func(w io.Writer) error {
				return d.runPeerConnect(ctx, "hostb.example:17443", "one-time-key", w, true)
			},
		},
		{
			name: "runPeerDisconnect", method: "Disconnect", wantHead: "Unpaired the Broker from hostB.\n",
			run: func(w io.Writer) error { return d.runPeerDisconnect(ctx, d.findBroker, "hostB", w) },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := wireMethodCalls(srv, tt.method)
			var out bytes.Buffer
			if err := tt.run(&out); err != nil {
				t.Fatalf("%s: %v", tt.name, err)
			}
			if !strings.HasPrefix(out.String(), tt.wantHead) {
				t.Fatalf("%s wrote %q, want it to start with %q", tt.name, out.String(), tt.wantHead)
			}
			if got := wireMethodCalls(srv, tt.method) - before; got != 1 {
				t.Fatalf("%s called %s %d times, want 1", tt.name, tt.method, got)
			}
		})
	}
}

func wireMethodCalls(srv *peerstest.Server, method string) int {
	n := 0
	for _, call := range srv.Calls() {
		if call.Method == method {
			n++
		}
	}
	return n
}

// TestProtocolOverridesDefaultZero checks that the release seam returns zero
// versions.
func TestProtocolOverridesDefaultZero(t *testing.T) {
	t.Parallel()

	local, link := protocolOverrides()
	if local != 0 || link != 0 {
		t.Fatalf("protocolOverrides() = (%d, %d), want (0, 0)", local, link)
	}
}

// rpcHits counts the RPCs the fake Broker received, keyed by method; the fake
// serves on its own goroutine, so a mutex guards the counters.
type rpcHits struct {
	mu      sync.Mutex
	methods map[string]int
}

func (h *rpcHits) add(method string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.methods[method]++
}

func (h *rpcHits) count(method string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.methods[method]
}

func startAccountSelection(t *testing.T) (*rpcHits, *app, *bytes.Buffer) {
	t.Helper()

	hits := &rpcHits{methods: make(map[string]int)}
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, fakelocal.RecordingHandlers(hits.add))

	original := findBroker
	t.Cleanup(func() { findBroker = original })
	findBroker = fakelocal.Selector(path)

	stderr := new(bytes.Buffer)
	a := &app{
		stdin:   strings.NewReader(""),
		stdout:  new(bytes.Buffer),
		stderr:  stderr,
		version: "v0.0.0-test",
		deps:    realDeps("v0.0.0-test"),
	}
	return hits, a, stderr
}

func assertAccountRouting(t *testing.T, a *app, prog string, hits *rpcHits, args []string, method string, stderr *bytes.Buffer) {
	t.Helper()

	before := hits.count(method)
	if got := a.run(context.Background(), prog, args); got != exitOK {
		t.Fatalf("%v = %d, want %d (stderr %q)", args, got, exitOK, stderr.String())
	}
	if got := hits.count(method) - before; got != 1 {
		t.Fatalf("%v reached the selected Broker %d times, want 1", args, got)
	}
}

// TestStatusUsesTheAccountSelector checks that service status reaches the
// Broker the account selector picks.
func TestStatusUsesTheAccountSelector(t *testing.T) {
	hits, a, stderr := startAccountSelection(t)
	assertAccountRouting(t, a, progname.Broker, hits, []string{"status"}, "Status", stderr)
}

// TestAuditUsesTheAccountSelector checks that service audit reaches the Broker
// the account selector picks.
func TestAuditUsesTheAccountSelector(t *testing.T) {
	hits, a, stderr := startAccountSelection(t)
	assertAccountRouting(t, a, progname.Broker, hits, []string{"audit"}, "Audit", stderr)
}

// TestOnlineUsesTheAccountSelector checks that service online reaches the
// Broker the account selector picks.
func TestOnlineUsesTheAccountSelector(t *testing.T) {
	hits, a, stderr := startAccountSelection(t)
	assertAccountRouting(t, a, progname.Broker, hits, []string{"online"}, "SetConfig", stderr)
}

// TestOfflineUsesTheAccountSelector checks that service offline reaches the
// Broker the account selector picks.
func TestOfflineUsesTheAccountSelector(t *testing.T) {
	hits, a, stderr := startAccountSelection(t)
	assertAccountRouting(t, a, progname.Broker, hits, []string{"offline"}, "SetConfig", stderr)
}

// TestConfigListWritesKeyDescriptions checks that peers-broker config list
// writes each item's value line followed by the key's description indented four
// spaces.
func TestConfigListWritesKeyDescriptions(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.AdminHandlers())

	previous := findBroker
	findBroker = fakelocal.Selector(path)
	t.Cleanup(func() { findBroker = previous })

	stdout := new(bytes.Buffer)
	a := &app{
		stdin:  strings.NewReader(""),
		stdout: stdout,
		stderr: new(bytes.Buffer),
		deps:   realDeps("v0.0.0-test"),
	}
	if got := a.run(context.Background(), progname.Broker, []string{"config", "list"}); got != exitOK {
		t.Fatalf("config list = %d, want %d (stderr %q)", got, exitOK, a.stderr)
	}
	want := "broker.alias = hostA\n" +
		"    Alias this Broker reports: 1 to 24 characters from letters, digits, '.', '-' and '_'.\n"
	if got := stdout.String(); got != want {
		t.Errorf("config list output = %q, want %q", got, want)
	}
}

// TestRealDepsAddressSeams checks that the address deps reach Status and
// ListBrokers through findBroker and return what the reads give.
func TestRealDepsAddressSeams(t *testing.T) {
	t.Run("local Broker", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		srv := peerstest.Start(t, path, fakelocal.SampleHandlers(nil, nil))
		previous := findBroker
		findBroker = fakelocal.Selector(path)
		t.Cleanup(func() { findBroker = previous })

		before := wireMethodCalls(srv, "Status")
		got, err := realDeps("v").localAddressBroker(t.Context())
		if err != nil {
			t.Fatalf("localAddressBroker: %v", err)
		}
		var wantFP [32]byte
		copy(wantFP[:], bytes.Repeat([]byte{0xcd}, 32))
		if got.Alias != "hostA" || got.Fingerprint != wantFP {
			t.Errorf("localAddressBroker = %+v, want alias hostA and fingerprint %x", got, wantFP)
		}
		if n := wireMethodCalls(srv, "Status") - before; n != 1 {
			t.Errorf("localAddressBroker called Status %d times, want 1", n)
		}
	})

	t.Run("paired Brokers", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		peerFP := bytes.Repeat([]byte{0xab}, 32)
		srv := peerstest.Start(t, path, fakelocal.PeerBrokerHandlers("hostB", peerFP))
		previous := findBroker
		findBroker = fakelocal.Selector(path)
		t.Cleanup(func() { findBroker = previous })

		before := wireMethodCalls(srv, "ListBrokers")
		got, err := realDeps("v").pairedAddressBrokers(t.Context())
		if err != nil {
			t.Fatalf("pairedAddressBrokers: %v", err)
		}
		var wantFP [32]byte
		copy(wantFP[:], peerFP)
		if len(got) != 1 || got[0].Alias != "hostB" || got[0].Fingerprint != wantFP {
			t.Errorf("pairedAddressBrokers = %+v, want one entry with alias hostB and fingerprint %x", got, wantFP)
		}
		if n := wireMethodCalls(srv, "ListBrokers") - before; n != 1 {
			t.Errorf("pairedAddressBrokers called ListBrokers %d times, want 1", n)
		}
	})
}

// TestRealDepsCardCallsReachTermcmd checks that the card dep closures reach
// termcmd.RunCardExport and termcmd.RunPeerAdd through the selector and report
// an earlier-release Broker's Unimplemented.
func TestRealDepsCardCallsReachTermcmd(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{})
	previous := findBroker
	findBroker = fakelocal.Selector(path)
	t.Cleanup(func() { findBroker = previous })

	d := realDeps("v")
	if err := d.runCardExport(t.Context(), d.findBroker, io.Discard, false); err == nil ||
		!strings.Contains(err.Error(), "cannot export a broker card") {
		t.Fatalf("runCardExport error = %v, want the earlier-release text", err)
	}
	if err := d.runPeerAdd(t.Context(), d.findBroker, "pcard1.raw.sig", "dialer", io.Discard, false); err == nil ||
		!strings.Contains(err.Error(), "cannot add a peer from a broker card") {
		t.Fatalf("runPeerAdd error = %v, want the earlier-release text", err)
	}
}

// TestRealDepsPeerNames checks that the completion dep returns the paired
// Broker's alias through PeerNames.
func TestRealDepsPeerNames(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		ListBrokers: peerstest.ListBrokersAnswer(peerstest.ListedBroker{Alias: "hostB", IsPeer: true}),
	})
	previous := findBroker
	findBroker = fakelocal.Selector(path)
	t.Cleanup(func() { findBroker = previous })

	d := realDeps("v")
	names, err := d.peerNames(context.Background())
	if err != nil {
		t.Fatalf("peerNames: %v", err)
	}
	if len(names) != 1 || names[0] != "hostB" {
		t.Errorf("peerNames = %q, want the paired alias hostB", names)
	}
}
