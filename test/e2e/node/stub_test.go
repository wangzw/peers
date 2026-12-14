package node

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// stubHandlers re-executes this test binary as a stand-in program, which
// TestMain runs when E2E_NODE_STUB names it.
var stubHandlers = map[string]func() int{}

func registerStub(name string, fn func() int) {
	stubHandlers[name] = fn
}

func init() {
	registerStub("mcp", runMCPStub)
	registerStub("relay-proc", runRelayProcStub)
}

// TestMain re-executes the test binary as a stand-in program when
// E2E_NODE_STUB is set, and otherwise runs the tests.
func TestMain(m *testing.M) {
	if mode := os.Getenv("E2E_NODE_STUB"); mode != "" {
		fn, ok := stubHandlers[mode]
		if !ok {
			fmt.Fprintf(os.Stderr, "node stub: unknown mode %q\n", mode)
			os.Exit(2)
		}
		os.Exit(fn())
	}
	os.Exit(m.Run())
}

type stubEchoOut struct {
	Env  map[string]string `json:"env"`
	Cwd  string            `json:"cwd"`
	Args []string          `json:"args"`
}

// stubEchoIn gives echo_env one declared parameter, so a test can read an
// input schema through ToolInfo.
type stubEchoIn struct {
	Note string `json:"note,omitempty" jsonschema:"an optional note"`
}

func runMCPStub() int {
	watchStubSignals()

	server := mcp.NewServer(&mcp.Implementation{Name: "e2e-node-stub", Version: "0"},
		&mcp.ServerOptions{Instructions: "stub instructions"})
	mcp.AddTool[stubEchoIn, stubEchoOut](
		server,
		&mcp.Tool{Name: "echo_env", Description: "Returns the arguments, environment and working directory of the server process."},
		func(context.Context, *mcp.CallToolRequest, stubEchoIn) (*mcp.CallToolResult, stubEchoOut, error) {
			env := make(map[string]string)
			for _, entry := range os.Environ() {
				name, value, _ := strings.Cut(entry, "=")
				env[name] = value
			}
			cwd, err := os.Getwd()
			if err != nil {
				return nil, stubEchoOut{}, err
			}
			return nil, stubEchoOut{Env: env, Cwd: cwd, Args: append([]string(nil), os.Args[1:]...)}, nil
		},
	)
	mcp.AddTool[any, any](
		server,
		&mcp.Tool{Name: "fail", Description: "Always returns an error result."},
		func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{
				IsError: true,
				Content: []mcp.Content{&mcp.TextContent{Text: "stub failure"}},
			}, nil, nil
		},
	)
	mcp.AddTool[any, any](
		server,
		&mcp.Tool{Name: "block", Description: "Writes a marker to standard error and blocks until the call is cancelled."},
		func(ctx context.Context, _ *mcp.CallToolRequest, _ any) (*mcp.CallToolResult, any, error) {
			_, _ = fmt.Fprintln(os.Stderr, "stub block tool entered")
			<-ctx.Done()
			return nil, nil, ctx.Err()
		},
	)

	if err := server.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		fmt.Fprintf(os.Stderr, "node stub: serving MCP: %v\n", err)
		return 1
	}
	return 0
}

// runRelayProcStub stands in for the peers-relay run process. STUB_RELAY_MODE
// selects its behaviour: ready writes the status record at once, later writes a
// record naming another pid first and its own after a delay, fail exits with a
// failure line, and never writes no record. A ready, later or never process
// parks until a signal ends it.
func runRelayProcStub() int {
	watchStubSignals()

	// STUB_RELAY_PID_DELAY postpones the stand-in's bookkeeping, so a test can
	// keep the relay from writing anything within its readiness bound.
	if delay := os.Getenv("STUB_RELAY_PID_DELAY"); delay != "" {
		if d, err := time.ParseDuration(delay); err == nil {
			time.Sleep(d)
		}
	}
	writeStubFile(os.Getenv("STUB_RELAY_ARGV0"), os.Args[0])
	writeStubFile(os.Getenv("STUB_RELAY_ARGS"), strings.Join(os.Args[1:], " "))
	writeStubFile(os.Getenv("STUB_RELAY_PIDFILE"), strconv.Itoa(os.Getpid()))

	statusPath := os.Getenv("STUB_RELAY_STATUS")
	tag := os.Getenv("STUB_RELAY_TAG")
	switch os.Getenv("STUB_RELAY_MODE") {
	case "fail":
		fmt.Fprintln(os.Stderr, relayStderrPrefix+"boom")
		return 1
	case "later":
		writeRelayStatusRecord(statusPath, os.Getpid()+1)
		time.Sleep(500 * time.Millisecond)
		// The log line goes before the record naming the process itself, so a
		// start that reports ready always has it.
		_, _ = fmt.Fprintln(os.Stdout, "relay-stub:"+tag)
		writeRelayStatusRecord(statusPath, os.Getpid())
	case "never":
		_, _ = fmt.Fprintln(os.Stdout, "relay-stub:"+tag)
	default:
		_, _ = fmt.Fprintln(os.Stdout, "relay-stub:"+tag)
		writeRelayStatusRecord(statusPath, os.Getpid())
	}

	// Park until the signal handler exits the process. Sleeping in a loop keeps
	// the runtime from reporting a deadlock for a permanently blocked select.
	for {
		time.Sleep(time.Hour)
	}
}

func writeRelayStatusRecord(path string, pid int) {
	if path == "" {
		return
	}
	_ = os.WriteFile(path, []byte(fmt.Sprintf(`{"pid":%d}`, pid)), 0o600)
}

func writeStubFile(path, value string) {
	if path == "" {
		return
	}
	_ = os.WriteFile(path, []byte(value), 0o644)
}

func watchStubSignals() {
	signals := make(chan os.Signal, 4)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	ignoreInterrupt := os.Getenv("STUB_IGNORE_INT") == "1"
	logPath := os.Getenv("STUB_SIGNAL_LOG")

	go func() {
		for sig := range signals {
			if logPath != "" {
				file, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
				if err == nil {
					_, _ = file.WriteString(sig.String() + "\n")
					_ = file.Close()
				}
			}
			if sig == os.Interrupt && ignoreInterrupt {
				continue
			}
			os.Exit(0)
		}
	}()
}
