package mcpserver

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const wantStartupNotice = "peers: paired with hostB (cdcdcdcd) at 192.0.2.10:17443 from PEERS_PAIR_ADDRESS; Link established, direct."

// connectStartupNoticeClient connects a client to a server whose middleware
// chain matches Run's: the update hint first, then the startup notice.
func connectStartupNoticeClient(t *testing.T, ts toolSet, source updateStatusSource, notice func() (string, bool)) *mcp.ClientSession {
	t.Helper()
	ctx := context.Background()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := newMCPServer("0.1.0", ts, log, instructions)
	if source != nil {
		server.AddReceivingMiddleware((&updateHint{
			source:          source,
			timeout:         updateStatusTimeout,
			log:             log,
			fallbackCurrent: "0.1.0",
		}).middleware)
	}
	server.AddReceivingMiddleware((&startupNotice{notice: notice}).middleware)

	ct, st := mcp.NewInMemoryTransports()
	ss, err := server.Connect(ctx, st, nil)
	if err != nil {
		t.Fatalf("server connect: %v", err)
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "1"}, nil)
	cs, err := client.Connect(ctx, ct, nil)
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	t.Cleanup(func() {
		_ = cs.Close()
		_ = ss.Wait()
	})
	return cs
}

// TestStartupNoticeWaitsForOK checks that no result carries a block while the
// source reports false, the first result after it reports true carries the
// notice, and later results do not.
func TestStartupNoticeWaitsForOK(t *testing.T) {
	var calls atomic.Int32
	ts := &stubToolSet{
		listAgents: func(context.Context, ListAgentsIn) (ListAgentsOut, error) {
			return ListAgentsOut{Self: "me@host"}, nil
		},
	}
	cs := connectStartupNoticeClient(t, ts, nil, func() (string, bool) {
		if calls.Add(1) < 2 {
			return "", false
		}
		return wantStartupNotice, true
	})

	first := callTool(t, cs, "list_agents", nil)
	if texts := contentTexts(first); len(texts) != 1 || texts[0] == wantStartupNotice {
		t.Errorf("first result content = %q, want no startup notice", texts)
	}

	second := callTool(t, cs, "list_agents", nil)
	texts := contentTexts(second)
	if len(texts) < 2 {
		t.Fatalf("second result content = %q, want the tool text and the notice", texts)
	}
	if got := texts[len(texts)-1]; got != wantStartupNotice {
		t.Errorf("second result last content = %q, want %q", got, wantStartupNotice)
	}

	third := callTool(t, cs, "list_agents", nil)
	for _, text := range contentTexts(third) {
		if text == wantStartupNotice {
			t.Errorf("third result carries the notice again: %q", contentTexts(third))
		}
	}
	if got := calls.Load(); got != 3 {
		t.Errorf("notice source called %d times, want 3 (it is asked before each tool result)", got)
	}
}

// TestStartupNoticeOnToolError checks that a tool error carries the notice and
// stays a tool error.
func TestStartupNoticeOnToolError(t *testing.T) {
	const toolErr = "list_agents failed: broker unreachable (code: internal)"
	ts := &stubToolSet{
		listAgents: func(context.Context, ListAgentsIn) (ListAgentsOut, error) {
			return ListAgentsOut{}, errors.New(toolErr)
		},
	}
	cs := connectStartupNoticeClient(t, ts, nil, func() (string, bool) {
		return wantStartupNotice, true
	})

	res := callTool(t, cs, "list_agents", nil)
	if !res.IsError {
		t.Fatal("result is not an error")
	}
	texts := contentTexts(res)
	if len(texts) != 2 {
		t.Fatalf("error result content = %q, want the error text and the notice", texts)
	}
	if texts[0] != toolErr {
		t.Errorf("first content = %q, want the error text %q", texts[0], toolErr)
	}
	if texts[1] != wantStartupNotice {
		t.Errorf("second content = %q, want %q", texts[1], wantStartupNotice)
	}
}

// TestStartupNoticeConcurrentCallsAppendOnce checks that concurrent tool calls
// append the notice on exactly one result.
func TestStartupNoticeConcurrentCallsAppendOnce(t *testing.T) {
	ts := &stubToolSet{
		listAgents: func(context.Context, ListAgentsIn) (ListAgentsOut, error) {
			return ListAgentsOut{Self: "me@host"}, nil
		},
	}
	cs := connectStartupNoticeClient(t, ts, nil, func() (string, bool) {
		return wantStartupNotice, true
	})

	const callers = 16
	var wg sync.WaitGroup
	results := make(chan *mcp.CallToolResult, callers)
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
			defer cancel()
			res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "list_agents"})
			if err != nil {
				t.Errorf("CallTool: %v", err)
				return
			}
			results <- res
		}()
	}
	wg.Wait()
	close(results)

	carried := 0
	for res := range results {
		for _, text := range contentTexts(res) {
			if text == wantStartupNotice {
				carried++
			}
		}
	}
	if carried != 1 {
		t.Errorf("startup notice appears on %d results, want 1", carried)
	}
}

// TestStartupNoticeNilFunctionLeavesResultsUnchanged checks that a nil notice
// source appends nothing.
func TestStartupNoticeNilFunctionLeavesResultsUnchanged(t *testing.T) {
	ts := &stubToolSet{
		listAgents: func(context.Context, ListAgentsIn) (ListAgentsOut, error) {
			return ListAgentsOut{Self: "me@host"}, nil
		},
	}
	cs := connectStartupNoticeClient(t, ts, nil, nil)

	res := callTool(t, cs, "list_agents", nil)
	if texts := contentTexts(res); len(texts) != 1 {
		t.Errorf("result content = %q, want only the tool text", texts)
	}
}

// TestStartupNoticeAfterUpdateNotice checks that a result carrying both ends
// with the startup notice after the update notice.
func TestStartupNoticeAfterUpdateNotice(t *testing.T) {
	ts := &stubToolSet{
		listAgents: func(context.Context, ListAgentsIn) (ListAgentsOut, error) {
			return ListAgentsOut{Self: "me@host"}, nil
		},
	}
	source := func(context.Context) (updateStatus, error) {
		return updateStatus{CurrentVersion: "0.1.0", AvailableVersion: "0.1.1"}, nil
	}
	cs := connectStartupNoticeClient(t, ts, source, func() (string, bool) {
		return wantStartupNotice, true
	})

	res := callTool(t, cs, "list_agents", nil)
	texts := contentTexts(res)
	if len(texts) < 3 {
		t.Fatalf("result content = %q, want the tool text, the update notice and the startup notice", texts)
	}
	if got := texts[len(texts)-2]; got != wantHint {
		t.Errorf("second-to-last content = %q, want the update notice %q", got, wantHint)
	}
	if got := texts[len(texts)-1]; got != wantStartupNotice {
		t.Errorf("last content = %q, want the startup notice %q", got, wantStartupNotice)
	}
}

// TestStartupNoticeRunWiring checks that Run installs the startup notice and
// appends it after the update notice on the first tool result.
func TestStartupNoticeRunWiring(t *testing.T) {
	opts := runTestOptions(t, nil)
	opts.updateStatus = func(context.Context) (updateStatus, error) {
		return updateStatus{CurrentVersion: "0.1.0", AvailableVersion: "0.1.1"}, nil
	}
	opts.StartupNotice = func() (string, bool) {
		return wantStartupNotice, true
	}
	h := startRunClient(t, opts)

	res := callTool(t, h.cs, "list_agents", nil)
	texts := contentTexts(res)
	if len(texts) < 3 {
		t.Fatalf("result content = %q, want the tool text, the update notice and the startup notice", texts)
	}
	if got := texts[len(texts)-2]; got != wantHint {
		t.Errorf("second-to-last content = %q, want the update notice %q", got, wantHint)
	}
	if got := texts[len(texts)-1]; got != wantStartupNotice {
		t.Errorf("last content = %q, want the startup notice %q", got, wantStartupNotice)
	}
}

// TestStartupNoticeOnlyOnToolsCall checks that the source is not asked for
// results outside tools/call.
func TestStartupNoticeOnlyOnToolsCall(t *testing.T) {
	var calls atomic.Int32
	cs := connectStartupNoticeClient(t, &stubToolSet{}, nil, func() (string, bool) {
		calls.Add(1)
		return wantStartupNotice, true
	})
	if _, err := cs.ListTools(context.Background(), &mcp.ListToolsParams{}); err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	if got := calls.Load(); got != 0 {
		t.Errorf("notice source called %d times for tools/list, want 0", got)
	}
}
