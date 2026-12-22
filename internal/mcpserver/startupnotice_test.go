package mcpserver

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const wantStartupNotice = "peers: paired with hostB (cdcdcdcd) at 192.0.2.10:17443 from PEERS_PAIR_ADDRESS; Link established, direct."

const wantInProgressNotice = "peers: pairing with the Broker at 192.0.2.10:17443 from PEERS_PAIR_ADDRESS is still in progress; its outcome comes with a later tool result"

// connectStartupNoticeClient connects a client to a server whose middleware
// chain matches Run's: the update hint first, then the startup notice.
func connectStartupNoticeClient(t *testing.T, ts toolSet, source updateStatusSource, notice func() (string, bool)) *mcp.ClientSession {
	t.Helper()
	return connectStartupWaitClient(t, ts, source, notice, nil, nil)
}

// connectStartupWaitClient connects a client to a server whose startup notice
// middleware also carries the pending and wait sources.
func connectStartupWaitClient(t *testing.T, ts toolSet, source updateStatusSource, notice func() (string, bool), pending func() (string, bool), wait func(context.Context)) *mcp.ClientSession {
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
	server.AddReceivingMiddleware((&startupNotice{notice: notice, pending: pending, wait: wait}).middleware)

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

// startupSource is a controllable startup notice source: the outcome comes
// from setOutcome, the pending state starts as given, and wait blocks until
// releaseWait, setOutcome or the context ends.
type startupSource struct {
	mu          sync.Mutex
	ok          bool
	text        string
	pending     bool
	pendingText string
	done        chan struct{}
	doneOnce    sync.Once
	waitStarted chan struct{}
	startOnce   sync.Once
	waits       atomic.Int32
}

func newStartupSource(pending bool) *startupSource {
	return &startupSource{
		pending:     pending,
		pendingText: wantInProgressNotice,
		done:        make(chan struct{}),
		waitStarted: make(chan struct{}),
	}
}

func (s *startupSource) notice() (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.text, s.ok
}

func (s *startupSource) pendingFn() (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.pending {
		return "", false
	}
	return s.pendingText, true
}

func (s *startupSource) wait(ctx context.Context) {
	s.waits.Add(1)
	s.startOnce.Do(func() { close(s.waitStarted) })
	s.mu.Lock()
	done := s.done
	s.mu.Unlock()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

func (s *startupSource) setOutcome(text string) {
	s.mu.Lock()
	s.ok = true
	s.text = text
	s.pending = false
	s.pendingText = ""
	s.mu.Unlock()
	s.doneOnce.Do(func() { close(s.done) })
}

func (s *startupSource) setPending(pending bool) {
	s.mu.Lock()
	s.pending = pending
	s.mu.Unlock()
}

func (s *startupSource) releaseWait() {
	s.doneOnce.Do(func() { close(s.done) })
}

func (s *startupSource) waitCount() int32 {
	return s.waits.Load()
}

// connectStartupWaitSource connects a client whose startup notice middleware
// uses src for all three sources.
func connectStartupWaitSource(t *testing.T, ts toolSet, src *startupSource) *mcp.ClientSession {
	t.Helper()
	return connectStartupWaitClient(t, ts, nil, src.notice, src.pendingFn, src.wait)
}

func waitForStartupSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(eventTimeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func awaitStartupCall(t *testing.T, done <-chan callResult, what string) callResult {
	t.Helper()
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("%s: %v", what, r.err)
		}
		return r
	case <-time.After(eventTimeout):
		t.Fatalf("timed out waiting for %s", what)
		return callResult{}
	}
}

func listAgentsOK(context.Context, ListAgentsIn) (ListAgentsOut, error) {
	return ListAgentsOut{Self: "me@host"}, nil
}

// TestStartupNoticeOutcomeKnownBeforeFirstCall checks that a call starts
// without waiting when the outcome notice is already known.
func TestStartupNoticeOutcomeKnownBeforeFirstCall(t *testing.T) {
	src := newStartupSource(true)
	src.setOutcome(wantStartupNotice)
	cs := connectStartupWaitSource(t, &stubToolSet{listAgents: listAgentsOK}, src)

	res := callTool(t, cs, "list_agents", nil)
	if got := src.waitCount(); got != 0 {
		t.Errorf("wait called %d times, want 0", got)
	}
	texts := contentTexts(res)
	if got := countText(texts, wantStartupNotice); got != 1 {
		t.Errorf("outcome notice appears %d times, want 1: %q", got, texts)
	}
	if got := countText(texts, wantInProgressNotice); got != 0 {
		t.Errorf("in-progress notice appears %d times, want 0: %q", got, texts)
	}
}

// TestStartupNoticeFirstCallWaitsForOutcome checks that a first call that
// starts while the startup is pending waits for the outcome and carries it
// instead of an in-progress notice.
func TestStartupNoticeFirstCallWaitsForOutcome(t *testing.T) {
	src := newStartupSource(true)
	var handlerSawOutcome atomic.Bool
	ts := &stubToolSet{
		listAgents: func(context.Context, ListAgentsIn) (ListAgentsOut, error) {
			if _, ok := src.notice(); ok {
				handlerSawOutcome.Store(true)
			}
			return ListAgentsOut{Self: "me@host"}, nil
		},
	}
	cs := connectStartupWaitSource(t, ts, src)

	done := make(chan callResult, 1)
	go callInBackground(cs, "list_agents", nil, nil, done)
	waitForStartupSignal(t, src.waitStarted, "the first call to wait")
	src.setOutcome(wantStartupNotice)
	res := awaitStartupCall(t, done, "the waiting call")

	if !handlerSawOutcome.Load() {
		t.Error("handler ran before the wait ended: the outcome was not set when it started")
	}
	if got := src.waitCount(); got != 1 {
		t.Errorf("wait called %d times, want 1", got)
	}
	texts := contentTexts(res.res)
	if len(texts) < 2 {
		t.Fatalf("result content = %q, want the tool text and the outcome notice", texts)
	}
	if got := texts[len(texts)-1]; got != wantStartupNotice {
		t.Errorf("last content = %q, want %q", got, wantStartupNotice)
	}
	if got := countText(texts, wantStartupNotice); got != 1 {
		t.Errorf("outcome notice appears %d times, want 1: %q", got, texts)
	}
	if got := countText(texts, wantInProgressNotice); got != 0 {
		t.Errorf("in-progress notice appears %d times, want 0: %q", got, texts)
	}
}

// TestStartupNoticeDoesNotClaimBeforeAttemptStarts checks that a call made while
// the outcome is unknown and no attempt is pending neither waits nor claims the
// wait, so the first call during the attempt still waits and carries the
// in-progress notice.
func TestStartupNoticeDoesNotClaimBeforeAttemptStarts(t *testing.T) {
	src := newStartupSource(false)
	sn := &startupNotice{notice: src.notice, pending: src.pendingFn, wait: src.wait}
	next := func(context.Context, string, mcp.Request) (mcp.Result, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "own result"}}}, nil
	}
	handler := sn.middleware(next)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	firstDone := make(chan callResult, 1)
	go func() {
		res, err := handler(ctx, toolsCallMethod, nil)
		call, _ := res.(*mcp.CallToolResult)
		firstDone <- callResult{res: call, err: err}
	}()
	var first callResult
	select {
	case first = <-firstDone:
	case <-src.waitStarted:
		t.Fatal("first call waited while no pairing attempt was in progress")
	case <-time.After(eventTimeout):
		t.Fatal("timed out waiting for the first call")
	}
	if first.err != nil {
		t.Fatalf("first call: %v", first.err)
	}
	if got := src.waitCount(); got != 0 {
		t.Errorf("wait called %d times before the attempt started, want 0", got)
	}
	firstTexts := contentTexts(first.res)
	if countText(firstTexts, wantStartupNotice) != 0 || countText(firstTexts, wantInProgressNotice) != 0 {
		t.Errorf("first result carries a notice: %q", firstTexts)
	}

	src.setPending(true)
	secondDone := make(chan callResult, 1)
	go func() {
		res, err := handler(context.Background(), toolsCallMethod, nil)
		call, _ := res.(*mcp.CallToolResult)
		secondDone <- callResult{res: call, err: err}
	}()
	waitForStartupSignal(t, src.waitStarted, "the first call during the attempt to wait")
	if got := src.waitCount(); got != 1 {
		t.Errorf("wait called %d times while blocked, want 1", got)
	}
	src.releaseWait()
	second := awaitStartupCall(t, secondDone, "the waiting call")
	if got := src.waitCount(); got != 1 {
		t.Errorf("wait called %d times in total, want 1", got)
	}
	secondTexts := contentTexts(second.res)
	if got := countText(secondTexts, wantInProgressNotice); got != 1 {
		t.Errorf("in-progress notice appears %d times, want 1: %q", got, secondTexts)
	}
	if got := countText(secondTexts, wantStartupNotice); got != 0 {
		t.Errorf("outcome notice appears %d times, want 0: %q", got, secondTexts)
	}
	if len(secondTexts) < 2 || secondTexts[len(secondTexts)-1] != wantInProgressNotice {
		t.Errorf("result content = %q, want the tool text then the in-progress notice", secondTexts)
	}
}

// TestStartupNoticeTakeReadsPendingBeforeNotice checks that the claimant reads
// pending before the outcome, so an attempt ending between the two reads still
// leaves exactly one notice on the claimant's result and the outcome once on a
// later result.
func TestStartupNoticeTakeReadsPendingBeforeNotice(t *testing.T) {
	src := newStartupSource(true)
	var noticeCalls atomic.Int32
	notice := func() (string, bool) {
		if noticeCalls.Add(1) == 1 {
			src.setOutcome(wantStartupNotice)
			return "", false
		}
		return src.notice()
	}
	sn := &startupNotice{notice: notice, pending: src.pendingFn, wait: src.wait}
	next := func(context.Context, string, mcp.Request) (mcp.Result, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "own result"}}}, nil
	}
	handler := sn.middleware(next)

	done := make(chan callResult, 1)
	go func() {
		res, err := handler(context.Background(), toolsCallMethod, nil)
		call, _ := res.(*mcp.CallToolResult)
		done <- callResult{res: call, err: err}
	}()
	waitForStartupSignal(t, src.waitStarted, "the first call to wait")
	src.releaseWait()
	first := awaitStartupCall(t, done, "the waiting call")

	firstTexts := contentTexts(first.res)
	firstNotices := countText(firstTexts, wantStartupNotice) + countText(firstTexts, wantInProgressNotice)
	if firstNotices != 1 {
		t.Errorf("first result carries %d notices, want exactly 1: %q", firstNotices, firstTexts)
	}
	if len(firstTexts) < 2 || firstTexts[0] != "own result" {
		t.Errorf("first result content = %q, want the handler's result text first", firstTexts)
	}

	outcome, inProgress := 0, 0
	for range 2 {
		res, err := handler(context.Background(), toolsCallMethod, nil)
		if err != nil {
			t.Fatalf("later call: %v", err)
		}
		call, ok := res.(*mcp.CallToolResult)
		if !ok {
			t.Fatalf("later call result type = %T", res)
		}
		texts := contentTexts(call)
		outcome += countText(texts, wantStartupNotice)
		inProgress += countText(texts, wantInProgressNotice)
	}
	if outcome != 1 {
		t.Errorf("outcome notice appears %d times across later results, want 1", outcome)
	}
	if inProgress != 0 {
		t.Errorf("in-progress notice appears %d times across later results, want 0", inProgress)
	}
}

// TestStartupNoticeFirstCallReportsInProgressThenOutcome checks that a first
// call whose wait ends while the startup is still pending carries the
// in-progress notice once, later calls do not wait or repeat it, and the
// outcome notice comes once when it is known.
func TestStartupNoticeFirstCallReportsInProgressThenOutcome(t *testing.T) {
	src := newStartupSource(true)
	cs := connectStartupWaitSource(t, &stubToolSet{listAgents: listAgentsOK}, src)

	done := make(chan callResult, 1)
	go callInBackground(cs, "list_agents", nil, nil, done)
	waitForStartupSignal(t, src.waitStarted, "the first call to wait")
	src.releaseWait()
	first := awaitStartupCall(t, done, "the first call")

	firstTexts := contentTexts(first.res)
	if got := countText(firstTexts, wantInProgressNotice); got != 1 {
		t.Errorf("first result in-progress notice appears %d times, want 1: %q", got, firstTexts)
	}
	if got := countText(firstTexts, wantStartupNotice); got != 0 {
		t.Errorf("first result outcome notice appears %d times, want 0: %q", got, firstTexts)
	}
	if len(firstTexts) < 2 || firstTexts[len(firstTexts)-1] != wantInProgressNotice {
		t.Errorf("first result content = %q, want the tool text then the in-progress notice", firstTexts)
	}

	second := callTool(t, cs, "list_agents", nil)
	secondTexts := contentTexts(second)
	if got := countText(secondTexts, wantInProgressNotice); got != 0 {
		t.Errorf("second result in-progress notice appears %d times, want 0: %q", got, secondTexts)
	}
	if got := countText(secondTexts, wantStartupNotice); got != 0 {
		t.Errorf("second result outcome notice appears %d times, want 0: %q", got, secondTexts)
	}
	if got := src.waitCount(); got != 1 {
		t.Errorf("wait called %d times after the second call, want 1", got)
	}

	src.setOutcome(wantStartupNotice)
	third := callTool(t, cs, "list_agents", nil)
	thirdTexts := contentTexts(third)
	if got := countText(thirdTexts, wantStartupNotice); got != 1 {
		t.Errorf("third result outcome notice appears %d times, want 1: %q", got, thirdTexts)
	}
	if got := countText(thirdTexts, wantInProgressNotice); got != 0 {
		t.Errorf("third result in-progress notice appears %d times, want 0: %q", got, thirdTexts)
	}

	fourth := callTool(t, cs, "list_agents", nil)
	fourthTexts := contentTexts(fourth)
	if got := countText(fourthTexts, wantStartupNotice); got != 0 {
		t.Errorf("fourth result outcome notice appears %d times, want 0: %q", got, fourthTexts)
	}
	if got := countText(fourthTexts, wantInProgressNotice); got != 0 {
		t.Errorf("fourth result in-progress notice appears %d times, want 0: %q", got, fourthTexts)
	}
	if got := src.waitCount(); got != 1 {
		t.Errorf("wait called %d times in total, want 1", got)
	}
}

// TestStartupNoticeOutcomeDuringHandlerAfterWait checks that an outcome set
// while the claimant's handler runs, after its wait returned, is carried as
// the outcome notice rather than the in-progress notice.
func TestStartupNoticeOutcomeDuringHandlerAfterWait(t *testing.T) {
	src := newStartupSource(true)
	ts := &stubToolSet{
		listAgents: func(context.Context, ListAgentsIn) (ListAgentsOut, error) {
			src.setOutcome(wantStartupNotice)
			return ListAgentsOut{Self: "me@host"}, nil
		},
	}
	cs := connectStartupWaitSource(t, ts, src)

	done := make(chan callResult, 1)
	go callInBackground(cs, "list_agents", nil, nil, done)
	waitForStartupSignal(t, src.waitStarted, "the first call to wait")
	src.releaseWait()
	res := awaitStartupCall(t, done, "the waiting call")

	texts := contentTexts(res.res)
	if got := countText(texts, wantStartupNotice); got != 1 {
		t.Errorf("outcome notice appears %d times, want 1: %q", got, texts)
	}
	if got := countText(texts, wantInProgressNotice); got != 0 {
		t.Errorf("in-progress notice appears %d times, want 0: %q", got, texts)
	}
	if len(texts) < 2 || texts[len(texts)-1] != wantStartupNotice {
		t.Errorf("result content = %q, want the tool text then the outcome notice", texts)
	}
	if got := src.waitCount(); got != 1 {
		t.Errorf("wait called %d times, want 1", got)
	}
}

// TestStartupNoticeConcurrentCallsWaitOnce checks that among concurrent calls
// started while the startup is pending, only one waits and the others return
// while it is still blocked, and the outcome notice appears once across all
// results and the in-progress notice at most once.
func TestStartupNoticeConcurrentCallsWaitOnce(t *testing.T) {
	src := newStartupSource(true)
	cs := connectStartupWaitSource(t, &stubToolSet{listAgents: listAgentsOK}, src)

	const callers = 16
	done := make(chan callResult, callers)
	for range callers {
		go callInBackground(cs, "list_agents", nil, nil, done)
	}
	early := make([]*mcp.CallToolResult, 0, callers-1)
	deadline := time.After(eventTimeout)
	for len(early) < callers-1 {
		select {
		case r := <-done:
			if r.err != nil {
				t.Fatalf("non-waiting call: %v", r.err)
			}
			early = append(early, r.res)
		case <-deadline:
			t.Fatalf("only %d of %d non-waiting calls returned while the wait was blocked", len(early), callers-1)
		}
	}
	if got := src.waitCount(); got != 1 {
		t.Errorf("wait called %d times while blocked, want 1", got)
	}
	for i, res := range early {
		texts := contentTexts(res)
		if countText(texts, wantInProgressNotice) != 0 || countText(texts, wantStartupNotice) != 0 {
			t.Errorf("non-waiting call %d carries a notice: %q", i, texts)
		}
	}

	src.setOutcome(wantStartupNotice)
	last := awaitStartupCall(t, done, "the waiting call")
	all := append(early, last.res)
	outcome, inProgress := 0, 0
	for _, res := range all {
		texts := contentTexts(res)
		outcome += countText(texts, wantStartupNotice)
		inProgress += countText(texts, wantInProgressNotice)
	}
	if outcome != 1 {
		t.Errorf("outcome notice appears %d times across %d results, want 1", outcome, len(all))
	}
	if inProgress > 1 {
		t.Errorf("in-progress notice appears %d times across %d results, want at most 1", inProgress, len(all))
	}
	if got := src.waitCount(); got != 1 {
		t.Errorf("wait called %d times in total, want 1", got)
	}
}

// TestStartupNoticeFirstCallContextCancelled checks that cancelling the
// claimant's context ends the wait, the call still returns its handler's
// result, and the cancelled call carries neither notice.
func TestStartupNoticeFirstCallContextCancelled(t *testing.T) {
	src := newStartupSource(true)
	sn := &startupNotice{notice: src.notice, pending: src.pendingFn, wait: src.wait}
	next := func(context.Context, string, mcp.Request) (mcp.Result, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "own result"}}}, nil
	}
	handler := sn.middleware(next)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan callResult, 1)
	go func() {
		res, err := handler(ctx, toolsCallMethod, nil)
		call, _ := res.(*mcp.CallToolResult)
		done <- callResult{res: call, err: err}
	}()
	waitForStartupSignal(t, src.waitStarted, "the first call to wait")
	cancel()
	res := awaitStartupCall(t, done, "the cancelled call")

	texts := contentTexts(res.res)
	if len(texts) != 1 || texts[0] != "own result" {
		t.Errorf("result content = %q, want only the handler's result text", texts)
	}
	if got := src.waitCount(); got != 1 {
		t.Errorf("wait called %d times, want 1", got)
	}
}

// TestStartupNoticeCancelledCallDoesNotTakeOutcome checks that a call whose
// context is already cancelled carries no notice when the outcome is known, and
// the next call carries the outcome once.
func TestStartupNoticeCancelledCallDoesNotTakeOutcome(t *testing.T) {
	src := newStartupSource(true)
	src.setOutcome(wantStartupNotice)
	sn := &startupNotice{notice: src.notice, pending: src.pendingFn, wait: src.wait}
	next := func(context.Context, string, mcp.Request) (mcp.Result, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "own result"}}}, nil
	}
	handler := sn.middleware(next)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cancelledRes, err := handler(ctx, toolsCallMethod, nil)
	if err != nil {
		t.Fatalf("cancelled call: %v", err)
	}
	cancelled, ok := cancelledRes.(*mcp.CallToolResult)
	if !ok {
		t.Fatalf("cancelled call result type = %T", cancelledRes)
	}
	cancelledTexts := contentTexts(cancelled)
	if got := countText(cancelledTexts, wantStartupNotice); got != 0 {
		t.Errorf("cancelled result outcome notice appears %d times, want 0: %q", got, cancelledTexts)
	}
	if got := countText(cancelledTexts, wantInProgressNotice); got != 0 {
		t.Errorf("cancelled result in-progress notice appears %d times, want 0: %q", got, cancelledTexts)
	}

	nextRes, err := handler(context.Background(), toolsCallMethod, nil)
	if err != nil {
		t.Fatalf("next call: %v", err)
	}
	nextCall, ok := nextRes.(*mcp.CallToolResult)
	if !ok {
		t.Fatalf("next call result type = %T", nextRes)
	}
	nextTexts := contentTexts(nextCall)
	if got := countText(nextTexts, wantStartupNotice); got != 1 {
		t.Errorf("next result outcome notice appears %d times, want 1: %q", got, nextTexts)
	}
	if got := countText(nextTexts, wantInProgressNotice); got != 0 {
		t.Errorf("next result in-progress notice appears %d times, want 0: %q", got, nextTexts)
	}
}

// TestStartupNoticeCancelledClaimantEndsClaim checks that a claimant whose
// context is cancelled before its result is handled carries neither notice,
// ends the claim, and leaves the outcome to the next call once.
func TestStartupNoticeCancelledClaimantEndsClaim(t *testing.T) {
	src := newStartupSource(true)
	sn := &startupNotice{notice: src.notice, pending: src.pendingFn, wait: src.wait}
	next := func(context.Context, string, mcp.Request) (mcp.Result, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "own result"}}}, nil
	}
	handler := sn.middleware(next)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan callResult, 1)
	go func() {
		res, err := handler(ctx, toolsCallMethod, nil)
		call, _ := res.(*mcp.CallToolResult)
		done <- callResult{res: call, err: err}
	}()
	waitForStartupSignal(t, src.waitStarted, "the claimant to wait")
	src.setOutcome(wantStartupNotice)
	cancel()
	first := awaitStartupCall(t, done, "the cancelled claimant")

	firstTexts := contentTexts(first.res)
	if got := countText(firstTexts, wantStartupNotice); got != 0 {
		t.Errorf("cancelled claimant outcome notice appears %d times, want 0: %q", got, firstTexts)
	}
	if got := countText(firstTexts, wantInProgressNotice); got != 0 {
		t.Errorf("cancelled claimant in-progress notice appears %d times, want 0: %q", got, firstTexts)
	}

	secondRes, err := handler(context.Background(), toolsCallMethod, nil)
	if err != nil {
		t.Fatalf("second call: %v", err)
	}
	second, ok := secondRes.(*mcp.CallToolResult)
	if !ok {
		t.Fatalf("second call result type = %T", secondRes)
	}
	secondTexts := contentTexts(second)
	if got := countText(secondTexts, wantStartupNotice); got != 1 {
		t.Errorf("second result outcome notice appears %d times, want 1: %q", got, secondTexts)
	}
	if got := countText(secondTexts, wantInProgressNotice); got != 0 {
		t.Errorf("second result in-progress notice appears %d times, want 0: %q", got, secondTexts)
	}
}

// TestStartupNoticeClaimantProtocolErrorKeepsClaim checks that a protocol error
// from the claimant's handler sends no notice, keeps the claim used so a later
// call does not wait or carry the in-progress notice, and the outcome still
// comes once with a later result.
func TestStartupNoticeClaimantProtocolErrorKeepsClaim(t *testing.T) {
	src := newStartupSource(true)
	sn := &startupNotice{notice: src.notice, pending: src.pendingFn, wait: src.wait}
	var calls atomic.Int32
	next := func(context.Context, string, mcp.Request) (mcp.Result, error) {
		if calls.Add(1) == 1 {
			return nil, errors.New("protocol error")
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "own result"}}}, nil
	}
	handler := sn.middleware(next)

	done := make(chan callResult, 1)
	go func() {
		res, err := handler(context.Background(), toolsCallMethod, nil)
		call, _ := res.(*mcp.CallToolResult)
		done <- callResult{res: call, err: err}
	}()
	waitForStartupSignal(t, src.waitStarted, "the first call to wait")
	src.releaseWait()
	select {
	case r := <-done:
		if r.err == nil {
			t.Fatal("first call returned nil error, want the protocol error")
		}
	case <-time.After(eventTimeout):
		t.Fatal("timed out waiting for the protocol error call")
	}
	if got := src.waitCount(); got != 1 {
		t.Errorf("wait called %d times after the protocol error, want 1", got)
	}

	secondRes, err := handler(context.Background(), toolsCallMethod, nil)
	if err != nil {
		t.Fatalf("second call: %v", err)
	}
	second, ok := secondRes.(*mcp.CallToolResult)
	if !ok {
		t.Fatalf("second call result type = %T", secondRes)
	}
	if got := src.waitCount(); got != 1 {
		t.Errorf("wait called %d times after the second call, want 1", got)
	}
	secondTexts := contentTexts(second)
	if got := countText(secondTexts, wantInProgressNotice); got != 0 {
		t.Errorf("second result in-progress notice appears %d times, want 0: %q", got, secondTexts)
	}
	if got := countText(secondTexts, wantStartupNotice); got != 0 {
		t.Errorf("second result outcome notice appears %d times, want 0: %q", got, secondTexts)
	}

	src.setOutcome(wantStartupNotice)
	thirdRes, err := handler(context.Background(), toolsCallMethod, nil)
	if err != nil {
		t.Fatalf("third call: %v", err)
	}
	third, ok := thirdRes.(*mcp.CallToolResult)
	if !ok {
		t.Fatalf("third call result type = %T", thirdRes)
	}
	thirdTexts := contentTexts(third)
	if got := countText(thirdTexts, wantStartupNotice); got != 1 {
		t.Errorf("third result outcome notice appears %d times, want 1: %q", got, thirdTexts)
	}
	if got := countText(thirdTexts, wantInProgressNotice); got != 0 {
		t.Errorf("third result in-progress notice appears %d times, want 0: %q", got, thirdTexts)
	}
}

// TestStartupNoticeClaimantKeepsOutcomeWhenConcurrentCallEndsFirst checks that
// a call that did not claim the wait never takes the outcome notice while the
// claimant's handler is still running, so the claimant's result carries the
// outcome once and the other call carries none.
func TestStartupNoticeClaimantKeepsOutcomeWhenConcurrentCallEndsFirst(t *testing.T) {
	src := newStartupSource(true)
	sn := &startupNotice{notice: src.notice, pending: src.pendingFn, wait: src.wait}
	var calls atomic.Int32
	handlerStarted := make(chan struct{})
	release := make(chan struct{})
	next := func(context.Context, string, mcp.Request) (mcp.Result, error) {
		if calls.Add(1) == 1 {
			close(handlerStarted)
			<-release
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "own result"}}}, nil
	}
	handler := sn.middleware(next)

	done := make(chan callResult, 1)
	go func() {
		res, err := handler(context.Background(), toolsCallMethod, nil)
		call, _ := res.(*mcp.CallToolResult)
		done <- callResult{res: call, err: err}
	}()
	waitForStartupSignal(t, src.waitStarted, "the claimant to wait")
	src.releaseWait()
	waitForStartupSignal(t, handlerStarted, "the claimant handler to start")
	src.setOutcome(wantStartupNotice)

	secondRes, err := handler(context.Background(), toolsCallMethod, nil)
	close(release)
	if err != nil {
		t.Fatalf("second call: %v", err)
	}
	second, ok := secondRes.(*mcp.CallToolResult)
	if !ok {
		t.Fatalf("second call result type = %T", secondRes)
	}
	first := awaitStartupCall(t, done, "the claimant")

	firstTexts := contentTexts(first.res)
	if got := countText(firstTexts, wantStartupNotice); got != 1 {
		t.Errorf("claimant result outcome notice appears %d times, want 1: %q", got, firstTexts)
	}
	if got := countText(firstTexts, wantInProgressNotice); got != 0 {
		t.Errorf("claimant result in-progress notice appears %d times, want 0: %q", got, firstTexts)
	}
	if len(firstTexts) < 2 || firstTexts[len(firstTexts)-1] != wantStartupNotice {
		t.Errorf("claimant result content = %q, want the tool text then the outcome notice", firstTexts)
	}
	secondTexts := contentTexts(second)
	if got := countText(secondTexts, wantStartupNotice); got != 0 {
		t.Errorf("second result outcome notice appears %d times, want 0: %q", got, secondTexts)
	}
	if got := countText(secondTexts, wantInProgressNotice); got != 0 {
		t.Errorf("second result in-progress notice appears %d times, want 0: %q", got, secondTexts)
	}
}

// TestStartupNoticeClaimantToolError checks that a tool error result of the
// claimant still carries the in-progress or outcome notice and stays a tool
// error.
func TestStartupNoticeClaimantToolError(t *testing.T) {
	const toolErr = "list_agents failed: broker unreachable (code: internal)"
	newToolSet := func() *stubToolSet {
		return &stubToolSet{
			listAgents: func(context.Context, ListAgentsIn) (ListAgentsOut, error) {
				return ListAgentsOut{}, errors.New(toolErr)
			},
		}
	}

	t.Run("in progress", func(t *testing.T) {
		src := newStartupSource(true)
		cs := connectStartupWaitSource(t, newToolSet(), src)

		done := make(chan callResult, 1)
		go callInBackground(cs, "list_agents", nil, nil, done)
		waitForStartupSignal(t, src.waitStarted, "the first call to wait")
		src.releaseWait()
		res := awaitStartupCall(t, done, "the error call")

		if !res.res.IsError {
			t.Fatal("result is not an error")
		}
		texts := contentTexts(res.res)
		if len(texts) != 2 || texts[0] != toolErr {
			t.Fatalf("error result content = %q, want the error text then the notice", texts)
		}
		if texts[1] != wantInProgressNotice {
			t.Errorf("notice = %q, want %q", texts[1], wantInProgressNotice)
		}
	})

	t.Run("outcome", func(t *testing.T) {
		src := newStartupSource(true)
		cs := connectStartupWaitSource(t, newToolSet(), src)

		done := make(chan callResult, 1)
		go callInBackground(cs, "list_agents", nil, nil, done)
		waitForStartupSignal(t, src.waitStarted, "the first call to wait")
		src.setOutcome(wantStartupNotice)
		res := awaitStartupCall(t, done, "the error call")

		if !res.res.IsError {
			t.Fatal("result is not an error")
		}
		texts := contentTexts(res.res)
		if len(texts) != 2 || texts[0] != toolErr {
			t.Fatalf("error result content = %q, want the error text then the notice", texts)
		}
		if texts[1] != wantStartupNotice {
			t.Errorf("notice = %q, want %q", texts[1], wantStartupNotice)
		}
	})
}

// TestStartupNoticeOtherMethodsNeverClaim checks that a method other than
// tools/call does not claim the wait, so the first tool call still waits.
func TestStartupNoticeOtherMethodsNeverClaim(t *testing.T) {
	src := newStartupSource(true)
	var waits atomic.Int32
	wait := func(context.Context) { waits.Add(1) }
	cs := connectStartupWaitClient(t, &stubToolSet{listAgents: listAgentsOK}, nil, src.notice, src.pendingFn, wait)

	if _, err := cs.ListTools(context.Background(), &mcp.ListToolsParams{}); err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	if got := waits.Load(); got != 0 {
		t.Fatalf("wait called %d times for tools/list, want 0", got)
	}

	res := callTool(t, cs, "list_agents", nil)
	if got := waits.Load(); got != 1 {
		t.Errorf("wait called %d times for the first tool call, want 1", got)
	}
	texts := contentTexts(res)
	if got := countText(texts, wantInProgressNotice); got != 1 {
		t.Errorf("in-progress notice appears %d times, want 1: %q", got, texts)
	}
}

// TestStartupNoticeNilWaitOptionsLeaveBehaviourUnchanged checks that a nil
// pending or wait source disables the wait and leaves the notice behaviour as
// it is without the options.
func TestStartupNoticeNilWaitOptionsLeaveBehaviourUnchanged(t *testing.T) {
	cases := []struct {
		name string
		opts func(*startupSource) (func() (string, bool), func() (string, bool), func(context.Context))
	}{
		{
			name: "nil pending",
			opts: func(src *startupSource) (func() (string, bool), func() (string, bool), func(context.Context)) {
				return src.notice, nil, src.wait
			},
		},
		{
			name: "nil wait",
			opts: func(src *startupSource) (func() (string, bool), func() (string, bool), func(context.Context)) {
				return src.notice, src.pendingFn, nil
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := newStartupSource(true)
			notice, pending, wait := tc.opts(src)
			cs := connectStartupWaitClient(t, &stubToolSet{listAgents: listAgentsOK}, nil, notice, pending, wait)

			first := callTool(t, cs, "list_agents", nil)
			if got := src.waitCount(); got != 0 {
				t.Errorf("wait called %d times, want 0", got)
			}
			firstTexts := contentTexts(first)
			if countText(firstTexts, wantStartupNotice) != 0 || countText(firstTexts, wantInProgressNotice) != 0 {
				t.Errorf("first result carries a notice: %q", firstTexts)
			}

			src.setOutcome(wantStartupNotice)
			second := callTool(t, cs, "list_agents", nil)
			secondTexts := contentTexts(second)
			if got := countText(secondTexts, wantStartupNotice); got != 1 {
				t.Errorf("second result outcome notice appears %d times, want 1: %q", got, secondTexts)
			}
			if got := countText(secondTexts, wantInProgressNotice); got != 0 {
				t.Errorf("second result in-progress notice appears %d times, want 0: %q", got, secondTexts)
			}
		})
	}
}

// TestStartupNoticeNilNoticeWithPendingAndWait checks that a nil outcome source
// disables the wait and appends nothing.
func TestStartupNoticeNilNoticeWithPendingAndWait(t *testing.T) {
	src := newStartupSource(true)
	cs := connectStartupWaitClient(t, &stubToolSet{listAgents: listAgentsOK}, nil, nil, src.pendingFn, src.wait)

	res := callTool(t, cs, "list_agents", nil)
	if got := src.waitCount(); got != 0 {
		t.Errorf("wait called %d times, want 0", got)
	}
	if texts := contentTexts(res); len(texts) != 1 {
		t.Errorf("result content = %q, want only the tool text", texts)
	}
}

// TestStartupNoticeWaitRunWiring checks that Run installs the pending and wait
// options and the first tool call carries the in-progress notice when the
// startup is still pending.
func TestStartupNoticeWaitRunWiring(t *testing.T) {
	src := newStartupSource(true)
	var waits atomic.Int32
	opts := runTestOptions(t, nil)
	opts.StartupNotice = src.notice
	opts.StartupPending = src.pendingFn
	opts.StartupWait = func(context.Context) { waits.Add(1) }
	h := startRunClient(t, opts)

	res := callTool(t, h.cs, "list_agents", nil)
	if got := waits.Load(); got != 1 {
		t.Errorf("wait called %d times, want 1", got)
	}
	texts := contentTexts(res)
	if got := countText(texts, wantInProgressNotice); got != 1 {
		t.Errorf("in-progress notice appears %d times, want 1: %q", got, texts)
	}
	if got := countText(texts, wantStartupNotice); got != 0 {
		t.Errorf("outcome notice appears %d times, want 0: %q", got, texts)
	}
}
