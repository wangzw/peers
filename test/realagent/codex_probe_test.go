//go:build realagent

package realagent

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// probeControl scripts the stub: a record tool call, and a slow record call
// that holds Codex's tool wait until its default timeout.
const probeControl = `{
  "default_text": "STUB-REPLY-OK",
  "after_tool_text": "STUB-REPLY-AFTER-TOOL",
  "rules": [
    {"when": "CALL_SLOW_RECORD", "tool": {"match_name": "record", "arguments": {"sleep_ms": 90000}}},
    {"when": "CALL_RECORD", "tool": {"match_name": "record", "arguments": {"note": "probe"}}}
  ]
}`

const probeQueueMarker = "RECORDER-QUEUED"

// probeReport collects the answers work item 3 exists for. When
// REALAGENT_PROBE_REPORT names a file, the test writes the report there.
type probeReport struct {
	Findings map[string]any `json:"findings"`
}

func (r *probeReport) add(key string, value any) {
	r.Findings[key] = value
}

// TestProbeLifetimeAndDefaults answers design notes Q1 and Q8: which process
// starts and ends the MCP server, what /new, /resume and a second TUI do to the
// thread and the process, and Codex's default approval policy, queue usability
// and tool timeout.
func TestProbeLifetimeAndDefaults(t *testing.T) {
	h := newHarness(t, harnessOptions{recorder: true, queueProbe: true})
	h.SetControl(probeControl)
	h.StartTUI("one")

	report := &probeReport{Findings: map[string]any{}}
	t.Cleanup(func() {
		if path := os.Getenv("REALAGENT_PROBE_REPORT"); path != "" {
			data, err := json.MarshalIndent(report, "", "  ")
			if err == nil {
				data = append(data, '\n')
				if err := os.WriteFile(path, data, 0o644); err != nil {
					t.Logf("writing the probe report: %v", err)
				}
			}
		}
	})

	// The program's own status screen states the defaults the probe must
	// record: the Configuration tab names the approval policy and sandbox.
	h.SendCommand("one", "/status")
	time.Sleep(time.Second)
	report.add("status_overview_screen", strings.TrimSpace(h.Screen("one")))
	h.SendKey("one", "Right")
	time.Sleep(time.Second)
	report.add("status_configuration_screen", strings.TrimSpace(h.Screen("one")))
	h.SendKey("one", "Escape")
	time.Sleep(500 * time.Millisecond)

	// First tool call: does the default approval policy run it without input?
	calls := len(recorderEvents(h, "tool-call"))
	h.Send("one", "please CALL_RECORD first")
	neededApproval := !waitRecorderToolCalls(h, calls+1, 20*time.Second)
	report.add("first_tool_call_needed_approval", neededApproval)
	if !neededApproval {
		t.Errorf("the first MCP tool call did not ask for approval; A9 relies on Codex's default Workspace (Ask for approval) permissions")
	}
	if neededApproval {
		report.add("approval_screen", strings.TrimSpace(h.Screen("one")))
		h.SendKey("one", "Enter") // Accept the highlighted choice.
		if !waitRecorderToolCalls(h, calls+1, 30*time.Second) {
			t.Fatalf("the first tool call did not run even after accepting the prompt; screen:\n%s", h.Screen("one"))
		}
	}

	events := h.RecorderEvents()
	start := firstEvent(h, events, "start")
	report.add("mcp_process", map[string]any{
		"pid":            start["pid"],
		"ppid":           start["ppid"],
		"parent_cmdline": start["parent_cmdline"],
		"ancestors":      start["ancestors"],
		"cwd":            start["cwd"],
	})
	report.add("mcp_env_has_codex_home", envHas(start, "CODEX_HOME="))
	report.add("mcp_env_has_home", envHas(start, "HOME="))
	firstThread := lastThreadID(h)

	// codex queue from the MCP server process under the default sandbox. The
	// queue command runs inside the tool call, so its event can trail the
	// tool-call event.
	queuedReached := false
	if queue, ok := waitRecorderEvent(h, "queue", 25*time.Second); ok {
		queueAnswer := map[string]any{}
		for _, key := range []string{"exit", "stdout", "stderr", "error", "duration_ms"} {
			if value, ok := queue[key]; ok {
				queueAnswer[key] = value
			}
		}
		report.add("queue_from_mcp_process", queueAnswer)
		if exit, ok := queue["exit"].(float64); !ok || int(exit) == 0 {
			queuedReached = waitStubContains(h, probeQueueMarker, 60*time.Second)
		}
	} else {
		lastMeta := any(nil)
		if calls := recorderEvents(h, "tool-call"); len(calls) > 0 {
			lastMeta = calls[len(calls)-1]["meta"]
		}
		report.add("queue_from_mcp_process", map[string]any{
			"ran":              false,
			"env_has_queue":    envHas(start, "RECORDER_QUEUE=1"),
			"last_call_meta":   lastMeta,
			"tool_call_screen": strings.TrimSpace(h.Screen("one")),
		})
	}
	report.add("queued_message_reached_model", queuedReached)
	if queuedReached {
		report.add("queue_turn_screen", strings.TrimSpace(h.Screen("one")))
	}

	// /new: does the thread change, and does the old thread's MCP process end?
	// The old thread's pid is known from its tool calls, so the probe watches
	// that process directly rather than only counting new start entries.
	prevThreadPID := pidForThread(h, firstThread)
	startsBefore := len(recorderEvents(h, "start"))
	calls = len(recorderEvents(h, "tool-call"))
	newSent := time.Now()
	h.SendCommand("one", "/new")
	time.Sleep(2 * time.Second)
	if !promptForCall(h, "one", "please CALL_RECORD afternew", calls+1, 60*time.Second, neededApproval) {
		t.Fatalf("no tool call after /new; screen:\n%s", h.Screen("one"))
	}
	afterNew := lastThreadID(h)
	newStarts := recorderEvents(h, "start")[startsBefore:]
	newThreadPID := pidForThread(h, afterNew)
	report.add("new", map[string]any{
		"thread_before":      firstThread,
		"thread_after":       afterNew,
		"thread_changed":     firstThread != afterNew,
		"prev_thread_pid":    prevThreadPID,
		"prev_pid_after_new": waitPIDsGone(h, []int{prevThreadPID}, newSent, 30*time.Second),
		"new_mcp_processes":  len(newStarts),
		"new_mcp_pids":       pidsOf(newStarts),
		"new_thread_pid":     newThreadPID,
	})
	// A9 relies on /new giving the new thread its own MCP process. It also
	// reported the old thread's process ending; the evidence above records what
	// happened without asserting that half, which the probe left open.
	if len(newStarts) < 1 {
		t.Errorf("/new started no new MCP process; start entries = %v", pidsOf(newStarts))
	}
	if newThreadPID == 0 || newThreadPID == prevThreadPID {
		t.Errorf("/new did not give the new thread its own MCP process: previous pid %d, new thread pid %d", prevThreadPID, newThreadPID)
	}

	// A second TUI on the same Codex home.
	startsBefore = len(recorderEvents(h, "start"))
	calls = len(recorderEvents(h, "tool-call"))
	h.StartTUI("two")
	if promptForCall(h, "two", "please CALL_RECORD second", calls+1, 60*time.Second, neededApproval) {
		secondThread := lastThreadID(h)
		newStarts := recorderEvents(h, "start")[startsBefore:]
		pids := make([]any, 0, len(newStarts))
		for _, entry := range newStarts {
			pids = append(pids, entry["pid"])
		}
		report.add("second_tui", map[string]any{
			"thread_id":         secondThread,
			"thread_changed":    secondThread != afterNew,
			"new_mcp_processes": len(newStarts),
			"new_mcp_pids":      pids,
		})
	} else {
		report.add("second_tui", map[string]any{
			"ran":    false,
			"screen": strings.TrimSpace(h.Screen("two")),
		})
	}

	// /resume inside the TUI: the picker switches TUI one to another thread.
	// TUI one is still on the thread /new gave it, so that thread's pid is the
	// process it may leave; the probe watches that pid, not the last tool call
	// of any TUI (the second TUI's is newer).
	resumePrevThread := afterNew
	resumePrevPID := pidForThread(h, afterNew)
	calls = len(recorderEvents(h, "tool-call"))
	resumeSent := time.Now()
	h.SendCommand("one", "/resume")
	time.Sleep(time.Second)
	resumeScreen := h.Screen("one")
	report.add("resume_screen", strings.TrimSpace(resumeScreen))
	h.SendKey("one", "Enter")
	time.Sleep(time.Second)
	resumeAnswer := map[string]any{
		"thread_before":   resumePrevThread,
		"prev_thread_pid": resumePrevPID,
	}
	if promptForCall(h, "one", "please CALL_RECORD afterresume", calls+1, 60*time.Second, neededApproval) {
		resumedThread := lastThreadID(h)
		resumeAnswer["thread_after"] = resumedThread
		resumeAnswer["thread_changed"] = fmt.Sprint(resumePrevThread) != fmt.Sprint(resumedThread)
		resumeAnswer["prev_pid_after_resume"] = waitPIDsGone(h, []int{resumePrevPID}, resumeSent, 30*time.Second)
		resumeAnswer["resumed_thread_pid"] = pidForThread(h, resumedThread)
		report.add("resume_thread", resumedThread)
	} else {
		resumeAnswer["ran"] = false
		resumeAnswer["screen"] = strings.TrimSpace(h.Screen("one"))
		report.add("resume_thread", map[string]any{"ran": false, "screen": strings.TrimSpace(h.Screen("one"))})
	}
	report.add("resume", resumeAnswer)

	// Default tool timeout: Codex's wait on the slow tool call. The recorder
	// logs the cancellation when it arrives.
	calls = len(recorderEvents(h, "tool-call"))
	if !promptForCall(h, "one", "please CALL_SLOW_RECORD now", calls+1, 60*time.Second, neededApproval) {
		t.Fatalf("the slow tool call did not start; screen:\n%s", h.Screen("one"))
	}
	timeoutAnswer := measureToolTimeout(h, "one", 120*time.Second)
	timeoutAnswer["screen"] = strings.TrimSpace(h.Screen("one"))
	report.add("tool_timeout", timeoutAnswer)

	// Lifetime: quit both TUIs and see which recorder processes survive.
	recorderPIDs := recorderPIDs(h)
	h.QuitTUI("two")
	h.QuitTUI("one")
	time.Sleep(3 * time.Second)
	alive := map[string]any{}
	for _, pid := range recorderPIDs {
		alive[fmt.Sprint(pid)] = processAlive(h, pid)
	}
	report.add("recorder_alive_after_tui_exit", alive)
	report.add("daemon_processes_after_tui_exit", daemonProcesses(h))
	report.add("process_lifetimes", processLifetimes(h))

	for key, value := range report.Findings {
		data, err := json.Marshal(value)
		if err != nil {
			t.Logf("PROBE %s = %v", key, value)
			continue
		}
		t.Logf("PROBE %s = %s", key, data)
	}
}

const timeoutProbeControl = `{
  "default_text": "STUB-REPLY-OK",
  "after_tool_text": "STUB-REPLY-AFTER-TOOL",
  "rules": [
    {"when": "CALL_SLOW_RECORD", "tool": {"match_name": "record", "arguments": {"sleep_ms": 180000}}}
  ]
}`

// TestProbeMCPProcessAliveAfterTUIExit answers the lifetime half of Q1 cleanly:
// one TUI, one tool call, then the TUI exits. It shows that the MCP server
// process outlives the TUI, which A9 relies on, and reports whether the managed
// daemon is still alive too.
func TestProbeMCPProcessAliveAfterTUIExit(t *testing.T) {
	h := newHarness(t, harnessOptions{recorder: true})
	h.SetControl(probeControl)
	h.StartTUI("one")

	if !promptForCall(h, "one", "please CALL_RECORD lifetime", 1, 60*time.Second, true) {
		t.Fatalf("the tool call did not run; screen:\n%s", h.Screen("one"))
	}
	start := firstEvent(h, h.RecorderEvents(), "start")
	pid := fmt.Sprint(start["pid"])
	t.Logf("PROBE lifetime_mcp_process = %s parent = %s", pid, start["parent_cmdline"])

	h.QuitTUI("one")
	began := time.Now()
	deadline := began.Add(30 * time.Second)
	for processAlive(h, pid) && time.Now().Before(deadline) {
		time.Sleep(500 * time.Millisecond)
	}
	alive := processAlive(h, pid)
	t.Logf("PROBE mcp_process_after_tui_exit = {\"pid\":%s,\"alive\":%t,\"checked_after_ms\":%d}",
		pid, alive, time.Since(began).Milliseconds())
	t.Logf("PROBE daemon_processes_after_clean_exit = %s", daemonProcesses(h))
	if !alive {
		t.Fatalf("the MCP server process (pid %s) ended within %s of the TUI exiting; A9 relies on it outliving the TUI",
			pid, time.Since(began))
	}
}

// TestProbeToolTimeout holds one tool call past any plausible default and
// reports when Codex gives up. A9 relies on Codex having no default MCP tool
// timeout below 180 s, so the probe asserts that no cancellation arrives within
// 180 s and then reports the cancellation, the sleep end or the timeout message
// that bounds the answer.
func TestProbeToolTimeout(t *testing.T) {
	h := newHarness(t, harnessOptions{recorder: true})
	h.SetControl(timeoutProbeControl)
	h.StartTUI("one")

	if !promptForCall(h, "one", "please CALL_SLOW_RECORD now", 1, 60*time.Second, true) {
		t.Fatalf("the slow tool call did not start; screen:\n%s", h.Screen("one"))
	}
	cancellationsBefore := countCancellations(h)
	holdUntil := time.Now().Add(180 * time.Second)
	for {
		if countCancellations(h) > cancellationsBefore {
			t.Fatalf("Codex cancelled the tool call within 180 s; A9 relies on no default MCP tool timeout below 180 s; screen:\n%s", h.Screen("one"))
		}
		if time.Now().After(holdUntil) {
			break
		}
		time.Sleep(time.Second)
	}
	answer := measureToolTimeout(h, "one", 60*time.Second)
	answer["cancelled_before_180s"] = countCancellations(h) > cancellationsBefore
	data, _ := json.Marshal(answer)
	t.Logf("PROBE default_tool_timeout = %s", data)
	t.Logf("PROBE default_tool_timeout_screen = %s", strings.TrimSpace(h.Screen("one")))
}

// countCancellations counts the cancellation notifications in the recorder log.
func countCancellations(h *harness) int {
	n := 0
	for _, entry := range recorderEvents(h, "notification") {
		if method, _ := entry["method"].(string); method == "notifications/cancelled" {
			n++
		}
	}
	return n
}

// TestProbeQueueWithCodexHome repeats the queue question with the setup
// REQ-agent-messaging-120 requires for a non-default home: CODEX_HOME in the
// MCP server's env table. Without it the queue command runs against Codex's
// default home and finds no thread.
func TestProbeQueueWithCodexHome(t *testing.T) {
	h := newHarness(t, harnessOptions{recorder: true, queueProbe: true, queueWithHome: true})
	h.SetControl(probeControl)
	h.StartTUI("one")

	calls := len(recorderEvents(h, "tool-call"))
	h.Send("one", "please CALL_RECORD withhome")
	neededApproval := !waitRecorderToolCalls(h, calls+1, 20*time.Second)
	t.Logf("PROBE queue_probe_needed_approval = %t", neededApproval)
	if neededApproval {
		h.SendKey("one", "Enter")
		if !waitRecorderToolCalls(h, calls+1, 30*time.Second) {
			t.Fatalf("the tool call did not run after accepting the prompt; screen:\n%s", h.Screen("one"))
		}
	}
	start := firstEvent(h, h.RecorderEvents(), "start")
	t.Logf("PROBE queue_probe_env_has_codex_home = %t", envHas(start, "CODEX_HOME="))

	queue, ok := waitRecorderEvent(h, "queue", 25*time.Second)
	if !ok {
		t.Fatalf("the recorder logged no queue attempt; screen:\n%s", h.Screen("one"))
	}
	answer := map[string]any{}
	for _, key := range []string{"exit", "stdout", "stderr", "error", "duration_ms"} {
		if value, ok := queue[key]; ok {
			answer[key] = value
		}
	}
	data, _ := json.Marshal(answer)
	t.Logf("PROBE queue_with_codex_home = %s", data)

	if !waitStubContains(h, probeQueueMarker, 60*time.Second) {
		t.Fatalf("the queued message did not reach the model; screen:\n%s", h.Screen("one"))
	}
	t.Logf("PROBE queued_message_reached_model_with_home = true")
	t.Logf("PROBE queue_turn_screen_with_home = %s", strings.TrimSpace(h.Screen("one")))
}

// recorderEvents returns the recorder's log entries of one kind.
func recorderEvents(h *harness, kind string) []map[string]any {
	var out []map[string]any
	for _, entry := range h.RecorderEvents() {
		if entry["kind"] == kind {
			out = append(out, entry)
		}
	}
	return out
}

func firstEvent(h *harness, events []map[string]any, kind string) map[string]any {
	for _, entry := range events {
		if entry["kind"] == kind {
			return entry
		}
	}
	h.t.Fatalf("no %s event in the recorder log", kind)
	return nil
}

// promptForCall sends a prompt and waits for the recorder to see want tool
// calls. When the first call needed an approval prompt, later ones do too, so
// it accepts the prompt while it waits.
func promptForCall(h *harness, session, prompt string, want int, timeout time.Duration, approvalSeen bool) bool {
	h.Send(session, prompt)
	if !approvalSeen {
		return waitRecorderToolCalls(h, want, timeout)
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if len(recorderEvents(h, "tool-call")) >= want {
			return true
		}
		time.Sleep(2 * time.Second)
		if strings.Contains(h.Screen(session), "Allow") {
			h.SendKey(session, "Enter")
		}
	}
	return false
}

// waitRecorderToolCalls waits until the recorder log holds at least want tool
// calls and reports whether it did.
func waitRecorderToolCalls(h *harness, want int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		if len(recorderEvents(h, "tool-call")) >= want {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// waitRecorderEvent waits for the first recorder event of a kind.
func waitRecorderEvent(h *harness, kind string, timeout time.Duration) (map[string]any, bool) {
	deadline := time.Now().Add(timeout)
	for {
		if events := recorderEvents(h, kind); len(events) > 0 {
			return events[0], true
		}
		if time.Now().After(deadline) {
			return nil, false
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func waitStubContains(h *harness, text string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		if h.StubLogContains(text) {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(300 * time.Millisecond)
	}
}

func lastThreadID(h *harness) any {
	var id any
	for _, entry := range recorderEvents(h, "tool-call") {
		meta, _ := entry["meta"].(map[string]any)
		if value := threadIDFromMeta(meta); value != "" {
			id = value
		}
	}
	return id
}

// threadIDFromMeta reads the session identity Codex puts in a tool call's
// _meta, in either shape the recorder accepts (meta.threadId or
// meta["x-codex-turn-metadata"].thread_id).
func threadIDFromMeta(meta map[string]any) string {
	if id, ok := meta["threadId"].(string); ok && id != "" {
		return id
	}
	if turn, ok := meta["x-codex-turn-metadata"].(map[string]any); ok {
		if id, ok := turn["thread_id"].(string); ok {
			return id
		}
	}
	return ""
}

// pidFrom reads the pid every recorder log entry now carries.
func pidFrom(entry map[string]any) (int, bool) {
	switch v := entry["pid"].(type) {
	case float64:
		return int(v), true
	case int:
		return v, true
	}
	return 0, false
}

// pidsOf returns the pids of recorder start entries.
func pidsOf(events []map[string]any) []any {
	out := make([]any, 0, len(events))
	for _, entry := range events {
		if pid, ok := pidFrom(entry); ok {
			out = append(out, pid)
		}
	}
	return out
}

// pidForThread returns the pid of the recorder process whose tool calls named
// threadID, or 0 when no such call is logged.
func pidForThread(h *harness, threadID any) int {
	want := fmt.Sprint(threadID)
	if threadID == nil || want == "<nil>" || want == "" {
		return 0
	}
	for _, entry := range recorderEvents(h, "tool-call") {
		meta, _ := entry["meta"].(map[string]any)
		if threadIDFromMeta(meta) != want {
			continue
		}
		if pid, ok := pidFrom(entry); ok {
			return pid
		}
	}
	return 0
}

// waitPIDsGone watches pids until each /proc entry is gone or timeout passes,
// and reports per pid its last observed state, whether it was still running,
// and how long after since it went.
func waitPIDsGone(h *harness, pids []int, since time.Time, timeout time.Duration) map[string]any {
	out := map[string]any{}
	var remaining []int
	for _, pid := range pids {
		if pid <= 0 {
			continue
		}
		if state := processState(h, pid); state == "gone" {
			out[fmt.Sprint(pid)] = map[string]any{"state": "gone", "running": false, "gone_at_first_check": true}
		} else {
			remaining = append(remaining, pid)
		}
	}
	deadline := time.Now().Add(timeout)
	for len(remaining) > 0 {
		next := remaining[:0]
		for _, pid := range remaining {
			state := processState(h, pid)
			if state != "gone" {
				next = append(next, pid)
				continue
			}
			out[fmt.Sprint(pid)] = map[string]any{
				"state":         "gone",
				"running":       false,
				"gone_after_ms": time.Since(since).Milliseconds(),
			}
		}
		remaining = next
		if len(remaining) == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	for _, pid := range remaining {
		state := processState(h, pid)
		out[fmt.Sprint(pid)] = map[string]any{
			"state":     state,
			"running":   runningState(state),
			"waited_ms": time.Since(since).Milliseconds(),
		}
	}
	return out
}

// processLifetimes summarizes each recorder process from the log: when it first
// and last logged, when its stdin closed, and whether it is alive now.
func processLifetimes(h *harness) map[string]any {
	type span struct {
		first, last, closed          time.Time
		hasFirst, hasLast, hasClosed bool
	}
	spans := map[int]*span{}
	var order []int
	for _, entry := range h.RecorderEvents() {
		pid, ok := pidFrom(entry)
		if !ok {
			continue
		}
		s := spans[pid]
		if s == nil {
			s = &span{}
			spans[pid] = s
			order = append(order, pid)
		}
		ts, err := time.Parse(time.RFC3339Nano, fmt.Sprint(entry["ts"]))
		if err == nil {
			if !s.hasFirst || ts.Before(s.first) {
				s.first, s.hasFirst = ts, true
			}
			if !s.hasLast || ts.After(s.last) {
				s.last, s.hasLast = ts, true
			}
		}
		if entry["kind"] == "stdin-closed" && err == nil {
			s.closed, s.hasClosed = ts, true
		}
	}
	out := map[string]any{}
	for _, pid := range order {
		s := spans[pid]
		state := processState(h, pid)
		rec := map[string]any{
			"alive_at_report":   processAlive(h, pid),
			"state_at_report":   state,
			"running_at_report": runningState(state),
		}
		if s.hasFirst {
			rec["first_event"] = s.first.UTC().Format(time.RFC3339Nano)
		}
		if s.hasLast {
			rec["last_event"] = s.last.UTC().Format(time.RFC3339Nano)
		}
		if s.hasClosed {
			rec["stdin_closed"] = s.closed.UTC().Format(time.RFC3339Nano)
			if s.hasFirst {
				rec["lived_ms_after_first_event"] = s.closed.Sub(s.first).Milliseconds()
			}
		}
		out[fmt.Sprint(pid)] = rec
	}
	return out
}

func recorderPIDs(h *harness) []any {
	var pids []any
	for _, entry := range recorderEvents(h, "start") {
		pids = append(pids, entry["pid"])
	}
	return pids
}

func envHas(start map[string]any, prefix string) bool {
	values, _ := start["env"].([]any)
	for _, value := range values {
		if text, ok := value.(string); ok && strings.HasPrefix(text, prefix) {
			return true
		}
	}
	return false
}

// processAlive looks at the container's /proc without sending a signal.
func processAlive(h *harness, pid any) bool {
	_, err := h.c.Exec(nil, "test", "-d", fmt.Sprintf("/proc/%v", pid))
	return err == nil
}

// processState reads the state letter from /proc/<pid>/stat inside the
// container: "R", "S" or "D" for a running or sleeping process, "Z" for a
// zombie whose parent has not reaped it, "gone" when the entry is absent, and
// "unknown" when the file cannot be parsed.
func processState(h *harness, pid any) string {
	out, err := h.c.Exec(nil, "sh", "-c", fmt.Sprintf("cat /proc/%v/stat 2>/dev/null", pid))
	if err != nil || strings.TrimSpace(out) == "" {
		return "gone"
	}
	// The command name is parenthesised and may hold spaces; the state is the
	// field right after the closing parenthesis.
	end := strings.LastIndex(out, ")")
	if end < 0 || end+2 >= len(out) {
		return "unknown"
	}
	fields := strings.Fields(out[end+2:])
	if len(fields) == 0 {
		return "unknown"
	}
	return fields[0]
}

// runningState reports whether state names a process that is still running, as
// opposed to a zombie, a gone entry or an unreadable one.
func runningState(state string) bool {
	switch state {
	case "R", "S", "D":
		return true
	}
	return false
}

func daemonProcesses(h *harness) string {
	out, err := h.c.Exec(nil, "ps", "-eo", "pid,ppid,args")
	if err != nil {
		return ""
	}
	var lines []string
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, "app-server") {
			lines = append(lines, strings.TrimSpace(line))
		}
	}
	return strings.Join(lines, "\n")
}

// measureToolTimeout waits for Codex to give up on the slow tool call: a
// cancellation notification in the recorder log, the sleep ending, or a timeout
// message on the screen. It reports the delay from sleep-start.
func measureToolTimeout(h *harness, session string, timeout time.Duration) map[string]any {
	deadline := time.Now().Add(timeout)
	started := time.Now()
	screenTimeout := false
	for {
		events := h.RecorderEvents()
		var startTS, endTS string
		var cancelled bool
		for _, entry := range events {
			switch entry["kind"] {
			case "sleep-start":
				if ts, ok := entry["ts"].(string); ok {
					startTS = ts
				}
			case "notification":
				if method, _ := entry["method"].(string); method == "notifications/cancelled" {
					cancelled = true
					if ts, ok := entry["ts"].(string); ok {
						endTS = ts
					}
				}
			case "sleep-end":
				if endTS == "" {
					if ts, ok := entry["ts"].(string); ok {
						endTS = ts
					}
				}
			}
		}
		screen := h.Screen(session)
		lower := strings.ToLower(screen)
		if !screenTimeout && (strings.Contains(lower, "timed out") || strings.Contains(lower, "timeout")) {
			screenTimeout = true
			h.t.Logf("PROBE timeout message on screen after %s:\n%s", time.Since(started), screen)
		}
		if startTS != "" && (endTS != "" || screenTimeout) {
			answer := map[string]any{
				"cancelled":       cancelled,
				"observed_within": timeout.String(),
			}
			if endTS != "" {
				answer["after_ms"] = millisBetween(h, startTS, endTS)
				answer["source"] = "recorder log"
			} else {
				answer["after_ms"] = int64(time.Since(started) / time.Millisecond)
				answer["source"] = "screen"
			}
			return answer
		}
		if time.Now().After(deadline) {
			return map[string]any{
				"cancelled":       cancelled,
				"observed_within": timeout.String(),
				"note":            "no cancellation, sleep end or timeout message within the wait",
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func millisBetween(h *harness, start, end string) int64 {
	startTime, err := time.Parse(time.RFC3339Nano, start)
	if err != nil {
		return -1
	}
	endTime, err := time.Parse(time.RFC3339Nano, end)
	if err != nil {
		return -1
	}
	return endTime.Sub(startTime).Milliseconds()
}
