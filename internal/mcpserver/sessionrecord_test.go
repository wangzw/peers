package mcpserver

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/fakesession"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// sessionEventRecorder collects the events one watch emits.
type sessionEventRecorder struct {
	mu     sync.Mutex
	events []sessionEvent
	notify chan struct{}
}

func newSessionEventRecorder() *sessionEventRecorder {
	return &sessionEventRecorder{notify: make(chan struct{}, 1)}
}

func (r *sessionEventRecorder) onEvent(e sessionEvent) {
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
	select {
	case r.notify <- struct{}{}:
	default:
	}
}

func (r *sessionEventRecorder) snapshot() []sessionEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]sessionEvent(nil), r.events...)
}

func (r *sessionEventRecorder) waitAtLeast(t *testing.T, n int) []sessionEvent {
	t.Helper()
	return r.waitAtLeastWithin(t, n, eventTimeout)
}

func (r *sessionEventRecorder) waitAtLeastWithin(t *testing.T, n int, bound time.Duration) []sessionEvent {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		events := r.snapshot()
		if len(events) >= n {
			return events
		}
		if time.Now().After(deadline) {
			t.Fatalf("got %d session events, want at least %d: %s", len(events), n, sessionEventKinds(events))
		}
		select {
		case <-r.notify:
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// expectCountFor checks that the recorder keeps exactly n events for d.
func (r *sessionEventRecorder) expectCountFor(t *testing.T, n int, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	for {
		if got := len(r.snapshot()); got != n {
			t.Fatalf("got %d session events, want %d: %s", got, n, sessionEventKinds(r.snapshot()))
		}
		if time.Now().After(deadline) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func sessionEventKinds(events []sessionEvent) string {
	names := make([]string, len(events))
	for i, e := range events {
		switch e.Kind {
		case sessionFound:
			names[i] = "found(" + e.Record.Name + ")"
		case sessionChanged:
			names[i] = "changed(" + e.Record.Name + ")"
		case sessionEnded:
			names[i] = "ended"
		default:
			names[i] = "unknown"
		}
	}
	return strings.Join(names, ", ")
}

func sessionRecordDiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func sessionRecordCapturedLogger() (*slog.Logger, *bytes.Buffer) {
	buf := &bytes.Buffer{}
	return slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})), buf
}

func countSessionLogMessage(t *testing.T, buf *bytes.Buffer, msg string) int {
	t.Helper()
	count := 0
	for _, line := range strings.Split(buf.String(), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decoding the log line %q: %v", line, err)
		}
		if record["msg"] == msg {
			count++
		}
	}
	return count
}

func newSessionRecordConfigDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "sessions"), 0o700); err != nil {
		t.Fatalf("creating the session registry: %v", err)
	}
	return dir
}

func newSessionRecordFake(t *testing.T, configDir, sock, name, status string, extra map[string]any) *fakesession.Fake {
	t.Helper()
	return fakesession.New(t, fakesession.Options{
		ConfigDir:  configDir,
		Name:       name,
		Status:     status,
		NoBind:     true,
		SocketPath: sock,
		Extra:      extra,
	})
}

func startSessionRecordWatch(t *testing.T, configDir, sock string, rec *sessionEventRecorder) *sessionWatch {
	t.Helper()
	w := watchSession(configDir, sock, sessionRecordDiscardLogger(), rec.onEvent)
	t.Cleanup(w.Stop)
	return w
}

// fakeScanTicker is a scanTicker a test drives without a real timer. It records
// each Reset duration and counts its Stop calls.
type fakeScanTicker struct {
	ch chan time.Time

	mu      sync.Mutex
	resets  []time.Duration
	stopped int
}

func newFakeScanTicker() *fakeScanTicker {
	return &fakeScanTicker{ch: make(chan time.Time)}
}

func (t *fakeScanTicker) C() <-chan time.Time { return t.ch }

func (t *fakeScanTicker) Reset(d time.Duration) {
	t.mu.Lock()
	t.resets = append(t.resets, d)
	t.mu.Unlock()
}

func (t *fakeScanTicker) Stop() {
	t.mu.Lock()
	t.stopped++
	t.mu.Unlock()
}

func (t *fakeScanTicker) resetsCopy() []time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]time.Duration(nil), t.resets...)
}

func (t *fakeScanTicker) stoppedCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.stopped
}

// TestSessionRecordFoundAfterRegistryEvent checks that an absent record emits
// nothing, a complete one emits sessionFound once with the normalized name, and
// an unchanged reread emits nothing.
func TestSessionRecordFoundAfterRegistryEvent(t *testing.T) {
	dir := newSessionRecordConfigDir(t)
	sock := filepath.Join(t.TempDir(), "inbox.sock")
	rec := newSessionEventRecorder()
	w := startSessionRecordWatch(t, dir, sock, rec)

	w.Refresh()
	if got := rec.snapshot(); len(got) != 0 {
		t.Fatalf("events before the record exists = %s, want none", sessionEventKinds(got))
	}

	newSessionRecordFake(t, dir, sock, "API Worker", "idle", nil)

	events := rec.waitAtLeast(t, 1)
	if events[0].Kind != sessionFound {
		t.Fatalf("first event = %v, want sessionFound", events[0].Kind)
	}
	got := events[0].Record
	if got.Name != "api-worker" || got.NameErr != nil || got.Status != localpb.AgentStatus_AGENT_STATUS_IDLE {
		t.Fatalf("found record = %+v, want api-worker, no error, idle", got)
	}

	w.Refresh()
	if after := rec.snapshot(); len(after) != 1 {
		t.Fatalf("events after an unchanged reread = %s, want the single found event", sessionEventKinds(after))
	}
}

// TestSessionRecordRefreshFindsRecord checks that a half-written record emits
// nothing and Refresh emits sessionFound synchronously once it is complete, and
// only once.
func TestSessionRecordRefreshFindsRecord(t *testing.T) {
	dir := newSessionRecordConfigDir(t)
	sock := filepath.Join(t.TempDir(), "inbox.sock")
	rec := newSessionEventRecorder()
	w := startSessionRecordWatch(t, dir, sock, rec)

	if events := rec.snapshot(); len(events) != 0 {
		t.Fatalf("events before the record exists = %s, want none", sessionEventKinds(events))
	}

	recordPath := filepath.Join(dir, "sessions", "4242.json")
	if err := os.WriteFile(recordPath, []byte(`{"name":"late","stat`), 0o600); err != nil {
		t.Fatalf("writing a half-written record: %v", err)
	}
	w.Refresh()
	if events := rec.snapshot(); len(events) != 0 {
		t.Fatalf("events while the record is half-written = %s, want none", sessionEventKinds(events))
	}

	data := fmt.Sprintf(`{"name":"late","status":"idle","messagingSocketPath":%q,"peerProtocol":1}`, sock)
	if err := os.WriteFile(recordPath, []byte(data), 0o600); err != nil {
		t.Fatalf("writing a complete record: %v", err)
	}
	w.Refresh()

	events := rec.snapshot()
	if len(events) != 1 || events[0].Kind != sessionFound || events[0].Record.Name != "late" {
		t.Fatalf("events right after Refresh = %s, want one sessionFound(late)", sessionEventKinds(events))
	}
	w.Refresh()
	if after := rec.snapshot(); len(after) != 1 {
		t.Fatalf("events after a second Refresh = %s, want the single found event", sessionEventKinds(after))
	}
}

// TestSessionRecordRename checks that a rename emits sessionChanged with the
// normalized name.
func TestSessionRecordRename(t *testing.T) {
	dir := newSessionRecordConfigDir(t)
	sock := filepath.Join(t.TempDir(), "inbox.sock")
	rec := newSessionEventRecorder()
	fake := newSessionRecordFake(t, dir, sock, "First Name", "idle", nil)
	w := startSessionRecordWatch(t, dir, sock, rec)

	if events := rec.waitAtLeast(t, 1); events[0].Record.Name != "first-name" {
		t.Fatalf("found name = %q, want first-name", events[0].Record.Name)
	}

	fake.Rename("API Worker")
	w.Refresh()
	events := rec.waitAtLeast(t, 2)
	if events[1].Kind != sessionChanged || events[1].Record.Name != "api-worker" {
		t.Fatalf("rename event = %+v, want sessionChanged(api-worker)", events[1])
	}

	fake.Rename("api-worker-2")
	w.Refresh()
	events = rec.waitAtLeast(t, 3)
	if events[2].Kind != sessionChanged || events[2].Record.Name != "api-worker-2" {
		t.Fatalf("second rename event = %+v, want sessionChanged(api-worker-2)", events[2])
	}
}

// TestSessionRecordUnusableName checks that a name CheckName refuses gives a
// sessionFound with that rule, and a later usable name clears it.
func TestSessionRecordUnusableName(t *testing.T) {
	cases := []struct {
		name string
		rule string
	}{
		{"a@b", `contains "@"`},
		{"a*b", `contains "*"`},
		{"", "is empty"},
	}
	for _, tc := range cases {
		t.Run(tc.rule, func(t *testing.T) {
			dir := newSessionRecordConfigDir(t)
			sock := filepath.Join(t.TempDir(), "inbox.sock")
			rec := newSessionEventRecorder()
			fake := newSessionRecordFake(t, dir, sock, tc.name, "idle", nil)
			w := startSessionRecordWatch(t, dir, sock, rec)

			events := rec.waitAtLeast(t, 1)
			if events[0].Kind != sessionFound {
				t.Fatalf("first event = %v, want sessionFound", events[0].Kind)
			}
			if events[0].Record.NameErr == nil || events[0].Record.NameErr.Rule != tc.rule {
				t.Fatalf("name error = %+v, want rule %q", events[0].Record.NameErr, tc.rule)
			}

			fake.Rename("usable-name")
			w.Refresh()
			events = rec.waitAtLeast(t, 2)
			if events[1].Kind != sessionChanged || events[1].Record.Name != "usable-name" || events[1].Record.NameErr != nil {
				t.Fatalf("rename event = %+v, want sessionChanged(usable-name) with no name error", events[1])
			}
		})
	}
}

// TestSessionRecordParked checks that adding and clearing parkedJobId each emit
// sessionChanged with the Parked value.
func TestSessionRecordParked(t *testing.T) {
	dir := newSessionRecordConfigDir(t)
	sock := filepath.Join(t.TempDir(), "inbox.sock")
	rec := newSessionEventRecorder()
	fake := newSessionRecordFake(t, dir, sock, "parked", "idle", nil)
	w := startSessionRecordWatch(t, dir, sock, rec)
	rec.waitAtLeast(t, 1)

	fake.SetParkedJobID("8705e2bf")
	w.Refresh()
	events := rec.waitAtLeast(t, 2)
	if events[1].Kind != sessionChanged || !events[1].Record.Parked {
		t.Fatalf("parked event = %+v, want sessionChanged with Parked", events[1])
	}

	fake.ClearParkedJobID()
	w.Refresh()
	events = rec.waitAtLeast(t, 3)
	if events[2].Kind != sessionChanged || events[2].Record.Parked {
		t.Fatalf("unparked event = %+v, want sessionChanged with Parked false", events[2])
	}
}

// TestSessionRecordStatusMapping checks that the four known statuses map
// verbatim and any other value or none maps to AGENT_STATUS_UNSPECIFIED.
func TestSessionRecordStatusMapping(t *testing.T) {
	cases := []struct {
		status string
		want   localpb.AgentStatus
	}{
		{"idle", localpb.AgentStatus_AGENT_STATUS_IDLE},
		{"busy", localpb.AgentStatus_AGENT_STATUS_BUSY},
		{"waiting", localpb.AgentStatus_AGENT_STATUS_WAITING},
		{"shell", localpb.AgentStatus_AGENT_STATUS_SHELL},
		{"", localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED},
		{"compacting", localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED},
	}
	for _, tc := range cases {
		t.Run("status:"+tc.status, func(t *testing.T) {
			dir := newSessionRecordConfigDir(t)
			sock := filepath.Join(t.TempDir(), "inbox.sock")
			rec := newSessionEventRecorder()
			newSessionRecordFake(t, dir, sock, "status-test", tc.status, nil)
			_ = startSessionRecordWatch(t, dir, sock, rec)

			events := rec.waitAtLeast(t, 1)
			if got := events[0].Record.Status; got != tc.want {
				t.Fatalf("status %q mapped to %v, want %v", tc.status, got, tc.want)
			}
		})
	}
}

// TestSessionRecordStatusChange checks that only a change of the mapped status
// emits sessionChanged, so "" and an unknown status equal the same value.
func TestSessionRecordStatusChange(t *testing.T) {
	dir := newSessionRecordConfigDir(t)
	sock := filepath.Join(t.TempDir(), "inbox.sock")
	rec := newSessionEventRecorder()
	fake := newSessionRecordFake(t, dir, sock, "status-change", "idle", nil)
	w := startSessionRecordWatch(t, dir, sock, rec)
	rec.waitAtLeast(t, 1)

	fake.SetStatus("busy")
	w.Refresh()
	events := rec.waitAtLeast(t, 2)
	if got := events[1].Record.Status; got != localpb.AgentStatus_AGENT_STATUS_BUSY {
		t.Fatalf("busy event status = %v", got)
	}

	fake.SetStatus("")
	w.Refresh()
	events = rec.waitAtLeast(t, 3)
	if got := events[2].Record.Status; got != localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED {
		t.Fatalf("empty status event = %v, want unspecified", got)
	}

	fake.SetStatus("compacting")
	w.Refresh()
	rec.expectCountFor(t, 3, 50*time.Millisecond)

	fake.SetStatus("shell")
	w.Refresh()
	events = rec.waitAtLeast(t, 4)
	if got := events[3].Record.Status; got != localpb.AgentStatus_AGENT_STATUS_SHELL {
		t.Fatalf("shell status event = %v", got)
	}
}

// TestSessionRecordPartialKeepsLast checks that a half-written record keeps the
// last values, and a later complete change is still reported.
func TestSessionRecordPartialKeepsLast(t *testing.T) {
	dir := newSessionRecordConfigDir(t)
	sock := filepath.Join(t.TempDir(), "inbox.sock")
	rec := newSessionEventRecorder()
	fake := newSessionRecordFake(t, dir, sock, "kept", "idle", nil)
	w := startSessionRecordWatch(t, dir, sock, rec)
	rec.waitAtLeast(t, 1)

	fake.WritePartialRecord("{")
	w.Refresh()
	rec.expectCountFor(t, 1, 50*time.Millisecond)

	fake.RestoreRecord()
	w.Refresh()
	rec.expectCountFor(t, 1, 50*time.Millisecond)

	fake.Rename("moved")
	w.Refresh()
	events := rec.waitAtLeast(t, 2)
	if events[1].Kind != sessionChanged || events[1].Record.Name != "moved" {
		t.Fatalf("event after a partial record = %+v, want sessionChanged(moved)", events[1])
	}
}

// TestSessionRecordEnded checks that a deleted record, a record that stops
// being a regular file and a record naming another socket each emit
// sessionEnded once, and nothing follows it.
func TestSessionRecordEnded(t *testing.T) {
	t.Run("deleted", func(t *testing.T) {
		dir := newSessionRecordConfigDir(t)
		sock := filepath.Join(t.TempDir(), "inbox.sock")
		rec := newSessionEventRecorder()
		fake := newSessionRecordFake(t, dir, sock, "deleted", "idle", nil)
		w := startSessionRecordWatch(t, dir, sock, rec)
		rec.waitAtLeast(t, 1)

		fake.RemoveRecord()
		w.Refresh()
		events := rec.waitAtLeast(t, 2)
		if events[1].Kind != sessionEnded {
			t.Fatalf("event after deletion = %v, want sessionEnded", events[1].Kind)
		}

		fake.RestoreRecord()
		w.Refresh()
		rec.expectCountFor(t, 2, 50*time.Millisecond)
	})

	t.Run("not a regular file", func(t *testing.T) {
		dir := newSessionRecordConfigDir(t)
		sock := filepath.Join(t.TempDir(), "inbox.sock")
		rec := newSessionEventRecorder()
		fake := newSessionRecordFake(t, dir, sock, "directory", "idle", nil)
		w := startSessionRecordWatch(t, dir, sock, rec)
		rec.waitAtLeast(t, 1)

		if err := os.Remove(fake.RecordPath()); err != nil {
			t.Fatalf("removing the record: %v", err)
		}
		if err := os.Mkdir(fake.RecordPath(), 0o700); err != nil {
			t.Fatalf("replacing the record with a directory: %v", err)
		}
		w.Refresh()
		events := rec.waitAtLeast(t, 2)
		if events[1].Kind != sessionEnded {
			t.Fatalf("event after a non-regular record = %v, want sessionEnded", events[1].Kind)
		}
		w.Refresh()
		rec.expectCountFor(t, 2, 50*time.Millisecond)
	})

	t.Run("another socket", func(t *testing.T) {
		dir := newSessionRecordConfigDir(t)
		sock := filepath.Join(t.TempDir(), "inbox.sock")
		rec := newSessionEventRecorder()
		fake := newSessionRecordFake(t, dir, sock, "other-socket", "idle", nil)
		w := startSessionRecordWatch(t, dir, sock, rec)
		rec.waitAtLeast(t, 1)

		data := `{"name":"other-socket","status":"idle","messagingSocketPath":"/tmp/other-inbox.sock","peerProtocol":1}`
		if err := os.WriteFile(fake.RecordPath(), []byte(data), 0o600); err != nil {
			t.Fatalf("rewriting the record: %v", err)
		}
		w.Refresh()
		events := rec.waitAtLeast(t, 2)
		if events[1].Kind != sessionEnded {
			t.Fatalf("event after another socket = %v, want sessionEnded", events[1].Kind)
		}
		w.Refresh()
		rec.expectCountFor(t, 2, 50*time.Millisecond)
	})
}

// TestSessionRecordConcurrentRenameAndRefresh checks that events stay serialized
// and in order while renames and Refresh calls race.
func TestSessionRecordConcurrentRenameAndRefresh(t *testing.T) {
	dir := newSessionRecordConfigDir(t)
	sock := filepath.Join(t.TempDir(), "inbox.sock")
	rec := newSessionEventRecorder()
	fake := newSessionRecordFake(t, dir, sock, "name-0", "idle", nil)
	w := startSessionRecordWatch(t, dir, sock, rec)
	rec.waitAtLeast(t, 1)

	names := []string{"name-1", "name-2", "name-3", "name-4", "name-5", "name-6"}
	order := map[string]int{"name-0": 0}
	for i, name := range names {
		order[name] = i + 1
	}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 40; j++ {
				w.Refresh()
			}
		}()
	}
	for _, name := range names {
		fake.Rename(name)
	}
	wg.Wait()
	w.Refresh()

	events := rec.snapshot()
	if len(events) == 0 || events[0].Kind != sessionFound {
		t.Fatalf("events = %s, want sessionFound first", sessionEventKinds(events))
	}
	last := -1
	for i, e := range events[1:] {
		if e.Kind != sessionChanged {
			t.Fatalf("event %d = %v, want sessionChanged", i+1, e.Kind)
		}
		index, ok := order[e.Record.Name]
		if !ok {
			t.Fatalf("event %d names %q, which was never written", i+1, e.Record.Name)
		}
		if index < last {
			t.Fatalf("event %d name %q moves back from index %d to %d", i+1, e.Record.Name, last, index)
		}
		last = index
	}
	if events[len(events)-1].Record.Name != names[len(names)-1] {
		t.Fatalf("last event names %q, want %q", events[len(events)-1].Record.Name, names[len(names)-1])
	}
}

// TestSessionRecordProtocolUnrecognizedLoggedOnce checks that a peer protocol
// other than 0 and 1 is logged once per value and 0 and 1 are not logged.
func TestSessionRecordProtocolUnrecognizedLoggedOnce(t *testing.T) {
	cases := []struct {
		protocol int
		want     int
	}{
		{2, 1},
		{3, 1},
		{0, 0},
		{1, 0},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("protocol:%d", tc.protocol), func(t *testing.T) {
			dir := newSessionRecordConfigDir(t)
			sock := filepath.Join(t.TempDir(), "inbox.sock")
			rec := newSessionEventRecorder()
			logger, buf := sessionRecordCapturedLogger()
			fake := newSessionRecordFake(t, dir, sock, "protocol-test", "idle", map[string]any{"peerProtocol": tc.protocol})
			w := watchSession(dir, sock, logger, rec.onEvent)
			t.Cleanup(w.Stop)

			rec.waitAtLeast(t, 1)
			for i := 0; i < 3; i++ {
				w.Refresh()
			}
			fake.Rename("protocol-test-2")
			w.Refresh()
			w.Stop()

			if got := countSessionLogMessage(t, buf, "session_protocol_unrecognized"); got != tc.want {
				t.Fatalf("session_protocol_unrecognized records = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestSessionRecordWatchFailureRetried checks that a failing watch is logged
// once per distinct error, retried, and never blocks Refresh.
func TestSessionRecordWatchFailureRetried(t *testing.T) {
	dir := newSessionRecordConfigDir(t)
	sock := filepath.Join(t.TempDir(), "inbox.sock")
	rec := newSessionEventRecorder()
	logger, buf := sessionRecordCapturedLogger()

	errFirst := errors.New("first watch failure")
	errSecond := errors.New("second watch failure")
	var installs atomic.Int32
	install := func(string, func(int)) (func(), error) {
		if installs.Add(1) <= 2 {
			return nil, errFirst
		}
		return func() {}, errSecond
	}
	w := newSessionWatch(dir, sock, logger, rec.onEvent, sessionWatchOptions{
		retryInterval: 5 * time.Millisecond,
		install:       install,
	})
	t.Cleanup(w.Stop)

	newSessionRecordFake(t, dir, sock, "retry-name", "idle", nil)
	w.Refresh()
	events := rec.snapshot()
	if len(events) != 1 || events[0].Kind != sessionFound || events[0].Record.Name != "retry-name" {
		t.Fatalf("events while the watch failed = %s, want one sessionFound(retry-name)", sessionEventKinds(events))
	}

	deadline := time.Now().Add(eventTimeout)
	for installs.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if got := installs.Load(); got < 3 {
		t.Fatalf("watch installs = %d, want at least 3", got)
	}

	w.Stop()
	if got := countSessionLogMessage(t, buf, "cannot watch the session registry"); got != 2 {
		t.Fatalf("watch failure records = %d, want 2", got)
	}

	before := installs.Load()
	time.Sleep(30 * time.Millisecond)
	if after := installs.Load(); after != before {
		t.Fatalf("watch installs after Stop = %d, want %d", after, before)
	}
}

// TestSessionRecordStopWaitsForEvent checks that Stop returns only after the
// last onEvent call, and that no call follows it.
func TestSessionRecordStopWaitsForEvent(t *testing.T) {
	dir := newSessionRecordConfigDir(t)
	sock := filepath.Join(t.TempDir(), "inbox.sock")

	var startedOnce, finishedOnce, releaseOnce sync.Once
	started := make(chan struct{})
	release := make(chan struct{})
	finished := make(chan struct{})
	releaseNow := func() { releaseOnce.Do(func() { close(release) }) }
	onEvent := func(sessionEvent) {
		startedOnce.Do(func() { close(started) })
		<-release
		finishedOnce.Do(func() { close(finished) })
	}
	ticker := newFakeScanTicker()
	w := newSessionWatch(dir, sock, sessionRecordDiscardLogger(), onEvent, sessionWatchOptions{
		install:   func(string, func(int)) (func(), error) { return func() {}, nil },
		newTicker: func(time.Duration) scanTicker { return ticker },
	})
	t.Cleanup(w.Stop)
	// Cleanups run last to first, so releasing before Stop keeps a failed test
	// from blocking the watch forever.
	t.Cleanup(releaseNow)

	newSessionRecordFake(t, dir, sock, "blocking", "idle", nil)
	go w.Refresh()
	sessionWaitChannel(t, started, "onEvent to start")

	stopped := make(chan struct{})
	go func() {
		w.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Fatal("Stop returned while onEvent was running")
	case <-time.After(50 * time.Millisecond):
	}

	releaseNow()
	sessionWaitChannel(t, finished, "onEvent to finish")
	sessionWaitChannel(t, stopped, "Stop to return")
	if got := ticker.stoppedCount(); got != 1 {
		t.Fatalf("ticker stops = %d, want 1", got)
	}

	w.Refresh()
}

// TestSessionWatchInitialScanInterval checks the interval the watch builds its
// first ticker with: a positive scanInterval, and 30 seconds when it is zero or
// negative.
func TestSessionWatchInitialScanInterval(t *testing.T) {
	for _, tc := range []struct {
		name         string
		scanInterval time.Duration
		want         time.Duration
	}{
		{name: "zero", scanInterval: 0, want: defaultSessionScanInterval},
		{name: "negative", scanInterval: -3 * time.Second, want: defaultSessionScanInterval},
		{name: "positive", scanInterval: 7 * time.Second, want: 7 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := newSessionRecordConfigDir(t)
			sock := filepath.Join(t.TempDir(), "inbox.sock")
			ticker := newFakeScanTicker()
			var initial []time.Duration
			w := newSessionWatch(dir, sock, sessionRecordDiscardLogger(), func(sessionEvent) {}, sessionWatchOptions{
				install:      func(string, func(int)) (func(), error) { return func() {}, nil },
				scanInterval: tc.scanInterval,
				newTicker: func(d time.Duration) scanTicker {
					initial = append(initial, d)
					return ticker
				},
			})
			t.Cleanup(w.Stop)
			if len(initial) != 1 || initial[0] != tc.want {
				t.Fatalf("newTicker intervals = %v, want [%v]", initial, tc.want)
			}
		})
	}
}

// TestSessionRecordPeriodicScan checks that a watch whose registry events are
// lost still reports a changed name, status or session id within one scan
// interval, and reports nothing for an unchanged record.
func TestSessionRecordPeriodicScan(t *testing.T) {
	cases := []struct {
		name   string
		change func(*sessionEventRecorder, *fakesession.Fake)
		check  func(*testing.T, sessionRecord)
	}{
		{
			name: "name",
			change: func(_ *sessionEventRecorder, f *fakesession.Fake) {
				f.Rename("renamed")
			},
			check: func(t *testing.T, got sessionRecord) {
				if got.Name != "renamed" {
					t.Errorf("record name = %q, want renamed", got.Name)
				}
			},
		},
		{
			name: "status",
			change: func(_ *sessionEventRecorder, f *fakesession.Fake) {
				f.SetStatus("busy")
			},
			check: func(t *testing.T, got sessionRecord) {
				if got.Status != localpb.AgentStatus_AGENT_STATUS_BUSY {
					t.Errorf("record status = %v, want busy", got.Status)
				}
			},
		},
		{
			name: "session id",
			change: func(_ *sessionEventRecorder, f *fakesession.Fake) {
				f.SetSessionID("session-scan")
			},
			check: func(t *testing.T, got sessionRecord) {
				if got.SessionID != "session-scan" {
					t.Errorf("record session id = %q, want session-scan", got.SessionID)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := newSessionRecordConfigDir(t)
			sock := filepath.Join(t.TempDir(), "inbox.sock")
			rec := newSessionEventRecorder()
			fake := newSessionRecordFake(t, dir, sock, "scan-record", "idle", nil)
			w := newSessionWatch(dir, sock, sessionRecordDiscardLogger(), rec.onEvent, sessionWatchOptions{
				install: func(string, func(int)) (func(), error) {
					return func() {}, nil
				},
				scanInterval: 20 * time.Millisecond,
			})
			t.Cleanup(w.Stop)

			initial := rec.waitAtLeastWithin(t, 1, 5*time.Second)
			if initial[0].Kind != sessionFound {
				t.Fatalf("first event = %v, want sessionFound", initial[0].Kind)
			}

			tc.change(rec, fake)
			events := rec.waitAtLeastWithin(t, 2, 5*time.Second)
			last := events[len(events)-1]
			if last.Kind != sessionChanged {
				t.Fatalf("event after the change = %v, want sessionChanged", last.Kind)
			}
			tc.check(t, last.Record)

			rec.expectCountFor(t, len(events), 80*time.Millisecond)
		})
	}
}

func sessionWaitChannel(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(eventTimeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}
