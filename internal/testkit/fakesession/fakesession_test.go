package fakesession

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/socktest"
)

// eventTimeout is the fallback for a wait on an event the fake produces; the
// success path selects on the event and never spends it, so a large value costs
// nothing.
const eventTimeout = 30 * time.Second

// waitTimeout is the short window for an absence assertion; a positive wait on
// an event uses eventTimeout instead.
const waitTimeout = 200 * time.Millisecond

// TestRecordFields checks that New writes the standard registry fields plus any
// Extra fields.
func TestRecordFields(t *testing.T) {
	f := New(t, Options{
		PID:    4242,
		Name:   "api-worker",
		Status: "idle",
		Extra:  map[string]any{"custom": "value"},
	})

	record := readRecord(t, f.RecordPath())
	if got := record["pid"]; got != float64(4242) {
		t.Errorf("pid = %v, want 4242", got)
	}
	if got := record["name"]; got != "api-worker" {
		t.Errorf("name = %v, want api-worker", got)
	}
	if got := record["status"]; got != "idle" {
		t.Errorf("status = %v, want idle", got)
	}
	if got := record["messagingSocketPath"]; got != f.SocketPath() {
		t.Errorf("messagingSocketPath = %v, want %v", got, f.SocketPath())
	}
	if got, _ := record["sessionId"].(string); got == "" {
		t.Error("sessionId is empty")
	}
	if got := record["nameSource"]; got != "derived" {
		t.Errorf("nameSource = %v, want derived", got)
	}
	if got := record["kind"]; got != "interactive" {
		t.Errorf("kind = %v, want interactive", got)
	}
	if got := record["entrypoint"]; got != "cli" {
		t.Errorf("entrypoint = %v, want cli", got)
	}
	if got := record["peerProtocol"]; got != float64(1) {
		t.Errorf("peerProtocol = %v, want 1", got)
	}
	if got := record["custom"]; got != "value" {
		t.Errorf("custom = %v, want value", got)
	}
}

// TestConfigDirProvided checks that a supplied configuration directory holds
// the record named by PID.
func TestConfigDirProvided(t *testing.T) {
	dir := t.TempDir()
	f := New(t, Options{ConfigDir: dir, PID: 5000, Name: "named"})

	if got := f.ConfigDir(); got != dir {
		t.Errorf("ConfigDir = %q, want %q", got, dir)
	}
	want := filepath.Join(dir, "sessions", "5000.json")
	if got := f.RecordPath(); got != want {
		t.Errorf("RecordPath = %q, want %q", got, want)
	}
}

// TestAutoPID checks that two fakes without a PID get distinct, automatically
// assigned ids.
func TestAutoPID(t *testing.T) {
	first := New(t, Options{Name: "first"})
	second := New(t, Options{Name: "second"})

	if first.PID() < 100000 {
		t.Errorf("PID = %d, want at least 100000", first.PID())
	}
	if first.PID() == second.PID() {
		t.Errorf("auto-assigned PIDs are equal: %d", first.PID())
	}
}

// TestSetNameStatusAndSessionID checks that the setters rewrite the
// corresponding record fields.
func TestSetNameStatusAndSessionID(t *testing.T) {
	f := New(t, Options{PID: 6000, Name: "first", Status: "idle"})

	f.Rename("second")
	if got := readRecord(t, f.RecordPath())["name"]; got != "second" {
		t.Errorf("name after Rename = %v, want second", got)
	}

	f.SetStatus("waiting")
	if got := readRecord(t, f.RecordPath())["status"]; got != "waiting" {
		t.Errorf("status after SetStatus = %v, want waiting", got)
	}

	f.SetBusy(true)
	if got := readRecord(t, f.RecordPath())["status"]; got != "busy" {
		t.Errorf("status after SetBusy(true) = %v, want busy", got)
	}
	f.SetBusy(false)
	if got := readRecord(t, f.RecordPath())["status"]; got != "idle" {
		t.Errorf("status after SetBusy(false) = %v, want idle", got)
	}

	f.SetSessionID("session-after-clear")
	if got := readRecord(t, f.RecordPath())["sessionId"]; got != "session-after-clear" {
		t.Errorf("sessionId = %v, want session-after-clear", got)
	}
}

// TestSetAndClearParkedJobID checks that SetParkedJobID writes parkedJobId, an
// empty id removes it, and ClearParkedJobID removes it.
func TestSetAndClearParkedJobID(t *testing.T) {
	f := New(t, Options{PID: 6050, Name: "worker"})

	if _, ok := readRecord(t, f.RecordPath())["parkedJobId"]; ok {
		t.Fatal("record has parkedJobId before it was set")
	}

	f.SetParkedJobID("8705e2bf")
	if got := readRecord(t, f.RecordPath())["parkedJobId"]; got != "8705e2bf" {
		t.Errorf("parkedJobId after SetParkedJobID = %v, want 8705e2bf", got)
	}

	f.SetParkedJobID("")
	if _, ok := readRecord(t, f.RecordPath())["parkedJobId"]; ok {
		t.Error("record still has parkedJobId after SetParkedJobID(\"\")")
	}

	f.SetParkedJobID("8705e2bf")
	f.ClearParkedJobID()
	if _, ok := readRecord(t, f.RecordPath())["parkedJobId"]; ok {
		t.Error("record still has parkedJobId after ClearParkedJobID")
	}
}

// TestRecordModTimeAdvances checks that each record write moves the modification
// time forward.
func TestRecordModTimeAdvances(t *testing.T) {
	f := New(t, Options{PID: 6100, Name: "first"})
	first := mustModTime(t, f.RecordPath())

	f.SetName("second")
	second := mustModTime(t, f.RecordPath())
	if !second.After(first) {
		t.Fatalf("second modification time %v is not after %v", second, first)
	}

	f.SetName("third")
	third := mustModTime(t, f.RecordPath())
	if !third.After(second) {
		t.Fatalf("third modification time %v is not after %v", third, second)
	}
}

// TestRecordModTimeAdvancesOnCoarseFilesystem checks that three writes within
// one second still leave three increasing stored modification times on a
// filesystem that stores whole seconds.
func TestRecordModTimeAdvancesOnCoarseFilesystem(t *testing.T) {
	fixed := time.Unix(1700000000, 500_000_000)
	chtimes := recordChtimes
	recordNow = func() time.Time { return fixed }
	recordChtimes = func(path string, atime, mtime time.Time) error {
		return chtimes(path, atime.Truncate(time.Second), mtime.Truncate(time.Second))
	}
	t.Cleanup(func() {
		recordNow = time.Now
		recordChtimes = chtimes
	})

	f := New(t, Options{PID: 6125, Name: "first"})
	first := mustModTime(t, f.RecordPath())

	f.SetName("second")
	second := mustModTime(t, f.RecordPath())

	f.SetName("third")
	third := mustModTime(t, f.RecordPath())

	if !second.After(first) {
		t.Fatalf("second stored modification time %v is not after %v on a whole-second filesystem", second, first)
	}
	if !third.After(second) {
		t.Fatalf("third stored modification time %v is not after %v on a whole-second filesystem", third, second)
	}
}

// TestSetRecordModTime checks that SetRecordModTime sets the time and later
// writes still advance past it.
func TestSetRecordModTime(t *testing.T) {
	f := New(t, Options{PID: 6150})
	want := time.Unix(1700000000, 0)
	f.SetRecordModTime(want)

	if got := mustModTime(t, f.RecordPath()); !got.Equal(want) {
		t.Fatalf("modification time = %v, want %v", got, want)
	}

	f.SetName("later")
	if got := mustModTime(t, f.RecordPath()); !got.After(want) {
		t.Fatalf("modification time %v did not advance past %v", got, want)
	}
}

// TestRemoveAndRestoreRecord checks that RemoveRecord deletes the record, field
// changes leave it absent, and RestoreRecord rewrites it.
func TestRemoveAndRestoreRecord(t *testing.T) {
	f := New(t, Options{PID: 6200, Name: "first"})

	f.RemoveRecord()
	if _, err := os.Stat(f.RecordPath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("record still present after RemoveRecord: %v", err)
	}

	f.SetName("kept")
	if _, err := os.Stat(f.RecordPath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("SetName recreated the removed record: %v", err)
	}

	f.RestoreRecord()
	if got := readRecord(t, f.RecordPath())["name"]; got != "kept" {
		t.Errorf("name after RestoreRecord = %v, want kept", got)
	}
}

// TestWritePartialRecord checks that the record holds exactly the given prefix
// and does not parse as JSON.
func TestWritePartialRecord(t *testing.T) {
	f := New(t, Options{PID: 6300})
	prefix := `{"pid":6300,"name":"hal`

	f.WritePartialRecord(prefix)
	data, err := os.ReadFile(f.RecordPath())
	if err != nil {
		t.Fatalf("reading record: %v", err)
	}
	if string(data) != prefix {
		t.Fatalf("record content = %q, want %q", data, prefix)
	}
	var decoded any
	if err := json.Unmarshal(data, &decoded); err == nil {
		t.Fatal("partial record unexpectedly parsed as JSON")
	}
}

// TestDefaultStartedAt checks that every record carries a distinct startedAt and that StartedAt reports the value in effect.
func TestDefaultStartedAt(t *testing.T) {
	first := New(t, Options{PID: 8100})
	second := New(t, Options{PID: 8101})

	firstValue, ok := readRecord(t, first.RecordPath())["startedAt"].(float64)
	if !ok || firstValue <= 0 {
		t.Fatalf("first record startedAt = %v, want a positive number", firstValue)
	}
	secondValue, ok := readRecord(t, second.RecordPath())["startedAt"].(float64)
	if !ok || secondValue <= 0 {
		t.Fatalf("second record startedAt = %v, want a positive number", secondValue)
	}
	if firstValue == secondValue {
		t.Fatalf("two fakes share startedAt %v", firstValue)
	}
	if secondValue <= firstValue {
		t.Fatalf("second startedAt %v is not after the first %v", secondValue, firstValue)
	}
	if got := first.StartedAt().UnixMilli(); got != int64(firstValue) {
		t.Errorf("first StartedAt() = %d, want %d", got, int64(firstValue))
	}
	if got := second.StartedAt().UnixMilli(); got != int64(secondValue) {
		t.Errorf("second StartedAt() = %d, want %d", got, int64(secondValue))
	}
}

// TestDefaultStartedAtFiftyFakes checks that fifty NoBind fakes created in a tight loop carry pairwise distinct, strictly increasing startedAt values.
func TestDefaultStartedAtFiftyFakes(t *testing.T) {
	dir := t.TempDir()
	seen := make(map[int64]int, 50)
	var previous int64
	for i := 0; i < 50; i++ {
		f := New(t, Options{ConfigDir: dir, NoBind: true})
		ms := f.StartedAt().UnixMilli()
		if ms <= 0 {
			t.Fatalf("fake %d StartedAt() = %d, want a positive Unix millisecond", i, ms)
		}
		if earlier, ok := seen[ms]; ok {
			t.Fatalf("fakes %d and %d share startedAt %d", earlier, i, ms)
		}
		if i > 0 && ms <= previous {
			t.Fatalf("fake %d startedAt %d is not after the previous %d", i, ms, previous)
		}
		if got := readRecord(t, f.RecordPath())["startedAt"]; got != float64(ms) {
			t.Fatalf("fake %d record startedAt = %v, want %d", i, got, ms)
		}
		seen[ms] = i
		previous = ms
	}
}

// TestStartedAtAndJobIDOptionsAndSteps checks that startedAt and jobId are written when set, kept across later writes, and removed when cleared.
func TestStartedAtAndJobIDOptionsAndSteps(t *testing.T) {
	explicit := time.Unix(1700000000, 123456789)
	f := New(t, Options{PID: 8110, StartedAt: explicit, JobID: "job-1"})
	wantMS := explicit.UnixMilli()

	record := readRecord(t, f.RecordPath())
	if got := record["startedAt"]; got != float64(wantMS) {
		t.Fatalf("startedAt = %v, want %d", got, wantMS)
	}
	if got := record["jobId"]; got != "job-1" {
		t.Fatalf("jobId = %v, want job-1", got)
	}
	if got := f.StartedAt(); !got.Equal(time.UnixMilli(wantMS)) {
		t.Fatalf("StartedAt() = %v, want %v", got, time.UnixMilli(wantMS))
	}

	f.SetName("renamed")
	record = readRecord(t, f.RecordPath())
	if got := record["name"]; got != "renamed" {
		t.Fatalf("name = %v, want renamed", got)
	}
	if got := record["startedAt"]; got != float64(wantMS) {
		t.Fatalf("startedAt after SetName = %v, want %d", got, wantMS)
	}
	if got := record["jobId"]; got != "job-1" {
		t.Fatalf("jobId after SetName = %v, want job-1", got)
	}

	f.SetJobID("job-2")
	if got := readRecord(t, f.RecordPath())["jobId"]; got != "job-2" {
		t.Fatalf("jobId after SetJobID = %v, want job-2", got)
	}
	f.SetJobID("")
	if _, ok := readRecord(t, f.RecordPath())["jobId"]; ok {
		t.Fatal("jobId is still present after SetJobID(\"\")")
	}
	f.SetName("later")
	if _, ok := readRecord(t, f.RecordPath())["jobId"]; ok {
		t.Fatal("cleared jobId returned after SetName")
	}
	if got := readRecord(t, f.RecordPath())["startedAt"]; got != float64(wantMS) {
		t.Fatalf("startedAt after clearing jobId = %v, want %d", got, wantMS)
	}

	f.ClearStartedAt()
	if _, ok := readRecord(t, f.RecordPath())["startedAt"]; ok {
		t.Fatal("startedAt is still present after ClearStartedAt")
	}
	if got := f.StartedAt(); !got.IsZero() {
		t.Fatalf("StartedAt() after ClearStartedAt = %v, want zero", got)
	}
	f.SetStatus("busy")
	if _, ok := readRecord(t, f.RecordPath())["startedAt"]; ok {
		t.Fatal("cleared startedAt returned after SetStatus")
	}

	restored := time.Unix(1700000500, 0)
	f.SetStartedAt(restored)
	if got := readRecord(t, f.RecordPath())["startedAt"]; got != float64(restored.UnixMilli()) {
		t.Fatalf("startedAt after SetStartedAt = %v, want %d", got, restored.UnixMilli())
	}
	if got := f.StartedAt(); !got.Equal(restored) {
		t.Fatalf("StartedAt() after SetStartedAt = %v, want %v", got, restored)
	}
	f.SetName("final")
	if got := readRecord(t, f.RecordPath())["startedAt"]; got != float64(restored.UnixMilli()) {
		t.Fatalf("startedAt after SetName = %v, want %d", got, restored.UnixMilli())
	}
}

// TestNoStartedAt checks that Options.NoStartedAt writes a record without startedAt and later writes leave it out.
func TestNoStartedAt(t *testing.T) {
	f := New(t, Options{PID: 8120, NoStartedAt: true})

	record := readRecord(t, f.RecordPath())
	if _, ok := record["startedAt"]; ok {
		t.Fatalf("record has startedAt %v with NoStartedAt", record["startedAt"])
	}
	if got := f.StartedAt(); !got.IsZero() {
		t.Fatalf("StartedAt() = %v, want zero with NoStartedAt", got)
	}
	f.SetName("later")
	if _, ok := readRecord(t, f.RecordPath())["startedAt"]; ok {
		t.Fatal("startedAt appeared after SetName on a record without it")
	}

	f.SetStartedAt(time.Unix(1700000100, 0))
	if got := readRecord(t, f.RecordPath())["startedAt"]; got != float64(1700000100000) {
		t.Fatalf("startedAt after SetStartedAt = %v, want 1700000100000", got)
	}
}

// TestClearAndSetSessionID checks that ClearSessionID removes sessionId, later writes keep it absent, and SetSessionID writes it again.
func TestClearAndSetSessionID(t *testing.T) {
	f := New(t, Options{PID: 8130, SessionID: "first"})
	if got := readRecord(t, f.RecordPath())["sessionId"]; got != "first" {
		t.Fatalf("sessionId = %v, want first", got)
	}

	f.ClearSessionID()
	if _, ok := readRecord(t, f.RecordPath())["sessionId"]; ok {
		t.Fatal("sessionId is still present after ClearSessionID")
	}
	f.SetName("later")
	if _, ok := readRecord(t, f.RecordPath())["sessionId"]; ok {
		t.Fatal("cleared sessionId returned after SetName")
	}

	f.SetSessionID("second")
	if got := readRecord(t, f.RecordPath())["sessionId"]; got != "second" {
		t.Fatalf("sessionId after SetSessionID = %v, want second", got)
	}
	f.SetName("final")
	if got := readRecord(t, f.RecordPath())["sessionId"]; got != "second" {
		t.Fatalf("sessionId after SetName = %v, want second", got)
	}
}

// TestSecondFakeSamePIDWithAnotherStartedAt checks that a second fake reusing a pid after the first ends writes another process's record.
func TestSecondFakeSamePIDWithAnotherStartedAt(t *testing.T) {
	dir := t.TempDir()
	first := New(t, Options{ConfigDir: dir, PID: 8140, Name: "first", SessionID: "first-session"})
	firstStarted := first.StartedAt()
	if firstStarted.IsZero() {
		t.Fatal("first fake has no startedAt")
	}
	first.Close()

	secondStarted := firstStarted.Add(time.Second)
	second := New(t, Options{
		ConfigDir: dir,
		PID:       first.PID(),
		Name:      "second",
		SessionID: "second-session",
		StartedAt: secondStarted,
	})
	if second.RecordPath() != first.RecordPath() {
		t.Fatalf("second record path = %q, want %q", second.RecordPath(), first.RecordPath())
	}
	record := readRecord(t, second.RecordPath())
	if got := record["startedAt"]; got != float64(secondStarted.UnixMilli()) {
		t.Fatalf("startedAt = %v, want %d", got, secondStarted.UnixMilli())
	}
	if got := record["name"]; got != "second" {
		t.Fatalf("name = %v, want second", got)
	}
	if got := record["sessionId"]; got != "second-session" {
		t.Fatalf("sessionId = %v, want second-session", got)
	}
	if got := second.StartedAt(); !got.Equal(secondStarted) {
		t.Fatalf("StartedAt() = %v, want %v", got, secondStarted)
	}
}

// TestAppendTranscript checks that AppendTranscript creates the transcript path, appends rather than overwrites and sets the modification time.
func TestAppendTranscript(t *testing.T) {
	dir := t.TempDir()
	f := New(t, Options{ConfigDir: dir, PID: 8150, NoBind: true})

	firstMod := time.Unix(1700000001, 0)
	f.AppendTranscript("project", "session-a", []byte("line-1\n"), firstMod)
	path := filepath.Join(dir, "projects", "project", "session-a.jsonl")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading transcript %s: %v", path, err)
	}
	if string(data) != "line-1\n" {
		t.Fatalf("transcript content = %q, want line-1\\n", data)
	}
	if got := mustModTime(t, path); !got.Equal(firstMod) {
		t.Fatalf("transcript modification time = %v, want %v", got, firstMod)
	}

	secondMod := time.Unix(1700000002, 0)
	f.AppendTranscript("project", "session-a", []byte("line-2\n"), secondMod)
	data, err = os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading appended transcript %s: %v", path, err)
	}
	if string(data) != "line-1\nline-2\n" {
		t.Fatalf("appended transcript content = %q, want line-1\\nline-2\\n", data)
	}
	if got := mustModTime(t, path); !got.Equal(secondMod) {
		t.Fatalf("transcript modification time after append = %v, want %v", got, secondMod)
	}
}

// TestAppendContinuedIn checks that AppendContinuedIn writes the exact continued-in line shape and appends it through the transcript.
func TestAppendContinuedIn(t *testing.T) {
	dir := t.TempDir()
	f := New(t, Options{ConfigDir: dir, PID: 8160, NoBind: true})

	mod := time.Unix(1700000003, 0)
	f.AppendContinuedIn("project", "original", "background", mod)
	path := filepath.Join(dir, "projects", "project", "original.jsonl")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading transcript %s: %v", path, err)
	}
	want := "{\"type\":\"continued-in\",\"sessionId\":\"original\",\"continuedInSessionId\":\"background\"}\n"
	if string(data) != want {
		t.Fatalf("continued-in transcript = %q, want %q", data, want)
	}
	if got := mustModTime(t, path); !got.Equal(mod) {
		t.Fatalf("continued-in transcript modification time = %v, want %v", got, mod)
	}

	f.AppendTranscript("other", "orig2", []byte("earlier\n"), time.Unix(1700000004, 0))
	nextMod := time.Unix(1700000005, 0)
	f.AppendContinuedIn("other", "orig2", "new", nextMod)
	path2 := filepath.Join(dir, "projects", "other", "orig2.jsonl")
	data, err = os.ReadFile(path2)
	if err != nil {
		t.Fatalf("reading transcript %s: %v", path2, err)
	}
	want2 := "earlier\n" + "{\"type\":\"continued-in\",\"sessionId\":\"orig2\",\"continuedInSessionId\":\"new\"}\n"
	if string(data) != want2 {
		t.Fatalf("appended continued-in transcript = %q, want %q", data, want2)
	}
	if got := mustModTime(t, path2); !got.Equal(nextMod) {
		t.Fatalf("appended transcript modification time = %v, want %v", got, nextMod)
	}
}

// TestCloseAfterReadRecordsFrame checks that a frame preceded by an
// authentication line is recorded with every decoded field.
func TestCloseAfterReadRecordsFrame(t *testing.T) {
	f := New(t, Options{PID: 6500, Name: "api-worker"})
	conn := dialFake(t, f)
	authLine := `{"type":"auth","token":"0123456789abcdef0123456789abcdef"}`
	message := userFrameLine(t, "msg-1", "api-worker", "hello")

	writeAll(t, conn, authLine+"\n"+message+"\n")
	closeWrite(t, conn)

	frame, ok := f.WaitFrame(eventTimeout)
	if !ok {
		t.Fatal("no frame received")
	}
	if !frame.Auth {
		t.Error("Auth = false, want true")
	}
	if string(frame.AuthRaw) != authLine {
		t.Errorf("AuthRaw = %q, want %q", frame.AuthRaw, authLine)
	}
	if frame.MsgID != "msg-1" {
		t.Errorf("MsgID = %q, want msg-1", frame.MsgID)
	}
	if frame.Type != "user" {
		t.Errorf("Type = %q, want user", frame.Type)
	}
	if frame.Priority != "next" {
		t.Errorf("Priority = %q, want next", frame.Priority)
	}
	if frame.FromName != "api-worker" {
		t.Errorf("FromName = %q, want api-worker", frame.FromName)
	}
	if frame.From != "" {
		t.Errorf("From = %q, want empty", frame.From)
	}
	if frame.SessionID != "" {
		t.Errorf("SessionID = %q, want empty", frame.SessionID)
	}
	if !strings.Contains(frame.Content, "<cross-session-message") {
		t.Errorf("Content = %q, want the attribution envelope", frame.Content)
	}
	if bytes.HasSuffix(frame.Raw, []byte("\n")) {
		t.Errorf("Raw = %q, want the trailing newline removed", frame.Raw)
	}
	if !json.Valid(frame.Raw) {
		t.Errorf("Raw = %q, want valid JSON", frame.Raw)
	}
	if got := frame.Fields["msgV"]; got != float64(1) {
		t.Errorf("Fields[msgV] = %v, want 1", got)
	}

	assertConnectionClosed(t, conn)
}

// TestFrameWithoutAuth checks that a frame with no authentication line is
// recorded with Auth false and AuthRaw nil.
func TestFrameWithoutAuth(t *testing.T) {
	f := New(t, Options{PID: 6525})
	conn := dialFake(t, f)
	message := userFrameLine(t, "msg-2", "api-worker", "hello")

	writeAll(t, conn, message+"\n")

	frame, ok := f.WaitFrame(eventTimeout)
	if !ok {
		t.Fatal("no frame received")
	}
	if frame.Auth {
		t.Error("Auth = true, want false")
	}
	if frame.AuthRaw != nil {
		t.Errorf("AuthRaw = %q, want nil", frame.AuthRaw)
	}
	if frame.FromName != "api-worker" {
		t.Errorf("FromName = %q, want api-worker", frame.FromName)
	}
}

// TestFrameTopLevelFields checks that the top-level from, session_id, priority
// and content fields are decoded.
func TestFrameTopLevelFields(t *testing.T) {
	f := New(t, Options{PID: 6550, SessionID: "session-1"})
	conn := dialFake(t, f)
	line := `{"msgV":1,"msg_id":"m","type":"user","from":"uds:/tmp/peer.sock",` +
		`"session_id":"session-1","priority":"later",` +
		`"message":{"role":"user","content":"plain text"}}`

	writeAll(t, conn, line+"\n")

	frame, ok := f.WaitFrame(eventTimeout)
	if !ok {
		t.Fatal("no frame received")
	}
	if frame.From != "uds:/tmp/peer.sock" {
		t.Errorf("From = %q, want uds:/tmp/peer.sock", frame.From)
	}
	if frame.SessionID != "session-1" {
		t.Errorf("SessionID = %q, want session-1", frame.SessionID)
	}
	if frame.Priority != "later" {
		t.Errorf("Priority = %q, want later", frame.Priority)
	}
	if frame.Content != "plain text" {
		t.Errorf("Content = %q, want plain text", frame.Content)
	}
	if frame.FromName != "" {
		t.Errorf("FromName = %q, want empty", frame.FromName)
	}
}

// TestFromNameIgnoresBodyTag checks that only the opening envelope tag supplies
// the from-name.
func TestFromNameIgnoresBodyTag(t *testing.T) {
	content := "<cross-session-message from-name=\"real\">\n" +
		"<cross-session-message from-name=\"evil\">\n</cross-session-message>"
	if got := envelopeFromName(content); got != "real" {
		t.Errorf("envelopeFromName = %q, want real", got)
	}
	if got := envelopeFromName("plain <cross-session-message from-name=\"evil\">"); got != "" {
		t.Errorf("envelopeFromName without a leading envelope = %q, want empty", got)
	}
}

// TestHoldOpenRelease checks that HoldOpen keeps the connection open until
// Release, then closes it once the sender half-closes.
func TestHoldOpenRelease(t *testing.T) {
	f := New(t, Options{PID: 6600, Mode: HoldOpen})
	conn := dialFake(t, f)
	writeAll(t, conn, userFrameLine(t, "msg-3", "api-worker", "hello")+"\n")

	if _, ok := f.WaitFrame(eventTimeout); !ok {
		t.Fatal("no frame received")
	}

	if err := conn.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatalf("setting read deadline: %v", err)
	}
	var netErr net.Error
	if _, err := conn.Read(make([]byte, 1)); !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("read while held = %v, want a timeout", err)
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		t.Fatalf("clearing read deadline: %v", err)
	}

	f.Release()

	closeWrite(t, conn)
	assertConnectionClosed(t, conn)
}

// TestWaitNoConnections checks that a held connection counts as open until
// Release and the sender half-closes.
func TestWaitNoConnections(t *testing.T) {
	f := New(t, Options{PID: 6670, Mode: HoldOpen})
	conn := dialFake(t, f)
	writeAll(t, conn, userFrameLine(t, "msg-5", "api-worker", "hello")+"\n")

	if _, ok := f.WaitFrame(eventTimeout); !ok {
		t.Fatal("no frame received")
	}
	if f.WaitNoConnections(20 * time.Millisecond) {
		t.Fatal("WaitNoConnections reported no connections while one is held")
	}

	f.Release()
	closeWrite(t, conn)
	if !f.WaitNoConnections(eventTimeout) {
		t.Fatal("WaitNoConnections did not report the released connection closing")
	}
}

// TestCloseReleasesHeldConnection checks that Close releases a connection held
// by HoldOpen.
func TestCloseReleasesHeldConnection(t *testing.T) {
	f := New(t, Options{PID: 6650, Mode: HoldOpen})
	conn := dialFake(t, f)
	writeAll(t, conn, userFrameLine(t, "msg-4", "api-worker", "hello")+"\n")

	if _, ok := f.WaitFrame(eventTimeout); !ok {
		t.Fatal("no frame received")
	}

	f.Close()

	assertConnectionClosed(t, conn)
}

// TestCloseImmediately checks that a connection closed without reading records
// no frame.
func TestCloseImmediately(t *testing.T) {
	f := New(t, Options{PID: 6700, Mode: CloseImmediately})
	conn := dialFake(t, f)
	// The fake may close before the write lands, so the write error is not
	// asserted.
	_, _ = io.WriteString(conn, userFrameLine(t, "msg-5", "api-worker", "hello")+"\n")

	if _, ok := f.WaitFrame(waitTimeout); ok {
		t.Fatal("CloseImmediately recorded a frame")
	}
	if got := len(f.Frames()); got != 0 {
		t.Fatalf("recorded %d frames, want 0", got)
	}
}

// TestSetMode checks that switching to CloseImmediately applies to later
// connections.
func TestSetMode(t *testing.T) {
	f := New(t, Options{PID: 6750})
	f.SetMode(CloseImmediately)

	conn := dialFake(t, f)
	_, _ = io.WriteString(conn, userFrameLine(t, "msg-6", "api-worker", "hello")+"\n")

	if _, ok := f.WaitFrame(waitTimeout); ok {
		t.Fatal("CloseImmediately set with SetMode recorded a frame")
	}
}

// TestNoBindWithPath checks that NoBind reports the given socket path in the
// record without binding it.
func TestNoBindWithPath(t *testing.T) {
	missing := socktest.Path(t, "missing.sock")
	f := New(t, Options{PID: 6800, NoBind: true, SocketPath: missing})

	if got := f.SocketPath(); got != missing {
		t.Errorf("SocketPath = %q, want %q", got, missing)
	}
	if got := readRecord(t, f.RecordPath())["messagingSocketPath"]; got != missing {
		t.Errorf("messagingSocketPath = %v, want %q", got, missing)
	}
	if _, err := net.Dial("unix", missing); err == nil {
		t.Fatal("dialing an unbound path succeeded")
	}
}

// TestNoBindEmptyPath checks that NoBind without a path leaves the socket path
// empty in the record.
func TestNoBindEmptyPath(t *testing.T) {
	f := New(t, Options{PID: 6900, NoBind: true})

	if got := f.SocketPath(); got != "" {
		t.Errorf("SocketPath = %q, want empty", got)
	}
	if got := readRecord(t, f.RecordPath())["messagingSocketPath"]; got != "" {
		t.Errorf("messagingSocketPath = %v, want empty", got)
	}
}

// TestSocketRefusesConnections checks that a record naming a regular file is
// written but the file refuses connections.
func TestSocketRefusesConnections(t *testing.T) {
	path := filepath.Join(socktest.Dir(t), "regular-file")
	if err := os.WriteFile(path, []byte("not a socket"), 0o600); err != nil {
		t.Fatalf("writing regular file: %v", err)
	}
	f := New(t, Options{PID: 6950, NoBind: true, SocketPath: path})

	if got := readRecord(t, f.RecordPath())["messagingSocketPath"]; got != path {
		t.Errorf("messagingSocketPath = %v, want %q", got, path)
	}
	_, err := net.Dial("unix", path)
	if err == nil {
		t.Fatal("dialing a regular file succeeded")
	}
	// Linux refuses with ECONNREFUSED and macOS with ENOTSOCK, so both are accepted.
	if !errors.Is(err, syscall.ECONNREFUSED) && !errors.Is(err, syscall.ENOTSOCK) && !strings.Contains(err.Error(), "not a socket") {
		t.Fatalf("dialing a regular file: %v, want ECONNREFUSED, ENOTSOCK, or a not-a-socket error", err)
	}
}

// TestBusyDelay checks that BusyDelay postpones the frame until the delay
// elapses.
func TestBusyDelay(t *testing.T) {
	f := New(t, Options{PID: 7100, BusyDelay: 100 * time.Millisecond})
	f.SetBusyDelay(100 * time.Millisecond)

	conn := dialFake(t, f)
	writeAll(t, conn, userFrameLine(t, "msg-7", "api-worker", "hello")+"\n")

	if _, ok := f.WaitFrame(40 * time.Millisecond); ok {
		t.Fatal("frame arrived before the busy delay elapsed")
	}
	if _, ok := f.WaitFrame(eventTimeout); !ok {
		t.Fatal("frame did not arrive after the busy delay")
	}
}

// TestTwoFakesSameConfigDir checks that two fakes can share a configuration
// directory with separate records.
func TestTwoFakesSameConfigDir(t *testing.T) {
	dir := t.TempDir()
	first := New(t, Options{ConfigDir: dir, PID: 7201, Name: "first"})
	second := New(t, Options{ConfigDir: dir, PID: 7202, Name: "second"})

	for _, fake := range []*Fake{first, second} {
		if _, err := os.Stat(fake.RecordPath()); err != nil {
			t.Fatalf("record %s: %v", fake.RecordPath(), err)
		}
	}
	if got := readRecord(t, first.RecordPath())["name"]; got != "first" {
		t.Errorf("first record name = %v, want first", got)
	}
	if got := readRecord(t, second.RecordPath())["name"]; got != "second" {
		t.Errorf("second record name = %v, want second", got)
	}
}

// TestWaitFrameTimeout checks that WaitFrame reports false when no frame
// arrives.
func TestWaitFrameTimeout(t *testing.T) {
	f := New(t, Options{PID: 7300})

	if _, ok := f.WaitFrame(20 * time.Millisecond); ok {
		t.Fatal("WaitFrame returned a frame with no connection")
	}
	if got := len(f.Frames()); got != 0 {
		t.Fatalf("recorded %d frames, want 0", got)
	}
}

// TestCloseIdempotent checks that calling Close twice removes the socket and
// the temporary directory.
func TestCloseIdempotent(t *testing.T) {
	f := New(t, Options{PID: 7400})
	path := f.SocketPath()
	tempDir := filepath.Dir(filepath.Dir(path))

	f.Close()
	f.Close()

	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("socket still present after Close: %v", err)
	}
	if _, err := os.Stat(tempDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temporary socket directory still present after Close: %v", err)
	}
	if _, ok := f.WaitFrame(10 * time.Millisecond); ok {
		t.Fatal("WaitFrame returned a frame after Close")
	}
}

// TestExtraOverridesFields checks that an Extra field replaces the standard
// record field of the same name.
func TestExtraOverridesFields(t *testing.T) {
	f := New(t, Options{
		PID:   7600,
		Name:  "base",
		Extra: map[string]any{"name": "override", "custom": 42},
	})

	record := readRecord(t, f.RecordPath())
	if got := record["name"]; got != "override" {
		t.Errorf("name = %v, want override", got)
	}
	if got := record["custom"]; got != float64(42) {
		t.Errorf("custom = %v, want 42", got)
	}
}

// TestFrameLineTooLong checks that an oversized frame line is not recorded.
func TestFrameLineTooLong(t *testing.T) {
	f := New(t, Options{PID: 7500})
	conn := dialFake(t, f)
	// The write deadline only guards against a hang; a real timeout fails the
	// test rather than passing it.
	if err := conn.SetWriteDeadline(time.Now().Add(eventTimeout)); err != nil {
		t.Fatalf("setting write deadline: %v", err)
	}

	line := bytes.Repeat([]byte("a"), maxFrameLineBytes+2)
	_, err := conn.Write(line)
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatal("writing the oversized line timed out before it finished")
	}
	if err != nil {
		// Closing the connection once the oversized line is seen can make the
		// write fail; either outcome must leave no frame.
		t.Logf("writing oversized line returned %v", err)
	}
	if _, ok := f.WaitFrame(waitTimeout); ok {
		t.Fatal("an oversized frame was recorded")
	}
	if got := len(f.Frames()); got != 0 {
		t.Fatalf("recorded %d frames, want 0", got)
	}
}

func readRecord(t *testing.T, path string) map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading record %s: %v", path, err)
	}
	var record map[string]any
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatalf("decoding record %s: %v", path, err)
	}
	return record
}

func mustModTime(t *testing.T, path string) time.Time {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return info.ModTime()
}

type fakeConn struct {
	net.Conn
	fake       *Fake
	priorClose int
}

func dialFake(t *testing.T, f *Fake) *fakeConn {
	t.Helper()
	// The count is sampled before dialing, so any later advance belongs to this
	// connection; tests using dialFake keep one connection per fake in flight.
	prior := f.closedConnCount()
	raw, err := net.Dial("unix", f.SocketPath())
	if err != nil {
		t.Fatalf("dialing %s: %v", f.SocketPath(), err)
	}
	conn := &fakeConn{Conn: raw, fake: f, priorClose: prior}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func writeAll(t *testing.T, conn net.Conn, data string) {
	t.Helper()
	if _, err := io.WriteString(conn, data); err != nil {
		t.Fatalf("writing to the fake socket: %v", err)
	}
}

func closeWrite(t *testing.T, conn net.Conn) {
	t.Helper()
	if fc, ok := conn.(*fakeConn); ok {
		conn = fc.Conn
	}
	unixConn, ok := conn.(*net.UnixConn)
	if !ok {
		t.Fatalf("connection type = %T, want *net.UnixConn", conn)
	}
	if err := unixConn.CloseWrite(); err != nil {
		t.Fatalf("half-closing the connection: %v", err)
	}
}

func userFrameLine(t *testing.T, msgID, fromName, body string) string {
	t.Helper()
	content := body
	if fromName != "" {
		escaped := strings.ReplaceAll(body, "</cross-session-message", `<\/cross-session-message`)
		content = fmt.Sprintf("<cross-session-message from-name=%q>\n%s\n</cross-session-message>", fromName, escaped)
	}
	frame := map[string]any{
		"msgV":     1,
		"msg_id":   msgID,
		"type":     "user",
		"message":  map[string]any{"role": "user", "content": content},
		"priority": "next",
	}
	data, err := json.Marshal(frame)
	if err != nil {
		t.Fatalf("encoding frame: %v", err)
	}
	return string(data)
}

func frameLineWithSessionID(t *testing.T, msgID, fromName, body, sessionID string) string {
	t.Helper()
	line := userFrameLine(t, msgID, fromName, body)
	if sessionID == "" {
		return line
	}
	var fields map[string]any
	if err := json.Unmarshal([]byte(line), &fields); err != nil {
		t.Fatalf("decoding frame: %v", err)
	}
	fields["session_id"] = sessionID
	data, err := json.Marshal(fields)
	if err != nil {
		t.Fatalf("encoding frame: %v", err)
	}
	return string(data)
}

// The fake records a frame before closing the connection, so once sendFrameLine
// returns any recorded frame is already visible to Frames and WaitFrame.
func sendFrameLine(t *testing.T, f *Fake, line string) {
	t.Helper()
	conn := dialFake(t, f)
	writeAll(t, conn, line+"\n")
	closeWrite(t, conn)
	assertConnectionClosed(t, conn)
}

func assertConnectionClosed(t *testing.T, conn *fakeConn) {
	t.Helper()
	if !conn.fake.waitClosedSince(conn.priorClose, eventTimeout) {
		t.Fatal("the fake did not close the connection")
	}
	if err := conn.SetReadDeadline(time.Now().Add(eventTimeout)); err != nil {
		t.Fatalf("setting read deadline: %v", err)
	}
	if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("reading after the frame = %v, want EOF", err)
	}
}

// TestFrameWithMismatchedSessionIDIsDropped checks that a frame with a
// mismatched session_id is neither recorded nor returned by WaitFrame.
func TestFrameWithMismatchedSessionIDIsDropped(t *testing.T) {
	f := New(t, Options{PID: 8002, SessionID: "current-session"})

	conn := dialFake(t, f)
	writeAll(t, conn, frameLineWithSessionID(t, "dropped", "sender", "hello", "other-session")+"\n")
	closeWrite(t, conn)
	assertConnectionClosed(t, conn)

	if got := len(f.Frames()); got != 0 {
		t.Fatalf("recorded %d frames, want 0", got)
	}
	if frame, ok := f.WaitFrame(20 * time.Millisecond); ok {
		t.Fatalf("dropped frame surfaced from WaitFrame: %+v", frame)
	}
}

// TestWaitFrameReturnsFramesInOrder checks that repeated WaitFrame calls walk
// the recorded frames in order.
func TestWaitFrameReturnsFramesInOrder(t *testing.T) {
	f := New(t, Options{PID: 8030})

	sendFrameLine(t, f, userFrameLine(t, "first", "sender", "one"))
	sendFrameLine(t, f, userFrameLine(t, "second", "sender", "two"))

	first, ok := f.WaitFrame(eventTimeout)
	if !ok {
		t.Fatal("first frame not received")
	}
	if first.MsgID != "first" {
		t.Fatalf("first frame msg id = %q, want first", first.MsgID)
	}
	second, ok := f.WaitFrame(eventTimeout)
	if !ok {
		t.Fatal("second frame not received")
	}
	if second.MsgID != "second" {
		t.Fatalf("second frame msg id = %q, want second", second.MsgID)
	}
	if frame, ok := f.WaitFrame(20 * time.Millisecond); ok {
		t.Fatalf("WaitFrame returned an extra frame: %+v", frame)
	}
}

// TestWaitFrameN checks that WaitFrameN waits for a specific frame and that a
// later WaitFrame continues after the highest frame already observed.
func TestWaitFrameN(t *testing.T) {
	f := New(t, Options{PID: 8040})

	sendFrameLine(t, f, userFrameLine(t, "first", "sender", "one"))
	sendFrameLine(t, f, userFrameLine(t, "second", "sender", "two"))
	sendFrameLine(t, f, userFrameLine(t, "third", "sender", "three"))

	second, ok := f.WaitFrameN(2, eventTimeout)
	if !ok {
		t.Fatal("second frame not received")
	}
	if second.MsgID != "second" {
		t.Fatalf("WaitFrameN(2) msg id = %q, want second", second.MsgID)
	}

	third, ok := f.WaitFrame(eventTimeout)
	if !ok {
		t.Fatal("third frame not received")
	}
	if third.MsgID != "third" {
		t.Fatalf("WaitFrame after WaitFrameN(2) msg id = %q, want third", third.MsgID)
	}

	first, ok := f.WaitFrameN(1, eventTimeout)
	if !ok {
		t.Fatal("first frame not received")
	}
	if first.MsgID != "first" {
		t.Fatalf("WaitFrameN(1) msg id = %q, want first", first.MsgID)
	}
}
