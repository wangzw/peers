package inbox

import (
	"errors"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestREQAgentMessaging001_LookupFindsRecord checks that Lookup returns the record's fields and takes the pid from the file name, not the content.
func TestREQAgentMessaging001_LookupFindsRecord(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "inbox.sock")
	aWriteRecord(t, dir, 5001, map[string]any{
		"pid":                 9999, // ignored: the file name is authoritative
		"name":                "api-worker",
		"status":              "busy",
		"messagingSocketPath": socket,
	})

	s, err := Lookup(dir, socket)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if s.PID != 5001 {
		t.Fatalf("PID = %d, want 5001 from the file name", s.PID)
	}
	if s.Name != "api-worker" || s.Status != "busy" || s.SocketPath != socket {
		t.Fatalf("record fields not returned verbatim: %+v", s)
	}
	if s.ConfigDir != dir {
		t.Fatalf("ConfigDir = %q, want %q", s.ConfigDir, dir)
	}
}

// TestREQAgentMessaging005_RereadPicksUpRename checks that Reread returns a renamed record and leaves other fields intact.
func TestREQAgentMessaging005_RereadPicksUpRename(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "inbox.sock")
	aWriteRecord(t, dir, 5002, map[string]any{
		"name":                "api-worker",
		"messagingSocketPath": socket,
	})
	before, err := Lookup(dir, socket)
	if err != nil {
		t.Fatalf("Lookup before rename: %v", err)
	}

	aWriteRecord(t, dir, 5002, map[string]any{
		"name":                "api-v2",
		"messagingSocketPath": socket,
	})
	after, err := Reread(before)
	if err != nil {
		t.Fatalf("Reread after rename: %v", err)
	}
	if after.Name != "api-v2" {
		t.Fatalf("Reread Name = %q, want api-v2", after.Name)
	}
	if after.PID != 5002 || after.SocketPath != socket || after.ConfigDir != dir {
		t.Fatalf("Reread changed unrelated fields: %+v", after)
	}
}

// TestREQAgentMessaging010_StatusVerbatim checks that Lookup and Reread return the status verbatim, including unrecognized and empty values.
func TestREQAgentMessaging010_StatusVerbatim(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name   string
		status string
	}{
		{"idle", "idle"},
		{"busy", "busy"},
		{"waiting", "waiting"},
		{"shell", "shell"},
		{"unrecognized", "paused"},
		{"missing", ""},
	}
	for i, tc := range cases {
		pid := 5100 + i
		socket := filepath.Join(dir, "status-"+strconv.Itoa(i)+".sock")
		if tc.status == "" {
			aWriteRaw(t, dir, pid, []byte(`{"name":"`+tc.name+`","messagingSocketPath":`+strconv.Quote(socket)+`}`))
		} else {
			aWriteRecord(t, dir, pid, map[string]any{
				"name":                tc.name,
				"status":              tc.status,
				"messagingSocketPath": socket,
			})
		}
		s, err := Lookup(dir, socket)
		if err != nil {
			t.Fatalf("Lookup %s: %v", tc.name, err)
		}
		if s.Status != tc.status {
			t.Fatalf("Lookup Status = %q, want %q", s.Status, tc.status)
		}
		again, err := Reread(s)
		if err != nil {
			t.Fatalf("Reread %s: %v", tc.name, err)
		}
		if again.Status != tc.status {
			t.Fatalf("Reread Status = %q, want %q", again.Status, tc.status)
		}
	}
}

// TestREQAgentMessaging033_RereadAfterSessionIDChange checks that a session id change leaves the agent identity unchanged.
func TestREQAgentMessaging033_RereadAfterSessionIDChange(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "inbox.sock")
	aWriteRecord(t, dir, 5201, map[string]any{
		"name":                "api-worker",
		"status":              "idle",
		"messagingSocketPath": socket,
		"sessionId":           "11111111-1111-4111-8111-111111111111",
	})
	before, err := Lookup(dir, socket)
	if err != nil {
		t.Fatalf("Lookup before session id change: %v", err)
	}

	aWriteRecord(t, dir, 5201, map[string]any{
		"name":                "api-worker",
		"status":              "idle",
		"messagingSocketPath": socket,
		"sessionId":           "22222222-2222-4222-8222-222222222222",
	})
	after, err := Reread(before)
	if err != nil {
		t.Fatalf("Reread after session id change: %v", err)
	}
	if after.Name != "api-worker" || after.PID != 5201 || after.SocketPath != socket || after.ConfigDir != dir {
		t.Fatalf("session id change altered the Agent identity: %+v", after)
	}
	again, err := Lookup(dir, socket)
	if err != nil {
		t.Fatalf("Lookup after session id change: %v", err)
	}
	if again.Name != "api-worker" || again.PID != 5201 {
		t.Fatalf("Lookup changed across a session id change: %+v", again)
	}
}

// TestREQAgentMessaging036_HeadlessRecord checks that headless and IDE records are read regardless of kind and entrypoint.
func TestREQAgentMessaging036_HeadlessRecord(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		pid        int
		name       string
		kind       string
		entrypoint string
	}{
		{5301, "headless-agent", "headless", "cli"},
		{5302, "ide-agent", "interactive", "vscode"},
	}
	for _, tc := range cases {
		socket := filepath.Join(dir, tc.name+".sock")
		aWriteRecord(t, dir, tc.pid, map[string]any{
			"name":                tc.name,
			"kind":                tc.kind,
			"entrypoint":          tc.entrypoint,
			"messagingSocketPath": socket,
		})
		s, err := Lookup(dir, socket)
		if err != nil {
			t.Fatalf("Lookup %s: %v", tc.name, err)
		}
		if s.Name != tc.name || s.PID != tc.pid {
			t.Fatalf("record filtered by kind or entrypoint: %+v", s)
		}
		if _, err := Reread(s); err != nil {
			t.Fatalf("Reread %s: %v", tc.name, err)
		}
	}
}

// TestLookup_NewestMtimeWins checks that the newest modification time wins and equal times favour the larger pid.
func TestLookup_NewestMtimeWins(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "shared.sock")
	olderPID := aWriteRecord(t, dir, 5401, map[string]any{
		"name":                "older",
		"messagingSocketPath": socket,
	})
	newerPID := aWriteRecord(t, dir, 5402, map[string]any{
		"name":                "newer",
		"messagingSocketPath": socket,
	})
	aSetModTime(t, newerPID, time.Unix(1000, 0))
	aSetModTime(t, olderPID, time.Unix(2000, 0))

	s, err := Lookup(dir, socket)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if s.PID != 5401 || s.Name != "older" {
		t.Fatalf("newest modification time did not win: %+v", s)
	}

	aSetModTime(t, olderPID, time.Unix(2000, 0))
	aSetModTime(t, newerPID, time.Unix(2000, 0))
	s, err = Lookup(dir, socket)
	if err != nil {
		t.Fatalf("Lookup with equal modification times: %v", err)
	}
	if s.PID != 5402 {
		t.Fatalf("equal modification times chose PID %d, want the larger 5402", s.PID)
	}
}

// TestLookup_SkipsPartialAndBadFiles checks that Lookup skips half-written, empty, non-canonical, symlinked, oversized and directory records.
func TestLookup_SkipsPartialAndBadFiles(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "inbox.sock")
	good := aWriteRecord(t, dir, 5501, map[string]any{
		"name":                "good",
		"messagingSocketPath": socket,
	})
	sessions := aSessionsDir(dir)

	aWriteRaw(t, dir, 5502, []byte(`{"pid":5502,`))
	aWriteRaw(t, dir, 5503, []byte{})
	aWriteFile(t, filepath.Join(sessions, "notes.txt"), []byte("unrelated"))
	aWriteFile(t, filepath.Join(sessions, "007.json"), []byte(
		`{"name":"noncanonical","messagingSocketPath":`+strconv.Quote(socket)+`}`))
	if err := os.Symlink(good, filepath.Join(sessions, "5504.json")); err != nil {
		t.Fatalf("creating symlink record: %v", err)
	}
	aWriteFile(t, filepath.Join(sessions, "5505.json"), []byte(strings.Repeat("x", maxRecordSize+1)))
	if err := os.Mkdir(filepath.Join(sessions, "5506.json"), 0o700); err != nil {
		t.Fatalf("creating directory record: %v", err)
	}

	s, err := Lookup(dir, socket)
	if err != nil {
		t.Fatalf("Lookup alongside bad records: %v", err)
	}
	if s.PID != 5501 || s.Name != "good" {
		t.Fatalf("Lookup returned a bad record: %+v", s)
	}
}

// aCreateFIFO creates a FIFO record file: opening it would block until a writer appears, so Lookup and Reread must not open it.
func aCreateFIFO(t *testing.T, path string) {
	t.Helper()
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatalf("creating FIFO %s: %v", path, err)
	}
}

func aCreateSocketFile(t *testing.T, path string) {
	t.Helper()
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatalf("creating Unix socket file %s: %v", path, err)
	}
	ln.SetUnlinkOnClose(false)
	if err := ln.Close(); err != nil {
		t.Fatalf("closing Unix socket %s: %v", path, err)
	}
}

// TestLookup_SkipsFIFOAndSocketFiles checks that Lookup skips FIFO and socket records without blocking.
func TestLookup_SkipsFIFOAndSocketFiles(t *testing.T) {
	// The socket record needs a path inside macOS's ~104-byte Unix socket limit.
	dir := bShortTempDir(t)
	socket := filepath.Join(dir, "inbox.sock")
	aWriteRecord(t, dir, 5507, map[string]any{
		"name":                "good",
		"messagingSocketPath": socket,
	})
	sessions := aSessionsDir(dir)
	aCreateFIFO(t, filepath.Join(sessions, "5508.json"))
	aCreateSocketFile(t, filepath.Join(sessions, "5509.json"))

	type lookupResult struct {
		s   Session
		err error
	}
	done := make(chan lookupResult, 1)
	go func() {
		s, err := Lookup(dir, socket)
		done <- lookupResult{s: s, err: err}
	}()
	select {
	case got := <-done:
		if got.err != nil {
			t.Fatalf("Lookup alongside a FIFO and a socket record: %v", got.err)
		}
		if got.s.PID != 5507 || got.s.Name != "good" {
			t.Fatalf("Lookup returned a non-regular record: %+v", got.s)
		}
	case <-time.After(aWaitTimeout):
		t.Fatal("Lookup blocked on a non-regular record")
	}
}

// TestReread_NonRegularAndOversizedRecordsAreNoRecord checks that Reread reports ErrNoRecord for symlink, FIFO, socket, directory and oversized records.
func TestReread_NonRegularAndOversizedRecordsAreNoRecord(t *testing.T) {
	cases := []struct {
		name  string
		pid   int
		build func(t *testing.T, configDir, path string)
	}{
		{"symlink", 5801, func(t *testing.T, configDir, path string) {
			target := aWriteRecord(t, configDir, 5890, map[string]any{"name": "target"})
			if err := os.Symlink(target, path); err != nil {
				t.Fatalf("creating symlink record: %v", err)
			}
		}},
		{"fifo", 5802, func(t *testing.T, configDir, path string) { aCreateFIFO(t, path) }},
		{"socket", 5803, func(t *testing.T, configDir, path string) { aCreateSocketFile(t, path) }},
		{"directory", 5804, func(t *testing.T, configDir, path string) {
			if err := os.Mkdir(path, 0o700); err != nil {
				t.Fatalf("creating directory record: %v", err)
			}
		}},
		{"oversized", 5805, func(t *testing.T, configDir, path string) {
			aWriteFile(t, path, []byte(strings.Repeat("x", maxRecordSize+1)))
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Keep the directory under /tmp so a Unix socket record fits macOS's
			// path limit.
			dir := bShortTempDir(t)
			if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
				t.Fatalf("creating sessions directory: %v", err)
			}
			tc.build(t, dir, filepath.Join(aSessionsDir(dir), strconv.Itoa(tc.pid)+".json"))

			type rereadResult struct {
				s   Session
				err error
			}
			done := make(chan rereadResult, 1)
			go func() {
				s, err := Reread(Session{ConfigDir: dir, PID: tc.pid})
				done <- rereadResult{s: s, err: err}
			}()
			select {
			case got := <-done:
				if !errors.Is(got.err, ErrNoRecord) {
					t.Fatalf("Reread of a %s record error = %v, want ErrNoRecord", tc.name, got.err)
				}
				if got.s != (Session{}) {
					t.Fatalf("Reread returned a non-zero Session with ErrNoRecord: %+v", got.s)
				}
			case <-time.After(aWaitTimeout):
				t.Fatalf("Reread blocked on a %s record", tc.name)
			}
		})
	}
}

// TestLookup_LenientFields checks that missing and mistyped fields are read as empty rather than making the record invalid.
func TestLookup_LenientFields(t *testing.T) {
	dir := t.TempDir()

	missingSocket := filepath.Join(dir, "missing.sock")
	aWriteRaw(t, dir, 5601, []byte(`{"messagingSocketPath":`+strconv.Quote(missingSocket)+`}`))
	s, err := Lookup(dir, missingSocket)
	if err != nil {
		t.Fatalf("Lookup a record with missing fields: %v", err)
	}
	if s.PID != 5601 || s.Name != "" || s.Status != "" || s.PeerProtocol != 0 {
		t.Fatalf("missing fields were not read as empty: %+v", s)
	}

	wrongSocket := filepath.Join(dir, "wrong.sock")
	aWriteRaw(t, dir, 5602, []byte(
		`{"name":42,"status":true,"messagingSocketPath":`+strconv.Quote(wrongSocket)+`,"extra":{"nested":[1,2]}}`))
	s, err = Lookup(dir, wrongSocket)
	if err != nil {
		t.Fatalf("Lookup a record with mistyped fields: %v", err)
	}
	if s.Name != "" || s.Status != "" || s.SocketPath != wrongSocket || s.PeerProtocol != 0 {
		t.Fatalf("mistyped fields were not read as empty: %+v", s)
	}
}

// TestLookup_SocketPathComparedVerbatim checks that the socket path is compared as a plain string without normalization.
func TestLookup_SocketPathComparedVerbatim(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "inbox.sock")
	aWriteRecord(t, dir, 5701, map[string]any{
		"name":                "agent",
		"messagingSocketPath": socket,
	})

	s, err := Lookup(dir, socket)
	if err != nil {
		t.Fatalf("Lookup with the exact socket path: %v", err)
	}
	if s.PID != 5701 {
		t.Fatalf("Lookup with the exact socket path returned %+v", s)
	}

	cwd, err := filepath.Abs(".")
	if err != nil {
		t.Fatalf("resolving working directory: %v", err)
	}
	relative, err := filepath.Rel(cwd, socket)
	if err != nil {
		t.Fatalf("making the socket path relative: %v", err)
	}
	for _, spelling := range []string{
		relative,
		socket + string(filepath.Separator),
		dir + string(filepath.Separator) + "." + string(filepath.Separator) + "inbox.sock",
	} {
		if _, err := Lookup(dir, spelling); !errors.Is(err, ErrNoRecord) {
			t.Fatalf("Lookup with socket path %q error = %v, want ErrNoRecord", spelling, err)
		}
	}
}

// TestReread_NoRecordAndPartial checks the ErrNoRecord and ErrPartial results and recovery when a record is removed, half-written or emptied.
func TestReread_NoRecordAndPartial(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "inbox.sock")
	path := aWriteRecord(t, dir, 5801, map[string]any{
		"name":                "agent",
		"messagingSocketPath": socket,
	})
	s, err := Lookup(dir, socket)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}

	if err := os.Remove(path); err != nil {
		t.Fatalf("removing record: %v", err)
	}
	removed, err := Reread(s)
	if !errors.Is(err, ErrNoRecord) {
		t.Fatalf("Reread of a removed record error = %v, want ErrNoRecord", err)
	}
	if removed != (Session{}) {
		t.Fatalf("Reread returned a non-zero Session with ErrNoRecord: %+v", removed)
	}

	aWriteRaw(t, dir, 5801, []byte(`{"pid":5801,`))
	partial, err := Reread(s)
	if !errors.Is(err, ErrPartial) {
		t.Fatalf("Reread of a half-written record error = %v, want ErrPartial", err)
	}
	if partial != (Session{}) {
		t.Fatalf("Reread returned a non-zero Session with ErrPartial: %+v", partial)
	}

	aWriteRaw(t, dir, 5801, []byte{})
	empty, err := Reread(s)
	if !errors.Is(err, ErrPartial) {
		t.Fatalf("Reread of an empty record error = %v, want ErrPartial", err)
	}
	if empty != (Session{}) {
		t.Fatalf("Reread returned a non-zero Session with ErrPartial: %+v", empty)
	}

	aWriteRecord(t, dir, 5801, map[string]any{
		"name":                "recovered",
		"messagingSocketPath": socket,
	})
	recovered, err := Reread(s)
	if err != nil {
		t.Fatalf("Reread of a recovered record: %v", err)
	}
	if recovered.Name != "recovered" {
		t.Fatalf("Reread Name = %q, want recovered", recovered.Name)
	}

	if _, err := Reread(Session{ConfigDir: dir, PID: 0}); !errors.Is(err, ErrNoRecord) {
		t.Fatalf("Reread of a non-positive PID error = %v, want ErrNoRecord", err)
	}
}

// TestSessionsPathIsRegularFile checks that Lookup and Reread report ErrNoRecord when the sessions path is a regular file.
func TestSessionsPathIsRegularFile(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(aSessionsDir(dir), []byte("not a directory"), 0o600); err != nil {
		t.Fatalf("writing a regular file at the sessions path: %v", err)
	}
	if _, err := Lookup(dir, "/tmp/inbox.sock"); !errors.Is(err, ErrNoRecord) {
		t.Fatalf("Lookup with a regular file at the sessions path error = %v, want ErrNoRecord", err)
	}
	if _, err := Reread(Session{ConfigDir: dir, PID: 6001}); !errors.Is(err, ErrNoRecord) {
		t.Fatalf("Reread with a regular file at the sessions path error = %v, want ErrNoRecord", err)
	}
}

// TestReread_DoesNotCompareSocketPath checks that Reread returns a rewritten record as it stands, including a changed, first-bound or unbound socket path.
func TestReread_DoesNotCompareSocketPath(t *testing.T) {
	dir := t.TempDir()
	aWriteRecord(t, dir, 5901, map[string]any{
		"name":                "old-session",
		"messagingSocketPath": "/tmp/old-inbox.sock",
	})
	old, err := Lookup(dir, "/tmp/old-inbox.sock")
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	aWriteRecord(t, dir, 5901, map[string]any{
		"name":                "new-session",
		"messagingSocketPath": "/tmp/new-inbox.sock",
	})
	reused, err := Reread(old)
	if err != nil {
		t.Fatalf("Reread after the socket path changed: %v", err)
	}
	if reused.Name != "new-session" || reused.SocketPath != "/tmp/new-inbox.sock" {
		t.Fatalf("Reread did not return the rewritten record verbatim: %+v", reused)
	}

	aWriteRecord(t, dir, 5902, map[string]any{
		"name":                "binding",
		"messagingSocketPath": "",
	})
	unbound := Session{ConfigDir: dir, PID: 5902}
	aWriteRecord(t, dir, 5902, map[string]any{
		"name":                "binding",
		"messagingSocketPath": "/tmp/bound-inbox.sock",
	})
	bound, err := Reread(unbound)
	if err != nil {
		t.Fatalf("Reread after the first bind: %v", err)
	}
	if bound.SocketPath != "/tmp/bound-inbox.sock" {
		t.Fatalf("first bind was not reported: %+v", bound)
	}

	aWriteRecord(t, dir, 5903, map[string]any{
		"name":                "unbinding",
		"messagingSocketPath": "/tmp/unbinding-inbox.sock",
	})
	wasBound, err := Lookup(dir, "/tmp/unbinding-inbox.sock")
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	aWriteRecord(t, dir, 5903, map[string]any{
		"name":                "unbinding",
		"messagingSocketPath": "",
	})
	nowUnbound, err := Reread(wasBound)
	if err != nil {
		t.Fatalf("Reread after unbinding: %v", err)
	}
	if nowUnbound.SocketPath != "" {
		t.Fatalf("unbinding was not reported: %+v", nowUnbound)
	}
}

// TestParseRecordPeerProtocol checks that only an integer between 1 and MaxInt32 yields a protocol version.
func TestParseRecordPeerProtocol(t *testing.T) {
	cases := []struct {
		name   string
		record string
		want   int
	}{
		{"one", `{"name":"n","messagingSocketPath":"/s.sock","peerProtocol":1}`, 1},
		{"two", `{"name":"n","messagingSocketPath":"/s.sock","peerProtocol":2}`, 2},
		{"missing", `{"name":"n","messagingSocketPath":"/s.sock"}`, 0},
		{"string", `{"name":"n","messagingSocketPath":"/s.sock","peerProtocol":"1"}`, 0},
		{"fraction", `{"name":"n","messagingSocketPath":"/s.sock","peerProtocol":1.5}`, 0},
		{"zero", `{"name":"n","messagingSocketPath":"/s.sock","peerProtocol":0}`, 0},
		{"negative", `{"name":"n","messagingSocketPath":"/s.sock","peerProtocol":-1}`, 0},
		{"max-int32", `{"name":"n","messagingSocketPath":"/s.sock","peerProtocol":2147483647}`, 2147483647},
		{"max-int32-plus-one", `{"name":"n","messagingSocketPath":"/s.sock","peerProtocol":2147483648}`, 0},
		{"too-large", `{"name":"n","messagingSocketPath":"/s.sock","peerProtocol":1e12}`, 0},
		{"null", `{"name":"n","messagingSocketPath":"/s.sock","peerProtocol":null}`, 0},
		{"object", `{"name":"n","messagingSocketPath":"/s.sock","peerProtocol":{}}`, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, err := parseRecord([]byte(tc.record), 1)
			if err != nil {
				t.Fatalf("parseRecord: %v", err)
			}
			if s.PeerProtocol != tc.want {
				t.Fatalf("PeerProtocol = %d, want %d", s.PeerProtocol, tc.want)
			}
			if s.Name != "n" || s.SocketPath != "/s.sock" {
				t.Fatalf("peerProtocol changed other fields: %+v", s)
			}
		})
	}
}

// TestLookup_RereadParked checks that Lookup and Reread report a record that gains and loses parkedJobId.
func TestLookup_RereadParked(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "inbox.sock")
	aWriteRecord(t, dir, 5004, map[string]any{
		"name":                "a",
		"messagingSocketPath": socket,
	})
	s, err := Lookup(dir, socket)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if s.Parked {
		t.Fatalf("Lookup Parked = true before parkedJobId was set: %+v", s)
	}

	aWriteRecord(t, dir, 5004, map[string]any{
		"name":                "a",
		"messagingSocketPath": socket,
		"parkedJobId":         "8705e2bf",
	})
	parked, err := Reread(s)
	if err != nil {
		t.Fatalf("Reread after gaining parkedJobId: %v", err)
	}
	if !parked.Parked {
		t.Fatalf("Reread Parked = false after parkedJobId was set: %+v", parked)
	}
	again, err := Lookup(dir, socket)
	if err != nil {
		t.Fatalf("Lookup of the parked record: %v", err)
	}
	if !again.Parked {
		t.Fatalf("Lookup Parked = false for a record with parkedJobId: %+v", again)
	}

	aWriteRecord(t, dir, 5004, map[string]any{
		"name":                "a",
		"messagingSocketPath": socket,
	})
	cleared, err := Reread(parked)
	if err != nil {
		t.Fatalf("Reread after losing parkedJobId: %v", err)
	}
	if cleared.Parked {
		t.Fatalf("Reread Parked = true after parkedJobId was removed: %+v", cleared)
	}
}

// TestLookup_ReturnsPeerProtocol checks that Lookup and Reread carry peerProtocol to the caller.
func TestLookup_ReturnsPeerProtocol(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "inbox.sock")
	aWriteRaw(t, dir, 5003, []byte(
		`{"name":"a","messagingSocketPath":`+strconv.Quote(socket)+`,"peerProtocol":1}`))
	s, err := Lookup(dir, socket)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if s.PeerProtocol != 1 {
		t.Fatalf("Lookup PeerProtocol = %d, want 1", s.PeerProtocol)
	}

	aWriteRaw(t, dir, 5003, []byte(
		`{"name":"a","messagingSocketPath":`+strconv.Quote(socket)+`,"peerProtocol":3}`))
	next, err := Reread(s)
	if err != nil {
		t.Fatalf("Reread: %v", err)
	}
	if next.PeerProtocol != 3 {
		t.Fatalf("Reread PeerProtocol = %d, want 3", next.PeerProtocol)
	}
}

// TestParseRecordParked checks that parkedJobId sets Parked only when it is a non-empty string.
func TestParseRecordParked(t *testing.T) {
	cases := []struct {
		name   string
		record string
		want   bool
	}{
		{"job-id", `{"name":"n","messagingSocketPath":"/s.sock","parkedJobId":"8705e2bf"}`, true},
		{"missing", `{"name":"n","messagingSocketPath":"/s.sock"}`, false},
		{"null", `{"name":"n","messagingSocketPath":"/s.sock","parkedJobId":null}`, false},
		{"empty", `{"name":"n","messagingSocketPath":"/s.sock","parkedJobId":""}`, false},
		{"number", `{"name":"n","messagingSocketPath":"/s.sock","parkedJobId":8705}`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, err := parseRecord([]byte(tc.record), 1)
			if err != nil {
				t.Fatalf("parseRecord: %v", err)
			}
			if s.Parked != tc.want {
				t.Fatalf("Parked = %v, want %v", s.Parked, tc.want)
			}
			if s.Name != "n" || s.SocketPath != "/s.sock" {
				t.Fatalf("parkedJobId changed other fields: %+v", s)
			}
		})
	}
}

// TestParseRecordName checks that only canonical positive-integer <pid>.json names are accepted.
func TestParseRecordName(t *testing.T) {
	cases := []struct {
		name string
		pid  int
		ok   bool
	}{
		{"1.json", 1, true},
		{"4201.json", 4201, true},
		{"007.json", 0, false},
		{"0.json", 0, false},
		{".json", 0, false},
		{"x.json", 0, false},
		{"123", 0, false},
		{"123.JSON", 0, false},
		{"123.json.bak", 0, false},
	}
	for _, tc := range cases {
		pid, ok := parseRecordName(tc.name)
		if ok != tc.ok || pid != tc.pid {
			t.Fatalf("parseRecordName(%q) = (%d, %v), want (%d, %v)", tc.name, pid, ok, tc.pid, tc.ok)
		}
	}
}

// TestLookup_DefaultConfigDir checks that an empty configuration directory resolves to the account's default and that Reread does the same.
func TestLookup_DefaultConfigDir(t *testing.T) {
	home := t.TempDir()
	other := t.TempDir()
	t.Setenv("HOME", home)
	// CLAUDE_CONFIG_DIR must not influence the default.
	t.Setenv("CLAUDE_CONFIG_DIR", other)

	defaultDir := filepath.Join(home, ".claude")
	aWriteRecord(t, defaultDir, 4201, map[string]any{
		"name":                "home-agent",
		"messagingSocketPath": "/tmp/home-inbox.sock",
	})
	aWriteRecord(t, other, 4202, map[string]any{
		"name":                "other-agent",
		"messagingSocketPath": "/tmp/home-inbox.sock",
	})

	s, err := Lookup("", "/tmp/home-inbox.sock")
	if err != nil {
		t.Fatalf("Lookup with the default configuration directory: %v", err)
	}
	if s.Name != "home-agent" || s.PID != 4201 {
		t.Fatalf("Lookup used the wrong configuration directory: %+v", s)
	}
	if s.ConfigDir != defaultDir {
		t.Fatalf("Session.ConfigDir = %q, want %q", s.ConfigDir, defaultDir)
	}

	reread, err := Reread(Session{PID: 4201})
	if err != nil {
		t.Fatalf("Reread with the default configuration directory: %v", err)
	}
	if reread.Name != "home-agent" || reread.ConfigDir != defaultDir {
		t.Fatalf("Reread resolved the wrong configuration directory: %+v", reread)
	}
}

// TestLookup_ConfigDirIsCleaned checks that a configuration directory is cleaned lexically and is not made absolute.
func TestLookup_ConfigDirIsCleaned(t *testing.T) {
	cwd, err := filepath.Abs(".")
	if err != nil {
		t.Fatalf("resolving working directory: %v", err)
	}
	dir := t.TempDir()
	aWriteRecord(t, dir, 4203, map[string]any{
		"name":                "relative-agent",
		"messagingSocketPath": "/tmp/relative-inbox.sock",
	})

	relative, err := filepath.Rel(cwd, dir)
	if err != nil {
		t.Fatalf("making the configuration directory relative: %v", err)
	}
	s, err := Lookup(relative, "/tmp/relative-inbox.sock")
	if err != nil {
		t.Fatalf("Lookup with a relative configuration directory: %v", err)
	}
	if want := filepath.Clean(relative); s.ConfigDir != want {
		t.Fatalf("Session.ConfigDir = %q, want the cleaned %q", s.ConfigDir, want)
	}
	if s.Name != "relative-agent" {
		t.Fatalf("Lookup returned the wrong record: %+v", s)
	}

	messy := dir + string(filepath.Separator) + "." + string(filepath.Separator)
	s, err = Lookup(messy, "/tmp/relative-inbox.sock")
	if err != nil {
		t.Fatalf("Lookup with an uncleaned configuration directory: %v", err)
	}
	if s.ConfigDir != dir {
		t.Fatalf("Session.ConfigDir = %q, want the cleaned %q", s.ConfigDir, dir)
	}
}

// TestLookup_NoRecord checks that Lookup reports ErrNoRecord when no usable record matches.
func TestLookup_NoRecord(t *testing.T) {
	t.Run("missing config directory", func(t *testing.T) {
		_, err := Lookup(filepath.Join(t.TempDir(), "absent"), "/tmp/none.sock")
		if !errors.Is(err, ErrNoRecord) {
			t.Fatalf("Lookup error = %v, want ErrNoRecord", err)
		}
	})

	t.Run("sessions is a regular file", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "sessions"), []byte("not a directory"), 0o600); err != nil {
			t.Fatalf("creating sessions file: %v", err)
		}
		_, err := Lookup(dir, "/tmp/none.sock")
		if !errors.Is(err, ErrNoRecord) {
			t.Fatalf("Lookup error = %v, want ErrNoRecord", err)
		}
	})

	t.Run("no matching socket", func(t *testing.T) {
		dir := t.TempDir()
		aWriteRecord(t, dir, 4204, map[string]any{"messagingSocketPath": "/tmp/some.sock"})
		_, err := Lookup(dir, "/tmp/another.sock")
		if !errors.Is(err, ErrNoRecord) {
			t.Fatalf("Lookup error = %v, want ErrNoRecord", err)
		}
	})

	t.Run("empty socket path", func(t *testing.T) {
		dir := t.TempDir()
		aWriteRecord(t, dir, 4205, map[string]any{"messagingSocketPath": "/tmp/some.sock"})
		_, err := Lookup(dir, "")
		if !errors.Is(err, ErrNoRecord) {
			t.Fatalf("Lookup error = %v, want ErrNoRecord", err)
		}
	})
}

// TestREQBrokerConfig020_LookupSocketPathForOwnerCheck checks that Lookup returns the record's socket path verbatim and the resolved configuration directory.
func TestREQBrokerConfig020_LookupSocketPathForOwnerCheck(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "inbox.sock")
	aWriteRecord(t, dir, 7101, map[string]any{
		"name":                "api-worker",
		"status":              "idle",
		"messagingSocketPath": socket,
	})

	s, err := Lookup(dir, socket)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if s.SocketPath != socket {
		t.Fatalf("SocketPath = %q, want the record's value %q", s.SocketPath, socket)
	}
	if s.ConfigDir != dir {
		t.Fatalf("ConfigDir = %q, want the resolved %q", s.ConfigDir, dir)
	}
}

// TestLookup_UnresolvableHome checks that an empty configuration directory is resolved against the account home and a missing home is reported.
func TestLookup_UnresolvableHome(t *testing.T) {
	t.Setenv("HOME", "")
	if _, err := Lookup("", "/tmp/inbox.sock"); err == nil ||
		!strings.Contains(err.Error(), "cannot resolve the home directory") {
		t.Fatalf("Lookup with an unresolvable home error = %v, want the home directory error", err)
	}

	t.Setenv("HOME", t.TempDir())
	if _, err := Lookup("", "/tmp/inbox.sock"); !errors.Is(err, ErrNoRecord) {
		t.Fatalf("Lookup with a resolvable home error = %v, want ErrNoRecord", err)
	}
}

// TestReread_UnresolvableHome checks that Reread reports a home directory error when HOME cannot be resolved and ErrNoRecord once it can.
func TestReread_UnresolvableHome(t *testing.T) {
	t.Setenv("HOME", "")
	if _, err := Reread(Session{PID: 4242}); err == nil ||
		!strings.Contains(err.Error(), "cannot resolve the home directory") {
		t.Fatalf("Reread with an unresolvable home error = %v, want the home directory error", err)
	}

	t.Setenv("HOME", t.TempDir())
	if _, err := Reread(Session{PID: 4242}); !errors.Is(err, ErrNoRecord) {
		t.Fatalf("Reread with a resolvable home error = %v, want ErrNoRecord", err)
	}
}

// TestLookup_RegistryPermissionDenied checks that a registry directory the account may not read is reported with a permission error.
func TestLookup_RegistryPermissionDenied(t *testing.T) {
	aSkipWithoutFilePermissions(t)
	dir := t.TempDir()
	socket := filepath.Join(dir, "inbox.sock")
	aWriteRecord(t, dir, 6101, map[string]any{
		"name":                "agent",
		"messagingSocketPath": socket,
	})
	sessions := aSessionsDir(dir)
	if err := os.Chmod(sessions, 0o000); err != nil {
		t.Fatalf("removing permissions from the registry directory: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(sessions, 0o700) })

	_, err := Lookup(dir, socket)
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("Lookup of an unreadable registry directory error = %v, want a permission error", err)
	}
	if !strings.Contains(err.Error(), "cannot read the session registry") ||
		!strings.Contains(err.Error(), sessions) {
		t.Fatalf("Lookup error %q does not name the registry directory %q", err, sessions)
	}

	if err := os.Chmod(sessions, 0o700); err != nil {
		t.Fatalf("restoring registry directory permissions: %v", err)
	}
	s, err := Lookup(dir, socket)
	if err != nil || s.PID != 6101 {
		t.Fatalf("Lookup after restoring permissions = (%+v, %v), want record 6101", s, err)
	}
}

// TestLookup_UnreadableRecordIsReported checks that a record the account may not open is reported with a permission error.
func TestLookup_UnreadableRecordIsReported(t *testing.T) {
	aSkipWithoutFilePermissions(t)
	dir := t.TempDir()
	socket := filepath.Join(dir, "inbox.sock")
	aWriteRecord(t, dir, 6201, map[string]any{
		"name":                "good",
		"messagingSocketPath": socket,
	})
	unreadable := aWriteRecord(t, dir, 6202, map[string]any{
		"name":                "other",
		"messagingSocketPath": filepath.Join(dir, "other.sock"),
	})
	if err := os.Chmod(unreadable, 0o000); err != nil {
		t.Fatalf("removing read permission from the record: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(unreadable, 0o600) })

	_, err := Lookup(dir, socket)
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("Lookup alongside an unreadable record error = %v, want a permission error", err)
	}
	if !strings.Contains(err.Error(), "cannot open session record") ||
		!strings.Contains(err.Error(), unreadable) {
		t.Fatalf("Lookup error %q does not name the unreadable record %q", err, unreadable)
	}

	if err := os.Chmod(unreadable, 0o600); err != nil {
		t.Fatalf("restoring record permissions: %v", err)
	}
	s, err := Lookup(dir, socket)
	if err != nil || s.PID != 6201 {
		t.Fatalf("Lookup after restoring permissions = (%+v, %v), want record 6201", s, err)
	}
}

// TestReadRecordData_ReportsInspectingPermissionDenied checks that a record under a directory that may not be searched is reported with a permission error.
func TestReadRecordData_ReportsInspectingPermissionDenied(t *testing.T) {
	aSkipWithoutFilePermissions(t)
	dir := t.TempDir()
	sessions := aSessionsDir(dir)
	if err := os.MkdirAll(sessions, 0o700); err != nil {
		t.Fatalf("creating the registry directory: %v", err)
	}
	path := filepath.Join(sessions, "6301.json")
	aWriteFile(t, path, []byte(`{"name":"agent"}`))
	if err := os.Chmod(sessions, 0o000); err != nil {
		t.Fatalf("removing permissions from the registry directory: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(sessions, 0o700) })

	_, err := readRecordData(path)
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("readRecordData of a record under an unsearchable directory error = %v, want a permission error", err)
	}
	if !strings.Contains(err.Error(), "cannot inspect session record") ||
		!strings.Contains(err.Error(), path) {
		t.Fatalf("readRecordData error %q does not name the record %q", err, path)
	}

	if err := os.Chmod(sessions, 0o700); err != nil {
		t.Fatalf("restoring registry directory permissions: %v", err)
	}
	data, err := readRecordData(path)
	if err != nil {
		t.Fatalf("readRecordData after restoring permissions: %v", err)
	}
	if string(data) != `{"name":"agent"}` {
		t.Fatalf("readRecordData = %q, want the record bytes", data)
	}
}

// TestReadRecordData_ReportsOpenPermissionDenied checks that an unreadable record is reported with its path and a permission error.
func TestReadRecordData_ReportsOpenPermissionDenied(t *testing.T) {
	aSkipWithoutFilePermissions(t)
	dir := t.TempDir()
	path := aWriteRecord(t, dir, 6401, map[string]any{"name": "agent"})
	if err := os.Chmod(path, 0o000); err != nil {
		t.Fatalf("removing read permission from the record: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0o600) })

	_, err := readRecordData(path)
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("readRecordData of an unreadable record error = %v, want a permission error", err)
	}
	if !strings.Contains(err.Error(), "cannot open session record") ||
		!strings.Contains(err.Error(), path) {
		t.Fatalf("readRecordData error %q does not name the record %q", err, path)
	}

	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatalf("restoring record permissions: %v", err)
	}
	data, err := readRecordData(path)
	if err != nil {
		t.Fatalf("readRecordData after restoring permissions: %v", err)
	}
	if len(data) == 0 {
		t.Fatal("readRecordData returned no bytes for a readable record")
	}
}

// TestParseRecordSessionFields checks that sessionId, startedAt and jobId are read leniently and that a missing or mistyped field leaves the record complete.
func TestParseRecordSessionFields(t *testing.T) {
	cases := []struct {
		name      string
		record    string
		sessionID string
		startedAt time.Time
		jobID     string
	}{
		{"present", `{"name":"n","sessionId":"sid-1","startedAt":1700000000123,"jobId":"job-1"}`, "sid-1", time.UnixMilli(1700000000123), "job-1"},
		{"one-millisecond", `{"startedAt":1}`, "", time.UnixMilli(1), ""},
		{"missing", `{"name":"n"}`, "", time.Time{}, ""},
		{"session-id-number", `{"sessionId":42}`, "", time.Time{}, ""},
		{"session-id-null", `{"sessionId":null}`, "", time.Time{}, ""},
		{"session-id-bool", `{"sessionId":true}`, "", time.Time{}, ""},
		{"job-id-number", `{"jobId":42}`, "", time.Time{}, ""},
		{"job-id-empty", `{"jobId":""}`, "", time.Time{}, ""},
		{"job-id-object", `{"jobId":{"id":"x"}}`, "", time.Time{}, ""},
		{"started-at-zero", `{"startedAt":0}`, "", time.Time{}, ""},
		{"started-at-negative", `{"startedAt":-1700000000123}`, "", time.Time{}, ""},
		{"started-at-float", `{"startedAt":1700000000123.5}`, "", time.Time{}, ""},
		{"started-at-string", `{"startedAt":"1700000000123"}`, "", time.Time{}, ""},
		{"started-at-bool", `{"startedAt":true}`, "", time.Time{}, ""},
		{"started-at-null", `{"startedAt":null}`, "", time.Time{}, ""},
		{"started-at-too-large", `{"startedAt":1e20}`, "", time.Time{}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, err := parseRecord([]byte(tc.record), 7)
			if err != nil {
				t.Fatalf("parseRecord: %v", err)
			}
			if s.SessionID != tc.sessionID || !s.StartedAt.Equal(tc.startedAt) || s.JobID != tc.jobID {
				t.Fatalf("SessionID=%q StartedAt=%v JobID=%q, want %q %v %q",
					s.SessionID, s.StartedAt, s.JobID, tc.sessionID, tc.startedAt, tc.jobID)
			}
			if s.PID != 7 {
				t.Fatalf("PID = %d, want 7", s.PID)
			}
		})
	}
}

// TestLookup_RereadSessionFields checks that Lookup and Reread carry sessionId, startedAt and jobId, and that a record losing them stays complete.
func TestLookup_RereadSessionFields(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "inbox.sock")
	aWriteRecord(t, dir, 6101, map[string]any{
		"name":                "agent",
		"messagingSocketPath": socket,
		"sessionId":           "session-a",
		"startedAt":           int64(1700000000456),
		"jobId":               "job-a",
	})
	s, err := Lookup(dir, socket)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if s.SessionID != "session-a" || !s.StartedAt.Equal(time.UnixMilli(1700000000456)) || s.JobID != "job-a" {
		t.Fatalf("Lookup session fields = (%q, %v, %q), want (session-a, %v, job-a)",
			s.SessionID, s.StartedAt, s.JobID, time.UnixMilli(1700000000456))
	}

	aWriteRaw(t, dir, 6101, []byte(`{"name":"agent","messagingSocketPath":`+strconv.Quote(socket)+`}`))
	next, err := Reread(s)
	if err != nil {
		t.Fatalf("Reread of a record without session fields: %v", err)
	}
	if next.SessionID != "" || !next.StartedAt.IsZero() || next.JobID != "" {
		t.Fatalf("Reread session fields = (%q, %v, %q), want zero values", next.SessionID, next.StartedAt, next.JobID)
	}
}
