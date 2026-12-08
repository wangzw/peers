package fakesession

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestSocketBinding checks that the generated socket is a 0600 socket in a 0700
// directory.
func TestSocketBinding(t *testing.T) {
	f := New(t, Options{PID: 6400})

	info, err := os.Stat(f.SocketPath())
	if err != nil {
		t.Fatalf("stat socket: %v", err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		t.Fatalf("socket path mode = %v, want a socket", info.Mode())
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("socket permissions = %o, want 600", got)
	}

	dirInfo, err := os.Stat(filepath.Dir(f.SocketPath()))
	if err != nil {
		t.Fatalf("stat socket directory: %v", err)
	}
	if got := dirInfo.Mode().Perm(); got != 0o700 {
		t.Errorf("socket directory permissions = %o, want 700", got)
	}
}

// TestRemoveSocket checks that RemoveSocket removes the socket, leaves the
// record in place, and is idempotent.
func TestRemoveSocket(t *testing.T) {
	f := New(t, Options{PID: 7000})
	path := f.SocketPath()

	f.RemoveSocket()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("socket still present after RemoveSocket: %v", err)
	}
	if _, err := net.Dial("unix", path); err == nil {
		t.Fatal("dialing a removed socket succeeded")
	}
	if got := readRecord(t, f.RecordPath())["messagingSocketPath"]; got != path {
		t.Errorf("messagingSocketPath = %v, want the original path %q", got, path)
	}

	f.RemoveSocket() // idempotent
}

// TestFrameSessionIDFiltering checks that frames with no session id or the
// current id are recorded while a frame addressed to another id is dropped,
// including after the fake's id changes.
func TestFrameSessionIDFiltering(t *testing.T) {
	f := New(t, Options{PID: 8001, SessionID: "current-session"})

	sendFrameLine(t, f, frameLineWithSessionID(t, "matching", "sender", "one", "current-session"))
	sendFrameLine(t, f, userFrameLine(t, "absent", "sender", "two"))
	sendFrameLine(t, f, frameLineWithSessionID(t, "stale", "sender", "three", "old-session"))

	f.SetSessionID("new-session")

	sendFrameLine(t, f, frameLineWithSessionID(t, "previous", "sender", "four", "current-session"))
	sendFrameLine(t, f, frameLineWithSessionID(t, "new", "sender", "five", "new-session"))

	want := []string{"matching", "absent", "new"}
	frames := f.Frames()
	if len(frames) != len(want) {
		t.Fatalf("recorded %d frames, want %d: %+v", len(frames), len(want), frames)
	}
	for i, id := range want {
		if frames[i].MsgID != id {
			t.Fatalf("frame %d msg id = %q, want %q", i+1, frames[i].MsgID, id)
		}
	}
}

// TestFromNameCleaning checks that a from-name cleaning leaves unchanged is
// reported while one cleaning would change leaves FromName empty.
func TestFromNameCleaning(t *testing.T) {
	cases := []struct {
		name string
		from string
		want string
	}{
		{"plain", "api-worker@hostA", "api-worker@hostA"},
		{"quote", `a"b`, ""},
		{"less-than", "a<b", ""},
		{"greater-than", "a>b", ""},
		{"sixty-four-runes", strings.Repeat("a", 64), strings.Repeat("a", 64)},
		{"sixty-five-runes", strings.Repeat("a", 65), ""},
		{"zero-width", "a" + string(rune(0x200b)) + "b", ""},
		{"tab", "a\tb", ""},
		{"newline", "a\nb", ""},
		{"leading-space", " a", ""},
		{"trailing-space", "a ", ""},
	}

	f := New(t, Options{PID: 8010})
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sendFrameLine(t, f, userFrameLine(t, fmt.Sprintf("m-%d", i), tc.from, "hello"))
			frames := f.Frames()
			if len(frames) != i+1 {
				t.Fatalf("recorded %d frames, want %d", len(frames), i+1)
			}
			frame := frames[i]
			if frame.FromName != tc.want {
				t.Fatalf("FromName = %q, want %q", frame.FromName, tc.want)
			}
			if !strings.Contains(frame.Content, "<cross-session-message") {
				t.Fatalf("Content = %q, want the attribution envelope preserved", frame.Content)
			}
		})
	}
}

// TestNonJSONLineIsNotRecorded checks that a line which is not a JSON object is
// not recorded or reported as a frame.
func TestNonJSONLineIsNotRecorded(t *testing.T) {
	lines := map[string]string{
		"garbage":     "this is not json",
		"json-string": `"just a string"`,
		"json-array":  `[1,2,3]`,
		"json-null":   `null`,
	}
	f := New(t, Options{PID: 8020})
	for name, line := range lines {
		t.Run(name, func(t *testing.T) {
			sendFrameLine(t, f, line)
			if got := len(f.Frames()); got != 0 {
				t.Fatalf("non-frame line was recorded: %d frames", got)
			}
		})
	}
	if frame, ok := f.WaitFrame(20 * time.Millisecond); ok {
		t.Fatalf("non-frame line surfaced from WaitFrame: %+v", frame)
	}
}
