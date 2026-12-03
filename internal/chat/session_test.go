package chat

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

const testSessionID = "7c9e6679-7425-40de-944b-e07fc1f90ae7"

func newSessionDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), testSessionID)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatalf("Mkdir(%s): %v", dir, err)
	}
	return dir
}

func rawSessionFile(t *testing.T, dir string) map[string]json.RawMessage {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, sessionFileName))
	if err != nil {
		t.Fatalf("ReadFile(session.json): %v", err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("Unmarshal(session.json): %v", err)
	}
	return raw
}

func writeRawSessionFile(t *testing.T, dir, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, sessionFileName), []byte(body), 0o600); err != nil {
		t.Fatalf("WriteFile(session.json): %v", err)
	}
}

// TestSessionFileRoundTrip checks that a written session file reads back equal
// and carries the design's keys, the UTC RFC 3339 created_at and mode 0600.
func TestSessionFileRoundTrip(t *testing.T) {
	dir := newSessionDir(t)
	withUmask(t, 0o277)
	want := Session{
		ID:            testSessionID,
		Name:          "alice",
		CreatedAt:     time.Date(2026, 12, 3, 9, 30, 15, 0, time.UTC),
		DefaultTopics: []string{"github.com/org/repo"},
		Topics: []Topic{
			{Name: "t2", Public: true, Description: "team"},
			{Name: "github.com/org/repo"},
		},
	}
	if err := writeSessionFile(dir, want); err != nil {
		t.Fatalf("writeSessionFile: %v", err)
	}
	got, err := readSessionFile(dir)
	if err != nil {
		t.Fatalf("readSessionFile: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("readSessionFile = %+v, want %+v", got, want)
	}

	info, err := os.Stat(filepath.Join(dir, sessionFileName))
	if err != nil {
		t.Fatalf("Stat(session.json): %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("session.json mode = %o, want 600", perm)
	}

	raw := rawSessionFile(t, dir)
	var keys []string
	for key := range raw {
		keys = append(keys, key)
	}
	wantKeys := []string{"format", "id", "name", "created_at", "default_topics", "topics"}
	if len(keys) != len(wantKeys) {
		t.Fatalf("session.json keys = %v, want %v", keys, wantKeys)
	}
	for _, key := range wantKeys {
		if _, ok := raw[key]; !ok {
			t.Fatalf("session.json keys = %v, want %v", keys, wantKeys)
		}
	}
	var createdAt string
	if err := json.Unmarshal(raw["created_at"], &createdAt); err != nil {
		t.Fatalf("created_at = %s: %v", raw["created_at"], err)
	}
	if want := "2026-12-03T09:30:15Z"; createdAt != want {
		t.Fatalf("created_at = %q, want %q", createdAt, want)
	}
	var topics []map[string]json.RawMessage
	if err := json.Unmarshal(raw["topics"], &topics); err != nil {
		t.Fatalf("topics = %s: %v", raw["topics"], err)
	}
	if len(topics) != 2 {
		t.Fatalf("topics = %s, want two entries", raw["topics"])
	}
	for _, key := range []string{"name", "public", "description"} {
		if _, ok := topics[0][key]; !ok {
			t.Fatalf("topic keys = %v, want name, public and description", topics[0])
		}
	}
}

// TestSessionFileEmptyLists checks that nil topic lists are written as empty
// JSON arrays.
func TestSessionFileEmptyLists(t *testing.T) {
	dir := newSessionDir(t)
	s := Session{ID: testSessionID, Name: "alice", CreatedAt: time.Now()}
	if err := writeSessionFile(dir, s); err != nil {
		t.Fatalf("writeSessionFile: %v", err)
	}
	raw := rawSessionFile(t, dir)
	for _, key := range []string{"default_topics", "topics"} {
		var list []json.RawMessage
		if err := json.Unmarshal(raw[key], &list); err != nil {
			t.Fatalf("%s = %s, want a JSON array: %v", key, raw[key], err)
		}
		if list == nil {
			t.Fatalf("%s = %s, want an empty JSON array", key, raw[key])
		}
		if len(list) != 0 {
			t.Fatalf("%s = %s, want an empty JSON array", key, raw[key])
		}
	}
	got, err := readSessionFile(dir)
	if err != nil {
		t.Fatalf("readSessionFile: %v", err)
	}
	if got.DefaultTopics == nil || len(got.DefaultTopics) != 0 {
		t.Fatalf("DefaultTopics = %#v, want an empty list", got.DefaultTopics)
	}
	if got.Topics == nil || len(got.Topics) != 0 {
		t.Fatalf("Topics = %#v, want an empty list", got.Topics)
	}
}

// TestSessionFileRewrite checks that a rewrite replaces the file whole and
// leaves the old content in place when the temporary file cannot be created.
func TestSessionFileRewrite(t *testing.T) {
	dir := newSessionDir(t)
	first := Session{ID: testSessionID, Name: "alice", CreatedAt: time.Unix(1000, 0).UTC()}
	second := Session{ID: testSessionID, Name: "bob", CreatedAt: time.Unix(2000, 0).UTC(), DefaultTopics: []string{}, Topics: []Topic{}}
	if err := writeSessionFile(dir, first); err != nil {
		t.Fatalf("writeSessionFile(first): %v", err)
	}
	if err := writeSessionFile(dir, second); err != nil {
		t.Fatalf("writeSessionFile(second): %v", err)
	}
	got, err := readSessionFile(dir)
	if err != nil {
		t.Fatalf("readSessionFile: %v", err)
	}
	if !reflect.DeepEqual(got, second) {
		t.Fatalf("readSessionFile = %+v, want %+v", got, second)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != sessionFileName {
		t.Fatalf("directory entries = %v, want only session.json", entries)
	}

	if os.Geteuid() == 0 {
		t.Skip("the root account bypasses the permission checked here")
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	third := Session{ID: testSessionID, Name: "carol", CreatedAt: time.Unix(3000, 0).UTC()}
	if err := writeSessionFile(dir, third); err == nil {
		t.Fatal("writeSessionFile in a read-only directory succeeded, want an error")
	}
	got, err = readSessionFile(dir)
	if err != nil {
		t.Fatalf("readSessionFile after a failed write: %v", err)
	}
	if !reflect.DeepEqual(got, second) {
		t.Fatalf("readSessionFile after a failed write = %+v, want %+v", got, second)
	}
	entries, err = os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir after a failed write: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != sessionFileName {
		t.Fatalf("directory entries after a failed write = %v, want only session.json", entries)
	}
}

// TestSessionFileNewerFormat checks the newer-format error text with and
// without a string name.
func TestSessionFileNewerFormat(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{
			name: "with a name",
			body: `{"format":2,"id":"` + testSessionID + `","name":"alice","created_at":"2026-12-03T09:30:15Z"}`,
			want: `chat session "alice" (` + testSessionID + `) was written by a newer version of peers (format 2)`,
		},
		{
			name: "without a string name",
			body: `{"format":2,"id":"` + testSessionID + `","name":42,"created_at":"2026-12-03T09:30:15Z"}`,
			want: `chat session (` + testSessionID + `) was written by a newer version of peers (format 2)`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := newSessionDir(t)
			writeRawSessionFile(t, dir, tt.body)
			_, err := readSessionFile(dir)
			if err == nil {
				t.Fatal("readSessionFile succeeded, want a newer-format error")
			}
			var newer *newerFormatError
			if !errors.As(err, &newer) {
				t.Fatalf("readSessionFile error = %v, want *newerFormatError", err)
			}
			if got := err.Error(); got != tt.want {
				t.Fatalf("error = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestSessionFileInvalid checks that files that do not parse or do not match
// the session directory are refused with an error naming the reason.
func TestSessionFileInvalid(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{name: "missing format", body: `{"id":"` + testSessionID + `","name":"alice","created_at":"2026-12-03T09:30:15Z"}`},
		{name: "zero format", body: `{"format":0,"id":"` + testSessionID + `","name":"alice","created_at":"2026-12-03T09:30:15Z"}`},
		{name: "malformed JSON", body: `{"format":1`},
		{name: "identifier mismatch", body: `{"format":1,"id":"00000000-0000-4000-8000-000000000000","name":"alice","created_at":"2026-12-03T09:30:15Z"}`},
		{name: "non-string name", body: `{"format":1,"id":"` + testSessionID + `","name":true,"created_at":"2026-12-03T09:30:15Z"}`},
		{name: "bad created_at", body: `{"format":1,"id":"` + testSessionID + `","name":"alice","created_at":"yesterday"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := newSessionDir(t)
			writeRawSessionFile(t, dir, tt.body)
			_, err := readSessionFile(dir)
			if err == nil {
				t.Fatal("readSessionFile succeeded, want an error")
			}
			if strings.Contains(err.Error(), "newer version") {
				t.Fatalf("error = %q, want a parse error", err)
			}
		})
	}
}

// TestSessionFileUnknownField checks that an unknown field is ignored.
func TestSessionFileUnknownField(t *testing.T) {
	dir := newSessionDir(t)
	writeRawSessionFile(t, dir, `{"format":1,"id":"`+testSessionID+`","name":"alice","created_at":"2026-12-03T09:30:15Z","default_topics":["t1"],"topics":[],"unknown":"x"}`)
	got, err := readSessionFile(dir)
	if err != nil {
		t.Fatalf("readSessionFile: %v", err)
	}
	want := Session{
		ID:            testSessionID,
		Name:          "alice",
		CreatedAt:     time.Date(2026, 12, 3, 9, 30, 15, 0, time.UTC),
		DefaultTopics: []string{"t1"},
		Topics:        []Topic{},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("readSessionFile = %+v, want %+v", got, want)
	}
}
