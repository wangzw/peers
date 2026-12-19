//go:build peers_testenv

package inbox

import (
	"bufio"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func aReadOpenLines(t *testing.T, path string) []openRecordEntry {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		t.Fatalf("opening open-record file: %v", err)
	}
	defer func() { _ = file.Close() }()
	var entries []openRecordEntry
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		var entry openRecordEntry
		if err := json.Unmarshal(scanner.Bytes(), &entry); err != nil {
			t.Fatalf("decoding open-record line %q: %v", scanner.Text(), err)
		}
		entries = append(entries, entry)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("reading open-record file: %v", err)
	}
	return entries
}

// TestOpenRecordHook_RecordsLookupRereadAndTranscript checks that a peers_testenv build records one line per open for Lookup, Reread and the transcript read, with the path, offset and bytes.
func TestOpenRecordHook_RecordsLookupRereadAndTranscript(t *testing.T) {
	openFile := filepath.Join(t.TempDir(), "opens.jsonl")
	t.Setenv(testOpenRecordFileEnv, openFile)
	dir := t.TempDir()
	socket := filepath.Join(dir, "inbox.sock")
	recordPath := aWriteRecord(t, dir, 6201, map[string]any{
		"name":                "agent",
		"messagingSocketPath": socket,
	})
	info, err := os.Stat(recordPath)
	if err != nil {
		t.Fatalf("stat record: %v", err)
	}
	recordSize := info.Size()

	s, err := Lookup(dir, socket)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if _, err := Reread(s); err != nil {
		t.Fatalf("Reread: %v", err)
	}

	entries := aReadOpenLines(t, openFile)
	if len(entries) != 2 {
		t.Fatalf("recorded %d opens for Lookup and Reread, want 2: %+v", len(entries), entries)
	}
	for i, entry := range entries {
		want := openRecordEntry{PID: os.Getpid(), Path: recordPath, Offset: 0, Bytes: recordSize}
		if entry != want {
			t.Fatalf("open %d = %+v, want %+v", i, entry, want)
		}
	}

	now := time.Unix(1700000100, 0)
	content := []byte(`{"type":"user"}` + "\n" + aContinuedInLine("original", "background") + "\n")
	transcript := aWriteTranscript(t, dir, "project", "original.jsonl", content, now.Add(-time.Second))
	info, err = os.Stat(transcript)
	if err != nil {
		t.Fatalf("stat transcript: %v", err)
	}
	if got := continuedFrom(dir, "background", now); got != "original" {
		t.Fatalf("continuedFrom = %q, want original", got)
	}

	entries = aReadOpenLines(t, openFile)
	if len(entries) != 3 {
		t.Fatalf("recorded %d opens after the transcript read, want 3: %+v", len(entries), entries)
	}
	want := openRecordEntry{PID: os.Getpid(), Path: transcript, Offset: 0, Bytes: info.Size()}
	if entries[2] != want {
		t.Fatalf("transcript open = %+v, want %+v", entries[2], want)
	}

	// A transcript longer than 4 KiB is read from 4 KiB before its end through its end.
	longDir := t.TempDir()
	longContent := make([]byte, 0, 6000)
	longContent = append(longContent, []byte(`{"type":"user"}`+"\n")...)
	longContent = append(longContent, make([]byte, 5000)...)
	for i := len(longContent) - 5000; i < len(longContent); i++ {
		longContent[i] = 'x'
	}
	longContent = append(longContent, '\n')
	longContent = append(longContent, []byte(aContinuedInLine("original", "background")+"\n")...)
	longTranscript := aWriteTranscript(t, longDir, "project", "original.jsonl", longContent, now.Add(-time.Second))
	longSize := int64(len(longContent))
	if got := continuedFrom(longDir, "background", now); got != "original" {
		t.Fatalf("continuedFrom with a long transcript = %q, want original", got)
	}

	entries = aReadOpenLines(t, openFile)
	if len(entries) != 4 {
		t.Fatalf("recorded %d opens after the long transcript read, want 4: %+v", len(entries), entries)
	}
	wantLong := openRecordEntry{PID: os.Getpid(), Path: longTranscript, Offset: longSize - 4096, Bytes: 4096}
	if entries[3] != wantLong {
		t.Fatalf("long transcript open = %+v, want %+v", entries[3], wantLong)
	}
}

// TestOpenRecordHook_UnopenablePathRecordsNothing checks that a path that cannot be opened adds no line.
func TestOpenRecordHook_UnopenablePathRecordsNothing(t *testing.T) {
	openFile := filepath.Join(t.TempDir(), "opens.jsonl")
	t.Setenv(testOpenRecordFileEnv, openFile)
	dir := t.TempDir()

	missingRecord := filepath.Join(dir, "sessions", "6301.json")
	if _, err := readRecordData(missingRecord); !errors.Is(err, ErrNoRecord) {
		t.Fatalf("readRecordData of a missing record error = %v, want ErrNoRecord", err)
	}

	// A dangling symlink cannot be opened and is skipped before any open.
	dangling := filepath.Join(dir, "dangling.json")
	if err := os.Symlink(filepath.Join(dir, "missing-target"), dangling); err != nil {
		t.Fatalf("creating dangling symlink: %v", err)
	}
	if _, err := readRecordData(dangling); !errors.Is(err, ErrNoRecord) {
		t.Fatalf("readRecordData of a symbolic link error = %v, want ErrNoRecord", err)
	}

	now := time.Unix(1700000100, 0)
	if got := continuedFrom(dir, "background", now); got != "" {
		t.Fatalf("continuedFrom without projects = %q, want empty", got)
	}

	if entries := aReadOpenLines(t, openFile); len(entries) != 0 {
		t.Fatalf("recorded %d opens for unopenable paths, want 0: %+v", len(entries), entries)
	}
}

// TestOpenRecordHook_PermissionDeniedRecordsNothing checks that a regular record and transcript whose Lstat succeeds but open fails add no line.
func TestOpenRecordHook_PermissionDeniedRecordsNothing(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can open files with mode 000")
	}
	openFile := filepath.Join(t.TempDir(), "opens.jsonl")
	t.Setenv(testOpenRecordFileEnv, openFile)
	dir := t.TempDir()

	readable := aWriteRecord(t, dir, 6401, map[string]any{"name": "agent"})
	if _, err := readRecordData(readable); err != nil {
		t.Fatalf("readRecordData of a readable record: %v", err)
	}
	if entries := aReadOpenLines(t, openFile); len(entries) != 1 {
		t.Fatalf("recorded %d opens for a readable record, want 1: %+v", len(entries), entries)
	}

	recordPath := aWriteRecord(t, dir, 6402, map[string]any{"name": "locked"})
	if err := os.Chmod(recordPath, 0o000); err != nil {
		t.Fatalf("changing record permissions: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(recordPath, 0o600) })
	if info, err := os.Lstat(recordPath); err != nil || !info.Mode().IsRegular() {
		t.Fatalf("Lstat of locked record = %v, %v; want a regular file", info, err)
	}
	if _, err := readRecordData(recordPath); err == nil {
		t.Fatal("readRecordData opened a mode-000 record")
	}

	now := time.Unix(1700000100, 0)
	content := []byte(`{"type":"user"}` + "\n" + aContinuedInLine("original", "background") + "\n")
	transcript := aWriteTranscript(t, dir, "project", "original.jsonl", content, now.Add(-time.Second))
	if err := os.Chmod(transcript, 0o000); err != nil {
		t.Fatalf("changing transcript permissions: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(transcript, 0o600) })
	if info, err := os.Lstat(transcript); err != nil || !info.Mode().IsRegular() {
		t.Fatalf("Lstat of locked transcript = %v, %v; want a regular file", info, err)
	}
	if got := continuedFrom(dir, "background", now); got != "" {
		t.Fatalf("continuedFrom = %q, want empty when the transcript cannot be opened", got)
	}

	if entries := aReadOpenLines(t, openFile); len(entries) != 1 {
		t.Fatalf("recorded %d opens after permission failures, want 1: %+v", len(entries), entries)
	}
}

// TestOpenRecordHook_OpenedButRefusedRecordsOneLine checks that a record the
// package opened and then refused as non-regular or oversized still has one
// recorded line with zero bytes, and that an opened non-regular transcript does
// too.
func TestOpenRecordHook_OpenedButRefusedRecordsOneLine(t *testing.T) {
	cases := []struct {
		name   string
		change func(t *testing.T, path string)
	}{
		{
			name: "non-regular after open",
			change: func(t *testing.T, path string) {
				t.Helper()
				if err := os.Remove(path); err != nil {
					t.Fatalf("removing the record: %v", err)
				}
				if err := syscall.Mkfifo(path, 0o600); err != nil {
					t.Fatalf("making a FIFO at the record path: %v", err)
				}
			},
		},
		{
			name: "oversized after open",
			change: func(t *testing.T, path string) {
				t.Helper()
				if err := os.WriteFile(path, []byte(strings.Repeat("x", maxRecordSize+1)), 0o600); err != nil {
					t.Fatalf("growing the record: %v", err)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			openFile := filepath.Join(t.TempDir(), "opens.jsonl")
			t.Setenv(testOpenRecordFileEnv, openFile)
			dir := t.TempDir()
			recordPath := aWriteRecord(t, dir, 6501, map[string]any{"name": "agent"})
			hook := func() { tc.change(t, recordPath) }
			testRecordAfterLstat.Store(&hook)
			t.Cleanup(func() { testRecordAfterLstat.Store(nil) })

			if _, err := readRecordData(recordPath); !errors.Is(err, ErrNoRecord) {
				t.Fatalf("readRecordData error = %v, want ErrNoRecord", err)
			}
			entries := aReadOpenLines(t, openFile)
			want := openRecordEntry{PID: os.Getpid(), Path: recordPath, Offset: 0, Bytes: 0}
			if len(entries) != 1 || entries[0] != want {
				t.Fatalf("recorded opens = %+v, want [%+v]", entries, want)
			}
		})
	}

	t.Run("non-regular transcript after open", func(t *testing.T) {
		openFile := filepath.Join(t.TempDir(), "opens.jsonl")
		t.Setenv(testOpenRecordFileEnv, openFile)
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "projects", "proj"), 0o700); err != nil {
			t.Fatalf("creating the project directory: %v", err)
		}
		transcript := filepath.Join(dir, "projects", "proj", "S.jsonl")
		if err := syscall.Mkfifo(transcript, 0o600); err != nil {
			t.Fatalf("making the transcript FIFO: %v", err)
		}
		if got := continuedInMatches(transcript, "S"); len(got) != 0 {
			t.Fatalf("continuedInMatches = %v, want none", got)
		}
		entries := aReadOpenLines(t, openFile)
		want := openRecordEntry{PID: os.Getpid(), Path: transcript, Offset: 0, Bytes: 0}
		if len(entries) != 1 || entries[0] != want {
			t.Fatalf("recorded opens = %+v, want [%+v]", entries, want)
		}
	})
}
