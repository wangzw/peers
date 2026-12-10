package chat

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/envelope"
)

// TestRecordMarshalJSON checks the exact record line for a received message and
// for a send, including key order, omitted empty keys and the UTC millisecond
// truncation of a non-UTC time.
func TestRecordMarshalJSON(t *testing.T) {
	at := time.Date(2026, 12, 3, 12, 0, 0, 123_456_789, time.FixedZone("UTC+2", 2*60*60))
	cases := []struct {
		name string
		rec  Record
		want string
	}{
		{
			name: "in",
			rec:  Record{At: at, Dir: DirIn, Peer: "worker@hostB", Text: "hi"},
			want: `{"at":"2026-12-03T10:00:00.123Z","dir":"in","peer":"worker@hostB","text":"hi"}`,
		},
		{
			name: "out sent",
			rec:  Record{At: at, Dir: DirOut, Peer: "worker@hostB", Text: "hello", Result: ResultSent},
			want: `{"at":"2026-12-03T10:00:00.123Z","dir":"out","peer":"worker@hostB","text":"hello","result":"sent"}`,
		},
		{
			name: "out not sent",
			rec:  Record{At: at, Dir: DirOut, Peer: "worker@hostB", Text: "hello", Result: ResultNotSent, Error: "not registered"},
			want: `{"at":"2026-12-03T10:00:00.123Z","dir":"out","peer":"worker@hostB","text":"hello","result":"not_sent","error":"not registered"}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.rec.MarshalJSON()
			if err != nil {
				t.Fatalf("MarshalJSON: %v", err)
			}
			if string(got) != tc.want {
				t.Fatalf("MarshalJSON = %s, want %s", got, tc.want)
			}
		})
	}
}

// TestRecordJSONRoundTrip checks that a record survives MarshalJSON and
// UnmarshalJSON with At in UTC truncated to the millisecond.
func TestRecordJSONRoundTrip(t *testing.T) {
	rec := Record{
		At:     time.Date(2026, 12, 3, 7, 8, 9, 987_654_321, time.FixedZone("UTC-5", -5*60*60)),
		Dir:    DirOut,
		Peer:   `worker"@hostB`,
		Text:   "line one\nline two\t\x00",
		Result: ResultUnknown,
		Error:  "no answer",
	}
	b, err := rec.MarshalJSON()
	if err != nil {
		t.Fatalf("MarshalJSON: %v", err)
	}
	var got Record
	if err := got.UnmarshalJSON(b); err != nil {
		t.Fatalf("UnmarshalJSON(%s): %v", b, err)
	}
	want := rec
	want.At = rec.At.UTC().Truncate(time.Millisecond)
	if !got.At.Equal(want.At) {
		t.Fatalf("At = %v, want %v", got.At, want.At)
	}
	if got.At.Location() != time.UTC {
		t.Fatalf("At location = %v, want UTC", got.At.Location())
	}
	if got.Dir != want.Dir || got.Peer != want.Peer || got.Text != want.Text ||
		got.Result != want.Result || got.Error != want.Error {
		t.Fatalf("record = %+v, want %+v", got, want)
	}
}

// TestAppendRecordCreatesFile checks that the first append creates
// messages.jsonl with mode 0600 and that its line reads back as the record.
func TestAppendRecordCreatesFile(t *testing.T) {
	dir := t.TempDir()
	withUmask(t, 0o277)
	path := filepath.Join(dir, "messages.jsonl")
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("messages.jsonl exists before the first append: %v", err)
	}

	rec := Record{
		At:   time.Date(2026, 12, 3, 10, 0, 0, 500_000_000, time.UTC),
		Dir:  DirIn,
		Peer: "worker@hostB",
		Text: "hi",
	}
	if err := appendRecord(dir, rec); err != nil {
		t.Fatalf("appendRecord: %v", err)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat messages.jsonl: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("messages.jsonl mode = %04o, want 0600", got)
	}

	records, skipped, err := readRecords(dir)
	if err != nil {
		t.Fatalf("readRecords: %v", err)
	}
	if skipped {
		t.Fatal("readRecords reported a skipped line, want none")
	}
	if len(records) != 1 {
		t.Fatalf("readRecords returned %d records, want 1", len(records))
	}
	want := rec
	want.At = rec.At.UTC().Truncate(time.Millisecond)
	if !records[0].At.Equal(want.At) || records[0].Dir != want.Dir ||
		records[0].Peer != want.Peer || records[0].Text != want.Text {
		t.Fatalf("record = %+v, want %+v", records[0], want)
	}
}

// TestReadRecordsSkipsTornLine checks that a torn last line is skipped with one
// report, that the next append ends it with a newline, and that the complete
// records before and after it read back.
func TestReadRecordsSkipsTornLine(t *testing.T) {
	dir := t.TempDir()
	first := Record{At: time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC), Dir: DirIn, Peer: "worker@hostB", Text: "first"}
	second := Record{At: time.Date(2026, 12, 3, 10, 0, 1, 0, time.UTC), Dir: DirOut, Peer: "worker@hostB", Text: "second", Result: ResultSent}
	if err := appendRecord(dir, first); err != nil {
		t.Fatalf("appendRecord(first): %v", err)
	}

	path := filepath.Join(dir, "messages.jsonl")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatalf("open messages.jsonl: %v", err)
	}
	if _, err := f.WriteString(`{"at":"2026-12-03T10:00:02.000Z","dir":"in","peer":"worker@hostB","text":"unfin`); err != nil {
		_ = f.Close()
		t.Fatalf("write torn line: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close messages.jsonl: %v", err)
	}

	records, skipped, err := readRecords(dir)
	if err != nil {
		t.Fatalf("readRecords: %v", err)
	}
	if !skipped {
		t.Fatal("readRecords did not report the torn line")
	}
	if len(records) != 1 || records[0].Text != first.Text {
		t.Fatalf("readRecords = %+v, want only %q", records, first.Text)
	}

	if err := appendRecord(dir, second); err != nil {
		t.Fatalf("appendRecord(second): %v", err)
	}
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read messages.jsonl: %v", err)
	}
	if !strings.Contains(string(content), "unfin\n{\"at\":") {
		t.Fatalf("append did not end the torn line first: %q", content)
	}

	records, skipped, err = readRecords(dir)
	if err != nil {
		t.Fatalf("readRecords after append: %v", err)
	}
	if !skipped {
		t.Fatal("readRecords did not report the torn line after the next append")
	}
	if len(records) != 2 || records[0].Text != first.Text || records[1].Text != second.Text {
		t.Fatalf("readRecords = %+v, want %q then %q", records, first.Text, second.Text)
	}
}

// TestReadRecordsSkipsUnparseableLines checks that a non-object, a bad time and
// an unknown direction are skipped while a valid line is read.
func TestReadRecordsSkipsUnparseableLines(t *testing.T) {
	dir := t.TempDir()
	valid := Record{At: time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC), Dir: DirIn, Peer: "worker@hostB", Text: "valid"}
	validLine, err := valid.MarshalJSON()
	if err != nil {
		t.Fatalf("MarshalJSON: %v", err)
	}

	var content strings.Builder
	for _, line := range [][]byte{
		[]byte(`[1,2]`),
		[]byte(`"just a string"`),
		[]byte(`{"at":"yesterday","dir":"in","peer":"worker@hostB","text":"bad time"}`),
		[]byte(`{"at":"2026-12-03T10:00:00.000Z","dir":"sideways","peer":"worker@hostB","text":"bad direction"}`),
		[]byte(`{"dir":"in","peer":"worker@hostB","text":"no time"}`),
		validLine,
	} {
		content.Write(line)
		content.WriteByte('\n')
	}
	path := filepath.Join(dir, "messages.jsonl")
	if err := os.WriteFile(path, []byte(content.String()), 0o600); err != nil {
		t.Fatalf("write messages.jsonl: %v", err)
	}

	records, skipped, err := readRecords(dir)
	if err != nil {
		t.Fatalf("readRecords: %v", err)
	}
	if !skipped {
		t.Fatal("readRecords did not report the skipped lines")
	}
	if len(records) != 1 || records[0].Text != valid.Text {
		t.Fatalf("readRecords = %+v, want only %q", records, valid.Text)
	}
}

// TestReadRecordsLargeText checks that a record whose text is 1 000 000 bytes
// with control characters reads back intact.
func TestReadRecordsLargeText(t *testing.T) {
	dir := t.TempDir()
	raw := make([]byte, envelope.MaxFrameBytes)
	for i := range raw {
		raw[i] = byte(i % 32)
	}
	rec := Record{
		At:     time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC),
		Dir:    DirOut,
		Peer:   "worker@hostB",
		Text:   string(raw),
		Result: ResultSent,
	}
	if err := appendRecord(dir, rec); err != nil {
		t.Fatalf("appendRecord: %v", err)
	}

	records, skipped, err := readRecords(dir)
	if err != nil {
		t.Fatalf("readRecords: %v", err)
	}
	if skipped {
		t.Fatal("readRecords reported a skipped line, want none")
	}
	if len(records) != 1 {
		t.Fatalf("readRecords returned %d records, want 1", len(records))
	}
	if len(records[0].Text) != envelope.MaxFrameBytes {
		t.Fatalf("text length = %d, want %d", len(records[0].Text), envelope.MaxFrameBytes)
	}
	if records[0].Text != rec.Text {
		t.Fatal("text did not read back intact")
	}
	if records[0].Result != rec.Result {
		t.Fatalf("result = %q, want %q", records[0].Result, rec.Result)
	}
}
