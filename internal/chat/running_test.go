package chat

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestRunningSaveTopics checks that SaveTopics rewrites the topics only and that
// Session reflects the change.
func TestRunningSaveTopics(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", []string{"t1"})
	want := r.Session()
	topics := []Topic{{Name: "t2", Public: true, Description: "team"}}
	if err := r.SaveTopics(topics); err != nil {
		t.Fatalf("SaveTopics: %v", err)
	}
	got := r.Session()
	if !reflect.DeepEqual(got.Topics, topics) {
		t.Fatalf("Topics = %v, want %v", got.Topics, topics)
	}
	if got.ID != want.ID || got.Name != want.Name || !got.CreatedAt.Equal(want.CreatedAt) ||
		!reflect.DeepEqual(got.DefaultTopics, want.DefaultTopics) {
		t.Fatalf("session after SaveTopics = %+v, want the other fields of %+v", got, want)
	}

	onDisk, err := readSessionFile(filepath.Join(s.dir, want.ID))
	if err != nil {
		t.Fatalf("readSessionFile: %v", err)
	}
	assertSession(t, onDisk, got)
	closeRunning(t, r)
}

// TestRunningAppendRecords checks that Append then Records round-trips.
func TestRunningAppendRecords(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	at := time.Date(2026, 12, 3, 10, 0, 0, 123456789, time.UTC)
	in := []Record{
		{At: at, Dir: DirOut, Peer: "worker@hostB", Text: "hello", Result: ResultSent},
		{At: at.Add(time.Second), Dir: DirIn, Peer: "worker@hostB", Text: "hi"},
	}
	for _, rec := range in {
		if err := r.Append(rec); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	got, skipped, err := r.Records()
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if skipped {
		t.Fatalf("Records skipped a line, want none")
	}
	want := []Record{
		{At: at.Truncate(time.Millisecond), Dir: DirOut, Peer: "worker@hostB", Text: "hello", Result: ResultSent},
		{At: at.Add(time.Second).Truncate(time.Millisecond), Dir: DirIn, Peer: "worker@hostB", Text: "hi"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Records = %+v, want %+v", got, want)
	}
	closeRunning(t, r)
}

// TestRunningClosed checks that the methods other than Session and Close fail
// after Close without writing, and that a second Close returns nil.
func TestRunningClosed(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	id := r.Session().ID
	closeRunning(t, r)

	path := filepath.Join(s.dir, id, sessionFileName)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if err := r.SaveTopics([]Topic{{Name: "t2"}}); err == nil {
		t.Fatal("SaveTopics after Close succeeded, want an error")
	}
	if err := r.Append(Record{At: time.Now(), Dir: DirIn, Peer: "p", Text: "m"}); err == nil {
		t.Fatal("Append after Close succeeded, want an error")
	}
	if _, _, err := r.Records(); err == nil {
		t.Fatal("Records after Close succeeded, want an error")
	}
	if got := r.Session(); got.ID != id {
		t.Fatalf("Session after Close = %+v, want identifier %q", got, id)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if !bytes.Equal(before, after) {
		t.Fatalf("a method of a closed Running changed the session file")
	}
	if _, err := os.Stat(filepath.Join(s.dir, id, "messages.jsonl")); err == nil {
		t.Fatalf("Append after Close wrote messages.jsonl")
	}
}

// TestRunningConcurrentWrites checks that concurrent SaveTopics and Append calls
// are safe and do not lose a record.
func TestRunningConcurrentWrites(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	defer closeRunning(t, r)

	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := 0; i < 10; i++ {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			errs <- r.SaveTopics([]Topic{{Name: fmt.Sprintf("t%d", i)}})
		}(i)
		go func() {
			defer wg.Done()
			errs <- r.Append(Record{At: time.Now(), Dir: DirIn, Peer: "p", Text: "m"})
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent write: %v", err)
		}
	}
	records, _, err := r.Records()
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(records) != 10 {
		t.Fatalf("Records returned %d records, want 10", len(records))
	}
}

// TestRunningSaveTopicsError checks the error text of a failed topic store.
func TestRunningSaveTopicsError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses the permission that makes the write fail")
	}
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	defer closeRunning(t, r)
	dir := filepath.Join(s.dir, r.Session().ID)
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	want := fmt.Sprintf("cannot store the topics of chat session %q in %s: ",
		"alice", filepath.Join(dir, sessionFileName))
	err := r.SaveTopics([]Topic{{Name: "t2"}})
	if err == nil || !strings.HasPrefix(err.Error(), want) {
		t.Fatalf("SaveTopics = %v, want a prefix %q", err, want)
	}
}

// TestRunningAppendError checks the error text of a failed append.
func TestRunningAppendError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses the permission that makes the append fail")
	}
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	defer closeRunning(t, r)
	path := filepath.Join(s.dir, r.Session().ID, "messages.jsonl")
	if err := r.Append(Record{At: time.Now(), Dir: DirIn, Peer: "p", Text: "m"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := os.Chmod(path, 0o400); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0o600) })

	want := `cannot append to the message record of chat session "alice": `
	err := r.Append(Record{At: time.Now(), Dir: DirIn, Peer: "p", Text: "m"})
	if err == nil || !strings.HasPrefix(err.Error(), want) {
		t.Fatalf("Append = %v, want a prefix %q", err, want)
	}
}

// TestRunningCloseWaitsForWriters checks that Close keeps run.lock while a
// writer holds the writers' lock and releases it only afterwards.
func TestRunningCloseWaitsForWriters(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	dir := filepath.Join(s.dir, r.Session().ID)

	r.saveMu.Lock()
	closeDone := make(chan error, 1)
	go func() { closeDone <- r.Close() }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		r.closeMu.Lock()
		closed := r.closed
		r.closeMu.Unlock()
		if closed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Close did not mark the session closed")
		}
		time.Sleep(time.Millisecond)
	}

	select {
	case err := <-closeDone:
		t.Fatalf("Close returned while the writers' lock was held: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if _, err := tryLockRun(dir); !errors.Is(err, errLocked) {
		t.Fatalf("tryLockRun while Close is blocked = %v, want errLocked", err)
	}

	r.saveMu.Unlock()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return after the writers' lock was released")
	}
	if err := r.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func waitClosed(t *testing.T, r *Running) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.closeMu.Lock()
		closed := r.closed
		r.closeMu.Unlock()
		if closed {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("Close did not mark the session closed")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestRunningSecondCloseWaitsForWriters checks that a second Close waits while
// the first one is still blocked on the writers' lock.
func TestRunningSecondCloseWaitsForWriters(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	dir := filepath.Join(s.dir, r.Session().ID)

	r.saveMu.Lock()
	first := make(chan error, 1)
	second := make(chan error, 1)
	go func() { first <- r.Close() }()
	waitClosed(t, r)
	go func() { second <- r.Close() }()

	select {
	case err := <-second:
		t.Fatalf("second Close returned while the writers' lock was held: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	select {
	case err := <-first:
		t.Fatalf("first Close returned while the writers' lock was held: %v", err)
	default:
	}
	if _, err := tryLockRun(dir); !errors.Is(err, errLocked) {
		t.Fatalf("tryLockRun while Close is blocked = %v, want errLocked", err)
	}

	r.saveMu.Unlock()
	for _, done := range []chan error{first, second} {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Close: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Close did not return after the writers' lock was released")
		}
	}
}

// TestRunningCloseWaitsForAppends checks that Close keeps run.lock while an
// append holds the appends' lock.
func TestRunningCloseWaitsForAppends(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	dir := filepath.Join(s.dir, r.Session().ID)

	r.appendMu.Lock()
	closeDone := make(chan error, 1)
	go func() { closeDone <- r.Close() }()
	waitClosed(t, r)

	select {
	case err := <-closeDone:
		t.Fatalf("Close returned while the appends' lock was held: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if _, err := tryLockRun(dir); !errors.Is(err, errLocked) {
		t.Fatalf("tryLockRun while Close is blocked = %v, want errLocked", err)
	}

	r.appendMu.Unlock()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return after the appends' lock was released")
	}
}

// TestRunningCloseStopsWrites checks that no write reaches the session files
// after Close returns.
func TestRunningCloseStopsWrites(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	dir := filepath.Join(s.dir, r.Session().ID)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			for n := 0; ; n++ {
				if err := r.SaveTopics([]Topic{{Name: fmt.Sprintf("t%d-%d", i, n)}}); err != nil {
					return
				}
			}
		}(i)
		go func() {
			defer wg.Done()
			for {
				if err := r.Append(Record{At: time.Now(), Dir: DirIn, Peer: "p", Text: "m"}); err != nil {
					return
				}
			}
		}()
	}
	time.Sleep(10 * time.Millisecond)

	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	sessionAfter := readFileIfPresent(t, filepath.Join(dir, sessionFileName))
	recordsAfter := readFileIfPresent(t, filepath.Join(dir, "messages.jsonl"))

	wg.Wait()

	if got := readFileIfPresent(t, filepath.Join(dir, sessionFileName)); !bytes.Equal(got, sessionAfter) {
		t.Fatal("session.json changed after Close returned")
	}
	if got := readFileIfPresent(t, filepath.Join(dir, "messages.jsonl")); !bytes.Equal(got, recordsAfter) {
		t.Fatal("messages.jsonl changed after Close returned")
	}
}

func readFileIfPresent(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", path, err)
	}
	return data
}

// TestRunningRecordsError checks the error text of a failed record read.
func TestRunningRecordsError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses the permission that makes the read fail")
	}
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	defer closeRunning(t, r)
	path := filepath.Join(s.dir, r.Session().ID, "messages.jsonl")
	if err := r.Append(Record{At: time.Now(), Dir: DirIn, Peer: "p", Text: "m"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := os.Chmod(path, 0o000); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0o600) })

	want := `cannot read the message record of chat session "alice": `
	_, _, err := r.Records()
	if err == nil || !strings.HasPrefix(err.Error(), want) {
		t.Fatalf("Records = %v, want a prefix %q", err, want)
	}
}
