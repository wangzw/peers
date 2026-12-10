package chat

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/testkit/scriptedbroker"
	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// newStoreEngine returns an engine over running and its store, without opening a
// registration.
func newStoreEngine(t *testing.T, running *Running) *Engine {
	t.Helper()
	s := NewEngine(running, nil, &fakeEvents{}, true, adapter.DefaultTopicsResult{})
	t.Cleanup(s.Stop)
	return s
}

// TestSessionStoreLoadAfterFailedSave checks that a failed save keeps the new
// list in memory and the old one in the file, and that a later save stores the
// newest list.
func TestSessionStoreLoadAfterFailedSave(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("a save failure needs a write permission the root account does not have")
	}
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", nil)
	if err := running.SaveTopics([]Topic{{Name: "t1", Public: true, Description: "one"}}); err != nil {
		t.Fatalf("SaveTopics: %v", err)
	}
	s := newStoreEngine(t, running)
	ctx := context.Background()

	old := []peers.Topic{{Name: "t1", Public: true, Description: "one"}}
	if got, err := s.store.LoadTopics(ctx); err != nil || !reflect.DeepEqual(got, old) {
		t.Fatalf("LoadTopics = %+v, %v, want %+v", got, err, old)
	}

	sessionDir := filepath.Join(store.dir, running.Session().ID)
	if err := os.Chmod(sessionDir, 0o500); err != nil {
		t.Fatalf("making the session directory read-only: %v", err)
	}
	newest := []peers.Topic{{Name: "t2"}}
	if err := s.store.SaveTopics(ctx, newest); err == nil {
		t.Fatalf("SaveTopics succeeded in a read-only directory")
	}
	if err := os.Chmod(sessionDir, 0o700); err != nil {
		t.Fatalf("restoring the session directory: %v", err)
	}
	if got, err := s.store.LoadTopics(ctx); err != nil || !reflect.DeepEqual(got, newest) {
		t.Fatalf("LoadTopics after the failed save = %+v, %v, want %+v", got, err, newest)
	}
	onDisk, err := readSessionFile(sessionDir)
	if err != nil {
		t.Fatalf("readSessionFile: %v", err)
	}
	if !reflect.DeepEqual(onDisk.Topics, []Topic{{Name: "t1", Public: true, Description: "one"}}) {
		t.Fatalf("session file topics = %+v, want the old list", onDisk.Topics)
	}
	if warnings := s.events.(*fakeEvents).snapshotWarnings(); len(warnings) != 1 || !strings.Contains(warnings[0], "cannot store the topics of chat session") {
		t.Fatalf("warnings = %v", warnings)
	}

	if err := s.store.SaveTopics(ctx, newest); err != nil {
		t.Fatalf("SaveTopics after restoring the directory: %v", err)
	}
	onDisk, err = readSessionFile(sessionDir)
	if err != nil {
		t.Fatalf("readSessionFile: %v", err)
	}
	if !reflect.DeepEqual(onDisk.Topics, []Topic{{Name: "t2"}}) {
		t.Fatalf("session file topics = %+v, want the newest list", onDisk.Topics)
	}
}

// TestSessionStoreAppendRecordWritesNothing checks that the store keeps no
// message record.
func TestSessionStoreAppendRecordWritesNothing(t *testing.T) {
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", nil)
	s := newStoreEngine(t, running)
	ctx := context.Background()
	for _, rec := range []peers.Record{
		{Dir: peers.Incoming, At: time.Now().UTC(), ID: "m1", Peer: "w@hostB", Text: "hi"},
		{Dir: peers.Outgoing, At: time.Now().UTC(), Peer: "w@hostB", Text: "hello", Result: "sent"},
	} {
		if err := s.store.AppendRecord(ctx, rec); err != nil {
			t.Fatalf("AppendRecord: %v", err)
		}
	}
	records, _, err := running.Records()
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(records) != 0 {
		t.Fatalf("the store wrote %d records, want none", len(records))
	}
}

// TestSessionStoreWarnsAndKeepsRunning checks the save warning and that the
// session keeps running.
func TestSessionStoreWarnsAndKeepsRunning(t *testing.T) {
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", nil)
	s := newStoreEngine(t, running)
	sessionDir := filepath.Join(store.dir, running.Session().ID)
	if err := os.Remove(filepath.Join(sessionDir, sessionFileName)); err != nil {
		t.Fatalf("removing the session file: %v", err)
	}
	if err := os.Mkdir(filepath.Join(sessionDir, sessionFileName), 0o700); err != nil {
		t.Fatalf("blocking the session file: %v", err)
	}

	if err := s.store.SaveTopics(context.Background(), []peers.Topic{{Name: "t1"}}); err == nil {
		t.Fatal("SaveTopics succeeded with a blocked session file")
	}
	if warnings := s.events.(*fakeEvents).snapshotWarnings(); len(warnings) != 1 {
		t.Fatalf("warnings = %v, want one save warning", warnings)
	}
	select {
	case <-s.Done():
		t.Fatal("the store failure ended the session")
	default:
	}
}

// TestSessionStoreWritesNothingAfterEnd checks that a membership change after
// the run has ended leaves the session file as it was.
func TestSessionStoreWritesNothingAfterEnd(t *testing.T) {
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", nil)
	if err := running.SaveTopics([]Topic{{Name: "t1"}}); err != nil {
		t.Fatalf("SaveTopics: %v", err)
	}
	s := newStoreEngine(t, running)
	s.Stop()
	if err := s.store.SaveTopics(context.Background(), []peers.Topic{{Name: "t2"}}); err != nil {
		t.Fatalf("SaveTopics after the end: %v", err)
	}
	onDisk, err := readSessionFile(filepath.Join(store.dir, running.Session().ID))
	if err != nil {
		t.Fatalf("readSessionFile: %v", err)
	}
	if !reflect.DeepEqual(onDisk.Topics, []Topic{{Name: "t1"}}) {
		t.Fatalf("session file topics = %+v, want the old list", onDisk.Topics)
	}
}

// TestSessionStoreReopenRestoresMemory checks that a reopen restores the topic
// memory the store holds, including a change the file could not take.
func TestSessionStoreReopenRestoresMemory(t *testing.T) {
	withSessionTimeout(t, &reopenDelay, 20*time.Millisecond)
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", nil)
	if err := running.SaveTopics([]Topic{{Name: "t1"}}); err != nil {
		t.Fatalf("SaveTopics: %v", err)
	}
	broker := &scriptedbroker.Broker{}
	ts := startSessionOnRunning(t, running, true, adapter.DefaultTopicsResult{}, broker)
	conn := nextAgentConn(t, ts.server)

	path := filepath.Join(store.dir, running.Session().ID, sessionFileName)
	if err := os.Remove(path); err != nil {
		t.Fatalf("removing the session file: %v", err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatalf("blocking the session file: %v", err)
	}
	if err := ts.s.store.SaveTopics(context.Background(), []peers.Topic{{Name: "t1"}, {Name: "t2"}}); err == nil {
		t.Fatal("SaveTopics succeeded with a blocked session file")
	}

	conn.Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
		Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: "refused",
	})
	waitForSession(t, "the refused state", func() bool { return len(ts.front.snapshotStates()) >= 2 })

	next := nextAgentConn(t, ts.server)
	if err := next.Complete("agent-2", "alice@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	waitForSession(t, "the in-memory topics to be rejoined", func() bool {
		return broker.JoinCount("t1") == 1 && broker.JoinCount("t2") == 1
	})
}
