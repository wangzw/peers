package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/chat"
	"github.com/wangzw/peers/internal/testkit/ptytest"
	"github.com/wangzw/peers/internal/testkit/scriptedbroker"
	"github.com/wangzw/peers/internal/testkit/systemtmp"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

func entryChatDir(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "chat")
}

func entryConnector(server *peerstest.Server) *localclient.Connector {
	return localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: server.Path(), Kind: localclient.KindUser},
	})
}

func decodeOutput(t *testing.T, b []byte) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSuffix(string(b), "\n"), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("output line %q is not one JSON object: %v", line, err)
		}
		records = append(records, record)
	}
	return records
}

func listedNames(t *testing.T, dir string) []chat.Listed {
	t.Helper()
	store, err := chat.Open(dir)
	if err != nil {
		t.Fatalf("Open(%s): %v", dir, err)
	}
	listed, errs := store.List()
	if len(errs) != 0 {
		t.Fatalf("List errors = %v, want none", errs)
	}
	return listed
}

// TestNewCreatesAndRunsLineModeOnAPipe checks that New stores the session and
// runs it in line mode when standard input is a pipe.
func TestNewCreatesAndRunsLineModeOnAPipe(t *testing.T) {
	dir := entryChatDir(t)
	server := peerstest.Start(t, peerstest.SocketPath(t), (&scriptedbroker.Broker{}).Handlers())

	var stdout bytes.Buffer
	err := New(t.Context(), "alice", Options{
		Dir:       dir,
		WorkDir:   t.TempDir(),
		Stdin:     strings.NewReader("{\"op\":\"quit\"}\n"),
		Stdout:    &stdout,
		Stderr:    io.Discard,
		Connector: entryConnector(server),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	records := decodeOutput(t, stdout.Bytes())
	if len(records) == 0 || records[0]["type"] != "session" {
		t.Fatalf("first output record = %v, want a session record", records)
	}
	first := records[0]
	if first["name"] != "alice" || first["created"] != true || first["format"] != float64(1) {
		t.Fatalf("session record = %v, want name alice, created true, format 1", first)
	}
	if id, _ := first["id"].(string); id == "" {
		t.Fatalf("session record %v has no id", first)
	}

	listed := listedNames(t, dir)
	if len(listed) != 1 || listed[0].Session.Name != "alice" {
		t.Fatalf("stored sessions = %v, want one named alice", listed)
	}
	if listed[0].Running {
		t.Fatal("the session is still marked running after New returned")
	}
}

// TestNewLineModeOnATerminalWithJSON checks that --json selects line mode even
// when standard input is a terminal.
func TestNewLineModeOnATerminalWithJSON(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("pseudo-terminals are only available on Linux")
	}
	dir := entryChatDir(t)
	server := peerstest.Start(t, peerstest.SocketPath(t), (&scriptedbroker.Broker{}).Handlers())
	master, slave, err := ptytest.Open()
	if err != nil {
		t.Fatalf("ptytest.Open: %v", err)
	}
	t.Cleanup(func() {
		_ = master.Close()
		_ = slave.Close()
	})

	var stdout bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- New(context.Background(), "alice", Options{
			Dir:       dir,
			WorkDir:   t.TempDir(),
			JSON:      true,
			Stdin:     slave,
			Stdout:    &stdout,
			Stderr:    io.Discard,
			Connector: entryConnector(server),
		})
	}()
	if _, err := master.Write([]byte("{\"op\":\"quit\"}\n")); err != nil {
		t.Fatalf("write to the terminal: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("New: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("New did not end after the quit operation")
	}

	records := decodeOutput(t, stdout.Bytes())
	if len(records) == 0 || records[0]["type"] != "session" {
		t.Fatalf("output records = %v, want a session record first", records)
	}
}

// lockedBuffer is a buffer safe to write from the goroutine that drains a
// pseudo-terminal's master side.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func waitForOutput(t *testing.T, out *lockedBuffer, want string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(out.String(), want) {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for output %q; got %q", want, out.String())
}

// TestNewInteractiveOnATerminal checks that New runs the interactive interface
// when standard input is a terminal and JSON is not set.
func TestNewInteractiveOnATerminal(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("pseudo-terminals are only available on Linux")
	}
	dir := entryChatDir(t)
	server := peerstest.Start(t, peerstest.SocketPath(t), (&scriptedbroker.Broker{}).Handlers())
	master, slave, err := ptytest.Open()
	if err != nil {
		t.Fatalf("ptytest.Open: %v", err)
	}
	t.Cleanup(func() {
		_ = master.Close()
		_ = slave.Close()
	})

	var out lockedBuffer
	go func() {
		buf := make([]byte, 256)
		for {
			n, err := master.Read(buf)
			if n > 0 {
				_, _ = out.Write(buf[:n])
			}
			if err != nil {
				return
			}
		}
	}()

	done := make(chan error, 1)
	go func() {
		done <- New(context.Background(), "alice", Options{
			Dir:       dir,
			WorkDir:   t.TempDir(),
			Stdin:     slave,
			Stdout:    slave,
			Stderr:    io.Discard,
			Connector: entryConnector(server),
		})
	}()

	conn := nextAgentConn(t, server)
	if err := conn.Complete("agent-1", "alice@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	waitForOutput(t, &out, "Registered as alice@hostA")
	if _, err := master.Write([]byte("/quit\r")); err != nil {
		t.Fatalf("write to the terminal: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("New: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("New did not end after /quit")
	}
	if !strings.Contains(out.String(), "\x1b[?2004h") {
		t.Fatalf("the interactive interface did not enable bracketed paste; output %q", out.String())
	}

	store, err := chat.Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	resumed, err := store.Resume("alice")
	if err != nil {
		t.Fatalf("the run lock was not released: %v", err)
	}
	closeRunning(t, resumed)
}

// TestNewTakenNameFails checks that New rejects a name another session has and
// creates nothing.
func TestNewTakenNameFails(t *testing.T) {
	dir := entryChatDir(t)
	store, err := chat.Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closeRunning(t, mustCreate(t, store, "alice", nil))

	err = New(t.Context(), "alice", Options{
		Dir:     dir,
		WorkDir: t.TempDir(),
		Stdin:   strings.NewReader(""),
		Stdout:  io.Discard,
		Stderr:  io.Discard,
	})
	want := `this account already has a chat session named "alice"`
	if err == nil || err.Error() != want {
		t.Fatalf("New = %v, want %q", err, want)
	}
	if listed := listedNames(t, dir); len(listed) != 1 {
		t.Fatalf("stored sessions = %v, want the original one only", listed)
	}
}

// TestNewNonCompliantNameFails checks that New returns the envelope name error
// unchanged and creates nothing.
func TestNewNonCompliantNameFails(t *testing.T) {
	dir := entryChatDir(t)
	const name = "bad name"
	err := New(t.Context(), name, Options{
		Dir:     dir,
		WorkDir: t.TempDir(),
		Stdin:   strings.NewReader(""),
		Stdout:  io.Discard,
		Stderr:  io.Discard,
	})
	var nameErr *envelope.NameError
	if !errors.As(err, &nameErr) {
		t.Fatalf("New = %v, want a *envelope.NameError", err)
	}
	if want := envelope.CheckName(name).Error(); err.Error() != want {
		t.Fatalf("New = %q, want %q", err, want)
	}
	if listed := listedNames(t, dir); len(listed) != 0 {
		t.Fatalf("stored sessions = %v, want none", listed)
	}
}

// TestNewRejectsInvalidTopicNames checks that New refuses each illegal topic
// name before resolving the default topic, with the stated text, and stores
// nothing.
func TestNewRejectsInvalidTopicNames(t *testing.T) {
	previous := defaultTopicsOf
	t.Cleanup(func() { defaultTopicsOf = previous })
	called := false
	defaultTopicsOf = func(context.Context, string, *slog.Logger) adapter.DefaultTopicsResult {
		called = true
		return adapter.DefaultTopicsResult{Settled: false}
	}

	cases := []struct {
		name  string
		value string
	}{
		{"empty", ""},
		{"too long", strings.Repeat("a", 257)},
		{"invalid utf-8", "\xff"},
		{"control character", "a\x00b"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			called = false
			dir := entryChatDir(t)
			err := New(t.Context(), "alice", Options{
				Dir:     dir,
				WorkDir: t.TempDir(),
				Topics:  []string{"ok", tc.value},
				Stdin:   strings.NewReader(""),
				Stdout:  io.Discard,
				Stderr:  io.Discard,
			})
			want := fmt.Sprintf(`cannot create chat session "alice": topic name %q must be 1 to 256 bytes of UTF-8 without control characters; nothing was created`, tc.value)
			if err == nil || err.Error() != want {
				t.Fatalf("New = %v, want %q", err, want)
			}
			if called {
				t.Fatal("New resolved the default topic before checking the topic names")
			}
			entries, readErr := os.ReadDir(dir)
			if readErr != nil && !errors.Is(readErr, fs.ErrNotExist) {
				t.Fatalf("ReadDir(%s): %v", dir, readErr)
			}
			if len(entries) != 0 {
				t.Fatalf("the chat directory holds %d entries after a refused creation, want 0", len(entries))
			}
		})
	}
}

// TestNewDedupesAndStoresTopics checks that the topics named at creation are
// stored once each, in the order first given, as private topics without a
// description, and that the default topics are unchanged.
func TestNewDedupesAndStoresTopics(t *testing.T) {
	dir := entryChatDir(t)
	server := peerstest.Start(t, peerstest.SocketPath(t), (&scriptedbroker.Broker{}).Handlers())

	if err := New(t.Context(), "alice", Options{
		Dir:       dir,
		WorkDir:   systemtmp.Dir(t),
		Topics:    []string{"t1", "t2", "t1"},
		Stdin:     strings.NewReader(""),
		Stdout:    io.Discard,
		Stderr:    io.Discard,
		Connector: entryConnector(server),
	}); err != nil {
		t.Fatalf("New: %v", err)
	}

	store, err := chat.Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	listed, errs := store.List()
	if len(errs) != 0 || len(listed) != 1 {
		t.Fatalf("List = (%v, %v), want one session and no errors", listed, errs)
	}
	sess := listed[0].Session
	if sess.DefaultTopics == nil || len(sess.DefaultTopics) != 0 {
		t.Fatalf("DefaultTopics = %#v, want an empty list", sess.DefaultTopics)
	}
	want := []chat.Topic{{Name: "t1"}, {Name: "t2"}}
	if !reflect.DeepEqual(sess.Topics, want) {
		t.Fatalf("Topics = %#v, want %#v", sess.Topics, want)
	}
}

// TestNewAcceptsA256ByteTopicName checks that a topic name of exactly 256
// bytes is accepted and stored.
func TestNewAcceptsA256ByteTopicName(t *testing.T) {
	dir := entryChatDir(t)
	server := peerstest.Start(t, peerstest.SocketPath(t), (&scriptedbroker.Broker{}).Handlers())
	name := strings.Repeat("a", 256)

	if err := New(t.Context(), "alice", Options{
		Dir:       dir,
		WorkDir:   t.TempDir(),
		Topics:    []string{name},
		Stdin:     strings.NewReader(""),
		Stdout:    io.Discard,
		Stderr:    io.Discard,
		Connector: entryConnector(server),
	}); err != nil {
		t.Fatalf("New: %v", err)
	}

	store, err := chat.Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	listed, _ := store.List()
	if len(listed) != 1 || len(listed[0].Session.Topics) != 1 || listed[0].Session.Topics[0].Name != name {
		t.Fatalf("stored topics = %#v, want the 256-byte name", listed)
	}
}

// TestNewJoinsTopicNamesWhateverAutoJoin checks that the first registration
// joins the topics named at creation even with both auto-join switches off.
func TestNewJoinsTopicNamesWhateverAutoJoin(t *testing.T) {
	previous := defaultTopicsOf
	t.Cleanup(func() { defaultTopicsOf = previous })
	defaultTopicsOf = func(context.Context, string, *slog.Logger) adapter.DefaultTopicsResult {
		return adapter.DefaultTopicsResult{Settled: true, Topics: []string{"default"}, AutoJoinOff: true}
	}

	dir := entryChatDir(t)
	broker := &scriptedbroker.Broker{}
	server := peerstest.Start(t, peerstest.SocketPath(t), broker.Handlers())
	stdin, stdinW := io.Pipe()
	t.Cleanup(func() {
		_ = stdinW.Close()
		_ = stdin.Close()
	})

	done := make(chan error, 1)
	go func() {
		done <- New(context.Background(), "alice", Options{
			Dir:       dir,
			WorkDir:   t.TempDir(),
			Topics:    []string{"t1", "t2"},
			Stdin:     stdin,
			Stdout:    io.Discard,
			Stderr:    io.Discard,
			Connector: entryConnector(server),
		})
	}()

	conn := nextAgentConn(t, server)
	if err := conn.Complete("agent-1", "alice@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	waitForSession(t, "the topics named at creation are joined", func() bool {
		return broker.JoinCount("t1") == 1 && broker.JoinCount("t2") == 1
	})
	if got := broker.JoinNames(); len(got) != 2 {
		t.Fatalf("joins = %v, want t1 and t2 only", got)
	}

	_ = stdinW.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("New: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("New did not end after standard input closed")
	}
}

// TestNewJoinsADefaultTopicNamedAtCreationOnce checks that a default topic also
// named at creation is joined once.
func TestNewJoinsADefaultTopicNamedAtCreationOnce(t *testing.T) {
	previous := defaultTopicsOf
	t.Cleanup(func() { defaultTopicsOf = previous })
	defaultTopicsOf = func(context.Context, string, *slog.Logger) adapter.DefaultTopicsResult {
		return adapter.DefaultTopicsResult{Settled: true, Topics: []string{"t1"}}
	}

	dir := entryChatDir(t)
	broker := &scriptedbroker.Broker{}
	server := peerstest.Start(t, peerstest.SocketPath(t), broker.Handlers())
	stdin, stdinW := io.Pipe()
	t.Cleanup(func() {
		_ = stdinW.Close()
		_ = stdin.Close()
	})

	done := make(chan error, 1)
	go func() {
		done <- New(context.Background(), "alice", Options{
			Dir:       dir,
			WorkDir:   t.TempDir(),
			Topics:    []string{"t1"},
			Stdin:     stdin,
			Stdout:    io.Discard,
			Stderr:    io.Discard,
			Connector: entryConnector(server),
		})
	}()

	conn := nextAgentConn(t, server)
	if err := conn.Complete("agent-1", "alice@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	waitForSession(t, "the topic named at creation is joined", func() bool {
		return broker.JoinCount("t1") == 1
	})
	time.Sleep(50 * time.Millisecond)
	if got := broker.JoinCount("t1"); got != 1 {
		t.Fatalf("t1 was joined %d times, want 1", got)
	}

	_ = stdinW.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("New: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("New did not end after standard input closed")
	}
}

// TestNewUnsettledDefaultTopicFails checks that an undecided default-topic
// lookup fails before the session is stored.
func TestNewUnsettledDefaultTopicFails(t *testing.T) {
	previous := defaultTopicsOf
	t.Cleanup(func() { defaultTopicsOf = previous })
	defaultTopicsOf = func(context.Context, string, *slog.Logger) adapter.DefaultTopicsResult {
		return adapter.DefaultTopicsResult{Settled: false}
	}

	dir := entryChatDir(t)
	err := New(t.Context(), "alice", Options{
		Dir:     dir,
		WorkDir: t.TempDir(),
		Stdin:   strings.NewReader(""),
		Stdout:  io.Discard,
		Stderr:  io.Discard,
	})
	want := `cannot create chat session "alice": git did not report the repository's origin in time; nothing was created, try again`
	if err == nil || err.Error() != want {
		t.Fatalf("New = %v, want %q", err, want)
	}
	if listed := listedNames(t, dir); len(listed) != 0 {
		t.Fatalf("stored sessions = %v, want none", listed)
	}
}

// TestNewChecksTheNameBeforeTheDefaultTopic checks that New returns the
// compliance error without resolving the default topic.
func TestNewChecksTheNameBeforeTheDefaultTopic(t *testing.T) {
	previous := defaultTopicsOf
	t.Cleanup(func() { defaultTopicsOf = previous })
	called := false
	defaultTopicsOf = func(context.Context, string, *slog.Logger) adapter.DefaultTopicsResult {
		called = true
		return adapter.DefaultTopicsResult{Settled: false}
	}

	const name = "Alice"
	err := New(t.Context(), name, Options{
		Dir:     entryChatDir(t),
		WorkDir: t.TempDir(),
		Stdin:   strings.NewReader(""),
		Stdout:  io.Discard,
		Stderr:  io.Discard,
	})
	if want := envelope.CheckName(name).Error(); err == nil || err.Error() != want {
		t.Fatalf("New = %v, want %q", err, want)
	}
	if called {
		t.Fatal("New resolved the default topic before checking the name")
	}
}

// TestDefaultConnectorNamesTheProgram checks that the Connector a run builds
// when the options name none calls this program "peers chat" in its texts.
func TestDefaultConnectorNamesTheProgram(t *testing.T) {
	c := defaultConnector()
	caller := reflect.ValueOf(c).Elem().FieldByName("texts").FieldByName("caller").String()
	if caller != "peers chat" {
		t.Fatalf("default connector Caller = %q, want %q", caller, "peers chat")
	}
}

// TestNewUsesTheDefaultConnectorWhenNoneIsSet checks that the run builds a
// Connector when the options name none.
func TestNewUsesTheDefaultConnectorWhenNoneIsSet(t *testing.T) {
	dir := entryChatDir(t)
	server := peerstest.Start(t, peerstest.SocketPath(t), (&scriptedbroker.Broker{}).Handlers())

	previous := defaultConnector
	calls := 0
	defaultConnector = func() *localclient.Connector {
		calls++
		return entryConnector(server)
	}
	t.Cleanup(func() { defaultConnector = previous })

	if err := New(t.Context(), "alice", Options{
		Dir:     dir,
		WorkDir: t.TempDir(),
		Stdin:   strings.NewReader(""),
		Stdout:  io.Discard,
		Stderr:  io.Discard,
	}); err != nil {
		t.Fatalf("New: %v", err)
	}
	if calls != 1 {
		t.Fatalf("the default connector was built %d times, want 1", calls)
	}
}

// TestResumeByNameAndIdentifier checks that resume finds the session both ways
// and states the same identifier, with the stored records first.
func TestResumeByNameAndIdentifier(t *testing.T) {
	dir := entryChatDir(t)
	store, err := chat.Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	created := mustCreate(t, store, "alice", []string{"d1"})
	id := created.Session().ID
	at := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	if err := created.Append(chat.Record{At: at, Dir: chat.DirIn, Peer: "bob@hostB", Text: "hi"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := created.Append(chat.Record{At: at, Dir: chat.DirOut, Peer: "bob@hostB", Text: "yo", Result: chat.ResultSent}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	closeRunning(t, created)

	server := peerstest.Start(t, peerstest.SocketPath(t), (&scriptedbroker.Broker{}).Handlers())
	for _, arg := range []string{"alice", id} {
		t.Run(arg, func(t *testing.T) {
			var stdout bytes.Buffer
			if err := Resume(t.Context(), arg, Options{
				Dir:       dir,
				Stdin:     strings.NewReader("{\"op\":\"quit\"}\n"),
				Stdout:    &stdout,
				Stderr:    io.Discard,
				Connector: entryConnector(server),
			}); err != nil {
				t.Fatalf("Resume: %v", err)
			}
			records := decodeOutput(t, stdout.Bytes())
			if len(records) == 0 || records[0]["type"] != "session" {
				t.Fatalf("output records = %v, want a session record first", records)
			}
			first := records[0]
			if first["id"] != id || first["name"] != "alice" || first["created"] != false {
				t.Fatalf("session record = %v, want id %s, name alice, created false", first, id)
			}

			var texts []string
			for _, record := range records[1:] {
				switch record["type"] {
				case "state":
					if len(texts) != 2 {
						t.Fatalf("the state record came before all stored records: %v", records)
					}
				case "record":
					texts = append(texts, record["text"].(string))
					if record["dir"] == chat.DirIn && record["peer"] != "bob@hostB" {
						t.Fatalf("received record = %v, want peer bob@hostB", record)
					}
					if record["dir"] == chat.DirOut && record["result"] != chat.ResultSent {
						t.Fatalf("sent record = %v, want result sent", record)
					}
				}
			}
			if want := []string{"hi", "yo"}; !reflect.DeepEqual(texts, want) {
				t.Fatalf("replayed texts = %v, want %v", texts, want)
			}
		})
	}
}

// TestResumeUnknownArgument checks that resume of a missing session fails and
// opens no registration.
func TestResumeUnknownArgument(t *testing.T) {
	dir := entryChatDir(t)
	server := peerstest.Start(t, peerstest.SocketPath(t), (&scriptedbroker.Broker{}).Handlers())

	err := Resume(t.Context(), "ghost", Options{
		Dir:       dir,
		Stdin:     strings.NewReader(""),
		Stdout:    io.Discard,
		Stderr:    io.Discard,
		Connector: entryConnector(server),
	})
	want := `this account has no chat session named or identified "ghost"`
	if err == nil || err.Error() != want {
		t.Fatalf("Resume = %v, want %q", err, want)
	}
	for _, call := range server.Calls() {
		if call.Method == "RegisterAgent" {
			t.Fatal("a registration was opened for a session that does not exist")
		}
	}
}

// TestResumeRunningElsewhere checks that resume of a held session fails.
func TestResumeRunningElsewhere(t *testing.T) {
	dir := entryChatDir(t)
	store, err := chat.Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	held := mustCreate(t, store, "alice", nil)
	t.Cleanup(func() { closeRunning(t, held) })
	id := held.Session().ID

	err = Resume(t.Context(), "alice", Options{
		Dir:    dir,
		Stdin:  strings.NewReader(""),
		Stdout: io.Discard,
		Stderr: io.Discard,
	})
	want := fmt.Sprintf(`chat session "alice" (%s) is running in another process`, id)
	if err == nil || err.Error() != want {
		t.Fatalf("Resume = %v, want %q", err, want)
	}
}

// TestNewEndsOnEndOfInput checks that end of input ends the run and releases
// the run lock.
func TestNewEndsOnEndOfInput(t *testing.T) {
	dir := entryChatDir(t)
	server := peerstest.Start(t, peerstest.SocketPath(t), (&scriptedbroker.Broker{}).Handlers())

	if err := New(t.Context(), "alice", Options{
		Dir:       dir,
		WorkDir:   t.TempDir(),
		Stdin:     strings.NewReader(""),
		Stdout:    io.Discard,
		Stderr:    io.Discard,
		Connector: entryConnector(server),
	}); err != nil {
		t.Fatalf("New: %v", err)
	}
	store, err := chat.Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	resumed, err := store.Resume("alice")
	if err != nil {
		t.Fatalf("the run lock was not released: %v", err)
	}
	closeRunning(t, resumed)
}

// TestNewEndsOnContextEnd checks that the end of the context ends the run,
// closing the registration and releasing the run lock.
func TestNewEndsOnContextEnd(t *testing.T) {
	dir := entryChatDir(t)
	server := peerstest.Start(t, peerstest.SocketPath(t), (&scriptedbroker.Broker{}).Handlers())
	stdin, stdinW := io.Pipe()
	t.Cleanup(func() {
		_ = stdinW.Close()
		_ = stdin.Close()
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- New(ctx, "alice", Options{
			Dir:       dir,
			WorkDir:   t.TempDir(),
			Stdin:     stdin,
			Stdout:    io.Discard,
			Stderr:    io.Discard,
			Connector: entryConnector(server),
		})
	}()

	conn := nextAgentConn(t, server)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("New: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("New did not end when the context ended")
	}
	select {
	case <-conn.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the registration stayed open after the run ended")
	}

	store, err := chat.Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	resumed, err := store.Resume("alice")
	if err != nil {
		t.Fatalf("the run lock was not released: %v", err)
	}
	closeRunning(t, resumed)
}

// failSecondWrite succeeds on the first write and fails every later one.
type failSecondWrite struct {
	mu     sync.Mutex
	writes int
}

func (w *failSecondWrite) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writes++
	if w.writes == 1 {
		return len(p), nil
	}
	return 0, errors.New("standard output failed")
}

// TestOutputFailureAfterFirstRecordIsReported checks that a failed write to
// standard output after the first line-mode record is marked reported.
func TestOutputFailureAfterFirstRecordIsReported(t *testing.T) {
	dir := entryChatDir(t)
	server := peerstest.Start(t, peerstest.SocketPath(t), (&scriptedbroker.Broker{}).Handlers())
	stdin, stdinW := io.Pipe()
	t.Cleanup(func() {
		_ = stdinW.Close()
		_ = stdin.Close()
	})

	done := make(chan error, 1)
	go func() {
		done <- New(context.Background(), "alice", Options{
			Dir:       dir,
			WorkDir:   t.TempDir(),
			Stdin:     stdin,
			Stdout:    &failSecondWrite{},
			Stderr:    io.Discard,
			Connector: entryConnector(server),
		})
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrReported) {
			t.Fatalf("New = %v, want an error wrapping ErrReported", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("New did not end after the standard output failed")
	}
}

// nextAgentConn returns the next registration stream the fake Broker receives.
func nextAgentConn(t *testing.T, server *peerstest.Server) *peerstest.AgentConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := server.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent: %v", err)
	}
	return conn
}

// waitForSession waits until cond holds or the test times out.
func waitForSession(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// mustCreate creates one chat session and returns its running value.
func mustCreate(t *testing.T, s *chat.Store, name string, defaultTopics []string) *chat.Running {
	t.Helper()
	r, err := s.Create(name, defaultTopics, nil)
	if err != nil {
		t.Fatalf("Create(%q): %v", name, err)
	}
	return r
}

// closeRunning closes a running session and fails the test on an error.
func closeRunning(t *testing.T, r *chat.Running) {
	t.Helper()
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
