package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/chat"
)

type chatNewCall struct {
	name string
	io   chatIO
}

type chatResumeCall struct {
	nameOrID string
	io       chatIO
}

type chatRenameCall struct {
	nameOrID string
	newName  string
}

type chatStub struct {
	newCalls    []chatNewCall
	resumeCalls []chatResumeCall
	listCalls   int
	renameCalls []chatRenameCall
	deleteCalls []string

	listStdout io.Writer
	listStderr io.Writer
	listAsJSON bool

	newErr    error
	resumeErr error
	listErr   error
	renameErr error
	deleteErr error
}

func newChatDispatchApp(t *testing.T) (*app, *bytes.Buffer, *bytes.Buffer, *chatStub) {
	t.Helper()
	a, stdout, stderr, _ := newDispatchApp("dev")
	stub := &chatStub{}
	a.deps.chatNew = func(_ context.Context, name string, o chatIO) error {
		stub.newCalls = append(stub.newCalls, chatNewCall{name: name, io: o})
		return stub.newErr
	}
	a.deps.chatResume = func(_ context.Context, nameOrID string, o chatIO) error {
		stub.resumeCalls = append(stub.resumeCalls, chatResumeCall{nameOrID: nameOrID, io: o})
		return stub.resumeErr
	}
	a.deps.chatList = func(out, errOut io.Writer, asJSON bool) error {
		stub.listCalls++
		stub.listStdout = out
		stub.listStderr = errOut
		stub.listAsJSON = asJSON
		return stub.listErr
	}
	a.deps.chatRename = func(nameOrID, newName string) error {
		stub.renameCalls = append(stub.renameCalls, chatRenameCall{nameOrID: nameOrID, newName: newName})
		return stub.renameErr
	}
	a.deps.chatDelete = func(nameOrID string) error {
		stub.deleteCalls = append(stub.deleteCalls, nameOrID)
		return stub.deleteErr
	}
	return a, stdout, stderr, stub
}

// TestChatNewPassesItsArguments checks that chat new passes the name, the
// working directory, the flags and the app's streams to the wired function.
func TestChatNewPassesItsArguments(t *testing.T) {
	for _, tc := range []struct {
		args   []string
		json   bool
		topics []string
	}{
		{args: []string{"new", "alice"}},
		{args: []string{"new", "alice", "--json"}, json: true},
		{args: []string{"new", "alice", "--topic", "t1", "--topic", "a,b", "--topic", "t1"}, topics: []string{"t1", "a,b", "t1"}},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			a, stdout, stderr, stub := newChatDispatchApp(t)

			if got := a.runClient(context.Background(), append([]string{"chat"}, tc.args...)); got != exitOK {
				t.Fatalf("run(chat %v) = %d, want %d (stderr %q)", tc.args, got, exitOK, stderr.String())
			}
			if len(stub.newCalls) != 1 {
				t.Fatalf("chatNew calls = %d, want 1", len(stub.newCalls))
			}
			call := stub.newCalls[0]
			if call.name != "alice" {
				t.Errorf("name = %q, want %q", call.name, "alice")
			}
			workDir, err := os.Getwd()
			if err != nil {
				t.Fatalf("Getwd: %v", err)
			}
			if call.io.WorkDir != workDir {
				t.Errorf("WorkDir = %q, want %q", call.io.WorkDir, workDir)
			}
			if call.io.JSON != tc.json {
				t.Errorf("JSON = %v, want %v", call.io.JSON, tc.json)
			}
			if !reflect.DeepEqual(call.io.Topics, tc.topics) {
				t.Errorf("Topics = %v, want %v", call.io.Topics, tc.topics)
			}
			if call.io.Stdin != a.stdin || call.io.Stdout != a.stdout || call.io.Stderr != a.stderr {
				t.Error("the streams passed are not the app's stdin, stdout and stderr")
			}
			if stdout.Len() != 0 || stderr.Len() != 0 {
				t.Errorf("output = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
			}
		})
	}
}

// TestChatNewAcceptsTopicFlags checks that chat new accepts the repeatable
// --topic flag.
func TestChatNewAcceptsTopicFlags(t *testing.T) {
	a, _, stderr, _ := newChatDispatchApp(t)

	args := []string{"chat", "new", "alice", "--topic", "t1"}
	if got := a.runClient(context.Background(), args); got != exitOK {
		t.Fatalf("run(%v) = %d, want %d (stderr %q)", args, got, exitOK, stderr.String())
	}
}

// TestChatResumePassesItsArguments checks that chat resume passes the argument
// and an empty working directory to the wired function.
func TestChatResumePassesItsArguments(t *testing.T) {
	a, stdout, stderr, stub := newChatDispatchApp(t)

	if got := a.runClient(context.Background(), []string{"chat", "resume", "7c9e6679", "--json"}); got != exitOK {
		t.Fatalf("run(chat resume) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if len(stub.resumeCalls) != 1 {
		t.Fatalf("chatResume calls = %d, want 1", len(stub.resumeCalls))
	}
	call := stub.resumeCalls[0]
	if call.nameOrID != "7c9e6679" {
		t.Errorf("nameOrID = %q, want %q", call.nameOrID, "7c9e6679")
	}
	if call.io.WorkDir != "" {
		t.Errorf("WorkDir = %q, want empty", call.io.WorkDir)
	}
	if !call.io.JSON {
		t.Error("JSON = false, want true")
	}
	if stdout.Len() != 0 || stderr.Len() != 0 {
		t.Errorf("output = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
	}
}

// TestChatListPassesItsWriters checks that chat list passes the app's stdout and
// stderr to the wired function.
func TestChatListPassesItsWriters(t *testing.T) {
	a, _, stderr, stub := newChatDispatchApp(t)

	if got := a.runClient(context.Background(), []string{"chat", "list"}); got != exitOK {
		t.Fatalf("run(chat list) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if stub.listCalls != 1 {
		t.Fatalf("chatList calls = %d, want 1", stub.listCalls)
	}
	if stub.listStdout != a.stdout || stub.listStderr != a.stderr {
		t.Error("the writers passed are not the app's stdout and stderr")
	}
	if stub.listAsJSON {
		t.Error("asJSON = true without --json, want false")
	}
}

// TestChatListPassesTheJSONChoice checks that chat list --json tells the wired
// function to write the JSON document.
func TestChatListPassesTheJSONChoice(t *testing.T) {
	a, _, stderr, stub := newChatDispatchApp(t)

	if got := a.runClient(context.Background(), []string{"chat", "list", "--json"}); got != exitOK {
		t.Fatalf("run(chat list --json) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if stub.listCalls != 1 || !stub.listAsJSON {
		t.Fatalf("chatList calls = %d, asJSON %v, want one call and true", stub.listCalls, stub.listAsJSON)
	}
}

func testListed(name, id string, running bool, created time.Time) chat.Listed {
	return chat.Listed{Session: chat.Session{Name: name, ID: id, CreatedAt: created}, Running: running}
}

// TestWriteChatListJSONDocument checks the document's exact bytes and that it
// is one object with nothing following it.
func TestWriteChatListJSONDocument(t *testing.T) {
	listed := []chat.Listed{
		testListed("alice", "id-alice", true, time.Date(2026, 12, 9, 8, 7, 6, 0, time.UTC)),
		testListed("bob", "id-bob", false, time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)),
	}

	var out bytes.Buffer
	if err := writeChatListJSON(&out, listed); err != nil {
		t.Fatalf("writeChatListJSON: %v", err)
	}
	want := `{"format":1,"sessions":[{"name":"alice","id":"id-alice","running":true,"created_at":"2026-12-09T08:07:06Z"},{"name":"bob","id":"id-bob","running":false,"created_at":"2025-01-02T03:04:05Z"}]}` + "\n"
	if got := out.String(); got != want {
		t.Fatalf("document = %q, want %q", got, want)
	}

	dec := json.NewDecoder(strings.NewReader(out.String()))
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		t.Fatalf("decode the document: %v", err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		t.Fatalf("something follows the document: %v", err)
	}
}

// TestWriteChatListJSONEmptyDocument checks that an empty store gives an empty
// array, never null.
func TestWriteChatListJSONEmptyDocument(t *testing.T) {
	var out bytes.Buffer
	if err := writeChatListJSON(&out, nil); err != nil {
		t.Fatalf("writeChatListJSON: %v", err)
	}
	if got, want := out.String(), `{"format":1,"sessions":[]}`+"\n"; got != want {
		t.Fatalf("document = %q, want %q", got, want)
	}
}

// TestWriteChatListJSONEscapesControlCharacters checks that a control or
// format character survives exactly and reaches the terminal escaped.
func TestWriteChatListJSONEscapesControlCharacters(t *testing.T) {
	sep := string(rune(0x2028))
	listed := []chat.Listed{
		testListed("ali\x01ce", "id"+sep+"x", true, time.Date(2026, 12, 9, 8, 7, 6, 0, time.UTC)),
	}

	var out bytes.Buffer
	if err := writeChatListJSON(&out, listed); err != nil {
		t.Fatalf("writeChatListJSON: %v", err)
	}
	raw := out.String()
	if strings.ContainsRune(raw, '\x01') || strings.Contains(raw, sep) {
		t.Fatalf("the document carries a raw control or format character: %q", raw)
	}
	if !strings.Contains(raw, `\`+"u0001") || !strings.Contains(raw, `\`+"u2028") {
		t.Fatalf("the document does not escape the characters: %q", raw)
	}

	var doc chatListDocument
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatalf("decode the document: %v", err)
	}
	if got := doc.Sessions[0]; got.Name != "ali\x01ce" || got.ID != "id"+sep+"x" {
		t.Fatalf("decoded entry = %+v, want the characters back exactly", got)
	}
}

// TestRunChatListJSONDocumentFromStore checks the JSON path against a real
// store with one running and one stopped session.
func TestRunChatListJSONDocumentFromStore(t *testing.T) {
	dir, store := openChatStore(t)
	alice, err := store.Create("alice", nil, nil)
	if err != nil {
		t.Fatalf("Create(alice): %v", err)
	}
	t.Cleanup(func() { _ = alice.Close() })
	aliceID := alice.Session().ID
	bob, err := store.Create("bob", nil, nil)
	if err != nil {
		t.Fatalf("Create(bob): %v", err)
	}
	bobID := bob.Session().ID
	if err := bob.Close(); err != nil {
		t.Fatalf("Close(bob): %v", err)
	}

	var stdout, stderr bytes.Buffer
	if err := runChatList(dir, &stdout, &stderr, true); err != nil {
		t.Fatalf("runChatList: %v", err)
	}
	if !strings.HasSuffix(stdout.String(), "\n") || strings.Count(strings.TrimSuffix(stdout.String(), "\n"), "\n") != 0 {
		t.Fatalf("document is not one line: %q", stdout.String())
	}
	var doc chatListDocument
	if err := json.Unmarshal(stdout.Bytes(), &doc); err != nil {
		t.Fatalf("decode the document: %v", err)
	}
	if doc.Format != 1 || len(doc.Sessions) != 2 {
		t.Fatalf("document = %+v, want format 1 and two sessions", doc)
	}
	if got := doc.Sessions[0]; got.Name != "alice" || got.ID != aliceID || !got.Running {
		t.Fatalf("sessions[0] = %+v, want alice %s running", got, aliceID)
	}
	if got := doc.Sessions[1]; got.Name != "bob" || got.ID != bobID || got.Running {
		t.Fatalf("sessions[1] = %+v, want bob %s stopped", got, bobID)
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
}

// TestRunChatListUnreadableSessionKeepsTheDocument checks that an unreadable
// session is reported on stderr while the complete document still goes out.
func TestRunChatListUnreadableSessionKeepsTheDocument(t *testing.T) {
	dir, store := openChatStore(t)
	alice, err := store.Create("alice", nil, nil)
	if err != nil {
		t.Fatalf("Create(alice): %v", err)
	}
	if err := alice.Close(); err != nil {
		t.Fatalf("Close(alice): %v", err)
	}
	aliceID := alice.Session().ID
	zoe, err := store.Create("zoe", nil, nil)
	if err != nil {
		t.Fatalf("Create(zoe): %v", err)
	}
	zoeID := zoe.Session().ID
	if err := zoe.Close(); err != nil {
		t.Fatalf("Close(zoe): %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, zoeID, "session.json"), []byte(`{"format":1`), 0o600); err != nil {
		t.Fatalf("corrupt the session file: %v", err)
	}

	var stdout, stderr bytes.Buffer
	if err := runChatList(dir, &stdout, &stderr, true); err != nil {
		t.Fatalf("runChatList: %v", err)
	}
	var doc chatListDocument
	if err := json.Unmarshal(stdout.Bytes(), &doc); err != nil {
		t.Fatalf("decode the document: %v", err)
	}
	if len(doc.Sessions) != 1 || doc.Sessions[0].ID != aliceID {
		t.Fatalf("document = %+v, want alice %s only", doc, aliceID)
	}
	wantPrefix := "cannot read chat session " + zoeID + ": "
	if !strings.HasPrefix(stderr.String(), wantPrefix) {
		t.Fatalf("stderr = %q, want a prefix %q", stderr.String(), wantPrefix)
	}
	if strings.Count(stderr.String(), "\n") != 1 {
		t.Fatalf("stderr = %q, want one line", stderr.String())
	}
}

// TestRunChatListOpenFailureWritesNothing checks that an unopenable store
// fails both forms with the same error and no output.
func TestRunChatListOpenFailureWritesNothing(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "chat")
	if err := os.Mkdir(dir, 0o750); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if err := os.Chmod(dir, 0o750); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	want := dir + " must not be accessible to other accounts; fix it with chmod 700 " + dir

	for _, asJSON := range []bool{false, true} {
		var stdout, stderr bytes.Buffer
		err := runChatList(dir, &stdout, &stderr, asJSON)
		if err == nil || err.Error() != want {
			t.Fatalf("runChatList(asJSON=%v) = %v, want %q", asJSON, err, want)
		}
		if stdout.Len() != 0 || stderr.Len() != 0 {
			t.Fatalf("runChatList(asJSON=%v) wrote %q and %q, want nothing", asJSON, stdout.String(), stderr.String())
		}
	}
}

// TestRunChatListTextOutputIsUnchanged checks that the text form matches
// chat.List byte for byte.
func TestRunChatListTextOutputIsUnchanged(t *testing.T) {
	dir, store := openChatStore(t)
	for _, name := range []string{"alice", "bob"} {
		running, err := store.Create(name, nil, nil)
		if err != nil {
			t.Fatalf("Create(%s): %v", name, err)
		}
		if err := running.Close(); err != nil {
			t.Fatalf("Close(%s): %v", name, err)
		}
	}

	var gotOut, gotErr, wantOut, wantErr bytes.Buffer
	if err := runChatList(dir, &gotOut, &gotErr, false); err != nil {
		t.Fatalf("runChatList: %v", err)
	}
	if err := chat.List(dir, &wantOut, &wantErr); err != nil {
		t.Fatalf("chat.List: %v", err)
	}
	if gotOut.String() != wantOut.String() || gotErr.String() != wantErr.String() {
		t.Fatalf("runChatList wrote %q and %q, want chat.List's %q and %q",
			gotOut.String(), gotErr.String(), wantOut.String(), wantErr.String())
	}
}

// TestChatListHelpDescribesTheJSONFlag checks the flag's help text.
func TestChatListHelpDescribesTheJSONFlag(t *testing.T) {
	a, stdout, stderr, _ := newChatDispatchApp(t)

	if got := a.runClient(context.Background(), []string{"chat", "list", "--help"}); got != exitOK {
		t.Fatalf("run(chat list --help) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if !strings.Contains(stdout.String(), "print the result as one JSON document") {
		t.Fatalf("help does not describe --json:\n%s", stdout.String())
	}
}

func openChatStore(t *testing.T) (string, *chat.Store) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "chat")
	store, err := chat.Open(dir)
	if err != nil {
		t.Fatalf("chat.Open: %v", err)
	}
	return dir, store
}

// TestChatRenamePassesItsArguments checks that chat rename passes both names to
// the wired function.
func TestChatRenamePassesItsArguments(t *testing.T) {
	a, _, stderr, stub := newChatDispatchApp(t)

	if got := a.runClient(context.Background(), []string{"chat", "rename", "old", "new"}); got != exitOK {
		t.Fatalf("run(chat rename) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if len(stub.renameCalls) != 1 {
		t.Fatalf("chatRename calls = %d, want 1", len(stub.renameCalls))
	}
	if got := stub.renameCalls[0]; got.nameOrID != "old" || got.newName != "new" {
		t.Errorf("rename(%q, %q), want (%q, %q)", got.nameOrID, got.newName, "old", "new")
	}
}

// TestChatDeletePassesItsArgument checks that chat delete passes the argument to
// the wired function.
func TestChatDeletePassesItsArgument(t *testing.T) {
	a, _, stderr, stub := newChatDispatchApp(t)

	if got := a.runClient(context.Background(), []string{"chat", "delete", "alice"}); got != exitOK {
		t.Fatalf("run(chat delete) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if len(stub.deleteCalls) != 1 || stub.deleteCalls[0] != "alice" {
		t.Fatalf("chatDelete calls = %v, want [alice]", stub.deleteCalls)
	}
}

// TestChatUsageErrorsExitTwo checks that a wrong argument count and a flag on a
// command that does not take it are usage errors and call nothing.
func TestChatUsageErrorsExitTwo(t *testing.T) {
	cases := [][]string{
		{"chat", "new"},
		{"chat", "new", "a", "b"},
		{"chat", "resume"},
		{"chat", "list", "x"},
		{"chat", "list", "--json", "x"},
		{"chat", "rename", "a"},
		{"chat", "rename", "a", "b", "c"},
		{"chat", "delete"},
		{"chat", "new", "a", "--bogus"},
		{"chat", "resume", "a", "--topic", "t1"},
	}
	for _, args := range cases {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			a, stdout, stderr, stub := newChatDispatchApp(t)

			if got := a.runClient(context.Background(), args); got != exitUsage {
				t.Fatalf("run(%v) = %d, want %d (stderr %q)", args, got, exitUsage, stderr.String())
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if len(stub.newCalls) != 0 || len(stub.resumeCalls) != 0 || stub.listCalls != 0 ||
				len(stub.renameCalls) != 0 || len(stub.deleteCalls) != 0 {
				t.Errorf("a wired function was called on a usage error: %+v", stub)
			}
		})
	}
}

// TestChatPlainErrorExitsOneAndIsPrinted checks that an error returned by a
// wired function exits 1 as "peers chat <sub>: <text>".
func TestChatPlainErrorExitsOneAndIsPrinted(t *testing.T) {
	a, stdout, stderr, stub := newChatDispatchApp(t)
	stub.newErr = errors.New("cannot create chat session")

	if got := a.runClient(context.Background(), []string{"chat", "new", "alice"}); got != exitFailure {
		t.Fatalf("run(chat new) = %d, want %d", got, exitFailure)
	}
	if want := "peers chat new: cannot create chat session\n"; stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
}

// TestChatReportedErrorExitsOneSilently checks that a reported error exits 1
// without anything more on either stream.
func TestChatReportedErrorExitsOneSilently(t *testing.T) {
	a, stdout, stderr, stub := newChatDispatchApp(t)
	stub.resumeErr = &exitError{code: exitFailure}

	if got := a.runClient(context.Background(), []string{"chat", "resume", "alice"}); got != exitFailure {
		t.Fatalf("run(chat resume) = %d, want %d", got, exitFailure)
	}
	if stderr.Len() != 0 || stdout.Len() != 0 {
		t.Fatalf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
	}
}

// TestChatWithoutSubcommandPrintsHelp checks that bare chat prints its usage as
// a usage error, as the other parent commands do.
func TestChatWithoutSubcommandPrintsHelp(t *testing.T) {
	a, stdout, stderr, _ := newChatDispatchApp(t)

	if got := a.runClient(context.Background(), []string{"chat"}); got != exitUsage {
		t.Fatalf("run(chat) = %d, want %d", got, exitUsage)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	for _, want := range []string{"Usage:", "peers chat [command]", "new", "resume", "list", "rename", "delete"} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("usage does not contain %q:\n%s", want, stderr.String())
		}
	}
}

// TestChatHelpDescribesTheClient checks that chat --help prints the command's
// description and its subcommands.
func TestChatHelpDescribesTheClient(t *testing.T) {
	a, stdout, stderr, _ := newChatDispatchApp(t)

	if got := a.runClient(context.Background(), []string{"chat", "--help"}); got != exitOK {
		t.Fatalf("run(chat --help) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	for _, want := range []string{"runs a chat session as an agent", "new", "resume", "list", "rename", "delete"} {
		if !strings.Contains(stdout.String(), want) {
			t.Errorf("help does not contain %q:\n%s", want, stdout.String())
		}
	}
}

// TestChatGroupSitsBetweenPairingAndInstallation checks the help listing
// places the Messaging group after Pairing and before Relays and Installation.
func TestChatGroupSitsBetweenPairingAndInstallation(t *testing.T) {
	a, stdout, _, _ := newChatDispatchApp(t)

	if got := a.runClient(context.Background(), []string{"-h"}); got != exitOK {
		t.Fatalf("run(-h) = %d, want %d", got, exitOK)
	}
	out := stdout.String()
	pairing := strings.Index(out, "Pairing:")
	messaging := strings.Index(out, "Messaging:")
	relays := strings.Index(out, "Relays:")
	install := strings.Index(out, "Installation:")
	if pairing < 0 || messaging < 0 || relays < 0 || install < 0 {
		t.Fatalf("help does not list the groups:\n%s", out)
	}
	if pairing >= messaging || messaging >= relays || relays >= install {
		t.Errorf("group order is Pairing %d, Messaging %d, Relays %d, Installation %d", pairing, messaging, relays, install)
	}
	underMessaging := false
	for _, line := range strings.Split(out[messaging:relays], "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "chat ") {
			underMessaging = true
		}
	}
	if !underMessaging {
		t.Errorf("the Messaging group does not list chat:\n%s", out[messaging:relays])
	}
}
