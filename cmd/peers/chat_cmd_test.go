package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"reflect"
	"strings"
	"testing"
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
	a.deps.chatList = func(out, errOut io.Writer) error {
		stub.listCalls++
		stub.listStdout = out
		stub.listStderr = errOut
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
// working directory, the flag and the app's streams to the wired function.
func TestChatNewPassesItsArguments(t *testing.T) {
	for _, tc := range []struct {
		args []string
		json bool
	}{
		{args: []string{"new", "alice"}},
		{args: []string{"new", "alice", "--json"}, json: true},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			a, stdout, stderr, stub := newChatDispatchApp(t)

			if got := a.run(context.Background(), append([]string{"chat"}, tc.args...)); got != exitOK {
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
// --topic flag and passes the topics to the wired function in order.
func TestChatNewAcceptsTopicFlags(t *testing.T) {
	a, stdout, stderr, stub := newChatDispatchApp(t)

	args := []string{"chat", "new", "alice", "--topic", "t1", "--topic", "a,b", "--topic", "t1"}
	if got := a.run(context.Background(), args); got != exitOK {
		t.Fatalf("run(%v) = %d, want %d (stderr %q)", args, got, exitOK, stderr.String())
	}
	if len(stub.newCalls) != 1 {
		t.Fatalf("chatNew calls = %d, want 1", len(stub.newCalls))
	}
	if want := []string{"t1", "a,b", "t1"}; !reflect.DeepEqual(stub.newCalls[0].io.Topics, want) {
		t.Errorf("Topics = %v, want %v", stub.newCalls[0].io.Topics, want)
	}
	if stdout.Len() != 0 || stderr.Len() != 0 {
		t.Errorf("output = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
	}
}

// TestChatResumePassesItsArguments checks that chat resume passes the argument
// and an empty working directory to the wired function.
func TestChatResumePassesItsArguments(t *testing.T) {
	a, stdout, stderr, stub := newChatDispatchApp(t)

	if got := a.run(context.Background(), []string{"chat", "resume", "7c9e6679", "--json"}); got != exitOK {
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

	if got := a.run(context.Background(), []string{"chat", "list"}); got != exitOK {
		t.Fatalf("run(chat list) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if stub.listCalls != 1 {
		t.Fatalf("chatList calls = %d, want 1", stub.listCalls)
	}
	if stub.listStdout != a.stdout || stub.listStderr != a.stderr {
		t.Error("the writers passed are not the app's stdout and stderr")
	}
}

// TestChatRenamePassesItsArguments checks that chat rename passes both names to
// the wired function.
func TestChatRenamePassesItsArguments(t *testing.T) {
	a, _, stderr, stub := newChatDispatchApp(t)

	if got := a.run(context.Background(), []string{"chat", "rename", "old", "new"}); got != exitOK {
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

	if got := a.run(context.Background(), []string{"chat", "delete", "alice"}); got != exitOK {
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
		{"chat", "rename", "a"},
		{"chat", "rename", "a", "b", "c"},
		{"chat", "delete"},
		{"chat", "new", "a", "--bogus"},
		{"chat", "resume", "a", "--topic", "t1"},
		{"chat", "list", "--json"},
	}
	for _, args := range cases {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			a, stdout, stderr, stub := newChatDispatchApp(t)

			if got := a.run(context.Background(), args); got != exitUsage {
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

	if got := a.run(context.Background(), []string{"chat", "new", "alice"}); got != exitFailure {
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

	if got := a.run(context.Background(), []string{"chat", "resume", "alice"}); got != exitFailure {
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

	if got := a.run(context.Background(), []string{"chat"}); got != exitUsage {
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

	if got := a.run(context.Background(), []string{"chat", "--help"}); got != exitOK {
		t.Fatalf("run(chat --help) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	for _, want := range []string{"runs a chat session as an agent", "new", "resume", "list", "rename", "delete"} {
		if !strings.Contains(stdout.String(), want) {
			t.Errorf("help does not contain %q:\n%s", want, stdout.String())
		}
	}
}

// TestChatGroupSitsBetweenLocalBrokerAndInstallation checks the help listing
// places the Messaging group after Local Broker and before Installation.
func TestChatGroupSitsBetweenLocalBrokerAndInstallation(t *testing.T) {
	a, stdout, _, _ := newChatDispatchApp(t)

	if got := a.run(context.Background(), []string{"-h"}); got != exitOK {
		t.Fatalf("run(-h) = %d, want %d", got, exitOK)
	}
	out := stdout.String()
	local := strings.Index(out, "Local Broker:")
	messaging := strings.Index(out, "Messaging:")
	install := strings.Index(out, "Installation:")
	if local < 0 || messaging < 0 || install < 0 {
		t.Fatalf("help does not list the groups:\n%s", out)
	}
	if local >= messaging || messaging >= install {
		t.Errorf("group order is Local Broker %d, Messaging %d, Installation %d", local, messaging, install)
	}
	underMessaging := false
	for _, line := range strings.Split(out[messaging:install], "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "chat ") {
			underMessaging = true
		}
	}
	if !underMessaging {
		t.Errorf("the Messaging group does not list chat:\n%s", out[messaging:install])
	}
}
