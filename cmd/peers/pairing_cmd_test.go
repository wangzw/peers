package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
)

func pairingCalls(s *termcmdStub) int {
	return len(s.pairingKeyCalls) + len(s.peerListCalls) +
		len(s.peerConnectCalls) + len(s.peerRedialCalls) + len(s.peerDisconnectCalls) +
		len(s.cardExportCalls) + len(s.peerAddCalls)
}

func usageDiagnostic(path, reason string) string {
	return path + ": " + reason + "\nRun '" + path + " --help' for usage.\n"
}

func findCommand(t *testing.T, a *app, path ...string) *cobra.Command {
	t.Helper()
	cmd, _, err := newClientRoot(a).Find(path)
	if err != nil {
		t.Fatalf("find %q: %v", path, err)
	}
	if cmd.Name() != path[len(path)-1] {
		t.Fatalf("find %q reached %q", path, cmd.CommandPath())
	}
	return cmd
}

// TestTopLevelUsageListsPairingCommands checks that the top-level help lists the
// pairing commands.
func TestTopLevelUsageListsPairingCommands(t *testing.T) {
	a, stdout, stderr := newTermcmdApp(&termcmdStub{})

	if got := a.runClient(context.Background(), []string{"--help"}); got != exitOK {
		t.Fatalf("run(--help) = %d, want %d", got, exitOK)
	}
	for _, want := range []string{"Pairing:", "broker", "key"} {
		if !strings.Contains(stdout.String(), want) {
			t.Errorf("usage does not mention %q:\n%s", want, stdout.String())
		}
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
}

// TestPairingKeyCreateCallsRunner checks that key create reaches the runner with
// the standard output writer.
func TestPairingKeyCreateCallsRunner(t *testing.T) {
	stub := &termcmdStub{}
	a, stdout, stderr := newTermcmdApp(stub)

	if got := a.runClient(context.Background(), []string{"key", "create"}); got != exitOK {
		t.Fatalf("run(key create) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if len(stub.pairingKeyCalls) != 1 {
		t.Fatalf("runPairingKey called %d times, want 1", len(stub.pairingKeyCalls))
	}
	if stub.pairingKeyCalls[0] != stdout {
		t.Fatalf("runPairingKey got writer %T, want app.stdout", stub.pairingKeyCalls[0])
	}
	if stdout.Len() != 0 || stderr.Len() != 0 {
		t.Fatalf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
	}
}

// TestPeerListCallsRunner checks that broker list reaches the runner with the
// standard output writer.
func TestPeerListCallsRunner(t *testing.T) {
	stub := &termcmdStub{}
	a, stdout, stderr := newTermcmdApp(stub)

	if got := a.runClient(context.Background(), []string{"broker", "list"}); got != exitOK {
		t.Fatalf("run(broker list) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if len(stub.peerListCalls) != 1 {
		t.Fatalf("runPeerList called %d times, want 1", len(stub.peerListCalls))
	}
	if stub.peerListCalls[0] != stdout {
		t.Fatalf("runPeerList got writer %T, want app.stdout", stub.peerListCalls[0])
	}
	if stdout.Len() != 0 || stderr.Len() != 0 {
		t.Fatalf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
	}
}

// TestPeerListJSONFlag checks that broker list registers --json with its help
// text and passes it to the runner as true and false.
func TestPeerListJSONFlag(t *testing.T) {
	stub := &termcmdStub{}
	a, _, _ := newTermcmdApp(stub)

	cmd := findCommand(t, a, "broker", "list")
	flag := cmd.Flags().Lookup("json")
	if flag == nil {
		t.Fatal("broker list has no --json flag")
	}
	if flag.Usage != "print the result as one JSON document" {
		t.Errorf("--json usage = %q, want the shared help text", flag.Usage)
	}

	for _, tc := range []struct {
		args []string
		want bool
	}{
		{[]string{"broker", "list"}, false},
		{[]string{"broker", "list", "--json"}, true},
	} {
		stub := &termcmdStub{}
		a, stdout, stderr := newTermcmdApp(stub)
		if got := a.runClient(context.Background(), tc.args); got != exitOK {
			t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, got, exitOK, stderr.String())
		}
		if len(stub.peerListJSON) != 1 {
			t.Fatalf("runPeerList called %d times, want 1", len(stub.peerListJSON))
		}
		if stub.peerListJSON[0] != tc.want {
			t.Errorf("run(%q) reached the runner with asJSON %v, want %v", tc.args, stub.peerListJSON[0], tc.want)
		}
		if stdout.Len() != 0 || stderr.Len() != 0 {
			t.Errorf("run(%q) wrote stdout %q and stderr %q, want both empty", tc.args, stdout.String(), stderr.String())
		}
	}
}

// TestPeerConnectCallsRunner checks that broker connect passes the address, key
// and alias to the runner in either flag order.
func TestPeerConnectCallsRunner(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want peerConnectCall
	}{
		{
			name: "address before flags",
			args: []string{"broker", "connect", "peer.example:17443", "--key", "secret"},
			want: peerConnectCall{address: "peer.example:17443", key: "secret"},
		},
		{
			name: "flags before address",
			args: []string{"broker", "connect", "--key", "secret", "peer.example:17443"},
			want: peerConnectCall{address: "peer.example:17443", key: "secret"},
		},
		{
			name: "equals form",
			args: []string{"broker", "connect", "peer.example:17443", "--key=secret"},
			want: peerConnectCall{address: "peer.example:17443", key: "secret"},
		},
		{
			name: "hostname form",
			args: []string{"broker", "connect", "web(peer.example:17443)", "--key=secret"},
			want: peerConnectCall{address: "web(peer.example:17443)", key: "secret"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{}
			a, stdout, stderr := newTermcmdApp(stub)

			if got := a.runClient(context.Background(), tc.args); got != exitOK {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, got, exitOK, stderr.String())
			}
			if len(stub.peerConnectCalls) != 1 {
				t.Fatalf("runPeerConnect called %d times, want 1", len(stub.peerConnectCalls))
			}
			got := stub.peerConnectCalls[0]
			if got.address != tc.want.address || got.key != tc.want.key {
				t.Fatalf("runPeerConnect got (%q, %q), want (%q, %q)",
					got.address, got.key, tc.want.address, tc.want.key)
			}
			if got.out != stdout {
				t.Fatalf("runPeerConnect got writer %T, want app.stdout", got.out)
			}
			if stdout.Len() != 0 || stderr.Len() != 0 {
				t.Fatalf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
			}
		})
	}
}

// TestPeerConnectLinkNotEstablishedExitsOne checks that a link that failed or is
// not up yet exits 1 without repeating the written result on standard error,
// with and without --json.
func TestPeerConnectLinkNotEstablishedExitsOne(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"without --json", []string{"broker", "connect", "peer.example:17443", "--key", "secret"}},
		{"with --json", []string{"broker", "connect", "peer.example:17443", "--key", "secret", "--json"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{peerConnectErr: termcmd.ErrLinkNotEstablished}
			a, stdout, stderr := newTermcmdApp(stub)

			if got := a.runClient(context.Background(), tc.args); got != exitFailure {
				t.Fatalf("run(%q) = %d, want %d", tc.args, got, exitFailure)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestPeerConnectClassifiesAddressOrPeer checks that an argument that parses
// as an address reaches the pairing form, while any other argument names a
// paired peer and reaches the redial form.
func TestPeerConnectClassifiesAddressOrPeer(t *testing.T) {
	const relayAddress = "relay://relay.example:443/0123456789abcdefghjkmnpqrstvwxyz"
	cases := []struct {
		name       string
		args       []string
		want       *peerConnectCall
		wantRedial *peerRedialCall
	}{
		{
			name:       "alias reaches redial",
			args:       []string{"broker", "connect", "hostB"},
			wantRedial: &peerRedialCall{broker: "hostB"},
		},
		{
			name:       "fingerprint prefix reaches redial",
			args:       []string{"broker", "connect", "07070707"},
			wantRedial: &peerRedialCall{broker: "07070707"},
		},
		{
			name:       "peer with JSON",
			args:       []string{"broker", "connect", "hostB", "--json"},
			wantRedial: &peerRedialCall{broker: "hostB", json: true},
		},
		{
			name:       "malformed host:port reaches redial",
			args:       []string{"broker", "connect", "host:"},
			wantRedial: &peerRedialCall{broker: "host:"},
		},
		{
			name: "host:port reaches pairing",
			args: []string{"broker", "connect", "peer.example:17443", "--key", "secret"},
			want: &peerConnectCall{address: "peer.example:17443", key: "secret"},
		},
		{
			name: "relay address reaches pairing",
			args: []string{"broker", "connect", relayAddress, "--key", "secret"},
			want: &peerConnectCall{address: relayAddress, key: "secret"},
		},
		{
			name: "name(host:port) reaches pairing",
			args: []string{"broker", "connect", "web(peer.example:17443)", "--key=secret"},
			want: &peerConnectCall{address: "web(peer.example:17443)", key: "secret"},
		},
		{
			name: "name(relay address) reaches pairing",
			args: []string{"broker", "connect", "web(" + relayAddress + ")", "--key", "secret"},
			want: &peerConnectCall{address: "web(" + relayAddress + ")", key: "secret"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{}
			a, stdout, stderr := newTermcmdApp(stub)

			if got := a.runClient(context.Background(), tc.args); got != exitOK {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, got, exitOK, stderr.String())
			}
			if len(stub.peerConnectCalls) != (btoi(tc.want != nil)) {
				t.Fatalf("runPeerConnect called %d times, want %d", len(stub.peerConnectCalls), btoi(tc.want != nil))
			}
			if len(stub.peerRedialCalls) != (btoi(tc.wantRedial != nil)) {
				t.Fatalf("runPeerRedial called %d times, want %d", len(stub.peerRedialCalls), btoi(tc.wantRedial != nil))
			}
			if tc.want != nil {
				got := stub.peerConnectCalls[0]
				if got.address != tc.want.address || got.key != tc.want.key || got.json != tc.want.json {
					t.Errorf("runPeerConnect got %+v, want %+v", got, *tc.want)
				}
				if got.out != stdout {
					t.Errorf("runPeerConnect got writer %T, want app.stdout", got.out)
				}
			}
			if tc.wantRedial != nil {
				got := stub.peerRedialCalls[0]
				if got.broker != tc.wantRedial.broker || got.json != tc.wantRedial.json {
					t.Errorf("runPeerRedial got %+v, want %+v", got, *tc.wantRedial)
				}
				if got.out != stdout {
					t.Errorf("runPeerRedial got writer %T, want app.stdout", got.out)
				}
			}
			if stdout.Len() != 0 || stderr.Len() != 0 {
				t.Fatalf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
			}
		})
	}
}

func btoi(ok bool) int {
	if ok {
		return 1
	}
	return 0
}

// TestPeerRedialLinkNotEstablishedExitsOne checks that a redial whose link
// failed or is not up yet exits 1 without repeating the written result on
// standard error, with and without --json.
func TestPeerRedialLinkNotEstablishedExitsOne(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"without --json", []string{"broker", "connect", "hostB"}},
		{"with --json", []string{"broker", "connect", "hostB", "--json"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{peerRedialErr: termcmd.ErrLinkNotEstablished}
			a, stdout, stderr := newTermcmdApp(stub)

			if got := a.runClient(context.Background(), tc.args); got != exitFailure {
				t.Fatalf("run(%q) = %d, want %d", tc.args, got, exitFailure)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestPeerRedialErrorExitsOne checks that a redial error writes one line and
// exits 1.
func TestPeerRedialErrorExitsOne(t *testing.T) {
	stub := &termcmdStub{peerRedialErr: errors.New("not_found: no peer Broker has the alias or fingerprint \"nosuchpeer\"")}
	a, stdout, stderr := newTermcmdApp(stub)

	if got := a.runClient(context.Background(), []string{"broker", "connect", "nosuchpeer"}); got != exitFailure {
		t.Fatalf("run(broker connect nosuchpeer) = %d, want %d", got, exitFailure)
	}
	want := "peers broker connect: not_found: no peer Broker has the alias or fingerprint \"nosuchpeer\"\n"
	if stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	if len(stub.peerRedialCalls) != 1 || stub.peerRedialCalls[0].broker != "nosuchpeer" {
		t.Fatalf("runPeerRedial calls = %+v, want one for nosuchpeer", stub.peerRedialCalls)
	}
}

// TestPeerConnectJSONFlag checks that broker connect registers --json with its
// help text and passes it to the runner as true and false.
func TestPeerConnectJSONFlag(t *testing.T) {
	stub := &termcmdStub{}
	a, _, _ := newTermcmdApp(stub)

	cmd := findCommand(t, a, "broker", "connect")
	flag := cmd.Flags().Lookup("json")
	if flag == nil {
		t.Fatal("broker connect has no --json flag")
	}
	if flag.Usage != "print the result as one JSON document" {
		t.Errorf("--json usage = %q, want the shared help text", flag.Usage)
	}

	for _, tc := range []struct {
		args []string
		want bool
	}{
		{[]string{"broker", "connect", "peer.example:17443", "--key", "secret"}, false},
		{[]string{"broker", "connect", "peer.example:17443", "--key", "secret", "--json"}, true},
	} {
		stub := &termcmdStub{}
		a, _, stderr := newTermcmdApp(stub)
		if got := a.runClient(context.Background(), tc.args); got != exitOK {
			t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, got, exitOK, stderr.String())
		}
		if len(stub.peerConnectCalls) != 1 {
			t.Fatalf("runPeerConnect called %d times, want 1", len(stub.peerConnectCalls))
		}
		if stub.peerConnectCalls[0].json != tc.want {
			t.Errorf("run(%q) reached the runner with asJSON %v, want %v", tc.args, stub.peerConnectCalls[0].json, tc.want)
		}
	}
}

// TestPeerConnectRejectsSingleDashKey checks that -key is a usage error and the
// runner is not reached.
func TestPeerConnectRejectsSingleDashKey(t *testing.T) {
	stub := &termcmdStub{}
	a, stdout, stderr := newTermcmdApp(stub)

	if got := a.runClient(context.Background(), []string{"broker", "connect", "-key", "secret", "peer.example:17443"}); got != exitUsage {
		t.Fatalf("run(broker connect -key …) = %d, want %d (stderr %q)", got, exitUsage, stderr.String())
	}
	if len(stub.peerConnectCalls) != 0 {
		t.Fatalf("runPeerConnect called %d times, want 0", len(stub.peerConnectCalls))
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	if !strings.Contains(stderr.String(), "-key") {
		t.Fatalf("stderr = %q, want it to name the rejected option", stderr.String())
	}
}

// TestPeerDisconnectCallsRunner checks that broker disconnect passes the broker
// name to the runner.
func TestPeerDisconnectCallsRunner(t *testing.T) {
	stub := &termcmdStub{}
	a, stdout, stderr := newTermcmdApp(stub)

	if got := a.runClient(context.Background(), []string{"broker", "disconnect", "web"}); got != exitOK {
		t.Fatalf("run(broker disconnect) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if len(stub.peerDisconnectCalls) != 1 {
		t.Fatalf("runPeerDisconnect called %d times, want 1", len(stub.peerDisconnectCalls))
	}
	if stub.peerDisconnectCalls[0] != "web" {
		t.Fatalf("runPeerDisconnect broker = %q, want web", stub.peerDisconnectCalls[0])
	}
	if stub.peerDisconnectOut[0] != stdout {
		t.Fatalf("runPeerDisconnect got writer %T, want app.stdout", stub.peerDisconnectOut[0])
	}
	if stdout.Len() != 0 || stderr.Len() != 0 {
		t.Fatalf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
	}
}

// TestBrokerDisconnectCompletionListsPairedBrokers checks that the disconnect
// argument completes with the aliases and fingerprints the Broker reports.
func TestBrokerDisconnectCompletionListsPairedBrokers(t *testing.T) {
	names := []string{"web", strings.Repeat("ab", 32)}
	stub := &termcmdStub{peerNames: names}
	a, _, _ := newTermcmdApp(stub)
	disconnect := findCommand(t, a, "broker", "disconnect")

	got, directive := disconnect.ValidArgsFunction(disconnect, nil, "")
	if stub.peerNamesCalls != 1 {
		t.Fatalf("peerNames called %d times, want 1", stub.peerNamesCalls)
	}
	if !slices.Equal(got, names) {
		t.Fatalf("completions = %q, want %q", got, names)
	}
	if directive != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("directive = %v, want NoFileComp", directive)
	}
}

// TestBrokerDisconnectCompletionOmitsCandidatesOnError checks that a Broker that
// cannot be queried yields no candidates and writes no error.
func TestBrokerDisconnectCompletionOmitsCandidatesOnError(t *testing.T) {
	stub := &termcmdStub{peerNamesErr: errors.New("cannot reach the Broker")}
	a, _, stderr := newTermcmdApp(stub)
	disconnect := findCommand(t, a, "broker", "disconnect")

	got, directive := disconnect.ValidArgsFunction(disconnect, nil, "")
	if len(got) != 0 {
		t.Fatalf("completions = %q, want none", got)
	}
	if directive != cobra.ShellCompDirectiveNoFileComp {
		t.Fatalf("directive = %v, want NoFileComp", directive)
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
}

// TestPairingCommandErrorsExitOne checks that a runtime error on the broker and
// key commands writes one line and exits 1.
func TestPairingCommandErrorsExitOne(t *testing.T) {
	errDenied := errors.New("permission_denied: not allowed")
	cases := []struct {
		name    string
		args    []string
		command string
		prepare func(*termcmdStub)
	}{
		{
			name: "key create", args: []string{"key", "create"}, command: "key create",
			prepare: func(s *termcmdStub) { s.pairingKeyErr = errDenied },
		},
		{
			name: "broker list", args: []string{"broker", "list"}, command: "broker list",
			prepare: func(s *termcmdStub) { s.peerListErr = errDenied },
		},
		{
			name: "broker connect", args: []string{"broker", "connect", "a:1", "--key", "k"}, command: "broker connect",
			prepare: func(s *termcmdStub) { s.peerConnectErr = errDenied },
		},
		{
			name: "broker disconnect", args: []string{"broker", "disconnect", "web"}, command: "broker disconnect",
			prepare: func(s *termcmdStub) { s.peerDisconnectErr = errDenied },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{}
			tc.prepare(stub)
			a, stdout, stderr := newTermcmdApp(stub)

			if got := a.runClient(context.Background(), tc.args); got != exitFailure {
				t.Fatalf("run(%q) = %d, want %d", tc.args, got, exitFailure)
			}
			if want := "peers " + tc.command + ": permission_denied: not allowed\n"; stderr.String() != want {
				t.Fatalf("stderr = %q, want %q", stderr.String(), want)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
		})
	}
}

// TestPairingUsageErrors checks the usage diagnostic for each malformed broker
// and key invocation.
func TestPairingUsageErrors(t *testing.T) {
	cases := []struct {
		name       string
		args       []string
		wantStderr string
		wantUsage  string
	}{
		{
			name:      "key without verb",
			args:      []string{"key"},
			wantUsage: "peers key",
		},
		{
			name:       "key unknown verb",
			args:       []string{"key", "bogus"},
			wantStderr: usageDiagnostic("peers key", `unknown command "bogus" for "peers key"`),
		},
		{
			name:       "key create extra argument",
			args:       []string{"key", "create", "x"},
			wantStderr: usageDiagnostic("peers key create", `unexpected argument "x"`),
		},
		{
			name:      "broker without verb",
			args:      []string{"broker"},
			wantUsage: "peers broker",
		},
		{
			name:       "broker unknown verb",
			args:       []string{"broker", "bogus"},
			wantStderr: usageDiagnostic("peers broker", `unknown command "bogus" for "peers broker"`),
		},
		{
			name:       "broker list extra argument",
			args:       []string{"broker", "list", "x"},
			wantStderr: usageDiagnostic("peers broker list", `unexpected argument "x"`),
		},
		{
			name:       "broker list --json with an extra argument",
			args:       []string{"broker", "list", "--json", "x"},
			wantStderr: usageDiagnostic("peers broker list", `unexpected argument "x"`),
		},
		{
			name:       "broker connect missing address",
			args:       []string{"broker", "connect", "--key", "k"},
			wantStderr: usageDiagnostic("peers broker connect", "expected <address> or <broker>"),
		},
		{
			name:       "broker connect address without key",
			args:       []string{"broker", "connect", "a:1"},
			wantStderr: usageDiagnostic("peers broker connect", "a pairing key is needed to pair with an address; pass --key <key>"),
		},
		{
			name:       "broker connect address with empty key",
			args:       []string{"broker", "connect", "a:1", "--key="},
			wantStderr: usageDiagnostic("peers broker connect", "a pairing key is needed to pair with an address; pass --key <key>"),
		},
		{
			name:       "broker connect peer with key",
			args:       []string{"broker", "connect", "hostB", "--key", "secret"},
			wantStderr: usageDiagnostic("peers broker connect", "--key pairs with an address; run the command without --key to reach the paired peer hostB"),
		},
		{
			name:       "broker connect peer with empty key flag",
			args:       []string{"broker", "connect", "hostB", "--key="},
			wantStderr: usageDiagnostic("peers broker connect", "--key pairs with an address; run the command without --key to reach the paired peer hostB"),
		},
		{
			name:       "broker connect two addresses",
			args:       []string{"broker", "connect", "a", "b", "--key", "k"},
			wantStderr: usageDiagnostic("peers broker connect", "unexpected positional argument at position 2"),
		},
		{
			name:       "broker connect unknown flag",
			args:       []string{"broker", "connect", "a", "--key", "k", "--bogus"},
			wantStderr: usageDiagnostic("peers broker connect", "unknown flag: --bogus"),
		},
		{
			name:       "broker connect missing key value",
			args:       []string{"broker", "connect", "a", "--key"},
			wantStderr: usageDiagnostic("peers broker connect", "flag needs an argument: --key"),
		},
		{
			name:       "broker connect rejects the removed alias flag",
			args:       []string{"broker", "connect", "a", "--key", "k", "--alias", "web"},
			wantStderr: usageDiagnostic("peers broker connect", "unknown flag: --alias"),
		},
		{
			name:       "broker disconnect missing broker",
			args:       []string{"broker", "disconnect"},
			wantStderr: usageDiagnostic("peers broker disconnect", "expected <broker>"),
		},
		{
			name:       "broker disconnect extra argument",
			args:       []string{"broker", "disconnect", "a", "b"},
			wantStderr: usageDiagnostic("peers broker disconnect", "unexpected positional argument at position 2"),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{}
			a, stdout, stderr := newTermcmdApp(stub)

			if got := a.runClient(context.Background(), tc.args); got != exitUsage {
				t.Fatalf("run(%q) = %d, want %d", tc.args, got, exitUsage)
			}
			if calls := pairingCalls(stub); calls != 0 {
				t.Fatalf("dependencies called %d times, want 0", calls)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			if tc.wantStderr != "" {
				if got := stderr.String(); got != tc.wantStderr {
					t.Fatalf("stderr = %q, want %q", got, tc.wantStderr)
				}
				return
			}
			if !strings.Contains(stderr.String(), "Usage:") || !strings.Contains(stderr.String(), tc.wantUsage) {
				t.Fatalf("stderr = %q, want the %s usage", stderr.String(), tc.wantUsage)
			}
		})
	}
}

// TestPeerConnectExtraArgumentIsNotEchoed checks that a pairing key left out of
// --key is reported by position and not echoed.
func TestPeerConnectExtraArgumentIsNotEchoed(t *testing.T) {
	const key = "ABCD-EFGH-IJKL-MNOP"
	stub := &termcmdStub{}
	a, stdout, stderr := newTermcmdApp(stub)

	if got := a.runClient(context.Background(), []string{"broker", "connect", "a:1", key}); got != exitUsage {
		t.Fatalf("run(broker connect a:1 <key>) = %d, want %d", got, exitUsage)
	}
	if calls := pairingCalls(stub); calls != 0 {
		t.Fatalf("dependencies called %d times, want 0", calls)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	if strings.Contains(stderr.String(), key) {
		t.Fatalf("stderr repeats the extra argument: %q", stderr.String())
	}
	if !strings.Contains(stderr.String(), "position 2") {
		t.Fatalf("stderr = %q, want the position of the extra argument", stderr.String())
	}
}

// TestKeyCreateExpiresIn checks that key create passes the chosen lifetime to
// the runner, leaves it zero when the option is absent, and refuses a malformed
// value as a usage error before the runner is reached.
func TestKeyCreateExpiresIn(t *testing.T) {
	const rule = "a duration greater than 0 and at most 24h, such as 30m, 2h or 24h"
	t.Run("absent", func(t *testing.T) {
		stub := &termcmdStub{}
		a, stdout, stderr := newTermcmdApp(stub)

		if got := a.runClient(context.Background(), []string{"key", "create"}); got != exitOK {
			t.Fatalf("run(key create) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
		}
		if got := stub.pairingKeyLifetimes; len(got) != 1 || got[0] != 0 {
			t.Fatalf("lifetimes = %v, want [0]", got)
		}
		if stdout.Len() != 0 || stderr.Len() != 0 {
			t.Fatalf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
		}
	})

	t.Run("2h", func(t *testing.T) {
		stub := &termcmdStub{}
		a, _, stderr := newTermcmdApp(stub)

		if got := a.runClient(context.Background(), []string{"key", "create", "--expires-in=2h"}); got != exitOK {
			t.Fatalf("run(key create --expires-in=2h) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
		}
		if got := stub.pairingKeyLifetimes; len(got) != 1 || got[0] != 2*time.Hour {
			t.Fatalf("lifetimes = %v, want [2h]", got)
		}
	})

	for _, value := range []string{"-1m", "0s", "24h1s", "abc", ""} {
		t.Run("refused "+value, func(t *testing.T) {
			stub := &termcmdStub{}
			a, stdout, stderr := newTermcmdApp(stub)

			if got := a.runClient(context.Background(), []string{"key", "create", "--expires-in=" + value}); got != exitUsage {
				t.Fatalf("run(key create --expires-in=%q) = %d, want %d", value, got, exitUsage)
			}
			if calls := pairingCalls(stub); calls != 0 {
				t.Fatalf("dependencies called %d times, want 0", calls)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			want := fmt.Sprintf("peers key create: invalid --expires-in %q: want %s\nRun 'peers key create --help' for usage.\n",
				value, rule)
			if got := stderr.String(); got != want {
				t.Fatalf("stderr = %q, want %q", got, want)
			}
		})
	}
}

// TestKeyCreateJSONFlag checks that key create registers --json with its help
// text and passes it to the runner as true and false.
func TestKeyCreateJSONFlag(t *testing.T) {
	stub := &termcmdStub{}
	a, _, _ := newTermcmdApp(stub)

	cmd := findCommand(t, a, "key", "create")
	flag := cmd.Flags().Lookup("json")
	if flag == nil {
		t.Fatal("key create has no --json flag")
	}
	if flag.Usage != "print the result as one JSON document" {
		t.Errorf("--json usage = %q, want the shared help text", flag.Usage)
	}

	for _, tc := range []struct {
		args []string
		want bool
	}{
		{[]string{"key", "create"}, false},
		{[]string{"key", "create", "--json"}, true},
	} {
		stub := &termcmdStub{}
		a, stdout, stderr := newTermcmdApp(stub)
		if got := a.runClient(context.Background(), tc.args); got != exitOK {
			t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, got, exitOK, stderr.String())
		}
		if len(stub.pairingKeyJSON) != 1 {
			t.Fatalf("runPairingKeyCreate called %d times, want 1", len(stub.pairingKeyJSON))
		}
		if stub.pairingKeyJSON[0] != tc.want {
			t.Errorf("run(%q) reached the runner with asJSON %v, want %v", tc.args, stub.pairingKeyJSON[0], tc.want)
		}
		if stdout.Len() != 0 || stderr.Len() != 0 {
			t.Errorf("run(%q) wrote stdout %q and stderr %q, want both empty", tc.args, stdout.String(), stderr.String())
		}
	}
}

// TestKeyCreateJSONInvalidExpiresIn checks that --json with an invalid
// --expires-in stays a usage error with empty standard output.
func TestKeyCreateJSONInvalidExpiresIn(t *testing.T) {
	stub := &termcmdStub{}
	a, stdout, stderr := newTermcmdApp(stub)

	if got := a.runClient(context.Background(), []string{"key", "create", "--json", "--expires-in=0s"}); got != exitUsage {
		t.Fatalf("run(key create --json --expires-in=0s) = %d, want %d", got, exitUsage)
	}
	if calls := pairingCalls(stub); calls != 0 {
		t.Fatalf("dependencies called %d times, want 0", calls)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	if !strings.Contains(stderr.String(), "invalid --expires-in") {
		t.Fatalf("stderr = %q, want the invalid --expires-in usage text", stderr.String())
	}
}

// TestPairingHelp checks that each broker and key command prints its usage on
// -h or --help.
func TestPairingHelp(t *testing.T) {
	cases := []struct {
		name      string
		args      []string
		wantUsage string
	}{
		{"key -h", []string{"key", "-h"}, "peers key"},
		{"key create --help", []string{"key", "create", "--help"}, "peers key create"},
		{"key create after argument", []string{"key", "create", "x", "--help"}, "peers key create"},
		{"broker -h", []string{"broker", "-h"}, "peers broker"},
		{"broker list --help", []string{"broker", "list", "--help"}, "peers broker list"},
		{"broker list after argument", []string{"broker", "list", "x", "--help"}, "peers broker list"},
		{"broker connect --help", []string{"broker", "connect", "--help"}, "peers broker connect"},
		{"broker connect after address", []string{"broker", "connect", "a:1", "--help"}, "peers broker connect"},
		{"broker disconnect -h", []string{"broker", "disconnect", "-h"}, "peers broker disconnect"},
		{"broker disconnect after arguments", []string{"broker", "disconnect", "a", "b", "--help"}, "peers broker disconnect"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{}
			a, stdout, stderr := newTermcmdApp(stub)

			if got := a.runClient(context.Background(), tc.args); got != exitOK {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, got, exitOK, stderr.String())
			}
			if calls := pairingCalls(stub); calls != 0 {
				t.Fatalf("dependencies called %d times, want 0", calls)
			}
			if !strings.Contains(stdout.String(), tc.wantUsage) {
				t.Fatalf("stdout = %q, want it to contain %q", stdout.String(), tc.wantUsage)
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestBrokerCardCallsRunner checks that broker card reaches the runner with the
// selected Broker selector, the standard output writer and --json.
func TestBrokerCardCallsRunner(t *testing.T) {
	sel := termcmd.Selector(func(context.Context) (string, termcmd.Dialer, error) {
		return "", nil, errors.New("unused selector")
	})
	for _, tc := range []struct {
		args []string
		json bool
	}{
		{[]string{"broker", "card"}, false},
		{[]string{"broker", "card", "--json"}, true},
	} {
		stub := &termcmdStub{findBroker: sel}
		a, stdout, stderr := newTermcmdApp(stub)
		if got := a.runClient(context.Background(), tc.args); got != exitOK {
			t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, got, exitOK, stderr.String())
		}
		if len(stub.cardExportCalls) != 1 {
			t.Fatalf("runCardExport called %d times, want 1", len(stub.cardExportCalls))
		}
		call := stub.cardExportCalls[0]
		if call.out != stdout {
			t.Errorf("runCardExport got writer %T, want app.stdout", call.out)
		}
		if call.json != tc.json {
			t.Errorf("run(%q) reached the runner with asJSON %v, want %v", tc.args, call.json, tc.json)
		}
		if stdout.Len() != 0 || stderr.Len() != 0 {
			t.Errorf("run(%q) wrote stdout %q and stderr %q, want both empty", tc.args, stdout.String(), stderr.String())
		}
	}
	cmd := findCommand(t, newStubAppForFlags(), "broker", "card")
	if flag := cmd.Flags().Lookup("json"); flag == nil || flag.Usage != "print the result as one JSON document" {
		t.Errorf("broker card --json flag = %+v, want the shared help text", flag)
	}
}

// TestBrokerCardPassesTheFindBrokerSelector checks that the selector passed to
// runCardExport is the deps findBroker selector.
func TestBrokerCardPassesTheFindBrokerSelector(t *testing.T) {
	marker := errors.New("selected marker")
	sel := termcmd.Selector(func(context.Context) (string, termcmd.Dialer, error) {
		return "", nil, marker
	})
	stub := &termcmdStub{findBroker: sel}
	a, _, stderr := newTermcmdApp(stub)
	if got := a.runClient(context.Background(), []string{"broker", "card"}); got != exitOK {
		t.Fatalf("run(broker card) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if len(stub.cardExportCalls) != 1 {
		t.Fatalf("runCardExport called %d times, want 1", len(stub.cardExportCalls))
	}
	_, _, err := stub.cardExportCalls[0].sel(context.Background())
	if !errors.Is(err, marker) {
		t.Fatalf("runCardExport selector error = %v, want the deps findBroker selector's %v", err, marker)
	}
}

// TestBrokerAddCallsRunner checks that broker add passes the trimmed card, the
// role, the selector and --json to the runner.
func TestBrokerAddCallsRunner(t *testing.T) {
	cases := []struct {
		name     string
		args     []string
		wantCard string
		wantRole string
		wantJSON bool
	}{
		{"dialer", []string{"broker", "add", "  pcard1.raw.sig  ", "--role", "dialer"}, "pcard1.raw.sig", "dialer", false},
		{"acceptor json", []string{"broker", "add", "pcard1.raw.sig", "--role=acceptor", "--json"}, "pcard1.raw.sig", "acceptor", true},
		{"flags before card", []string{"broker", "add", "--role", "dialer", "pcard1.raw.sig"}, "pcard1.raw.sig", "dialer", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{}
			a, stdout, stderr := newTermcmdApp(stub)
			if got := a.runClient(context.Background(), tc.args); got != exitOK {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, got, exitOK, stderr.String())
			}
			if len(stub.peerAddCalls) != 1 {
				t.Fatalf("runPeerAdd called %d times, want 1", len(stub.peerAddCalls))
			}
			call := stub.peerAddCalls[0]
			if call.card != tc.wantCard {
				t.Errorf("card = %q, want %q", call.card, tc.wantCard)
			}
			if call.role != tc.wantRole {
				t.Errorf("role = %q, want %q", call.role, tc.wantRole)
			}
			if call.json != tc.wantJSON {
				t.Errorf("asJSON = %v, want %v", call.json, tc.wantJSON)
			}
			if call.out != stdout {
				t.Errorf("runPeerAdd got writer %T, want app.stdout", call.out)
			}
			if stdout.Len() != 0 || stderr.Len() != 0 {
				t.Errorf("run(%q) wrote stdout %q and stderr %q, want both empty", tc.args, stdout.String(), stderr.String())
			}
		})
	}
	cmd := findCommand(t, newStubAppForFlags(), "broker", "add")
	if flag := cmd.Flags().Lookup("role"); flag == nil {
		t.Fatal("broker add has no --role flag")
	}
	if flag := cmd.Flags().Lookup("json"); flag == nil || flag.Usage != "print the result as one JSON document" {
		t.Errorf("broker add --json flag = %+v, want the shared help text", flag)
	}
}

// newStubAppForFlags returns an app with the stub deps for inspecting flags.
func newStubAppForFlags() *app {
	a, _, _ := newTermcmdApp(&termcmdStub{})
	return a
}

// orderReader records each read of its input in events.
type orderReader struct {
	events *[]string
	data   []byte
	pos    int
}

func (r *orderReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		*r.events = append(*r.events, "eof")
		return 0, io.EOF
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	*r.events = append(*r.events, fmt.Sprintf("read %d", n))
	return n, nil
}

// TestBrokerAddReadsStdinBeforeRunner checks that `broker add -` reads standard
// input to its end and trims it before the runner is called.
func TestBrokerAddReadsStdinBeforeRunner(t *testing.T) {
	var events []string
	stub := &termcmdStub{}
	d := stub.deps()
	var gotCard, gotRole string
	d.runPeerAdd = func(_ context.Context, _ termcmd.Selector, card, role string, _ io.Writer, _ bool) error {
		events = append(events, "runPeerAdd")
		gotCard, gotRole = card, role
		return nil
	}
	app := &app{
		stdin:  &orderReader{events: &events, data: []byte("  pcard1.raw.sig  \n")},
		stdout: new(bytes.Buffer),
		stderr: new(bytes.Buffer),
		deps:   d,
	}
	if got := app.runClient(context.Background(), []string{"broker", "add", "-", "--role", "acceptor"}); got != exitOK {
		t.Fatalf("run(broker add -) = %d, want %d (stderr %q)", got, exitOK, app.stderr)
	}
	if len(events) == 0 || events[len(events)-1] != "runPeerAdd" {
		t.Fatalf("events = %v, want runPeerAdd after all reads", events)
	}
	if gotCard != "pcard1.raw.sig" {
		t.Errorf("card = %q, want the trimmed card text", gotCard)
	}
	if gotRole != "acceptor" {
		t.Errorf("role = %q, want acceptor", gotRole)
	}
}

// TestBrokerAddStdInBound checks that standard input beyond the bound fails as
// not a card without reaching the runner.
func TestBrokerAddStdInBound(t *testing.T) {
	stub := &termcmdStub{}
	a, stdout, stderr := newTermcmdApp(stub)
	a.stdin = strings.NewReader(strings.Repeat("a", maxCardInputBytes+1))
	if got := a.runClient(context.Background(), []string{"broker", "add", "-", "--role", "dialer"}); got != exitFailure {
		t.Fatalf("run(broker add - oversized) = %d, want %d", got, exitFailure)
	}
	if len(stub.peerAddCalls) != 0 {
		t.Fatalf("runPeerAdd called %d times, want 0", len(stub.peerAddCalls))
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	if !strings.Contains(stderr.String(), "not a broker card") {
		t.Fatalf("stderr = %q, want it to say the input is not a broker card", stderr.String())
	}
}

// TestBrokerAddRoleUsageErrors checks that a missing or invalid --role is a
// usage error that reaches no dependency.
func TestBrokerAddRoleUsageErrors(t *testing.T) {
	cases := []struct {
		name       string
		args       []string
		wantStderr string
	}{
		{
			name:       "missing role",
			args:       []string{"broker", "add", "pcard1.raw.sig"},
			wantStderr: usageDiagnostic("peers broker add", "missing --role"),
		},
		{
			name:       "invalid role",
			args:       []string{"broker", "add", "pcard1.raw.sig", "--role", "frog"},
			wantStderr: usageDiagnostic("peers broker add", `invalid --role "frog": want dialer or acceptor`),
		},
		{
			name:       "empty role",
			args:       []string{"broker", "add", "pcard1.raw.sig", "--role="},
			wantStderr: usageDiagnostic("peers broker add", `invalid --role "": want dialer or acceptor`),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{}
			a, stdout, stderr := newTermcmdApp(stub)
			if got := a.runClient(context.Background(), tc.args); got != exitUsage {
				t.Fatalf("run(%q) = %d, want %d", tc.args, got, exitUsage)
			}
			if calls := pairingCalls(stub); calls != 0 {
				t.Fatalf("dependencies called %d times, want 0", calls)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			if stderr.String() != tc.wantStderr {
				t.Fatalf("stderr = %q, want %q", stderr.String(), tc.wantStderr)
			}
		})
	}
}

// TestBrokerAddRefusedCardExitsOne checks that a refused card exits 1, writes
// the reason to standard error and nothing to standard output.
func TestBrokerAddRefusedCardExitsOne(t *testing.T) {
	stub := &termcmdStub{peerAddErr: errors.New("invalid_argument: invalid card: signature does not verify")}
	a, stdout, stderr := newTermcmdApp(stub)
	if got := a.runClient(context.Background(), []string{"broker", "add", "pcard1.bad.sig", "--role", "dialer"}); got != exitFailure {
		t.Fatalf("run(broker add refused) = %d, want %d", got, exitFailure)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	want := "peers broker add: invalid_argument: invalid card: signature does not verify\n"
	if stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
}

// TestBrokerCardAndAddHelp checks that the new broker commands print their help.
func TestBrokerCardAndAddHelp(t *testing.T) {
	cases := []struct {
		args      []string
		wantUsage string
	}{
		{[]string{"broker", "card", "--help"}, "peers broker card"},
		{[]string{"broker", "card", "-h"}, "peers broker card"},
		{[]string{"broker", "add", "--help"}, "peers broker add"},
		{[]string{"broker", "add", "pcard1.card", "--role", "dialer", "--help"}, "peers broker add"},
	}
	for _, tc := range cases {
		stub := &termcmdStub{}
		a, stdout, stderr := newTermcmdApp(stub)
		if got := a.runClient(context.Background(), tc.args); got != exitOK {
			t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, got, exitOK, stderr.String())
		}
		if calls := pairingCalls(stub); calls != 0 {
			t.Fatalf("run(%q) called dependencies %d times, want 0", tc.args, calls)
		}
		if !strings.Contains(stdout.String(), tc.wantUsage) {
			t.Fatalf("stdout = %q, want it to contain %q", stdout.String(), tc.wantUsage)
		}
		if stderr.Len() != 0 {
			t.Fatalf("stderr = %q, want empty", stderr.String())
		}
	}
}

// TestPeerDisconnectDirFlagShared checks that broker disconnect carries the
// shared --dir flag help text.
func TestPeerDisconnectDirFlagShared(t *testing.T) {
	a, _, _ := newTermcmdApp(&termcmdStub{})
	cmd := findCommand(t, a, "broker", "disconnect")
	flag := cmd.Flags().Lookup("dir")
	if flag == nil {
		t.Fatal("broker disconnect has no --dir flag")
	}
	if flag.Usage != dirFlagHelp {
		t.Errorf("--dir help = %q, want %q", flag.Usage, dirFlagHelp)
	}
}

// TestPeerDisconnectPassesDirSelector checks that --dir opens the directory and
// passes its selector to the runner, calling done afterwards.
func TestPeerDisconnectPassesDirSelector(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "persist")
	sentinel := termcmd.Selector(func(context.Context) (string, termcmd.Dialer, error) {
		return dir, nil, nil
	})
	opened, doneCalls := 0, 0
	var gotDir string
	var gotStderr io.Writer
	stub := &termcmdStub{}
	stub.openDir = func(_ context.Context, d string, w io.Writer) (termcmd.Selector, func(), error) {
		opened++
		gotDir, gotStderr = d, w
		return sentinel, func() { doneCalls++ }, nil
	}
	a, stdout, stderr := newTermcmdApp(stub)
	if got := a.runClient(context.Background(), []string{"broker", "disconnect", "web", "--dir", dir}); got != exitOK {
		t.Fatalf("run disconnect --dir = %d, want 0 (stderr %q)", got, stderr.String())
	}
	if opened != 1 || gotDir != dir || gotStderr != a.stderr {
		t.Fatalf("openDir calls = %d, dir %q, stderr %T", opened, gotDir, gotStderr)
	}
	if doneCalls != 1 {
		t.Errorf("done called %d times, want 1", doneCalls)
	}
	if len(stub.peerDisconnectSel) != 1 {
		t.Fatalf("runPeerDisconnect calls = %d, want 1", len(stub.peerDisconnectSel))
	}
	path, _, err := stub.peerDisconnectSel[0](context.Background())
	if err != nil || path != dir {
		t.Errorf("passed selector path = %q, err %v, want %q", path, err, dir)
	}
	if stdout.Len() != 0 || stderr.Len() != 0 {
		t.Errorf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
	}
}

// seedDisconnectPeer writes a valid peers.json holding alias into P.
func seedDisconnectPeer(t *testing.T, p, alias string) {
	t.Helper()
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	prefix := []byte{0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00}
	fp := sha256.Sum256(append(prefix, pub...))
	fpHex := hex.EncodeToString(fp[:])
	doc := map[string]any{
		"version": 1,
		"peers": []any{map[string]any{
			"fingerprint": fpHex,
			"public_key":  base64.StdEncoding.EncodeToString(pub),
			"role":        "dialer",
			"paired_at":   "2026-01-01T00:00:00Z",
			"addresses": map[string]any{
				"pairing": "hostb.example:17443",
			},
		}},
	}
	data, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(p, "peers.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	observed, err := json.Marshal(map[string]any{
		"format": 1,
		"peers": []any{map[string]any{
			"fingerprint":    fpHex,
			"alias":          alias,
			"last_connected": "",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(p, "state", "peers-observed.json"), observed, 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestPeerDisconnectWithDir runs broker disconnect --dir against a real
// persistence directory, then checks a held and an uninitialised directory.
func TestPeerDisconnectWithDir(t *testing.T) {
	p := filepath.Join(t.TempDir(), "persist")
	if _, err := broker.InitDir(p, "disconnect-host"); err != nil {
		t.Fatalf("InitDir: %v", err)
	}
	seedDisconnectPeer(t, p, "hostB")
	run := func(args ...string) (int, string, string) {
		stdout, stderr := new(bytes.Buffer), new(bytes.Buffer)
		a := &app{stdout: stdout, stderr: stderr, deps: realDeps("test")}
		return a.runClient(context.Background(), args), stdout.String(), stderr.String()
	}

	code, stdout, stderr := run("broker", "disconnect", "hostB", "--dir", p)
	if code != exitOK {
		t.Fatalf("broker disconnect --dir exit = %d, stderr %q", code, stderr)
	}
	want := "Unpaired the Broker of persistence directory " + p + " from hostB.\n"
	if stdout != want {
		t.Errorf("stdout = %q, want %q", stdout, want)
	}
	if stderr != "" {
		t.Errorf("stderr = %q, want empty", stderr)
	}
	data, err := os.ReadFile(filepath.Join(p, "peers.json"))
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}
	var peersDoc struct {
		Peers []json.RawMessage `json:"peers"`
	}
	if err := json.Unmarshal(data, &peersDoc); err != nil {
		t.Fatalf("parse peers.json: %v", err)
	}
	if len(peersDoc.Peers) != 0 {
		t.Errorf("peers.json holds %d peers after disconnect, want 0", len(peersDoc.Peers))
	}
	check, err := broker.OpenDir(p, io.Discard)
	if err != nil {
		t.Fatalf("the lock was not released after the command: %v", err)
	}
	check.Close()

	held, err := broker.OpenDir(p, io.Discard)
	if err != nil {
		t.Fatalf("holding P: %v", err)
	}
	code, stdout, stderr = run("broker", "disconnect", "hostB", "--dir", p)
	held.Close()
	if code != exitFailure {
		t.Fatalf("disconnect on a held P exit = %d, want %d (stderr %q)", code, exitFailure, stderr)
	}
	if stdout != "" {
		t.Errorf("disconnect on a held P wrote %q to stdout, want empty", stdout)
	}
	if !strings.Contains(stderr, "is in use by a peers command given --dir") || !strings.Contains(stderr, p) {
		t.Errorf("disconnect on a held P stderr = %q, want the holder text naming P", stderr)
	}

	uninit := t.TempDir()
	if err := os.Chmod(uninit, 0o755); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr = run("broker", "disconnect", "hostB", "--dir", uninit)
	if code != exitFailure {
		t.Fatalf("disconnect on an uninitialised directory exit = %d, want %d (stderr %q)", code, exitFailure, stderr)
	}
	if stdout != "" {
		t.Errorf("disconnect on an uninitialised directory wrote %q to stdout, want empty", stdout)
	}
	if want := "peers-broker init --dir " + uninit; !strings.Contains(stderr, want) {
		t.Errorf("disconnect on an uninitialised directory stderr = %q, want %q", stderr, want)
	}
	if entries, err := os.ReadDir(uninit); err != nil || len(entries) != 0 {
		t.Errorf("the uninitialised directory changed: %v, %v", entries, err)
	}
}

// TestBrokerListDirFlagShared checks that broker list carries the shared --dir
// flag help text.
func TestBrokerListDirFlagShared(t *testing.T) {
	a, _, _ := newTermcmdApp(&termcmdStub{})
	cmd := findCommand(t, a, "broker", "list")
	flag := cmd.Flags().Lookup("dir")
	if flag == nil {
		t.Fatal("broker list has no --dir flag")
	}
	if flag.Usage != dirFlagHelp {
		t.Errorf("--dir help = %q, want %q", flag.Usage, dirFlagHelp)
	}
}

// seedBrokerListDirFixtures writes peers.json and peers-observed.json into p:
// a paired dialer with an observed peer list and a recorded list, an acceptor
// added from a card with a recorded list, and an acceptor accepted at pairing
// with no addresses. It returns the aliases and fingerprints.
func seedBrokerListDirFixtures(t *testing.T, p string) (aliases map[string]string, fps map[string]string) {
	t.Helper()
	newKey := func() (fpHex, pubB64 string) {
		pub, _, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		prefix := []byte{0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00}
		fp := sha256.Sum256(append(prefix, pub...))
		return hex.EncodeToString(fp[:]), base64.StdEncoding.EncodeToString(pub)
	}
	type fixture struct {
		alias, role, pairing string
		recorded             []map[string]any
		observed             []map[string]any
		obsAlias             string
	}
	dialerFP, dialerPub := newKey()
	cardFP, cardPub := newKey()
	acceptedFP, acceptedPub := newKey()
	fixtures := []fixture{
		{"dialerHost", "dialer", "paired.example:17443", []map[string]any{{"kind": "direct", "addr": "recorded.example:17443"}}, []map[string]any{{"kind": "direct", "addr": "observed.example:17443"}}, "dialerHost"},
		{"cardHost", "acceptor", "", []map[string]any{{"kind": "direct", "addr": "card.example:17443"}}, nil, "cardHost"},
		{"acceptedHost", "acceptor", "", nil, nil, "acceptedHost"},
	}
	pubs := []string{dialerPub, cardPub, acceptedPub}
	peerFPs := []string{dialerFP, cardFP, acceptedFP}
	var peerRecords, observedRecords []any
	for i, f := range fixtures {
		rec := map[string]any{
			"fingerprint": peerFPs[i],
			"public_key":  pubs[i],
			"role":        f.role,
			"paired_at":   "2026-01-01T00:00:00Z",
		}
		addresses := map[string]any{}
		if f.pairing != "" {
			addresses["pairing"] = f.pairing
		}
		if len(f.recorded) > 0 {
			addresses["recorded"] = f.recorded
		}
		if len(addresses) > 0 {
			rec["addresses"] = addresses
		}
		peerRecords = append(peerRecords, rec)
		obs := map[string]any{"fingerprint": peerFPs[i], "alias": f.obsAlias, "last_connected": ""}
		if f.observed != nil {
			obs["peer"] = f.observed
		}
		observedRecords = append(observedRecords, obs)
	}
	write := func(path string, doc any) {
		data, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(p, "peers.json"), map[string]any{"version": 1, "peers": peerRecords})
	write(filepath.Join(p, "state", "peers-observed.json"), map[string]any{"format": 1, "peers": observedRecords})
	return map[string]string{
		"dialerHost":   "dialerHost",
		"cardHost":     "cardHost",
		"acceptedHost": "acceptedHost",
	}, map[string]string{
		"dialerHost":   dialerFP,
		"cardHost":     cardFP,
		"acceptedHost": acceptedFP,
	}
}

var brokerTableGap = regexp.MustCompile(`\s{2,}`)

func parseBrokerListTable(t *testing.T, out string) (header []string, rows map[string][]string) {
	t.Helper()
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	if len(lines) < 1 {
		t.Fatal("broker list printed no table")
	}
	header = brokerTableGap.Split(strings.TrimSpace(lines[0]), -1)
	rows = make(map[string][]string)
	for _, line := range lines[1:] {
		fields := brokerTableGap.Split(strings.TrimSpace(line), -1)
		if len(fields) != len(header) {
			t.Fatalf("row %q has %d fields, want %d: %v", line, len(fields), len(header), fields)
		}
		rows[fields[0]] = fields
	}
	return header, rows
}

func brokerListField(t *testing.T, header, row []string, name string) string {
	t.Helper()
	for i, col := range header {
		if col == name {
			return row[i]
		}
	}
	t.Fatalf("broker list table has no %s column: %v", name, header)
	return ""
}

// TestBrokerListWithDir runs broker list against a real persistence directory:
// the table and JSON show the three peers with their roles and fallback
// addresses, unspecified link and reachability fields are `-` or left out, an
// empty directory lists none, and held, uninitialised and relative directories
// are refused.
func TestBrokerListWithDir(t *testing.T) {
	p := filepath.Join(t.TempDir(), "persist")
	if _, err := broker.InitDir(p, "list-cmd-host"); err != nil {
		t.Fatalf("InitDir: %v", err)
	}
	_, fps := seedBrokerListDirFixtures(t, p)
	run := func(args ...string) (int, string, string) {
		stdout, stderr := new(bytes.Buffer), new(bytes.Buffer)
		a := &app{stdout: stdout, stderr: stderr, deps: realDeps("test")}
		return a.runClient(context.Background(), args), stdout.String(), stderr.String()
	}

	code, stdout, stderr := run("broker", "list", "--dir", p)
	if code != exitOK {
		t.Fatalf("broker list --dir exit = %d, stderr %q", code, stderr)
	}
	if stderr != "" {
		t.Errorf("stderr = %q, want empty", stderr)
	}
	header, rows := parseBrokerListTable(t, stdout)
	if len(rows) != 3 {
		t.Fatalf("rows = %d, want 3:\n%s", len(rows), stdout)
	}
	wantAddrs := map[string]string{
		"dialerHost":   "direct observed.example:17443",
		"cardHost":     "direct card.example:17443",
		"acceptedHost": "-",
	}
	wantRole := map[string]string{
		"dialerHost":   "dialer",
		"cardHost":     "acceptor",
		"acceptedHost": "acceptor",
	}
	wantStatus := map[string]string{
		"dialerHost":   "connectable",
		"cardHost":     "connectable",
		"acceptedHost": "not_directly_reachable",
	}
	for alias, row := range rows {
		if got := brokerListField(t, header, row, "FINGERPRINT"); got != fps[alias] {
			t.Errorf("%s fingerprint = %q, want %q", alias, got, fps[alias])
		}
		for _, col := range []string{"REACHABILITY", "SINCE", "LINK", "PATH"} {
			if got := brokerListField(t, header, row, col); got != "-" {
				t.Errorf("%s %s = %q, want -", alias, col, got)
			}
		}
		if got := brokerListField(t, header, row, "PEER"); got != "yes" {
			t.Errorf("%s PEER = %q, want yes", alias, got)
		}
		if got := brokerListField(t, header, row, "EPHEMERAL"); got != "no" {
			t.Errorf("%s EPHEMERAL = %q, want no", alias, got)
		}
		if got := brokerListField(t, header, row, "STATUS"); got != wantStatus[alias] {
			t.Errorf("%s STATUS = %q, want %q", alias, got, wantStatus[alias])
		}
		if got := brokerListField(t, header, row, "DIRECTION"); got != wantRole[alias] {
			t.Errorf("%s DIRECTION = %q, want %q", alias, got, wantRole[alias])
		}
		if got := brokerListField(t, header, row, "ADDRESSES"); got != wantAddrs[alias] {
			t.Errorf("%s ADDRESSES = %q, want %q", alias, got, wantAddrs[alias])
		}
		if got := brokerListField(t, header, row, "DETAIL"); got != "-" {
			t.Errorf("%s DETAIL = %q, want -", alias, got)
		}
	}

	code, stdout, stderr = run("broker", "list", "--json", "--dir", p)
	if code != exitOK {
		t.Fatalf("broker list --json --dir exit = %d, stderr %q", code, stderr)
	}
	var doc struct {
		Format  int              `json:"format"`
		Brokers []map[string]any `json:"brokers"`
	}
	if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
		t.Fatalf("broker list --json --dir output %q: %v", stdout, err)
	}
	if doc.Format != 1 || len(doc.Brokers) != 3 {
		t.Fatalf("JSON = %+v, want format 1 with 3 brokers", doc)
	}
	byAlias := make(map[string]map[string]any, 3)
	for _, b := range doc.Brokers {
		byAlias[b["alias"].(string)] = b
		for _, key := range []string{"link_state", "reachability", "link_path"} {
			if _, ok := b[key]; ok {
				t.Errorf("%s JSON has %s: %v", b["alias"], key, b)
			}
		}
		if b["role"] != wantRole[b["alias"].(string)] {
			t.Errorf("%s JSON role = %v, want %s", b["alias"], b["role"], wantRole[b["alias"].(string)])
		}
		if b["status"] != wantStatus[b["alias"].(string)] {
			t.Errorf("%s JSON status = %v, want %s", b["alias"], b["status"], wantStatus[b["alias"].(string)])
		}
		if b["fingerprint"] != fps[b["alias"].(string)] {
			t.Errorf("%s JSON fingerprint = %v, want %s", b["alias"], b["fingerprint"], fps[b["alias"].(string)])
		}
	}
	if byAlias["acceptedHost"]["advertised_addresses"] == nil {
		t.Errorf("acceptedHost JSON advertised_addresses is nil, want []")
	}

	empty := filepath.Join(t.TempDir(), "empty")
	if _, err := broker.InitDir(empty, "empty-list-host"); err != nil {
		t.Fatalf("InitDir empty: %v", err)
	}
	code, stdout, stderr = run("broker", "list", "--dir", empty)
	if code != exitOK || stdout != "Brokers: none\n" || stderr != "" {
		t.Errorf("empty broker list --dir = code %d, stdout %q, stderr %q; want 0 and Brokers: none", code, stdout, stderr)
	}
	code, stdout, stderr = run("broker", "list", "--json", "--dir", empty)
	if code != exitOK || stderr != "" {
		t.Errorf("empty broker list --json --dir = code %d, stderr %q", code, stderr)
	}
	var emptyDoc struct {
		Format  int   `json:"format"`
		Brokers []any `json:"brokers"`
	}
	if err := json.Unmarshal([]byte(stdout), &emptyDoc); err != nil || emptyDoc.Format != 1 || emptyDoc.Brokers == nil || len(emptyDoc.Brokers) != 0 {
		t.Errorf("empty JSON = %q, err %v; want format 1 and empty brokers", stdout, err)
	}

	held, err := broker.OpenDir(p, io.Discard)
	if err != nil {
		t.Fatalf("holding P: %v", err)
	}
	code, stdout, stderr = run("broker", "list", "--dir", p)
	held.Close()
	if code != exitFailure || stdout != "" || !strings.Contains(stderr, "is in use by a peers command given --dir") || !strings.Contains(stderr, p) {
		t.Errorf("broker list on held P = code %d, stdout %q, stderr %q", code, stdout, stderr)
	}

	uninit := t.TempDir()
	if err := os.Chmod(uninit, 0o755); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr = run("broker", "list", "--dir", uninit)
	if code != exitFailure || stdout != "" || !strings.Contains(stderr, "peers-broker init --dir "+uninit) {
		t.Errorf("broker list on uninitialised directory = code %d, stdout %q, stderr %q", code, stdout, stderr)
	}

	code, stdout, stderr = run("broker", "list", "--dir", "relative/persist")
	if code != exitUsage || stdout != "" || !strings.Contains(stderr, "--dir: must be an absolute path") {
		t.Errorf("broker list relative --dir = code %d, stdout %q, stderr %q", code, stdout, stderr)
	}
}

const cardCmdRelayKeyEnv = "PEERS_RELAY_API_KEY_LOOP"

var cardCmdRelayKey = "prk_" + strings.Repeat("0", 52)

func initCardCmdDir(t *testing.T, alias, relay string) (string, string) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "persist")
	fp, err := broker.InitDir(p, alias)
	if err != nil {
		t.Fatalf("InitDir: %v", err)
	}
	if relay != "" {
		body := fmt.Sprintf("relays:\n  loop:\n    address: %q\n    api_key_env: %s\n    register: true\n", relay, cardCmdRelayKeyEnv)
		if err := os.WriteFile(filepath.Join(p, "relays.yaml"), []byte(body), 0o600); err != nil {
			t.Fatalf("write relays.yaml: %v", err)
		}
	}
	return p, fp
}

func runCardCmd(t *testing.T, stdin io.Reader, args ...string) (int, string, string) {
	t.Helper()
	stdout, stderr := new(bytes.Buffer), new(bytes.Buffer)
	a := &app{stdin: stdin, stdout: stdout, stderr: stderr, deps: realDeps("test")}
	return a.runClient(context.Background(), args), stdout.String(), stderr.String()
}

type cardCmdCardJSON struct {
	Format      int    `json:"format"`
	Card        string `json:"card"`
	Fingerprint string `json:"fingerprint"`
	Alias       string `json:"alias"`
	Addresses   []struct {
		Kind string `json:"kind"`
		Addr string `json:"addr"`
	} `json:"addresses"`
}

type cardCmdPeersDoc struct {
	Peers []struct {
		Fingerprint string `json:"fingerprint"`
		Role        string `json:"role"`
		Addresses   *struct {
			Recorded []struct {
				Kind string `json:"kind"`
				Addr string `json:"addr"`
			} `json:"recorded"`
		} `json:"addresses"`
	} `json:"peers"`
}

func readCardCmdPeers(t *testing.T, p string) cardCmdPeersDoc {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(p, "peers.json"))
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}
	var doc cardCmdPeersDoc
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("parse peers.json: %v", err)
	}
	return doc
}

type cardCmdReadNotifier struct {
	r  io.Reader
	ch chan struct{}
}

func (r *cardCmdReadNotifier) Read(p []byte) (int, error) {
	select {
	case r.ch <- struct{}{}:
	default:
	}
	return r.r.Read(p)
}

type cardCmdRecordingReader struct {
	read bool
}

func (r *cardCmdRecordingReader) Read([]byte) (int, error) {
	r.read = true
	return 0, io.EOF
}

// TestBrokerCardWithDir checks that broker card --dir prints the directory's
// card on one line and with --json, and that another directory accepts it with
// its advertised addresses recorded.
func TestBrokerCardWithDir(t *testing.T) {
	const relay = "relay.example:17443"
	p, fpP := initCardCmdDir(t, "card-src", relay)
	q, _ := initCardCmdDir(t, "card-dst", relay)

	code, stdout, stderr := runCardCmd(t, nil, "broker", "card", "--dir", p)
	if code != exitOK {
		t.Fatalf("broker card --dir exit = %d, want 0 (stderr %q)", code, stderr)
	}
	if stderr != "" {
		t.Errorf("broker card --dir stderr = %q, want empty", stderr)
	}
	if !strings.HasSuffix(stdout, "\n") || strings.Count(stdout, "\n") != 1 {
		t.Fatalf("broker card --dir stdout = %q, want one line", stdout)
	}
	card := strings.TrimSuffix(stdout, "\n")

	code, jsonOut, stderr := runCardCmd(t, nil, "broker", "card", "--dir", p, "--json")
	if code != exitOK {
		t.Fatalf("broker card --dir --json exit = %d, want 0 (stderr %q)", code, stderr)
	}
	if stderr != "" {
		t.Errorf("broker card --dir --json stderr = %q, want empty", stderr)
	}
	var doc cardCmdCardJSON
	if err := json.Unmarshal([]byte(jsonOut), &doc); err != nil {
		t.Fatalf("parse card JSON: %v", err)
	}
	if doc.Format != 1 || !strings.HasPrefix(doc.Card, "pcard1.") ||
		doc.Fingerprint != fpP || doc.Alias != "card-src" {
		t.Errorf("card JSON = %+v, want format 1, a pcard1 card, fingerprint %s, alias card-src", doc, fpP)
	}
	if len(doc.Addresses) != 1 || doc.Addresses[0].Kind != "relay" ||
		!strings.HasPrefix(doc.Addresses[0].Addr, "relay://"+relay+"/") {
		t.Errorf("card JSON addresses = %+v, want the relay item", doc.Addresses)
	}

	code, addOut, addErr := runCardCmd(t, nil, "broker", "add", card, "--role", "dialer", "--dir", q)
	if code != exitOK {
		t.Fatalf("broker add on the card exit = %d, want 0 (stderr %q)", code, addErr)
	}
	if addErr != "" {
		t.Errorf("broker add stderr = %q, want empty", addErr)
	}
	if !strings.HasPrefix(addOut, "Added card-src ("+fpP+") as a peer of the Broker of persistence directory "+q+"; this side is the dialer.\n") {
		t.Errorf("broker add stdout = %q, want the persistence directory phrase", addOut)
	}
	peers := readCardCmdPeers(t, q)
	if len(peers.Peers) != 1 || peers.Peers[0].Fingerprint != fpP || peers.Peers[0].Role != "dialer" ||
		peers.Peers[0].Addresses == nil {
		t.Fatalf("peers.json = %+v, want card-src recorded as dialer", peers)
	}
	recorded := peers.Peers[0].Addresses.Recorded
	if len(recorded) != len(doc.Addresses) {
		t.Fatalf("recorded addresses = %+v, want card JSON addresses %+v", recorded, doc.Addresses)
	}
	for i := range recorded {
		if recorded[i].Kind != doc.Addresses[i].Kind || recorded[i].Addr != doc.Addresses[i].Addr {
			t.Errorf("recorded[%d] = %+v, want %+v", i, recorded[i], doc.Addresses[i])
		}
	}
}

// TestBrokerAddWithDir checks broker add --dir output with the persistence
// directory phrase and its JSON document.
func TestBrokerAddWithDir(t *testing.T) {
	t.Setenv(cardCmdRelayKeyEnv, cardCmdRelayKey)
	const relay = "relay.example:17443"
	q, fpQ := initCardCmdDir(t, "add-peer", relay)
	_, cardOut, cardErr := runCardCmd(t, nil, "broker", "card", "--dir", q)
	if cardErr != "" {
		t.Fatalf("broker card peer stderr = %q", cardErr)
	}
	card := strings.TrimSpace(cardOut)

	p, _ := initCardCmdDir(t, "add-dest", relay)
	code, stdout, stderr := runCardCmd(t, nil, "broker", "add", card, "--role", "dialer", "--dir", p)
	if code != exitOK {
		t.Fatalf("broker add --dir exit = %d, want 0 (stderr %q)", code, stderr)
	}
	if stderr != "" {
		t.Errorf("broker add --dir stderr = %q, want empty", stderr)
	}
	want := "Added add-peer (" + fpQ + ") as a peer of the Broker of persistence directory " + p + "; this side is the dialer.\n" +
		"On the other side, add this side's card with --role acceptor before this side first dials it; a dial it refuses stops this side's dialing, and adding its card here again or running peers broker connect add-peer dials it again.\n"
	if stdout != want {
		t.Errorf("broker add --dir stdout =\n%q\nwant\n%q", stdout, want)
	}

	r, _ := initCardCmdDir(t, "add-json", relay)
	code, jsonOut, stderr := runCardCmd(t, nil, "broker", "add", card, "--role", "dialer", "--json", "--dir", r)
	if code != exitOK {
		t.Fatalf("broker add --dir --json exit = %d, want 0 (stderr %q)", code, stderr)
	}
	if stderr != "" {
		t.Errorf("broker add --dir --json stderr = %q, want empty", stderr)
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(jsonOut), &doc); err != nil {
		t.Fatalf("parse broker add JSON: %v", err)
	}
	if len(doc) != 7 {
		t.Errorf("broker add JSON members = %v, want 7 members", doc)
	}
	wantDoc := map[string]any{
		"format":      float64(1),
		"fingerprint": fpQ,
		"alias":       "add-peer",
		"role":        "dialer",
		"other_role":  "acceptor",
		"replaced":    false,
		"usable":      true,
	}
	for key, wantValue := range wantDoc {
		if got := doc[key]; got != wantValue {
			t.Errorf("broker add JSON %s = %v, want %v", key, got, wantValue)
		}
	}
}

// TestBrokerAddWithDirRefused checks that a refused card exits 1 with empty
// standard output and leaves the directory's files unchanged.
func TestBrokerAddWithDirRefused(t *testing.T) {
	p, _ := initCardCmdDir(t, "add-refuse", "relay.example:17443")
	before := snapshotTree(t, p)
	code, stdout, stderr := runCardCmd(t, nil, "broker", "add", "pcard1.bad.sig", "--role", "dialer", "--dir", p)
	if code != exitFailure {
		t.Fatalf("broker add refused exit = %d, want %d (stderr %q)", code, exitFailure, stderr)
	}
	if stdout != "" {
		t.Errorf("broker add refused stdout = %q, want empty", stdout)
	}
	if !strings.Contains(stderr, "peers broker add: invalid_argument") {
		t.Errorf("broker add refused stderr = %q, want an invalid_argument error", stderr)
	}
	after := snapshotTree(t, p)
	if len(before) != len(after) {
		t.Fatalf("directory changed: before %v, after %v", before, after)
	}
	for path, content := range before {
		if after[path] != content {
			t.Errorf("%s changed from %q to %q", path, content, after[path])
		}
	}
	reopened, err := broker.OpenDir(p, io.Discard)
	if err != nil {
		t.Fatalf("opening P after a refused add: %v", err)
	}
	reopened.Close()
}

// TestBrokerCardAndAddUninitialisedDir checks that card and add on an empty
// directory exit 1 naming peers-broker init and leave it empty with mode 0755.
func TestBrokerCardAndAddUninitialisedDir(t *testing.T) {
	e := t.TempDir()
	if err := os.Chmod(e, 0o755); err != nil {
		t.Fatal(err)
	}
	check := func(name string, code int, stdout, stderr string) {
		t.Helper()
		if code != exitFailure {
			t.Fatalf("%s exit = %d, want %d (stderr %q)", name, code, exitFailure, stderr)
		}
		if stdout != "" {
			t.Errorf("%s stdout = %q, want empty", name, stdout)
		}
		if want := "peers-broker init --dir " + e; !strings.Contains(stderr, want) {
			t.Errorf("%s stderr = %q, want it to contain %q", name, stderr, want)
		}
		if info, err := os.Stat(e); err != nil {
			t.Fatalf("%s stat: %v", name, err)
		} else if info.Mode().Perm() != 0o755 {
			t.Errorf("%s mode = %04o, want 0755", name, info.Mode().Perm())
		}
		if entries, err := os.ReadDir(e); err != nil || len(entries) != 0 {
			t.Errorf("%s changed the empty directory: %v, %v", name, entries, err)
		}
	}
	code, stdout, stderr := runCardCmd(t, nil, "broker", "card", "--dir", e)
	check("broker card", code, stdout, stderr)
	code, stdout, stderr = runCardCmd(t, nil, "broker", "add", "pcard1.raw.sig", "--role", "acceptor", "--dir", e)
	check("broker add", code, stdout, stderr)
}

// TestBrokerAddWithDirHeld checks that broker add on a directory another
// process holds exits 1 naming the holder and the directory, leaving it
// unchanged.
func TestBrokerAddWithDirHeld(t *testing.T) {
	q, _ := initCardCmdDir(t, "held-peer", "relay.example:17443")
	_, cardOut, cardErr := runCardCmd(t, nil, "broker", "card", "--dir", q)
	if cardErr != "" {
		t.Fatalf("broker card peer stderr = %q", cardErr)
	}
	card := strings.TrimSpace(cardOut)

	p, _ := initCardCmdDir(t, "held-dest", "relay.example:17443")
	held, err := broker.OpenDir(p, io.Discard)
	if err != nil {
		t.Fatalf("holding P: %v", err)
	}
	before := snapshotTree(t, p)
	code, stdout, stderr := runCardCmd(t, nil, "broker", "add", card, "--role", "acceptor", "--dir", p)
	held.Close()
	if code != exitFailure {
		t.Fatalf("broker add on held P exit = %d, want %d (stderr %q)", code, exitFailure, stderr)
	}
	if stdout != "" {
		t.Errorf("broker add on held P stdout = %q, want empty", stdout)
	}
	want := fmt.Sprintf("the persistence directory %s is in use by a peers command given --dir, process %d; retry when it ends", p, os.Getpid())
	if !strings.Contains(stderr, want) {
		t.Errorf("broker add on held P stderr = %q, want it to contain %q", stderr, want)
	}
	after := snapshotTree(t, p)
	if len(before) != len(after) {
		t.Fatalf("directory changed: before %v, after %v", before, after)
	}
	for path, content := range before {
		if after[path] != content {
			t.Errorf("%s changed from %q to %q", path, content, after[path])
		}
	}
}

// TestBrokerAddWithDirNotHeldWhileReadingStdin checks that broker add - waits
// for standard input before it opens the persistence directory.
func TestBrokerAddWithDirNotHeldWhileReadingStdin(t *testing.T) {
	const relay = "relay.example:17443"
	q, _ := initCardCmdDir(t, "stdin-peer", relay)
	_, cardOut, cardErr := runCardCmd(t, nil, "broker", "card", "--dir", q)
	if cardErr != "" {
		t.Fatalf("broker card peer stderr = %q", cardErr)
	}
	card := strings.TrimSpace(cardOut)
	p, _ := initCardCmdDir(t, "stdin-dest", relay)

	pr, pw := io.Pipe()
	started := make(chan struct{}, 1)
	stdout, stderr := new(bytes.Buffer), new(bytes.Buffer)
	a := &app{
		stdin:  &cardCmdReadNotifier{r: pr, ch: started},
		stdout: stdout,
		stderr: stderr,
		deps:   realDeps("test"),
	}
	done := make(chan int, 1)
	go func() {
		done <- a.runClient(context.Background(), []string{"broker", "add", "-", "--role", "dialer", "--dir", p})
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("broker add - did not read standard input")
	}
	d, err := broker.OpenDir(p, io.Discard)
	if err != nil {
		t.Fatalf("OpenDir while broker add waits for input: %v", err)
	}
	d.Close()
	if _, err := io.WriteString(pw, card+"\n"); err != nil {
		t.Fatalf("write card to stdin: %v", err)
	}
	if err := pw.Close(); err != nil {
		t.Fatalf("close stdin: %v", err)
	}
	select {
	case code := <-done:
		if code != exitOK {
			t.Fatalf("broker add - exit = %d, want 0 (stderr %q)", code, stderr.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("broker add - did not finish after standard input closed")
	}
	if stderr.Len() != 0 {
		t.Errorf("broker add - stderr = %q, want empty", stderr.String())
	}
	if !strings.Contains(stdout.String(), "Broker of persistence directory "+p) {
		t.Errorf("broker add - stdout = %q, want the persistence directory phrase", stdout.String())
	}
	if peers := readCardCmdPeers(t, p); len(peers.Peers) != 1 {
		t.Errorf("peers.json peers = %d, want 1", len(peers.Peers))
	}
}

// TestBrokerAddAndCardWithDirUsageErrors checks relative --dir and a missing
// --role are usage errors that leave P untouched and, for add -, read no
// standard input.
func TestBrokerAddAndCardWithDirUsageErrors(t *testing.T) {
	p, _ := initCardCmdDir(t, "usage-dest", "")
	before := snapshotTree(t, p)
	rel := filepath.Join("relative", "persist")

	code, stdout, stderr := runCardCmd(t, nil, "broker", "card", "--dir", rel)
	if code != exitUsage || stdout != "" {
		t.Fatalf("broker card relative --dir = %d, stdout %q, want usage error", code, stdout)
	}
	if want := usageDiagnostic("peers broker card", "--dir: must be an absolute path"); stderr != want {
		t.Errorf("broker card relative --dir stderr = %q, want %q", stderr, want)
	}

	code, stdout, stderr = runCardCmd(t, nil, "broker", "add", "pcard1.raw.sig", "--role", "dialer", "--dir", rel)
	if code != exitUsage || stdout != "" {
		t.Fatalf("broker add relative --dir = %d, stdout %q, want usage error", code, stdout)
	}
	if want := usageDiagnostic("peers broker add", "--dir: must be an absolute path"); stderr != want {
		t.Errorf("broker add relative --dir stderr = %q, want %q", stderr, want)
	}

	reader := &cardCmdRecordingReader{}
	code, stdout, stderr = runCardCmd(t, reader, "broker", "add", "-", "--role", "dialer", "--dir", rel)
	if code != exitUsage || stdout != "" {
		t.Fatalf("broker add - relative --dir = %d, stdout %q, want usage error", code, stdout)
	}
	if want := usageDiagnostic("peers broker add", "--dir: must be an absolute path"); stderr != want {
		t.Errorf("broker add - relative --dir stderr = %q, want %q", stderr, want)
	}
	if reader.read {
		t.Error("broker add - read standard input before refusing a relative --dir")
	}

	code, stdout, stderr = runCardCmd(t, nil, "broker", "add", "pcard1.raw.sig", "--dir", p)
	if code != exitUsage || stdout != "" {
		t.Fatalf("broker add without --role = %d, stdout %q, want usage error", code, stdout)
	}
	if want := usageDiagnostic("peers broker add", "missing --role"); stderr != want {
		t.Errorf("broker add without --role stderr = %q, want %q", stderr, want)
	}
	after := snapshotTree(t, p)
	if len(before) != len(after) {
		t.Fatalf("directory changed: before %v, after %v", before, after)
	}
	for path, content := range before {
		if after[path] != content {
			t.Errorf("%s changed from %q to %q", path, content, after[path])
		}
	}
}
