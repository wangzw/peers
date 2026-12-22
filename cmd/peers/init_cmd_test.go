package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/progname"
)

const testInitFingerprint = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"

// TestInitCommandFlags checks that peers-broker init carries its own --dir
// help, --alias and --json flags.
func TestInitCommandFlags(t *testing.T) {
	a, _, _ := newTermcmdApp(&termcmdStub{})
	root := a.newRootCommandFor(progname.Broker)
	cmd, _, err := root.Find([]string{"init"})
	if err != nil {
		t.Fatalf("find init: %v", err)
	}
	if cmd.GroupID != groupConfig {
		t.Errorf("init group = %q, want %q", cmd.GroupID, groupConfig)
	}
	if flag := cmd.Flags().Lookup("dir"); flag == nil || flag.Usage != initDirFlagHelp {
		t.Errorf("init --dir = %v, want help %q", flag, initDirFlagHelp)
	}
	if flag := cmd.Flags().Lookup("dir"); flag != nil && flag.Usage == dirFlagHelp {
		t.Errorf("init --dir still uses the shared help %q", dirFlagHelp)
	}
	if cmd.Flags().Lookup("alias") == nil {
		t.Error("init has no --alias flag")
	}
	if cmd.Flags().Lookup("json") == nil {
		t.Error("init has no --json flag")
	}
}

// TestInitCommandReportsFingerprintAndAlias checks the two output lines and the
// call to InitDir.
func TestInitCommandReportsFingerprintAndAlias(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "persist")
	stub := &termcmdStub{}
	a, stdout, stderr := newTermcmdApp(stub)
	if got := a.runBroker(context.Background(), []string{"init", "--dir", dir, "--alias", "ci-runner"}); got != exitOK {
		t.Fatalf("run init = %d, want 0 (stderr %q)", got, stderr.String())
	}
	if len(stub.initCalls) != 1 || stub.initCalls[0].dir != dir || stub.initCalls[0].alias != "ci-runner" {
		t.Fatalf("init calls = %+v, want dir %s alias ci-runner", stub.initCalls, dir)
	}
	want := fmt.Sprintf("Initialised persistence directory %s: fingerprint %s, alias ci-runner.\n"+
		"Add relay entries with peers relay add <name> --dir %s, print its card with peers broker card --dir %s, and commit the directory except state/.\n",
		dir, testInitFingerprint, dir, dir)
	if stdout.String() != want {
		t.Errorf("stdout = %q, want %q", stdout.String(), want)
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", stderr.String())
	}
}

// TestInitCommandJSON checks the --json document members and their order.
func TestInitCommandJSON(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "persist")
	stub := &termcmdStub{}
	a, stdout, stderr := newTermcmdApp(stub)
	if got := a.runBroker(context.Background(), []string{"init", "--json", "--alias", "ci-runner", "--dir", dir}); got != exitOK {
		t.Fatalf("run init --json = %d, want 0 (stderr %q)", got, stderr.String())
	}
	want := fmt.Sprintf(`{"format":1,"dir":%q,"fingerprint":%q,"alias":"ci-runner"}`+"\n", dir, testInitFingerprint)
	if stdout.String() != want {
		t.Errorf("stdout = %q, want %q", stdout.String(), want)
	}
	var doc map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &doc); err != nil {
		t.Fatalf("stdout is not JSON: %v", err)
	}
	if doc["dir"] != dir || doc["fingerprint"] != testInitFingerprint || doc["alias"] != "ci-runner" {
		t.Errorf("document = %v, want dir, fingerprint and alias", doc)
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", stderr.String())
	}
}

// TestInitCommandUsageErrors checks missing --alias, missing --dir and a
// relative --dir: usage error, nothing initialised.
func TestInitCommandUsageErrors(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "persist")
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"missing alias", []string{"init", "--dir", dir}, "missing --alias"},
		{"missing dir", []string{"init", "--alias", "ci-runner"}, "missing --dir"},
		{"relative dir", []string{"init", "--dir", filepath.Join("rel", "persist"), "--alias", "ci-runner"}, "must be an absolute path"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{}
			a, stdout, stderr := newTermcmdApp(stub)
			if got := a.runBroker(context.Background(), tc.args); got != exitUsage {
				t.Fatalf("run init = %d, want %d (stderr %q)", got, exitUsage, stderr.String())
			}
			if len(stub.initCalls) != 0 {
				t.Errorf("InitDir called %d times, want 0", len(stub.initCalls))
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Errorf("stderr = %q, want %q", stderr.String(), tc.want)
			}
		})
	}
}

// TestInitCommandRefusalWritesNoStdout checks that a refused InitDir exits 1
// with its reason and writes nothing to standard output, JSON included.
func TestInitCommandRefusalWritesNoStdout(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "persist")
	refusal := errors.New("the persistence directory " + dir + " is already initialised; it holds fingerprint abc")
	for _, extra := range [][]string{nil, {"--json"}} {
		args := append([]string{"init", "--dir", dir, "--alias", "other"}, extra...)
		stub := &termcmdStub{initDir: func(string, string) (string, error) { return "", refusal }}
		a, stdout, stderr := newTermcmdApp(stub)
		if got := a.runBroker(context.Background(), args); got != exitFailure {
			t.Fatalf("run %v = %d, want %d", args, got, exitFailure)
		}
		if stdout.Len() != 0 {
			t.Errorf("run %v stdout = %q, want empty", args, stdout.String())
		}
		if !strings.Contains(stderr.String(), refusal.Error()) {
			t.Errorf("run %v stderr = %q, want %q", args, stderr.String(), refusal.Error())
		}
	}
}
