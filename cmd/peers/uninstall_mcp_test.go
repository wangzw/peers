package main

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

type mcpFakeRun struct {
	output map[string]string
	errs   map[string]error
	calls  []string
}

func (f *mcpFakeRun) run(name string, args ...string) ([]byte, error) {
	key := strings.Join(append([]string{name}, args...), " ")
	f.calls = append(f.calls, key)
	if err := f.errs[key]; err != nil {
		return nil, err
	}
	if out, ok := f.output[key]; ok {
		return []byte(out), nil
	}
	return nil, errors.New("unexpected command " + key)
}

// TestRemoveMCPRegistrationRemovesMatchingCommand checks that a registration
// running the same binary is removed.
func TestRemoveMCPRegistrationRemovesMatchingCommand(t *testing.T) {
	fake := &mcpFakeRun{output: map[string]string{
		"claude mcp get peer":            "peer:\n  Scope: user\n  Command: /usr/local/bin/peers\n  Args: mcp\n",
		"claude mcp remove -s user peer": "removed\n",
	}}

	outcome, err := removeMCPRegistration(fake.run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeMCPRegistration: %v", err)
	}
	if outcome != "removed the peer MCP registration" {
		t.Errorf("outcome = %q", outcome)
	}
	if !slices.Contains(fake.calls, "claude mcp remove -s user peer") {
		t.Errorf("calls = %q, want the registration removed", fake.calls)
	}
}

// TestRemoveMCPRegistrationLeavesAnotherCommand checks that a registration
// pointing at another binary is left unchanged.
func TestRemoveMCPRegistrationLeavesAnotherCommand(t *testing.T) {
	fake := &mcpFakeRun{output: map[string]string{
		"claude mcp get peer": "peer:\n  Command: /opt/other/peers\n",
	}}
	outcome, err := removeMCPRegistration(fake.run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeMCPRegistration: %v", err)
	}
	if !strings.Contains(outcome, "/opt/other/peers") || !strings.Contains(outcome, "left unchanged") {
		t.Errorf("outcome = %q, want the other command named and left unchanged", outcome)
	}
	for _, call := range fake.calls {
		if strings.Contains(call, "mcp remove") {
			t.Errorf("removed a registration that points elsewhere: %q", call)
		}
	}
}

// TestRemoveMCPRegistrationLeavesAProgramNameLink checks that a registration
// naming a program-name link path is not the client binary and stays.
func TestRemoveMCPRegistrationLeavesAProgramNameLink(t *testing.T) {
	fake := &mcpFakeRun{output: map[string]string{
		"claude mcp get peer": "peer:\n  Command: /usr/local/bin/peers-broker\n",
	}}
	outcome, err := removeMCPRegistration(fake.run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeMCPRegistration: %v", err)
	}
	if !strings.Contains(outcome, "/usr/local/bin/peers-broker") || !strings.Contains(outcome, "left unchanged") {
		t.Errorf("outcome = %q, want the link named and left unchanged", outcome)
	}
	for _, call := range fake.calls {
		if strings.Contains(call, "mcp remove") {
			t.Errorf("removed a registration that names a program-name link: %q", call)
		}
	}
}

// TestRemoveMCPRegistrationWithoutClaude checks that a missing claude is
// reported with the manual command.
func TestRemoveMCPRegistrationWithoutClaude(t *testing.T) {
	fake := &mcpFakeRun{errs: map[string]error{
		"claude mcp get peer": exec.ErrNotFound,
	}}
	outcome, err := removeMCPRegistration(fake.run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeMCPRegistration: %v", err)
	}
	if !strings.Contains(outcome, "claude was not found") || !strings.Contains(outcome, "claude mcp remove -s user peer") {
		t.Errorf("outcome = %q, want the manual command", outcome)
	}
}

// TestRemoveMCPRegistrationWithoutCommandLine checks that a registration with
// no command line is left unchanged.
func TestRemoveMCPRegistrationWithoutCommandLine(t *testing.T) {
	fake := &mcpFakeRun{output: map[string]string{
		"claude mcp get peer": "peer:\n  Scope: user\n",
	}}
	outcome, err := removeMCPRegistration(fake.run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeMCPRegistration: %v", err)
	}
	if !strings.Contains(outcome, "left unchanged") {
		t.Errorf("outcome = %q, want left unchanged", outcome)
	}
}

func fakeLoginShell(goos, account, shell string) map[string]string {
	if goos == "darwin" {
		return map[string]string{
			"dscl . -read /Users/" + account + " UserShell": "UserShell: " + shell + "\n",
		}
	}
	return map[string]string{
		"getent passwd " + account: account + ":x:2000:2000:Bob:/home/" + account + ":" + shell + "\n",
	}
}

func useHostGOOS(t *testing.T, goos string) {
	t.Helper()
	previous := mcpHostGOOS
	mcpHostGOOS = goos
	t.Cleanup(func() { mcpHostGOOS = previous })
}

// TestRemoveMCPRegistrationForAnotherAccount checks that another account's
// registration is reached through sudo.
func TestRemoveMCPRegistrationForAnotherAccount(t *testing.T) {
	for _, goos := range []string{"linux", "darwin"} {
		t.Run(goos, func(t *testing.T) {
			useHostGOOS(t, goos)
			const (
				get    = "sudo -u bob -H /usr/local/bin/claude mcp get peer"
				remove = "sudo -u bob -H /usr/local/bin/claude mcp remove -s user peer"
			)
			output := fakeLoginShell(goos, "bob", "/bin/bash")
			output["sudo -u bob -H /bin/bash -lc command -v claude"] = "/usr/local/bin/claude\n"
			output[get] = "peer:\n  Command: /usr/local/bin/peers\n"
			output[remove] = "removed\n"
			fake := &mcpFakeRun{output: output}
			outcome, err := removeMCPRegistration(fake.run, "bob", []string{"/usr/local/bin/peers"})
			if err != nil {
				t.Fatalf("removeMCPRegistration: %v", err)
			}
			if outcome != "removed the peer MCP registration for bob" {
				t.Errorf("outcome = %q", outcome)
			}
			if !slices.Contains(fake.calls, remove) {
				t.Errorf("calls = %q, want %q", fake.calls, remove)
			}
		})
	}
}

// TestRemoveMCPRegistrationForAnotherAccountWithoutClaude checks that another
// account with no claude gets the manual command.
func TestRemoveMCPRegistrationForAnotherAccountWithoutClaude(t *testing.T) {
	for _, goos := range []string{"linux", "darwin"} {
		t.Run(goos, func(t *testing.T) {
			useHostGOOS(t, goos)
			fake := &mcpFakeRun{
				output: fakeLoginShell(goos, "bob", "/bin/sh"),
				errs: map[string]error{
					"sudo -u bob -H /bin/sh -lc command -v claude": exec.ErrNotFound,
				},
			}
			outcome, err := removeMCPRegistration(fake.run, "bob", []string{"/usr/local/bin/peers"})
			if err != nil {
				t.Fatalf("removeMCPRegistration: %v", err)
			}
			if !strings.Contains(outcome, "sudo -u bob -H claude mcp remove -s user peer") {
				t.Errorf("outcome = %q, want the manual command for bob", outcome)
			}
		})
	}
}

// TestRemoveMCPRegistrationReportsUnreadableRegistration checks that an
// unreadable registration is reported and left unchanged.
func TestRemoveMCPRegistrationReportsUnreadableRegistration(t *testing.T) {
	fake := &mcpFakeRun{errs: map[string]error{
		"claude mcp get peer": errors.New("exit status 1"),
	}}
	outcome, err := removeMCPRegistration(fake.run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeMCPRegistration: %v", err)
	}
	if !strings.Contains(outcome, "could not be read") {
		t.Errorf("outcome = %q, want it to say the registration was left unchanged", outcome)
	}
}

// TestRemoveMCPRegistrationReportsRemoveFailure checks that a failed removal is
// returned as an error.
func TestRemoveMCPRegistrationReportsRemoveFailure(t *testing.T) {
	fake := &mcpFakeRun{
		output: map[string]string{
			"claude mcp get peer": "peer:\n  Command: /usr/local/bin/peers\n",
		},
		errs: map[string]error{
			"claude mcp remove -s user peer": errors.New("denied"),
		},
	}
	if _, err := removeMCPRegistration(fake.run, "", []string{"/usr/local/bin/peers"}); err == nil {
		t.Fatal("removeMCPRegistration succeeded although the removal failed")
	}
}

// TestRemoveMCPRegistrationMatchesEitherBinary checks that a registration whose
// command is any of the installation's binaries is removed.
func TestRemoveMCPRegistrationMatchesEitherBinary(t *testing.T) {
	fake := &mcpFakeRun{output: map[string]string{
		"claude mcp get peer":            "peer:\n  Command: /opt/peers/bin/peers\n",
		"claude mcp remove -s user peer": "removed\n",
	}}
	outcome, err := removeMCPRegistration(fake.run, "", []string{"/usr/local/bin/peers", "/opt/peers/bin/peers"})
	if err != nil {
		t.Fatalf("removeMCPRegistration: %v", err)
	}
	if outcome != "removed the peer MCP registration" {
		t.Errorf("outcome = %q", outcome)
	}
	if !slices.Contains(fake.calls, "claude mcp remove -s user peer") {
		t.Errorf("calls = %q, want the registration removed", fake.calls)
	}
}

// codexGetDocument is a `codex mcp get peer --json` document for command and
// args.
func codexGetDocument(command string, args ...string) string {
	encoded, _ := json.Marshal(map[string]any{
		"name": "peer",
		"transport": map[string]any{
			"type":    "stdio",
			"command": command,
			"args":    args,
		},
	})
	return string(encoded)
}

// TestRemoveCodexRegistrationRemovesMatchingCommand checks that a Codex CLI
// registration running the same binary with mcp --agent-type codex is removed.
func TestRemoveCodexRegistrationRemovesMatchingCommand(t *testing.T) {
	fake := &mcpFakeRun{output: map[string]string{
		"codex mcp get peer --json": codexGetDocument("/usr/local/bin/peers", "mcp", "--agent-type", "codex"),
		"codex mcp remove peer":     "Removed global MCP server 'peer'.\n",
	}}
	outcome, err := removeCodexRegistration(fake.run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeCodexRegistration: %v", err)
	}
	if outcome != "removed the peer MCP registration from Codex CLI" {
		t.Errorf("outcome = %q", outcome)
	}
	if !slices.Contains(fake.calls, "codex mcp remove peer") {
		t.Errorf("calls = %q, want the registration removed", fake.calls)
	}
}

// TestRemoveCodexRegistrationLeavesAnotherCommand checks that a registration
// running another program is left unchanged.
func TestRemoveCodexRegistrationLeavesAnotherCommand(t *testing.T) {
	fake := &mcpFakeRun{output: map[string]string{
		"codex mcp get peer --json": codexGetDocument("/opt/other/peers", "mcp", "--agent-type", "codex"),
	}}
	outcome, err := removeCodexRegistration(fake.run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeCodexRegistration: %v", err)
	}
	if !strings.Contains(outcome, "/opt/other/peers") || !strings.Contains(outcome, "left unchanged") {
		t.Errorf("outcome = %q, want the other command named and left unchanged", outcome)
	}
	for _, call := range fake.calls {
		if strings.Contains(call, "mcp remove") {
			t.Errorf("removed a registration that points elsewhere: %q", call)
		}
	}
}

// TestRemoveCodexRegistrationLeavesOtherArguments checks that a registration
// of the right binary without mcp --agent-type codex is left unchanged.
func TestRemoveCodexRegistrationLeavesOtherArguments(t *testing.T) {
	fake := &mcpFakeRun{output: map[string]string{
		"codex mcp get peer --json": codexGetDocument("/usr/local/bin/peers", "mcp"),
	}}
	outcome, err := removeCodexRegistration(fake.run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeCodexRegistration: %v", err)
	}
	if !strings.Contains(outcome, "does not run mcp --agent-type codex") || !strings.Contains(outcome, "left unchanged") {
		t.Errorf("outcome = %q", outcome)
	}
	for _, call := range fake.calls {
		if strings.Contains(call, "mcp remove") {
			t.Errorf("removed a registration that runs another command: %q", call)
		}
	}
}

// TestRemoveCodexRegistrationWithoutCodex checks that a missing codex is
// reported with the manual command.
func TestRemoveCodexRegistrationWithoutCodex(t *testing.T) {
	fake := &mcpFakeRun{errs: map[string]error{
		"codex mcp get peer --json": exec.ErrNotFound,
	}}
	outcome, err := removeCodexRegistration(fake.run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeCodexRegistration: %v", err)
	}
	if !strings.Contains(outcome, "codex was not found") || !strings.Contains(outcome, "codex mcp remove peer") {
		t.Errorf("outcome = %q, want the manual command", outcome)
	}
}

// TestRemoveCodexRegistrationWithoutRegistration checks that codex's exit
// status 1 for a missing server is reported as no registration, not as an
// error, and removes nothing.
func TestRemoveCodexRegistrationWithoutRegistration(t *testing.T) {
	fake := &mcpFakeRun{errs: map[string]error{
		"codex mcp get peer --json": exitStatusOne(t),
	}}
	outcome, err := removeCodexRegistration(fake.run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeCodexRegistration: %v", err)
	}
	if outcome != "no peer MCP registration in Codex CLI" {
		t.Errorf("outcome = %q, want it to report no registration", outcome)
	}
	for _, call := range fake.calls {
		if strings.Contains(call, "mcp remove") {
			t.Errorf("removed a registration that does not exist: %q", call)
		}
	}
}

// exitStatusOne returns the error of a command that exits with status 1, as
// codex's mcp get does for a missing server.
func exitStatusOne(t *testing.T) error {
	t.Helper()

	err := exec.Command("sh", "-c", "exit 1").Run()
	if err == nil {
		t.Fatal("sh -c 'exit 1' succeeded")
	}
	if !hasExitStatus(err, 1) {
		t.Fatalf("sh -c 'exit 1' returned %v, want an exit status 1", err)
	}
	return err
}

// TestRemoveCodexRegistrationReportsUnparsableOutput checks that output that is
// not the JSON document is reported and left unchanged.
func TestRemoveCodexRegistrationReportsUnparsableOutput(t *testing.T) {
	fake := &mcpFakeRun{output: map[string]string{
		"codex mcp get peer --json": "not a json document\n",
	}}
	outcome, err := removeCodexRegistration(fake.run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeCodexRegistration: %v", err)
	}
	if !strings.Contains(outcome, "could not be read") || !strings.Contains(outcome, "left unchanged") {
		t.Errorf("outcome = %q", outcome)
	}
	for _, call := range fake.calls {
		if strings.Contains(call, "mcp remove") {
			t.Errorf("removed a registration it could not read: %q", call)
		}
	}
}

// TestRemoveCodexRegistrationForAnotherAccount checks that another account's
// registration is reached through sudo.
func TestRemoveCodexRegistrationForAnotherAccount(t *testing.T) {
	for _, goos := range []string{"linux", "darwin"} {
		t.Run(goos, func(t *testing.T) {
			useHostGOOS(t, goos)
			const (
				get    = "sudo -u bob -H /usr/local/bin/codex mcp get peer --json"
				remove = "sudo -u bob -H /usr/local/bin/codex mcp remove peer"
			)
			output := fakeLoginShell(goos, "bob", "/bin/bash")
			output["sudo -u bob -H /bin/bash -lc command -v codex"] = "/usr/local/bin/codex\n"
			output[get] = codexGetDocument("/usr/local/bin/peers", "mcp", "--agent-type", "codex")
			output[remove] = "Removed global MCP server 'peer'.\n"
			fake := &mcpFakeRun{output: output}
			outcome, err := removeCodexRegistration(fake.run, "bob", []string{"/usr/local/bin/peers"})
			if err != nil {
				t.Fatalf("removeCodexRegistration: %v", err)
			}
			if outcome != "removed the peer MCP registration from Codex CLI for bob" {
				t.Errorf("outcome = %q", outcome)
			}
			if !slices.Contains(fake.calls, remove) {
				t.Errorf("calls = %q, want %q", fake.calls, remove)
			}
		})
	}
}

// writeInstalledBinary writes an executable named peers into a fresh directory
// and returns the directory and the binary's resolved path.
func writeInstalledBinary(t *testing.T) (dir, binary string) {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	binary = filepath.Join(dir, "peers")
	if err := os.WriteFile(binary, []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	return dir, binary
}

// symlinkedPrefix returns a path that is a symbolic link to dir.
func symlinkedPrefix(t *testing.T, dir string) string {
	t.Helper()
	prefix := filepath.Join(t.TempDir(), "prefix")
	if err := os.Symlink(dir, prefix); err != nil {
		t.Fatal(err)
	}
	return prefix
}

// TestRemoveMCPRegistrationResolvesASymlinkedPrefix checks that a registration
// naming the client binary through a symbolic-linked install prefix is
// removed; the binary list holds the resolved client path, as the path with no
// service definition does.
func TestRemoveMCPRegistrationResolvesASymlinkedPrefix(t *testing.T) {
	dir, binary := writeInstalledBinary(t)
	command := filepath.Join(symlinkedPrefix(t, dir), "peers")
	withUninstallSeams(t, uninstallSeams{evalSymlinks: filepath.EvalSymlinks})
	fake := &mcpFakeRun{output: map[string]string{
		"claude mcp get peer":            "peer:\n  Command: " + command + "\n",
		"claude mcp remove -s user peer": "removed\n",
	}}
	outcome, err := removeMCPRegistration(fake.run, "", []string{binary})
	if err != nil {
		t.Fatalf("removeMCPRegistration: %v", err)
	}
	if outcome != "removed the peer MCP registration" {
		t.Errorf("outcome = %q", outcome)
	}
	if !slices.Contains(fake.calls, "claude mcp remove -s user peer") {
		t.Errorf("calls = %q, want the registration removed", fake.calls)
	}
}

// TestRemoveMCPRegistrationLeavesAnotherProgramBehindASymlinkedPrefix checks
// that a registration naming another program through a symbolic-linked install
// prefix is left unchanged.
func TestRemoveMCPRegistrationLeavesAnotherProgramBehindASymlinkedPrefix(t *testing.T) {
	dir, binary := writeInstalledBinary(t)
	if err := os.WriteFile(filepath.Join(dir, "other"), []byte("other"), 0o755); err != nil {
		t.Fatal(err)
	}
	command := filepath.Join(symlinkedPrefix(t, dir), "other")
	withUninstallSeams(t, uninstallSeams{evalSymlinks: filepath.EvalSymlinks})
	fake := &mcpFakeRun{output: map[string]string{
		"claude mcp get peer": "peer:\n  Command: " + command + "\n",
	}}
	outcome, err := removeMCPRegistration(fake.run, "", []string{binary})
	if err != nil {
		t.Fatalf("removeMCPRegistration: %v", err)
	}
	if !strings.Contains(outcome, "left unchanged") {
		t.Errorf("outcome = %q, want left unchanged", outcome)
	}
	for _, call := range fake.calls {
		if strings.Contains(call, "mcp remove") {
			t.Errorf("removed a registration that points elsewhere: %q", call)
		}
	}
}

// TestRemoveMCPRegistrationLeavesAMissingCommand checks that a registration
// whose command does not resolve is left unchanged.
func TestRemoveMCPRegistrationLeavesAMissingCommand(t *testing.T) {
	dir, binary := writeInstalledBinary(t)
	command := filepath.Join(dir, "gone", "peers")
	withUninstallSeams(t, uninstallSeams{evalSymlinks: filepath.EvalSymlinks})
	fake := &mcpFakeRun{output: map[string]string{
		"claude mcp get peer": "peer:\n  Command: " + command + "\n",
	}}
	outcome, err := removeMCPRegistration(fake.run, "", []string{binary})
	if err != nil {
		t.Fatalf("removeMCPRegistration: %v", err)
	}
	if !strings.Contains(outcome, "left unchanged") {
		t.Errorf("outcome = %q, want left unchanged", outcome)
	}
	for _, call := range fake.calls {
		if strings.Contains(call, "mcp remove") {
			t.Errorf("removed a registration whose command does not exist: %q", call)
		}
	}
}
