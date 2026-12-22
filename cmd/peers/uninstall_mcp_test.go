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

	"github.com/wangzw/peers/internal/progname"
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
	useEmptyOpencodeHome(t)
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
	useEmptyOpencodeHome(t)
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

// programNameLinkLayout writes a client binary and a relative program-name
// link beside it under a fresh temporary directory and returns their paths.
func programNameLinkLayout(t *testing.T, name string) (binary, link string) {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	binary = filepath.Join(dir, progname.Client)
	if err := os.WriteFile(binary, []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	link = filepath.Join(dir, name)
	if err := os.Symlink(progname.Client, link); err != nil {
		t.Fatal(err)
	}
	return binary, link
}

// TestRemoveMCPRegistrationLeavesAProgramNameLink checks that a registration
// naming a program-name link path is not the client binary and stays.
func TestRemoveMCPRegistrationLeavesAProgramNameLink(t *testing.T) {
	for _, name := range []string{progname.Broker, progname.Relay} {
		t.Run(name, func(t *testing.T) {
			useEmptyOpencodeHome(t)
			binary, link := programNameLinkLayout(t, name)
			fake := &mcpFakeRun{output: map[string]string{
				"claude mcp get peer": "peer:\n  Command: " + link + "\n",
			}}
			outcome, err := removeMCPRegistration(fake.run, "", []string{binary})
			if err != nil {
				t.Fatalf("removeMCPRegistration: %v", err)
			}
			if !strings.Contains(outcome, link) || !strings.Contains(outcome, "left unchanged") {
				t.Errorf("outcome = %q, want the link named and left unchanged", outcome)
			}
			for _, call := range fake.calls {
				if strings.Contains(call, "mcp remove") {
					t.Errorf("removed a registration that names a program-name link: %q", call)
				}
			}
		})
	}
}

// TestRemoveMCPRegistrationWithoutClaude checks that a missing claude is
// reported with the manual command.
func TestRemoveMCPRegistrationWithoutClaude(t *testing.T) {
	useEmptyOpencodeHome(t)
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
	useEmptyOpencodeHome(t)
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
	useEmptyOpencodeHome(t)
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
	useEmptyOpencodeHome(t)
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
	useEmptyOpencodeHome(t)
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

// TestRemoveCodexRegistrationResolvesASymlinkedPrefix checks that a Codex CLI
// registration naming the client binary through a symbolic-linked install
// prefix is removed; the binary list holds the resolved client path, as the path
// with no service definition does.
func TestRemoveCodexRegistrationResolvesASymlinkedPrefix(t *testing.T) {
	dir, binary := writeInstalledBinary(t)
	command := filepath.Join(symlinkedPrefix(t, dir), "peers")
	withUninstallSeams(t, uninstallSeams{evalSymlinks: filepath.EvalSymlinks})
	fake := &mcpFakeRun{output: map[string]string{
		"codex mcp get peer --json": codexGetDocument(command, "mcp", "--agent-type", "codex"),
		"codex mcp remove peer":     "Removed global MCP server 'peer'.\n",
	}}
	outcome, err := removeCodexRegistration(fake.run, "", []string{binary})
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

// TestRemoveCodexRegistrationLeavesAnotherProgramBehindASymlinkedPrefix checks
// that a Codex CLI registration naming another program through a
// symbolic-linked install prefix is left unchanged.
func TestRemoveCodexRegistrationLeavesAnotherProgramBehindASymlinkedPrefix(t *testing.T) {
	dir, binary := writeInstalledBinary(t)
	if err := os.WriteFile(filepath.Join(dir, "other"), []byte("other"), 0o755); err != nil {
		t.Fatal(err)
	}
	command := filepath.Join(symlinkedPrefix(t, dir), "other")
	withUninstallSeams(t, uninstallSeams{evalSymlinks: filepath.EvalSymlinks})
	fake := &mcpFakeRun{output: map[string]string{
		"codex mcp get peer --json": codexGetDocument(command, "mcp", "--agent-type", "codex"),
	}}
	outcome, err := removeCodexRegistration(fake.run, "", []string{binary})
	if err != nil {
		t.Fatalf("removeCodexRegistration: %v", err)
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

// TestRemoveMCPRegistrationRemovesOpencodeOnly checks that an opencode
// registration is removed without claude being asked to remove it, which would
// run the opencode command as a program.
func TestRemoveMCPRegistrationRemovesOpencodeOnly(t *testing.T) {
	dir := useEmptyOpencodeHome(t)
	path := writeOpencodeConfig(t, dir, "opencode.json", `{"mcp": {"servers": {"peer": {"type": "local", "command": ["/usr/local/bin/peers", "mcp", "--agent-type", "opencode"]}}}}`)
	fake := &mcpFakeRun{errs: map[string]error{
		"claude mcp get peer": errors.New("exit status 1"),
	}}

	outcome, err := removeMCPRegistration(fake.run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeMCPRegistration: %v", err)
	}
	if !strings.Contains(outcome, "removed the peer MCP registration from opencode") {
		t.Errorf("outcome = %q, want the opencode removal", outcome)
	}
	for _, call := range fake.calls {
		if strings.Contains(call, "mcp remove") {
			t.Errorf("claude was asked to remove the opencode registration: %q", call)
		}
	}
	if data, err := os.ReadFile(path); err != nil {
		t.Fatal(err)
	} else if strings.Contains(string(data), `"peer"`) {
		t.Errorf("the peer server remains:\n%s", data)
	}
}

// useEmptyOpencodeHome points the running account's opencode configuration at a
// fresh directory, so a test never reads the one on the machine.
func useEmptyOpencodeHome(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", dir)
	t.Setenv("HOME", dir)
	return filepath.Join(dir, "opencode")
}

// readOpencodeConfig reads path and fails the test on an error.
func readOpencodeConfig(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return data
}

// writeOpencodeConfig writes content to the named file under dir, creating the
// directory, and returns its path.
func writeOpencodeConfig(t *testing.T, dir, name, content string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	return path
}

const opencodePeerEntry = `"peer": {
        "type": "local",
        "command": ["/usr/local/bin/peers", "mcp", "--agent-type", "opencode"]
      }`

func opencodeConfigWithPeer() string {
	return `{
  "theme": "dark",
  "mcp": {
    "servers": {
      "alpha": {"type": "local", "command": ["/usr/bin/alpha"]},
      ` + opencodePeerEntry + `,
      "zeta": {"type": "local", "command": ["/usr/bin/zeta"]}
    }
  },
  "autoupdate": false
}
`
}

// TestRemoveOpencodeMCPRegistrationRemovesMatchingEntry checks that the account's
// own peer server is removed while every other member keeps its value and order
// and the file keeps its mode.
func TestRemoveOpencodeMCPRegistrationRemovesMatchingEntry(t *testing.T) {
	dir := useEmptyOpencodeHome(t)
	path := writeOpencodeConfig(t, dir, "opencode.json", opencodeConfigWithPeer())
	if err := os.Chmod(path, 0o640); err != nil {
		t.Fatal(err)
	}

	outcome, err := removeOpencodeMCPRegistration((&mcpFakeRun{}).run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeOpencodeMCPRegistration: %v", err)
	}
	if outcome != "removed the peer MCP registration from opencode" {
		t.Errorf("outcome = %q", outcome)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	out := string(data)
	if strings.Contains(out, `"peer"`) {
		t.Errorf("the peer server remains:\n%s", out)
	}
	alpha, zeta := strings.Index(out, `"alpha"`), strings.Index(out, `"zeta"`)
	if alpha < 0 || zeta < 0 || alpha > zeta {
		t.Errorf("another server is missing or reordered:\n%s", out)
	}
	for _, want := range []string{`"theme": "dark"`, `"/usr/bin/alpha"`, `"/usr/bin/zeta"`, `"autoupdate": false`} {
		if !strings.Contains(out, want) {
			t.Errorf("configuration lost %s:\n%s", want, out)
		}
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o640 {
		t.Errorf("mode = %#o, want 0640", info.Mode().Perm())
	}
}

// TestRemoveOpencodeMCPRegistrationLeavesAnotherProgram checks that a peer server
// running another binary is left unchanged.
func TestRemoveOpencodeMCPRegistrationLeavesAnotherProgram(t *testing.T) {
	dir := useEmptyOpencodeHome(t)
	content := `{"mcp": {"servers": {"peer": {"type": "local", "command": ["/opt/other/peers", "mcp", "--agent-type", "opencode"]}}}}`
	path := writeOpencodeConfig(t, dir, "opencode.json", content)

	outcome, err := removeOpencodeMCPRegistration((&mcpFakeRun{}).run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeOpencodeMCPRegistration: %v", err)
	}
	if !strings.Contains(outcome, "/opt/other/peers") || !strings.Contains(outcome, "left unchanged") {
		t.Errorf("outcome = %q, want the other command named and left unchanged", outcome)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != content {
		t.Errorf("the file changed:\n%s", data)
	}
}

// TestRemoveOpencodeMCPRegistrationLeavesFileWithComments checks that a JSONC
// configuration is left unchanged and the manual step is printed.
func TestRemoveOpencodeMCPRegistrationLeavesFileWithComments(t *testing.T) {
	dir := useEmptyOpencodeHome(t)
	content := "{\n  // keep this note\n  \"mcp\": {\"servers\": {" + opencodePeerEntry + "}}\n}\n"
	path := writeOpencodeConfig(t, dir, "opencode.jsonc", content)

	outcome, err := removeOpencodeMCPRegistration((&mcpFakeRun{}).run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeOpencodeMCPRegistration: %v", err)
	}
	for _, want := range []string{"comments", "peer", "manually"} {
		if !strings.Contains(outcome, want) {
			t.Errorf("outcome = %q, want it to contain %q", outcome, want)
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != content {
		t.Errorf("the file changed:\n%s", data)
	}
}

// TestRemoveOpencodeMCPRegistrationWithoutFile checks that a missing
// configuration is not an error and produces no outcome.
func TestRemoveOpencodeMCPRegistrationWithoutFile(t *testing.T) {
	useEmptyOpencodeHome(t)
	outcome, err := removeOpencodeMCPRegistration((&mcpFakeRun{}).run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeOpencodeMCPRegistration: %v", err)
	}
	if outcome != "" {
		t.Errorf("outcome = %q, want none", outcome)
	}
}

// TestRemoveOpencodeMCPRegistrationWithoutPeerEntry checks that a configuration
// without a peer server is left unchanged and produces no outcome.
func TestRemoveOpencodeMCPRegistrationWithoutPeerEntry(t *testing.T) {
	dir := useEmptyOpencodeHome(t)
	content := `{"mcp": {"servers": {"alpha": {"type": "local", "command": ["/usr/bin/alpha"]}}}}`
	path := writeOpencodeConfig(t, dir, "opencode.json", content)

	outcome, err := removeOpencodeMCPRegistration((&mcpFakeRun{}).run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeOpencodeMCPRegistration: %v", err)
	}
	if outcome != "" {
		t.Errorf("outcome = %q, want none", outcome)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != content {
		t.Errorf("the file changed:\n%s", data)
	}
}

// TestRemoveOpencodeMCPRegistrationRemovesFirstMember checks that a peer server
// first in mcp.servers is removed with the comma that follows it, leaving the
// rest valid and unchanged.
func TestRemoveOpencodeMCPRegistrationRemovesFirstMember(t *testing.T) {
	dir := useEmptyOpencodeHome(t)
	content := `{
  "mcp": {
    "servers": {
      "peer": {"type": "local", "command": ["/usr/local/bin/peers", "mcp", "--agent-type", "opencode"]},
      "zeta": {"type": "local", "command": ["/usr/bin/zeta"]}
    }
  }
}
`
	path := writeOpencodeConfig(t, dir, "opencode.json", content)

	if _, err := removeOpencodeMCPRegistration((&mcpFakeRun{}).run, "", []string{"/usr/local/bin/peers"}); err != nil {
		t.Fatalf("removeOpencodeMCPRegistration: %v", err)
	}
	out := readOpencodeConfig(t, path)
	if strings.Contains(string(out), `"peer"`) {
		t.Errorf("the peer server remains:\n%s", out)
	}
	if !strings.Contains(string(out), `"zeta"`) {
		t.Errorf("the following member was lost:\n%s", out)
	}
	if !json.Valid(out) {
		t.Errorf("the result is not valid JSON:\n%s", out)
	}
}

// TestRemoveOpencodeMCPRegistrationKeepsOtherMembersBytes checks that removing
// the peer server leaves every other member's text byte for byte, including
// characters a JSON encoder escapes by default.
func TestRemoveOpencodeMCPRegistrationKeepsOtherMembersBytes(t *testing.T) {
	dir := useEmptyOpencodeHome(t)
	content := `{
  "theme": "dark",
  "note": "a & b < c > d",
  "mcp": {
    "servers": {
      "alpha": {"type": "local", "command": ["/usr/bin/alpha"],
        "env": {"X": "1 & 2"}},
      "peer": {"type": "local", "command": ["/usr/local/bin/peers", "mcp", "--agent-type", "opencode"]},
      "zeta": {"type": "local", "command": ["/usr/bin/zeta"]}
    }
  }
}
`
	path := writeOpencodeConfig(t, dir, "opencode.json", content)

	if _, err := removeOpencodeMCPRegistration((&mcpFakeRun{}).run, "", []string{"/usr/local/bin/peers"}); err != nil {
		t.Fatalf("removeOpencodeMCPRegistration: %v", err)
	}
	out := string(readOpencodeConfig(t, path))
	if strings.Contains(out, `"peer"`) {
		t.Errorf("the peer server remains:\n%s", out)
	}
	for _, want := range []string{
		`"theme": "dark"`,
		`"note": "a & b < c > d"`,
		`"/usr/bin/alpha"`,
		`"env": {"X": "1 & 2"}`,
		`"/usr/bin/zeta"`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("another member's bytes changed, want %s:\n%s", want, out)
		}
	}
}

// TestRemoveOpencodeMCPRegistrationKeepsSymlink checks that a symlinked
// configuration stays a symlink and its target is the file edited.
func TestRemoveOpencodeMCPRegistrationKeepsSymlink(t *testing.T) {
	dir := useEmptyOpencodeHome(t)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	target := filepath.Join(dir, "opencode-target.json")
	content := `{"mcp": {"servers": {"peer": {"type": "local", "command": ["/usr/local/bin/peers", "mcp", "--agent-type", "opencode"]}}}}`
	if err := os.WriteFile(target, []byte(content), 0o600); err != nil {
		t.Fatalf("writing %s: %v", target, err)
	}
	path := filepath.Join(dir, "opencode.json")
	if err := os.Symlink("opencode-target.json", path); err != nil {
		t.Fatalf("linking %s: %v", path, err)
	}

	outcome, err := removeOpencodeMCPRegistration((&mcpFakeRun{}).run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeOpencodeMCPRegistration: %v", err)
	}
	if outcome != "removed the peer MCP registration from opencode" {
		t.Errorf("outcome = %q", outcome)
	}
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("lstat %s: %v", path, err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		t.Errorf("%s is no longer a symbolic link; mode %v", path, info.Mode())
	}
	if link, err := os.Readlink(path); err != nil {
		t.Fatalf("readlink %s: %v", path, err)
	} else if link != "opencode-target.json" {
		t.Errorf("link target = %q, want opencode-target.json", link)
	}
	if out := string(readOpencodeConfig(t, target)); strings.Contains(out, `"peer"`) {
		t.Errorf("the peer server remains in the link target:\n%s", out)
	}
}

// TestRemoveOpencodeMCPRegistrationLeavesInvalidJSON checks that a file that is
// not plain JSON, with no comments, is left unchanged and the manual step is
// printed.
func TestRemoveOpencodeMCPRegistrationLeavesInvalidJSON(t *testing.T) {
	dir := useEmptyOpencodeHome(t)
	content := `{"theme": "dark", "mcp": {"servers": {"peer": }}}`
	path := writeOpencodeConfig(t, dir, "opencode.json", content)

	outcome, err := removeOpencodeMCPRegistration((&mcpFakeRun{}).run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeOpencodeMCPRegistration: %v", err)
	}
	for _, want := range []string{"not valid JSON", "manually"} {
		if !strings.Contains(outcome, want) {
			t.Errorf("outcome = %q, want it to contain %q", outcome, want)
		}
	}
	if out := string(readOpencodeConfig(t, path)); out != content {
		t.Errorf("the file changed:\n%s", out)
	}
}

// TestRemoveOpencodeMCPRegistrationPrefersJsonc checks that opencode.jsonc is
// used when it exists, even beside an opencode.json.
func TestRemoveOpencodeMCPRegistrationPrefersJsonc(t *testing.T) {
	dir := useEmptyOpencodeHome(t)
	writeOpencodeConfig(t, dir, "opencode.json", `{"theme": "dark"}`)
	jsonc := writeOpencodeConfig(t, dir, "opencode.jsonc", `{"mcp": {"servers": {`+opencodePeerEntry+`}}}`)

	outcome, err := removeOpencodeMCPRegistration((&mcpFakeRun{}).run, "", []string{"/usr/local/bin/peers"})
	if err != nil {
		t.Fatalf("removeOpencodeMCPRegistration: %v", err)
	}
	if outcome != "removed the peer MCP registration from opencode" {
		t.Errorf("outcome = %q", outcome)
	}
	data, err := os.ReadFile(jsonc)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), `"peer"`) {
		t.Errorf("the peer server remains in the JSONC file:\n%s", data)
	}
}

// TestOpencodePeerCommandChecksTheArguments checks that opencodePeerCommand
// returns the binary only for a local server running mcp --agent-type opencode,
// not merely for an entry whose first command word matches.
func TestOpencodePeerCommandChecksTheArguments(t *testing.T) {
	cases := []struct {
		name   string
		entry  string
		want   string
		wantOK bool
	}{
		{
			name:   "a local peers server for opencode",
			entry:  `{"type": "local", "command": ["/usr/local/bin/peers", "mcp", "--agent-type", "opencode"]}`,
			want:   "/usr/local/bin/peers",
			wantOK: true,
		},
		{
			name:  "a command with fewer arguments",
			entry: `{"type": "local", "command": ["/usr/local/bin/peers", "mcp"]}`,
		},
		{
			name:  "a command for another agent type",
			entry: `{"type": "local", "command": ["/usr/local/bin/peers", "mcp", "--agent-type", "claude-code"]}`,
		},
		{
			name:  "a remote server",
			entry: `{"type": "remote", "command": ["/usr/local/bin/peers", "mcp", "--agent-type", "opencode"]}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := useEmptyOpencodeHome(t)
			writeOpencodeConfig(t, dir, "opencode.json", `{"mcp": {"servers": {"peer": `+tc.entry+`}}}`)
			got, ok := opencodePeerCommand((&mcpFakeRun{}).run, "")
			if got != tc.want || ok != tc.wantOK {
				t.Errorf("opencodePeerCommand = (%q, %v), want (%q, %v)", got, ok, tc.want, tc.wantOK)
			}
		})
	}
}

// TestOpencodeConfigDirForAnotherAccount checks that the directory comes from
// the account's own environment, read through sudo.
func TestOpencodeConfigDirForAnotherAccount(t *testing.T) {
	const ask = `sudo -u bob -H /bin/bash -lc printf '%s\n%s\n' "${XDG_CONFIG_HOME-}" "$HOME"`
	cases := []struct {
		name  string
		reply string
		want  string
	}{
		{name: "an explicit XDG_CONFIG_HOME", reply: "/home/bob/.xdg\n/home/bob\n", want: "/home/bob/.xdg/opencode"},
		{name: "the home directory fallback", reply: "\n/home/bob\n", want: "/home/bob/.config/opencode"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			useHostGOOS(t, "linux")
			output := fakeLoginShell("linux", "bob", "/bin/bash")
			output[ask] = tc.reply
			fake := &mcpFakeRun{output: output}
			dir, ok := opencodeConfigDir(fake.run, "bob")
			if !ok {
				t.Fatal("opencodeConfigDir failed")
			}
			if dir != tc.want {
				t.Errorf("dir = %q, want %q", dir, tc.want)
			}
			if !slices.Contains(fake.calls, ask) {
				t.Errorf("calls = %q, want %q", fake.calls, ask)
			}
		})
	}
}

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

func symlinkedPrefix(t *testing.T, dir string) string {
	t.Helper()
	prefix := filepath.Join(t.TempDir(), "prefix")
	if err := os.Symlink(dir, prefix); err != nil {
		t.Fatal(err)
	}
	return prefix
}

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
