package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"runtime"
	"slices"
	"strings"
)

type mcpRunner func(name string, args ...string) ([]byte, error)

// mcpRegistration is what Claude Code reports for the peer MCP server; when
// command is empty, outcome says why.
type mcpRegistration struct {
	command string
	outcome string
	prefix  []string
}

// removeMCPRegistration removes account's "peer" registration in Claude Code
// when its command is one of binaries; an empty account means the running
// account. A missing claude or a registration pointing elsewhere is reported as
// an outcome, not an error.
func removeMCPRegistration(run func(name string, args ...string) ([]byte, error), account string, binaries []string) (outcome string, err error) {
	reg := lookupPeerMCP(run, account)
	if reg.command == "" {
		return reg.outcome, nil
	}
	if !slices.ContainsFunc(binaries, func(binary string) bool {
		return mcpCommandNames(reg.command, binary)
	}) {
		return fmt.Sprintf("the peer MCP registration runs %s; left unchanged", reg.command), nil
	}
	if _, err := runArgv(run, invocation(reg.prefix, "mcp", "remove", "-s", "user", "peer")); err != nil {
		return "", fmt.Errorf("mcp remove -s user peer: %w", err)
	}
	if account == "" {
		return "removed the peer MCP registration", nil
	}
	return "removed the peer MCP registration for " + account, nil
}

// mcpCommandNames reports whether command names path once both sides are
// resolved: a registration may name the file through a symbolic-linked prefix,
// and path may itself be a link to the file. A command that does not resolve
// names no file and so matches nothing.
func mcpCommandNames(command, path string) bool {
	if command == path {
		return true
	}
	target, err := uninstallEvalSymlinksFn(path)
	if err != nil {
		return false
	}
	if command == target {
		return true
	}
	resolved, err := uninstallEvalSymlinksFn(command)
	return err == nil && resolved == target
}

// lookupPeerMCP reads the peer registration; every failure is an outcome, so an
// unreadable registration must not stop the rest of an uninstall.
func lookupPeerMCP(run mcpRunner, account string) mcpRegistration {
	prefix, manual, found := claudeInvocation(run, account)
	if !found {
		return mcpRegistration{outcome: claudeNotFoundOutcome(manual)}
	}
	out, err := runArgv(run, invocation(prefix, "mcp", "get", "peer"))
	if err != nil {
		if account == "" && errors.Is(err, exec.ErrNotFound) {
			return mcpRegistration{outcome: claudeNotFoundOutcome(manual)}
		}
		return mcpRegistration{outcome: "the peer MCP registration could not be read; left unchanged"}
	}
	command := parseMCPCommand(out)
	if command == "" {
		return mcpRegistration{outcome: "the peer MCP registration does not show its command; left unchanged"}
	}
	return mcpRegistration{command: command, prefix: prefix}
}

func claudeInvocation(run mcpRunner, account string) (prefix []string, manual string, found bool) {
	if account == "" {
		return []string{"claude"}, "claude mcp remove -s user peer", true
	}
	shell := loginShell(run, account)
	manual = "sudo -u " + account + " -H claude mcp remove -s user peer"
	out, err := run("sudo", "-u", account, "-H", shell, "-lc", "command -v claude")
	path := strings.TrimSpace(string(out))
	if err != nil || path == "" {
		return nil, manual, false
	}
	return []string{"sudo", "-u", account, "-H", path},
		"sudo -u " + account + " -H " + path + " mcp remove -s user peer", true
}

// Tests set mcpHostGOOS so the login-shell lookup runs for both platforms on
// one host.
var mcpHostGOOS = runtime.GOOS

func loginShell(run mcpRunner, account string) string {
	switch mcpHostGOOS {
	case "darwin":
		if out, err := run("dscl", ".", "-read", "/Users/"+account, "UserShell"); err == nil {
			for _, line := range strings.Split(string(out), "\n") {
				if value, ok := strings.CutPrefix(strings.TrimSpace(line), "UserShell:"); ok {
					if shell := strings.TrimSpace(value); shell != "" {
						return shell
					}
				}
			}
		}
	default:
		if out, err := run("getent", "passwd", account); err == nil {
			fields := strings.Split(strings.TrimSpace(string(out)), ":")
			if len(fields) >= 7 && fields[6] != "" {
				return fields[6]
			}
		}
	}
	return "/bin/sh"
}

func parseMCPCommand(out []byte) string {
	for _, line := range strings.Split(string(out), "\n") {
		if value, ok := strings.CutPrefix(strings.TrimSpace(line), "Command:"); ok {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func claudeNotFoundOutcome(manual string) string {
	return "claude was not found; remove the registration manually with: " + manual
}

// invocation appends args without sharing prefix's backing array.
func invocation(prefix []string, args ...string) []string {
	return slices.Concat(prefix, args)
}

func runArgv(run mcpRunner, argv []string) ([]byte, error) {
	return run(argv[0], argv[1:]...)
}

// codexRegistration is what Codex CLI reports for the peer MCP server; when
// command is empty, outcome says why.
type codexRegistration struct {
	command string
	args    []string
	outcome string
	prefix  []string
}

// removeCodexRegistration removes account's "peer" registration in Codex CLI
// when it runs one of binaries with "mcp --agent-type codex"; an empty account
// means the running account. A missing codex, a registration pointing at
// another program or one running another command is reported as an outcome, not
// an error.
func removeCodexRegistration(run func(name string, args ...string) ([]byte, error), account string, binaries []string) (outcome string, err error) {
	reg := lookupPeerCodex(run, account)
	if reg.command == "" {
		return reg.outcome, nil
	}
	if !slices.Contains(binaries, reg.command) {
		return fmt.Sprintf("the peer MCP registration in Codex CLI runs %s; left unchanged", reg.command), nil
	}
	if !slices.Equal(reg.args, []string{"mcp", "--agent-type", "codex"}) {
		return "the peer MCP registration in Codex CLI does not run mcp --agent-type codex; left unchanged", nil
	}
	if _, err := runArgv(run, invocation(reg.prefix, "mcp", "remove", "peer")); err != nil {
		return "", fmt.Errorf("codex mcp remove peer: %w", err)
	}
	if account == "" {
		return "removed the peer MCP registration from Codex CLI", nil
	}
	return "removed the peer MCP registration from Codex CLI for " + account, nil
}

// lookupPeerCodex reads the peer registration Codex CLI reports; every failure
// is an outcome, so an unreadable registration must not stop the rest of an
// uninstall.
func lookupPeerCodex(run mcpRunner, account string) codexRegistration {
	prefix, manual, found := codexInvocation(run, account)
	if !found {
		return codexRegistration{outcome: codexNotFoundOutcome(manual)}
	}
	out, err := runArgv(run, invocation(prefix, "mcp", "get", "peer", "--json"))
	if err != nil {
		if account == "" && errors.Is(err, exec.ErrNotFound) {
			return codexRegistration{outcome: codexNotFoundOutcome(manual)}
		}
		// Codex CLI reports a missing server with exit status 1; every other
		// failure is left alone.
		if hasExitStatus(err, 1) {
			return codexRegistration{outcome: "no peer MCP registration in Codex CLI"}
		}
		return codexRegistration{outcome: "the peer MCP registration in Codex CLI could not be read; left unchanged"}
	}
	command, args, ok := parseCodexMCP(out)
	if !ok {
		return codexRegistration{outcome: "the peer MCP registration in Codex CLI could not be read; left unchanged"}
	}
	if command == "" {
		return codexRegistration{outcome: "the peer MCP registration in Codex CLI does not show its command; left unchanged"}
	}
	return codexRegistration{command: command, args: args, prefix: prefix}
}

func codexInvocation(run mcpRunner, account string) (prefix []string, manual string, found bool) {
	if account == "" {
		return []string{"codex"}, "codex mcp remove peer", true
	}
	shell := loginShell(run, account)
	manual = "sudo -u " + account + " -H codex mcp remove peer"
	out, err := run("sudo", "-u", account, "-H", shell, "-lc", "command -v codex")
	path := strings.TrimSpace(string(out))
	if err != nil || path == "" {
		return nil, manual, false
	}
	return []string{"sudo", "-u", account, "-H", path},
		"sudo -u " + account + " -H " + path + " mcp remove peer", true
}

// parseCodexMCP reads the command and args from `codex mcp get --json`; ok is
// false when the output is not the document that command prints.
func parseCodexMCP(out []byte) (command string, args []string, ok bool) {
	var doc struct {
		Transport struct {
			Command string   `json:"command"`
			Args    []string `json:"args"`
		} `json:"transport"`
	}
	if err := json.Unmarshal(out, &doc); err != nil {
		return "", nil, false
	}
	return doc.Transport.Command, doc.Transport.Args, true
}

func codexNotFoundOutcome(manual string) string {
	return "codex was not found; remove the registration manually with: " + manual
}

// hasExitStatus reports whether err is a process exit with status code.
func hasExitStatus(err error, code int) bool {
	var exit *exec.ExitError
	return errors.As(err, &exit) && exit.ExitCode() == code
}
