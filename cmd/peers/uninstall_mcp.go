package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"

	"github.com/wangzw/peers/internal/progname"
)

type mcpRunner func(name string, args ...string) ([]byte, error)

// mcpRegistration is what Claude Code reports for the peer MCP server; when
// command is empty, outcome says why.
type mcpRegistration struct {
	command string
	outcome string
	prefix  []string
}

// removeMCPRegistration removes account's "peer" registration in every agent
// program that has one, each pointing at one of binaries; an empty account
// means the running account. A registration pointing elsewhere or a program
// that is not installed is reported as an outcome, not an error.
func removeMCPRegistration(run func(name string, args ...string) ([]byte, error), account string, binaries []string) (outcome string, err error) {
	claude, err := removeClaudeMCPRegistration(run, account, binaries)
	if err != nil {
		return "", err
	}
	opencode, err := removeOpencodeMCPRegistration(run, account, binaries)
	if err != nil {
		return "", err
	}
	return strings.Join(slices.DeleteFunc([]string{claude, opencode}, func(s string) bool { return s == "" }), "\n"), nil
}

// removeClaudeMCPRegistration removes account's "peer" registration in Claude
// Code when its command is one of binaries. A missing claude or a registration
// pointing elsewhere is reported as an outcome, not an error.
func removeClaudeMCPRegistration(run func(name string, args ...string) ([]byte, error), account string, binaries []string) (outcome string, err error) {
	reg := lookupClaudePeerMCP(run, account)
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
// and path may itself be a link to the file. A command whose base name is a
// program-name link never matches, whether or not the link resolves to path:
// the link runs another program, selected by argv[0]. A command that does not
// resolve names no file and so matches nothing.
func mcpCommandNames(command, path string) bool {
	switch filepath.Base(command) {
	case progname.Broker, progname.Relay:
		return false
	}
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

// lookupPeerMCP reads the peer registration from Claude Code or, when that has
// none, from the account's global opencode configuration. Every failure is an
// outcome, so an unreadable registration must not stop the rest of an
// uninstall.
func lookupPeerMCP(run mcpRunner, account string) mcpRegistration {
	reg := lookupClaudePeerMCP(run, account)
	if reg.command != "" {
		return reg
	}
	if command, ok := opencodePeerCommand(run, account); ok {
		return mcpRegistration{command: command}
	}
	return reg
}

// lookupClaudePeerMCP reads the peer registration in Claude Code.
func lookupClaudePeerMCP(run mcpRunner, account string) mcpRegistration {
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
	if !slices.ContainsFunc(binaries, func(binary string) bool {
		return mcpCommandNames(reg.command, binary)
	}) {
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

// opencodePeerCommand returns the binary that account's opencode "peer" server
// runs, when the global configuration holds a local peers MCP server for
// opencode.
func opencodePeerCommand(run mcpRunner, account string) (string, bool) {
	dir, ok := opencodeConfigDir(run, account)
	if !ok {
		return "", false
	}
	path, exists := opencodeConfigPath(dir)
	if !exists {
		return "", false
	}
	doc, outcome := readOpencodePeer(path)
	if outcome != "" || doc.peer == nil || !doc.peer.isPeerServer() {
		return "", false
	}
	return doc.peer.command[0], true
}

// removeOpencodeMCPRegistration removes account's "peer" server from the global
// opencode configuration when it runs one of binaries with mcp --agent-type
// opencode. A missing configuration or server is not an error; a configuration
// that is left alone is reported as an outcome.
func removeOpencodeMCPRegistration(run mcpRunner, account string, binaries []string) (string, error) {
	dir, ok := opencodeConfigDir(run, account)
	if !ok {
		return "", nil
	}
	path, exists := opencodeConfigPath(dir)
	if !exists {
		return "", nil
	}
	doc, outcome := readOpencodePeer(path)
	if outcome != "" {
		return outcome, nil
	}
	if doc.peer == nil {
		return "", nil
	}
	if !doc.peer.runs(binaries) {
		return fmt.Sprintf("the peer MCP server in %s runs %s; left unchanged", path, strings.Join(doc.peer.command, " ")), nil
	}
	if err := removeOpencodePeer(path, doc.data, doc.field); err != nil {
		return "", err
	}
	if account == "" {
		return "removed the peer MCP registration from opencode", nil
	}
	return "removed the peer MCP registration from opencode for " + account, nil
}

// opencodeConfigDir returns the directory that holds account's global opencode
// configuration, $XDG_CONFIG_HOME/opencode or $HOME/.config/opencode. An empty
// account means the running account.
func opencodeConfigDir(run mcpRunner, account string) (string, bool) {
	xdg, home := os.Getenv("XDG_CONFIG_HOME"), os.Getenv("HOME")
	if account != "" {
		shell := loginShell(run, account)
		const ask = `printf '%s\n%s\n' "${XDG_CONFIG_HOME-}" "$HOME"`
		out, err := run("sudo", "-u", account, "-H", shell, "-lc", ask)
		if err != nil {
			return "", false
		}
		lines := strings.Split(strings.TrimRight(string(out), "\n"), "\n")
		if len(lines) != 2 {
			return "", false
		}
		xdg, home = lines[0], lines[1]
	}
	if xdg == "" {
		if home == "" {
			return "", false
		}
		xdg = filepath.Join(home, ".config")
	}
	return filepath.Join(xdg, "opencode"), true
}

// opencodeConfigPath returns the account's global opencode configuration file:
// opencode.jsonc when it exists, otherwise opencode.json. exists is false when
// neither is present, and path then names the file an installation would write.
func opencodeConfigPath(dir string) (path string, exists bool) {
	jsonc := filepath.Join(dir, "opencode.jsonc")
	if _, err := os.Stat(jsonc); err == nil {
		return jsonc, true
	}
	path = filepath.Join(dir, "opencode.json")
	if _, err := os.Stat(path); err == nil {
		return path, true
	}
	return path, false
}

// opencodePeer is the "peer" server of a global opencode configuration.
type opencodePeer struct {
	kind    string
	command []string
}

// isPeerServer reports whether the server is a local one running peers' MCP
// server for opencode, whatever binary it runs.
func (p opencodePeer) isPeerServer() bool {
	return p.kind == "local" && len(p.command) == 4 &&
		p.command[1] == "mcp" && p.command[2] == "--agent-type" && p.command[3] == "opencode"
}

// runs reports whether the server is a local peers MCP server for opencode
// running one of binaries.
func (p opencodePeer) runs(binaries []string) bool {
	return p.isPeerServer() && slices.Contains(binaries, p.command[0])
}

// opencodeConfig is a parsed global opencode configuration: the file's bytes,
// the "mcp.servers.peer" member's position, and the server it describes.
type opencodeConfig struct {
	data  []byte
	field *jsonField
	peer  *opencodePeer
}

// readOpencodePeer reads path and returns its document together with the "peer"
// server. An absent file or server returns no peer and no outcome; a file that
// must be left alone returns a non-empty outcome. A server whose command is not
// a plain string array still names a server, with no command.
func readOpencodePeer(path string) (opencodeConfig, string) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return opencodeConfig{}, ""
	}
	if err != nil {
		return opencodeConfig{}, "the opencode configuration " + path + " could not be read; left unchanged"
	}
	root, err := parseOrderedJSON(data)
	if err != nil {
		return opencodeConfig{}, `the opencode configuration ` + path + ` has comments or is not valid JSON; remove the "peer" entry from mcp.servers manually`
	}
	doc := opencodeConfig{data: data}
	servers := memberNode(root, "mcp", "servers")
	if servers == nil || servers.kind != '{' {
		return doc, ""
	}
	field := servers.field("peer")
	if field == nil {
		return doc, ""
	}
	doc.field = field
	doc.peer = &opencodePeer{}
	if field.value.kind != '{' {
		return doc, ""
	}
	if kind := field.value.field("type"); kind != nil && kind.value.kind == 's' {
		doc.peer.kind = kind.value.str
	}
	if command := field.value.field("command"); command != nil && command.value.kind == '[' {
		for _, item := range command.value.items {
			if item.kind != 's' {
				doc.peer.command = nil
				break
			}
			doc.peer.command = append(doc.peer.command, item.str)
		}
	}
	return doc, ""
}

// removeOpencodePeer removes the "peer" member from data and rewrites path with
// every other byte unchanged, keeping the file's mode and owner. A symbolic
// link is followed, so its target is edited and the link stays.
func removeOpencodePeer(path string, data []byte, field *jsonField) error {
	updated := spliceJSONMember(data, *field)
	target, err := filepath.EvalSymlinks(path)
	if err != nil {
		return fmt.Errorf("cannot resolve %s: %w", path, err)
	}
	info, err := os.Stat(target)
	if err != nil {
		return fmt.Errorf("cannot inspect %s: %w", target, err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(target), "."+filepath.Base(target)+".*")
	if err != nil {
		return fmt.Errorf("cannot write next to %s: %w", target, err)
	}
	name := tmp.Name()
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(name)
		}
	}()
	if _, err := tmp.Write(updated); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("cannot write %s: %w", name, err)
	}
	if err := tmp.Chmod(info.Mode().Perm()); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("cannot set the mode of %s: %w", name, err)
	}
	if st, ok := info.Sys().(*syscall.Stat_t); ok && os.Geteuid() == 0 {
		if err := tmp.Chown(int(st.Uid), int(st.Gid)); err != nil {
			_ = tmp.Close()
			return fmt.Errorf("cannot set the owner of %s: %w", name, err)
		}
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("cannot sync %s: %w", name, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("cannot close %s: %w", name, err)
	}
	if err := os.Rename(name, target); err != nil {
		return fmt.Errorf("cannot replace %s: %w", target, err)
	}
	committed = true
	return nil
}

// spliceJSONMember returns data with field's member removed and every other
// byte kept.
func spliceJSONMember(data []byte, field jsonField) []byte {
	start, valueEnd := field.keyStart, field.value.end
	left := start
	for left > 0 && isJSONSpace(data[left-1]) {
		left--
	}
	if left > 0 && data[left-1] == ',' {
		// A member precedes this one; drop the comma through the value.
		return spliceBytes(data, left-1, valueEnd)
	}
	// This is the first member. When another follows, drop the comma and the
	// space after it with this member.
	next := valueEnd
	for next < len(data) && isJSONSpace(data[next]) {
		next++
	}
	if next < len(data) && data[next] == ',' {
		next++
		for next < len(data) && isJSONSpace(data[next]) {
			next++
		}
		return spliceBytes(data, start, next)
	}
	return spliceBytes(data, start, valueEnd)
}

// spliceBytes returns a new slice with data[start:end] removed.
func spliceBytes(data []byte, start, end int) []byte {
	out := make([]byte, 0, len(data)-(end-start))
	out = append(out, data[:start]...)
	out = append(out, data[end:]...)
	return out
}

// jsonField is one object member: its key, the byte offset of the key's opening
// quote, and its value.
type jsonField struct {
	key      string
	keyStart int
	value    *jsonNode
}

// jsonNode is one JSON value with the byte offset one past its encoding and, for
// an object or an array, its members or elements in order.
type jsonNode struct {
	kind   byte // '{' for an object, '[' for an array, 's' for a string, 'v' otherwise
	str    string
	fields []jsonField
	items  []*jsonNode
	end    int
}

// field returns the member with key, or nil.
func (n *jsonNode) field(key string) *jsonField {
	for i := range n.fields {
		if n.fields[i].key == key {
			return &n.fields[i]
		}
	}
	return nil
}

// memberNode follows path through nested objects and returns the value, or nil
// when a step is missing or not an object.
func memberNode(n *jsonNode, path ...string) *jsonNode {
	for _, key := range path {
		if n == nil || n.kind != '{' {
			return nil
		}
		f := n.field(key)
		if f == nil {
			return nil
		}
		n = f.value
	}
	return n
}

// parseOrderedJSON decodes one JSON document into a tree that keeps every
// object's members in order and each value's byte offset. It fails on comments
// and on any other invalid JSON.
func parseOrderedJSON(data []byte) (*jsonNode, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	node, err := parseJSONNode(dec, data)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing data")
	}
	return node, nil
}

func parseJSONNode(dec *json.Decoder, data []byte) (*jsonNode, error) {
	token, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := token.(json.Delim); ok {
		switch delim {
		case '{':
			node := &jsonNode{kind: '{'}
			for dec.More() {
				before := int(dec.InputOffset())
				keyToken, err := dec.Token()
				if err != nil {
					return nil, err
				}
				key, ok := keyToken.(string)
				if !ok {
					return nil, fmt.Errorf("object key %v is not a string", keyToken)
				}
				keyStart := before
				for keyStart < len(data) && (data[keyStart] == ',' || isJSONSpace(data[keyStart])) {
					keyStart++
				}
				if keyStart >= len(data) || data[keyStart] != '"' {
					return nil, errors.New("object key not found")
				}
				value, err := parseJSONNode(dec, data)
				if err != nil {
					return nil, err
				}
				node.fields = append(node.fields, jsonField{key: key, keyStart: keyStart, value: value})
			}
			if _, err := dec.Token(); err != nil {
				return nil, err
			}
			node.end = int(dec.InputOffset())
			return node, nil
		case '[':
			node := &jsonNode{kind: '['}
			for dec.More() {
				value, err := parseJSONNode(dec, data)
				if err != nil {
					return nil, err
				}
				node.items = append(node.items, value)
			}
			if _, err := dec.Token(); err != nil {
				return nil, err
			}
			node.end = int(dec.InputOffset())
			return node, nil
		default:
			return nil, fmt.Errorf("unexpected %v", delim)
		}
	}
	kind := byte('v')
	str := ""
	if s, ok := token.(string); ok {
		kind, str = 's', s
	}
	return &jsonNode{kind: kind, str: str, end: int(dec.InputOffset())}, nil
}

func isJSONSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}
