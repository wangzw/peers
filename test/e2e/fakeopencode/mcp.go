//go:build e2e

package main

// The fake's opencode commands: --version and mcp add and mcp list on the
// account's global configuration file. They follow opencode 2.5.0 as #514 item
// 9 records it: the file is
// $XDG_CONFIG_HOME/opencode/opencode.json (opencode.jsonc when it exists), a
// new server is appended to mcp.servers with the other members and their order
// kept, and adding the same name with the same command changes nothing.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

const fakeOpencodeVersion = "2.5.0"

// runOpencode handles the invocations that are not the background service.
func runOpencode(args []string) int {
	switch {
	case len(args) == 1 && args[0] == "--version":
		fmt.Println(fakeOpencodeVersion)
		return 0
	case len(args) >= 1 && args[0] == "mcp":
		return runMCP(args[1:])
	}
	fmt.Fprintln(os.Stderr, "usage: opencode mcp add|list, or opencode --version")
	return 2
}

func runMCP(args []string) int {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: opencode mcp add|list")
		return 2
	}
	switch args[0] {
	case "add":
		return runMCPAdd(args[1:])
	case "list":
		// The real command starts the background service and lists the
		// servers it has connected; with no session it prints this.
		fmt.Println("No MCP servers configured")
		return 0
	}
	fmt.Fprintf(os.Stderr, "fakeopencode: unsupported mcp command %q\n", args[0])
	return 2
}

func runMCPAdd(args []string) int {
	name, command, err := parseMCPAdd(args)
	if err != nil {
		fmt.Fprintln(os.Stderr, "fakeopencode:", err)
		return 2
	}
	path, err := opencodeConfigFile()
	if err != nil {
		fmt.Fprintln(os.Stderr, "fakeopencode:", err)
		return 1
	}
	root, err := readFakeConfig(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, "fakeopencode:", err)
		return 1
	}
	servers, err := ensureServers(root)
	if err != nil {
		fmt.Fprintln(os.Stderr, "fakeopencode:", err)
		return 1
	}
	entry := &fakeObject{}
	entry.set("type", "local")
	items := make([]any, 0, len(command))
	for _, part := range command {
		items = append(items, part)
	}
	entry.set("command", items)
	servers.set(name, entry)
	if err := writeFakeConfig(path, root); err != nil {
		fmt.Fprintln(os.Stderr, "fakeopencode:", err)
		return 1
	}
	fmt.Printf("MCP server %q added to %s\n", name, path)
	return 0
}

// parseMCPAdd reads [--global] [--env key=value] <name> -- <command...>.
func parseMCPAdd(args []string) (string, []string, error) {
	name := ""
	command := []string{}
	afterSeparator := false
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if afterSeparator {
			command = append(command, arg)
			continue
		}
		switch {
		case arg == "--":
			afterSeparator = true
		case arg == "--global" || arg == "-g":
		case arg == "--env" || arg == "-e":
			if i+1 >= len(args) {
				return "", nil, errors.New("--env needs a value")
			}
			i++
		case strings.HasPrefix(arg, "--env="):
		case strings.HasPrefix(arg, "-"):
		case name == "":
			name = arg
		}
	}
	if name == "" || len(command) == 0 {
		return "", nil, errors.New("mcp add needs a name and a command after --")
	}
	return name, command, nil
}

// opencodeConfigFile returns the global configuration file the account's
// environment names, preferring opencode.jsonc when it exists.
func opencodeConfigFile() (string, error) {
	dir := os.Getenv("XDG_CONFIG_HOME")
	if dir == "" {
		home := os.Getenv("HOME")
		if home == "" {
			return "", errors.New("neither XDG_CONFIG_HOME nor HOME is set")
		}
		dir = filepath.Join(home, ".config")
	}
	dir = filepath.Join(dir, "opencode")
	jsonc := filepath.Join(dir, "opencode.jsonc")
	if _, err := os.Stat(jsonc); err == nil {
		return jsonc, nil
	}
	return filepath.Join(dir, "opencode.json"), nil
}

// ensureServers returns mcp.servers of root, creating the objects in their
// existing positions or at the end.
func ensureServers(root *fakeObject) (*fakeObject, error) {
	mcp, ok := root.get("mcp")
	if !ok {
		mcp = &fakeObject{}
		root.set("mcp", mcp)
	}
	mcpObject, ok := mcp.(*fakeObject)
	if !ok {
		return nil, errors.New("mcp is not an object")
	}
	servers, ok := mcpObject.get("servers")
	if !ok {
		servers = &fakeObject{}
		mcpObject.set("servers", servers)
	}
	serversObject, ok := servers.(*fakeObject)
	if !ok {
		return nil, errors.New("mcp.servers is not an object")
	}
	return serversObject, nil
}

// fakeObject is a JSON object that keeps its members' order.
type fakeObject struct {
	keys   []string
	values map[string]any
}

func (o *fakeObject) get(key string) (any, bool) {
	v, ok := o.values[key]
	return v, ok
}

func (o *fakeObject) set(key string, value any) {
	if o.values == nil {
		o.values = map[string]any{}
	}
	if _, exists := o.values[key]; !exists {
		o.keys = append(o.keys, key)
	}
	o.values[key] = value
}

func readFakeConfig(path string) (*fakeObject, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return &fakeObject{}, nil
	}
	if err != nil {
		return nil, err
	}
	value, err := decodeFakeJSON(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	obj, ok := value.(*fakeObject)
	if !ok {
		return nil, fmt.Errorf("%s: the configuration is not an object", path)
	}
	return obj, nil
}

func writeFakeConfig(path string, root *fakeObject) error {
	mode := os.FileMode(0o666)
	if info, err := os.Stat(path); err == nil {
		mode = info.Mode().Perm()
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data := encodeFakeJSON(root)
	if err := os.WriteFile(path, data, mode); err != nil {
		return err
	}
	return os.Chmod(path, mode)
}

func decodeFakeJSON(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	value, err := decodeFakeValue(dec)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing data")
	}
	return value, nil
}

func decodeFakeValue(dec *json.Decoder) (any, error) {
	token, err := dec.Token()
	if err != nil {
		return nil, err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return token, nil
	}
	switch delim {
	case '{':
		obj := &fakeObject{}
		for dec.More() {
			keyToken, err := dec.Token()
			if err != nil {
				return nil, err
			}
			key, ok := keyToken.(string)
			if !ok {
				return nil, fmt.Errorf("object key %v is not a string", keyToken)
			}
			value, err := decodeFakeValue(dec)
			if err != nil {
				return nil, err
			}
			obj.set(key, value)
		}
		if _, err := dec.Token(); err != nil {
			return nil, err
		}
		return obj, nil
	case '[':
		items := []any{}
		for dec.More() {
			value, err := decodeFakeValue(dec)
			if err != nil {
				return nil, err
			}
			items = append(items, value)
		}
		if _, err := dec.Token(); err != nil {
			return nil, err
		}
		return items, nil
	}
	return nil, fmt.Errorf("unexpected %v", delim)
}

func encodeFakeJSON(value any) []byte {
	var b bytes.Buffer
	writeFakeJSON(&b, value, "")
	b.WriteByte('\n')
	return b.Bytes()
}

func writeFakeJSON(b *bytes.Buffer, value any, indent string) {
	switch v := value.(type) {
	case *fakeObject:
		if len(v.keys) == 0 {
			b.WriteString("{}")
			return
		}
		b.WriteString("{\n")
		for i, key := range v.keys {
			if i > 0 {
				b.WriteString(",\n")
			}
			b.WriteString(indent + "  ")
			writeFakeJSONString(b, key)
			b.WriteString(": ")
			writeFakeJSON(b, v.values[key], indent+"  ")
		}
		b.WriteString("\n" + indent + "}")
	case []any:
		if len(v) == 0 {
			b.WriteString("[]")
			return
		}
		b.WriteString("[\n")
		for i, item := range v {
			if i > 0 {
				b.WriteString(",\n")
			}
			b.WriteString(indent + "  ")
			writeFakeJSON(b, item, indent+"  ")
		}
		b.WriteString("\n" + indent + "]")
	case string:
		writeFakeJSONString(b, v)
	case json.Number:
		b.WriteString(v.String())
	case bool:
		if v {
			b.WriteString("true")
		} else {
			b.WriteString("false")
		}
	case nil:
		b.WriteString("null")
	default:
		encoded, err := json.Marshal(v)
		if err != nil {
			b.WriteString("null")
			return
		}
		b.Write(encoded)
	}
}

func writeFakeJSONString(b *bytes.Buffer, s string) {
	encoded, err := json.Marshal(s)
	if err != nil {
		b.WriteString(`""`)
		return
	}
	b.Write(encoded)
}
