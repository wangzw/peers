package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

// authTokenEnv is the variable the MCP adapter reads its child token from.
const authTokenEnv = "CLAUDE_CODE_MESSAGING_TOKEN"

func init() {
	register("authwitness", cmdAuthwitness)
}

func cmdAuthwitness(args []string) error {
	return runAuthwitness(args, os.Stdout)
}

// runAuthwitness reports the auth line the traced adapter wrote ahead of a
// frame: auth is one of token-matches, token-differs, token-unverified, none or
// frame-not-found; env_token is present, empty, absent or unreadable; and each
// scanned directory reports found or absent. It never prints the token or the
// traced bytes.
func runAuthwitness(args []string, stdout io.Writer) error {
	fsFlags := flag.NewFlagSet("authwitness", flag.ContinueOnError)
	fsFlags.SetOutput(io.Discard)
	tracePath := fsFlags.String("trace", "", "strace -xx output to read")
	pid := fsFlags.Int("pid", -1, "pid of the adapter whose environment holds the token")
	socket := fsFlags.String("socket", "", "inbox socket path the connect must name")
	marker := fsFlags.String("marker", "", "text the frame must contain")
	var scans stringList
	fsFlags.Var(&scans, "scan", "directory to search for the token; repeatable")
	if err := fsFlags.Parse(args); err != nil {
		return err
	}
	if fsFlags.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", fsFlags.Arg(0))
	}
	if *tracePath == "" || *pid <= 0 || *socket == "" || *marker == "" {
		return errors.New("usage: rsprobe authwitness --trace FILE --pid PID --socket PATH --marker TEXT [--scan DIR]")
	}
	if runtime.GOOS != "linux" {
		return &exitError{code: 2, err: errors.New("authwitness reads /proc and runs on Linux only")}
	}

	traceInfo, err := os.Stat(*tracePath)
	if err != nil {
		return fmt.Errorf("cannot read trace %s: %v", *tracePath, err)
	}
	trace, err := os.ReadFile(*tracePath)
	if err != nil {
		return fmt.Errorf("cannot read trace %s: %v", *tracePath, err)
	}

	state, envToken := readTokenEnv(*pid)
	verdict := analyzeAuth(trace, *socket, *marker, envToken, state != envUnreadable)

	if _, err := fmt.Fprintf(stdout, "auth=%s\n", verdict); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(stdout, "env_token=%s\n", state.label()); err != nil {
		return err
	}
	for _, dir := range scans {
		found := false
		if state == envPresent {
			found, err = dirHasToken(dir, envToken, traceInfo)
			if err != nil {
				return err
			}
		}
		label := "absent"
		if found {
			label = "found"
		}
		if _, err := fmt.Fprintf(stdout, "scan %s %s\n", dir, label); err != nil {
			return err
		}
	}
	return nil
}

// stringList collects a repeatable flag's values in order.
type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }

func (s *stringList) Set(value string) error {
	*s = append(*s, value)
	return nil
}

// envTokenState says what the adapter's initial environment holds.
type envTokenState int

const (
	envUnreadable envTokenState = iota
	envAbsent
	envEmpty
	envPresent
)

func (s envTokenState) label() string {
	switch s {
	case envAbsent:
		return "absent"
	case envEmpty:
		return "empty"
	case envPresent:
		return "present"
	default:
		return "unreadable"
	}
}

// readTokenEnv returns the token the process started with and whether it is
// present, empty, absent or unreadable. The value is returned so the caller can
// compare it; it is never printed.
func readTokenEnv(pid int) (envTokenState, string) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
	if err != nil {
		return envUnreadable, ""
	}
	if len(data) == 0 {
		// A zero-byte environment is the window before exec sets env_end, not a
		// process without the token; reading it as absent would fabricate
		// evidence.
		return envUnreadable, ""
	}
	prefix := authTokenEnv + "="
	for _, entry := range bytes.Split(data, []byte{0}) {
		if !bytes.HasPrefix(entry, []byte(prefix)) {
			continue
		}
		value := string(entry[len(prefix):])
		if value == "" {
			return envEmpty, ""
		}
		return envPresent, value
	}
	return envAbsent, ""
}

// analyzeAuth locates the marker's line and checks the line before it for an
// auth frame.
func analyzeAuth(trace []byte, socket, marker, envToken string, envReadable bool) string {
	stream, found := frameStream(trace, socket, marker)
	if !found {
		return "frame-not-found"
	}
	index := bytes.Index(stream, []byte(marker))
	lineStart := bytes.LastIndexByte(stream[:index], '\n') + 1
	if lineStart == 0 {
		return "none"
	}
	prevEnd := lineStart - 1
	prevStart := 0
	if prevEnd > 0 {
		prevStart = bytes.LastIndexByte(stream[:prevEnd], '\n') + 1
	}
	token, ok := parseAuthLine(stream[prevStart:prevEnd])
	if !ok {
		return "none"
	}
	if !envReadable {
		return "token-unverified"
	}
	if token == envToken {
		return "token-matches"
	}
	return "token-differs"
}

// parseAuthLine returns the token of a {"type":"auth","token":...} line.
func parseAuthLine(line []byte) (string, bool) {
	var frame struct {
		Type  string  `json:"type"`
		Token *string `json:"token"`
	}
	if err := json.Unmarshal(line, &frame); err != nil {
		return "", false
	}
	if frame.Type != "auth" || frame.Token == nil {
		return "", false
	}
	return *frame.Token, true
}

// traceConn accumulates the bytes written on one connection to the socket.
type traceConn struct {
	stream []byte
}

// frameStream returns the bytes written on the connection to socket whose
// stream contains marker. It joins an interrupted syscall's arguments with its
// resumed result, then appends each write in trace order, so a frame split
// across writes is reassembled.
func frameStream(trace []byte, socket, marker string) ([]byte, bool) {
	conns := make([]*traceConn, 0, 1)
	current := map[int]*traceConn{}
	for _, raw := range strings.Split(string(trace), "\n") {
		line := stripThreadPrefix(raw)
		if line == "" || isResumed(line) {
			continue
		}
		line = stripUnfinished(line)
		name, args := splitCall(line)
		switch name {
		case "connect":
			fd, ok := leadingInt(args)
			if !ok {
				continue
			}
			if path, ok := sunPath(args); ok && path == socket {
				conn := &traceConn{}
				conns = append(conns, conn)
				current[fd] = conn
			} else {
				current[fd] = nil
			}
		case "close":
			if fd, ok := leadingInt(args); ok {
				delete(current, fd)
			}
		case "write", "sendto":
			fd, ok := leadingInt(args)
			if !ok {
				continue
			}
			conn := current[fd]
			if conn == nil {
				continue
			}
			if data, ok := firstQuoted(args); ok {
				conn.stream = append(conn.stream, data...)
			}
		case "writev", "sendmsg":
			fd, ok := leadingInt(args)
			if !ok {
				continue
			}
			conn := current[fd]
			if conn == nil {
				continue
			}
			conn.stream = append(conn.stream, iovData(args)...)
		}
	}
	for _, conn := range conns {
		if bytes.Contains(conn.stream, []byte(marker)) {
			return conn.stream, true
		}
	}
	return nil, false
}

// stripThreadPrefix removes strace's "-f" prefix, either a bare pid or an
// older "[pid N]" form.
func stripThreadPrefix(line string) string {
	if strings.HasPrefix(line, "[pid ") {
		if end := strings.Index(line, "] "); end > 0 {
			return line[end+2:]
		}
	}
	i := 0
	for i < len(line) && line[i] >= '0' && line[i] <= '9' {
		i++
	}
	if i > 0 && i < len(line) && line[i] == ' ' {
		return line[i+1:]
	}
	return line
}

func isResumed(line string) bool {
	return strings.HasPrefix(line, "<... ") && strings.Contains(line, " resumed>")
}

func stripUnfinished(line string) string {
	return strings.TrimSuffix(line, " <unfinished ...>")
}

func splitCall(line string) (name, args string) {
	open := strings.IndexByte(line, '(')
	if open <= 0 {
		return "", ""
	}
	return strings.TrimSpace(line[:open]), line[open+1:]
}

func leadingInt(s string) (int, bool) {
	s = strings.TrimLeft(s, " ")
	end := 0
	for end < len(s) && s[end] >= '0' && s[end] <= '9' {
		end++
	}
	if end == 0 {
		return 0, false
	}
	value, err := strconv.Atoi(s[:end])
	if err != nil {
		return 0, false
	}
	return value, true
}

// readQuoted reads the first double-quoted string and returns its escaped body
// and the text after the closing quote.
func readQuoted(s string) (raw, rest string, ok bool) {
	if len(s) == 0 || s[0] != '"' {
		return "", "", false
	}
	var body strings.Builder
	for i := 1; i < len(s); i++ {
		switch s[i] {
		case '\\':
			if i+1 >= len(s) {
				return "", "", false
			}
			body.WriteByte(s[i])
			body.WriteByte(s[i+1])
			i++
		case '"':
			return body.String(), s[i+1:], true
		default:
			body.WriteByte(s[i])
		}
	}
	return "", "", false
}

func firstQuoted(s string) ([]byte, bool) {
	open := strings.IndexByte(s, '"')
	if open < 0 {
		return nil, false
	}
	raw, _, ok := readQuoted(s[open:])
	if !ok {
		return nil, false
	}
	return decodeEscapes(raw), true
}

func iovData(args string) []byte {
	var out []byte
	rest := args
	for {
		index := strings.Index(rest, "iov_base=")
		if index < 0 {
			break
		}
		rest = rest[index+len("iov_base="):]
		raw, after, ok := readQuoted(rest)
		if !ok {
			continue
		}
		out = append(out, decodeEscapes(raw)...)
		rest = after
	}
	return out
}

func sunPath(args string) (string, bool) {
	index := strings.Index(args, "sun_path=")
	if index < 0 {
		return "", false
	}
	raw, _, ok := readQuoted(args[index+len("sun_path="):])
	if !ok {
		return "", false
	}
	return strings.TrimRight(string(decodeEscapes(raw)), "\x00"), true
}

// decodeEscapes turns strace's "\xNN" and C escapes back into bytes.
func decodeEscapes(raw string) []byte {
	out := make([]byte, 0, len(raw))
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			out = append(out, raw[i])
			continue
		}
		i++
		if i >= len(raw) {
			out = append(out, '\\')
			break
		}
		switch raw[i] {
		case 'x':
			if i+2 < len(raw) {
				if value, err := strconv.ParseUint(raw[i+1:i+3], 16, 8); err == nil {
					out = append(out, byte(value))
					i += 2
					continue
				}
			}
			out = append(out, '\\', 'x')
		case 'n':
			out = append(out, '\n')
		case 't':
			out = append(out, '\t')
		case 'r':
			out = append(out, '\r')
		case '0':
			out = append(out, 0)
		case '\\':
			out = append(out, '\\')
		case '"':
			out = append(out, '"')
		default:
			out = append(out, raw[i])
		}
	}
	return out
}

// dirHasToken reports whether any regular file under dir holds token, skipping
// the trace file and unreadable files.
func dirHasToken(dir, token string, traceInfo os.FileInfo) (bool, error) {
	info, err := os.Stat(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("cannot scan %s: %v", dir, err)
	}
	if !info.IsDir() {
		return false, fmt.Errorf("cannot scan %s: not a directory", dir)
	}
	needle := []byte(token)
	found := false
	err = filepath.WalkDir(dir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || !entry.Type().IsRegular() {
			return nil
		}
		fileInfo, err := entry.Info()
		if err != nil {
			return nil
		}
		if traceInfo != nil && os.SameFile(fileInfo, traceInfo) {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil
		}
		if bytes.Contains(data, needle) {
			found = true
			return fs.SkipAll
		}
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("cannot scan %s: %v", dir, err)
	}
	return found, nil
}
