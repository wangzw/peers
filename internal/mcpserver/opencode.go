package mcpserver

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/wangzw/peers/internal/envelope"
)

// opencodeAgentType is the --agent-type value for an opencode session.
const opencodeAgentType = "opencode"

// opencodeSessionMetaKey is the _meta member by which an opencode tool call
// names the session it belongs to.
const opencodeSessionMetaKey = "ai.opencode/sessionID"

// validOpencodeSessionID reports whether s is "ses_" followed by 1 to 64 ASCII
// letters and digits.
func validOpencodeSessionID(s string) bool {
	const prefix = "ses_"
	if !strings.HasPrefix(s, prefix) {
		return false
	}
	tail := s[len(prefix):]
	if len(tail) < 1 || len(tail) > 64 {
		return false
	}
	for i := 0; i < len(tail); i++ {
		c := tail[i]
		isDigit := '0' <= c && c <= '9'
		isLower := 'a' <= c && c <= 'z'
		isUpper := 'A' <= c && c <= 'Z'
		if !isDigit && !isLower && !isUpper {
			return false
		}
	}
	return true
}

// opencodeIdentityFromCall reads the opencode session id from a tool call's
// _meta. A value that validOpencodeSessionID refuses is missing, because the id
// later becomes a URL path segment.
func opencodeIdentityFromCall(meta map[string]any, env typeEnv) (identity, bool) {
	sessionID, ok := meta[opencodeSessionMetaKey].(string)
	if !ok || !validOpencodeSessionID(sessionID) {
		return identity{}, false
	}
	return identity{
		name:     opencodeName(env.workDir),
		stableID: opencodeAgentType + ":" + sessionID,
	}, true
}

// opencodeName returns the agent name for an opencode session: the base name of
// the MCP process's working directory normalized and checked by the envelope
// rules, or opencode when the directory is unknown or the result fails them.
func opencodeName(workDir string) string {
	if workDir == "" {
		return opencodeAgentType
	}
	base := filepath.Base(workDir)
	if base == "." || base == string(filepath.Separator) {
		return opencodeAgentType
	}
	name := envelope.NormalizeName(base)
	if envelope.CheckName(name) != nil {
		return opencodeAgentType
	}
	return name
}

// opencodeServiceRecordMaxBytes bounds the service record read.
const opencodeServiceRecordMaxBytes = 64 << 10

var (
	// errNoServiceRecord reports that the account's service record cannot be
	// read: it is missing, is not a regular file, is too large or does not
	// parse.
	errNoServiceRecord = errors.New("no readable opencode service record for this account")
	// errServiceNotParent reports a record whose pid is not this MCP process's
	// parent, so the process was not started by the background service.
	errServiceNotParent = errors.New("the opencode service record names another process as the background service")
	// errServiceNotLoopback reports a record whose URL is not loopback http.
	errServiceNotLoopback = errors.New("the opencode service record's URL is not a loopback http address")
)

// opencodeService is the part of the background service's record a delivery
// needs. Password is never logged.
type opencodeService struct {
	URL      string
	PID      int
	Password string
}

// serviceRecordSource reads and checks the background service's record.
type serviceRecordSource struct {
	path      string     // <state dir>/opencode/service.json
	parentPID func() int // os.Getppid in production
	readFile  func(string) ([]byte, error)
}

// newOpencodeServiceRecordSource returns the source for this process. The state
// directory is read once here, the parent pid at each load.
func newOpencodeServiceRecordSource(env typeEnv) serviceRecordSource {
	return serviceRecordSource{
		path:      opencodeServiceRecordPath(env),
		parentPID: os.Getppid,
		readFile:  readOpencodeServiceRecordFile,
	}
}

// opencodeServiceRecordPath returns the record's path from the environment:
// XDG_STATE_HOME, or $HOME/.local/state when that is unset or empty. It returns
// "" when neither is known.
func opencodeServiceRecordPath(env typeEnv) string {
	if env.getenv == nil {
		return ""
	}
	stateDir := env.getenv("XDG_STATE_HOME")
	if stateDir == "" {
		home := env.getenv("HOME")
		if home == "" {
			return ""
		}
		stateDir = filepath.Join(home, ".local", "state")
	}
	return filepath.Join(stateDir, "opencode", "service.json")
}

// readOpencodeServiceRecordFile reads a regular file of at most
// opencodeServiceRecordMaxBytes.
func readOpencodeServiceRecordFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("not a regular file")
	}
	data, err := io.ReadAll(io.LimitReader(f, opencodeServiceRecordMaxBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > opencodeServiceRecordMaxBytes {
		return nil, fmt.Errorf("larger than %d bytes", opencodeServiceRecordMaxBytes)
	}
	return data, nil
}

// load reads and checks the record: it must name this process's parent as the
// service and a loopback http address. No returned error carries the password.
func (s serviceRecordSource) load() (opencodeService, error) {
	if s.path == "" {
		return opencodeService{}, fmt.Errorf("%w: the state directory is unknown", errNoServiceRecord)
	}
	data, err := s.readFile(s.path)
	if err != nil {
		return opencodeService{}, fmt.Errorf("%w: %s: %v", errNoServiceRecord, s.path, err)
	}
	svc, err := parseOpencodeServiceRecord(data)
	if err != nil {
		return opencodeService{}, fmt.Errorf("%w: %s: %v", errNoServiceRecord, s.path, err)
	}
	if parent := s.parentPID(); svc.PID != parent {
		return opencodeService{}, fmt.Errorf("%w: the record names pid %d, this process's parent is %d", errServiceNotParent, svc.PID, parent)
	}
	if err := checkOpencodeServiceURL(svc.URL); err != nil {
		return opencodeService{}, err
	}
	return svc, nil
}

// reachabilityCheck returns the check I14's resolve takes for a session of this
// agent type: it loads the service record and reports its error.
func (s serviceRecordSource) reachabilityCheck() func() error {
	return func() error {
		_, err := s.load()
		return err
	}
}

// parseOpencodeServiceRecord decodes a record holding a string url, an integer
// pid and a string password. Other members are ignored.
func parseOpencodeServiceRecord(data []byte) (opencodeService, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return opencodeService{}, fmt.Errorf("not a JSON object: %w", err)
	}
	recordURL, err := serviceRecordString(fields, "url")
	if err != nil {
		return opencodeService{}, err
	}
	password, err := serviceRecordString(fields, "password")
	if err != nil {
		return opencodeService{}, err
	}
	pid, err := serviceRecordInt(fields, "pid")
	if err != nil {
		return opencodeService{}, err
	}
	return opencodeService{URL: recordURL, PID: pid, Password: password}, nil
}

func serviceRecordInt(fields map[string]json.RawMessage, name string) (int, error) {
	raw, ok := fields[name]
	if !ok {
		return 0, fmt.Errorf("field %q is missing", name)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return 0, fmt.Errorf("field %q is not a number", name)
	}
	number, ok := value.(json.Number)
	if !ok {
		return 0, fmt.Errorf("field %q is not a number", name)
	}
	n, err := number.Int64()
	if err != nil {
		return 0, fmt.Errorf("field %q is not an integer", name)
	}
	if int64(int(n)) != n {
		return 0, fmt.Errorf("field %q is out of range", name)
	}
	return int(n), nil
}

func serviceRecordString(fields map[string]json.RawMessage, name string) (string, error) {
	raw, ok := fields[name]
	if !ok {
		return "", fmt.Errorf("field %q is missing", name)
	}
	var v string
	if err := json.Unmarshal(raw, &v); err != nil {
		return "", fmt.Errorf("field %q is not a string", name)
	}
	return v, nil
}

// checkOpencodeServiceURL requires a loopback http address, so the password
// never leaves the host. Only an IP literal is accepted; a host name such as
// localhost could resolve to another address, so it is refused.
func checkOpencodeServiceURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%w: %v", errServiceNotLoopback, err)
	}
	if u.Scheme != "http" {
		return fmt.Errorf("%w: scheme %q", errServiceNotLoopback, u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		return fmt.Errorf("%w: no host", errServiceNotLoopback)
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("%w: %s", errServiceNotLoopback, host)
	}
	return nil
}
