package mcpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/envelope"
	"github.com/wangzw/peers/internal/netdial"
)

// opencodeAgentType is the --agent-type value for an opencode session.
const opencodeAgentType = "opencode"

// opencodeSpec is the agent type that serves an opencode session. It learns
// which sessions it serves from the session id each tool call's _meta carries,
// and holds one registration per session id.
var opencodeSpec = agentTypeSpec{
	name:               opencodeAgentType,
	timing:             registerOnFirstToolCall,
	sessionScope:       sessionPerIdentity,
	instructions:       instructionsForOpencode,
	identityFromCall:   opencodeIdentityFromCall,
	checkReachability:  opencodeCheckReachability,
	newWriter:          opencodeNewWriter,
	noCallIdentityText: textOpencodeNoCallIdentity,
}

// opencodeLookups holds one session lookup per service record path, so the
// process asks the background service once per session id, while a test's own
// state directory gets its own answers.
var opencodeLookups struct {
	mu     sync.Mutex
	byPath map[string]*opencodeSessionLookup
}

// opencodeLookupFor returns the process's session lookup for env's state
// directory.
func opencodeLookupFor(env typeEnv) *opencodeSessionLookup {
	path := opencodeServiceRecordPath(env)
	opencodeLookups.mu.Lock()
	defer opencodeLookups.mu.Unlock()
	lookup := opencodeLookups.byPath[path]
	if lookup == nil {
		lookup = newOpencodeSessionLookup(env)
		if opencodeLookups.byPath == nil {
			opencodeLookups.byPath = make(map[string]*opencodeSessionLookup)
		}
		opencodeLookups.byPath[path] = lookup
	}
	return lookup
}

// opencodeCheckReachability is the seam's reachability check for an opencode
// session. The session lookup loads the service record and asks the background
// service once per session id; its failure becomes the not_registered text the
// tool call shows, which names the reason.
func opencodeCheckReachability(env typeEnv, id identity) error {
	err := opencodeLookupFor(env).sessionCheck(opencodeSessionID(id.stableID))()
	if err == nil {
		return nil
	}
	return errors.New(opencodeLookupText(err))
}

// opencodeNewWriter returns the synthetic writer for one opencode session.
func opencodeNewWriter(env typeEnv, id identity, log *slog.Logger) deliveryWriter {
	return newSyntheticWriter(newOpencodeServiceRecordSource(env),
		opencodeSessionID(id.stableID), newOpencodeHTTPClient(), log)
}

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

// opencodeAuthUsername is the Basic authentication user the background service
// expects on its API.
const opencodeAuthUsername = "opencode"

const (
	// opencodeSessionLookupTimeout bounds the session lookup request.
	opencodeSessionLookupTimeout = 2 * time.Second
	// opencodeSessionBodyMaxBytes bounds the session lookup response body.
	opencodeSessionBodyMaxBytes = 64 << 10
	// opencodeMaxAncestors bounds the parentID steps a root lookup walks.
	opencodeMaxAncestors = 16
)

var (
	// errOpencodeSubagent reports a session the background service records with
	// a parentID: a subagent, whose calls register nothing.
	errOpencodeSubagent = errors.New("the opencode session is a subagent")
	// errOpencodeSessionLookup reports that the record cannot be loaded or the
	// service does not answer, so the session is treated as not reachable.
	errOpencodeSessionLookup = errors.New("the opencode service did not answer the session lookup")
	// errOpencodeSessionChain reports a parentID chain the root lookup refuses:
	// a chain longer than opencodeMaxAncestors, which is how a cycle ends, or a
	// parentID that validOpencodeSessionID refuses. It is answered as not
	// reachable.
	errOpencodeSessionChain = errors.New("the opencode session's parent chain cannot be resolved")
)

// opencodeSessionLookup asks the background service for a session's parentID,
// once per session id, and keeps each definite answer for the life of the
// process. Concurrent lookups of one session id share one request, and lookups
// of different ids run at the same time.
type opencodeSessionLookup struct {
	source  serviceRecordSource
	client  *http.Client
	timeout time.Duration
	mu      sync.Mutex
	cache   map[string]string // session id to parentID; "" is a definite no-parent
	calls   map[string]*opencodeLookupCall
}

// opencodeLookupCall is one in-flight lookup of a session id; every lookup of
// that id waits for its result.
type opencodeLookupCall struct {
	done     chan struct{}
	parentID string
	err      error
}

// newOpencodeSessionLookup returns the lookup for this process, reading the
// service record from the environment.
func newOpencodeSessionLookup(env typeEnv) *opencodeSessionLookup {
	return &opencodeSessionLookup{
		source:  newOpencodeServiceRecordSource(env),
		client:  newOpencodeLookupClient(),
		timeout: opencodeSessionLookupTimeout,
		cache:   make(map[string]string),
		calls:   make(map[string]*opencodeLookupCall),
	}
}

// newOpencodeLookupClient returns the HTTP client of the session lookup: every
// connection dials through netdial, no proxy is used, and a redirect is not
// followed.
func newOpencodeLookupClient() *http.Client {
	transport := &http.Transport{
		Proxy: nil,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			return netdial.DialContext(ctx, network, address)
		},
		MaxResponseHeaderBytes: opencodeSessionBodyMaxBytes,
		ResponseHeaderTimeout:  opencodeSessionLookupTimeout,
		DisableCompression:     true,
	}
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// sessionCheck returns the check I14's resolve takes for sessionID: it runs the
// lookup and reports errOpencodeSubagent for a subagent or the lookup error for
// a session that cannot be reached.
func (l *opencodeSessionLookup) sessionCheck(sessionID string) func() error {
	return func() error { return l.lookup(sessionID) }
}

// parent returns the parentID the service reports for sessionID, "" for none.
// A definite answer is kept for the life of the lookup; a failure is not kept,
// so the next call on that session id asks again. The probe runs outside the
// lock, so lookups of different session ids do not wait for one another.
func (l *opencodeSessionLookup) parent(sessionID string) (string, error) {
	l.mu.Lock()
	if parentID, ok := l.cache[sessionID]; ok {
		l.mu.Unlock()
		return parentID, nil
	}
	if call, ok := l.calls[sessionID]; ok {
		l.mu.Unlock()
		<-call.done
		return call.parentID, call.err
	}
	call := &opencodeLookupCall{done: make(chan struct{})}
	l.calls[sessionID] = call
	l.mu.Unlock()

	completed := false
	defer func() {
		if completed {
			return
		}
		// The probe panicked: release the waiters with a not-reachable answer
		// instead of leaving them blocked on a call that will never finish.
		l.mu.Lock()
		delete(l.calls, sessionID)
		call.err = fmt.Errorf("%w: the probe panicked", errOpencodeSessionLookup)
		close(call.done)
		l.mu.Unlock()
	}()

	parentID, err := l.probe(sessionID)

	l.mu.Lock()
	delete(l.calls, sessionID)
	if err == nil {
		l.cache[sessionID] = parentID
	}
	call.parentID = parentID
	call.err = err
	close(call.done)
	completed = true
	l.mu.Unlock()
	return parentID, err
}

// lookup returns nil for a session the service reports without a parentID,
// errOpencodeSubagent for a session it reports with one, and another error
// when the record cannot be loaded or the service does not answer.
func (l *opencodeSessionLookup) lookup(sessionID string) error {
	parentID, err := l.parent(sessionID)
	if err != nil {
		return err
	}
	if parentID != "" {
		return errOpencodeSubagent
	}
	return nil
}

// probe loads the service record and asks it about one session.
func (l *opencodeSessionLookup) probe(sessionID string) (string, error) {
	svc, err := l.source.load()
	if err != nil {
		return "", err
	}
	return l.askSession(svc, sessionID)
}

// askSession performs GET /api/session/<id> with the record's password and
// returns the parentID the answer reports, "" for none. The password travels
// only in the Authorization header and is never logged.
func (l *opencodeSessionLookup) askSession(svc opencodeService, sessionID string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), l.timeout)
	defer cancel()
	endpoint := strings.TrimRight(svc.URL, "/") + "/api/session/" + url.PathEscape(sessionID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", fmt.Errorf("%w: %v", errOpencodeSessionLookup, err)
	}
	req.SetBasicAuth(opencodeAuthUsername, svc.Password)
	resp, err := l.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("%w: %v", errOpencodeSessionLookup, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return "", fmt.Errorf("%w: the service answered %s", errOpencodeSessionLookup, resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, opencodeSessionBodyMaxBytes+1))
	if err != nil {
		return "", fmt.Errorf("%w: %v", errOpencodeSessionLookup, err)
	}
	if len(body) > opencodeSessionBodyMaxBytes {
		return "", fmt.Errorf("%w: the answer is too large", errOpencodeSessionLookup)
	}
	var answer struct {
		Data *struct {
			ParentID string `json:"parentID"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return "", fmt.Errorf("%w: %v", errOpencodeSessionLookup, err)
	}
	if answer.Data == nil {
		return "", fmt.Errorf("%w: the answer names no session", errOpencodeSessionLookup)
	}
	return answer.Data.ParentID, nil
}

// root returns sessionID's root ancestor: the first session in the parentID
// chain the service reports without a parent, or sessionID itself when it has
// none. Each step is one cached parent lookup. A chain that runs longer than
// opencodeMaxAncestors, as a cycle does, or a parentID validOpencodeSessionID
// refuses returns errOpencodeSessionChain; a failed lookup is returned as it is.
func (l *opencodeSessionLookup) root(sessionID string) (string, error) {
	current := sessionID
	for steps := 0; ; steps++ {
		if !validOpencodeSessionID(current) {
			return "", fmt.Errorf("%w: %q is not a session id", errOpencodeSessionChain, current)
		}
		parentID, err := l.parent(current)
		if err != nil {
			return "", err
		}
		if parentID == "" {
			return current, nil
		}
		if steps+1 > opencodeMaxAncestors {
			return "", fmt.Errorf("%w: longer than %d steps", errOpencodeSessionChain, opencodeMaxAncestors)
		}
		current = parentID
	}
}

// actingIdentity returns id with its stable identifier string replaced by the
// root session's, "opencode:<root id>"; every other field stays as the call
// built it. Any failure refuses the call and opens nothing, and renders as the
// not-reachable text.
func (l *opencodeSessionLookup) actingIdentity(env typeEnv, id identity) (identity, error) {
	rootID, err := l.root(opencodeSessionID(id.stableID))
	if err != nil {
		return identity{}, err
	}
	acted := id
	acted.stableID = opencodeAgentType + ":" + rootID
	return acted, nil
}

// opencodeLookupText returns the not_registered text for a failed session
// lookup: the subagent text for a subagent, and the not-reachable text for any
// other failure.
func opencodeLookupText(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, errOpencodeSubagent):
		return textOpencodeSubagent
	default:
		return textOpencodeNotReachable
	}
}

// opencodeSessionID returns the session id of an opencode stable identifier
// string, that is, the part after "opencode:".
func opencodeSessionID(stableID string) string {
	return strings.TrimPrefix(stableID, opencodeAgentType+":")
}
