package relay

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relayusers"
	relayserver "github.com/wangzw/peers/pkg/relay"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// keyHash returns the SHA-256 of a key text, which is what a key set is keyed
// by.
func keyHash(key string) [32]byte { return sha256.Sum256([]byte(key)) }

// testCanonical is the canonical relay address the test programs serve.
const testCanonical = "relay.test:17444"

// writeRelayFile writes content at dir/name with mode 0600 and returns the
// path.
func writeRelayFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

// writeRelayConfig writes content as a relay.yaml in a fresh directory and
// returns the path.
func writeRelayConfig(t *testing.T, content string) string {
	t.Helper()
	dir := t.TempDir()
	return writeRelayFile(t, dir, "relay.yaml", content)
}

// relayConfigBody builds a configuration file body with the address, mode and
// listen address set, followed by extra.
func relayConfigBody(address, mode, listen, extra string) string {
	body := "relay:\n  address: \"" + address + "\"\n"
	if mode != "" {
		body += "  tls: \"" + mode + "\"\n"
	}
	if listen != "" {
		body += "  listen: \"" + listen + "\"\n"
	}
	return body + extra
}

// writeTestUsers writes a users and keys file with alice's valid key and
// carol's disabled key and returns its path.
func writeTestUsers(t *testing.T, dir string) string {
	t.Helper()
	body := fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: "%s"
  carol:
    disabled: true
    keys:
      - id: %s
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey), carolKeyID, relayusers.HashKey(carolKey))
	return writeRelayFile(t, dir, "relay-users.yaml", body)
}

// testPaths returns the paths of a user-level relay started for a test, with
// the lock, status and data files under dir.
func testPaths(dir, configPath, usersPath string) Paths {
	return Paths{
		Level:      LevelUser,
		ConfigFile: configPath,
		UsersFile:  usersPath,
		DataDir:    filepath.Join(dir, "relay-data"),
		LockFile:   filepath.Join(dir, "relay.lock"),
		StatusFile: filepath.Join(dir, "relay-status.json"),
	}
}

// startedRun is one Run execution in a test.
type startedRun struct {
	addr   string
	cancel context.CancelFunc
	errs   chan error
	done   chan struct{}
}

// requireUserLevel skips a test that runs a relay at the user level. Root has
// no user level of its own (ADR-level-from-account), and a serving relay
// refuses to run as root, so the user-level behavior can only be observed from
// an unprivileged account.
func requireUserLevel(t *testing.T) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("a run as root is the system level (ADR-level-from-account) and a serving relay refuses to run as root; this behavior is observable only at the user level, from an unprivileged account")
	}
}

// startTestRun starts Run and returns its address.
func startTestRun(t *testing.T, opts Options) *startedRun {
	t.Helper()
	requireUserLevel(t)
	stubRelayMemory(t)
	addrCh := make(chan string, 1)
	opts.onListen = func(addr string) { addrCh <- addr }
	ctx, cancel := context.WithCancel(context.Background())
	errs := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		errs <- Run(ctx, opts)
		close(done)
	}()

	select {
	case addr := <-addrCh:
		run := &startedRun{addr: addr, cancel: cancel, errs: errs, done: done}
		t.Cleanup(func() {
			cancel()
			<-done
		})
		return run
	case err := <-errs:
		cancel()
		t.Fatalf("Run returned %v before listening", err)
	}
	return nil
}

// stop cancels the context and checks that Run returned nil.
func (r *startedRun) stop(t *testing.T) {
	t.Helper()
	r.cancel()
	if err := <-r.errs; err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}
}

// v2Client is a Broker stand-in speaking relay protocol version 2.
type v2Client struct {
	t      *testing.T
	base   string
	client *http.Client
}

// newV2Client returns a client for a relay listening at listen in mode.
func newV2Client(t *testing.T, listen, mode string) *v2Client {
	t.Helper()
	scheme := "http"
	tlsConfig := &tls.Config{}
	if mode == string(relayserver.ModeSelfSigned) {
		scheme = "https"
		// The test trusts the generated certificate and offers the one ALPN the
		// relay serves.
		tlsConfig.InsecureSkipVerify = true
		tlsConfig.NextProtos = []string{"http/1.1"}
	}
	transport := &http.Transport{TLSClientConfig: tlsConfig, DisableKeepAlives: true}
	return &v2Client{
		t:      t,
		base:   scheme + "://" + listen,
		client: &http.Client{Transport: transport, Timeout: 5 * time.Second},
	}
}

// setKey sets the key the client presents.
func (c *v2Client) request(method, path, key string, body io.Reader) (*http.Response, []byte) {
	c.t.Helper()
	req, err := http.NewRequest(method, c.base+path, body)
	if err != nil {
		c.t.Fatalf("build %s %s: %v", method, path, err)
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.client.Do(req)
	if err != nil {
		c.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		c.t.Fatalf("read %s %s: %v", method, path, err)
	}
	return resp, data
}

// info returns GET /v2/info's answer.
func (c *v2Client) info() relayproto.InfoResponse {
	c.t.Helper()
	resp, data := c.request(http.MethodGet, relayproto.PathInfo, "", nil)
	if resp.StatusCode != http.StatusOK {
		c.t.Fatalf("GET %s = %d: %s", relayproto.PathInfo, resp.StatusCode, data)
	}
	info, err := relayproto.DecodeInfo(data)
	if err != nil {
		c.t.Fatalf("decode info: %v", err)
	}
	return info
}

// me returns GET /v2/me's status and, on success, its answer.
func (c *v2Client) me(key string) (int, relayproto.MeResponse) {
	c.t.Helper()
	resp, data := c.request(http.MethodGet, relayproto.PathMe, key, nil)
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, relayproto.MeResponse{}
	}
	value, err := relayproto.DecodeMe(data)
	if err != nil {
		c.t.Fatalf("decode me: %v", err)
	}
	return resp.StatusCode, value
}

// nonce returns a nonce issued to key.
func (c *v2Client) nonce(key string) string {
	c.t.Helper()
	resp, data := c.request(http.MethodPost, relayproto.PathNonces, key, nil)
	if resp.StatusCode != http.StatusCreated {
		c.t.Fatalf("POST %s = %d: %s", relayproto.PathNonces, resp.StatusCode, data)
	}
	var nonce relayproto.NonceResponse
	if err := json.Unmarshal(data, &nonce); err != nil {
		c.t.Fatalf("decode nonce: %v", err)
	}
	return nonce.Nonce
}

// sseStream reads a registration's event stream.
type sseStream struct {
	resp *http.Response
	br   *bufio.Reader
}

// next returns the next event's name and data, or an error when the stream
// ended.
func (s *sseStream) next(t *testing.T, timeout time.Duration) (string, []byte, error) {
	t.Helper()
	type result struct {
		name string
		data []byte
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		name, data, err := s.readEvent()
		ch <- result{name: name, data: data, err: err}
	}()
	select {
	case r := <-ch:
		return r.name, r.data, r.err
	case <-time.After(timeout):
		t.Fatalf("no stream event within %s", timeout)
		return "", nil, nil
	}
}

// readEvent reads one SSE event.
func (s *sseStream) readEvent() (string, []byte, error) {
	var name string
	var data []byte
	for {
		line, err := s.br.ReadString('\n')
		if err != nil {
			return "", nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if name != "" || data != nil {
				return name, data, nil
			}
			continue
		}
		switch {
		case strings.HasPrefix(line, "event: "):
			name = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			data = append(data, strings.TrimPrefix(line, "data: ")...)
		}
	}
}

// close ends the stream.
func (s *sseStream) close() { _ = s.resp.Body.Close() }

// register performs a registration for the identity key pair and returns its
// event stream. It fails the test when the registration is refused.
func (c *v2Client) register(key string, pub ed25519.PublicKey, priv ed25519.PrivateKey) *sseStream {
	c.t.Helper()
	nonce := c.nonce(key)
	nonceBytes, err := base64.RawURLEncoding.DecodeString(nonce)
	if err != nil {
		c.t.Fatalf("decode nonce: %v", err)
	}
	rendezvousID, err := relayaddr.ID(testCanonical, relayproto.Fingerprint(pub))
	if err != nil {
		c.t.Fatalf("derive rendezvous id: %v", err)
	}
	statement := relayproto.RegistrationStatement(nonceBytes, testCanonical, rendezvousID)
	body := relayproto.RegistrationRequest{
		PublicKey:    base64.RawURLEncoding.EncodeToString(pub),
		Address:      testCanonical,
		RendezvousID: rendezvousID,
		Nonce:        nonce,
		Signature:    base64.RawURLEncoding.EncodeToString(ed25519.Sign(priv, statement)),
	}
	payload, err := json.Marshal(body)
	if err != nil {
		c.t.Fatalf("encode registration: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, c.base+relayproto.PathRegistrations, bytes.NewReader(payload))
	if err != nil {
		c.t.Fatalf("build registration request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		c.t.Fatalf("POST registrations: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		c.t.Fatalf("POST registrations = %d: %s", resp.StatusCode, data)
	}
	stream := &sseStream{resp: resp, br: bufio.NewReader(resp.Body)}
	c.t.Cleanup(stream.close)
	return stream
}

// expectRegistered reads the first event of a stream and checks it is
// registered.
func expectRegistered(t *testing.T, stream *sseStream) {
	t.Helper()
	name, data, err := stream.next(t, 5*time.Second)
	if err != nil {
		t.Fatalf("read registration stream: %v (status %d, headers %v)", err, stream.resp.StatusCode, stream.resp.Header)
	}
	if name != relayproto.EventRegistered {
		t.Fatalf("first stream event = %q, want %q", name, relayproto.EventRegistered)
	}
	if _, err := relayproto.DecodeEvent(name, data); err != nil {
		t.Fatalf("decode registered event: %v", err)
	}
}

// testBrokerIdentity returns a fresh Broker identity key pair.
func testBrokerIdentity(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate Broker identity: %v", err)
	}
	return pub, priv
}

// waitFor polls cond until it holds or the timeout passes.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", timeout, what)
}

// syncBuffer is a bytes.Buffer safe for concurrent use.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// fakeRelayTicker is a ticker a test fires on command.
type fakeRelayTicker struct{ ch chan time.Time }

func (t fakeRelayTicker) C() <-chan time.Time { return t.ch }
func (t fakeRelayTicker) Stop()               {}

// decodedLines decodes the JSON run-log lines in data.
func decodedLines(data []byte) []map[string]any {
	var lines []map[string]any
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	for {
		var line map[string]any
		if err := dec.Decode(&line); err != nil {
			return lines
		}
		lines = append(lines, line)
	}
}

// countLines counts the lines whose msg is msg and whose fields match want.
func countLines(lines []map[string]any, msg string, want map[string]string) int {
	count := 0
	for _, line := range lines {
		if got, _ := line["msg"].(string); got != msg {
			continue
		}
		matched := true
		for key, value := range want {
			if got, _ := line[key].(string); got != value {
				matched = false
				break
			}
		}
		if matched {
			count++
		}
	}
	return count
}

// testRelayLog returns a logger writing JSON lines to buf.
func testRelayLog(buf io.Writer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(buf, nil))
}
