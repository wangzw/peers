package relaytest

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

// TestNew checks that New returns a relay whose Close is idempotent.
func TestNew(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	if r == nil {
		t.Fatal("New returned nil")
	}
	r.Close()
	r.Close()
}

// Test keys of valid form: prk_ followed by 52 characters of the Crockford
// base32 alphabet.
var (
	homeKey  = "prk_" + strings.Repeat("a", 52)
	plainKey = "prk_" + strings.Repeat("0", 52)
)

// client returns an HTTP client trusting the relay's certificate chain and
// never following a redirect.
func client(t *testing.T, r *Relay) *http.Client {
	t.Helper()
	pool := r.RootCAs()
	if pool == nil {
		pool = x509.NewCertPool()
	}
	return &http.Client{
		Transport:     &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// postNonce performs the POST /v2/nonces request and returns the status and
// body.
func postNonce(t *testing.T, c *http.Client, url, key string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("build the request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := c.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read the body: %v", err)
	}
	return resp.StatusCode, body
}

// get performs a GET against the relay and returns the status and body.
func get(t *testing.T, c *http.Client, url, key string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("build the request: %v", err)
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read the body: %v", err)
	}
	return resp.StatusCode, body
}

// TestMeAnswersUserAndAddress checks that GET /v2/me names the relay user of a
// configured key and the relay's canonical address.
func TestMeAnswersUserAndAddress(t *testing.T) {
	t.Parallel()
	r := New(t, Options{Users: []User{{Name: "home", Keys: []Key{{ID: "aaaaaaaa", Secret: homeKey}}}}})
	c := client(t, r)
	status, body := get(t, c, "https://"+r.Addr()+relayproto.PathMe, homeKey)
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", status, body)
	}
	var me relayproto.MeResponse
	if err := json.Unmarshal(body, &me); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	if me.User != "home" {
		t.Errorf("user = %q, want home", me.User)
	}
	if me.Address != r.Addr() {
		t.Errorf("address = %q, want %q", me.Address, r.Addr())
	}
}

// TestRequestsRedactCredentials checks that a recorded request carries no key or
// token text.
func TestRequestsRedactCredentials(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	c := client(t, r)
	get(t, c, "https://"+r.Addr()+relayproto.PathMe, plainKey)
	reqs := r.Requests()
	if len(reqs) == 0 {
		t.Fatal("no request recorded")
	}
	req := reqs[0]
	if got := req.Header.Get("Authorization"); got != "[redacted]" {
		t.Errorf("Authorization = %q, want [redacted]", got)
	}
	if !req.HasKey {
		t.Error("HasKey = false, want true")
	}
	if strings.Contains(req.Header.Get("Authorization"), plainKey) {
		t.Error("the recorded header holds the key")
	}
}

// TestRefuseNextOnlyOnce checks that a refusal takes effect on the next matching
// request only.
func TestRefuseNextOnlyOnce(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	c := client(t, r)
	r.RefuseNext(tplMe, relayproto.ErrorBody{Error: relayproto.ErrorObject{
		Code: relayproto.CodeUserLimit, Limit: relayproto.LimitRegistrations,
	}})
	status, _ := get(t, c, "https://"+r.Addr()+relayproto.PathMe, plainKey)
	if status != http.StatusTooManyRequests {
		t.Fatalf("first status = %d, want 429", status)
	}
	status, _ = get(t, c, "https://"+r.Addr()+relayproto.PathMe, plainKey)
	if status != http.StatusOK {
		t.Fatalf("second status = %d, want 200", status)
	}
}

// TestWrongFormNext checks that a wrong-form value lands in the named field.
func TestWrongFormNext(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	c := client(t, r)
	r.WrongFormNext(tplMe, "address", "not an address")
	_, body := get(t, c, "https://"+r.Addr()+relayproto.PathMe, plainKey)
	var me relayproto.MeResponse
	if err := json.Unmarshal(body, &me); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	if me.Address != "not an address" {
		t.Errorf("address = %q, want the injected value", me.Address)
	}
}

// TestRedirectNext checks that a 307 answer reaches the client.
func TestRedirectNext(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	c := client(t, r)
	r.RedirectNext(tplMe, "http://example.test/elsewhere")
	status, _ := get(t, c, "https://"+r.Addr()+relayproto.PathMe, plainKey)
	if status != http.StatusTemporaryRedirect {
		t.Fatalf("status = %d, want 307", status)
	}
}

// TestOversizeHeaders checks that a scripted answer carries headers of the
// requested size.
func TestOversizeHeaders(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	c := client(t, r)
	r.OversizeHeadersNext(tplMe, 40<<10)
	req, _ := http.NewRequest(http.MethodGet, "https://"+r.Addr()+relayproto.PathMe, nil)
	resp, err := c.Do(req)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if got := len(resp.Header.Get("X-Oversize")); got != 40<<10 {
		t.Errorf("oversize header length = %d, want %d", got, 40<<10)
	}
}

// TestOversizeBody checks that a scripted answer carries a body of the requested
// size.
func TestOversizeBody(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	c := client(t, r)
	r.OversizeBodyNext(tplMe, 20<<10)
	_, body := get(t, c, "https://"+r.Addr()+relayproto.PathMe, plainKey)
	if len(body) != 20<<10 {
		t.Errorf("body length = %d, want %d", len(body), 20<<10)
	}
}

// TestManualMode checks that manual mode hands the raw request to the test and
// that Close ends the exchange.
func TestManualMode(t *testing.T) {
	t.Parallel()
	r := New(t, Options{Manual: true})
	c := client(t, r)
	done := make(chan int, 1)
	go func() {
		status, _ := get(t, c, "https://"+r.Addr()+relayproto.PathMe, "")
		done <- status
	}()
	rr := r.Next(t)
	rr.Response().Header().Set("Content-Type", "application/json")
	rr.Response().WriteHeader(http.StatusOK)
	_, _ = rr.Response().Write([]byte(`{"ok":true}`))
	rr.Close()
	select {
	case status := <-done:
		if status != http.StatusOK {
			t.Fatalf("status = %d, want 200", status)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the manual answer did not reach the client")
	}
}

// TestManualModeCloseWithoutAnswerEndsWithNoResponse checks that a manual
// exchange the test closes without answering ends with no response. The relay
// must not turn the unanswered request into the server's implicit 200, which
// would also let a request that ends with its context answer itself.
func TestManualModeCloseWithoutAnswerEndsWithNoResponse(t *testing.T) {
	t.Parallel()
	r := New(t, Options{Manual: true})
	c := client(t, r)
	done := make(chan error, 1)
	go func() {
		resp, err := c.Get("https://" + r.Addr() + relayproto.PathMe)
		if resp != nil {
			_ = resp.Body.Close()
		}
		done <- err
	}()
	rr := r.Next(t) // the test does not answer
	rr.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("the unanswered manual exchange ended with a response, want an error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the exchange did not end after Close")
	}
}

// TestManualModeHijack checks that a manual exchange can take over the
// connection and that closing it afterwards leaves the hijacked connection
// alone.
func TestManualModeHijack(t *testing.T) {
	t.Parallel()
	r := New(t, Options{Manual: true})
	c := client(t, r)
	status := make(chan int, 1)
	go func() {
		resp, err := c.Get("https://" + r.Addr() + relayproto.PathMe)
		if err != nil {
			status <- -1
			return
		}
		defer func() { _ = resp.Body.Close() }()
		status <- resp.StatusCode
	}()
	rr := r.Next(t)
	hj, ok := rr.Response().(http.Hijacker)
	if !ok {
		t.Fatal("the manual writer is not a hijacker")
	}
	conn, _, err := hj.Hijack()
	if err != nil {
		t.Fatalf("hijack: %v", err)
	}
	_, _ = conn.Write([]byte("HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n"))
	rr.Close()
	select {
	case code := <-status:
		if code != http.StatusNoContent {
			t.Fatalf("status = %d, want 204", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the hijacked answer did not reach the client")
	}
	_ = conn.Close()
}

// TestManualModeFlush checks that a manual exchange can flush a partial answer
// before Close and that http.ResponseController reaches the wrapped writer.
func TestManualModeFlush(t *testing.T) {
	t.Parallel()
	r := New(t, Options{Manual: true})
	c := client(t, r)
	type got struct {
		status int
		line   string
		err    error
	}
	answer := make(chan got, 1)
	go func() {
		resp, err := c.Get("https://" + r.Addr() + relayproto.PathMe)
		if err != nil {
			answer <- got{err: err}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		line, err := bufio.NewReader(resp.Body).ReadString('\n')
		answer <- got{status: resp.StatusCode, line: line, err: err}
	}()
	rr := r.Next(t)
	fl, ok := rr.Response().(http.Flusher)
	if !ok {
		t.Fatal("the manual writer is not a flusher")
	}
	if err := http.NewResponseController(rr.Response()).SetWriteDeadline(time.Now().Add(time.Minute)); err != nil {
		t.Fatalf("set a write deadline through the response controller: %v", err)
	}
	rr.Response().WriteHeader(http.StatusOK)
	_, _ = rr.Response().Write([]byte("partial\n"))
	fl.Flush()
	select {
	case g := <-answer:
		if g.err != nil {
			t.Fatalf("read the flushed answer: %v", g.err)
		}
		if g.status != http.StatusOK || g.line != "partial\n" {
			t.Fatalf("flushed answer = %d %q, want 200 %q", g.status, g.line, "partial\n")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the flushed answer did not reach the client")
	}
	rr.Close()
}

// TestSelfSigned checks that a self-signed relay serves a leaf signed by its own
// key and exposes no root pool.
func TestSelfSigned(t *testing.T) {
	t.Parallel()
	r := New(t, Options{SelfSigned: true})
	if r.RootCAs() != nil {
		t.Error("RootCAs is not nil for a self-signed relay")
	}
	if len(r.CAPEM()) == 0 {
		t.Fatal("CAPEM is empty")
	}
	conn, err := tls.Dial("tcp", r.Addr(), &tls.Config{InsecureSkipVerify: true})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	certs := conn.ConnectionState().PeerCertificates
	if len(certs) == 0 {
		t.Fatal("no peer certificate")
	}
	leaf := certs[0]
	if leaf.Issuer.String() != leaf.Subject.String() {
		t.Errorf("leaf issuer %q is not its subject %q", leaf.Issuer, leaf.Subject)
	}
	if err := leaf.CheckSignature(leaf.SignatureAlgorithm, leaf.RawTBSCertificate, leaf.Signature); err != nil {
		t.Errorf("leaf is not signed by its own key: %v", err)
	}
}

// TestRestartKeepsAddress checks that a restart keeps the address and serves
// again.
func TestRestartKeepsAddress(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	addr := r.Addr()
	r.Restart(t)
	if r.Addr() != addr {
		t.Fatalf("address changed from %q to %q", addr, r.Addr())
	}
	c := client(t, r)
	status, body := get(t, c, "https://"+r.Addr()+relayproto.PathMe, plainKey)
	if status != http.StatusOK {
		t.Fatalf("status after restart = %d: %s", status, body)
	}
}

// TestUserSourceHasUser checks the HasUser rule: a held user is reported
// whatever the state of its keys, a removed one is not.
func TestUserSourceHasUser(t *testing.T) {
	t.Parallel()
	valid := newUserSource([]User{{Name: "home", Keys: []Key{{ID: "aaaaaaaa", Secret: "s"}}}})
	if !valid.HasUser("home") {
		t.Error("HasUser(home) = false for a held user")
	}
	revoked := newUserSource([]User{{Name: "home", Keys: []Key{{ID: "aaaaaaaa", Secret: "s", State: KeyRevoked}}}})
	if !revoked.HasUser("home") {
		t.Error("HasUser(home) = false for a held user whose keys are all revoked")
	}
	removed := newUserSource([]User{{Name: "other", Keys: []Key{{ID: "aaaaaaaa", Secret: "s"}}}})
	if removed.HasUser("home") {
		t.Error("HasUser(home) = true for a removed user")
	}
	acceptAll := newUserSource(nil)
	if !acceptAll.HasUser("anything") {
		t.Error("HasUser = false when every key is accepted")
	}
}

// TestRegistrationStream checks that a registration over the engine's stream
// reaches the client through the scripting middleware and that the relay then
// reports the registration as live.
func TestRegistrationStream(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	identity := NewIdentity(t)
	rendezvous, err := relayaddr.ID(r.Addr(), identity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}
	c := client(t, r)

	status, body := postNonce(t, c, "https://"+r.Addr()+relayproto.PathNonces, plainKey)
	if status < 200 || status > 299 {
		t.Fatalf("nonce status = %d: %s", status, body)
	}
	var nonce relayproto.NonceResponse
	if err := json.Unmarshal(body, &nonce); err != nil {
		t.Fatalf("decode the nonce: %v", err)
	}
	nonceBytes, err := base64.RawURLEncoding.DecodeString(nonce.Nonce)
	if err != nil {
		t.Fatalf("decode the nonce bytes: %v", err)
	}
	statement := relayproto.RegistrationStatement(nonceBytes, r.Addr(), rendezvous)
	reg := relayproto.RegistrationRequest{
		PublicKey:    base64.RawURLEncoding.EncodeToString(identity.PublicKey()),
		Address:      r.Addr(),
		RendezvousID: rendezvous,
		Nonce:        nonce.Nonce,
		Signature:    base64.RawURLEncoding.EncodeToString(identity.Sign(statement)),
	}
	payload, _ := json.Marshal(reg)
	req, _ := http.NewRequest(http.MethodPost, "https://"+r.Addr()+relayproto.PathRegistrations, strings.NewReader(string(payload)))
	req.Header.Set("Authorization", "Bearer "+plainKey)
	req.Header.Set("Accept", "text/event-stream")
	resp, err := c.Do(req)
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("registration status = %d: %s", resp.StatusCode, body)
	}
	scanner := bufio.NewScanner(resp.Body)
	event := ""
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "event: ") {
			event = strings.TrimPrefix(line, "event: ")
			break
		}
	}
	if event != relayproto.EventRegistered {
		t.Fatalf("first event = %q, want registered", event)
	}
	r.WaitRegistered(t, rendezvous)
}

// TestServeStreamMarksRegistrationWhenTheEngineAnswers checks that the relay
// reports a registration as live only once the engine has answered its stream.
// A test that waits for Registered and then dials otherwise races the engine's
// own recording: the request has arrived, so the stream exists, but the engine
// has not installed the registration yet and answers the dial not registered.
func TestServeStreamMarksRegistrationWhenTheEngineAnswers(t *testing.T) {
	t.Parallel()
	s := newRelayServer(t, Options{})
	t.Cleanup(s.close)
	const rendezvous = "rendezvous-id"
	payload, err := json.Marshal(relayproto.RegistrationRequest{RendezvousID: rendezvous})
	if err != nil {
		t.Fatalf("encode the registration: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, relayproto.PathRegistrations, bytes.NewReader(payload))

	processing := make(chan struct{})
	answered := make(chan struct{})
	release := make(chan struct{})
	hold := make(chan struct{})
	engine := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(processing)
		<-release
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		close(answered)
		<-hold
	})
	var releaseOnce, holdOnce sync.Once
	releaseEngine := func() { releaseOnce.Do(func() { close(release) }) }
	releaseStream := func() { holdOnce.Do(func() { close(hold) }) }
	t.Cleanup(func() { releaseEngine(); releaseStream() })

	done := make(chan struct{})
	go func() {
		defer close(done)
		s.serveStream(httptest.NewRecorder(), req, nil, engine)
	}()
	<-processing
	if s.isRegistered(rendezvous) {
		t.Fatal("the relay reported the registration as live before the engine answered the stream")
	}
	releaseEngine()
	<-answered
	if !s.isRegistered(rendezvous) {
		t.Fatal("the relay did not report the registration as live after the engine answered the stream")
	}
	releaseStream()
	<-done
	if s.isRegistered(rendezvous) {
		t.Fatal("the relay kept the registration live after the stream ended")
	}
}

// TestManualClockHeartbeat checks that with Options.Clock the engine sends a
// registration stream's heartbeat only when the test advances the clock past
// the heartbeat interval.
func TestManualClockHeartbeat(t *testing.T) {
	t.Parallel()
	const heartbeat = 5 * time.Second
	clock := NewClock(time.Now())
	r := New(t, Options{Clock: clock, Durations: Durations{
		HeartbeatInterval:   heartbeat,
		RegistrationTimeout: 60 * time.Second,
	}})
	p := newProtoPeer(t, r, protoKey("a"))
	p.register()
	events := make(chan struct {
		name, data string
		err        error
	}, 1)
	go func() {
		name, data, err := p.nextEventQuiet()
		events <- struct {
			name, data string
			err        error
		}{name, data, err}
	}()
	select {
	case ev := <-events:
		t.Fatalf("event %q arrived before the clock advanced", ev.name)
	case <-time.After(200 * time.Millisecond):
	}
	clock.WaitArmedFor(t, heartbeat)
	clock.Advance(heartbeat)
	select {
	case ev := <-events:
		if ev.err != nil || ev.name != relayproto.EventHeartbeat {
			t.Fatalf("event after the advance = %q (err %v), want heartbeat", ev.name, ev.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no heartbeat arrived after the clock advanced one interval")
	}
}

// TestRefuseNextCarriesFields checks that a refusal carries its error object's
// fields and acts on the next matching request only.
func TestRefuseNextCarriesFields(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	p := newProtoPeer(t, r, protoKey("a"))
	retry := int64(5000)
	r.RefuseNext(tplMe, relayproto.ErrorBody{Error: relayproto.ErrorObject{
		Code: relayproto.CodeUserLimit, Limit: relayproto.LimitRegistrations, RetryAfterMS: &retry,
	}})
	resp, body := p.do(http.MethodGet, relayproto.PathMe, nil, "")
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", resp.StatusCode)
	}
	var eb relayproto.ErrorBody
	if err := json.Unmarshal(body, &eb); err != nil {
		t.Fatalf("decode the refusal: %v", err)
	}
	if eb.Error.Code != relayproto.CodeUserLimit || eb.Error.Limit != relayproto.LimitRegistrations {
		t.Errorf("refusal = %+v, want user_limit registrations", eb.Error)
	}
	if eb.Error.RetryAfterMS == nil || *eb.Error.RetryAfterMS != 5000 {
		t.Errorf("retry_after_ms = %v, want 5000", eb.Error.RetryAfterMS)
	}
	if resp2, _ := p.do(http.MethodGet, relayproto.PathMe, nil, ""); resp2.StatusCode != http.StatusOK {
		t.Errorf("second status = %d, want 200", resp2.StatusCode)
	}
}

// TestWrongFormRegisteredAddress checks that a wrong-form value lands in a
// registration-stream event field.
func TestWrongFormRegisteredAddress(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	r.WrongFormNext(tplRegistrations, "registered.address", "not-an-address")
	p := newProtoPeer(t, r, protoKey("a"))
	data := p.registerWithData()
	var reg relayproto.Registered
	if err := json.Unmarshal([]byte(data), &reg); err != nil {
		t.Fatalf("decode registered: %v", err)
	}
	if reg.Address != "not-an-address" {
		t.Errorf("registered.address = %q, want the injected value", reg.Address)
	}
}

// TestWrongFormKeyInvalidCode checks that a wrong-form value lands in a
// key_invalid event's code.
func TestWrongFormKeyInvalidCode(t *testing.T) {
	t.Parallel()
	key := protoKey("a")
	r := New(t, Options{Users: []User{{Name: "home", Keys: []Key{{ID: "aaaaaaaa", Secret: key}}}}})
	r.WrongFormNext(tplRegistrations, "key_invalid.code", "not-a-code")
	p := newProtoPeer(t, r, key)
	p.register()
	r.SetKeyState("home", "aaaaaaaa", KeyRevoked)
	name, data, ok := p.eventWithin(3 * time.Second)
	if !ok || name != relayproto.EventKeyInvalid {
		t.Fatalf("event = %q, want key_invalid", name)
	}
	var ki relayproto.KeyInvalid
	if err := json.Unmarshal([]byte(data), &ki); err != nil {
		t.Fatalf("decode key_invalid: %v", err)
	}
	if string(ki.Code) != "not-a-code" {
		t.Errorf("key_invalid.code = %q, want the injected value", ki.Code)
	}
}

// TestWrongFormDialerTag checks that a wrong-form value lands in a dial event's
// dialer_tag.
func TestWrongFormDialerTag(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	r.WrongFormNext(tplRegistrations, "dial.dialer_tag", "not-a-tag")
	target := newProtoPeer(t, r, protoKey("a"))
	target.register()
	_, ev := dialAndAccept(t, newProtoPeer(t, r, protoKey("b")), target)
	if ev.DialerTag != "not-a-tag" {
		t.Errorf("dial.dialer_tag = %q, want the injected value", ev.DialerTag)
	}
}

// TestOversizeLine checks that the stream can send a line over the client's
// bound.
func TestOversizeLine(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	r.OversizeLineNext(9 << 10)
	p := newProtoPeer(t, r, protoKey("a"))
	p.register()
	lengths := make(chan int, 16)
	go func() {
		for {
			line, err := p.reader.ReadString('\n')
			if err != nil {
				return
			}
			lengths <- len(line)
		}
	}()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case n := <-lengths:
			if n > 8<<10 {
				return
			}
		case <-deadline:
			t.Fatal("no line over 8 KiB arrived")
		}
	}
}

// TestSupersedeEvent checks that Supersede sends a superseded event on the
// registration.
func TestSupersedeEvent(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	p := newProtoPeer(t, r, protoKey("a"))
	p.register()
	if !r.Supersede(p.rendezvous) {
		t.Fatal("Supersede reported no registration")
	}
	if name, _, ok := p.eventWithin(2 * time.Second); !ok || name != relayproto.EventSuperseded {
		t.Fatalf("event = %q, want superseded", name)
	}
}

// TestHoldNextDialAnswer checks that a dial answer is held until the release is
// called.
func TestHoldNextDialAnswer(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	target := newProtoPeer(t, r, protoKey("a"))
	target.register()
	dialer := newProtoPeer(t, r, protoKey("b"))
	release := r.HoldNextDialAnswer()
	t.Cleanup(release)
	ch := dialer.dialAsync(target.rendezvous)
	// The target accepts, so the engine produces the dialer's answer, which the
	// hold keeps back.
	name, data, ok := target.eventWithin(2 * time.Second)
	if !ok || name != relayproto.EventDial {
		t.Fatalf("target event = %q, want dial", name)
	}
	var ev relayproto.Dial
	_ = json.Unmarshal([]byte(data), &ev)
	target.accept(ev.DialID)
	select {
	case <-ch:
		t.Fatal("the dial answer arrived while held")
	case <-time.After(dialHoldTimeout):
	}
	release()
	select {
	case out := <-ch:
		if out.err != nil || out.status != http.StatusOK {
			t.Fatalf("dial answer status %d, err %v", out.status, out.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the dial answer did not arrive after release")
	}
}

// TestDropNextDialEvent checks that a dial's answer is delivered but no dial
// notification reaches the target.
func TestDropNextDialEvent(t *testing.T) {
	t.Parallel()
	r := New(t, Options{Durations: Durations{AcceptTimeout: 2 * time.Second}})
	target := newProtoPeer(t, r, protoKey("a"))
	target.register()
	r.DropNextDialEvent()
	dialer := newProtoPeer(t, r, protoKey("b"))
	_ = dialer.dialAsync(target.rendezvous)
	if name, _, ok := target.eventWithin(500 * time.Millisecond); ok && name == relayproto.EventDial {
		t.Fatal("a dial notification reached the target after DropNextDialEvent")
	}
}

// TestSetDialAnswerAndEventEndpointsSeparately checks that the answer and the
// dial notification carry the endpoints set for each.
func TestSetDialAnswerAndEventEndpointsSeparately(t *testing.T) {
	t.Parallel()
	t.Run("answer", func(t *testing.T) {
		t.Parallel()
		r := New(t, Options{})
		target := newProtoPeer(t, r, protoKey("a"))
		target.register()
		answerEndpoints := []relayproto.Endpoint{{Protocol: "unknown", URL: "wss://other.example:443/v2/connect"}}
		r.SetDialAnswerEndpoints(answerEndpoints...)
		answer, ev := dialAndAccept(t, newProtoPeer(t, r, protoKey("b")), target)
		if len(answer.Endpoints) != 1 || answer.Endpoints[0] != answerEndpoints[0] {
			t.Errorf("answer endpoints = %+v, want the set value", answer.Endpoints)
		}
		if len(ev.Endpoints) == 0 || ev.Endpoints[0] == answerEndpoints[0] {
			t.Errorf("dial event endpoints = %+v, want the engine's default", ev.Endpoints)
		}
	})
	t.Run("event", func(t *testing.T) {
		t.Parallel()
		r := New(t, Options{})
		target := newProtoPeer(t, r, protoKey("a"))
		target.register()
		eventEndpoints := []relayproto.Endpoint{{Protocol: "unknown", URL: "wss://other.example:443/v2/connect"}}
		r.SetDialEventEndpoints(eventEndpoints...)
		answer, ev := dialAndAccept(t, newProtoPeer(t, r, protoKey("b")), target)
		if len(ev.Endpoints) != 1 || ev.Endpoints[0] != eventEndpoints[0] {
			t.Errorf("dial event endpoints = %+v, want the set value", ev.Endpoints)
		}
		if len(answer.Endpoints) == 0 || answer.Endpoints[0] == eventEndpoints[0] {
			t.Errorf("answer endpoints = %+v, want the engine's default", answer.Endpoints)
		}
	})
}

// dialAndAccept dials the target, reads its dial event and accepts it, and
// returns the dial answer and the event.
func dialAndAccept(t *testing.T, dialer, target *protoPeer) (relayproto.DialResponse, relayproto.Dial) {
	t.Helper()
	ch := dialer.dialAsync(target.rendezvous)
	name, data, ok := target.eventWithin(2 * time.Second)
	if !ok || name != relayproto.EventDial {
		t.Fatalf("target event = %q, want dial", name)
	}
	var ev relayproto.Dial
	if err := json.Unmarshal([]byte(data), &ev); err != nil {
		t.Fatalf("decode the dial event: %v", err)
	}
	target.accept(ev.DialID)
	select {
	case out := <-ch:
		if out.err != nil || out.status != http.StatusOK {
			t.Fatalf("dial answer status %d, err %v", out.status, out.err)
		}
		return out.answer, ev
	case <-time.After(3 * time.Second):
		t.Fatal("the dial answer did not arrive")
	}
	return relayproto.DialResponse{}, relayproto.Dial{}
}

// TestSetKeyStateStates checks each key state the relay can adopt.
func TestSetKeyStateStates(t *testing.T) {
	t.Parallel()
	key := protoKey("a")
	r := New(t, Options{Users: []User{{Name: "home", Keys: []Key{{ID: "aaaaaaaa", Secret: key}}}}})
	p := newProtoPeer(t, r, key)
	if resp, _ := p.do(http.MethodGet, relayproto.PathMe, nil, ""); resp.StatusCode != http.StatusOK {
		t.Fatalf("valid key status = %d, want 200", resp.StatusCode)
	}
	r.SetKeyState("home", "aaaaaaaa", KeyRevoked)
	if code := meRefusalCode(t, p); code != string(relayproto.CodeKeyRevoked) {
		t.Errorf("revoked code = %q, want key_revoked", code)
	}
	r.SetKeyState("home", "aaaaaaaa", UserDisabled)
	if code := meRefusalCode(t, p); code != string(relayproto.CodeUserDisabled) {
		t.Errorf("disabled code = %q, want user_disabled", code)
	}
	r.SetKeyState("home", "aaaaaaaa", KeyValid)
	if resp, _ := p.do(http.MethodGet, relayproto.PathMe, nil, ""); resp.StatusCode != http.StatusOK {
		t.Errorf("revalidated key status = %d, want 200", resp.StatusCode)
	}
}

// meRefusalCode returns the error code of a GET /v2/me refusal.
func meRefusalCode(t *testing.T, p *protoPeer) string {
	t.Helper()
	resp, body := p.do(http.MethodGet, relayproto.PathMe, nil, "")
	if resp.StatusCode == http.StatusOK {
		return ""
	}
	var eb relayproto.ErrorBody
	if err := json.Unmarshal(body, &eb); err != nil {
		t.Fatalf("decode the refusal: %v", err)
	}
	return string(eb.Error.Code)
}

// TestKeyRevokedClosesSpliceWith4002 checks that revoking a key closes a
// spliced data connection with 4002.
func TestKeyRevokedClosesSpliceWith4002(t *testing.T) {
	t.Parallel()
	key := protoKey("a")
	r := New(t, Options{Users: []User{{Name: "home", Keys: []Key{{ID: "aaaaaaaa", Secret: key}}}}})
	target := newProtoPeer(t, r, key)
	target.register()
	dialer := newProtoPeer(t, r, key)
	_, targetWS, _ := splice(t, dialer, target)
	r.SetKeyState("home", "aaaaaaaa", KeyRevoked)
	buf := make([]byte, 64)
	frame, err := targetWS.NextFrame(buf)
	if err != nil {
		t.Fatalf("read the close frame: %v", err)
	}
	if frame.Kind != relayws.FrameClose || frame.Code != uint16(relayproto.CloseKeyInvalid) {
		t.Fatalf("frame = kind %v code %d, want close 4002", frame.Kind, frame.Code)
	}
}

// TestSetUsersRemovesUser checks that SetUsers drops a removed relay user.
func TestSetUsersRemovesUser(t *testing.T) {
	t.Parallel()
	key := protoKey("a")
	r := New(t, Options{Users: []User{{Name: "home", Keys: []Key{{ID: "aaaaaaaa", Secret: key}}}}})
	r.SetUsers(User{Name: "other", Keys: []Key{{ID: "bbbbbbbb", Secret: protoKey("b")}}})
	if r.srv.users.HasUser("home") {
		t.Error("HasUser(home) = true after SetUsers removed it")
	}
	p := newProtoPeer(t, r, key)
	if code := meRefusalCode(t, p); code != string(relayproto.CodeKeyUnknown) {
		t.Errorf("removed key code = %q, want key_unknown", code)
	}
}

// TestRestartRefusesOldToken checks that a token from before a restart is
// refused as token_invalid.
func TestRestartRefusesOldToken(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	target := newProtoPeer(t, r, protoKey("a"))
	target.register()
	dialer := newProtoPeer(t, r, protoKey("b"))
	_, _, answer := splice(t, dialer, target)
	r.Restart(t)
	_, err := dialer.connect(answer.Token)
	if err == nil {
		t.Fatal("the old token was accepted after the restart")
	}
	ce, ok := err.(*connectError)
	if !ok {
		t.Fatalf("error = %v, want a data-connection refusal", err)
	}
	if code := ce.code(); code != string(relayproto.CodeTokenInvalid) {
		t.Errorf("refusal code = %q, want token_invalid", code)
	}
}

// TestStallRegistrations checks that StallRegistrations stops the heartbeats of
// the streams open at the call.
func TestStallRegistrations(t *testing.T) {
	t.Parallel()
	clock := NewClock(time.Now())
	r := New(t, Options{Clock: clock, Durations: Durations{
		HeartbeatInterval:   5 * time.Second,
		RegistrationTimeout: 60 * time.Second,
	}})
	p := newProtoPeer(t, r, protoKey("a"))
	p.register()
	clock.WaitArmedFor(t, 5*time.Second)
	clock.Advance(5 * time.Second)
	if name, _, ok := p.eventWithin(2 * time.Second); !ok || name != relayproto.EventHeartbeat {
		t.Fatalf("event before the stall = %q, want heartbeat", name)
	}
	// The engine re-arms the heartbeat after it writes one, so wait for the
	// re-arm before the second advance: otherwise no timer is due and the test
	// would pass even if the stall wrote a heartbeat.
	clock.WaitArmedFor(t, 5*time.Second)
	r.StallRegistrations()
	clock.Advance(5 * time.Second)
	if name, _, ok := p.eventWithin(500 * time.Millisecond); ok {
		t.Fatalf("event %q arrived after the stall", name)
	}
}

// TestManualModeContextEnds checks that a cancelled request ends the exchange in
// manual mode.
func TestManualModeContextEnds(t *testing.T) {
	t.Parallel()
	r := New(t, Options{Manual: true})
	p := newProtoPeer(t, r, protoKey("a"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+p.addr+relayproto.PathMe, nil)
		resp, err := p.client.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		done <- err
	}()
	rr := r.Next(t) // the test does not answer; cancelling the request ends it
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("the request ended with %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the manual exchange did not end when the request context was cancelled")
	}
	select {
	case <-rr.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("the manual handler stayed blocked after the request context was cancelled")
	}
}

// TestSetUsersUpdatesLimits checks that limits changed through SetUsers reach a
// running engine: GET /v2/me reports the new value for the relay user.
func TestSetUsersUpdatesLimits(t *testing.T) {
	t.Parallel()
	key := "prk_" + strings.Repeat("0", 52)
	user := User{Name: "home", Keys: []Key{{ID: "aaaaaaaa", Secret: key}}, Limits: Limits{Registrations: 2}}
	r := New(t, Options{Users: []User{user}})
	c := client(t, r)
	if got := registrationsLimit(t, c, r, key); got != 2 {
		t.Fatalf("registrations limit = %d, want 2", got)
	}
	user.Limits.Registrations = 7
	r.SetUsers(user)
	if got := registrationsLimit(t, c, r, key); got != 7 {
		t.Fatalf("registrations limit = %d after SetUsers, want 7", got)
	}
}

// registrationsLimit returns the registration limit GET /v2/me reports.
func registrationsLimit(t *testing.T, c *http.Client, r *Relay, key string) int64 {
	t.Helper()
	status, body := get(t, c, "https://"+r.Addr()+relayproto.PathMe, key)
	if status != http.StatusOK {
		t.Fatalf("GET /v2/me: status %d: %s", status, body)
	}
	var me relayproto.MeResponse
	if err := json.Unmarshal(body, &me); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	return me.Limits.Registrations
}

// TestHoldNextDialAnswerActsOnce checks that only the next dial answer is held:
// a second dial answers without any release.
func TestHoldNextDialAnswerActsOnce(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	target := newProtoPeer(t, r, protoKey("a"))
	target.register()
	dialer := newProtoPeer(t, r, protoKey("b"))

	release := r.HoldNextDialAnswer()
	t.Cleanup(release)
	ch := dialer.dialAsync(target.rendezvous)
	name, data, ok := target.eventWithin(2 * time.Second)
	if !ok || name != relayproto.EventDial {
		t.Fatalf("first target event = %q, want dial", name)
	}
	var ev relayproto.Dial
	_ = json.Unmarshal([]byte(data), &ev)
	target.accept(ev.DialID)
	select {
	case <-ch:
		t.Fatal("the first dial answer arrived while held")
	case <-time.After(dialHoldTimeout):
	}
	release()

	// The second dial must answer on its own, without another release.
	if _, second := dialAndAccept(t, dialer, target); second.DialID == "" {
		t.Fatal("the second dial event carried no dial id")
	}
}

// TestDropNextDialEventActsOnce checks that only the next dial notification is
// dropped: a dial to another target reaches it.
func TestDropNextDialEventActsOnce(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	first := newProtoPeer(t, r, protoKey("a"))
	first.register()
	second := newProtoPeer(t, r, protoKey("c"))
	second.register()

	r.DropNextDialEvent()
	newProtoPeer(t, r, protoKey("b")).dialAsync(first.rendezvous)
	if name, _, ok := first.eventWithin(500 * time.Millisecond); ok && name == relayproto.EventDial {
		t.Fatal("the first dial notification reached its target after DropNextDialEvent")
	}
	if _, ev := dialAndAccept(t, newProtoPeer(t, r, protoKey("d")), second); ev.DialID == "" {
		t.Fatal("the next dial notification did not reach its target")
	}
}

// TestSetDialAnswerEndpointsActsOnce checks that only the next dial answer states
// the set endpoints: a second answer carries the engine's own endpoints.
func TestSetDialAnswerEndpointsActsOnce(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	target := newProtoPeer(t, r, protoKey("a"))
	target.register()
	dialer := newProtoPeer(t, r, protoKey("b"))

	chosen := relayproto.Endpoint{Protocol: "unknown", URL: "wss://other.example:443/v2/connect"}
	r.SetDialAnswerEndpoints(chosen)
	first, _ := dialAndAccept(t, dialer, target)
	if len(first.Endpoints) != 1 || first.Endpoints[0] != chosen {
		t.Fatalf("first answer endpoints = %+v, want the set value", first.Endpoints)
	}
	second, _ := dialAndAccept(t, dialer, target)
	if len(second.Endpoints) == 1 && second.Endpoints[0] == chosen {
		t.Fatalf("second answer endpoints = %+v, still the set value", second.Endpoints)
	}
}

// TestSetDialEventEndpointsActsOnce checks that only the next dial notification
// states the set endpoints: a second notification carries the engine's own.
func TestSetDialEventEndpointsActsOnce(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	target := newProtoPeer(t, r, protoKey("a"))
	target.register()
	dialer := newProtoPeer(t, r, protoKey("b"))

	chosen := relayproto.Endpoint{Protocol: "unknown", URL: "wss://other.example:443/v2/connect"}
	r.SetDialEventEndpoints(chosen)
	_, first := dialAndAccept(t, dialer, target)
	if len(first.Endpoints) != 1 || first.Endpoints[0] != chosen {
		t.Fatalf("first event endpoints = %+v, want the set value", first.Endpoints)
	}
	_, second := dialAndAccept(t, dialer, target)
	if len(second.Endpoints) == 1 && second.Endpoints[0] == chosen {
		t.Fatalf("second event endpoints = %+v, still the set value", second.Endpoints)
	}
}

// TestOversizeLineActsOnce checks that only the next registration stream sends an
// oversize line: a later stream stays within the bound.
func TestOversizeLineActsOnce(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	r.OversizeLineNext(9 << 10)
	first := newProtoPeer(t, r, protoKey("a"))
	first.register()
	if !hasLineOver(first, 8<<10, 3*time.Second) {
		t.Fatal("no line over 8 KiB arrived on the first stream")
	}
	second := newProtoPeer(t, r, protoKey("c"))
	second.register()
	if hasLineOver(second, 8<<10, time.Second) {
		t.Fatal("the second stream carried an oversize line")
	}
}

// TestStallNextRegistrationActsOnce checks that only the next registration is
// stalled: the registration after it is answered with a registered event.
func TestStallNextRegistrationActsOnce(t *testing.T) {
	t.Parallel()
	r := New(t, Options{Durations: Durations{
		HeartbeatInterval:   5 * time.Second,
		RegistrationTimeout: 60 * time.Second,
	}})
	r.StallNextRegistration()
	stalled := newProtoPeer(t, r, protoKey("a"))
	stalled.openRegistration()
	if name, _, ok := stalled.eventWithin(time.Second); ok && name == relayproto.EventRegistered {
		t.Fatal("the stalled registration was answered with a registered event")
	}
	normal := newProtoPeer(t, r, protoKey("c"))
	normal.openRegistration()
	if name, _, ok := normal.eventWithin(3 * time.Second); !ok || name != relayproto.EventRegistered {
		t.Fatalf("the registration after the stalled one = %q (ok %v), want registered", name, ok)
	}
}

// acceptOutcome is one asynchronous accept answer.
type acceptOutcome struct {
	answer relayproto.AcceptResponse
	status int
	err    error
}

// acceptAsync sends an accept request and returns its outcome on a channel, so a
// test can observe that a held answer does not arrive. It reports transport and
// status failures instead of calling t.Fatalf from its goroutine.
func (p *protoPeer) acceptAsync(dialID string) <-chan acceptOutcome {
	ch := make(chan acceptOutcome, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPost, "https://"+p.addr+"/v2/dials/"+dialID+"/accept", nil)
		if err != nil {
			ch <- acceptOutcome{err: err}
			return
		}
		req.Header.Set("Authorization", "Bearer "+p.key)
		resp, err := p.client.Do(req)
		if err != nil {
			ch <- acceptOutcome{err: err}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(resp.Body)
		var answer relayproto.AcceptResponse
		_ = json.Unmarshal(body, &answer)
		ch <- acceptOutcome{answer: answer, status: resp.StatusCode}
	}()
	return ch
}

// TestHoldNextAcceptAnswerActsOnce checks that only the next accept answer is
// held: an accept made while the first is still held answers on its own.
func TestHoldNextAcceptAnswerActsOnce(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	target := newProtoPeer(t, r, protoKey("a"))
	target.register()
	dialer := newProtoPeer(t, r, protoKey("b"))

	release := r.HoldNextAcceptAnswer()
	t.Cleanup(release)
	firstDial := dialer.dialAsync(target.rendezvous)
	name, data, ok := target.eventWithin(2 * time.Second)
	if !ok || name != relayproto.EventDial {
		t.Fatalf("first target event = %q, want dial", name)
	}
	var ev relayproto.Dial
	_ = json.Unmarshal([]byte(data), &ev)
	firstAccept := target.acceptAsync(ev.DialID)
	select {
	case <-firstAccept:
		t.Fatal("the first accept answer arrived while held")
	case <-time.After(dialHoldTimeout):
	}

	// A second accept made while the first is held must answer on its own: the
	// hold applies to the next request only.
	secondDial := dialer.dialAsync(target.rendezvous)
	name, data, ok = target.eventWithin(2 * time.Second)
	if !ok || name != relayproto.EventDial {
		t.Fatalf("second target event = %q, want dial", name)
	}
	_ = json.Unmarshal([]byte(data), &ev)
	secondAccept := target.acceptAsync(ev.DialID)
	select {
	case out := <-secondAccept:
		if out.err != nil || out.status != http.StatusOK {
			t.Fatalf("the second accept answer: status %d, err %v", out.status, out.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the second accept answer was held")
	}

	release()
	select {
	case out := <-firstAccept:
		if out.err != nil || out.status != http.StatusOK {
			t.Fatalf("the held accept answer: status %d, err %v", out.status, out.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the held accept answer did not arrive after the release")
	}
	for _, ch := range []<-chan dialOutcome{firstDial, secondDial} {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("a dial answer did not arrive")
		}
	}
}

// getAsync performs a GET and returns its outcome on a channel, so a test can
// observe that a held answer does not arrive.
func (p *protoPeer) getAsync(path string) <-chan error {
	ch := make(chan error, 1)
	go func() {
		req, err := http.NewRequest(http.MethodGet, "https://"+p.addr+path, nil)
		if err != nil {
			ch <- err
			return
		}
		req.Header.Set("Authorization", "Bearer "+p.key)
		resp, err := p.client.Do(req)
		if err != nil {
			ch <- err
			return
		}
		_ = resp.Body.Close()
		ch <- nil
	}()
	return ch
}

type delayFirstRequest struct {
	next  http.RoundTripper
	delay time.Duration
	mu    sync.Mutex
	used  bool
}

func (d *delayFirstRequest) RoundTrip(req *http.Request) (*http.Response, error) {
	d.mu.Lock()
	first := !d.used
	d.used = true
	d.mu.Unlock()
	if first {
		time.Sleep(d.delay)
	}
	return d.next.RoundTrip(req)
}

// TestHoldNextAnswerActsOnce checks that HoldNextAnswer on a route other than
// the dials holds only the next matching request: one made while the first is
// still held answers on its own.
func TestHoldNextAnswerActsOnce(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	p := newProtoPeer(t, r, protoKey("a"))
	p.client.Transport = &delayFirstRequest{next: p.client.Transport, delay: 2 * dialHoldTimeout}
	release, taken := r.HoldNextAnswerTaken(relayproto.PathMe)
	t.Cleanup(release)
	first := p.getAsync(relayproto.PathMe)
	select {
	case <-taken:
	case <-time.After(30 * time.Second):
		t.Fatal("the first request did not take the hold")
	}
	second := p.getAsync(relayproto.PathMe)
	select {
	case err := <-second:
		if err != nil {
			t.Fatalf("the second answer: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the second answer did not arrive while the first was held")
	}
	select {
	case err := <-first:
		t.Fatalf("the first answer arrived while held: %v", err)
	default:
	}
	release()
	select {
	case err := <-first:
		if err != nil {
			t.Fatalf("the held answer: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the held answer did not arrive after the release")
	}
}

// TestInjectEventNeedsOneOpenStream checks that InjectEvent writes only when
// exactly one stream is open, and reports false with none or with two.
func TestInjectEventNeedsOneOpenStream(t *testing.T) {
	t.Parallel()
	r := New(t, Options{Durations: Durations{
		HeartbeatInterval:   60 * time.Second,
		RegistrationTimeout: 600 * time.Second,
	}})
	hb := relayproto.Heartbeat{Time: time.Now().UTC()}
	if r.InjectEvent(relayproto.EventHeartbeat, hb) {
		t.Fatal("InjectEvent reported a stream with none open")
	}
	one := newProtoPeer(t, r, protoKey("a"))
	one.register()
	if !r.InjectEvent(relayproto.EventHeartbeat, hb) {
		t.Fatal("InjectEvent reported no stream with one open")
	}
	if name, _, ok := one.eventWithin(2 * time.Second); !ok || name != relayproto.EventHeartbeat {
		t.Fatalf("the injected event = %q (ok %v), want heartbeat", name, ok)
	}
	two := newProtoPeer(t, r, protoKey("c"))
	two.register()
	if r.InjectEvent(relayproto.EventHeartbeat, hb) {
		t.Fatal("InjectEvent reported a stream with two open")
	}
}

// hasLineOver reports whether a line longer than n arrives within d.
func hasLineOver(p *protoPeer, n int, d time.Duration) bool {
	lengths := make(chan int, 16)
	go func() {
		for {
			line, err := p.reader.ReadString('\n')
			if err != nil {
				return
			}
			lengths <- len(line)
		}
	}()
	deadline := time.After(d)
	for {
		select {
		case got := <-lengths:
			if got > n {
				return true
			}
		case <-deadline:
			return false
		}
	}
}

// TestStallRegistrationsActsOnOpenStreamsOnly checks that StallRegistrations
// stops only the streams open at the call: a stream opened later keeps its
// heartbeats.
func TestStallRegistrationsActsOnOpenStreamsOnly(t *testing.T) {
	t.Parallel()
	clock := NewClock(time.Now())
	r := New(t, Options{Clock: clock, Durations: Durations{
		HeartbeatInterval:   5 * time.Second,
		RegistrationTimeout: 60 * time.Second,
	}})
	stalled := newProtoPeer(t, r, protoKey("a"))
	stalled.register()
	r.StallRegistrations()
	later := newProtoPeer(t, r, protoKey("c"))
	later.register()
	clock.Advance(5 * time.Second)
	if name, _, ok := later.eventWithin(2 * time.Second); !ok || name != relayproto.EventHeartbeat {
		t.Fatalf("a later stream event = %q, want heartbeat", name)
	}
}

// TestSupersedeActsOnItsRegistrationOnly checks that Supersede ends only the
// stream for its rendezvous id: a second call reports no registration, and
// another stream keeps its heartbeats.
func TestSupersedeActsOnItsRegistrationOnly(t *testing.T) {
	t.Parallel()
	clock := NewClock(time.Now())
	r := New(t, Options{Clock: clock, Durations: Durations{
		HeartbeatInterval:   5 * time.Second,
		RegistrationTimeout: 60 * time.Second,
	}})
	first := newProtoPeer(t, r, protoKey("a"))
	first.register()
	other := newProtoPeer(t, r, protoKey("c"))
	other.register()
	if !r.Supersede(first.rendezvous) {
		t.Fatal("the first Supersede reported no registration")
	}
	// The superseded stream is written and then refused, so the engine sees it
	// end on its next write, which the clock's next heartbeat drives.
	clock.Advance(5 * time.Second)
	deadline := time.Now().Add(2 * time.Second)
	for r.Registered(first.rendezvous) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if r.Registered(first.rendezvous) {
		t.Fatal("the superseded registration stayed live")
	}
	if r.Supersede(first.rendezvous) {
		t.Fatal("the second Supersede reported a registration that was already ended")
	}
	if name, _, ok := other.eventWithin(2 * time.Second); !ok || name != relayproto.EventHeartbeat {
		t.Fatalf("the other stream event = %q, want heartbeat", name)
	}
}

// TestSetKeyStateActsOnItsKeyOnly checks that SetKeyState changes only the named
// key: another valid key of the same relay user still authenticates.
func TestSetKeyStateActsOnItsKeyOnly(t *testing.T) {
	t.Parallel()
	keyA, keyB := protoKey("a"), protoKey("b")
	r := New(t, Options{Users: []User{{Name: "home", Keys: []Key{
		{ID: "aaaaaaaa", Secret: keyA},
		{ID: "bbbbbbbb", Secret: keyB},
	}}}})
	r.SetKeyState("home", "aaaaaaaa", KeyRevoked)
	pA := newProtoPeer(t, r, keyA)
	if code := meRefusalCode(t, pA); code != string(relayproto.CodeKeyRevoked) {
		t.Errorf("the changed key code = %q, want key_revoked", code)
	}
	pB := newProtoPeer(t, r, keyB)
	if resp, _ := pB.do(http.MethodGet, relayproto.PathMe, nil, ""); resp.StatusCode != http.StatusOK {
		t.Errorf("the other key status = %d, want 200", resp.StatusCode)
	}
}

// TestSetUsersActsOnTheNewSet checks that SetUsers adopts exactly the new set: a
// removed key is refused and a key of the new set is accepted.
func TestSetUsersActsOnTheNewSet(t *testing.T) {
	t.Parallel()
	r := New(t, Options{Users: []User{{Name: "home", Keys: []Key{{ID: "aaaaaaaa", Secret: protoKey("a")}}}}})
	r.SetUsers(User{Name: "other", Keys: []Key{{ID: "bbbbbbbb", Secret: protoKey("b")}}})
	if code := meRefusalCode(t, newProtoPeer(t, r, protoKey("a"))); code != string(relayproto.CodeKeyUnknown) {
		t.Errorf("the removed key code = %q, want key_unknown", code)
	}
	if resp, _ := newProtoPeer(t, r, protoKey("b")).do(http.MethodGet, relayproto.PathMe, nil, ""); resp.StatusCode != http.StatusOK {
		t.Errorf("the adopted key status = %d, want 200", resp.StatusCode)
	}
}

// TestRestartServesNewConnections checks that Restart drops the old state but
// serves a fresh registration and splice normally.
func TestRestartServesNewConnections(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	target := newProtoPeer(t, r, protoKey("a"))
	target.register()
	dialer := newProtoPeer(t, r, protoKey("b"))
	_, _, answer := splice(t, dialer, target)
	r.Restart(t)
	if _, err := dialer.connect(answer.Token); err == nil {
		t.Fatal("the old token was accepted after the restart")
	}

	freshTarget := newProtoPeer(t, r, protoKey("a"))
	freshTarget.register()
	freshDialer := newProtoPeer(t, r, protoKey("b"))
	toTarget, fromDialer, _ := splice(t, freshDialer, freshTarget)
	buf := make([]byte, 64)
	payload := []byte("after restart")
	if err := toTarget.WriteBinary(payload); err != nil {
		t.Fatalf("write after the restart: %v", err)
	}
	frame, err := fromDialer.NextFrame(buf)
	if err != nil || frame.N != len(payload) || string(buf[:frame.N]) != string(payload) {
		t.Fatalf("read after the restart = %q (err %v), want %q", buf[:frame.N], err, payload)
	}
}

// TestRequestScriptsActOnce checks that each request-answer script affects the
// next matching request only: the request after the scripted one is normal.
func TestRequestScriptsActOnce(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	p := newProtoPeer(t, r, protoKey("a"))
	p.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	get := func() (int, http.Header, []byte) {
		resp, body := p.do(http.MethodGet, relayproto.PathMe, nil, "")
		return resp.StatusCode, resp.Header, body
	}

	r.RefuseNext(relayproto.PathMe, relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeUserLimit, Limit: relayproto.LimitRegistrations}})
	if status, _, _ := get(); status != http.StatusTooManyRequests {
		t.Fatalf("refuse: first status = %d, want 429", status)
	}
	if status, _, _ := get(); status != http.StatusOK {
		t.Fatalf("refuse: second status = %d, want 200", status)
	}

	r.RedirectNext(relayproto.PathMe, "http://example.test/elsewhere")
	if status, _, _ := get(); status != http.StatusTemporaryRedirect {
		t.Fatalf("redirect: first status = %d, want 307", status)
	}
	if status, _, _ := get(); status != http.StatusOK {
		t.Fatalf("redirect: second status = %d, want 200", status)
	}

	r.OversizeHeadersNext(relayproto.PathMe, 40<<10)
	if _, header, _ := get(); len(header.Get("X-Oversize")) != 40<<10 {
		t.Fatalf("oversize headers: first length = %d, want %d", len(header.Get("X-Oversize")), 40<<10)
	}
	if _, header, _ := get(); header.Get("X-Oversize") != "" {
		t.Fatal("oversize headers: the second answer carried the oversize header")
	}

	r.OversizeBodyNext(relayproto.PathMe, 20<<10)
	if _, _, body := get(); len(body) != 20<<10 {
		t.Fatalf("oversize body: first length = %d, want %d", len(body), 20<<10)
	}
	if _, _, body := get(); !json.Valid(body) {
		t.Fatal("oversize body: the second body is not a normal JSON answer")
	}

	r.WrongFormNext(relayproto.PathMe, "address", "not an address")
	if _, _, body := get(); !strings.Contains(string(body), "not an address") {
		t.Fatal("wrong form: the first answer lacks the injected value")
	}
	if _, _, body := get(); strings.Contains(string(body), "not an address") {
		t.Fatal("wrong form: the second answer carried the injected value")
	}
}

// protoKey returns a relay API key of the accepted form.
func protoKey(seed string) string {
	if seed == "" {
		seed = "a"
	}
	return "prk_" + strings.Repeat(seed[:1], 52)
}

// protoPeer is one Broker side speaking the wire protocol directly, not through
// relayclient, so the fake relay's own tests exercise the engine.
type protoPeer struct {
	t          *testing.T
	relay      *Relay
	identity   *Identity
	key        string
	client     *http.Client
	addr       string
	stream     io.ReadCloser
	reader     *bufio.Reader
	rendezvous string
}

// newProtoPeer returns a peer against the relay presenting key.
func newProtoPeer(t *testing.T, r *Relay, key string) *protoPeer {
	t.Helper()
	pool := r.RootCAs()
	tlsConfig := &tls.Config{RootCAs: pool}
	if pool == nil {
		tlsConfig.InsecureSkipVerify = true
	}
	return &protoPeer{
		t:        t,
		relay:    r,
		identity: NewIdentity(t),
		key:      key,
		addr:     r.Addr(),
		client:   &http.Client{Transport: &http.Transport{TLSClientConfig: tlsConfig}},
	}
}

// do performs a request and returns the response and its body.
func (p *protoPeer) do(method, path string, body []byte, accept string) (*http.Response, []byte) {
	p.t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, "https://"+p.addr+path, reader)
	if err != nil {
		p.t.Fatalf("build %s %s: %v", method, path, err)
	}
	req.Header.Set("Authorization", "Bearer "+p.key)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		p.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		p.t.Fatalf("read %s %s: %v", method, path, err)
	}
	return resp, out
}

// register opens a registration stream and reads the registered event.
func (p *protoPeer) register() { p.t.Helper(); p.registerWithData() }

// registerWithData opens a registration stream and returns the registered
// event's data.
func (p *protoPeer) registerWithData() string {
	p.t.Helper()
	p.openRegistration()
	name, data := p.nextEvent()
	if name != relayproto.EventRegistered {
		p.t.Fatalf("first event = %q, want registered", name)
	}
	return data
}

// openRegistration opens a registration stream and leaves it in p.stream and
// p.reader, without reading the first event, so a test can observe a stream a
// script stalls.
func (p *protoPeer) openRegistration() {
	p.t.Helper()
	resp, body := p.do(http.MethodPost, relayproto.PathNonces, []byte("{}"), "")
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		p.t.Fatalf("nonce status %d: %s", resp.StatusCode, body)
	}
	var nonce relayproto.NonceResponse
	if err := json.Unmarshal(body, &nonce); err != nil {
		p.t.Fatalf("decode the nonce: %v", err)
	}
	nonceBytes, err := base64.RawURLEncoding.DecodeString(nonce.Nonce)
	if err != nil {
		p.t.Fatalf("decode the nonce bytes: %v", err)
	}
	rendezvous, err := relayaddr.ID(p.addr, p.identity.Fingerprint())
	if err != nil {
		p.t.Fatalf("derive the rendezvous id: %v", err)
	}
	statement := relayproto.RegistrationStatement(nonceBytes, p.addr, rendezvous)
	raw, _ := json.Marshal(relayproto.RegistrationRequest{
		PublicKey:    base64.RawURLEncoding.EncodeToString(p.identity.PublicKey()),
		Address:      p.addr,
		RendezvousID: rendezvous,
		Nonce:        nonce.Nonce,
		Signature:    base64.RawURLEncoding.EncodeToString(p.identity.Sign(statement)),
	})
	req, err := http.NewRequest(http.MethodPost, "https://"+p.addr+relayproto.PathRegistrations, bytes.NewReader(raw))
	if err != nil {
		p.t.Fatalf("build the registration: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+p.key)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	resp, err = p.client.Do(req)
	if err != nil {
		p.t.Fatalf("register: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		p.t.Fatalf("registration status %d: %s", resp.StatusCode, body)
	}
	p.stream = resp.Body
	p.reader = bufio.NewReader(resp.Body)
	p.rendezvous = rendezvous
}

// nextEvent reads the next event's name and data.
func (p *protoPeer) nextEvent() (name, data string) {
	p.t.Helper()
	for {
		line, err := p.reader.ReadString('\n')
		if err != nil {
			p.t.Fatalf("read an event: %v", err)
		}
		line = strings.TrimRight(line, "\r\n")
		switch {
		case line == "":
			if name != "" {
				return name, data
			}
		case strings.HasPrefix(line, "event:"):
			name = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "data:"):
			data = strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		}
	}
}

// accept answers a dial and returns the target's token.
func (p *protoPeer) accept(dialID string) relayproto.AcceptResponse {
	p.t.Helper()
	resp, body := p.do(http.MethodPost, "/v2/dials/"+dialID+"/accept", nil, "")
	if resp.StatusCode != http.StatusOK {
		p.t.Fatalf("accept status %d: %s", resp.StatusCode, body)
	}
	var answer relayproto.AcceptResponse
	if err := json.Unmarshal(body, &answer); err != nil {
		p.t.Fatalf("decode the accept answer: %v", err)
	}
	return answer
}

// connect opens a data connection with token and returns the WebSocket.
func (p *protoPeer) connect(token string) (*relayws.Conn, error) {
	raw, err := net.Dial("tcp", p.addr)
	if err != nil {
		return nil, err
	}
	tlsConfig := &tls.Config{ServerName: hostOf(p.addr), NextProtos: []string{"http/1.1"}}
	if pool := p.relay.RootCAs(); pool != nil {
		tlsConfig.RootCAs = pool
	} else {
		tlsConfig.InsecureSkipVerify = true
	}
	conn := tls.Client(raw, tlsConfig)
	if err := conn.Handshake(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	header := http.Header{}
	header.Set("Authorization", "Bearer "+token)
	ws, resp, err := relayws.Client(context.Background(), conn, relayws.ClientRequest{
		URL:                    &url.URL{Scheme: "wss", Host: p.addr, Path: relayproto.PathConnect},
		Subprotocol:            relayproto.Subprotocol,
		Header:                 header,
		MaxResponseHeaderBytes: 16 << 10,
	})
	if err != nil {
		_ = conn.Close()
		if resp != nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
			_ = resp.Body.Close()
			return nil, &connectError{status: resp.StatusCode, body: body}
		}
		return nil, err
	}
	return ws, nil
}

// connectError carries a non-101 data-connection answer.
type connectError struct {
	status int
	body   []byte
}

func (e *connectError) Error() string { return "data connection refused: " + string(e.body) }

// code returns the relay error code of a refused data connection, or "".
func (e *connectError) code() string {
	var body relayproto.ErrorBody
	if err := json.Unmarshal(e.body, &body); err != nil {
		return ""
	}
	return string(body.Error.Code)
}

// hostOf returns the host of a host:port.
func hostOf(hostport string) string {
	host, _, err := net.SplitHostPort(hostport)
	if err != nil {
		return hostport
	}
	return host
}

// splice registers target, dials it from dialer, accepts on the target and
// returns the two spliced data connections plus the dial answer.
func splice(t *testing.T, dialer, target *protoPeer) (*relayws.Conn, *relayws.Conn, relayproto.DialResponse) {
	t.Helper()
	ch := dialer.dialAsync(target.rendezvous)
	name, data, ok := target.eventWithin(5 * time.Second)
	if !ok || name != relayproto.EventDial {
		t.Fatalf("target event = %q, want dial", name)
	}
	var ev relayproto.Dial
	if err := json.Unmarshal([]byte(data), &ev); err != nil {
		t.Fatalf("decode the dial event: %v", err)
	}
	accepted := target.accept(ev.DialID)
	var outcome dialOutcome
	select {
	case outcome = <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("the dial answer did not arrive after the accept")
	}
	if outcome.err != nil || outcome.status != http.StatusOK {
		t.Fatalf("dial answer status %d, err %v", outcome.status, outcome.err)
	}
	answer := outcome.answer

	type result struct {
		ws  *relayws.Conn
		err error
	}
	dialerCh := make(chan result, 1)
	targetCh := make(chan result, 1)
	go func() {
		ws, err := dialer.connect(answer.Token)
		dialerCh <- result{ws, err}
	}()
	go func() {
		ws, err := target.connect(accepted.Token)
		targetCh <- result{ws, err}
	}()
	dialerWS := <-dialerCh
	targetWS := <-targetCh
	if dialerWS.err != nil {
		t.Fatalf("dialer data connection: %v", dialerWS.err)
	}
	if targetWS.err != nil {
		t.Fatalf("target data connection: %v", targetWS.err)
	}
	t.Cleanup(func() {
		_ = dialerWS.ws.Close()
		_ = targetWS.ws.Close()
	})
	return dialerWS.ws, targetWS.ws, answer
}

// dialOutcome is one asynchronous dial answer.
type dialOutcome struct {
	answer relayproto.DialResponse
	status int
	body   []byte
	err    error
}

// dialAsync sends a dial request and returns its outcome on a channel, so a
// test can observe that a held answer does not arrive.
func (p *protoPeer) dialAsync(rendezvous string) <-chan dialOutcome {
	raw, _ := json.Marshal(relayproto.DialRequest{RendezvousID: rendezvous, Purpose: relayproto.PurposeLink})
	ch := make(chan dialOutcome, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPost, "https://"+p.addr+relayproto.PathDials, bytes.NewReader(raw))
		if err != nil {
			ch <- dialOutcome{err: err}
			return
		}
		req.Header.Set("Authorization", "Bearer "+p.key)
		req.Header.Set("Content-Type", "application/json")
		resp, err := p.client.Do(req)
		if err != nil {
			ch <- dialOutcome{err: err}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(resp.Body)
		var answer relayproto.DialResponse
		_ = json.Unmarshal(body, &answer)
		ch <- dialOutcome{answer: answer, status: resp.StatusCode, body: body}
	}()
	return ch
}

// nextEventQuiet reads the next event without failing the test, for a goroutine.
func (p *protoPeer) nextEventQuiet() (name, data string, err error) {
	for {
		line, err := p.reader.ReadString('\n')
		if err != nil {
			return "", "", err
		}
		line = strings.TrimRight(line, "\r\n")
		switch {
		case line == "":
			if name != "" {
				return name, data, nil
			}
		case strings.HasPrefix(line, "event:"):
			name = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "data:"):
			data = strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		}
	}
}

// eventWithin waits up to d for the next event and reports whether one came.
func (p *protoPeer) eventWithin(d time.Duration) (name, data string, ok bool) {
	type event struct {
		name, data string
		err        error
	}
	ch := make(chan event, 1)
	go func() {
		n, dd, err := p.nextEventQuiet()
		ch <- event{n, dd, err}
	}()
	select {
	case e := <-ch:
		if e.err != nil {
			return "", "", false
		}
		return e.name, e.data, true
	case <-time.After(d):
		return "", "", false
	}
}

// dialHoldTimeout is how long a test waits to conclude that a dial answer is
// held.
const dialHoldTimeout = 300 * time.Millisecond

// TestSpliceCarriesBytesBothWays checks that the relay joins two data
// connections and carries payload in both directions.
func TestSpliceCarriesBytesBothWays(t *testing.T) {
	t.Parallel()
	r := New(t, Options{})
	dialer := newProtoPeer(t, r, protoKey("d"))
	target := newProtoPeer(t, r, protoKey("t"))
	target.register()
	dialerConn, targetConn, _ := splice(t, dialer, target)

	buf := make([]byte, 128)
	toTarget := []byte("dialer to target")
	if err := dialerConn.WriteBinary(toTarget); err != nil {
		t.Fatalf("dialer write: %v", err)
	}
	frame, err := targetConn.NextFrame(buf)
	if err != nil {
		t.Fatalf("target read: %v", err)
	}
	if frame.Kind != relayws.FrameBinary || string(buf[:frame.N]) != string(toTarget) {
		t.Fatalf("target read %q, want %q", buf[:frame.N], toTarget)
	}

	toDialer := []byte("target to dialer")
	if err := targetConn.WriteBinary(toDialer); err != nil {
		t.Fatalf("target write: %v", err)
	}
	frame, err = dialerConn.NextFrame(buf)
	if err != nil {
		t.Fatalf("dialer read: %v", err)
	}
	if frame.Kind != relayws.FrameBinary || string(buf[:frame.N]) != string(toDialer) {
		t.Fatalf("dialer read %q, want %q", buf[:frame.N], toDialer)
	}
}
