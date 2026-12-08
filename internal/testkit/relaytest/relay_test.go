package relaytest

import (
	"bufio"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// TestNew checks that New returns a relay whose Close is idempotent.
func TestNew(t *testing.T) {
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

// TestSelfSigned checks that a self-signed relay serves a leaf signed by its own
// key and exposes no root pool.
func TestSelfSigned(t *testing.T) {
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
