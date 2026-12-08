package relayserver

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// regFixture is one Broker identity a test registers.
type regFixture struct {
	priv   ed25519.PrivateKey
	pub    ed25519.PublicKey
	pubB64 string
	rid    string
}

func newRegFixture(t *testing.T, address string, seed byte) regFixture {
	t.Helper()
	priv := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{seed}, ed25519.SeedSize))
	pub := priv.Public().(ed25519.PublicKey)
	rid, err := relayaddr.ID(address, relayproto.Fingerprint(pub))
	if err != nil {
		t.Fatalf("derive rendezvous id: %v", err)
	}
	return regFixture{priv: priv, pub: pub, pubB64: base64.RawURLEncoding.EncodeToString(pub), rid: rid}
}

// registrationBody builds the JSON body of a registration.
func (f regFixture) registrationBody(t *testing.T, address, nonce, rid string) []byte {
	t.Helper()
	nonceBytes, ok := decodeNonce(nonce)
	if !ok {
		t.Fatalf("nonce %q is not decodable", nonce)
	}
	statement := relayproto.RegistrationStatement(nonceBytes, address, rid)
	signature := ed25519.Sign(f.priv, statement)
	body, err := json.Marshal(relayproto.RegistrationRequest{
		PublicKey:    f.pubB64,
		Address:      address,
		RendezvousID: rid,
		Nonce:        nonce,
		Signature:    base64.RawURLEncoding.EncodeToString(signature),
	})
	if err != nil {
		t.Fatalf("marshal registration: %v", err)
	}
	return body
}

// obtainNonce asks the relay for a nonce through the handler.
func obtainNonce(t *testing.T, h http.Handler, key string) string {
	t.Helper()
	rec := doRequest(h, http.MethodPost, relayproto.PathNonces, key, "", nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("nonce status = %d: %s", rec.Code, rec.Body.String())
	}
	resp, err := relayproto.DecodeNonce(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("decode nonce: %v", err)
	}
	return resp.Nonce
}

// postRegistration posts a registration body through the handler.
func postRegistration(h http.Handler, key string, body []byte) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, relayproto.PathRegistrations, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Authorization", "Bearer "+key)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestRegistrationChecks(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	h := srv.Handler()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 1)

	// Check 2: a rendezvous id of the wrong form.
	rec := postRegistration(h, routingKey, mustJSON(t, relayproto.RegistrationRequest{RendezvousID: "short"}))
	if body := decodeError(t, rec); rec.Code != 400 || body.Error.Code != relayproto.CodeBadRendezvousID {
		t.Fatalf("bad id: status %d code %q", rec.Code, body.Error.Code)
	}

	// Check 4: the registration names another address. The attempt counts first.
	nonce := obtainNonce(t, h, routingKey)
	rec = postRegistration(h, routingKey, f.registrationBody(t, "other.example:443", nonce, f.rid))
	if body := decodeError(t, rec); rec.Code != 409 || body.Error.Code != relayproto.CodeAddressMismatch {
		t.Fatalf("address: status %d code %q", rec.Code, body.Error.Code)
	} else if body.Error.CanonicalAddress != cfg.Address {
		t.Fatalf("canonical_address = %q", body.Error.CanonicalAddress)
	}

	// Check 5: an unknown nonce.
	rec = postRegistration(h, routingKey, mustJSON(t, relayproto.RegistrationRequest{
		PublicKey:    f.pubB64,
		Address:      cfg.Address,
		RendezvousID: f.rid,
		Nonce:        strings.Repeat("A", 43),
		Signature:    strings.Repeat("A", 86),
	}))
	if body := decodeError(t, rec); rec.Code != 400 || body.Error.Code != relayproto.CodeNonceInvalid {
		t.Fatalf("nonce: status %d code %q", rec.Code, body.Error.Code)
	}

	// Check 6: a public key of the wrong length.
	nonce = obtainNonce(t, h, routingKey)
	rec = postRegistration(h, routingKey, mustJSON(t, relayproto.RegistrationRequest{
		PublicKey:    "AAAA",
		Address:      cfg.Address,
		RendezvousID: f.rid,
		Nonce:        nonce,
		Signature:    strings.Repeat("A", 86),
	}))
	if body := decodeError(t, rec); rec.Code != 400 || body.Error.Code != relayproto.CodeBadRegistration || body.Error.Detail != relayproto.DetailPublicKey {
		t.Fatalf("public key: status %d code %q detail %q", rec.Code, body.Error.Code, body.Error.Detail)
	}

	// Check 6: the id is not derived from the key.
	nonce = obtainNonce(t, h, routingKey)
	otherID := strings.Repeat("a", relayaddr.IDLength)
	rec = postRegistration(h, routingKey, f.registrationBody(t, cfg.Address, nonce, otherID))
	if body := decodeError(t, rec); body.Error.Detail != relayproto.DetailRendezvousID {
		t.Fatalf("rendezvous id: code %q detail %q", body.Error.Code, body.Error.Detail)
	}

	// Check 6: the signature does not verify.
	nonce = obtainNonce(t, h, routingKey)
	badSig := f.registrationBody(t, cfg.Address, nonce, f.rid)
	var decoded map[string]any
	_ = json.Unmarshal(badSig, &decoded)
	decoded["signature"] = base64.RawURLEncoding.EncodeToString(make([]byte, 64))
	badSig, _ = json.Marshal(decoded)
	rec = postRegistration(h, routingKey, badSig)
	if body := decodeError(t, rec); body.Error.Detail != relayproto.DetailSignature {
		t.Fatalf("signature: code %q detail %q", body.Error.Code, body.Error.Detail)
	}
}

func TestRegistrationAttempts(t *testing.T) {
	srv, _, clock, _, _ := newRoutingServer(t)
	srv.ledger.setLimits(fixedLimits{limits: Limits{AttemptsPerMinute: 1}})
	h := srv.Handler()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 2)
	nonce := obtainNonce(t, h, routingKey)
	// The attempt passes, then the address check fails.
	rec := postRegistration(h, routingKey, f.registrationBody(t, "other.example:443", nonce, f.rid))
	if rec.Code != 409 {
		t.Fatalf("first attempt status = %d", rec.Code)
	}
	// The next request is refused at the attempt check.
	rec = postRegistration(h, routingKey, f.registrationBody(t, "other.example:443", nonce, f.rid))
	body := decodeError(t, rec)
	if rec.Code != 429 || body.Error.Code != relayproto.CodeUserLimit || body.Error.Limit != relayproto.LimitAttemptsPerMinute {
		t.Fatalf("attempt refusal: status %d code %q limit %q", rec.Code, body.Error.Code, body.Error.Limit)
	}
	if body.Error.RetryAfterMS == nil {
		t.Fatal("the attempt refusal carries no retry_after_ms")
	}
	clock.Advance(time.Minute + time.Second)
	rec = postRegistration(h, routingKey, f.registrationBody(t, "other.example:443", nonce, f.rid))
	if rec.Code != 409 {
		t.Fatalf("after the window the attempt status = %d", rec.Code)
	}
}

func TestNonceUsedUpAfterFailedKeyCheck(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	h := srv.Handler()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 3)
	nonce := obtainNonce(t, h, routingKey)
	body := f.registrationBody(t, cfg.Address, nonce, f.rid)
	var decoded map[string]any
	_ = json.Unmarshal(body, &decoded)
	decoded["signature"] = base64.RawURLEncoding.EncodeToString(make([]byte, 64))
	badSig, _ := json.Marshal(decoded)
	if rec := postRegistration(h, routingKey, badSig); rec.Code != 400 {
		t.Fatalf("first request status = %d", rec.Code)
	}
	// The nonce was used up by the key check.
	rec := postRegistration(h, routingKey, badSig)
	if got := decodeError(t, rec); got.Error.Code != relayproto.CodeNonceInvalid {
		t.Fatalf("second request code = %q, want nonce_invalid", got.Error.Code)
	}
}

func TestRegistrationsLimit(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	srv.ledger.setLimits(fixedLimits{limits: Limits{Registrations: 1}})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	first := newRegFixture(t, cfg.Address, 4)
	second := newRegFixture(t, cfg.Address, 5)

	body := first.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), first.rid)
	resp, reader := openRegistration(t, ts, routingKey, body)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	body = second.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), second.rid)
	rec := postRegistration(srv.Handler(), routingKey, body)
	got := decodeError(t, rec)
	if rec.Code != 429 || got.Error.Limit != relayproto.LimitRegistrations {
		t.Fatalf("second registration: status %d limit %q", rec.Code, got.Error.Limit)
	}
}

// TestRegistrationServesImmediateDial checks that a dial sent right after the
// registered event is read finds the registration and is notified on the
// stream, so the registration is installed and its timers armed before the
// event is written.
func TestRegistrationServesImmediateDial(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 14)
	body := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	resp, reader := openRegistration(t, ts, routingKey, body)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialPerforming(ctx, ts, routingKey, f.rid)
	data := readSSEEvent(t, reader, relayproto.EventDial)
	cancel()
	event, err := relayproto.DecodeEvent(relayproto.EventDial, data)
	if err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	if event.(relayproto.Dial).DialID == "" {
		t.Fatal("the dial event carries no dial id")
	}
	<-dialCh
}

// postRegistrationStatus posts a registration over a served listener and
// returns its status and, for a refusal, its error body. An accepted
// registration is closed at once and reported as a zero body.
func postRegistrationStatus(t *testing.T, ts *httptest.Server, key string, body []byte) (int, relayproto.ErrorBody) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, ts.URL+relayproto.PathRegistrations, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	if resp.StatusCode == http.StatusOK {
		_ = resp.Body.Close()
		return resp.StatusCode, relayproto.ErrorBody{}
	}
	data, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	decoded, err := relayproto.DecodeErrorBody(data)
	if err != nil {
		t.Fatalf("decode error body %q: %v", data, err)
	}
	return resp.StatusCode, decoded
}

// TestRegistrationRejectsInvalidPublicKeyPoints checks that a public key of the
// right length that is a small-order point or not canonically encoded is refused
// at the public-key check, before the rendezvous id is compared.
func TestRegistrationRejectsInvalidPublicKeyPoints(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	h := srv.Handler()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 70)
	keys := []string{
		"0100000000000000000000000000000000000000000000000000000000000000",
		"ed" + strings.Repeat("ff", 30) + "7f",
	}
	for i, text := range keys {
		raw, err := hex.DecodeString(text)
		if err != nil {
			t.Fatalf("decode key %d: %v", i, err)
		}
		nonce := obtainNonce(t, h, routingKey)
		body := mustJSON(t, relayproto.RegistrationRequest{
			PublicKey:    base64.RawURLEncoding.EncodeToString(raw),
			Address:      cfg.Address,
			RendezvousID: f.rid,
			Nonce:        nonce,
			Signature:    strings.Repeat("A", 86),
		})
		rec := postRegistration(h, routingKey, body)
		got := decodeError(t, rec)
		if rec.Code != http.StatusBadRequest || got.Error.Code != relayproto.CodeBadRegistration || got.Error.Detail != relayproto.DetailPublicKey {
			t.Fatalf("key %d: status %d code %q detail %q, want 400 bad_registration public_key", i, rec.Code, got.Error.Code, got.Error.Detail)
		}
	}
}

// TestRegistrationKeepsNonceAcrossAnAddressRefusal checks that a registration
// refused before the nonce check leaves the nonce unused, so the same nonce
// still registers with the right address.
func TestRegistrationKeepsNonceAcrossAnAddressRefusal(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 71)
	nonce := obtainNonce(t, srv.Handler(), routingKey)

	rec := postRegistration(srv.Handler(), routingKey, f.registrationBody(t, "other.example:443", nonce, f.rid))
	if got := decodeError(t, rec); rec.Code != http.StatusConflict || got.Error.Code != relayproto.CodeAddressMismatch {
		t.Fatalf("wrong-address registration: status %d code %q", rec.Code, got.Error.Code)
	}
	status, body := postRegistrationStatus(t, ts, routingKey, f.registrationBody(t, cfg.Address, nonce, f.rid))
	if status != http.StatusOK {
		t.Fatalf("the refused attempt consumed the nonce: status %d code %q", status, body.Error.Code)
	}
}

// TestRegistrationRefusesExpiredAndForeignNonces checks that a nonce that has
// expired, or that was issued to another relay user, is refused nonce_invalid.
func TestRegistrationRefusesExpiredAndForeignNonces(t *testing.T) {
	srv, users, clock, _, _ := newRoutingServer(t)
	users.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	h := srv.Handler()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 72)

	nonce := obtainNonce(t, h, routingKey)
	clock.Advance(nonceLifetime + time.Second)
	status, body := postRegistrationStatus(t, ts, routingKey, f.registrationBody(t, cfg.Address, nonce, f.rid))
	if status != http.StatusBadRequest || body.Error.Code != relayproto.CodeNonceInvalid {
		t.Fatalf("expired nonce: status %d code %q, want 400 nonce_invalid", status, body.Error.Code)
	}

	nonce = obtainNonce(t, h, bobKey)
	status, body = postRegistrationStatus(t, ts, routingKey, f.registrationBody(t, cfg.Address, nonce, f.rid))
	if status != http.StatusBadRequest || body.Error.Code != relayproto.CodeNonceInvalid {
		t.Fatalf("foreign nonce: status %d code %q, want 400 nonce_invalid", status, body.Error.Code)
	}
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	body, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return body
}

// openRegistration opens a registration stream against a real server.
func openRegistration(t *testing.T, ts *httptest.Server, key string, body []byte) (*http.Response, *bufio.Reader) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, ts.URL+relayproto.PathRegistrations, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("registration status = %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type = %q", ct)
	}
	return resp, bufio.NewReader(resp.Body)
}

// readSSEEvent reads one event from a stream, failing the test when it does not
// arrive within sseReadTimeout.
func readSSEEvent(t *testing.T, reader *bufio.Reader, want string) []byte {
	t.Helper()
	type read struct {
		data []byte
		err  error
	}
	done := make(chan read, 1)
	go func() {
		name := ""
		var data []byte
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				done <- read{err: err}
				return
			}
			line = strings.TrimRight(line, "\r\n")
			switch {
			case strings.HasPrefix(line, "event: "):
				name = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				data = []byte(strings.TrimPrefix(line, "data: "))
			case line == "":
				if name == want {
					done <- read{data: data}
					return
				}
				name = ""
				data = nil
			}
		}
	}()
	select {
	case got := <-done:
		if got.err != nil {
			t.Fatalf("reading %s: %v", want, got.err)
		}
		return got.data
	case <-time.After(sseReadTimeout):
		t.Fatalf("no %s event within %v", want, sseReadTimeout)
		return nil
	}
}

// sseReadTimeout bounds one SSE event read, so a missing event fails the test
// instead of blocking the package.
const sseReadTimeout = 5 * time.Second
