package relaytest

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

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
	raw, _ := json.Marshal(relayproto.DialRequest{RendezvousID: rendezvous})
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
