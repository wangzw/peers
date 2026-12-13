package node

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

var (
	faultyKeyA = relayproto.APIKeyPrefix + strings.Repeat("a", 52)
	faultyKeyB = relayproto.APIKeyPrefix + strings.Repeat("b", 52)
	faultyKeyC = relayproto.APIKeyPrefix + strings.Repeat("c", 52)

	faultyID      = strings.Repeat("a", relayaddr.IDLength)
	faultyIDAlias = strings.Repeat("b", relayaddr.IDLength)
	faultyIDOther = strings.Repeat("c", relayaddr.IDLength)
)

// faultyRelayTest drives a started faulty relay over one transport.
type faultyRelayTest struct {
	t         *testing.T
	relay     *FaultyRelay
	addr      string
	base      string
	client    *http.Client
	tlsConfig *tls.Config
}

func startFaultyRelayWith(t *testing.T, spec FaultyRelaySpec) *FaultyRelay {
	t.Helper()
	if spec.Listen == "" {
		spec.Listen = "127.0.0.1:0"
	}
	relay, err := StartFaultyRelay(spec)
	if err != nil {
		t.Fatalf("node: StartFaultyRelay: %v", err)
	}
	t.Cleanup(func() { _ = relay.Close() })
	return relay
}

func newFaultyRelayTest(t *testing.T, relay *FaultyRelay, tlsConfig *tls.Config) *faultyRelayTest {
	t.Helper()
	ft := &faultyRelayTest{t: t, relay: relay, addr: relay.Addr(), tlsConfig: tlsConfig}
	scheme := "http"
	if tlsConfig != nil {
		scheme = "https"
	}
	ft.base = scheme + "://" + relay.Addr()
	transport := &http.Transport{TLSClientConfig: tlsConfig}
	ft.client = &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	t.Cleanup(transport.CloseIdleConnections)
	return ft
}

func startFaultyRelayCA(t *testing.T) *faultyRelayTest {
	t.Helper()
	ca, err := NewTestCA()
	if err != nil {
		t.Fatalf("node: NewTestCA: %v", err)
	}
	leaf, err := ca.Issue(LeafOptions{Hosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatalf("node: Issue: %v", err)
	}
	cert, err := tls.X509KeyPair(leaf.CertPEM, leaf.KeyPEM)
	if err != nil {
		t.Fatalf("node: parsing the relay certificate: %v", err)
	}
	relay := startFaultyRelayWith(t, FaultyRelaySpec{Listen: "127.0.0.1:0", Cert: cert, LogPath: filepath.Join(t.TempDir(), "faultyrelay.log")})
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca.CertPEM()) {
		t.Fatal("node: appending the test authority")
	}
	return newFaultyRelayTest(t, relay, &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    pool,
		ServerName: "127.0.0.1",
		NextProtos: []string{"http/1.1"},
	})
}

func startFaultyRelayPlain(t *testing.T) *faultyRelayTest {
	t.Helper()
	return newFaultyRelayTest(t, startFaultyRelayWith(t, FaultyRelaySpec{Listen: "127.0.0.1:0"}), nil)
}

func (ft *faultyRelayTest) request(method, path, key string, body any) (*http.Response, []byte, error) {
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, nil, err
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, ft.base+path, reader)
	if err != nil {
		return nil, nil, err
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := ft.client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	return resp, data, err
}

func (ft *faultyRelayTest) must(method, path, key string, body any) (*http.Response, []byte) {
	ft.t.Helper()
	resp, data, err := ft.request(method, path, key, body)
	if err != nil {
		ft.t.Fatalf("node: %s %s: %v", method, path, err)
	}
	return resp, data
}

type faultyEvent struct {
	Name string
	Data json.RawMessage
}

// faultyStream is one registration stream and the events it carried.
type faultyStream struct {
	resp   *http.Response
	events chan faultyEvent
	done   chan struct{}
	once   sync.Once
}

func (ft *faultyRelayTest) register(key, id string) *faultyStream {
	ft.t.Helper()
	body, err := json.Marshal(relayproto.RegistrationRequest{RendezvousID: id})
	if err != nil {
		ft.t.Fatalf("node: encoding the registration: %v", err)
	}
	req, err := http.NewRequest("POST", ft.base+relayproto.PathRegistrations, bytes.NewReader(body))
	if err != nil {
		ft.t.Fatalf("node: building the registration: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Content-Type", "application/json")
	resp, err := ft.client.Do(req)
	if err != nil {
		ft.t.Fatalf("node: registering %q: %v", id, err)
	}
	if resp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		ft.t.Fatalf("node: registration answered %d %s", resp.StatusCode, data)
	}
	s := &faultyStream{resp: resp, events: make(chan faultyEvent, 64), done: make(chan struct{})}
	go s.read()
	ft.t.Cleanup(s.close)
	return s
}

func (s *faultyStream) read() {
	defer close(s.events)
	scanner := bufio.NewScanner(s.resp.Body)
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	var name string
	var data []byte
	for scanner.Scan() {
		line := strings.TrimSuffix(scanner.Text(), "\r")
		if line == "" {
			if name != "" {
				select {
				case s.events <- faultyEvent{Name: name, Data: append([]byte(nil), data...)}:
				case <-s.done:
					return
				}
			}
			name = ""
			data = nil
			continue
		}
		if value, ok := strings.CutPrefix(line, "event:"); ok {
			name = strings.TrimSpace(value)
			continue
		}
		if value, ok := strings.CutPrefix(line, "data:"); ok {
			data = append(data, strings.TrimSpace(value)...)
		}
	}
}

func (s *faultyStream) next(t *testing.T, timeout time.Duration) faultyEvent {
	t.Helper()
	select {
	case ev, ok := <-s.events:
		if !ok {
			t.Fatal("node: the registration stream ended")
		}
		return ev
	case <-time.After(timeout):
		t.Fatal("node: timed out waiting for a registration event")
	}
	return faultyEvent{}
}

func (s *faultyStream) close() {
	s.once.Do(func() {
		close(s.done)
		_ = s.resp.Body.Close()
	})
}

func decodeFaultyEvent(t *testing.T, ev faultyEvent, want string) relayproto.Event {
	t.Helper()
	if ev.Name != want {
		t.Fatalf("node: event %q, want %q", ev.Name, want)
	}
	decoded, err := relayproto.DecodeEvent(ev.Name, ev.Data)
	if err != nil {
		t.Fatalf("node: decoding the %s event: %v", ev.Name, err)
	}
	return decoded
}

func decodeJSONMap(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("node: decoding %s: %v", data, err)
	}
	return out
}

// faultyDialResult is the answer to one blocking POST /v2/dials.
type faultyDialResult struct {
	resp *http.Response
	body []byte
	err  error
}

func (ft *faultyRelayTest) startDial(key, id string) <-chan faultyDialResult {
	ch := make(chan faultyDialResult, 1)
	go func() {
		resp, body, err := ft.request("POST", relayproto.PathDials, key, relayproto.DialRequest{RendezvousID: id, Purpose: relayproto.PurposeLink})
		ch <- faultyDialResult{resp: resp, body: body, err: err}
	}()
	return ch
}

func waitDialResult(t *testing.T, ch <-chan faultyDialResult) faultyDialResult {
	t.Helper()
	select {
	case result := <-ch:
		if result.err != nil {
			t.Fatalf("node: the dial request failed: %v", result.err)
		}
		return result
	case <-time.After(20 * time.Second):
		t.Fatal("node: timed out waiting for the dial answer")
	}
	return faultyDialResult{}
}

func (ft *faultyRelayTest) accept(key, dialID string) relayproto.AcceptResponse {
	ft.t.Helper()
	resp, body := ft.must("POST", relayproto.PathDials+"/"+dialID+"/accept", key, nil)
	if resp.StatusCode != http.StatusOK {
		ft.t.Fatalf("node: accept answered %d %s", resp.StatusCode, body)
	}
	out, err := relayproto.DecodeAcceptResponse(body)
	if err != nil {
		ft.t.Fatalf("node: decoding the accept answer: %v", err)
	}
	return out
}

type dataConnResult struct {
	conn *relayws.Conn
	resp *http.Response
	err  error
}

func (ft *faultyRelayTest) dialData(token string, timeout time.Duration) (*relayws.Conn, *http.Response, error) {
	dialer := net.Dialer{Timeout: timeout}
	raw, err := dialer.Dial("tcp", ft.addr)
	if err != nil {
		return nil, nil, err
	}
	if ft.tlsConfig != nil {
		cfg := ft.tlsConfig.Clone()
		cfg.InsecureSkipVerify = true // The fault under test is the relay's, not its certificate.
		conn := tls.Client(raw, cfg)
		if err := conn.Handshake(); err != nil {
			_ = raw.Close()
			return nil, nil, err
		}
		raw = conn
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	u := &url.URL{Scheme: "wss", Host: ft.addr, Path: relayproto.PathConnect}
	ws, resp, err := relayws.Client(ctx, raw, relayws.ClientRequest{
		URL:         u,
		Subprotocol: relayproto.Subprotocol,
		Header:      http.Header{"Authorization": {"Bearer " + token}},
	})
	if err != nil {
		_ = raw.Close()
		return nil, resp, err
	}
	return ws, resp, nil
}

func (ft *faultyRelayTest) connectPair(dialToken, targetToken string) (*relayws.Conn, *relayws.Conn) {
	ft.t.Helper()
	dialCh := make(chan dataConnResult, 1)
	targetCh := make(chan dataConnResult, 1)
	go func() {
		conn, resp, err := ft.dialData(dialToken, 20*time.Second)
		dialCh <- dataConnResult{conn, resp, err}
	}()
	go func() {
		conn, resp, err := ft.dialData(targetToken, 20*time.Second)
		targetCh <- dataConnResult{conn, resp, err}
	}()
	dialer := <-dialCh
	target := <-targetCh
	if dialer.err != nil {
		ft.t.Fatalf("node: the dialer data connection: %v", dialer.err)
	}
	if target.err != nil {
		ft.t.Fatalf("node: the target data connection: %v", target.err)
	}
	ft.t.Cleanup(func() {
		_ = dialer.conn.Close()
		_ = target.conn.Close()
	})
	return dialer.conn, target.conn
}

// faultyExchange is one dial taken as far as the two tokens.
type faultyExchange struct {
	target     *faultyStream
	dialEvent  relayproto.Dial
	dialRaw    faultyEvent
	dialAnswer relayproto.DialResponse
	accept     relayproto.AcceptResponse
}

func (ft *faultyRelayTest) exchange(dialKey, targetKey, id string, setup func()) *faultyExchange {
	ft.t.Helper()
	target := ft.register(targetKey, id)
	decodeFaultyEvent(ft.t, target.next(ft.t, 5*time.Second), relayproto.EventRegistered)
	if setup != nil {
		setup()
	}
	ch := ft.startDial(dialKey, id)
	ev := target.next(ft.t, 5*time.Second)
	decoded := decodeFaultyEvent(ft.t, ev, relayproto.EventDial)
	dialEvent, ok := decoded.(relayproto.Dial)
	if !ok {
		ft.t.Fatalf("node: dial event decoded as %T", decoded)
	}
	accept := ft.accept(targetKey, dialEvent.DialID)
	result := waitDialResult(ft.t, ch)
	if result.resp.StatusCode != http.StatusOK {
		ft.t.Fatalf("node: the dial answered %d %s", result.resp.StatusCode, result.body)
	}
	answer, err := relayproto.DecodeDialResponse(result.body)
	if err != nil {
		ft.t.Fatalf("node: decoding the dial answer: %v", err)
	}
	return &faultyExchange{target: target, dialEvent: dialEvent, dialRaw: ev, dialAnswer: answer, accept: accept}
}

type faultyJoin struct {
	*faultyExchange
	dialConn, targetConn *relayws.Conn
}

func (ft *faultyRelayTest) join(dialKey, targetKey, id string, setup func()) *faultyJoin {
	ft.t.Helper()
	ex := ft.exchange(dialKey, targetKey, id, setup)
	dialConn, targetConn := ft.connectPair(ex.dialAnswer.Token, ex.accept.Token)
	return &faultyJoin{faultyExchange: ex, dialConn: dialConn, targetConn: targetConn}
}

func readDataFrame(t *testing.T, conn *relayws.Conn) (relayws.Frame, []byte) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, relayws.MaxMessage)
	frame, err := conn.NextFrame(buf)
	if err != nil {
		t.Fatalf("node: reading a data frame: %v", err)
	}
	return frame, append([]byte(nil), buf[:frame.N]...)
}

func expectDataClosed(t *testing.T, conn *relayws.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, relayws.MaxMessage)
	frame, err := conn.NextFrame(buf)
	if err == nil {
		t.Fatalf("node: read a %v frame, want the connection closed", frame.Kind)
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		t.Fatalf("node: the read timed out, want the connection closed")
	}
}

func waitFaultyLegs(t *testing.T, relay *FaultyRelay, ok func([]FaultyRelayLeg) bool) []FaultyRelayLeg {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		legs := relay.Legs()
		if ok(legs) {
			return legs
		}
		if time.Now().After(deadline) {
			t.Fatalf("node: faulty relay legs = %+v, want a matching set", legs)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func endpointsEqual(a, b []relayproto.Endpoint) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func defaultEndpoints(addr string) []relayproto.Endpoint {
	return []relayproto.Endpoint{{Protocol: relayproto.ProtocolWebSocket, URL: "wss://" + addr + relayproto.PathConnect}}
}

// TestFaultyRelaySpecAddress checks the address checks of the spec and the
// address the relay states.
func TestFaultyRelaySpecAddress(t *testing.T) {
	t.Run("bound address", func(t *testing.T) {
		ft := startFaultyRelayPlain(t)
		_, body := ft.must("GET", relayproto.PathMe, faultyKeyA, nil)
		me, err := relayproto.DecodeMe(body)
		if err != nil {
			t.Fatalf("node: GET /v2/me: %v", err)
		}
		if me.Address != ft.relay.Addr() {
			t.Fatalf("node: address = %q, want %q", me.Address, ft.relay.Addr())
		}
	})
	t.Run("stated address", func(t *testing.T) {
		relay := startFaultyRelayWith(t, FaultyRelaySpec{Listen: "127.0.0.1:0", Address: "relay.example.net:443"})
		ft := newFaultyRelayTest(t, relay, nil)
		_, body := ft.must("GET", relayproto.PathMe, faultyKeyA, nil)
		me, err := relayproto.DecodeMe(body)
		if err != nil {
			t.Fatalf("node: GET /v2/me: %v", err)
		}
		if me.Address != "relay.example.net:443" {
			t.Fatalf("node: address = %q, want the stated address", me.Address)
		}
	})
	t.Run("non-canonical address", func(t *testing.T) {
		_, err := StartFaultyRelay(FaultyRelaySpec{Listen: "127.0.0.1:0", Address: "Example.COM:443"})
		if err == nil || !strings.Contains(err.Error(), "Address") {
			t.Fatalf("node: StartFaultyRelay error = %v, want it to name Address", err)
		}
	})
	t.Run("invalid address", func(t *testing.T) {
		_, err := StartFaultyRelay(FaultyRelaySpec{Listen: "127.0.0.1:0", Address: "not-an-address"})
		if err == nil || !strings.Contains(err.Error(), "Address") {
			t.Fatalf("node: StartFaultyRelay error = %v, want it to name Address", err)
		}
	})
	t.Run("wildcard listen", func(t *testing.T) {
		relay, err := StartFaultyRelay(FaultyRelaySpec{Listen: ":0"})
		if err != nil {
			t.Fatalf("node: StartFaultyRelay with a wildcard listen address: %v", err)
		}
		t.Cleanup(func() { _ = relay.Close() })
		_, port, err := net.SplitHostPort(relay.Addr())
		if err != nil {
			t.Fatalf("node: Addr = %q: %v", relay.Addr(), err)
		}
		ft := newFaultyRelayTest(t, relay, nil)
		ft.base = "http://" + net.JoinHostPort("127.0.0.1", port)
		_, body := ft.must("GET", relayproto.PathMe, faultyKeyA, nil)
		me, err := relayproto.DecodeMe(body)
		if err != nil {
			t.Fatalf("node: GET /v2/me: %v", err)
		}
		if me.Address != relay.Addr() {
			t.Fatalf("node: address = %q, want the wildcard bound address %q stated as it is", me.Address, relay.Addr())
		}
	})
}

// TestFaultyRelayInfoAndAuth checks GET /v2/info, the key rule and GET /v2/me.
func TestFaultyRelayInfoAndAuth(t *testing.T) {
	ft := startFaultyRelayCA(t)

	resp, body := ft.must("GET", relayproto.PathInfo, "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("node: GET /v2/info answered %d", resp.StatusCode)
	}
	info, err := relayproto.DecodeInfo(body)
	if err != nil || len(info.Versions) != 1 || info.Versions[0] != relayproto.Version {
		t.Fatalf("node: GET /v2/info = %s, %v", body, err)
	}

	resp, body = ft.must("GET", relayproto.PathMe, faultyKeyA, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("node: GET /v2/me answered %d %s", resp.StatusCode, body)
	}
	me, err := relayproto.DecodeMe(body)
	if err != nil {
		t.Fatalf("node: decoding GET /v2/me: %v", err)
	}
	if me.User != "faulty" {
		t.Errorf("node: user = %q, want faulty", me.User)
	}
	if me.KeyID != "aaaaaaaa" {
		t.Errorf("node: key_id = %q, want aaaaaaaa", me.KeyID)
	}
	wantLimits := relayproto.MeLimits{Registrations: 64, RelayedConnections: 32, ControlConnections: 256, AttemptsPerMinute: 600, DialsPerTargetPerMinute: 120, Bandwidth: 1048576, QuotaPeriod: "month"}
	if me.Limits != wantLimits {
		t.Errorf("node: limits = %+v, want %+v", me.Limits, wantLimits)
	}

	for name, key := range map[string]string{"absent": "", "ill-formed": "prk_short", "not a key": "garbage"} {
		resp, body = ft.must("GET", relayproto.PathMe, key, nil)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("node: %s key answered %d, want 401", name, resp.StatusCode)
		}
		refusal, err := relayproto.DecodeErrorBody(body)
		if err != nil || refusal.Error.Code != relayproto.CodeKeyMissing {
			t.Fatalf("node: %s key answered %s, %v", name, body, err)
		}
	}

	resp, body = ft.must("POST", relayproto.PathNonces, faultyKeyA, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("node: POST /v2/nonces answered %d %s", resp.StatusCode, body)
	}
	if _, err := relayproto.DecodeNonce(body); err != nil {
		t.Fatalf("node: decoding the nonce: %v", err)
	}
}

// TestFaultyRelayRegistrationAndHeartbeat checks the registered event and the
// heartbeat that follows it.
func TestFaultyRelayRegistrationAndHeartbeat(t *testing.T) {
	ft := startFaultyRelayCA(t)
	stream := ft.register(faultyKeyA, faultyID)

	registered, ok := decodeFaultyEvent(t, stream.next(t, 5*time.Second), relayproto.EventRegistered).(relayproto.Registered)
	if !ok {
		t.Fatal("node: the registered event did not decode")
	}
	if registered.RendezvousID != faultyID || registered.Address != ft.relay.Addr() {
		t.Fatalf("node: registered = %+v, want id %q at %q", registered, faultyID, ft.relay.Addr())
	}
	if !relayproto.ValidID(registered.RegistrationID) {
		t.Fatalf("node: registration_id = %q, want a valid id", registered.RegistrationID)
	}
	if registered.HeartbeatIntervalMS != 15000 || registered.RegistrationTimeoutMS != 45000 {
		t.Fatalf("node: intervals = %d/%d, want 15000/45000", registered.HeartbeatIntervalMS, registered.RegistrationTimeoutMS)
	}
	if !ft.relay.Registered(faultyID) {
		t.Fatal("node: Registered(id) = false after a registration")
	}

	heartbeat, ok := decodeFaultyEvent(t, stream.next(t, 20*time.Second), relayproto.EventHeartbeat).(relayproto.Heartbeat)
	if !ok || heartbeat.Time.IsZero() {
		t.Fatal("node: the heartbeat event did not decode")
	}
}

// TestFaultyRelaySecondRegistrationSupersedes checks that a second
// registration of one id supersedes the first.
func TestFaultyRelaySecondRegistrationSupersedes(t *testing.T) {
	ft := startFaultyRelayCA(t)
	first := ft.register(faultyKeyA, faultyID)
	decodeFaultyEvent(t, first.next(t, 5*time.Second), relayproto.EventRegistered)

	second := ft.register(faultyKeyB, faultyID)
	decodeFaultyEvent(t, second.next(t, 5*time.Second), relayproto.EventRegistered)

	decodeFaultyEvent(t, first.next(t, 5*time.Second), relayproto.EventSuperseded)
	if !ft.relay.Registered(faultyID) {
		t.Fatal("node: Registered(id) = false after the second registration")
	}
}

// TestFaultyRelayHoldRegistrations checks that a held registration waits for
// its answer and is answered once the hold is turned off.
func TestFaultyRelayHoldRegistrations(t *testing.T) {
	ft := startFaultyRelayPlain(t)
	ft.relay.HoldRegistrations(true)

	body, err := json.Marshal(relayproto.RegistrationRequest{RendezvousID: faultyID})
	if err != nil {
		t.Fatalf("node: encoding the registration: %v", err)
	}
	req, err := http.NewRequest("POST", ft.base+relayproto.PathRegistrations, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("node: building the registration: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+faultyKeyA)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Content-Type", "application/json")

	answered := make(chan *http.Response, 1)
	failed := make(chan error, 1)
	go func() {
		resp, err := ft.client.Do(req)
		if err != nil {
			failed <- err
			return
		}
		answered <- resp
	}()

	select {
	case resp := <-answered:
		_ = resp.Body.Close()
		t.Fatal("a held registration was answered")
	case err := <-failed:
		t.Fatalf("node: the held registration: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	ft.relay.HoldRegistrations(false)
	select {
	case resp := <-answered:
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("the released registration answered %d, want 200", resp.StatusCode)
		}
	case err := <-failed:
		t.Fatalf("node: the released registration: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the released registration was not answered")
	}
}

// TestFaultyRelayDialAcceptJoin checks the dial event, the accept answer, the
// dial answer and bytes passing both ways.
func TestFaultyRelayDialAcceptJoin(t *testing.T) {
	ft := startFaultyRelayCA(t)
	join := ft.join(faultyKeyB, faultyKeyA, faultyID, nil)

	if !relayproto.ValidID(join.dialEvent.DialID) {
		t.Errorf("node: dial_id = %q, want a valid id", join.dialEvent.DialID)
	}
	if !relayproto.ValidID(join.dialEvent.DialerTag) {
		t.Errorf("node: dialer_tag = %q, want a valid id", join.dialEvent.DialerTag)
	}
	if join.dialEvent.ExpiresInMS != 10000 {
		t.Errorf("node: expires_in_ms = %d, want 10000", join.dialEvent.ExpiresInMS)
	}
	want := defaultEndpoints(ft.relay.Addr())
	if !endpointsEqual(join.dialEvent.Endpoints, want) {
		t.Errorf("node: dial endpoints = %+v, want %+v", join.dialEvent.Endpoints, want)
	}
	if join.dialAnswer.DialID != join.dialEvent.DialID {
		t.Errorf("node: answer dial_id = %q, event dial_id = %q", join.dialAnswer.DialID, join.dialEvent.DialID)
	}
	if join.dialAnswer.Address != ft.relay.Addr() {
		t.Errorf("node: answer address = %q, want %q", join.dialAnswer.Address, ft.relay.Addr())
	}
	if !endpointsEqual(join.dialAnswer.Endpoints, want) || !endpointsEqual(join.accept.Endpoints, want) {
		t.Errorf("node: answers endpoints = %+v / %+v, want %+v", join.dialAnswer.Endpoints, join.accept.Endpoints, want)
	}

	toTarget := []byte("from-dialer")
	if err := join.dialConn.WriteBinary(toTarget); err != nil {
		t.Fatalf("node: writing from the dialer: %v", err)
	}
	frame, payload := readDataFrame(t, join.targetConn)
	if frame.Kind != relayws.FrameBinary || !bytes.Equal(payload, toTarget) {
		t.Fatalf("node: target read %v %q, want the dialer's bytes", frame.Kind, payload)
	}

	toDialer := []byte("from-target")
	if err := join.targetConn.WriteBinary(toDialer); err != nil {
		t.Fatalf("node: writing from the target: %v", err)
	}
	frame, payload = readDataFrame(t, join.dialConn)
	if frame.Kind != relayws.FrameBinary || !bytes.Equal(payload, toDialer) {
		t.Fatalf("node: dialer read %v %q, want the target's bytes", frame.Kind, payload)
	}

	if err := join.dialConn.WriteClose(uint16(relayproto.CloseNormal), ""); err != nil {
		t.Fatalf("node: closing from the dialer: %v", err)
	}
	frame, _ = readDataFrame(t, join.targetConn)
	if frame.Kind != relayws.FrameClose || frame.Code != uint16(relayproto.ClosePeerClosed) {
		t.Fatalf("node: target read %v code %d, want close 4000", frame.Kind, frame.Code)
	}
}

// TestFaultyRelayDialTargetNotRegistered checks a dial of an unregistered id.
func TestFaultyRelayDialTargetNotRegistered(t *testing.T) {
	ft := startFaultyRelayCA(t)
	resp, body := ft.must("POST", relayproto.PathDials, faultyKeyB, relayproto.DialRequest{RendezvousID: faultyIDOther, Purpose: relayproto.PurposeLink})
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("node: dial answered %d %s", resp.StatusCode, body)
	}
	refusal, err := relayproto.DecodeErrorBody(body)
	if err != nil || refusal.Error.Code != relayproto.CodeTargetNotRegistered {
		t.Fatalf("node: dial answered %s, %v", body, err)
	}
}

// TestFaultyRelayDecline checks that a decline answers the dialer at once.
func TestFaultyRelayDecline(t *testing.T) {
	ft := startFaultyRelayCA(t)
	target := ft.register(faultyKeyA, faultyID)
	decodeFaultyEvent(t, target.next(t, 5*time.Second), relayproto.EventRegistered)
	ch := ft.startDial(faultyKeyB, faultyID)
	ev := target.next(t, 5*time.Second)
	dialEvent := decodeFaultyEvent(t, ev, relayproto.EventDial).(relayproto.Dial)

	resp, body := ft.must("POST", relayproto.PathDials+"/"+dialEvent.DialID+"/decline", faultyKeyA, relayproto.DeclineRequest{Reason: relayproto.DeclineBusy})
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("node: decline answered %d %s", resp.StatusCode, body)
	}
	found := false
	for _, leg := range ft.relay.Legs() {
		if leg.Kind == "decline" && leg.DeclineReason == string(relayproto.DeclineBusy) {
			found = true
		}
	}
	if !found {
		t.Fatalf("node: no decline leg records the reason busy: %+v", ft.relay.Legs())
	}
	result := waitDialResult(t, ch)
	if result.resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("node: the dial answered %d %s", result.resp.StatusCode, result.body)
	}
	refusal, err := relayproto.DecodeErrorBody(result.body)
	if err != nil || refusal.Error.Code != relayproto.CodeTargetUnavailable || refusal.Error.Cause != relayproto.CauseDeclined {
		t.Fatalf("node: the decline answer = %s, %v", result.body, err)
	}
}

// TestFaultyRelayPairTimeout checks that a lone data connection is refused
// pair_timeout after the pairing wait.
func TestFaultyRelayPairTimeout(t *testing.T) {
	ft := startFaultyRelayCA(t)
	ex := ft.exchange(faultyKeyB, faultyKeyA, faultyID, nil)
	conn, resp, err := ft.dialData(ex.dialAnswer.Token, 20*time.Second)
	if conn != nil {
		_ = conn.Close()
	}
	if err == nil {
		t.Fatal("node: a lone data connection was paired")
	}
	if resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("node: the lone data connection answered %v, want 503", resp)
	}
	body, _ := io.ReadAll(resp.Body)
	refusal, err := relayproto.DecodeErrorBody(body)
	if err != nil || refusal.Error.Code != relayproto.CodePairTimeout {
		t.Fatalf("node: the pair timeout answer = %s, %v", body, err)
	}
}

// TestFaultyRelayUsedToken checks that a token taken once is refused as used.
func TestFaultyRelayUsedToken(t *testing.T) {
	ft := startFaultyRelayCA(t)
	join := ft.join(faultyKeyB, faultyKeyA, faultyID, nil)
	conn, resp, err := ft.dialData(join.dialAnswer.Token, 5*time.Second)
	if conn != nil {
		_ = conn.Close()
	}
	if err == nil {
		t.Fatal("node: a used token opened a data connection")
	}
	if resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("node: a used token answered %v, want 401", resp)
	}
	body, _ := io.ReadAll(resp.Body)
	refusal, err := relayproto.DecodeErrorBody(body)
	if err != nil || refusal.Error.Code != relayproto.CodeTokenUsed {
		t.Fatalf("node: a used token answered %s, %v", body, err)
	}
}

// TestFaultyRelayJoinTo checks that JoinTo maps a dialed id to another
// registration and that removing the rule restores the unregistered answer.
func TestFaultyRelayJoinTo(t *testing.T) {
	ft := startFaultyRelayCA(t)
	target := ft.register(faultyKeyA, faultyID)
	decodeFaultyEvent(t, target.next(t, 5*time.Second), relayproto.EventRegistered)
	ft.relay.JoinTo(faultyIDAlias, faultyID)

	ch := ft.startDial(faultyKeyB, faultyIDAlias)
	dialEvent := decodeFaultyEvent(t, target.next(t, 5*time.Second), relayproto.EventDial).(relayproto.Dial)
	accept := ft.accept(faultyKeyA, dialEvent.DialID)
	result := waitDialResult(t, ch)
	if result.resp.StatusCode != http.StatusOK {
		t.Fatalf("node: the mapped dial answered %d %s", result.resp.StatusCode, result.body)
	}
	answer, err := relayproto.DecodeDialResponse(result.body)
	if err != nil {
		t.Fatalf("node: decoding the mapped dial answer: %v", err)
	}
	dialConn, targetConn := ft.connectPair(answer.Token, accept.Token)
	if err := dialConn.WriteBinary([]byte("mapped")); err != nil {
		t.Fatalf("node: writing on the mapped pair: %v", err)
	}
	if _, payload := readDataFrame(t, targetConn); string(payload) != "mapped" {
		t.Fatalf("node: the mapped pair carried %q, want mapped", payload)
	}

	ft.relay.JoinTo(faultyIDAlias, "")
	resp, body := ft.must("POST", relayproto.PathDials, faultyKeyB, relayproto.DialRequest{RendezvousID: faultyIDAlias, Purpose: relayproto.PurposeLink})
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("node: dial after removing the rule answered %d %s", resp.StatusCode, body)
	}
}

// TestFaultyRelayTamper checks that Tamper flips exactly the byte at the offset
// in the dialer-to-target direction and that a negative offset restores it.
func TestFaultyRelayTamper(t *testing.T) {
	ft := startFaultyRelayCA(t)
	join := ft.join(faultyKeyB, faultyKeyA, faultyID, func() { ft.relay.Tamper(2) })
	if err := join.dialConn.WriteBinary([]byte{0, 1, 2, 3, 4}); err != nil {
		t.Fatalf("node: writing from the dialer: %v", err)
	}
	_, payload := readDataFrame(t, join.targetConn)
	if want := []byte{0, 1, 2 ^ 0xff, 3, 4}; !bytes.Equal(payload, want) {
		t.Fatalf("node: tampered payload = %v, want %v", payload, want)
	}
	back := []byte{10, 11, 12, 13}
	if err := join.targetConn.WriteBinary(back); err != nil {
		t.Fatalf("node: writing from the target: %v", err)
	}
	_, payload = readDataFrame(t, join.dialConn)
	if !bytes.Equal(payload, back) {
		t.Fatalf("node: target-to-dialer payload = %v, want %v", payload, back)
	}

	ft.relay.Tamper(-1)
	plain := ft.join(faultyKeyB, faultyKeyA, faultyID, nil)
	if err := plain.dialConn.WriteBinary([]byte{20, 21, 22}); err != nil {
		t.Fatalf("node: writing after turning tampering off: %v", err)
	}
	_, payload = readDataFrame(t, plain.targetConn)
	if want := []byte{20, 21, 22}; !bytes.Equal(payload, want) {
		t.Fatalf("node: payload after turning tampering off = %v, want %v", payload, want)
	}

	// A second message: an offset that falls in it flips only that message's
	// byte and leaves the first message unchanged.
	ft.relay.Tamper(7)
	late := ft.join(faultyKeyB, faultyKeyA, faultyIDOther, nil)
	first := []byte{0, 1, 2, 3, 4}
	if err := late.dialConn.WriteBinary(first); err != nil {
		t.Fatalf("node: writing the first message: %v", err)
	}
	if _, payload := readDataFrame(t, late.targetConn); !bytes.Equal(payload, first) {
		t.Fatalf("node: first message = %v, want %v unchanged", payload, first)
	}
	second := []byte{5, 6, 7, 8, 9}
	if err := late.dialConn.WriteBinary(second); err != nil {
		t.Fatalf("node: writing the second message: %v", err)
	}
	if _, payload := readDataFrame(t, late.targetConn); !bytes.Equal(payload, []byte{5, 6, 7 ^ 0xff, 8, 9}) {
		t.Fatalf("node: second message = %v, want only the byte at offset 7 flipped", payload)
	}
}

// TestFaultyRelayRefuse checks the refusal rules.
func TestFaultyRelayRefuse(t *testing.T) {
	ft := startFaultyRelayCA(t)

	t.Run("defined code", func(t *testing.T) {
		if err := ft.relay.Refuse("me", FaultyRefusal{Code: "key_revoked"}); err != nil {
			t.Fatalf("node: Refuse(me): %v", err)
		}
		resp, body := ft.must("GET", relayproto.PathMe, faultyKeyA, nil)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("node: refused me answered %d %s", resp.StatusCode, body)
		}
		if refusal, err := relayproto.DecodeErrorBody(body); err != nil || refusal.Error.Code != relayproto.CodeKeyRevoked {
			t.Fatalf("node: refused me answered %s, %v", body, err)
		}
		if err := ft.relay.Refuse("me", FaultyRefusal{}); err != nil {
			t.Fatalf("node: removing the rule: %v", err)
		}
		if resp, body := ft.must("GET", relayproto.PathMe, faultyKeyA, nil); resp.StatusCode != http.StatusOK {
			t.Fatalf("node: me after removal answered %d %s", resp.StatusCode, body)
		}
	})

	t.Run("undefined code with status", func(t *testing.T) {
		if err := ft.relay.Refuse("info", FaultyRefusal{Code: "weird_code", Status: 418}); err != nil {
			t.Fatalf("node: Refuse(info): %v", err)
		}
		resp, body := ft.must("GET", relayproto.PathInfo, "", nil)
		if resp.StatusCode != 418 {
			t.Fatalf("node: info answered %d %s", resp.StatusCode, body)
		}
		if raw := decodeJSONMap(t, body); raw["error"].(map[string]any)["code"] != "weird_code" {
			t.Fatalf("node: info refusal = %s, want code weird_code", body)
		}
		_ = ft.relay.Refuse("info", FaultyRefusal{})
	})

	t.Run("undefined limit", func(t *testing.T) {
		if err := ft.relay.Refuse("registrations", FaultyRefusal{Code: "user_limit", Limit: "made_up"}); err != nil {
			t.Fatalf("node: Refuse(registrations): %v", err)
		}
		resp, body := ft.must("POST", relayproto.PathRegistrations, faultyKeyA, relayproto.RegistrationRequest{RendezvousID: faultyID})
		if resp.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("node: registration answered %d %s", resp.StatusCode, body)
		}
		if raw := decodeJSONMap(t, body); raw["error"].(map[string]any)["limit"] != "made_up" {
			t.Fatalf("node: registration refusal = %s, want limit made_up", body)
		}
		_ = ft.relay.Refuse("registrations", FaultyRefusal{})
	})

	t.Run("retry after a day", func(t *testing.T) {
		if err := ft.relay.Refuse("dials", FaultyRefusal{Code: "user_limit", Limit: "attempts_per_minute", RetryAfter: 24 * time.Hour}); err != nil {
			t.Fatalf("node: Refuse(dials): %v", err)
		}
		resp, body := ft.must("POST", relayproto.PathDials, faultyKeyB, relayproto.DialRequest{RendezvousID: faultyID, Purpose: relayproto.PurposeLink})
		if resp.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("node: dial answered %d %s", resp.StatusCode, body)
		}
		if got := resp.Header.Get("Retry-After"); got != "86400" {
			t.Fatalf("node: Retry-After = %q, want 86400", got)
		}
		refusal, err := relayproto.DecodeErrorBody(body)
		if err != nil || refusal.Error.RetryAfterMS == nil || *refusal.Error.RetryAfterMS != 86400000 {
			t.Fatalf("node: dial refusal = %s, %v", body, err)
		}
		_ = ft.relay.Refuse("dials", FaultyRefusal{})
	})

	t.Run("all with supported versions", func(t *testing.T) {
		if err := ft.relay.Refuse("me", FaultyRefusal{Code: "key_revoked"}); err != nil {
			t.Fatalf("node: Refuse(me): %v", err)
		}
		if err := ft.relay.Refuse("all", FaultyRefusal{Code: "unsupported_version", Supported: []int{3}}); err != nil {
			t.Fatalf("node: Refuse(all): %v", err)
		}
		for _, path := range []string{relayproto.PathInfo, relayproto.PathMe, "/v2/unknown"} {
			resp, body := ft.must("GET", path, "", nil)
			if resp.StatusCode != http.StatusNotFound {
				t.Fatalf("node: %s answered %d %s", path, resp.StatusCode, body)
			}
			refusal, err := relayproto.DecodeErrorBody(body)
			if err != nil || refusal.Error.Code != relayproto.CodeUnsupportedVersion || len(refusal.Error.Supported) != 1 || refusal.Error.Supported[0] != 3 {
				t.Fatalf("node: %s refusal = %s, %v", path, body, err)
			}
		}
		_ = ft.relay.Refuse("all", FaultyRefusal{})
		_ = ft.relay.Refuse("me", FaultyRefusal{})
		if resp, body := ft.must("GET", relayproto.PathInfo, "", nil); resp.StatusCode != http.StatusOK {
			t.Fatalf("node: info after removal answered %d %s", resp.StatusCode, body)
		}
	})

	t.Run("unknown endpoint name", func(t *testing.T) {
		if err := ft.relay.Refuse("bogus", FaultyRefusal{Code: "key_missing"}); err == nil {
			t.Fatal("node: Refuse accepted an unknown endpoint name")
		}
	})
}

// TestFaultyRelayRedirect checks the 307 answer, its removal and the
// precedence of a refusal rule.
func TestFaultyRelayRedirect(t *testing.T) {
	ft := startFaultyRelayCA(t)
	location := "https://elsewhere.example/relay"
	if err := ft.relay.Redirect("info", location); err != nil {
		t.Fatalf("node: Redirect(info): %v", err)
	}
	resp, body := ft.must("GET", relayproto.PathInfo, "", nil)
	if resp.StatusCode != http.StatusTemporaryRedirect {
		t.Fatalf("node: info answered %d %s", resp.StatusCode, body)
	}
	if got := resp.Header.Get("Location"); got != location {
		t.Fatalf("node: Location = %q, want %q", got, location)
	}
	if len(body) != 0 {
		t.Fatalf("node: redirect body = %q, want none", body)
	}

	if err := ft.relay.Refuse("info", FaultyRefusal{Code: "key_missing"}); err != nil {
		t.Fatalf("node: Refuse(info): %v", err)
	}
	resp, body = ft.must("GET", relayproto.PathInfo, "", nil)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("node: a refusal rule did not take precedence over the redirect: %d %s", resp.StatusCode, body)
	}
	_ = ft.relay.Refuse("info", FaultyRefusal{})

	if err := ft.relay.Redirect("info", ""); err != nil {
		t.Fatalf("node: removing the redirect: %v", err)
	}
	if resp, body := ft.must("GET", relayproto.PathInfo, "", nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("node: info after removal answered %d %s", resp.StatusCode, body)
	}

	if err := ft.relay.Redirect("bogus", location); err == nil {
		t.Fatal("node: Redirect accepted an unknown endpoint name")
	}
}

// TestFaultyRelayEndpoints checks the endpoint lists stated in the dial event,
// the dial answer and the accept answer, and the default restoration.
func TestFaultyRelayEndpoints(t *testing.T) {
	ft := startFaultyRelayCA(t)
	cases := []struct {
		name string
		eps  []FaultyEndpoint
		want []relayproto.Endpoint
	}{
		{
			name: "unknown protocol only",
			eps:  []FaultyEndpoint{{Protocol: "rawtcp", URL: "tcp://elsewhere.example:9000"}},
			want: []relayproto.Endpoint{{Protocol: "rawtcp", URL: "tcp://elsewhere.example:9000"}},
		},
		{
			name: "unknown before websocket",
			eps: []FaultyEndpoint{
				{Protocol: "rawtcp", URL: "tcp://elsewhere.example:9000"},
				{Protocol: "websocket", URL: "wss://other.example:443/v2/connect"},
			},
			want: []relayproto.Endpoint{
				{Protocol: "rawtcp", URL: "tcp://elsewhere.example:9000"},
				{Protocol: "websocket", URL: "wss://other.example:443/v2/connect"},
			},
		},
		{
			name: "websocket at another host",
			eps:  []FaultyEndpoint{{Protocol: "websocket", URL: "wss://other.example:443/v2/connect"}},
			want: []relayproto.Endpoint{{Protocol: "websocket", URL: "wss://other.example:443/v2/connect"}},
		},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ft.relay.Endpoints(tc.eps)
			id := strings.Repeat(string(rune('a'+i)), relayaddr.IDLength)
			ex := ft.exchange(faultyKeyB, faultyKeyA, id, nil)
			if !endpointsEqual(ex.dialEvent.Endpoints, tc.want) {
				t.Errorf("node: dial event endpoints = %+v, want %+v", ex.dialEvent.Endpoints, tc.want)
			}
			if !endpointsEqual(ex.dialAnswer.Endpoints, tc.want) {
				t.Errorf("node: dial answer endpoints = %+v, want %+v", ex.dialAnswer.Endpoints, tc.want)
			}
			if !endpointsEqual(ex.accept.Endpoints, tc.want) {
				t.Errorf("node: accept answer endpoints = %+v, want %+v", ex.accept.Endpoints, tc.want)
			}
		})
	}

	ft.relay.Endpoints(nil)
	ex := ft.exchange(faultyKeyB, faultyKeyA, faultyIDOther, nil)
	if want := defaultEndpoints(ft.relay.Addr()); !endpointsEqual(ex.dialEvent.Endpoints, want) {
		t.Fatalf("node: dial event endpoints after nil = %+v, want %+v", ex.dialEvent.Endpoints, want)
	}
}

// TestFaultyRelayStateValues checks the values the relay states in place of its
// own while an accept by the issued dial id still joins.
func TestFaultyRelayStateValues(t *testing.T) {
	ft := startFaultyRelayCA(t)
	user := "bad\nuser"
	address := "not a canonical address with space"
	dialID := strings.Repeat("z", 200)
	ft.relay.StateValues(FaultyValues{User: user, Address: address, DialID: dialID})

	_, body := ft.must("GET", relayproto.PathMe, faultyKeyA, nil)
	me := decodeJSONMap(t, body)
	if me["user"] != user {
		t.Errorf("node: user = %q, want %q", me["user"], user)
	}
	if me["address"] != address {
		t.Errorf("node: address = %q, want %q", me["address"], address)
	}

	stream := ft.register(faultyKeyA, faultyID)
	registered := decodeJSONMap(t, stream.next(t, 5*time.Second).Data)
	if registered["address"] != address {
		t.Errorf("node: registered address = %q, want %q", registered["address"], address)
	}

	ch := ft.startDial(faultyKeyB, faultyID)
	dialEvent := decodeJSONMap(t, stream.next(t, 5*time.Second).Data)
	if dialEvent["dial_id"] != dialID {
		t.Errorf("node: stated dial_id = %v, want %d characters", dialEvent["dial_id"], len(dialID))
	}
	issued := ft.relay.issuedDialIDs()
	if len(issued) != 1 {
		t.Fatalf("node: issued dial ids = %v, want one", issued)
	}
	if issued[0] == dialID {
		t.Fatalf("node: the issued dial id is the stated override %q", dialID)
	}
	resp, body := ft.must("POST", relayproto.PathDials+"/"+dialID+"/accept", faultyKeyA, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("node: an accept of the stated dial id answered %d %s", resp.StatusCode, body)
	}
	if refusal, err := relayproto.DecodeErrorBody(body); err != nil || refusal.Error.Code != relayproto.CodeDialNotFound {
		t.Fatalf("node: an accept of the stated dial id answered %s, %v", body, err)
	}
	accept := ft.accept(faultyKeyA, issued[0])

	result := waitDialResult(t, ch)
	if result.resp.StatusCode != http.StatusOK {
		t.Fatalf("node: the dial answered %d %s", result.resp.StatusCode, result.body)
	}
	answer := decodeJSONMap(t, result.body)
	if answer["dial_id"] != dialID {
		t.Errorf("node: answer dial_id = %v, want the 200-character override", answer["dial_id"])
	}
	if answer["address"] != address {
		t.Errorf("node: answer address = %v, want %q", answer["address"], address)
	}
	dialToken := answer["token"].(string)
	dialConn, targetConn := ft.connectPair(dialToken, accept.Token)
	if err := dialConn.WriteBinary([]byte("joined")); err != nil {
		t.Fatalf("node: writing: %v", err)
	}
	if _, payload := readDataFrame(t, targetConn); string(payload) != "joined" {
		t.Fatalf("node: the joined pair carried %q, want joined", payload)
	}

	ft.relay.StateValues(FaultyValues{})
	_, body = ft.must("GET", relayproto.PathMe, faultyKeyA, nil)
	me = decodeJSONMap(t, body)
	if me["user"] != "faulty" || me["address"] != ft.relay.Addr() {
		t.Fatalf("node: restored values = %v, want user faulty at the relay address", me)
	}
}

// dialTags returns the dialer tags of n dials under one key, declining each.
func (ft *faultyRelayTest) dialTags(key, id string, n int) []string {
	ft.t.Helper()
	target := ft.register(faultyKeyA, id)
	decodeFaultyEvent(ft.t, target.next(ft.t, 5*time.Second), relayproto.EventRegistered)
	tags := make([]string, 0, n)
	for i := 0; i < n; i++ {
		ch := ft.startDial(key, id)
		ev := target.next(ft.t, 5*time.Second)
		dialEvent := decodeFaultyEvent(ft.t, ev, relayproto.EventDial).(relayproto.Dial)
		resp, body := ft.must("POST", relayproto.PathDials+"/"+dialEvent.DialID+"/decline", faultyKeyA, relayproto.DeclineRequest{Reason: relayproto.DeclineBusy})
		if resp.StatusCode != http.StatusNoContent {
			ft.t.Fatalf("node: decline answered %d %s", resp.StatusCode, body)
		}
		if result := waitDialResult(ft.t, ch); result.resp.StatusCode != http.StatusServiceUnavailable {
			ft.t.Fatalf("node: the declined dial answered %d %s", result.resp.StatusCode, result.body)
		}
		tags = append(tags, dialEvent.DialerTag)
	}
	return tags
}

// TestFaultyRelayFreshDialerTags checks the tag fixed per key and the tag of
// its own for every dial.
func TestFaultyRelayFreshDialerTags(t *testing.T) {
	ft := startFaultyRelayCA(t)
	tags := ft.dialTags(faultyKeyB, faultyID, 2)
	if tags[0] != tags[1] {
		t.Fatalf("node: two dials under one key got tags %q and %q, want one tag", tags[0], tags[1])
	}

	ft.relay.FreshDialerTags(true)
	tags = ft.dialTags(faultyKeyB, faultyIDAlias, 2)
	if tags[0] == tags[1] {
		t.Fatalf("node: FreshDialerTags gave both dials the tag %q", tags[0])
	}

	ft.relay.FreshDialerTags(false)
	tags = ft.dialTags(faultyKeyB, faultyIDOther, 2)
	if tags[0] != tags[1] {
		t.Fatalf("node: after turning fresh tags off, dials got %q and %q", tags[0], tags[1])
	}
}

// TestFaultyRelayCloseAtAccept checks that CloseAtAccept closes connections at
// accept and that turning it off restores the ordinary answers.
func TestFaultyRelayCloseAtAccept(t *testing.T) {
	ft := startFaultyRelayCA(t)
	ft.relay.CloseAtAccept(true)
	if _, _, err := ft.request("GET", relayproto.PathInfo, "", nil); err == nil {
		t.Fatal("node: a request succeeded with CloseAtAccept on")
	}
	legs := waitFaultyLegs(t, ft.relay, func(legs []FaultyRelayLeg) bool {
		for _, leg := range legs {
			if leg.Answer == "closed at accept" {
				return true
			}
		}
		return false
	})
	found := false
	for _, leg := range legs {
		if leg.Kind == "none" && leg.Answer == "closed at accept" {
			found = true
		}
	}
	if !found {
		t.Fatalf("node: legs = %+v, want a none leg closed at accept", legs)
	}

	ft.relay.CloseAtAccept(false)
	if resp, body := ft.must("GET", relayproto.PathInfo, "", nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("node: info after turning CloseAtAccept off answered %d %s", resp.StatusCode, body)
	}
}

// TestFaultyRelaySupersedeAndRegistered checks the Supersede and Registered
// controls.
func TestFaultyRelaySupersedeAndRegistered(t *testing.T) {
	ft := startFaultyRelayCA(t)
	stream := ft.register(faultyKeyA, faultyID)
	decodeFaultyEvent(t, stream.next(t, 5*time.Second), relayproto.EventRegistered)
	if !ft.relay.Supersede(faultyID) {
		t.Fatal("node: Supersede(id) = false, want true")
	}
	decodeFaultyEvent(t, stream.next(t, 5*time.Second), relayproto.EventSuperseded)
	if ft.relay.Registered(faultyID) {
		t.Fatal("node: Registered(id) = true after Supersede")
	}
	if ft.relay.Supersede(faultyID) {
		t.Fatal("node: Supersede(id) = true for an id with no registration")
	}
}

// TestFaultyRelayInvalidateKey checks the key_invalid event, the 4002 closes,
// the later refusals and the unseen-key answer.
func TestFaultyRelayInvalidateKey(t *testing.T) {
	ft := startFaultyRelayCA(t)
	join := ft.join(faultyKeyB, faultyKeyA, faultyID, nil)

	if !ft.relay.InvalidateKey(faultyKeyA, relayproto.CodeKeyRevoked) {
		t.Fatal("node: InvalidateKey = false for a key a request presented")
	}
	invalid, ok := decodeFaultyEvent(t, join.target.next(t, 5*time.Second), relayproto.EventKeyInvalid).(relayproto.KeyInvalid)
	if !ok || invalid.Code != relayproto.CodeKeyRevoked {
		t.Fatalf("node: key_invalid = %+v, want key_revoked", invalid)
	}
	for name, conn := range map[string]*relayws.Conn{"dialer": join.dialConn, "target": join.targetConn} {
		frame, _ := readDataFrame(t, conn)
		if frame.Kind != relayws.FrameClose || frame.Code != uint16(relayproto.CloseKeyInvalid) || frame.Reason != relayproto.CloseKeyInvalid.Reason() {
			t.Fatalf("node: %s read %v code %d reason %q, want 4002 key_invalid", name, frame.Kind, frame.Code, frame.Reason)
		}
	}

	resp, body := ft.must("GET", relayproto.PathMe, faultyKeyA, nil)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("node: a request with the invalid key answered %d %s", resp.StatusCode, body)
	}
	if refusal, err := relayproto.DecodeErrorBody(body); err != nil || refusal.Error.Code != relayproto.CodeKeyRevoked {
		t.Fatalf("node: the invalid key answered %s, %v", body, err)
	}

	if ft.relay.InvalidateKey(faultyKeyC, relayproto.CodeKeyRevoked) {
		t.Fatal("node: InvalidateKey = true for a key no request presented")
	}
}

// pairingHoldTimeout bounds a wait for the pairing window to open and for a
// control call to return once the pairing is released.
const pairingHoldTimeout = 10 * time.Second

// pairingHoldWindow is how long a control call may take to return before the
// test treats it as waiting for the held pairing.
const pairingHoldWindow = 200 * time.Millisecond

// pairingHold stops the next data connection pair between its answered
// handshakes and its joining the relayed set.
type pairingHold struct {
	parked      chan struct{}
	release     chan struct{}
	parkOnce    sync.Once
	releaseOnce sync.Once
}

func holdPairing(t *testing.T, relay *FaultyRelay) *pairingHold {
	t.Helper()
	h := &pairingHold{parked: make(chan struct{}), release: make(chan struct{})}
	relay.setPairGate(func() {
		h.parkOnce.Do(func() { close(h.parked) })
		<-h.release
	})
	t.Cleanup(h.open)
	return h
}

func (h *pairingHold) open() {
	h.releaseOnce.Do(func() { close(h.release) })
}

func (h *pairingHold) await(t *testing.T) {
	t.Helper()
	select {
	case <-h.parked:
	case <-time.After(pairingHoldTimeout):
		t.Fatalf("node: timed out after %s waiting for the pairing window", pairingHoldTimeout)
	}
}

// whileHeld runs fn while the pairing is held, releases the pairing, and
// returns what fn returned.
func whileHeld[T any](t *testing.T, hold *pairingHold, fn func() T) T {
	t.Helper()
	done := make(chan T, 1)
	go func() { done <- fn() }()
	select {
	case v := <-done:
		hold.open()
		return v
	case <-time.After(pairingHoldWindow):
		hold.open()
		select {
		case v := <-done:
			return v
		case <-time.After(pairingHoldTimeout):
			t.Fatalf("node: the control call did not return within %s of the pairing being released", pairingHoldTimeout)
		}
	}
	var zero T
	return zero
}

// TestFaultyRelayInvalidateKeyWhilePairing checks that InvalidateKey reaches a
// pair whose handshakes are answered but which has not yet joined the relayed
// set.
func TestFaultyRelayInvalidateKeyWhilePairing(t *testing.T) {
	ft := startFaultyRelayCA(t)
	hold := holdPairing(t, ft.relay)
	join := ft.join(faultyKeyB, faultyKeyA, faultyID, nil)
	hold.await(t)
	ok := whileHeld(t, hold, func() bool {
		return ft.relay.InvalidateKey(faultyKeyA, relayproto.CodeKeyRevoked)
	})
	if !ok {
		t.Fatal("node: InvalidateKey = false for a key a request presented")
	}
	for name, conn := range map[string]*relayws.Conn{"dialer": join.dialConn, "target": join.targetConn} {
		frame, _ := readDataFrame(t, conn)
		if frame.Kind != relayws.FrameClose || frame.Code != uint16(relayproto.CloseKeyInvalid) || frame.Reason != relayproto.CloseKeyInvalid.Reason() {
			t.Fatalf("node: %s read %v code %d reason %q, want 4002 key_invalid", name, frame.Kind, frame.Code, frame.Reason)
		}
	}
}

// TestFaultyRelayCloseRelayedWhilePairing checks that CloseRelayed reaches a
// pair whose handshakes are answered but which has not yet joined the relayed
// set.
func TestFaultyRelayCloseRelayedWhilePairing(t *testing.T) {
	ft := startFaultyRelayCA(t)
	hold := holdPairing(t, ft.relay)
	join := ft.join(faultyKeyB, faultyKeyA, faultyID, nil)
	hold.await(t)
	closed := whileHeld(t, hold, func() int {
		return ft.relay.CloseRelayed(faultyID, relayproto.CloseIdleTimeout)
	})
	for name, conn := range map[string]*relayws.Conn{"dialer": join.dialConn, "target": join.targetConn} {
		frame, _ := readDataFrame(t, conn)
		if frame.Kind != relayws.FrameClose || frame.Code != uint16(relayproto.CloseIdleTimeout) || frame.Reason != relayproto.CloseIdleTimeout.Reason() {
			t.Fatalf("node: %s read %v code %d reason %q, want 4001 idle_timeout", name, frame.Kind, frame.Code, frame.Reason)
		}
	}
	if closed != 1 {
		t.Fatalf("node: CloseRelayed = %d, want 1", closed)
	}
}

// TestFaultyRelayCloseRelayed checks that CloseRelayed closes the relayed
// connections notified on a registration with its code and reason on both
// sides.
func TestFaultyRelayCloseRelayed(t *testing.T) {
	ft := startFaultyRelayCA(t)
	join := ft.join(faultyKeyB, faultyKeyA, faultyID, nil)

	if got := ft.relay.CloseRelayed(faultyID, relayproto.CloseIdleTimeout); got != 1 {
		t.Fatalf("node: CloseRelayed = %d, want 1", got)
	}
	for name, conn := range map[string]*relayws.Conn{"dialer": join.dialConn, "target": join.targetConn} {
		frame, _ := readDataFrame(t, conn)
		if frame.Kind != relayws.FrameClose || frame.Code != uint16(relayproto.CloseIdleTimeout) || frame.Reason != relayproto.CloseIdleTimeout.Reason() {
			t.Fatalf("node: %s read %v code %d reason %q, want 4001 idle_timeout", name, frame.Kind, frame.Code, frame.Reason)
		}
	}
	if got := ft.relay.CloseRelayed(faultyID, relayproto.CloseIdleTimeout); got != 0 {
		t.Fatalf("node: CloseRelayed after the close = %d, want 0", got)
	}
}

// TestFaultyRelayConnectionCloseAfterAnswer checks that only the answers P1
// section 2 lists close the connection. The client strips the Connection
// header, so the test reads the close the transport reports.
func TestFaultyRelayConnectionCloseAfterAnswer(t *testing.T) {
	ft := startFaultyRelayPlain(t)

	// A 404 closes the connection.
	resp, body := ft.must("POST", relayproto.PathDials, faultyKeyB, relayproto.DialRequest{RendezvousID: faultyIDOther, Purpose: relayproto.PurposeLink})
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("node: dial answered %d %s", resp.StatusCode, body)
	}
	if !resp.Close {
		t.Error("node: a 404 answer did not close the connection")
	}

	// A 400 given after the key was accepted keeps the connection open.
	req, err := http.NewRequest("POST", ft.base+relayproto.PathDials, strings.NewReader("not json"))
	if err != nil {
		t.Fatalf("node: building the malformed dial: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+faultyKeyB)
	req.Header.Set("Content-Type", "application/json")
	resp, err = ft.client.Do(req)
	if err != nil {
		t.Fatalf("node: the malformed dial: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("node: the malformed dial answered %d %s", resp.StatusCode, body)
	}
	if resp.Close {
		t.Error("node: a 400 answer after the key was accepted closed the connection")
	}

	// A method that does not match the endpoint closes the connection.
	resp, body = ft.must("POST", relayproto.PathInfo, faultyKeyA, nil)
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("node: POST /v2/info answered %d %s", resp.StatusCode, body)
	}
	if !resp.Close {
		t.Error("node: a 405 answer did not close the connection")
	}

	// A data connection that presents a valid token but does not upgrade
	// answers 400 and closes.
	ex := ft.exchange(faultyKeyB, faultyKeyA, faultyID, nil)
	req, err = http.NewRequest("GET", ft.base+relayproto.PathConnect, nil)
	if err != nil {
		t.Fatalf("node: building the non-upgrading connect: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+ex.dialAnswer.Token)
	resp, err = ft.client.Do(req)
	if err != nil {
		t.Fatalf("node: the non-upgrading connect: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("node: the non-upgrading connect answered %d %s", resp.StatusCode, body)
	}
	if !resp.Close {
		t.Error("node: a 400 answer on a data connection that did not upgrade kept the connection open")
	}

	// A refusal rule closes the connection whatever its status.
	if err := ft.relay.Refuse("info", FaultyRefusal{Code: "weird_code", Status: 418}); err != nil {
		t.Fatalf("node: Refuse(info): %v", err)
	}
	resp, body = ft.must("GET", relayproto.PathInfo, "", nil)
	if resp.StatusCode != 418 {
		t.Fatalf("node: refused info answered %d %s", resp.StatusCode, body)
	}
	if !resp.Close {
		t.Error("node: a refusal rule did not close the connection")
	}
	_ = ft.relay.Refuse("info", FaultyRefusal{})
}

// TestFaultyRelayLegs checks the fields and order of the legs.
func TestFaultyRelayLegs(t *testing.T) {
	ft := startFaultyRelayCA(t)
	ft.must("GET", relayproto.PathInfo, "", nil)
	ft.must("GET", relayproto.PathMe, faultyKeyA, nil)
	ft.join(faultyKeyB, faultyKeyA, faultyID, nil)

	legs := waitFaultyLegs(t, ft.relay, func(legs []FaultyRelayLeg) bool {
		return len(legs) >= 7 && legs[len(legs)-1].Answer != ""
	})
	var requests []FaultyRelayLeg
	for _, leg := range legs {
		if leg.Kind != "none" {
			requests = append(requests, leg)
		}
	}
	if len(requests) != 7 {
		t.Fatalf("node: legs = %+v, want 7 requests", requests)
	}
	kinds := []string{"info", "me", "registrations", "dials", "accept", "connect", "connect"}
	for i, want := range kinds {
		if requests[i].Kind != want {
			t.Fatalf("node: leg %d kind = %q, want %q (legs %+v)", i, requests[i].Kind, want, requests)
		}
		if requests[i].Remote == "" || requests[i].At.IsZero() {
			t.Fatalf("node: leg %d = %+v, want a remote and a time", i, requests[i])
		}
	}
	if requests[0].Answer != "200" || requests[0].APIKey != "" {
		t.Errorf("node: info leg = %+v", requests[0])
	}
	if requests[1].Answer != "200" || requests[1].APIKey != faultyKeyA {
		t.Errorf("node: me leg = %+v", requests[1])
	}
	if requests[2].APIKey != faultyKeyA || requests[2].RendezvousID != faultyID || requests[2].Answer != "200" {
		t.Errorf("node: registration leg = %+v", requests[2])
	}
	if requests[3].APIKey != faultyKeyB || requests[3].RendezvousID != faultyID || requests[3].Answer != "200" {
		t.Errorf("node: dial leg = %+v", requests[3])
	}
	if requests[4].APIKey != faultyKeyA || requests[4].Answer != "200" {
		t.Errorf("node: accept leg = %+v", requests[4])
	}
	for i := 5; i < 7; i++ {
		if requests[i].Answer != "101" || requests[i].APIKey != "" {
			t.Errorf("node: connect leg %d = %+v", i, requests[i])
		}
	}
	for i := 1; i < len(requests); i++ {
		if requests[i].At.Before(requests[i-1].At) {
			t.Fatalf("node: leg %d accepted before leg %d", i, i-1)
		}
	}
}

// TestFaultyRelayNoneLegAtArrival checks that a connection that sends no
// complete request is listed at its arrival, not when it closes, so it stays
// first in Legs.
func TestFaultyRelayNoneLegAtArrival(t *testing.T) {
	ft := startFaultyRelayPlain(t)
	raw, err := net.Dial("tcp", ft.addr)
	if err != nil {
		t.Fatalf("node: dialing the relay: %v", err)
	}
	// A partial request keeps the connection open without dispatch, so the
	// server has accepted it and sent nothing complete.
	if _, err := raw.Write([]byte("GET /v2/info HTTP/1.1\r\nHost: faulty\r\n")); err != nil {
		t.Fatalf("node: writing the partial request: %v", err)
	}
	legs := waitFaultyLegs(t, ft.relay, func(legs []FaultyRelayLeg) bool { return len(legs) >= 1 })
	if legs[0].Kind != "none" {
		t.Fatalf("node: legs[0].Kind = %q, want none while the connection is open", legs[0].Kind)
	}

	ft.must("GET", relayproto.PathInfo, "", nil)
	_ = raw.Close()
	legs = waitFaultyLegs(t, ft.relay, func(legs []FaultyRelayLeg) bool {
		return len(legs) >= 2 && legs[0].Answer == "closed" && legs[1].Answer == "200"
	})
	if legs[0].Kind != "none" || legs[1].Kind != "info" {
		t.Fatalf("node: legs = %+v, want none then info", legs)
	}
}

// TestFaultyRelayLogLine checks the logged line of one leg.
func TestFaultyRelayLogLine(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "faultyrelay.log")
	relay := startFaultyRelayWith(t, FaultyRelaySpec{Listen: "127.0.0.1:0", LogPath: logPath})
	ft := newFaultyRelayTest(t, relay, nil)
	ft.must("GET", relayproto.PathInfo, "", nil)

	deadline := time.Now().Add(5 * time.Second)
	for {
		data, err := os.ReadFile(logPath)
		if err == nil {
			for _, line := range strings.Split(string(data), "\n") {
				if strings.Contains(line, "kind=info") {
					for _, want := range []string{"time=", "remote=", "kind=info", "api_key=", "rendezvous_id=", "answer=200"} {
						if !strings.Contains(line, want) {
							t.Fatalf("node: log line %q does not carry %q", line, want)
						}
					}
					return
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("node: no info log line; file = %q", data)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestFaultyRelayCloseEndsConnections checks that Close ends the registration
// stream and both sides of a relayed connection, and is idempotent.
func TestFaultyRelayCloseEndsConnections(t *testing.T) {
	ft := startFaultyRelayCA(t)
	join := ft.join(faultyKeyB, faultyKeyA, faultyID, nil)

	if err := ft.relay.Close(); err != nil {
		t.Fatalf("node: Close: %v", err)
	}
	expectDataClosed(t, join.dialConn)
	expectDataClosed(t, join.targetConn)
	select {
	case ev, ok := <-join.target.events:
		if ok {
			t.Fatalf("node: the registration stream carried %+v after Close", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("node: the registration stream did not end after Close")
	}
	if err := ft.relay.Close(); err != nil {
		t.Fatalf("node: the second Close: %v", err)
	}
}

// TestFaultyRelayPlainHTTP checks the plain HTTP transport with a registration
// and a joined pair.
func TestFaultyRelayPlainHTTP(t *testing.T) {
	ft := startFaultyRelayPlain(t)
	if resp, body := ft.must("GET", relayproto.PathInfo, "", nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("node: GET /v2/info answered %d %s", resp.StatusCode, body)
	}
	join := ft.join(faultyKeyB, faultyKeyA, faultyID, nil)
	if err := join.dialConn.WriteBinary([]byte("plain")); err != nil {
		t.Fatalf("node: writing: %v", err)
	}
	if _, payload := readDataFrame(t, join.targetConn); string(payload) != "plain" {
		t.Fatalf("node: the plain pair carried %q, want plain", payload)
	}
}

// TestFaultyRelaySelfSignedLeaf checks that a self-signed leaf naming another
// host is served as given.
func TestFaultyRelaySelfSignedLeaf(t *testing.T) {
	leaf, err := SelfSignedLeaf(LeafOptions{Hosts: []string{"other.example.net"}})
	if err != nil {
		t.Fatalf("node: SelfSignedLeaf: %v", err)
	}
	cert, err := tls.X509KeyPair(leaf.CertPEM, leaf.KeyPEM)
	if err != nil {
		t.Fatalf("node: parsing the leaf: %v", err)
	}
	relay := startFaultyRelayWith(t, FaultyRelaySpec{Listen: "127.0.0.1:0", Cert: cert})
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(leaf.CertPEM) {
		t.Fatal("node: appending the self-signed leaf")
	}
	good := newFaultyRelayTest(t, relay, &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    pool,
		ServerName: "other.example.net",
		NextProtos: []string{"http/1.1"},
	})
	if resp, body := good.must("GET", relayproto.PathInfo, "", nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("node: GET /v2/info over the self-signed leaf answered %d %s", resp.StatusCode, body)
	}

	wrong := newFaultyRelayTest(t, relay, &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    pool,
		ServerName: "127.0.0.1",
		NextProtos: []string{"http/1.1"},
	})
	if _, _, err := wrong.request("GET", relayproto.PathInfo, "", nil); err == nil {
		t.Fatal("node: the leaf was accepted for a host it does not name")
	}
}

// TestFaultyRelayCloseDoesNotSendCloseFrames checks that Close ends both sides
// of a joined pair with the connection closed and never a close frame. A pump
// that notices the shutdown must not write a close frame to the other side, so
// the pair sees a closed connection on both ends whatever the pump saw first.
func TestFaultyRelayCloseDoesNotSendCloseFrames(t *testing.T) {
	for i := 0; i < 100; i++ {
		ft := startFaultyRelayPlain(t)
		join := ft.join(faultyKeyB, faultyKeyA, faultyID, nil)
		// Let the relay register the pair before Close takes its snapshot, so
		// the shutdown and the pumps race the way they do in a test.
		time.Sleep(time.Millisecond)
		if err := ft.relay.Close(); err != nil {
			t.Fatalf("node: iteration %d: Close: %v", i, err)
		}
		for _, side := range []struct {
			name string
			conn *relayws.Conn
		}{{"dialer", join.dialConn}, {"target", join.targetConn}} {
			frame, err := nextDataFrame(side.conn)
			if err == nil {
				t.Errorf("node: iteration %d: the %s side read a %v frame, want the connection closed", i, side.name, frame.Kind)
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				t.Errorf("node: iteration %d: the %s side read timed out, want the connection closed", i, side.name)
			}
		}
	}
}

// nextDataFrame reads one frame with a deadline and returns the read error.
func nextDataFrame(conn *relayws.Conn) (relayws.Frame, error) {
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, relayws.MaxMessage)
	return conn.NextFrame(buf)
}

// TestFaultyRelayAnswerDials checks the scripted relay's AnswerDials control: a
// dial is answered 200 with the set endpoints and the target is not notified.
func TestFaultyRelayAnswerDials(t *testing.T) {
	ft := startFaultyRelayCA(t)
	target := ft.register(faultyKeyA, faultyID)
	decodeFaultyEvent(t, target.next(t, 5*time.Second), relayproto.EventRegistered)
	ft.relay.Endpoints([]FaultyEndpoint{{Protocol: "websocket", URL: "wss://answered.invalid/v2/connect"}})
	ft.relay.AnswerDials(true)
	defer ft.relay.AnswerDials(false)
	resp, body := ft.must("POST", relayproto.PathDials, faultyKeyB, relayproto.DialRequest{RendezvousID: faultyID, Purpose: relayproto.PurposeLink})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("node: the answered dial returned %d %s", resp.StatusCode, body)
	}
	var answer relayproto.DialResponse
	if err := json.Unmarshal(body, &answer); err != nil {
		t.Fatalf("node: decoding the dial answer: %v", err)
	}
	want := []relayproto.Endpoint{{Protocol: "websocket", URL: "wss://answered.invalid/v2/connect"}}
	if !endpointsEqual(answer.Endpoints, want) {
		t.Fatalf("node: the dial answer endpoints = %+v, want %+v", answer.Endpoints, want)
	}
	select {
	case ev := <-target.events:
		t.Fatalf("node: the target received %v, want no dial event", ev)
	case <-time.After(200 * time.Millisecond):
	}
}

// TestFaultyRelayRefusedDialRecordsRendezvousID checks that a refused dial's leg
// records the rendezvous id the request named.
func TestFaultyRelayRefusedDialRecordsRendezvousID(t *testing.T) {
	ft := startFaultyRelayCA(t)
	if err := ft.relay.Refuse("dials", FaultyRefusal{Code: "user_limit", Limit: string(relayproto.LimitRelayedConnections)}); err != nil {
		t.Fatalf("node: Refuse(dials): %v", err)
	}
	resp, body := ft.must("POST", relayproto.PathDials, faultyKeyB, relayproto.DialRequest{RendezvousID: faultyID, Purpose: relayproto.PurposeLink})
	if resp.StatusCode == http.StatusOK {
		t.Fatalf("node: the refused dial returned 200 %s", body)
	}
	for _, leg := range ft.relay.Legs() {
		if leg.Kind == "dials" && leg.RendezvousID == faultyID {
			return
		}
	}
	t.Fatalf("node: no dials leg records the rendezvous id %q: %+v", faultyID, ft.relay.Legs())
}
