package ctl_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

var (
	// ctlKeyA and ctlKeyB are keys of the relay API key form.
	ctlKeyA = relayproto.APIKeyPrefix + strings.Repeat("a", 52)
	ctlKeyB = relayproto.APIKeyPrefix + strings.Repeat("b", 52)

	// ctlTargetID and ctlAliasID are rendezvous ids of the form.
	ctlTargetID = strings.Repeat("a", relayaddr.IDLength)
	ctlAliasID  = strings.Repeat("b", relayaddr.IDLength)
)

// faultyRelayPEM returns a self-signed certificate naming 127.0.0.1 as PEM.
func faultyRelayPEM(t *testing.T) (certPEM, keyPEM []byte) {
	t.Helper()
	leaf, err := node.SelfSignedLeaf(node.LeafOptions{Hosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatalf("generating the faulty relay certificate: %v", err)
	}
	return leaf.CertPEM, leaf.KeyPEM
}

// startCtlFaultyRelay starts a faulty relay through the control client.
func startCtlFaultyRelay(t *testing.T, client *ctl.Client, req ctl.FaultyRelayStartRequest) ctl.FaultyRelayStartResult {
	t.Helper()
	if req.Listen == "" {
		req.Listen = "127.0.0.1:0"
	}
	started, err := client.StartFaultyRelay(context.Background(), req)
	if err != nil {
		t.Fatalf("starting the faulty relay: %v", err)
	}
	return started
}

// startCtlFaultyRelayTLS starts an HTTPS faulty relay and returns its address.
func startCtlFaultyRelayTLS(t *testing.T, client *ctl.Client) string {
	t.Helper()
	certPEM, keyPEM := faultyRelayPEM(t)
	return startCtlFaultyRelay(t, client, ctl.FaultyRelayStartRequest{CertPEM: certPEM, KeyPEM: keyPEM}).Addr
}

// startCtlFaultyRelayPlain starts a plain HTTP faulty relay and returns its
// address.
func startCtlFaultyRelayPlain(t *testing.T, client *ctl.Client) string {
	t.Helper()
	return startCtlFaultyRelay(t, client, ctl.FaultyRelayStartRequest{}).Addr
}

// ctlControl applies one control through the control client.
func ctlControl(t *testing.T, client *ctl.Client, req ctl.FaultyRelayControlRequest) ctl.FaultyRelayControlResult {
	t.Helper()
	result, err := client.FaultyRelayControl(context.Background(), req)
	if err != nil {
		t.Fatalf("control %+v: %v", req, err)
	}
	return result
}

// ctlRelay speaks relay protocol version 2 to a relay the control client
// started, over the transport the relay serves.
type ctlRelay struct {
	t         *testing.T
	addr      string
	base      string
	tlsConfig *tls.Config
	client    *http.Client
}

func newCtlRelay(t *testing.T, addr string, tlsConfig *tls.Config) *ctlRelay {
	t.Helper()
	scheme := "http"
	if tlsConfig != nil {
		scheme = "https"
	}
	transport := &http.Transport{TLSClientConfig: tlsConfig}
	client := &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	t.Cleanup(transport.CloseIdleConnections)
	return &ctlRelay{t: t, addr: addr, base: scheme + "://" + addr, tlsConfig: tlsConfig, client: client}
}

func (r *ctlRelay) request(method, path, key string, body any) (*http.Response, []byte) {
	r.t.Helper()
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			r.t.Fatalf("encoding the %s %s body: %v", method, path, err)
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, r.base+path, reader)
	if err != nil {
		r.t.Fatalf("building the %s %s request: %v", method, path, err)
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := r.client.Do(req)
	if err != nil {
		r.t.Fatalf("%s %s: %v", method, path, err)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if err != nil {
		r.t.Fatalf("reading the %s %s answer: %v", method, path, err)
	}
	return resp, data
}

// ctlRelayStream is one registration event stream.
type ctlRelayStream struct {
	resp   *http.Response
	events chan ctlRelayEvent
	done   chan struct{}
	once   sync.Once
}

type ctlRelayEvent struct {
	name string
	data json.RawMessage
}

func (r *ctlRelay) register(key, id string) *ctlRelayStream {
	r.t.Helper()
	body, err := json.Marshal(relayproto.RegistrationRequest{RendezvousID: id})
	if err != nil {
		r.t.Fatalf("encoding the registration: %v", err)
	}
	req, err := http.NewRequest("POST", r.base+relayproto.PathRegistrations, bytes.NewReader(body))
	if err != nil {
		r.t.Fatalf("building the registration: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.client.Do(req)
	if err != nil {
		r.t.Fatalf("registering %q: %v", id, err)
	}
	if resp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		r.t.Fatalf("registration answered %d %s", resp.StatusCode, data)
	}
	s := &ctlRelayStream{resp: resp, events: make(chan ctlRelayEvent, 64), done: make(chan struct{})}
	go s.read()
	r.t.Cleanup(s.close)
	return s
}

func (s *ctlRelayStream) read() {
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
				case s.events <- ctlRelayEvent{name: name, data: append([]byte(nil), data...)}:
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

// next returns the next event of the wanted name, skipping the others.
func (s *ctlRelayStream) next(t *testing.T, want string) relayproto.Event {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for {
		select {
		case ev, ok := <-s.events:
			if !ok {
				t.Fatalf("the registration stream ended while waiting for %s", want)
			}
			if ev.name != want {
				continue
			}
			decoded, err := relayproto.DecodeEvent(ev.name, ev.data)
			if err != nil {
				t.Fatalf("decoding the %s event: %v", ev.name, err)
			}
			return decoded
		case <-timeout:
			t.Fatalf("timed out waiting for the %s event", want)
		}
	}
}

func (s *ctlRelayStream) close() {
	s.once.Do(func() {
		close(s.done)
		_ = s.resp.Body.Close()
	})
}

func (r *ctlRelay) accept(key, dialID string) relayproto.AcceptResponse {
	r.t.Helper()
	resp, body := r.request("POST", relayproto.PathDials+"/"+dialID+"/accept", key, nil)
	if resp.StatusCode != http.StatusOK {
		r.t.Fatalf("accept answered %d %s", resp.StatusCode, body)
	}
	out, err := relayproto.DecodeAcceptResponse(body)
	if err != nil {
		r.t.Fatalf("decoding the accept answer: %v", err)
	}
	return out
}

// join registers targetID, dials it and returns the two joined data
// connections. The caller writes on the dial connection.
func (r *ctlRelay) join(dialKey, targetKey, id string) (*relayws.Conn, *relayws.Conn) {
	r.t.Helper()
	stream := r.register(targetKey, id)
	stream.next(r.t, relayproto.EventRegistered)

	type dialResult struct {
		resp *http.Response
		body []byte
	}
	ch := make(chan dialResult, 1)
	go func() {
		resp, body := r.request("POST", relayproto.PathDials, dialKey, relayproto.DialRequest{RendezvousID: id, Purpose: relayproto.PurposeLink})
		ch <- dialResult{resp: resp, body: body}
	}()
	dialEvent := stream.next(r.t, relayproto.EventDial).(relayproto.Dial)
	accept := r.accept(targetKey, dialEvent.DialID)
	result := <-ch
	if result.resp.StatusCode != http.StatusOK {
		r.t.Fatalf("the dial answered %d %s", result.resp.StatusCode, result.body)
	}
	answer, err := relayproto.DecodeDialResponse(result.body)
	if err != nil {
		r.t.Fatalf("decoding the dial answer: %v", err)
	}
	return r.connectPair(answer.Token, accept.Token)
}

// connectPair opens the two data connections and returns the dialer's and the
// target's.
func (r *ctlRelay) connectPair(dialToken, targetToken string) (*relayws.Conn, *relayws.Conn) {
	r.t.Helper()
	type dataConnResult struct {
		conn *relayws.Conn
		err  error
	}
	dialCh := make(chan dataConnResult, 1)
	targetCh := make(chan dataConnResult, 1)
	go func() {
		conn, err := r.dialData(dialToken)
		dialCh <- dataConnResult{conn, err}
	}()
	go func() {
		conn, err := r.dialData(targetToken)
		targetCh <- dataConnResult{conn, err}
	}()
	dialer := <-dialCh
	target := <-targetCh
	if dialer.err != nil {
		r.t.Fatalf("the dialer data connection: %v", dialer.err)
	}
	if target.err != nil {
		r.t.Fatalf("the target data connection: %v", target.err)
	}
	r.t.Cleanup(func() {
		_ = dialer.conn.Close()
		_ = target.conn.Close()
	})
	return dialer.conn, target.conn
}

func (r *ctlRelay) dialData(token string) (*relayws.Conn, error) {
	raw, err := (&net.Dialer{Timeout: 10 * time.Second}).Dial("tcp", r.addr)
	if err != nil {
		return nil, err
	}
	if r.tlsConfig != nil {
		cfg := r.tlsConfig.Clone()
		cfg.InsecureSkipVerify = true // The fault under test is the relay's, not its certificate.
		conn := tls.Client(raw, cfg)
		if err := conn.Handshake(); err != nil {
			_ = raw.Close()
			return nil, err
		}
		raw = conn
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	u := &url.URL{Scheme: "wss", Host: r.addr, Path: relayproto.PathConnect}
	ws, _, err := relayws.Client(ctx, raw, relayws.ClientRequest{
		URL:         u,
		Subprotocol: relayproto.Subprotocol,
		Header:      http.Header{"Authorization": {"Bearer " + token}},
	})
	if err != nil {
		_ = raw.Close()
		return nil, err
	}
	return ws, nil
}

func readCtlDataFrame(t *testing.T, conn *relayws.Conn) []byte {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, relayws.MaxMessage)
	frame, err := conn.NextFrame(buf)
	if err != nil {
		t.Fatalf("reading a data frame: %v", err)
	}
	return append([]byte(nil), buf[:frame.N]...)
}

// TestCtlFaultyRelayStart starts the faulty relay through the control client,
// with and without a certificate and with an address, lists its legs and stops
// it.
func TestCtlFaultyRelayStart(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()

	certPEM, keyPEM := faultyRelayPEM(t)
	started := startCtlFaultyRelay(t, client, ctl.FaultyRelayStartRequest{Listen: "127.0.0.1:0", CertPEM: certPEM, KeyPEM: keyPEM})
	if started.Addr == "" {
		t.Fatal("StartFaultyRelay returned an empty address")
	}
	if _, err := client.StartFaultyRelay(ctx, ctl.FaultyRelayStartRequest{Listen: "127.0.0.1:0", CertPEM: certPEM, KeyPEM: keyPEM}); err == nil {
		t.Fatal("a second StartFaultyRelay succeeded while one was running")
	}

	tlsRelay := newCtlRelay(t, started.Addr, &tls.Config{MinVersion: tls.VersionTLS13, InsecureSkipVerify: true, NextProtos: []string{"http/1.1"}})
	resp, body := tlsRelay.request("GET", relayproto.PathInfo, "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v2/info answered %d %s", resp.StatusCode, body)
	}
	var info relayproto.InfoResponse
	if err := json.Unmarshal(body, &info); err != nil {
		t.Fatalf("decoding /v2/info: %v", err)
	}
	if len(info.Versions) != 1 || info.Versions[0] != relayproto.Version {
		t.Fatalf("versions = %v, want [%d]", info.Versions, relayproto.Version)
	}

	meResp, meBody := tlsRelay.request("GET", relayproto.PathMe, ctlKeyA, nil)
	if meResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v2/me answered %d %s", meResp.StatusCode, meBody)
	}
	legs, err := client.FaultyRelayLegs(ctx)
	if err != nil {
		t.Fatalf("FaultyRelayLegs: %v", err)
	}
	var kinds []string
	for _, leg := range legs.Legs {
		kinds = append(kinds, leg.Kind+"/"+leg.Answer)
	}
	if !containsString(kinds, "info/200") || !containsString(kinds, "me/200") {
		t.Fatalf("legs = %v, want the info and me requests", kinds)
	}

	if err := client.StopFaultyRelay(ctx); err != nil {
		t.Fatalf("stopping the faulty relay: %v", err)
	}
	if _, err := client.FaultyRelayLegs(ctx); err == nil {
		t.Fatal("reading the legs after Stop succeeded")
	}

	// Without a certificate the relay serves plain HTTP/1.1.
	plain := startCtlFaultyRelayPlain(t, client)
	plainRelay := newCtlRelay(t, plain, nil)
	resp, body = plainRelay.request("GET", relayproto.PathInfo, "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v2/info over plain HTTP answered %d %s", resp.StatusCode, body)
	}
	if err := client.StopFaultyRelay(ctx); err != nil {
		t.Fatalf("stopping the plain faulty relay: %v", err)
	}

	// The address the relay states is the one the request names.
	const stated = "relay.example.net:443"
	withAddress := startCtlFaultyRelay(t, client, ctl.FaultyRelayStartRequest{CertPEM: certPEM, KeyPEM: keyPEM, Address: stated})
	probe, err := client.ProbeRelay(ctx, ctl.RelayProbeRequest{
		Addr:       withAddress.Addr,
		RootCAsPEM: certPEM,
		APIKey:     ctlKeyA,
		TimeoutMS:  5000,
	})
	if err != nil {
		t.Fatalf("ProbeRelay: %v", err)
	}
	if probe.HandshakeErr != "" {
		t.Fatalf("handshake error: %s", probe.HandshakeErr)
	}
	if probe.Address != stated {
		t.Fatalf("stated address = %q, want %q", probe.Address, stated)
	}
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

// TestCtlFaultyRelayJoinTo drives JoinTo through the control client: a dial of
// one id joins another id's registration, and removing the rule stops it.
func TestCtlFaultyRelayJoinTo(t *testing.T) {
	_, client := newTestAgent(t)
	addr := startCtlFaultyRelayTLS(t, client)

	target := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Identity: "ctl", Addr: addr, Kind: "register", APIKey: ctlKeyA,
		ClaimedID: ctlTargetID, AutoAccept: true, BoundMS: 5000,
	})
	if target.Answer.Kind != "registered" {
		t.Fatalf("target answer = %+v, want registered", target.Answer)
	}

	ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "join_to", DialID: ctlAliasID, TargetID: ctlTargetID})
	dial := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "dial", APIKey: ctlKeyB, DialID: ctlAliasID, BoundMS: 5000,
	})
	if dial.Answer.Kind != "joined" {
		t.Fatalf("dial answer = %+v, want joined", dial.Answer)
	}

	ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "join_to", DialID: ctlAliasID})
	gone := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "dial", APIKey: ctlKeyB, DialID: ctlAliasID, BoundMS: 5000,
	})
	if gone.Answer.Kind != "refused" || gone.Answer.Reason != string(relayproto.CodeTargetNotRegistered) {
		t.Fatalf("dial after removing join_to = %+v, want a %s refusal", gone.Answer, relayproto.CodeTargetNotRegistered)
	}
}

// TestCtlFaultyRelayTamper drives Tamper through the control client: the byte
// at the offset is flipped in the dialer-to-target direction.
func TestCtlFaultyRelayTamper(t *testing.T) {
	_, client := newTestAgent(t)
	addr := startCtlFaultyRelayPlain(t, client)

	ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "tamper", Offset: 2})
	relay := newCtlRelay(t, addr, nil)
	dial, target := relay.join(ctlKeyB, ctlKeyA, ctlTargetID)
	payload := []byte{0, 1, 2, 3, 4}
	if err := dial.WriteBinary(payload); err != nil {
		t.Fatalf("writing on the dial connection: %v", err)
	}
	got := readCtlDataFrame(t, target)
	want := []byte{0, 1, 2 ^ 0xff, 3, 4}
	if !bytes.Equal(got, want) {
		t.Fatalf("tampered payload = %v, want %v", got, want)
	}

	ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "tamper", Offset: -1})
	plainDial, plainTarget := relay.join(ctlKeyB, ctlKeyA, ctlTargetID)
	if err := plainDial.WriteBinary(payload); err != nil {
		t.Fatalf("writing on a connection after turning tampering off: %v", err)
	}
	got = readCtlDataFrame(t, plainTarget)
	if !bytes.Equal(got, payload) {
		t.Fatalf("payload after turning tampering off = %v, want %v", got, payload)
	}
}

// TestCtlFaultyRelayRefuseAndRedirect drives Refuse and Redirect through the
// control client.
func TestCtlFaultyRelayRefuseAndRedirect(t *testing.T) {
	_, client := newTestAgent(t)
	addr := startCtlFaultyRelayPlain(t, client)
	relay := newCtlRelay(t, addr, nil)

	ctlControl(t, client, ctl.FaultyRelayControlRequest{
		Op: "refuse", Endpoint: "all", Code: string(relayproto.CodeUnsupportedVersion), Supported: []int{3},
	})
	resp, body := relay.request("GET", relayproto.PathInfo, "", nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /v2/info under the all rule answered %d %s", resp.StatusCode, body)
	}
	var errBody relayproto.ErrorBody
	if err := json.Unmarshal(body, &errBody); err != nil {
		t.Fatalf("decoding the refusal: %v", err)
	}
	if errBody.Error.Code != relayproto.CodeUnsupportedVersion || len(errBody.Error.Supported) != 1 || errBody.Error.Supported[0] != 3 {
		t.Fatalf("refusal = %+v, want unsupported_version with supported [3]", errBody.Error)
	}
	ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "refuse", Endpoint: "all"})

	resp, body = relay.request("GET", relayproto.PathInfo, "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v2/info after removing the rule answered %d %s", resp.StatusCode, body)
	}

	ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "redirect", Endpoint: "info", Location: "https://elsewhere.example/v2/info"})
	resp, body = relay.request("GET", relayproto.PathInfo, "", nil)
	if resp.StatusCode != http.StatusTemporaryRedirect {
		t.Fatalf("GET /v2/info under the redirect answered %d %s", resp.StatusCode, body)
	}
	if got := resp.Header.Get("Location"); got != "https://elsewhere.example/v2/info" {
		t.Fatalf("Location = %q, want the stated target", got)
	}
	ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "redirect", Endpoint: "info"})
	resp, _ = relay.request("GET", relayproto.PathInfo, "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v2/info after removing the redirect answered %d", resp.StatusCode)
	}
}

// TestCtlFaultyRelayEndpoints drives Endpoints through the control client: with
// only an unknown protocol stated a dial has no endpoint to join.
func TestCtlFaultyRelayEndpoints(t *testing.T) {
	_, client := newTestAgent(t)
	addr := startCtlFaultyRelayTLS(t, client)
	openCtlRegister(t, client, addr, ctlTargetID)

	ctlControl(t, client, ctl.FaultyRelayControlRequest{
		Op: "endpoints", Endpoints: []ctl.FaultyEndpoint{{Protocol: "unknown", URL: "wss://relay.example.net/v2/connect"}},
	})
	broken := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "dial", APIKey: ctlKeyB, DialID: ctlTargetID, BoundMS: 5000,
	})
	if broken.Answer.Kind == "joined" {
		t.Fatalf("dial answer = %+v, want it to fail for a relay stating no websocket endpoint", broken.Answer)
	}

	ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "endpoints"})
	joined := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "dial", APIKey: ctlKeyB, DialID: ctlTargetID, BoundMS: 5000,
	})
	if joined.Answer.Kind != "joined" {
		t.Fatalf("dial answer after restoring the default = %+v, want joined", joined.Answer)
	}
}

// TestCtlFaultyRelayStateValues drives StateValues through the control client.
func TestCtlFaultyRelayStateValues(t *testing.T) {
	_, client := newTestAgent(t)
	addr := startCtlFaultyRelayPlain(t, client)
	relay := newCtlRelay(t, addr, nil)

	const user = "relaystate"
	const stated = "relay.example.net:443"
	ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "state_values", User: user, Address: stated})
	_, body := relay.request("GET", relayproto.PathMe, ctlKeyA, nil)
	me, err := relayproto.DecodeMe(body)
	if err != nil {
		t.Fatalf("decoding /v2/me: %v", err)
	}
	if me.User != user || me.Address != stated {
		t.Fatalf("me = user %q address %q, want %q and %q", me.User, me.Address, user, stated)
	}
	ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "state_values"})
	_, body = relay.request("GET", relayproto.PathMe, ctlKeyA, nil)
	me, err = relayproto.DecodeMe(body)
	if err != nil {
		t.Fatalf("decoding /v2/me after restoring: %v", err)
	}
	if me.User != "faulty" {
		t.Fatalf("user after restoring = %q, want faulty", me.User)
	}
}

// TestCtlFaultyRelayFreshDialerTags drives FreshDialerTags through the control
// client: two dials under one key carry two tags, and one tag with it off.
func TestCtlFaultyRelayFreshDialerTags(t *testing.T) {
	_, client := newTestAgent(t)
	addr := startCtlFaultyRelayTLS(t, client)
	target := openCtlRegister(t, client, addr, ctlTargetID)

	ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "fresh_dialer_tags", On: true})
	for i := 0; i < 2; i++ {
		openCtlLeg(t, client, ctl.RelayClientOpenRequest{
			Addr: addr, Kind: "dial", APIKey: ctlKeyB, DialID: ctlTargetID, BoundMS: 5000,
		})
	}
	tags := ctlDialTags(t, client, target.Leg, 2)
	if tags[0] == tags[1] {
		t.Fatalf("dialer tags = %v, want two different tags", tags)
	}

	ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "fresh_dialer_tags"})
	for i := 0; i < 2; i++ {
		openCtlLeg(t, client, ctl.RelayClientOpenRequest{
			Addr: addr, Kind: "dial", APIKey: ctlKeyB, DialID: ctlTargetID, BoundMS: 5000,
		})
	}
	tags = ctlDialTags(t, client, target.Leg, 4)
	if tags[2] != tags[3] {
		t.Fatalf("dialer tags = %v, want the last two equal with fresh tags off", tags)
	}
}

// TestCtlFaultyRelayCloseAtAccept drives CloseAtAccept through the control
// client.
func TestCtlFaultyRelayCloseAtAccept(t *testing.T) {
	_, client := newTestAgent(t)
	addr := startCtlFaultyRelayTLS(t, client)

	ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "close_at_accept", On: true})
	closed := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "none", BoundMS: 5000,
	})
	if closed.Answer.Kind != "closed" {
		t.Fatalf("none leg answer = %+v, want closed", closed.Answer)
	}
	ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "close_at_accept"})
	registered := openCtlRegister(t, client, addr, ctlTargetID)
	if registered.Answer.Kind != "registered" {
		t.Fatalf("registration after turning close_at_accept off = %+v, want registered", registered.Answer)
	}
}

// TestCtlFaultyRelaySupersedeAndRegistered drives Supersede and Registered
// through the control client.
func TestCtlFaultyRelaySupersedeAndRegistered(t *testing.T) {
	_, client := newTestAgent(t)
	addr := startCtlFaultyRelayTLS(t, client)
	target := openCtlRegister(t, client, addr, ctlTargetID)

	if result := ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "registered", ID: ctlTargetID}); !result.OK {
		t.Fatal("registered = false with a current registration")
	}
	if result := ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "supersede", ID: ctlTargetID}); !result.OK {
		t.Fatal("supersede = false with a current registration")
	}
	event := waitCtlEvent(t, client, target.Leg, "superseded")
	if event.Kind != "superseded" {
		t.Fatalf("event = %+v, want superseded", event)
	}
	if result := ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "registered", ID: ctlTargetID}); result.OK {
		t.Fatal("registered = true after the registration was superseded")
	}
}

// TestCtlFaultyRelayInvalidateKey drives InvalidateKey through the control
// client.
func TestCtlFaultyRelayInvalidateKey(t *testing.T) {
	_, client := newTestAgent(t)
	addr := startCtlFaultyRelayTLS(t, client)
	target := openCtlRegister(t, client, addr, ctlTargetID)

	if result := ctlControl(t, client, ctl.FaultyRelayControlRequest{Op: "invalidate_key", APIKey: ctlKeyA, Code: string(relayproto.CodeKeyRevoked)}); !result.OK {
		t.Fatal("invalidate_key = false for a key a registration presented")
	}
	event := waitCtlEvent(t, client, target.Leg, "key_invalid")
	if event.Code != string(relayproto.CodeKeyRevoked) {
		t.Fatalf("key_invalid code = %q, want %q", event.Code, relayproto.CodeKeyRevoked)
	}
	refused := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "request", BoundMS: 5000,
		Request: &ctl.RelayClientRequest{
			Method: "GET", Path: relayproto.PathMe,
			Header: map[string]string{"Authorization": "Bearer " + ctlKeyA},
		},
	})
	if refused.Answer.Kind != "refused" || refused.Answer.Reason != string(relayproto.CodeKeyRevoked) {
		t.Fatalf("request with the invalidated key = %+v, want a %s refusal", refused.Answer, relayproto.CodeKeyRevoked)
	}
}

// TestCtlFaultyRelayCloseRelayed drives CloseRelayed through the control client.
func TestCtlFaultyRelayCloseRelayed(t *testing.T) {
	_, client := newTestAgent(t)
	addr := startCtlFaultyRelayTLS(t, client)
	target := openCtlRegister(t, client, addr, ctlTargetID)
	dial := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "dial", APIKey: ctlKeyB, DialID: ctlTargetID, BoundMS: 5000,
	})
	if dial.Answer.Kind != "joined" {
		t.Fatalf("dial answer = %+v, want joined", dial.Answer)
	}
	// The relay registers the relayed connection only once the registration's
	// automatic accept leg holds.
	waitCtlAcceptedDial(t, client, target.Leg)
	result := ctlControl(t, client, ctl.FaultyRelayControlRequest{
		Op: "close_relayed", ID: ctlTargetID, CloseCode: uint16(relayproto.CloseRelayStopping),
	})
	if result.Count != 1 {
		t.Fatalf("close_relayed closed %d connections, want 1", result.Count)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		events := ctlLegEvents(t, client, dial.Leg)
		if events.Closed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the relayed connection did not close: %+v", events)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestCtlFaultyRelayUnknownControl checks that an unknown control is answered as
// an error.
func TestCtlFaultyRelayUnknownControl(t *testing.T) {
	_, client := newTestAgent(t)
	startCtlFaultyRelayTLS(t, client)
	if _, err := client.FaultyRelayControl(context.Background(), ctl.FaultyRelayControlRequest{Op: "bogus"}); err == nil {
		t.Fatal("an unknown control succeeded")
	}
}

// openCtlRegister registers id with AutoAccept through the control client.
func openCtlRegister(t *testing.T, client *ctl.Client, addr, id string) ctl.RelayClientOpenResult {
	t.Helper()
	opened := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Identity: "ctl", Addr: addr, Kind: "register", APIKey: ctlKeyA,
		ClaimedID: id, AutoAccept: true, BoundMS: 5000,
	})
	if opened.Answer.Kind != "registered" {
		t.Fatalf("registration answer = %+v, want registered", opened.Answer)
	}
	return opened
}

// openCtlLeg opens one leg through the control client.
func openCtlLeg(t *testing.T, client *ctl.Client, req ctl.RelayClientOpenRequest) ctl.RelayClientOpenResult {
	t.Helper()
	opened, err := client.RelayClientOpen(context.Background(), req)
	if err != nil {
		t.Fatalf("RelayClientOpen(%s): %v", req.Kind, err)
	}
	return opened
}

func ctlLegEvents(t *testing.T, client *ctl.Client, leg string) ctl.RelayClientEventsResult {
	t.Helper()
	events, err := client.RelayClientEvents(context.Background(), ctl.RelayClientEventsRequest{Leg: leg})
	if err != nil {
		t.Fatalf("RelayClientEvents(%s): %v", leg, err)
	}
	return events
}

// waitCtlAcceptedDial waits for the first dial event on leg that reports its
// accept leg, and returns it.
func waitCtlAcceptedDial(t *testing.T, client *ctl.Client, leg string) ctl.RelayClientEvent {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		for _, event := range ctlLegEvents(t, client, leg).Events {
			if event.Kind != "dial" {
				continue
			}
			if event.AcceptErr != "" {
				t.Fatalf("dial event = %+v, want an accepted leg", event)
			}
			if event.AcceptLeg != "" {
				return event
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("leg %s received no accepted dial event within 5s", leg)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitCtlEvent waits for the first event of the wanted kind on leg.
func waitCtlEvent(t *testing.T, client *ctl.Client, leg, kind string) ctl.RelayClientEvent {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		for _, event := range ctlLegEvents(t, client, leg).Events {
			if event.Kind == kind {
				return event
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("leg %s received no %s event within 5s", leg, kind)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// ctlDialTags waits until leg has received want dial events and returns their
// dialer tags.
func ctlDialTags(t *testing.T, client *ctl.Client, leg string, want int) []string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var tags []string
		for _, event := range ctlLegEvents(t, client, leg).Events {
			if event.Kind == "dial" {
				tags = append(tags, event.DialerTag)
			}
		}
		if len(tags) >= want {
			return tags
		}
		if time.Now().After(deadline) {
			t.Fatalf("leg %s received %d dial events within 5s, want %d", leg, len(tags), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
