package harness

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/relayaddr"
	"github.com/wangzw/peers/relayproto"
	"github.com/wangzw/peers/test/e2e/node"
)

// relayToolsAPIKey is a well-formed relay API key the faulty relay accepts.
const relayToolsAPIKey = "prk_000g40r40m30e209185gr38e1w8124gk2gahc5rr34d1p70x3rfg"

// relayToolsAPIKey2 is a second well-formed key, for invalidation.
const relayToolsAPIKey2 = "prk_111g40r40m30e209185gr38e1w8124gk2gahc5rr34d1p70x3rfg"

// relayToolsStartHTTPS starts a faulty relay on the cluster's node over HTTPS
// with a leaf issued from the cluster's authority for 127.0.0.1.
func relayToolsStartHTTPS(t *testing.T, c *Cluster) *FaultyRelay {
	t.Helper()
	leaf, err := c.CA(t).Issue(node.LeafOptions{Hosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatalf("issuing the faulty relay certificate: %v", err)
	}
	return c.StartFaultyRelay(t, "router", FaultyRelaySpec{
		Listen:  "127.0.0.1:0",
		CertPEM: leaf.CertPEM,
		KeyPEM:  leaf.KeyPEM,
	})
}

// relayToolsProbe probes the faulty relay over HTTPS, trusting the cluster's
// authority.
func relayToolsProbe(t *testing.T, c *Cluster, f *FaultyRelay, p RelayProbe) RelayProbeResult {
	t.Helper()
	p.Addr = f.Addr()
	p.RootCAsPEM = c.CA(t).CertPEM()
	if p.Timeout == 0 {
		p.Timeout = 10 * time.Second
	}
	return c.ProbeRelay(t, "router", p)
}

// relayToolsID returns a rendezvous id of the wire form, one letter repeated
// to the id length.
func relayToolsID(letter string) string { return strings.Repeat(letter, relayaddr.IDLength) }

// relayToolsRegister opens a registration leg and fails the test unless the
// relay registers it.
func relayToolsRegister(t *testing.T, c *Cluster, f *FaultyRelay, identity, claimedID, key string, autoAccept bool) RelayClientLeg {
	t.Helper()
	leg := c.RelayClientOpen(t, "router", RelayClientLegSpec{
		Identity:   identity,
		Addr:       f.Addr(),
		Kind:       "register",
		APIKey:     key,
		ClaimedID:  claimedID,
		AutoAccept: autoAccept,
		Bound:      10 * time.Second,
	})
	if leg.Answer.Kind != "registered" {
		t.Fatalf("registration answered %q (%s), want registered", leg.Answer.Kind, leg.Answer.Reason)
	}
	return leg
}

// relayToolsDial opens a dial leg and fails the test unless the relay joins it.
func relayToolsDial(t *testing.T, c *Cluster, f *FaultyRelay, dialID string) RelayClientLeg {
	t.Helper()
	leg := c.RelayClientOpen(t, "router", RelayClientLegSpec{
		Addr:   f.Addr(),
		Kind:   "dial",
		APIKey: relayToolsAPIKey,
		DialID: dialID,
		Bound:  10 * time.Second,
	})
	if leg.Answer.Kind != "joined" {
		t.Fatalf("dial answered %q (%s), want joined", leg.Answer.Kind, leg.Answer.Reason)
	}
	return leg
}

// relayToolsWait polls cond until it holds or the bound expires.
func relayToolsWait(t *testing.T, what string, bound time.Duration, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		ok, state := cond()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s: %s", what, state)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// relayToolsAcceptLeg returns the accept leg a registration opened for its
// latest dial event.
func relayToolsAcceptLeg(t *testing.T, c *Cluster, registration string) string {
	t.Helper()
	var acceptLeg string
	relayToolsWait(t, "the registration to open an accept leg", 5*time.Second, func() (bool, string) {
		for _, event := range c.RelayClientEvents(t, "router", registration).Events {
			if event.Kind == "dial" && event.AcceptLeg != "" {
				acceptLeg = event.AcceptLeg
			}
		}
		if acceptLeg == "" {
			return false, "no dial event with an accept leg"
		}
		return true, ""
	})
	return acceptLeg
}

// TestRelayToolsFaultyRelayOverHTTPS drives the probe and the scripted client
// against a faulty relay over HTTPS and relays bytes between a dial and its
// auto-accepted target.
func TestRelayToolsFaultyRelayOverHTTPS(t *testing.T) {
	c, _ := newForwardCluster(t)
	f := relayToolsStartHTTPS(t, c)

	info := relayToolsProbe(t, c, f, RelayProbe{})
	if info.HandshakeErr != "" {
		t.Fatalf("the probe did not verify the faulty relay: %s", info.HandshakeErr)
	}
	if info.ALPN != "http/1.1" {
		t.Errorf("the probe negotiated ALPN %q, want http/1.1", info.ALPN)
	}
	if info.Answer != "ok" {
		t.Fatalf("GET /v2/info answered %q, want ok", info.Answer)
	}
	if len(info.Versions) != 1 || info.Versions[0] != relayproto.Version {
		t.Errorf("GET /v2/info returned versions %v, want [%d]", info.Versions, relayproto.Version)
	}
	if info.Fingerprint != "" {
		t.Errorf("the version 2 probe reported fingerprint %q, want the retained field left empty", info.Fingerprint)
	}

	me := relayToolsProbe(t, c, f, RelayProbe{APIKey: relayToolsAPIKey})
	if me.Answer != "ok" || me.User != "faulty" || me.KeyID != relayToolsAPIKey[4:12] {
		t.Fatalf("GET /v2/me answered %q for user %q key id %q, want ok for faulty %q", me.Answer, me.User, me.KeyID, relayToolsAPIKey[4:12])
	}
	keyOnly := relayToolsProbe(t, c, f, RelayProbe{APIKey: relayToolsAPIKey, DialID: relayToolsID("d"), KeyOnly: true})
	if keyOnly.Answer != "ok" || keyOnly.User != "faulty" {
		t.Fatalf("KeyOnly with a dial id answered %q for user %q, want GET /v2/me", keyOnly.Answer, keyOnly.User)
	}

	fingerprint := c.RelayClientIdentity(t, "router", "tools")
	if len(fingerprint) != 64 || strings.ToLower(fingerprint) != fingerprint {
		t.Errorf("identity fingerprint = %q, want 64 lowercase hexadecimal digits", fingerprint)
	}

	registration := relayToolsRegister(t, c, f, "tools", relayToolsID("a"), relayToolsAPIKey, true)
	dial := relayToolsDial(t, c, f, relayToolsID("a"))
	acceptLeg := relayToolsAcceptLeg(t, c, registration.Leg)

	c.RelayClientPump(t, "router", dial.Leg, RelayClientPumpSpec{Duration: 100 * time.Millisecond})
	if stats := c.RelayClientStats(t, "router", dial.Leg); stats.BytesWritten == 0 {
		t.Errorf("the dial leg wrote no bytes")
	}
	relayToolsWait(t, "the accept leg to read the pumped bytes", 5*time.Second, func() (bool, string) {
		if stats := c.RelayClientStats(t, "router", acceptLeg); stats.BytesRead > 0 {
			return true, ""
		}
		return false, "the accept leg read no bytes"
	})

	if closed := f.CloseRelayed(t, relayToolsID("a"), relayproto.ClosePeerClosed); closed != 1 {
		t.Errorf("CloseRelayed closed %d relayed connections, want 1", closed)
	}

	c.RelayClientClose(t, "router", dial.Leg)
	c.RelayClientClose(t, "router", acceptLeg)
	c.RelayClientClose(t, "router", registration.Leg)
}

// TestRelayToolsFaultyRelayOverPlainHTTP starts the faulty relay without a
// certificate and reads GET /v2/info from it over plain HTTP.
func TestRelayToolsFaultyRelayOverPlainHTTP(t *testing.T) {
	c, _ := newForwardCluster(t)
	f := c.StartFaultyRelay(t, "router", FaultyRelaySpec{Listen: "127.0.0.1:0"})

	status, body := relayToolsHTTPGet(t, f.Addr(), relayproto.PathInfo)
	if status != http.StatusOK {
		t.Fatalf("GET /v2/info answered %d %q, want 200", status, body)
	}
	if !strings.Contains(body, fmt.Sprintf(`"versions":[%d]`, relayproto.Version)) {
		t.Errorf("GET /v2/info body = %q, want versions [%d]", body, relayproto.Version)
	}

	legs := f.Legs(t)
	if len(legs) != 1 || legs[0].Kind != "info" || legs[0].Answer != "200" {
		t.Errorf("legs = %+v, want one info leg answered 200", legs)
	}
}

// TestRelayToolsFaultyRelayBehindGateway starts the faulty relay behind a test
// gateway and reaches it through the gateway.
func TestRelayToolsFaultyRelayBehindGateway(t *testing.T) {
	c, _ := newForwardCluster(t)
	listen, port, err := reservePort(currentOwner())
	if err != nil {
		t.Fatalf("reserving the gateway address: %v", err)
	}
	t.Cleanup(func() { releasePorts([]int{port}, currentOwner()) })
	leaf, err := c.CA(t).Issue(node.LeafOptions{Hosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatalf("issuing the gateway certificate: %v", err)
	}
	f := c.StartFaultyRelay(t, "router", FaultyRelaySpec{
		Listen:  listen,
		CertPEM: leaf.CertPEM,
		KeyPEM:  leaf.KeyPEM,
		Address: listen,
		Gateway: true,
	})
	if f.Gateway() == nil {
		t.Fatalf("Gateway() = nil, want the test gateway in front of the relay")
	}
	if f.Addr() != f.Gateway().Addr() {
		t.Fatalf("Addr() = %q, want the gateway address %q", f.Addr(), f.Gateway().Addr())
	}

	res := relayToolsProbe(t, c, f, RelayProbe{})
	if res.HandshakeErr != "" {
		t.Fatalf("the probe did not verify the gateway's leaf: %s", res.HandshakeErr)
	}
	if res.Answer != "ok" {
		t.Fatalf("GET /v2/info through the gateway answered %q, want ok", res.Answer)
	}

	other, err := node.NewTestCA()
	if err != nil {
		t.Fatalf("creating another authority: %v", err)
	}
	untrusted := c.ProbeRelay(t, "router", RelayProbe{Addr: f.Addr(), RootCAsPEM: other.CertPEM(), Timeout: 10 * time.Second})
	relayToolsWantCertFailure(t, "the probe against another authority", untrusted.HandshakeErr)
	selfSigned := c.ProbeRelay(t, "router", RelayProbe{Addr: f.Addr(), RootCAsPEM: other.CertPEM(), TrustSelfSigned: true, Timeout: 10 * time.Second})
	relayToolsWantCertFailure(t, "the probe with the self-signed rule against an authority-issued leaf", selfSigned.HandshakeErr)

	relayToolsRegister(t, c, f, "tools-gateway", relayToolsID("h"), relayToolsAPIKey, false)
	registrations := 0
	for _, line := range f.Gateway().RequestLines(t) {
		if strings.Contains(line, "POST "+relayproto.PathRegistrations) {
			registrations++
		}
	}
	if registrations == 0 {
		t.Errorf("the gateway's request lines %v hold no registration", f.Gateway().RequestLines(t))
	}
}

// TestRelayToolsFaultyRelayControls drives every control through the harness
// and checks the effect each one has on the relay.
func TestRelayToolsFaultyRelayControls(t *testing.T) {
	c, _ := newForwardCluster(t)
	f := relayToolsStartHTTPS(t, c)
	target := relayToolsRegister(t, c, f, relayToolsID("a"), relayToolsID("b"), relayToolsAPIKey, true)

	f.JoinTo(t, relayToolsID("c"), relayToolsID("b"))
	mapped := relayToolsDial(t, c, f, relayToolsID("c"))
	c.RelayClientClose(t, "router", mapped.Leg)
	f.JoinTo(t, relayToolsID("c"), "")
	unmapped := c.RelayClientOpen(t, "router", RelayClientLegSpec{
		Addr: f.Addr(), Kind: "dial", APIKey: relayToolsAPIKey, DialID: relayToolsID("c"), Bound: 10 * time.Second,
	})
	if unmapped.Answer.Kind != "refused" || unmapped.Answer.Reason != string(relayproto.CodeTargetNotRegistered) {
		t.Errorf("the dial past a removed JoinTo rule answered %q (%s), want refused target_not_registered", unmapped.Answer.Kind, unmapped.Answer.Reason)
	}

	// The byte flip itself is proven by the node tests; here the wrapper must
	// pass the offset it was given to the relay.
	f.Tamper(t, 0)
	if f.lastControl.Op != "tamper" || f.lastControl.Offset != 0 {
		t.Errorf("Tamper(0) sent %+v, want op tamper offset 0", f.lastControl)
	}
	f.Tamper(t, -1)
	if f.lastControl.Op != "tamper" || f.lastControl.Offset != -1 {
		t.Errorf("Tamper(-1) sent %+v, want op tamper offset -1", f.lastControl)
	}

	f.RefuseEndpoint(t, "info", FaultyRefusal{Code: string(relayproto.CodeUnsupportedVersion), Supported: []int{3}, Status: http.StatusNotFound})
	refused := relayToolsProbe(t, c, f, RelayProbe{})
	if refused.Answer != string(relayproto.CodeUnsupportedVersion) || refused.Status != http.StatusNotFound {
		t.Errorf("the refused GET /v2/info answered %q with status %d, want unsupported_version 404", refused.Answer, refused.Status)
	}
	f.RefuseEndpoint(t, "info", FaultyRefusal{})
	if removed := relayToolsProbe(t, c, f, RelayProbe{}); removed.Answer != "ok" {
		t.Errorf("the removed refusal still answered %q", removed.Answer)
	}

	f.Redirect(t, "info", "https://elsewhere.example/v2/info")
	redirected := relayToolsProbe(t, c, f, RelayProbe{})
	if redirected.Status != http.StatusTemporaryRedirect {
		t.Errorf("the redirected GET /v2/info answered status %d, want 307", redirected.Status)
	}
	if location := relayToolsHTTPSLocation(t, f.Addr(), relayproto.PathInfo); location != "https://elsewhere.example/v2/info" {
		t.Errorf("the redirected GET /v2/info carried Location %q, want the Redirect target", location)
	}
	f.Redirect(t, "info", "")

	f.Endpoints(t, []FaultyEndpoint{{Protocol: "unknown", URL: "wss://elsewhere.example/v2/connect"}})
	noEndpoint := c.RelayClientOpen(t, "router", RelayClientLegSpec{
		Addr: f.Addr(), Kind: "dial", APIKey: relayToolsAPIKey, DialID: relayToolsID("b"), Bound: 10 * time.Second,
	})
	if noEndpoint.Answer.Kind != "answered" {
		t.Errorf("the dial with only an unknown endpoint answered %q, want answered", noEndpoint.Answer.Kind)
	}
	f.Endpoints(t, nil)

	stateTarget := relayToolsRegister(t, c, f, relayToolsID("s"), relayToolsID("s"), relayToolsAPIKey, false)
	// A dial id the scripted client accepts (22 base64url characters); the node
	// tests prove any stated value reaches the wire.
	statedOverride := strings.Repeat("A", 22)
	f.StateValues(t, FaultyValues{User: "tools-user", Address: "127.0.0.1:17444", DialID: statedOverride})
	stated := relayToolsProbe(t, c, f, RelayProbe{APIKey: relayToolsAPIKey})
	if stated.User != "tools-user" || stated.Address != "127.0.0.1:17444" {
		t.Errorf("GET /v2/me stated user %q address %q, want the values StateValues set", stated.User, stated.Address)
	}
	statedDial := c.RelayClientOpen(t, "router", RelayClientLegSpec{
		Addr: f.Addr(), Kind: "dial", APIKey: relayToolsAPIKey, DialID: relayToolsID("s"), Bound: 2 * time.Second,
	})
	var statedDialID string
	relayToolsWait(t, "the target to record a dial event carrying the stated dial id", 5*time.Second, func() (bool, string) {
		events := c.RelayClientEvents(t, "router", stateTarget.Leg).Events
		for _, event := range events {
			if event.Kind == "dial" && event.DialID != "" {
				statedDialID = event.DialID
			}
		}
		return statedDialID != "", fmt.Sprintf("events: %+v", events)
	})
	if statedDialID != statedOverride {
		t.Errorf("the dial event carried dial id %q, want the StateValues override %q", statedDialID, statedOverride)
	}
	c.RelayClientClose(t, "router", statedDial.Leg)
	c.RelayClientClose(t, "router", stateTarget.Leg)
	f.StateValues(t, FaultyValues{})

	f.FreshDialerTags(t, true)
	fresh := []string{relayToolsDialTag(t, c, f, target.Leg), relayToolsDialTag(t, c, f, target.Leg)}
	if fresh[0] == fresh[1] {
		t.Errorf("two dials under FreshDialerTags(true) carried the same tag %q", fresh[0])
	}
	f.FreshDialerTags(t, false)
	fixed := []string{relayToolsDialTag(t, c, f, target.Leg), relayToolsDialTag(t, c, f, target.Leg)}
	if fixed[0] != fixed[1] {
		t.Errorf("two dials with FreshDialerTags(false) carried tags %q and %q, want one tag", fixed[0], fixed[1])
	}

	f.CloseAtAccept(t, true)
	res := relayToolsProbe(t, c, f, RelayProbe{})
	if res.HandshakeErr == "" {
		t.Errorf("the probe completed a handshake while CloseAtAccept was on")
	} else if strings.HasPrefix(res.HandshakeErr, "dial ") {
		t.Errorf("CloseAtAccept failed the dial rather than closing at accept: %s", res.HandshakeErr)
	} else if !relayToolsPeerClosed(res.HandshakeErr) {
		t.Errorf("CloseAtAccept failed the handshake for a reason other than the peer closing it: %s", res.HandshakeErr)
	}
	f.CloseAtAccept(t, false)

	superseded := relayToolsRegister(t, c, f, relayToolsID("e"), relayToolsID("e"), relayToolsAPIKey, false)
	if !f.Registered(t, relayToolsID("e")) {
		t.Fatalf("the registration is not open before Supersede")
	}
	if !f.Supersede(t, relayToolsID("e")) {
		t.Errorf("Supersede reported no registration")
	}
	if f.Registered(t, relayToolsID("e")) {
		t.Errorf("the registration stayed open after Supersede")
	}
	c.RelayClientClose(t, "router", superseded.Leg)

	invalidated := relayToolsRegister(t, c, f, relayToolsID("f"), relayToolsID("f"), relayToolsAPIKey2, false)
	if !f.InvalidateKey(t, relayToolsAPIKey2, relayproto.CodeKeyRevoked) {
		t.Errorf("InvalidateKey reported the key was never presented")
	}
	relayToolsWait(t, "the registration to record key_invalid", 5*time.Second, func() (bool, string) {
		for _, event := range c.RelayClientEvents(t, "router", invalidated.Leg).Events {
			if event.Kind == "key_invalid" && event.Code == string(relayproto.CodeKeyRevoked) {
				return true, ""
			}
		}
		return false, "no key_invalid event"
	})
	afterInvalid := c.RelayClientOpen(t, "router", RelayClientLegSpec{
		Identity: relayToolsID("g"), Addr: f.Addr(), Kind: "register", APIKey: relayToolsAPIKey2, ClaimedID: relayToolsID("g"), Bound: 10 * time.Second,
	})
	if afterInvalid.Answer.Kind != "refused" || afterInvalid.Answer.Reason != string(relayproto.CodeKeyRevoked) {
		t.Errorf("a registration with the invalidated key answered %q (%s), want refused key_revoked", afterInvalid.Answer.Kind, afterInvalid.Answer.Reason)
	}

	c.RelayClientClose(t, "router", target.Leg)
}

// relayToolsDialTag opens a dial leg, returns the dialer tag of the dial event
// it produced and closes both legs it opened.
func relayToolsDialTag(t *testing.T, c *Cluster, f *FaultyRelay, registration string) string {
	t.Helper()
	dial := relayToolsDial(t, c, f, relayToolsID("b"))
	acceptLeg := relayToolsAcceptLeg(t, c, registration)
	var tag string
	events := c.RelayClientEvents(t, "router", registration).Events
	for _, event := range events {
		if event.Kind == "dial" && event.DialerTag != "" {
			tag = event.DialerTag
		}
	}
	if tag == "" {
		t.Fatalf("the dial event carried no dialer tag")
	}
	c.RelayClientClose(t, "router", dial.Leg)
	c.RelayClientClose(t, "router", acceptLeg)
	return tag
}

// relayToolsHTTPGet sends one plain HTTP GET and returns the status and body.
func relayToolsHTTPGet(t *testing.T, addr, path string) (int, string) {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dialing %s: %v", addr, err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n", path, addr); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("reading the answer: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	if err != nil {
		t.Fatalf("reading the answer body: %v", err)
	}
	return resp.StatusCode, string(body)
}

// relayToolsWantCertFailure fails the test unless handshakeErr is a certificate
// verification failure: a dial failure is reported with the same field, so an
// empty error or a dial error must not satisfy a negative certificate check.
func relayToolsWantCertFailure(t *testing.T, what, handshakeErr string) {
	t.Helper()
	if handshakeErr == "" {
		t.Errorf("%s verified the leaf, want a certificate verification failure", what)
		return
	}
	if strings.HasPrefix(handshakeErr, "dial ") {
		t.Errorf("%s failed to dial: %s", what, handshakeErr)
		return
	}
	if !strings.Contains(handshakeErr, "x509") && !strings.Contains(handshakeErr, "certificate") {
		t.Errorf("%s failed for a reason other than certificate verification: %s", what, handshakeErr)
	}
}

// relayToolsPeerClosed reports whether err names the peer closing the
// connection rather than a local dial or setup failure.
func relayToolsPeerClosed(err string) bool {
	for _, mark := range []string{"EOF", "connection reset", "closed"} {
		if strings.Contains(err, mark) {
			return true
		}
	}
	return false
}

// relayToolsHTTPSLocation sends one HTTPS GET to the faulty relay, trusting its
// certificate, and returns the Location header of the answer.
func relayToolsHTTPSLocation(t *testing.T, addr, path string) string {
	t.Helper()
	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dialing %s: %v", addr, err)
	}
	_ = raw.SetDeadline(time.Now().Add(5 * time.Second))
	conn := tls.Client(raw, &tls.Config{
		MinVersion:         tls.VersionTLS13,
		NextProtos:         []string{"http/1.1"},
		InsecureSkipVerify: true,
	})
	if err := conn.Handshake(); err != nil {
		_ = conn.Close()
		t.Fatalf("the TLS handshake with %s: %v", addr, err)
	}
	defer func() { _ = conn.Close() }()
	req, err := http.NewRequest("GET", "https://"+addr+path, nil)
	if err != nil {
		t.Fatalf("building the request: %v", err)
	}
	req.Header.Set("Connection", "close")
	if err := req.Write(conn); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), req)
	if err != nil {
		t.Fatalf("reading the answer: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.Header.Get("Location")
}

// relayToolsRecorder records the messages a harness method passes to Fatalf and
// panics with relayToolsFatal, which relayToolsFailure recovers.
type relayToolsRecorder struct {
	testing.TB
	mu   sync.Mutex
	msgs []string
}

// relayToolsFatal marks the panic relayToolsRecorder raises.
type relayToolsFatal struct{}

func (r *relayToolsRecorder) Helper() {}

func (r *relayToolsRecorder) Fatalf(format string, args ...any) {
	r.mu.Lock()
	r.msgs = append(r.msgs, fmt.Sprintf(format, args...))
	r.mu.Unlock()
	panic(relayToolsFatal{})
}

func (r *relayToolsRecorder) take() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.msgs) == 0 {
		return ""
	}
	msg := r.msgs[len(r.msgs)-1]
	r.msgs = nil
	return msg
}

// relayToolsFailure runs fn and returns the message it failed the test with.
func relayToolsFailure(t *testing.T, r *relayToolsRecorder, fn func()) string {
	t.Helper()
	func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				if _, ok := recovered.(relayToolsFatal); !ok {
					panic(recovered)
				}
			}
		}()
		fn()
	}()
	return r.take()
}

// TestRelayToolsRetainedVersion1Declarations checks that each retained version
// 1 declaration fails the test with its message.
func TestRelayToolsRetainedVersion1Declarations(t *testing.T) {
	cases := []struct {
		name string
		fn   func(r *relayToolsRecorder)
		want string
	}{
		{
			name: "RelayClientLegSpec.Fingerprint",
			fn: func(r *relayToolsRecorder) {
				(&Cluster{}).RelayClientOpen(r, "router", RelayClientLegSpec{Addr: "127.0.0.1:1", Kind: "none", Fingerprint: "abc"})
			},
			want: "harness: RelayClientLegSpec.Fingerprint is a relay protocol version 1 facility",
		},
		{
			name: "RelayProbe.Fingerprint",
			fn: func(r *relayToolsRecorder) {
				(&Cluster{}).ProbeRelay(r, "router", RelayProbe{Addr: "127.0.0.1:1", Fingerprint: "abc"})
			},
			want: "harness: RelayProbe.Fingerprint is a relay protocol version 1 facility",
		},
		{
			name: "FaultyRelay.Refuse",
			fn: func(r *relayToolsRecorder) {
				(&FaultyRelay{}).Refuse(r, "dial", relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, 0)
			},
			want: "harness: Refuse is a relay protocol version 1 facility",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := &relayToolsRecorder{TB: t}
			if got := relayToolsFailure(t, r, func() { tc.fn(r) }); got != tc.want {
				t.Errorf("failure message = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestRelayToolsRelayClientOperations drives the scripted relay client
// operations the relay scenarios need through the harness.
func TestRelayToolsRelayClientOperations(t *testing.T) {
	c, _ := newForwardCluster(t)
	f := relayToolsStartHTTPS(t, c)

	kept := c.RelayClientOpen(t, "router", RelayClientLegSpec{
		Addr: f.Addr(), Kind: "request", Bound: 5 * time.Second,
		Request: &RelayClientRequest{
			Method: "GET", Path: relayproto.PathMe,
			Header:   map[string]string{"Authorization": "Bearer " + relayToolsAPIKey},
			KeepOpen: true,
		},
	})
	if kept.Answer.Kind != "answered" || kept.Answer.Status != 200 {
		t.Fatalf("request answer = %+v, want answered 200", kept.Answer)
	}
	if got := kept.Answer.Header["Cache-Control"]; len(got) == 0 || got[0] != "no-store" {
		t.Errorf("answer header Cache-Control = %v, want [no-store]", got)
	}
	if len(kept.Answer.Body) == 0 {
		t.Error("the request answer carried no body")
	}
	if c.RelayClientEvents(t, "router", kept.Leg).Closed {
		t.Error("the kept request leg closed")
	}
	c.RelayClientClose(t, "router", kept.Leg)

	nonce := c.RelayClientOpen(t, "router", RelayClientLegSpec{
		Addr: f.Addr(), Kind: "nonce", APIKey: relayToolsAPIKey, Bound: 5 * time.Second,
	})
	if nonce.Answer.Kind != "answered" || nonce.Answer.Status != 201 || nonce.Answer.Nonce == "" {
		t.Fatalf("nonce answer = %+v, want answered 201 with a nonce", nonce.Answer)
	}
	if secrets := c.RelayClientSecrets(t, "router", nonce.Leg); len(secrets.Nonces) != 1 || secrets.Nonces[0] != nonce.Answer.Nonce {
		t.Errorf("secrets nonces = %v, want the reported nonce %q", secrets.Nonces, nonce.Answer.Nonce)
	}

	c.RelayClientIdentity(t, "router", "given")
	registration := c.RelayClientOpen(t, "router", RelayClientLegSpec{
		Identity: "given", Addr: f.Addr(), Kind: "register", APIKey: relayToolsAPIKey,
		ClaimedID: relayToolsID("g"), PublicKey: make([]byte, 32), Nonce: nonce.Answer.Nonce,
		RecordRegistration: true, Bound: 5 * time.Second,
	})
	if registration.Answer.Kind != "registered" {
		t.Fatalf("registration answer = %+v, want registered", registration.Answer)
	}
	recorded := c.RelayClientRegistration(t, "router", registration.Leg)
	if len(recorded) == 0 {
		t.Fatal("the registration leg recorded no request")
	}
	replayed := c.RelayClientOpen(t, "router", RelayClientLegSpec{
		Addr: f.Addr(), Kind: "replay", APIKey: relayToolsAPIKey, Replay: recorded, Bound: 5 * time.Second,
	})
	if replayed.Answer.Kind != "registered" {
		t.Fatalf("replay answer = %+v, want registered", replayed.Answer)
	}

	target := relayToolsRegister(t, c, f, "tools", relayToolsID("t"), relayToolsAPIKey, true)
	dial := relayToolsDial(t, c, f, relayToolsID("t"))
	if written := c.RelayClientSend(t, "router", dial.Leg, 100, 10); written != 100 {
		t.Errorf("RelayClientSend wrote %d bytes, want 100", written)
	}
	c.RelayClientFlood(t, "router", dial.Leg, 1, 30*time.Millisecond)
	c.RelayClientPing(t, "router", dial.Leg, 10*time.Millisecond, 3)
	relayToolsWait(t, "the Pongs of three Pings", 5*time.Second, func() (bool, string) {
		if pongs := c.RelayClientPongs(t, "router", dial.Leg); pongs < 3 {
			return false, fmt.Sprintf("%d Pongs", pongs)
		}
		return true, ""
	})
	c.RelayClientWrite(t, "router", dial.Leg, []byte("x"))
	c.RelayClientSetKeepalive(t, "router", target.Leg, 30*time.Millisecond)
	relayToolsWait(t, "an answered keepalive", 5*time.Second, func() (bool, string) {
		stats := c.RelayClientStats(t, "router", target.Leg)
		if stats.Keepalives > 0 && stats.LastKeepaliveStatus == http.StatusNoContent {
			return true, ""
		}
		return false, fmt.Sprintf("%d keepalives at status %d", stats.Keepalives, stats.LastKeepaliveStatus)
	})
	c.RelayClientSetKeepalive(t, "router", target.Leg, 0)
	c.RelayClientFragment(t, "router", dial.Leg, [][]byte{[]byte("ab"), []byte("cd")})
	c.RelayClientFragmentsEndless(t, "router", dial.Leg, 30*time.Millisecond)

	targetID := relayToolsID("c")
	relayToolsRegister(t, c, f, "tools", targetID, relayToolsAPIKey, true)
	noData := c.RelayClientOpen(t, "router", RelayClientLegSpec{
		Addr: f.Addr(), Kind: "dial", APIKey: relayToolsAPIKey, DialID: targetID, NoData: true, Bound: 5 * time.Second,
	})
	if noData.Answer.Kind != "dialed" || noData.Answer.Token == "" || len(noData.Answer.Endpoints) == 0 {
		t.Fatalf("no-data dial answer = %+v, want dialed with a token and endpoints", noData.Answer)
	}
	endpoint := noData.Answer.Endpoints[0].URL
	missing := c.RelayClientOpen(t, "router", RelayClientLegSpec{
		Addr: f.Addr(), Kind: "connect", EndpointURL: endpoint, Bound: 5 * time.Second,
	})
	if missing.Answer.Kind != "refused" {
		t.Errorf("a connect leg without a token answered %+v, want refused", missing.Answer)
	}
	joined := c.RelayClientOpen(t, "router", RelayClientLegSpec{
		Addr: f.Addr(), Kind: "connect", EndpointURL: endpoint, Token: noData.Answer.Token, Bound: 5 * time.Second,
	})
	if joined.Answer.Kind != "joined" {
		t.Fatalf("connect answer = %+v, want joined", joined.Answer)
	}

	declineID := relayToolsID("d")
	declined := c.RelayClientOpen(t, "router", RelayClientLegSpec{
		Identity: "tools", Addr: f.Addr(), Kind: "register", APIKey: relayToolsAPIKey,
		ClaimedID: declineID, Bound: 5 * time.Second,
	})
	if declined.Answer.Kind != "registered" {
		t.Fatalf("decline target registration answer = %+v, want registered", declined.Answer)
	}
	dialed := make(chan RelayClientLeg, 1)
	go func() {
		rec := &relayToolsRecorder{TB: t}
		defer func() {
			if recovered := recover(); recovered != nil {
				if _, ok := recovered.(relayToolsFatal); !ok {
					panic(recovered)
				}
			}
		}()
		dialed <- c.RelayClientOpen(rec, "router", RelayClientLegSpec{
			Addr: f.Addr(), Kind: "dial", APIKey: relayToolsAPIKey, DialID: declineID, Bound: 10 * time.Second,
		})
	}()
	event := relayToolsWaitEvent(t, c, declined.Leg, "dial")
	answer := c.RelayClientOpen(t, "router", RelayClientLegSpec{
		Addr: f.Addr(), Kind: "decline", APIKey: relayToolsAPIKey, AcceptID: event.DialID, DeclineReason: "busy", Bound: 5 * time.Second,
	})
	if answer.Answer.Kind != "answered" || answer.Answer.Status != 204 {
		t.Fatalf("decline answer = %+v, want answered 204", answer.Answer)
	}
	select {
	case result := <-dialed:
		if result.Answer.Kind != "refused" || result.Answer.Cause != "declined" {
			t.Errorf("dial answer = %+v, want refused with cause declined", result.Answer)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the dial leg did not answer the decline")
	}
}

// relayToolsWaitEvent waits for the first event of the wanted kind on a leg.
func relayToolsWaitEvent(t *testing.T, c *Cluster, leg, kind string) RelayClientEvent {
	t.Helper()
	var event RelayClientEvent
	relayToolsWait(t, "the "+kind+" event", 5*time.Second, func() (bool, string) {
		for _, candidate := range c.RelayClientEvents(t, "router", leg).Events {
			if candidate.Kind == kind {
				event = candidate
				return true, ""
			}
		}
		return false, "no " + kind + " event"
	})
	return event
}
