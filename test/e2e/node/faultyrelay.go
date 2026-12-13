package node

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

const (
	faultyRelayUser      = "faulty"
	faultyHeartbeat      = 15 * time.Second
	faultyAcceptTimeout  = 10 * time.Second
	faultyPairTimeout    = 10 * time.Second
	faultyTokenLifetime  = 15 * time.Second
	faultyLegLogTime     = time.RFC3339Nano
	faultyDefaultUserMsg = "faulty relay refusal"
)

// FaultyRelaySpec describes one faulty relay to start.
type FaultyRelaySpec struct {
	// Listen is the TCP address to accept connections on.
	Listen string
	// Cert is the certificate every connection is presented; empty serves
	// plain HTTP/1.1.
	Cert tls.Certificate
	// Address is the canonical address the relay states in its answers;
	// empty uses the bound listen address.
	Address string
	// LogPath receives one line per leg; empty writes no log.
	LogPath string
}

// FaultyRefusal is one refusal rule a faulty relay answers with.
type FaultyRefusal struct {
	// Code is the error code; empty removes the rule.
	Code string
	// Limit, Cause, Detail and CanonicalAddress are written as given.
	Limit, Cause, Detail, CanonicalAddress string
	// RetryAfter is the wait the refusal states.
	RetryAfter time.Duration
	// Supported is written as the supported versions when not nil.
	Supported []int
	// Status is the HTTP status; zero takes the status of Code.
	Status int
}

// FaultyEndpoint is one data-plane endpoint a dial answer, accept answer or
// dial event states.
type FaultyEndpoint struct {
	// Protocol is the endpoint's protocol name.
	Protocol string
	// URL is the endpoint's URL.
	URL string
}

// FaultyValues are values a faulty relay states in place of its own. An empty
// field restores the relay's own value.
type FaultyValues struct {
	// User replaces the relay user in GET /v2/me.
	User string
	// Address replaces the canonical address in registered, GET /v2/me and the
	// dial answer.
	Address string
	// DialID replaces the dial id stated in dial events and dial answers.
	DialID string
}

// FaultyRelayLeg is one request or data connection the faulty relay handled.
type FaultyRelayLeg struct {
	// At is the request's arrival time.
	At time.Time
	// Remote is the TCP peer.
	Remote string
	// Kind is the endpoint name, or none for a connection that sent no complete
	// request.
	Kind string
	// APIKey is the bearer key presented; empty for connect.
	APIKey string
	// RendezvousID is the id a registration or dial named.
	RendezvousID string
	// DeclineReason is the reason a target's decline stated.
	DeclineReason string
	// Answer is the status and code, closed, or closed at accept.
	Answer string
}

// FaultyRelay is a scripted relay of relay protocol version 2 that can
// misbehave on demand.
type FaultyRelay struct {
	listener net.Listener
	server   *http.Server
	address  string
	logFile  *os.File

	mu            sync.Mutex
	closed        bool
	done          chan struct{}
	legs          []*faultyLeg
	pending       map[string]*faultyLeg
	registrations map[string]*faultyRegistration
	regsByID      map[string]*faultyRegistration
	dials         map[string]*faultyDial
	tokens        map[string]*faultyToken
	relayed       map[*faultyRelayed]struct{}
	dataConns     map[*relayws.Conn]struct{}
	joinTo        map[string]string
	refusals      map[string]FaultyRefusal
	redirects     map[string]string
	endpoints     []relayproto.Endpoint
	endpointsSet  bool
	values        FaultyValues
	freshTags     bool
	closeAtAccept bool
	answerDials   bool
	tamper        int64
	seenKeys      map[string]bool
	invalidKeys   map[string]relayproto.Code

	// holdRegistrations makes every later registration wait, and heldRegs is
	// the channel a held registration waits on; it is closed and cleared when
	// the hold is turned off.
	holdRegistrations bool
	heldRegs          chan struct{}

	// pairing counts the data connection pairs whose handshakes are answered
	// but that are not yet in relayed, and pairingCond wakes a control call
	// that waits for them. pairGate, when a test sets it, runs in that window
	// so the test can hold it open.
	pairing     int
	pairingCond *sync.Cond
	pairGate    func()

	logMu sync.Mutex
}

type faultyLeg struct {
	at            time.Time
	remote        string
	kind          string
	apiKey        string
	rendezvousID  string
	declineReason string
	answer        string
	logged        bool
}

type faultyRegistration struct {
	id           string
	rendezvousID string
	key          string
	keyID        string

	writeMu sync.Mutex
	w       http.ResponseWriter
	flusher *http.ResponseController
	ready   bool
	closed  bool
	ended   chan struct{}
	endOnce sync.Once
}

type faultyDial struct {
	id        string
	raw       [16]byte
	target    *faultyRegistration
	dialerKey string
	tag       string
	endpoints []relayproto.Endpoint
	result    chan faultyDialOutcome

	mu          sync.Mutex
	finished    bool
	dialerToken string
	targetToken string
	slots       map[string]*faultySide
	paired      chan struct{}
	pairOnce    sync.Once
}

type faultySide struct {
	purpose string
	conn    *relayws.Conn
	leg     *faultyLeg
	dial    *faultyDial
}

type faultyToken struct {
	dial    *faultyDial
	purpose string
	expires time.Time
	used    bool
}

type faultyRelayed struct {
	targetID  string
	dialer    *relayws.Conn
	target    *relayws.Conn
	dialerKey string
	targetKey string
	once      sync.Once
}

type faultyDialOutcome int

const (
	faultyOutcomeAccepted faultyDialOutcome = iota
	faultyOutcomeDeclined
)

// faultyListener rejects every accepted connection when CloseAtAccept is on.
type faultyListener struct {
	net.Listener
	relay *FaultyRelay
}

func (l *faultyListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if !l.relay.acceptClosing() {
			return conn, nil
		}
		l.relay.recordClosedAtAccept(conn.RemoteAddr().String())
		_ = conn.Close()
	}
}

// StartFaultyRelay starts a faulty relay of relay protocol version 2.
func StartFaultyRelay(spec FaultyRelaySpec) (*FaultyRelay, error) {
	listener, err := net.Listen("tcp", spec.Listen)
	if err != nil {
		return nil, fmt.Errorf("node: faulty relay: listen on %s: %w", spec.Listen, err)
	}
	address := spec.Address
	if address == "" {
		address = listener.Addr().String()
	}
	canonical, err := relayaddr.Canonical(address)
	if err != nil || canonical != address {
		_ = listener.Close()
		if err == nil {
			err = fmt.Errorf("its canonical form is %q", canonical)
		}
		return nil, fmt.Errorf("node: faulty relay: Address %q: %w", address, err)
	}

	f := &FaultyRelay{
		listener:      listener,
		address:       address,
		done:          make(chan struct{}),
		pending:       map[string]*faultyLeg{},
		registrations: map[string]*faultyRegistration{},
		regsByID:      map[string]*faultyRegistration{},
		dials:         map[string]*faultyDial{},
		tokens:        map[string]*faultyToken{},
		relayed:       map[*faultyRelayed]struct{}{},
		dataConns:     map[*relayws.Conn]struct{}{},
		joinTo:        map[string]string{},
		refusals:      map[string]FaultyRefusal{},
		redirects:     map[string]string{},
		seenKeys:      map[string]bool{},
		invalidKeys:   map[string]relayproto.Code{},
		tamper:        -1,
	}
	f.pairingCond = sync.NewCond(&f.mu)
	if spec.LogPath != "" {
		file, err := os.OpenFile(spec.LogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			_ = listener.Close()
			return nil, fmt.Errorf("node: faulty relay: opening log %s: %w", spec.LogPath, err)
		}
		f.logFile = file
	}

	serve := &faultyListener{Listener: listener, relay: f}
	var serveListener net.Listener = serve
	if len(spec.Cert.Certificate) > 0 {
		serveListener = tls.NewListener(serve, &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{spec.Cert},
			NextProtos:   []string{"http/1.1"},
		})
	}
	f.server = &http.Server{Handler: f, ConnState: f.connState}
	go func() { _ = f.server.Serve(serveListener) }()
	return f, nil
}

// Addr returns the address the faulty relay listens on.
func (f *FaultyRelay) Addr() string {
	return f.listener.Addr().String()
}

func (f *FaultyRelay) acceptClosing() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closeAtAccept
}

func (f *FaultyRelay) recordClosedAtAccept(remote string) {
	leg := &faultyLeg{at: time.Now(), remote: remote, kind: "none", answer: "closed at accept"}
	f.mu.Lock()
	if !f.closed {
		f.legs = append(f.legs, leg)
	}
	f.mu.Unlock()
	f.logLeg(leg)
}

func (f *FaultyRelay) connState(conn net.Conn, state http.ConnState) {
	remote := conn.RemoteAddr().String()
	switch state {
	case http.StateNew:
		// A connection that sends no complete request keeps this leg's kind
		// none. List it at arrival so Legs stays in arrival order.
		leg := &faultyLeg{at: time.Now(), remote: remote, kind: "none"}
		f.mu.Lock()
		if !f.closed {
			f.pending[remote] = leg
			f.legs = append(f.legs, leg)
		}
		f.mu.Unlock()
	case http.StateHijacked, http.StateClosed:
		f.mu.Lock()
		leg := f.pending[remote]
		if leg != nil {
			delete(f.pending, remote)
		}
		f.mu.Unlock()
		if leg != nil {
			f.endLeg(leg, "closed")
		}
	}
}

// ServeHTTP answers one request of the relay protocol.
func (f *FaultyRelay) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	leg := f.claimLeg(r.RemoteAddr)
	defer f.endLeg(leg, "closed")

	name := faultyEndpointName(r)
	f.mu.Lock()
	leg.kind = name
	if name == "" {
		leg.kind = "none"
	}
	f.mu.Unlock()

	if f.applyRules(w, r, name, leg) {
		return
	}
	if name == "" {
		f.serveUnknown(w, leg, r.URL.Path)
		return
	}
	if r.Method != faultyEndpointMethod(name) {
		f.writeErrorAnswer(w, leg, http.StatusMethodNotAllowed, relayproto.ErrorObject{Code: relayproto.CodeMethodNotAllowed}, true)
		return
	}
	switch name {
	case "info":
		f.writeJSON(w, leg, http.StatusOK, relayproto.InfoResponse{Versions: []int{relayproto.Version}}, true)
	case "me":
		f.serveMe(w, r, leg)
	case "nonces":
		f.serveNonces(w, r, leg)
	case "registrations":
		f.serveRegistrations(w, r, leg)
	case "keepalive":
		f.serveKeepalive(w, r, leg)
	case "dials":
		f.serveDials(w, r, leg)
	case "accept":
		f.serveAccept(w, r, leg)
	case "decline":
		f.serveDecline(w, r, leg)
	case "connect":
		f.serveConnect(w, r, leg)
	}
}

func (f *FaultyRelay) claimLeg(remote string) *faultyLeg {
	f.mu.Lock()
	defer f.mu.Unlock()
	if leg := f.pending[remote]; leg != nil {
		// The connection's arrival leg becomes this request's leg, keeping the
		// arrival position and time.
		delete(f.pending, remote)
		return leg
	}
	leg := &faultyLeg{at: time.Now(), remote: remote}
	f.legs = append(f.legs, leg)
	return leg
}

func (f *FaultyRelay) setLegAnswer(leg *faultyLeg, answer string) {
	f.mu.Lock()
	leg.answer = answer
	f.mu.Unlock()
}

func (f *FaultyRelay) setLegIdentity(leg *faultyLeg, apiKey, rendezvousID string) {
	f.mu.Lock()
	leg.apiKey = apiKey
	leg.rendezvousID = rendezvousID
	f.mu.Unlock()
}

func (f *FaultyRelay) endLeg(leg *faultyLeg, fallback string) {
	f.mu.Lock()
	if leg.answer == "" {
		leg.answer = fallback
	}
	f.mu.Unlock()
	f.logLeg(leg)
}

func (f *FaultyRelay) logLeg(leg *faultyLeg) {
	f.mu.Lock()
	if leg.logged {
		f.mu.Unlock()
		return
	}
	leg.logged = true
	record := FaultyRelayLeg{At: leg.at, Remote: leg.remote, Kind: leg.kind, APIKey: leg.apiKey, RendezvousID: leg.rendezvousID, DeclineReason: leg.declineReason, Answer: leg.answer}
	f.mu.Unlock()
	if f.logFile == nil {
		return
	}
	f.logMu.Lock()
	defer f.logMu.Unlock()
	_, _ = fmt.Fprintf(f.logFile, "time=%s remote=%s kind=%s api_key=%s rendezvous_id=%s decline_reason=%s answer=%s\n",
		record.At.UTC().Format(faultyLegLogTime), record.Remote, record.Kind, record.APIKey, record.RendezvousID, record.DeclineReason, record.Answer)
}

// Legs lists every request and data connection in arrival order.
func (f *FaultyRelay) Legs() []FaultyRelayLeg {
	f.mu.Lock()
	defer f.mu.Unlock()
	legs := make([]FaultyRelayLeg, 0, len(f.legs))
	for _, leg := range f.legs {
		legs = append(legs, FaultyRelayLeg{At: leg.at, Remote: leg.remote, Kind: leg.kind, APIKey: leg.apiKey, RendezvousID: leg.rendezvousID, DeclineReason: leg.declineReason, Answer: leg.answer})
	}
	return legs
}

// issuedDialIDs lists the dial ids the relay issued. A test uses it to accept
// a dial whose stated id StateValues replaces.
func (f *FaultyRelay) issuedDialIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	ids := make([]string, 0, len(f.dials))
	for id := range f.dials {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func faultyEndpointName(r *http.Request) string {
	switch r.URL.Path {
	case relayproto.PathInfo:
		return "info"
	case relayproto.PathMe:
		return "me"
	case relayproto.PathNonces:
		return "nonces"
	case relayproto.PathRegistrations:
		return "registrations"
	case relayproto.PathDials:
		return "dials"
	case relayproto.PathConnect:
		return "connect"
	}
	if rest, ok := strings.CutPrefix(r.URL.Path, relayproto.PathRegistrations+"/"); ok {
		if id, ok := strings.CutSuffix(rest, "/keepalive"); ok && id != "" {
			return "keepalive"
		}
	}
	if rest, ok := strings.CutPrefix(r.URL.Path, relayproto.PathDials+"/"); ok {
		if id, ok := strings.CutSuffix(rest, "/accept"); ok && id != "" {
			return "accept"
		}
		if id, ok := strings.CutSuffix(rest, "/decline"); ok && id != "" {
			return "decline"
		}
	}
	return ""
}

func faultyEndpointMethod(name string) string {
	switch name {
	case "info":
		return http.MethodGet
	case "me":
		return http.MethodGet
	case "connect":
		return http.MethodGet
	}
	return http.MethodPost
}

func faultyEndpointKnown(name string) bool {
	switch name {
	case "info", "me", "nonces", "registrations", "keepalive", "dials", "accept", "decline", "connect", "all":
		return true
	}
	return false
}

func (f *FaultyRelay) serveUnknown(w http.ResponseWriter, leg *faultyLeg, path string) {
	if strings.HasPrefix(path, "/v") && !strings.HasPrefix(path, relayproto.PathPrefix) {
		f.writeError(w, leg, http.StatusNotFound, relayproto.ErrorObject{Code: relayproto.CodeUnsupportedVersion, Supported: []int{relayproto.Version}})
		return
	}
	f.writeError(w, leg, http.StatusNotFound, relayproto.ErrorObject{Code: relayproto.CodeNotFound})
}

func (f *FaultyRelay) applyRules(w http.ResponseWriter, r *http.Request, name string, leg *faultyLeg) bool {
	applies := name != "" || strings.HasPrefix(r.URL.Path, relayproto.PathPrefix)
	if !applies {
		return false
	}
	f.mu.Lock()
	refusal, hasRefusal := f.refusals["all"]
	if !hasRefusal && name != "" {
		refusal, hasRefusal = f.refusals[name]
	}
	location, hasRedirect := f.redirects["all"]
	if !hasRedirect && name != "" {
		location, hasRedirect = f.redirects[name]
	}
	f.mu.Unlock()
	if hasRefusal {
		// A refused dial never reaches serveDials, so read its rendezvous id here
		// for the leg's record; the body is consumed only on this return path.
		if name == "dials" {
			var req relayproto.DialRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err == nil {
				f.setLegIdentity(leg, "", req.RendezvousID)
			}
		}
		f.writeRefusal(w, leg, refusal)
		return true
	}
	if hasRedirect {
		f.writeRedirect(w, leg, location)
		return true
	}
	return false
}

func (f *FaultyRelay) writeJSON(w http.ResponseWriter, leg *faultyLeg, status int, v any, closeConn bool) {
	body, err := json.Marshal(v)
	if err != nil {
		f.writeError(w, leg, http.StatusInternalServerError, relayproto.ErrorObject{Code: relayproto.CodeBadRequest})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if closeConn {
		w.Header().Set("Connection", "close")
	}
	w.WriteHeader(status)
	_, _ = w.Write(body)
	f.setLegAnswer(leg, strconv.Itoa(status))
}

// writeError answers with an error object. It closes the connection only for
// the answers P1 section 2 lists, so an answer such as a 400 or a 503 keeps it
// open.
func (f *FaultyRelay) writeError(w http.ResponseWriter, leg *faultyLeg, status int, obj relayproto.ErrorObject) {
	f.writeErrorAnswer(w, leg, status, obj, false)
}

// writeErrorAnswer writes an error answer. forceClose closes the connection
// for an answer P1 section 2 closes for another reason: an answer given before
// the request's credential was accepted, an answer on a data connection that
// does not upgrade it, or a refusal rule.
func (f *FaultyRelay) writeErrorAnswer(w http.ResponseWriter, leg *faultyLeg, status int, obj relayproto.ErrorObject, forceClose bool) {
	if obj.Message == "" {
		obj.Message = faultyDefaultUserMsg
	}
	body, _ := json.Marshal(relayproto.ErrorBody{Error: obj})
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if forceClose || p1ClosesAfterAnswer(status) {
		w.Header().Set("Connection", "close")
	}
	if status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
	}
	if obj.RetryAfterMS != nil {
		seconds := (*obj.RetryAfterMS + 999) / 1000
		w.Header().Set("Retry-After", strconv.FormatInt(seconds, 10))
	}
	w.WriteHeader(status)
	_, _ = w.Write(body)
	answer := strconv.Itoa(status)
	if obj.Code != "" {
		answer = strconv.Itoa(status) + " " + string(obj.Code)
	}
	f.setLegAnswer(leg, answer)
}

// p1ClosesAfterAnswer reports whether P1 section 2 closes the connection after
// this answer: every 401, 403, 404 and 429.
func p1ClosesAfterAnswer(status int) bool {
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, http.StatusTooManyRequests:
		return true
	}
	return false
}

func (f *FaultyRelay) writeRefusal(w http.ResponseWriter, leg *faultyLeg, refusal FaultyRefusal) {
	status := refusal.Status
	code := relayproto.Code(refusal.Code)
	if status == 0 {
		status = code.Status()
	}
	obj := relayproto.ErrorObject{
		Code:             code,
		Limit:            relayproto.Limit(refusal.Limit),
		Cause:            refusal.Cause,
		Detail:           refusal.Detail,
		CanonicalAddress: refusal.CanonicalAddress,
		Supported:        refusal.Supported,
	}
	if refusal.RetryAfter > 0 {
		ms := refusal.RetryAfter.Milliseconds()
		obj.RetryAfterMS = &ms
	}
	f.writeErrorAnswer(w, leg, status, obj, true)
}

func (f *FaultyRelay) writeRedirect(w http.ResponseWriter, leg *faultyLeg, location string) {
	w.Header().Set("Location", location)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Connection", "close")
	w.WriteHeader(http.StatusTemporaryRedirect)
	f.setLegAnswer(leg, strconv.Itoa(http.StatusTemporaryRedirect))
}

func (f *FaultyRelay) authenticate(r *http.Request, leg *faultyLeg) (key, keyID string, refusal *FaultyRefusal) {
	value := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if !strings.HasPrefix(value, prefix) {
		return "", "", &FaultyRefusal{Code: string(relayproto.CodeKeyMissing)}
	}
	key = strings.TrimSpace(strings.TrimPrefix(value, prefix))
	f.mu.Lock()
	leg.apiKey = key
	f.mu.Unlock()
	if !relayproto.ValidAPIKey(key) {
		return "", "", &FaultyRefusal{Code: string(relayproto.CodeKeyMissing)}
	}
	f.mu.Lock()
	f.seenKeys[key] = true
	code, invalid := f.invalidKeys[key]
	f.mu.Unlock()
	if invalid {
		return "", "", &FaultyRefusal{Code: string(code)}
	}
	return key, key[4:12], nil
}

func (f *FaultyRelay) serveMe(w http.ResponseWriter, r *http.Request, leg *faultyLeg) {
	_, keyID, refusal := f.authenticate(r, leg)
	if refusal != nil {
		f.writeRefusal(w, leg, *refusal)
		return
	}
	me := relayproto.MeResponse{
		Address: f.effectiveAddress(),
		User:    f.effectiveUser(),
		KeyID:   keyID,
		Limits: relayproto.MeLimits{
			Registrations:           64,
			RelayedConnections:      32,
			ControlConnections:      256,
			AttemptsPerMinute:       600,
			DialsPerTargetPerMinute: 120,
			Bandwidth:               1048576,
			QuotaPeriod:             relayproto.QuotaPeriodMonth,
		},
	}
	f.writeJSON(w, leg, http.StatusOK, me, false)
}

func (f *FaultyRelay) serveNonces(w http.ResponseWriter, r *http.Request, leg *faultyLeg) {
	_, _, refusal := f.authenticate(r, leg)
	if refusal != nil {
		f.writeRefusal(w, leg, *refusal)
		return
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		f.writeError(w, leg, http.StatusInternalServerError, relayproto.ErrorObject{Code: relayproto.CodeBadRequest})
		return
	}
	f.writeJSON(w, leg, http.StatusCreated, relayproto.NonceResponse{Nonce: base64.RawURLEncoding.EncodeToString(raw), ExpiresInMS: 30000}, false)
}

func (f *FaultyRelay) serveRegistrations(w http.ResponseWriter, r *http.Request, leg *faultyLeg) {
	key, keyID, refusal := f.authenticate(r, leg)
	if refusal != nil {
		f.writeRefusal(w, leg, *refusal)
		return
	}
	if hold := f.registrationHold(); hold != nil {
		// Hold the answer before the registered event, so the Broker's attempt
		// stays in flight and the state its lost registration left behind stays
		// readable.
		select {
		case <-hold:
		case <-r.Context().Done():
			return
		case <-f.done:
			return
		}
	}
	var req relayproto.RegistrationRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		f.writeError(w, leg, http.StatusBadRequest, relayproto.ErrorObject{Code: relayproto.CodeBadRequest})
		return
	}
	regID, err := faultyRandomID()
	if err != nil {
		f.writeError(w, leg, http.StatusInternalServerError, relayproto.ErrorObject{Code: relayproto.CodeBadRequest})
		return
	}
	reg := &faultyRegistration{id: regID, rendezvousID: req.RendezvousID, key: key, keyID: keyID, ended: make(chan struct{})}
	f.mu.Lock()
	var old *faultyRegistration
	if !f.closed {
		old = f.registrations[req.RendezvousID]
		f.registrations[req.RendezvousID] = reg
		f.regsByID[regID] = reg
	}
	f.mu.Unlock()
	f.setLegIdentity(leg, key, req.RendezvousID)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Set("Connection", "close")
	w.WriteHeader(http.StatusOK)
	reg.writeMu.Lock()
	reg.w = w
	reg.flusher = http.NewResponseController(w)
	reg.ready = true
	reg.writeMu.Unlock()
	f.setLegAnswer(leg, strconv.Itoa(http.StatusOK))

	registered := relayproto.Registered{
		RegistrationID:        regID,
		RendezvousID:          req.RendezvousID,
		Address:               f.effectiveAddress(),
		HeartbeatIntervalMS:   int64(faultyHeartbeat / time.Millisecond),
		RegistrationTimeoutMS: 45000,
	}
	if err := reg.writeEvent(relayproto.EventRegistered, registered); err != nil {
		reg.stopWriting()
		f.removeRegistration(reg)
		return
	}
	if old != nil && old != reg {
		f.endRegistration(old, relayproto.EventSuperseded, relayproto.Superseded{})
	}

	ticker := time.NewTicker(faultyHeartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-reg.ended:
			return
		case <-r.Context().Done():
			reg.stopWriting()
			f.removeRegistration(reg)
			return
		case <-ticker.C:
			if err := reg.writeEvent(relayproto.EventHeartbeat, relayproto.Heartbeat{Time: time.Now().UTC()}); err != nil {
				reg.stopWriting()
				f.removeRegistration(reg)
				return
			}
		}
	}
}

func (reg *faultyRegistration) writeEvent(name string, data any) error {
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	reg.writeMu.Lock()
	defer reg.writeMu.Unlock()
	if !reg.ready || reg.closed {
		return net.ErrClosed
	}
	if _, err := fmt.Fprintf(reg.w, "event: %s\ndata: %s\n\n", name, payload); err != nil {
		return err
	}
	if reg.flusher != nil {
		if err := reg.flusher.Flush(); err != nil {
			return err
		}
	}
	return nil
}

// stopWriting marks the stream as ended before its handler returns, so no
// later event writes through a finished ResponseWriter.
func (reg *faultyRegistration) stopWriting() {
	reg.writeMu.Lock()
	reg.closed = true
	reg.writeMu.Unlock()
}

func (f *FaultyRelay) endRegistration(reg *faultyRegistration, event string, data any) {
	reg.writeMu.Lock()
	if !reg.closed && reg.ready {
		if event != "" {
			if payload, err := json.Marshal(data); err == nil {
				_, _ = fmt.Fprintf(reg.w, "event: %s\ndata: %s\n\n", event, payload)
				if reg.flusher != nil {
					_ = reg.flusher.Flush()
				}
			}
		}
		reg.closed = true
	}
	reg.writeMu.Unlock()
	reg.endOnce.Do(func() { close(reg.ended) })
	f.removeRegistration(reg)
}

func (f *FaultyRelay) removeRegistration(reg *faultyRegistration) {
	f.mu.Lock()
	if f.registrations[reg.rendezvousID] == reg {
		delete(f.registrations, reg.rendezvousID)
	}
	if f.regsByID[reg.id] == reg {
		delete(f.regsByID, reg.id)
	}
	f.mu.Unlock()
}

func (f *FaultyRelay) serveKeepalive(w http.ResponseWriter, r *http.Request, leg *faultyLeg) {
	_, _, refusal := f.authenticate(r, leg)
	if refusal != nil {
		f.writeRefusal(w, leg, *refusal)
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, relayproto.PathRegistrations+"/")
	id := strings.TrimSuffix(rest, "/keepalive")
	f.mu.Lock()
	reg := f.regsByID[id]
	f.mu.Unlock()
	if reg == nil {
		f.writeError(w, leg, http.StatusNotFound, relayproto.ErrorObject{Code: relayproto.CodeRegistrationNotFound})
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
	f.setLegAnswer(leg, strconv.Itoa(http.StatusNoContent))
}

func (f *FaultyRelay) serveDials(w http.ResponseWriter, r *http.Request, leg *faultyLeg) {
	key, _, refusal := f.authenticate(r, leg)
	if refusal != nil {
		f.writeRefusal(w, leg, *refusal)
		return
	}
	var req relayproto.DialRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		f.writeError(w, leg, http.StatusBadRequest, relayproto.ErrorObject{Code: relayproto.CodeBadRequest})
		return
	}
	f.setLegIdentity(leg, key, req.RendezvousID)

	f.mu.Lock()
	answerDials := f.answerDials
	f.mu.Unlock()
	if answerDials {
		// Answer the dial at once with the current endpoints and never notify the
		// target, so a dialer that supports none of them sees a 200 answer rather
		// than the target's decline.
		var raw [16]byte
		if _, err := rand.Read(raw[:]); err != nil {
			f.writeError(w, leg, http.StatusInternalServerError, relayproto.ErrorObject{Code: relayproto.CodeBadRequest})
			return
		}
		dialID := base64.RawURLEncoding.EncodeToString(raw[:])
		token := f.newToken(&faultyDial{raw: raw}, "dial")
		f.writeJSON(w, leg, http.StatusOK, relayproto.DialResponse{
			DialID:      dialID,
			Token:       token,
			ExpiresInMS: int64(faultyTokenLifetime / time.Millisecond),
			Endpoints:   f.currentEndpoints(),
			Address:     f.effectiveAddress(),
		}, false)
		return
	}

	f.mu.Lock()
	targetID := req.RendezvousID
	if mapped, ok := f.joinTo[targetID]; ok {
		targetID = mapped
	}
	target := f.registrations[targetID]
	f.mu.Unlock()
	if target == nil {
		f.writeError(w, leg, http.StatusNotFound, relayproto.ErrorObject{Code: relayproto.CodeTargetNotRegistered})
		return
	}

	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		f.writeError(w, leg, http.StatusInternalServerError, relayproto.ErrorObject{Code: relayproto.CodeBadRequest})
		return
	}
	dial := &faultyDial{
		id:        base64.RawURLEncoding.EncodeToString(raw[:]),
		raw:       raw,
		target:    target,
		dialerKey: key,
		tag:       f.dialerTag(key),
		endpoints: f.currentEndpoints(),
		result:    make(chan faultyDialOutcome, 1),
		slots:     map[string]*faultySide{},
		paired:    make(chan struct{}),
	}
	f.mu.Lock()
	f.dials[dial.id] = dial
	f.mu.Unlock()

	stated := f.statedDialID(dial.id)
	event := relayproto.Dial{DialID: stated, DialerTag: dial.tag, ExpiresInMS: int64(faultyAcceptTimeout / time.Millisecond), Endpoints: dial.endpoints, Purpose: req.Purpose}
	if err := target.writeEvent(relayproto.EventDial, event); err != nil {
		dial.mu.Lock()
		dial.finished = true
		dial.mu.Unlock()
		f.removeDial(dial.id)
		f.writeError(w, leg, http.StatusServiceUnavailable, relayproto.ErrorObject{Code: relayproto.CodeTargetUnavailable, Cause: relayproto.CauseNoAnswer})
		return
	}

	timer := time.NewTimer(faultyAcceptTimeout)
	defer timer.Stop()
	select {
	case outcome := <-dial.result:
		if outcome == faultyOutcomeAccepted {
			answer := relayproto.DialResponse{
				DialID:      stated,
				Token:       dial.dialerToken,
				ExpiresInMS: int64(faultyTokenLifetime / time.Millisecond),
				Endpoints:   dial.endpoints,
				Address:     f.effectiveAddress(),
			}
			f.writeJSON(w, leg, http.StatusOK, answer, false)
			return
		}
		f.writeError(w, leg, http.StatusServiceUnavailable, relayproto.ErrorObject{Code: relayproto.CodeTargetUnavailable, Cause: relayproto.CauseDeclined})
	case <-timer.C:
		dial.mu.Lock()
		finished := dial.finished
		if !finished {
			dial.finished = true
		}
		dial.mu.Unlock()
		if finished {
			outcome := <-dial.result
			if outcome == faultyOutcomeAccepted {
				answer := relayproto.DialResponse{DialID: stated, Token: dial.dialerToken, ExpiresInMS: int64(faultyTokenLifetime / time.Millisecond), Endpoints: dial.endpoints, Address: f.effectiveAddress()}
				f.writeJSON(w, leg, http.StatusOK, answer, false)
				return
			}
			f.writeError(w, leg, http.StatusServiceUnavailable, relayproto.ErrorObject{Code: relayproto.CodeTargetUnavailable, Cause: relayproto.CauseDeclined})
			return
		}
		f.removeDial(dial.id)
		f.writeError(w, leg, http.StatusServiceUnavailable, relayproto.ErrorObject{Code: relayproto.CodeTargetUnavailable, Cause: relayproto.CauseNoAnswer})
	case <-r.Context().Done():
		dial.mu.Lock()
		finished := dial.finished
		if !finished {
			dial.finished = true
		}
		dial.mu.Unlock()
		if !finished {
			f.removeDial(dial.id)
			_ = target.writeEvent(relayproto.EventDialCancelled, relayproto.DialCancelled{DialID: stated, Reason: relayproto.ReasonDialerGone})
		}
	}
}

func (f *FaultyRelay) removeDial(id string) {
	f.mu.Lock()
	delete(f.dials, id)
	f.mu.Unlock()
}

func (f *FaultyRelay) serveAccept(w http.ResponseWriter, r *http.Request, leg *faultyLeg) {
	_, _, refusal := f.authenticate(r, leg)
	if refusal != nil {
		f.writeRefusal(w, leg, *refusal)
		return
	}
	id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, relayproto.PathDials+"/"), "/accept")
	f.mu.Lock()
	dial := f.dials[id]
	f.mu.Unlock()
	if dial == nil {
		f.writeError(w, leg, http.StatusNotFound, relayproto.ErrorObject{Code: relayproto.CodeDialNotFound})
		return
	}
	dial.mu.Lock()
	if dial.finished {
		dial.mu.Unlock()
		f.writeError(w, leg, http.StatusNotFound, relayproto.ErrorObject{Code: relayproto.CodeDialNotFound})
		return
	}
	dial.finished = true
	dial.dialerToken = f.newToken(dial, "dial")
	dial.targetToken = f.newToken(dial, "accept")
	targetToken := dial.targetToken
	dial.mu.Unlock()
	f.removeDial(id)
	dial.result <- faultyOutcomeAccepted

	answer := relayproto.AcceptResponse{Token: targetToken, ExpiresInMS: int64(faultyTokenLifetime / time.Millisecond), Endpoints: dial.endpoints}
	f.writeJSON(w, leg, http.StatusOK, answer, false)
}

func (f *FaultyRelay) serveDecline(w http.ResponseWriter, r *http.Request, leg *faultyLeg) {
	_, _, refusal := f.authenticate(r, leg)
	if refusal != nil {
		f.writeRefusal(w, leg, *refusal)
		return
	}
	id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, relayproto.PathDials+"/"), "/decline")
	f.mu.Lock()
	dial := f.dials[id]
	f.mu.Unlock()
	if dial == nil {
		f.writeError(w, leg, http.StatusNotFound, relayproto.ErrorObject{Code: relayproto.CodeDialNotFound})
		return
	}
	dial.mu.Lock()
	if dial.finished {
		dial.mu.Unlock()
		f.writeError(w, leg, http.StatusNotFound, relayproto.ErrorObject{Code: relayproto.CodeDialNotFound})
		return
	}
	dial.finished = true
	dial.mu.Unlock()
	// Record the reason the target's decline stated, which the dialer must
	// distinguish from its own refusal.
	var decline relayproto.DeclineRequest
	if err := json.NewDecoder(r.Body).Decode(&decline); err == nil {
		f.mu.Lock()
		leg.declineReason = string(decline.Reason)
		f.mu.Unlock()
	}
	f.removeDial(id)
	dial.result <- faultyOutcomeDeclined
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
	f.setLegAnswer(leg, strconv.Itoa(http.StatusNoContent))
}

func (f *FaultyRelay) bearerToken(r *http.Request) string {
	value := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if !strings.HasPrefix(value, prefix) {
		return ""
	}
	return strings.TrimSpace(strings.TrimPrefix(value, prefix))
}

func (f *FaultyRelay) serveConnect(w http.ResponseWriter, r *http.Request, leg *faultyLeg) {
	token := f.bearerToken(r)
	if token == "" {
		f.writeError(w, leg, http.StatusUnauthorized, relayproto.ErrorObject{Code: relayproto.CodeTokenInvalid})
		return
	}
	f.mu.Lock()
	entry := f.tokens[token]
	var code relayproto.Code
	switch {
	case entry == nil:
		code = relayproto.CodeTokenInvalid
	case entry.used:
		code = relayproto.CodeTokenUsed
	case !time.Now().Before(entry.expires):
		code = relayproto.CodeTokenExpired
	default:
		entry.used = true
	}
	f.mu.Unlock()
	if code != "" {
		f.writeError(w, leg, relayproto.Code(code).Status(), relayproto.ErrorObject{Code: code, Cause: "", Detail: ""})
		return
	}

	conn, err := relayws.Accept(w, r, relayws.ServerOptions{Subprotocol: relayproto.Subprotocol})
	if err != nil {
		f.writeErrorAnswer(w, leg, http.StatusBadRequest, relayproto.ErrorObject{Code: relayproto.CodeBadRequest}, true)
		return
	}
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		_ = conn.Close()
		return
	}
	f.dataConns[conn] = struct{}{}
	f.mu.Unlock()

	side := &faultySide{purpose: entry.purpose, conn: conn, leg: leg, dial: entry.dial}
	f.pairOrWait(side)
}

func (f *FaultyRelay) pairOrWait(side *faultySide) {
	dial := side.dial
	other := "accept"
	if side.purpose == "accept" {
		other = "dial"
	}
	dial.mu.Lock()
	if wait := dial.slots[other]; wait != nil {
		delete(dial.slots, other)
		dial.mu.Unlock()
		f.pairSides(dial, side, wait)
		return
	}
	dial.slots[side.purpose] = side
	paired := dial.paired
	dial.mu.Unlock()

	select {
	case <-paired:
		return
	case <-time.After(faultyPairTimeout):
		dial.mu.Lock()
		timedOut := dial.slots[side.purpose] == side
		if timedOut {
			delete(dial.slots, side.purpose)
		}
		dial.mu.Unlock()
		if timedOut {
			f.refuseSide(side)
		}
		return
	case <-f.done:
		return
	}
}

func (f *FaultyRelay) refuseSide(side *faultySide) {
	body, _ := json.Marshal(relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodePairTimeout, Message: faultyDefaultUserMsg}})
	header := http.Header{"Content-Type": {"application/json"}, "Cache-Control": {"no-store"}}
	_ = side.conn.Refuse(http.StatusServiceUnavailable, header, body)
	f.setLegAnswer(side.leg, strconv.Itoa(http.StatusServiceUnavailable)+" "+string(relayproto.CodePairTimeout))
	f.mu.Lock()
	delete(f.dataConns, side.conn)
	f.mu.Unlock()
}

func (f *FaultyRelay) pairSides(dial *faultyDial, a, b *faultySide) {
	f.beginPairing()
	defer f.endPairing()
	dialer, target := a, b
	if dialer.purpose != "dial" {
		dialer, target = target, dialer
	}
	if err := dialer.conn.Complete(); err != nil {
		f.abortPair(dial, dialer, target)
		return
	}
	if err := target.conn.Complete(); err != nil {
		f.abortPair(dial, dialer, target)
		return
	}
	f.setLegAnswer(dialer.leg, strconv.Itoa(http.StatusSwitchingProtocols))
	f.setLegAnswer(target.leg, strconv.Itoa(http.StatusSwitchingProtocols))
	dial.pairOnce.Do(func() { close(dial.paired) })
	if gate := f.pairGateFunc(); gate != nil {
		gate()
	}
	f.startRelay(dial, dialer.conn, target.conn)
}

// beginPairing records a pair whose handshakes are about to be answered but
// that is not yet in relayed.
func (f *FaultyRelay) beginPairing() {
	f.mu.Lock()
	f.pairing++
	f.mu.Unlock()
}

// endPairing records that such a pair has joined relayed, or that its pairing
// failed, and wakes any control call waiting for it.
func (f *FaultyRelay) endPairing() {
	f.mu.Lock()
	f.pairing--
	f.pairingCond.Broadcast()
	f.mu.Unlock()
}

// waitPairings waits until no pair is being established, so a control call
// that follows both clients' handshakes sees the pair they formed. The caller
// holds f.mu.
func (f *FaultyRelay) waitPairings() {
	for f.pairing > 0 {
		f.pairingCond.Wait()
	}
}

// pairGateFunc returns the gate a test set, so it runs in the window between
// the answered handshakes and the pair joining relayed.
func (f *FaultyRelay) pairGateFunc() func() {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pairGate
}

// setPairGate installs a gate a test uses to hold a pairing in that window.
func (f *FaultyRelay) setPairGate(gate func()) {
	f.mu.Lock()
	f.pairGate = gate
	f.mu.Unlock()
}

func (f *FaultyRelay) abortPair(dial *faultyDial, a, b *faultySide) {
	_ = a.conn.Close()
	_ = b.conn.Close()
	f.setLegAnswer(a.leg, "closed")
	f.setLegAnswer(b.leg, "closed")
	dial.pairOnce.Do(func() { close(dial.paired) })
	f.mu.Lock()
	delete(f.dataConns, a.conn)
	delete(f.dataConns, b.conn)
	f.mu.Unlock()
}

func (f *FaultyRelay) startRelay(dial *faultyDial, dialer, target *relayws.Conn) {
	rc := &faultyRelayed{targetID: dial.target.rendezvousID, dialer: dialer, target: target, dialerKey: dial.dialerKey, targetKey: dial.target.key}
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		rc.once.Do(func() {
			_ = dialer.Close()
			_ = target.Close()
		})
		return
	}
	tamper := f.tamper
	f.relayed[rc] = struct{}{}
	f.mu.Unlock()

	finish := func(code uint16, reason string, exclude *relayws.Conn) {
		f.closeRelayed(rc, code, reason, exclude)
	}
	go f.pump(dialer, target, tamper, finish)
	go f.pump(target, dialer, -1, finish)
}

func (f *FaultyRelay) pump(src, dst *relayws.Conn, tamper int64, finish func(uint16, string, *relayws.Conn)) {
	buf := make([]byte, relayws.MaxMessage)
	var offset int64
	for {
		frame, err := src.NextFrame(buf)
		if err != nil {
			finish(uint16(relayproto.ClosePeerClosed), relayproto.ClosePeerClosed.Reason(), src)
			return
		}
		switch frame.Kind {
		case relayws.FrameBinary:
			if frame.N == 0 {
				finish(uint16(relayproto.CloseProtocolError), relayproto.CloseProtocolError.Reason(), src)
				return
			}
			payload := buf[:frame.N]
			if tamper >= 0 && offset <= tamper && tamper < offset+int64(frame.N) {
				payload[tamper-offset] ^= 0xff
			}
			offset += int64(frame.N)
			if err := dst.WriteBinary(payload); err != nil {
				finish(uint16(relayproto.ClosePeerClosed), relayproto.ClosePeerClosed.Reason(), src)
				return
			}
		case relayws.FramePing:
			_ = src.WritePong(buf[:frame.N])
		case relayws.FramePong:
		case relayws.FrameClose:
			finish(uint16(relayproto.ClosePeerClosed), relayproto.ClosePeerClosed.Reason(), src)
			return
		case relayws.FrameText:
			finish(uint16(relayproto.CloseTextMessage), relayproto.CloseTextMessage.Reason(), src)
			return
		case relayws.FrameContinuation:
			finish(uint16(relayproto.CloseProtocolError), relayproto.CloseProtocolError.Reason(), src)
			return
		}
	}
}

func (f *FaultyRelay) closeRelayed(rc *faultyRelayed, code uint16, reason string, exclude *relayws.Conn) {
	rc.once.Do(func() {
		if exclude != rc.dialer {
			_ = rc.dialer.WriteClose(code, reason)
		}
		if exclude != rc.target {
			_ = rc.target.WriteClose(code, reason)
		}
		_ = rc.dialer.Close()
		_ = rc.target.Close()
		f.mu.Lock()
		delete(f.relayed, rc)
		delete(f.dataConns, rc.dialer)
		delete(f.dataConns, rc.target)
		f.mu.Unlock()
	})
}

func (f *FaultyRelay) newToken(dial *faultyDial, purpose string) string {
	raw := make([]byte, 58)
	raw[0] = 0x02
	if purpose == "accept" {
		raw[1] = 0x02
	} else {
		raw[1] = 0x01
	}
	copy(raw[2:18], dial.raw[:])
	expires := time.Now().Add(faultyTokenLifetime)
	binary.BigEndian.PutUint64(raw[18:26], uint64(expires.UnixMilli()))
	_, _ = rand.Read(raw[26:])
	token := relayproto.TokenPrefix + base64.RawURLEncoding.EncodeToString(raw)
	f.mu.Lock()
	f.tokens[token] = &faultyToken{dial: dial, purpose: purpose, expires: expires}
	f.mu.Unlock()
	return token
}

func faultyRandomID() (string, error) {
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

func (f *FaultyRelay) effectiveAddress() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.values.Address != "" {
		return f.values.Address
	}
	return f.address
}

func (f *FaultyRelay) effectiveUser() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.values.User != "" {
		return f.values.User
	}
	return faultyRelayUser
}

func (f *FaultyRelay) statedDialID(issued string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.values.DialID != "" {
		return f.values.DialID
	}
	return issued
}

func (f *FaultyRelay) currentEndpoints() []relayproto.Endpoint {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.endpointsSet {
		return append([]relayproto.Endpoint(nil), f.endpoints...)
	}
	return []relayproto.Endpoint{{Protocol: relayproto.ProtocolWebSocket, URL: "wss://" + f.address + relayproto.PathConnect}}
}

func (f *FaultyRelay) dialerTag(key string) string {
	f.mu.Lock()
	fresh := f.freshTags
	f.mu.Unlock()
	if fresh {
		raw := make([]byte, 16)
		_, _ = rand.Read(raw)
		return base64.RawURLEncoding.EncodeToString(raw)
	}
	sum := sha256.Sum256([]byte("peers relay e2e dialer tag\x00" + key))
	return base64.RawURLEncoding.EncodeToString(sum[:16])
}

// JoinTo offers dials naming dialID to targetID's registration. An empty
// targetID removes the rule.
func (f *FaultyRelay) JoinTo(dialID, targetID string) {
	f.mu.Lock()
	if targetID == "" {
		delete(f.joinTo, dialID)
	} else {
		f.joinTo[dialID] = targetID
	}
	f.mu.Unlock()
}

// Tamper flips every bit of the byte at offset in the dialer-to-target
// direction of relayed connections spliced later. A negative offset turns
// tampering off.
func (f *FaultyRelay) Tamper(offset int64) {
	f.mu.Lock()
	if offset < 0 {
		f.tamper = -1
	} else {
		f.tamper = offset
	}
	f.mu.Unlock()
}

// Refuse answers every later request to endpoint with r. An empty Code removes
// the rule.
func (f *FaultyRelay) Refuse(endpoint string, r FaultyRefusal) error {
	if !faultyEndpointKnown(endpoint) {
		return fmt.Errorf("node: faulty relay: unknown endpoint %q", endpoint)
	}
	if r.Code == "" {
		f.mu.Lock()
		delete(f.refusals, endpoint)
		f.mu.Unlock()
		return nil
	}
	if r.Status == 0 && relayproto.Code(r.Code).Status() == 0 {
		return fmt.Errorf("node: faulty relay: code %q needs a Status", r.Code)
	}
	f.mu.Lock()
	f.refusals[endpoint] = r
	f.mu.Unlock()
	return nil
}

// Redirect answers every later request to endpoint with a 307 to location. An
// empty location removes the rule.
func (f *FaultyRelay) Redirect(endpoint, location string) error {
	if !faultyEndpointKnown(endpoint) {
		return fmt.Errorf("node: faulty relay: unknown endpoint %q", endpoint)
	}
	f.mu.Lock()
	if location == "" {
		delete(f.redirects, endpoint)
	} else {
		f.redirects[endpoint] = location
	}
	f.mu.Unlock()
	return nil
}

// Endpoints states eps in later dial events, dial answers and accept answers.
// Nil restores the default websocket endpoint.
func (f *FaultyRelay) Endpoints(eps []FaultyEndpoint) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if eps == nil {
		f.endpoints = nil
		f.endpointsSet = false
		return
	}
	converted := make([]relayproto.Endpoint, 0, len(eps))
	for _, ep := range eps {
		converted = append(converted, relayproto.Endpoint{Protocol: ep.Protocol, URL: ep.URL})
	}
	f.endpoints = converted
	f.endpointsSet = true
}

// StateValues states v in place of the relay's own values from now on.
func (f *FaultyRelay) StateValues(v FaultyValues) {
	f.mu.Lock()
	f.values = v
	f.mu.Unlock()
}

// FreshDialerTags gives every dial a dialer tag of its own when on, and a tag
// fixed per presented key otherwise.
func (f *FaultyRelay) FreshDialerTags(on bool) {
	f.mu.Lock()
	f.freshTags = on
	f.mu.Unlock()
}

// CloseAtAccept closes every TCP connection right after accept when on.
func (f *FaultyRelay) CloseAtAccept(on bool) {
	f.mu.Lock()
	f.closeAtAccept = on
	f.mu.Unlock()
}

// AnswerDials makes every later dial be answered 200 with the current endpoints
// at once, without notifying the target, when on.
func (f *FaultyRelay) AnswerDials(on bool) {
	f.mu.Lock()
	f.answerDials = on
	f.mu.Unlock()
}

// Supersede writes superseded on the registration of rendezvous id and ends
// its stream, reporting false when there is none.
func (f *FaultyRelay) Supersede(id string) bool {
	f.mu.Lock()
	reg := f.registrations[id]
	f.mu.Unlock()
	if reg == nil {
		return false
	}
	f.endRegistration(reg, relayproto.EventSuperseded, relayproto.Superseded{})
	return true
}

// Registered reports whether id has an open registration.
func (f *FaultyRelay) Registered(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.registrations[id] != nil
}

// InvalidateKey writes key_invalid with code on every registration of apiKey,
// closes the relayed connections it takes part in with 4002, and answers its
// later requests with code. It reports false when no request ever presented the
// key.
func (f *FaultyRelay) InvalidateKey(apiKey string, code relayproto.Code) bool {
	f.mu.Lock()
	f.waitPairings()
	if !f.seenKeys[apiKey] {
		f.mu.Unlock()
		return false
	}
	f.invalidKeys[apiKey] = code
	var regs []*faultyRegistration
	for _, reg := range f.regsByID {
		if reg.key == apiKey {
			regs = append(regs, reg)
		}
	}
	var relayed []*faultyRelayed
	for rc := range f.relayed {
		if rc.dialerKey == apiKey || rc.targetKey == apiKey {
			relayed = append(relayed, rc)
		}
	}
	f.mu.Unlock()
	for _, reg := range regs {
		f.endRegistration(reg, relayproto.EventKeyInvalid, relayproto.KeyInvalid{Code: code})
	}
	for _, rc := range relayed {
		f.closeRelayed(rc, uint16(relayproto.CloseKeyInvalid), relayproto.CloseKeyInvalid.Reason(), nil)
	}
	return true
}

// CloseRelayed closes every relayed connection notified on the registration of
// id with code and its reason string on both sides, returning how many.
func (f *FaultyRelay) CloseRelayed(id string, code relayproto.CloseCode) int {
	f.mu.Lock()
	f.waitPairings()
	var targets []*faultyRelayed
	for rc := range f.relayed {
		if rc.targetID == id {
			targets = append(targets, rc)
		}
	}
	f.mu.Unlock()
	for _, rc := range targets {
		f.closeRelayed(rc, uint16(code), code.Reason(), nil)
	}
	return len(targets)
}

// HoldRegistrations makes every later registration wait until it is turned off
// again, so a test can read a state a lost registration left behind without
// racing the next successful registration.
func (f *FaultyRelay) HoldRegistrations(on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.holdRegistrations = on
	if !on && f.heldRegs != nil {
		close(f.heldRegs)
		f.heldRegs = nil
	}
}

// registrationHold returns the channel a registration waits on while
// registrations are held, or nil when they are not.
func (f *FaultyRelay) registrationHold() chan struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.holdRegistrations {
		return nil
	}
	if f.heldRegs == nil {
		f.heldRegs = make(chan struct{})
	}
	return f.heldRegs
}

// Close stops the relay and closes every connection. It is idempotent.
func (f *FaultyRelay) Close() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	close(f.done)
	server := f.server
	listener := f.listener
	logFile := f.logFile
	dataConns := make([]*relayws.Conn, 0, len(f.dataConns))
	for conn := range f.dataConns {
		dataConns = append(dataConns, conn)
	}
	relayed := make([]*faultyRelayed, 0, len(f.relayed))
	for rc := range f.relayed {
		relayed = append(relayed, rc)
	}
	f.mu.Unlock()

	// Spend each relayed pair's once before closing any data connection, with
	// a body that only closes, so a pump that notices a close afterwards finds
	// the once spent and writes no close frame to the other side; the shutdown
	// closes both sides instead.
	for _, rc := range relayed {
		rc.once.Do(func() {
			_ = rc.dialer.Close()
			_ = rc.target.Close()
		})
	}
	_ = listener.Close()
	if server != nil {
		_ = server.Close()
	}
	for _, conn := range dataConns {
		_ = conn.Close()
	}
	if logFile != nil {
		_ = logFile.Close()
	}
	return nil
}
