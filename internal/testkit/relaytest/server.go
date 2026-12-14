package relaytest

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// defaultUser and defaultKeyID name the relay user and key every key is
// accepted as when Options.Users is nil.
const (
	defaultUser  = "default"
	defaultKeyID = "00000000"
)

// Route templates a script names an endpoint by.
const (
	tplInfo          = "/v2/info"
	tplMe            = "/v2/me"
	tplNonces        = "/v2/nonces"
	tplRegistrations = "/v2/registrations"
	tplKeepalive     = "/v2/registrations/{registration_id}/keepalive"
	tplDials         = "/v2/dials"
	tplAccept        = "/v2/dials/{dial_id}/accept"
	tplDecline       = "/v2/dials/{dial_id}/decline"
	tplConnect       = "/v2/connect"
)

// relayServer is one fake relay: its options, the engine, the HTTP server and
// the scripting state in front of it.
type relayServer struct {
	opts  Options
	addr  string
	auth  *authority
	users *userSource
	// usersList is the current user set, rebuilt and adopted on every change.
	usersList []User
	limits    *limitSource
	usage     *memUsage
	events    *recordingSink
	engine    *relay.Server
	httpSrv   *http.Server
	ln        net.Listener

	rootCAs *x509.CertPool
	caPEM   []byte

	mu         sync.Mutex
	closed     bool
	requests   []Request
	scripts    map[string][]*script
	streams    map[*streamWriter]struct{}
	registered map[string]int
	// dropDialEvent drops the next dial notification in any stream.
	dropDialEvent bool
	// dialEventEndpoints replaces the endpoints of the next dial notification.
	dialEventEndpoints []relayproto.Endpoint

	manualCh chan *RawRequest
}

// authority is the authority a fake relay's certificate chains to, or its
// self-signed leaf.
type authority struct {
	pool *x509.CertPool
	pem  []byte
	cert tls.Certificate
}

// newAuthority builds the relay's certificate naming hosts. A self-signed
// authority has no pool and a leaf signed by its own key.
func newAuthority(t testing.TB, hosts []string, selfSigned bool) *authority {
	t.Helper()
	if len(hosts) == 0 {
		hosts = []string{"127.0.0.1"}
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("relaytest: generate a leaf key: %v", err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: "relaytest relay"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	for _, host := range hosts {
		if ip := net.ParseIP(host); ip != nil {
			leafTmpl.IPAddresses = append(leafTmpl.IPAddresses, ip)
		} else {
			leafTmpl.DNSNames = append(leafTmpl.DNSNames, host)
		}
	}
	var leafDER []byte
	var a *authority
	if selfSigned {
		leafDER, err = x509.CreateCertificate(rand.Reader, leafTmpl, leafTmpl, &leafKey.PublicKey, leafKey)
		if err != nil {
			t.Fatalf("relaytest: sign the self-signed leaf: %v", err)
		}
		a = &authority{pem: pemEncode("CERTIFICATE", leafDER)}
	} else {
		caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("relaytest: generate the authority key: %v", err)
		}
		caTmpl := &x509.Certificate{
			SerialNumber:          big.NewInt(time.Now().UnixNano() + 1),
			Subject:               pkix.Name{CommonName: "relaytest authority"},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(24 * time.Hour),
			IsCA:                  true,
			BasicConstraintsValid: true,
			KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		}
		caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
		if err != nil {
			t.Fatalf("relaytest: sign the authority certificate: %v", err)
		}
		leafDER, err = x509.CreateCertificate(rand.Reader, leafTmpl, caTmpl, &leafKey.PublicKey, caKey)
		if err != nil {
			t.Fatalf("relaytest: sign the leaf certificate: %v", err)
		}
		pool := x509.NewCertPool()
		caCert, err := x509.ParseCertificate(caDER)
		if err != nil {
			t.Fatalf("relaytest: parse the authority certificate: %v", err)
		}
		pool.AddCert(caCert)
		a = &authority{pool: pool, pem: pemEncode("CERTIFICATE", caDER)}
	}
	leaf, err := x509.ParseCertificate(leafDER)
	if err != nil {
		t.Fatalf("relaytest: parse the leaf certificate: %v", err)
	}
	a.cert = tls.Certificate{Certificate: [][]byte{leafDER}, PrivateKey: leafKey, Leaf: leaf}
	return a
}

func pemEncode(kind string, der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der})
}

// newRelayServer returns the fake relay's server for opts and starts serving.
func newRelayServer(t testing.TB, opts Options) *relayServer {
	t.Helper()
	s := &relayServer{
		opts:       opts,
		scripts:    map[string][]*script{},
		streams:    map[*streamWriter]struct{}{},
		registered: map[string]int{},
		manualCh:   make(chan *RawRequest),
	}
	s.auth = newAuthority(t, opts.Hosts, opts.SelfSigned)
	s.rootCAs = s.auth.pool
	s.caPEM = s.auth.pem
	s.usersList = opts.Users
	s.users = newUserSource(opts.Users)
	s.limits = newLimitSource(opts.Users)
	s.usage = &memUsage{}
	s.events = &recordingSink{}
	s.startAt(t, "127.0.0.1:0")
	return s
}

// startAt binds addr and serves the engine on it.
func (s *relayServer) startAt(t testing.TB, addr string) {
	t.Helper()
	ln, err := listenAt(addr)
	if err != nil {
		t.Fatalf("relaytest: listen on %s: %v", addr, err)
	}
	s.mu.Lock()
	usersList := s.usersList
	limits := s.limits
	s.mu.Unlock()
	listenAddr := ln.Addr().String()
	cfg := relay.DefaultConfig()
	cfg.Address = listenAddr
	cfg.Mode = relay.ModeOff
	cfg.TLS = nil
	applyDurations(&cfg, s.opts.Durations)
	var tagKey [32]byte
	copy(tagKey[:], "relaytest-dialer-tag-key")
	users := newUserSource(usersList)
	engine, err := relay.New(cfg, relay.Deps{
		Users: users, Limits: limits, Usage: s.usage, Events: s.events, DialerTagKey: tagKey,
		Clock: s.opts.Clock,
	})
	if err != nil {
		_ = ln.Close()
		t.Fatalf("relaytest: build the engine: %v", err)
	}
	srv := &http.Server{
		Handler:        &middleware{srv: s, engine: engine.Handler()},
		TLSConfig:      &tls.Config{Certificates: []tls.Certificate{s.auth.cert}, NextProtos: []string{"http/1.1"}},
		MaxHeaderBytes: 8 << 10,
	}
	s.mu.Lock()
	s.ln = ln
	s.addr = listenAddr
	s.users = users
	s.engine = engine
	s.httpSrv = srv
	s.mu.Unlock()
	go func() { _ = srv.Serve(tls.NewListener(ln, srv.TLSConfig)) }()
}

// address returns the relay's canonical host:port.
func (s *relayServer) address() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addr
}

// restart stops the server and starts a new engine on the same address.
func (s *relayServer) restart(t testing.TB) {
	t.Helper()
	s.mu.Lock()
	addr := s.addr
	s.mu.Unlock()
	s.stopHTTP()
	s.startAt(t, addr)
}

// stopHTTP shuts the engine down and closes the listener.
func (s *relayServer) stopHTTP() {
	if s.httpSrv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = s.httpSrv.Shutdown(ctx)
		cancel()
	}
	if s.engine != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = s.engine.Shutdown(ctx)
		cancel()
	}
	s.closeStreams()
	// Close the listener explicitly so a restart on the same address cannot race
	// a listener Shutdown has not yet released.
	s.mu.Lock()
	ln := s.ln
	s.ln = nil
	s.mu.Unlock()
	if ln != nil {
		_ = ln.Close()
	}
}

// listenAt binds addr, retrying briefly so a restart rebinding a just-freed
// address does not fail on the transient "address already in use".
func listenAt(addr string) (net.Listener, error) {
	deadline := time.Now().Add(2 * time.Second)
	for {
		ln, err := net.Listen("tcp", addr)
		if err == nil {
			return ln, nil
		}
		if time.Now().After(deadline) {
			return nil, err
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// close stops the server and releases its port.
func (s *relayServer) close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.mu.Unlock()
	s.stopHTTP()
}

// applyDurations overrides the engine's timeouts with the non-zero durations.
func applyDurations(cfg *relay.Config, d Durations) {
	if d.HeartbeatInterval > 0 {
		cfg.HeartbeatInterval = d.HeartbeatInterval
	}
	if d.RegistrationTimeout > 0 {
		cfg.RegistrationTimeout = d.RegistrationTimeout
	}
	if d.AcceptTimeout > 0 {
		cfg.AcceptTimeout = d.AcceptTimeout
	}
	if d.TokenLifetime > 0 {
		cfg.TokenLifetime = d.TokenLifetime
	}
	if d.PairTimeout > 0 {
		cfg.PairTimeout = d.PairTimeout
	}
	if d.IdleTimeout > 0 {
		cfg.IdleTimeout = d.IdleTimeout
	}
}

// userSource is the engine's in-memory UserSource.
type userSource struct {
	mu        sync.RWMutex
	lookup    map[[32]byte]relay.KeyInfo
	has       map[string]bool
	acceptAll bool
}

func newUserSource(users []User) *userSource {
	u := &userSource{lookup: map[[32]byte]relay.KeyInfo{}, has: map[string]bool{}}
	if len(users) == 0 {
		u.acceptAll = true
		return u
	}
	for _, user := range users {
		u.has[user.Name] = true
		for _, key := range user.Keys {
			hash := sha256.Sum256([]byte(key.Secret))
			u.lookup[hash] = relay.KeyInfo{User: user.Name, KeyID: key.ID, State: keyState(key.State)}
		}
	}
	return u
}

func keyState(s KeyState) relay.KeyState {
	switch s {
	case KeyRevoked:
		return relay.KeyRevoked
	case UserDisabled:
		return relay.UserDisabled
	default:
		return relay.KeyValid
	}
}

func (u *userSource) Lookup(hash [32]byte) (relay.KeyInfo, bool) {
	u.mu.RLock()
	defer u.mu.RUnlock()
	if u.acceptAll {
		return relay.KeyInfo{User: defaultUser, KeyID: defaultKeyID, State: relay.KeyValid}, true
	}
	info, ok := u.lookup[hash]
	return info, ok
}

func (u *userSource) HasUser(user string) bool {
	u.mu.RLock()
	defer u.mu.RUnlock()
	if u.acceptAll {
		return true
	}
	return u.has[user]
}

// limitSource is the engine's in-memory LimitSource.
type limitSource struct {
	mu     sync.RWMutex
	limits map[string]relay.Limits
}

func newLimitSource(users []User) *limitSource {
	l := &limitSource{limits: map[string]relay.Limits{}}
	for _, user := range users {
		l.limits[user.Name] = convertLimits(user.Limits)
	}
	return l
}

func convertLimits(in Limits) relay.Limits {
	return relay.Limits{
		Registrations:           in.Registrations,
		RelayedConnections:      in.RelayedConnections,
		ControlConnections:      in.ControlConnections,
		AttemptsPerMinute:       in.AttemptsPerMinute,
		DialsPerTargetPerMinute: in.DialsPerTargetPerMinute,
		Bandwidth:               in.Bandwidth,
		Quota:                   in.Quota,
		QuotaPeriod:             relay.QuotaPeriod(in.QuotaPeriod),
	}
}

func (l *limitSource) LimitsFor(user string) relay.Limits {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if limits, ok := l.limits[user]; ok {
		return limits
	}
	return relay.Limits{}
}

// replace rebuilds the limits in place, so an engine that captured this source
// sees the new set.
func (l *limitSource) replace(users []User) {
	next := map[string]relay.Limits{}
	for _, user := range users {
		next[user.Name] = convertLimits(user.Limits)
	}
	l.mu.Lock()
	l.limits = next
	l.mu.Unlock()
}

// memUsage is an in-memory UsageStore.
type memUsage struct {
	mu   sync.Mutex
	snap relay.UsageSnapshot
}

func (u *memUsage) Load() (relay.UsageSnapshot, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.snap, nil
}

func (u *memUsage) Save(snap relay.UsageSnapshot) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.snap = snap
	return nil
}

// recordingSink records the engine's events.
type recordingSink struct {
	mu     sync.Mutex
	events []relay.Event
}

func (r *recordingSink) Event(ev relay.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, ev)
}

// answeredWriter records whether a manual exchange was answered through it, so
// the handler can tell an answered exchange from one the test left open.
type answeredWriter struct {
	http.ResponseWriter
	answered bool
}

func (w *answeredWriter) WriteHeader(code int) {
	w.answered = true
	w.ResponseWriter.WriteHeader(code)
}

func (w *answeredWriter) Write(b []byte) (int, error) {
	w.answered = true
	return w.ResponseWriter.Write(b)
}

// Flush passes the flush through and counts it as an answer: flushing commits
// the response, so the exchange can no longer end without one.
func (w *answeredWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		w.answered = true
		f.Flush()
	}
}

// Hijack passes the connection to the test and counts the exchange as answered:
// the test owns the connection from then on, so Close must not abort it.
func (w *answeredWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("relaytest: the response writer is not a hijacker")
	}
	conn, rw, err := h.Hijack()
	if err == nil {
		w.answered = true
	}
	return conn, rw, err
}

// Unwrap exposes the wrapped writer so http.ResponseController can reach the
// optional interfaces this type does not forward itself.
func (w *answeredWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// middleware runs the scripting in front of the engine.
type middleware struct {
	srv    *relayServer
	engine http.Handler
}

func (m *middleware) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s := m.srv
	s.record(r)
	if s.opts.Manual {
		aw := &answeredWriter{ResponseWriter: w}
		rr := &RawRequest{req: r, w: aw, done: make(chan struct{}), served: make(chan struct{})}
		defer rr.finish()
		select {
		case s.manualCh <- rr:
		case <-r.Context().Done():
			panic(http.ErrAbortHandler)
		}
		select {
		case <-rr.done:
		case <-r.Context().Done():
		}
		if !aw.answered {
			// An unanswered exchange ends with no response. Returning here
			// would let the server answer it with its implicit 200, so a
			// request that ends with its context would answer itself.
			panic(http.ErrAbortHandler)
		}
		return
	}
	tpl := routeTemplate(r)
	if tpl == tplRegistrations {
		s.serveStream(w, r, s.takeScript(tpl), m.engine)
		return
	}
	sc := s.takeScript(tpl)
	if sc == nil {
		m.engine.ServeHTTP(w, r)
		return
	}
	s.serveScripted(w, r, sc, m.engine)
}

// serveScripted answers a request with a script's answer-side faults.
func (s *relayServer) serveScripted(w http.ResponseWriter, r *http.Request, sc *script, engine http.Handler) {
	if sc.refuse != nil {
		writeErrorBody(w, *sc.refuse)
		return
	}
	if sc.redirect != "" {
		w.Header().Set("Location", sc.redirect)
		w.WriteHeader(http.StatusTemporaryRedirect)
		return
	}
	if sc.oversizeHeaders > 0 {
		w.Header().Set("X-Oversize", strings.Repeat("a", sc.oversizeHeaders))
		w.WriteHeader(http.StatusOK)
		return
	}
	if sc.oversizeBody > 0 {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(bytes.Repeat([]byte("a"), sc.oversizeBody))
		return
	}
	recorder := &bufferWriter{header: http.Header{}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		engine.ServeHTTP(recorder, r)
	}()
	if sc.holdDialAnswer != nil {
		if sc.taken != nil {
			close(sc.taken)
		}
		<-sc.holdDialAnswer
	}
	<-done
	body := recorder.body.Bytes()
	if len(sc.wrongAnswer) > 0 {
		body = rewriteJSONFields(body, sc.wrongAnswer)
	}
	recorder.flushTo(w, body)
}

// serveStream serves a registration stream with the rewriter in place. It reads
// the request body to learn the rendezvous id, so Registered and Supersede can
// find the stream.
func (s *relayServer) serveStream(w http.ResponseWriter, r *http.Request, sc *script, engine http.Handler) {
	if sc != nil && sc.stallStream {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-r.Context().Done()
		return
	}
	if sc != nil && sc.refuse != nil {
		writeErrorBody(w, *sc.refuse)
		return
	}
	rendezvous := ""
	if r.Body != nil {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 64<<10))
		r.Body = io.NopCloser(bytes.NewReader(body))
		var req relayproto.RegistrationRequest
		if json.Unmarshal(body, &req) == nil {
			rendezvous = req.RendezvousID
		}
	}
	sw := newStreamWriter(s, w, rendezvous)
	if sc != nil {
		sw.eventWrong = sc.wrongEvent
		sw.oversizeLine = sc.oversizeLine
	}
	s.mu.Lock()
	s.streams[sw] = struct{}{}
	s.mu.Unlock()
	defer func() {
		// Mark the stream dead under its lock before the handler returns, so an
		// in-flight injection finishes before net/http finishes the response.
		sw.mu.Lock()
		sw.dead = true
		live := sw.marked
		sw.mu.Unlock()
		s.mu.Lock()
		delete(s.streams, sw)
		if live {
			s.registered[rendezvous]--
			if s.registered[rendezvous] <= 0 {
				delete(s.registered, rendezvous)
			}
		}
		s.mu.Unlock()
	}()
	engine.ServeHTTP(sw, r)
}

// writeErrorBody writes a relay refusal.
func writeErrorBody(w http.ResponseWriter, body relayproto.ErrorBody) {
	status := body.Error.Code.Status()
	if status == 0 {
		status = http.StatusBadRequest
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// rewriteJSONFields sets the top-level fields of a JSON object.
func rewriteJSONFields(body []byte, fields map[string]any) []byte {
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil {
		return body
	}
	for field, value := range fields {
		obj[field] = value
	}
	out, err := json.Marshal(obj)
	if err != nil {
		return body
	}
	return out
}

// bufferWriter records an answer so it can be rewritten before it is sent.
type bufferWriter struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (b *bufferWriter) Header() http.Header { return b.header }

func (b *bufferWriter) WriteHeader(status int) {
	if b.status == 0 {
		b.status = status
	}
}

func (b *bufferWriter) Write(p []byte) (int, error) {
	if b.status == 0 {
		b.status = http.StatusOK
	}
	return b.body.Write(p)
}

func (b *bufferWriter) flushTo(w http.ResponseWriter, body []byte) {
	for k, vs := range b.header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	status := b.status
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// routeTemplate returns the route template of r.
func routeTemplate(r *http.Request) string {
	path := r.URL.Path
	switch {
	case path == tplInfo && r.Method == http.MethodGet:
		return tplInfo
	case path == tplMe && r.Method == http.MethodGet:
		return tplMe
	case path == tplNonces && r.Method == http.MethodPost:
		return tplNonces
	case path == tplRegistrations && r.Method == http.MethodPost:
		return tplRegistrations
	case path == tplDials && r.Method == http.MethodPost:
		return tplDials
	case path == tplConnect && r.Method == http.MethodGet:
		return tplConnect
	case strings.HasPrefix(path, "/v2/registrations/") && strings.HasSuffix(path, "/keepalive"):
		return tplKeepalive
	case strings.HasPrefix(path, "/v2/dials/") && strings.HasSuffix(path, "/accept"):
		return tplAccept
	case strings.HasPrefix(path, "/v2/dials/") && strings.HasSuffix(path, "/decline"):
		return tplDecline
	}
	return path
}

// record appends a redacted record of r.
func (s *relayServer) record(r *http.Request) {
	header := r.Header.Clone()
	hasToken := false
	if auth := header.Get("Authorization"); auth != "" {
		if strings.HasPrefix(auth, "Bearer "+relayproto.TokenPrefix) {
			hasToken = true
		}
		header.Set("Authorization", "[redacted]")
	}
	query := r.URL.Query()
	if query.Has("token") {
		query.Set("token", "[redacted]")
	}
	var reqBody []byte
	if r.Body != nil {
		reqBody, _ = io.ReadAll(io.LimitReader(r.Body, 64<<10))
		r.Body = io.NopCloser(bytes.NewReader(reqBody))
	}
	purpose := relayproto.Purpose("")
	if r.Method == http.MethodPost && r.URL.Path == relayproto.PathDials {
		var dial relayproto.DialRequest
		if json.Unmarshal(reqBody, &dial) == nil {
			purpose = dial.Purpose
		}
	}
	s.mu.Lock()
	s.requests = append(s.requests, Request{
		Method:   r.Method,
		Path:     r.URL.Path,
		Query:    query,
		Header:   header,
		HasKey:   r.Header.Get("Authorization") != "" && !hasToken,
		HasToken: hasToken,
		Body:     reqBody,
		Purpose:  purpose,
	})
	s.mu.Unlock()
}

// takeScript pops the next script queued for tpl.
func (s *relayServer) takeScript(tpl string) *script {
	s.mu.Lock()
	defer s.mu.Unlock()
	queue := s.scripts[tpl]
	if len(queue) == 0 {
		return nil
	}
	s.scripts[tpl] = queue[1:]
	return queue[0]
}

// pushScript queues sc for tpl.
func (s *relayServer) pushScript(tpl string, sc *script) {
	s.mu.Lock()
	s.scripts[tpl] = append(s.scripts[tpl], sc)
	s.mu.Unlock()
}

// closeStreams closes every open registration stream.
func (s *relayServer) closeStreams() {
	s.mu.Lock()
	streams := make([]*streamWriter, 0, len(s.streams))
	for sw := range s.streams {
		streams = append(streams, sw)
	}
	s.mu.Unlock()
	for _, sw := range streams {
		sw.close()
	}
}

// script is the fault a scripted request answers with.
type script struct {
	refuse          *relayproto.ErrorBody
	redirect        string
	oversizeHeaders int
	oversizeBody    int
	wrongAnswer     map[string]any
	wrongEvent      map[string]fieldValue
	oversizeLine    int
	stallStream     bool
	holdDialAnswer  <-chan struct{}
	taken           chan struct{}
}

// fieldValue is one field of a stream event a script rewrites.
type fieldValue struct {
	field string
	value any
}

// streamWriter rewrites registration-stream events before they reach the
// client. Supersede and StallRegistrations act on it from outside its handler.
type streamWriter struct {
	srv          *relayServer
	w            http.ResponseWriter
	rendezvous   string
	mu           sync.Mutex
	pending      []byte
	eventWrong   map[string]fieldValue
	oversizeLine int
	stalled      bool
	dead         bool
	headerSent   bool
	// marked records that the stream's registration has been counted as live.
	marked bool
}

func newStreamWriter(srv *relayServer, w http.ResponseWriter, rendezvous string) *streamWriter {
	return &streamWriter{srv: srv, w: w, rendezvous: rendezvous}
}

func (w *streamWriter) Header() http.Header { return w.w.Header() }

func (w *streamWriter) WriteHeader(status int) {
	w.mu.Lock()
	w.headerSent = true
	w.markAnsweredLocked(status)
	w.mu.Unlock()
	w.w.WriteHeader(status)
}

// markAnsweredLocked counts the stream's registration as live once the engine
// has answered it with its registered event, which the engine writes only after
// it installs the registration. Counting the request instead would let a test
// that waits for the registration dial while the engine has not recorded it.
func (w *streamWriter) markAnsweredLocked(status int) {
	if w.marked || w.rendezvous == "" || status != http.StatusOK ||
		w.Header().Get("Content-Type") != "text/event-stream" {
		return
	}
	w.marked = true
	w.srv.mu.Lock()
	w.srv.registered[w.rendezvous]++
	w.srv.mu.Unlock()
}

func (w *streamWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.dead {
		return 0, errors.New("relaytest: stream closed by a script")
	}
	w.pending = append(w.pending, p...)
	for {
		idx := bytes.Index(w.pending, []byte("\n\n"))
		if idx < 0 {
			break
		}
		block := string(w.pending[:idx+2])
		w.pending = w.pending[idx+2:]
		w.emit(block)
	}
	if len(w.pending) > 0 {
		_, err := w.w.Write(w.pending)
		w.pending = nil
		return len(p), err
	}
	return len(p), nil
}

// emit writes one complete SSE block, applying the stream scripts.
func (w *streamWriter) emit(block string) {
	name, data, ok := parseSSEBlock(block)
	if !ok {
		_, _ = io.WriteString(w.w, block)
		w.flush()
		return
	}
	if name == relayproto.EventDial {
		if w.srv.dropDialEventNow() {
			return
		}
		if eps, set := w.srv.takeDialEventEndpoints(); set {
			data = rewriteEventField(data, fieldValue{field: "endpoints", value: eps})
		}
	}
	if w.stalled && name == relayproto.EventHeartbeat {
		return
	}
	if fv, found := w.eventWrong[name]; found {
		data = rewriteEventField(data, fv)
	}
	w.writeBlock(name, data)
	if w.oversizeLine > 0 {
		_, _ = io.WriteString(w.w, "event: "+name+"\ndata: "+strings.Repeat("a", w.oversizeLine)+"\n\n")
		w.oversizeLine = 0
	}
	w.flush()
}

func (w *streamWriter) writeBlock(name, data string) {
	_, _ = io.WriteString(w.w, "event: "+name+"\ndata: "+data+"\n\n")
}

func (w *streamWriter) flush() {
	if f, ok := w.w.(http.Flusher); ok {
		f.Flush()
	}
}

// Flush implements http.Flusher.
func (w *streamWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.headerSent {
		w.w.WriteHeader(http.StatusOK)
		w.headerSent = true
		w.markAnsweredLocked(http.StatusOK)
	}
	if f, ok := w.w.(http.Flusher); ok {
		f.Flush()
	}
}

// Unwrap returns the underlying writer, so ResponseController reaches its
// deadline methods.
func (w *streamWriter) Unwrap() http.ResponseWriter { return w.w }

// close ends the stream; the engine's next write fails and the handler returns.
func (w *streamWriter) close() {
	w.mu.Lock()
	w.dead = true
	w.mu.Unlock()
}

// inject writes a superseded event and closes the stream.
func (w *streamWriter) inject(name, data string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.dead {
		return
	}
	if !w.headerSent {
		w.w.WriteHeader(http.StatusOK)
		w.headerSent = true
	}
	w.writeBlock(name, data)
	w.flush()
	w.dead = true
}

// injectEvent writes one event on the stream without closing it, through the
// same rewriting paths as an engine-written event.
func (w *streamWriter) injectEvent(name, data string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.dead {
		return
	}
	w.emit("event: " + name + "\ndata: " + data + "\n\n")
	w.flush()
}

// injectEvent writes one event on an open registration stream, reporting
// whether a stream was open. It acts only when exactly one stream is open, so
// it never picks an arbitrary stream when several are.
func (s *relayServer) injectEvent(name string, data any) bool {
	payload, err := json.Marshal(data)
	if err != nil {
		return false
	}
	s.mu.Lock()
	var only *streamWriter
	if len(s.streams) == 1 {
		for sw := range s.streams {
			only = sw
		}
	}
	s.mu.Unlock()
	if only == nil {
		return false
	}
	only.injectEvent(name, string(payload))
	return true
}

// parseSSEBlock returns the event name and data of an SSE block.
func parseSSEBlock(block string) (name, data string, ok bool) {
	for _, line := range strings.Split(block, "\n") {
		switch {
		case strings.HasPrefix(line, "event: "):
			name = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			data = strings.TrimPrefix(line, "data: ")
		}
	}
	return name, data, name != ""
}

// rewriteEventField sets a field of an event's JSON data.
func rewriteEventField(data string, fv fieldValue) string {
	var obj map[string]any
	if err := json.Unmarshal([]byte(data), &obj); err != nil {
		return data
	}
	if fv.field == "endpoints" {
		if eps, ok := fv.value.([]relayproto.Endpoint); ok {
			obj[fv.field] = eps
			out, err := json.Marshal(obj)
			if err != nil {
				return data
			}
			return string(out)
		}
	}
	obj[fv.field] = fv.value
	out, err := json.Marshal(obj)
	if err != nil {
		return data
	}
	return string(out)
}

// dropDialEventNow reports whether the next dial event is to be dropped.
func (s *relayServer) dropDialEventNow() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.dropDialEvent {
		return false
	}
	s.dropDialEvent = false
	return true
}

// takeDialEventEndpoints returns the endpoints the next dial event states.
func (s *relayServer) takeDialEventEndpoints() ([]relayproto.Endpoint, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dialEventEndpoints == nil {
		return nil, false
	}
	eps := s.dialEventEndpoints
	s.dialEventEndpoints = nil
	return eps, true
}

// isRegistered reports whether a rendezvous id has an open registration.
func (s *relayServer) isRegistered(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.registered[id] > 0
}

// supersede sends a superseded event on the stream for id, reporting whether a
// stream matched.
func (s *relayServer) supersede(id string) bool {
	s.mu.Lock()
	var found *streamWriter
	for sw := range s.streams {
		if sw.rendezvous == id {
			found = sw
			break
		}
	}
	s.mu.Unlock()
	if found == nil {
		return false
	}
	found.inject(relayproto.EventSuperseded, "{}")
	return true
}

// stallStreams stops the heartbeats of the streams open now.
func (s *relayServer) stallStreams() {
	s.mu.Lock()
	streams := make([]*streamWriter, 0, len(s.streams))
	for sw := range s.streams {
		streams = append(streams, sw)
	}
	s.mu.Unlock()
	for _, sw := range streams {
		sw.mu.Lock()
		sw.stalled = true
		sw.mu.Unlock()
	}
}

// setUsers replaces the users and adopts the change through the engine. The
// limits are changed in place, because the engine captured the source at New.
func (s *relayServer) setUsers(users []User) {
	s.mu.Lock()
	s.usersList = users
	s.users = newUserSource(users)
	s.limits.replace(users)
	engine := s.engine
	engineUsers := s.users
	s.mu.Unlock()
	if engine != nil {
		engine.SetUsers(engineUsers)()
	}
}
