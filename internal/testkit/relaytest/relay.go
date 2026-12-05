package relaytest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"math/big"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/relayaddr"
)

// Options configures a fake relay.
type Options struct {
	// Hosts are the names and IP addresses in the relay's certificate; nil
	// means 127.0.0.1.
	Hosts []string
	// Keys are the API keys the relay accepts; nil accepts every key.
	Keys []string
	// Manual delivers every leg to Next instead of answering it.
	Manual bool
	// SelfSigned makes the relay present a self-signed leaf naming its hosts,
	// signed by its own key.
	SelfSigned bool
}

// LegKind is the request a connection carried in its ClientHello.
type LegKind uint8

// The leg kinds.
const (
	// KindNone is a connection that sent no ClientHello or no request in it.
	KindNone LegKind = iota
	// KindRegister is a registration leg.
	KindRegister
	// KindDial is a dial leg.
	KindDial
	// KindAccept is an accept leg.
	KindAccept
)

// LegRecord is one accepted connection as the relay observed it.
type LegRecord struct {
	// Kind is the request the connection carried; KindNone for a connection
	// that sent no ClientHello.
	Kind LegKind
	// APIKey is the key the ClientHello carried.
	APIKey string
	// RendezvousID is the rendezvous id a registration or dial named, or the
	// target's id once an accept leg joins.
	RendezvousID string
}

// Relay is a fake relay listening on a loopback port. New registers its Close
// with the test's cleanup.
type Relay struct {
	addr        string
	hosts       []string
	selfSigned  bool
	rootCAs     *x509.CertPool
	caPEM       []byte
	fingerprint string
	tlsConfig   *tls.Config
	listener    net.Listener
	manual      bool
	done        chan struct{}
	closeOnce   sync.Once

	mu            sync.Mutex
	legs          []*legRecord
	changed       chan struct{}
	conns         map[net.Conn]struct{}
	registrations map[string]*registration
	joins         map[string]*join
	keys          map[string]struct{}
	anyKey        bool
	pong          bool
	refuseNext    map[LegKind][]refusal
	stallNext     map[LegKind]int
	manualLegs    chan *Leg
}

// New starts a fake relay and closes it at t's cleanup. It listens on
// 127.0.0.1 at a port the operating system chooses and serves a certificate
// for opts.Hosts, or for 127.0.0.1 when Hosts is nil.
func New(t testing.TB, opts Options) *Relay {
	t.Helper()
	cert, roots, caPEM, fingerprint := newCertificate(t, opts.Hosts, opts.SelfSigned)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("relaytest: listen on loopback: %v", err)
	}
	addr, err := relayaddr.Canonical(listener.Addr().String())
	if err != nil {
		_ = listener.Close()
		t.Fatalf("relaytest: canonicalize listener address %q: %v", listener.Addr(), err)
	}
	r := &Relay{
		addr:        addr,
		hosts:       append([]string(nil), opts.Hosts...),
		selfSigned:  opts.SelfSigned,
		rootCAs:     roots,
		caPEM:       caPEM,
		fingerprint: fingerprint,
		tlsConfig: &tls.Config{
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS13,
			NextProtos:   []string{relaypb.ALPN},
		},
		listener:      listener,
		manual:        opts.Manual,
		done:          make(chan struct{}),
		changed:       make(chan struct{}),
		conns:         make(map[net.Conn]struct{}),
		registrations: make(map[string]*registration),
		joins:         make(map[string]*join),
		anyKey:        opts.Keys == nil,
		keys:          make(map[string]struct{}, len(opts.Keys)),
		pong:          true,
		refuseNext:    make(map[LegKind][]refusal),
		stallNext:     make(map[LegKind]int),
	}
	for _, key := range opts.Keys {
		r.keys[key] = struct{}{}
	}
	if opts.Manual {
		r.manualLegs = make(chan *Leg)
	}
	t.Cleanup(r.Close)
	go r.accept()
	return r
}

// newCertificate creates a CA and a leaf certificate for hosts, returning the
// leaf's chain, a pool trusting the CA, the CA's PEM and the leaf's
// SubjectPublicKeyInfo fingerprint as 64 lowercase hexadecimal digits.
func newCertificate(t testing.TB, hosts []string, selfSigned bool) (tls.Certificate, *x509.CertPool, []byte, string) {
	t.Helper()
	if len(hosts) == 0 {
		hosts = []string{"127.0.0.1"}
	}
	if selfSigned {
		return newSelfSignedCertificate(t, hosts)
	}
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("relaytest: generate the CA key: %v", err)
	}
	now := time.Now()
	caTemplate := &x509.Certificate{
		SerialNumber:          serialNumber(t),
		Subject:               pkix.Name{CommonName: "relaytest CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.AddDate(10, 0, 0),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("relaytest: create the CA certificate: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("relaytest: parse the CA certificate: %v", err)
	}

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("relaytest: generate the leaf key: %v", err)
	}
	leafTemplate := &x509.Certificate{
		SerialNumber:          serialNumber(t),
		Subject:               pkix.Name{CommonName: hosts[0]},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.AddDate(1, 0, 0),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	for _, host := range hosts {
		if ip := net.ParseIP(host); ip != nil {
			leafTemplate.IPAddresses = append(leafTemplate.IPAddresses, ip)
		} else {
			leafTemplate.DNSNames = append(leafTemplate.DNSNames, host)
		}
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("relaytest: create the leaf certificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(leafDER)
	if err != nil {
		t.Fatalf("relaytest: parse the leaf certificate: %v", err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(caCert)
	fingerprint := sha256.Sum256(leaf.RawSubjectPublicKeyInfo)
	return tls.Certificate{
		Certificate: [][]byte{leafDER, caDER},
		PrivateKey:  leafKey,
		Leaf:        leaf,
	}, roots, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), hex.EncodeToString(fingerprint[:])
}

// newSelfSignedCertificate creates a leaf signed by its own key for hosts. The
// pool it returns trusts nothing, because the certificate has no authority.
func newSelfSignedCertificate(t testing.TB, hosts []string) (tls.Certificate, *x509.CertPool, []byte, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("relaytest: generate the self-signed key: %v", err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          serialNumber(t),
		Subject:               pkix.Name{CommonName: hosts[0]},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.AddDate(1, 0, 0),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	for _, host := range hosts {
		if ip := net.ParseIP(host); ip != nil {
			tmpl.IPAddresses = append(tmpl.IPAddresses, ip)
		} else {
			tmpl.DNSNames = append(tmpl.DNSNames, host)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("relaytest: create the self-signed certificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("relaytest: parse the self-signed certificate: %v", err)
	}
	fingerprint := sha256.Sum256(leaf.RawSubjectPublicKeyInfo)
	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
		Leaf:        leaf,
	}, x509.NewCertPool(), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), hex.EncodeToString(fingerprint[:])
}

// RenewSelfSignedCertificate replaces a self-signed relay's certificate with a
// new one for the same hosts and closes every connection, so a client
// reconnects and meets the new certificate without any other change.
func (r *Relay) RenewSelfSignedCertificate(t testing.TB) {
	t.Helper()
	r.mu.Lock()
	if !r.selfSigned {
		r.mu.Unlock()
		t.Fatalf("relaytest: RenewSelfSignedCertificate on a relay with an authority")
	}
	hosts := append([]string(nil), r.hosts...)
	r.mu.Unlock()

	cert, roots, caPEM, fingerprint := newCertificate(t, hosts, true)
	cfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{relaypb.ALPN},
	}
	r.mu.Lock()
	r.tlsConfig = cfg
	r.rootCAs = roots
	r.caPEM = caPEM
	r.fingerprint = fingerprint
	conns := make([]net.Conn, 0, len(r.conns))
	for conn := range r.conns {
		conns = append(conns, conn)
	}
	r.mu.Unlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

// serialNumber returns a random 128-bit certificate serial number.
func serialNumber(t testing.TB) *big.Int {
	t.Helper()
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatalf("relaytest: generate a certificate serial number: %v", err)
	}
	return serial
}

// accept accepts connections until Close closes the listener.
func (r *Relay) accept() {
	for {
		conn, err := r.listener.Accept()
		if err != nil {
			return
		}
		record := r.recordLeg()
		r.mu.Lock()
		r.conns[conn] = struct{}{}
		r.mu.Unlock()
		go r.serve(conn, record)
	}
}

// Addr returns the relay's canonical host:port.
func (r *Relay) Addr() string { return r.addr }

// RootCAs returns the pool that trusts the relay's certificate chain.
func (r *Relay) RootCAs() *x509.CertPool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.rootCAs
}

// CAPEM returns the PEM encoding of the authority that signed the relay's
// certificate, or of the self-signed leaf, so a test can install it where its
// client reads roots.
func (r *Relay) CAPEM() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.caPEM
}

// Fingerprint returns the SHA-256 of the relay certificate's
// SubjectPublicKeyInfo, as 64 lowercase hexadecimal digits.
func (r *Relay) Fingerprint() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.fingerprint
}

// Legs returns every accepted connection in arrival order, the connections
// that sent no ClientHello included.
func (r *Relay) Legs() []LegRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.copyLegsLocked()
}

// WaitLegs waits until n connections have been accepted and returns every
// record in arrival order. It fails t after 30 seconds.
func (r *Relay) WaitLegs(t testing.TB, n int) []LegRecord {
	t.Helper()
	timer := time.NewTimer(30 * time.Second)
	defer timer.Stop()
	for {
		r.mu.Lock()
		have := len(r.legs)
		if have >= n {
			legs := r.copyLegsLocked()
			r.mu.Unlock()
			return legs
		}
		changed := r.changed
		r.mu.Unlock()
		select {
		case <-changed:
		case <-timer.C:
			t.Fatalf("relaytest: %d connections recorded within 30 seconds, want %d", have, n)
			return nil
		}
	}
}

// Next returns the next leg that sent a ClientHello in manual mode. It fails t
// after 30 seconds.
func (r *Relay) Next(t testing.TB) *Leg {
	t.Helper()
	timer := time.NewTimer(30 * time.Second)
	defer timer.Stop()
	select {
	case leg := <-r.manualLegs:
		return leg
	case <-timer.C:
		t.Fatalf("relaytest: no leg sent a ClientHello within 30 seconds")
		return nil
	}
}

// Close stops the relay and closes every connection it accepted. It is
// idempotent.
func (r *Relay) Close() {
	r.closeOnce.Do(func() {
		close(r.done)
		_ = r.listener.Close()
		r.mu.Lock()
		conns := make([]net.Conn, 0, len(r.conns))
		for conn := range r.conns {
			conns = append(conns, conn)
		}
		r.mu.Unlock()
		for _, conn := range conns {
			_ = conn.Close()
		}
	})
}

// SetKeys replaces the API keys the relay accepts. No key is accepted when
// keys is empty.
func (r *Relay) SetKeys(keys ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.anyKey = false
	r.keys = make(map[string]struct{}, len(keys))
	for _, key := range keys {
		r.keys[key] = struct{}{}
	}
}

// RefuseNext makes the relay refuse the next leg of kind with reason, stating
// retryAfter as the retry delay when it is positive.
func (r *Relay) RefuseNext(kind LegKind, reason relaypb.RefuseReason, retryAfter time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refuseNext[kind] = append(r.refuseNext[kind], refusal{reason: reason, retryAfter: retryAfter})
}

// StallNext makes the relay read the ClientHello of the next leg of kind and
// send no answer.
func (r *Relay) StallNext(kind LegKind) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stallNext[kind]++
}

// Supersede sends Superseded on the registration for id and closes it,
// reporting whether a registration existed.
func (r *Relay) Supersede(id string) bool {
	r.mu.Lock()
	reg := r.registrations[id]
	if reg != nil {
		delete(r.registrations, id)
	}
	r.mu.Unlock()
	if reg == nil {
		return false
	}
	_ = reg.leg.send(supersededMessage())
	_ = reg.leg.close()
	return true
}

// DropRegistrations closes every registration leg without sending a message.
func (r *Relay) DropRegistrations() {
	r.mu.Lock()
	regs := make([]*registration, 0, len(r.registrations))
	for _, reg := range r.registrations {
		regs = append(regs, reg)
	}
	r.registrations = make(map[string]*registration)
	r.mu.Unlock()
	for _, reg := range regs {
		_ = reg.leg.close()
	}
}

// SetPong sets whether the relay answers a Ping with a Pong.
func (r *Relay) SetPong(on bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pong = on
}

// Registered reports whether id currently has a registration.
func (r *Relay) Registered(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.registrations[id]
	return ok
}

func (r *Relay) recordLeg() *legRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	record := new(legRecord)
	r.legs = append(r.legs, record)
	r.notifyLocked()
	return record
}

func (r *Relay) setLeg(record *legRecord, kind LegKind, apiKey, rendezvousID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	record.Kind, record.APIKey, record.RendezvousID = kind, apiKey, rendezvousID
	r.notifyLocked()
}

func (r *Relay) setLegID(record *legRecord, id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	record.RendezvousID = id
	r.notifyLocked()
}

// copyLegsLocked copies the records. The caller holds the mutex.
func (r *Relay) copyLegsLocked() []LegRecord {
	legs := make([]LegRecord, len(r.legs))
	for i, record := range r.legs {
		legs[i] = LegRecord{Kind: record.Kind, APIKey: record.APIKey, RendezvousID: record.RendezvousID}
	}
	return legs
}

// notifyLocked wakes every WaitLegs caller. The caller holds the mutex.
func (r *Relay) notifyLocked() {
	close(r.changed)
	r.changed = make(chan struct{})
}

func (r *Relay) untrackConn(conn net.Conn) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.conns, conn)
}

func (r *Relay) keyAccepted(key string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.anyKey {
		return true
	}
	_, ok := r.keys[key]
	return ok
}

func (r *Relay) takeRefusal(kind LegKind) (refusal, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	queue := r.refuseNext[kind]
	if len(queue) == 0 {
		return refusal{}, false
	}
	r.refuseNext[kind] = queue[1:]
	return queue[0], true
}

func (r *Relay) takeStall(kind LegKind) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stallNext[kind] == 0 {
		return false
	}
	r.stallNext[kind]--
	return true
}

func (r *Relay) pongEnabled() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.pong
}
