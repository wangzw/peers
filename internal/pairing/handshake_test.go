package pairing

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing/pairingpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// testWaitBound is the package-wide fallback that only decides how long a wait that never completes takes to fail; do not shrink it, or load and -race overhead cause flakes.
const testWaitBound = 30 * time.Second

type hsSettings struct {
	mu             sync.Mutex
	dataDir        string
	stateDir       string
	alias          string
	hostname       string
	advertised     []config.AdvertisedAddr
	listen         string
	staticKey      string
	staticKeyCalls int
	ephemeral      bool
	maxFailures    int
	maxAttempts    int
	audits         []config.Event
	aliasFunc      func() (string, error)
	aliasCalls     int
	ensureCalls    int
	ensureErr      error
	ensureFunc     func() error
}

func newHSSettings(t *testing.T) *hsSettings {
	t.Helper()
	return &hsSettings{
		dataDir:     t.TempDir(),
		stateDir:    t.TempDir(),
		alias:       "self",
		hostname:    "testhost",
		listen:      "127.0.0.1:17443",
		maxFailures: 5,
		maxAttempts: 10,
	}
}

func (s *hsSettings) DataDir() (string, error) { return s.dataDir, nil }
func (s *hsSettings) StateDir() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stateDir, nil
}

// EnsureStateDir creates the state directory when missing, as config's does,
// and records the call unless a test installed a hook.
func (s *hsSettings) EnsureStateDir() error {
	s.mu.Lock()
	s.ensureCalls++
	err := s.ensureErr
	f := s.ensureFunc
	dir := s.stateDir
	s.mu.Unlock()
	if f != nil {
		return f()
	}
	if err != nil {
		return err
	}
	if dir == "" {
		return nil
	}
	if mkErr := os.Mkdir(dir, 0o700); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
		return mkErr
	}
	return nil
}

func (s *hsSettings) Hostname() (string, error) { return s.hostname, nil }
func (s *hsSettings) ListenAddress() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listen, nil
}
func (s *hsSettings) StaticKey() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.staticKeyCalls++
	return s.staticKey
}

func (s *hsSettings) staticKeyCallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.staticKeyCalls
}
func (s *hsSettings) MaxFailures() (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxFailures, nil
}
func (s *hsSettings) MaxAttemptsPerMinute() (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxAttempts, nil
}
func (s *hsSettings) Ephemeral() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ephemeral
}

func (s *hsSettings) setEphemeral(v bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ephemeral = v
}
func (s *hsSettings) Advertised() ([]config.AdvertisedAddr, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]config.AdvertisedAddr(nil), s.advertised...), nil
}
func (s *hsSettings) Alias() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.aliasCalls++
	if s.aliasFunc != nil {
		return s.aliasFunc()
	}
	return s.alias, nil
}
func (s *hsSettings) Audit(e config.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.audits = append(s.audits, e)
}
func (s *hsSettings) recorded() []config.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]config.Event(nil), s.audits...)
}

type hsTimer struct {
	c        chan time.Time
	deadline time.Time
	stopped  bool
	fired    bool
	clock    *hsClock
}

func (t *hsTimer) C() <-chan time.Time { return t.c }
func (t *hsTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	if t.fired || t.stopped {
		return false
	}
	t.stopped = true
	return true
}

type hsClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*hsTimer
}

func newHSClock() *hsClock {
	return &hsClock{now: time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)}
}

func (c *hsClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *hsClock) NewTimer(d time.Duration) timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &hsTimer{c: make(chan time.Time, 1), deadline: c.now.Add(d), clock: c}
	c.timers = append(c.timers, t)
	return t
}

func (c *hsClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	var due []*hsTimer
	for _, t := range c.timers {
		if !t.stopped && !t.fired && !t.deadline.After(now) {
			t.fired = true
			due = append(due, t)
		}
	}
	c.mu.Unlock()
	for _, t := range due {
		t.c <- now
	}
}

type hsConn struct {
	mu         sync.Mutex
	queue      []hsFrame
	closed     bool
	wake       chan struct{}
	peer       *hsConn
	fp         Fingerprint
	pub        []byte
	remote     string
	version    uint32
	sent       []uint32
	sentCh     chan uint32
	closeCount int
}

type hsFrame struct {
	kind    uint32
	payload []byte
}

func newHSConn() *hsConn {
	return &hsConn{wake: make(chan struct{}, 1), sentCh: make(chan uint32, 32), version: hsProtocolVersion}
}

func hsConnPairFor(aFP Fingerprint, aPub []byte, bFP Fingerprint, bPub []byte) (*hsConn, *hsConn) {
	a := newHSConn()
	b := newHSConn()
	a.peer = b
	b.peer = a
	a.fp = bFP
	a.pub = append([]byte(nil), bPub...)
	b.fp = aFP
	b.pub = append([]byte(nil), aPub...)
	a.remote = "192.0.2.1:40001"
	b.remote = "192.0.2.2:40002"
	return a, b
}

func (c *hsConn) notify() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *hsConn) PeerFingerprint() Fingerprint { return c.fp }
func (c *hsConn) PeerPublicKey() []byte        { return append([]byte(nil), c.pub...) }
func (c *hsConn) RemoteAddr() string           { return c.remote }
func (c *hsConn) ProtocolVersion() uint32      { return c.version }

func (c *hsConn) Send(ctx context.Context, kind uint32, payload []byte) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	c.mu.Lock()
	c.sent = append(c.sent, kind)
	c.mu.Unlock()
	select {
	case c.sentCh <- kind:
	default:
	}

	peer := c.peer
	if peer == nil {
		return io.ErrClosedPipe
	}
	peer.mu.Lock()
	if peer.closed {
		peer.mu.Unlock()
		return io.ErrClosedPipe
	}
	peer.queue = append(peer.queue, hsFrame{kind: kind, payload: append([]byte(nil), payload...)})
	peer.mu.Unlock()
	peer.notify()
	return nil
}

func (c *hsConn) Receive(ctx context.Context) (uint32, []byte, error) {
	for {
		c.mu.Lock()
		if len(c.queue) > 0 {
			f := c.queue[0]
			c.queue = c.queue[1:]
			c.mu.Unlock()
			return f.kind, f.payload, nil
		}
		closed := c.closed
		c.mu.Unlock()
		if closed {
			return 0, nil, io.EOF
		}
		select {
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		case <-c.wake:
		}
	}
}

func (c *hsConn) Unread(kind uint32, payload []byte) {
	c.mu.Lock()
	c.queue = append([]hsFrame{{kind: kind, payload: append([]byte(nil), payload...)}}, c.queue...)
	c.mu.Unlock()
	c.notify()
}

func (c *hsConn) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.closeCount++
	peer := c.peer
	c.mu.Unlock()
	c.notify()
	if peer != nil {
		peer.mu.Lock()
		peer.closed = true
		peer.mu.Unlock()
		peer.notify()
	}
	return nil
}

type hsRecordingConn struct {
	PairConn
	mu     sync.Mutex
	kinds  []uint32
	frames []hsFrame
}

func (r *hsRecordingConn) Send(ctx context.Context, kind uint32, payload []byte) error {
	r.mu.Lock()
	r.kinds = append(r.kinds, kind)
	r.frames = append(r.frames, hsFrame{kind: kind, payload: append([]byte(nil), payload...)})
	r.mu.Unlock()
	return r.PairConn.Send(ctx, kind, payload)
}

func (r *hsRecordingConn) sentKinds() []uint32 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]uint32(nil), r.kinds...)
}

// sentFrame returns the first frame the connection sent with the given kind.
func (r *hsRecordingConn) sentFrame(kind uint32) (hsFrame, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, f := range r.frames {
		if f.kind == kind {
			return f, true
		}
	}
	return hsFrame{}, false
}

type hsTransport struct {
	mu        sync.Mutex
	dialErr   error
	pairErr   error
	raw       PairConn
	runConn   PairConn
	beforeRun func()
	afterRun  func(ctx context.Context, raw PairConn) error
	dials     int
	address   string
	expect    []Fingerprint
	drops     []Fingerprint
}

func (t *hsTransport) PairDial(ctx context.Context, address string, expect []Fingerprint, run func(PairConn) error) error {
	t.mu.Lock()
	t.dials++
	t.address = address
	t.expect = append([]Fingerprint(nil), expect...)
	dialErr := t.dialErr
	pairErr := t.pairErr
	raw := t.raw
	runConn := t.runConn
	beforeRun := t.beforeRun
	afterRun := t.afterRun
	t.mu.Unlock()

	if dialErr != nil {
		return dialErr
	}
	if pairErr != nil {
		return pairErr
	}
	if beforeRun != nil {
		beforeRun()
	}
	conn := runConn
	if conn == nil {
		conn = raw
	}
	if len(expect) > 0 && !slices.Contains(expect, conn.PeerFingerprint()) {
		presented := conn.PeerFingerprint()
		_ = conn.Close()
		return &EndpointMismatchError{Presented: presented}
	}
	if err := run(conn); err != nil {
		return err
	}
	if afterRun != nil {
		return afterRun(ctx, raw)
	}
	return nil
}

func (t *hsTransport) Drop(fp Fingerprint) {
	t.mu.Lock()
	t.drops = append(t.drops, fp)
	t.mu.Unlock()
}

// unpairOnDropTransport unpairs fp on the first Drop, interleaving an Unpair
// between a pairing's commit and the audit record written after it.
type unpairOnDropTransport struct {
	*hsTransport
	p    *Pairing
	fp   Fingerprint
	mu   sync.Mutex
	done bool
}

func (t *unpairOnDropTransport) Drop(fp Fingerprint) {
	t.mu.Lock()
	first := !t.done
	t.done = true
	t.mu.Unlock()
	if first && fp == t.fp {
		_ = t.p.Unpair(fp)
	}
	t.hsTransport.Drop(fp)
}

func hsSendHello(raw PairConn) error {
	return raw.Send(context.Background(), kindHello, nil)
}

func hsNewPairing(t *testing.T, s *hsSettings, tr Transport, clk *hsClock) *Pairing {
	t.Helper()
	id, err := generateIdentity(s.dataDir, clk.Now)
	if err != nil {
		t.Fatalf("generateIdentity: %v", err)
	}
	statePath := ""
	if s.stateDir != "" {
		statePath = filepath.Join(s.stateDir, peersObservedFileName)
	}
	table, err := loadPeerTable(filepath.Join(s.dataDir, "peers.json"), statePath, realFileOps{})
	if err != nil {
		t.Fatalf("loadPeerTable: %v", err)
	}
	return &Pairing{
		settings:  s,
		transport: tr,
		clock:     clk,
		identity:  id,
		peers:     table,
		keys:      &keyTable{},
		storeOps:  realFileOps{},
		randRead:  rand.Read,
	}
}

func hsKey(t *testing.T) (Fingerprint, []byte) {
	t.Helper()
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	return FingerprintOf(pub), append([]byte(nil), pub...)
}

func hsPair(t *testing.T, initP, accP *Pairing, initTr *hsTransport, key string, afterRun func(context.Context, PairConn) error) (Peer, string, error, error) {
	t.Helper()
	return hsPairFrom(t, initP, accP, initTr, key, "192.0.2.2:40002", afterRun)
}

func hsPairFrom(t *testing.T, initP, accP *Pairing, initTr *hsTransport, key, acceptorRemote string, afterRun func(context.Context, PairConn) error) (Peer, string, error, error) {
	t.Helper()
	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	bConn.remote = acceptorRemote
	initTr.raw = aConn
	initTr.runConn = nil
	initTr.beforeRun = nil
	initTr.afterRun = afterRun

	recB := &hsRecordingConn{PairConn: bConn}
	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(recB) }()

	peer, shown, connectErr := initP.Connect(context.Background(), "127.0.0.1:17443", key)
	return peer, shown, connectErr, awaitAccept(acceptErr)
}

// TestHandshakeHMACFormulaVectors checks computeHint, responderProof and
// initiatorProof against formula vectors transcribed independently of them.
func TestHandshakeHMACFormulaVectors(t *testing.T) {
	t.Parallel()

	key := []byte("K7QF-2M9X-HT4C-PWZ3")
	ni := makeSeq(0, 32)
	nr := makeSeq(32, 32)

	var acceptor, initiatorSeen, initiator, acceptorSeen Fingerprint
	for i := range acceptor {
		acceptor[i] = 0x11
		initiatorSeen[i] = 0x22
		initiator[i] = 0x33
		acceptorSeen[i] = 0x44
	}

	// The expected values are computed independently of the implementation, so
	// a formula change on either side fails this test.
	wantHint := designPairHint(key, ni, initiator)
	if got := computeHint(key, ni, initiator); !hmac.Equal(got, wantHint) {
		t.Fatalf("hint = %x, want %x", got, wantHint)
	}
	wantMR := designResponderProof(key, ni, nr, acceptor, initiatorSeen)
	if got := responderProof(key, ni, nr, acceptor, initiatorSeen); !hmac.Equal(got, wantMR) {
		t.Fatalf("responder proof = %x, want %x", got, wantMR)
	}
	wantMI := designInitiatorProof(key, ni, nr, initiator, acceptorSeen)
	if got := initiatorProof(key, ni, nr, initiator, acceptorSeen); !hmac.Equal(got, wantMI) {
		t.Fatalf("initiator proof = %x, want %x", got, wantMI)
	}
}

// TestPairingFrameOrderAndKinds checks the frame order and kinds of a
// successful handshake and that both sides commit.
func TestPairingFrameOrderAndKinds(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"

	initTr := &hsTransport{}
	accTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, accTr, clk)

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	initTr.raw = aConn
	initTr.afterRun = func(ctx context.Context, raw PairConn) error { return hsSendHello(raw) }
	recA := &hsRecordingConn{PairConn: aConn}
	initTr.runConn = recA
	recB := &hsRecordingConn{PairConn: bConn}

	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(recB) }()

	peer, shown, err := initP.Connect(context.Background(), "hostA(127.0.0.1:17443)", "STATIC-KEY")
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if shown != "hostA" {
		t.Fatalf("shownHost = %q, want hostA", shown)
	}
	if err := awaitAccept(acceptErr); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if got, want := recA.sentKinds(), []uint32{kindPairRequest, kindPairConfirm}; !equalKinds(got, want) {
		t.Fatalf("initiator frames = %v, want %v", got, want)
	}
	if got, want := recB.sentKinds(), []uint32{kindPairChallenge, kindPairDone}; !equalKinds(got, want) {
		t.Fatalf("acceptor frames = %v, want %v", got, want)
	}
	if peer.Role != RoleDialer || peer.Fingerprint != accP.identity.fingerprint() {
		t.Fatalf("peer = %+v, want dialer with the acceptor fingerprint", peer)
	}
	if !accP.IsPeer(initP.identity.fingerprint()) {
		t.Fatal("acceptor did not commit the initiator")
	}
	if !initP.IsPeer(accP.identity.fingerprint()) {
		t.Fatal("initiator did not commit the acceptor")
	}
}

// hsPairRecording pairs initP with accP over fresh connections, recording every
// frame each side sends, and returns the initiator's connected peer and the two
// recording connections. Both sides must be configured so that a full handshake
// succeeds.
func hsPairRecording(t *testing.T, initP, accP *Pairing, initTr *hsTransport) (Peer, *hsRecordingConn, *hsRecordingConn) {
	t.Helper()
	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	recA := &hsRecordingConn{PairConn: aConn}
	recB := &hsRecordingConn{PairConn: bConn}
	initTr.raw = aConn
	initTr.runConn = recA
	initTr.beforeRun = nil
	initTr.afterRun = func(ctx context.Context, raw PairConn) error { return hsSendHello(raw) }

	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(recB) }()

	peer, _, err := initP.Connect(context.Background(), "127.0.0.1:17443", "STATIC-KEY")
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := awaitAccept(acceptErr); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	return peer, recA, recB
}

// TestHandshakeEphemeralDeclarationCommitted checks, across all four combinations
// of the two sides' declarations, that each side commits an entry whose Ephemeral
// flag is the other side's declaration, that the two frames carry the sender's
// declaration, and that the acceptor's pairing_succeeded record marks an
// ephemeral peer.
func TestHandshakeEphemeralDeclarationCommitted(t *testing.T) {
	for _, initEph := range []bool{false, true} {
		for _, accEph := range []bool{false, true} {
			t.Run(fmt.Sprintf("initiator=%t/acceptor=%t", initEph, accEph), func(t *testing.T) {
				clk := newHSClock()
				initS := newHSSettings(t)
				initS.alias = "alpha"
				initS.ephemeral = initEph
				accS := newHSSettings(t)
				accS.alias = "beta"
				accS.staticKey = "STATIC-KEY"
				accS.ephemeral = accEph
				initTr := &hsTransport{}
				initP := hsNewPairing(t, initS, initTr, clk)
				accP := hsNewPairing(t, accS, &hsTransport{}, clk)

				peer, recA, recB := hsPairRecording(t, initP, accP, initTr)

				if peer.Ephemeral != accEph {
					t.Errorf("connected peer Ephemeral = %t, want the acceptor's declaration %t", peer.Ephemeral, accEph)
				}
				if got := initP.Peers(); len(got) != 1 || got[0].Ephemeral != accEph {
					t.Errorf("initiator entry = %+v, want one ephemeral=%t entry", got, accEph)
				}
				if got := accP.Peers(); len(got) != 1 || got[0].Ephemeral != initEph {
					t.Errorf("acceptor entry = %+v, want one ephemeral=%t entry", got, initEph)
				}

				challengeFrame, ok := recB.sentFrame(kindPairChallenge)
				if !ok {
					t.Fatal("acceptor sent no PairChallenge")
				}
				var challenge pairingpb.PairChallenge
				if err := proto.Unmarshal(challengeFrame.payload, &challenge); err != nil {
					t.Fatalf("decode PairChallenge: %v", err)
				}
				if challenge.GetEphemeral() != accEph {
					t.Errorf("PairChallenge ephemeral = %t, want %t", challenge.GetEphemeral(), accEph)
				}
				if got := hsHasField(challengeFrame.payload, 5); got != accEph {
					t.Errorf("PairChallenge carries field 5 = %t, want %t", got, accEph)
				}

				confirmFrame, ok := recA.sentFrame(kindPairConfirm)
				if !ok {
					t.Fatal("initiator sent no PairConfirm")
				}
				var confirm pairingpb.PairConfirm
				if err := proto.Unmarshal(confirmFrame.payload, &confirm); err != nil {
					t.Fatalf("decode PairConfirm: %v", err)
				}
				if confirm.GetEphemeral() != initEph {
					t.Errorf("PairConfirm ephemeral = %t, want %t", confirm.GetEphemeral(), initEph)
				}
				if got := hsHasField(confirmFrame.payload, 3); got != initEph {
					t.Errorf("PairConfirm carries field 3 = %t, want %t", got, initEph)
				}

				wantDetail := ""
				if initEph {
					wantDetail = auditDetailEphemeral
				}
				var detail string
				var found bool
				for _, e := range accS.recorded() {
					if e.Event == config.EventPairingSucceeded {
						detail = e.Detail
						found = true
					}
				}
				if !found {
					t.Fatal("acceptor wrote no pairing_succeeded record")
				}
				if detail != wantDetail {
					t.Errorf("acceptor pairing_succeeded Detail = %q, want %q", detail, wantDetail)
				}
			})
		}
	}
}

// TestConnectReturnsCommittedPeerWhenUnpairedBeforeReturn checks that the peer an
// initiator returns carries the committed entry's values even when the entry is
// removed between the commit and the return, rather than a fresh lookup that
// would miss it.
func TestConnectReturnsCommittedPeerWhenUnpairedBeforeReturn(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accS.ephemeral = true
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	var unpairErr error
	initP.peers.afterPut = func(fp Fingerprint) {
		unpairErr = initP.Unpair(fp)
	}

	peer, _, _ := hsPairRecording(t, initP, accP, initTr)
	if unpairErr != nil {
		t.Fatalf("Unpair between commit and return: %v", unpairErr)
	}
	fp := accP.identity.fingerprint()
	if initP.IsPeer(fp) {
		t.Fatal("the initiator entry survived the Unpair between commit and return")
	}
	if peer.Fingerprint != fp || peer.Alias != "beta" || !peer.Ephemeral {
		t.Fatalf("connected peer = %+v, want the committed entry (fingerprint %s, alias beta, ephemeral)", peer, fingerprintHex(fp))
	}
}

// TestHandshakeAbsentEphemeralField checks that a frame without the declaration,
// as a 0.9.0 peer sends, commits a non-ephemeral entry on the side that reads it.
func TestHandshakeAbsentEphemeralField(t *testing.T) {
	t.Run("initiator reads a challenge without the field", func(t *testing.T) {
		clk := newHSClock()
		initS := newHSSettings(t)
		initS.alias = "alpha"
		initS.ephemeral = true
		tr := &hsTransport{}
		initP := hsNewPairing(t, initS, tr, clk)
		initFP := initP.identity.fingerprint()
		responderFP, responderPub := hsKey(t)
		aConn, bConn := hsConnPairFor(initFP, initP.identity.publicKey(), responderFP, responderPub)
		tr.raw = aConn
		tr.afterRun = func(ctx context.Context, raw PairConn) error { return hsSendHello(raw) }
		recB := &hsRecordingConn{PairConn: bConn}
		responder := scriptedAcceptor(recB, responderFP, initFP, "beta", nil, "STATIC-KEY", true)

		peer, _, err := connectBounded(t, initP)
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		if err := awaitError(responder); err != nil {
			t.Fatalf("scripted acceptor: %v", err)
		}
		if peer.Ephemeral {
			t.Fatal("the initiator committed an ephemeral peer from a challenge without the field")
		}
		if got := initP.Peers(); len(got) != 1 || got[0].Ephemeral {
			t.Fatalf("initiator entry = %+v, want one non-ephemeral entry", got)
		}

		frame, ok := recB.sentFrame(kindPairChallenge)
		if !ok {
			t.Fatal("the scripted acceptor sent no PairChallenge")
		}
		if hsHasField(frame.payload, 5) {
			t.Fatalf("a zero declaration was encoded on the wire: %x", frame.payload)
		}
	})

	t.Run("acceptor reads a confirm without the field", func(t *testing.T) {
		clk := newHSClock()
		accS := newHSSettings(t)
		accS.alias = "beta"
		accS.staticKey = "STATIC-KEY"
		accS.ephemeral = true
		accP := hsNewPairing(t, accS, &hsTransport{}, clk)

		// A 0.9.0 initiator omits the field; encoding the zero value carries
		// none, so a handshake that completes without it commits non-ephemeral.
		zero, err := proto.Marshal(&pairingpb.PairConfirm{Proof: make([]byte, proofLength), InitiatorAlias: "alpha"})
		if err != nil {
			t.Fatalf("marshal PairConfirm: %v", err)
		}
		if hsHasField(zero, 3) {
			t.Fatalf("a zero declaration was encoded on the wire: %x", zero)
		}

		initiatorFP, initiatorPub := hsKey(t)
		aConn, bConn := hsConnPairFor(initiatorFP, initiatorPub, accP.identity.fingerprint(), accP.identity.publicKey())
		if err := hsCompleteAsInitiator(t, accP, aConn, bConn, initiatorFP, "alpha", "STATIC-KEY"); err != nil {
			t.Fatalf("Accept: %v", err)
		}
		if got := accP.Peers(); len(got) != 1 || got[0].Ephemeral {
			t.Fatalf("acceptor entry = %+v, want one non-ephemeral entry", got)
		}
	})
}

// TestHandshakeEphemeralFlagReplacedOnRepair checks that pairing again with the
// same fingerprint replaces the entry's ephemeral flag in both directions.
func TestHandshakeEphemeralFlagReplacedOnRepair(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	pair := func() {
		t.Helper()
		if _, _, ce, ae := hsPair(t, initP, accP, initTr, "STATIC-KEY", func(ctx context.Context, raw PairConn) error {
			return hsSendHello(raw)
		}); ce != nil || ae != nil {
			t.Fatalf("pairing: Connect=%v Accept=%v", ce, ae)
		}
	}
	assertFlags := func(initWant, accWant bool) {
		t.Helper()
		if got := initP.Peers(); len(got) != 1 || got[0].Ephemeral != initWant {
			t.Fatalf("initiator entry = %+v, want Ephemeral %t", got, initWant)
		}
		if got := accP.Peers(); len(got) != 1 || got[0].Ephemeral != accWant {
			t.Fatalf("acceptor entry = %+v, want Ephemeral %t", got, accWant)
		}
	}

	pair()
	assertFlags(false, false)

	accS.setEphemeral(true)
	pair()
	assertFlags(true, false)

	initS.setEphemeral(true)
	pair()
	assertFlags(true, true)

	accS.setEphemeral(false)
	initS.setEphemeral(false)
	pair()
	assertFlags(false, false)
}

// TestAcceptCommitsOnlyAfterHandoffFrame checks that the acceptor commits only
// after the link Hello and puts that frame back for link.
func TestAcceptCommitsOnlyAfterHandoffFrame(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	initTr.raw = aConn
	runDone := make(chan struct{})
	releaseHello := make(chan struct{})
	initTr.afterRun = func(ctx context.Context, raw PairConn) error {
		close(runDone)
		<-releaseHello
		return hsSendHello(raw)
	}

	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(bConn) }()
	connectErr := make(chan error, 1)
	go func() {
		_, _, err := initP.Connect(context.Background(), "127.0.0.1:17443", "STATIC-KEY")
		connectErr <- err
	}()

	<-runDone
	if got := accP.Peers(); len(got) != 0 {
		t.Fatalf("acceptor committed before the link Hello: %+v", got)
	}
	close(releaseHello)
	if err := <-connectErr; err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := awaitAccept(acceptErr); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if !accP.IsPeer(initP.identity.fingerprint()) {
		t.Fatal("acceptor did not commit after the Hello")
	}
	kind, _, err := receiveWithTimeout(bConn)
	if err != nil || kind != kindHello {
		t.Fatalf("handoff frame was not unread: kind=%d err=%v", kind, err)
	}
}

// TestAcceptRequiresHelloKind checks that a handoff frame other than the link
// Hello is a protocol error leaving no peer and no reservation.
func TestAcceptRequiresHelloKind(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	initTr.raw = aConn
	initTr.afterRun = func(ctx context.Context, raw PairConn) error {
		return raw.Send(context.Background(), 99, nil)
	}

	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(bConn) }()
	if _, _, err := initP.Connect(context.Background(), "127.0.0.1:17443", "STATIC-KEY"); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	err := awaitAccept(acceptErr)
	if !errors.Is(err, ErrProtocol) {
		t.Fatalf("Accept error = %v, want ErrProtocol", err)
	}
	if got := accP.Peers(); len(got) != 0 {
		t.Fatalf("acceptor committed on a bad handoff frame: %+v", got)
	}
}

// TestHandshakeTimeoutInitiator checks that the initiator maps its own deadline
// to a timeout PairingError.
func TestHandshakeTimeoutInitiator(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	tr := &hsTransport{}
	p := hsNewPairing(t, s, tr, clk)
	peerFP, peerPub := hsKey(t)
	aConn, _ := hsConnPairFor(p.identity.fingerprint(), p.identity.publicKey(), peerFP, peerPub)
	tr.raw = aConn
	tr.beforeRun = func() { clk.Advance(30 * time.Second) }
	go func() {
		<-aConn.sentCh
		clk.Advance(11 * time.Second)
	}()

	_, _, err := p.Connect(context.Background(), "127.0.0.1:17443", "K")
	var pairErr *PairingError
	if !errors.As(err, &pairErr) || pairErr.Reason != ReasonTimeout {
		t.Fatalf("Connect error = %v, want a timeout PairingError", err)
	}
}

// TestHandshakeTimeoutAcceptor checks that the acceptor returns a timeout
// PairingError and commits nothing.
func TestHandshakeTimeoutAcceptor(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	initTr.raw = aConn

	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(bConn) }()
	if _, _, err := initP.Connect(context.Background(), "127.0.0.1:17443", "STATIC-KEY"); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	clk.Advance(11 * time.Second)
	err := awaitAccept(acceptErr)
	var pairErr *PairingError
	if !errors.As(err, &pairErr) || pairErr.Reason != ReasonTimeout {
		t.Fatalf("Accept error = %v, want a timeout PairingError", err)
	}
	if got := accP.Peers(); len(got) != 0 {
		t.Fatalf("acceptor committed despite the timeout: %+v", got)
	}
}

// TestFailureLimitInvalidatesKey checks that a one-time key is discarded after
// the failure limit and its next request is rejected as key invalid.
func TestFailureLimitInvalidatesKey(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.maxFailures = 2
	accS.staticKey = ""
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	key, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}

	for attempt := 0; attempt < 2; attempt++ {
		if got := hsBadConfirmAttempt(t, accP, key); !errors.Is(got, ErrPairingRejected) {
			t.Fatalf("attempt %d error = %v, want a rejection", attempt, got)
		}
	}

	err = hsRequestAttempt(t, accP, key, ReasonKeyInvalid)
	var pairErr *PairingError
	if !errors.As(err, &pairErr) || pairErr.Reason != ReasonKeyInvalid {
		t.Fatalf("request after failure limit = %v, want key invalid", err)
	}
	if got := accP.Peers(); len(got) != 0 {
		t.Fatalf("peer table changed on failed handshakes: %+v", got)
	}
}

// TestConcurrentAcceptorHandshakesShareAlias checks that concurrent handshakes
// reporting one alias each complete and both keep it.
func TestConcurrentAcceptorHandshakesShareAlias(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	const peers = 2
	type result struct {
		fp  Fingerprint
		err error
	}
	results := make(chan result, peers)
	start := make(chan struct{})
	for i := 0; i < peers; i++ {
		fp, pub := hsKey(t)
		aConn, bConn := hsConnPairFor(fp, pub, accP.identity.fingerprint(), accP.identity.publicKey())
		go func(initiatorFP Fingerprint) {
			<-start
			results <- result{fp: initiatorFP, err: hsCompleteAsInitiator(t, accP, aConn, bConn, initiatorFP, "dup", "STATIC-KEY")}
		}(fp)
	}
	close(start)

	for i := 0; i < peers; i++ {
		res := <-results
		if res.err != nil {
			t.Fatalf("handshake %d: %v", i, res.err)
		}
		if alias, ok := accP.Alias(res.fp); !ok || alias != "dup" {
			t.Fatalf("handshake %d alias = %q, %v, want dup, true", i, alias, ok)
		}
	}
}

// TestAcceptAuditNamesAliasAfterConcurrentUnpair checks that the success record
// names the committed alias even when an Unpair removes the entry between the
// commit and the audit write.
func TestAcceptAuditNamesAliasAfterConcurrentUnpair(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	tr := &unpairOnDropTransport{hsTransport: &hsTransport{}}
	accP := hsNewPairing(t, accS, tr, clk)
	tr.p = accP

	initP, initTr := newInitiatorPairing(t, clk)
	initFP := initP.identity.fingerprint()
	if _, err := accP.peers.put(peerEntry{
		rel: peerRelationship{
			fingerprint: initFP,
			publicKey:   initP.identity.publicKey(),
			role:        RoleAcceptor,
			pairedAt:    clk.Now(),
		},
		obs: peerObservation{alias: "alpha"},
	}); err != nil {
		t.Fatalf("seed the existing entry: %v", err)
	}
	tr.fp = initFP

	if _, _, connectErr, acceptErr := hsPair(t, initP, accP, initTr, "STATIC-KEY", func(ctx context.Context, raw PairConn) error {
		return hsSendHello(raw)
	}); connectErr != nil || acceptErr != nil {
		t.Fatalf("pairing: Connect=%v Accept=%v", connectErr, acceptErr)
	}
	if accP.IsPeer(initFP) {
		t.Fatal("the peer was not unpaired")
	}

	events := accS.recorded()
	var got *config.Event
	for i := range events {
		if events[i].Event == config.EventPairingSucceeded {
			got = &events[i]
		}
	}
	if got == nil {
		t.Fatal("no pairing_succeeded event was written")
	}
	if got.Peer == nil || got.Peer.Alias != "alpha" {
		t.Fatalf("pairing_succeeded Peer = %+v, want the alias alpha", got.Peer)
	}
}

// TestInitiatorRefusalAuditNamesAliasAfterConcurrentUnpair checks that the
// address_list_refused record names the acceptor's alias even when an Unpair
// removes the entry between the commit and the audit write.
func TestInitiatorRefusalAuditNamesAliasAfterConcurrentUnpair(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	tr := &unpairOnDropTransport{hsTransport: &hsTransport{}}
	initP := hsNewPairing(t, initS, tr, clk)
	tr.p = initP
	initFP := initP.identity.fingerprint()

	responderFP, responderPub := hsKey(t)
	if _, err := initP.peers.put(peerEntry{
		rel: peerRelationship{
			fingerprint: responderFP,
			publicKey:   responderPub,
			role:        RoleDialer,
			pairedAt:    clk.Now(),
		},
		obs: peerObservation{alias: "beta"},
	}); err != nil {
		t.Fatalf("seed the existing entry: %v", err)
	}
	tr.fp = responderFP

	aConn, bConn := hsConnPairFor(initFP, initP.identity.publicKey(), responderFP, responderPub)
	tr.raw = aConn
	tr.afterRun = func(ctx context.Context, raw PairConn) error { return hsSendHello(raw) }
	responder := scriptedAcceptor(bConn, responderFP, initFP, "beta", directItems(9, "adv"), "STATIC-KEY", true)

	if _, _, err := connectBounded(t, initP); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if initP.IsPeer(responderFP) {
		t.Fatal("the peer was not unpaired")
	}
	if err := awaitError(responder); err != nil {
		t.Fatalf("scripted responder: %v", err)
	}
	events := addressListRefusedEvents(initS.recorded())
	if len(events) != 1 {
		t.Fatalf("recorded %d address_list_refused events, want 1", len(events))
	}
	if events[0].Peer == nil || events[0].Peer.Alias != "beta" {
		t.Fatalf("address_list_refused Peer = %+v, want the alias beta", events[0].Peer)
	}
}

// TestConnectDialErrorMapping checks how Connect maps dial failures to sentinel
// and pairing errors.
func TestConnectDialErrorMapping(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	tr := &hsTransport{}
	p := hsNewPairing(t, s, tr, clk)
	ctx := context.Background()

	dialCause := errors.New("refused")
	cases := []struct {
		name    string
		dial    error
		want    error
		wrapped error
		time    bool
	}{
		{name: "dial failed", dial: fmt.Errorf("%w: %w", ErrDialFailed, dialCause), want: ErrPeerUnreachable, wrapped: dialCause},
		{name: "deadline", dial: context.DeadlineExceeded, time: true},
		{name: "store", dial: fmt.Errorf("%w: disk", ErrStore), want: ErrStore},
		{name: "canceled", dial: context.Canceled, want: context.Canceled},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr.dialErr = tc.dial
			_, _, err := p.Connect(ctx, "127.0.0.1:17443", "K")
			if tc.time {
				var pairErr *PairingError
				if !errors.As(err, &pairErr) || pairErr.Reason != ReasonTimeout {
					t.Fatalf("error = %v, want timeout PairingError", err)
				}
				return
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want %v", err, tc.want)
			}
			if tc.wrapped != nil && !errors.Is(err, tc.wrapped) {
				t.Fatalf("error = %v, want the dial error %v reachable", err, tc.wrapped)
			}
		})
	}
}

// TestConnectCanceledDialIsCanceled checks that a canceled dial returns
// context.Canceled, not ErrPeerUnreachable.
func TestConnectCanceledDialIsCanceled(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	tr := &hsTransport{dialErr: fmt.Errorf("dial refused: %w: %w", ErrDialFailed, context.Canceled)}
	p := hsNewPairing(t, s, tr, clk)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, _, err := p.Connect(ctx, "127.0.0.1:17443", "K")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if errors.Is(err, ErrPeerUnreachable) {
		t.Fatalf("error = %v, must not be ErrPeerUnreachable", err)
	}
}

// TestMismatchedFingerprintViewsFailLookup checks that a different initiator
// fingerprint on the acceptor side matches no key and commits nothing.
func TestMismatchedFingerprintViewsFailLookup(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)
	otherFP, otherPub := hsKey(t)

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	bConn.fp = otherFP
	bConn.pub = otherPub
	initTr.raw = aConn
	initTr.afterRun = func(ctx context.Context, raw PairConn) error { return hsSendHello(raw) }

	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(bConn) }()
	_, _, err := initP.Connect(context.Background(), "127.0.0.1:17443", "STATIC-KEY")
	var pairErr *PairingError
	if !errors.As(err, &pairErr) || pairErr.Reason != ReasonKeyInvalid {
		t.Fatalf("Connect error = %v, want a key-invalid rejection", err)
	}
	if err := awaitAccept(acceptErr); err == nil {
		t.Fatal("acceptor reported success after a mismatched fingerprint view")
	}
	if got := initP.Peers(); len(got) != 0 {
		t.Fatalf("initiator committed after a failed proof: %+v", got)
	}
	if got := accP.Peers(); len(got) != 0 {
		t.Fatalf("acceptor committed after a failed proof: %+v", got)
	}
}

// TestLookupTagReplayDoesNotConsumeOneTimeKey checks that a forwarded lookup tag
// matches no key and cannot exhaust the key's failure count.
func TestLookupTagReplayDoesNotConsumeOneTimeKey(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.maxFailures = 3
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	key, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}

	initP, tr := newInitiatorPairing(t, clk)

	ni := makeSeq(9, nonceLength)
	hint := computeHint([]byte(key), ni, initP.identity.fingerprint())

	for i := 0; i < accS.maxFailures; i++ {
		mFP, mPub := hsKey(t)
		aConn, bConn := hsConnPairFor(mFP, mPub, accP.identity.fingerprint(), accP.identity.publicKey())
		acceptErr := make(chan error, 1)
		go func() { acceptErr <- accP.Accept(bConn) }()

		request := &pairingpb.PairRequest{InitiatorNonce: ni, LookupTag: hint, ProtocolVersion: aConn.version}
		if err := hsSendProto(aConn, kindPairRequest, request); err != nil {
			t.Fatalf("replay %d: send PairRequest: %v", i, err)
		}
		kind, payload, recvErr := receiveWithTimeout(aConn)
		if recvErr != nil {
			t.Fatalf("replay %d: receive reply: %v", i, recvErr)
		}
		switch kind {
		case kindPairChallenge:
			t.Errorf("replay %d received a PairChallenge for the forwarded lookup tag", i)
			if err := hsSendProto(aConn, kindPairConfirm, &pairingpb.PairConfirm{Proof: make([]byte, proofLength)}); err != nil {
				t.Fatalf("replay %d: send bad PairConfirm: %v", i, err)
			}
			if _, _, err := receiveWithTimeout(aConn); err != nil {
				t.Fatalf("replay %d: receive reply to PairConfirm: %v", i, err)
			}
		case kindPairReject:
			var reject pairingpb.PairReject
			if err := proto.Unmarshal(payload, &reject); err != nil {
				t.Fatalf("replay %d: decode PairReject: %v", i, err)
			}
			if reason, ok := rejectReasonFromPB(reject.GetReason()); !ok || reason != ReasonKeyInvalid {
				t.Fatalf("replay %d: reject reason = %v, want key invalid", i, reject.GetReason())
			}
		default:
			t.Fatalf("replay %d: frame kind = %d, want PairReject", i, kind)
		}
		_ = awaitAccept(acceptErr)
	}

	peer, _, connectErr, acceptErr := hsPairFrom(t, initP, accP, tr, key, "198.51.100.9:9999", func(ctx context.Context, raw PairConn) error {
		return hsSendHello(raw)
	})
	if connectErr != nil {
		t.Fatalf("the key's owner could not pair after the replays: %v", connectErr)
	}
	if acceptErr != nil {
		t.Fatalf("Accept for the key's owner = %v, want success", acceptErr)
	}
	if peer.Fingerprint != accP.identity.fingerprint() {
		t.Fatalf("paired peer fingerprint = %x, want the acceptor", peer.Fingerprint)
	}
}

// TestLookupTagReplayAgainstExpiredRecordIsKeyInvalid checks that a forwarded lookup tag that points at an expired key but is bound to another fingerprint matches no record and is rejected as key invalid, not key expired.
func TestLookupTagReplayAgainstExpiredRecordIsKeyInvalid(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	key, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	ownerFP, _ := hsKey(t)

	ni := makeSeq(11, nonceLength)
	hint := computeHint([]byte(key), ni, ownerFP)
	clk.Advance(11 * time.Minute)

	mFP, mPub := hsKey(t)
	aConn, bConn := hsConnPairFor(mFP, mPub, accP.identity.fingerprint(), accP.identity.publicKey())
	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(bConn) }()

	if err := hsSendProto(aConn, kindPairRequest, &pairingpb.PairRequest{InitiatorNonce: ni, LookupTag: hint, ProtocolVersion: aConn.version}); err != nil {
		t.Fatalf("send forwarded PairRequest: %v", err)
	}
	kind, payload, recvErr := receiveWithTimeout(aConn)
	if recvErr != nil {
		t.Fatalf("receive reply: %v", recvErr)
	}
	if kind == kindPairChallenge {
		t.Fatal("a forwarded lookup tag received a PairChallenge")
	}
	if kind != kindPairReject {
		t.Fatalf("frame kind = %d, want PairReject", kind)
	}
	var reject pairingpb.PairReject
	if err := proto.Unmarshal(payload, &reject); err != nil {
		t.Fatalf("decode PairReject: %v", err)
	}
	if reason, ok := rejectReasonFromPB(reject.GetReason()); !ok || reason != ReasonKeyInvalid {
		t.Fatalf("reject reason = %v, want key invalid", reject.GetReason())
	}
	_ = awaitAccept(acceptErr)
}

// TestRateLimitedFailureUsesSourceMergeKey checks that a rate-limited rejection
// audits with the source prefix as its merge key.
func TestRateLimitedFailureUsesSourceMergeKey(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = ""
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	if err := hsRequestAttempt(t, accP, "not-a-key", ReasonKeyInvalid); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("first request error = %v", err)
	}
	err := hsRequestAttempt(t, accP, "not-a-key", ReasonTryLater)
	var pairErr *PairingError
	if !errors.As(err, &pairErr) || pairErr.Reason != ReasonTryLater {
		t.Fatalf("second request error = %v, want try later", err)
	}

	var mergeKey string
	for _, e := range accS.recorded() {
		if e.Event == config.EventPairingFailed && e.Detail == auditReasonTryLater {
			mergeKey = e.MergeKey
		}
	}
	if mergeKey != "source:192.0.2.2/32" {
		t.Fatalf("merge key = %q, want source:192.0.2.2/32", mergeKey)
	}
}

// TestAttemptCounterResetsEachMinute checks that the attempt counter starts over
// when the clock crosses a minute boundary.
func TestAttemptCounterResetsEachMinute(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = ""
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	if err := hsRequestAttempt(t, accP, "bad-one", ReasonKeyInvalid); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("first request error = %v", err)
	}
	if err := hsRequestAttempt(t, accP, "bad-two", ReasonTryLater); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("second request error = %v", err)
	}

	clk.Advance(time.Minute)
	if err := hsRequestAttempt(t, accP, "bad-three", ReasonKeyInvalid); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("request after the minute boundary error = %v, want a key-invalid rejection", err)
	}
}

// TestAttemptLimitIsPerSource checks that one source exhausting its allowance
// does not rate-limit another source.
func TestAttemptLimitIsPerSource(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonKeyInvalid, "198.51.100.1:1000"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("source X first request error = %v", err)
	}
	if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonTryLater, "198.51.100.1:1001"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("source X second request error = %v", err)
	}

	initP, tr := newInitiatorPairing(t, clk)
	peer, _, connectErr, acceptErr := hsPairFrom(t, initP, accP, tr, "STATIC-KEY", "198.51.100.2:2000", func(ctx context.Context, raw PairConn) error {
		return hsSendHello(raw)
	})
	if connectErr != nil {
		t.Fatalf("source Y Connect with the static key = %v, want success", connectErr)
	}
	if acceptErr != nil {
		t.Fatalf("source Y Accept = %v, want success", acceptErr)
	}
	if peer.Fingerprint != accP.identity.fingerprint() {
		t.Fatalf("paired peer fingerprint = %x, want the acceptor", peer.Fingerprint)
	}
}

// TestAttemptLimitGroupsIPv6ByPrefix checks that two addresses in one /64 share
// an allowance and a different /64 has its own.
func TestAttemptLimitGroupsIPv6ByPrefix(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = ""
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	if err := hsRequestAttemptFrom(t, accP, "bad-key", ReasonKeyInvalid, "[2001:db8:1:2::1]:1000"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("first address in the /64 error = %v", err)
	}
	if err := hsRequestAttemptFrom(t, accP, "bad-key", ReasonTryLater, "[2001:db8:1:2::abcd]:2000"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("second address in the same /64 error = %v", err)
	}
	if err := hsRequestAttemptFrom(t, accP, "bad-key", ReasonKeyInvalid, "[2001:db8:1:3::1]:3000"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("address in another /64 error = %v", err)
	}
}

// TestAttemptLimitSharesOneAllowanceAmongNonIPSources checks that sources with
// no parsable IP share one unknown-source allowance.
func TestAttemptLimitSharesOneAllowanceAmongNonIPSources(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = ""
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	if err := hsRequestAttemptFrom(t, accP, "bad-key", ReasonKeyInvalid, "not-an-ip:1000"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("first unknown source error = %v", err)
	}
	if err := hsRequestAttemptFrom(t, accP, "bad-key", ReasonTryLater, "another-name:2000"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("second unknown source error = %v, want the shared allowance to rate-limit it", err)
	}
}

// TestAttemptLimitTreatsMappedIPv4AsIPv4 checks that an IPv4-mapped IPv6
// address shares the plain IPv4 address's allowance.
func TestAttemptLimitTreatsMappedIPv4AsIPv4(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = ""
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	if err := hsRequestAttemptFrom(t, accP, "bad-key", ReasonKeyInvalid, "198.51.100.7:1000"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("plain IPv4 error = %v", err)
	}
	if err := hsRequestAttemptFrom(t, accP, "bad-key", ReasonTryLater, "[::ffff:198.51.100.7]:2000"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("mapped IPv4 error = %v, want it to share the plain address's allowance", err)
	}
}

// TestAttemptLimitHasGlobalCap checks the second limit, ten times the
// per-source allowance across all sources in one minute.
func TestAttemptLimitHasGlobalCap(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = ""
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	for i := 0; i < 10; i++ {
		remote := fmt.Sprintf("198.51.100.%d:1000", i+1)
		if err := hsRequestAttemptFrom(t, accP, "bad-key", ReasonKeyInvalid, remote); !errors.Is(err, ErrPairingRejected) {
			t.Fatalf("source %d below the global cap error = %v", i+1, err)
		}
	}
	if err := hsRequestAttemptFrom(t, accP, "bad-key", ReasonTryLater, "198.51.100.200:1000"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("request above the global cap error = %v", err)
	}

	clk.Advance(time.Minute)
	if err := hsRequestAttemptFrom(t, accP, "bad-key", ReasonKeyInvalid, "198.51.100.200:1001"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("request after the minute boundary error = %v", err)
	}
}

// TestRateLimitedAuditMergesSeparateIPv6Prefixes checks that the audit merge key
// is the /64 prefix, so two /64s get distinct keys.
func TestRateLimitedAuditMergesSeparateIPv6Prefixes(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = ""
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	for _, remote := range []string{"[2001:db8:a::1]:1000", "[2001:db8:b::1]:1000"} {
		if err := hsRequestAttemptFrom(t, accP, "bad-key", ReasonKeyInvalid, remote); !errors.Is(err, ErrPairingRejected) {
			t.Fatalf("first request from %s error = %v", remote, err)
		}
		if err := hsRequestAttemptFrom(t, accP, "bad-key", ReasonTryLater, remote); !errors.Is(err, ErrPairingRejected) {
			t.Fatalf("rate-limited request from %s error = %v", remote, err)
		}
	}

	got := make(map[string]bool)
	for _, e := range accS.recorded() {
		if e.Event == config.EventPairingFailed && e.Detail == auditReasonTryLater {
			got[e.MergeKey] = true
		}
	}
	for _, want := range []string{"source:2001:db8:a::/64", "source:2001:db8:b::/64"} {
		if !got[want] {
			t.Fatalf("merge keys = %v, want %q", got, want)
		}
	}
	if len(got) != 2 {
		t.Fatalf("merge keys = %v, want exactly two", got)
	}
}

// TestStaticKeyUnreadBeforeRateChecks checks that a one-time key hit, an expired record hit and a rate-limited request leave the static key unread, while a counted request reads it once.
func TestStaticKeyUnreadBeforeRateChecks(t *testing.T) {
	t.Run("one-time key match", func(t *testing.T) {
		clk := newHSClock()
		accS := newHSSettings(t)
		accS.alias = "beta"
		accS.staticKey = "STATIC-KEY"
		accP := hsNewPairing(t, accS, &hsTransport{}, clk)

		key, _, _, err := accP.CreateOneTimeKey(0)
		if err != nil {
			t.Fatalf("CreateOneTimeKey: %v", err)
		}
		fp, pub := hsKey(t)
		aConn, bConn := hsConnPairFor(fp, pub, accP.identity.fingerprint(), accP.identity.publicKey())
		bConn.remote = "198.51.100.10:1000"
		acceptErr := make(chan error, 1)
		go func() { acceptErr <- accP.Accept(bConn) }()

		ni := make([]byte, nonceLength)
		if _, err := rand.Read(ni); err != nil {
			t.Fatalf("random nonce: %v", err)
		}
		request := &pairingpb.PairRequest{
			InitiatorNonce:  ni,
			LookupTag:       computeHint([]byte(key), ni, fp),
			ProtocolVersion: aConn.version,
		}
		if err := hsSendProto(aConn, kindPairRequest, request); err != nil {
			t.Fatalf("send PairRequest: %v", err)
		}
		if kind, _, err := receiveWithTimeout(aConn); err != nil || kind != kindPairChallenge {
			t.Fatalf("receive challenge: kind=%d err=%v", kind, err)
		}
		_ = aConn.Close()
		_ = awaitAccept(acceptErr)

		if got := accS.staticKeyCallCount(); got != 0 {
			t.Fatalf("a one-time key match read the static key %d times, want 0", got)
		}
	})

	t.Run("expired record hit", func(t *testing.T) {
		clk := newHSClock()
		accS := newHSSettings(t)
		accS.alias = "beta"
		accS.staticKey = "STATIC-KEY"
		accP := hsNewPairing(t, accS, &hsTransport{}, clk)

		key, _, _, err := accP.CreateOneTimeKey(0)
		if err != nil {
			t.Fatalf("CreateOneTimeKey: %v", err)
		}
		clk.Advance(11 * time.Minute)
		if err := hsRequestAttemptFrom(t, accP, key, ReasonKeyExpired, "198.51.100.11:1000"); !errors.Is(err, ErrPairingRejected) {
			t.Fatalf("expired record request error = %v", err)
		}
		if got := accS.staticKeyCallCount(); got != 0 {
			t.Fatalf("an expired record hit read the static key %d times, want 0", got)
		}
	})

	t.Run("rate-limited request", func(t *testing.T) {
		clk := newHSClock()
		accS := newHSSettings(t)
		accS.alias = "beta"
		accS.staticKey = "STATIC-KEY"
		accS.maxAttempts = 1
		accP := hsNewPairing(t, accS, &hsTransport{}, clk)

		if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonKeyInvalid, "198.51.100.12:1000"); !errors.Is(err, ErrPairingRejected) {
			t.Fatalf("counted request error = %v", err)
		}
		before := accS.staticKeyCallCount()
		if before != 1 {
			t.Fatalf("the counted request read the static key %d times, want 1", before)
		}
		if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonTryLater, "198.51.100.12:1001"); !errors.Is(err, ErrPairingRejected) {
			t.Fatalf("rate-limited request error = %v", err)
		}
		if got := accS.staticKeyCallCount(); got != before {
			t.Fatalf("a rate-limited request read the static key %d times, want %d", got, before)
		}
	})
}

// TestUnknownRejectReasonIsProtocolError checks that an unassigned PairReject
// reason is a protocol error.
func TestUnknownRejectReasonIsProtocolError(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	tr := &hsTransport{}
	p := hsNewPairing(t, s, tr, clk)
	aConn, bConn := hsConnPairFor(p.identity.fingerprint(), p.identity.publicKey(), p.identity.fingerprint(), p.identity.publicKey())
	tr.raw = aConn
	go func() {
		<-aConn.sentCh
		payload, _ := proto.Marshal(&pairingpb.PairReject{Reason: pairingpb.PairingRejectReason(99)})
		_ = bConn.Send(context.Background(), kindPairReject, payload)
	}()

	_, _, err := p.Connect(context.Background(), "127.0.0.1:17443", "K")
	if !errors.Is(err, ErrProtocol) {
		t.Fatalf("Connect error = %v, want ErrProtocol", err)
	}
}

// TestStaticKeyReReadAtConfirm checks that deleting or rotating the static key
// before PairConfirm verification rejects the stale proof.
func TestStaticKeyReReadAtConfirm(t *testing.T) {
	const oldKey = "OLD-STATIC"

	cases := []struct {
		name string
		swap func(*hsSettings)
	}{
		{name: "deleted", swap: func(s *hsSettings) { setStaticKey(s, "") }},
		{name: "rotated", swap: func(s *hsSettings) { setStaticKey(s, "NEW-STATIC") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newHSClock()
			accS := newHSSettings(t)
			accS.alias = "beta"
			accS.staticKey = oldKey
			accP := hsNewPairing(t, accS, &hsTransport{}, clk)

			initiatorFP, initiatorPub := hsKey(t)
			aConn, bConn := hsConnPairFor(initiatorFP, initiatorPub, accP.identity.fingerprint(), accP.identity.publicKey())
			// Unblocks Accept if a wrong implementation stops waiting for a
			// frame this test never sends.
			defer func() { _ = aConn.Close() }()

			acceptErr := make(chan error, 1)
			go func() { acceptErr <- accP.Accept(bConn) }()

			ni := make([]byte, nonceLength)
			if _, err := rand.Read(ni); err != nil {
				t.Fatalf("random nonce: %v", err)
			}
			request := &pairingpb.PairRequest{
				InitiatorNonce:  ni,
				LookupTag:       computeHint([]byte(oldKey), ni, initiatorFP),
				ProtocolVersion: aConn.version,
			}
			if err := hsSendProto(aConn, kindPairRequest, request); err != nil {
				t.Fatalf("send PairRequest: %v", err)
			}
			kind, payload, err := receiveWithTimeout(aConn)
			if err != nil {
				t.Fatalf("receive PairChallenge: %v", err)
			}
			if kind != kindPairChallenge {
				t.Fatalf("frame after PairRequest = %d, want PairChallenge", kind)
			}
			var challenge pairingpb.PairChallenge
			if err := proto.Unmarshal(payload, &challenge); err != nil {
				t.Fatalf("decode PairChallenge: %v", err)
			}

			tc.swap(accS)
			proof := initiatorProof([]byte(oldKey), ni, challenge.GetResponderNonce(), initiatorFP, accP.identity.fingerprint())
			if err := hsSendProto(aConn, kindPairConfirm, &pairingpb.PairConfirm{Proof: proof, InitiatorAlias: "intruder"}); err != nil {
				t.Fatalf("send PairConfirm: %v", err)
			}

			kind, payload, err = receiveWithTimeout(aConn)
			if err != nil {
				t.Fatalf("receive the reply to PairConfirm: %v", err)
			}
			if kind != kindPairReject {
				t.Fatalf("acceptor replied with frame %d, want PairReject: a stale static key completed the handshake", kind)
			}
			var reject pairingpb.PairReject
			if err := proto.Unmarshal(payload, &reject); err != nil {
				t.Fatalf("decode PairReject: %v", err)
			}
			if reason, ok := rejectReasonFromPB(reject.GetReason()); !ok || reason != ReasonVerificationFailed {
				t.Fatalf("reject reason = %v, want verification failed", reject.GetReason())
			}

			var pairErr *PairingError
			if err := awaitAccept(acceptErr); !errors.As(err, &pairErr) || pairErr.Reason != ReasonVerificationFailed {
				t.Fatalf("Accept error = %v, want a verification-failure PairingError", err)
			}
			if got := accP.Peers(); len(got) != 0 {
				t.Fatalf("acceptor committed after the key changed: %+v", got)
			}
		})
	}
}

// TestInitiatorWithholdsAliasUntilResponderVerified checks that a failed
// responder proof stops the initiator before PairConfirm and its alias.
func TestInitiatorWithholdsAliasUntilResponderVerified(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "initiator-secret"
	tr := &hsTransport{}
	p := hsNewPairing(t, initS, tr, clk)

	acceptorFP, acceptorPub := hsKey(t)
	aConn, bConn := hsConnPairFor(p.identity.fingerprint(), p.identity.publicKey(), acceptorFP, acceptorPub)
	tr.raw = aConn

	connectErr := make(chan error, 1)
	go func() {
		_, _, err := p.Connect(context.Background(), "127.0.0.1:17443", "STATIC-KEY")
		connectErr <- err
	}()

	kind, payload, err := receiveWithTimeout(bConn)
	if err != nil || kind != kindPairRequest {
		t.Fatalf("fake responder received kind=%d err=%v, want PairRequest", kind, err)
	}
	if hsHasField(payload, 2) {
		t.Fatalf("PairRequest carries field 2, so the alias is revealed before the responder is verified: %x", payload)
	}
	if bytes.Contains(payload, []byte(initS.alias)) {
		t.Fatalf("PairRequest contains the initiator alias %q: %x", initS.alias, payload)
	}

	nr := make([]byte, nonceLength)
	if _, err := rand.Read(nr); err != nil {
		t.Fatalf("random nonce: %v", err)
	}
	challenge := &pairingpb.PairChallenge{
		ResponderNonce: nr,
		ResponderAlias: "acceptor",
		Proof:          make([]byte, proofLength),
	}
	if err := hsSendProto(bConn, kindPairChallenge, challenge); err != nil {
		t.Fatalf("send PairChallenge: %v", err)
	}

	select {
	case err := <-connectErr:
		var pairErr *PairingError
		if !errors.As(err, &pairErr) || pairErr.Reason != ReasonVerificationFailed {
			t.Fatalf("Connect error = %v, want a verification-failure PairingError", err)
		}
	case <-time.After(testWaitBound):
		t.Fatal("Connect did not return within the test wait bound")
	}
	for _, sent := range hsSentKinds(aConn) {
		if sent == kindPairConfirm {
			t.Fatal("the initiator sent PairConfirm, and with it its alias, before verifying the responder")
		}
	}
}

// TestAcceptorReadsAliasFromConfirmedPairConfirm checks that the acceptor
// records the alias from PairConfirm and audits it.
func TestAcceptorReadsAliasFromConfirmedPairConfirm(t *testing.T) {
	const key = "STATIC-KEY"
	const alias = "gamma"

	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = key
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	initiatorFP, initiatorPub := hsKey(t)
	aConn, bConn := hsConnPairFor(initiatorFP, initiatorPub, accP.identity.fingerprint(), accP.identity.publicKey())
	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(bConn) }()

	ni := makeSeq(0, nonceLength)
	request, err := proto.Marshal(&pairingpb.PairRequest{
		InitiatorNonce:  ni,
		LookupTag:       computeHint([]byte(key), ni, initiatorFP),
		ProtocolVersion: aConn.version,
	})
	if err != nil {
		t.Fatalf("marshal PairRequest: %v", err)
	}
	if err := hsSendRaw(aConn, kindPairRequest, request); err != nil {
		t.Fatalf("send PairRequest: %v", err)
	}
	kind, payload, err := receiveWithTimeout(aConn)
	if err != nil || kind != kindPairChallenge {
		t.Fatalf("frame after PairRequest: kind=%d err=%v, want PairChallenge", kind, err)
	}
	var challenge pairingpb.PairChallenge
	if err := proto.Unmarshal(payload, &challenge); err != nil {
		t.Fatalf("decode PairChallenge: %v", err)
	}

	proof := initiatorProof([]byte(key), ni, challenge.GetResponderNonce(), initiatorFP, accP.identity.fingerprint())
	confirm, err := proto.Marshal(&pairingpb.PairConfirm{Proof: proof})
	if err != nil {
		t.Fatalf("marshal PairConfirm: %v", err)
	}
	if err := hsSendRaw(aConn, kindPairConfirm, hsAppendStringField(confirm, 2, alias)); err != nil {
		t.Fatalf("send PairConfirm: %v", err)
	}
	kind, _, err = receiveWithTimeout(aConn)
	if err != nil || kind != kindPairDone {
		t.Fatalf("frame after PairConfirm: kind=%d err=%v, want PairDone", kind, err)
	}
	if err := aConn.Send(context.Background(), kindHello, nil); err != nil {
		t.Fatalf("send Hello: %v", err)
	}
	if err := awaitAccept(acceptErr); err != nil {
		t.Fatalf("Accept: %v", err)
	}

	peers := accP.Peers()
	if len(peers) != 1 {
		t.Fatalf("acceptor peers = %d, want 1", len(peers))
	}
	if peers[0].Alias != alias {
		t.Fatalf("the acceptor recorded the self-reported alias %q, want %q from PairConfirm", peers[0].Alias, alias)
	}

	var succeeded bool
	for _, e := range accS.recorded() {
		if e.Event == config.EventPairingSucceeded {
			succeeded = true
			if e.Peer == nil || e.Peer.Alias != alias {
				t.Fatalf("pairing_succeeded peer = %+v, want alias %q", e.Peer, alias)
			}
		}
	}
	if !succeeded {
		t.Fatal("no pairing_succeeded audit event")
	}
}

// TestAcceptorFailureAuditsOmitInitiatorAlias checks that failures before the
// initiator proof verifies audit the fingerprint alone.
func TestAcceptorFailureAuditsOmitInitiatorAlias(t *testing.T) {
	const key = "STATIC-KEY"
	const alias = "initiator-secret"

	run := func(t *testing.T, fail func(*hsClock, *hsConn, *hsConn)) (config.Event, RejectReason) {
		t.Helper()
		clk := newHSClock()
		accS := newHSSettings(t)
		accS.alias = "beta"
		accS.staticKey = key
		accP := hsNewPairing(t, accS, &hsTransport{}, clk)

		initiatorFP, initiatorPub := hsKey(t)
		aConn, bConn := hsConnPairFor(initiatorFP, initiatorPub, accP.identity.fingerprint(), accP.identity.publicKey())
		acceptErr := make(chan error, 1)
		go func() { acceptErr <- accP.Accept(bConn) }()

		ni := makeSeq(0, nonceLength)
		request, err := proto.Marshal(&pairingpb.PairRequest{
			InitiatorNonce:  ni,
			LookupTag:       computeHint([]byte(key), ni, initiatorFP),
			ProtocolVersion: aConn.version,
		})
		if err != nil {
			t.Fatalf("marshal PairRequest: %v", err)
		}
		if err := hsSendRaw(aConn, kindPairRequest, hsAppendStringField(request, 2, alias)); err != nil {
			t.Fatalf("send PairRequest: %v", err)
		}
		kind, payload, err := receiveWithTimeout(aConn)
		if err != nil || kind != kindPairChallenge {
			t.Fatalf("frame after PairRequest: kind=%d err=%v, want PairChallenge", kind, err)
		}
		var challenge pairingpb.PairChallenge
		if err := proto.Unmarshal(payload, &challenge); err != nil {
			t.Fatalf("decode PairChallenge: %v", err)
		}

		fail(clk, aConn, bConn)

		err = awaitAccept(acceptErr)
		var pairErr *PairingError
		if !errors.As(err, &pairErr) {
			t.Fatalf("Accept error = %v (%T), want *PairingError", err, err)
		}

		var failed []config.Event
		for _, e := range accS.recorded() {
			if e.Event == config.EventPairingFailed {
				failed = append(failed, e)
			}
		}
		if len(failed) != 1 {
			t.Fatalf("pairing_failed events = %d, want 1", len(failed))
		}
		return failed[0], pairErr.Reason
	}

	t.Run("verification failed", func(t *testing.T) {
		failed, reason := run(t, func(_ *hsClock, aConn, _ *hsConn) {
			confirm, err := proto.Marshal(&pairingpb.PairConfirm{Proof: make([]byte, proofLength)})
			if err != nil {
				t.Fatalf("marshal PairConfirm: %v", err)
			}
			if err := hsSendRaw(aConn, kindPairConfirm, hsAppendStringField(confirm, 2, alias)); err != nil {
				t.Fatalf("send PairConfirm: %v", err)
			}
			if _, _, err := receiveWithTimeout(aConn); err != nil {
				t.Fatalf("receive the reply to PairConfirm: %v", err)
			}
		})
		if reason != ReasonVerificationFailed {
			t.Fatalf("rejection reason = %v, want %v", reason, ReasonVerificationFailed)
		}
		if failed.Detail != auditReasonVerificationFailed {
			t.Fatalf("audit detail = %q, want %q", failed.Detail, auditReasonVerificationFailed)
		}
		assertNoAuditedAlias(t, failed)
	})

	t.Run("connection closed before confirm", func(t *testing.T) {
		failed, reason := run(t, func(_ *hsClock, aConn, _ *hsConn) {
			_ = aConn.Close()
		})
		if reason != ReasonNotConnected {
			t.Fatalf("rejection reason = %v, want %v", reason, ReasonNotConnected)
		}
		if failed.Detail != auditReasonNotConnected {
			t.Fatalf("audit detail = %q, want %q", failed.Detail, auditReasonNotConnected)
		}
		assertNoAuditedAlias(t, failed)
	})

	t.Run("handshake timeout", func(t *testing.T) {
		failed, reason := run(t, func(clk *hsClock, _, _ *hsConn) {
			clk.Advance(handshakeTimeout + time.Second)
		})
		if reason != ReasonTimeout {
			t.Fatalf("rejection reason = %v, want %v", reason, ReasonTimeout)
		}
		if failed.Detail != auditReasonTimeout {
			t.Fatalf("audit detail = %q, want %q", failed.Detail, auditReasonTimeout)
		}
		assertNoAuditedAlias(t, failed)
	})
}

func assertNoAuditedAlias(t *testing.T, e config.Event) {
	t.Helper()
	if e.Peer == nil {
		t.Fatal("pairing_failed has no peer reference")
	}
	if e.Peer.Alias != "" {
		t.Fatalf("pairing_failed audited the unverified alias %q", e.Peer.Alias)
	}
}

func receiveWithTimeout(conn PairConn) (uint32, []byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), testWaitBound)
	defer cancel()
	return conn.Receive(ctx)
}

func awaitAccept(ch <-chan error) error {
	select {
	case err := <-ch:
		return err
	case <-time.After(testWaitBound):
		return errors.New("Accept did not return within the test wait bound")
	}
}

func hsBadConfirmAttempt(t *testing.T, p *Pairing, key string) error {
	t.Helper()
	fp, pub := hsKey(t)
	aConn, bConn := hsConnPairFor(fp, pub, p.identity.fingerprint(), p.identity.publicKey())
	acceptErr := make(chan error, 1)
	go func() { acceptErr <- p.Accept(bConn) }()

	ni := make([]byte, nonceLength)
	if _, err := rand.Read(ni); err != nil {
		t.Fatalf("random nonce: %v", err)
	}
	request := &pairingpb.PairRequest{
		InitiatorNonce:  ni,
		LookupTag:       computeHint([]byte(key), ni, fp),
		ProtocolVersion: aConn.version,
	}
	if err := hsSendProto(aConn, kindPairRequest, request); err != nil {
		t.Fatalf("send PairRequest: %v", err)
	}
	kind, _, err := receiveWithTimeout(aConn)
	if err != nil || kind != kindPairChallenge {
		t.Fatalf("receive challenge: kind=%d err=%v", kind, err)
	}
	if err := hsSendProto(aConn, kindPairConfirm, &pairingpb.PairConfirm{Proof: make([]byte, proofLength), InitiatorAlias: "intruder"}); err != nil {
		t.Fatalf("send bad PairConfirm: %v", err)
	}
	return awaitAccept(acceptErr)
}

func hsRequestAttempt(t *testing.T, p *Pairing, key string, want RejectReason) error {
	t.Helper()
	return hsRequestAttemptFrom(t, p, key, want, "192.0.2.2:40002")
}

func hsRequestAttemptFrom(t *testing.T, p *Pairing, key string, want RejectReason, acceptorRemote string) error {
	t.Helper()
	fp, pub := hsKey(t)
	aConn, bConn := hsConnPairFor(fp, pub, p.identity.fingerprint(), p.identity.publicKey())
	bConn.remote = acceptorRemote
	acceptErr := make(chan error, 1)
	go func() { acceptErr <- p.Accept(bConn) }()

	ni := make([]byte, nonceLength)
	if _, err := rand.Read(ni); err != nil {
		t.Fatalf("random nonce: %v", err)
	}
	request := &pairingpb.PairRequest{
		InitiatorNonce:  ni,
		LookupTag:       computeHint([]byte(key), ni, fp),
		ProtocolVersion: aConn.version,
	}
	if err := hsSendProto(aConn, kindPairRequest, request); err != nil {
		t.Fatalf("send PairRequest: %v", err)
	}
	kind, payload, err := receiveWithTimeout(aConn)
	if err != nil {
		t.Fatalf("receive reject: %v", err)
	}
	if kind != kindPairReject {
		t.Fatalf("frame kind = %d, want PairReject", kind)
	}
	var reject pairingpb.PairReject
	if err := proto.Unmarshal(payload, &reject); err != nil {
		t.Fatalf("decode reject: %v", err)
	}
	gotReason, ok := rejectReasonFromPB(reject.GetReason())
	if !ok || gotReason != want {
		t.Fatalf("reject reason = %v, want %v", reject.GetReason(), want)
	}
	return awaitAccept(acceptErr)
}

func hsCompleteAsInitiator(t *testing.T, p *Pairing, aConn, bConn *hsConn, initiatorFP Fingerprint, alias, key string) error {
	t.Helper()
	acceptErr := make(chan error, 1)
	go func() { acceptErr <- p.Accept(bConn) }()

	ni := make([]byte, nonceLength)
	if _, err := rand.Read(ni); err != nil {
		return err
	}
	request := &pairingpb.PairRequest{
		InitiatorNonce:  ni,
		LookupTag:       computeHint([]byte(key), ni, initiatorFP),
		ProtocolVersion: aConn.version,
	}
	if err := hsSendProto(aConn, kindPairRequest, request); err != nil {
		return err
	}
	kind, payload, err := receiveWithTimeout(aConn)
	if err != nil || kind != kindPairChallenge {
		return fmt.Errorf("challenge: kind=%d err=%v", kind, err)
	}
	var challenge pairingpb.PairChallenge
	if err := proto.Unmarshal(payload, &challenge); err != nil {
		return err
	}
	proof := initiatorProof([]byte(key), ni, challenge.GetResponderNonce(), initiatorFP, p.identity.fingerprint())
	if err := hsSendProto(aConn, kindPairConfirm, &pairingpb.PairConfirm{Proof: proof, InitiatorAlias: alias}); err != nil {
		return err
	}
	kind, _, err = receiveWithTimeout(aConn)
	if err != nil || kind != kindPairDone {
		return fmt.Errorf("done: kind=%d err=%v", kind, err)
	}
	if err := aConn.Send(context.Background(), kindHello, nil); err != nil {
		return err
	}
	return awaitAccept(acceptErr)
}

func hsSendProto(conn PairConn, kind uint32, msg proto.Message) error {
	payload, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	return conn.Send(context.Background(), kind, payload)
}

func hsSendRaw(conn PairConn, kind uint32, payload []byte) error {
	return conn.Send(context.Background(), kind, payload)
}

// hsAppendStringField appends one string field to an encoded protobuf message,
// so a test can send a field the message type no longer declares.
func hsAppendStringField(payload []byte, num protowire.Number, value string) []byte {
	payload = protowire.AppendTag(payload, num, protowire.BytesType)
	return protowire.AppendString(payload, value)
}

func hsHasField(payload []byte, num protowire.Number) bool {
	for len(payload) > 0 {
		n, typ, tagLen := protowire.ConsumeTag(payload)
		if tagLen < 0 {
			return false
		}
		payload = payload[tagLen:]
		valueLen := protowire.ConsumeFieldValue(n, typ, payload)
		if valueLen < 0 {
			return false
		}
		if n == num {
			return true
		}
		payload = payload[valueLen:]
	}
	return false
}

func hsSentKinds(conn *hsConn) []uint32 {
	conn.mu.Lock()
	defer conn.mu.Unlock()
	return append([]uint32(nil), conn.sent...)
}

func makeSeq(start, n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte(start + i)
	}
	return out
}

func equalKinds(a, b []uint32) bool {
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

// cardIndexFake answers CardsByAddress from a map keyed by the canonical
// address it expects and records every address it is asked about.
type cardIndexFake struct {
	mu      sync.Mutex
	byAddr  map[string][]CardRef
	queries []string
}

func newCardIndexFake(byAddr map[string][]CardRef) *cardIndexFake {
	return &cardIndexFake{byAddr: byAddr}
}

func (f *cardIndexFake) CardsByAddress(address string) []CardRef {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queries = append(f.queries, address)
	return append([]CardRef(nil), f.byAddr[address]...)
}

func (f *cardIndexFake) queryList() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.queries...)
}

// cardCheckFixture is an initiator whose dialed connection presents accFP with
// no acceptor on the other end, for assertions that finish before any frame is
// sent.
type cardCheckFixture struct {
	initP *Pairing
	conn  *hsConn
	rec   *hsRecordingConn
	tr    *hsTransport
	accFP Fingerprint
}

func newCardCheckFixture(t *testing.T) *cardCheckFixture {
	t.Helper()
	clk := newHSClock()
	s := newHSSettings(t)
	s.alias = "alpha"
	tr := &hsTransport{}
	initP := hsNewPairing(t, s, tr, clk)
	accFP, accPub := hsKey(t)
	aConn, _ := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accFP, accPub)
	rec := &hsRecordingConn{PairConn: aConn}
	tr.raw = aConn
	tr.runConn = rec
	return &cardCheckFixture{initP: initP, conn: aConn, rec: rec, tr: tr, accFP: accFP}
}

func (f *cardCheckFixture) connect(t *testing.T, address string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testWaitBound)
	defer cancel()
	_, _, err := f.initP.Connect(ctx, address, "STATIC-KEY")
	return err
}

// connectWithAcceptor runs a full pairing at address, letting setup install the
// card index once the acceptor's fingerprint is known. The transport sends the
// handoff Hello after a successful run.
func connectWithAcceptor(t *testing.T, address string, setup func(initP *Pairing, accFP Fingerprint)) (*hsTransport, Peer, error, error) {
	t.Helper()
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	tr := &hsTransport{}
	initP := hsNewPairing(t, initS, tr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	if setup != nil {
		setup(initP, accP.identity.fingerprint())
	}

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	tr.raw = aConn
	tr.afterRun = func(ctx context.Context, raw PairConn) error { return hsSendHello(raw) }

	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(&hsRecordingConn{PairConn: bConn}) }()

	peer, _, connectErr := initP.Connect(context.Background(), address, "STATIC-KEY")
	return tr, peer, connectErr, awaitAccept(acceptErr)
}

// assertExpect checks the fingerprints the transport was handed as the
// endpoint's expected identity.
func assertExpect(t *testing.T, tr *hsTransport, want []Fingerprint) {
	t.Helper()
	tr.mu.Lock()
	got := append([]Fingerprint(nil), tr.expect...)
	tr.mu.Unlock()
	if !slices.Equal(got, want) {
		t.Fatalf("transport expect = %v, want %v", got, want)
	}
}

// wantCardDetail builds the exact failure text independently of the
// implementation.
func wantCardDetail(address string, presented Fingerprint, cards []CardRef) string {
	named := make([]string, 0, len(cards))
	for _, c := range cards {
		named = append(named, fmt.Sprintf("%s (%s)", c.Alias, c.Fingerprint))
	}
	return fmt.Sprintf("the Broker at %s presented fingerprint %s, which matches no card this Broker holds for that address; cards held for it: %s; a card is reported by its publisher and stays valid until 7 days after its publisher last renewed it, so pairing with this address succeeds once this Broker holds the card of the Broker at that address or once these cards expire", address, presented, strings.Join(named, ", "))
}

// assertNoSendAndClosed checks that the initiator sent no frame, closed the
// connection and left the peer table unchanged.
func assertNoSendAndClosed(t *testing.T, f *cardCheckFixture) {
	t.Helper()
	if got := f.rec.sentKinds(); len(got) != 0 {
		t.Fatalf("initiator sent frames %v before the card check", got)
	}
	f.conn.mu.Lock()
	closed := f.conn.closed
	f.conn.mu.Unlock()
	if !closed {
		t.Fatal("the connection was not closed")
	}
	if got := f.initP.Peers(); len(got) != 0 {
		t.Fatalf("peer table changed: %+v", got)
	}
}

// TestConnectRefusesCardMismatch checks the refusal for a host name and for
// globally routable IPv4 and IPv6 addresses, including an IPv4-mapped spelling
// that the card lists in IPv4 form.
func TestConnectRefusesCardMismatch(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		address    string
		query      string
		detailAddr string
	}{
		{"host name", "pair.example:443", "pair.example:443", "pair.example:443"},
		{"public host name", "pub.example:17443", "pub.example:17443", "pub.example:17443"},
		{"host name containing local", "local.example:17443", "local.example:17443", "local.example:17443"},
		{"host name containing home.arpa", "home.arpa.example:17443", "home.arpa.example:17443", "home.arpa.example:17443"},
		{"global IPv4", "203.0.113.9:443", "203.0.113.9:443", "203.0.113.9:443"},
		{"global IPv6", "[2001:db8::9]:443", "[2001:db8::9]:443", "[2001:db8::9]:443"},
		{"mapped IPv4", "[::ffff:203.0.113.5]:443", "203.0.113.5:443", "[::ffff:203.0.113.5]:443"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newCardCheckFixture(t)
			card := CardRef{Fingerprint: Fingerprint{0x42}, Alias: "publisher"}
			ix := newCardIndexFake(map[string][]CardRef{tc.query: {card}})
			f.initP.SetCardIndex(ix)

			err := f.connect(t, tc.address)
			var pairErr *PairingError
			if !errors.As(err, &pairErr) {
				t.Fatalf("Connect error = %v (%T), want *PairingError", err, err)
			}
			if pairErr.Reason != ReasonCardMismatch {
				t.Fatalf("reason = %v, want ReasonCardMismatch", pairErr.Reason)
			}
			if !errors.Is(err, ErrPairingRejected) {
				t.Fatalf("error %v does not unwrap to ErrPairingRejected", err)
			}
			if pairErr.Presented != f.accFP {
				t.Fatalf("Presented = %s, want %s", pairErr.Presented, f.accFP)
			}
			if want := []CardRef{card}; !slices.Equal(pairErr.Cards, want) {
				t.Fatalf("Cards = %+v, want %+v", pairErr.Cards, want)
			}
			if want := wantCardDetail(tc.detailAddr, f.accFP, []CardRef{card}); pairErr.Detail != want {
				t.Fatalf("Detail = %q, want %q", pairErr.Detail, want)
			}
			if want := []string{tc.query}; !slices.Equal(ix.queryList(), want) {
				t.Fatalf("index queries = %v, want %v", ix.queryList(), want)
			}
			assertExpect(t, f.tr, []Fingerprint{card.Fingerprint})
			assertNoSendAndClosed(t, f)
		})
	}
}

// TestConnectCardMismatchNamesEveryHeldCard checks that a refusal names every
// card held for the address, in the order the index returned them.
func TestConnectCardMismatchNamesEveryHeldCard(t *testing.T) {
	t.Parallel()
	f := newCardCheckFixture(t)
	cards := []CardRef{
		{Fingerprint: Fingerprint{0x11}, Alias: "first"},
		{Fingerprint: Fingerprint{0x22}, Alias: "second"},
	}
	ix := newCardIndexFake(map[string][]CardRef{"pair.example:443": cards})
	f.initP.SetCardIndex(ix)

	err := f.connect(t, "pair.example:443")
	var pairErr *PairingError
	if !errors.As(err, &pairErr) {
		t.Fatalf("Connect error = %v (%T), want *PairingError", err, err)
	}
	if pairErr.Reason != ReasonCardMismatch {
		t.Fatalf("reason = %v, want ReasonCardMismatch", pairErr.Reason)
	}
	if !slices.Equal(pairErr.Cards, cards) {
		t.Fatalf("Cards = %+v, want %+v", pairErr.Cards, cards)
	}
	if want := wantCardDetail("pair.example:443", f.accFP, cards); pairErr.Detail != want {
		t.Fatalf("Detail = %q, want %q", pairErr.Detail, want)
	}
	assertExpect(t, f.tr, []Fingerprint{cards[0].Fingerprint, cards[1].Fingerprint})
	assertNoSendAndClosed(t, f)
}

// TestConnectRejectsNonCanonicalNumericHost checks that numeric IPv4 spellings
// netip does not accept as addresses are refused before any dial, rather than
// reaching a resolver as a domain name.
func TestConnectRejectsNonCanonicalNumericHost(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		host string
	}{
		{"leading zero", "203.0.113.05"},
		{"leading zero in high octet", "0313.0.113.5"},
		{"single integer", "3405803781"},
		{"hex integer", "0xcb007105"},
		{"out-of-range octet", "203.0.29445"},
		{"bare 0x segment", "203.0x.113.5"},
		{"bare 0X segment", "0X.0.0.1"},
	}
	card := CardRef{Fingerprint: Fingerprint{0x44}, Alias: "publisher"}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newCardCheckFixture(t)
			byAddr := make(map[string][]CardRef, len(cases))
			for _, c := range cases {
				byAddr[CanonicalAddress(c.host+":443")] = []CardRef{card}
			}
			f.initP.SetCardIndex(newCardIndexFake(byAddr))

			err := f.connect(t, tc.host+":443")
			if !errors.Is(err, ErrInvalidAddress) {
				t.Fatalf("Connect = %v, want ErrInvalidAddress", err)
			}
			if got := f.tr.dials; got != 0 {
				t.Fatalf("PairDial called %d times, want 0", got)
			}
		})
	}
}

// TestConnectCardCheckUsesDialAddress checks that the lookup and the failure
// text use the dialed address: the part inside hostname(...) and its spelling
// before canonicalisation.
func TestConnectCardCheckUsesDialAddress(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		address    string
		query      string
		detailAddr string
	}{
		{"hostname form", "shownhost(pub.example:443)", "pub.example:443", "pub.example:443"},
		{"hostname form trailing dot", "shownhost(pub.example.:443)", "pub.example:443", "pub.example.:443"},
		{"plain trailing dot", "pub.example.:443", "pub.example:443", "pub.example.:443"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newCardCheckFixture(t)
			card := CardRef{Fingerprint: Fingerprint{0x43}, Alias: "publisher"}
			ix := newCardIndexFake(map[string][]CardRef{tc.query: {card}})
			f.initP.SetCardIndex(ix)

			err := f.connect(t, tc.address)
			var pairErr *PairingError
			if !errors.As(err, &pairErr) || pairErr.Reason != ReasonCardMismatch {
				t.Fatalf("Connect error = %v, want a card-mismatch PairingError", err)
			}
			if want := wantCardDetail(tc.detailAddr, f.accFP, []CardRef{card}); pairErr.Detail != want {
				t.Fatalf("Detail = %q, want %q", pairErr.Detail, want)
			}
			if want := []string{tc.query}; !slices.Equal(ix.queryList(), want) {
				t.Fatalf("index queries = %v, want %v", ix.queryList(), want)
			}
			assertExpect(t, f.tr, []Fingerprint{card.Fingerprint})
			assertNoSendAndClosed(t, f)
		})
	}
}

// TestConnectCompletesWhenEndpointIsAHeldCard checks that a fingerprint
// matching any held card passes, with more than one card held.
func TestConnectCompletesWhenEndpointIsAHeldCard(t *testing.T) {
	t.Parallel()
	var accFP Fingerprint
	tr, peer, connectErr, acceptErr := connectWithAcceptor(t, "pair.example:443", func(initP *Pairing, fp Fingerprint) {
		accFP = fp
		initP.SetCardIndex(newCardIndexFake(map[string][]CardRef{
			"pair.example:443": {
				{Fingerprint: Fingerprint{0x01}, Alias: "other"},
				{Fingerprint: accFP, Alias: "owner"},
			},
		}))
	})
	if connectErr != nil {
		t.Fatalf("Connect = %v, want success", connectErr)
	}
	if acceptErr != nil {
		t.Fatalf("Accept = %v, want success", acceptErr)
	}
	if peer.Role != RoleDialer {
		t.Fatalf("peer role = %v, want dialer", peer.Role)
	}
	assertExpect(t, tr, []Fingerprint{{0x01}, accFP})
}

// TestConnectCompletesWithoutHeldCard checks that an empty lookup at a checked
// address imposes no expectation.
func TestConnectCompletesWithoutHeldCard(t *testing.T) {
	t.Parallel()
	ix := newCardIndexFake(nil)
	tr, peer, connectErr, acceptErr := connectWithAcceptor(t, "pair.example:443", func(initP *Pairing, _ Fingerprint) {
		initP.SetCardIndex(ix)
	})
	if connectErr != nil {
		t.Fatalf("Connect = %v, want success", connectErr)
	}
	if acceptErr != nil {
		t.Fatalf("Accept = %v, want success", acceptErr)
	}
	if peer.Role != RoleDialer {
		t.Fatalf("peer role = %v, want dialer", peer.Role)
	}
	if want := []string{"pair.example:443"}; !slices.Equal(ix.queryList(), want) {
		t.Fatalf("index queries = %v, want %v", ix.queryList(), want)
	}
	assertExpect(t, tr, nil)
}

// TestConnectSkipsCardCheckForLocalAddresses checks that every address kind the
// rule excludes pairs normally without consulting the index, even when a held
// card for it names another fingerprint.
func TestConnectSkipsCardCheckForLocalAddresses(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		address string
		query   string
	}{
		{"private 10/8", "10.1.2.3:443", "10.1.2.3:443"},
		{"private 172.16/12", "172.16.5.4:443", "172.16.5.4:443"},
		{"private 192.168/16", "192.168.1.10:443", "192.168.1.10:443"},
		{"link-local IPv4", "169.254.1.1:443", "169.254.1.1:443"},
		{"link-local IPv6", "[fe80::1]:443", "[fe80::1]:443"},
		{"loopback IPv4", "127.0.0.1:443", "127.0.0.1:443"},
		{"loopback IPv6", "[::1]:443", "[::1]:443"},
		{"unique-local", "[fd12:3456::1]:443", "[fd12:3456::1]:443"},
		{"shared address space", "100.64.0.1:443", "100.64.0.1:443"},
		{"mapped private", "[::ffff:10.0.0.1]:443", "10.0.0.1:443"},
		{"localhost", "localhost:17443", "localhost:17443"},
		{"localhost with case and trailing dot", "LocalHost.:17443", "localhost:17443"},
		{"under localhost", "dev.localhost:17443", "dev.localhost:17443"},
		{"single-label host name", "hostb:17443", "hostb:17443"},
		{"under local", "printer.local:17443", "printer.local:17443"},
		{"under home.arpa", "nas.home.arpa:17443", "nas.home.arpa:17443"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ix := newCardIndexFake(map[string][]CardRef{
				tc.query: {{Fingerprint: Fingerprint{0x7}, Alias: "publisher"}},
			})
			tr, peer, connectErr, acceptErr := connectWithAcceptor(t, tc.address, func(initP *Pairing, _ Fingerprint) {
				initP.SetCardIndex(ix)
			})
			if connectErr != nil {
				t.Fatalf("Connect = %v, want success for an unchecked address", connectErr)
			}
			if acceptErr != nil {
				t.Fatalf("Accept = %v, want success", acceptErr)
			}
			if peer.Role != RoleDialer {
				t.Fatalf("peer role = %v, want dialer", peer.Role)
			}
			if got := ix.queryList(); len(got) != 0 {
				t.Fatalf("index consulted for an unchecked address: %v", got)
			}
			assertExpect(t, tr, nil)
		})
	}
}

// TestConnectWithoutCardIndexChecksNothing checks that a never-set index and a
// nil index both leave the pairing unchanged at a checked address.
func TestConnectWithoutCardIndexChecksNothing(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		setup func(*Pairing, Fingerprint)
	}{
		{"never set", nil},
		{"nil index", func(initP *Pairing, _ Fingerprint) { initP.SetCardIndex(nil) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tr, peer, connectErr, acceptErr := connectWithAcceptor(t, "pair.example:443", tc.setup)
			if connectErr != nil {
				t.Fatalf("Connect = %v, want success", connectErr)
			}
			if acceptErr != nil {
				t.Fatalf("Accept = %v, want success", acceptErr)
			}
			if peer.Role != RoleDialer {
				t.Fatalf("peer role = %v, want dialer", peer.Role)
			}
			assertExpect(t, tr, nil)
		})
	}
}

// TestConnectReturnsRelayEndpointMismatchUnchanged checks that a transport's
// relay-carrying EndpointMismatchError passes through Connect unchanged.
func TestConnectReturnsRelayEndpointMismatchUnchanged(t *testing.T) {
	t.Parallel()
	f := newCardCheckFixture(t)
	want := &EndpointMismatchError{Presented: Fingerprint{0x5a}, Relay: "relay.example.net:17444"}
	f.tr.pairErr = want

	err := f.connect(t, "pair.example:443")
	var mismatch *EndpointMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("Connect error = %v (%T), want *EndpointMismatchError", err, err)
	}
	if mismatch != want {
		t.Fatalf("Connect returned %v, want the transport's error unchanged", mismatch)
	}
	var pairErr *PairingError
	if errors.As(err, &pairErr) {
		t.Fatalf("Connect error wraps *PairingError: %v", err)
	}
	if errors.Is(err, ErrDialFailed) {
		t.Fatalf("%v matches ErrDialFailed", err)
	}
	assertExpect(t, f.tr, nil)
}

// TestConnectWrapsUnexpectedDirectMismatch checks that a direct mismatch with
// no expectation is a transport contract violation reported as ErrProtocol.
func TestConnectWrapsUnexpectedDirectMismatch(t *testing.T) {
	t.Parallel()
	f := newCardCheckFixture(t)
	f.tr.pairErr = &EndpointMismatchError{Presented: Fingerprint{0x6b}}

	err := f.connect(t, "pair.example:443")
	if !errors.Is(err, ErrProtocol) {
		t.Fatalf("Connect error = %v, want ErrProtocol", err)
	}
	var pairErr *PairingError
	if errors.As(err, &pairErr) {
		t.Fatalf("Connect error wraps *PairingError: %v", err)
	}
	assertExpect(t, f.tr, nil)
}

const (
	relayTestHostport = "relay.example.net:17444"
	relayTestID       = "0123456789abcdefghjkmnpqrstvwxyz"
	relayTestAddress  = "relay://" + relayTestHostport + "/" + relayTestID
)

func (t *hsTransport) recordedAddress() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.address
}

type relayConnectResult struct {
	initP   *Pairing
	peer    Peer
	shown   string
	connect error
	accept  error
	tr      *hsTransport
}

func connectRelayWithAcceptor(t *testing.T, address string, setup func(initP *Pairing, accFP Fingerprint)) relayConnectResult {
	t.Helper()
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	tr := &hsTransport{}
	initP := hsNewPairing(t, initS, tr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	if setup != nil {
		setup(initP, accP.identity.fingerprint())
	}

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	tr.raw = aConn
	tr.afterRun = func(ctx context.Context, raw PairConn) error { return hsSendHello(raw) }

	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(&hsRecordingConn{PairConn: bConn}) }()

	peer, shown, connectErr := initP.Connect(context.Background(), address, "STATIC-KEY")
	return relayConnectResult{
		initP:   initP,
		peer:    peer,
		shown:   shown,
		connect: connectErr,
		accept:  awaitAccept(acceptErr),
		tr:      tr,
	}
}

// TestConnectRelayAddressPairsAndRecordsCanonicalAddress checks that a relay
// address, plain or shown, pairs with the canonical address and no card
// expectation.
func TestConnectRelayAddressPairsAndRecordsCanonicalAddress(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		address string
		shown   string
	}{
		{"plain", relayTestAddress, ""},
		{"shown form with upper-case scheme, host and id", "RelayHost(RELAY://Relay.Example.NET:17444/0123456789ABCDEFGHJKMNPQRSTVWXYZ)", "RelayHost"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ix := newCardIndexFake(map[string][]CardRef{
				relayTestAddress: {{Fingerprint: Fingerprint{0x7}, Alias: "publisher"}},
			})
			res := connectRelayWithAcceptor(t, tc.address, func(initP *Pairing, _ Fingerprint) {
				initP.SetCardIndex(ix)
			})
			if res.connect != nil {
				t.Fatalf("Connect = %v, want success", res.connect)
			}
			if res.accept != nil {
				t.Fatalf("Accept = %v, want success", res.accept)
			}
			if got := res.tr.recordedAddress(); got != relayTestAddress {
				t.Fatalf("PairDial address = %q, want %q", got, relayTestAddress)
			}
			if res.tr.dials != 1 {
				t.Fatalf("PairDial calls = %d, want 1", res.tr.dials)
			}
			if got := ix.queryList(); len(got) != 0 {
				t.Fatalf("CardsByAddress called for a relay address: %v", got)
			}
			assertExpect(t, res.tr, nil)
			if res.shown != tc.shown {
				t.Fatalf("shownHost = %q, want %q", res.shown, tc.shown)
			}
			if res.peer.LastConnected != relayTestAddress {
				t.Fatalf("last connected address = %q, want %q", res.peer.LastConnected, relayTestAddress)
			}
			candidates, relationship, last := res.initP.Candidates(res.peer.Fingerprint)
			if last != relayTestAddress {
				t.Fatalf("Candidates last = %q, want %q", last, relayTestAddress)
			}
			if !slices.Contains(candidates, relayTestAddress) {
				t.Fatalf("candidates %v do not hold %q", candidates, relayTestAddress)
			}
			if !slices.Contains(relationship, relayTestAddress) {
				t.Fatalf("relationship %v does not hold %q", relationship, relayTestAddress)
			}
		})
	}
}

// TestConnectInvalidRelayAddressRejected checks that a malformed relay address
// is rejected before any dial.
func TestConnectInvalidRelayAddressRejected(t *testing.T) {
	t.Parallel()
	tr := &hsTransport{}
	p := hsNewPairing(t, newHSSettings(t), tr, newHSClock())

	invalid := []string{
		"relay://r.example:17444",
		"relay://r.example:17444/abc",
		"relay://r.example:17444/0123456789abcdefghjkmnpqrstvwxyi",
		"relay://r.example:17444/" + relayTestID + "/extra",
		"relay://r.example/" + relayTestID,
		"relay://bad host:17444/" + relayTestID,
		"relay://",
		"Name(relay://bad)",
	}
	for _, address := range invalid {
		if _, _, err := p.Connect(context.Background(), address, "K"); !errors.Is(err, ErrInvalidAddress) {
			t.Errorf("Connect(%q) error = %v, want ErrInvalidAddress", address, err)
		}
	}
	if tr.dials != 0 {
		t.Fatalf("PairDial was called %d times for invalid relay addresses", tr.dials)
	}
}

// TestConnectRelayEndpointMismatchReturnedUnchanged checks that a relay-carrying
// EndpointMismatchError passes through Connect unchanged and stores nothing.
func TestConnectRelayEndpointMismatchReturnedUnchanged(t *testing.T) {
	t.Parallel()
	f := newCardCheckFixture(t)
	want := &EndpointMismatchError{Presented: Fingerprint{0x5a}, Relay: relayTestHostport}
	f.tr.pairErr = want

	err := f.connect(t, relayTestAddress)
	var mismatch *EndpointMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("Connect error = %v (%T), want *EndpointMismatchError", err, err)
	}
	if mismatch != want {
		t.Fatalf("Connect returned %v, want the transport's error unchanged", mismatch)
	}
	if mismatch.Presented != want.Presented || mismatch.Relay != want.Relay {
		t.Fatalf("mismatch Presented/Relay = %v/%q, want %v/%q", mismatch.Presented, mismatch.Relay, want.Presented, want.Relay)
	}
	if got := f.initP.Peers(); len(got) != 0 {
		t.Fatalf("peer table changed: %+v", got)
	}
}

type relayDialStandIn struct {
	reason string
}

func (e *relayDialStandIn) Error() string { return "relay client: " + e.reason }

// TestConnectDialFailureWrapsDialError checks that a failed dial returns
// ErrPeerUnreachable wrapping the dial error, for a relay and a direct address.
func TestConnectDialFailureWrapsDialError(t *testing.T) {
	t.Parallel()
	addresses := []struct {
		name    string
		address string
	}{
		{"relay", relayTestAddress},
		{"direct", "peer.example:17443"},
	}
	reasons := []string{"stopped relay", "missing API key", "limit refusal"}
	for _, addr := range addresses {
		for _, reason := range reasons {
			t.Run(addr.name+"/"+reason, func(t *testing.T) {
				t.Parallel()
				stand := &relayDialStandIn{reason: reason}
				tr := &hsTransport{dialErr: fmt.Errorf("%w: %w", ErrDialFailed, stand)}
				p := hsNewPairing(t, newHSSettings(t), tr, newHSClock())

				_, _, err := p.Connect(context.Background(), addr.address, "K")
				if !errors.Is(err, ErrPeerUnreachable) {
					t.Fatalf("error = %v, want ErrPeerUnreachable", err)
				}
				var got *relayDialStandIn
				if !errors.As(err, &got) || got != stand {
					t.Fatalf("error = %v, want the dial error reachable through errors.As", err)
				}
				if !strings.HasPrefix(err.Error(), ErrPeerUnreachable.Error()+": ") {
					t.Fatalf("error text = %q, want it to begin with %q", err.Error(), ErrPeerUnreachable.Error()+": ")
				}
				if tr.dials != 1 {
					t.Fatalf("PairDial calls = %d, want 1", tr.dials)
				}
				if got := p.Peers(); len(got) != 0 {
					t.Fatalf("peer table changed: %+v", got)
				}
			})
		}
	}
}

func connectWrongKeyAt(t *testing.T, address string) error {
	t.Helper()
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "RIGHT-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	initTr.raw = aConn

	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(&hsRecordingConn{PairConn: bConn}) }()

	_, _, err := initP.Connect(context.Background(), address, "WRONG-KEY")
	_ = awaitAccept(acceptErr)
	return err
}

// TestConnectRelayPairRejectMatchesDirect checks that a key-invalid PairReject
// through a relay address is the same pairing error as through a direct one.
func TestConnectRelayPairRejectMatchesDirect(t *testing.T) {
	t.Parallel()
	direct := connectWrongKeyAt(t, "127.0.0.1:17443")
	relay := connectWrongKeyAt(t, relayTestAddress)

	var directErr, relayErr *PairingError
	if !errors.As(direct, &directErr) {
		t.Fatalf("direct Connect error = %v (%T), want *PairingError", direct, direct)
	}
	if !errors.As(relay, &relayErr) {
		t.Fatalf("relay Connect error = %v (%T), want *PairingError", relay, relay)
	}
	if directErr.Reason != ReasonKeyInvalid || relayErr.Reason != ReasonKeyInvalid {
		t.Fatalf("reasons = %v and %v, want %v", directErr.Reason, relayErr.Reason, ReasonKeyInvalid)
	}
	if directErr.Detail != relayErr.Detail {
		t.Fatalf("details = %q and %q, want the same", directErr.Detail, relayErr.Detail)
	}
	if direct.Error() != relay.Error() {
		t.Fatalf("texts = %q and %q, want the same", direct.Error(), relay.Error())
	}
}

// hsProtocolVersion is deliberately independent of linkpb.ProtocolVersion:
// pairing treats the version as opaque.
const hsProtocolVersion uint32 = 2

// hsRawPairRequest encodes a PairRequest by field number, leaving a zero version
// off the wire.
func hsRawPairRequest(ni, tag []byte, version uint32) []byte {
	payload := protowire.AppendTag(nil, 1, protowire.BytesType)
	payload = protowire.AppendBytes(payload, ni)
	payload = protowire.AppendTag(payload, 3, protowire.BytesType)
	payload = protowire.AppendBytes(payload, tag)
	if version != 0 {
		payload = protowire.AppendTag(payload, 4, protowire.VarintType)
		payload = protowire.AppendVarint(payload, uint64(version))
	}
	return payload
}

func hsVarintField(payload []byte, num protowire.Number) (uint64, bool) {
	for len(payload) > 0 {
		n, typ, tagLen := protowire.ConsumeTag(payload)
		if tagLen < 0 {
			return 0, false
		}
		payload = payload[tagLen:]
		if n == num && typ == protowire.VarintType {
			value, valueLen := protowire.ConsumeVarint(payload)
			if valueLen < 0 {
				return 0, false
			}
			return value, true
		}
		valueLen := protowire.ConsumeFieldValue(n, typ, payload)
		if valueLen < 0 {
			return 0, false
		}
		payload = payload[valueLen:]
	}
	return 0, false
}

// TestInitiatorSendsProtocolVersion checks that the initiator puts the
// connection's protocol version in field 4 of PairRequest.
func TestInitiatorSendsProtocolVersion(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	tr := &hsTransport{}
	initP := hsNewPairing(t, initS, tr, clk)

	acceptorFP, acceptorPub := hsKey(t)
	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), acceptorFP, acceptorPub)
	tr.raw = aConn

	request := make(chan []byte, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), testWaitBound)
		defer cancel()
		kind, payload, err := bConn.Receive(ctx)
		if err != nil || kind != kindPairRequest {
			request <- nil
			return
		}
		request <- payload
		// Connect does not return until this connection closes.
		_ = bConn.Close()
	}()

	_, _, _ = initP.Connect(context.Background(), "127.0.0.1:17443", "STATIC-KEY")

	payload := <-request
	if payload == nil {
		t.Fatal("the acceptor did not receive a PairRequest")
	}
	version, ok := hsVarintField(payload, 4)
	if !ok {
		t.Fatal("PairRequest carries no protocol_version in field 4")
	}
	if uint32(version) != hsProtocolVersion {
		t.Fatalf("PairRequest protocol_version = %d, want the connection's %d", version, hsProtocolVersion)
	}
}

func hsVersionMismatch(
	t *testing.T, accP *Pairing, key string, initiatorFP Fingerprint,
	initiatorPub []byte, remote string, version uint32,
) (int32, error) {
	t.Helper()
	aConn, bConn := hsConnPairFor(initiatorFP, initiatorPub, accP.identity.fingerprint(), accP.identity.publicKey())
	bConn.remote = remote
	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(bConn) }()

	ni := makeSeq(11, nonceLength)
	hint := computeHint([]byte(key), ni, initiatorFP)
	if err := hsSendRaw(aConn, kindPairRequest, hsRawPairRequest(ni, hint, version)); err != nil {
		t.Fatalf("send PairRequest: %v", err)
	}
	kind, payload, err := receiveWithTimeout(aConn)
	if err != nil {
		t.Fatalf("receive the reply to PairRequest: %v", err)
	}
	if kind != kindPairReject {
		t.Fatalf("frame after a version mismatch = %d, want PairReject (a PairChallenge means the version was not compared)", kind)
	}
	var reject pairingpb.PairReject
	if err := proto.Unmarshal(payload, &reject); err != nil {
		t.Fatalf("decode PairReject: %v", err)
	}
	return int32(reject.GetReason()), awaitAccept(acceptErr)
}

// TestAcceptorRejectsProtocolVersionMismatch checks that a differing or unfilled
// protocol version is refused before any key lookup, audited as version
// incompatible and not counted as an attempt.
func TestAcceptorRejectsProtocolVersionMismatch(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version uint32
	}{
		{name: "older", version: hsProtocolVersion - 1},
		{name: "unfilled", version: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := newHSClock()
			accS := newHSSettings(t)
			accS.alias = "beta"
			accS.staticKey = ""
			accS.maxAttempts = 1
			accP := hsNewPairing(t, accS, &hsTransport{}, clk)

			key, _, _, err := accP.CreateOneTimeKey(0)
			if err != nil {
				t.Fatalf("CreateOneTimeKey: %v", err)
			}

			initiatorFP, initiatorPub := hsKey(t)
			const sameSource = "192.0.2.2:40002"
			const otherSource = "198.51.100.7:40003"
			const attempts = 3
			for i := 0; i < attempts; i++ {
				reason, acceptErr := hsVersionMismatch(t, accP, key, initiatorFP, initiatorPub, sameSource, tc.version)
				if reason != 5 {
					t.Fatalf("attempt %d: PairReject reason = %d, want 5 (version incompatible)", i, reason)
				}
				var pairErr *PairingError
				if !errors.As(acceptErr, &pairErr) {
					t.Fatalf("attempt %d: Accept error = %v (%T), want *PairingError", i, acceptErr, acceptErr)
				}
				if pairErr.Detail != "link protocol version incompatible with the other Broker; upgrade the older Broker" {
					t.Fatalf("attempt %d: rejection detail = %q", i, pairErr.Detail)
				}
			}
			if reason, _ := hsVersionMismatch(t, accP, key, initiatorFP, initiatorPub, otherSource, tc.version); reason != 5 {
				t.Fatalf("other source: PairReject reason = %d, want 5", reason)
			}

			wantSame := auditSourceMergeKey(sameSource)
			wantOther := auditSourceMergeKey(otherSource)
			if wantSame == "" || wantOther == "" || wantSame == wantOther {
				t.Fatalf("source merge keys are %q and %q, want distinct non-empty keys", wantSame, wantOther)
			}

			byKey := map[string]int{}
			var failed []config.Event
			for _, e := range accS.recorded() {
				if e.Event != config.EventPairingFailed {
					continue
				}
				failed = append(failed, e)
				byKey[e.MergeKey]++
				if e.Detail != "version incompatible" {
					t.Fatalf("audit detail = %q, want version incompatible", e.Detail)
				}
				if e.Peer == nil || e.Peer.Alias != "" {
					t.Fatalf("audit peer = %+v, want the fingerprint without an alias", e.Peer)
				}
			}
			if len(failed) != attempts+1 {
				t.Fatalf("pairing_failed audits = %d, want %d: %+v", len(failed), attempts+1, failed)
			}
			if got := byKey[wantSame]; got != attempts {
				t.Fatalf("audits under %q = %d, want %d merged-source events", wantSame, got, attempts)
			}
			if got := byKey[wantOther]; got != 1 {
				t.Fatalf("audits under %q = %d, want 1", wantOther, got)
			}
			if len(byKey) != 2 {
				t.Fatalf("distinct merge keys = %d, want 2: %v", len(byKey), byKey)
			}

			accP.keys.mu.Lock()
			total, bySource := accP.keys.attempts.total, len(accP.keys.attempts.bySource)
			accP.keys.mu.Unlock()
			if total != 0 || bySource != 0 {
				t.Fatalf("a version mismatch was counted as an attempt: total=%d sources=%d", total, bySource)
			}
		})
	}
}

// TestSameProtocolVersionPairs checks that equal versions still complete a
// handshake.
func TestSameProtocolVersionPairs(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	tr := &hsTransport{}
	initP := hsNewPairing(t, initS, tr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	peer, connectErr, acceptErr := pairWithHello(t, initP, accP, tr, "STATIC-KEY")
	if connectErr != nil {
		t.Fatalf("Connect: %v", connectErr)
	}
	if acceptErr != nil {
		t.Fatalf("Accept: %v", acceptErr)
	}
	if peer.Alias != "beta" {
		t.Fatalf("paired alias = %q, want beta", peer.Alias)
	}
}

// TestRejectReasonWireMappingRoundTrip checks that the wire reasons round-trip,
// that key expired keeps wire value 4, and that local-only reasons never map
// onto the wire.
func TestRejectReasonWireMappingRoundTrip(t *testing.T) {
	t.Parallel()

	wireReasons := []RejectReason{
		ReasonKeyInvalid,
		ReasonVerificationFailed,
		ReasonTryLater,
		ReasonKeyExpired,
	}
	for _, local := range wireReasons {
		pb, ok := rejectReasonToPB(local)
		if !ok {
			t.Fatalf("rejectReasonToPB(%v) = _, false; want true", local)
		}
		back, ok := rejectReasonFromPB(pb)
		if !ok {
			t.Fatalf("rejectReasonFromPB(%v) = _, false; want true", pb)
		}
		if back != local {
			t.Fatalf("round trip of %v = %v, want %v", local, back, local)
		}
	}

	pb, ok := rejectReasonToPB(ReasonKeyExpired)
	if !ok {
		t.Fatalf("rejectReasonToPB(ReasonKeyExpired) = _, false; want true")
	}
	if got := pb.Number(); got != 4 {
		t.Fatalf("KEY_EXPIRED wire number = %d, want 4", got)
	}

	for _, local := range []RejectReason{ReasonTimeout, ReasonNotConnected} {
		if _, ok := rejectReasonToPB(local); ok {
			t.Fatalf("rejectReasonToPB(%v) = _, true; want false", local)
		}
	}
}

// TestRejectErrorKeyExpired checks that a KEY_EXPIRED reply reports an expired
// key, not a protocol error.
func TestRejectErrorKeyExpired(t *testing.T) {
	t.Parallel()

	payload, err := proto.Marshal(&pairingpb.PairReject{
		Reason: pairingpb.PairingRejectReason_PAIRING_REJECT_REASON_KEY_EXPIRED,
	})
	if err != nil {
		t.Fatalf("marshal PairReject: %v", err)
	}

	err = rejectError(payload)
	var pairingErr *PairingError
	if !errors.As(err, &pairingErr) {
		t.Fatalf("rejectError = %v (%T), want *PairingError", err, err)
	}
	if pairingErr.Reason != ReasonKeyExpired {
		t.Fatalf("Reason = %v, want %v", pairingErr.Reason, ReasonKeyExpired)
	}
	if !strings.HasPrefix(pairingErr.Detail, "key expired") {
		t.Fatalf("Detail = %q, want a %q prefix", pairingErr.Detail, "key expired")
	}
	if !strings.HasPrefix(err.Error(), "Not connected: key expired") {
		t.Fatalf("Error() = %q, want a %q prefix", err.Error(), "Not connected: key expired")
	}
	if !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("errors.Is(err, ErrPairingRejected) = false, want true")
	}
	if errors.Is(err, ErrProtocol) {
		t.Fatalf("errors.Is(err, ErrProtocol) = true, want false")
	}
}

// TestRejectErrorUnknownReasonStillProtocolError checks that an unassigned reason value is treated as a protocol error.
func TestRejectErrorUnknownReasonStillProtocolError(t *testing.T) {
	t.Parallel()

	payload, err := proto.Marshal(&pairingpb.PairReject{
		Reason: pairingpb.PairingRejectReason(99),
	})
	if err != nil {
		t.Fatalf("marshal PairReject: %v", err)
	}

	err = rejectError(payload)
	if !errors.Is(err, ErrProtocol) {
		t.Fatalf("rejectError = %v, want a protocol error", err)
	}
}

// TestRejectErrorVersionIncompatible checks that wire reason 5 becomes the
// version-incompatible reason with the upgrade detail the user sees.
func TestRejectErrorVersionIncompatible(t *testing.T) {
	t.Parallel()

	payload, err := proto.Marshal(&pairingpb.PairReject{
		Reason: pairingpb.PairingRejectReason_PAIRING_REJECT_REASON_VERSION_INCOMPATIBLE,
	})
	if err != nil {
		t.Fatalf("marshal PairReject: %v", err)
	}

	err = rejectError(payload)
	var pairErr *PairingError
	if !errors.As(err, &pairErr) {
		t.Fatalf("rejectError = %v (%T), want *PairingError", err, err)
	}
	if pairErr.Reason != ReasonVersionIncompatible {
		t.Fatalf("reason = %v, want version incompatible", pairErr.Reason)
	}
	const want = "link protocol version incompatible with the other Broker; upgrade the older Broker"
	if pairErr.Detail != want {
		t.Fatalf("detail = %q, want %q", pairErr.Detail, want)
	}
}

// TestRejectAcceptorAuditsKeyExpired checks that the acceptor sends KEY_EXPIRED
// on the wire, records the "key expired" audit reason and returns a matching
// PairingError.
func TestRejectAcceptorAuditsKeyExpired(t *testing.T) {
	t.Parallel()

	clk := newHSClock()
	s := newHSSettings(t)
	p := hsNewPairing(t, s, &hsTransport{}, clk)

	fp, pub := hsKey(t)
	aConn, bConn := hsConnPairFor(fp, pub, p.identity.fingerprint(), p.identity.publicKey())

	rejectErr := make(chan error, 1)
	go func() {
		rejectErr <- p.rejectAcceptor(bConn, context.Background(), fp, ReasonKeyExpired, clk.Now())
	}()

	kind, payload, err := receiveWithTimeout(aConn)
	if err != nil {
		t.Fatalf("receive reject: %v", err)
	}
	if kind != kindPairReject {
		t.Fatalf("frame kind = %d, want PairReject", kind)
	}
	var reject pairingpb.PairReject
	if err := proto.Unmarshal(payload, &reject); err != nil {
		t.Fatalf("decode reject: %v", err)
	}
	if got := reject.GetReason(); got != pairingpb.PairingRejectReason_PAIRING_REJECT_REASON_KEY_EXPIRED {
		t.Fatalf("wire reason = %v, want KEY_EXPIRED", got)
	}

	err = awaitAccept(rejectErr)
	var pairingErr *PairingError
	if !errors.As(err, &pairingErr) {
		t.Fatalf("rejectAcceptor = %v (%T), want *PairingError", err, err)
	}
	if pairingErr.Reason != ReasonKeyExpired {
		t.Fatalf("Reason = %v, want %v", pairingErr.Reason, ReasonKeyExpired)
	}

	events := s.recorded()
	if len(events) != 1 {
		t.Fatalf("audit events = %d, want 1", len(events))
	}
	if events[0].Event != config.EventPairingFailed {
		t.Fatalf("audit event = %q, want %q", events[0].Event, config.EventPairingFailed)
	}
	if events[0].Detail != "key expired" {
		t.Fatalf("audit Detail = %q, want %q", events[0].Detail, "key expired")
	}
	if events[0].MergeKey != "" {
		t.Fatalf("audit MergeKey = %q, want empty", events[0].MergeKey)
	}
	if events[0].Peer == nil || events[0].Peer.Alias != "" {
		t.Fatalf("audit peer = %+v, want the fingerprint without the unverified alias", events[0].Peer)
	}
}

// bufferedLinger stands in for the one second link keeps a rejected connection
// open so the frame leaves the write buffer.
const bufferedLinger = time.Second

// bufferedPairConn models a transport whose Send only buffers and whose Close
// drops the buffer; the eager dialing side writes straight through so the
// handshake can start.
type bufferedPairConn struct {
	peer    *bufferedPairConn
	eager   bool
	fp      Fingerprint
	pub     []byte
	remote  string
	version uint32

	mu     sync.Mutex
	queue  []hsFrame // frames this side may read
	buf    []hsFrame // frames Send accepted but has not written out
	closed bool
	wake   chan struct{}
	read   chan struct{} // signals that a queued frame was consumed
}

func newBufferedPair(dialFP Fingerprint, dialPub []byte, accFP Fingerprint, accPub []byte) (*bufferedPairConn, *bufferedPairConn) {
	dialer := &bufferedPairConn{
		fp:      accFP,
		pub:     append([]byte(nil), accPub...),
		remote:  "192.0.2.2:40002",
		version: hsProtocolVersion,
		eager:   true,
		wake:    make(chan struct{}, 1),
		read:    make(chan struct{}, 1),
	}
	acceptor := &bufferedPairConn{
		fp:      dialFP,
		pub:     append([]byte(nil), dialPub...),
		remote:  "192.0.2.1:40001",
		version: hsProtocolVersion,
		wake:    make(chan struct{}, 1),
		read:    make(chan struct{}, 1),
	}
	dialer.peer = acceptor
	acceptor.peer = dialer
	return dialer, acceptor
}

func (c *bufferedPairConn) notify() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *bufferedPairConn) PeerFingerprint() Fingerprint { return c.fp }

func (c *bufferedPairConn) PeerPublicKey() []byte { return append([]byte(nil), c.pub...) }

func (c *bufferedPairConn) RemoteAddr() string { return c.remote }

func (c *bufferedPairConn) ProtocolVersion() uint32 { return c.version }

func (c *bufferedPairConn) Send(ctx context.Context, kind uint32, payload []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	frame := hsFrame{kind: kind, payload: append([]byte(nil), payload...)}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return io.ErrClosedPipe
	}
	if c.eager {
		peer := c.peer
		c.mu.Unlock()
		if peer == nil || !peer.deliver(frame) {
			return io.ErrClosedPipe
		}
		return nil
	}
	c.buf = append(c.buf, frame)
	c.mu.Unlock()
	return nil
}

func (c *bufferedPairConn) SendAndLinger(ctx context.Context, kind uint32, payload []byte) error {
	if err := c.Send(ctx, kind, payload); err != nil {
		return err
	}
	c.mu.Lock()
	frames := c.buf
	c.buf = nil
	peer := c.peer
	c.mu.Unlock()
	if peer == nil || !peer.deliver(frames...) {
		return c.Close()
	}
	timer := time.NewTimer(bufferedLinger)
	defer timer.Stop()
	select {
	case <-peer.read:
	case <-timer.C:
	case <-ctx.Done():
	}
	return c.Close()
}

func (c *bufferedPairConn) deliver(frames ...hsFrame) bool {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return false
	}
	c.queue = append(c.queue, frames...)
	c.mu.Unlock()
	c.notify()
	return true
}

func (c *bufferedPairConn) Receive(ctx context.Context) (uint32, []byte, error) {
	for {
		c.mu.Lock()
		if len(c.queue) > 0 {
			frame := c.queue[0]
			c.queue = c.queue[1:]
			c.mu.Unlock()
			select {
			case c.read <- struct{}{}:
			default:
			}
			return frame.kind, frame.payload, nil
		}
		closed := c.closed
		c.mu.Unlock()
		if closed {
			return 0, nil, io.EOF
		}
		select {
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		case <-c.wake:
		}
	}
}

func (c *bufferedPairConn) Unread(kind uint32, payload []byte) {
	c.mu.Lock()
	c.queue = append([]hsFrame{{kind: kind, payload: append([]byte(nil), payload...)}}, c.queue...)
	c.mu.Unlock()
	c.notify()
}

func (c *bufferedPairConn) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.buf = nil
	peer := c.peer
	c.mu.Unlock()
	c.notify()
	if peer != nil {
		peer.mu.Lock()
		peer.closed = true
		peer.buf = nil
		peer.mu.Unlock()
		peer.notify()
	}
	return nil
}

// noLingerConn hides SendAndLinger so the rejection takes the Send-then-Close
// fallback.
type noLingerConn struct{ PairConn }

func runBufferedReject(t *testing.T, accP, initP *Pairing, key string, linger bool) (connectErr, acceptErr error) {
	t.Helper()
	dialConn, accConn := newBufferedPair(
		initP.identity.fingerprint(), initP.identity.publicKey(),
		accP.identity.fingerprint(), accP.identity.publicKey(),
	)
	tr, ok := initP.transport.(*hsTransport)
	if !ok {
		t.Fatalf("dialer transport is %T, want *hsTransport", initP.transport)
	}
	tr.raw = dialConn
	var accepted PairConn = accConn
	if !linger {
		accepted = &noLingerConn{PairConn: accConn}
	}
	acceptErrCh := make(chan error, 1)
	go func() { acceptErrCh <- accP.Accept(accepted) }()

	ctx, cancel := context.WithTimeout(context.Background(), testWaitBound)
	defer cancel()
	_, _, connectErr = initP.Connect(ctx, "127.0.0.1:17443", key)
	acceptErr = awaitAccept(acceptErrCh)
	return connectErr, acceptErr
}

func newRejectPairing(t *testing.T, alias string, clk *hsClock) *Pairing {
	t.Helper()
	s := newHSSettings(t)
	s.alias = alias
	return hsNewPairing(t, s, &hsTransport{}, clk)
}

func assertPairingError(t *testing.T, err error, reason RejectReason, detail string) {
	t.Helper()
	if !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("error = %v, want it to wrap ErrPairingRejected", err)
	}
	var pairingErr *PairingError
	if !errors.As(err, &pairingErr) {
		t.Fatalf("error = %v (%T), want *PairingError", err, err)
	}
	if pairingErr.Reason != reason {
		t.Fatalf("reason = %v, want %v (error: %v)", pairingErr.Reason, reason, err)
	}
	if pairingErr.Detail != detail {
		t.Fatalf("detail = %q, want %q", pairingErr.Detail, detail)
	}
}

// TestRejectAcceptorLingerCarriesTheReason checks that a lingering acceptor delivers the reject reason to the dialer.
func TestRejectAcceptorLingerCarriesTheReason(t *testing.T) {
	t.Run("wrong key", func(t *testing.T) {
		clk := newHSClock()
		accP := newRejectPairing(t, "acceptor", clk)
		initP := newRejectPairing(t, "dialer", clk)

		connectErr, acceptErr := runBufferedReject(t, accP, initP, "WRNG-WRNG-WRNG-WRNG", true)
		assertPairingError(t, connectErr, ReasonKeyInvalid, "pairing key is invalid")
		assertPairingError(t, acceptErr, ReasonKeyInvalid, "pairing key is invalid")
	})

	t.Run("expired key", func(t *testing.T) {
		clk := newHSClock()
		accP := newRejectPairing(t, "acceptor", clk)
		key, _, _, err := accP.CreateOneTimeKey(0)
		if err != nil {
			t.Fatalf("CreateOneTimeKey: %v", err)
		}
		clk.Advance(DefaultOneTimeKeyLifetime + time.Minute)
		initP := newRejectPairing(t, "dialer", clk)

		connectErr, acceptErr := runBufferedReject(t, accP, initP, key, true)
		want := rejectDetail(ReasonKeyExpired)
		assertPairingError(t, connectErr, ReasonKeyExpired, want)
		assertPairingError(t, acceptErr, ReasonKeyExpired, want)
	})
}

// TestBufferedTransportWithoutLingerLosesTheReason checks that a transport
// without linger drops the buffered PairReject, leaving the dialer a bare close.
func TestBufferedTransportWithoutLingerLosesTheReason(t *testing.T) {
	clk := newHSClock()
	accP := newRejectPairing(t, "acceptor", clk)
	initP := newRejectPairing(t, "dialer", clk)

	connectErr, acceptErr := runBufferedReject(t, accP, initP, "WRNG-WRNG-WRNG-WRNG", false)
	assertPairingError(t, acceptErr, ReasonKeyInvalid, "pairing key is invalid")
	assertPairingError(t, connectErr, ReasonNotConnected, "connection closed during pairing")
}

func acceptManual(t *testing.T, p *Pairing, alias, key string) {
	t.Helper()
	fp, pub := hsKey(t)
	aConn, bConn := hsConnPairFor(fp, pub, p.identity.fingerprint(), p.identity.publicKey())
	if err := hsCompleteAsInitiator(t, p, aConn, bConn, fp, alias, key); err != nil {
		t.Fatalf("manual handshake: %v", err)
	}
}

type addrRecordingTransport struct {
	*hsTransport
	mu      sync.Mutex
	address string
}

func (t *addrRecordingTransport) PairDial(ctx context.Context, address string, expect []Fingerprint, run func(PairConn) error) error {
	t.mu.Lock()
	t.address = address
	t.mu.Unlock()
	return t.hsTransport.PairDial(ctx, address, expect, run)
}

func (t *addrRecordingTransport) dialedAddress() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.address
}

type dropFrameConn struct {
	PairConn
	kind uint32
}

func (c *dropFrameConn) Receive(ctx context.Context) (uint32, []byte, error) {
	kind, payload, err := c.PairConn.Receive(ctx)
	if err != nil {
		return 0, nil, err
	}
	if kind == c.kind {
		return 0, nil, io.EOF
	}
	return kind, payload, nil
}

func setHSAlias(s *hsSettings, alias string) {
	s.mu.Lock()
	s.alias = alias
	s.mu.Unlock()
}

// TestREQBrokerPairing002_SelfAliasFromSettingsInHandshake checks that each
// handshake reports the current configured alias, not a cached one.
func TestREQBrokerPairing002_SelfAliasFromSettingsInHandshake(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	peer, connectErr, acceptErr := pairWithHello(t, initP, accP, initTr, "STATIC-KEY")
	if connectErr != nil || acceptErr != nil {
		t.Fatalf("first pairing: Connect=%v Accept=%v", connectErr, acceptErr)
	}
	if peer.Alias != "beta" {
		t.Fatalf("peer alias = %q, want the acceptor's configured alias beta", peer.Alias)
	}

	setHSAlias(accS, "gamma")
	peer, connectErr, acceptErr = pairWithHello(t, initP, accP, initTr, "STATIC-KEY")
	if connectErr != nil || acceptErr != nil {
		t.Fatalf("second pairing: Connect=%v Accept=%v", connectErr, acceptErr)
	}
	if peer.Alias != "gamma" {
		t.Fatalf("peer alias after the change = %q, want gamma from settings", peer.Alias)
	}
	if got, ok := initP.Alias(accP.Fingerprint()); !ok || got != "gamma" {
		t.Fatalf("alias after re-pairing = %q, %v, want gamma, true", got, ok)
	}
}

// TestREQBrokerPairing010_ConnectReturnsPeerAliasAndFingerprint checks the peer
// fields Connect returns for a plain host:port address.
func TestREQBrokerPairing010_ConnectReturnsPeerAliasAndFingerprint(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	peer, shown, connectErr, acceptErr := hsPair(t, initP, accP, initTr, "STATIC-KEY", func(ctx context.Context, raw PairConn) error {
		return hsSendHello(raw)
	})
	if connectErr != nil {
		t.Fatalf("Connect: %v", connectErr)
	}
	if acceptErr != nil {
		t.Fatalf("Accept: %v", acceptErr)
	}
	if shown != "" {
		t.Fatalf("shown = %q, want empty for a plain host:port address", shown)
	}
	if peer.Alias != "beta" {
		t.Fatalf("peer alias = %q, want the acceptor's self-reported alias beta", peer.Alias)
	}
	if peer.Fingerprint != accP.identity.fingerprint() {
		t.Fatalf("peer fingerprint = %s, want the acceptor fingerprint", peer.Fingerprint)
	}
	if !bytes.Equal(peer.PublicKey, accP.identity.publicKey()) {
		t.Fatalf("peer public key = %x, want the acceptor public key", peer.PublicKey)
	}
	if peer.Role != RoleDialer {
		t.Fatalf("peer role = %v, want dialer", peer.Role)
	}
	if !peer.PairedAt.Equal(clk.Now()) {
		t.Fatalf("peer PairedAt = %v, want %v", peer.PairedAt, clk.Now())
	}
}

// TestREQBrokerPairing010_ShownAddressFormDialsInnerAddress checks that the
// shown-address form dials only the address inside the parentheses.
func TestREQBrokerPairing010_ShownAddressFormDialsInnerAddress(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	initP := hsNewPairing(t, initS, &hsTransport{}, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	tr := &addrRecordingTransport{hsTransport: &hsTransport{
		raw:      aConn,
		afterRun: func(ctx context.Context, raw PairConn) error { return hsSendHello(raw) },
	}}
	initP.transport = tr

	recB := &hsRecordingConn{PairConn: bConn}
	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(recB) }()

	_, shown, err := initP.Connect(context.Background(), "shownName(127.0.0.1:17443)", "STATIC-KEY")
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := awaitAccept(acceptErr); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if got := tr.dialedAddress(); got != "127.0.0.1:17443" {
		t.Fatalf("PairDial address = %q, want the inner address only", got)
	}
	if shown != "shownName" {
		t.Fatalf("shownHost = %q, want shownName", shown)
	}
}

// TestREQBrokerPairing010_InvalidAddressRejected checks that malformed
// addresses are rejected before any dial.
func TestREQBrokerPairing010_InvalidAddressRejected(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	tr := &hsTransport{}
	p := hsNewPairing(t, s, tr, clk)

	for _, address := range []string{
		"",
		"no-port",
		"host:",
		":17443",
		"host:0",
		"host:70000",
		"host(abc",
	} {
		if _, _, err := p.Connect(context.Background(), address, "K"); !errors.Is(err, ErrInvalidAddress) {
			t.Errorf("Connect(%q) error = %v, want ErrInvalidAddress", address, err)
		}
	}
	if tr.dials != 0 {
		t.Fatalf("PairDial was called %d times for invalid addresses", tr.dials)
	}
}

// TestREQBrokerPairing011_WrongKeyLeavesBothTablesEmpty checks that a wrong key
// rejects the handshake and leaves both peer tables empty.
func TestREQBrokerPairing011_WrongKeyLeavesBothTablesEmpty(t *testing.T) {
	clk := newHSClock()
	initP, tr := newInitiatorPairing(t, clk)
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "RIGHT-KEY"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	_, _, connectErr, acceptErr := hsPair(t, initP, accP, tr, "WRONG-KEY", nil)
	assertRejectedReason(t, connectErr, ReasonKeyInvalid)
	if acceptErr == nil {
		t.Fatal("Accept reported success for a wrong key")
	}
	if len(initP.Peers()) != 0 {
		t.Fatalf("initiator table = %+v, want empty", initP.Peers())
	}
	if len(accP.Peers()) != 0 {
		t.Fatalf("acceptor table = %+v, want empty", accP.Peers())
	}
}

// TestREQBrokerPairing011_ExpiredAndUsedKeysRejected checks that an expired or
// already used one-time key is rejected and changes no peer table.
func TestREQBrokerPairing011_ExpiredAndUsedKeysRejected(t *testing.T) {
	t.Run("expired", func(t *testing.T) {
		clk := newHSClock()
		initP, tr := newInitiatorPairing(t, clk)
		accS := newHSSettings(t)
		accS.alias = "beta"
		accP := hsNewPairing(t, accS, &hsTransport{}, clk)

		key, _, _, err := accP.CreateOneTimeKey(0)
		if err != nil {
			t.Fatalf("CreateOneTimeKey: %v", err)
		}
		clk.Advance(11 * time.Minute)

		_, _, connectErr, acceptErr := hsPair(t, initP, accP, tr, key, nil)
		assertRejectedReason(t, connectErr, ReasonKeyExpired)
		if acceptErr == nil {
			t.Fatal("Accept succeeded with an expired key")
		}
		if len(initP.Peers()) != 0 || len(accP.Peers()) != 0 {
			t.Fatal("an expired key changed a peer table")
		}
	})

	t.Run("used", func(t *testing.T) {
		clk := newHSClock()
		accS := newHSSettings(t)
		accS.alias = "beta"
		accP := hsNewPairing(t, accS, &hsTransport{}, clk)

		key, _, _, err := accP.CreateOneTimeKey(0)
		if err != nil {
			t.Fatalf("CreateOneTimeKey: %v", err)
		}
		first, firstTr := newInitiatorPairing(t, clk)
		if _, connectErr, acceptErr := pairWithHello(t, first, accP, firstTr, key); connectErr != nil || acceptErr != nil {
			t.Fatalf("first use: Connect=%v Accept=%v", connectErr, acceptErr)
		}

		second, secondTr := newInitiatorPairing(t, clk)
		// Send the link Hello so a wrongly accepted reuse fails an assertion
		// instead of blocking Accept until the test timeout.
		_, _, connectErr, acceptErr := hsPair(t, second, accP, secondTr, key, func(ctx context.Context, raw PairConn) error {
			return hsSendHello(raw)
		})
		assertRejectedReason(t, connectErr, ReasonKeyInvalid)
		if acceptErr == nil {
			t.Fatal("Accept succeeded for a second use of a one-time key")
		}
		if accP.IsPeer(second.identity.fingerprint()) {
			t.Fatal("the second use of a one-time key was committed")
		}
	})
}

// TestREQBrokerPairing012_MismatchedFingerprintViewsFailLookup checks that a
// different initiator fingerprint matches no key and commits nothing.
func TestREQBrokerPairing012_MismatchedFingerprintViewsFailLookup(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	otherFP, otherPub := hsKey(t)
	bConn.fp = otherFP
	bConn.pub = otherPub
	initTr.raw = aConn
	initTr.afterRun = func(ctx context.Context, raw PairConn) error { return hsSendHello(raw) }

	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(bConn) }()
	_, _, connectErr := initP.Connect(context.Background(), "127.0.0.1:17443", "STATIC-KEY")
	assertRejectedReason(t, connectErr, ReasonKeyInvalid)
	if err := awaitAccept(acceptErr); err == nil {
		t.Fatal("Accept succeeded despite different fingerprint views")
	}
	if len(initP.Peers()) != 0 || len(accP.Peers()) != 0 {
		t.Fatalf("peer tables changed after a mismatched fingerprint view: initiator=%+v acceptor=%+v", initP.Peers(), accP.Peers())
	}
}

// TestREQBrokerPairing014_OnlyConnectCallsPairDial checks that only Connect
// dials: creating a key and accepting do not.
func TestREQBrokerPairing014_OnlyConnectCallsPairDial(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	s.alias = "beta"
	s.staticKey = "STATIC-KEY"
	tr := &hsTransport{}
	p := hsNewPairing(t, s, tr, clk)

	if _, _, _, err := p.CreateOneTimeKey(0); err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	if tr.dials != 0 {
		t.Fatalf("CreateOneTimeKey dialed %d times", tr.dials)
	}

	acceptManual(t, p, "caller", "STATIC-KEY")
	if tr.dials != 0 {
		t.Fatalf("Accept dialed %d times", tr.dials)
	}

	accS := newHSSettings(t)
	accS.alias = "gamma"
	accS.staticKey = "STATIC-KEY"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)
	aConn, bConn := hsConnPairFor(p.identity.fingerprint(), p.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	tr.raw = aConn
	tr.afterRun = func(ctx context.Context, raw PairConn) error { return hsSendHello(raw) }
	recB := &hsRecordingConn{PairConn: bConn}
	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(recB) }()
	if _, _, err := p.Connect(context.Background(), "127.0.0.1:17443", "STATIC-KEY"); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := awaitAccept(acceptErr); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if tr.dials != 1 {
		t.Fatalf("PairDial calls = %d after Connect, want 1", tr.dials)
	}
}

// TestREQBrokerPairing027_AcceptorNeverCallsPairDial checks that the acceptor
// never dials and commits each accepted peer.
func TestREQBrokerPairing027_AcceptorNeverCallsPairDial(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	s.alias = "beta"
	s.staticKey = "STATIC-KEY"
	tr := &hsTransport{}
	p := hsNewPairing(t, s, tr, clk)

	acceptManual(t, p, "caller-one", "STATIC-KEY")
	acceptManual(t, p, "caller-two", "STATIC-KEY")

	if tr.dials != 0 {
		t.Fatalf("the acceptor called PairDial %d times", tr.dials)
	}
	if got := len(p.Peers()); got != 2 {
		t.Fatalf("acceptor peers = %d, want 2", got)
	}
}

// TestAcceptDiscardsPendingWhenConnectionCloses checks that a connection closed
// before Hello leaves no peer, no reservation and no Drop.
func TestAcceptDiscardsPendingWhenConnectionCloses(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accTr := &hsTransport{}
	accP := hsNewPairing(t, accS, accTr, clk)

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	initTr.raw = aConn
	initTr.afterRun = func(ctx context.Context, raw PairConn) error {
		return raw.Close()
	}

	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(bConn) }()
	if _, _, err := initP.Connect(context.Background(), "127.0.0.1:17443", "STATIC-KEY"); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := awaitAccept(acceptErr); err == nil {
		t.Fatal("Accept succeeded although the connection closed before the Hello")
	}
	if got := len(accP.Peers()); got != 0 {
		t.Fatalf("acceptor committed a pending entry: %+v", accP.Peers())
	}
	if len(accTr.drops) != 0 {
		t.Fatalf("the acceptor dropped %v, want no Drop on a discarded pending entry", accTr.drops)
	}
}

// TestPairDoneLostLeavesBothUnpaired checks that losing PairDone leaves both
// sides unpaired and consumes the one-time key.
func TestPairDoneLostLeavesBothUnpaired(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	key, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}

	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	initTr.raw = aConn
	initTr.runConn = &dropFrameConn{PairConn: aConn, kind: kindPairDone}

	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(bConn) }()
	if _, _, connectErr := initP.Connect(context.Background(), "127.0.0.1:17443", key); connectErr == nil {
		t.Fatal("Connect succeeded although PairDone was lost")
	}
	if err := awaitAccept(acceptErr); err == nil {
		t.Fatal("Accept succeeded although PairDone was lost")
	}
	if len(initP.Peers()) != 0 || len(accP.Peers()) != 0 {
		t.Fatalf("peer tables changed after losing PairDone: initiator=%+v acceptor=%+v", initP.Peers(), accP.Peers())
	}
	if got := len(accP.keys.keys); got != 0 {
		t.Fatalf("the one-time key was not consumed: %d entries", got)
	}

	retry, retryTr := newInitiatorPairing(t, clk)
	_, _, retryErr, _ := hsPair(t, retry, accP, retryTr, key, nil)
	assertRejectedReason(t, retryErr, ReasonKeyInvalid)
}

// TestConcurrentHandshakesSameKeyOnlyOneSucceeds checks that two handshakes
// holding one key let only the first commit.
func TestConcurrentHandshakesSameKeyOnlyOneSucceeds(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	key, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}

	type attempt struct {
		fp        Fingerprint
		conn      *hsConn
		acceptErr chan error
		ni, nr    []byte
	}
	start := func(seed int) *attempt {
		fp, pub := hsKey(t)
		aConn, bConn := hsConnPairFor(fp, pub, accP.identity.fingerprint(), accP.identity.publicKey())
		acceptErr := make(chan error, 1)
		go func() { acceptErr <- accP.Accept(bConn) }()
		ni := makeSeq(seed, nonceLength)
		nr := hsManualChallenge(t, aConn, fp, ni, key)
		return &attempt{fp: fp, conn: aConn, acceptErr: acceptErr, ni: ni, nr: nr}
	}

	// Drive both requests to PairChallenge before either confirm, so both
	// lookups pick the same one-time key without relying on goroutine timing.
	first := start(0)
	second := start(64)

	kind, _ := hsManualConfirm(t, first.conn, key, first.ni, first.nr, first.fp, accP.identity.fingerprint(), "dup")
	if kind != kindPairDone {
		t.Fatalf("first reply = %d, want PairDone", kind)
	}
	if err := first.conn.Send(context.Background(), kindHello, nil); err != nil {
		t.Fatalf("first Hello: %v", err)
	}
	if err := awaitAccept(first.acceptErr); err != nil {
		t.Fatalf("first handshake: %v", err)
	}

	kind, payload := hsManualConfirm(t, second.conn, key, second.ni, second.nr, second.fp, accP.identity.fingerprint(), "dup")
	if kind != kindPairReject {
		t.Fatalf("second reply = %d, want PairReject", kind)
	}
	if err := rejectError(payload); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("second reject = %v, want a rejection", err)
	}
	if err := awaitAccept(second.acceptErr); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("second Accept = %v, want a rejection", err)
	}

	if got := len(accP.Peers()); got != 1 {
		t.Fatalf("acceptor peers = %d, want 1", got)
	}
	if got := len(accP.keys.keys); got != 0 {
		t.Fatalf("%d one-time keys survived", got)
	}
}

// TestSameFingerprintHandshakesCommitIndependently checks that abandoning one
// handshake does not keep another handshake for the same fingerprint from
// committing.
func TestSameFingerprintHandshakesCommitIndependently(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	initiatorFP, initiatorPub := hsKey(t)
	const key = "STATIC-KEY"

	type attempt struct {
		conn      *hsConn
		acceptErr chan error
		ni, nr    []byte
	}
	start := func(seed int) *attempt {
		aConn, bConn := hsConnPairFor(initiatorFP, initiatorPub, accP.identity.fingerprint(), accP.identity.publicKey())
		acceptErr := make(chan error, 1)
		go func() { acceptErr <- accP.Accept(bConn) }()
		ni := makeSeq(seed, nonceLength)
		nr := hsManualChallenge(t, aConn, initiatorFP, ni, key)
		return &attempt{conn: aConn, acceptErr: acceptErr, ni: ni, nr: nr}
	}
	first := start(0)
	second := start(64)

	for _, hs := range []*attempt{first, second} {
		kind, _ := hsManualConfirm(t, hs.conn, key, hs.ni, hs.nr, initiatorFP, accP.identity.fingerprint(), "dup")
		if kind != kindPairDone {
			t.Fatalf("reply = %d, want PairDone", kind)
		}
	}

	_ = first.conn.Close()
	if err := awaitAccept(first.acceptErr); err == nil {
		t.Fatal("the abandoned handshake succeeded")
	}

	if err := second.conn.Send(context.Background(), kindHello, nil); err != nil {
		t.Fatalf("second Hello: %v", err)
	}
	if err := awaitAccept(second.acceptErr); err != nil {
		t.Fatalf("second handshake after the first released: %v", err)
	}
	if !accP.IsPeer(initiatorFP) {
		t.Fatal("the second handshake did not commit")
	}
}

// TestInitiatorCommitsResponderAliasAfterObservedRename checks that a commit
// still adopts the responder's reported alias when an observation changed the
// entry's alias during the handshake.
func TestInitiatorCommitsResponderAliasAfterObservedRename(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accS := newHSSettings(t)
	accS.alias = "beta"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	accFP := accP.identity.fingerprint()
	accPub := accP.identity.publicKey()
	if _, err := initP.peers.put(peerEntry{
		rel: peerRelationship{
			fingerprint: accFP,
			publicKey:   accPub,
			role:        RoleDialer,
			pairedAt:    clk.Now(),
		},
		obs: peerObservation{alias: "old"},
	}); err != nil {
		t.Fatalf("seed peer: %v", err)
	}

	const key = "STATIC-KEY"
	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accFP, accPub)
	initTr.raw = aConn
	initTr.afterRun = nil

	responder := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), testWaitBound)
		defer cancel()

		kind, payload, err := bConn.Receive(ctx)
		if err != nil || kind != kindPairRequest {
			responder <- fmt.Errorf("receive PairRequest: kind=%d err=%v", kind, err)
			return
		}
		var request pairingpb.PairRequest
		if err := proto.Unmarshal(payload, &request); err != nil {
			responder <- err
			return
		}
		nr := makeSeq(96, nonceLength)
		challenge := &pairingpb.PairChallenge{
			ResponderNonce: nr,
			ResponderAlias: "beta",
			Proof:          responderProof([]byte(key), request.GetInitiatorNonce(), nr, accFP, initP.identity.fingerprint()),
		}
		payload, err = proto.Marshal(challenge)
		if err != nil {
			responder <- err
			return
		}
		if err := bConn.Send(ctx, kindPairChallenge, payload); err != nil {
			responder <- err
			return
		}
		if kind, _, err = bConn.Receive(ctx); err != nil || kind != kindPairConfirm {
			responder <- fmt.Errorf("receive PairConfirm: kind=%d err=%v", kind, err)
			return
		}

		initP.ObserveAlias(accFP, "alpha")

		payload, err = proto.Marshal(&pairingpb.PairDone{})
		if err != nil {
			responder <- err
			return
		}
		responder <- bConn.Send(ctx, kindPairDone, payload)
	}()

	peer, _, err := initP.Connect(context.Background(), "127.0.0.1:17443", key)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := <-responder; err != nil {
		t.Fatalf("responder: %v", err)
	}

	if got, ok := initP.Alias(accFP); !ok || got != "beta" {
		t.Fatalf("alias after the commit = %q, %v, want beta, true", got, ok)
	}
	if peer.Alias != "beta" {
		t.Fatalf("peer self-reported alias = %q, want beta", peer.Alias)
	}
}

// TestRejectAuditUsesVerificationTime checks that an acceptor rejection audit
// carries the time of the failed verification, not the time the PairRequest was
// read.
func TestRejectAuditUsesVerificationTime(t *testing.T) {
	// The advance stays under the 10-second handshake timeout, so the acceptor
	// still reaches the rejection and can send its PairReject frame.
	const advance = 2 * time.Second

	run := func(t *testing.T, badProof, removeKey bool, wantReason RejectReason) {
		clk := newHSClock()
		accS := newHSSettings(t)
		accS.alias = "beta"
		accP := hsNewPairing(t, accS, &hsTransport{}, clk)

		pairingKey, _, _, err := accP.CreateOneTimeKey(0)
		if err != nil {
			t.Fatalf("CreateOneTimeKey: %v", err)
		}

		initiatorFP, initiatorPub := hsKey(t)
		aConn, bConn := hsConnPairFor(initiatorFP, initiatorPub, accP.identity.fingerprint(), accP.identity.publicKey())
		acceptErr := make(chan error, 1)
		go func() { acceptErr <- accP.Accept(bConn) }()

		ni := makeSeq(0, nonceLength)
		nr := hsManualChallenge(t, aConn, initiatorFP, ni, pairingKey)
		requestedAt := clk.Now()
		if removeKey {
			accP.keys.mu.Lock()
			accP.keys.keys = nil
			accP.keys.mu.Unlock()
		}
		clk.Advance(advance)

		proof := initiatorProof([]byte(pairingKey), ni, nr, initiatorFP, accP.identity.fingerprint())
		if badProof {
			proof = make([]byte, proofLength)
		}
		if err := hsSendProto(aConn, kindPairConfirm, &pairingpb.PairConfirm{Proof: proof}); err != nil {
			t.Fatalf("send PairConfirm: %v", err)
		}
		if _, _, err := receiveWithTimeout(aConn); err != nil {
			t.Fatalf("receive the reply to PairConfirm: %v", err)
		}
		err = awaitAccept(acceptErr)
		var pairErr *PairingError
		if !errors.As(err, &pairErr) || pairErr.Reason != wantReason {
			t.Fatalf("Accept error = %v, want reason %v", err, wantReason)
		}

		wantTime := requestedAt.Add(advance)
		var failed *config.Event
		for _, e := range accS.recorded() {
			if e.Event == config.EventPairingFailed {
				ev := e
				failed = &ev
			}
		}
		if failed == nil {
			t.Fatal("no pairing_failed audit event")
		}
		if !failed.Time.Equal(wantTime) {
			t.Fatalf("audit time = %v, want the verification time %v", failed.Time, wantTime)
		}
	}

	t.Run("verification failure", func(t *testing.T) {
		run(t, true, false, ReasonVerificationFailed)
	})
	t.Run("key removed before confirm", func(t *testing.T) {
		run(t, false, true, ReasonKeyInvalid)
	})
}

// TestUnverifiedAliasNotAudited checks that a self-reported alias outside the
// alias character set never reaches the audit log on the unverified rejection
// paths.
func TestUnverifiedAliasNotAudited(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = ""
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	for i, want := range []RejectReason{ReasonKeyInvalid, ReasonTryLater} {
		err := hsRequestWithAlias(t, accP, "bad alias!", "not-a-key")
		var pairErr *PairingError
		if !errors.As(err, &pairErr) || pairErr.Reason != want {
			t.Fatalf("attempt %d error = %v, want reason %v", i, err, want)
		}
	}

	failed := 0
	for _, e := range accS.recorded() {
		if e.Event != config.EventPairingFailed {
			continue
		}
		failed++
		if e.Peer == nil {
			t.Fatal("a failure audit has no peer reference")
		}
		if e.Peer.Alias != "" {
			t.Fatalf("unverified alias %q reached the audit log", e.Peer.Alias)
		}
	}
	if failed != 2 {
		t.Fatalf("failure audits = %d, want 2", failed)
	}
}

func hsManualChallenge(t *testing.T, conn *hsConn, initiatorFP Fingerprint, ni []byte, key string) []byte {
	t.Helper()
	request := &pairingpb.PairRequest{
		InitiatorNonce:  ni,
		LookupTag:       computeHint([]byte(key), ni, initiatorFP),
		ProtocolVersion: conn.version,
	}
	if err := hsSendProto(conn, kindPairRequest, request); err != nil {
		t.Fatalf("send PairRequest: %v", err)
	}
	kind, payload, err := receiveWithTimeout(conn)
	if err != nil {
		t.Fatalf("receive PairChallenge: %v", err)
	}
	if kind != kindPairChallenge {
		t.Fatalf("frame after PairRequest = %d, want PairChallenge", kind)
	}
	var challenge pairingpb.PairChallenge
	if err := proto.Unmarshal(payload, &challenge); err != nil {
		t.Fatalf("decode PairChallenge: %v", err)
	}
	return challenge.GetResponderNonce()
}

func hsManualConfirm(t *testing.T, conn *hsConn, key string, ni, nr []byte, initiatorFP, acceptorFP Fingerprint, alias string) (uint32, []byte) {
	t.Helper()
	proof := initiatorProof([]byte(key), ni, nr, initiatorFP, acceptorFP)
	if err := hsSendProto(conn, kindPairConfirm, &pairingpb.PairConfirm{Proof: proof, InitiatorAlias: alias}); err != nil {
		t.Fatalf("send PairConfirm: %v", err)
	}
	kind, payload, err := receiveWithTimeout(conn)
	if err != nil {
		t.Fatalf("receive the reply to PairConfirm: %v", err)
	}
	return kind, payload
}

// Encoding the alias by field number makes an acceptor that reads it from the request accept the reserved field.
func hsRequestWithAlias(t *testing.T, p *Pairing, alias, key string) error {
	t.Helper()
	fp, pub := hsKey(t)
	aConn, bConn := hsConnPairFor(fp, pub, p.identity.fingerprint(), p.identity.publicKey())
	acceptErr := make(chan error, 1)
	go func() { acceptErr <- p.Accept(bConn) }()

	ni := makeSeq(1, nonceLength)
	request, err := proto.Marshal(&pairingpb.PairRequest{
		InitiatorNonce:  ni,
		LookupTag:       computeHint([]byte(key), ni, fp),
		ProtocolVersion: aConn.version,
	})
	if err != nil {
		t.Fatalf("marshal PairRequest: %v", err)
	}
	if err := hsSendRaw(aConn, kindPairRequest, hsAppendStringField(request, 2, alias)); err != nil {
		t.Fatalf("send PairRequest: %v", err)
	}
	if _, _, err := receiveWithTimeout(aConn); err != nil {
		t.Fatalf("receive reject: %v", err)
	}
	return awaitAccept(acceptErr)
}

// TestAcceptorOverwriteDropsOldLinkAndCandidates checks that re-pairing as
// acceptor clears the candidates and drops the old link.
func TestAcceptorOverwriteDropsOldLinkAndCandidates(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	initTr := &hsTransport{}
	accTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, accTr, clk)

	if _, connectErr, acceptErr := pairWithHello(t, initP, accP, initTr, "STATIC-KEY"); connectErr != nil || acceptErr != nil {
		t.Fatalf("first handshake: Connect=%v Accept=%v", connectErr, acceptErr)
	}
	fp := initP.identity.fingerprint()

	accP.peers.mu.Lock()
	entry := accP.peers.peers[fp]
	entry.rel.recorded = append(entry.rel.recorded, direct("recorded:1"))
	entry.obs.peer = append(entry.obs.peer, direct("acceptor:1"))
	entry.obs.card = append(entry.obs.card, direct("card:2"))
	entry.rel.pairingAddr = "pairing:3"
	entry.obs.lastConnected = "pairing:3"
	accP.peers.mu.Unlock()

	if _, connectErr, acceptErr := pairWithHello(t, initP, accP, initTr, "STATIC-KEY"); connectErr != nil || acceptErr != nil {
		t.Fatalf("second handshake: Connect=%v Accept=%v", connectErr, acceptErr)
	}

	if got := accP.Role(fp); got != RoleAcceptor {
		t.Fatalf("role after re-pairing = %v, want acceptor", got)
	}
	stored, ok := accP.peers.get(fp)
	if !ok {
		t.Fatal("the re-paired peer is missing")
	}
	if len(stored.rel.recorded) != 0 || len(stored.obs.peer) != 0 || len(stored.obs.card) != 0 || stored.rel.pairingAddr != "" || stored.obs.lastConnected != "" {
		t.Fatalf("acceptor re-pairing kept candidates: %+v", stored)
	}
	if len(accTr.drops) != 1 || accTr.drops[0] != fp {
		t.Fatalf("Drop calls = %v, want exactly one for %s", accTr.drops, fp)
	}
}

// TestAcceptTimeoutClosesWithoutPairRejectFrame checks that a timed-out acceptor
// closes without sending PairReject and commits nothing.
func TestAcceptTimeoutClosesWithoutPairRejectFrame(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	initTr.raw = aConn

	recB := &hsRecordingConn{PairConn: bConn}
	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(recB) }()
	if _, _, err := initP.Connect(context.Background(), "127.0.0.1:17443", "STATIC-KEY"); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	clk.Advance(11 * time.Second)

	err := awaitAccept(acceptErr)
	var pairErr *PairingError
	if !errors.As(err, &pairErr) || pairErr.Reason != ReasonTimeout {
		t.Fatalf("Accept error = %v, want a timeout PairingError", err)
	}
	for _, kind := range recB.sentKinds() {
		if kind == kindPairReject {
			t.Fatal("the acceptor sent a PairReject frame on timeout")
		}
	}
	if got := len(accP.Peers()); got != 0 {
		t.Fatalf("acceptor committed despite the timeout: %+v", accP.Peers())
	}
	bConn.mu.Lock()
	closed := bConn.closed
	bConn.mu.Unlock()
	if !closed {
		t.Fatal("the acceptor did not close the connection on timeout")
	}
}

type orderClock struct {
	*hsClock
	mu        sync.Mutex
	seq       int
	dialSeen  bool
	dialSeq   int
	timerSeen bool
	timerSeq  int
}

func (c *orderClock) next() int {
	c.seq++
	return c.seq
}

func (c *orderClock) markDial() {
	c.mu.Lock()
	c.dialSeq = c.next()
	c.dialSeen = true
	c.mu.Unlock()
}

func (c *orderClock) NewTimer(d time.Duration) timer {
	c.mu.Lock()
	c.timerSeq = c.next()
	c.timerSeen = true
	c.mu.Unlock()
	return c.hsClock.NewTimer(d)
}

func (c *orderClock) timerStartedAfterDial() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.timerSeen && c.dialSeen && c.timerSeq > c.dialSeq
}

type dialOrderTransport struct {
	conn     PairConn
	clock    *orderClock
	afterRun func(context.Context, PairConn) error
	dials    int
}

func (t *dialOrderTransport) PairDial(ctx context.Context, address string, _ []Fingerprint, run func(PairConn) error) error {
	t.dials++
	t.clock.markDial()
	t.clock.Advance(30 * time.Second)
	if err := run(t.conn); err != nil {
		return err
	}
	if t.afterRun != nil {
		return t.afterRun(ctx, t.conn)
	}
	return nil
}

func (t *dialOrderTransport) Drop(Fingerprint) {}

// TestHandshakeTimeoutStartsAfterDial checks that the handshake deadline starts
// only after the dial completes.
func TestHandshakeTimeoutStartsAfterDial(t *testing.T) {
	clk := &orderClock{hsClock: newHSClock()}
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"

	tr := &dialOrderTransport{clock: clk}
	initP := hsNewPairing(t, initS, tr, newHSClock())
	initP.clock = clk
	accP := hsNewPairing(t, accS, &hsTransport{}, newHSClock())

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	tr.conn = aConn
	tr.afterRun = func(ctx context.Context, raw PairConn) error { return hsSendHello(raw) }

	recB := &hsRecordingConn{PairConn: bConn}
	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(recB) }()

	if _, _, err := initP.Connect(context.Background(), "127.0.0.1:17443", "STATIC-KEY"); err != nil {
		t.Fatalf("Connect after a thirty-second dial: %v", err)
	}
	if err := awaitAccept(acceptErr); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if !clk.timerStartedAfterDial() {
		t.Fatal("the ten-second handshake limit started before the dial completed")
	}
}

// TestConnectRejectsInvalidHostAddress checks that invalid hosts are rejected
// before dialing and valid ones reach PairDial.
func TestConnectRejectsInvalidHostAddress(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	s.alias = "alpha"
	tr := &hsTransport{dialErr: fmt.Errorf("%w: refused", ErrDialFailed)}
	p := hsNewPairing(t, s, tr, clk)

	invalid := []string{
		"bad host:17443",
		"ho st:443",
		"-badhost.example:443",
		"host..example:443",
		"host/name:17443",
	}
	for _, address := range invalid {
		if _, _, err := p.Connect(context.Background(), address, "K"); !errors.Is(err, ErrInvalidAddress) {
			t.Errorf("Connect(%q) error = %v, want ErrInvalidAddress", address, err)
		}
	}
	if tr.dials != 0 {
		t.Fatalf("PairDial was called %d times for invalid hosts", tr.dials)
	}

	valid := []string{
		"127.0.0.1:17443",
		"peer.example:17443",
		"[2001:db8::1]:17443",
	}
	for _, address := range valid {
		if _, _, err := p.Connect(context.Background(), address, "K"); !errors.Is(err, ErrPeerUnreachable) {
			t.Errorf("Connect(%q) error = %v, want the dial to be attempted", address, err)
		}
	}
	if tr.dials != len(valid) {
		t.Fatalf("PairDial calls = %d for valid hosts, want %d", tr.dials, len(valid))
	}
}

// The design* proof helpers are deliberately independent of the product code,
// so a changed formula must fail here.
const designLookupTagLength = 8

func designPairHint(key, ni []byte, initiator Fingerprint) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("peers pair hint"))
	mac.Write(ni)
	mac.Write(initiator[:])
	return mac.Sum(nil)[:designLookupTagLength]
}

func designResponderProof(key, ni, nr []byte, acceptor, initiatorSeen Fingerprint) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("peers pair responder"))
	mac.Write(ni)
	mac.Write(nr)
	mac.Write(acceptor[:])
	mac.Write(initiatorSeen[:])
	return mac.Sum(nil)
}

func designInitiatorProof(key, ni, nr []byte, initiator, acceptorSeen Fingerprint) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("peers pair initiator"))
	mac.Write(ni)
	mac.Write(nr)
	mac.Write(initiator[:])
	mac.Write(acceptorSeen[:])
	return mac.Sum(nil)
}

// TestREQBrokerPairing012_InitiatorSeesDifferentAcceptorCertificate checks that
// a different acceptor certificate seen by the initiator fails the responder
// proof and commits neither side.
func TestREQBrokerPairing012_InitiatorSeesDifferentAcceptorCertificate(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)
	otherFP, otherPub := hsKey(t)

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	aConn.fp = otherFP
	aConn.pub = otherPub
	initTr.raw = aConn
	initTr.afterRun = func(ctx context.Context, raw PairConn) error { return hsSendHello(raw) }

	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(bConn) }()
	_, _, connectErr := initP.Connect(context.Background(), "127.0.0.1:17443", "STATIC-KEY")
	assertRejectedReason(t, connectErr, ReasonVerificationFailed)
	if err := awaitAccept(acceptErr); err == nil {
		t.Fatal("Accept succeeded although the initiator saw a different acceptor certificate")
	}
	if got := initP.Peers(); len(got) != 0 {
		t.Fatalf("initiator committed after a mismatched acceptor view: %+v", got)
	}
	if got := accP.Peers(); len(got) != 0 {
		t.Fatalf("acceptor committed after a mismatched acceptor view: %+v", got)
	}
}

// TestREQBrokerPairing054_AcceptorAcceptsOwnAlias checks that a reported alias
// equal to the acceptor's own alias completes, is stored as reported, and gets
// no local alias.
func TestREQBrokerPairing054_AcceptorAcceptsOwnAlias(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "same"
	accS.staticKey = "STATIC-KEY"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	initFP, initPub := hsKey(t)
	aConn, bConn := hsConnPairFor(initFP, initPub, accP.identity.fingerprint(), accP.identity.publicKey())
	if err := hsCompleteAsInitiator(t, accP, aConn, bConn, initFP, "same", "STATIC-KEY"); err != nil {
		t.Fatalf("handshake: %v", err)
	}

	entry, ok := accP.peers.get(initFP)
	if !ok {
		t.Fatal("the acceptor did not commit the peer")
	}
	if entry.obs.alias != "same" {
		t.Fatalf("reported alias = %q, want %q", entry.obs.alias, "same")
	}
	if got, ok := accP.Alias(initFP); !ok || got != "same" {
		t.Fatalf("alias = %q, %v, want same, true", got, ok)
	}

	for _, e := range accS.recorded() {
		if e.Event == config.EventLocalAliasAssigned {
			t.Fatalf("unexpected local_alias_assigned audit event: %+v", e)
		}
	}
}

func awaitError(ch <-chan error) error {
	select {
	case err := <-ch:
		return err
	case <-time.After(testWaitBound):
		return errors.New("scripted peer did not finish within the test wait bound")
	}
}

func connectBounded(t *testing.T, p *Pairing) (Peer, string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testWaitBound)
	defer cancel()
	return p.Connect(ctx, "127.0.0.1:17443", "STATIC-KEY")
}

func scriptedAcceptor(conn PairConn, responderFP, initiatorFP Fingerprint, responderAlias string, advertised []config.AdvertisedAddr, key string, complete bool) <-chan error {
	done := make(chan error, 1)
	go func() {
		// Close on every exit, or an unexpected frame plus a fake clock leaves
		// Connect waiting forever.
		defer func() { _ = conn.Close() }()
		kind, payload, err := receiveWithTimeout(conn)
		if err != nil {
			done <- fmt.Errorf("receive PairRequest: %v", err)
			return
		}
		if kind != kindPairRequest {
			done <- fmt.Errorf("first frame = %d, want PairRequest", kind)
			return
		}
		var request pairingpb.PairRequest
		if err := proto.Unmarshal(payload, &request); err != nil {
			done <- fmt.Errorf("decode PairRequest: %v", err)
			return
		}
		ni := request.GetInitiatorNonce()
		nr := makeSeq(7, nonceLength)
		challenge := &pairingpb.PairChallenge{
			ResponderNonce:      nr,
			ResponderAlias:      responderAlias,
			AdvertisedAddresses: advertisedToPB(advertised),
			Proof:               designResponderProof([]byte(key), ni, nr, responderFP, initiatorFP),
		}
		if err := hsSendProto(conn, kindPairChallenge, challenge); err != nil {
			done <- fmt.Errorf("send PairChallenge: %v", err)
			return
		}

		kind, payload, err = receiveWithTimeout(conn)
		if !complete {
			if err == nil {
				done <- fmt.Errorf("initiator sent frame %d after the challenge, want a close", kind)
				return
			}
			done <- nil
			return
		}
		if err != nil {
			done <- fmt.Errorf("receive PairConfirm: %v", err)
			return
		}
		if kind != kindPairConfirm {
			done <- fmt.Errorf("frame after the challenge = %d, want PairConfirm", kind)
			return
		}
		var confirm pairingpb.PairConfirm
		if err := proto.Unmarshal(payload, &confirm); err != nil {
			done <- fmt.Errorf("decode PairConfirm: %v", err)
			return
		}
		want := designInitiatorProof([]byte(key), ni, nr, initiatorFP, responderFP)
		if !hmac.Equal(want, confirm.GetProof()) {
			done <- fmt.Errorf("initiator proof = %x, want %x", confirm.GetProof(), want)
			return
		}
		if err := hsSendProto(conn, kindPairDone, &pairingpb.PairDone{}); err != nil {
			done <- fmt.Errorf("send PairDone: %v", err)
			return
		}
		kind, _, err = receiveWithTimeout(conn)
		if err != nil {
			done <- fmt.Errorf("receive link Hello: %v", err)
			return
		}
		if kind != kindHello {
			done <- fmt.Errorf("frame after PairDone = %d, want Hello", kind)
			return
		}
		done <- nil
	}()
	return done
}

// TestREQBrokerPairing054_InitiatorAcceptsOwnAlias checks that a peer reporting
// the initiator's own alias pairs with no further input and is shown under that
// alias.
func TestREQBrokerPairing054_InitiatorAcceptsOwnAlias(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "same"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	initFP := initP.identity.fingerprint()
	responderFP, responderPub := hsKey(t)

	aConn, bConn := hsConnPairFor(initFP, initP.identity.publicKey(), responderFP, responderPub)
	initTr.raw = aConn
	initTr.afterRun = func(ctx context.Context, raw PairConn) error { return hsSendHello(raw) }
	responder := scriptedAcceptor(bConn, responderFP, initFP, "same", nil, "STATIC-KEY", true)

	peer, _, err := connectBounded(t, initP)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if peer.Alias != "same" {
		t.Fatalf("peer alias = %q, want same", peer.Alias)
	}
	if got, ok := initP.Alias(responderFP); !ok || got != "same" {
		t.Fatalf("alias = %q, %v, want same, true", got, ok)
	}
	if err := awaitError(responder); err != nil {
		t.Fatalf("scripted acceptor: %v", err)
	}
}

// TestREQBrokerPairing054_PeerAliasEqualToAnotherPeer checks that pairing with a
// peer reporting an alias a committed peer already reports completes and both
// are shown under that alias.
func TestREQBrokerPairing054_PeerAliasEqualToAnotherPeer(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "macbook"
	accS.staticKey = "STATIC-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	existingFP, existingPub := hsKey(t)
	if _, err := initP.peers.put(peerEntry{
		rel: peerRelationship{
			fingerprint: existingFP,
			publicKey:   existingPub,
			role:        RoleDialer,
			pairedAt:    clk.Now(),
		},
		obs: peerObservation{alias: "macbook"},
	}); err != nil {
		t.Fatalf("seed the existing peer: %v", err)
	}

	_, _, connectErr, acceptErr := hsPair(t, initP, accP, initTr, "STATIC-KEY", func(ctx context.Context, raw PairConn) error {
		return hsSendHello(raw)
	})
	if connectErr != nil {
		t.Fatalf("Connect: %v", connectErr)
	}
	if acceptErr != nil {
		t.Fatalf("Accept: %v", acceptErr)
	}

	peers := initP.Peers()
	if len(peers) != 2 {
		t.Fatalf("peers = %d, want the existing peer and the new one", len(peers))
	}
	for _, peer := range peers {
		if peer.Alias != "macbook" {
			t.Fatalf("peer %s is shown as %q, want macbook", peer.Fingerprint, peer.Alias)
		}
	}
	if !initP.IsPeer(accP.identity.fingerprint()) {
		t.Fatal("the new peer was not committed")
	}
}

// TestREQBrokerPairing054_AcceptorAcceptsAliasOfExistingPeer checks that an
// acceptor that already holds a peer reported as macbook commits a new
// initiator reporting macbook too, showing both under that alias with no local
// alias.
func TestREQBrokerPairing054_AcceptorAcceptsAliasOfExistingPeer(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "macbook"
	accS := newHSSettings(t)
	accS.alias = "alpha"
	accS.staticKey = "STATIC-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	existingFP, existingPub := hsKey(t)
	if _, err := accP.peers.put(peerEntry{
		rel: peerRelationship{
			fingerprint: existingFP,
			publicKey:   existingPub,
			role:        RoleDialer,
			pairedAt:    clk.Now(),
		},
		obs: peerObservation{alias: "macbook"},
	}); err != nil {
		t.Fatalf("seed the existing peer: %v", err)
	}

	_, _, connectErr, acceptErr := hsPair(t, initP, accP, initTr, "STATIC-KEY", func(ctx context.Context, raw PairConn) error {
		return hsSendHello(raw)
	})
	if connectErr != nil {
		t.Fatalf("Connect: %v", connectErr)
	}
	if acceptErr != nil {
		t.Fatalf("Accept: %v", acceptErr)
	}

	peers := accP.Peers()
	if len(peers) != 2 {
		t.Fatalf("acceptor peers = %d, want the existing peer and the new one", len(peers))
	}
	for _, peer := range peers {
		if peer.Alias != "macbook" {
			t.Fatalf("peer %s is shown as %q, want macbook", peer.Fingerprint, peer.Alias)
		}
	}
	if !accP.IsPeer(initP.identity.fingerprint()) {
		t.Fatal("the new peer was not committed")
	}
}

// TestShownAddressesPairChallengeCarriesEveryItem checks that the acceptor sends
// its advertised list unchanged in PairChallenge, relay items included.
func TestShownAddressesPairChallengeCarriesEveryItem(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	want := []config.AdvertisedAddr{
		direct("192.0.2.20:17443"),
		{Kind: config.AdvertisedKindRelay, Addr: "relay://Relay.Example:17444/" + strings.ToUpper(relayTestRendezvousID)},
		{Kind: "future", Addr: "x.example:17443"},
	}
	setAdvertised(accS, want...)

	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	initTr.raw = aConn
	initTr.afterRun = func(ctx context.Context, raw PairConn) error { return hsSendHello(raw) }
	capture := &challengeCaptureConn{PairConn: bConn}
	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(capture) }()

	if _, _, err := initP.Connect(context.Background(), "127.0.0.1:17443", "STATIC-KEY"); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := awaitAccept(acceptErr); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	got := capture.addresses()
	if len(got) != len(want) {
		t.Fatalf("PairChallenge carries %d addresses, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].GetKind() != want[i].Kind || got[i].GetAddr() != want[i].Addr {
			t.Errorf("address[%d] = kind %q addr %q, want kind %q addr %q", i, got[i].GetKind(), got[i].GetAddr(), want[i].Kind, want[i].Addr)
		}
	}
}

// challengeCaptureConn records the advertised addresses of the PairChallenge an
// acceptor sends.
type challengeCaptureConn struct {
	PairConn
	mu        sync.Mutex
	challenge []*pairingpb.AdvertisedAddress
}

func (c *challengeCaptureConn) Send(ctx context.Context, kind uint32, payload []byte) error {
	if kind == kindPairChallenge {
		var msg pairingpb.PairChallenge
		if err := proto.Unmarshal(payload, &msg); err != nil {
			return err
		}
		c.mu.Lock()
		c.challenge = msg.GetAdvertisedAddresses()
		c.mu.Unlock()
	}
	return c.PairConn.Send(ctx, kind, payload)
}

func (c *challengeCaptureConn) addresses() []*pairingpb.AdvertisedAddress {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.challenge
}

// TestPairConfirmCarriesInitiatorAddressList checks that the initiator sends
// its advertised address list, relay items included, in PairConfirm, and that
// the acceptor records it as the recorded list and the observed peer list.
func TestPairConfirmCarriesInitiatorAddressList(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	want := []config.AdvertisedAddr{
		direct("192.0.2.20:17443"),
		relay("relay.example:17444", testRelayID),
	}
	setAdvertised(initS, want...)
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)
	initFP := initP.Fingerprint()

	_, recA, _ := hsPairRecording(t, initP, accP, initTr)
	confirmFrame, ok := recA.sentFrame(kindPairConfirm)
	if !ok {
		t.Fatal("initiator sent no PairConfirm")
	}
	var confirm pairingpb.PairConfirm
	if err := proto.Unmarshal(confirmFrame.payload, &confirm); err != nil {
		t.Fatalf("decode PairConfirm: %v", err)
	}
	if got := advertisedFromPB(confirm.GetAdvertisedAddresses()); !slices.Equal(got, want) {
		t.Fatalf("PairConfirm advertised list = %v, want %v", got, want)
	}

	entry, ok := accP.peers.get(initFP)
	if !ok {
		t.Fatal("the acceptor committed no entry for the initiator")
	}
	if !slices.Equal(entry.rel.recorded, want) {
		t.Fatalf("acceptor recorded list = %v, want %v", entry.rel.recorded, want)
	}
	if !slices.Equal(entry.obs.peer, want) {
		t.Fatalf("acceptor observed peer list = %v, want %v", entry.obs.peer, want)
	}
	if entry.refused {
		t.Fatal("an adopted list set the refusal mark")
	}
	wantAddrs := []string{want[0].Addr, want[1].Addr}
	addrs, _, last := accP.Candidates(initFP)
	if !slices.Equal(addrs, wantAddrs) || last != "" {
		t.Fatalf("acceptor Candidates = %v, %q, want %v and empty last", addrs, last, wantAddrs)
	}
	peer, _ := accP.Peer(initFP)
	if len(peer.Candidates) != 2 || peer.Candidates[0].Addr != want[0].Addr || peer.Candidates[1].Addr != want[1].Addr {
		t.Fatalf("acceptor Peer.Candidates = %v, want %v", peer.Candidates, wantAddrs)
	}
	for _, c := range peer.Candidates {
		if c.Source != SourcePeer {
			t.Fatalf("candidate source = %v, want peer", c.Source)
		}
	}
	if !slices.Equal(peer.Recorded, wantAddrs) {
		t.Fatalf("acceptor Peer.Recorded = %v, want %v", peer.Recorded, wantAddrs)
	}

	rec := readPeerFileRecord(t, filepath.Join(accS.dataDir, peersFileName))
	var stored struct {
		Recorded []addrDoc `json:"recorded"`
	}
	if err := json.Unmarshal(rec["addresses"], &stored); err != nil {
		t.Fatalf("decode peers.json addresses: %v", err)
	}
	if len(stored.Recorded) != 2 || stored.Recorded[0].Kind != want[0].Kind || stored.Recorded[0].Addr != want[0].Addr ||
		stored.Recorded[1].Kind != want[1].Kind || stored.Recorded[1].Addr != want[1].Addr {
		t.Fatalf("peers.json recorded = %+v, want %v", stored.Recorded, want)
	}
	obsRec := readObservedRecord(t, filepath.Join(accS.stateDir, peersObservedFileName), initFP)
	var observed []addrDoc
	if err := json.Unmarshal(obsRec["peer"], &observed); err != nil {
		t.Fatalf("decode peers-observed.json peer list: %v", err)
	}
	if len(observed) != 2 || observed[0].Kind != want[0].Kind || observed[0].Addr != want[0].Addr ||
		observed[1].Kind != want[1].Kind || observed[1].Addr != want[1].Addr {
		t.Fatalf("peers-observed.json peer = %+v, want %v", observed, want)
	}
	if string(obsRec["last_connected"]) != `""` {
		t.Fatalf("peers-observed.json last_connected = %s, want empty", obsRec["last_connected"])
	}
}

// TestPairConfirmOverLimitRefusedWhole pairs with an initiator whose advertised
// list is over a cap: the pairing succeeds, both lists stay empty, the peer
// carries the refusal mark and one address_list_refused record names the
// committed alias.
func TestPairConfirmOverLimitRefusedWhole(t *testing.T) {
	cases := []struct {
		name string
		list []config.AdvertisedAddr
	}{
		{"nine direct", directItems(9, "adv")},
		{"eight direct one malformed", append(directItems(8, "adv"), direct("not-a-host"))},
		{"five relay", relayItems(5, "relay.example")},
		{"five relay one malformed", append(relayItems(4, "relay.example"), malformedRelayItem())},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newHSClock()
			initS := newHSSettings(t)
			initS.alias = "alpha"
			setAdvertised(initS, tc.list...)
			accS := newHSSettings(t)
			accS.alias = "beta"
			accS.staticKey = "STATIC-KEY"
			initTr := &hsTransport{}
			initP := hsNewPairing(t, initS, initTr, clk)
			accP := hsNewPairing(t, accS, &hsTransport{}, clk)
			initFP := initP.Fingerprint()

			prior := peerTestEntry(initFP, initP.identity.publicKey(), "old", RoleAcceptor)
			prior.rel.recorded = directItems(2, "old")
			prior.obs.peer = directItems(2, "old")
			if _, err := accP.peers.put(prior); err != nil {
				t.Fatalf("seed the earlier entry: %v", err)
			}

			if _, _, connectErr, acceptErr := hsPair(t, initP, accP, initTr, "STATIC-KEY", func(ctx context.Context, raw PairConn) error {
				return hsSendHello(raw)
			}); connectErr != nil || acceptErr != nil {
				t.Fatalf("pairing: Connect=%v Accept=%v", connectErr, acceptErr)
			}

			entry, ok := accP.peers.get(initFP)
			if !ok {
				t.Fatal("the paired peer is missing from the acceptor table")
			}
			if !entry.refused {
				t.Fatal("the acceptor entry does not carry the refusal mark")
			}
			if len(entry.rel.recorded) != 0 || len(entry.obs.peer) != 0 {
				t.Fatalf("recorded/observed lists = %v / %v, want both empty", entry.rel.recorded, entry.obs.peer)
			}
			if peer, ok := accP.Peer(initFP); !ok || !peer.AddressListRefused {
				t.Fatalf("acceptor Peer = %+v, %v, want AddressListRefused true", peer, ok)
			}
			events := addressListRefusedEvents(accS.recorded())
			if len(events) != 1 {
				t.Fatalf("acceptor recorded %d address_list_refused events, want 1", len(events))
			}
			e := events[0]
			if e.Peer == nil || e.Peer.Fingerprint != [32]byte(initFP) || e.Peer.Alias != "alpha" {
				t.Fatalf("Peer = %+v, want %s as alpha", e.Peer, initFP)
			}
			if e.Detail != refusedDetail || e.MergeKey != "peer:"+initFP.String() {
				t.Fatalf("Detail/MergeKey = %q/%q", e.Detail, e.MergeKey)
			}
			if e.Actor != "" || e.Account != "" {
				t.Fatalf("Actor/Account = %q/%q, want empty", e.Actor, e.Account)
			}
			rec := readPeerFileRecord(t, filepath.Join(accS.dataDir, peersFileName))
			if _, present := rec["addresses"]; present {
				t.Fatalf("peers.json holds addresses for a refused list: %s", rec["addresses"])
			}
			obsRec := readObservedRecord(t, filepath.Join(accS.stateDir, peersObservedFileName), initFP)
			if string(obsRec["peer"]) != `[]` || string(obsRec["card"]) != `[]` || string(obsRec["last_connected"]) != `""` {
				t.Fatalf("observed record = peer %s card %s last %s, want empty", obsRec["peer"], obsRec["card"], obsRec["last_connected"])
			}
		})
	}
}

// TestPairConfirmAtTheCapsAdoptedWhole checks that eight direct items and four
// relay items in PairConfirm are adopted whole and stored in canonical form,
// and that unrecognized kinds are not counted.
func TestPairConfirmAtTheCapsAdoptedWhole(t *testing.T) {
	cases := []struct {
		name string
		list []config.AdvertisedAddr
		want []config.AdvertisedAddr
	}{
		{"eight direct", directItems(8, "d"), directItems(8, "d")},
		{
			"eight direct four relay",
			append(directItems(8, "d"), upperRelayItems(4, "relay.example")...),
			append(directItems(8, "d"), relayItems(4, "relay.example")...),
		},
		{
			"eight direct twenty future",
			append(directItems(8, "d"), kindItems("future", 20, "f")...),
			directItems(8, "d"),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newHSClock()
			initS := newHSSettings(t)
			initS.alias = "alpha"
			setAdvertised(initS, tc.list...)
			accS := newHSSettings(t)
			accS.alias = "beta"
			accS.staticKey = "STATIC-KEY"
			initTr := &hsTransport{}
			initP := hsNewPairing(t, initS, initTr, clk)
			accP := hsNewPairing(t, accS, &hsTransport{}, clk)
			initFP := initP.Fingerprint()

			if _, _, connectErr, acceptErr := hsPair(t, initP, accP, initTr, "STATIC-KEY", func(ctx context.Context, raw PairConn) error {
				return hsSendHello(raw)
			}); connectErr != nil || acceptErr != nil {
				t.Fatalf("pairing: Connect=%v Accept=%v", connectErr, acceptErr)
			}

			entry, ok := accP.peers.get(initFP)
			if !ok {
				t.Fatal("the paired peer is missing from the acceptor table")
			}
			if entry.refused {
				t.Fatal("a list within the caps carries the refusal mark")
			}
			if !slices.Equal(entry.rel.recorded, tc.want) {
				t.Fatalf("recorded = %v, want %v", entry.rel.recorded, tc.want)
			}
			if !slices.Equal(entry.obs.peer, tc.want) {
				t.Fatalf("observed peer list = %v, want %v", entry.obs.peer, tc.want)
			}
			wantAddrs := make([]string, len(tc.want))
			for i := range tc.want {
				wantAddrs[i] = tc.want[i].Addr
			}
			addrs, _, _ := accP.Candidates(initFP)
			if !slices.Equal(addrs, wantAddrs) {
				t.Fatalf("Candidates = %v, want %v", addrs, wantAddrs)
			}
			if events := addressListRefusedEvents(accS.recorded()); len(events) != 0 {
				t.Fatalf("acceptor recorded %d address_list_refused events, want 0", len(events))
			}
		})
	}
}

// TestPairConfirmRefusedAuditNamesNormalizedAlias checks that the
// address_list_refused record of a refused PairConfirm names the stored,
// normalized alias, or the fingerprint prefix when the initiator reports none.
func TestPairConfirmRefusedAuditNamesNormalizedAlias(t *testing.T) {
	cases := []struct {
		name        string
		rawAlias    string
		storedAlias string
		wantAudit   string
	}{
		{"empty alias uses fingerprint prefix", "", "", ""},
		{"invalid characters normalized", "bad alias!", "bad-alias-", "bad-alias-"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newHSClock()
			initS := newHSSettings(t)
			initS.alias = tc.rawAlias
			setAdvertised(initS, directItems(9, "adv")...)
			accS := newHSSettings(t)
			accS.alias = "beta"
			accS.staticKey = "STATIC-KEY"
			initTr := &hsTransport{}
			initP := hsNewPairing(t, initS, initTr, clk)
			accP := hsNewPairing(t, accS, &hsTransport{}, clk)
			initFP := initP.Fingerprint()

			if _, _, connectErr, acceptErr := hsPair(t, initP, accP, initTr, "STATIC-KEY", func(ctx context.Context, raw PairConn) error {
				return hsSendHello(raw)
			}); connectErr != nil || acceptErr != nil {
				t.Fatalf("pairing: Connect=%v Accept=%v", connectErr, acceptErr)
			}

			wantAlias := tc.wantAudit
			if wantAlias == "" {
				wantAlias = initFP.String()[:renderedPrefixLen]
			}
			events := addressListRefusedEvents(accS.recorded())
			if len(events) != 1 {
				t.Fatalf("acceptor recorded %d address_list_refused events, want 1", len(events))
			}
			e := events[0]
			if e.Peer == nil || e.Peer.Fingerprint != [32]byte(initFP) || e.Peer.Alias != wantAlias {
				t.Fatalf("Peer = %+v, want %s as %q", e.Peer, initFP, wantAlias)
			}
			peer, ok := accP.Peer(initFP)
			if !ok || peer.Alias != tc.storedAlias {
				t.Fatalf("acceptor Peer alias = %q, %v, want stored alias %q", peer.Alias, ok, tc.storedAlias)
			}
		})
	}
}

// TestPairConfirmWithoutAddressesPairsEmpty checks that a PairConfirm carrying
// no advertised address field reads as an empty list and sets no refusal mark.
func TestPairConfirmWithoutAddressesPairsEmpty(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)
	initFP := initP.Fingerprint()

	_, recA, _ := hsPairRecording(t, initP, accP, initTr)
	confirmFrame, ok := recA.sentFrame(kindPairConfirm)
	if !ok {
		t.Fatal("initiator sent no PairConfirm")
	}
	if hsHasField(confirmFrame.payload, 4) {
		t.Fatalf("PairConfirm carries field 4 for an empty list: %x", confirmFrame.payload)
	}
	entry, ok := accP.peers.get(initFP)
	if !ok {
		t.Fatal("the paired peer is missing from the acceptor table")
	}
	if entry.refused || len(entry.rel.recorded) != 0 || len(entry.obs.peer) != 0 {
		t.Fatalf("acceptor entry = refused %v recorded %v peer %v, want empty lists and no mark", entry.refused, entry.rel.recorded, entry.obs.peer)
	}
	if events := addressListRefusedEvents(accS.recorded()); len(events) != 0 {
		t.Fatalf("acceptor recorded %d address_list_refused events, want 0", len(events))
	}
}

// TestPairConfirmUnverifiedMiRecordsNothing checks that an over-limit address
// list in a PairConfirm whose mi does not verify records no peer, list, mark or
// refusal audit.
func TestPairConfirmUnverifiedMiRecordsNothing(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	initiatorFP, initiatorPub := hsKey(t)
	aConn, bConn := hsConnPairFor(initiatorFP, initiatorPub, accP.identity.fingerprint(), accP.identity.publicKey())
	defer func() { _ = aConn.Close() }()

	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(bConn) }()

	ni := make([]byte, nonceLength)
	if _, err := rand.Read(ni); err != nil {
		t.Fatalf("random nonce: %v", err)
	}
	request := &pairingpb.PairRequest{
		InitiatorNonce:  ni,
		LookupTag:       computeHint([]byte("STATIC-KEY"), ni, initiatorFP),
		ProtocolVersion: aConn.version,
	}
	if err := hsSendProto(aConn, kindPairRequest, request); err != nil {
		t.Fatalf("send PairRequest: %v", err)
	}
	kind, _, err := receiveWithTimeout(aConn)
	if err != nil || kind != kindPairChallenge {
		t.Fatalf("frame after PairRequest: kind=%d err=%v, want PairChallenge", kind, err)
	}

	bad := &pairingpb.PairConfirm{
		Proof:               make([]byte, proofLength),
		InitiatorAlias:      "intruder",
		AdvertisedAddresses: advertisedToPB(directItems(9, "adv")),
	}
	if err := hsSendProto(aConn, kindPairConfirm, bad); err != nil {
		t.Fatalf("send PairConfirm: %v", err)
	}
	kind, payload, err := receiveWithTimeout(aConn)
	if err != nil || kind != kindPairReject {
		t.Fatalf("reply to unverified PairConfirm: kind=%d err=%v, want PairReject", kind, err)
	}
	var reject pairingpb.PairReject
	if err := proto.Unmarshal(payload, &reject); err != nil {
		t.Fatalf("decode PairReject: %v", err)
	}
	if reason, ok := rejectReasonFromPB(reject.GetReason()); !ok || reason != ReasonVerificationFailed {
		t.Fatalf("reject reason = %v, want verification failed", reject.GetReason())
	}
	var pairErr *PairingError
	if err := awaitAccept(acceptErr); !errors.As(err, &pairErr) || pairErr.Reason != ReasonVerificationFailed {
		t.Fatalf("Accept error = %v, want a verification-failure PairingError", err)
	}
	if got := accP.Peers(); len(got) != 0 {
		t.Fatalf("acceptor committed a peer after unverified PairConfirm: %+v", got)
	}
	if len(addressListRefusedEvents(accS.recorded())) != 0 {
		t.Fatal("an unverified PairConfirm wrote an address_list_refused event")
	}
}

// TestPairConfirmFailureBeforeCommitLeavesNoMark checks that a refused
// PairConfirm whose pairing fails before the commit leaves no peer, flag, list
// or refusal audit.
func TestPairConfirmFailureBeforeCommitLeavesNoMark(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	setAdvertised(initS, directItems(9, "adv")...)
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	initTr.raw = aConn
	initTr.afterRun = func(ctx context.Context, raw PairConn) error {
		return raw.Close()
	}
	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(bConn) }()

	if _, _, err := initP.Connect(context.Background(), "127.0.0.1:17443", "STATIC-KEY"); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := awaitAccept(acceptErr); err == nil {
		t.Fatal("Accept succeeded although the connection closed before the Hello")
	}
	if got := accP.Peers(); len(got) != 0 {
		t.Fatalf("acceptor committed a peer after a failed pairing: %+v", got)
	}
	for _, e := range accS.recorded() {
		if e.Event == config.EventAddressListRefused || e.Event == config.EventPairingSucceeded {
			t.Fatalf("a failed pairing wrote %s: %+v", e.Event, e)
		}
	}
}

// TestPairAgainReplacesListsPerRole checks that pairing again as the acceptor
// replaces the recorded and observed peer lists and clears the observed card
// list and last connected address, while pairing again as the initiator keeps
// the observed card list.
func TestPairAgainReplacesListsPerRole(t *testing.T) {
	t.Run("acceptor", func(t *testing.T) {
		clk := newHSClock()
		initS := newHSSettings(t)
		initS.alias = "alpha"
		setAdvertised(initS, direct("old.example:17443"))
		accS := newHSSettings(t)
		accS.alias = "beta"
		accS.staticKey = "STATIC-KEY"
		initTr := &hsTransport{}
		initP := hsNewPairing(t, initS, initTr, clk)
		accP := hsNewPairing(t, accS, &hsTransport{}, clk)
		if _, connectErr, acceptErr := pairWithHello(t, initP, accP, initTr, "STATIC-KEY"); connectErr != nil || acceptErr != nil {
			t.Fatalf("first pairing: Connect=%v Accept=%v", connectErr, acceptErr)
		}
		initFP := initP.Fingerprint()
		accP.UpdateCardAddresses(initFP, []config.AdvertisedAddr{direct("card.example:17443")})
		accP.ObserveConnected(initFP, "old-last.example:17443")

		want := []config.AdvertisedAddr{
			direct("new.example:17443"),
			relay("new-relay.example:17444", testRelayID),
		}
		setAdvertised(initS, want...)
		if _, connectErr, acceptErr := pairWithHello(t, initP, accP, initTr, "STATIC-KEY"); connectErr != nil || acceptErr != nil {
			t.Fatalf("second pairing: Connect=%v Accept=%v", connectErr, acceptErr)
		}
		entry, ok := accP.peers.get(initFP)
		if !ok {
			t.Fatal("the re-paired acceptor entry is missing")
		}
		if !slices.Equal(entry.rel.recorded, want) || !slices.Equal(entry.obs.peer, want) {
			t.Fatalf("recorded/observed = %v / %v, want %v", entry.rel.recorded, entry.obs.peer, want)
		}
		if len(entry.obs.card) != 0 {
			t.Fatalf("observed card list = %v, want empty after re-pairing as acceptor", entry.obs.card)
		}
		if entry.obs.lastConnected != "" {
			t.Fatalf("last connected = %q, want empty after re-pairing as acceptor", entry.obs.lastConnected)
		}
		if entry.obs.alias != "alpha" {
			t.Fatalf("alias = %q, want alpha", entry.obs.alias)
		}
		if entry.refused {
			t.Fatal("the re-paired acceptor entry carries the refusal mark")
		}
		peer, _ := accP.Peer(initFP)
		if wantRecorded := []string{want[0].Addr, want[1].Addr}; !slices.Equal(peer.Recorded, wantRecorded) {
			t.Fatalf("re-paired acceptor Peer.Recorded = %v, want %v", peer.Recorded, wantRecorded)
		}
	})

	t.Run("initiator", func(t *testing.T) {
		clk := newHSClock()
		initS := newHSSettings(t)
		initS.alias = "alpha"
		accS := newHSSettings(t)
		accS.alias = "beta"
		accS.staticKey = "STATIC-KEY"
		setAdvertised(accS, direct("old-challenge.example:17443"))
		initTr := &hsTransport{}
		initP := hsNewPairing(t, initS, initTr, clk)
		accP := hsNewPairing(t, accS, &hsTransport{}, clk)
		if _, connectErr, acceptErr := pairWithHello(t, initP, accP, initTr, "STATIC-KEY"); connectErr != nil || acceptErr != nil {
			t.Fatalf("first pairing: Connect=%v Accept=%v", connectErr, acceptErr)
		}
		accFP := accP.Fingerprint()
		card := []config.AdvertisedAddr{direct("card.example:17443")}
		initP.UpdateCardAddresses(accFP, card)
		initP.ObserveConnected(accFP, "old-last.example:17443")

		setAdvertised(accS, direct("new-challenge.example:17443"))
		if _, connectErr, acceptErr := pairWithHello(t, initP, accP, initTr, "STATIC-KEY"); connectErr != nil || acceptErr != nil {
			t.Fatalf("second pairing: Connect=%v Accept=%v", connectErr, acceptErr)
		}
		entry, ok := initP.peers.get(accFP)
		if !ok {
			t.Fatal("the re-paired initiator entry is missing")
		}
		want := []config.AdvertisedAddr{direct("new-challenge.example:17443")}
		if !slices.Equal(entry.rel.recorded, want) || !slices.Equal(entry.obs.peer, want) {
			t.Fatalf("recorded/observed = %v / %v, want %v", entry.rel.recorded, entry.obs.peer, want)
		}
		if !slices.Equal(entry.obs.card, card) {
			t.Fatalf("observed card list = %v, want the kept %v", entry.obs.card, card)
		}
		if entry.obs.lastConnected != "127.0.0.1:17443" || entry.rel.pairingAddr != "127.0.0.1:17443" {
			t.Fatalf("last/pairing = %q/%q, want 127.0.0.1:17443", entry.obs.lastConnected, entry.rel.pairingAddr)
		}
		if entry.obs.alias != "beta" {
			t.Fatalf("alias = %q, want beta", entry.obs.alias)
		}
		peer, _ := initP.Peer(accFP)
		if wantRecorded := []string{want[0].Addr}; !slices.Equal(peer.Recorded, wantRecorded) {
			t.Fatalf("re-paired initiator Peer.Recorded = %v, want %v", peer.Recorded, wantRecorded)
		}
	})
}

// TestConnectAdvertisedErrorSendsNothing checks that Connect fails with ErrStore
// before dialing when the initiator cannot read its advertised address list.
func TestConnectAdvertisedErrorSendsNothing(t *testing.T) {
	t.Parallel()
	clk := newHSClock()
	base := newHSSettings(t)
	tr := &hsTransport{}
	p := hsNewPairing(t, base, tr, clk)
	p.settings = &stubSettings{hsSettings: base, advErr: errors.New("advertised unavailable")}
	if _, _, err := p.Connect(context.Background(), "127.0.0.1:17443", "key"); !errors.Is(err, ErrStore) {
		t.Fatalf("Connect with an advertised-list error = %v, want ErrStore", err)
	}
	if tr.dials != 0 {
		t.Fatalf("Connect dialed %d times without reading its advertised list", tr.dials)
	}
}

type sendFailConn struct {
	PairConn
	err error
}

func (c *sendFailConn) Send(context.Context, uint32, []byte) error { return c.err }

// TestConnectBeforeOpen covers the collaborator check on the initiator.
func TestConnectBeforeOpen(t *testing.T) {
	t.Parallel()

	if _, _, err := (&Pairing{}).Connect(context.Background(), "127.0.0.1:17443", "key"); !errors.Is(err, ErrNotOpen) {
		t.Fatalf("Connect on a zero Pairing = %v, want ErrNotOpen", err)
	}
}

// TestConnectSurfacesAliasAndRandomErrors checks that Connect returns the alias
// read error and the nonce generation error.
func TestConnectSurfacesAliasAndRandomErrors(t *testing.T) {
	t.Parallel()

	clk := newHSClock()
	base := newHSSettings(t)
	tr := &hsTransport{}

	aliasP := hsNewPairing(t, base, tr, clk)
	aliasP.settings = &stubSettings{hsSettings: base, aliasErr: errors.New("alias unavailable")}
	if _, _, err := aliasP.Connect(context.Background(), "127.0.0.1:17443", "key"); !errors.Is(err, ErrStore) {
		t.Fatalf("Connect with an alias error = %v, want ErrStore", err)
	}

	randomP := hsNewPairing(t, newHSSettings(t), tr, clk)
	injected := errors.New("random source failed")
	randomP.randRead = func([]byte) (int, error) { return 0, injected }
	if _, _, err := randomP.Connect(context.Background(), "127.0.0.1:17443", "key"); !errors.Is(err, injected) {
		t.Fatalf("Connect with a failing random source = %v, want the injected error", err)
	}
	if len(tr.drops) != 0 {
		t.Fatalf("transport dropped %d peers without a handshake", len(tr.drops))
	}
}

// TestRejectDetailCoversLocalReasons returns the detail text for the local-only
// reasons.
func TestRejectDetailCoversLocalReasons(t *testing.T) {
	t.Parallel()

	cases := map[RejectReason]string{
		ReasonTimeout:      "handshake timed out",
		ReasonNotConnected: "not connected",
	}
	for reason, want := range cases {
		if got := rejectDetail(reason); got != want {
			t.Errorf("rejectDetail(%d) = %q, want %q", reason, got, want)
		}
	}
}

// TestAdvertisedConversions checks that advertisedToPB and advertisedFromPB
// preserve the kind and address of a direct address.
func TestAdvertisedConversions(t *testing.T) {
	t.Parallel()

	in := []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "192.0.2.1:17443"},
		{Kind: config.AdvertisedKindDirect, Addr: "[2001:db8::1]:17443"},
	}
	wire := advertisedToPB(in)
	if len(wire) != len(in) {
		t.Fatalf("advertisedToPB returned %d entries, want %d", len(wire), len(in))
	}
	for i := range in {
		if wire[i].GetKind() != in[i].Kind || wire[i].GetAddr() != in[i].Addr {
			t.Errorf("wire[%d] = %+v, want %+v", i, wire[i], in[i])
		}
	}

	back := advertisedFromPB([]*pairingpb.AdvertisedAddress{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.7:17443"},
	})
	want := []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.7:17443"}}
	if !reflect.DeepEqual(back, want) {
		t.Fatalf("advertisedFromPB = %+v, want %+v", back, want)
	}
}

// TestParseConnectAddressRejectsNestedParens covers the shown-name check: a name
// that itself contains a parenthesis is rejected.
func TestParseConnectAddressRejectsNestedParens(t *testing.T) {
	t.Parallel()

	if _, _, err := parseConnectAddress("shown(extra)(127.0.0.1:17443)"); !errors.Is(err, ErrInvalidAddress) {
		t.Fatalf("parseConnectAddress with a nested parenthesis = %v, want ErrInvalidAddress", err)
	}
}

// TestAcceptBeforeOpenAndNilConn checks that the acceptor refuses a zero Pairing
// and a nil connection.
func TestAcceptBeforeOpenAndNilConn(t *testing.T) {
	t.Parallel()

	if err := (&Pairing{}).Accept(nil); !errors.Is(err, ErrNotOpen) {
		t.Fatalf("Accept on a zero Pairing = %v, want ErrNotOpen", err)
	}
	p := hsNewPairing(t, newHSSettings(t), &hsTransport{}, newHSClock())
	if err := p.Accept(nil); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "nil connection") {
		t.Fatalf("Accept(nil) = %v, want ErrProtocol naming the nil connection", err)
	}
}

// TestSendRejectAndLingerLocalReason covers a local-only reason: it closes the
// connection without writing a frame.
func TestSendRejectAndLingerLocalReason(t *testing.T) {
	t.Parallel()

	a, b := hsConnPairFor(Fingerprint{}, make([]byte, 32), Fingerprint{}, make([]byte, 32))
	if err := sendRejectAndLinger(context.Background(), a, ReasonTimeout); err != nil {
		t.Fatalf("sendRejectAndLinger(timeout) = %v, want nil", err)
	}
	b.mu.Lock()
	closed := b.closed
	queued := len(b.queue)
	b.mu.Unlock()
	if !closed {
		t.Fatal("the connection was not closed")
	}
	if queued != 0 {
		t.Fatalf("%d frames were sent for a local-only reason, want 0", queued)
	}
}

// TestSendRejectAndLingerSendFailure covers a transport that refuses the reject
// frame; the error is returned and the connection closed.
func TestSendRejectAndLingerSendFailure(t *testing.T) {
	t.Parallel()

	a, b := hsConnPairFor(Fingerprint{}, make([]byte, 32), Fingerprint{}, make([]byte, 32))
	injected := errors.New("send failed")
	conn := &sendFailConn{PairConn: a, err: injected}
	if err := sendRejectAndLinger(context.Background(), conn, ReasonKeyInvalid); !errors.Is(err, injected) {
		t.Fatalf("sendRejectAndLinger with a failing Send = %v, want the injected error", err)
	}
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	if !closed {
		t.Fatal("the connection was not closed after the failed send")
	}
}

// TestRejectErrorMalformedPayload covers a PairReject payload that cannot be
// decoded: it is a protocol error, not a rejection.
func TestRejectErrorMalformedPayload(t *testing.T) {
	t.Parallel()

	err := rejectError([]byte{0xff})
	if !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "cannot decode PairReject") {
		t.Fatalf("rejectError(malformed) = %v, want ErrProtocol naming the decode failure", err)
	}
}

// TestPeerRecordedFromPairing checks that a paired dialer's Peer.Recorded holds
// the PairChallenge list in stored order and a paired acceptor's is empty.
func TestPeerRecordedFromPairing(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accS.advertised = []config.AdvertisedAddr{
		relay("z.example:17444", testRelayID),
		direct("b.example:17443"),
		direct("a.example:17443"),
		relay("a.example:17444", testRelayID),
	}
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	if _, _, connectErr, acceptErr := hsPair(t, initP, accP, initTr, "STATIC-KEY", func(ctx context.Context, raw PairConn) error {
		return hsSendHello(raw)
	}); connectErr != nil || acceptErr != nil {
		t.Fatalf("pairing: Connect=%v Accept=%v", connectErr, acceptErr)
	}
	want := []string{
		accS.advertised[0].Addr,
		accS.advertised[1].Addr,
		accS.advertised[2].Addr,
		accS.advertised[3].Addr,
	}
	dialer, ok := initP.Peer(accP.Fingerprint())
	if !ok {
		t.Fatal("the dialer peer is missing")
	}
	if !slices.Equal(dialer.Recorded, want) {
		t.Fatalf("dialer Peer.Recorded = %v, want PairChallenge order %v", dialer.Recorded, want)
	}
	acceptor, ok := accP.Peer(initP.Fingerprint())
	if !ok {
		t.Fatal("the acceptor peer is missing")
	}
	if len(acceptor.Recorded) != 0 {
		t.Fatalf("acceptor Peer.Recorded = %v, want empty", acceptor.Recorded)
	}
}

// TestStoredFormatsOfPairingCommits checks that the initiator and acceptor
// commits write peers.json and peers-observed.json with exactly the members of
// the stored formats.
func TestStoredFormatsOfPairingCommits(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accS.advertised = []config.AdvertisedAddr{direct("192.0.2.10:17443")}
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)
	accFP := accP.identity.fingerprint()
	initFP := initP.Fingerprint()

	if _, _, connectErr, acceptErr := hsPair(t, initP, accP, initTr, "STATIC-KEY", func(ctx context.Context, raw PairConn) error {
		return hsSendHello(raw)
	}); connectErr != nil || acceptErr != nil {
		t.Fatalf("pairing: Connect=%v Accept=%v", connectErr, acceptErr)
	}

	readRecord := func(path string) map[string]json.RawMessage {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		doc := decodeJSONMap(t, data)
		var records []map[string]json.RawMessage
		if err := json.Unmarshal(doc["peers"], &records); err != nil {
			t.Fatalf("decode %s peers: %v", path, err)
		}
		if len(records) != 1 {
			t.Fatalf("%s records = %d, want 1", path, len(records))
		}
		return records[0]
	}
	readState := func(path string) (int, map[string]json.RawMessage) {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		var doc struct {
			Format int                          `json:"format"`
			Peers  []map[string]json.RawMessage `json:"peers"`
		}
		if err := json.Unmarshal(data, &doc); err != nil {
			t.Fatalf("decode %s: %v", path, err)
		}
		if len(doc.Peers) != 1 {
			t.Fatalf("%s records = %d, want 1", path, len(doc.Peers))
		}
		return doc.Format, doc.Peers[0]
	}

	initPeersPath := filepath.Join(initS.dataDir, peersFileName)
	initRec := readRecord(initPeersPath)
	requireKeys(t, initRec, "fingerprint", "public_key", "role", "paired_at", "alias_when_added", "addresses")
	if string(initRec["role"]) != `"dialer"` {
		t.Fatalf("initiator role = %s, want dialer", initRec["role"])
	}
	if string(initRec["alias_when_added"]) != `"beta"` {
		t.Fatalf("initiator alias_when_added = %s, want beta", initRec["alias_when_added"])
	}
	if string(initRec["fingerprint"]) != `"`+accFP.String()+`"` {
		t.Fatalf("initiator peer fingerprint = %s, want %s", initRec["fingerprint"], accFP)
	}
	var initAddrs map[string]json.RawMessage
	if err := json.Unmarshal(initRec["addresses"], &initAddrs); err != nil {
		t.Fatalf("decode initiator addresses: %v", err)
	}
	requireKeys(t, initAddrs, "pairing", "recorded")
	if string(initAddrs["pairing"]) != `"127.0.0.1:17443"` {
		t.Fatalf("initiator pairing address = %s, want 127.0.0.1:17443", initAddrs["pairing"])
	}
	var recorded []map[string]string
	if err := json.Unmarshal(initAddrs["recorded"], &recorded); err != nil {
		t.Fatalf("decode recorded: %v", err)
	}
	if len(recorded) != 1 || recorded[0]["kind"] != "direct" || recorded[0]["addr"] != "192.0.2.10:17443" {
		t.Fatalf("initiator recorded = %v, want the advertised address", recorded)
	}

	initFormat, initObs := readState(filepath.Join(initS.stateDir, peersObservedFileName))
	if initFormat != 1 {
		t.Fatalf("initiator observations format = %d, want 1", initFormat)
	}
	requireKeys(t, initObs, "fingerprint", "alias", "peer", "card", "last_connected")
	if string(initObs["alias"]) != `"beta"` {
		t.Fatalf("initiator observed alias = %s, want beta", initObs["alias"])
	}
	var obsPeer []map[string]string
	if err := json.Unmarshal(initObs["peer"], &obsPeer); err != nil {
		t.Fatalf("decode observed peer list: %v", err)
	}
	if len(obsPeer) != 1 || obsPeer[0]["addr"] != "192.0.2.10:17443" {
		t.Fatalf("initiator observed peer list = %v, want the adopted list", obsPeer)
	}
	if string(initObs["card"]) != `[]` {
		t.Fatalf("initiator observed card list = %s, want []", initObs["card"])
	}
	if string(initObs["last_connected"]) != `"127.0.0.1:17443"` {
		t.Fatalf("initiator last connected = %s, want 127.0.0.1:17443", initObs["last_connected"])
	}

	accRec := readRecord(filepath.Join(accS.dataDir, peersFileName))
	requireKeys(t, accRec, "fingerprint", "public_key", "role", "paired_at", "alias_when_added")
	if string(accRec["role"]) != `"acceptor"` {
		t.Fatalf("acceptor role = %s, want acceptor", accRec["role"])
	}
	if string(accRec["alias_when_added"]) != `"alpha"` {
		t.Fatalf("acceptor alias_when_added = %s, want alpha", accRec["alias_when_added"])
	}
	if string(accRec["fingerprint"]) != `"`+initFP.String()+`"` {
		t.Fatalf("acceptor peer fingerprint = %s, want %s", accRec["fingerprint"], initFP)
	}
	accFormat, accObs := readState(filepath.Join(accS.stateDir, peersObservedFileName))
	if accFormat != 1 {
		t.Fatalf("acceptor observations format = %d, want 1", accFormat)
	}
	requireKeys(t, accObs, "fingerprint", "alias", "peer", "card", "last_connected")
	if string(accObs["alias"]) != `"alpha"` {
		t.Fatalf("acceptor observed alias = %s, want alpha", accObs["alias"])
	}
	if string(accObs["peer"]) != `[]` || string(accObs["card"]) != `[]` || string(accObs["last_connected"]) != `""` {
		t.Fatalf("acceptor observations = peer %s card %s last %s, want empty lists and empty last", accObs["peer"], accObs["card"], accObs["last_connected"])
	}
}

// TestAliasWhenAddedRecordedByPairing checks that a pairing records each side's
// alias in the other side's peers.json as alias_when_added, that pairing again
// replaces it or removes it when the new alias fails the alias rules, and that
// an alias that fails the alias rules is not recorded while the observed alias
// is its normalized form.
func TestAliasWhenAddedRecordedByPairing(t *testing.T) {
	t.Run("each side records the other alias", func(t *testing.T) {
		clk := newHSClock()
		initS := newHSSettings(t)
		initS.alias = "alpha"
		accS := newHSSettings(t)
		accS.alias = "beta"
		accS.staticKey = "STATIC-KEY"
		initTr := &hsTransport{}
		initP := hsNewPairing(t, initS, initTr, clk)
		accP := hsNewPairing(t, accS, &hsTransport{}, clk)
		if _, _, connectErr, acceptErr := hsPair(t, initP, accP, initTr, "STATIC-KEY", func(ctx context.Context, raw PairConn) error {
			return hsSendHello(raw)
		}); connectErr != nil || acceptErr != nil {
			t.Fatalf("pairing: Connect=%v Accept=%v", connectErr, acceptErr)
		}
		initRec := readPeerFileRecord(t, filepath.Join(initS.dataDir, peersFileName))
		if string(initRec["alias_when_added"]) != `"beta"` {
			t.Fatalf("initiator alias_when_added = %s, want beta", initRec["alias_when_added"])
		}
		accRec := readPeerFileRecord(t, filepath.Join(accS.dataDir, peersFileName))
		if string(accRec["alias_when_added"]) != `"alpha"` {
			t.Fatalf("acceptor alias_when_added = %s, want alpha", accRec["alias_when_added"])
		}
	})

	t.Run("an alias that fails the alias rules is not recorded", func(t *testing.T) {
		clk := newHSClock()
		initS := newHSSettings(t)
		initS.alias = "bad alias!"
		accS := newHSSettings(t)
		accS.alias = "also bad!"
		accS.staticKey = "STATIC-KEY"
		initTr := &hsTransport{}
		initP := hsNewPairing(t, initS, initTr, clk)
		accP := hsNewPairing(t, accS, &hsTransport{}, clk)
		if _, _, connectErr, acceptErr := hsPair(t, initP, accP, initTr, "STATIC-KEY", func(ctx context.Context, raw PairConn) error {
			return hsSendHello(raw)
		}); connectErr != nil || acceptErr != nil {
			t.Fatalf("pairing: Connect=%v Accept=%v", connectErr, acceptErr)
		}
		if initRec := readPeerFileRecord(t, filepath.Join(initS.dataDir, peersFileName)); initRec["alias_when_added"] != nil {
			t.Fatalf("initiator recorded alias_when_added = %s, want the member absent", initRec["alias_when_added"])
		}
		if accRec := readPeerFileRecord(t, filepath.Join(accS.dataDir, peersFileName)); accRec["alias_when_added"] != nil {
			t.Fatalf("acceptor recorded alias_when_added = %s, want the member absent", accRec["alias_when_added"])
		}
		initObs := readObservedRecord(t, filepath.Join(initS.stateDir, peersObservedFileName), accP.Fingerprint())
		if string(initObs["alias"]) != `"also-bad-"` {
			t.Fatalf("initiator observed alias = %s, want also-bad-", initObs["alias"])
		}
		accObs := readObservedRecord(t, filepath.Join(accS.stateDir, peersObservedFileName), initP.Fingerprint())
		if string(accObs["alias"]) != `"bad-alias-"` {
			t.Fatalf("acceptor observed alias = %s, want bad-alias-", accObs["alias"])
		}
	})

	t.Run("pairing again replaces or removes the recorded alias", func(t *testing.T) {
		clk := newHSClock()
		initS := newHSSettings(t)
		initS.alias = "alpha"
		accS := newHSSettings(t)
		accS.alias = "beta"
		accS.staticKey = "STATIC-KEY"
		initTr := &hsTransport{}
		initP := hsNewPairing(t, initS, initTr, clk)
		accP := hsNewPairing(t, accS, &hsTransport{}, clk)

		pair := func() {
			t.Helper()
			if _, connectErr, acceptErr := pairWithHello(t, initP, accP, initTr, "STATIC-KEY"); connectErr != nil || acceptErr != nil {
				t.Fatalf("pairing: Connect=%v Accept=%v", connectErr, acceptErr)
			}
		}
		assertRecorded := func(initWant, accWant string) {
			t.Helper()
			for _, tc := range []struct {
				side, path, want string
			}{
				{"initiator", filepath.Join(initS.dataDir, peersFileName), initWant},
				{"acceptor", filepath.Join(accS.dataDir, peersFileName), accWant},
			} {
				rec := readPeerFileRecord(t, tc.path)
				if tc.want == "" {
					if rec["alias_when_added"] != nil {
						t.Fatalf("%s alias_when_added = %s, want the member absent", tc.side, rec["alias_when_added"])
					}
					continue
				}
				if string(rec["alias_when_added"]) != `"`+tc.want+`"` {
					t.Fatalf("%s alias_when_added = %s, want %s", tc.side, rec["alias_when_added"], tc.want)
				}
			}
		}

		pair()
		assertRecorded("beta", "alpha")

		setHSAlias(accS, "gamma")
		pair()
		assertRecorded("gamma", "alpha")

		setHSAlias(initS, "delta")
		pair()
		assertRecorded("gamma", "delta")

		setHSAlias(accS, "bad alias!")
		setHSAlias(initS, "also bad!")
		pair()
		assertRecorded("", "")
	})
}
