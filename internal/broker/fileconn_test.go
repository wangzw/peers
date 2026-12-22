package broker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// errSourceEnded ends a test source.
var errSourceEnded = errors.New("test source ended")

// noReadAheadSource yields n records and fails with the invalid_argument
// sentinel if the copy asks for the next one before the sink consumed the
// previous, so it catches read-ahead.
type noReadAheadSource struct {
	n int

	mu       sync.Mutex
	produced int
	consumed int
}

func (s *noReadAheadSource) next() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.produced > s.consumed {
		return nil, errTransferStrayOpen
	}
	if s.produced >= s.n {
		return nil, errSourceEnded
	}
	rec := []byte{byte(s.produced)}
	s.produced++
	return rec, nil
}

func (s *noReadAheadSource) consumedOne() {
	s.mu.Lock()
	s.consumed++
	s.mu.Unlock()
}

type recordingSink struct {
	mu  sync.Mutex
	got [][]byte
	src interface{ consumedOne() }
}

func (s *recordingSink) put(b []byte) error {
	s.mu.Lock()
	s.got = append(s.got, append([]byte(nil), b...))
	s.mu.Unlock()
	if s.src != nil {
		s.src.consumedOne()
	}
	return nil
}

func (s *recordingSink) records() [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([][]byte(nil), s.got...)
}

// blockingSource blocks until stop closes.
type blockingSource struct{ stop chan struct{} }

func (s *blockingSource) next() ([]byte, error) {
	<-s.stop
	return nil, io.EOF
}

// strayOpenSource repeats the stream's open.
type strayOpenSource struct{}

func (strayOpenSource) next() ([]byte, error) { return nil, errTransferStrayOpen }

// oneSource yields a single record and then ends.
type oneSource struct {
	rec  []byte
	done bool
}

func (s *oneSource) next() ([]byte, error) {
	if s.done {
		return nil, errSourceEnded
	}
	s.done = true
	return s.rec, nil
}

func fastMeter() *fileMeter {
	return newFileMeter(func() float64 { return 1 << 30 }, 1)
}

// TestFileConnForwardPassesRecordsOneToOne checks that a direction forwards
// each record once, in order, and never reads the next before writing the
// previous.
func TestFileConnForwardPassesRecordsOneToOne(t *testing.T) {
	src := &noReadAheadSource{n: 5}
	sink := &recordingSink{src: src}
	c := newFileCopy(SystemClock(), nil, nil)
	err := c.run([]fileDirection{{src: src, dst: sink, meter: fastMeter()}})
	if detail := errorDetailOf(t, err); detail.Code != localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST {
		t.Fatalf("end = %v, want connection_lost; invalid_argument means the copy read ahead", detail.Code)
	}
	got := sink.records()
	if len(got) != 5 {
		t.Fatalf("records = %d, want 5", len(got))
	}
	for i, rec := range got {
		if len(rec) != 1 || rec[0] != byte(i) {
			t.Fatalf("record %d = %v, want %d", i, rec, i)
		}
	}
}

// TestFileConnForwardRejectsStrayOpen checks that a second open ends the stream
// invalid_argument.
func TestFileConnForwardRejectsStrayOpen(t *testing.T) {
	c := newFileCopy(SystemClock(), nil, nil)
	err := c.run([]fileDirection{{src: strayOpenSource{}, dst: &recordingSink{}, meter: fastMeter()}})
	if detail := errorDetailOf(t, err); detail.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("end = %v, want invalid_argument", detail.Code)
	}
}

// TestFileConnForwardRejectsOversizeRecord checks that a record over
// link.MaxDataRecord ends the stream invalid_argument without being written.
func TestFileConnForwardRejectsOversizeRecord(t *testing.T) {
	sink := &recordingSink{}
	c := newFileCopy(SystemClock(), nil, nil)
	err := c.run([]fileDirection{{
		src:   &oneSource{rec: make([]byte, link.MaxDataRecord+1)},
		dst:   sink,
		meter: fastMeter(),
	}})
	if detail := errorDetailOf(t, err); detail.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("end = %v, want invalid_argument", detail.Code)
	}
	if len(sink.records()) != 0 {
		t.Fatal("an oversize record was written")
	}
}

// TestFileConnIdleClosesAt120Seconds checks that a transfer with no record is
// closed at 120 seconds and not before.
func TestFileConnIdleClosesAt120Seconds(t *testing.T) {
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	src := &blockingSource{stop: make(chan struct{})}
	c := newFileCopy(clock, nil, func() { close(src.stop) })
	before := clock.createdTimers()
	done := make(chan error, 1)
	go func() { done <- c.run([]fileDirection{{src: src, dst: &recordingSink{}, meter: fastMeter()}}) }()

	waitForNewTimer(t, clock, before)
	clock.Advance(119 * time.Second)
	select {
	case err := <-done:
		t.Fatalf("the transfer ended after 119s with %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	clock.Advance(time.Second)
	select {
	case err := <-done:
		if detail := errorDetailOf(t, err); detail.Code != localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST {
			t.Fatalf("end = %v, want connection_lost", detail.Code)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the transfer did not end at 120s")
	}
}

// TestFileConnOpenErrorMapping checks each error a file-transfer connection
// open returns maps to its stream code.
func TestFileConnOpenErrorMapping(t *testing.T) {
	b := &Broker{}
	cases := []struct {
		name string
		err  error
		want localpb.ErrorCode
	}{
		{"not established", link.ErrNotEstablished, localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE},
		{"path failed", errors.New("dial: connection refused"), localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE},
		{"attempts used up", link.ErrDataRateLimited, localpb.ErrorCode_ERROR_CODE_BUSY},
		{"refused", &link.DataRefusedError{Reason: link.DataRefused}, localpb.ErrorCode_ERROR_CODE_REFUSED},
		{"busy", &link.DataRefusedError{Reason: link.DataBusy}, localpb.ErrorCode_ERROR_CODE_BUSY},
		{"relay file cap", &relayclient.Error{Reason: relayclient.FileConnectionsFull}, localpb.ErrorCode_ERROR_CODE_BUSY},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := b.fileOpenError(tc.err); got.Code != tc.want {
				t.Fatalf("code = %v, want %v", got.Code, tc.want)
			}
		})
	}
}

// TestFileConnPathNames checks the run log and wire names of a connection's
// path.
func TestFileConnPathNames(t *testing.T) {
	if filePathName("") != "direct" || filePathName("relay.example:443") != "relayed" {
		t.Fatal("filePathName named a path wrongly")
	}
	if transferPathOf("") != localpb.TransferPath_TRANSFER_PATH_DIRECT ||
		transferPathOf("relay.example:443") != localpb.TransferPath_TRANSFER_PATH_RELAYED {
		t.Fatal("transferPathOf named a path wrongly")
	}
}

// fakeDataConn is a peer's file-transfer connection a test drives.
type fakeDataConn struct {
	peer    pairing.Fingerprint
	offerID string
	via     string

	mu     sync.Mutex
	sent   [][]byte
	recv   chan []byte
	closed sync.Once
}

func newFakeDataConn(peer pairing.Fingerprint, offerID, via string) *fakeDataConn {
	return &fakeDataConn{peer: peer, offerID: offerID, via: via, recv: make(chan []byte, 8)}
}

func (c *fakeDataConn) Peer() pairing.Fingerprint { return c.peer }
func (c *fakeDataConn) OfferID() string           { return c.offerID }
func (c *fakeDataConn) Via() string               { return c.via }

func (c *fakeDataConn) Recv() ([]byte, error) {
	b, ok := <-c.recv
	if !ok {
		return nil, io.EOF
	}
	return b, nil
}

func (c *fakeDataConn) Send(b []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent = append(c.sent, append([]byte(nil), b...))
	return nil
}

func (c *fakeDataConn) Close() error {
	c.closed.Do(func() { close(c.recv) })
	return nil
}

// fakeTransferStream records what a transfer writes to its stream, so a test can
// assert that a join point sent nothing.
type fakeTransferStream struct {
	grpc.ServerStream
	sent   []*localpb.TransferDown
	onSend func(*localpb.TransferDown)
}

func (s *fakeTransferStream) Send(m *localpb.TransferDown) error {
	if s.onSend != nil {
		s.onSend(m)
	}
	s.sent = append(s.sent, m)
	return nil
}

func (s *fakeTransferStream) Recv() (*localpb.TransferUp, error) { return nil, io.EOF }

// TestFileTransferPathRecordedBeforeOpened checks that the entry holds the
// transfer's path before the Broker sends TransferOpened, for a peer transfer
// and a local splice alike.
func TestFileTransferPathRecordedBeforeOpened(t *testing.T) {
	t.Run("peer", func(t *testing.T) {
		tb := newTransferBroker(t)
		entry := acceptPeerEntry(t, tb.b, offerSide(fp(7).String()), outgoing, "agent-a", "a@peer", "b@peer", transferTestOffer)
		sends := 0
		stream := &fakeTransferStream{onSend: func(m *localpb.TransferDown) {
			sends++
			if m.GetOpened() == nil {
				t.Fatalf("sent %T, want TransferOpened", m.GetMsg())
			}
			if path := entryPath(tb.b, entry.key); path != "direct" {
				t.Fatalf("path at TransferOpened = %q, want direct", path)
			}
		}}
		_ = tb.b.runPeerTransfer(stream, entry, newFakeDataConn(fp(7), transferTestOffer, ""))
		if sends != 1 {
			t.Fatalf("TransferOpened sent %d times, want once", sends)
		}
	})
	t.Run("local", func(t *testing.T) {
		tb := newTransferBroker(t)
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		admitLocalPair(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, transferTestOffer)
		outKey := offerKey{side: localOfferSide, sender: string(a.id), offerID: transferTestOffer, dir: outgoing}
		inKey := offerKey{side: localOfferSide, sender: string(a.id), offerID: transferTestOffer, dir: incoming}
		var outEntry, inEntry *offerEntry
		tb.b.offers.mu.Lock()
		if e := tb.b.offers.entries[outKey]; e != nil {
			outEntry = snapshotEntry(e)
		}
		if e := tb.b.offers.entries[inKey]; e != nil {
			inEntry = snapshotEntry(e)
		}
		tb.b.offers.mu.Unlock()
		if outEntry == nil || inEntry == nil {
			t.Fatal("the local entries were not admitted")
		}
		sends := 0
		onSend := func(m *localpb.TransferDown) {
			sends++
			if m.GetOpened() == nil {
				t.Fatalf("sent %T, want TransferOpened", m.GetMsg())
			}
			if path := entryPath(tb.b, outKey); path != "local" {
				t.Fatalf("outgoing path at TransferOpened = %q, want local", path)
			}
			if path := entryPath(tb.b, inKey); path != "local" {
				t.Fatalf("incoming path at TransferOpened = %q, want local", path)
			}
		}
		senderEnd := newLocalEnd(outEntry, &fakeTransferStream{onSend: onSend})
		receiverEnd := newLocalEnd(inEntry, &fakeTransferStream{onSend: onSend})
		_ = tb.b.spliceLocal(senderEnd, receiverEnd)
		if sends != 2 {
			t.Fatalf("TransferOpened sent %d times, want twice", sends)
		}
	})
}

// peerAddress records a visible remote member and returns its full unique
// address.
func peerAddress(t *testing.T, tb *testBroker, fp pairing.Fingerprint, name, ref string) string {
	t.Helper()
	tb.topics.SetRemote([32]byte(fp),
		[]Member{{Name: name, Ref: ref}},
		map[string][]string{name: {"file-transfer-test"}})
	return FormatUniqueFull(name, ref, [32]byte(fp))
}

func acceptPeerEntry(t *testing.T, b *Broker, side offerSide, dir offerDir, local AgentID, localAddress, other, offerID string) *offerEntry {
	t.Helper()
	if addr, err := ParseAddress(other); err == nil && validRef(addr.Ref) {
		if fp, ok := parseOfferSide(side); ok {
			other = FormatUniqueFull(addr.Name, addr.Ref, [32]byte(fp))
		}
	}
	now := b.deps.Clock.Now()
	e := offerEntry{
		key:            offerKey{side: side, sender: string(local), offerID: offerID, dir: dir},
		local:          local,
		localAddress:   localAddress,
		accountKey:     1,
		other:          other,
		delivery:       "channel",
		size:           1,
		state:          offerStateAccepted,
		offeredAt:      now,
		acceptedAt:     now,
		lastToReceiver: now,
		offersUntil:    now.Add(time.Hour),
	}
	if err := b.offers.admit(e, now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	return &e
}

// TestFileConnHandleDataOpenRefusesUnknownOffer checks that a peer's connection
// for an offer the table does not hold is refused and audited with no target.
func TestFileConnHandleDataOpenRefusesUnknownOffer(t *testing.T) {
	tb := newTransferBroker(t)
	dc := newFakeDataConn(fp(7), transferTestOffer, "")
	if err := tb.b.handleDataOpen(context.Background(), dc); err == nil {
		t.Fatal("the unknown offer was admitted")
	}
	events := auditsOf(tb.cfg, config.EventFileTransferRefused)
	if len(events) != 1 {
		t.Fatalf("records = %d, want 1", len(events))
	}
	if events[0].Peer == nil || events[0].Peer.Fingerprint != fp(7) {
		t.Fatalf("peer = %+v, want fp(7)", events[0].Peer)
	}
	if events[0].Target != nil {
		t.Fatalf("target = %+v, want none", events[0].Target)
	}
}

// TestFileConnHandleDataOpenWaitsForStream checks that an accepted offer whose
// stream does not open within the handler's context is refused and names the
// local agent.
func TestFileConnHandleDataOpenWaitsForStream(t *testing.T) {
	tb := newTransferBroker(t)
	acceptPeerEntry(t, tb.b, offerSide(fp(7).String()), incoming, "agent-b", "b@peer", "a@peer", transferTestOffer)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	dc := newFakeDataConn(fp(7), transferTestOffer, "")
	if err := tb.b.handleDataOpen(ctx, dc); err == nil {
		t.Fatal("the connection was admitted without a stream")
	}
	events := auditsOf(tb.cfg, config.EventFileTransferRefused)
	if len(events) != 1 || events[0].Target == nil || events[0].Target.Address != "b@peer" {
		t.Fatalf("records = %+v, want one naming the local agent", events)
	}
}

// TestFileConnHandleDataOpenDeliversToStream checks that the decision reserves
// the waiting stream and the accepted callback delivers the connection to it.
func TestFileConnHandleDataOpenDeliversToStream(t *testing.T) {
	tb := newTransferBroker(t)
	entry := acceptPeerEntry(t, tb.b, offerSide(fp(7).String()), incoming, "agent-b", "b@peer", "a@peer", transferTestOffer)
	key := peerJoinKey{side: offerSide(fp(7).String()), offerID: transferTestOffer}
	if _, ok := tb.b.offers.transfers.publishPeer(key, entry.local, entry.other); !ok {
		t.Fatal("publishPeer failed")
	}

	dc := newFakeDataConn(fp(7), transferTestOffer, "")
	if err := tb.b.handleDataOpen(context.Background(), dc); err != nil {
		t.Fatalf("handleDataOpen: %v", err)
	}
	// The decision wrote nothing to the connection; the accepted callback
	// delivers it.
	if got := tb.b.offers.transfers.deliverPeer(key, dc, true); !got {
		t.Fatal("deliverPeer found no reservation")
	}
	deadline := make(chan struct{})
	close(deadline)
	tb.b.offers.transfers.mu.Lock()
	slot := tb.b.offers.transfers.peers[key]
	tb.b.offers.transfers.mu.Unlock()
	conn, outcome := tb.b.offers.transfers.takePeer(context.Background(), deadline, key, slot)
	if outcome != peerTaken || conn != dc {
		t.Fatalf("takePeer = %v, %v, want the delivered connection", conn, outcome)
	}
}

// openDataPeerLinks adds an OpenData call to the fake peer links, so a test can
// see whether beginPeerTransfer chose to open or to wait.
type openDataPeerLinks struct {
	*fakePeerLinks
	openDataFn func(ctx context.Context, peer pairing.Fingerprint, offerID string) (link.DataConn, error)
}

func (f *openDataPeerLinks) OpenData(ctx context.Context, peer pairing.Fingerprint, offerID string) (link.DataConn, error) {
	return f.openDataFn(ctx, peer, offerID)
}

// TestFileConnBeginPeerTransferChoosesByOpenedHere checks that the peer's
// OpenedHere chooses whether the Broker opens the file-transfer connection or
// waits, whichever the pair's role and whichever way the file flows.
func TestFileConnBeginPeerTransferChoosesByOpenedHere(t *testing.T) {
	peerFP := fp(7)
	t.Run("opened here opens for both directions", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			dir  offerDir
		}{
			{"outgoing", outgoing},
			{"incoming", incoming},
		} {
			t.Run(tc.name, func(t *testing.T) {
				calls := make(chan string, 1)
				links := &openDataPeerLinks{
					fakePeerLinks: &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
						peerFP: {Phase: LinkEstablished, OpenedHere: true},
					}},
					openDataFn: func(_ context.Context, peer pairing.Fingerprint, offerID string) (link.DataConn, error) {
						if peer != peerFP {
							t.Errorf("OpenData peer = %s, want %s", peer, peerFP)
						}
						calls <- offerID
						return nil, errors.New("open data called")
					},
				}
				tb := newTransferBroker(t, func(d *Deps) {
					// The pairing role is the acceptor, the role that used to wait.
					d.Pairing = &fakePairing{peers: []pairing.Peer{{Fingerprint: peerFP, Role: pairing.RoleAcceptor}}, fingerprint: fp(0x0a)}
					d.PeerLinks = links
				})
				entry := acceptPeerEntry(t, tb.b, offerSide(peerFP.String()), tc.dir, "agent-a", "a@peer", "b@peer", transferTestOffer)
				err := tb.b.beginPeerTransfer(context.Background(), nil, entry)
				if err == nil || !strings.Contains(err.Error(), "open data called") {
					t.Fatalf("beginPeerTransfer = %v, want the OpenData error", err)
				}
				select {
				case got := <-calls:
					if got != transferTestOffer {
						t.Fatalf("OpenData offer = %q, want %q", got, transferTestOffer)
					}
				default:
					t.Fatal("beginPeerTransfer did not call OpenData")
				}
			})
		}
	})

	t.Run("opened here but OpenData reports ErrNotOpener waits", func(t *testing.T) {
		called := false
		links := &openDataPeerLinks{
			fakePeerLinks: &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
				peerFP: {Phase: LinkEstablished, OpenedHere: true},
			}},
			openDataFn: func(context.Context, pairing.Fingerprint, string) (link.DataConn, error) {
				called = true
				return nil, link.ErrNotOpener
			},
		}
		tb := newTransferBroker(t, func(d *Deps) {
			d.Pairing = &fakePairing{peers: []pairing.Peer{{Fingerprint: peerFP, Role: pairing.RoleAcceptor}}, fingerprint: fp(0x0a)}
			d.PeerLinks = links
		})
		entry := acceptPeerEntry(t, tb.b, offerSide(peerFP.String()), outgoing, "agent-a", "a@peer", "b@peer", transferTestOffer)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := tb.b.beginPeerTransfer(ctx, nil, entry)
		if code := status.Code(err); code != codes.Unavailable {
			t.Fatalf("beginPeerTransfer = %v, code %v, want Unavailable", err, code)
		}
		if !called {
			t.Fatal("beginPeerTransfer did not call OpenData")
		}
		if err == nil || strings.Contains(err.Error(), "opening the file-transfer connection failed") {
			t.Fatalf("beginPeerTransfer error = %v, want the wait path rather than the OpenData failure", err)
		}
		assertRegistryEmpty(t, tb.b)
	})

	t.Run("opened by peer waits without OpenData", func(t *testing.T) {
		called := false
		links := &openDataPeerLinks{
			fakePeerLinks: &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
				peerFP: {Phase: LinkEstablished, OpenedHere: false},
			}},
			openDataFn: func(context.Context, pairing.Fingerprint, string) (link.DataConn, error) {
				called = true
				return nil, errors.New("unexpected OpenData")
			},
		}
		tb := newTransferBroker(t, func(d *Deps) {
			// The pairing role is the dialer, the role that used to open.
			d.Pairing = &fakePairing{peers: []pairing.Peer{{Fingerprint: peerFP, Role: pairing.RoleDialer}}, fingerprint: fp(0x0a)}
			d.PeerLinks = links
		})
		entry := acceptPeerEntry(t, tb.b, offerSide(peerFP.String()), outgoing, "agent-a", "a@peer", "b@peer", transferTestOffer)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := tb.b.beginPeerTransfer(ctx, nil, entry)
		if code := status.Code(err); code != codes.Unavailable {
			t.Fatalf("beginPeerTransfer = %v, code %v, want Unavailable", err, code)
		}
		if called {
			t.Fatal("beginPeerTransfer called OpenData while the peer opened the link")
		}
		assertRegistryEmpty(t, tb.b)
	})
}

// TestFileConnPeerRecordsFlowDirect checks the peer path end to end over a real
// link: both directions' records pass one to one, TransferOpened names the
// direct path, and the acceptor sends at once on TransferOpened without a
// record ever preceding KindDataAccept.
func TestFileConnPeerRecordsFlowDirect(t *testing.T) {
	t.Run("dialer sends", func(t *testing.T) { testPeerRecordsFlow(t, true, false, false) })
	// The acceptor writing first is the order that can race KindDataAccept, so
	// it runs repeatedly.
	t.Run("acceptor sends", func(t *testing.T) {
		for i := 0; i < 10; i++ {
			testPeerRecordsFlow(t, false, false, false)
		}
	})
	t.Run("other end lost", func(t *testing.T) { testPeerRecordsFlow(t, true, true, false) })
	t.Run("entry ends", func(t *testing.T) { testPeerRecordsFlow(t, true, false, true) })
}

func testPeerRecordsFlow(t *testing.T, senderIsDialer, lost, entryEnd bool) {
	t.Helper()
	dl, al, dp, ap := newLinkedPair(t)
	defer dl.Close()
	defer al.Close()

	dialerTB := newTransferBroker(t, func(d *Deps) {
		d.Pairing = &fakePairing{
			peers:       []pairing.Peer{{Fingerprint: ap.Fingerprint(), Role: pairing.RoleDialer, Alias: "acceptor"}},
			fingerprint: dp.Fingerprint(),
		}
		d.PeerLinks = peerLinkAdapter{l: dl}
	})
	acceptorTB := newTransferBroker(t, func(d *Deps) {
		d.Pairing = &fakePairing{
			peers:       []pairing.Peer{{Fingerprint: dp.Fingerprint(), Role: pairing.RoleAcceptor, Alias: "dialer"}},
			fingerprint: ap.Fingerprint(),
		}
		d.PeerLinks = peerLinkAdapter{l: al}
	})
	dialerTB.cfg.setValue("files.bandwidth", config.Value{Kind: config.KindInt, Int: 1 << 20})
	dialerTB.cfg.setValue("link.dial_timeout", config.Value{Kind: config.KindDuration, Duration: 5 * time.Second})
	acceptorTB.cfg.setValue("files.bandwidth", config.Value{Kind: config.KindInt, Int: 1 << 20})
	acceptorTB.cfg.setValue("link.dial_timeout", config.Value{Kind: config.KindDuration, Duration: 5 * time.Second})

	dl.HandleDataOpen(dialerTB.b.handleDataOpen)
	dl.HandleDataAccepted(dialerTB.b.deliverAcceptedData)
	al.HandleDataOpen(acceptorTB.b.handleDataOpen)
	al.HandleDataAccepted(acceptorTB.b.deliverAcceptedData)

	a := registerAgentAs(t, dialerTB, nil, "alice")
	b := registerAgentAs(t, acceptorTB, nil, "bob")
	setRemote := func(tb *testBroker, peerFP pairing.Fingerprint, name, unique string) {
		addr, err := ParseAddress(unique)
		if err != nil {
			t.Fatalf("ParseAddress(%q): %v", unique, err)
		}
		tb.topics.SetRemote([32]byte(peerFP),
			[]Member{{Name: name, Ref: addr.Ref}},
			map[string][]string{name: {"file-transfer-test"}})
	}
	setRemote(dialerTB, ap.Fingerprint(), "bob", b.uniqueAddress)
	setRemote(acceptorTB, dp.Fingerprint(), "alice", a.uniqueAddress)

	// The sender's Broker holds an outgoing entry; the receiver's holds an
	// incoming one.
	senderTB, receiverTB := dialerTB, acceptorTB
	sender, receiver := a, b
	senderSide, receiverSide := offerSide(ap.Fingerprint().String()), offerSide(dp.Fingerprint().String())
	senderDir, receiverDir := outgoing, incoming
	if !senderIsDialer {
		senderTB, receiverTB = acceptorTB, dialerTB
		sender, receiver = b, a
		senderSide, receiverSide = offerSide(dp.Fingerprint().String()), offerSide(ap.Fingerprint().String())
	}
	senderKey := offerKey{side: senderSide, sender: string(sender.id), offerID: transferTestOffer, dir: senderDir}
	receiverKey := offerKey{side: receiverSide, sender: string(receiver.id), offerID: transferTestOffer, dir: receiverDir}
	acceptPeerEntry(t, senderTB.b, senderSide, senderDir, sender.id, sender.uniqueAddress, receiver.uniqueAddress, transferTestOffer)
	acceptPeerEntry(t, receiverTB.b, receiverSide, receiverDir, receiver.id, receiver.uniqueAddress, sender.uniqueAddress, transferTestOffer)

	// Open the receiver's stream first, so the acceptor's handler finds it.
	receiverStream, receiverCancel := startTransfer(t, receiverTB.client, transferOpen(string(receiver.id), transferTestOffer, sender.uniqueAddress))
	senderStream, senderCancel := startTransfer(t, senderTB.client, transferOpen(string(sender.id), transferTestOffer, receiver.uniqueAddress))

	if got := recvTransferOpened(t, senderStream); got != localpb.TransferPath_TRANSFER_PATH_DIRECT {
		t.Fatalf("sender path = %v, want direct", got)
	}
	if got := recvTransferOpened(t, receiverStream); got != localpb.TransferPath_TRANSFER_PATH_DIRECT {
		t.Fatalf("receiver path = %v, want direct", got)
	}
	if path := entryPath(senderTB.b, senderKey); path != "direct" {
		t.Fatalf("sender entry path = %q, want direct", path)
	}
	if path := entryPath(receiverTB.b, receiverKey); path != "direct" {
		t.Fatalf("receiver entry path = %q, want direct", path)
	}

	if entryEnd {
		senderTB.b.offers.endAgent(sender.id, senderTB.clock.Now())
		assertStreamsEndGRPC(t, senderStream, receiverStream, codes.Unavailable)
		assertRegistryEmpty(t, senderTB.b)
		assertRegistryEmpty(t, receiverTB.b)
		return
	}

	if lost {
		senderCancel()
		if _, err := receiverStream.Recv(); err == nil {
			t.Fatal("the receiver's stream carried a message after the sender ended")
		} else if detail := errorDetailOf(t, err); detail.Code != localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST {
			t.Fatalf("receiver code = %v, want connection_lost", detail.Code)
		}
		receiverCancel()
		assertRegistryEmpty(t, senderTB.b)
		assertRegistryEmpty(t, receiverTB.b)
		return
	}

	if err := senderStream.Send(transferRecord([]byte("content"))); err != nil {
		t.Fatalf("send content: %v", err)
	}
	if got := recvTransferRecord(t, receiverStream); string(got) != "content" {
		t.Fatalf("receiver got %q, want content", got)
	}
	if err := receiverStream.Send(transferRecord([]byte("ack"))); err != nil {
		t.Fatalf("send ack: %v", err)
	}
	if got := recvTransferRecord(t, senderStream); string(got) != "ack" {
		t.Fatalf("sender got %q, want ack", got)
	}
	assertRegistryEmpty(t, senderTB.b)
	assertRegistryEmpty(t, receiverTB.b)
}

func recvTransferOpened(t *testing.T, stream localpb.Local_TransferClient) localpb.TransferPath {
	t.Helper()
	down, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	if down.GetOpened() == nil {
		t.Fatalf("first message = %T, want TransferOpened", down.GetMsg())
	}
	return down.GetOpened().GetPath()
}

func recvTransferRecord(t *testing.T, stream localpb.Local_TransferClient) []byte {
	t.Helper()
	down, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	if down.GetOpened() != nil {
		t.Fatalf("got TransferOpened, want a record")
	}
	return down.GetRecord()
}

// newLinkedPair builds two links paired directly over loopback: the dialer first
// in the result, then the acceptor.
func newLinkedPair(t *testing.T) (dialer, acceptor *link.Link, dialerPeers, acceptorPeers *linktest.FakePeers) {
	t.Helper()
	dialerPeers = linktest.NewFakePeers(t)
	acceptorPeers = linktest.NewFakePeers(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	acceptor, err := link.New(link.Options{
		Peers:    acceptorPeers,
		Settings: linktest.NewFakeSettings("acceptor"),
		Clock:    link.RealClock(),
		Logger:   logger,
	})
	if err != nil {
		t.Fatalf("link.New(acceptor): %v", err)
	}
	if err := acceptor.Listen("127.0.0.1:0"); err != nil {
		acceptor.Close()
		t.Fatalf("Listen: %v", err)
	}
	dialer, err = link.New(link.Options{
		Peers:    dialerPeers,
		Settings: linktest.NewFakeSettings("dialer"),
		Clock:    link.RealClock(),
		Logger:   logger,
	})
	if err != nil {
		acceptor.Close()
		t.Fatalf("link.New(dialer): %v", err)
	}
	linktest.Introduce(dialerPeers, acceptorPeers, "dialer", "acceptor", acceptor.Addr().String())
	acceptor.Start()
	dialer.Start()
	waitPaired(t, dialer, acceptor, dialerPeers.Fingerprint(), acceptorPeers.Fingerprint())
	return dialer, acceptor, dialerPeers, acceptorPeers
}

func waitPaired(t *testing.T, dialer, acceptor *link.Link, dialerFP, acceptorFP pairing.Fingerprint) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if dialer.State(acceptorFP).Phase == link.PhaseEstablished &&
			acceptor.State(dialerFP).Phase == link.PhaseEstablished {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("the links did not become established: dialer %+v, acceptor %+v",
		dialer.State(acceptorFP), acceptor.State(dialerFP))
}

// waitForNewTimer waits until the fake clock has created a timer beyond before,
// so a test that advances it does not run before the handler armed its deadline.
func waitForNewTimer(t *testing.T, clock *fakeClock, before int) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for clock.createdTimers() <= before && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if clock.createdTimers() <= before {
		t.Fatal("no timer was armed")
	}
}

func admitLocalPair(t *testing.T, b *Broker, sender, receiver AgentID, senderAddr, receiverAddr, offerID string) {
	t.Helper()
	admitLocalPairSize(t, b, sender, receiver, senderAddr, receiverAddr, offerID, 1)
}

func admitLocalPairSize(t *testing.T, b *Broker, sender, receiver AgentID, senderAddr, receiverAddr, offerID string, size uint64) {
	t.Helper()
	full := func(unique string) string {
		addr, err := ParseAddress(unique)
		if err != nil {
			t.Fatalf("ParseAddress(%q): %v", unique, err)
		}
		fp, ok := b.selfFingerprint()
		if !ok {
			t.Fatal("the test Broker has no fingerprint")
		}
		return FormatUniqueFull(addr.Name, addr.Ref, [32]byte(fp))
	}
	for _, id := range []AgentID{sender, receiver} {
		if err := b.deps.Topics.Join(id, "file-transfer-test"); err != nil {
			t.Fatalf("Join(%s): %v", id, err)
		}
	}
	now := b.deps.Clock.Now()
	base := func(dir offerDir, local AgentID, localAddr, other string, paired AgentID) offerEntry {
		return offerEntry{
			key:            offerKey{side: localOfferSide, sender: string(sender), offerID: offerID, dir: dir},
			local:          local,
			localAddress:   localAddr,
			accountKey:     1,
			other:          other,
			delivery:       "channel",
			size:           size,
			state:          offerStateAccepted,
			offeredAt:      now,
			acceptedAt:     now,
			lastToReceiver: now,
			offersUntil:    now.Add(time.Hour),
			pairedLocal:    paired,
		}
	}
	if err := b.offers.admit(base(outgoing, sender, senderAddr, full(receiverAddr), receiver), now); err != nil {
		t.Fatalf("admit outgoing: %v", err)
	}
	if err := b.offers.admit(base(incoming, receiver, receiverAddr, full(senderAddr), sender), now); err != nil {
		t.Fatalf("admit incoming: %v", err)
	}
}

// endEntryCancelled ends one entry with a cancelled result's end kind, removing it
// and closing its transfer end as Canceled, so a test can hand an already-ended
// entry to a join point.
func endEntryCancelled(t *testing.T, b *Broker, key offerKey, now time.Time) {
	t.Helper()
	b.offers.mu.Lock()
	entry, ok := b.offers.entries[key]
	if !ok {
		b.offers.mu.Unlock()
		t.Fatalf("no entry for %+v", key)
	}
	var finished []finishedTransfer
	b.offers.endLocked(entry, "cancelled", "cancelled", 0, now, &finished, endCancelled)
	b.offers.mu.Unlock()
	b.offers.logAll(finished)
}

type receivedRecord struct {
	rec []byte
	err error
}

// startRecv starts one background Recv on stream.
func startRecv(stream localpb.Local_TransferClient) <-chan receivedRecord {
	ch := make(chan receivedRecord, 1)
	go func() {
		down, err := stream.Recv()
		if err != nil {
			ch <- receivedRecord{err: err}
			return
		}
		ch <- receivedRecord{rec: down.GetRecord()}
	}()
	return ch
}

// TestFileSpliceLocalStreams checks that two local streams of an accepted offer
// are joined, each side gets TransferOpened local, and records pass both ways.
func TestFileSpliceLocalStreams(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	admitLocalPair(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, transferTestOffer)

	aStream := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, b.uniqueAddress))
	bStream := sendTransferUp(t, tb.client, transferOpen(string(b.id), transferTestOffer, a.uniqueAddress))

	if got := recvTransferOpened(t, aStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
		t.Fatalf("sender path = %v, want local", got)
	}
	if got := recvTransferOpened(t, bStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
		t.Fatalf("receiver path = %v, want local", got)
	}
	outKey := offerKey{side: localOfferSide, sender: string(a.id), offerID: transferTestOffer, dir: outgoing}
	inKey := offerKey{side: localOfferSide, sender: string(a.id), offerID: transferTestOffer, dir: incoming}
	if path := entryPath(tb.b, outKey); path != "local" {
		t.Fatalf("sender entry path = %q, want local", path)
	}
	if path := entryPath(tb.b, inKey); path != "local" {
		t.Fatalf("receiver entry path = %q, want local", path)
	}
	if err := aStream.Send(transferRecord([]byte("content"))); err != nil {
		t.Fatalf("send content: %v", err)
	}
	if got := recvTransferRecord(t, bStream); string(got) != "content" {
		t.Fatalf("receiver got %q, want content", got)
	}
	if err := bStream.Send(transferRecord([]byte("ack"))); err != nil {
		t.Fatalf("send ack: %v", err)
	}
	if got := recvTransferRecord(t, aStream); string(got) != "ack" {
		t.Fatalf("sender got %q, want ack", got)
	}
}

// TestFileSpliceReceivingDirectionNotMetered checks that a same-Broker splice
// forwards records with no files.bandwidth wait, even at one byte per second.
func TestFileSpliceReceivingDirectionNotMetered(t *testing.T) {
	tb := newTransferBroker(t)
	tb.cfg.setValue("files.bandwidth", config.Value{Kind: config.KindInt, Int: 1})
	_, _, aStream, bStream := openLocalSplice(t, tb, transferTestOffer)
	const records = 32
	for i := 0; i < records; i++ {
		if err := aStream.Send(transferRecord([]byte{byte(i)})); err != nil {
			t.Fatalf("send record %d: %v", i, err)
		}
	}
	for i := 0; i < records; i++ {
		got := recvTransferRecord(t, bStream)
		if len(got) != 1 || got[0] != byte(i) {
			t.Fatalf("record %d = %v", i, got)
		}
	}
}

// TestFileSplicePartnerTimeout checks that the first stream ends peer_unreachable
// when the other agent never opens its stream.
func TestFileSplicePartnerTimeout(t *testing.T) {
	tb := newTransferBroker(t)
	tb.cfg.setValue("link.dial_timeout", config.Value{Kind: config.KindDuration, Duration: 5 * time.Second})
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	admitLocalPair(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, transferTestOffer)

	before := tb.clock.createdTimers()
	aStream := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, b.uniqueAddress))
	next := startRecv(aStream)
	waitForNewTimer(t, tb.clock, before)
	tb.clock.Advance(14 * time.Second)
	select {
	case got := <-next:
		t.Fatalf("the stream ended after 14s: %v", got.err)
	case <-time.After(20 * time.Millisecond):
	}
	tb.clock.Advance(time.Second)
	select {
	case got := <-next:
		detail := errorDetailOf(t, got.err)
		if detail.Code != localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE {
			t.Fatalf("code = %v, want peer_unreachable", detail.Code)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the stream did not end at the wait's end")
	}
	assertRegistryEmpty(t, tb.b)
}

// TestFileSpliceIdleCloses checks that a joined local transfer closes after 120
// seconds with no record.
func TestFileSpliceIdleCloses(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	// A large file keeps the entry's own deadline beyond the idle window.
	admitLocalPairSize(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, transferTestOffer, 1<<30)

	aStream := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, b.uniqueAddress))
	bStream := sendTransferUp(t, tb.client, transferOpen(string(b.id), transferTestOffer, a.uniqueAddress))
	recvTransferOpened(t, aStream)
	recvTransferOpened(t, bStream)
	if err := aStream.Send(transferRecord([]byte("content"))); err != nil {
		t.Fatalf("send: %v", err)
	}
	recvTransferRecord(t, bStream)

	next := startRecv(aStream)
	tb.clock.Advance(119 * time.Second)
	select {
	case got := <-next:
		t.Fatalf("the transfer ended after 119s: %v", got.err)
	case <-time.After(20 * time.Millisecond):
	}
	tb.clock.Advance(time.Second)
	select {
	case got := <-next:
		detail := errorDetailOf(t, got.err)
		if detail.Code != localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST {
			t.Fatalf("code = %v, want connection_lost", detail.Code)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the transfer did not end at 120s")
	}
}

// TestFileSpliceRejectsSecondOpen checks that a second TransferOpen on a joined
// stream ends it invalid_argument.
func TestFileSpliceRejectsSecondOpen(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	admitLocalPair(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, transferTestOffer)

	aStream := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, b.uniqueAddress))
	bStream := sendTransferUp(t, tb.client, transferOpen(string(b.id), transferTestOffer, a.uniqueAddress))
	recvTransferOpened(t, aStream)
	recvTransferOpened(t, bStream)

	if err := aStream.Send(transferOpen(string(a.id), transferTestOffer, b.uniqueAddress)); err != nil {
		t.Fatalf("send the second open: %v", err)
	}
	if _, err := aStream.Recv(); err == nil {
		t.Fatal("the stream carried a message after a second open")
	} else if detail := errorDetailOf(t, err); detail.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("code = %v, want invalid_argument", detail.Code)
	}
}

// startTransfer opens a Transfer stream and returns its cancel function.
func startTransfer(t *testing.T, client localpb.LocalClient, up *localpb.TransferUp) (localpb.Local_TransferClient, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	stream, err := client.Transfer(ctx)
	if err != nil {
		cancel()
		t.Fatalf("Transfer: %v", err)
	}
	if err := stream.Send(up); err != nil {
		cancel()
		t.Fatalf("send: %v", err)
	}
	return stream, cancel
}

// entryPath returns the recorded run-log path of an entry, or "".
func entryPath(b *Broker, key offerKey) string {
	b.offers.mu.Lock()
	defer b.offers.mu.Unlock()
	if e := b.offers.entries[key]; e != nil {
		return e.path
	}
	return ""
}

// sizes reports how many entries each rendezvous map holds.
func (j *fileJoins) sizes() (peers, published, locals int) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return len(j.peers), len(j.published), len(j.locals)
}

func assertRegistryEmpty(t *testing.T, b *Broker) {
	t.Helper()
	peers, published, locals := b.offers.transfers.sizes()
	if peers != 0 || published != 0 || locals != 0 {
		t.Fatalf("registry holds peers=%d published=%d locals=%d, want all empty", peers, published, locals)
	}
}

func assertStreamEnds(t *testing.T, stream localpb.Local_TransferClient, code localpb.ErrorCode) {
	t.Helper()
	next := startRecv(stream)
	select {
	case got := <-next:
		if got.err == nil {
			t.Fatalf("the stream carried %v, want an end", got.rec)
		}
		if detail := errorDetailOf(t, got.err); detail.Code != code {
			t.Fatalf("code = %v, want %v", detail.Code, code)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the stream did not end")
	}
}

// waitForEntryExpiryTimer waits until the copy has armed its expiry timer at
// key's entry deadline, so advancing the fake clock cannot run between
// armExpiry's Now read and its AfterFunc call.
func waitForEntryExpiryTimer(t *testing.T, tb *testBroker, key offerKey) {
	t.Helper()
	deadline, ok := tb.b.offers.deadlineOf(key)
	if !ok {
		t.Fatalf("entry %+v has no deadline", key)
	}
	tb.clock.WaitTimerAt(t, deadline)
}

// openLocalSplice opens both streams of an accepted local offer and reads each
// side's TransferOpened.
func openLocalSplice(t *testing.T, tb *testBroker, offerID string) (*testAdapter, *testAdapter, localpb.Local_TransferClient, localpb.Local_TransferClient) {
	t.Helper()
	return openLocalSpliceSize(t, tb, offerID, 1)
}

func openLocalSpliceSize(t *testing.T, tb *testBroker, offerID string, size uint64) (*testAdapter, *testAdapter, localpb.Local_TransferClient, localpb.Local_TransferClient) {
	t.Helper()
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	admitLocalPairSize(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, offerID, size)
	aStream := sendTransferUp(t, tb.client, transferOpen(string(a.id), offerID, b.uniqueAddress))
	bStream := sendTransferUp(t, tb.client, transferOpen(string(b.id), offerID, a.uniqueAddress))
	recvTransferOpened(t, aStream)
	recvTransferOpened(t, bStream)
	return a, b, aStream, bStream
}

// TestFileConnRegistryEmptyAfterCancelledHandler checks that a handler whose
// context ends without a waiting stream leaves no rendezvous entry behind.
func TestFileConnRegistryEmptyAfterCancelledHandler(t *testing.T) {
	tb := newTransferBroker(t)
	acceptPeerEntry(t, tb.b, offerSide(fp(7).String()), incoming, "agent-b", "b@peer", "a@peer", transferTestOffer)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = tb.b.handleDataOpen(ctx, newFakeDataConn(fp(7), transferTestOffer, ""))
	assertRegistryEmpty(t, tb.b)
}

// TestFileConnPeerAcceptorWaitTimesOut checks REQ-file-transfer-117: a Broker
// that waits for the peer's connection ends the stream peer_unreachable at
// link.dial_timeout plus ten seconds and not before.
func TestFileConnPeerAcceptorWaitTimesOut(t *testing.T) {
	tb := newTransferBroker(t, func(d *Deps) {
		d.Pairing = &fakePairing{peers: []pairing.Peer{{Fingerprint: fp(7), Role: pairing.RoleAcceptor}}}
		d.PeerLinks = &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
			fp(7): {Phase: LinkEstablished, OpenedHere: false},
		}}
	})
	tb.cfg.setValue("link.dial_timeout", config.Value{Kind: config.KindDuration, Duration: 5 * time.Second})
	a := registerAgentAs(t, tb, nil, "alice")
	other := peerAddress(t, tb, fp(7), "bob", "bbbbbb")
	now := tb.clock.Now()
	admitTransferEntry(t, tb, offerEntry{
		key:            offerKey{side: offerSide(fp(7).String()), sender: string(a.id), offerID: transferTestOffer, dir: outgoing},
		local:          a.id,
		localAddress:   a.uniqueAddress,
		accountKey:     1,
		other:          other,
		delivery:       "channel",
		size:           1,
		state:          offerStateAccepted,
		offeredAt:      now,
		acceptedAt:     now,
		lastToReceiver: now,
		offersUntil:    now.Add(time.Hour),
	})
	before := tb.clock.createdTimers()
	stream := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, other))
	next := startRecv(stream)
	waitForNewTimer(t, tb.clock, before)
	tb.clock.Advance(14 * time.Second)
	select {
	case got := <-next:
		t.Fatalf("the stream ended after 14s: %v", got.err)
	case <-time.After(20 * time.Millisecond):
	}
	tb.clock.Advance(time.Second)
	assertPeerUnreachable(t, next)
	assertRegistryEmpty(t, tb.b)
}

func assertPeerUnreachable(t *testing.T, next <-chan receivedRecord) {
	t.Helper()
	select {
	case got := <-next:
		if got.err == nil {
			t.Fatalf("the stream carried %v, want an end", got.rec)
		}
		if detail := errorDetailOf(t, got.err); detail.Code != localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE {
			t.Fatalf("code = %v, want peer_unreachable", detail.Code)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the stream did not end")
	}
}

// TestFileConnSecondStreamBusy checks that a second stream for the same offer
// and direction is refused with busy.
func TestFileConnSecondStreamBusy(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	admitLocalPair(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, transferTestOffer)
	sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, b.uniqueAddress))
	// Wait until the first stream registered, so the second meets it.
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		if _, _, locals := tb.b.offers.transfers.sizes(); locals == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if _, _, locals := tb.b.offers.transfers.sizes(); locals != 1 {
		t.Fatal("the first stream did not register")
	}
	second := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, b.uniqueAddress))
	detail := transferStreamEnd(t, second)
	if detail.Code != localpb.ErrorCode_ERROR_CODE_BUSY {
		t.Fatalf("code = %v, want busy", detail.Code)
	}
}

// TestFileSpliceEntryEndsTransfer checks that a joined transfer ends when its
// offer entry ends through a cancel, an unregister or expiry.
func TestFileSpliceEntryEndsTransfer(t *testing.T) {
	t.Run("cancelled result", func(t *testing.T) {
		tb := newTransferBroker(t)
		a, b, aStream, bStream := openLocalSplice(t, tb, transferTestOffer)
		_, _, finish, failed := tb.b.offers.prepareAnswer(b.id, transferTestOffer, fullUniqueAddress(t, tb, a.uniqueAddress), resultMsg(transferTestOffer, "cancelled", ""), true, "m-cancel", tb.clock.Now())
		if failed != "" {
			t.Fatalf("prepareAnswer: %s", failed)
		}
		if finish != nil {
			tb.b.offers.logFinished(*finish)
		}
		assertStreamsEndGRPC(t, aStream, bStream, codes.Canceled)
		assertRegistryEmpty(t, tb.b)
	})
	t.Run("endAgent", func(t *testing.T) {
		tb := newTransferBroker(t)
		a, _, aStream, bStream := openLocalSplice(t, tb, transferTestOffer)
		tb.b.offers.endAgent(a.id, tb.clock.Now())
		assertStreamsEndGRPC(t, aStream, bStream, codes.Unavailable)
		assertRegistryEmpty(t, tb.b)
	})
	t.Run("expiry", func(t *testing.T) {
		tb := newTransferBroker(t)
		tb.cfg.setValue("files.resume_window", config.Value{Kind: config.KindDuration, Duration: time.Minute})
		a, _, aStream, bStream := openLocalSplice(t, tb, transferTestOffer)
		// The deadline's timer ends the streams; no record or lookup triggers it.
		outKey := offerKey{side: localOfferSide, sender: string(a.id), offerID: transferTestOffer, dir: outgoing}
		waitForEntryExpiryTimer(t, tb, outKey)
		tb.clock.Advance(61 * time.Second)
		assertStreamsEndGRPC(t, aStream, bStream, codes.DeadlineExceeded)
	})
	t.Run("broker close", func(t *testing.T) {
		tb := newTransferBroker(t)
		_, _, aStream, bStream := openLocalSplice(t, tb, transferTestOffer)
		tb.b.Stop()
		assertStreamsEndGRPC(t, aStream, bStream, codes.Unavailable)
	})
}

// assertStreamsEndGRPC checks that both streams end with the gRPC code.
func assertStreamsEndGRPC(t *testing.T, first, second localpb.Local_TransferClient, code codes.Code) {
	t.Helper()
	for _, stream := range []localpb.Local_TransferClient{first, second} {
		next := startRecv(stream)
		select {
		case got := <-next:
			if got.err == nil {
				t.Fatalf("the stream carried %v, want an end", got.rec)
			}
			if codeGot := status.Code(got.err); codeGot != code {
				t.Fatalf("stream end code = %v, want %v (err %v)", codeGot, code, got.err)
			}
		case <-time.After(eventTimeout):
			t.Fatal("a stream did not end")
		}
	}
}

// TestFileSpliceLowBandwidthNoWait checks that at files.bandwidth 1 a
// same-Broker splice forwards every record at once, with no token wait.
func TestFileSpliceLowBandwidthNoWait(t *testing.T) {
	tb := newTransferBroker(t)
	tb.cfg.setValue("files.bandwidth", config.Value{Kind: config.KindInt, Int: 1})
	_, _, aStream, bStream := openLocalSpliceSize(t, tb, transferTestOffer, 8*fileToReceiverMin)
	const records = 3
	for i := 0; i < records; i++ {
		if err := aStream.Send(transferRecord([]byte{byte(i)})); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	for i := 0; i < records; i++ {
		got := recvTransferRecord(t, bStream)
		if len(got) != 1 || got[0] != byte(i) {
			t.Fatalf("record %d = %v, want %d", i, got, i)
		}
	}
}

// TestFileSpliceIgnoresFilesBandwidthHotReload checks that changing
// files.bandwidth does not throttle a same-Broker splice.
func TestFileSpliceIgnoresFilesBandwidthHotReload(t *testing.T) {
	tb := newTransferBroker(t)
	tb.cfg.setValue("files.bandwidth", config.Value{Kind: config.KindInt, Int: 1 << 20})
	_, _, aStream, bStream := openLocalSplice(t, tb, transferTestOffer)

	for i := 0; i < 16; i++ {
		if err := aStream.Send(transferRecord([]byte{byte(i)})); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	for i := 0; i < 16; i++ {
		recvTransferRecord(t, bStream)
	}
	tb.cfg.setValue("files.bandwidth", config.Value{Kind: config.KindInt, Int: 1})
	if err := aStream.Send(transferRecord([]byte{16})); err != nil {
		t.Fatalf("send the seventeenth record: %v", err)
	}
	if got := recvTransferRecord(t, bStream); len(got) != 1 || got[0] != 16 {
		t.Fatalf("record = %v, want 16", got)
	}
}

// TestFileSpliceTwoTransfersBothUnmetered checks that two same-Broker
// transfers both pass records at files.bandwidth 1 with no bucket to wait on.
func TestFileSpliceTwoTransfersBothUnmetered(t *testing.T) {
	tb := newTransferBroker(t)
	tb.cfg.setValue("files.bandwidth", config.Value{Kind: config.KindInt, Int: 1})
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	offerOne := "11111111-2222-4333-8444-555555555571"
	offerTwo := "11111111-2222-4333-8444-555555555572"
	admitLocalPair(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, offerOne)
	admitLocalPair(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, offerTwo)

	oneA := sendTransferUp(t, tb.client, transferOpen(string(a.id), offerOne, b.uniqueAddress))
	oneB := sendTransferUp(t, tb.client, transferOpen(string(b.id), offerOne, a.uniqueAddress))
	recvTransferOpened(t, oneA)
	recvTransferOpened(t, oneB)
	twoA := sendTransferUp(t, tb.client, transferOpen(string(a.id), offerTwo, b.uniqueAddress))
	twoB := sendTransferUp(t, tb.client, transferOpen(string(b.id), offerTwo, a.uniqueAddress))
	recvTransferOpened(t, twoA)
	recvTransferOpened(t, twoB)

	for i := 0; i < 17; i++ {
		if err := oneA.Send(transferRecord([]byte{byte(i)})); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	if err := twoA.Send(transferRecord([]byte{42})); err != nil {
		t.Fatalf("send on the second transfer: %v", err)
	}
	for i := 0; i < 17; i++ {
		if got := recvTransferRecord(t, oneB); len(got) != 1 || got[0] != byte(i) {
			t.Fatalf("first transfer record %d = %v, want %d", i, got, i)
		}
	}
	if got := recvTransferRecord(t, twoB); len(got) != 1 || got[0] != 42 {
		t.Fatalf("second transfer = %v, want 42", got)
	}
}

// TestFilePeerDirectionsMeterContent checks that the content direction takes
// the receiver meter on both sides of a peer transfer.
func TestFilePeerDirectionsMeterContent(t *testing.T) {
	toReceiver := newFileMeter(func() float64 { return 1 }, 1)
	toSender := newFileMeter(func() float64 { return 1 }, 1)

	out := &offerEntry{key: offerKey{dir: outgoing}}
	dirs := peerFileDirections(nil, nil, toReceiver, toSender, out)
	if len(dirs) != 2 || !dirs[0].towardReceiver || dirs[0].meter != toReceiver || dirs[1].towardReceiver || dirs[1].meter != toSender {
		t.Fatalf("outgoing directions = %+v", dirs)
	}
	in := &offerEntry{key: offerKey{dir: incoming}}
	dirs = peerFileDirections(nil, nil, toReceiver, toSender, in)
	if len(dirs) != 2 || dirs[0].towardReceiver || dirs[0].meter != toSender || !dirs[1].towardReceiver || dirs[1].meter != toReceiver {
		t.Fatalf("incoming directions = %+v", dirs)
	}
}

// TestFileLocalDirectionsNoMeter checks that a local splice's directions take
// no meter, since same-Broker transfers have no files.bandwidth limit.
func TestFileLocalDirectionsNoMeter(t *testing.T) {
	dirs := localFileDirections(nil, nil, offerKey{}, nil, nil)
	if len(dirs) != 2 || !dirs[0].towardReceiver || dirs[0].meter != nil || dirs[1].towardReceiver || dirs[1].meter != nil {
		t.Fatalf("local directions = %+v", dirs)
	}
}

// TestFileSpliceRejectsEmptyRecord checks that a TransferUp with neither an open
// nor a record ends invalid_argument rather than forwarding a zero-length
// record.
func TestFileSpliceRejectsEmptyRecord(t *testing.T) {
	tb := newTransferBroker(t)
	_, _, aStream, _ := openLocalSplice(t, tb, transferTestOffer)
	if err := aStream.Send(&localpb.TransferUp{}); err != nil {
		t.Fatalf("send the empty message: %v", err)
	}
	if _, err := aStream.Recv(); err == nil {
		t.Fatal("the stream carried a message after an empty TransferUp")
	} else if detail := errorDetailOf(t, err); detail.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("code = %v, want invalid_argument", detail.Code)
	}
}

// TestFileSpliceCancelEitherEnd checks that ending either stream of a joined
// local transfer ends the other with connection_lost.
func TestFileSpliceCancelEitherEnd(t *testing.T) {
	for _, cancelSender := range []bool{true, false} {
		name := "cancel sender"
		if !cancelSender {
			name = "cancel receiver"
		}
		t.Run(name, func(t *testing.T) {
			tb := newTransferBroker(t)
			a := registerAgentAs(t, tb, nil, "alice")
			b := registerAgentAs(t, tb, nil, "bob")
			admitLocalPair(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, transferTestOffer)
			aStream, aCancel := startTransfer(t, tb.client, transferOpen(string(a.id), transferTestOffer, b.uniqueAddress))
			bStream, bCancel := startTransfer(t, tb.client, transferOpen(string(b.id), transferTestOffer, a.uniqueAddress))
			recvTransferOpened(t, aStream)
			recvTransferOpened(t, bStream)
			if cancelSender {
				aCancel()
				assertStreamEnds(t, bStream, localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST)
				return
			}
			bCancel()
			assertStreamEnds(t, aStream, localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST)
		})
	}
	t.Run("cancel at the join", func(t *testing.T) {
		tb := newTransferBroker(t)
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		admitLocalPair(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, transferTestOffer)
		_, aCancel := startTransfer(t, tb.client, transferOpen(string(a.id), transferTestOffer, b.uniqueAddress))
		deadline := time.Now().Add(eventTimeout)
		for time.Now().Before(deadline) {
			if _, _, locals := tb.b.offers.transfers.sizes(); locals == 1 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		bStream, _ := startTransfer(t, tb.client, transferOpen(string(b.id), transferTestOffer, a.uniqueAddress))
		// Wait until the splice claimed both sides, then cancel before either
		// reads TransferOpened.
		for time.Now().Before(deadline) {
			if _, _, locals := tb.b.offers.transfers.sizes(); locals == 0 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if _, _, locals := tb.b.offers.transfers.sizes(); locals != 0 {
			t.Fatal("the splice did not claim both streams")
		}
		aCancel()
		// The splice may have sent TransferOpened already; skip messages until
		// the stream ends.
		next := startRecv(bStream)
		for {
			select {
			case got := <-next:
				if got.err != nil {
					return
				}
				next = startRecv(bStream)
			case <-time.After(eventTimeout):
				t.Fatal("the other side did not end after a cancel at the join")
			}
		}
	})
}

// blockingSink blocks its first write until released.
type blockingSink struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *blockingSink) put([]byte) error {
	s.once.Do(func() { close(s.started) })
	<-s.release
	return nil
}

// failingSink fails every write with err, after ready closes when set.
type failingSink struct {
	err   error
	ready <-chan struct{}
}

func (s failingSink) put([]byte) error {
	if s.ready != nil {
		<-s.ready
	}
	return s.err
}

// failingSendStream returns err from Send and Recv.
type failingSendStream struct {
	grpc.ServerStream
	err error
}

func (s *failingSendStream) Send(*localpb.TransferDown) error { return s.err }

func (s *failingSendStream) Recv() (*localpb.TransferUp, error) { return nil, s.err }

// waitStoppedSource waits until a direction has stopped, then yields rec once
// and ends.
type waitStoppedSource struct {
	c     *fileCopy
	rec   []byte
	first bool
}

func (s *waitStoppedSource) next() ([]byte, error) {
	if s.first {
		return nil, errSourceEnded
	}
	s.first = true
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		s.c.mu.Lock()
		stopped := s.c.stopped || s.c.stoppedDirections > 0
		s.c.mu.Unlock()
		if stopped {
			return s.rec, nil
		}
		time.Sleep(time.Millisecond)
	}
	return nil, errors.New("the other direction did not stop")
}

// copyEndedSource blocks until the copy ends or stop closes, then ends. It
// closes started when next begins, so a test can make another direction fail
// only after this one is waiting on the copy.
type copyEndedSource struct {
	c       *fileCopy
	stop    <-chan struct{}
	started chan struct{}
	ended   chan struct{}
}

func (s *copyEndedSource) next() ([]byte, error) {
	if s.started != nil {
		close(s.started)
	}
	select {
	case <-s.c.done:
		close(s.ended)
		return nil, errSourceEnded
	case <-s.stop:
		return nil, errSourceEnded
	}
}

// TestFileCopyOrdinaryLocalWriteErrorEndsTransfer checks that an ordinary write
// error on a local direction whose destination stream is still open ends the
// whole copy with connection_lost and both directions promptly, instead of
// stopping only that direction and waiting for the idle timeout.
func TestFileCopyOrdinaryLocalWriteErrorEndsTransfer(t *testing.T) {
	c := newFileCopy(SystemClock(), nil, nil)
	stopSender := make(chan struct{})
	stopReceiver := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	other := &copyEndedSource{c: c, stop: release, started: make(chan struct{}), ended: make(chan struct{})}
	dirs := []fileDirection{
		{
			src:            &oneSource{rec: []byte("rejected")},
			dst:            failingSink{err: errors.New("write failed"), ready: other.started},
			towardReceiver: true,
			stop:           stopReceiver,
		},
		{src: other, dst: &recordingSink{}, stop: stopSender},
	}
	done := make(chan error, 1)
	go func() { done <- c.run(dirs) }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("run returned no end error")
		}
		if detail := errorDetailOf(t, err); detail.Code != localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST {
			t.Fatalf("end code = %v, want connection_lost", detail.Code)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the copy kept running after an ordinary local write error")
	}
	select {
	case <-other.ended:
	case <-time.After(eventTimeout):
		t.Fatal("the other direction did not end with the copy")
	}
}

// TestFileCopyLocalWriteErrorStopsOnlyItsDirection checks that a failed write
// from a local destination stream stops that direction alone, so the opposite
// direction still forwards the record it reads.
func TestFileCopyLocalWriteErrorStopsOnlyItsDirection(t *testing.T) {
	c := newFileCopy(SystemClock(), nil, nil)
	sink := &recordingSink{}
	src := &waitStoppedSource{c: c, rec: []byte("forwarded")}
	dirs := []fileDirection{
		{
			src:            &oneSource{rec: []byte("rejected")},
			dst:            streamSink{s: &failingSendStream{err: errors.New("write failed")}},
			towardReceiver: true,
			stop:           make(chan struct{}),
		},
		{src: src, dst: sink, stop: make(chan struct{})},
	}
	done := make(chan error, 1)
	go func() { done <- c.run(dirs) }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("run returned no end error")
		}
	case <-time.After(eventTimeout):
		t.Fatal("run did not return")
	}
	if got := sink.records(); len(got) != 1 || string(got[0]) != "forwarded" {
		t.Fatalf("forwarded records = %q, want [forwarded]", got)
	}
}

// TestFileCopyStreamWriteErrorStopsOnlyItsDirection checks that a write error
// returned by a local stream's Send stops only that direction even when the
// stream's context has not ended yet, so the opposite direction still forwards
// the record it already read.
func TestFileCopyStreamWriteErrorStopsOnlyItsDirection(t *testing.T) {
	c := newFileCopy(SystemClock(), nil, nil)
	sink := &recordingSink{}
	src := &waitStoppedSource{c: c, rec: []byte("forwarded")}
	stop := make(chan struct{})
	dirs := []fileDirection{
		{
			src:            &oneSource{rec: []byte("rejected")},
			dst:            streamSink{s: &failingSendStream{err: status.Error(codes.Canceled, "context canceled")}},
			towardReceiver: true,
			stop:           stop,
		},
		{src: src, dst: sink, stop: make(chan struct{})},
	}
	done := make(chan error, 1)
	go func() { done <- c.run(dirs) }()
	var runErr error
	select {
	case runErr = <-done:
	case <-time.After(eventTimeout):
		t.Fatal("run did not return")
	}
	if got := sink.records(); len(got) != 1 || string(got[0]) != "forwarded" {
		t.Fatalf("forwarded records = %q, want [forwarded]; run ended with %v", got, runErr)
	}
	if runErr != nil && strings.Contains(runErr.Error(), "writing a record failed") {
		t.Fatalf("run ended with %v, want the opposite direction forwarded first", runErr)
	}
}

// peerSpliceStream is one Transfer stream a peer splice writes and reads. Recv
// yields one record and then endErr, and Send waits for ready before failing
// with sendErr.
type peerSpliceStream struct {
	grpc.ServerStream
	rec     []byte
	endErr  error
	ready   <-chan struct{}
	sendErr error

	mu       sync.Mutex
	recvDone bool
}

func (s *peerSpliceStream) Recv() (*localpb.TransferUp, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.recvDone {
		s.recvDone = true
		return &localpb.TransferUp{Msg: &localpb.TransferUp_Record{Record: append([]byte(nil), s.rec...)}}, nil
	}
	return nil, s.endErr
}

func (s *peerSpliceStream) Send(*localpb.TransferDown) error {
	<-s.ready
	return s.sendErr
}

// gatedSendDataConn is a fake DataConn whose Send closes entered and waits for
// gate before recording the record.
type gatedSendDataConn struct {
	*fakeDataConn
	entered chan struct{}
	gate    <-chan struct{}
}

func (c *gatedSendDataConn) Send(b []byte) error {
	close(c.entered)
	<-c.gate
	return c.fakeDataConn.Send(b)
}

// TestFileCopyPeerStreamWriteErrorStopsOnlyItsDirection checks the remote-splice
// shape of the rule: a direction writing a failed Transfer stream (dataSource to
// streamSink) stops alone, and the direction reading that same stream
// (streamSource to dataSink) still forwards the record it already read before
// the copy ends when Recv reports the stream's end.
func TestFileCopyPeerStreamWriteErrorStopsOnlyItsDirection(t *testing.T) {
	c := newFileCopy(SystemClock(), nil, nil)
	enter := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseSend := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseSend()

	dest := &gatedSendDataConn{
		fakeDataConn: newFakeDataConn(fp(7), transferTestOffer, ""),
		entered:      enter,
		gate:         release,
	}
	source := newFakeDataConn(fp(7), transferTestOffer, "")
	source.recv <- []byte("rejected")
	defer func() { _ = source.Close() }()

	stream := &peerSpliceStream{
		rec:     []byte("forwarded"),
		endErr:  status.Error(codes.Canceled, "context canceled"),
		ready:   enter,
		sendErr: status.Error(codes.Canceled, "context canceled"),
	}
	dirs := []fileDirection{
		{src: dataSource{c: source}, dst: streamSink{s: stream}, towardReceiver: true},
		{src: streamSource{s: stream}, dst: dataSink{c: dest}},
	}
	done := make(chan error, 1)
	go func() { done <- c.run(dirs) }()

	select {
	case <-enter:
	case <-time.After(eventTimeout):
		t.Fatal("the opposite direction did not forward its read record")
	}

	// The failing Send returns once the opposite direction starts writing the
	// record it already read. A stream write error must stop only the writing
	// direction, so the copy stays open until the record reaches the dataSink
	// and Recv then reports the stream's end.
	deadline := time.Now().Add(eventTimeout)
	for {
		c.mu.Lock()
		stopped := c.stopped
		stoppedDirections := c.stoppedDirections
		c.mu.Unlock()
		if stopped {
			releaseSend()
			t.Fatal("a Transfer stream write error ended the copy before the opposite direction forwarded its read record")
		}
		if stoppedDirections > 0 {
			break
		}
		if !time.Now().Before(deadline) {
			releaseSend()
			t.Fatal("the direction writing the failed Transfer stream did not stop")
		}
		time.Sleep(time.Millisecond)
	}
	releaseSend()

	var runErr error
	select {
	case runErr = <-done:
	case <-time.After(eventTimeout):
		t.Fatal("the copy did not end after Recv reported the Transfer stream's end")
	}
	dest.mu.Lock()
	got := append([][]byte(nil), dest.sent...)
	dest.mu.Unlock()
	if len(got) != 1 || string(got[0]) != "forwarded" {
		t.Fatalf("forwarded records = %q, want [forwarded]; run ended with %v", got, runErr)
	}
	if detail := errorDetailOf(t, runErr); detail.Code != localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST {
		t.Fatalf("end code = %v, want connection_lost", detail.Code)
	}
	if runErr != nil && strings.Contains(runErr.Error(), "writing a record failed") {
		t.Fatalf("run ended with %v, want the Recv end to end the copy", runErr)
	}
}

// TestFileCopyDoesNotWaitForBlockedWrite checks that a client that stops
// reading cannot keep the copy from returning once the transfer ends.
func TestFileCopyDoesNotWaitForBlockedWrite(t *testing.T) {
	sink := &blockingSink{started: make(chan struct{}), release: make(chan struct{})}
	src := &noReadAheadSource{n: 1}
	c := newFileCopy(SystemClock(), nil, nil)
	done := make(chan error, 1)
	go func() { done <- c.run([]fileDirection{{src: src, dst: sink, meter: fastMeter()}}) }()
	select {
	case <-sink.started:
	case <-time.After(eventTimeout):
		t.Fatal("the write did not start")
	}
	c.end(toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "test end")))
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("run returned no end error")
		}
	case <-time.After(eventTimeout):
		t.Fatal("run waited for a blocked write")
	}
	close(sink.release)
}

// TestFileTransferEndedEntryAtJoin checks that each entry point, handed an entry
// that ended with a cancelled result before the join, returns that status at once:
// removing the check would let each subtest return a later connection_lost or
// peer_unreachable instead of Canceled.
func TestFileTransferEndedEntryAtJoin(t *testing.T) {
	t.Run("local", func(t *testing.T) {
		tb := newTransferBroker(t)
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		admitLocalPair(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, transferTestOffer)
		snap, ok := tb.b.offers.acceptedFor(a.id, fullUniqueAddress(t, tb, b.uniqueAddress), transferTestOffer)
		if !ok {
			t.Fatal("no accepted entry")
		}
		endEntryCancelled(t, tb.b, snap.key, tb.clock.Now())
		if err := tb.b.beginLocalTransfer(context.Background(), nil, snap); status.Code(err) != codes.Canceled {
			t.Fatalf("beginLocalTransfer code = %v, want Canceled", status.Code(err))
		}
	})
	t.Run("peer begin", func(t *testing.T) {
		tb := newTransferBroker(t)
		a := registerAgentAs(t, tb, nil, "alice")
		other := peerAddress(t, tb, fp(7), "bob", "bbbbbb")
		now := tb.clock.Now()
		key := offerKey{side: offerSide(fp(7).String()), sender: string(a.id), offerID: transferTestOffer, dir: outgoing}
		admitTransferEntry(t, tb, offerEntry{
			key:            key,
			local:          a.id,
			localAddress:   a.uniqueAddress,
			accountKey:     1,
			other:          other,
			delivery:       "channel",
			size:           1,
			state:          offerStateAccepted,
			offeredAt:      now,
			acceptedAt:     now,
			lastToReceiver: now,
			offersUntil:    now.Add(time.Hour),
		})
		snap, ok := tb.b.offers.acceptedFor(a.id, other, transferTestOffer)
		if !ok {
			t.Fatal("no accepted entry")
		}
		endEntryCancelled(t, tb.b, key, tb.clock.Now())
		if err := tb.b.beginPeerTransfer(context.Background(), nil, snap); status.Code(err) != codes.Canceled {
			t.Fatalf("beginPeerTransfer code = %v, want Canceled", status.Code(err))
		}
		dc := newFakeDataConn(fp(7), transferTestOffer, "")
		fake := &fakeTransferStream{}
		if err := tb.b.runPeerTransfer(fake, snap, dc); status.Code(err) != codes.Canceled {
			t.Fatalf("runPeerTransfer code = %v, want Canceled", status.Code(err))
		}
		if len(fake.sent) != 0 {
			t.Fatalf("runPeerTransfer sent %d messages for an ended entry, want none", len(fake.sent))
		}
	})
	t.Run("peer wait", func(t *testing.T) {
		tb := newTransferBroker(t, func(d *Deps) {
			d.Pairing = &fakePairing{peers: []pairing.Peer{{Fingerprint: fp(7), Role: pairing.RoleAcceptor}}}
			d.PeerLinks = &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
				fp(7): {Phase: LinkEstablished, OpenedHere: false},
			}}
		})
		a := registerAgentAs(t, tb, nil, "alice")
		other := peerAddress(t, tb, fp(7), "bob", "bbbbbb")
		now := tb.clock.Now()
		key := offerKey{side: offerSide(fp(7).String()), sender: string(a.id), offerID: transferTestOffer, dir: outgoing}
		admitTransferEntry(t, tb, offerEntry{
			key:            key,
			local:          a.id,
			localAddress:   a.uniqueAddress,
			accountKey:     1,
			other:          other,
			delivery:       "channel",
			size:           1,
			state:          offerStateAccepted,
			offeredAt:      now,
			acceptedAt:     now,
			lastToReceiver: now,
			offersUntil:    now.Add(time.Hour),
		})
		stream := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, other))
		next := startRecv(stream)
		deadline := time.Now().Add(eventTimeout)
		for time.Now().Before(deadline) {
			if peers, _, _ := tb.b.offers.transfers.sizes(); peers == 1 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if peers, _, _ := tb.b.offers.transfers.sizes(); peers != 1 {
			t.Fatal("the peer stream did not register")
		}
		endEntryCancelled(t, tb.b, key, tb.clock.Now())
		select {
		case got := <-next:
			if got.err == nil {
				t.Fatalf("the stream carried %v, want an end", got.rec)
			}
			if code := status.Code(got.err); code != codes.Canceled {
				t.Fatalf("code = %v, want Canceled", code)
			}
		case <-time.After(eventTimeout):
			t.Fatal("the stream did not end when the entry ended")
		}
	})
	t.Run("local wait", func(t *testing.T) {
		tb := newTransferBroker(t)
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		admitLocalPair(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, transferTestOffer)
		stream := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, b.uniqueAddress))
		next := startRecv(stream)
		deadline := time.Now().Add(eventTimeout)
		for time.Now().Before(deadline) {
			if _, _, locals := tb.b.offers.transfers.sizes(); locals == 1 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if _, _, locals := tb.b.offers.transfers.sizes(); locals != 1 {
			t.Fatal("the local stream did not register")
		}
		_, _, finish, member := tb.b.offers.prepareAnswer(b.id, transferTestOffer, fullUniqueAddress(t, tb, a.uniqueAddress),
			resultMsg(transferTestOffer, "cancelled", "cancelled"), true, "m-cancel", tb.clock.Now())
		if member != "" {
			t.Fatalf("prepareAnswer: %s", member)
		}
		if finish != nil {
			tb.b.offers.logFinished(*finish)
		}
		select {
		case got := <-next:
			if got.err == nil {
				t.Fatalf("the stream carried %v, want an end", got.rec)
			}
			if code := status.Code(got.err); code != codes.Canceled {
				t.Fatalf("a local stream waiting for its peer ended %v, want Canceled", code)
			}
		case <-time.After(eventTimeout):
			t.Fatal("the stream did not end when the entry ended")
		}
	})
}

// TestFileConnAcceptedFailureEndsStream checks that a connection the link
// accepted but could not admit ends the waiting stream as connection_lost at
// once, and releases the reservation so the offer can be opened again.
func TestFileConnAcceptedFailureEndsStream(t *testing.T) {
	tb := newTransferBroker(t, func(d *Deps) {
		d.Pairing = &fakePairing{peers: []pairing.Peer{{Fingerprint: fp(7), Role: pairing.RoleAcceptor}}}
		d.PeerLinks = &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
			fp(7): {Phase: LinkEstablished, OpenedHere: false},
		}}
	})
	a := registerAgentAs(t, tb, nil, "alice")
	other := peerAddress(t, tb, fp(7), "bob", "bbbbbb")
	now := tb.clock.Now()
	admitTransferEntry(t, tb, offerEntry{
		key:            offerKey{side: offerSide(fp(7).String()), sender: string(a.id), offerID: transferTestOffer, dir: outgoing},
		local:          a.id,
		localAddress:   a.uniqueAddress,
		accountKey:     1,
		other:          other,
		delivery:       "channel",
		size:           1,
		state:          offerStateAccepted,
		offeredAt:      now,
		acceptedAt:     now,
		lastToReceiver: now,
		offersUntil:    now.Add(time.Hour),
	})
	key := offerKey{side: offerSide(fp(7).String()), sender: string(a.id), offerID: transferTestOffer, dir: outgoing}
	stream := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, other))
	waitForPeers := func(n int) {
		deadline := time.Now().Add(eventTimeout)
		for time.Now().Before(deadline) {
			if peers, _, _ := tb.b.offers.transfers.sizes(); peers == n {
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatalf("the registry never held %d peer reservations", n)
	}
	waitForPeers(1)

	// A live connection with a record already in flight stands for the sender's
	// Start during the reject linger.
	failed := newFakeDataConn(fp(7), transferTestOffer, "")
	failed.recv <- []byte("start")
	// The link's decision reserves the waiting stream, then its accepted callback
	// reports that the connection could not be admitted.
	if err := tb.b.handleDataOpen(context.Background(), failed); err != nil {
		t.Fatalf("handleDataOpen: %v", err)
	}
	tb.b.deliverAcceptedData(failed, false)

	// The stream ends at once with connection_lost, without TransferOpened, a
	// recorded path, or the pending record forwarded.
	got := <-startRecv(stream)
	if got.err == nil {
		t.Fatalf("the stream carried %v, want an end", got.rec)
	}
	if code := status.Code(got.err); code != codes.Unavailable {
		t.Fatalf("end code = %v, want Unavailable", code)
	}
	if detail := errorDetailOf(t, got.err); detail.Code != localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST {
		t.Fatalf("detail code = %v, want connection_lost", detail.Code)
	}
	if path := entryPath(tb.b, key); path != "" {
		t.Fatalf("path = %q, want none for a failed accept", path)
	}
	if n := len(failed.recv); n != 1 {
		t.Fatalf("the pending record was consumed (%d left), want it untouched", n)
	}
	assertRegistryEmpty(t, tb.b)
	// The offer can be opened again.
	sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, other))
	waitForPeers(1)
}

// TestFileCopyExpiredRecordNotForwarded checks that a record that reaches the
// Broker after its entry's deadline in force at its arrival is not written onward,
// even before the expiry timer fires.
func TestFileCopyExpiredRecordNotForwarded(t *testing.T) {
	f := newOfferTableFixture(t)
	id := "11111111-2222-4333-8444-555555555555"
	e := f.peerEntry(id, "peer [cccccc]@"+testFingerprint)
	if err := f.table.admit(e, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if _, err := f.table.apply(e.key, acceptMsg(id), incoming, f.now); err != nil {
		t.Fatalf("accept: %v", err)
	}
	f.table.mu.Lock()
	end := f.table.entries[e.key].end
	f.table.mu.Unlock()
	// Six minutes past the accept is past the default five-minute resume window,
	// with no clock advance to run the expiry timer, so the copy judges the record
	// at its arrival.
	clock := newFakeClock(f.now.Add(6 * time.Minute))
	copy := newFileCopy(clock, f.table, nil)
	copy.expiryKeys = []offerKey{e.key}
	sink := &recordingSink{}
	dir := fileDirection{src: &oneSource{rec: []byte{1}}, dst: sink, meter: fastMeter(), towardReceiver: true, key: e.key, end: end}
	done := make(chan error, 1)
	go func() { done <- copy.run([]fileDirection{dir}) }()
	select {
	case err := <-done:
		if code := status.Code(err); code != codes.DeadlineExceeded {
			t.Fatalf("end code = %v, want DeadlineExceeded", code)
		}
		if got := sink.records(); len(got) != 0 {
			t.Fatalf("the receiver got %v, want nothing forwarded", got)
		}
	case <-time.After(eventTimeout):
		t.Fatal("a record past the deadline did not end the copy")
	}
}

// TestFileSpliceCompletesAtBandwidthOne checks that a same-Broker transfer
// completes at files.bandwidth 1 without a token wait.
func TestFileSpliceCompletesAtBandwidthOne(t *testing.T) {
	tb := newTransferBroker(t)
	tb.cfg.setValue("files.bandwidth", config.Value{Kind: config.KindInt, Int: 1})
	_, _, aStream, bStream := openLocalSpliceSize(t, tb, transferTestOffer, 1)
	for i := 0; i < 3; i++ {
		if err := aStream.Send(transferRecord([]byte{byte(i + 1)})); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	for i := 0; i < 3; i++ {
		rec := recvTransferRecord(t, bStream)
		if len(rec) != 1 {
			t.Fatalf("record %d = %v, want one byte", i, rec)
		}
	}
}

// waitArmedWithin reports whether the entry's progress clock comes to lie after
// now within the window, which the copy sets when a record begins its token
// wait, and the copy has armed the wait's timer at that progress. Waiting for
// the timer too keeps the clock from advancing past the progress before the
// timer exists, which would arm it past the progress end.
func waitArmedWithin(tb *testBroker, key offerKey, within time.Duration) bool {
	deadline := time.Now().Add(within)
	for {
		tb.b.offers.mu.Lock()
		entry, ok := tb.b.offers.entries[key]
		var progress time.Time
		if ok {
			progress = entry.lastToReceiver
		}
		tb.b.offers.mu.Unlock()
		if !ok {
			return false
		}
		if progress.After(tb.clock.Now()) && tb.clock.pendingTimerAt(progress) {
			return true
		}
		if !time.Now().Before(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
}

// TestWaitArmedWithinRequiresArmedTimer checks that the helper does not report a
// bandwidth wait from the progress clock alone. The copy records the wait's
// planned end before it arms the timer, so advancing the clock in that window
// leaves the timer armed from the advanced clock, past the progress end, and the
// record never arrives.
func TestWaitArmedWithinRequiresArmedTimer(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	admitLocalPair(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, transferTestOffer)
	key := offerKey{side: localOfferSide, sender: string(a.id), offerID: transferTestOffer, dir: outgoing}
	at := tb.clock.Now().Add(65535 * time.Second)
	tb.b.offers.mu.Lock()
	tb.b.offers.entries[key].lastToReceiver = at
	tb.b.offers.mu.Unlock()
	if waitArmedWithin(tb, key, 10*time.Millisecond) {
		t.Fatal("waitArmedWithin reported a wait before its timer was armed")
	}
	tb.clock.AfterFunc(at.Sub(tb.clock.Now()), func() {})
	if !waitArmedWithin(tb, key, 10*time.Millisecond) {
		t.Fatal("waitArmedWithin did not report an armed wait")
	}
}

// advanceUntilRecordBy advances the fake clock in steps of step until the stream
// yields a record, so a token wait measured in seconds does not overshoot a
// deadline measured in minutes. It fails when the stream ends first.
func advanceUntilRecordBy(t *testing.T, clock *fakeClock, stream localpb.Local_TransferClient, step time.Duration) []byte {
	t.Helper()
	next := startRecv(stream)
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		if rec, ok := pollRecord(next); ok {
			if rec.err != nil {
				t.Fatalf("the stream ended while waiting for a record: %v", rec.err)
			}
			return rec.rec
		}
		// Let the copy enter its token wait before the clock moves, so the idle limit
		// stays suspended.
		time.Sleep(5 * time.Millisecond)
		clock.Advance(step)
	}
	t.Fatal("the record did not arrive")
	return nil
}

// pollRecord returns the next received message without blocking.
func pollRecord(next <-chan receivedRecord) (receivedRecord, bool) {
	select {
	case got := <-next:
		return got, true
	default:
		return receivedRecord{}, false
	}
}

// TestFileSpliceStartAfterAcceptCompletes checks the total bound: with
// files.bandwidth below 64 KiB/s and the default resume window, a 2 MiB file whose
// first record reaches the Broker 40 seconds after the accept still completes,
// because the total bound carries the resume window as margin and the progress
// bound moves with every record.
func TestFileSpliceStartAfterAcceptCompletes(t *testing.T) {
	tb := newTransferBroker(t)
	tb.cfg.setValue("files.bandwidth", config.Value{Kind: config.KindInt, Int: 32 * 1024})
	a, _, aStream, bStream := openLocalSpliceSize(t, tb, transferTestOffer, 2<<20)

	// The first record reaches the Broker 40 seconds after the accept; the resume
	// window still covers the entry, so it is accepted.
	outKey := offerKey{side: localOfferSide, sender: string(a.id), offerID: transferTestOffer, dir: outgoing}
	waitForEntryExpiryTimer(t, tb, outKey)
	tb.clock.Advance(40 * time.Second)
	if err := aStream.Send(transferRecord([]byte("start"))); err != nil {
		t.Fatalf("send the start record: %v", err)
	}
	advanceUntilRecordBy(t, tb.clock, bStream, 200*time.Millisecond)

	// The 2 MiB file follows as 32 records of 64 KiB; every one is forwarded and
	// the transfer completes well inside the total bound.
	for i := 0; i < 32; i++ {
		if err := aStream.Send(transferRecord(make([]byte, 64<<10))); err != nil {
			t.Fatalf("send record %d: %v", i, err)
		}
		advanceUntilRecordBy(t, tb.clock, bStream, 200*time.Millisecond)
	}
	select {
	case got := <-startRecv(bStream):
		t.Fatalf("the transfer ended before completing: rec %v err %v", got.rec, got.err)
	case <-time.After(20 * time.Millisecond):
	}
}

// TestFileSpliceProgressBoundExpires checks the progress bound: a transfer whose
// records stop for longer than the resume window expires, before its total bound
// is reached.
func TestFileSpliceProgressBoundExpires(t *testing.T) {
	tb := newTransferBroker(t)
	tb.cfg.setValue("files.resume_window", config.Value{Kind: config.KindDuration, Duration: 2 * time.Second})
	// The total bound is ten seconds, past the three this test advances, so only
	// the progress bound can end the transfer.
	_, _, aStream, bStream := openLocalSpliceSize(t, tb, transferTestOffer, 8*65536)

	if err := aStream.Send(transferRecord([]byte{1})); err != nil {
		t.Fatalf("send: %v", err)
	}
	advanceUntilRecordBy(t, tb.clock, bStream, 100*time.Millisecond)

	tb.clock.Advance(3 * time.Second)
	next := startRecv(bStream)
	select {
	case got := <-next:
		if got.err == nil {
			t.Fatalf("the receiver got %v, want the expiry", got.rec)
		}
		if code := status.Code(got.err); code != codes.DeadlineExceeded {
			t.Fatalf("end code = %v, want DeadlineExceeded", code)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the transfer did not expire by its progress bound")
	}
}

// TestFileSpliceTotalBoundExpiresProgressing checks the total bound: a transfer
// that keeps progressing inside its resume window still expires once the bytes it
// may forward have taken longer than the total bound allows. The end is the total
// bound's, not the progress bound's: a record every 100 seconds keeps moving the
// progress clock, so the entry lives past the resume window the accept alone
// would have given it and ends by the accept-time total bound.
func TestFileSpliceTotalBoundExpiresProgressing(t *testing.T) {
	// Default bandwidth: the meter forwards each small record with no token wait, so
	// the test steps the clock itself.
	tb := newTransferBroker(t)
	_, _, aStream, bStream := openLocalSpliceSize(t, tb, transferTestOffer, 1)
	acceptedAt := tb.clock.Now()
	const resumeWindow = 5 * time.Minute
	// design-broker.md's File Transfer section: the total bound is the accept plus
	// the time the bytes the sender may forward take at 64 KiB/s, plus one resume
	// window as margin.
	total := acceptedAt.Add(durationForSize(forwardedBytes(1), 65536) + resumeWindow)
	const interval = 100 * time.Second

	// Feed a record every 100 seconds, well inside both the resume window and the
	// splice's 120-second idle limit, until the clock reaches the total bound. The
	// final advance then crosses the total bound while the last record is still
	// inside the idle limit, so the expiry timer, not an idle close, ends the
	// transfer.
	var lastRecordAt time.Time
	for tb.clock.Now().Before(total) {
		if err := aStream.Send(transferRecord([]byte{1})); err != nil {
			t.Fatalf("send at %v: %v", tb.clock.Now().Sub(acceptedAt), err)
		}
		// Waiting for the record without stepping the clock shows the copy forwarded
		// it and reset the progress clock; an end here would fail the receive.
		recvTransferRecord(t, bStream)
		lastRecordAt = tb.clock.Now()
		tb.clock.Advance(interval)
	}
	if !tb.clock.Now().After(acceptedAt.Add(resumeWindow)) {
		t.Fatalf("the transfer is at %v, not past the accept's progress bound %v",
			tb.clock.Now().Sub(acceptedAt), resumeWindow)
	}
	// The last record's progress bound is later than the total bound, so the total
	// bound is the earlier one: the progress bound cannot be what ends the entry.
	if !lastRecordAt.Add(resumeWindow).After(total) {
		t.Fatalf("the last record at %v leaves its progress bound %v before the total bound %v",
			lastRecordAt.Sub(acceptedAt), lastRecordAt.Add(resumeWindow).Sub(acceptedAt), total.Sub(acceptedAt))
	}

	// The transfer ends at the total bound the last advance crossed.
	next := startRecv(bStream)
	select {
	case got := <-next:
		if got.err == nil {
			t.Fatalf("the receiver got %v, want the expiry", got.rec)
		}
		if code := status.Code(got.err); code != codes.DeadlineExceeded {
			t.Fatalf("end code = %v, want DeadlineExceeded", code)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the transfer did not expire by its total bound")
	}
	endedAt := tb.clock.Now()
	if endedAt.Before(total) || endedAt.Sub(total) >= interval {
		t.Fatalf("the transfer ended at %v, want the total bound %v within %v of it",
			endedAt.Sub(acceptedAt), total.Sub(acceptedAt), interval)
	}
}

// TestFileCopySenderRecordPastDeadlineEnds checks that a record toward the
// sending agent that reaches the Broker after the entry's deadline, before the
// expiry timer fires, ends the transfer instead of reviving the entry through the
// progress clock.
func TestFileCopySenderRecordPastDeadlineEnds(t *testing.T) {
	f := newOfferTableFixture(t)
	id := "11111111-2222-4333-8444-555555555555"
	e := f.peerEntry(id, "peer [cccccc]@f")
	if err := f.table.admit(e, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if _, err := f.table.apply(e.key, acceptMsg(id), incoming, f.now); err != nil {
		t.Fatalf("accept: %v", err)
	}
	f.table.mu.Lock()
	entry := f.table.entries[e.key]
	end := entry.end
	f.table.mu.Unlock()

	// Six minutes past the accept is past the default five-minute resume window,
	// but no clock advance has run the expiry timer, so the copy judges the record.
	clock := newFakeClock(f.now.Add(6 * time.Minute))
	copy := newFileCopy(clock, f.table, nil)
	copy.expiryKeys = []offerKey{e.key}
	dir := fileDirection{src: &oneSource{rec: []byte{9}}, dst: &recordingSink{}, meter: fastMeter(), end: end}
	done := make(chan error, 1)
	go func() { done <- copy.run([]fileDirection{dir}) }()
	select {
	case err := <-done:
		if code := status.Code(err); code != codes.DeadlineExceeded {
			t.Fatalf("end code = %v, want DeadlineExceeded", code)
		}
	case <-time.After(eventTimeout):
		t.Fatal("a late toward-sender record did not end the copy")
	}
}

// TestOfferTableRestoreGetsNewTransferEnd checks that restoring an entry after a
// failed decline or result hand-off gives it a fresh transfer end, so a later
// Transfer stream is not ended at once by the end the answer closed.
func TestOfferTableRestoreGetsNewTransferEnd(t *testing.T) {
	outKey := func(a AgentID) offerKey {
		return offerKey{side: localOfferSide, sender: string(a), offerID: transferTestOffer, dir: outgoing}
	}
	t.Run("decline abort", func(t *testing.T) {
		tb := newTransferBroker(t)
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		// A local pair still offered: a decline answers it.
		now := tb.clock.Now()
		admit := func(dir offerDir, local AgentID, localAddr, other string, paired AgentID) {
			e := offerEntry{
				key:          offerKey{side: localOfferSide, sender: string(a.id), offerID: transferTestOffer, dir: dir},
				local:        local,
				localAddress: localAddr,
				accountKey:   1,
				other:        other,
				delivery:     "channel",
				size:         1,
				state:        offerStateOffered,
				offeredAt:    now,
				offersUntil:  now.Add(time.Hour),
				pairedLocal:  paired,
			}
			if err := tb.b.offers.admit(e, now); err != nil {
				t.Fatalf("admit %v: %v", dir, err)
			}
		}
		joinTestTopic(t, tb, a.id, b.id)
		admit(outgoing, a.id, a.uniqueAddress, fullUniqueAddress(t, tb, b.uniqueAddress), b.id)
		admit(incoming, b.id, b.uniqueAddress, fullUniqueAddress(t, tb, a.uniqueAddress), a.id)
		pre, paired, _, member := tb.b.offers.prepareAnswer(b.id, transferTestOffer, fullUniqueAddress(t, tb, a.uniqueAddress), declineMsg(transferTestOffer), true, "m-decline", tb.clock.Now())
		if member != "" {
			t.Fatalf("prepareAnswer: %s", member)
		}
		// The hand-off failed: the entry returns to offered.
		tb.b.offers.revoke(pre, paired, "m-decline", "decline")
		assertEntryEndOpen(t, tb, outKey(a.id))
		// An accept then joins normally instead of ending the streams at once.
		accept := &localpb.FileMessage{OfferId: transferTestOffer, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Key: make([]byte, 32)}}}
		if _, _, _, member := tb.b.offers.prepareAnswer(b.id, transferTestOffer, fullUniqueAddress(t, tb, a.uniqueAddress), accept, true, "m-accept", tb.clock.Now()); member != "" {
			t.Fatalf("accept: %s", member)
		}
		aStream := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, b.uniqueAddress))
		bStream := sendTransferUp(t, tb.client, transferOpen(string(b.id), transferTestOffer, a.uniqueAddress))
		if got := recvTransferOpened(t, aStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
			t.Fatalf("sender path = %v, want local", got)
		}
		if got := recvTransferOpened(t, bStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
			t.Fatalf("receiver path = %v, want local", got)
		}
	})
	t.Run("result revoke", func(t *testing.T) {
		tb := newTransferBroker(t)
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		admitLocalPair(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, transferTestOffer)
		pre, paired, finish, member := tb.b.offers.prepareAnswer(b.id, transferTestOffer, fullUniqueAddress(t, tb, a.uniqueAddress), resultMsg(transferTestOffer, "cancelled", "cancelled"), true, "m-result", tb.clock.Now())
		if member != "" {
			t.Fatalf("prepareAnswer: %s", member)
		}
		if finish != nil {
			tb.b.offers.logFinished(*finish)
		}
		tb.b.offers.revoke(pre, paired, "m-result", "result")
		assertEntryEndOpen(t, tb, outKey(a.id))
		aStream := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, b.uniqueAddress))
		bStream := sendTransferUp(t, tb.client, transferOpen(string(b.id), transferTestOffer, a.uniqueAddress))
		if got := recvTransferOpened(t, aStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
			t.Fatalf("sender path = %v, want local", got)
		}
		if got := recvTransferOpened(t, bStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
			t.Fatalf("receiver path = %v, want local", got)
		}
	})
}

// assertEntryEndOpen fails when key's entry is gone or its transfer end is
// already closed.
func assertEntryEndOpen(t *testing.T, tb *testBroker, key offerKey) {
	t.Helper()
	tb.b.offers.mu.Lock()
	entry, ok := tb.b.offers.entries[key]
	var end *transferEnd
	if ok {
		end = entry.end
	}
	tb.b.offers.mu.Unlock()
	if !ok {
		t.Fatalf("the restored entry %+v is gone", key)
	}
	if end == nil {
		t.Fatalf("the restored entry %+v has no transfer end", key)
	}
	select {
	case <-end.done:
		t.Fatalf("the restored entry %+v has an already-closed transfer end", key)
	default:
	}
}

// TestOfferTableRestoreClosesOldEndForJoinedStream checks that a Transfer stream
// that joined an entry during a failed accept hand-off ends with the rollback,
// because the restore closes the end the stream watches before installing a fresh
// one.
func TestOfferTableRestoreClosesOldEndForJoinedStream(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	now := tb.clock.Now()
	admit := func(dir offerDir, local AgentID, localAddr, other string, paired AgentID) {
		e := offerEntry{
			key:          offerKey{side: localOfferSide, sender: string(a.id), offerID: transferTestOffer, dir: dir},
			local:        local,
			localAddress: localAddr,
			accountKey:   1,
			other:        other,
			delivery:     "channel",
			size:         1,
			state:        offerStateOffered,
			offeredAt:    now,
			offersUntil:  now.Add(time.Hour),
			pairedLocal:  paired,
		}
		if err := tb.b.offers.admit(e, now); err != nil {
			t.Fatalf("admit %v: %v", dir, err)
		}
	}
	joinTestTopic(t, tb, a.id, b.id)
	admit(outgoing, a.id, a.uniqueAddress, fullUniqueAddress(t, tb, b.uniqueAddress), b.id)
	admit(incoming, b.id, b.uniqueAddress, fullUniqueAddress(t, tb, a.uniqueAddress), a.id)
	accept := &localpb.FileMessage{OfferId: transferTestOffer, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Key: make([]byte, 32)}}}
	pre, paired, _, member := tb.b.offers.prepareAnswer(b.id, transferTestOffer, fullUniqueAddress(t, tb, a.uniqueAddress), accept, true, "m-accept", tb.clock.Now())
	if member != "" {
		t.Fatalf("prepareAnswer: %s", member)
	}
	// A Transfer stream joins the now-accepted entry and waits for its partner.
	stream := sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, b.uniqueAddress))
	next := startRecv(stream)
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		if _, _, locals := tb.b.offers.transfers.sizes(); locals == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if _, _, locals := tb.b.offers.transfers.sizes(); locals != 1 {
		t.Fatal("the stream did not join the accepted entry")
	}
	// The accept's hand-off fails: the entry rolls back, closing the end the stream
	// watches.
	tb.b.offers.revoke(pre, paired, "m-accept", "accept")
	select {
	case got := <-next:
		if got.err == nil {
			t.Fatalf("the joined stream carried %v, want an end", got.rec)
		}
		if code := status.Code(got.err); code != codes.Unavailable {
			t.Fatalf("the joined stream ended %v, want connection_lost", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the joined stream outlived its entry's rollback")
	}
}

// TestFileSpliceResumeCompletesAtLowBandwidth checks that the total bound covers
// every byte a sender may forward: at a low bandwidth with the default resume
// window, a transfer that loses its connection and resumes on a second one,
// resending its data, completes on the injected clock, because the bound counts
// the sender's whole cap (2*size + 64 MiB) plus a Start and an End per connection.
func TestFileSpliceResumeCompletesAtLowBandwidth(t *testing.T) {
	tb := newTransferBroker(t)
	tb.cfg.setValue("files.bandwidth", config.Value{Kind: config.KindInt, Int: 1})
	a, b, aStream, bStream := openLocalSpliceSize(t, tb, transferTestOffer, 64<<10)
	record := make([]byte, 64<<10)
	forward := func() {
		t.Helper()
		for i := 0; i < 2; i++ {
			if err := aStream.Send(transferRecord(record)); err != nil {
				t.Fatalf("send %d: %v", i, err)
			}
			if got := recvTransferRecord(t, bStream); len(got) != len(record) {
				t.Fatalf("record %d = %d bytes, want %d", i, len(got), len(record))
			}
		}
	}

	// The first connection forwards two records and is then lost; the entry
	// survives the loss, which is what lets the adapters resume.
	forward()
	if err := aStream.CloseSend(); err != nil {
		t.Fatalf("close the first connection: %v", err)
	}
	assertStreamEnds(t, aStream, localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST)
	assertStreamEnds(t, bStream, localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST)
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		if _, _, locals := tb.b.offers.transfers.sizes(); locals == 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if _, _, locals := tb.b.offers.transfers.sizes(); locals != 0 {
		t.Fatal("the lost connection stayed in the registry")
	}

	// The resume opens a second connection and resends the data from the start,
	// with the same entry's total bound still counting.
	aStream = sendTransferUp(t, tb.client, transferOpen(string(a.id), transferTestOffer, b.uniqueAddress))
	bStream = sendTransferUp(t, tb.client, transferOpen(string(b.id), transferTestOffer, a.uniqueAddress))
	recvTransferOpened(t, aStream)
	recvTransferOpened(t, bStream)
	forward()
}

// TestFileCopyDoneAfterEndJudgedAtArrival checks that a Done toward the sending
// agent that arrives after the End is judged at its own arrival: past the entry's
// deadline it is not forwarded, even before the expiry timer fires.
func TestFileCopyDoneAfterEndJudgedAtArrival(t *testing.T) {
	f := newOfferTableFixture(t)
	id := "11111111-2222-4333-8444-555555555555"
	e := f.peerEntry(id, "peer [cccccc]@"+testFingerprint)
	if err := f.table.admit(e, f.now); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if _, err := f.table.apply(e.key, acceptMsg(id), incoming, f.now); err != nil {
		t.Fatalf("accept: %v", err)
	}
	f.table.mu.Lock()
	end := f.table.entries[e.key].end
	f.table.mu.Unlock()
	// An End reached at accept+1m, moving the progress clock there; the deadline is
	// accept+6m after the default five-minute resume window.
	f.table.setProgress([]offerKey{e.key}, f.now.Add(time.Minute))
	// The Done arrives at accept+6m+1s, past that deadline, with no clock advance to
	// run the expiry timer, so the copy judges the record at its arrival.
	clock := newFakeClock(f.now.Add(6*time.Minute + time.Second))
	copy := newFileCopy(clock, f.table, nil)
	copy.expiryKeys = []offerKey{e.key}
	dir := fileDirection{src: &oneSource{rec: []byte{1}}, dst: &recordingSink{}, meter: fastMeter(), end: end}
	done := make(chan error, 1)
	go func() { done <- copy.run([]fileDirection{dir}) }()
	select {
	case err := <-done:
		if code := status.Code(err); code != codes.DeadlineExceeded {
			t.Fatalf("end code = %v, want DeadlineExceeded", code)
		}
	case <-time.After(eventTimeout):
		t.Fatal("a Done past the deadline was not judged at its arrival")
	}
}

// scriptedTransferStream is a fake Transfer server stream whose Recv returns
// the messages a test scripts and whose Send records the records the Broker
// forwards.
type scriptedTransferStream struct {
	grpc.ServerStream
	ctx  context.Context
	recv func() (*localpb.TransferUp, error)
	mu   sync.Mutex
	sent []*localpb.TransferDown
}

func (s *scriptedTransferStream) Context() context.Context { return s.ctx }

func (s *scriptedTransferStream) Send(m *localpb.TransferDown) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, m)
	return nil
}

func (s *scriptedTransferStream) Recv() (*localpb.TransferUp, error) { return s.recv() }

// records returns the records the Broker sent to the stream.
func (s *scriptedTransferStream) records() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for _, m := range s.sent {
		if rec := m.GetRecord(); rec != nil {
			out = append(out, string(rec))
		}
	}
	return out
}

// TestFileSpliceForwardsRecordReadBeforeCancel checks that a local splice
// forwards the record its first-opened stream sent before that stream and the
// Broker's reader see its cancellation.
//
// The streams are scripted because with gRPC streams a cancel right after Send
// can reach the server before its Recv returns the buffered record.
func TestFileSpliceForwardsRecordReadBeforeCancel(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	admitLocalPair(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, transferTestOffer)

	outKey := offerKey{side: localOfferSide, sender: string(a.id), offerID: transferTestOffer, dir: outgoing}
	inKey := offerKey{side: localOfferSide, sender: string(a.id), offerID: transferTestOffer, dir: incoming}
	var outEntry, inEntry *offerEntry
	tb.b.offers.mu.Lock()
	if e := tb.b.offers.entries[outKey]; e != nil {
		outEntry = snapshotEntry(e)
	}
	if e := tb.b.offers.entries[inKey]; e != nil {
		inEntry = snapshotEntry(e)
	}
	tb.b.offers.mu.Unlock()
	if outEntry == nil || inEntry == nil {
		t.Fatal("the local entries were not admitted")
	}

	senderCtx, cancelSender := context.WithCancel(context.Background())
	defer cancelSender()
	receiverCtx, cancelReceiver := context.WithCancel(context.Background())
	defer cancelReceiver()

	senderStream := &scriptedTransferStream{ctx: senderCtx}
	senderStream.recv = func() (*localpb.TransferUp, error) {
		<-senderCtx.Done()
		return nil, status.FromContextError(senderCtx.Err()).Err()
	}
	receiverStream := &scriptedTransferStream{ctx: receiverCtx}
	var receiverEnd *localEnd
	recvs := 0
	receiverStream.recv = func() (*localpb.TransferUp, error) {
		recvs++
		switch recvs {
		case 1:
			return transferRecord([]byte("warmup")), nil
		case 2:
			// Cancellation reaches awaitLocalSplice before the reader returns
			// the record, so copyOne must still forward it.
			cancelReceiver()
			receiverEnd.requestCancel()
			return transferRecord([]byte("Abort{token_rejected}")), nil
		default:
			return nil, status.FromContextError(receiverCtx.Err()).Err()
		}
	}

	// The receiver opens first, so its handler awaits the splice when the
	// sender joins.
	receiverDone := make(chan error, 1)
	go func() {
		receiverDone <- tb.b.beginLocalTransferWith(receiverCtx, receiverStream, inEntry, false, Caller{})
	}()
	deadline := time.Now().Add(eventTimeout)
	for receiverEnd == nil {
		tb.b.offers.transfers.mu.Lock()
		receiverEnd = tb.b.offers.transfers.locals[localJoinKey{offerID: transferTestOffer, dir: incoming}]
		tb.b.offers.transfers.mu.Unlock()
		if receiverEnd != nil {
			break
		}
		if !time.Now().Before(deadline) {
			t.Fatal("the receiver stream did not register")
		}
		time.Sleep(time.Millisecond)
	}
	senderDone := make(chan error, 1)
	go func() {
		senderDone <- tb.b.beginLocalTransferWith(senderCtx, senderStream, outEntry, false, Caller{})
	}()

	for _, stream := range []struct {
		name string
		done <-chan error
	}{{"sender", senderDone}, {"receiver", receiverDone}} {
		select {
		case err := <-stream.done:
			if detail := errorDetailOf(t, err); detail.Code != localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST {
				t.Fatalf("%s stream ended with %v, want connection_lost", stream.name, detail.Code)
			}
		case <-time.After(eventTimeout):
			t.Fatalf("%s stream did not end", stream.name)
		}
	}

	records := senderStream.records()
	if len(records) != 2 || records[0] != "warmup" || !strings.Contains(records[1], "token_rejected") {
		t.Fatalf("sender stream records = %q, want the warmup and the Abort record", records)
	}
}

// TestFileSpliceFirstSideCancelAbortsHandoffWait checks that when the
// first-opened stream of a local direct-transport splice cancels while the
// Broker waits for the adapters' handoff authentication, the wait ends promptly
// with connection_lost instead of its timeout.
func TestFileSpliceFirstSideCancelAbortsHandoffWait(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	admitLocalPair(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, transferTestOffer)

	bStream, bCancel := startTransfer(t, tb.client,
		transferOpenDirect(string(b.id), transferTestOffer, a.uniqueAddress))
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		if _, _, locals := tb.b.offers.transfers.sizes(); locals == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if _, _, locals := tb.b.offers.transfers.sizes(); locals != 1 {
		t.Fatal("the receiver stream did not register")
	}
	aStream, _ := startTransfer(t, tb.client,
		transferOpenDirect(string(a.id), transferTestOffer, b.uniqueAddress))
	recvTransferHandoff(t, aStream)
	recvTransferHandoff(t, bStream)
	bCancel()
	expectTransferStreamEnd(t, aStream, codes.Unavailable, localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST)
	assertRegistryEmpty(t, tb.b)
}

// TestFileSpliceOpenedStreamCanceledWithoutPartner checks that a local Transfer
// stream opened and canceled before its partner arrives ends connection_lost
// and leaves the joined registry empty.
func TestFileSpliceOpenedStreamCanceledWithoutPartner(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	admitLocalPair(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, transferTestOffer)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := tb.client.Transfer(ctx)
	if err != nil {
		t.Fatalf("Transfer: %v", err)
	}
	if err := stream.Send(transferOpen(string(a.id), transferTestOffer, b.uniqueAddress)); err != nil {
		t.Fatalf("send open: %v", err)
	}
	deadline := time.Now().Add(eventTimeout)
	for {
		if _, _, locals := tb.b.offers.transfers.sizes(); locals == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the local stream did not register")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if _, err = stream.Recv(); err == nil {
		t.Fatal("the canceled stream carried a message, want an end")
	}
	deadline = time.Now().Add(eventTimeout)
	for {
		if _, _, locals := tb.b.offers.transfers.sizes(); locals == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the canceled stream stayed in the joined registry")
		}
		time.Sleep(time.Millisecond)
	}
}

// heldExpiryClock holds the registration of the timer for the entry deadline
// until the test either waits for the timer or advances the clock. Advancing
// first reproduces the window between armExpiry's Now read and its AfterFunc
// call deterministically; waiting lets armExpiry register the timer before the
// advance. A registration is identified by the deadline it schedules, so it
// does not depend on how many times the clock is read.
type heldExpiryClock struct {
	*fakeClock

	deadline    time.Time
	atExpiryNow chan struct{}
	atOnce      sync.Once

	advanced    chan struct{}
	advanceOnce sync.Once
	released    chan struct{}
	releaseOnce sync.Once
}

func newHeldExpiryClock(base *fakeClock, deadline time.Time) *heldExpiryClock {
	return &heldExpiryClock{
		fakeClock:   base,
		deadline:    deadline,
		atExpiryNow: make(chan struct{}),
		advanced:    make(chan struct{}),
		released:    make(chan struct{}),
	}
}

func (c *heldExpiryClock) AfterFunc(d time.Duration, f func()) Timer {
	if c.fakeClock.Now().Add(d).Equal(c.deadline) {
		c.atOnce.Do(func() { close(c.atExpiryNow) })
		select {
		case <-c.advanced:
		case <-c.released:
		}
	}
	return c.fakeClock.AfterFunc(d, f)
}

func (c *heldExpiryClock) Advance(d time.Duration) {
	c.advanceOnce.Do(func() { close(c.advanced) })
	c.fakeClock.Advance(d)
}

// WaitTimerAt releases the held registration and waits for the timer at.
func (c *heldExpiryClock) WaitTimerAt(t testing.TB, at time.Time) {
	t.Helper()
	c.releaseOnce.Do(func() { close(c.released) })
	c.fakeClock.WaitTimerAt(t, at)
}

// TestFileCopyExpiryWaitsForArmedTimer checks that the copy's expiry timer is
// armed before the fake clock advances past the deadline. Advancing between
// armExpiry's Now read and its AfterFunc call arms the timer from the advanced
// clock, past the deadline, so the copy never ends.
func TestFileCopyExpiryWaitsForArmedTimer(t *testing.T) {
	start := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	base := newFakeClock(start)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	table := newOfferTable(
		base.Now,
		func() time.Duration { return time.Minute },
		func() time.Duration { return 30 * time.Minute },
		logger,
		func(offerSide) string { return "direct" },
	)
	const offerID = "11111111-2222-4333-8444-555555555555"
	entry := offerEntry{
		key:            offerKey{side: localOfferSide, sender: "alice", offerID: offerID, dir: outgoing},
		local:          "alice",
		localAddress:   "alice [aaaaaa]@" + testFingerprint,
		accountKey:     1,
		other:          "bob [bbbbbb]@" + testFingerprint,
		delivery:       "channel",
		size:           1,
		state:          offerStateAccepted,
		offeredAt:      start,
		acceptedAt:     start,
		lastToReceiver: start,
		offersUntil:    start.Add(time.Hour),
	}
	if err := table.admit(entry, start); err != nil {
		t.Fatalf("admit: %v", err)
	}
	table.mu.Lock()
	end := table.entries[entry.key].end
	table.mu.Unlock()
	deadline, ok := table.deadlineOf(entry.key)
	if !ok {
		t.Fatal("the entry has no deadline")
	}
	clock := newHeldExpiryClock(base, deadline)

	src := &blockingSource{stop: make(chan struct{})}
	copy := newFileCopy(clock, table, func() { close(src.stop) })
	copy.ends = []*transferEnd{end}
	copy.expiryKeys = []offerKey{entry.key}
	done := make(chan error, 1)
	go func() {
		done <- copy.run([]fileDirection{{
			src:            src,
			dst:            &recordingSink{},
			towardReceiver: true,
			key:            entry.key,
			end:            end,
		}})
	}()

	select {
	case <-clock.atExpiryNow:
	case <-time.After(eventTimeout):
		t.Fatal("armExpiry did not register the expiry timer")
	}
	clock.WaitTimerAt(t, deadline)
	clock.Advance(deadline.Sub(start) + time.Second)

	select {
	case err := <-done:
		if code := status.Code(err); code != codes.DeadlineExceeded {
			t.Fatalf("end code = %v, want DeadlineExceeded (err %v)", code, err)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the copy did not end by its deadline")
	}
}
