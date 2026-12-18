package transfer

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// recordSink collects the records an engine puts on its Transfer streams.
type recordSink struct {
	mu      sync.Mutex
	records [][]byte
}

func (s *recordSink) add(b []byte) {
	s.mu.Lock()
	s.records = append(s.records, append([]byte(nil), b...))
	s.mu.Unlock()
}

func (s *recordSink) all() [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([][]byte(nil), s.records...)
}

// recordingStream records each record a client sends before forwarding it.
type recordingStream struct {
	localpb.Local_TransferClient
	sink *recordSink
}

func (s *recordingStream) Send(up *localpb.TransferUp) error {
	if r := up.GetRecord(); r != nil && s.sink != nil {
		s.sink.add(r)
	}
	return s.Local_TransferClient.Send(up)
}

// dialTransferServer starts a fake Broker whose Transfer streams are spliced
// and returns a client of it.
func dialTransferServer(t *testing.T, h peerstest.Handlers) localpb.LocalClient {
	t.Helper()
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, h)
	cc, err := grpc.NewClient("unix://"+path, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dialing the fake Broker: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return localpb.NewLocalClient(cc)
}

// channelPair is two engines that route their file messages to each other and
// whose Transfer streams meet in one fake Broker.
type channelPair struct {
	aEng, bEng     *Engine
	aLocal, bLocal *fakeLocal
	aSink, bSink   *reportSink
	sink           *recordSink
	aAddr, bAddr   string
	dir            string
}

// newChannelPair builds the pair over the given clock and Transfer answer.
func newChannelPair(t *testing.T, clock clock, h peerstest.Handlers) *channelPair {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "inbox")
	return newChannelPairPolicy(t, clock, h, dir, policyAt(dir, 30*time.Minute, 5*time.Minute), policyAt(dir, 30*time.Minute, 5*time.Minute))
}

// newChannelPairPolicy builds the pair over explicit policies.
func newChannelPairPolicy(t *testing.T, clock clock, h peerstest.Handlers, dir string, aPolicy, bPolicy *localpb.FilePolicy) *channelPair {
	t.Helper()
	aSink := newReportSink(64)
	bSink := newReportSink(64)
	sink := &recordSink{}
	real := dialTransferServer(t, h)
	aLocal := &fakeLocal{
		policyFn:       func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return aPolicy, nil },
		transferClient: real,
		recordSink:     sink,
	}
	bLocal := &fakeLocal{
		policyFn:       func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return bPolicy, nil },
		transferClient: real,
		recordSink:     sink,
	}
	aEng := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return aLocal, "a", true }, clock: clock, OnEvent: aSink.onEvent})
	bEng := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return bLocal, "b", true }, AcceptOffers: true, clock: clock, OnEvent: bSink.onEvent})
	p := &channelPair{
		aEng: aEng, bEng: bEng,
		aLocal: aLocal, bLocal: bLocal,
		aSink: aSink, bSink: bSink,
		sink:  sink,
		aAddr: "alice [aa]@" + testFingerprint,
		bAddr: "bob [bb]@" + testFingerprint,
		dir:   dir,
	}
	aLocal.setSend(routeFunc(bEng, p.aAddr, true))
	bLocal.setSend(routeFunc(aEng, p.bAddr, true))
	t.Cleanup(aEng.Close)
	t.Cleanup(bEng.Close)
	return p
}

// writePatternFile writes size bytes with a distinctive pattern.
func writePatternFile(t *testing.T, size int) (string, []byte) {
	t.Helper()
	content := make([]byte, size)
	pattern := []byte("PEERS-SEALED-PATTERN-0123456789-abcdefghijklmnopqrstuvwxyz")
	for i := range content {
		content[i] = pattern[i%len(pattern)]
	}
	path := filepath.Join(t.TempDir(), "f.bin")
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatalf("writing the test file: %v", err)
	}
	return path, content
}

// startChannelTransfer sends path to b and accepts it, returning the offer id,
// the path and the content.
func (p *channelPair) startChannelTransfer(t *testing.T) (string, string, []byte) {
	t.Helper()
	path, content := writePatternFile(t, InlineMax+50_000)
	offer, err := p.aEng.SendFile(context.Background(), p.bAddr, path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if offer.Delivery != deliveryChannel || offer.State != StateHashing {
		t.Fatalf("offer = %+v, want channel/hashing", offer)
	}
	if ev := p.aSink.next(t); ev.Kind != KindOfferSent {
		t.Fatalf("sender report = %v, want offer_sent", ev.Kind)
	}
	if ev := p.bSink.next(t); ev.Kind != KindOffered {
		t.Fatalf("receiver report = %v, want offered", ev.Kind)
	}
	if _, err := p.bEng.AcceptFile(context.Background(), offer.OfferID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	return offer.OfferID, path, content
}

// awaitBoth waits for the sender's completed report and the receiver's
// received report.
func (p *channelPair) awaitBoth(t *testing.T) {
	t.Helper()
	for {
		ev := p.aSink.next(t)
		if ev.Kind == KindAccepted {
			continue
		}
		if ev.Kind != KindCompleted || ev.Transfer.State != StateCompleted {
			t.Fatalf("sender report = %v/%v, want completed", ev.Kind, ev.Transfer.State)
		}
		break
	}
	if ev := p.bSink.next(t); ev.Kind != KindReceived || ev.Transfer.State != StateCompleted {
		t.Fatalf("receiver report = %v/%v, want received/completed", ev.Kind, ev.Transfer.State)
	}
}

func TestChannelTransferCompletes(t *testing.T) {
	p := newChannelPair(t, nil, peerstest.Handlers{Transfer: peerstest.TransferSplice()})
	_, _, content := p.startChannelTransfer(t)
	p.awaitBoth(t)

	list := p.bEng.Transfers().Incoming
	if len(list) != 1 || list[0].State != StateCompleted || list[0].LocalPath == "" {
		t.Fatalf("incoming = %+v, want one completed transfer with a local path", list)
	}
	got, err := os.ReadFile(list[0].LocalPath)
	if err != nil {
		t.Fatalf("reading the received file: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Errorf("received %d bytes, want %d", len(got), len(content))
	}
	if list[0].Bytes != int64(len(content)) {
		t.Errorf("bytes = %d, want %d", list[0].Bytes, len(content))
	}
	entries, _ := os.ReadDir(p.dir)
	if len(entries) != 1 || strings.HasPrefix(entries[0].Name(), partPrefix) {
		t.Errorf("receiving directory holds %v, want one published file and no part file", entries)
	}
}

func TestChannelRecordsStaySealed(t *testing.T) {
	p := newChannelPair(t, nil, peerstest.Handlers{Transfer: peerstest.TransferSplice()})
	_, _, content := p.startChannelTransfer(t)
	p.awaitBoth(t)

	pattern := content[:64]
	records := p.sink.all()
	if len(records) == 0 {
		t.Fatal("no records crossed the connection")
	}
	var starts, readies int
	for _, raw := range records {
		rec, err := unmarshalRecord(raw)
		if err != nil {
			t.Fatalf("a record does not parse: %v", err)
		}
		if bytes.Contains(raw, pattern) {
			t.Fatalf("a record carries the file's plaintext")
		}
		switch {
		case rec.GetStart() != nil:
			starts++
			if len(rec.GetStart().GetToken()) != 32 || len(rec.GetStart().GetNonce()) != 16 {
				t.Errorf("Start token/nonce = %d/%d, want 32/16", len(rec.GetStart().GetToken()), len(rec.GetStart().GetNonce()))
			}
		case rec.GetReady() != nil:
			readies++
			if len(rec.GetReady().GetNonce()) != 16 {
				t.Errorf("Ready nonce = %d, want 16", len(rec.GetReady().GetNonce()))
			}
		case rec.GetSealed() != nil:
		case rec.GetAbort() != nil:
			t.Errorf("a clear Abort was sent on a healthy transfer: %v", rec.GetAbort())
		default:
			t.Errorf("an empty record crossed the connection")
		}
	}
	if starts != 1 || readies != 1 {
		t.Errorf("records carried %d Starts and %d Readys, want one of each", starts, readies)
	}
}

// channelKeyPair returns a key pair whose public key goes in the offer.
func channelKeyPair(t *testing.T) (*ecdh.PrivateKey, []byte) {
	t.Helper()
	priv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	return priv, priv.PublicKey().Bytes()
}

// spliceOptions controls the test Broker that stands in for TransferSplice.
type spliceOptions struct {
	// refusePairs refuses the first n joined pairs with ResourceExhausted.
	refusePairs int
	// dropAfter ends the first admitted pair after n forwarded records.
	dropAfter int
	// dropEvery applies dropAfter to every admitted pair.
	dropEvery bool
	// stall forwards nothing after pairing.
	stall bool
	// endCode ends a dropped pair with this status; Unavailable by default.
	endCode codes.Code
	// forwarded sees each forwarded record of an admitted pair and reports
	// whether the pair ends after it.
	forwarded func(pair, n int, rec []byte) bool
	// dropped receives once when a pair ends after dropAfter records.
	dropped chan struct{}
	// refused receives once for each refused pair.
	refused chan struct{}
	// gate, when non-nil, runs after a half forwards one record and may block
	// that direction; it receives the half's agent id and the number of records
	// that half forwarded so far. While a gate holds a half, its reader keeps
	// draining the stream into recs below so the sender's flow control never
	// blocks its send loop.
	gate func(agent string, n int)
}

// scriptSplice is a test Broker that pairs Transfer streams and can refuse,
// drop or count them.
type scriptSplice struct {
	opts    *spliceOptions
	mu      sync.Mutex
	pending map[string]*scriptHalf
	pairs   int
}

type scriptHalf struct {
	stream  localpb.Local_TransferServer
	partner *scriptHalf
	joined  chan *scriptHalf
	// opened is closed once this half sent its Opened answer, so neither side
	// forwards a record before the destination saw Opened.
	opened chan struct{}
	done   chan struct{}
	once   sync.Once
	// sendMu guards the writes to this half's stream: its own Opened and the
	// partner's forwarded records.
	sendMu  sync.Mutex
	agent   string
	pair    int
	endCode codes.Code
}

// send writes one message on this half's stream, one writer at a time.
func (h *scriptHalf) send(msg *localpb.TransferDown) error {
	h.sendMu.Lock()
	defer h.sendMu.Unlock()
	return h.stream.Send(msg)
}

func (h *scriptHalf) finish() { h.once.Do(func() { close(h.done) }) }

// newScriptedSplice returns a Handlers with the scripted Transfer answer.
func newScriptedSplice(o *spliceOptions) peerstest.Handlers {
	s := &scriptSplice{opts: o, pending: make(map[string]*scriptHalf)}
	return peerstest.Handlers{Transfer: s.serve}
}

// scriptServerStream is a Transfer stream a test drives directly: Recv yields
// the test's messages and Send blocks until the test reads the answer, recording
// whether two sends overlap.
type scriptServerStream struct {
	localpb.Local_TransferServer
	ctx     context.Context
	recv    chan *localpb.TransferUp
	entered chan *localpb.TransferDown
	sent    chan *localpb.TransferDown
	mu      sync.Mutex
	sending int
	overlap bool
}

func newScriptServerStream(ctx context.Context) *scriptServerStream {
	return &scriptServerStream{
		ctx:     ctx,
		recv:    make(chan *localpb.TransferUp, 8),
		entered: make(chan *localpb.TransferDown, 8),
		sent:    make(chan *localpb.TransferDown),
	}
}

func (s *scriptServerStream) Context() context.Context { return s.ctx }

func (s *scriptServerStream) Recv() (*localpb.TransferUp, error) {
	select {
	case up, ok := <-s.recv:
		if !ok {
			return nil, io.EOF
		}
		return up, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

func (s *scriptServerStream) Send(down *localpb.TransferDown) error {
	s.mu.Lock()
	s.sending++
	if s.sending > 1 {
		s.overlap = true
	}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.sending--
		s.mu.Unlock()
	}()
	select {
	case s.entered <- down:
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
	select {
	case s.sent <- down:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func (s *scriptServerStream) overlapped() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.overlap
}

func TestScriptedSpliceSendsOpenedBeforeRecords(t *testing.T) {
	const offerID = "11111111-1111-4111-8111-111111111111"
	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	ctxB, cancelB := context.WithCancel(context.Background())
	defer cancelB()
	a := newScriptServerStream(ctxA)
	b := newScriptServerStream(ctxB)
	s := &scriptSplice{opts: &spliceOptions{}, pending: make(map[string]*scriptHalf)}
	errs := make(chan error, 2)
	open := func(agent string) *localpb.TransferUp {
		return &localpb.TransferUp{Msg: &localpb.TransferUp_Open{Open: &localpb.TransferOpen{AgentId: agent, OfferId: offerID}}}
	}
	a.recv <- open("a")
	b.recv <- open("b")
	go func() { errs <- s.serve(a) }()
	go func() { errs <- s.serve(b) }()

	// Unblock a's Opened, then wait for b's Opened to enter Send and stay
	// blocked there while the test feeds a's first record.
	if ev := <-a.entered; ev.GetOpened() == nil {
		t.Fatalf("a's first answer = %v, want Opened", ev)
	}
	<-a.sent
	if ev := <-b.entered; ev.GetOpened() == nil {
		t.Fatalf("b's first answer = %v, want Opened", ev)
	}
	a.recv <- &localpb.TransferUp{Msg: &localpb.TransferUp_Record{Record: []byte{1}}}
	select {
	case ev := <-b.entered:
		t.Fatalf("the splice forwarded %v to b while its Opened was still being sent", ev)
	case <-time.After(200 * time.Millisecond):
	}
	if ev := <-b.sent; ev.GetOpened() == nil {
		t.Fatalf("b's Opened answer = %v", ev)
	}
	select {
	case rec := <-b.sent:
		if rec.GetOpened() != nil {
			t.Fatalf("b received a second Opened: %v", rec)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the splice did not forward a's record to b")
	}
	if a.overlapped() || b.overlapped() {
		t.Fatal("two sends on one Transfer stream overlapped")
	}

	cancelA()
	cancelB()
	for i := 0; i < 2; i++ {
		select {
		case err := <-errs:
			if err == nil {
				t.Fatal("a serve goroutine ended without a stream error")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a serve goroutine did not return after its stream ended")
		}
	}
}

func (s *scriptSplice) serve(stream localpb.Local_TransferServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	open := first.GetOpen()
	if open == nil {
		return status.Error(codes.InvalidArgument, "a Transfer stream must open first")
	}
	key := open.GetOfferId()
	half := &scriptHalf{stream: stream, joined: make(chan *scriptHalf, 1), opened: make(chan struct{}), done: make(chan struct{}), agent: open.GetAgentId()}
	s.mu.Lock()
	partner := s.pending[key]
	if partner == nil {
		s.pending[key] = half
		s.mu.Unlock()
		select {
		case partner = <-half.joined:
		case <-stream.Context().Done():
			s.mu.Lock()
			if s.pending[key] == half {
				delete(s.pending, key)
			}
			s.mu.Unlock()
			return stream.Context().Err()
		}
		half.partner = partner
		return s.copyHalf(half)
	}
	delete(s.pending, key)
	s.pairs++
	partner.partner = half
	half.partner = partner
	partner.pair = s.pairs
	half.pair = s.pairs
	s.mu.Unlock()
	partner.joined <- half
	return s.copyHalf(half)
}

func (s *scriptSplice) copyHalf(h *scriptHalf) error {
	pair := h.pair
	if pair <= s.opts.refusePairs {
		h.finish()
		if s.opts.refused != nil {
			select {
			case s.opts.refused <- struct{}{}:
			default:
			}
		}
		return status.Error(codes.ResourceExhausted, "busy")
	}
	if err := h.send(&localpb.TransferDown{Msg: &localpb.TransferDown_Opened{
		Opened: &localpb.TransferOpened{Path: localpb.TransferPath_TRANSFER_PATH_LOCAL},
	}}); err != nil {
		h.finish()
		return err
	}
	close(h.opened)
	select {
	case <-h.partner.opened:
	case <-h.partner.done:
		h.finish()
		code := h.endCode
		if code == codes.OK {
			code = codes.Unavailable
		}
		return status.Error(code, "the other side ended before it opened")
	}
	type recvResult struct {
		msg *localpb.TransferUp
		err error
	}
	// A half held in a gate stops forwarding but must keep reading its stream:
	// otherwise the sender's writes fill the gRPC flow-control window and its
	// send loop never returns to drain the receiver's Ack from incoming. A deep
	// queue lets the reader drain the whole test transfer while the gate holds.
	queue := 1
	if s.opts.gate != nil {
		queue = 256
	}
	recs := make(chan recvResult, queue)
	go func() {
		for {
			up, err := h.stream.Recv()
			select {
			case recs <- recvResult{msg: up, err: err}:
			case <-h.done:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	if s.opts.stall {
		<-h.partner.done
		h.finish()
		return status.Error(codes.Unavailable, "the connection stalled")
	}
	forwarded := 0
	for {
		select {
		case <-h.partner.done:
			h.finish()
			code := h.endCode
			if code == codes.OK {
				code = codes.Unavailable
			}
			return status.Error(code, "the other side ended")
		case r := <-recs:
			if r.err != nil {
				h.finish()
				return r.err
			}
			if r.msg.GetRecord() == nil {
				continue
			}
			forwarded++
			stop := false
			if s.opts.forwarded != nil {
				stop = s.opts.forwarded(pair, forwarded, r.msg.GetRecord())
			}
			if !stop && (pair == 1 || s.opts.dropEvery) && s.opts.dropAfter > 0 && forwarded >= s.opts.dropAfter {
				stop = true
			}
			if stop {
				code := s.opts.endCode
				if code == codes.OK {
					code = codes.Unavailable
				}
				h.endCode = code
				h.partner.endCode = code
				h.finish()
				if s.opts.dropped != nil {
					select {
					case s.opts.dropped <- struct{}{}:
					default:
					}
				}
				return status.Error(code, "the connection dropped")
			}
			if err := h.partner.send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: r.msg.GetRecord()}}); err != nil {
				h.finish()
				return err
			}
			if s.opts.gate != nil {
				s.opts.gate(h.agent, forwarded)
			}
		}
	}
}

// waitReopenArmed waits until an engine scheduled its channel reopen.
func waitReopenArmed(t *testing.T, e *Engine, offerID string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		e.mu.Lock()
		ent := e.entries[offerID]
		armed := ent != nil && ent.conn == nil && ent.channelTimer != nil
		e.mu.Unlock()
		if armed {
			return
		}
		if time.Now().After(deadline) {
			e.mu.Lock()
			state, reason, starts, resumes := State(0), "", 0, 0
			if ent != nil {
				state, reason, starts, resumes = ent.state, ent.reason, ent.starts, ent.resumes
			}
			e.mu.Unlock()
			t.Fatalf("the engine did not schedule its reopen (state=%v reason=%q starts=%d resumes=%d)", state, reason, starts, resumes)
		}
		time.Sleep(time.Millisecond)
	}
}

// waitReopenOrEnd waits until the engine armed its reopen, and reports false
// when the transfer ended instead.
func waitReopenOrEnd(t *testing.T, e *Engine, offerID string) bool {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		e.mu.Lock()
		ent := e.entries[offerID]
		if ent != nil && ent.state.terminal() {
			e.mu.Unlock()
			return false
		}
		armed := ent != nil && ent.conn == nil && ent.channelTimer != nil
		e.mu.Unlock()
		if armed {
			return true
		}
		if time.Now().After(deadline) {
			e.mu.Lock()
			ent := e.entries[offerID]
			state, reason, starts, resumes, conn := State(0), "", 0, 0, false
			if ent != nil {
				state, reason, starts, resumes, conn = ent.state, ent.reason, ent.starts, ent.resumes, ent.conn != nil
			}
			e.mu.Unlock()
			t.Fatalf("the engine neither reopened nor ended (state=%v reason=%q starts=%d resumes=%d conn=%v)", state, reason, starts, resumes, conn)
		}
		time.Sleep(time.Millisecond)
	}
}

// waitConn waits until an engine holds an open channel connection.
func waitConn(t *testing.T, e *Engine, offerID string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		e.mu.Lock()
		ent := e.entries[offerID]
		open := ent != nil && ent.conn != nil
		e.mu.Unlock()
		if open {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the engine did not open its channel connection")
		}
		time.Sleep(time.Millisecond)
	}
}

// awaitState waits for an engine's transfer to reach state with reason.
func awaitState(t *testing.T, e *Engine, offerID string, state State, reason string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		e.mu.Lock()
		ent := e.entries[offerID]
		ok := ent != nil && ent.state == state && (reason == "" || ent.reason == reason)
		e.mu.Unlock()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			e.mu.Lock()
			gotState, gotReason := State(0), ""
			if ent := e.entries[offerID]; ent != nil {
				gotState, gotReason = ent.state, ent.reason
			}
			e.mu.Unlock()
			t.Fatalf("transfer %s is %v/%q, want %v/%q", offerID, gotState, gotReason, state, reason)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestChannelResumeAfterDrop(t *testing.T) {
	clock := newFakeClock()
	dropped := make(chan struct{}, 1)
	var mu sync.Mutex
	var afterBytes uint64
	opts := &spliceOptions{dropAfter: 8, dropped: dropped}
	opts.forwarded = func(pair, n int, rec []byte) bool {
		if pair >= 2 {
			mu.Lock()
			afterBytes += uint64(len(rec))
			mu.Unlock()
		}
		return false
	}
	p := newChannelPair(t, clock, newScriptedSplice(opts))
	offerID, _, content := p.startChannelTransfer(t)

	select {
	case <-dropped:
	case <-time.After(5 * time.Second):
		t.Fatal("the first connection did not drop")
	}
	waitReopenArmed(t, p.aEng, offerID)
	waitReopenArmed(t, p.bEng, offerID)
	clock.advance(time.Second)
	p.awaitBoth(t)

	mu.Lock()
	sent := afterBytes
	mu.Unlock()
	if sent == 0 {
		t.Error("nothing was sent after the reconnection")
	}
	if sent >= uint64(len(content))+4<<20 {
		t.Errorf("the reconnection sent %d bytes, want under the missing bytes plus 4 MiB", sent)
	}
	list := p.bEng.Transfers().Incoming
	if len(list) != 1 || list[0].State != StateCompleted {
		t.Fatalf("incoming = %+v, want one completed transfer", list)
	}
	got, err := os.ReadFile(list[0].LocalPath)
	if err != nil {
		t.Fatalf("reading the received file: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Errorf("the resumed file differs from the sent one")
	}
}

func TestChannelBusyIsRetried(t *testing.T) {
	p := newChannelPair(t, nil, newScriptedSplice(&spliceOptions{refusePairs: 2}))
	offerID, _, _ := p.startChannelTransfer(t)
	awaitState(t, p.aEng, offerID, StateCompleted, "")
	awaitState(t, p.bEng, offerID, StateCompleted, "")
}

// TestChannelSourceChanged checks that a source changed after a stream drop
// fails both engines as source_changed and leaves no part file.
func TestChannelSourceChanged(t *testing.T) {
	clock := newFakeClock()
	dropped := make(chan struct{}, 1)
	p := newChannelPair(t, clock, newScriptedSplice(&spliceOptions{dropAfter: 6, dropped: dropped}))
	offerID, path, content := p.startChannelTransfer(t)

	select {
	case <-dropped:
	case <-time.After(5 * time.Second):
		t.Fatal("the first connection did not drop")
	}
	waitReopenArmed(t, p.aEng, offerID)
	waitReopenArmed(t, p.bEng, offerID)

	changed := append([]byte(nil), content...)
	changed[0] ^= 0xff
	if err := os.WriteFile(path, changed, 0o600); err != nil {
		t.Fatalf("changing the source: %v", err)
	}
	clock.advance(time.Second)

	awaitState(t, p.aEng, offerID, StateFailed, "source_changed")
	awaitState(t, p.bEng, offerID, StateFailed, "source_changed")
	if ev := p.bSink.next(t); ev.Kind != KindFailed || ev.Transfer.State != StateFailed {
		t.Fatalf("receiver report = %v/%v, want failed/failed", ev.Kind, ev.Transfer.State)
	}
	assertPartGone(t, p.dir)
	if entries, _ := os.ReadDir(p.dir); len(entries) != 0 {
		t.Errorf("the receiving directory holds %v after a changed source", entries)
	}
}

// TestChannelStreamStatusEndings checks that a stream ended cancelled or
// expired ends both engines in that state and leaves no part file.
func TestChannelStreamStatusEndings(t *testing.T) {
	cases := []struct {
		name  string
		code  codes.Code
		state State
		kind  EventKind
	}{
		{"cancelled", codes.Canceled, StateCancelled, KindCancelled},
		{"expired", codes.DeadlineExceeded, StateExpired, KindExpired},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := newChannelPair(t, nil, newScriptedSplice(&spliceOptions{dropAfter: 1, endCode: c.code}))
			offerID, _, _ := p.startChannelTransfer(t)
			awaitState(t, p.aEng, offerID, c.state, "")
			awaitState(t, p.bEng, offerID, c.state, "")
			// A terminal state is set before the entry's resources are released;
			// the terminal report is enqueued only after release.
			if ev := p.bSink.next(t); ev.Kind != c.kind || ev.Transfer.State != c.state {
				t.Fatalf("receiver report = %v/%v, want %v/%v", ev.Kind, ev.Transfer.State, c.kind, c.state)
			}
			assertPartGone(t, p.dir)
		})
	}
}

// senderScript is a scripted receiver of one channel transfer.
type senderScript struct {
	mu        sync.Mutex
	ready     chan struct{}
	senderPub []byte
	resume    uint64
	after     func(stream localpb.Local_TransferServer, session *sealSession) error
}

func newSenderScript() *senderScript {
	return &senderScript{ready: make(chan struct{})}
}

func (s *senderScript) set(senderPub []byte, resume uint64, after func(localpb.Local_TransferServer, *sealSession) error) {
	s.mu.Lock()
	s.senderPub, s.resume, s.after = senderPub, resume, after
	s.mu.Unlock()
	close(s.ready)
}

func (s *senderScript) handlers(recvPriv *ecdh.PrivateKey) peerstest.Handlers {
	return peerstest.Handlers{Transfer: func(stream localpb.Local_TransferServer) error {
		first, err := stream.Recv()
		if err != nil {
			return err
		}
		if first.GetOpen() == nil {
			return status.Error(codes.InvalidArgument, "a Transfer stream must open first")
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Opened{
			Opened: &localpb.TransferOpened{Path: localpb.TransferPath_TRANSFER_PATH_LOCAL},
		}}); err != nil {
			return err
		}
		down, err := stream.Recv()
		if err != nil {
			return err
		}
		rec, err := unmarshalRecord(down.GetRecord())
		if err != nil {
			return err
		}
		start := rec.GetStart()
		if start == nil {
			return status.Error(codes.InvalidArgument, "expected Start")
		}
		<-s.ready
		s.mu.Lock()
		senderPub, resume, after := s.senderPub, s.resume, s.after
		s.mu.Unlock()
		secret, err := agreeSecret(recvPriv, senderPub)
		if err != nil {
			return err
		}
		readyNonce := make([]byte, startNonceBytes)
		if _, err := rand.Read(readyNonce); err != nil {
			return err
		}
		session, err := newSealSession(secret, start.GetOfferId(), start.GetNonce(), readyNonce, false)
		if err != nil {
			return err
		}
		resumeCT, err := session.sealBody(&localpb.SealedBody{Body: &localpb.SealedBody_Resume{Resume: &localpb.TransferResume{Offset: resume}}})
		if err != nil {
			return err
		}
		readyRecord, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Ready{Ready: &localpb.TransferReady{
			Nonce:  readyNonce,
			Resume: resumeCT,
		}}})
		if err != nil {
			return err
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: readyRecord}}); err != nil {
			return err
		}
		if after == nil {
			return nil
		}
		return after(stream, session)
	}}
}

// channelSender starts a channel send whose receiver is scripted.
func channelSender(t *testing.T, script *senderScript) (*Engine, *fakeLocal, *reportSink, string) {
	t.Helper()
	return channelSenderSized(t, script, InlineMax+50_000)
}

// channelSenderSized starts a channel send of size bytes.
func channelSenderSized(t *testing.T, script *senderScript, size int) (*Engine, *fakeLocal, *reportSink, string) {
	t.Helper()
	return channelSenderWith(t, script, size, nil, nil)
}

// channelSenderWith starts a channel send over the given clock and policy.
func channelSenderWith(t *testing.T, script *senderScript, size int, clock clock, policy *localpb.FilePolicy) (*Engine, *fakeLocal, *reportSink, string) {
	t.Helper()
	path, _ := writePatternFile(t, size)
	sink := newReportSink(8)
	if policy == nil {
		policy = testPolicy()
	}
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return policy, nil }}
	e := NewEngine(EngineConfig{
		Local:   func() (localpb.LocalClient, string, bool) { return local, "a", true },
		clock:   clock,
		OnEvent: sink.onEvent,
	})
	t.Cleanup(e.Close)
	recvPriv, recvPub := channelKeyPair(t)
	local.setTransferClient(dialTransferServer(t, script.handlers(recvPriv)))

	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if ev := sink.next(t); ev.Kind != KindOfferSent {
		t.Fatalf("report = %v, want offer_sent", ev.Kind)
	}
	sends := local.recordedSends()
	if len(sends) != 1 {
		t.Fatalf("got %d sends, want one offer", len(sends))
	}
	token := make([]byte, 32)
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token, Key: recvPub}}}
	if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob [bb]@" + testFingerprint}); after != nil {
		after()
	}
	if ev := sink.next(t); ev.Kind != KindAccepted {
		t.Fatalf("report = %v, want accepted", ev.Kind)
	}
	return e, local, sink, offer.OfferID
}

func TestChannelSenderReadyOffsetRule(t *testing.T) {
	cases := []struct {
		name   string
		resume uint64
	}{
		{"not a multiple", 100},
		{"past what was sent", BlockSize},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			script := newSenderScript()
			e, _, _, offerID := channelSender(t, script)
			e.mu.Lock()
			key := e.entries[offerID].privateKey.PublicKey().Bytes()
			e.mu.Unlock()
			script.set(key, c.resume, nil)
			awaitState(t, e, offerID, StateFailed, "protocol_error")
		})
	}
}

func TestChannelSenderDoneBeforeEnd(t *testing.T) {
	script := newSenderScript()
	e, local, _, offerID := channelSenderSized(t, script, 4<<20)
	e.mu.Lock()
	key := e.entries[offerID].privateKey.PublicKey().Bytes()
	e.mu.Unlock()
	script.set(key, 0, func(stream localpb.Local_TransferServer, session *sealSession) error {
		_, record, err := session.seal(&localpb.SealedBody{Body: &localpb.SealedBody_Done{Done: &localpb.TransferDone{}}})
		if err != nil {
			return err
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: record}}); err != nil {
			return err
		}
		// Hold the stream open while the sender acts on the early Done.
		for {
			if _, err := stream.Recv(); err != nil {
				return nil
			}
		}
	})
	awaitState(t, e, offerID, StateFailed, "protocol_error")
	_ = local
}

func TestChannelSenderAckRule(t *testing.T) {
	cases := []struct {
		name  string
		acks  []uint64
		state State
	}{
		{"not rising", []uint64{0}, StateFailed},
		{"too many", []uint64{1024, 2048, 3072}, StateFailed},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			script := newSenderScript()
			e, _, _, offerID := channelSender(t, script)
			e.mu.Lock()
			key := e.entries[offerID].privateKey.PublicKey().Bytes()
			e.mu.Unlock()
			script.set(key, 0, func(stream localpb.Local_TransferServer, session *sealSession) error {
				down, err := stream.Recv()
				if err != nil {
					return err
				}
				if _, err := unmarshalRecord(down.GetRecord()); err != nil {
					return err
				}
				for _, off := range c.acks {
					_, record, err := session.seal(&localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: off}}})
					if err != nil {
						return err
					}
					if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: record}}); err != nil {
						return err
					}
				}
				// Read until the sender ends the stream.
				for {
					if _, err := stream.Recv(); err != nil {
						return nil
					}
				}
			})
			awaitState(t, e, offerID, StateFailed, "protocol_error")
		})
	}
}

func TestChannelSenderResumeCap(t *testing.T) {
	clock := newFakeClock()
	script := newSenderScript()
	e, _, _, offerID := channelSenderWith(t, script, InlineMax+50_000, clock, policyAt(filepath.Join(t.TempDir(), "inbox"), 30*time.Minute, 60*time.Minute))
	e.mu.Lock()
	key := e.entries[offerID].privateKey.PublicKey().Bytes()
	e.mu.Unlock()
	script.set(key, 0, func(stream localpb.Local_TransferServer, session *sealSession) error {
		return status.Error(codes.Unavailable, "the connection dropped")
	})
	for round := 0; round < 80; round++ {
		e.mu.Lock()
		ent := e.entries[offerID]
		done := ent.state == StateFailed && ent.reason == "connection_lost"
		e.mu.Unlock()
		if done {
			return
		}
		if !waitReopenOrEnd(t, e, offerID) {
			return
		}
		clock.advance(30 * time.Second)
	}
	awaitState(t, e, offerID, StateFailed, "connection_lost")
}

// senderReadyScript builds a sender whose receiver sends Ready and then runs
// script.
func senderReadyScript(t *testing.T, script func(stream localpb.Local_TransferServer, session *sealSession) error) (*Engine, *fakeLocal, *reportSink, string) {
	t.Helper()
	scriptState := newSenderScript()
	e, local, sink, offerID := channelSender(t, scriptState)
	e.mu.Lock()
	key := e.entries[offerID].privateKey.PublicKey().Bytes()
	e.mu.Unlock()
	scriptState.set(key, 0, script)
	return e, local, sink, offerID
}

// tamperRecord flips one byte of a sealed record's ciphertext.
func tamperRecord(t *testing.T, record []byte) []byte {
	t.Helper()
	rec, err := unmarshalRecord(record)
	if err != nil {
		t.Fatalf("unmarshalRecord: %v", err)
	}
	rec.GetSealed()[0] ^= 0x01
	raw, err := marshalRecord(rec)
	if err != nil {
		t.Fatalf("marshalRecord: %v", err)
	}
	return raw
}

func TestChannelSenderReaderProtocolErrors(t *testing.T) {
	cases := []struct {
		name string
		run  func(t *testing.T, stream localpb.Local_TransferServer, session *sealSession) error
	}{
		{"tampered Ack", func(t *testing.T, stream localpb.Local_TransferServer, session *sealSession) error {
			_, record, err := session.seal(&localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: 1}}})
			if err != nil {
				return err
			}
			return stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: tamperRecord(t, record)}})
		}},
		{"out of counter order", func(t *testing.T, stream localpb.Local_TransferServer, session *sealSession) error {
			if _, _, err := session.seal(&localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: 1}}}); err != nil {
				return err
			}
			_, second, err := session.seal(&localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: 2}}})
			if err != nil {
				return err
			}
			return stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: second}})
		}},
		{"clear record after the keys", func(t *testing.T, stream localpb.Local_TransferServer, session *sealSession) error {
			record, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Abort{Abort: &localpb.TransferAbort{Reason: "protocol_error"}}})
			if err != nil {
				return err
			}
			return stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: record}})
		}},
		{"wrong direction", func(t *testing.T, stream localpb.Local_TransferServer, session *sealSession) error {
			plain, err := marshalBody(&localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: 1}}})
			if err != nil {
				return err
			}
			sealed := session.sealWrongDirectionForTest(plain)
			record, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Sealed{Sealed: sealed}})
			if err != nil {
				return err
			}
			return stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: record}})
		}},
		{"malformed sealed body", func(t *testing.T, stream localpb.Local_TransferServer, session *sealSession) error {
			sealed := session.sealPlainForTest([]byte{0xff, 0xff})
			record, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Sealed{Sealed: sealed}})
			if err != nil {
				return err
			}
			return stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: record}})
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e, _, _, offerID := senderReadyScript(t, func(stream localpb.Local_TransferServer, session *sealSession) error {
				if err := c.run(t, stream, session); err != nil {
					return err
				}
				for {
					if _, err := stream.Recv(); err != nil {
						return nil
					}
				}
			})
			awaitState(t, e, offerID, StateFailed, "protocol_error")
		})
	}
}

func TestChannelSenderReadyResumeAuthFailure(t *testing.T) {
	path, _ := writePatternFile(t, InlineMax+50_000)
	sink := newReportSink(8)
	local := &fakeLocal{}
	e := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return local, "a", true }, OnEvent: sink.onEvent})
	t.Cleanup(e.Close)
	recvPriv, recvPub := channelKeyPair(t)
	var senderPub []byte
	h := peerstest.Handlers{Transfer: func(stream localpb.Local_TransferServer) error {
		first, err := stream.Recv()
		if err != nil {
			return err
		}
		if first.GetOpen() == nil {
			return status.Error(codes.InvalidArgument, "a Transfer stream must open first")
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Opened{
			Opened: &localpb.TransferOpened{Path: localpb.TransferPath_TRANSFER_PATH_LOCAL},
		}}); err != nil {
			return err
		}
		down, err := stream.Recv()
		if err != nil {
			return err
		}
		rec, err := unmarshalRecord(down.GetRecord())
		if err != nil {
			return err
		}
		start := rec.GetStart()
		secret, err := agreeSecret(recvPriv, senderPub)
		if err != nil {
			return err
		}
		nonce := make([]byte, startNonceBytes)
		session, err := newSealSession(secret, start.GetOfferId(), start.GetNonce(), nonce, false)
		if err != nil {
			return err
		}
		resume, err := session.sealBody(&localpb.SealedBody{Body: &localpb.SealedBody_Resume{Resume: &localpb.TransferResume{}}})
		if err != nil {
			return err
		}
		resume[0] ^= 0x01
		record, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Ready{Ready: &localpb.TransferReady{Nonce: nonce, Resume: resume}}})
		if err != nil {
			return err
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: record}}); err != nil {
			return err
		}
		<-stream.Context().Done()
		return nil
	}}
	local.setTransferClient(dialTransferServer(t, h))
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	sink.next(t) // offer_sent
	e.mu.Lock()
	senderPub = e.entries[offer.OfferID].privateKey.PublicKey().Bytes()
	e.mu.Unlock()
	token := make([]byte, 32)
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token, Key: recvPub}}}
	if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob [bb]@" + testFingerprint}); after != nil {
		after()
	}
	sink.next(t) // accepted
	awaitState(t, e, offer.OfferID, StateFailed, "protocol_error")
}

func TestChannelSenderAbortBeforeReadyRules(t *testing.T) {
	cases := []struct {
		name   string
		reason string
		detail string
	}{
		{"a reason a clear Abort may not carry", "cancelled", ""},
		{"a detail over 256 bytes", "token_rejected", strings.Repeat("x", MaxDetailBytes+1)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			path, _ := writePatternFile(t, InlineMax+50_000)
			sink := newReportSink(8)
			local := &fakeLocal{}
			e := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return local, "a", true }, OnEvent: sink.onEvent})
			t.Cleanup(e.Close)
			_, recvPub := channelKeyPair(t)
			h := peerstest.Handlers{Transfer: func(stream localpb.Local_TransferServer) error {
				first, err := stream.Recv()
				if err != nil {
					return err
				}
				if first.GetOpen() == nil {
					return status.Error(codes.InvalidArgument, "a Transfer stream must open first")
				}
				if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Opened{
					Opened: &localpb.TransferOpened{Path: localpb.TransferPath_TRANSFER_PATH_LOCAL},
				}}); err != nil {
					return err
				}
				if _, err := stream.Recv(); err != nil {
					return err
				}
				record, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Abort{Abort: &localpb.TransferAbort{Reason: c.reason, Detail: c.detail}}})
				if err != nil {
					return err
				}
				if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: record}}); err != nil {
					return err
				}
				<-stream.Context().Done()
				return nil
			}}
			local.setTransferClient(dialTransferServer(t, h))
			offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
			if err != nil {
				t.Fatalf("SendFile: %v", err)
			}
			sink.next(t) // offer_sent
			token := make([]byte, 32)
			accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token, Key: recvPub}}}
			if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob [bb]@" + testFingerprint}); after != nil {
				after()
			}
			sink.next(t) // accepted
			awaitState(t, e, offer.OfferID, StateFailed, "protocol_error")
		})
	}
}

func TestChannelSenderClearsKeyMaterial(t *testing.T) {
	p := newChannelPair(t, nil, peerstest.Handlers{Transfer: peerstest.TransferSplice()})
	offerID, _, _ := p.startChannelTransfer(t)
	p.awaitBoth(t)
	for _, e := range []*Engine{p.aEng, p.bEng} {
		e.mu.Lock()
		ent := e.entries[offerID]
		priv, secret := ent.privateKey, ent.secret
		e.mu.Unlock()
		if priv != nil || secret != nil {
			t.Errorf("key material survived the transfer: privateKey=%v secret=%d bytes", priv != nil, len(secret))
		}
	}
}

func dropAfterReadyHandler(t *testing.T, recvPriv *ecdh.PrivateKey, senderPub func() []byte, code codes.Code) (peerstest.Handlers, func() int) {
	var mu sync.Mutex
	opens := 0
	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return opens
	}
	return peerstest.Handlers{Transfer: func(stream localpb.Local_TransferServer) error {
		first, err := stream.Recv()
		if err != nil {
			return err
		}
		if first.GetOpen() == nil {
			return status.Error(codes.InvalidArgument, "a Transfer stream must open first")
		}
		mu.Lock()
		opens++
		mu.Unlock()
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Opened{
			Opened: &localpb.TransferOpened{Path: localpb.TransferPath_TRANSFER_PATH_LOCAL},
		}}); err != nil {
			return err
		}
		down, err := stream.Recv()
		if err != nil {
			return err
		}
		rec, err := unmarshalRecord(down.GetRecord())
		if err != nil {
			return err
		}
		start := rec.GetStart()
		secret, err := agreeSecret(recvPriv, senderPub())
		if err != nil {
			return err
		}
		nonce := make([]byte, startNonceBytes)
		session, err := newSealSession(secret, start.GetOfferId(), start.GetNonce(), nonce, false)
		if err != nil {
			return err
		}
		resume, err := session.sealBody(&localpb.SealedBody{Body: &localpb.SealedBody_Resume{Resume: &localpb.TransferResume{}}})
		if err != nil {
			return err
		}
		ready, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Ready{Ready: &localpb.TransferReady{Nonce: nonce, Resume: resume}}})
		if err != nil {
			return err
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: ready}}); err != nil {
			return err
		}
		if code == codes.OK {
			for {
				if _, err := stream.Recv(); err != nil {
					return nil
				}
			}
		}
		return status.Error(code, "the stream ended")
	}}, count
}

// senderLimitHarness builds a sender against a counting handler and returns the
// engine and the handler's open count.
func senderLimitHarness(t *testing.T, size int, clock clock, policy *localpb.FilePolicy, code codes.Code) (*Engine, string, func() int) {
	t.Helper()
	path, _ := writePatternFile(t, size)
	sink := newReportSink(8)
	if policy == nil {
		policy = testPolicy()
	}
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return policy, nil }}
	e := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return local, "a", true }, clock: clock, OnEvent: sink.onEvent})
	t.Cleanup(e.Close)
	recvPriv, recvPub := channelKeyPair(t)
	var senderPub []byte
	h, opensCount := dropAfterReadyHandler(t, recvPriv, func() []byte { return senderPub }, code)
	local.setTransferClient(dialTransferServer(t, h))
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	sink.next(t) // offer_sent
	e.mu.Lock()
	senderPub = e.entries[offer.OfferID].privateKey.PublicKey().Bytes()
	e.mu.Unlock()
	token := make([]byte, 32)
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token, Key: recvPub}}}
	if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob [bb]@" + testFingerprint}); after != nil {
		after()
	}
	sink.next(t) // accepted
	return e, offer.OfferID, opensCount
}

func TestChannelSenderResumeCapDoesNotOpenPastLimit(t *testing.T) {
	clock := newFakeClock()
	policy := policyAt(filepath.Join(t.TempDir(), "inbox"), 30*time.Minute, 60*time.Minute)
	policy.StallTimeout = durationpb.New(30 * time.Minute)
	e, offerID, opensCount := senderLimitHarness(t, InlineMax+50_000, clock, policy, codes.Unavailable)
	for round := 0; round < 40; round++ {
		e.mu.Lock()
		ent := e.entries[offerID]
		done := ent.state == StateFailed && ent.reason == "connection_lost"
		e.mu.Unlock()
		if done {
			break
		}
		if !waitReopenOrEnd(t, e, offerID) {
			break
		}
		clock.advance(30 * time.Second)
	}
	awaitState(t, e, offerID, StateFailed, "connection_lost")
	// The first Start plus MaxResumes resumed Starts are allowed; the stream
	// after them must not open.
	want := MaxResumes + 1
	deadline := time.Now().Add(2 * time.Second)
	for opensCount() < want && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := opensCount(); got != want {
		t.Errorf("the sender opened %d streams, want %d", got, want)
	}
	e.mu.Lock()
	starts := e.entries[offerID].starts
	e.mu.Unlock()
	if starts != want {
		t.Errorf("the sender wrote %d Starts, want %d", starts, want)
	}
}

// readThenDropHandler answers each stream with Ready 0, reads the sender's
// records until its End, then drops the stream, so a connection sends the whole
// file before it ends.
func readThenDropHandler(t *testing.T, recvPriv *ecdh.PrivateKey, senderPub func() []byte) peerstest.Handlers {
	return peerstest.Handlers{Transfer: func(stream localpb.Local_TransferServer) error {
		first, err := stream.Recv()
		if err != nil {
			return err
		}
		if first.GetOpen() == nil {
			return status.Error(codes.InvalidArgument, "a Transfer stream must open first")
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Opened{
			Opened: &localpb.TransferOpened{Path: localpb.TransferPath_TRANSFER_PATH_LOCAL},
		}}); err != nil {
			return err
		}
		down, err := stream.Recv()
		if err != nil {
			return err
		}
		rec, err := unmarshalRecord(down.GetRecord())
		if err != nil {
			return err
		}
		start := rec.GetStart()
		secret, err := agreeSecret(recvPriv, senderPub())
		if err != nil {
			return err
		}
		nonce := make([]byte, startNonceBytes)
		session, err := newSealSession(secret, start.GetOfferId(), start.GetNonce(), nonce, false)
		if err != nil {
			return err
		}
		resume, err := session.sealBody(&localpb.SealedBody{Body: &localpb.SealedBody_Resume{Resume: &localpb.TransferResume{}}})
		if err != nil {
			return err
		}
		ready, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Ready{Ready: &localpb.TransferReady{Nonce: nonce, Resume: resume}}})
		if err != nil {
			return err
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: ready}}); err != nil {
			return err
		}
		for {
			down, err := stream.Recv()
			if err != nil {
				return nil
			}
			rec, err := unmarshalRecord(down.GetRecord())
			if err != nil {
				return err
			}
			body, err := session.openSealed(rec.GetSealed())
			if err != nil {
				return err
			}
			if body.GetEnd() != nil {
				return status.Error(codes.Unavailable, "the connection dropped")
			}
		}
	}}
}

func TestChannelSenderByteCapStopsBeforeSending(t *testing.T) {
	clock := newFakeClock()
	size := 5 << 20
	// A resume window far past the rounds keeps the byte cap the only bound.
	policy := policyAt(filepath.Join(t.TempDir(), "inbox"), 30*time.Minute, 24*time.Hour)
	policy.StallTimeout = durationpb.New(30 * time.Minute)
	path, _ := writePatternFile(t, size)
	sink := newReportSink(8)
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return policy, nil }}
	e := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return local, "a", true }, clock: clock, OnEvent: sink.onEvent})
	t.Cleanup(e.Close)
	recvPriv, recvPub := channelKeyPair(t)
	var senderPub []byte
	local.setTransferClient(dialTransferServer(t, readThenDropHandler(t, recvPriv, func() []byte { return senderPub })))
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	sink.next(t) // offer_sent
	e.mu.Lock()
	senderPub = e.entries[offer.OfferID].privateKey.PublicKey().Bytes()
	e.mu.Unlock()
	token := make([]byte, 32)
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token, Key: recvPub}}}
	if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob [bb]@" + testFingerprint}); after != nil {
		after()
	}
	sink.next(t) // accepted
	offerID := offer.OfferID
	for round := 0; round < 120; round++ {
		e.mu.Lock()
		ent := e.entries[offerID]
		done := ent.state == StateFailed && ent.reason == "connection_lost"
		e.mu.Unlock()
		if done {
			break
		}
		if !waitReopenOrEnd(t, e, offerID) {
			break
		}
		clock.advance(30 * time.Second)
	}
	awaitState(t, e, offerID, StateFailed, "connection_lost")
	e.mu.Lock()
	sent := e.entries[offerID].dataSent
	e.mu.Unlock()
	cap := uint64(2*size + 64<<20)
	if sent > cap {
		t.Errorf("the sender sent %d bytes, above the %d-byte cap", sent, cap)
	}
}

func TestChannelSenderStreamStatusDuringSend(t *testing.T) {
	cases := []struct {
		name  string
		code  codes.Code
		state State
	}{
		{"cancelled", codes.Canceled, StateCancelled},
		{"expired", codes.DeadlineExceeded, StateExpired},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e, offerID, opensCount := senderLimitHarness(t, InlineMax+50_000, nil, nil, c.code)
			awaitState(t, e, offerID, c.state, "")
			if got := opensCount(); got != 1 {
				t.Errorf("the sender opened %d streams, want the one stream ending %v", got, c.code)
			}
		})
	}
}

func TestClassifyStreamEndRefusedAndInvalid(t *testing.T) {
	if got := classifyStreamEnd(peerstestErrorStatus(codes.FailedPrecondition, localpb.ErrorCode_ERROR_CODE_REFUSED, "refused")); got != streamRefused {
		t.Errorf("FailedPrecondition = %v, want streamRefused", got)
	}
	if got := classifyStreamEnd(peerstestErrorStatus(codes.InvalidArgument, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "bad")); got != streamInvalid {
		t.Errorf("InvalidArgument = %v, want streamInvalid", got)
	}
}

func TestChannelSenderSentEndKeepsTheHighestOffset(t *testing.T) {
	path, _ := writePatternFile(t, InlineMax+50_000)
	sink := newReportSink(8)
	local := &fakeLocal{}
	e := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return local, "a", true }, OnEvent: sink.onEvent})
	t.Cleanup(e.Close)
	recvPriv, recvPub := channelKeyPair(t)
	var senderPub []byte
	conns := 0
	resumed := make(chan struct{}, 1)
	h := peerstest.Handlers{Transfer: func(stream localpb.Local_TransferServer) error {
		first, err := stream.Recv()
		if err != nil {
			return err
		}
		if first.GetOpen() == nil {
			return status.Error(codes.InvalidArgument, "a Transfer stream must open first")
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Opened{
			Opened: &localpb.TransferOpened{Path: localpb.TransferPath_TRANSFER_PATH_LOCAL},
		}}); err != nil {
			return err
		}
		down, err := stream.Recv()
		if err != nil {
			return err
		}
		rec, err := unmarshalRecord(down.GetRecord())
		if err != nil {
			return err
		}
		start := rec.GetStart()
		secret, err := agreeSecret(recvPriv, senderPub)
		if err != nil {
			return err
		}
		nonce := make([]byte, startNonceBytes)
		session, err := newSealSession(secret, start.GetOfferId(), start.GetNonce(), nonce, false)
		if err != nil {
			return err
		}
		conns++
		resumeOffset := uint64(0)
		if conns > 1 {
			resumeOffset = BlockSize
		}
		resume, err := session.sealBody(&localpb.SealedBody{Body: &localpb.SealedBody_Resume{Resume: &localpb.TransferResume{Offset: resumeOffset}}})
		if err != nil {
			return err
		}
		ready, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Ready{Ready: &localpb.TransferReady{Nonce: nonce, Resume: resume}}})
		if err != nil {
			return err
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: ready}}); err != nil {
			return err
		}
		if conns == 1 {
			for {
				down, err := stream.Recv()
				if err != nil {
					return nil
				}
				rec, err := unmarshalRecord(down.GetRecord())
				if err != nil {
					return err
				}
				body, err := session.openSealed(rec.GetSealed())
				if err != nil {
					return err
				}
				if body.GetEnd() != nil {
					return status.Error(codes.Unavailable, "the connection dropped")
				}
			}
		}
		// On the resumed connection, read one block and signal the test.
		if _, err := stream.Recv(); err != nil {
			return err
		}
		select {
		case resumed <- struct{}{}:
		default:
		}
		for {
			if _, err := stream.Recv(); err != nil {
				return nil
			}
		}
	}}
	local.setTransferClient(dialTransferServer(t, h))
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	sink.next(t) // offer_sent
	e.mu.Lock()
	senderPub = e.entries[offer.OfferID].privateKey.PublicKey().Bytes()
	e.mu.Unlock()
	token := make([]byte, 32)
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token, Key: recvPub}}}
	if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob [bb]@" + testFingerprint}); after != nil {
		after()
	}
	sink.next(t) // accepted
	select {
	case <-resumed:
	case <-time.After(5 * time.Second):
		t.Fatal("the sender did not resume")
	}
	e.mu.Lock()
	sentEnd := e.entries[offer.OfferID].sentEnd
	size := uint64(e.entries[offer.OfferID].size)
	e.mu.Unlock()
	if sentEnd != size {
		t.Errorf("sentEnd = %d after a resumed block, want the highest offset %d", sentEnd, size)
	}
}

func TestChannelSenderDoneRule(t *testing.T) {
	e := newTestEngine(nil)
	defer e.Close()
	ent := &entry{offerID: "11111111-1111-4111-8111-111111111111", size: 100, state: StateTransferring}
	e.mu.Lock()
	e.addLocked(ent)
	ent.sentEnd = 100
	e.mu.Unlock()
	conn := &channelConn{}
	if outcome, more := e.senderHandleBody(ent, conn, channelIncoming{body: &localpb.SealedBody{Body: &localpb.SealedBody_Done{Done: &localpb.TransferDone{}}}}, 100); outcome != channelStop || more {
		t.Fatalf("a Done before this connection's End = %v/%v, want a stop", outcome, more)
	}
	e.mu.Lock()
	state, reason := ent.state, ent.reason
	e.mu.Unlock()
	if state != StateFailed || reason != "protocol_error" {
		t.Fatalf("state = %v/%q, want failed/protocol_error", state, reason)
	}

	ent2 := &entry{offerID: "22222222-2222-4222-8222-222222222222", size: 100, state: StateTransferring}
	e.mu.Lock()
	e.addLocked(ent2)
	ent2.sentEnd = 100
	e.mu.Unlock()
	conn2 := &channelConn{endSent: true}
	if outcome, more := e.senderHandleBody(ent2, conn2, channelIncoming{body: &localpb.SealedBody{Body: &localpb.SealedBody_Done{Done: &localpb.TransferDone{}}}}, 100); outcome != channelStop || more {
		t.Fatalf("a legal Done = %v/%v, want a stop", outcome, more)
	}
	e.mu.Lock()
	state2, awaiting := ent2.state, ent2.awaitingResult
	e.mu.Unlock()
	if state2 == StateFailed || !awaiting {
		t.Fatalf("state = %v awaiting=%v, want the transfer waiting for the result", state2, awaiting)
	}
}

func TestChannelSenderStallAfterReady(t *testing.T) {
	clock := newFakeClock()
	path, _ := writePatternFile(t, InlineMax+50_000)
	sink := newReportSink(8)
	policy := policyAt(filepath.Join(t.TempDir(), "inbox"), 30*time.Minute, 5*time.Minute)
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return policy, nil }}
	e := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return local, "a", true }, clock: clock, OnEvent: sink.onEvent})
	t.Cleanup(e.Close)
	recvPriv, recvPub := channelKeyPair(t)
	var senderPub []byte
	h := peerstest.Handlers{Transfer: func(stream localpb.Local_TransferServer) error {
		first, err := stream.Recv()
		if err != nil {
			return err
		}
		if first.GetOpen() == nil {
			return status.Error(codes.InvalidArgument, "a Transfer stream must open first")
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Opened{
			Opened: &localpb.TransferOpened{Path: localpb.TransferPath_TRANSFER_PATH_LOCAL},
		}}); err != nil {
			return err
		}
		down, err := stream.Recv()
		if err != nil {
			return err
		}
		rec, err := unmarshalRecord(down.GetRecord())
		if err != nil {
			return err
		}
		start := rec.GetStart()
		secret, err := agreeSecret(recvPriv, senderPub)
		if err != nil {
			return err
		}
		nonce := make([]byte, startNonceBytes)
		session, err := newSealSession(secret, start.GetOfferId(), start.GetNonce(), nonce, false)
		if err != nil {
			return err
		}
		resume, err := session.sealBody(&localpb.SealedBody{Body: &localpb.SealedBody_Resume{Resume: &localpb.TransferResume{}}})
		if err != nil {
			return err
		}
		ready, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Ready{Ready: &localpb.TransferReady{Nonce: nonce, Resume: resume}}})
		if err != nil {
			return err
		}
		if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: ready}}); err != nil {
			return err
		}
		<-stream.Context().Done()
		return nil
	}}
	local.setTransferClient(dialTransferServer(t, h))
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	sink.next(t) // offer_sent
	e.mu.Lock()
	senderPub = e.entries[offer.OfferID].privateKey.PublicKey().Bytes()
	e.mu.Unlock()
	token := make([]byte, 32)
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token, Key: recvPub}}}
	if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob [bb]@" + testFingerprint}); after != nil {
		after()
	}
	sink.next(t) // accepted
	deadline := time.Now().Add(5 * time.Second)
	for {
		e.mu.Lock()
		ent := e.entries[offer.OfferID]
		ready := ent.state == StateTransferring
		e.mu.Unlock()
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the sender did not receive Ready")
		}
		time.Sleep(time.Millisecond)
	}
	clock.advance(2 * time.Minute)
	awaitState(t, e, offer.OfferID, StateFailed, "connection_lost")
}

func TestChannelSenderAckLimitCountsFromStart(t *testing.T) {
	clock := newFakeClock()
	e := NewEngine(EngineConfig{clock: clock})
	defer e.Close()
	ent := &entry{offerID: "55555555-5555-4555-8555-555555555555", state: StateTransferring, size: 1 << 20}
	e.mu.Lock()
	e.addLocked(ent)
	e.mu.Unlock()
	// At t=10s the elapsed term is 1 counted from the stream's opening and 0
	// counted from its Start, so the limit is 3 from the opening and 2 from the
	// Start: a third Ack is inside the one and over the other.
	conn := &channelConn{opened: clock.now(), acks: 2, bytes: 0}
	clock.advance(10 * time.Second)
	conn.startAt = clock.now().Add(-9 * time.Second)
	e.mu.Lock()
	ent.sentEnd = 100
	e.mu.Unlock()
	if outcome, _ := e.senderHandleBody(ent, conn, channelIncoming{body: &localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: 1}}}}, uint64(ent.size)); outcome != channelStop {
		t.Fatal("an Ack over the connection's count limit did not end the transfer")
	}
	e.mu.Lock()
	reason := ent.reason
	e.mu.Unlock()
	if reason != "protocol_error" {
		t.Fatalf("reason = %q, want protocol_error", reason)
	}
}

// fakeTransferClient is a LocalClient whose Transfer streams follow a fixed
// script: Opened, Ready, then a configured status on Recv and io.EOF on Send.
type fakeTransferClient struct {
	localpb.LocalClient
	mu           sync.Mutex
	receiverPriv *ecdh.PrivateKey
	receiverPub  []byte
	senderPub    []byte
	status       error
	policy       *localpb.FilePolicy
	opens        int
	openPeers    []string
}

func (c *fakeTransferClient) GetFilePolicy(context.Context, *localpb.FilePolicyRequest, ...grpc.CallOption) (*localpb.FilePolicy, error) {
	return c.policy, nil
}

func (c *fakeTransferClient) Send(context.Context, *localpb.SendRequest, ...grpc.CallOption) (*localpb.SendResponse, error) {
	return &localpb.SendResponse{}, nil
}

func (c *fakeTransferClient) ReportFileEvent(context.Context, *localpb.FileEventRequest, ...grpc.CallOption) (*localpb.FileEventResponse, error) {
	return &localpb.FileEventResponse{}, nil
}

func (c *fakeTransferClient) Transfer(ctx context.Context, _ ...grpc.CallOption) (localpb.Local_TransferClient, error) {
	c.mu.Lock()
	c.opens++
	c.mu.Unlock()
	return &fakeTransferStream{client: c, ctx: ctx}, nil
}

func (c *fakeTransferClient) opened() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.opens
}

func (c *fakeTransferClient) openPeerAddresses() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.openPeers...)
}

// fakeTransferStream answers one channel connection.
type fakeTransferStream struct {
	localpb.Local_TransferClient
	client  *fakeTransferClient
	ctx     context.Context
	mu      sync.Mutex
	step    int
	ready   *localpb.TransferReady
	session *sealSession
}

func (s *fakeTransferStream) Context() context.Context { return s.ctx }

func (s *fakeTransferStream) Send(up *localpb.TransferUp) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if open := up.GetOpen(); open != nil {
		s.client.mu.Lock()
		s.client.openPeers = append(s.client.openPeers, open.GetPeerAddress())
		s.client.mu.Unlock()
		return nil
	}
	record := up.GetRecord()
	if record == nil {
		return nil
	}
	rec, err := unmarshalRecord(record)
	if err != nil {
		return err
	}
	if start := rec.GetStart(); start != nil {
		secret, err := agreeSecret(s.client.receiverPriv, s.client.senderPub)
		if err != nil {
			return err
		}
		nonce := make([]byte, startNonceBytes)
		session, err := newSealSession(secret, start.GetOfferId(), start.GetNonce(), nonce, false)
		if err != nil {
			return err
		}
		resume, err := session.sealBody(&localpb.SealedBody{Body: &localpb.SealedBody_Resume{Resume: &localpb.TransferResume{}}})
		if err != nil {
			return err
		}
		s.session = session
		s.ready = &localpb.TransferReady{Nonce: nonce, Resume: resume}
		return nil
	}
	// Any Data or End after Ready fails the Send.
	return io.EOF
}

func (s *fakeTransferStream) Recv() (*localpb.TransferDown, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.step {
	case 0:
		s.step++
		return &localpb.TransferDown{Msg: &localpb.TransferDown_Opened{
			Opened: &localpb.TransferOpened{Path: localpb.TransferPath_TRANSFER_PATH_LOCAL},
		}}, nil
	case 1:
		s.step++
		raw, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Ready{Ready: s.ready}})
		if err != nil {
			return nil, err
		}
		return &localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: raw}}, nil
	default:
		return nil, s.client.status
	}
}

// peerUnreachableStatus is a stream ending the Broker gives while the peer's
// roster is not available: FailedPrecondition with the peer_unreachable code.
func peerUnreachableStatus() error {
	st, err := status.New(codes.FailedPrecondition, "peer unreachable").WithDetails(&localpb.ErrorDetail{
		Code:    localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE,
		Message: "peer unreachable",
	})
	if err != nil {
		panic(err)
	}
	return st.Err()
}

func TestChannelSenderStreamStatus(t *testing.T) {
	cases := []struct {
		name   string
		status error
		state  State
		reason string
		opens  int
	}{
		{"cancelled", status.Error(codes.Canceled, "cancelled"), StateCancelled, "cancelled", 1},
		{"expired", status.Error(codes.DeadlineExceeded, "expired"), StateExpired, "expired", 1},
		{"refused", status.Error(codes.FailedPrecondition, "refused"), StateFailed, "connection_lost", 1},
		{"invalid", status.Error(codes.InvalidArgument, "bad"), StateFailed, "protocol_error", 1},
		{"peer_unreachable", peerUnreachableStatus(), StateFailed, "connection_lost", MaxResumes + 1},
		{"unavailable", status.Error(codes.Unavailable, "dropped"), StateFailed, "connection_lost", MaxResumes + 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			clock := newFakeClock()
			policy := policyAt(filepath.Join(t.TempDir(), "inbox"), 30*time.Minute, 24*time.Hour)
			policy.StallTimeout = durationpb.New(30 * time.Minute)
			recvPriv, recvPub := channelKeyPair(t)
			client := &fakeTransferClient{receiverPriv: recvPriv, receiverPub: recvPub, status: c.status, policy: policy}
			sink := newReportSink(8)
			e := NewEngine(EngineConfig{
				Local:   func() (localpb.LocalClient, string, bool) { return client, "a", true },
				clock:   clock,
				OnEvent: sink.onEvent,
			})
			t.Cleanup(e.Close)
			path, _ := writePatternFile(t, InlineMax+50_000)
			offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
			if err != nil {
				t.Fatalf("SendFile: %v", err)
			}
			sink.next(t) // offer_sent
			e.mu.Lock()
			client.senderPub = e.entries[offer.OfferID].privateKey.PublicKey().Bytes()
			e.mu.Unlock()
			token := make([]byte, 32)
			accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token, Key: recvPub}}}
			if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob [bb]@" + testFingerprint}); after != nil {
				after()
			}
			sink.next(t) // accepted
			if c.opens > 1 {
				for round := 0; round < 40; round++ {
					e.mu.Lock()
					ent := e.entries[offer.OfferID]
					done := ent.state.terminal()
					e.mu.Unlock()
					if done {
						break
					}
					if !waitReopenOrEnd(t, e, offer.OfferID) {
						break
					}
					clock.advance(30 * time.Second)
				}
			}
			awaitState(t, e, offer.OfferID, c.state, c.reason)
			if got := client.opened(); got != c.opens {
				t.Errorf("opened %d streams, want %d", got, c.opens)
			}
		})
	}
}

// delayedReadyClient hands out Transfer streams whose first connection delays
// its Ready until the test releases it, after the Ready timeout has fired.
type delayedReadyClient struct {
	localpb.LocalClient
	mu           sync.Mutex
	opens        int
	starts       int
	receiverPriv *ecdh.PrivateKey
	receiverPub  []byte
	senderPub    []byte
	release      chan struct{}
	done         chan struct{}
	doneOnce     sync.Once
}

func (c *delayedReadyClient) GetFilePolicy(context.Context, *localpb.FilePolicyRequest, ...grpc.CallOption) (*localpb.FilePolicy, error) {
	return testPolicy(), nil
}

func (c *delayedReadyClient) Send(context.Context, *localpb.SendRequest, ...grpc.CallOption) (*localpb.SendResponse, error) {
	return &localpb.SendResponse{}, nil
}

func (c *delayedReadyClient) ReportFileEvent(context.Context, *localpb.FileEventRequest, ...grpc.CallOption) (*localpb.FileEventResponse, error) {
	return &localpb.FileEventResponse{}, nil
}

func (c *delayedReadyClient) Transfer(ctx context.Context, _ ...grpc.CallOption) (localpb.Local_TransferClient, error) {
	c.mu.Lock()
	c.opens++
	first := c.opens == 1
	c.mu.Unlock()
	return &delayedReadyStream{client: c, ctx: ctx, first: first, ended: make(chan struct{})}, nil
}

func (c *delayedReadyClient) counts() (opens, starts int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.opens, c.starts
}

// delayedReadyStream serves one connection of the delayed-Ready client.
type delayedReadyStream struct {
	localpb.Local_TransferClient
	client  *delayedReadyClient
	ctx     context.Context
	first   bool
	mu      sync.Mutex
	step    int
	ready   *localpb.TransferReady
	session *sealSession
	ended   chan struct{}
	doneT   bool
}

func (s *delayedReadyStream) Context() context.Context { return s.ctx }

func (s *delayedReadyStream) Send(up *localpb.TransferUp) error {
	if up.GetOpen() != nil {
		return nil
	}
	record := up.GetRecord()
	if record == nil {
		return nil
	}
	rec, err := unmarshalRecord(record)
	if err != nil {
		return err
	}
	if start := rec.GetStart(); start != nil {
		s.client.mu.Lock()
		s.client.starts++
		s.client.mu.Unlock()
		secret, err := agreeSecret(s.client.receiverPriv, s.client.senderPub)
		if err != nil {
			return err
		}
		nonce := make([]byte, startNonceBytes)
		session, err := newSealSession(secret, start.GetOfferId(), start.GetNonce(), nonce, false)
		if err != nil {
			return err
		}
		resume, err := session.sealBody(&localpb.SealedBody{Body: &localpb.SealedBody_Resume{Resume: &localpb.TransferResume{}}})
		if err != nil {
			return err
		}
		s.mu.Lock()
		s.session = session
		s.ready = &localpb.TransferReady{Nonce: nonce, Resume: resume}
		s.mu.Unlock()
		return nil
	}
	sealed := rec.GetSealed()
	if sealed == nil {
		return nil
	}
	s.mu.Lock()
	session := s.session
	s.mu.Unlock()
	if session == nil {
		return nil
	}
	body, err := session.openSealed(sealed)
	if err != nil {
		return err
	}
	if body.GetEnd() != nil {
		s.mu.Lock()
		ended := s.ended
		s.mu.Unlock()
		select {
		case <-ended:
		default:
			close(ended)
		}
	}
	return nil
}

func (s *delayedReadyStream) Recv() (*localpb.TransferDown, error) {
	s.mu.Lock()
	step := s.step
	s.step++
	first := s.first
	ready := s.ready
	session := s.session
	s.mu.Unlock()
	switch step {
	case 0:
		return &localpb.TransferDown{Msg: &localpb.TransferDown_Opened{
			Opened: &localpb.TransferOpened{Path: localpb.TransferPath_TRANSFER_PATH_LOCAL},
		}}, nil
	case 1:
		if first {
			select {
			case <-s.client.release:
			case <-s.ctx.Done():
			}
		}
		raw, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Ready{Ready: ready}})
		if err != nil {
			return nil, err
		}
		return &localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: raw}}, nil
	default:
		if !first {
			select {
			case <-s.ended:
			case <-s.ctx.Done():
				return nil, io.EOF
			}
			s.mu.Lock()
			doneSent := s.doneT
			s.doneT = true
			s.mu.Unlock()
			if !doneSent && session != nil {
				_, raw, err := session.seal(&localpb.SealedBody{Body: &localpb.SealedBody_Done{Done: &localpb.TransferDone{}}})
				if err != nil {
					return nil, err
				}
				s.client.doneOnce.Do(func() { close(s.client.done) })
				return &localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: raw}}, nil
			}
		}
		<-s.ctx.Done()
		return nil, io.EOF
	}
}

func TestChannelSenderLateReadyReopensAndCompletes(t *testing.T) {
	clock := newFakeClock()
	policy := policyAt(filepath.Join(t.TempDir(), "inbox"), 30*time.Minute, 60*time.Minute)
	policy.StallTimeout = durationpb.New(30 * time.Minute)
	recvPriv, recvPub := channelKeyPair(t)
	client := &delayedReadyClient{receiverPriv: recvPriv, receiverPub: recvPub, release: make(chan struct{}), done: make(chan struct{})}
	sink := newReportSink(8)
	e := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return client, "a", true }, clock: clock, OnEvent: sink.onEvent})
	t.Cleanup(e.Close)
	path, _ := writePatternFile(t, InlineMax+50_000)
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	sink.next(t) // offer_sent
	e.mu.Lock()
	client.senderPub = e.entries[offer.OfferID].privateKey.PublicKey().Bytes()
	e.mu.Unlock()
	token := make([]byte, 32)
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token, Key: recvPub}}}
	if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob [bb]@" + testFingerprint}); after != nil {
		after()
	}
	sink.next(t) // accepted
	if !waitReadyTimer(t, e, offer.OfferID) {
		t.Fatal("the first Start's Ready timeout was not armed")
	}
	clock.advance(ReadyTimeout)
	close(client.release)
	if !waitReopenOrEnd(t, e, offer.OfferID) {
		e.mu.Lock()
		ent := e.entries[offer.OfferID]
		state, reason, starts, resumes, conn, timer := ent.state, ent.reason, ent.starts, ent.resumes, ent.conn != nil, ent.channelTimer != nil
		e.mu.Unlock()
		t.Fatalf("the delayed Ready did not reopen the stream (state=%v reason=%q starts=%d resumes=%d conn=%v timer=%v)", state, reason, starts, resumes, conn, timer)
	}
	clock.advance(2 * time.Second)
	select {
	case <-client.done:
	case <-time.After(5 * time.Second):
		t.Fatal("the delayed Ready did not lead to a completed exchange")
	}
	// Deliver the receiver's completed result over the link.
	result := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "completed", Bytes: uint64(InlineMax + 50_000)}}}
	if after := e.Dispatch(&localpb.Delivery{File: result, SenderUniqueAddress: "bob [bb]@" + testFingerprint}); after != nil {
		after()
	}
	awaitState(t, e, offer.OfferID, StateCompleted, "")
	opens, starts := client.counts()
	if opens != 2 || starts != 2 {
		t.Errorf("opens=%d starts=%d, want two of each", opens, starts)
	}
}

// fakeSendStream records the records one connection sends; a small delay widens
// the window a missing send lock leaves.
type fakeSendStream struct {
	localpb.Local_TransferClient
	mu      sync.Mutex
	records [][]byte
}

func (f *fakeSendStream) Send(up *localpb.TransferUp) error {
	time.Sleep(50 * time.Microsecond)
	f.mu.Lock()
	defer f.mu.Unlock()
	if r := up.GetRecord(); r != nil {
		f.records = append(f.records, append([]byte(nil), r...))
	}
	return nil
}

func (f *fakeSendStream) snapshot() [][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]byte(nil), f.records...)
}

func TestSealAndSendKeepsTheCounterOrder(t *testing.T) {
	secret := mustAgree(t, vectorSenderKey, publicOf(t, vectorRecvKey))
	send, err := newSealSession(secret, vectorOfferID, vectorStartNonce, vectorReadyNonce, true)
	if err != nil {
		t.Fatalf("newSealSession: %v", err)
	}
	recv, err := newSealSession(secret, vectorOfferID, vectorStartNonce, vectorReadyNonce, false)
	if err != nil {
		t.Fatalf("newSealSession: %v", err)
	}
	stream := &fakeSendStream{}
	conn := newChannelConn(stream, func() {}, time.Unix(0, 0))
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				if err := conn.sealAndSend(send, &localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: 1}}}); err != nil {
					t.Errorf("sealAndSend: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	records := stream.snapshot()
	if len(records) != 80 {
		t.Fatalf("sent %d records, want 80", len(records))
	}
	for i, record := range records {
		if _, err := recv.open(record); err != nil {
			t.Fatalf("record %d does not open in send order: %v", i, err)
		}
	}
}

func TestAbortEndReleasesPartBeforeReport(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, _, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID, _, _ := acceptIncoming(t, e)
	sink.next(t) // offered

	e.mu.Lock()
	ent := e.entries[offerID]
	e.mu.Unlock()
	ev := assertReportAfterPartRemoved(t, e, sink, ent, dir, KindFailed, func() {
		e.abortEnd(ent, "protocol_error")
	})
	if ev.Transfer.Reason != "protocol_error" {
		t.Fatalf("report reason = %q, want protocol_error", ev.Transfer.Reason)
	}
}

func TestChannelEndedReleasesPartBeforeReport(t *testing.T) {
	cases := []struct {
		name  string
		state State
		kind  EventKind
	}{
		{"cancelled", StateCancelled, KindCancelled},
		{"expired", StateExpired, KindExpired},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "inbox")
			e, _, sink := newAcceptedReceiver(t, dir)
			defer e.Close()
			offerID, _, _ := acceptIncoming(t, e)
			sink.next(t) // offered

			e.mu.Lock()
			ent := e.entries[offerID]
			e.mu.Unlock()
			assertReportAfterPartRemoved(t, e, sink, ent, dir, tc.kind, func() {
				e.channelEnded(ent, tc.state, tc.kind)
			})
		})
	}
}
