package transfer

import (
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// recvScriptState carries what a scripted sender needs once the offer is
// accepted.
type recvScriptState struct {
	mu          sync.Mutex
	ready       chan struct{}
	offerID     string
	token       []byte
	senderPriv  *ecdh.PrivateKey
	receiverPub []byte
	expectAbort bool
	// clearAborts receives each clear Abort the receiver sends.
	clearAborts chan *localpb.TransferAbort
	// extra receives any record after the first clear Abort.
	extra  chan *localpb.TransferUp
	script func(stream localpb.Local_TransferServer, session *sealSession) error
}

func newRecvScriptState() *recvScriptState {
	return &recvScriptState{ready: make(chan struct{})}
}

func (s *recvScriptState) set(offerID string, token []byte, priv *ecdh.PrivateKey, receiverPub []byte, script func(localpb.Local_TransferServer, *sealSession) error) {
	s.mu.Lock()
	s.offerID, s.token, s.senderPriv, s.receiverPub, s.script = offerID, token, priv, receiverPub, script
	s.mu.Unlock()
	close(s.ready)
}

func (s *recvScriptState) setExpectAbort(offerID string, token []byte) {
	s.mu.Lock()
	s.offerID, s.token, s.expectAbort = offerID, token, true
	s.mu.Unlock()
	close(s.ready)
}

// handlers returns the scripted sender's Transfer answer.
func (s *recvScriptState) handlers() peerstest.Handlers {
	return peerstest.Handlers{Transfer: s.serve}
}

func (s *recvScriptState) serve(stream localpb.Local_TransferServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	if first.GetOpen() == nil {
		return fmt.Errorf("a Transfer stream must open first")
	}
	if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Opened{
		Opened: &localpb.TransferOpened{Path: localpb.TransferPath_TRANSFER_PATH_LOCAL},
	}}); err != nil {
		return err
	}
	<-s.ready
	s.mu.Lock()
	offerID, token, priv, receiverPub, expectAbort, clearAborts, extra, script := s.offerID, s.token, s.senderPriv, s.receiverPub, s.expectAbort, s.clearAborts, s.extra, s.script
	s.mu.Unlock()

	startNonce := make([]byte, startNonceBytes)
	if _, err := rand.Read(startNonce); err != nil {
		return err
	}
	startRecord, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Start{Start: &localpb.TransferStart{
		OfferId: offerID,
		Token:   token,
		Nonce:   startNonce,
	}}})
	if err != nil {
		return err
	}
	if err := stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: startRecord}}); err != nil {
		return err
	}
	if expectAbort {
		down, err := stream.Recv()
		if err != nil {
			return err
		}
		rec, err := unmarshalRecord(down.GetRecord())
		if err != nil {
			return err
		}
		if rec.GetAbort() == nil {
			return fmt.Errorf("expected a clear Abort, got %v", rec)
		}
		if clearAborts != nil {
			clearAborts <- rec.GetAbort()
		}
		if extra != nil {
			if down, err := stream.Recv(); err == nil {
				extra <- down
			}
		}
		return nil
	}

	secret, err := agreeSecret(priv, receiverPub)
	if err != nil {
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
	ready := rec.GetReady()
	if ready == nil {
		return fmt.Errorf("expected Ready, got %v", rec)
	}
	session, err := newSealSession(secret, offerID, startNonce, ready.GetNonce(), true)
	if err != nil {
		return err
	}
	if _, err := session.openSealed(ready.GetResume()); err != nil {
		return fmt.Errorf("the receiver's Resume does not open: %w", err)
	}
	if script == nil {
		return nil
	}
	return script(stream, session)
}

// channelRaw returns a deterministic file above the inline limit.
func channelRaw(size int) []byte {
	raw := make([]byte, size)
	for i := range raw {
		raw[i] = byte(i)
	}
	return raw
}

// sendData sends raw in Data records from offset 0, stopping short at stop
// when stop > 0.
func sendData(t *testing.T, stream localpb.Local_TransferServer, session *sealSession, raw []byte, stop int) error {
	t.Helper()
	limit := len(raw)
	if stop > 0 && stop < limit {
		limit = stop
	}
	return sendDataAt(t, stream, session, 0, raw[:limit])
}

// sendDataAt sends raw in Data records beginning at file offset base.
func sendDataAt(t *testing.T, stream localpb.Local_TransferServer, session *sealSession, base int, raw []byte) error {
	t.Helper()
	for off := 0; off < len(raw); off += BlockSize {
		end := off + BlockSize
		if end > len(raw) {
			end = len(raw)
		}
		body := &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: uint64(base + off), Data: raw[off:end]}}}
		if err := sendBody(t, stream, session, body); err != nil {
			return err
		}
	}
	return nil
}

// channelReceiver is a receiver engine with a scripted sender.
type channelReceiver struct {
	e       *Engine
	local   *fakeLocal
	sink    *reportSink
	state   *recvScriptState
	offerID string
	token   []byte
	dir     string
	priv    *ecdh.PrivateKey
}

// newChannelReceiver admits a channel offer of raw bytes and accepts it.
func newChannelReceiver(t *testing.T, raw []byte, script func(localpb.Local_TransferServer, *sealSession) error) *channelReceiver {
	t.Helper()
	return newChannelReceiverClock(t, nil, nil, raw, script)
}

// newChannelReceiverClock builds a receiver engine over the given clock and
// policy; a nil policy uses the defaults writing into the test's inbox.
func newChannelReceiverClock(t *testing.T, clock clock, policy *localpb.FilePolicy, raw []byte, script func(localpb.Local_TransferServer, *sealSession) error) *channelReceiver {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "inbox")
	if policy == nil {
		policy = receivePolicy(dir)
	}
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return policy, nil
	}}
	sink := newReportSink(8)
	e := NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return local, "agent-1", true },
		AcceptOffers: true,
		clock:        clock,
		OnEvent:      sink.onEvent,
	})
	t.Cleanup(e.Close)

	priv, pub := channelKeyPair(t)
	offerID := "11111111-1111-4111-8111-111111111111"
	fm := makeOfferWithData(offerID, raw, deliveryChannel)
	fm.GetOffer().Key = pub
	if after := e.Dispatch(offerDelivery(fm, true)); after != nil {
		after()
	}
	sink.next(t) // offered

	state := newRecvScriptState()
	local.setTransferClient(dialTransferServer(t, state.handlers()))
	if _, err := e.AcceptFile(context.Background(), offerID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	e.mu.Lock()
	ent := e.entries[offerID]
	token := append([]byte(nil), ent.token...)
	receiverPriv := ent.privateKey
	e.mu.Unlock()
	state.set(offerID, token, priv, receiverPriv.PublicKey().Bytes(), script)
	return &channelReceiver{e: e, local: local, sink: sink, state: state, offerID: offerID, token: token, dir: dir, priv: priv}
}

// awaitFail waits for the receiver's failed report and returns it.
func (r *channelReceiver) awaitFail(t *testing.T) Event {
	t.Helper()
	for {
		ev := r.sink.next(t)
		if ev.Kind == KindFailed {
			return ev
		}
	}
}

// sendBody seals and sends one body on the scripted sender's stream.
func sendBody(t *testing.T, stream localpb.Local_TransferServer, session *sealSession, body *localpb.SealedBody) error {
	t.Helper()
	_, record, err := session.seal(body)
	if err != nil {
		return err
	}
	return stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: record}})
}

func TestChannelReceiverCompletes(t *testing.T) {
	raw := channelRaw(InlineMax + 17)
	r := newChannelReceiver(t, raw, func(stream localpb.Local_TransferServer, session *sealSession) error {
		if err := sendData(t, stream, session, raw, 0); err != nil {
			return err
		}
		if err := sendBody(t, stream, session, &localpb.SealedBody{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}}); err != nil {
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
		if rec.GetSealed() == nil {
			return fmt.Errorf("expected a sealed Done, got %v", rec)
		}
		if body, err := sessionOpen(t, session, rec.GetSealed()); err != nil || body.GetDone() == nil {
			return fmt.Errorf("expected Done, got %v (%v)", body, err)
		}
		return nil
	})
	ev := r.sink.next(t)
	if ev.Kind != KindReceived || ev.Transfer.State != StateCompleted {
		t.Fatalf("report = %v/%v, want received/completed", ev.Kind, ev.Transfer.State)
	}
	got, err := os.ReadFile(r.e.Transfers().Incoming[0].LocalPath)
	if err != nil {
		t.Fatalf("reading the received file: %v", err)
	}
	if string(got) != string(raw) {
		t.Errorf("received %d bytes, want %d", len(got), len(raw))
	}
}

// sessionOpen opens a ciphertext with a session, for test scripts.
func sessionOpen(t *testing.T, session *sealSession, ciphertext []byte) (*localpb.SealedBody, error) {
	t.Helper()
	return session.openSealed(ciphertext)
}

func TestChannelReceiverDataRules(t *testing.T) {
	big := channelRaw(InlineMax + 50_000)
	cases := []struct {
		name   string
		raw    []byte
		body   *localpb.SealedBody
		reason string
	}{
		{
			name: "empty data", raw: big,
			body:   &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: 0}}},
			reason: "protocol_error",
		},
		{
			name: "short non-final data", raw: big,
			body:   &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: 0, Data: make([]byte, 100)}}},
			reason: "protocol_error",
		},
		{
			name: "offset and length both wrong", raw: big,
			body:   &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: BlockSize, Data: make([]byte, 100)}}},
			reason: "checksum_mismatch",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newChannelReceiver(t, c.raw, func(stream localpb.Local_TransferServer, session *sealSession) error {
				return sendBody(t, stream, session, c.body)
			})
			ev := r.awaitFail(t)
			if ev.Transfer.Reason != c.reason {
				t.Fatalf("reason = %q, want %q", ev.Transfer.Reason, c.reason)
			}
			assertPartGone(t, r.dir)
			// A failed transfer's result reaches the other side.
			awaitResult(t, r.local, "failed", c.reason, securityReason(c.reason))
		})
	}
}

func TestChannelReceiverDataPastSize(t *testing.T) {
	raw := channelRaw(InlineMax + 50_000)
	r := newChannelReceiver(t, raw, func(stream localpb.Local_TransferServer, session *sealSession) error {
		if err := sendData(t, stream, session, raw[:12*BlockSize], 0); err != nil {
			return err
		}
		return sendBody(t, stream, session, &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{
			Offset: 12 * BlockSize,
			Data:   make([]byte, BlockSize),
		}}})
	})
	ev := r.awaitFail(t)
	if ev.Transfer.Reason != "size_mismatch" || !ev.Transfer.SecurityWarning {
		t.Fatalf("report = %q/%v, want size_mismatch with a warning", ev.Transfer.Reason, ev.Transfer.SecurityWarning)
	}
	assertPartGone(t, r.dir)
	awaitReport(t, r.local, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH)
}

func TestChannelReceiverEndShort(t *testing.T) {
	raw := channelRaw(InlineMax + 50_000)
	r := newChannelReceiver(t, raw, func(stream localpb.Local_TransferServer, session *sealSession) error {
		if err := sendData(t, stream, session, raw, (len(raw)/BlockSize)*BlockSize); err != nil {
			return err
		}
		return sendBody(t, stream, session, &localpb.SealedBody{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}})
	})
	ev := r.awaitFail(t)
	if ev.Transfer.Reason != "size_mismatch" {
		t.Fatalf("reason = %q, want size_mismatch", ev.Transfer.Reason)
	}
	assertPartGone(t, r.dir)
}

func TestChannelReceiverWrongToken(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	sink := newReportSink(8)
	e := newReceiveEngine(t, local, sink, true)
	t.Cleanup(e.Close)

	_, pub := channelKeyPair(t)
	raw := channelRaw(InlineMax + 10)
	offerID := "22222222-2222-4222-8222-222222222222"
	fm := makeOfferWithData(offerID, raw, deliveryChannel)
	fm.GetOffer().Key = pub
	if after := e.Dispatch(offerDelivery(fm, true)); after != nil {
		after()
	}
	sink.next(t) // offered

	state := newRecvScriptState()
	state.extra = make(chan *localpb.TransferUp, 1)
	state.clearAborts = make(chan *localpb.TransferAbort, 2)
	local.setTransferClient(dialTransferServer(t, state.handlers()))
	if _, err := e.AcceptFile(context.Background(), offerID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	state.setExpectAbort(offerID, make([]byte, 32))

	ev := sink.next(t)
	if ev.Kind != KindFailed || ev.Transfer.Reason != "token_rejected" || !ev.Transfer.SecurityWarning {
		t.Fatalf("report = %v/%q/%v, want failed/token_rejected/warning", ev.Kind, ev.Transfer.Reason, ev.Transfer.SecurityWarning)
	}
	assertPartGone(t, dir)
	awaitReport(t, local, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED)
	awaitResult(t, local, "failed", "token_rejected", true)
	select {
	case abort := <-state.clearAborts:
		if abort.GetReason() != "token_rejected" {
			t.Errorf("clear Abort reason = %q, want token_rejected", abort.GetReason())
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("no clear Abort answered the wrong token")
	}
	select {
	case rec := <-state.extra:
		t.Fatalf("a second record followed the token rejection: %v", rec)
	case <-time.After(200 * time.Millisecond):
	}
	select {
	case abort := <-state.clearAborts:
		t.Fatalf("a second clear Abort was sent: %v", abort)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestChannelReceiverStartNamesAnotherOffer(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	sink := newReportSink(8)
	e := newReceiveEngine(t, local, sink, true)
	t.Cleanup(e.Close)

	_, pub := channelKeyPair(t)
	raw := channelRaw(InlineMax + 10)
	offerID := "33333333-3333-4333-8333-333333333333"
	fm := makeOfferWithData(offerID, raw, deliveryChannel)
	fm.GetOffer().Key = pub
	if after := e.Dispatch(offerDelivery(fm, true)); after != nil {
		after()
	}
	sink.next(t) // offered

	state := newRecvScriptState()
	local.setTransferClient(dialTransferServer(t, state.handlers()))
	if _, err := e.AcceptFile(context.Background(), offerID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	e.mu.Lock()
	token := append([]byte(nil), e.entries[offerID].token...)
	e.mu.Unlock()
	state.setExpectAbort("44444444-4444-4444-8444-444444444444", token)

	ev := sink.next(t)
	if ev.Kind != KindFailed || ev.Transfer.Reason != "protocol_error" {
		t.Fatalf("report = %v/%q, want failed/protocol_error", ev.Kind, ev.Transfer.Reason)
	}
	for _, rep := range local.recordedReports() {
		if rep.GetKind() == localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED {
			t.Error("a Start naming another offer reported a token rejection")
		}
	}
	assertPartGone(t, dir)
}

// awaitResult waits for a result the engine sends beside its report.
func awaitResult(t *testing.T, local *fakeLocal, outcome, reason string, warning bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		sends := local.recordedSends()
		for i := len(sends) - 1; i >= 0; i-- {
			if res := sends[i].GetFile().GetResult(); res != nil {
				if res.GetOutcome() != outcome || res.GetReason() != reason || res.GetSecurityWarning() != warning {
					t.Fatalf("result = %q/%q/%v, want %q/%q/%v", res.GetOutcome(), res.GetReason(), res.GetSecurityWarning(), outcome, reason, warning)
				}
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no result %q/%q arrived", outcome, reason)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitEngineVerified waits until the receiver records n verified bytes for the
// Ack tick, which reads that value rather than the part file.
func (r *channelReceiver) waitEngineVerified(t *testing.T, n uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.e.mu.Lock()
		ent := r.e.entries[r.offerID]
		got := uint64(0)
		if ent != nil {
			got = ent.verified
		}
		r.e.mu.Unlock()
		if got >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the receiver recorded %d verified bytes, want %d", got, n)
		}
		time.Sleep(time.Millisecond)
	}
}

// waitVerified waits until the receiver's part file holds n bytes.
func (r *channelReceiver) waitVerified(t *testing.T, n int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.e.mu.Lock()
		ent := r.e.entries[r.offerID]
		var part *Part
		if ent != nil {
			part = ent.part
		}
		r.e.mu.Unlock()
		if part != nil {
			ent.opMu.Lock()
			got := part.Verified()
			ent.opMu.Unlock()
			if got >= n {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the receiver verified fewer than %d bytes", n)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestChannelAckTiming(t *testing.T) {
	clock := newFakeClock()
	raw := channelRaw(InlineMax + 10)
	type ackRecord struct {
		at  time.Time
		off uint64
	}
	acks := make(chan ackRecord, 32)
	more := make(chan struct{})
	rest := make(chan struct{})
	r := newChannelReceiverClock(t, clock, nil, raw, func(stream localpb.Local_TransferServer, session *sealSession) error {
		if err := sendData(t, stream, session, raw[:BlockSize], 0); err != nil {
			return err
		}
		<-more
		if err := sendDataAt(t, stream, session, BlockSize, raw[BlockSize:2*BlockSize]); err != nil {
			return err
		}
		<-rest
		if err := sendDataAt(t, stream, session, 2*BlockSize, raw[2*BlockSize:]); err != nil {
			return err
		}
		if err := sendBody(t, stream, session, &localpb.SealedBody{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}}); err != nil {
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
			if a := body.GetAck(); a != nil {
				select {
				case acks <- ackRecord{at: clock.now(), off: a.GetOffset()}:
				default:
				}
			}
			if body.GetDone() != nil {
				return nil
			}
		}
	})
	readyAt := clock.now()
	r.waitVerified(t, BlockSize)
	clock.advance(8 * time.Second)
	close(more)
	r.waitVerified(t, 2*BlockSize)
	secondPieceAt := clock.now()
	clock.advance(2 * time.Second)
	close(rest)

	select {
	case a := <-acks:
		if a.off != 2*BlockSize {
			t.Fatalf("the first Ack covers %d, want %d", a.off, 2*BlockSize)
		}
		if gap := a.at.Sub(secondPieceAt); gap > 11*time.Second {
			t.Errorf("the Ack came %v after the piece, want at most 11 seconds", gap)
		}
		if want := readyAt.Add(ackInterval); !a.at.Equal(want) {
			t.Errorf("the Ack came at %v after the Ready, want the 10-second tick", a.at.Sub(readyAt))
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no Ack arrived after the second piece")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		select {
		case a := <-acks:
			if a.off == uint64(len(raw)) {
				return
			}
		case <-time.After(10 * time.Millisecond):
			if time.Now().After(deadline) {
				t.Fatal("no Ack covered the size")
			}
		}
	}
}

func TestChannelReceiverRejectsAlteredSealedBody(t *testing.T) {
	raw := channelRaw(InlineMax + 10)
	r := newChannelReceiver(t, raw, func(stream localpb.Local_TransferServer, session *sealSession) error {
		_, record, err := session.seal(&localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: 0, Data: raw[:BlockSize]}}})
		if err != nil {
			return err
		}
		rec, err := unmarshalRecord(record)
		if err != nil {
			return err
		}
		rec.GetSealed()[0] ^= 0x01
		altered, err := marshalRecord(rec)
		if err != nil {
			return err
		}
		return stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: altered}})
	})
	ev := r.awaitFail(t)
	if ev.Transfer.Reason != "checksum_mismatch" || !ev.Transfer.SecurityWarning {
		t.Fatalf("report = %q/%v, want checksum_mismatch with a warning", ev.Transfer.Reason, ev.Transfer.SecurityWarning)
	}
	assertPartGone(t, r.dir)
	awaitResult(t, r.local, "failed", "checksum_mismatch", true)
	awaitReport(t, r.local, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH)
}

// TestChannelReceiverReleasesPartBeforeFailedReport holds the transfer's file
// resources and checks that no failed report arrives until they are released.
func TestChannelReceiverReleasesPartBeforeFailedReport(t *testing.T) {
	raw := channelRaw(InlineMax + 10)
	reached := make(chan struct{})
	send := make(chan struct{})
	r := newChannelReceiver(t, raw, func(stream localpb.Local_TransferServer, session *sealSession) error {
		close(reached)
		<-send
		_, record, err := session.seal(&localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: 0, Data: raw[:BlockSize]}}})
		if err != nil {
			return err
		}
		rec, err := unmarshalRecord(record)
		if err != nil {
			return err
		}
		rec.GetSealed()[0] ^= 0x01
		altered, err := marshalRecord(rec)
		if err != nil {
			return err
		}
		return stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: altered}})
	})
	select {
	case <-reached:
	case <-time.After(3 * time.Second):
		t.Fatal("the scripted sender did not reach the altered body")
	}
	r.e.mu.Lock()
	ent := r.e.entries[r.offerID]
	lifeDone := ent.lifeDone
	r.e.mu.Unlock()
	ent.opMu.Lock()
	held := true
	release := func() {
		if held {
			held = false
			ent.opMu.Unlock()
		}
	}
	defer release()

	close(send)
	select {
	case <-lifeDone:
	case <-time.After(3 * time.Second):
		t.Fatal("the transfer did not end failed")
	}
	// Acquiring e.mu after lifeDone waits until the failed transition has
	// returned from its lock. A marker report enqueued now follows any failed
	// report the transition queued, and reportLoop preserves that order.
	r.e.mu.Lock()
	state := ent.state
	r.e.mu.Unlock()
	if state != StateFailed {
		t.Fatalf("state = %v, want failed before checking the report order", state)
	}
	const markerID = "failed-report-order-marker"
	r.e.enqueueReport(Event{Kind: KindOffered, Transfer: Transfer{OfferID: markerID}})
	for {
		select {
		case ev := <-r.sink.ch:
			if ev.Transfer.OfferID == markerID {
				goto marker
			}
			if ev.Kind == KindFailed {
				release()
				t.Fatalf("failed report arrived while the entry held its file resources")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("the marker report did not arrive")
		}
	}
marker:
	release()
	ev := r.awaitFail(t)
	if ev.Transfer.Reason != "checksum_mismatch" || !ev.Transfer.SecurityWarning {
		t.Fatalf("report = %q/%v, want checksum_mismatch with a warning", ev.Transfer.Reason, ev.Transfer.SecurityWarning)
	}
	assertPartGone(t, r.dir)
}

func TestChannelReceiverRejectsAnotherDigest(t *testing.T) {
	raw := channelRaw(InlineMax + 10)
	corrupted := append([]byte(nil), raw...)
	corrupted[len(corrupted)-1] ^= 0xff
	r := newChannelReceiver(t, raw, func(stream localpb.Local_TransferServer, session *sealSession) error {
		if err := sendData(t, stream, session, corrupted, 0); err != nil {
			return err
		}
		return sendBody(t, stream, session, &localpb.SealedBody{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}})
	})
	ev := r.awaitFail(t)
	if ev.Transfer.Reason != "checksum_mismatch" || !ev.Transfer.SecurityWarning {
		t.Fatalf("report = %q/%v, want checksum_mismatch with a warning", ev.Transfer.Reason, ev.Transfer.SecurityWarning)
	}
	assertPartGone(t, r.dir)
	if entries, _ := os.ReadDir(r.dir); len(entries) != 0 {
		t.Errorf("the receiving directory holds %v", entries)
	}
}

// awaitReport waits for the one security event an engine reports.
func awaitReport(t *testing.T, local *fakeLocal, kind localpb.AuditEventKind) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		reports := local.recordedReports()
		if len(reports) == 1 && reports[0].GetKind() == kind {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("reports = %+v, want one %v", reports, kind)
		}
		time.Sleep(time.Millisecond)
	}
}

// newReceiverWithScript admits a channel offer and accepts it, then runs setup
// with the engine, the scripted sender's state, the offer id and the token.
func newReceiverWithScript(t *testing.T, raw []byte, setup func(e *Engine, state *recvScriptState, offerID string, token []byte)) (*Engine, *fakeLocal, *reportSink, string, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	sink := newReportSink(8)
	e := newReceiveEngine(t, local, sink, true)
	t.Cleanup(e.Close)
	_, pub := channelKeyPair(t)
	offerID := "66666666-6666-4666-8666-666666666666"
	fm := makeOfferWithData(offerID, raw, deliveryChannel)
	fm.GetOffer().Key = pub
	if after := e.Dispatch(offerDelivery(fm, true)); after != nil {
		after()
	}
	sink.next(t) // offered
	state := newRecvScriptState()
	local.setTransferClient(dialTransferServer(t, state.handlers()))
	if _, err := e.AcceptFile(context.Background(), offerID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	e.mu.Lock()
	token := append([]byte(nil), e.entries[offerID].token...)
	e.mu.Unlock()
	setup(e, state, offerID, token)
	return e, local, sink, offerID, dir
}

func TestChannelReceiverClearAbortAfterReady(t *testing.T) {
	raw := channelRaw(InlineMax + 10)
	r := newChannelReceiver(t, raw, func(stream localpb.Local_TransferServer, session *sealSession) error {
		record, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Abort{Abort: &localpb.TransferAbort{Reason: "token_rejected"}}})
		if err != nil {
			return err
		}
		return stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: record}})
	})
	ev := r.awaitFail(t)
	if ev.Transfer.Reason != "protocol_error" {
		t.Fatalf("reason = %q, want protocol_error", ev.Transfer.Reason)
	}
}

func TestChannelReceiverClearAbortBeforeReadyRules(t *testing.T) {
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
			raw := channelRaw(InlineMax + 10)
			dir := filepath.Join(t.TempDir(), "inbox")
			local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
				return receivePolicy(dir), nil
			}}
			sink := newReportSink(8)
			e := newReceiveEngine(t, local, sink, true)
			t.Cleanup(e.Close)
			_, pub := channelKeyPair(t)
			offerID := "77777777-7777-4777-8777-777777777777"
			fm := makeOfferWithData(offerID, raw, deliveryChannel)
			fm.GetOffer().Key = pub
			if after := e.Dispatch(offerDelivery(fm, true)); after != nil {
				after()
			}
			sink.next(t) // offered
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
			if _, err := e.AcceptFile(context.Background(), offerID); err != nil {
				t.Fatalf("AcceptFile: %v", err)
			}
			ev := sink.next(t)
			if ev.Kind != KindFailed || ev.Transfer.Reason != "protocol_error" {
				t.Fatalf("report = %v/%q, want failed/protocol_error", ev.Kind, ev.Transfer.Reason)
			}
		})
	}
}

func TestChannelReceiverMissingPartAnswersInTheClear(t *testing.T) {
	raw := channelRaw(InlineMax + 10)
	var captured *recvScriptState
	_, _, sink, _, _ := newReceiverWithScript(t, raw, func(e *Engine, state *recvScriptState, offerID string, token []byte) {
		captured = state
		e.mu.Lock()
		part := e.entries[offerID].part
		e.entries[offerID].part = nil
		e.mu.Unlock()
		if part != nil {
			if err := part.Abort(); err != nil {
				t.Fatalf("Abort: %v", err)
			}
		}
		state.clearAborts = make(chan *localpb.TransferAbort, 1)
		state.setExpectAbort(offerID, token)
	})
	select {
	case abort := <-captured.clearAborts:
		if abort.GetReason() != "protocol_error" {
			t.Errorf("clear Abort reason = %q, want protocol_error", abort.GetReason())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the receiver did not answer in the clear")
	}
	ev := sink.next(t)
	if ev.Kind != KindFailed || ev.Transfer.Reason != "protocol_error" {
		t.Fatalf("report = %v/%q, want failed/protocol_error", ev.Kind, ev.Transfer.Reason)
	}
}

func TestChannelPublicationStallDoesNotFail(t *testing.T) {
	raw := channelRaw(InlineMax + 10)
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	old := beforePartFinish
	beforePartFinish = func() {
		close(entered)
		<-release
	}
	defer func() { beforePartFinish = old }()
	t.Cleanup(releaseFn)

	clock := newFakeClock()
	r := newChannelReceiverClock(t, clock, nil, raw, func(stream localpb.Local_TransferServer, session *sealSession) error {
		if err := sendData(t, stream, session, raw, 0); err != nil {
			return err
		}
		if err := sendBody(t, stream, session, &localpb.SealedBody{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}}); err != nil {
			return err
		}
		for {
			if _, err := stream.Recv(); err != nil {
				return nil
			}
		}
	})
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		r.e.mu.Lock()
		ent := r.e.entries[r.offerID]
		t.Fatalf("the publication did not begin (state=%v reason=%q)", ent.state, ent.reason)
	}
	clock.advance(5 * time.Minute)
	r.e.mu.Lock()
	state := r.e.entries[r.offerID].state
	r.e.mu.Unlock()
	if state == StateFailed {
		releaseFn()
		t.Fatal("the stall bound failed a publication in progress")
	}
	releaseFn()
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.e.mu.Lock()
		ent := r.e.entries[r.offerID]
		completed := ent.state == StateCompleted
		r.e.mu.Unlock()
		if completed {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the publication did not complete")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestChannelPublicationDuringCloseSendsCompleted(t *testing.T) {
	raw := channelRaw(InlineMax + 10)
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	old := beforePartFinish
	beforePartFinish = func() {
		close(entered)
		<-release
	}
	defer func() { beforePartFinish = old }()
	t.Cleanup(releaseFn)

	r := newChannelReceiver(t, raw, func(stream localpb.Local_TransferServer, session *sealSession) error {
		if err := sendData(t, stream, session, raw, 0); err != nil {
			return err
		}
		if err := sendBody(t, stream, session, &localpb.SealedBody{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}}); err != nil {
			return err
		}
		for {
			if _, err := stream.Recv(); err != nil {
				return nil
			}
		}
	})
	<-entered
	closed := make(chan struct{})
	go func() { r.e.Close(); close(closed) }()
	time.Sleep(100 * time.Millisecond)
	releaseFn()
	select {
	case <-closed:
	case <-time.After(4 * time.Second):
		t.Fatal("Close did not return")
	}
	var result *localpb.FileResult
	for _, req := range r.local.recordedSends() {
		if res := req.GetFile().GetResult(); res != nil {
			result = res
		}
	}
	if result == nil || result.GetOutcome() != "completed" {
		t.Fatalf("result = %+v, want completed within the closing bound", result)
	}
	for _, ev := range r.sink.events() {
		if ev.Kind == KindReceived {
			t.Error("a received report was delivered after Close")
		}
	}
}

func TestChannelAckTickResetsAfterA4MiBAck(t *testing.T) {
	clock := newFakeClock()
	size := 5 << 20
	raw := channelRaw(size)
	acks := make(chan uint64, 64)
	bulk := make(chan struct{})
	piece := make(chan struct{})
	r := newChannelReceiverClock(t, clock, nil, raw, func(stream localpb.Local_TransferServer, session *sealSession) error {
		<-bulk
		if err := sendDataAt(t, stream, session, 0, raw[:64*BlockSize]); err != nil {
			return err
		}
		// Read the immediate Ack the 4 MiB wrote.
		down, err := stream.Recv()
		if err != nil {
			return err
		}
		rec, err := unmarshalRecord(down.GetRecord())
		if err != nil {
			return err
		}
		body, err := session.openSealed(rec.GetSealed())
		if err != nil {
			return err
		}
		if a := body.GetAck(); a != nil {
			acks <- a.GetOffset()
		}
		<-piece
		if err := sendDataAt(t, stream, session, 64*BlockSize, raw[64*BlockSize:65*BlockSize]); err != nil {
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
			if a := body.GetAck(); a != nil {
				select {
				case acks <- a.GetOffset():
				default:
				}
			}
		}
	})
	// Wait for the tick to be armed before any time passes, so the reset itself
	// is what the test probes.
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.e.mu.Lock()
		ent := r.e.entries[r.offerID]
		armed := ent != nil && ent.conn != nil && ent.conn.ackTimer != nil
		r.e.mu.Unlock()
		if armed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the receiver did not arm its Ack tick")
		}
		time.Sleep(time.Millisecond)
	}
	clock.advance(6 * time.Second)
	close(bulk)
	// The 4 MiB threshold acknowledges at t=6 and restarts the tick.
	select {
	case off := <-acks:
		if off != 64*BlockSize {
			t.Fatalf("the immediate Ack covers %d, want %d", off, 64*BlockSize)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no Ack followed the 4 MiB written")
	}
	clock.advance(2 * time.Second)
	close(piece)
	r.waitVerified(t, 65*BlockSize)
	// The tick that would have been due at t=10 was moved to t=16 by the Ack.
	clock.advance(2 * time.Second)
	select {
	case off := <-acks:
		t.Fatalf("an Ack for %d arrived at the old tick, want the tick reset", off)
	case <-time.After(500 * time.Millisecond):
	}
	clock.advance(6 * time.Second)
	select {
	case off := <-acks:
		if off != 65*BlockSize {
			t.Fatalf("the reset tick acknowledged %d, want %d", off, 65*BlockSize)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no Ack arrived at the reset tick")
	}
}

func TestChannelAckTickDoesNotSkipWhilePublishing(t *testing.T) {
	clock := newFakeClock()
	raw := channelRaw(InlineMax + 10)
	acks := make(chan uint64, 4)
	r := newChannelReceiverClock(t, clock, nil, raw, func(stream localpb.Local_TransferServer, session *sealSession) error {
		if err := sendData(t, stream, session, raw[:BlockSize], 0); err != nil {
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
			if a := body.GetAck(); a != nil {
				select {
				case acks <- a.GetOffset():
				default:
				}
			}
		}
	})
	r.waitVerified(t, BlockSize)
	r.waitEngineVerified(t, BlockSize)
	r.e.mu.Lock()
	ent := r.e.entries[r.offerID]
	ent.opMu.Lock()
	r.e.mu.Unlock()
	clock.advance(ackInterval)
	select {
	case off := <-acks:
		if off != BlockSize {
			t.Errorf("the tick acknowledged %d, want %d", off, BlockSize)
		}
	case <-time.After(3 * time.Second):
		ent.opMu.Unlock()
		t.Fatal("the Ack tick skipped a risen offset while opMu was busy")
	}
	ent.opMu.Unlock()
}

func TestChannelReceiverMalformedSealedBody(t *testing.T) {
	raw := channelRaw(InlineMax + 10)
	r := newChannelReceiver(t, raw, func(stream localpb.Local_TransferServer, session *sealSession) error {
		sealed := session.sealPlainForTest([]byte{0xff, 0xff})
		record, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Sealed{Sealed: sealed}})
		if err != nil {
			return err
		}
		return stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: record}})
	})
	ev := r.awaitFail(t)
	if ev.Transfer.Reason != "protocol_error" || ev.Transfer.SecurityWarning {
		t.Fatalf("report = %q/%v, want protocol_error without a warning", ev.Transfer.Reason, ev.Transfer.SecurityWarning)
	}
	assertPartGone(t, r.dir)
	for _, rep := range r.local.recordedReports() {
		if rep.GetKind() == localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH {
			t.Error("a malformed body was reported as a content mismatch")
		}
	}
	awaitResult(t, r.local, "failed", "protocol_error", false)
}

func TestChannelAckTickKeepsRunningWithoutARise(t *testing.T) {
	clock := newFakeClock()
	raw := channelRaw(InlineMax + 10)
	acks := make(chan uint64, 8)
	more := make(chan struct{})
	r := newChannelReceiverClock(t, clock, nil, raw, func(stream localpb.Local_TransferServer, session *sealSession) error {
		if err := sendData(t, stream, session, raw[:BlockSize], 0); err != nil {
			return err
		}
		errs := make(chan error, 1)
		go func() {
			for {
				down, err := stream.Recv()
				if err != nil {
					errs <- nil
					return
				}
				rec, err := unmarshalRecord(down.GetRecord())
				if err != nil {
					errs <- err
					return
				}
				body, err := session.openSealed(rec.GetSealed())
				if err != nil {
					errs <- err
					return
				}
				if a := body.GetAck(); a != nil {
					select {
					case acks <- a.GetOffset():
					default:
					}
				}
			}
		}()
		<-more
		if err := sendDataAt(t, stream, session, BlockSize, raw[BlockSize:2*BlockSize]); err != nil {
			return err
		}
		return <-errs
	})
	r.waitVerified(t, BlockSize)
	r.waitEngineVerified(t, BlockSize)
	clock.advance(ackInterval)
	select {
	case off := <-acks:
		if off != BlockSize {
			t.Fatalf("first Ack = %d, want %d", off, BlockSize)
		}
	case <-time.After(3 * time.Second):
		r.e.mu.Lock()
		ent := r.e.entries[r.offerID]
		armed := ent.conn != nil && ent.conn.ackTimer != nil
		sess := ent.session != nil
		ver := ent.verified
		last := uint64(0)
		if ent.conn != nil {
			last = ent.conn.lastAck
		}
		r.e.mu.Unlock()
		t.Fatalf("no Ack at the first tick (armed=%v session=%v verified=%d lastAck=%d)", armed, sess, ver, last)
	}
	// Two ticks with no rise must not stop the tick.
	clock.advance(2 * ackInterval)
	select {
	case off := <-acks:
		t.Fatalf("an Ack for %d arrived without a rise", off)
	case <-time.After(100 * time.Millisecond):
	}
	close(more)
	r.waitVerified(t, 2*BlockSize)
	r.waitEngineVerified(t, 2*BlockSize)
	clock.advance(ackInterval)
	select {
	case off := <-acks:
		if off != 2*BlockSize {
			t.Fatalf("Ack after the rise = %d, want %d", off, 2*BlockSize)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the Ack tick stopped after a tick without a rise")
	}
}

// fakeAckStream records the records one connection sends.
type fakeAckStream struct {
	localpb.Local_TransferClient
	mu      sync.Mutex
	records [][]byte
}

func (f *fakeAckStream) Send(up *localpb.TransferUp) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r := up.GetRecord(); r != nil {
		f.records = append(f.records, append([]byte(nil), r...))
	}
	return nil
}

func (f *fakeAckStream) Recv() (*localpb.TransferDown, error) { return nil, io.EOF }

func (f *fakeAckStream) Context() context.Context { return context.Background() }

func (f *fakeAckStream) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.records)
}

func TestChannelAckIsSentOnceAndInOrder(t *testing.T) {
	secret := mustAgree(t, vectorSenderKey, publicOf(t, vectorRecvKey))
	session, err := newSealSession(secret, vectorOfferID, vectorStartNonce, vectorReadyNonce, false)
	if err != nil {
		t.Fatalf("newSealSession: %v", err)
	}
	stream := &fakeAckStream{}
	conn := newChannelConn(stream, func() {}, time.Unix(0, 0))
	e := newTestEngine(nil)
	defer e.Close()
	ent := &entry{offerID: "44444444-4444-4444-8444-444444444444", state: StateTransferring, conn: conn}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := e.sendAck(ent, conn, session, 65_536); err != nil {
				t.Errorf("sendAck: %v", err)
			}
		}()
	}
	wg.Wait()
	if got := stream.count(); got != 1 {
		t.Fatalf("sent %d Acks for one offset, want 1", got)
	}
	if err := e.sendAck(ent, conn, session, 32_768); err != nil {
		t.Fatalf("sendAck regressed: %v", err)
	}
	if got := stream.count(); got != 1 {
		t.Fatalf("sent %d Acks after a regressed offset, want 1", got)
	}
	if err := e.sendAck(ent, conn, session, 131_072); err != nil {
		t.Fatalf("sendAck: %v", err)
	}
	if got := stream.count(); got != 2 {
		t.Fatalf("sent %d Acks, want 2", got)
	}
}
