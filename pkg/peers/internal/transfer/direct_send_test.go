package transfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

func TestDirectCopyCompletesWithoutSealedRecords(t *testing.T) {
	p := newDirectPair(t, nil, nil)
	offerID, _, content := p.start(t, directChannelSize)
	p.awaitBoth(t)

	incoming := p.bEng.Transfers().Incoming
	if len(incoming) != 1 || incoming[0].OfferID != offerID || incoming[0].State != StateCompleted ||
		incoming[0].Bytes != int64(len(content)) || incoming[0].LocalPath == "" {
		t.Fatalf("incoming = %+v, want one completed transfer with its path and bytes", incoming)
	}
	got, err := os.ReadFile(incoming[0].LocalPath)
	if err != nil {
		t.Fatalf("reading received file: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("received %d bytes, want %d identical bytes", len(got), len(content))
	}
	if records := p.sink.all(); len(records) != 0 {
		t.Fatalf("a sealed transfer carried %d records, want a direct copy", len(records))
	}
	progress := p.bLocal.recordedProgress()
	if len(progress) == 0 {
		t.Fatal("the receiver reported no progress")
	}
	var last uint64
	for i, req := range progress {
		if req.GetAgentId() != "b" || req.GetOfferId() != offerID {
			t.Fatalf("progress %d = %+v, want agent b and offer %s", i, req, offerID)
		}
		if req.GetVerifiedOffset() <= last && i > 0 {
			t.Fatalf("progress %d offset = %d, want above %d", i, req.GetVerifiedOffset(), last)
		}
		last = req.GetVerifiedOffset()
	}
	if last != uint64(len(content)) {
		t.Errorf("last progress = %d, want the full size %d", last, len(content))
	}
	if reports := p.bLocal.recordedReports(); len(reports) != 0 {
		t.Errorf("receiver reported security events %v, want none", reports)
	}
	if reports := p.aLocal.recordedReports(); len(reports) != 0 {
		t.Errorf("sender reported security events %v, want none", reports)
	}
}

func TestDirectCopyFallsBackWhenSocketMissing(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.sock")
	p := newDirectPair(t, nil, func(accept *localpb.FileAccept) {
		if accept.GetLocalDirectCopy() != nil {
			accept.LocalDirectCopy.SocketPath = missing
		}
	})
	offerID, _, content := p.start(t, directChannelSize)
	p.awaitBoth(t)

	incoming := p.bEng.Transfers().Incoming
	if len(incoming) != 1 || incoming[0].OfferID != offerID || incoming[0].State != StateCompleted || incoming[0].Bytes != int64(len(content)) {
		t.Fatalf("incoming = %+v, want completed over the sealed fallback", incoming)
	}
	if got := p.sink.all(); len(got) == 0 {
		t.Fatal("the sealed fallback carried no records")
	}
	if progress := p.bLocal.recordedProgress(); len(progress) != 0 {
		t.Errorf("the receiver reported direct progress %v after the fallback", progress)
	}
}

func TestDirectCopyFallsBackOnTokenRefusal(t *testing.T) {
	p := newDirectPair(t, nil, func(accept *localpb.FileAccept) {
		if dc := accept.GetLocalDirectCopy(); dc != nil && len(dc.GetToken()) > 0 {
			dc.Token[0] ^= 0xff
		}
	})
	offerID, _, content := p.start(t, directChannelSize)
	p.awaitBoth(t)

	incoming := p.bEng.Transfers().Incoming
	if len(incoming) != 1 || incoming[0].OfferID != offerID || incoming[0].State != StateCompleted || incoming[0].Bytes != int64(len(content)) {
		t.Fatalf("incoming = %+v, want completed over the sealed fallback", incoming)
	}
	if got := p.sink.all(); len(got) == 0 {
		t.Fatal("the sealed fallback carried no records")
	}
	if progress := p.bLocal.recordedProgress(); len(progress) != 0 {
		t.Errorf("the receiver reported direct progress %v, want none after refusing the handshake", progress)
	}
}

// senderDirectSetup starts a channel offer on a sender engine and returns the
// engine, its local client, event sink, the source path and its content.
func senderDirectSetup(t *testing.T, clock clock) (*Engine, *fakeLocal, *reportSink, string, []byte, Offer) {
	t.Helper()
	local := &fakeLocal{}
	sink := newReportSink(16)
	e := NewEngine(EngineConfig{
		Local:   func() (localpb.LocalClient, string, bool) { return local, "a", true },
		clock:   clock,
		OnEvent: sink.onEvent,
	})
	t.Cleanup(e.Close)
	path, content := writePatternFile(t, directChannelSize)
	offer, err := e.SendFile(context.Background(), "bob [bb]@"+testFingerprint, path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if ev := sink.next(t); ev.Kind != KindOfferSent {
		t.Fatalf("report = %v, want offer_sent", ev.Kind)
	}
	return e, local, sink, path, content, offer
}

func waitSenderBytes(t *testing.T, e *Engine, want int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		list := e.Transfers().Outgoing
		if len(list) == 1 && list[0].Bytes == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("sender bytes = %+v, want %d", list, want)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestDirectSenderPassesSourceDescriptorAndLearnsProgress(t *testing.T) {
	old := directSocketBases
	directSocketBases = func() []string { return []string{peerstest.SocketDir(t)} }
	t.Cleanup(func() { directSocketBases = old })
	listener, err := newDirectListener()
	if err != nil {
		t.Fatalf("newDirectListener: %v", err)
	}
	defer listener.close()
	token := bytes.Repeat([]byte{0x33}, 32)

	e, local, sink, _, content, offer := senderDirectSetup(t, nil)
	_ = local
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{
		Token:           bytes.Repeat([]byte{0x44}, 32),
		Key:             bytes.Repeat([]byte{0x55}, 32),
		LocalDirectCopy: &localpb.LocalDirectCopy{SocketPath: listener.path, Token: token},
	}}}
	after := e.Dispatch(&localpb.Delivery{
		File:                accept,
		SenderUniqueAddress: "bob [bb]@" + testFingerprint,
	})
	if after == nil {
		t.Fatal("accept produced no answer")
	}
	after()
	if err := listener.ln.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	conn, err := listener.ln.AcceptUnix()
	if err != nil {
		t.Fatalf("accept direct connection: %v", err)
	}
	defer func() { _ = conn.Close() }()
	src, sfile, err := readDirectSource(conn)
	if err != nil {
		t.Fatalf("readDirectSource: %v", err)
	}
	defer func() { _ = sfile.Close() }()
	if src.GetOfferId() != offer.OfferID || !bytes.Equal(src.GetToken(), token) {
		t.Fatalf("source = %+v, want offer %s and the accept's direct token", src, offer.OfferID)
	}
	fdContent := make([]byte, len(content))
	if _, err := sfile.ReadAt(fdContent, 0); err != nil {
		t.Fatalf("reading passed descriptor: %v", err)
	}
	if !bytes.Equal(fdContent, content) {
		t.Fatal("the passed descriptor carried different content")
	}
	sum := sha256.Sum256(content)
	if src.GetSha256() != hex.EncodeToString(sum[:]) || src.GetSize() != uint64(len(content)) {
		t.Errorf("source metadata = size %d sha %s, want the source's", src.GetSize(), src.GetSha256())
	}
	wantBlocks := (uint64(len(content)) + BlockSize - 1) / BlockSize
	if uint64(len(src.GetBlockSha256())) != wantBlocks {
		t.Errorf("block digests = %d, want %d", len(src.GetBlockSha256()), wantBlocks)
	}

	writeProgress := func(off uint64) {
		t.Helper()
		if err := writeDirectMessage(conn, &localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Progress{Progress: &localpb.DirectCopyProgress{VerifiedOffset: off}}}); err != nil {
			t.Fatalf("write progress %d: %v", off, err)
		}
	}
	writeProgress(0)
	writeProgress(BlockSize)
	waitSenderBytes(t, e, BlockSize)
	if list := e.Transfers().Outgoing; list[0].State != StateTransferring {
		t.Errorf("state after acknowledged progress = %v, want transferring", list[0].State)
	}
	writeProgress(uint64(len(content)))
	if err := writeDirectMessage(conn, &localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Outcome{Outcome: &localpb.DirectCopyOutcome{Outcome: "completed", Bytes: uint64(len(content))}}}); err != nil {
		t.Fatalf("write outcome: %v", err)
	}
	tr := waitDirectState(t, e, false, offer.OfferID, StateCompleted)
	if tr.Bytes != int64(len(content)) {
		t.Errorf("completed bytes = %d, want %d", tr.Bytes, len(content))
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		for _, ev := range sink.events() {
			if ev.Kind == KindCompleted && ev.Transfer.State == StateCompleted && ev.Transfer.Bytes == int64(len(content)) {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("the sender did not report completed")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestDirectSenderEndsOnOutcomeFailureAfterAck(t *testing.T) {
	old := directSocketBases
	directSocketBases = func() []string { return []string{peerstest.SocketDir(t)} }
	t.Cleanup(func() { directSocketBases = old })
	listener, err := newDirectListener()
	if err != nil {
		t.Fatalf("newDirectListener: %v", err)
	}
	defer listener.close()
	token := bytes.Repeat([]byte{0x22}, 32)

	e, local, _, _, _, offer := senderDirectSetup(t, nil)
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{
		Token:           bytes.Repeat([]byte{0x44}, 32),
		Key:             bytes.Repeat([]byte{0x55}, 32),
		LocalDirectCopy: &localpb.LocalDirectCopy{SocketPath: listener.path, Token: token},
	}}}
	after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob [bb]@" + testFingerprint})
	if after == nil {
		t.Fatal("accept produced no answer")
	}
	after()
	if err := listener.ln.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	conn, err := listener.ln.AcceptUnix()
	if err != nil {
		t.Fatalf("accept direct connection: %v", err)
	}
	defer func() { _ = conn.Close() }()
	_, sfile, err := readDirectSource(conn)
	if err != nil {
		t.Fatalf("readDirectSource: %v", err)
	}
	_ = sfile.Close()
	writeFrame := func(m *localpb.DirectCopyMessage) {
		t.Helper()
		if err := writeDirectMessage(conn, m); err != nil {
			t.Fatalf("write direct message: %v", err)
		}
	}
	writeFrame(&localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Progress{Progress: &localpb.DirectCopyProgress{VerifiedOffset: 0}}})
	writeFrame(&localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Progress{Progress: &localpb.DirectCopyProgress{VerifiedOffset: BlockSize}}})
	waitSenderBytes(t, e, BlockSize)
	writeFrame(&localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Outcome{Outcome: &localpb.DirectCopyOutcome{Outcome: "failed", Reason: "source_changed"}}})
	tr := waitDirectState(t, e, false, offer.OfferID, StateFailed)
	if tr.Reason != "source_changed" || tr.SecurityWarning {
		t.Errorf("failed transfer = %+v, want source_changed without a warning", tr)
	}
	for _, req := range local.recordedSends() {
		if fm := req.GetFile(); fm != nil && fm.GetOfferId() == offer.OfferID && fm.GetResult() != nil {
			t.Errorf("the sender sent a result %+v for a direct-copy outcome, want none", fm.GetResult())
		}
	}
}

func TestDirectSenderOutcomeBeforeAckFallsBack(t *testing.T) {
	old := directSocketBases
	directSocketBases = func() []string { return []string{peerstest.SocketDir(t)} }
	t.Cleanup(func() { directSocketBases = old })
	listener, err := newDirectListener()
	if err != nil {
		t.Fatalf("newDirectListener: %v", err)
	}
	defer listener.close()
	token := bytes.Repeat([]byte{0x66}, 32)

	e, local, sink, _, _, offer := senderDirectSetup(t, nil)
	opened := make(chan struct{}, 1)
	local.setTransferClient(dialTransferServer(t, peerstest.Handlers{
		Transfer: func(stream localpb.Local_TransferServer) error {
			select {
			case opened <- struct{}{}:
			default:
			}
			<-stream.Context().Done()
			return nil
		},
	}))
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{
		Token:           bytes.Repeat([]byte{0x44}, 32),
		Key:             bytes.Repeat([]byte{0x55}, 32),
		LocalDirectCopy: &localpb.LocalDirectCopy{SocketPath: listener.path, Token: token},
	}}}
	after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob [bb]@" + testFingerprint})
	if after == nil {
		t.Fatal("accept produced no answer")
	}
	after()
	if err := listener.ln.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	conn, err := listener.ln.AcceptUnix()
	if err != nil {
		t.Fatalf("accept direct connection: %v", err)
	}
	defer func() { _ = conn.Close() }()
	_, sfile, err := readDirectSource(conn)
	if err != nil {
		t.Fatalf("readDirectSource: %v", err)
	}
	_ = sfile.Close()
	if err := writeDirectMessage(conn, &localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Outcome{Outcome: &localpb.DirectCopyOutcome{
		Outcome: "completed",
		Bytes:   uint64(directChannelSize),
	}}}); err != nil {
		t.Fatalf("write outcome before ack: %v", err)
	}
	select {
	case <-opened:
	case <-time.After(5 * time.Second):
		t.Fatal("the sender did not fall back to the sealed path")
	}
	if list := e.Transfers().Outgoing; len(list) == 1 && list[0].State.terminal() {
		t.Fatalf("sender state = %v, want the direct outcome before ack ignored for fallback", list[0].State)
	}
	for _, ev := range sink.events() {
		if ev.Kind == KindCompleted || ev.Kind == KindFailed {
			t.Fatalf("sender reported %v for an outcome before ack, want fallback", ev.Kind)
		}
	}
}

func TestDirectSenderProtocolErrorAfterAck(t *testing.T) {
	cases := []struct {
		name string
		bad  func(offerID string, size uint64) *localpb.DirectCopyMessage
	}{
		{"progress beyond size", func(string, uint64) *localpb.DirectCopyMessage {
			return &localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Progress{Progress: &localpb.DirectCopyProgress{VerifiedOffset: uint64(directChannelSize) + 1}}}
		}},
		{"unexpected message", func(offerID string, size uint64) *localpb.DirectCopyMessage {
			return &localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Source{Source: &localpb.DirectCopySource{OfferId: offerID, Size: size}}}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			old := directSocketBases
			directSocketBases = func() []string { return []string{peerstest.SocketDir(t)} }
			t.Cleanup(func() { directSocketBases = old })
			listener, err := newDirectListener()
			if err != nil {
				t.Fatalf("newDirectListener: %v", err)
			}
			defer listener.close()
			token := bytes.Repeat([]byte{0x77}, 32)

			e, local, _, _, _, offer := senderDirectSetup(t, nil)
			accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{
				Token:           bytes.Repeat([]byte{0x44}, 32),
				Key:             bytes.Repeat([]byte{0x55}, 32),
				LocalDirectCopy: &localpb.LocalDirectCopy{SocketPath: listener.path, Token: token},
			}}}
			after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob [bb]@" + testFingerprint})
			if after == nil {
				t.Fatal("accept produced no answer")
			}
			after()
			if err := listener.ln.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatalf("set deadline: %v", err)
			}
			conn, err := listener.ln.AcceptUnix()
			if err != nil {
				t.Fatalf("accept direct connection: %v", err)
			}
			defer func() { _ = conn.Close() }()
			_, sfile, err := readDirectSource(conn)
			if err != nil {
				t.Fatalf("readDirectSource: %v", err)
			}
			_ = sfile.Close()
			if err := writeDirectMessage(conn, &localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Progress{Progress: &localpb.DirectCopyProgress{VerifiedOffset: 0}}}); err != nil {
				t.Fatalf("write ack progress: %v", err)
			}
			if err := writeDirectMessage(conn, tc.bad(offer.OfferID, uint64(directChannelSize))); err != nil {
				t.Fatalf("write bad direct message: %v", err)
			}
			tr := waitDirectState(t, e, false, offer.OfferID, StateFailed)
			if tr.Reason != "protocol_error" || tr.SecurityWarning {
				t.Fatalf("failed transfer = %+v, want protocol_error without a warning", tr)
			}
			for _, req := range local.recordedSends() {
				if fm := req.GetFile(); fm != nil && fm.GetOfferId() == offer.OfferID && fm.GetResult() != nil {
					t.Errorf("the sender sent a result %+v after a direct protocol error, want none", fm.GetResult())
				}
			}
		})
	}
}

func TestDirectSenderPeerUIDMismatchFallsBack(t *testing.T) {
	oldUID := directPeerUID
	directPeerUID = func(*net.UnixConn) (uint32, error) {
		return uint32(os.Geteuid()) + 1, nil
	}
	t.Cleanup(func() { directPeerUID = oldUID })
	oldBases := directSocketBases
	directSocketBases = func() []string { return []string{peerstest.SocketDir(t)} }
	t.Cleanup(func() { directSocketBases = oldBases })
	listener, err := newDirectListener()
	if err != nil {
		t.Fatalf("newDirectListener: %v", err)
	}
	defer listener.close()
	token := bytes.Repeat([]byte{0x88}, 32)

	e, local, sink, _, _, offer := senderDirectSetup(t, nil)
	opened := make(chan struct{}, 1)
	local.setTransferClient(dialTransferServer(t, peerstest.Handlers{
		Transfer: func(stream localpb.Local_TransferServer) error {
			select {
			case opened <- struct{}{}:
			default:
			}
			<-stream.Context().Done()
			return nil
		},
	}))
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{
		Token:           bytes.Repeat([]byte{0x44}, 32),
		Key:             bytes.Repeat([]byte{0x55}, 32),
		LocalDirectCopy: &localpb.LocalDirectCopy{SocketPath: listener.path, Token: token},
	}}}
	after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob [bb]@" + testFingerprint})
	if after == nil {
		t.Fatal("accept produced no answer")
	}
	after()
	if err := listener.ln.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	conn, err := listener.ln.AcceptUnix()
	if err != nil {
		t.Fatalf("accept direct connection: %v", err)
	}
	_ = conn.Close()
	select {
	case <-opened:
	case <-time.After(5 * time.Second):
		t.Fatal("the sender did not fall back after a peer uid mismatch")
	}
	if list := e.Transfers().Outgoing; len(list) == 1 && list[0].State.terminal() {
		t.Fatalf("sender state = %v, want fallback after a peer uid mismatch", list[0].State)
	}
	for _, ev := range sink.events() {
		if ev.Kind == KindFailed || ev.Kind == KindCompleted {
			t.Fatalf("sender reported %v after a peer uid mismatch, want fallback", ev.Kind)
		}
	}
}
