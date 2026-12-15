package transfer

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

func waitConnectionClosed(t *testing.T, conn interface{ SetReadDeadline(time.Time) error }, read func([]byte) (int, error)) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	var b [1]byte
	if n, err := read(b[:]); err == nil {
		t.Fatalf("connection still carried %d bytes, want close", n)
	}
}

func waitPublishedFile(t *testing.T, dir string) string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		entries, err := os.ReadDir(dir)
		if err == nil {
			for _, e := range entries {
				if !e.IsDir() && e.Name()[0] != '.' {
					return filepath.Join(dir, e.Name())
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("no published file appeared")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func assertNoReceivedFiles(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil && !os.IsNotExist(err) {
		t.Fatalf("readdir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("receiving directory holds %v, want nothing", entries)
	}
}

func TestDirectCopyReceiverRefusesBadHandshakesThenCopies(t *testing.T) {
	path, content := writePatternFile(t, directChannelSize)
	fx := newDirectRecvFixture(t, path)
	msg, f, _ := directSourceForFile(t, fx.offer, fx.offerID, fx.directCopy.GetToken(), path)
	defer func() { _ = f.Close() }()

	t.Run("wrong token", func(t *testing.T) {
		conn := dialDirectCopy(t, fx.directCopy)
		bad := proto.Clone(msg).(*localpb.DirectCopySource)
		bad.Token[0] ^= 0xff
		sendDirectSourceRaw(t, conn, bad, int(f.Fd()))
		waitConnectionClosed(t, conn, func(b []byte) (int, error) { return conn.Read(b) })
	})
	t.Run("no descriptor", func(t *testing.T) {
		conn := dialDirectCopy(t, fx.directCopy)
		sendDirectSourceRaw(t, conn, msg, -1)
		waitConnectionClosed(t, conn, func(b []byte) (int, error) { return conn.Read(b) })
	})
	t.Run("directory descriptor", func(t *testing.T) {
		dir, err := os.Open(filepath.Dir(path))
		if err != nil {
			t.Fatalf("open dir: %v", err)
		}
		defer func() { _ = dir.Close() }()
		conn := dialDirectCopy(t, fx.directCopy)
		sendDirectSourceRaw(t, conn, msg, int(dir.Fd()))
		waitConnectionClosed(t, conn, func(b []byte) (int, error) { return conn.Read(b) })
	})
	if list := fx.e.Transfers().Incoming; len(list) != 1 || list[0].State != StateAccepted {
		t.Fatalf("after refused handshakes the transfer is %+v, want accepted", list)
	}
	for _, req := range fx.local.recordedSends() {
		if r := req.GetFile().GetResult(); r != nil {
			t.Fatalf("a refused handshake sent a result %+v", r)
		}
	}

	// A valid handshake after the refused ones still establishes the direct copy.
	conn := dialDirectCopy(t, fx.directCopy)
	sendDirectSourceRaw(t, conn, msg, int(f.Fd()))
	result := waitDirectResult(t, fx.local, fx.offerID)
	if result.GetOutcome() != "completed" || result.GetBytes() != uint64(len(content)) || result.GetSecurityWarning() {
		t.Fatalf("result = %+v, want completed with %d bytes", result, len(content))
	}
	published := waitPublishedFile(t, fx.dir)
	got, err := os.ReadFile(published)
	if err != nil {
		t.Fatalf("reading published file: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatal("published content differs from the source")
	}
	if reports := fx.local.recordedReports(); len(reports) != 0 {
		t.Errorf("security reports = %v, want none", reports)
	}
	tr := waitDirectState(t, fx.e, true, fx.offerID, StateCompleted)
	if tr.LocalPath != published || tr.Bytes != int64(len(content)) {
		t.Errorf("completed transfer = %+v, want path %q and %d bytes", tr, published, len(content))
	}
	progress := fx.local.recordedProgress()
	if len(progress) == 0 || progress[len(progress)-1].GetVerifiedOffset() != uint64(len(content)) {
		t.Errorf("progress = %v, want the full size last", progress)
	}
}

func TestDirectCopyReceiverBlockDigestMismatchIsSourceChanged(t *testing.T) {
	path, _ := writePatternFile(t, directChannelSize)
	fx := newDirectRecvFixture(t, path)
	msg, f, _ := directSourceForFile(t, fx.offer, fx.offerID, fx.directCopy.GetToken(), path)
	defer func() { _ = f.Close() }()
	msg.BlockSha256[0][0] ^= 0x01
	conn := dialDirectCopy(t, fx.directCopy)
	sendDirectSourceRaw(t, conn, msg, int(f.Fd()))
	result := waitDirectResult(t, fx.local, fx.offerID)
	if result.GetOutcome() != "failed" || result.GetReason() != "source_changed" || result.GetSecurityWarning() {
		t.Fatalf("result = %+v, want failed source_changed without a warning", result)
	}
	if reports := fx.local.recordedReports(); len(reports) != 0 {
		t.Errorf("security reports = %v, want none for source_changed", reports)
	}
	tr := waitDirectState(t, fx.e, true, fx.offerID, StateFailed)
	if tr.Reason != "source_changed" || tr.SecurityWarning {
		t.Errorf("transfer = %+v, want failed source_changed without a warning", tr)
	}
	assertNoReceivedFiles(t, fx.dir)
}

func TestDirectCopyReceiverChecksumMismatchReportsSecurityEvent(t *testing.T) {
	path, _ := writePatternFile(t, directChannelSize)
	fx := newDirectRecvFixture(t, path)
	otherDir := t.TempDir()
	other := filepath.Join(otherDir, "other.bin")
	otherContent := bytes.Repeat([]byte("different-content-"), directChannelSize/18+1)
	otherContent = otherContent[:directChannelSize]
	if err := os.WriteFile(other, otherContent, 0o600); err != nil {
		t.Fatalf("write other file: %v", err)
	}
	// The offer's SHA-256 is the original file's; the sender passes another
	// file's descriptor and matching block digests, so only the end check sees
	// the difference.
	msg, f, _ := directSourceForFile(t, fx.offer, fx.offerID, fx.directCopy.GetToken(), other)
	defer func() { _ = f.Close() }()
	conn := dialDirectCopy(t, fx.directCopy)
	sendDirectSourceRaw(t, conn, msg, int(f.Fd()))
	result := waitDirectResult(t, fx.local, fx.offerID)
	if result.GetOutcome() != "failed" || result.GetReason() != "checksum_mismatch" || !result.GetSecurityWarning() {
		t.Fatalf("result = %+v, want failed checksum_mismatch with a security warning", result)
	}
	reports := fx.local.recordedReports()
	if len(reports) != 1 || reports[0].GetKind() != localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH || reports[0].GetOfferId() != fx.offerID {
		t.Fatalf("security reports = %+v, want one FILE_CONTENT_MISMATCH", reports)
	}
	tr := waitDirectState(t, fx.e, true, fx.offerID, StateFailed)
	if tr.Reason != "checksum_mismatch" || !tr.SecurityWarning {
		t.Errorf("transfer = %+v, want failed checksum_mismatch with a warning", tr)
	}
	assertNoReceivedFiles(t, fx.dir)
}

func TestDirectCopyReceiverAbortsOnEndedProgressStatus(t *testing.T) {
	cases := []struct {
		name   string
		code   codes.Code
		state  State
		kind   EventKind
		reason string
	}{
		{"cancelled", codes.Canceled, StateCancelled, KindCancelled, "cancelled"},
		{"expired", codes.DeadlineExceeded, StateExpired, KindExpired, "expired"},
		{"lost", codes.Unavailable, StateFailed, KindFailed, "connection_lost"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path, _ := writePatternFile(t, directChannelSize)
			fx := newDirectRecvFixture(t, path)
			fx.local.setProgressFn(func(*localpb.ReportFileProgressRequest) error {
				return status.Error(tc.code, "the offer ended")
			})
			msg, f, _ := directSourceForFile(t, fx.offer, fx.offerID, fx.directCopy.GetToken(), path)
			defer func() { _ = f.Close() }()
			conn := dialDirectCopy(t, fx.directCopy)
			sendDirectSourceRaw(t, conn, msg, int(f.Fd()))
			ev := fx.sink.next(t)
			if ev.Kind != tc.kind || ev.Transfer.State != tc.state || ev.Transfer.Reason != tc.reason {
				t.Fatalf("report = %v/%v/%q, want %v/%v/%q", ev.Kind, ev.Transfer.State, ev.Transfer.Reason, tc.kind, tc.state, tc.reason)
			}
			if calls := len(fx.local.recordedProgress()); calls != 1 {
				t.Errorf("progress calls = %d, want the copy to abort after the first ended answer", calls)
			}
			for _, req := range fx.local.recordedSends() {
				if r := req.GetFile().GetResult(); r != nil {
					t.Errorf("the receiver sent result %+v after the Broker ended the offer", r)
				}
			}
			assertNoReceivedFiles(t, fx.dir)
		})
	}
}

func TestDirectCopySourceChangedByStatDuringCopy(t *testing.T) {
	p := newDirectPair(t, nil, nil)
	path, content := writePatternFile(t, directChannelSize)
	offer, err := p.aEng.SendFile(context.Background(), p.bAddr, path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if ev := p.aSink.next(t); ev.Kind != KindOfferSent {
		t.Fatalf("sender report = %v, want offer_sent", ev.Kind)
	}
	if ev := p.bSink.next(t); ev.Kind != KindOffered {
		t.Fatalf("receiver report = %v, want offered", ev.Kind)
	}
	var once sync.Once
	oldHook := beforeDirectBlockRead
	beforeDirectBlockRead = func(offset int64) {
		if offset == BlockSize {
			once.Do(func() {
				_ = os.WriteFile(path, bytes.Repeat([]byte("Z"), len(content)), 0o600)
			})
		}
	}
	t.Cleanup(func() { beforeDirectBlockRead = oldHook })
	if _, err := p.bEng.AcceptFile(context.Background(), offer.OfferID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	for {
		ev := p.aSink.next(t)
		if ev.Kind == KindAccepted {
			continue
		}
		if ev.Kind != KindFailed || ev.Transfer.State != StateFailed || ev.Transfer.Reason != "source_changed" || ev.Transfer.SecurityWarning {
			t.Fatalf("sender report = %v/%v/%q warning=%v, want failed source_changed without a warning", ev.Kind, ev.Transfer.State, ev.Transfer.Reason, ev.Transfer.SecurityWarning)
		}
		break
	}
	if ev := p.bSink.next(t); ev.Kind != KindFailed || ev.Transfer.State != StateFailed || ev.Transfer.Reason != "source_changed" || ev.Transfer.SecurityWarning {
		t.Fatalf("receiver report = %v/%v/%q warning=%v, want failed source_changed without a warning", ev.Kind, ev.Transfer.State, ev.Transfer.Reason, ev.Transfer.SecurityWarning)
	}
	if records := p.sink.all(); len(records) != 0 {
		t.Fatalf("a sealed fallback carried %d records after the direct copy moved content", len(records))
	}
	if reports := p.bLocal.recordedReports(); len(reports) != 0 {
		t.Errorf("receiver security reports = %v, want none for source_changed", reports)
	}
	assertNoReceivedFiles(t, p.dir)
}

func TestDirectCopyCancelEndsBoth(t *testing.T) {
	p := newDirectPair(t, nil, nil)
	path, _ := writePatternFile(t, directChannelSize)

	progressStarted := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCopy := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseCopy()
	var gate sync.Mutex
	gated := false
	p.bLocal.setProgressFn(func(*localpb.ReportFileProgressRequest) error {
		gate.Lock()
		first := !gated
		gated = true
		gate.Unlock()
		if first {
			close(progressStarted)
			<-release
		}
		return nil
	})

	offer, err := p.aEng.SendFile(context.Background(), p.bAddr, path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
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
	select {
	case <-progressStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("the direct copy never reported progress")
	}
	if err := p.aEng.CancelTransfer(context.Background(), offer.OfferID); err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
	releaseCopy()

	waitDirectState(t, p.aEng, false, offer.OfferID, StateCancelled)
	waitDirectState(t, p.bEng, true, offer.OfferID, StateCancelled)
	if records := p.sink.all(); len(records) != 0 {
		t.Fatalf("a sealed transfer carried %d records, want direct copy", len(records))
	}
	assertNoReceivedFiles(t, p.dir)
}

func TestDirectCopyBrokerEndedStatusTellsSender(t *testing.T) {
	cases := []struct {
		name       string
		code       codes.Code
		state      State
		kind       EventKind
		reason     string
		wantKind   EventKind
		wantReason string
	}{
		{"cancelled", codes.Canceled, StateCancelled, KindCancelled, "cancelled", KindCancelled, "cancelled"},
		{"expired", codes.DeadlineExceeded, StateExpired, KindExpired, "expired", KindExpired, "expired"},
		{"lost", codes.Unavailable, StateFailed, KindFailed, "connection_lost", KindFailed, "connection_lost"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newDirectPair(t, nil, nil)
			p.bLocal.setProgressFn(func(*localpb.ReportFileProgressRequest) error {
				return status.Error(tc.code, "the offer ended")
			})
			offerID, _, _ := p.start(t, directChannelSize)

			recv := waitDirectState(t, p.bEng, true, offerID, tc.state)
			if recv.Reason != tc.reason {
				t.Errorf("receiver reason = %q, want %q", recv.Reason, tc.reason)
			}
			sender := waitDirectState(t, p.aEng, false, offerID, tc.state)
			if sender.Reason != tc.wantReason {
				t.Errorf("sender reason = %q, want %q", sender.Reason, tc.wantReason)
			}
			if records := p.sink.all(); len(records) != 0 {
				t.Fatalf("a sealed transfer carried %d records, want direct copy", len(records))
			}
			for _, req := range p.bLocal.recordedSends() {
				if r := req.GetFile().GetResult(); r != nil {
					t.Errorf("the receiver sent result %+v after the Broker ended the offer", r)
				}
			}
			assertNoReceivedFiles(t, p.dir)
		})
	}
}

func TestDirectCopySurvivesPublicationBeyondResumeWindow(t *testing.T) {
	clock := newFakeClock()
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCopy := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseCopy()
	old := beforePartFinish
	beforePartFinish = func() {
		close(entered)
		<-release
	}
	t.Cleanup(func() { beforePartFinish = old })

	p := newDirectPair(t, clock, nil)
	path, content := writePatternFile(t, directChannelSize)
	offer, err := p.aEng.SendFile(context.Background(), p.bAddr, path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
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
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the receiver did not reach publication")
	}
	waitSenderBytes(t, p.aEng, int64(len(content)))
	// Move past files.resume_window while the receiver is fsyncing the published
	// file; the sender must wait for the result instead of expiring.
	clock.advance(5*time.Minute + 5*time.Second)
	releaseCopy()
	p.awaitBoth(t)
	tr := waitDirectState(t, p.bEng, true, offer.OfferID, StateCompleted)
	got, err := os.ReadFile(tr.LocalPath)
	if err != nil {
		t.Fatalf("reading received file: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatal("received content differs after the publication wait")
	}
}

func TestDirectCopyReceiverBeforeAckFallback(t *testing.T) {
	old := beforeDirectAck
	var once sync.Once
	beforeDirectAck = func(conn *net.UnixConn) {
		once.Do(func() { _ = conn.Close() })
	}
	t.Cleanup(func() { beforeDirectAck = old })

	p := newDirectPair(t, nil, nil)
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
		t.Errorf("the receiver reported direct progress %v after the pre-ack fallback", progress)
	}
}

func assertNoDirectFailedEvent(t *testing.T, sink *reportSink, side string) {
	t.Helper()
	for _, ev := range sink.events() {
		if ev.Kind == KindFailed {
			t.Fatalf("%s reported failed %q, want cancelled without a failed event", side, ev.Transfer.Reason)
		}
	}
}

func TestDirectCopyCancelSenderAsyncBroker(t *testing.T) {
	p := newDirectPair(t, nil, nil)
	path, _ := writePatternFile(t, directChannelSize)

	progressStarted := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCopy := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseCopy()
	var gate sync.Mutex
	gated := false
	p.bLocal.setProgressFn(func(*localpb.ReportFileProgressRequest) error {
		gate.Lock()
		first := !gated
		gated = true
		gate.Unlock()
		if first {
			close(progressStarted)
			<-release
		}
		return nil
	})

	offer, err := p.aEng.SendFile(context.Background(), p.bAddr, path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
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
	select {
	case <-progressStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("the direct copy never reported progress")
	}

	// Deliver the cancel result to the receiver asynchronously, after the
	// Broker-side entry is already ended for progress reports.
	p.aLocal.setSend(func(req *localpb.SendRequest) error {
		fm := req.GetFile()
		if fm == nil {
			return nil
		}
		if fm.GetResult() != nil {
			p.bLocal.setProgressFn(func(*localpb.ReportFileProgressRequest) error {
				return status.Error(codes.Canceled, "the offer ended")
			})
			file := proto.Clone(fm).(*localpb.FileMessage)
			go func() {
				time.Sleep(100 * time.Millisecond)
				after := p.bEng.Dispatch(&localpb.Delivery{File: file, SenderUniqueAddress: p.aAddr, SenderAllowed: true})
				if after != nil {
					after()
				}
			}()
			return nil
		}
		after := p.bEng.Dispatch(&localpb.Delivery{File: fm, SenderUniqueAddress: p.aAddr, SenderAllowed: true})
		if after != nil {
			after()
		}
		return nil
	})

	if err := p.aEng.CancelTransfer(context.Background(), offer.OfferID); err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
	releaseCopy()
	waitDirectState(t, p.aEng, false, offer.OfferID, StateCancelled)
	waitDirectState(t, p.bEng, true, offer.OfferID, StateCancelled)
	assertNoDirectFailedEvent(t, p.aSink, "sender")
	assertNoDirectFailedEvent(t, p.bSink, "receiver")
	assertNoReceivedFiles(t, p.dir)
}

func TestDirectCopyCancelReceiverAsyncBroker(t *testing.T) {
	p := newDirectPair(t, nil, nil)
	path, _ := writePatternFile(t, directChannelSize)

	progressStarted := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCopy := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseCopy()
	var gate sync.Mutex
	gated := false
	p.bLocal.setProgressFn(func(*localpb.ReportFileProgressRequest) error {
		gate.Lock()
		first := !gated
		gated = true
		gate.Unlock()
		if first {
			close(progressStarted)
			<-release
		}
		return nil
	})

	offer, err := p.aEng.SendFile(context.Background(), p.bAddr, path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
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
	select {
	case <-progressStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("the direct copy never reported progress")
	}

	p.bLocal.setSend(func(req *localpb.SendRequest) error {
		fm := req.GetFile()
		if fm == nil {
			return nil
		}
		if fm.GetResult() != nil {
			file := proto.Clone(fm).(*localpb.FileMessage)
			go func() {
				time.Sleep(100 * time.Millisecond)
				after := p.aEng.Dispatch(&localpb.Delivery{File: file, SenderUniqueAddress: p.bAddr, SenderAllowed: true})
				if after != nil {
					after()
				}
			}()
			return nil
		}
		after := p.aEng.Dispatch(&localpb.Delivery{File: fm, SenderUniqueAddress: p.bAddr, SenderAllowed: true})
		if after != nil {
			after()
		}
		return nil
	})

	if err := p.bEng.CancelTransfer(context.Background(), offer.OfferID); err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
	releaseCopy()
	waitDirectState(t, p.aEng, false, offer.OfferID, StateCancelled)
	waitDirectState(t, p.bEng, true, offer.OfferID, StateCancelled)
	assertNoDirectFailedEvent(t, p.aSink, "sender")
	assertNoDirectFailedEvent(t, p.bSink, "receiver")
	assertNoReceivedFiles(t, p.dir)
}

func TestDirectReceiverPeerUIDMismatchIgnored(t *testing.T) {
	oldUID := directPeerUID
	var calls atomic.Int32
	directPeerUID = func(conn *net.UnixConn) (uint32, error) {
		if calls.Add(1) == 1 {
			return uint32(os.Geteuid()) + 1, nil
		}
		return oldUID(conn)
	}
	t.Cleanup(func() { directPeerUID = oldUID })

	path, content := writePatternFile(t, directChannelSize)
	fx := newDirectRecvFixture(t, path)
	msg, f, _ := directSourceForFile(t, fx.offer, fx.offerID, fx.directCopy.GetToken(), path)
	defer func() { _ = f.Close() }()

	bad := dialDirectCopy(t, fx.directCopy)
	waitConnectionClosed(t, bad, func(b []byte) (int, error) { return bad.Read(b) })
	if list := fx.e.Transfers().Incoming; len(list) != 1 || list[0].State != StateAccepted {
		t.Fatalf("after a peer uid mismatch the transfer is %+v, want accepted", list)
	}
	for _, req := range fx.local.recordedSends() {
		if r := req.GetFile().GetResult(); r != nil {
			t.Fatalf("a peer uid mismatch sent a result %+v, want none", r)
		}
	}

	conn := dialDirectCopy(t, fx.directCopy)
	sendDirectSourceRaw(t, conn, msg, int(f.Fd()))
	result := waitDirectResult(t, fx.local, fx.offerID)
	if result.GetOutcome() != "completed" || result.GetBytes() != uint64(len(content)) {
		t.Fatalf("result = %+v, want completed with %d bytes", result, len(content))
	}
}

// holdAfterDirectAck blocks the receiver after it writes progress(0) and
// before it claims the direct path.
func holdAfterDirectAck(t *testing.T) (entered <-chan struct{}, release func()) {
	t.Helper()
	old := afterDirectAck
	ackEntered := make(chan struct{})
	ackRelease := make(chan struct{})
	var enteredOnce, releaseOnce sync.Once
	afterDirectAck = func() {
		enteredOnce.Do(func() { close(ackEntered) })
		<-ackRelease
	}
	t.Cleanup(func() { afterDirectAck = old })
	return ackEntered, func() { releaseOnce.Do(func() { close(ackRelease) }) }
}

func TestDirectCopyReceiverCancelAfterAckBeforeClaim(t *testing.T) {
	entered, release := holdAfterDirectAck(t)
	p := newDirectPair(t, nil, nil)
	t.Cleanup(release)
	offerID, _, _ := p.start(t, directChannelSize)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the receiver did not write its direct-copy acknowledgement")
	}
	waitDirectState(t, p.aEng, false, offerID, StateTransferring)

	done := make(chan error, 1)
	go func() {
		done <- p.bEng.CancelTransfer(context.Background(), offerID)
	}()
	waitDirectState(t, p.bEng, true, offerID, StateCancelled)
	release()
	if err := <-done; err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
	waitDirectState(t, p.aEng, false, offerID, StateCancelled)
	assertNoDirectFailedEvent(t, p.aSink, "sender")
	assertNoDirectFailedEvent(t, p.bSink, "receiver")
	if records := p.sink.all(); len(records) != 0 {
		t.Fatalf("a sealed transfer carried %d records, want direct copy", len(records))
	}
	assertNoReceivedFiles(t, p.dir)
}

func TestDirectCopyReceiverExpireAfterAckBeforeClaim(t *testing.T) {
	entered, release := holdAfterDirectAck(t)
	p := newDirectPair(t, nil, nil)
	t.Cleanup(release)
	offerID, _, _ := p.start(t, directChannelSize)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the receiver did not write its direct-copy acknowledgement")
	}
	waitDirectState(t, p.aEng, false, offerID, StateTransferring)

	ent := p.bEng.lookup(offerID)
	if ent == nil {
		t.Fatal("the receiver has no entry for the offer")
	}
	done := make(chan struct{})
	go func() {
		p.bEng.resumeExpired(ent)
		close(done)
	}()
	waitDirectState(t, p.bEng, true, offerID, StateExpired)
	release()
	<-done
	waitDirectState(t, p.aEng, false, offerID, StateExpired)
	assertNoDirectFailedEvent(t, p.aSink, "sender")
	assertNoDirectFailedEvent(t, p.bSink, "receiver")
	if records := p.sink.all(); len(records) != 0 {
		t.Fatalf("a sealed transfer carried %d records, want direct copy", len(records))
	}
	assertNoReceivedFiles(t, p.dir)
}
