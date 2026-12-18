package broker

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

func transferOpenDirect(agentID, offerID, peer string) *localpb.TransferUp {
	up := transferOpen(agentID, offerID, peer)
	up.GetOpen().DirectTransport = true
	return up
}

func recvTransferDown(t *testing.T, stream localpb.Local_TransferClient, timeout time.Duration) (*localpb.TransferDown, error) {
	t.Helper()
	type result struct {
		down *localpb.TransferDown
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		down, err := stream.Recv()
		ch <- result{down, err}
	}()
	select {
	case r := <-ch:
		return r.down, r.err
	case <-time.After(timeout):
		t.Fatal("timed out waiting for a TransferDown message")
		return nil, nil
	}
}

func recvTransferHandoff(t *testing.T, stream localpb.Local_TransferClient) *localpb.TransferHandoff {
	t.Helper()
	down, err := recvTransferDown(t, stream, 3*time.Second)
	if err != nil {
		t.Fatalf("Recv handoff: %v", err)
	}
	handoff := down.GetHandoff()
	if handoff == nil {
		t.Fatalf("first message = %T, want TransferHandoff", down.GetMsg())
	}
	if len(handoff.GetToken()) != handoffTokenLen {
		t.Fatalf("handoff token length = %d, want %d", len(handoff.GetToken()), handoffTokenLen)
	}
	return handoff
}

func recvOpenedWithTimeout(t *testing.T, stream localpb.Local_TransferClient) localpb.TransferPath {
	t.Helper()
	down, err := recvTransferDown(t, stream, 3*time.Second)
	if err != nil {
		t.Fatalf("Recv opened: %v", err)
	}
	if down.GetOpened() == nil {
		t.Fatalf("message = %T, want TransferOpened", down.GetMsg())
	}
	return down.GetOpened().GetPath()
}

func writeHandoffHello(t *testing.T, conn *net.UnixConn, hello *localpb.DirectTransferHello) {
	t.Helper()
	body, err := proto.Marshal(hello)
	if err != nil {
		t.Fatalf("marshal hello: %v", err)
	}
	frame := make([]byte, handoffFrameHeader+len(body))
	binary.BigEndian.PutUint32(frame[:handoffFrameHeader], uint32(len(body)))
	copy(frame[handoffFrameHeader:], body)
	if _, err := conn.Write(frame); err != nil {
		t.Fatalf("write hello: %v", err)
	}
}

func connectHandoff(t *testing.T, endpoint string, hello *localpb.DirectTransferHello) *net.UnixConn {
	t.Helper()
	conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: endpoint, Net: "unix"})
	if err != nil {
		t.Fatalf("dial handoff %s: %v", endpoint, err)
	}
	writeHandoffHello(t, conn, hello)
	return conn
}

func recvHandoffGrantTest(t *testing.T, conn *net.UnixConn) *net.UnixConn {
	t.Helper()
	direct := recvHandoffGrantTestRaw(t, conn)
	_ = conn.Close()
	return direct
}

func recvHandoffGrantTestRaw(t *testing.T, conn *net.UnixConn) *net.UnixConn {
	t.Helper()
	raw, err := conn.SyscallConn()
	if err != nil {
		t.Fatalf("SyscallConn: %v", err)
	}
	buf := make([]byte, handoffMaxFrame)
	oob := make([]byte, unix.CmsgSpace(16))
	var data []byte
	gotFD := -1
	deadline := time.Now().Add(3 * time.Second)
	for {
		if len(data) >= handoffFrameHeader {
			length := int(binary.BigEndian.Uint32(data[:handoffFrameHeader]))
			if len(data) >= handoffFrameHeader+length {
				body := data[handoffFrameHeader : handoffFrameHeader+length]
				grant := &localpb.DirectTransferGrant{}
				if err := proto.Unmarshal(body, grant); err != nil || !grant.GetReady() {
					t.Fatalf("bad grant frame: %v, %+v", err, grant)
				}
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for the handoff grant")
		}
		var n, oobn int
		var recvErr error
		if err := raw.Read(func(s uintptr) bool {
			n, oobn, _, _, recvErr = unix.Recvmsg(int(s), buf, oob, 0)
			if recvErr == unix.EAGAIN || recvErr == unix.EWOULDBLOCK {
				return false
			}
			return true
		}); err != nil {
			t.Fatalf("read grant: %v", err)
		}
		if recvErr != nil {
			t.Fatalf("recvmsg grant: %v", recvErr)
		}
		if n == 0 {
			t.Fatal("the handoff connection closed before the grant")
		}
		data = append(data, buf[:n]...)
		if oobn > 0 {
			msgs, err := unix.ParseSocketControlMessage(oob[:oobn])
			if err != nil {
				t.Fatalf("parse control message: %v", err)
			}
			for i := range msgs {
				fds, err := unix.ParseUnixRights(&msgs[i])
				if err != nil {
					t.Fatalf("parse rights: %v", err)
				}
				for _, f := range fds {
					if gotFD < 0 {
						gotFD = f
						unix.CloseOnExec(f)
					} else {
						_ = unix.Close(f)
					}
				}
			}
		}
	}
	if gotFD < 0 {
		t.Fatal("the grant carried no descriptor")
	}
	file := os.NewFile(uintptr(gotFD), "peers-direct-test")
	c, err := net.FileConn(file)
	_ = file.Close()
	if err != nil {
		t.Fatalf("FileConn: %v", err)
	}
	uc, ok := c.(*net.UnixConn)
	if !ok {
		_ = c.Close()
		t.Fatalf("grant fd is %T, want *net.UnixConn", c)
	}
	return uc
}

func openDirectStreams(t *testing.T, tb *testBroker, a, b *testAdapter, offerID string, senderDirect, receiverDirect bool) (localpb.Local_TransferClient, localpb.Local_TransferClient) {
	t.Helper()
	admitLocalPairSize(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, offerID, 1000)
	openSender, openReceiver := transferOpen(string(a.id), offerID, b.uniqueAddress), transferOpen(string(b.id), offerID, a.uniqueAddress)
	if senderDirect {
		openSender.GetOpen().DirectTransport = true
	}
	if receiverDirect {
		openReceiver.GetOpen().DirectTransport = true
	}
	sender := sendTransferUp(t, tb.client, openSender)
	receiver := sendTransferUp(t, tb.client, openReceiver)
	return sender, receiver
}

func helloFor(h *localpb.TransferHandoff) *localpb.DirectTransferHello {
	return &localpb.DirectTransferHello{
		Token:   append([]byte(nil), h.GetToken()...),
		OfferId: h.GetOfferId(),
		AgentId: h.GetAgentId(),
		Role:    h.GetRole(),
	}
}

func expectTransferStreamCode(t *testing.T, stream localpb.Local_TransferClient, want codes.Code) {
	t.Helper()
	ch := make(chan error, 1)
	go func() {
		_, err := stream.Recv()
		ch <- err
	}()
	select {
	case err := <-ch:
		if got := status.Code(err); got != want {
			t.Fatalf("stream ended with %v, want %v", got, want)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("stream did not end with %v", want)
	}
}

func TestDirectHandoffSuccess(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555701"
	senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
	senderHandoff := recvTransferHandoff(t, senderStream)
	receiverHandoff := recvTransferHandoff(t, receiverStream)
	if senderHandoff.GetRole() != "sender" || receiverHandoff.GetRole() != "receiver" {
		t.Fatalf("roles = %q/%q, want sender/receiver", senderHandoff.GetRole(), receiverHandoff.GetRole())
	}
	if senderHandoff.GetOfferId() != offerID || receiverHandoff.GetOfferId() != offerID {
		t.Fatalf("handoff offer ids = %q/%q", senderHandoff.GetOfferId(), receiverHandoff.GetOfferId())
	}
	if senderHandoff.GetAgentId() != string(a.id) || receiverHandoff.GetAgentId() != string(b.id) {
		t.Fatalf("handoff agent ids = %q/%q", senderHandoff.GetAgentId(), receiverHandoff.GetAgentId())
	}
	if !strings.HasSuffix(senderHandoff.GetEndpoint(), handoffSocketName) ||
		!strings.HasPrefix(senderHandoff.GetEndpoint(), filepathDir(tb.cfg.Paths().RuntimeDir)) {
		t.Fatalf("handoff endpoint = %q, want inside runtime dir", senderHandoff.GetEndpoint())
	}
	senderConn := connectHandoff(t, senderHandoff.GetEndpoint(), helloFor(senderHandoff))
	defer func() { _ = senderConn.Close() }()
	receiverConn := connectHandoff(t, receiverHandoff.GetEndpoint(), helloFor(receiverHandoff))
	defer func() { _ = receiverConn.Close() }()
	senderDirect := recvHandoffGrantTest(t, senderConn)
	defer func() { _ = senderDirect.Close() }()
	receiverDirect := recvHandoffGrantTest(t, receiverConn)
	defer func() { _ = receiverDirect.Close() }()

	if _, err := senderDirect.Write([]byte("hello")); err != nil {
		t.Fatalf("write direct: %v", err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(receiverDirect, buf); err != nil || string(buf) != "hello" {
		t.Fatalf("read direct = %q, %v; want hello", buf, err)
	}
	outKey := offerKey{side: localOfferSide, sender: string(a.id), offerID: offerID, dir: outgoing}
	inKey := offerKey{side: localOfferSide, sender: string(a.id), offerID: offerID, dir: incoming}
	tb.b.offers.mu.Lock()
	directOut := tb.b.offers.entries[outKey] != nil && tb.b.offers.entries[outKey].directTransport
	directIn := tb.b.offers.entries[inKey] != nil && tb.b.offers.entries[inKey].directTransport
	tb.b.offers.mu.Unlock()
	if !directOut || !directIn {
		t.Fatalf("directTransport flags = %v/%v, want both set", directOut, directIn)
	}
	if got := entryPath(tb.b, outKey); got != "local" {
		t.Fatalf("entry path = %q, want local", got)
	}

	ctxB := agentCallerContext(t, tb, b.id)
	if _, err := tb.b.ReportFileProgress(ctxB, &localpb.ReportFileProgressRequest{
		AgentId: string(b.id), OfferId: offerID, VerifiedOffset: 500,
	}); err != nil {
		t.Fatalf("ReportFileProgress on direct transport: %v", err)
	}
	tb.b.offers.mu.Lock()
	verified := tb.b.offers.entries[inKey].directVerified
	tb.b.offers.mu.Unlock()
	if verified != 500 {
		t.Fatalf("directVerified = %d, want 500", verified)
	}
	if _, err := tb.b.ReportFileProgress(ctxB, &localpb.ReportFileProgressRequest{
		AgentId: string(b.id), OfferId: offerID, VerifiedOffset: 1001,
	}); err == nil {
		t.Fatal("ReportFileProgress accepted an offset beyond the offer size")
	}

	endEntryCancelled(t, tb.b, outKey, tb.clock.Now())
	expectTransferStreamCode(t, senderStream, codes.Canceled)
	expectTransferStreamCode(t, receiverStream, codes.Canceled)
	if events := auditsOf(tb.cfg, config.EventFileTransferRefused); len(events) != 0 {
		t.Fatalf("refusal audits = %+v, want none", events)
	}
}

func filepathDir(runtimeDir string) string {
	if runtimeDir == "" {
		return "/"
	}
	return runtimeDir
}

func TestDirectHandoffHoldsPairUntilGrantReceipt(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555702"
	senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
	senderHandoff := recvTransferHandoff(t, senderStream)
	receiverHandoff := recvTransferHandoff(t, receiverStream)
	senderConn := connectHandoff(t, senderHandoff.GetEndpoint(), helloFor(senderHandoff))
	defer func() { _ = senderConn.Close() }()
	receiverConn := connectHandoff(t, receiverHandoff.GetEndpoint(), helloFor(receiverHandoff))
	defer func() { _ = receiverConn.Close() }()
	senderDirect := recvHandoffGrantTestRaw(t, senderConn)
	defer func() { _ = senderDirect.Close() }()
	receiverDirect := recvHandoffGrantTestRaw(t, receiverConn)
	defer func() { _ = receiverDirect.Close() }()

	if err := senderDirect.Close(); err != nil {
		t.Fatalf("close sender direct end: %v", err)
	}
	if err := receiverDirect.SetReadDeadline(time.Now().Add(150 * time.Millisecond)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	if _, err := receiverDirect.Read(make([]byte, 1)); err == nil {
		t.Fatal("receiver direct socket reported data before its peer closed")
	} else {
		var netErr net.Error
		if !errors.As(err, &netErr) || !netErr.Timeout() {
			t.Fatalf("read while handoff connections stayed open = %v, want timeout (the Broker must keep the pair open until receipt)", err)
		}
	}
	_ = senderConn.Close()
	_ = receiverConn.Close()
	if err := receiverDirect.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	_, err := receiverDirect.Read(make([]byte, 1))
	if err == nil {
		t.Fatal("receiver direct socket stayed open after both handoff connections closed")
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("receiver direct socket still open after handoff connections closed: %v", err)
	}
}

func TestDirectHandoffHoldsPairAfterOneGrantReceipt(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555703"
	senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
	senderHandoff := recvTransferHandoff(t, senderStream)
	receiverHandoff := recvTransferHandoff(t, receiverStream)
	senderConn := connectHandoff(t, senderHandoff.GetEndpoint(), helloFor(senderHandoff))
	defer func() { _ = senderConn.Close() }()
	receiverConn := connectHandoff(t, receiverHandoff.GetEndpoint(), helloFor(receiverHandoff))
	defer func() { _ = receiverConn.Close() }()
	senderDirect := recvHandoffGrantTestRaw(t, senderConn)
	defer func() { _ = senderDirect.Close() }()
	receiverDirect := recvHandoffGrantTestRaw(t, receiverConn)
	defer func() { _ = receiverDirect.Close() }()

	if err := senderDirect.Close(); err != nil {
		t.Fatalf("close sender direct end: %v", err)
	}
	_ = senderConn.Close()
	if err := receiverDirect.SetReadDeadline(time.Now().Add(150 * time.Millisecond)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	if _, err := receiverDirect.Read(make([]byte, 1)); err == nil {
		t.Fatal("receiver direct socket reported data before its peer closed")
	} else {
		var netErr net.Error
		if !errors.As(err, &netErr) || !netErr.Timeout() {
			t.Fatalf("read after one handoff connection closed = %v, want timeout (the Broker must wait for both receipts)", err)
		}
	}
	_ = receiverConn.Close()
	if err := receiverDirect.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	_, err := receiverDirect.Read(make([]byte, 1))
	if err == nil {
		t.Fatal("receiver direct socket stayed open after both handoff connections closed")
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("receiver direct socket still open after both handoff connections closed: %v", err)
	}
}

func TestDirectHandoffReceiptWaitIsBounded(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555704"
	senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
	senderHandoff := recvTransferHandoff(t, senderStream)
	receiverHandoff := recvTransferHandoff(t, receiverStream)
	senderConn := connectHandoff(t, senderHandoff.GetEndpoint(), helloFor(senderHandoff))
	defer func() { _ = senderConn.Close() }()
	receiverConn := connectHandoff(t, receiverHandoff.GetEndpoint(), helloFor(receiverHandoff))
	defer func() { _ = receiverConn.Close() }()
	senderDirect := recvHandoffGrantTestRaw(t, senderConn)
	defer func() { _ = senderDirect.Close() }()
	receiverDirect := recvHandoffGrantTestRaw(t, receiverConn)
	defer func() { _ = receiverDirect.Close() }()

	if err := senderDirect.Close(); err != nil {
		t.Fatalf("close sender direct end: %v", err)
	}
	_ = senderConn.Close()
	if err := receiverDirect.SetReadDeadline(time.Now().Add(3500 * time.Millisecond)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	started := time.Now()
	_, err := receiverDirect.Read(make([]byte, 1))
	if err == nil {
		t.Fatal("receiver direct socket reported data before its peer closed")
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("receiver direct socket was not released after the receipt wait: %v", err)
	}
	if elapsed := time.Since(started); elapsed < 1500*time.Millisecond {
		t.Fatalf("receiver direct socket was released after %s, want after the receipt wait", elapsed)
	}
}

func TestDirectHandoffFallback(t *testing.T) {
	t.Run("receiver without capability", func(t *testing.T) {
		tb := newTransferBroker(t)
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		const offerID = "11111111-2222-4333-8444-555555555702"
		senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, false)
		if got := recvOpenedWithTimeout(t, senderStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
			t.Fatalf("sender path = %v, want local", got)
		}
		if got := recvOpenedWithTimeout(t, receiverStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
			t.Fatalf("receiver path = %v, want local", got)
		}
		if err := senderStream.Send(transferRecord([]byte("content"))); err != nil {
			t.Fatalf("send record: %v", err)
		}
		if got := recvTransferRecord(t, receiverStream); string(got) != "content" {
			t.Fatalf("receiver got %q, want content", got)
		}
	})

	t.Run("handoff timeout", func(t *testing.T) {
		tb := newTransferBroker(t)
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		const offerID = "11111111-2222-4333-8444-555555555703"
		senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
		recvTransferHandoff(t, senderStream)
		recvTransferHandoff(t, receiverStream)
		waitFor(t, "the handoff deadline timer", func() bool {
			return tb.clock.pendingTimerAt(tb.clock.Now().Add(localHandoffTimeout))
		})
		tb.clock.Advance(localHandoffTimeout)
		if got := recvOpenedWithTimeout(t, senderStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
			t.Fatalf("sender path = %v, want local", got)
		}
		if got := recvOpenedWithTimeout(t, receiverStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
			t.Fatalf("receiver path = %v, want local", got)
		}
		if err := senderStream.Send(transferRecord([]byte("after"))); err != nil {
			t.Fatalf("send record: %v", err)
		}
		if got := recvTransferRecord(t, receiverStream); string(got) != "after" {
			t.Fatalf("receiver got %q, want after", got)
		}
	})

	t.Run("direct-copy entry keeps splice", func(t *testing.T) {
		tb := newTransferBroker(t)
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		const offerID = "11111111-2222-4333-8444-555555555704"
		admitDirectCopyLocalPair(t, tb, a, b, offerID, 1000)
		senderStream := sendTransferUp(t, tb.client, transferOpenDirect(string(a.id), offerID, b.uniqueAddress))
		receiverStream := sendTransferUp(t, tb.client, transferOpenDirect(string(b.id), offerID, a.uniqueAddress))
		if got := recvOpenedWithTimeout(t, senderStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
			t.Fatalf("sender path = %v, want local", got)
		}
		if got := recvOpenedWithTimeout(t, receiverStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
			t.Fatalf("receiver path = %v, want local", got)
		}
	})

	t.Run("embedded Broker splices", func(t *testing.T) {
		tb := newTransferBroker(t, func(d *Deps) { d.Embedded = true })
		if tb.b.handoff != nil {
			t.Fatal("embedded Broker created a direct handoff listener")
		}
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		const offerID = "11111111-2222-4333-8444-555555555705"
		senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
		if got := recvOpenedWithTimeout(t, senderStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
			t.Fatalf("sender path = %v, want local", got)
		}
		if got := recvOpenedWithTimeout(t, receiverStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
			t.Fatalf("receiver path = %v, want local", got)
		}
	})
}

func TestDirectHandoffWrongUIDRefused(t *testing.T) {
	realUID := uint32(os.Geteuid())
	var wrongUID atomic.Bool
	tb := newTransferBroker(t, func(d *Deps) {
		d.ReadPeerCred = func(net.Conn) (Caller, error) {
			uid := realUID
			if wrongUID.Load() {
				uid++
			}
			return Caller{UID: uid, Username: usernameFor(uid)}, nil
		}
	})
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555706"
	senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
	senderHandoff := recvTransferHandoff(t, senderStream)
	recvTransferHandoff(t, receiverStream)
	wrongUID.Store(true)
	conn := connectHandoff(t, senderHandoff.GetEndpoint(), helloFor(senderHandoff))
	defer func() { _ = conn.Close() }()
	if got := recvOpenedWithTimeout(t, senderStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
		t.Fatalf("sender fallback path = %v, want local", got)
	}
	if got := recvOpenedWithTimeout(t, receiverStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
		t.Fatalf("receiver fallback path = %v, want local", got)
	}
	events := auditsOf(tb.cfg, config.EventFileTransferRefused)
	if len(events) != 1 {
		t.Fatalf("refusal audits = %d, want 1: %+v", len(events), events)
	}
	ev := events[0]
	if ev.MergeKey != transferReasonRefused || !strings.Contains(ev.Detail, "refused") ||
		!strings.Contains(ev.Detail, offerID) || !strings.Contains(ev.Detail, "handoff") {
		t.Fatalf("refusal audit = %+v, want refused handoff detail for %s", ev, offerID)
	}
	wantName := usernameFor(uint32(os.Geteuid()) + 1)
	if ev.Actor != wantName || ev.Account != wantName || ev.Target != nil {
		t.Fatalf("refusal audit attribution = actor %q account %q target %+v, want connecting uid %q with no victim target", ev.Actor, ev.Account, ev.Target, wantName)
	}
	if err := senderStream.Send(transferRecord([]byte("fallback"))); err != nil {
		t.Fatalf("send fallback record: %v", err)
	}
	if got := recvTransferRecord(t, receiverStream); string(got) != "fallback" {
		t.Fatalf("receiver got %q, want fallback", got)
	}
}

func TestDirectHandoffWrongTokenRefused(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555707"
	senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
	senderHandoff := recvTransferHandoff(t, senderStream)
	recvTransferHandoff(t, receiverStream)
	hello := helloFor(senderHandoff)
	hello.Token = append([]byte(nil), hello.Token...)
	hello.Token[0] ^= 0xff
	conn := connectHandoff(t, senderHandoff.GetEndpoint(), hello)
	defer func() { _ = conn.Close() }()
	// Give the Broker's handoff handler time to audit and close the connection.
	deadline := time.Now().Add(2 * time.Second)
	for {
		if events := auditsOf(tb.cfg, config.EventFileTransferRefused); len(events) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no file_transfer_refused audit for the wrong handoff token")
		}
		time.Sleep(5 * time.Millisecond)
	}
	events := auditsOf(tb.cfg, config.EventFileTransferRefused)
	if events[0].MergeKey != transferReasonRefused || !strings.Contains(events[0].Detail, offerID) ||
		!strings.Contains(events[0].Detail, "handoff") {
		t.Fatalf("refusal audit = %+v", events[0])
	}
	waitFor(t, "the handoff deadline timer", func() bool {
		return tb.clock.pendingTimerAt(tb.clock.Now().Add(localHandoffTimeout))
	})
	tb.clock.Advance(localHandoffTimeout)
	if got := recvOpenedWithTimeout(t, senderStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
		t.Fatalf("sender fallback path = %v, want local", got)
	}
	if got := recvOpenedWithTimeout(t, receiverStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
		t.Fatalf("receiver fallback path = %v, want local", got)
	}
}

func TestDirectHandoffWrongRoleRefused(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555708"
	senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
	senderHandoff := recvTransferHandoff(t, senderStream)
	recvTransferHandoff(t, receiverStream)
	hello := helloFor(senderHandoff)
	hello.Role = "receiver"
	conn := connectHandoff(t, senderHandoff.GetEndpoint(), hello)
	defer func() { _ = conn.Close() }()
	if got := recvOpenedWithTimeout(t, senderStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
		t.Fatalf("sender fallback path = %v, want local", got)
	}
	if got := recvOpenedWithTimeout(t, receiverStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
		t.Fatalf("receiver fallback path = %v, want local", got)
	}
	events := auditsOf(tb.cfg, config.EventFileTransferRefused)
	if len(events) != 1 || events[0].MergeKey != transferReasonRefused {
		t.Fatalf("refusal audits = %+v, want one refused handoff", events)
	}
}

func TestDirectHandoffTokenSingleUse(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555709"
	senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
	senderHandoff := recvTransferHandoff(t, senderStream)
	receiverHandoff := recvTransferHandoff(t, receiverStream)
	senderConn := connectHandoff(t, senderHandoff.GetEndpoint(), helloFor(senderHandoff))
	defer func() { _ = senderConn.Close() }()
	receiverConn := connectHandoff(t, receiverHandoff.GetEndpoint(), helloFor(receiverHandoff))
	defer func() { _ = receiverConn.Close() }()
	senderDirect := recvHandoffGrantTest(t, senderConn)
	defer func() { _ = senderDirect.Close() }()
	receiverDirect := recvHandoffGrantTest(t, receiverConn)
	defer func() { _ = receiverDirect.Close() }()

	replay := connectHandoff(t, senderHandoff.GetEndpoint(), helloFor(senderHandoff))
	defer func() { _ = replay.Close() }()
	deadline := time.Now().Add(2 * time.Second)
	for len(auditsOf(tb.cfg, config.EventFileTransferRefused)) != 1 {
		if time.Now().After(deadline) {
			t.Fatal("a replayed handoff token was not audited")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, err := senderDirect.Write([]byte("still")); err != nil {
		t.Fatalf("write after replay: %v", err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(receiverDirect, buf); err != nil || string(buf) != "still" {
		t.Fatalf("read after replay = %q, %v", buf, err)
	}
}

func TestDirectHandoffExpiryEndsStreams(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555710"
	senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
	senderHandoff := recvTransferHandoff(t, senderStream)
	receiverHandoff := recvTransferHandoff(t, receiverStream)
	senderConn := connectHandoff(t, senderHandoff.GetEndpoint(), helloFor(senderHandoff))
	defer func() { _ = senderConn.Close() }()
	receiverConn := connectHandoff(t, receiverHandoff.GetEndpoint(), helloFor(receiverHandoff))
	defer func() { _ = receiverConn.Close() }()
	senderDirect := recvHandoffGrantTest(t, senderConn)
	defer func() { _ = senderDirect.Close() }()
	receiverDirect := recvHandoffGrantTest(t, receiverConn)
	defer func() { _ = receiverDirect.Close() }()

	outKey := offerKey{side: localOfferSide, sender: string(a.id), offerID: offerID, dir: outgoing}
	deadline, ok := tb.b.offers.deadlineOf(outKey)
	if !ok {
		t.Fatal("the entry has no deadline")
	}
	// Wait for both watchers: the handoff watcher's timer can satisfy a pending
	// check at the deadline before the control watcher arms its own.
	waitFor(t, "both direct deadline timers", func() bool { return tb.clock.createdTimersAt(deadline) >= 2 })
	tb.clock.Advance(deadline.Sub(tb.clock.Now()) + time.Second)
	expectTransferStreamCode(t, senderStream, codes.DeadlineExceeded)
	expectTransferStreamCode(t, receiverStream, codes.DeadlineExceeded)
	var logged bool
	deadlineAt := time.Now().Add(2 * time.Second)
	for !logged {
		for _, line := range tb.logLines(t) {
			if line["event"] == EvFileTransferFinished && line["offer_id"] == offerID {
				if line["path"] != "local" || line["outcome"] != "expired" || line["reason"] != "expired" {
					t.Fatalf("run log line = %v, want local expired expired", line)
				}
				logged = true
			}
		}
		if !logged {
			if time.Now().After(deadlineAt) {
				t.Fatal("no file_transfer_finished line for the expired direct transfer")
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
}

func TestDirectTransportProgressAfterUnregister(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555711"
	senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
	senderHandoff := recvTransferHandoff(t, senderStream)
	receiverHandoff := recvTransferHandoff(t, receiverStream)
	senderConn := connectHandoff(t, senderHandoff.GetEndpoint(), helloFor(senderHandoff))
	defer func() { _ = senderConn.Close() }()
	receiverConn := connectHandoff(t, receiverHandoff.GetEndpoint(), helloFor(receiverHandoff))
	defer func() { _ = receiverConn.Close() }()
	senderDirect := recvHandoffGrantTest(t, senderConn)
	defer func() { _ = senderDirect.Close() }()
	receiverDirect := recvHandoffGrantTest(t, receiverConn)
	defer func() { _ = receiverDirect.Close() }()

	ctxB := agentCallerContext(t, tb, b.id)
	snapB, ok := tb.b.lookupAgent(b.id)
	if !ok {
		t.Fatal("receiver is not registered")
	}
	tb.b.offers.endAgent(b.id, tb.clock.Now())
	if _, err := tb.b.ReportFileProgress(ctxB, &localpb.ReportFileProgressRequest{
		AgentId: string(b.id), OfferId: offerID, VerifiedOffset: 1,
	}); status.Code(err) != codes.Unavailable {
		t.Fatalf("progress after unregister = %v, want Unavailable", err)
	}
	otherAdapter := snapB.Caller
	otherAdapter.PID++
	if _, err := tb.b.ReportFileProgress(callerContextWith(otherAdapter), &localpb.ReportFileProgressRequest{
		AgentId: string(b.id), OfferId: offerID, VerifiedOffset: 1,
	}); err == nil || errorDetailOf(t, err).GetCode() != localpb.ErrorCode_ERROR_CODE_REFUSED {
		t.Fatalf("progress from another adapter = %v, want refused", err)
	}
}

func TestDirectHandoffPartialGrantFailureRetries(t *testing.T) {
	t.Run("first grant fails", func(t *testing.T) {
		tb := newTransferBroker(t)
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		const offerID = "11111111-2222-4333-8444-555555555720"
		senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
		senderHandoff := recvTransferHandoff(t, senderStream)
		receiverHandoff := recvTransferHandoff(t, receiverStream)
		tb.b.handoff.setSendGrant(func(*net.UnixConn, int) error {
			return errors.New("injected first grant failure")
		})
		senderConn := connectHandoff(t, senderHandoff.GetEndpoint(), helloFor(senderHandoff))
		defer func() { _ = senderConn.Close() }()
		receiverConn := connectHandoff(t, receiverHandoff.GetEndpoint(), helloFor(receiverHandoff))
		defer func() { _ = receiverConn.Close() }()
		expectTransferStreamEnd(t, senderStream, codes.Unavailable, localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST)
		expectTransferStreamEnd(t, receiverStream, codes.Unavailable, localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST)
	})
	t.Run("second grant fails after first grant", func(t *testing.T) {
		tb := newTransferBroker(t)
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		const offerID = "11111111-2222-4333-8444-555555555721"
		senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
		senderHandoff := recvTransferHandoff(t, senderStream)
		receiverHandoff := recvTransferHandoff(t, receiverStream)
		original := sendHandoffGrant
		var calls atomic.Int32
		secondStarted := make(chan struct{})
		releaseSecond := make(chan struct{})
		tb.b.handoff.setSendGrant(func(conn *net.UnixConn, fd int) error {
			if calls.Add(1) == 1 {
				return original(conn, fd)
			}
			close(secondStarted)
			<-releaseSecond
			return errors.New("injected second grant failure")
		})
		senderConn := connectHandoff(t, senderHandoff.GetEndpoint(), helloFor(senderHandoff))
		defer func() { _ = senderConn.Close() }()
		receiverConn := connectHandoff(t, receiverHandoff.GetEndpoint(), helloFor(receiverHandoff))
		defer func() { _ = receiverConn.Close() }()
		select {
		case <-secondStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("the second grant did not start")
		}
		senderDirect := recvHandoffGrantTest(t, senderConn)
		defer func() { _ = senderDirect.Close() }()
		close(releaseSecond)
		expectTransferStreamEnd(t, senderStream, codes.Unavailable, localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST)
		expectTransferStreamEnd(t, receiverStream, codes.Unavailable, localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST)
		_ = senderDirect.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := senderDirect.Read(make([]byte, 1)); err == nil {
			t.Fatal("the first adapter's direct socket stayed open after the partial grant")
		}
	})
}

func expectTransferStreamEnd(t *testing.T, stream localpb.Local_TransferClient, wantCode codes.Code, wantDetail localpb.ErrorCode) {
	t.Helper()
	ch := make(chan error, 1)
	go func() {
		_, err := stream.Recv()
		ch <- err
	}()
	select {
	case err := <-ch:
		if got := status.Code(err); got != wantCode {
			t.Fatalf("stream ended with %v, want %v (err %v)", got, wantCode, err)
		}
		if detail := errorDetailOf(t, err); detail.GetCode() != wantDetail {
			t.Fatalf("stream error detail = %v, want %v", detail.GetCode(), wantDetail)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("stream did not end with %v", wantCode)
	}
}

func TestDirectHandoffWrongAgentRefused(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555722"
	senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
	senderHandoff := recvTransferHandoff(t, senderStream)
	recvTransferHandoff(t, receiverStream)
	hello := helloFor(senderHandoff)
	hello.AgentId = string(b.id)
	conn := connectHandoff(t, senderHandoff.GetEndpoint(), hello)
	defer func() { _ = conn.Close() }()
	if got := recvOpenedWithTimeout(t, senderStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
		t.Fatalf("sender fallback path = %v, want local", got)
	}
	if got := recvOpenedWithTimeout(t, receiverStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
		t.Fatalf("receiver fallback path = %v, want local", got)
	}
	events := auditsOf(tb.cfg, config.EventFileTransferRefused)
	if len(events) != 1 || events[0].MergeKey != transferReasonRefused ||
		!strings.Contains(events[0].Detail, offerID) || !strings.Contains(events[0].Detail, "handoff") {
		t.Fatalf("refusal audits = %+v, want one refused handoff for %s", events, offerID)
	}
}

func TestDirectHandoffNoConnectFallback(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555723"
	senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
	recvTransferHandoff(t, senderStream)
	recvTransferHandoff(t, receiverStream)
	waitFor(t, "the handoff deadline timer", func() bool {
		return tb.clock.pendingTimerAt(tb.clock.Now().Add(localHandoffTimeout))
	})
	tb.clock.Advance(localHandoffTimeout)
	if got := recvOpenedWithTimeout(t, senderStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
		t.Fatalf("sender path = %v, want local", got)
	}
	if got := recvOpenedWithTimeout(t, receiverStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
		t.Fatalf("receiver path = %v, want local", got)
	}
	if err := senderStream.Send(transferRecord([]byte("fallback"))); err != nil {
		t.Fatalf("send fallback record: %v", err)
	}
	if got := recvTransferRecord(t, receiverStream); string(got) != "fallback" {
		t.Fatalf("receiver got %q, want fallback", got)
	}
}

func TestDirectHandoffExpiryDuringDelayedAuth(t *testing.T) {
	tb := newTransferBroker(t)
	tb.cfg.setValue("files.resume_window", config.Value{Kind: config.KindDuration, Duration: 2 * time.Second})
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555724"
	senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
	senderHandoff := recvTransferHandoff(t, senderStream)
	recvTransferHandoff(t, receiverStream)
	// Authenticate only the sender; the receiver is deliberately delayed past
	// the accepted offer's progress deadline.
	senderConn := connectHandoff(t, senderHandoff.GetEndpoint(), helloFor(senderHandoff))
	defer func() { _ = senderConn.Close() }()
	outKey := offerKey{side: localOfferSide, sender: string(a.id), offerID: offerID, dir: outgoing}
	deadline, ok := tb.b.offers.deadlineOf(outKey)
	if !ok {
		t.Fatal("the entry has no deadline")
	}
	waitFor(t, "the short offer deadline timer", func() bool { return tb.clock.pendingTimerAt(deadline) })
	tb.clock.Advance(deadline.Sub(tb.clock.Now()) + time.Second)
	expectTransferStreamCode(t, senderStream, codes.DeadlineExceeded)
	expectTransferStreamCode(t, receiverStream, codes.DeadlineExceeded)
	if err := senderConn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("set handoff read deadline: %v", err)
	}
	if _, err := senderConn.Read(make([]byte, 1)); err == nil {
		t.Fatal("the handoff connection stayed open after the offer expired")
	}
	tb.b.offers.mu.Lock()
	_, still := tb.b.offers.entries[outKey]
	tb.b.offers.mu.Unlock()
	if still {
		t.Fatal("the expired direct-transport offer entry still exists")
	}
}

func TestDirectHandoffConnectionLimits(t *testing.T) {
	t.Run("per uid limit", func(t *testing.T) {
		tb := newTransferBroker(t)
		tb.b.handoff.setMaxPerUID(1)
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		const offerID = "11111111-2222-4333-8444-555555555725"
		senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
		senderHandoff := recvTransferHandoff(t, senderStream)
		recvTransferHandoff(t, receiverStream)
		first, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: senderHandoff.GetEndpoint(), Net: "unix"})
		if err != nil {
			t.Fatalf("dial first handoff connection: %v", err)
		}
		defer func() { _ = first.Close() }()
		waitFor(t, "the first handoff connection admitted", func() bool {
			tb.b.handoff.mu.Lock()
			defer tb.b.handoff.mu.Unlock()
			return len(tb.b.handoff.conns) == 1
		})
		second, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: senderHandoff.GetEndpoint(), Net: "unix"})
		if err != nil {
			t.Fatalf("dial second handoff connection: %v", err)
		}
		defer func() { _ = second.Close() }()
		expectPromptClose(t, second)
		if conns, byUID := handoffTrackedCounts(tb); conns != 1 || byUID != 1 {
			t.Fatalf("tracked handoff connections = %d (by uid %d), want 1/1", conns, byUID)
		}
		if events := auditsOf(tb.cfg, config.EventFileTransferRefused); len(events) != 0 {
			t.Fatalf("over-limit connection wrote audits: %+v", events)
		}
	})

	t.Run("global limit", func(t *testing.T) {
		tb := newTransferBroker(t)
		tb.b.handoff.setMaxConns(1)
		a := registerAgentAs(t, tb, nil, "alice")
		b := registerAgentAs(t, tb, nil, "bob")
		const offerID = "11111111-2222-4333-8444-555555555726"
		senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
		senderHandoff := recvTransferHandoff(t, senderStream)
		recvTransferHandoff(t, receiverStream)
		first, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: senderHandoff.GetEndpoint(), Net: "unix"})
		if err != nil {
			t.Fatalf("dial first handoff connection: %v", err)
		}
		defer func() { _ = first.Close() }()
		waitFor(t, "the first handoff connection admitted", func() bool {
			tb.b.handoff.mu.Lock()
			defer tb.b.handoff.mu.Unlock()
			return len(tb.b.handoff.conns) == 1
		})
		second, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: senderHandoff.GetEndpoint(), Net: "unix"})
		if err != nil {
			t.Fatalf("dial second handoff connection: %v", err)
		}
		defer func() { _ = second.Close() }()
		expectPromptClose(t, second)
		if conns, byUID := handoffTrackedCounts(tb); conns != 1 || byUID != 1 {
			t.Fatalf("tracked handoff connections = %d (by uid %d), want 1/1", conns, byUID)
		}
	})
}

func TestDirectHandoffHelloDeadline(t *testing.T) {
	tb := newTransferBroker(t)
	tb.b.handoff.setHelloTimeout(50 * time.Millisecond)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555727"
	senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
	senderHandoff := recvTransferHandoff(t, senderStream)
	recvTransferHandoff(t, receiverStream)
	conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: senderHandoff.GetEndpoint(), Net: "unix"})
	if err != nil {
		t.Fatalf("dial handoff connection: %v", err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Fatal("a silent handoff connection stayed open past the hello deadline")
	}
	waitFor(t, "the hello timeout refusal audit", func() bool {
		return len(auditsOf(tb.cfg, config.EventFileTransferRefused)) == 1
	})
}

func TestDirectHandoffRefusalAuditRateLimited(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555728"
	senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
	senderHandoff := recvTransferHandoff(t, senderStream)
	recvTransferHandoff(t, receiverStream)
	badHello := func() {
		hello := helloFor(senderHandoff)
		hello.Token = append([]byte(nil), hello.Token...)
		hello.Token[0] ^= 0x5a
		conn := connectHandoff(t, senderHandoff.GetEndpoint(), hello)
		defer func() { _ = conn.Close() }()
		_ = conn.SetReadDeadline(time.Now().Add(time.Second))
		_, _ = conn.Read(make([]byte, 1))
	}
	for i := 0; i < 4; i++ {
		badHello()
	}
	waitFor(t, "the first refusal audit", func() bool { return len(auditsOf(tb.cfg, config.EventFileTransferRefused)) == 1 })
	if got := len(auditsOf(tb.cfg, config.EventFileTransferRefused)); got != 1 {
		t.Fatalf("audits after 4 bad tokens = %d, want 1", got)
	}
	tb.clock.Advance(2 * handoffRefusalAuditInterval)
	badHello()
	waitFor(t, "the second refusal audit after the interval", func() bool {
		return len(auditsOf(tb.cfg, config.EventFileTransferRefused)) == 2
	})
}

func TestDirectHandoffMalformedHelloAudited(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write func(*net.UnixConn)
	}{
		{"oversize", func(conn *net.UnixConn) {
			_, _ = conn.Write([]byte{0, 0, 0x10, 0x01})
		}},
		{"malformed protobuf", func(conn *net.UnixConn) {
			body := []byte{0xff, 0xff, 0xff}
			frame := []byte{0, 0, 0, byte(len(body))}
			_, _ = conn.Write(append(frame, body...))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tb := newTransferBroker(t)
			a := registerAgentAs(t, tb, nil, "alice")
			b := registerAgentAs(t, tb, nil, "bob")
			offerID := "11111111-2222-4333-8444-555555555729"
			if tc.name == "malformed protobuf" {
				offerID = "11111111-2222-4333-8444-555555555730"
			}
			senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
			senderHandoff := recvTransferHandoff(t, senderStream)
			recvTransferHandoff(t, receiverStream)
			conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: senderHandoff.GetEndpoint(), Net: "unix"})
			if err != nil {
				t.Fatalf("dial handoff connection: %v", err)
			}
			tc.write(conn)
			defer func() { _ = conn.Close() }()
			_ = conn.SetReadDeadline(time.Now().Add(time.Second))
			_, _ = conn.Read(make([]byte, 1))
			waitFor(t, "the malformed hello audit", func() bool {
				events := auditsOf(tb.cfg, config.EventFileTransferRefused)
				return len(events) == 1 && strings.Contains(events[0].Detail, "handoff")
			})
		})
	}
}

func TestDirectHandoffPeercredFailureAudited(t *testing.T) {
	var failCred atomic.Bool
	tb := newTransferBroker(t, func(d *Deps) {
		d.ReadPeerCred = func(conn net.Conn) (Caller, error) {
			if failCred.Load() {
				return Caller{}, errors.New("injected peercred failure")
			}
			return ReadPeerCred(conn)
		}
	})
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555731"
	senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
	senderHandoff := recvTransferHandoff(t, senderStream)
	recvTransferHandoff(t, receiverStream)
	failCred.Store(true)
	conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: senderHandoff.GetEndpoint(), Net: "unix"})
	if err != nil {
		t.Fatalf("dial handoff connection: %v", err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	_, _ = conn.Read(make([]byte, 1))
	waitFor(t, "the peercred failure audit", func() bool {
		events := auditsOf(tb.cfg, config.EventFileTransferRefused)
		return len(events) == 1 && strings.Contains(events[0].Detail, "handoff")
	})
}

func TestDirectHandoffLateHelloAfterTimeoutIgnored(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555732"
	senderStream, receiverStream := openDirectStreams(t, tb, a, b, offerID, true, true)
	senderHandoff := recvTransferHandoff(t, senderStream)
	recvTransferHandoff(t, receiverStream)
	waitFor(t, "the handoff deadline timer", func() bool {
		return tb.clock.pendingTimerAt(tb.clock.Now().Add(localHandoffTimeout))
	})
	tb.clock.Advance(localHandoffTimeout)
	if got := recvOpenedWithTimeout(t, senderStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
		t.Fatalf("sender fallback path = %v, want local", got)
	}
	if got := recvOpenedWithTimeout(t, receiverStream); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
		t.Fatalf("receiver fallback path = %v, want local", got)
	}
	late := connectHandoff(t, senderHandoff.GetEndpoint(), helloFor(senderHandoff))
	defer func() { _ = late.Close() }()
	_ = late.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := late.Read(make([]byte, 1)); err == nil {
		t.Fatal("the late handoff connection stayed open")
	}
	waitForClose := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(waitForClose) && len(auditsOf(tb.cfg, config.EventFileTransferRefused)) == 0 {
		time.Sleep(2 * time.Millisecond)
	}
	if events := auditsOf(tb.cfg, config.EventFileTransferRefused); len(events) != 0 {
		t.Fatalf("a late legal hello after timeout wrote audits: %+v", events)
	}
}

func TestHandoffServeRetriesTransientAcceptErrors(t *testing.T) {
	var attempts atomic.Int32
	h := &handoffServer{
		accept: func() (*net.UnixConn, error) {
			if attempts.Add(1) <= 2 {
				return nil, errors.New("temporary accept error")
			}
			return nil, net.ErrClosed
		},
		backoffMin: time.Millisecond,
		backoffMax: 2 * time.Millisecond,
		stop:       make(chan struct{}),
	}
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		h.serve()
	}()
	done := make(chan struct{})
	go func() { h.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handoff serve did not stop after net.ErrClosed")
	}
	if got := attempts.Load(); got != 3 {
		t.Fatalf("accept attempts = %d, want 3", got)
	}
}

func TestHandoffServeDisablesAfterRepeatedAcceptErrors(t *testing.T) {
	var attempts atomic.Int32
	h := &handoffServer{
		accept: func() (*net.UnixConn, error) {
			attempts.Add(1)
			return nil, errors.New("persistent accept error")
		},
		backoffMin: time.Millisecond,
		backoffMax: 2 * time.Millisecond,
		stop:       make(chan struct{}),
	}
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		h.serve()
	}()
	waitFor(t, "the listener disabled after repeated accept errors", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.disabled
	})
	if got := attempts.Load(); got != handoffAcceptFailureLimit {
		t.Fatalf("accept attempts = %d, want %d", got, handoffAcceptFailureLimit)
	}
}

func TestHandoffDisableClosesListener(t *testing.T) {
	tb := newTransferBroker(t)
	path := filepath.Join(tb.cfg.Paths().RuntimeDir, handoffSocketName)
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("handoff listener path %s: %v", path, err)
	}
	tb.b.handoff.disable()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("disabled handoff listener path %s still exists: %v", path, err)
	}
	type result struct {
		conn *net.UnixConn
		err  error
	}
	done := make(chan result, 1)
	go func() {
		conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: path, Net: "unix"})
		done <- result{conn, err}
	}()
	select {
	case r := <-done:
		if r.err == nil {
			_ = r.conn.Close()
			t.Fatal("dialing the disabled handoff listener succeeded")
		}
	case <-time.After(time.Second):
		t.Fatal("dialing the disabled handoff listener blocked")
	}
}

func TestDirectTransportFlagClearedForFallback(t *testing.T) {
	tb := newTransferBroker(t)
	tb.cfg.setValue("files.resume_window", config.Value{Kind: config.KindDuration, Duration: 2 * time.Second})
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	const offerID = "11111111-2222-4333-8444-555555555733"
	admitLocalPairSize(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, offerID, 1000)
	ctxSender, cancelSender := context.WithCancel(context.Background())
	defer cancelSender()
	ctxReceiver, cancelReceiver := context.WithCancel(context.Background())
	defer cancelReceiver()
	senderStream, err := tb.client.Transfer(ctxSender)
	if err != nil {
		t.Fatalf("sender Transfer: %v", err)
	}
	if err := senderStream.Send(transferOpenDirect(string(a.id), offerID, b.uniqueAddress)); err != nil {
		t.Fatalf("send sender open: %v", err)
	}
	receiverStream, err := tb.client.Transfer(ctxReceiver)
	if err != nil {
		t.Fatalf("receiver Transfer: %v", err)
	}
	if err := receiverStream.Send(transferOpenDirect(string(b.id), offerID, a.uniqueAddress)); err != nil {
		t.Fatalf("send receiver open: %v", err)
	}
	senderHandoff := recvTransferHandoff(t, senderStream)
	receiverHandoff := recvTransferHandoff(t, receiverStream)
	senderConn := connectHandoff(t, senderHandoff.GetEndpoint(), helloFor(senderHandoff))
	defer func() { _ = senderConn.Close() }()
	receiverConn := connectHandoff(t, receiverHandoff.GetEndpoint(), helloFor(receiverHandoff))
	defer func() { _ = receiverConn.Close() }()
	senderDirect := recvHandoffGrantTest(t, senderConn)
	defer func() { _ = senderDirect.Close() }()
	receiverDirect := recvHandoffGrantTest(t, receiverConn)
	defer func() { _ = receiverDirect.Close() }()
	outKey := offerKey{side: localOfferSide, sender: string(a.id), offerID: offerID, dir: outgoing}
	waitFor(t, "the direct transport mark", func() bool {
		tb.b.offers.mu.Lock()
		defer tb.b.offers.mu.Unlock()
		entry, ok := tb.b.offers.entries[outKey]
		return ok && entry.directTransport
	})
	ctxB := agentCallerContext(t, tb, b.id)
	if _, err := tb.b.ReportFileProgress(ctxB, &localpb.ReportFileProgressRequest{
		AgentId: string(b.id), OfferId: offerID, VerifiedOffset: 1000,
	}); err != nil {
		t.Fatalf("ReportFileProgress while direct transport is active: %v", err)
	}
	directDeadline, ok := tb.b.offers.deadlineOf(outKey)
	if !ok {
		t.Fatal("the direct entry has no deadline")
	}
	cancelSender()
	waitFor(t, "the direct transport mark cleared after the control stream ended", func() bool {
		tb.b.offers.mu.Lock()
		defer tb.b.offers.mu.Unlock()
		entry, ok := tb.b.offers.entries[outKey]
		return ok && !entry.directTransport
	})
	if _, err := tb.b.ReportFileProgress(ctxB, &localpb.ReportFileProgressRequest{
		AgentId: string(b.id), OfferId: offerID, VerifiedOffset: 1000,
	}); err == nil || errorDetailOf(t, err).GetCode() != localpb.ErrorCode_ERROR_CODE_REFUSED {
		t.Fatalf("ReportFileProgress after direct control ended = %v, want refused", err)
	}
	fallbackDeadline, ok := tb.b.offers.deadlineOf(outKey)
	if !ok {
		t.Fatal("the cleared entry has no deadline")
	}
	if !fallbackDeadline.Before(directDeadline) {
		t.Fatalf("fallback deadline = %v, want before the direct-transfer deadline %v", fallbackDeadline, directDeadline)
	}
}

func TestDirectHandoffFallbackCancelRace(t *testing.T) {
	tb := newTransferBroker(t)
	a := registerAgentAs(t, tb, nil, "alice")
	b := registerAgentAs(t, tb, nil, "bob")
	for i := 0; i < 8; i++ {
		offerID := fmt.Sprintf("11111111-2222-4333-8444-%012d", 900+i)
		admitLocalPairSize(t, tb.b, a.id, b.id, a.uniqueAddress, b.uniqueAddress, offerID, 1000)
		ctxReceiver, cancelReceiver := context.WithCancel(context.Background())
		receiver, err := tb.client.Transfer(ctxReceiver)
		if err != nil {
			cancelReceiver()
			t.Fatalf("iteration %d receiver Transfer: %v", i, err)
		}
		if err := receiver.Send(transferOpen(string(b.id), offerID, a.uniqueAddress)); err != nil {
			cancelReceiver()
			t.Fatalf("iteration %d send receiver open: %v", i, err)
		}
		key := localJoinKey{offerID: offerID, dir: incoming}
		waitFor(t, "the receiver stream published", func() bool {
			tb.b.offers.transfers.mu.Lock()
			defer tb.b.offers.transfers.mu.Unlock()
			_, ok := tb.b.offers.transfers.locals[key]
			return ok
		})
		ctxSender, cancelSender := context.WithCancel(context.Background())
		sender, err := tb.client.Transfer(ctxSender)
		if err != nil {
			cancelSender()
			cancelReceiver()
			t.Fatalf("iteration %d sender Transfer: %v", i, err)
		}
		if err := sender.Send(transferOpenDirect(string(a.id), offerID, b.uniqueAddress)); err != nil {
			cancelSender()
			cancelReceiver()
			t.Fatalf("iteration %d send sender open: %v", i, err)
		}
		senderEnd := startStreamEnd(sender)
		receiverEnd := startStreamEnd(receiver)
		go cancelSender()
		timer := time.AfterFunc(100*time.Millisecond, cancelReceiver)
		select {
		case <-senderEnd:
		case <-time.After(2 * time.Second):
			timer.Stop()
			cancelReceiver()
			t.Fatalf("iteration %d sender stream did not end", i)
		}
		select {
		case <-receiverEnd:
		case <-time.After(2 * time.Second):
			timer.Stop()
			t.Fatalf("iteration %d receiver stream did not end", i)
		}
		timer.Stop()
		cancelSender()
		cancelReceiver()
	}
}

func expectPromptClose(t *testing.T, conn *net.UnixConn) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	started := time.Now()
	_, err := conn.Read(make([]byte, 1))
	if err == nil {
		t.Fatal("the over-limit handoff connection stayed open")
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("the over-limit handoff connection timed out instead of closing promptly: %v", err)
	}
	if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
		t.Fatalf("the over-limit handoff connection took %s to close, want promptly", elapsed)
	}
}

func handoffTrackedCounts(tb *testBroker) (int, int) {
	tb.b.handoff.mu.Lock()
	defer tb.b.handoff.mu.Unlock()
	byUID := 0
	for _, n := range tb.b.handoff.byUID {
		byUID += n
	}
	return len(tb.b.handoff.conns), byUID
}

func startStreamEnd(stream localpb.Local_TransferClient) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			_, err := stream.Recv()
			if err != nil {
				return
			}
		}
	}()
	return done
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}
