package broker

import (
	"encoding/binary"
	"io"
	"net"
	"os"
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
		time.Sleep(50 * time.Millisecond)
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
	if ev.Actor == "" {
		t.Fatalf("refusal audit holds no actor: %+v", ev)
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
	time.Sleep(50 * time.Millisecond)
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
	waitFor(t, "the direct deadline timer", func() bool { return tb.clock.pendingTimerAt(deadline) })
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
