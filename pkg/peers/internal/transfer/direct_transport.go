package transfer

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

const (
	directTransportHeader = 4
	// directTransportMaxFrame bounds one handoff socket frame.
	directTransportMaxFrame = 4096
	directTransportTimeout  = 10 * time.Second
)

// handoffAnswerTimeout bounds waiting for TransferOpened or a stream error
// after a handoff attempt failed before a grant was received. It exceeds the
// Broker's 10-second handoff wait so its fallback answer arrives first.
var handoffAnswerTimeout = directTransportTimeout + 2*time.Second

var (
	errDirectHandoff = errors.New("transfer: the direct handoff failed")
	errDirectDown    = errors.New("transfer: the Broker sent a message on a direct transfer control stream")
	errDirectFrame   = errors.New("transfer: a direct transfer frame is out of bounds")
)

// directRecordHeader is a 4-byte big-endian record length prefix.
func directRecordFrame(record []byte) ([]byte, error) {
	if len(record) == 0 || len(record) > MaxDataRecord {
		return nil, errRecordTooLarge
	}
	frame := make([]byte, directTransportHeader+len(record))
	binary.BigEndian.PutUint32(frame[:directTransportHeader], uint32(len(record)))
	copy(frame[directTransportHeader:], record)
	return frame, nil
}

// writeDirectFrame writes one length-prefixed TransferRecord to conn.
func writeDirectFrame(conn net.Conn, record []byte) error {
	frame, err := directRecordFrame(record)
	if err != nil {
		return err
	}
	for len(frame) > 0 {
		n, err := conn.Write(frame)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		frame = frame[n:]
	}
	return nil
}

// readDirectFrame reads one length-prefixed TransferRecord from conn.
func readDirectFrame(conn net.Conn) ([]byte, error) {
	var header [directTransportHeader]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(header[:])
	if length == 0 || length > MaxDataRecord {
		return nil, errRecordTooLarge
	}
	body := make([]byte, int(length))
	if _, err := io.ReadFull(conn, body); err != nil {
		return nil, err
	}
	return body, nil
}

// marshalHandoffHello serializes one DirectTransferHello with its length prefix.
func marshalHandoffHello(hello *localpb.DirectTransferHello) ([]byte, error) {
	body, err := proto.Marshal(hello)
	if err != nil {
		return nil, err
	}
	if len(body) == 0 || len(body) > directTransportMaxFrame {
		return nil, errDirectFrame
	}
	frame := make([]byte, directTransportHeader+len(body))
	binary.BigEndian.PutUint32(frame[:directTransportHeader], uint32(len(body)))
	copy(frame[directTransportHeader:], body)
	return frame, nil
}

// handoffPeerUIDAllowed reports whether conn's peer is this process's own uid
// or uid 0 (a system Broker socket); a handoff hello is never written before
// this check passes.
func handoffPeerUIDAllowed(conn *net.UnixConn) bool {
	uid, err := directPeerUID(conn)
	return err == nil && (uid == 0 || uid == uint32(os.Geteuid()))
}

// clientDirectHandoff connects to the Broker's handoff listener, validates the
// endpoint and hello fields and the peer uid, presents the side's hello and
// returns the received socketpair end. granted reports that a descriptor was
// received before any later local failure.
func (e *Engine) clientDirectHandoff(ctx context.Context, h *localpb.TransferHandoff, agentID, offerID, role string) (*net.UnixConn, bool, error) {
	if testDirectTransportNoConnect() {
		return nil, false, errDirectHandoff
	}
	endpoint := h.GetEndpoint()
	if endpoint == "" || len(h.GetToken()) != 32 || h.GetOfferId() != offerID || h.GetAgentId() != agentID || h.GetRole() != role {
		return nil, false, errDirectHandoff
	}
	conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: endpoint, Net: "unix"})
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = conn.Close() }()
	if !handoffPeerUIDAllowed(conn) {
		return nil, false, errDirectHandoff
	}
	deadline := time.Now().Add(directTransportTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = conn.SetDeadline(deadline)
	hello := &localpb.DirectTransferHello{
		Token:   append([]byte(nil), h.GetToken()...),
		OfferId: h.GetOfferId(),
		AgentId: h.GetAgentId(),
		Role:    h.GetRole(),
	}
	testDirectTransportHello(hello)
	frame, err := marshalHandoffHello(hello)
	if err != nil {
		return nil, false, err
	}
	for len(frame) > 0 {
		n, err := conn.Write(frame)
		if err != nil {
			return nil, false, err
		}
		if n <= 0 {
			return nil, false, io.ErrShortWrite
		}
		frame = frame[n:]
	}
	direct, granted, err := recvHandoffGrant(conn)
	if err != nil {
		return nil, granted, err
	}
	_ = conn.SetDeadline(time.Time{})
	return direct, true, nil
}

// recvHandoffGrant accumulates the Broker's framed DirectTransferGrant and its
// SCM_RIGHTS socketpair descriptor across any number of stream fragments,
// returning the socket as a Unix connection. granted reports whether a
// descriptor was received before any later local failure.
func recvHandoffGrant(conn *net.UnixConn) (*net.UnixConn, bool, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return nil, false, err
	}
	buf := make([]byte, directTransportMaxFrame)
	oob := make([]byte, unix.CmsgSpace(16))
	var frame []byte
	gotFD := -1
	closeFD := func() {
		if gotFD >= 0 {
			_ = unix.Close(gotFD)
			gotFD = -1
		}
	}
	frameComplete := func() (int, bool, error) {
		if len(frame) < directTransportHeader {
			return 0, false, nil
		}
		length := binary.BigEndian.Uint32(frame[:directTransportHeader])
		if length == 0 || length > directTransportMaxFrame {
			return 0, false, errDirectFrame
		}
		total := directTransportHeader + int(length)
		if len(frame) > directTransportHeader+directTransportMaxFrame {
			return 0, false, errDirectFrame
		}
		if len(frame) >= total {
			return total, true, nil
		}
		return 0, false, nil
	}
	var total int
	for {
		complete := false
		total, complete, err = frameComplete()
		if err != nil {
			closeFD()
			return nil, gotFD >= 0, err
		}
		if complete {
			break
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
			closeFD()
			return nil, gotFD >= 0, err
		}
		if recvErr != nil {
			closeFD()
			return nil, gotFD >= 0, recvErr
		}
		if oobn > 0 {
			msgs, merr := unix.ParseSocketControlMessage(oob[:oobn])
			if merr != nil {
				closeFD()
				return nil, gotFD >= 0, merr
			}
			for i := range msgs {
				fds, ferr := unix.ParseUnixRights(&msgs[i])
				if ferr != nil {
					closeFD()
					return nil, gotFD >= 0, ferr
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
		if n == 0 {
			closeFD()
			return nil, false, io.EOF
		}
		frame = append(frame, buf[:n]...)
		if len(frame) > directTransportHeader+directTransportMaxFrame {
			closeFD()
			return nil, gotFD >= 0, errDirectFrame
		}
	}
	if gotFD < 0 {
		return nil, false, errDirectHandoff
	}
	granted := true
	if _, _, err := frameComplete(); err != nil {
		closeFD()
		return nil, granted, err
	}
	if total > len(frame) {
		closeFD()
		return nil, granted, errDirectFrame
	}
	body := frame[directTransportHeader:total]
	grant := &localpb.DirectTransferGrant{}
	if err := proto.Unmarshal(body, grant); err != nil || !grant.GetReady() {
		closeFD()
		return nil, granted, errDirectHandoff
	}
	f := os.NewFile(uintptr(gotFD), "peers-direct-transport")
	gotFD = -1
	c, err := net.FileConn(f)
	_ = f.Close()
	if err != nil {
		return nil, granted, err
	}
	uc, ok := c.(*net.UnixConn)
	if !ok {
		_ = c.Close()
		return nil, granted, errDirectHandoff
	}
	return uc, granted, nil
}

// recvHandoffAnswer waits a bounded time for the Broker's answer on a stream
// whose handoff attempt failed before any grant arrived: TransferOpened for a
// fallback splice or a stream error for a retry.
func recvHandoffAnswer(ctx context.Context, stream localpb.Local_TransferClient) (*localpb.TransferDown, error) {
	type result struct {
		down *localpb.TransferDown
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		down, err := stream.Recv()
		ch <- result{down, err}
	}()
	timer := time.NewTimer(handoffAnswerTimeout)
	defer timer.Stop()
	select {
	case r := <-ch:
		return r.down, r.err
	case <-timer.C:
		return nil, status.Error(codes.Unavailable, "the handoff fallback answer timed out")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// openChannelConn opens one Transfer stream, sends its TransferOpen with the
// direct-transport capability and returns the connection ready for records. It
// consumes the Broker's first TransferDown: Opened means the sealed stream
// path, Handoff means a direct socketpair (with fallback to an Opened message
// when the handoff fails before a grant, or a retryable error after a grant).
func (e *Engine) openChannelConn(ctx context.Context, cancel context.CancelFunc, local localpb.LocalClient, agentID, offerID, peer, role string) (*channelConn, error) {
	stream, err := local.Transfer(ctx)
	if err != nil {
		return nil, err
	}
	open := &localpb.TransferOpen{
		AgentId:         agentID,
		OfferId:         offerID,
		PeerAddress:     peer,
		DirectTransport: testDirectTransportCapability(),
	}
	if err := stream.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Open{Open: open}}); err != nil {
		return nil, err
	}
	down, err := stream.Recv()
	if err != nil {
		return nil, err
	}
	if opened := down.GetOpened(); opened != nil {
		return newChannelConn(stream, cancel, e.clock.now()), nil
	}
	handoff := down.GetHandoff()
	if handoff == nil {
		return nil, errNotOpened
	}
	direct, granted, handoffErr := e.clientDirectHandoff(ctx, handoff, agentID, offerID, role)
	if handoffErr == nil {
		conn := newChannelConn(stream, cancel, e.clock.now())
		conn.direct = direct
		conn.startDirectControl()
		return conn, nil
	}
	if granted {
		// The Broker already wrote a grant and will not send TransferOpened on
		// this stream; fail now so the engine opens fresh streams and retries.
		return nil, status.Error(codes.Unavailable, "the direct handoff failed after the grant: "+handoffErr.Error())
	}
	// The handoff failed before a grant; the Broker either sends TransferOpened
	// for the splice or ends the stream connection_lost for a retry.
	next, err := recvHandoffAnswer(ctx, stream)
	if err != nil {
		return nil, err
	}
	if next.GetOpened() == nil {
		return nil, errNotOpened
	}
	return newChannelConn(stream, cancel, e.clock.now()), nil
}

// startDirectControl watches the Transfer stream as the direct transfer's
// control channel.
func (c *channelConn) startDirectControl() {
	c.controlStop = make(chan struct{})
	go func() {
		_, err := c.stream.Recv()
		if err != nil {
			select {
			case <-c.controlStop:
				return
			default:
			}
			c.setControlErr(err)
			// Cancellation and expiry must end the direct socket at once;
			// a connection_lost/Unavailable ending can race a normal
			// completion that still has Done buffered on the socket, so the
			// socket is left to its own error there.
			if classifyStreamEnd(err) != streamDropped {
				c.closeDirectSocket()
			}
			return
		}
		select {
		case <-c.controlStop:
			return
		default:
		}
		// The Broker sends no downstream messages on a direct transfer's
		// control stream.
		c.setControlErr(errDirectDown)
		c.closeDirectSocket()
	}()
}

func (c *channelConn) setControlErr(err error) {
	c.controlMu.Lock()
	if !c.controlSet {
		c.controlErr = err
		c.controlSet = true
		if c.controlNotify != nil {
			close(c.controlNotify)
		}
	}
	c.controlMu.Unlock()
}

func (c *channelConn) controlError() error {
	c.controlMu.Lock()
	defer c.controlMu.Unlock()
	if !c.controlSet {
		return nil
	}
	return c.controlErr
}

func (c *channelConn) closeDirectSocket() {
	if c.direct != nil {
		_ = c.direct.Close()
	}
}

// directReportProgress reports the receiver's verified offset to the Broker for
// a direct-transport connection, throttled by the transfer's resume window.
func (e *Engine) directReportProgress(ent *entry, conn *channelConn, offset uint64, force bool) error {
	if conn.direct == nil {
		return nil
	}
	now := e.clock.now()
	interval := time.Second
	if ent.resumeWindow > 0 && ent.resumeWindow/2 < interval {
		interval = ent.resumeWindow / 2
	}
	if interval < time.Millisecond {
		interval = time.Millisecond
	}
	e.mu.Lock()
	last := conn.lastProgressReport
	if !force && !last.IsZero() && now.Sub(last) < interval {
		e.mu.Unlock()
		return nil
	}
	conn.lastProgressReport = now
	offerID := ent.offerID
	e.mu.Unlock()
	local, agentID, ok := e.local()
	if !ok {
		return nil
	}
	return e.reportFileProgress(e.ctx, local, agentID, offerID, offset)
}

// directProgressEnded ends a receiving transfer after the Broker answered an
// ended status to ReportFileProgress, without sending a result of its own.
func (e *Engine) directProgressEnded(ent *entry, conn *channelConn, err error) channelOutcome {
	switch classifyStreamEnd(err) {
	case streamCancelled:
		e.endChannelConn(ent)
		e.channelEnded(ent, StateCancelled, KindCancelled)
	case streamExpired:
		e.endChannelConn(ent)
		e.channelEnded(ent, StateExpired, KindExpired)
	case streamRefused:
		e.endChannelConn(ent)
		e.senderFail(ent, "connection_lost")
	case streamInvalid:
		e.endChannelConn(ent)
		e.senderFail(ent, "protocol_error")
	default:
		e.endChannelConn(ent)
		e.abortEnd(ent, "connection_lost")
	}
	return channelStop
}
