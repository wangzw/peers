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
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

const (
	directTransportHeader = 4
	// directTransportMaxFrame bounds one handoff socket frame.
	directTransportMaxFrame = 4096
	directTransportTimeout  = 10 * time.Second
)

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

// clientDirectHandoff connects to the Broker's handoff listener, presents the
// side's hello and returns the received socketpair end.
func (e *Engine) clientDirectHandoff(ctx context.Context, h *localpb.TransferHandoff, agentID, offerID, role string) (*net.UnixConn, error) {
	if testDirectTransportNoConnect() {
		return nil, errDirectHandoff
	}
	endpoint := h.GetEndpoint()
	if endpoint == "" || len(h.GetToken()) != 32 || h.GetOfferId() != offerID || h.GetAgentId() != agentID || h.GetRole() != role {
		return nil, errDirectHandoff
	}
	conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: endpoint, Net: "unix"})
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()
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
		return nil, err
	}
	for len(frame) > 0 {
		n, err := conn.Write(frame)
		if err != nil {
			return nil, err
		}
		if n <= 0 {
			return nil, io.ErrShortWrite
		}
		frame = frame[n:]
	}
	direct, err := recvHandoffGrant(conn)
	if err != nil {
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	return direct, nil
}

// recvHandoffGrant reads the Broker's framed DirectTransferGrant and its
// SCM_RIGHTS socketpair descriptor, returning the socket as a Unix connection.
func recvHandoffGrant(conn *net.UnixConn) (*net.UnixConn, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return nil, err
	}
	buf := make([]byte, directTransportMaxFrame)
	oob := make([]byte, unix.CmsgSpace(16))
	var first []byte
	gotFD := -1
	var recvErr, oobErr error
	if err := raw.Read(func(s uintptr) bool {
		n, oobn, _, _, e := unix.Recvmsg(int(s), buf, oob, 0)
		if e == unix.EAGAIN || e == unix.EWOULDBLOCK {
			return false
		}
		if e != nil {
			recvErr = e
			return true
		}
		if n > 0 {
			first = append([]byte(nil), buf[:n]...)
		}
		if oobn > 0 {
			msgs, merr := unix.ParseSocketControlMessage(oob[:oobn])
			if merr != nil {
				oobErr = merr
			} else {
				for i := range msgs {
					fds, ferr := unix.ParseUnixRights(&msgs[i])
					if ferr != nil {
						oobErr = ferr
						continue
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
		return true
	}); err != nil {
		if gotFD >= 0 {
			_ = unix.Close(gotFD)
		}
		return nil, err
	}
	if recvErr != nil {
		if gotFD >= 0 {
			_ = unix.Close(gotFD)
		}
		return nil, recvErr
	}
	if oobErr != nil {
		if gotFD >= 0 {
			_ = unix.Close(gotFD)
		}
		return nil, oobErr
	}
	if len(first) == 0 {
		if gotFD >= 0 {
			_ = unix.Close(gotFD)
		}
		return nil, io.EOF
	}
	if gotFD < 0 {
		return nil, errDirectHandoff
	}
	body, err := readHandoffFrameWithPrefix(conn, first)
	if err != nil {
		_ = unix.Close(gotFD)
		return nil, err
	}
	grant := &localpb.DirectTransferGrant{}
	if err := proto.Unmarshal(body, grant); err != nil || !grant.GetReady() {
		_ = unix.Close(gotFD)
		return nil, errDirectHandoff
	}
	f := os.NewFile(uintptr(gotFD), "peers-direct-transport")
	c, err := net.FileConn(f)
	_ = f.Close()
	if err != nil {
		return nil, err
	}
	uc, ok := c.(*net.UnixConn)
	if !ok {
		_ = c.Close()
		return nil, errDirectHandoff
	}
	return uc, nil
}

// readHandoffFrameWithPrefix reads a handoff frame whose prefix bytes arrived in
// first.
func readHandoffFrameWithPrefix(conn net.Conn, first []byte) ([]byte, error) {
	var header [directTransportHeader]byte
	if len(first) >= directTransportHeader {
		copy(header[:], first[:directTransportHeader])
	} else {
		copy(header[:], first)
		if _, err := io.ReadFull(conn, header[len(first):]); err != nil {
			return nil, err
		}
	}
	length := binary.BigEndian.Uint32(header[:])
	if length == 0 || length > directTransportMaxFrame {
		return nil, errDirectFrame
	}
	body := make([]byte, int(length))
	if len(first) > directTransportHeader {
		n := copy(body, first[directTransportHeader:])
		if n < len(body) {
			if _, err := io.ReadFull(conn, body[n:]); err != nil {
				return nil, err
			}
		}
	} else if _, err := io.ReadFull(conn, body); err != nil {
		return nil, err
	}
	return body, nil
}

// openChannelConn opens one Transfer stream, sends its TransferOpen with the
// direct-transport capability and returns the connection ready for records. It
// consumes the Broker's first TransferDown: Opened means the sealed stream
// path, Handoff means a direct socketpair (with fallback to an Opened message
// when the handoff fails).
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
	direct, handoffErr := e.clientDirectHandoff(ctx, handoff, agentID, offerID, role)
	if handoffErr == nil {
		conn := newChannelConn(stream, cancel, e.clock.now())
		conn.direct = direct
		conn.startDirectControl()
		return conn, nil
	}
	// The handoff failed before content; the Broker falls back by sending
	// TransferOpened on this same stream.
	next, err := stream.Recv()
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
