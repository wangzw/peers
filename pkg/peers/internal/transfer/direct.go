package transfer

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

const (
	// directMaxSocketPath is the longest direct-copy socket path that binds on
	// both supported platforms.
	directMaxSocketPath = 103
	// directSocketName is the socket's file name inside its private directory.
	directSocketName = "s"
	// directSocketDirPrefix begins the private directory's name.
	directSocketDirPrefix = "peers-dc-"
	// directFrameHeader is the length of a direct-copy frame's length prefix.
	directFrameHeader = 4
	// maxDirectFrameBytes bounds one direct-copy frame.
	maxDirectFrameBytes = 256 << 20
)

// directSocketBases returns the directories a private direct-copy socket
// directory is tried under, in order. Tests replace it to supply their own.
var directSocketBases = defaultDirectSocketBases

func defaultDirectSocketBases() []string {
	bases := []string{"/tmp"}
	if tmp := os.TempDir(); tmp != "" && tmp != "/tmp" {
		bases = []string{tmp, "/tmp"}
	}
	return bases
}

// directListener is a receiver's private Unix listening socket and its 0700
// directory.
type directListener struct {
	ln   *net.UnixListener
	dir  string
	path string
	once sync.Once
}

// close closes the listener and removes the socket and its directory.
func (l *directListener) close() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		if l.ln != nil {
			_ = l.ln.Close()
		}
		if l.path != "" {
			_ = os.Remove(l.path)
		}
		if l.dir != "" {
			_ = os.Remove(l.dir)
		}
	})
}

// directState is one transfer's direct-copy socket state.
type directState struct {
	// listener is the receiver's listening socket, nil after the path is
	// claimed or for the sender.
	listener *directListener
	// conn is the active direct socket.
	conn *net.UnixConn
	// socketPath and token are the receiver's listener path and handshake token,
	// also kept by the sender from the accept.
	socketPath string
	token      []byte
}

// directPeerUID reads the peer's uid on a direct-copy socket; tests replace it
// to exercise the uid checks.
var directPeerUID = unixPeerUID

// directPeerUIDMatches reports whether conn's peer runs under this process's
// effective uid.
func directPeerUIDMatches(conn *net.UnixConn) bool {
	uid, err := directPeerUID(conn)
	return err == nil && uid == uint32(os.Geteuid())
}

// directOutcomeAfterAck waits for an in-flight zero-offset acknowledgement and
// reports whether the sender could have received it, so a terminal path sends
// the direct outcome before closing the socket.
func (e *Engine) directOutcomeAfterAck(ent *entry, incoming bool, wait chan struct{}, already bool) bool {
	if !incoming {
		return false
	}
	if wait != nil {
		<-wait
	}
	e.mu.Lock()
	sent := ent.pathWon == "direct" || ent.directAckSent
	e.mu.Unlock()
	return already || sent
}

// sendDirectOutcome tells the sending side the final direct-copy outcome over
// the direct socket, when a connection is open.
func sendDirectOutcome(d *directState, outcome, reason string, n uint64) {
	if d == nil || d.conn == nil {
		return
	}
	_ = writeDirectMessage(d.conn, &localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Outcome{Outcome: &localpb.DirectCopyOutcome{
		Outcome: outcome,
		Reason:  reason,
		Bytes:   n,
	}}})
}

// closeDirectState closes a direct-copy socket and listener. It is safe to call
// more than once.
func closeDirectState(d *directState) {
	if d == nil {
		return
	}
	if d.conn != nil {
		_ = d.conn.Close()
		d.conn = nil
	}
	if d.listener != nil {
		d.listener.close()
		d.listener = nil
	}
}

// newDirectListener creates a private directory under a base whose socket path
// fits sun_path, binds a socket of mode 0600 inside it, and returns the
// listener.
func newDirectListener() (*directListener, error) {
	var lastErr error
	for _, base := range directSocketBases() {
		if base == "" {
			continue
		}
		dir, err := os.MkdirTemp(base, directSocketDirPrefix)
		if err != nil {
			lastErr = err
			continue
		}
		if abs, err := filepath.Abs(dir); err == nil {
			dir = abs
		}
		if err := os.Chmod(dir, 0o700); err != nil {
			_ = os.Remove(dir)
			lastErr = err
			continue
		}
		path := filepath.Join(dir, directSocketName)
		if len(path) > directMaxSocketPath {
			_ = os.Remove(dir)
			lastErr = fmt.Errorf("direct-copy socket path %q is %d bytes, over %d", path, len(path), directMaxSocketPath)
			continue
		}
		ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
		if err != nil {
			_ = os.Remove(dir)
			lastErr = err
			continue
		}
		ln.SetUnlinkOnClose(false)
		if err := os.Chmod(path, 0o600); err != nil {
			_ = ln.Close()
			_ = os.Remove(path)
			_ = os.Remove(dir)
			lastErr = err
			continue
		}
		return &directListener{ln: ln, dir: dir, path: path}, nil
	}
	if lastErr == nil {
		lastErr = errors.New("no usable direct-copy socket directory")
	}
	return nil, lastErr
}

// directSourceMessage builds the sender's first direct-copy message and a fresh
// duplicate of the source's read-only descriptor, for SCM_RIGHTS. The caller
// holds ent.opMu so the descriptor cannot close underneath it.
func (s *Source) directSourceMessage(offerID string, token []byte) (*localpb.DirectCopySource, int, error) {
	if s == nil || s.f == nil {
		return nil, -1, errors.New("direct copy: the source is closed")
	}
	fd, err := unix.Dup(int(s.f.Fd()))
	if err != nil {
		return nil, -1, err
	}
	unix.CloseOnExec(fd)
	blocks := make([][]byte, len(s.blocks))
	for i := range s.blocks {
		blocks[i] = append([]byte(nil), s.blocks[i][:]...)
	}
	st := s.stat
	msg := &localpb.DirectCopySource{
		OfferId:     offerID,
		Token:       append([]byte(nil), token...),
		Size:        s.size,
		Sha256:      s.sha256,
		BlockSha256: blocks,
		Stat: &localpb.DirectCopyStat{
			Dev:       st.dev,
			Ino:       st.ino,
			Size:      uint64(st.size),
			Mode:      st.mode,
			Uid:       st.uid,
			Gid:       st.gid,
			MtimeSec:  st.mtime.Sec,
			MtimeNsec: int32(st.mtime.Nsec),
			CtimeSec:  st.ctime.Sec,
			CtimeNsec: int32(st.ctime.Nsec),
		},
	}
	return msg, fd, nil
}

// marshalDirectFrame serializes one direct-copy message with its 4-byte
// big-endian length prefix.
func marshalDirectFrame(m *localpb.DirectCopyMessage) ([]byte, error) {
	body, err := proto.Marshal(m)
	if err != nil {
		return nil, err
	}
	if len(body) == 0 || len(body) > maxDirectFrameBytes {
		return nil, errors.New("direct copy: message is too large")
	}
	frame := make([]byte, directFrameHeader+len(body))
	binary.BigEndian.PutUint32(frame[:directFrameHeader], uint32(len(body)))
	copy(frame[directFrameHeader:], body)
	return frame, nil
}

// writeDirectMessage writes one framed direct-copy message.
func writeDirectMessage(conn net.Conn, m *localpb.DirectCopyMessage) error {
	frame, err := marshalDirectFrame(m)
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

// readDirectMessage reads one framed direct-copy message without ancillary
// data.
func readDirectMessage(conn net.Conn) (*localpb.DirectCopyMessage, error) {
	var header [directFrameHeader]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(header[:])
	if length == 0 || length > maxDirectFrameBytes {
		return nil, errors.New("direct copy: message is out of bounds")
	}
	body := make([]byte, int(length))
	if _, err := io.ReadFull(conn, body); err != nil {
		return nil, err
	}
	m := &localpb.DirectCopyMessage{}
	if err := proto.Unmarshal(body, m); err != nil {
		return nil, err
	}
	return m, nil
}

// sendFrameWithFD writes frame on conn, attaching fd as one SCM_RIGHTS control
// message to its first bytes.
func sendFrameWithFD(conn *net.UnixConn, frame []byte, fd int) error {
	if len(frame) == 0 {
		return io.ErrShortWrite
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	first := frame
	if len(first) > 4096 {
		first = first[:4096]
	}
	oob := unix.UnixRights(fd)
	var sent int
	var sendErr error
	if err := raw.Write(func(s uintptr) bool {
		n, e := unix.SendmsgN(int(s), first, oob, nil, 0)
		if e == unix.EAGAIN || e == unix.EWOULDBLOCK {
			return false
		}
		if e != nil {
			sendErr = e
			return true
		}
		sent = n
		return true
	}); err != nil {
		return err
	}
	if sendErr != nil {
		return sendErr
	}
	if sent <= 0 {
		return io.ErrShortWrite
	}
	if sent < len(frame) {
		rest := frame[sent:]
		for len(rest) > 0 {
			n, err := conn.Write(rest)
			if err != nil {
				return err
			}
			if n <= 0 {
				return io.ErrShortWrite
			}
			rest = rest[n:]
		}
	}
	return nil
}

// readDirectSource reads the sender's first framed message and the source
// descriptor carried in its SCM_RIGHTS ancillary data.
func readDirectSource(conn *net.UnixConn) (*localpb.DirectCopySource, *os.File, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return nil, nil, err
	}
	buf := make([]byte, 4096)
	oob := make([]byte, unix.CmsgSpace(16))
	var first []byte
	gotFD := -1
	var oobErr, recvErr error
	if err := raw.Read(func(s uintptr) bool {
		n, oobn, _, _, e := unix.Recvmsg(int(s), buf, oob, 0)
		if e == unix.EAGAIN || e == unix.EWOULDBLOCK {
			return false
		}
		if e != nil {
			recvErr = e
			return true
		}
		first = append(first[:0], buf[:n]...)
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
		return nil, nil, err
	}
	if recvErr != nil {
		if gotFD >= 0 {
			_ = unix.Close(gotFD)
		}
		return nil, nil, recvErr
	}
	if oobErr != nil {
		if gotFD >= 0 {
			_ = unix.Close(gotFD)
		}
		return nil, nil, oobErr
	}
	if len(first) == 0 {
		if gotFD >= 0 {
			_ = unix.Close(gotFD)
		}
		return nil, nil, io.EOF
	}
	if gotFD < 0 {
		return nil, nil, errors.New("direct copy: the source message carries no descriptor")
	}
	m, err := readDirectFrameWithPrefix(conn, first)
	if err != nil {
		_ = unix.Close(gotFD)
		return nil, nil, err
	}
	src := m.GetSource()
	if src == nil {
		_ = unix.Close(gotFD)
		return nil, nil, errors.New("direct copy: the first message carries no source")
	}
	return src, os.NewFile(uintptr(gotFD), "peers-direct-source"), nil
}

// readDirectFrameWithPrefix parses a framed message whose first bytes first
// already holds, reading the rest from conn.
func readDirectFrameWithPrefix(conn net.Conn, first []byte) (*localpb.DirectCopyMessage, error) {
	var header [directFrameHeader]byte
	if len(first) >= directFrameHeader {
		copy(header[:], first[:directFrameHeader])
	} else {
		copy(header[:], first)
		if _, err := io.ReadFull(conn, header[len(first):]); err != nil {
			return nil, err
		}
	}
	length := binary.BigEndian.Uint32(header[:])
	if length == 0 || length > maxDirectFrameBytes {
		return nil, errors.New("direct copy: message is out of bounds")
	}
	body := make([]byte, int(length))
	if len(first) > directFrameHeader {
		n := copy(body, first[directFrameHeader:])
		if n < len(body) {
			if _, err := io.ReadFull(conn, body[n:]); err != nil {
				return nil, err
			}
		}
	} else if _, err := io.ReadFull(conn, body); err != nil {
		return nil, err
	}
	m := &localpb.DirectCopyMessage{}
	if err := proto.Unmarshal(body, m); err != nil {
		return nil, err
	}
	return m, nil
}

// directStatFromProto builds the expected stat identity of a DirectCopySource.
func directStatFromProto(p *localpb.DirectCopyStat) sourceStat {
	return sourceStat{
		dev:   p.GetDev(),
		ino:   p.GetIno(),
		size:  int64(p.GetSize()),
		mtime: syscall.Timespec{Sec: p.GetMtimeSec(), Nsec: int64(p.GetMtimeNsec())},
		ctime: syscall.Timespec{Sec: p.GetCtimeSec(), Nsec: int64(p.GetCtimeNsec())},
		mode:  p.GetMode(),
		uid:   p.GetUid(),
		gid:   p.GetGid(),
	}
}

// sameDirectStat reports whether two source identities are equal in every field
// the direct copy binds.
func sameDirectStat(a, b sourceStat) bool {
	return a.dev == b.dev && a.ino == b.ino && a.size == b.size &&
		a.mode == b.mode && a.uid == b.uid && a.gid == b.gid &&
		a.mtime == b.mtime && a.ctime == b.ctime
}

// directFileStat returns the stat identity of an open descriptor.
func directFileStat(f *os.File) (sourceStat, error) {
	info, err := f.Stat()
	if err != nil {
		return sourceStat{}, err
	}
	if !info.Mode().IsRegular() {
		return sourceStat{}, errors.New("direct copy: the source is not a regular file")
	}
	return statOf(info)
}

// verifyDirectSource checks the receiver's copy of the sender's source message
// and descriptor against the accepted offer.
func verifyDirectSource(f *os.File, offer *localpb.FileOffer, offerID, sha256Hex string, token []byte, src *localpb.DirectCopySource) error {
	if offer == nil || offer.GetDelivery() != deliveryChannel || offer.GetOwner() == nil {
		return errors.New("direct copy: the offer is not a channel offer")
	}
	if src.GetOfferId() != offerID {
		return errors.New("direct copy: offer id does not match")
	}
	if len(src.GetToken()) != 32 || len(token) != 32 || subtle.ConstantTimeCompare(src.GetToken(), token) != 1 {
		return errors.New("direct copy: token does not match")
	}
	if src.GetSize() != offer.GetSize() || src.GetSha256() != offer.GetSha256() || offer.GetSha256() != sha256Hex {
		return errors.New("direct copy: source metadata does not match the offer")
	}
	wantBlocks := (offer.GetSize() + BlockSize - 1) / BlockSize
	if uint64(len(src.GetBlockSha256())) != wantBlocks {
		return errors.New("direct copy: block digest count does not match the size")
	}
	for _, b := range src.GetBlockSha256() {
		if len(b) != sha256.Size {
			return errors.New("direct copy: a block digest is not 32 bytes")
		}
	}
	if src.GetStat() == nil {
		return errors.New("direct copy: the source message has no stat")
	}
	expected := directStatFromProto(src.GetStat())
	if expected.size != int64(offer.GetSize()) || expected.mode != offer.GetMode() || expected.uid != offer.GetOwner().GetUid() {
		return errors.New("direct copy: the source stat does not match the offer")
	}
	flags, err := unix.FcntlInt(f.Fd(), unix.F_GETFL, 0)
	if err != nil || flags&unix.O_ACCMODE != unix.O_RDONLY {
		return errors.New("direct copy: the source descriptor is not read-only")
	}
	got, err := directFileStat(f)
	if err != nil {
		return err
	}
	if !sameDirectStat(got, expected) {
		return errors.New("direct copy: the descriptor stat differs from the source message")
	}
	return nil
}
