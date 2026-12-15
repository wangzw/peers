package broker

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

const (
	handoffSocketName  = "handoff.sock"
	handoffMaxPath     = 103
	handoffFrameHeader = 4
	// handoffMaxFrame bounds one handoff frame; a DirectTransferHello or
	// DirectTransferGrant is far smaller.
	handoffMaxFrame = 4096
	handoffTokenLen = 32
	// handoffMaxConns bounds open handoff connections Broker-wide, and
	// handoffMaxPerUID bounds them for one connecting uid.
	handoffMaxConns  = 32
	handoffMaxPerUID = 8
	// handoffHelloReadTimeout bounds reading one DirectTransferHello.
	handoffHelloReadTimeout = 2 * time.Second
	// handoffGrantReceiptTimeout bounds waiting for adapters to close their
	// handoff connections after receiving grants, so the Broker keeps its
	// socketpair endpoints referenced until receipt even on macOS.
	handoffGrantReceiptTimeout = 2 * time.Second
	// handoffRefusalAuditInterval bounds refusal audit records per connecting
	// uid.
	handoffRefusalAuditInterval = time.Second
	// handoffIgnoredTokenTTL keeps a timed-out pending token recognizable so a
	// late legal hello is ignored instead of audited as a refusal.
	handoffIgnoredTokenTTL = time.Minute
	// handoffIgnoredTokenMax bounds the ignored-token memory.
	handoffIgnoredTokenMax = 1024
	// handoffAcceptFailureLimit disables the listener after this many
	// consecutive accept errors.
	handoffAcceptFailureLimit = 8
	handoffAcceptBackoffMin   = 5 * time.Millisecond
	handoffAcceptBackoffMax   = 200 * time.Millisecond
	// localHandoffTimeout bounds the Broker's wait for both adapters to
	// authenticate on the handoff listener, on the Broker's clock.
	localHandoffTimeout = 10 * time.Second
)

var errHandoffUnavailable = errors.New("direct handoff is unavailable")

// handoffState is one handoff session's state.
type handoffState uint8

const (
	handoffPending handoffState = iota
	handoffReady
	handoffFailed
	handoffDone
)

// handoffServer is the Broker's direct-handoff Unix listener. It maps one
// session per side token and prepares one end of a socketpair for each side.
type handoffServer struct {
	b    *Broker
	sock *LocalSocket
	ln   *net.UnixListener
	path string

	mu       sync.Mutex
	sessions map[string]*handoffSession
	conns    map[*net.UnixConn]uint32
	byUID    map[uint32]int
	closed   bool
	disabled bool
	wg       sync.WaitGroup

	maxConns     int
	maxPerUID    int
	helloTimeout time.Duration
	backoffMin   time.Duration
	backoffMax   time.Duration
	accept       func() (*net.UnixConn, error)
	sendGrant    func(*net.UnixConn, int) error
	stop         chan struct{}
	stopOnce     sync.Once
	closeListen  sync.Once

	auditMu   sync.Mutex
	lastAudit map[uint64]time.Time
	ignored   map[string]time.Time
}

// handoffSession is one side's one-time handoff token and authenticated
// connection.
type handoffSession struct {
	server  *handoffServer
	token   []byte
	key     string
	offerID string
	agentID string
	role    string
	uid     uint32
	actor   string
	account string
	target  string

	mu      sync.Mutex
	state   handoffState
	conn    *net.UnixConn
	changed chan struct{}
}

// handoffSnapshot is one side's state read under its lock.
type handoffSnapshot struct {
	state   handoffState
	conn    *net.UnixConn
	changed <-chan struct{}
}

func (s *handoffSession) snapshot() handoffSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return handoffSnapshot{state: s.state, conn: s.conn, changed: s.changed}
}

// signalChangedLocked wakes waiters and installs a fresh changed channel.
func (s *handoffSession) signalChangedLocked() {
	close(s.changed)
	s.changed = make(chan struct{})
}

// authenticate validates one handoff hello and the connection's peer uid. It
// returns the refusal reason or "" when the session became ready.
func (s *handoffSession) authenticate(conn *net.UnixConn, uid uint32, hello *localpb.DirectTransferHello) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != handoffPending {
		return "handoff"
	}
	if len(hello.GetToken()) != handoffTokenLen || subtle.ConstantTimeCompare(hello.GetToken(), s.token) != 1 {
		return "handoff"
	}
	if uid != s.uid || hello.GetOfferId() != s.offerID || hello.GetAgentId() != s.agentID || hello.GetRole() != s.role {
		s.state = handoffFailed
		s.signalChangedLocked()
		return "handoff"
	}
	s.state = handoffReady
	s.conn = conn
	s.signalChangedLocked()
	return ""
}

// failPending marks a still-pending session failed, waking the coordinator.
func (s *handoffSession) failPending() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == handoffPending {
		s.state = handoffFailed
		s.signalChangedLocked()
	}
}

// finish marks the session done and returns its connection, if any, for the
// caller to close.
func (s *handoffSession) finish() *net.UnixConn {
	s.mu.Lock()
	defer s.mu.Unlock()
	conn := s.conn
	s.conn = nil
	if s.state != handoffDone {
		s.state = handoffDone
		s.signalChangedLocked()
	}
	return conn
}

// startHandoffServer binds the Broker's direct-handoff listener in its runtime
// directory with the same access permissions as the Broker's local socket. A
// failure returns an error and leaves the Broker to splice.
func startHandoffServer(b *Broker) (*handoffServer, error) {
	if b.deps.Embedded {
		return nil, errHandoffUnavailable
	}
	paths := b.deps.Config.Paths()
	if paths.RuntimeDir == "" {
		return nil, errHandoffUnavailable
	}
	path := filepath.Join(paths.RuntimeDir, handoffSocketName)
	if len(path) > handoffMaxPath {
		return nil, fmt.Errorf("direct handoff socket path %q is %d bytes, over %d", path, len(path), handoffMaxPath)
	}
	sock, err := bindHandoffSocket(path, 0o600, b.log)
	if err != nil {
		return nil, err
	}
	system := b.deps.System
	var group, mode string
	if system {
		if v, err := b.deps.Config.Get("broker.local_socket_group"); err == nil {
			group = v.String
		}
		if v, err := b.deps.Config.Get("broker.local_socket_mode"); err == nil && v.String != "" {
			mode = v.String
		} else {
			mode = "0666"
		}
		if _, err := strconv.ParseUint(mode, 8, 32); err != nil {
			_ = sock.Close(true)
			return nil, fmt.Errorf("broker.local_socket_mode: %q is not an octal file mode", mode)
		}
		if err := applyLocalSocketPerms(path, paths.RuntimeDir, group, mode); err != nil {
			_ = sock.Close(true)
			return nil, err
		}
	}
	ln, ok := sock.Listener().(*net.UnixListener)
	if !ok {
		_ = sock.Close(true)
		return nil, fmt.Errorf("direct handoff listener is %T, not a Unix listener", sock.Listener())
	}
	h := &handoffServer{
		b:            b,
		sock:         sock,
		ln:           ln,
		path:         path,
		sessions:     make(map[string]*handoffSession),
		conns:        make(map[*net.UnixConn]uint32),
		byUID:        make(map[uint32]int),
		maxConns:     handoffMaxConns,
		maxPerUID:    handoffMaxPerUID,
		helloTimeout: handoffHelloReadTimeout,
		backoffMin:   handoffAcceptBackoffMin,
		backoffMax:   handoffAcceptBackoffMax,
		sendGrant:    sendHandoffGrant,
		stop:         make(chan struct{}),
		lastAudit:    make(map[uint64]time.Time),
		ignored:      make(map[string]time.Time),
	}
	h.accept = func() (*net.UnixConn, error) { return h.ln.AcceptUnix() }
	if system {
		reapply := func() {
			cfgGroup, err := b.deps.Config.Get("broker.local_socket_group")
			if err != nil {
				return
			}
			cfgMode, err := b.deps.Config.Get("broker.local_socket_mode")
			if err != nil || cfgMode.String == "" {
				return
			}
			if err := applyLocalSocketPerms(path, paths.RuntimeDir, cfgGroup.String, cfgMode.String); err != nil {
				b.log.Warn(EvDirectHandoffPermsFailed, "error", err.Error())
				return
			}
			b.log.Info(EvDirectHandoffPermsApplied)
		}
		b.deps.Config.Subscribe("broker.local_socket_group", func(_, _ config.Value) { reapply() })
		b.deps.Config.Subscribe("broker.local_socket_mode", func(_, _ config.Value) { reapply() })
	}
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		h.serve()
	}()
	return h, nil
}

// serve accepts handoff connections until the listener closes, retrying a
// transient accept error with backoff and disabling the listener after too
// many consecutive failures.
func (h *handoffServer) serve() {
	failures := 0
	backoff := h.acceptBackoffMin()
	for {
		if h.isStopped() {
			return
		}
		accept := h.accept
		if accept == nil {
			accept = func() (*net.UnixConn, error) { return h.ln.AcceptUnix() }
		}
		conn, err := accept()
		if err != nil {
			if h.isStopped() || errors.Is(err, net.ErrClosed) {
				return
			}
			failures++
			if failures >= handoffAcceptFailureLimit {
				h.disable()
				return
			}
			if !h.waitAcceptRetry(backoff) {
				return
			}
			backoff *= 2
			if max := h.acceptBackoffMax(); backoff > max {
				backoff = max
			}
			continue
		}
		failures = 0
		backoff = h.acceptBackoffMin()
		h.dispatchConn(conn)
	}
}

func (h *handoffServer) acceptBackoffMin() time.Duration {
	if h.backoffMin > 0 {
		return h.backoffMin
	}
	return handoffAcceptBackoffMin
}

func (h *handoffServer) acceptBackoffMax() time.Duration {
	if h.backoffMax > 0 {
		return h.backoffMax
	}
	return handoffAcceptBackoffMax
}

func (h *handoffServer) waitAcceptRetry(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-h.stopChannel():
		return false
	}
}

func (h *handoffServer) stopChannel() <-chan struct{} {
	if h.stop != nil {
		return h.stop
	}
	// A manually built test server without a stop channel can only be stopped
	// through its closed flag.
	never := make(chan struct{})
	return never
}

func (h *handoffServer) stopServe() {
	h.stopOnce.Do(func() {
		if h.stop != nil {
			close(h.stop)
		}
	})
}

func (h *handoffServer) closeHandoffListener() {
	h.closeListen.Do(func() {
		h.mu.Lock()
		ln, sock := h.ln, h.sock
		h.mu.Unlock()
		if sock != nil {
			_ = sock.Close(true)
		} else if ln != nil {
			_ = ln.Close()
		}
	})
}

func (h *handoffServer) setSendGrant(fn func(*net.UnixConn, int) error) {
	h.mu.Lock()
	h.sendGrant = fn
	h.mu.Unlock()
}

func (h *handoffServer) grantSender() func(*net.UnixConn, int) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.sendGrant == nil {
		return sendHandoffGrant
	}
	return h.sendGrant
}

func (h *handoffServer) setMaxConns(n int) {
	h.mu.Lock()
	h.maxConns = n
	h.mu.Unlock()
}

func (h *handoffServer) setMaxPerUID(n int) {
	h.mu.Lock()
	h.maxPerUID = n
	h.mu.Unlock()
}

func (h *handoffServer) setHelloTimeout(d time.Duration) {
	h.mu.Lock()
	h.helloTimeout = d
	h.mu.Unlock()
}

func (h *handoffServer) helloTimeoutValue() time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.helloTimeout <= 0 {
		return handoffHelloReadTimeout
	}
	return h.helloTimeout
}

func (h *handoffServer) isStopped() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.closed || h.disabled
}

func (h *handoffServer) disable() {
	h.mu.Lock()
	h.disabled = true
	h.mu.Unlock()
	h.stopServe()
	h.closeHandoffListener()
}

func (h *handoffServer) overCapacity() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.disabled {
		return true
	}
	return h.maxConns > 0 && len(h.conns) >= h.maxConns
}

// dispatchConn admits one handoff connection before starting a goroutine or
// writing any audit record.
func (h *handoffServer) dispatchConn(conn *net.UnixConn) {
	if h.overCapacity() {
		_ = conn.Close()
		return
	}
	caller, err := h.b.deps.ReadPeerCred(conn)
	if err != nil {
		h.auditRefusal(0, false, "", "handoff", "", "", "")
		_ = conn.Close()
		return
	}
	if !h.admitConn(conn, caller.UID) {
		_ = conn.Close()
		return
	}
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		h.handleConn(conn, caller)
	}()
}

func (h *handoffServer) admitConn(conn *net.UnixConn, uid uint32) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.disabled {
		return false
	}
	if h.maxConns > 0 && len(h.conns) >= h.maxConns {
		return false
	}
	if h.maxPerUID > 0 && h.byUID[uid] >= h.maxPerUID {
		return false
	}
	h.conns[conn] = uid
	h.byUID[uid]++
	return true
}

func (h *handoffServer) closeConn(conn *net.UnixConn) {
	if conn == nil {
		return
	}
	h.mu.Lock()
	if uid, ok := h.conns[conn]; ok {
		delete(h.conns, conn)
		if h.byUID[uid] <= 1 {
			delete(h.byUID, uid)
		} else {
			h.byUID[uid]--
		}
	}
	h.mu.Unlock()
	_ = conn.Close()
}

// register creates two pending sessions for the sender and receiver sides.
func (h *handoffServer) register(sender, receiver *localEnd) ([]*handoffSession, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.disabled {
		return nil, false
	}
	makeSession := func(end *localEnd, role string) (*handoffSession, bool) {
		for attempt := 0; attempt < 4; attempt++ {
			token := make([]byte, handoffTokenLen)
			if _, err := rand.Read(token); err != nil {
				return nil, false
			}
			key := hex.EncodeToString(token)
			if _, taken := h.sessions[key]; taken {
				continue
			}
			actor := end.actorAddress
			account := end.caller.Username
			target := ""
			if actor != "" {
				target = actor
			}
			s := &handoffSession{
				server:  h,
				token:   token,
				key:     key,
				offerID: end.key.offerID,
				agentID: string(end.local),
				role:    role,
				uid:     end.caller.UID,
				actor:   actor,
				account: account,
				target:  target,
				changed: make(chan struct{}),
			}
			h.sessions[key] = s
			return s, true
		}
		return nil, false
	}
	s, ok := makeSession(sender, "sender")
	if !ok {
		return nil, false
	}
	r, ok := makeSession(receiver, "receiver")
	if !ok {
		delete(h.sessions, s.key)
		return nil, false
	}
	return []*handoffSession{s, r}, true
}

// abort removes sessions and closes any connections they hold.
func (h *handoffServer) abort(sessions ...*handoffSession) {
	for _, s := range sessions {
		if s == nil {
			continue
		}
		h.mu.Lock()
		if h.sessions[s.key] == s {
			delete(h.sessions, s.key)
		}
		h.mu.Unlock()
		if conn := s.finish(); conn != nil {
			h.closeConn(conn)
		}
	}
}

// ignoreSessions remembers tokens whose handoff timed out before both sides
// authenticated, so a late legal hello is ignored rather than audited.
func (h *handoffServer) ignoreSessions(sessions ...*handoffSession) {
	now := h.b.deps.Clock.Now()
	expires := now.Add(handoffIgnoredTokenTTL)
	h.auditMu.Lock()
	defer h.auditMu.Unlock()
	for k, exp := range h.ignored {
		if !now.Before(exp) {
			delete(h.ignored, k)
		}
	}
	if len(h.ignored) >= handoffIgnoredTokenMax {
		clear(h.ignored)
	}
	for _, s := range sessions {
		if s != nil {
			h.ignored[s.key] = expires
		}
	}
}

func (h *handoffServer) isIgnoredToken(token []byte) bool {
	if len(token) != handoffTokenLen {
		return false
	}
	key := hex.EncodeToString(token)
	now := h.b.deps.Clock.Now()
	h.auditMu.Lock()
	defer h.auditMu.Unlock()
	exp, ok := h.ignored[key]
	if !ok {
		return false
	}
	if !now.Before(exp) {
		delete(h.ignored, key)
		return false
	}
	return true
}

func (h *handoffServer) lookup(token []byte) *handoffSession {
	if len(token) != handoffTokenLen {
		return nil
	}
	key := hex.EncodeToString(token)
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sessions[key]
}

// auditRefusal records a handoff refusal at most once per interval for one
// connecting uid.
func (h *handoffServer) auditRefusal(uid uint32, known bool, offerID, member, actor, account, target string) {
	key := uint64(uid)
	if !known {
		key |= uint64(1) << 32
	}
	now := h.b.deps.Clock.Now()
	h.auditMu.Lock()
	if last, ok := h.lastAudit[key]; ok && now.Sub(last) < handoffRefusalAuditInterval {
		h.auditMu.Unlock()
		return
	}
	h.lastAudit[key] = now
	h.auditMu.Unlock()
	h.b.auditLocalTransferRefused(transferReasonRefused, offerID, member, actor, account, target)
}

func callerActorAccount(caller Caller) (string, string) {
	name := caller.Username
	if name == "" {
		name = usernameFor(caller.UID)
	}
	return name, name
}

// handleConn authenticates one handoff connection and hands it to its session's
// coordinator when valid.
func (h *handoffServer) handleConn(conn *net.UnixConn, caller Caller) {
	_ = conn.SetReadDeadline(time.Now().Add(h.helloTimeoutValue()))
	hello, err := readHandoffHello(conn)
	_ = conn.SetReadDeadline(time.Time{})
	if err != nil {
		if !h.isStopped() {
			h.auditRefusal(caller.UID, true, "", "handoff", "", "", "")
		}
		h.closeConn(conn)
		return
	}
	if h.isIgnoredToken(hello.GetToken()) {
		h.closeConn(conn)
		return
	}
	sess := h.lookup(hello.GetToken())
	if sess == nil {
		h.auditRefusal(caller.UID, true, hello.GetOfferId(), "handoff", "", "", "")
		h.closeConn(conn)
		return
	}
	if reason := sess.authenticate(conn, caller.UID, hello); reason != "" {
		actor, account := callerActorAccount(caller)
		target := ""
		if caller.UID == sess.uid {
			actor, account, target = sess.actor, sess.account, sess.target
		}
		h.auditRefusal(caller.UID, true, sess.offerID, reason, actor, account, target)
		h.closeConn(conn)
		return
	}
	// The coordinator owns conn from here and closes it after the grant or
	// fallback.
}

// close stops the listener and closes every open handoff connection.
func (h *handoffServer) close() {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	conns := make([]*net.UnixConn, 0, len(h.conns))
	for c := range h.conns {
		conns = append(conns, c)
	}
	h.conns = make(map[*net.UnixConn]uint32)
	clear(h.byUID)
	sessions := make([]*handoffSession, 0, len(h.sessions))
	for _, s := range h.sessions {
		sessions = append(sessions, s)
	}
	h.mu.Unlock()
	h.stopServe()
	for _, s := range sessions {
		s.failPending()
	}
	for _, c := range conns {
		_ = c.Close()
	}
	h.closeHandoffListener()
	h.wg.Wait()
}

// readHandoffHello reads one framed DirectTransferHello.
func readHandoffHello(conn net.Conn) (*localpb.DirectTransferHello, error) {
	var header [handoffFrameHeader]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(header[:])
	if length == 0 || length > handoffMaxFrame {
		return nil, errors.New("direct handoff: hello frame is out of bounds")
	}
	body := make([]byte, int(length))
	if _, err := io.ReadFull(conn, body); err != nil {
		return nil, err
	}
	hello := &localpb.DirectTransferHello{}
	if err := proto.Unmarshal(body, hello); err != nil {
		return nil, err
	}
	return hello, nil
}

// sendHandoffGrant writes one framed DirectTransferGrant with fd attached as an
// SCM_RIGHTS ancillary message to its first bytes.
func sendHandoffGrant(conn *net.UnixConn, fd int) error {
	body, err := proto.Marshal(&localpb.DirectTransferGrant{Ready: true})
	if err != nil {
		return err
	}
	frame := make([]byte, handoffFrameHeader+len(body))
	binary.BigEndian.PutUint32(frame[:handoffFrameHeader], uint32(len(body)))
	copy(frame[handoffFrameHeader:], body)
	if err := conn.SetWriteDeadline(time.Now().Add(handoffHelloReadTimeout)); err != nil {
		return err
	}
	defer func() { _ = conn.SetWriteDeadline(time.Time{}) }()
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	first := frame
	if len(first) > handoffMaxFrame {
		first = first[:handoffMaxFrame]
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

// awaitHandoffGrantReceipt waits until the adapters close their handoff
// connections after reading the grant, bounded by handoffGrantReceiptTimeout.
// Keeping the Broker's socketpair descriptors open until then prevents macOS
// from collecting an in-flight socket passed in an unread SCM_RIGHTS message.
func awaitHandoffGrantReceipt(conns ...*net.UnixConn) {
	deadline := time.Now().Add(handoffGrantReceiptTimeout)
	var wg sync.WaitGroup
	for _, conn := range conns {
		if conn == nil {
			continue
		}
		_ = conn.SetReadDeadline(deadline)
		wg.Add(1)
		go func(conn *net.UnixConn) {
			defer wg.Done()
			var buf [32]byte
			for {
				if _, err := conn.Read(buf[:]); err != nil {
					return
				}
			}
		}(conn)
	}
	wg.Wait()
}

// transferHandoffDown builds the Broker's handoff message for one side.
func transferHandoffDown(endpoint string, sess *handoffSession) *localpb.TransferDown {
	return &localpb.TransferDown{Msg: &localpb.TransferDown_Handoff{Handoff: &localpb.TransferHandoff{
		Endpoint: endpoint,
		Token:    append([]byte(nil), sess.token...),
		OfferId:  sess.offerID,
		AgentId:  sess.agentID,
		Role:     sess.role,
	}}}
}

// handoffDeadline waits for both sessions to authenticate, bounded by the
// Broker's handoff timeout and the transfer's lifetimes and contexts. It
// returns true when both are ready; otherwise it returns false and any fatal
// error (nil means fall back to the splice).
func (b *Broker) waitHandoff(sender, receiver *localEnd, ss, rs *handoffSession, abort <-chan struct{}) (bool, bool, error) {
	deadline := make(chan struct{})
	timer := b.deps.Clock.AfterFunc(localHandoffTimeout, func() { close(deadline) })
	defer timer.Stop()
	for {
		s := ss.snapshot()
		r := rs.snapshot()
		if s.state == handoffFailed || r.state == handoffFailed || s.state == handoffDone || r.state == handoffDone {
			return false, false, nil
		}
		if s.state == handoffReady && r.state == handoffReady {
			return true, false, nil
		}
		select {
		case <-s.changed:
		case <-r.changed:
		case <-deadline:
			return false, true, nil
		case <-sender.end.done:
			return false, false, sender.end.status()
		case <-receiver.end.done:
			return false, false, receiver.end.status()
		case <-sender.ctx.Done():
			return false, false, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "the Transfer stream ended"))
		case <-receiver.ctx.Done():
			return false, false, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "the Transfer stream ended"))
		case <-b.ctx.Done():
			return false, false, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "the Broker stopped"))
		case <-abort:
			return false, false, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "the Transfer stream ended"))
		}
	}
}
