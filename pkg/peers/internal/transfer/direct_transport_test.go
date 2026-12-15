package transfer

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

type directTestOptions struct {
	forceFallback bool
	handoffFail   bool
	badGrantOnce  bool
}

type directTestServer struct {
	t    *testing.T
	opts directTestOptions
	ln   *net.UnixListener
	path string

	mu              sync.Mutex
	pending         map[string]*directTestHalf
	tokens          map[string]*directTestToken
	handoffMessages int
	handoffs        int
	splices         int
	badGrantSent    bool

	endOnce sync.Once
	endCh   chan struct{}
	endErr  error
}

type directTestHalf struct {
	stream  localpb.Local_TransferServer
	open    *localpb.TransferOpen
	matched chan struct{}
	pair    *directTestPair
}

type directTestToken struct {
	pair *directTestPair
	side int
}

type directTestPair struct {
	server   *directTestServer
	sender   *directTestHalf
	receiver *directTestHalf
	tokens   [2][]byte
	conns    [2]chan *net.UnixConn
	done     chan struct{}
	err      error
}

func newDirectTestServer(t *testing.T, opts directTestOptions) *directTestServer {
	t.Helper()
	path := peerstest.SocketPath(t)
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatalf("listen handoff test socket: %v", err)
	}
	s := &directTestServer{
		t:       t,
		opts:    opts,
		ln:      ln,
		path:    path,
		pending: make(map[string]*directTestHalf),
		tokens:  make(map[string]*directTestToken),
		endCh:   make(chan struct{}),
	}
	go s.acceptLoop()
	t.Cleanup(func() { _ = ln.Close() })
	return s
}

func (s *directTestServer) acceptLoop() {
	for {
		conn, err := s.ln.AcceptUnix()
		if err != nil {
			return
		}
		go s.handleHandoff(conn)
	}
}

func (s *directTestServer) handleHandoff(conn *net.UnixConn) {
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	hello, err := readTestHandoffHello(conn)
	if err != nil {
		_ = conn.Close()
		return
	}
	key := hex.EncodeToString(hello.GetToken())
	s.mu.Lock()
	tok := s.tokens[key]
	s.mu.Unlock()
	if tok == nil {
		_ = conn.Close()
		return
	}
	var expected *directTestHalf
	role := "sender"
	if tok.side == 1 {
		expected = tok.pair.receiver
		role = "receiver"
	} else {
		expected = tok.pair.sender
	}
	if hello.GetOfferId() != expected.open.GetOfferId() ||
		hello.GetAgentId() != expected.open.GetAgentId() ||
		hello.GetRole() != role {
		_ = conn.Close()
		return
	}
	_ = conn.SetReadDeadline(time.Time{})
	select {
	case tok.pair.conns[tok.side] <- conn:
	default:
		_ = conn.Close()
	}
}

func (s *directTestServer) endAll(err error) {
	s.endOnce.Do(func() {
		s.endErr = err
		close(s.endCh)
	})
}

func (s *directTestServer) serve(stream localpb.Local_TransferServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	open := first.GetOpen()
	if open == nil {
		return status.Error(codes.InvalidArgument, "a Transfer stream must open")
	}
	half := &directTestHalf{stream: stream, open: open, matched: make(chan struct{})}
	s.mu.Lock()
	partner := s.pending[open.GetOfferId()]
	if partner == nil {
		s.pending[open.GetOfferId()] = half
		s.mu.Unlock()
		select {
		case <-half.matched:
			<-half.pair.done
			return half.pair.err
		case <-stream.Context().Done():
			s.mu.Lock()
			if s.pending[open.GetOfferId()] == half {
				delete(s.pending, open.GetOfferId())
			}
			s.mu.Unlock()
			return stream.Context().Err()
		}
	}
	delete(s.pending, open.GetOfferId())
	pair := &directTestPair{
		server: s,
		done:   make(chan struct{}),
		conns:  [2]chan *net.UnixConn{make(chan *net.UnixConn, 1), make(chan *net.UnixConn, 1)},
	}
	if open.GetAgentId() == "a" {
		pair.sender, pair.receiver = half, partner
	} else {
		pair.sender, pair.receiver = partner, half
	}
	half.pair, partner.pair = pair, pair
	close(partner.matched)
	s.mu.Unlock()
	err = s.runPair(pair)
	pair.err = err
	close(pair.done)
	return err
}

func openedLocalDown() *localpb.TransferDown {
	return &localpb.TransferDown{Msg: &localpb.TransferDown_Opened{Opened: &localpb.TransferOpened{
		Path: localpb.TransferPath_TRANSFER_PATH_LOCAL,
	}}}
}

func (s *directTestServer) runPair(pair *directTestPair) error {
	direct := !s.opts.forceFallback &&
		pair.sender.open.GetDirectTransport() && pair.receiver.open.GetDirectTransport()
	if direct || s.opts.handoffFail {
		for i := 0; i < 2; i++ {
			token := make([]byte, 32)
			if _, err := rand.Read(token); err != nil {
				return err
			}
			pair.tokens[i] = token
		}
		endpoint := s.path
		if s.opts.handoffFail {
			endpoint = "/nonexistent/peers-handoff"
		} else {
			s.mu.Lock()
			for i, half := range []*directTestHalf{pair.sender, pair.receiver} {
				role := "sender"
				if i == 1 {
					role = "receiver"
				}
				s.tokens[hex.EncodeToString(pair.tokens[i])] = &directTestToken{pair: pair, side: i}
				_ = half
				_ = role
			}
			s.mu.Unlock()
		}
		sendHandoff := func(half *directTestHalf, side int, role string) error {
			s.mu.Lock()
			s.handoffMessages++
			s.mu.Unlock()
			return half.stream.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Handoff{Handoff: &localpb.TransferHandoff{
				Endpoint: endpoint,
				Token:    append([]byte(nil), pair.tokens[side]...),
				OfferId:  half.open.GetOfferId(),
				AgentId:  half.open.GetAgentId(),
				Role:     role,
			}}})
		}
		if err := sendHandoff(pair.sender, 0, "sender"); err != nil {
			return err
		}
		if err := sendHandoff(pair.receiver, 1, "receiver"); err != nil {
			return err
		}
		if s.opts.handoffFail {
			if err := pair.sender.stream.Send(openedLocalDown()); err != nil {
				return err
			}
			if err := pair.receiver.stream.Send(openedLocalDown()); err != nil {
				return err
			}
			return s.splice(pair)
		}
		conns, err := s.awaitHandoffConns(pair)
		if err != nil {
			s.unregisterTokens(pair)
			return err
		}
		fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
		if err != nil {
			_ = conns[0].Close()
			_ = conns[1].Close()
			s.unregisterTokens(pair)
			return err
		}
		unix.CloseOnExec(fds[0])
		unix.CloseOnExec(fds[1])
		s.mu.Lock()
		badGrant := s.opts.badGrantOnce && !s.badGrantSent
		if badGrant {
			s.badGrantSent = true
		}
		s.mu.Unlock()
		sendGrant := sendTestHandoffGrant
		if badGrant {
			sendGrant = sendTestMalformedGrant
		}
		if err := sendGrant(conns[0], fds[0]); err != nil {
			_ = unix.Close(fds[0])
			_ = unix.Close(fds[1])
			_ = conns[0].Close()
			_ = conns[1].Close()
			s.unregisterTokens(pair)
			return err
		}
		if err := sendGrant(conns[1], fds[1]); err != nil {
			_ = unix.Close(fds[0])
			_ = unix.Close(fds[1])
			_ = conns[0].Close()
			_ = conns[1].Close()
			s.unregisterTokens(pair)
			return err
		}
		awaitTestHandoffAck(conns)
		_ = unix.Close(fds[0])
		_ = unix.Close(fds[1])
		_ = conns[0].Close()
		_ = conns[1].Close()
		s.unregisterTokens(pair)
		s.mu.Lock()
		s.handoffs++
		s.mu.Unlock()
		select {
		case <-s.endCh:
			return s.endErr
		case <-pair.sender.stream.Context().Done():
			select {
			case <-s.endCh:
				return s.endErr
			default:
				return nil
			}
		case <-pair.receiver.stream.Context().Done():
			select {
			case <-s.endCh:
				return s.endErr
			default:
				return nil
			}
		}
	}
	if err := pair.sender.stream.Send(openedLocalDown()); err != nil {
		return err
	}
	if err := pair.receiver.stream.Send(openedLocalDown()); err != nil {
		return err
	}
	return s.splice(pair)
}

// awaitTestHandoffAck keeps the test server's socketpair descriptors open
// until the adapters close their handoff connections after reading the grant,
// matching the Broker's receipt wait on macOS.
func awaitTestHandoffAck(conns [2]*net.UnixConn) {
	deadline := time.Now().Add(2 * time.Second)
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

func (s *directTestServer) awaitHandoffConns(pair *directTestPair) ([2]*net.UnixConn, error) {
	var conns [2]*net.UnixConn
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for i := 0; i < 2; i++ {
		select {
		case c := <-pair.conns[i]:
			conns[i] = c
		case <-timer.C:
			for j := 0; j < i; j++ {
				_ = conns[j].Close()
			}
			return conns, errors.New("direct test handoff did not connect")
		case <-pair.sender.stream.Context().Done():
			for j := 0; j < i; j++ {
				_ = conns[j].Close()
			}
			return conns, pair.sender.stream.Context().Err()
		case <-s.endCh:
			for j := 0; j < i; j++ {
				_ = conns[j].Close()
			}
			return conns, s.endErr
		}
	}
	return conns, nil
}

func (s *directTestServer) unregisterTokens(pair *directTestPair) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range pair.tokens {
		delete(s.tokens, hex.EncodeToString(pair.tokens[i]))
	}
}

func (s *directTestServer) splice(pair *directTestPair) error {
	s.mu.Lock()
	s.splices++
	s.mu.Unlock()
	type result struct {
		from int
		up   *localpb.TransferUp
		err  error
	}
	recv := make(chan result, 2)
	read := func(from int, stream localpb.Local_TransferServer) {
		for {
			up, err := stream.Recv()
			select {
			case recv <- result{from: from, up: up, err: err}:
			case <-stream.Context().Done():
				return
			}
			if err != nil {
				return
			}
		}
	}
	go read(0, pair.sender.stream)
	go read(1, pair.receiver.stream)
	for {
		select {
		case <-s.endCh:
			return s.endErr
		case <-pair.sender.stream.Context().Done():
			return nil
		case <-pair.receiver.stream.Context().Done():
			return nil
		case r := <-recv:
			if r.err != nil {
				return nil
			}
			rec := r.up.GetRecord()
			if rec == nil {
				continue
			}
			target := pair.receiver.stream
			if r.from == 1 {
				target = pair.sender.stream
			}
			if err := target.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: rec}}); err != nil {
				return err
			}
		}
	}
}

func readTestHandoffHello(conn net.Conn) (*localpb.DirectTransferHello, error) {
	var header [4]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(header[:])
	if length == 0 || length > directTransportMaxFrame {
		return nil, errors.New("handoff hello out of bounds")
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

func sendTestHandoffGrant(conn *net.UnixConn, fd int) error {
	body, err := proto.Marshal(&localpb.DirectTransferGrant{Ready: true})
	if err != nil {
		return err
	}
	frame := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(body)))
	copy(frame[4:], body)
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	oob := unix.UnixRights(fd)
	var sent int
	var sendErr error
	if err := raw.Write(func(s uintptr) bool {
		n, e := unix.SendmsgN(int(s), frame, oob, nil, 0)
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
	if sent < len(frame) {
		_, err = conn.Write(frame[sent:])
		return err
	}
	return nil
}

// sendTestMalformedGrant sends a grant frame carrying a descriptor but an
// unparseable body, so the adapter has received the descriptor when it fails
// locally.
func sendTestMalformedGrant(conn *net.UnixConn, fd int) error {
	frame := []byte{0, 0, 0, 1, 0xff}
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	oob := unix.UnixRights(fd)
	var sent int
	var sendErr error
	if err := raw.Write(func(s uintptr) bool {
		n, e := unix.SendmsgN(int(s), frame, oob, nil, 0)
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
	if sent < len(frame) {
		_, err = conn.Write(frame[sent:])
		return err
	}
	return nil
}

func TestDirectTransportGrantLocalFailureRetriesWithoutWaiting(t *testing.T) {
	s := newDirectTestServer(t, directTestOptions{badGrantOnce: true})
	p := newChannelPair(t, nil, peerstest.Handlers{Transfer: s.serve})
	started := time.Now()
	_, _, content := p.startChannelTransfer(t)
	p.awaitBoth(t)
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("the transfer took %s after a local grant failure, want an immediate retry without the fallback wait", elapsed)
	}
	got, err := os.ReadFile(p.bEng.Transfers().Incoming[0].LocalPath)
	if err != nil || !bytes.Equal(got, content) {
		t.Fatalf("received file differs after the grant retry: %v", err)
	}
	s.mu.Lock()
	handoffs := s.handoffs
	s.mu.Unlock()
	if handoffs < 2 {
		t.Fatalf("direct handoffs = %d, want a retry after the malformed grant", handoffs)
	}
}

func TestDirectTransportCompletes(t *testing.T) {
	s := newDirectTestServer(t, directTestOptions{})
	p := newChannelPair(t, nil, peerstest.Handlers{Transfer: s.serve})
	_, _, content := p.startChannelTransfer(t)
	p.awaitBoth(t)

	list := p.bEng.Transfers().Incoming
	if len(list) != 1 || list[0].State != StateCompleted || list[0].LocalPath == "" {
		t.Fatalf("incoming = %+v, want one completed transfer", list)
	}
	got, err := os.ReadFile(list[0].LocalPath)
	if err != nil {
		t.Fatalf("reading received file: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("received %d bytes with another digest, want %d", len(got), len(content))
	}
	s.mu.Lock()
	handoffs, splices := s.handoffs, s.splices
	s.mu.Unlock()
	if handoffs != 1 || splices != 0 {
		t.Fatalf("handoffs=%d splices=%d, want one direct handoff and no splice", handoffs, splices)
	}
	if records := p.sink.all(); len(records) != 0 {
		t.Fatalf("%d records crossed the Transfer stream, want none for direct transport", len(records))
	}
	progress := p.bLocal.recordedProgress()
	if len(progress) == 0 {
		t.Fatal("the direct-transport receiver reported no progress")
	}
	if last := progress[len(progress)-1]; last.VerifiedOffset != uint64(len(content)) || last.OfferId == "" {
		t.Fatalf("last progress = %+v, want %d bytes", last, len(content))
	}
	for _, report := range progress {
		if report.VerifiedOffset > uint64(len(content)) {
			t.Fatalf("progress offset %d beyond %d", report.VerifiedOffset, len(content))
		}
	}
}

func TestDirectTransportHandoffFailureFallsBack(t *testing.T) {
	s := newDirectTestServer(t, directTestOptions{handoffFail: true})
	p := newChannelPair(t, nil, peerstest.Handlers{Transfer: s.serve})
	_, _, content := p.startChannelTransfer(t)
	p.awaitBoth(t)
	got, err := os.ReadFile(p.bEng.Transfers().Incoming[0].LocalPath)
	if err != nil || !bytes.Equal(got, content) {
		t.Fatalf("received file differs: %v", err)
	}
	s.mu.Lock()
	msgs, handoffs, splices := s.handoffMessages, s.handoffs, s.splices
	s.mu.Unlock()
	if msgs != 2 || handoffs != 0 || splices != 1 {
		t.Fatalf("handoff messages=%d handoffs=%d splices=%d, want 2/0/1", msgs, handoffs, splices)
	}
	if len(p.sink.all()) == 0 {
		t.Fatal("no sealed records crossed the fallback Transfer stream")
	}
	if len(p.bLocal.recordedProgress()) != 0 {
		t.Fatal("a fallback splice reported direct progress")
	}
}

func TestDirectTransportFallbackWhenBrokerSplices(t *testing.T) {
	s := newDirectTestServer(t, directTestOptions{forceFallback: true})
	p := newChannelPair(t, nil, peerstest.Handlers{Transfer: s.serve})
	_, _, content := p.startChannelTransfer(t)
	p.awaitBoth(t)
	got, err := os.ReadFile(p.bEng.Transfers().Incoming[0].LocalPath)
	if err != nil || !bytes.Equal(got, content) {
		t.Fatalf("received file differs: %v", err)
	}
	s.mu.Lock()
	handoffs, splices := s.handoffs, s.splices
	s.mu.Unlock()
	if handoffs != 0 || splices != 1 {
		t.Fatalf("handoffs=%d splices=%d, want 0/1", handoffs, splices)
	}
}

func awaitTerminalEvent(t *testing.T, sink *reportSink) Event {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		select {
		case ev := <-sink.ch:
			if ev.Kind == KindAccepted || ev.Kind == KindOfferSent || ev.Kind == KindOffered {
				continue
			}
			return ev
		default:
			if time.Now().After(deadline) {
				var dump []string
				for _, ev := range sink.events() {
					dump = append(dump, ev.Kind.String()+" "+ev.Transfer.State.String()+" "+ev.Transfer.Reason)
				}
				t.Fatalf("no terminal event arrived; events: %v", dump)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
}

func TestDirectTransportCancelAndExpire(t *testing.T) {
	cases := []struct {
		name      string
		code      codes.Code
		wantState State
		wantKind  EventKind
	}{
		{"cancelled", codes.Canceled, StateCancelled, KindCancelled},
		{"expired", codes.DeadlineExceeded, StateExpired, KindExpired},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newDirectTestServer(t, directTestOptions{})
			p := newChannelPair(t, nil, peerstest.Handlers{Transfer: s.serve})
			entered := make(chan struct{})
			release := make(chan struct{})
			var once sync.Once
			afterDirectData = func(conn *channelConn, offset uint64) {
				if offset >= InlineMax {
					once.Do(func() {
						close(entered)
						<-release
					})
				}
			}
			t.Cleanup(func() { afterDirectData = nil })
			p.startChannelTransfer(t)
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("the direct receiver never reached data")
			}
			s.endAll(status.Error(tc.code, tc.name))
			time.Sleep(50 * time.Millisecond)
			close(release)
			aEv := awaitTerminalEvent(t, p.aSink)
			bEv := awaitTerminalEvent(t, p.bSink)
			if aEv.Kind != tc.wantKind || aEv.Transfer.State != tc.wantState {
				t.Fatalf("sender event = %v/%v, want %v/%v", aEv.Kind, aEv.Transfer.State, tc.wantKind, tc.wantState)
			}
			if bEv.Kind != tc.wantKind || bEv.Transfer.State != tc.wantState {
				t.Fatalf("receiver event = %v/%v, want %v/%v", bEv.Kind, bEv.Transfer.State, tc.wantKind, tc.wantState)
			}
		})
	}
}

func TestDirectTransportSocketDropResumes(t *testing.T) {
	s := newDirectTestServer(t, directTestOptions{})
	p := newChannelPair(t, nil, peerstest.Handlers{Transfer: s.serve})
	var once sync.Once
	afterDirectData = func(conn *channelConn, offset uint64) {
		if offset >= 65536 {
			once.Do(func() { conn.closeDirectSocket() })
		}
	}
	t.Cleanup(func() { afterDirectData = nil })
	_, _, content := p.startChannelTransfer(t)
	p.awaitBoth(t)
	got, err := os.ReadFile(p.bEng.Transfers().Incoming[0].LocalPath)
	if err != nil || !bytes.Equal(got, content) {
		t.Fatalf("received file differs after resume: %v", err)
	}
	s.mu.Lock()
	handoffs := s.handoffs
	s.mu.Unlock()
	if handoffs < 2 {
		t.Fatalf("direct handoffs = %d, want at least one resume attempt", handoffs)
	}
	progress := p.bLocal.recordedProgress()
	if len(progress) == 0 || progress[len(progress)-1].VerifiedOffset != uint64(len(content)) {
		t.Fatalf("progress after resume = %+v, want final %d", progress, len(content))
	}
}

func TestDirectTransportProgressErrorEndsTransfer(t *testing.T) {
	s := newDirectTestServer(t, directTestOptions{})
	p := newChannelPair(t, nil, peerstest.Handlers{Transfer: s.serve})
	var once sync.Once
	p.bLocal.setProgressFn(func(req *localpb.ReportFileProgressRequest) error {
		if req.VerifiedOffset == 0 {
			return nil
		}
		var err error
		once.Do(func() {
			err = status.Error(codes.Canceled, "cancelled")
			s.endAll(err)
		})
		if err != nil {
			return err
		}
		return status.Error(codes.Canceled, "cancelled")
	})
	p.startChannelTransfer(t)
	aEv := awaitTerminalEvent(t, p.aSink)
	bEv := awaitTerminalEvent(t, p.bSink)
	if aEv.Transfer.State != StateCancelled || bEv.Transfer.State != StateCancelled {
		t.Fatalf("events = %v/%v, want both cancelled", aEv.Transfer.State, bEv.Transfer.State)
	}
}

func TestDirectTransportFrameBounds(t *testing.T) {
	if _, err := directRecordFrame(nil); !errors.Is(err, errRecordTooLarge) {
		t.Fatalf("empty record error = %v, want errRecordTooLarge", err)
	}
	if _, err := directRecordFrame(make([]byte, MaxDataRecord+1)); !errors.Is(err, errRecordTooLarge) {
		t.Fatalf("oversize record error = %v, want errRecordTooLarge", err)
	}
	frame, err := directRecordFrame([]byte("abc"))
	if err != nil {
		t.Fatalf("directRecordFrame: %v", err)
	}
	if got := binary.BigEndian.Uint32(frame[:4]); got != 3 {
		t.Fatalf("frame length = %d, want 3", got)
	}
	c1, c2 := net.Pipe()
	defer func() { _ = c1.Close() }()
	defer func() { _ = c2.Close() }()
	go func() { _, _ = c2.Write(frame) }()
	got, err := readDirectFrame(c1)
	if err != nil || string(got) != "abc" {
		t.Fatalf("readDirectFrame = %q, %v; want abc", got, err)
	}
}

func unixSocketPairForTest(t *testing.T) (*net.UnixConn, *net.UnixConn) {
	t.Helper()
	path := peerstest.SocketPath(t)
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatalf("listen test unix socket: %v", err)
	}
	defer func() { _ = ln.Close() }()
	clientCh := make(chan *net.UnixConn, 1)
	clientErr := make(chan error, 1)
	go func() {
		c, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: path, Net: "unix"})
		if err != nil {
			clientErr <- err
			return
		}
		clientCh <- c
	}()
	server, err := ln.AcceptUnix()
	if err != nil {
		t.Fatalf("accept test unix socket: %v", err)
	}
	var client *net.UnixConn
	select {
	case client = <-clientCh:
	case err := <-clientErr:
		_ = server.Close()
		t.Fatalf("dial test unix socket: %v", err)
	case <-time.After(2 * time.Second):
		_ = server.Close()
		t.Fatal("dialing the test unix socket timed out")
	}
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	return client, server
}

func TestHandoffPeerUIDAllowed(t *testing.T) {
	client, _ := unixSocketPairForTest(t)
	old := directPeerUID
	t.Cleanup(func() { directPeerUID = old })
	own := uint32(os.Geteuid())
	cases := []struct {
		name string
		uid  uint32
		err  error
		want bool
	}{
		{"own uid", own, nil, true},
		{"root broker", 0, nil, true},
		{"other uid", own + 1, nil, false},
		{"credential error", own, errors.New("peercred unavailable"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			directPeerUID = func(*net.UnixConn) (uint32, error) { return tc.uid, tc.err }
			if got := handoffPeerUIDAllowed(client); got != tc.want {
				t.Fatalf("handoffPeerUIDAllowed = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestHandoffPeerUIDRefusedBeforeHello(t *testing.T) {
	path := peerstest.SocketPath(t)
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatalf("listen handoff test socket: %v", err)
	}
	defer func() { _ = ln.Close() }()
	serverRead := make(chan int, 1)
	go func() {
		conn, err := ln.AcceptUnix()
		if err != nil {
			serverRead <- -1
			return
		}
		defer func() { _ = conn.Close() }()
		_ = conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		buf := make([]byte, 64)
		n, _ := conn.Read(buf)
		serverRead <- n
	}()
	old := directPeerUID
	directPeerUID = func(*net.UnixConn) (uint32, error) { return uint32(os.Geteuid()) + 1, nil }
	t.Cleanup(func() { directPeerUID = old })
	token := make([]byte, 32)
	_, _ = rand.Read(token)
	h := &localpb.TransferHandoff{
		Endpoint: path, Token: token, OfferId: "offer-1", AgentId: "agent-1", Role: "sender",
	}
	direct, granted, err := (&Engine{}).clientDirectHandoff(context.Background(), h, "agent-1", "offer-1", "sender")
	if err == nil || granted || direct != nil {
		t.Fatalf("clientDirectHandoff = %v, %v, %v; want a refusal before hello", direct, granted, err)
	}
	if n := <-serverRead; n != 0 {
		t.Fatalf("the handoff server received %d bytes, want none before the peer uid check", n)
	}
}

func sendGrantFrame(t *testing.T, conn *net.UnixConn, fd int, prefix int, body []byte) {
	t.Helper()
	frame := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(body)))
	copy(frame[4:], body)
	if prefix <= 0 || prefix > len(frame) {
		prefix = len(frame)
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		t.Fatalf("SyscallConn: %v", err)
	}
	var sendErr error
	var sent int
	if err := raw.Write(func(s uintptr) bool {
		n, e := unix.SendmsgN(int(s), frame[:prefix], unix.UnixRights(fd), nil, 0)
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
		t.Fatalf("send grant prefix: %v", err)
	}
	if sendErr != nil {
		t.Fatalf("sendmsg grant prefix: %v", sendErr)
	}
	rest := frame[sent:]
	for len(rest) > 0 {
		n, err := conn.Write(rest)
		if err != nil {
			t.Fatalf("write grant remainder: %v", err)
		}
		rest = rest[n:]
	}
}

func sendRawBytesWithFD(t *testing.T, conn *net.UnixConn, data []byte, fd int) {
	t.Helper()
	raw, err := conn.SyscallConn()
	if err != nil {
		t.Fatalf("SyscallConn: %v", err)
	}
	var sendErr error
	if err := raw.Write(func(s uintptr) bool {
		_, e := unix.SendmsgN(int(s), data, unix.UnixRights(fd), nil, 0)
		if e == unix.EAGAIN || e == unix.EWOULDBLOCK {
			return false
		}
		if e != nil {
			sendErr = e
			return true
		}
		return true
	}); err != nil {
		t.Fatalf("sendmsg raw: %v", err)
	}
	if sendErr != nil {
		t.Fatalf("sendmsg raw: %v", sendErr)
	}
}

func TestRecvHandoffGrantFragmentedDelivery(t *testing.T) {
	client, server := unixSocketPairForTest(t)
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("socketpair: %v", err)
	}
	defer func() { _ = unix.Close(fds[1]) }()
	defer func() { _ = unix.Close(fds[0]) }()
	body, err := proto.Marshal(&localpb.DirectTransferGrant{Ready: true})
	if err != nil {
		t.Fatalf("marshal grant: %v", err)
	}
	frame := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(body)))
	copy(frame[4:], body)
	go func() {
		// The first recvmsg sees two header bytes with no descriptor; the
		// descriptor travels with the rest of the frame in a later recvmsg.
		if _, err := server.Write(frame[:2]); err != nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
		sendRawBytesWithFD(t, server, frame[2:], fds[0])
	}()
	direct, granted, err := recvHandoffGrant(client)
	if err != nil || !granted || direct == nil {
		t.Fatalf("recvHandoffGrant = %v, %v, %v; want a granted socket", direct, granted, err)
	}
	if _, err := direct.Write([]byte("x")); err != nil {
		t.Fatalf("writing through the received descriptor: %v", err)
	}
	buf := make([]byte, 1)
	if _, err := unix.Read(fds[1], buf); err != nil || string(buf) != "x" {
		t.Fatalf("reading the peer of the received descriptor = %q, %v; want x", buf, err)
	}
	_ = direct.Close()
	_ = server.Close()
}

func TestRecvHandoffGrantMalformedAfterFDIsGranted(t *testing.T) {
	for _, tc := range []struct {
		name  string
		raw   []byte
		close bool
	}{
		{"zero header", []byte{0, 0, 0, 0}, false},
		{"overlong header", []byte{0, 0, 0x10, 0x01}, false},
		{"truncated body", []byte{0, 0, 0, 5, 0xff}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, server := unixSocketPairForTest(t)
			fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
			if err != nil {
				t.Fatalf("socketpair: %v", err)
			}
			defer func() { _ = unix.Close(fds[1]) }()
			defer func() { _ = unix.Close(fds[0]) }()
			go func() {
				sendRawBytesWithFD(t, server, tc.raw, fds[0])
				if tc.close {
					_ = server.Close()
				}
			}()
			direct, granted, err := recvHandoffGrant(client)
			if err == nil || !granted || direct != nil {
				t.Fatalf("recvHandoffGrant = %v, %v, %v; want granted true with a local error", direct, granted, err)
			}
			_ = server.Close()
		})
	}
}

func TestRecvHandoffGrantTimeoutAfterFDIsGranted(t *testing.T) {
	client, server := unixSocketPairForTest(t)
	defer func() { _ = server.Close() }()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("socketpair: %v", err)
	}
	defer func() { _ = unix.Close(fds[1]) }()
	defer func() { _ = unix.Close(fds[0]) }()
	sendRawBytesWithFD(t, server, []byte{0, 0, 0, 100, 0x08}, fds[0])
	if err := client.SetDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	started := time.Now()
	direct, granted, err := recvHandoffGrant(client)
	if err == nil || !granted || direct != nil {
		t.Fatalf("recvHandoffGrant = %v, %v, %v; want granted true with a timeout error", direct, granted, err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("recvHandoffGrant waited %s, want the deadline bound", elapsed)
	}
}

func TestRecvHandoffGrantLocalFailureAfterGrantIsGranted(t *testing.T) {
	client, server := unixSocketPairForTest(t)
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("socketpair: %v", err)
	}
	defer func() { _ = unix.Close(fds[1]) }()
	defer func() { _ = unix.Close(fds[0]) }()
	body := []byte{0xff}
	go func() {
		sendGrantFrame(t, server, fds[0], 0, body)
	}()
	direct, granted, err := recvHandoffGrant(client)
	if err == nil || !granted || direct != nil {
		t.Fatalf("recvHandoffGrant = %v, %v, %v; want granted true and a local error", direct, granted, err)
	}
	_ = server.Close()
}

type stalledTransferStream struct {
	localpb.Local_TransferClient
	recv func() (*localpb.TransferDown, error)
}

func (s *stalledTransferStream) Recv() (*localpb.TransferDown, error) { return s.recv() }

func TestRecvHandoffAnswerBounded(t *testing.T) {
	old := handoffAnswerTimeout
	handoffAnswerTimeout = 30 * time.Millisecond
	t.Cleanup(func() { handoffAnswerTimeout = old })
	stream := &stalledTransferStream{recv: func() (*localpb.TransferDown, error) {
		time.Sleep(time.Second)
		return nil, nil
	}}
	started := time.Now()
	_, err := recvHandoffAnswer(context.Background(), stream)
	if err == nil || status.Code(err) != codes.Unavailable {
		t.Fatalf("recvHandoffAnswer = %v, want an Unavailable timeout", err)
	}
	if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
		t.Fatalf("recvHandoffAnswer waited %s, want the bounded timeout", elapsed)
	}
}
