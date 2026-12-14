package peers

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

var (
	sdkSenderUnique   = peerstest.UniqueAddress("alice", "sdk-sender")
	sdkReceiverUnique = peerstest.UniqueAddress("bob", "sdk-receiver")
)

// eventRecorder is a Handler that records file events and optionally accepts
// each incoming offer.
type eventRecorder struct {
	ch         chan FileEvent
	autoAccept func(offerID string)
}

func newEventRecorder() *eventRecorder {
	return &eventRecorder{ch: make(chan FileEvent, 32)}
}

func (h *eventRecorder) Deliver(context.Context, Message) Outcome { return Accepted }

func (h *eventRecorder) HandleFile(_ context.Context, e FileEvent) {
	select {
	case h.ch <- e:
	default:
	}
	if e.Kind == FileOffered && h.autoAccept != nil {
		go h.autoAccept(e.Transfer.OfferID)
	}
}

func (h *eventRecorder) next(t *testing.T) FileEvent {
	t.Helper()
	select {
	case e := <-h.ch:
		return e
	case <-time.After(10 * time.Second):
		t.Fatal("file event did not arrive")
		return FileEvent{}
	}
}

// nextKind waits for the next event of kind. A FileOfferSent may precede it: a
// decline that reaches the engine while the offer's send is still in flight
// ends the transfer before that send can report offer_sent, so the engine may
// report the decline alone.
func (h *eventRecorder) nextKind(t *testing.T, kind FileEventKind) FileEvent {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		select {
		case e := <-h.ch:
			if e.Kind == kind {
				return e
			}
			if e.Kind != FileOfferSent {
				t.Fatalf("file event = %v, want %v", e.Kind, kind)
			}
		case <-deadline:
			t.Fatalf("file event %v did not arrive", kind)
			return FileEvent{}
		}
	}
}

type sdkFixture struct {
	s              *peerstest.Server
	client         *Client
	sender         *Agent
	receiver       *Agent
	senderEvents   *eventRecorder
	receiverEvents *eventRecorder
	receiveDir     string
}

// newSDKFixture starts a peerstest server and registers a sender and a
// receiver. When receiverHandlesFiles is true the receiver's Handler implements
// FileHandler and, with accept, accepts each incoming offer.
func newSDKFixture(t *testing.T, receiverHandlesFiles, accept bool) *sdkFixture {
	t.Helper()
	return newSDKFixtureTools(t, receiverHandlesFiles, accept, "")
}

// newSDKFixtureTools is newSDKFixture with the receiver's AgentOptions.FileNoticeTools.
func newSDKFixtureTools(t *testing.T, receiverHandlesFiles, accept bool, receiverTools string) *sdkFixture {
	t.Helper()
	path := peerstest.SocketPath(t)
	route := peerstest.NewFileRoute()
	policy := peerstest.DefaultFilePolicy()
	// No list entry matches the test's own temporary root, which may sit under
	// a path a default component such as .claude would refuse.
	policy.NoWriteDirs = nil
	policy.NeverSend = nil
	policy.ReceiveDir = filepath.Join(t.TempDir(), "inbox")
	s := peerstest.Start(t, path, peerstest.Handlers{
		Send:            route.Send,
		GetFilePolicy:   peerstest.FilePolicyAnswer(policy),
		ReportFileEvent: peerstest.FileEventAnswer(),
	})
	conn := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: path, Kind: localclient.KindUser},
	})
	c := NewClient(ClientOptions{Connector: conn, Logger: slog.New(slog.DiscardHandler)})
	t.Cleanup(func() { _ = c.Close() })

	senderEvents := newEventRecorder()
	sender := register(t, c, AgentOptions{Name: "alice", StableID: "sdk-sender"}, senderEvents)
	senderConn := nextAgent(t, s)
	if err := senderConn.CompleteAt("id-a", sdkSenderUnique, true); err != nil {
		t.Fatalf("Complete sender: %v", err)
	}
	route.Attach(senderConn, "id-a", sdkSenderUnique)
	waitRegisteredNow(t, sender)

	var receiver *Agent
	var receiverEvents *eventRecorder
	if receiverHandlesFiles {
		receiverEvents = newEventRecorder()
		if accept {
			receiverEvents.autoAccept = func(offerID string) {
				_, _ = receiver.AcceptFile(context.Background(), offerID)
			}
		}
		receiver = register(t, c, AgentOptions{Name: "bob", StableID: "sdk-receiver", FileNoticeTools: receiverTools}, receiverEvents)
	} else {
		receiver = register(t, c, AgentOptions{Name: "bob", StableID: "sdk-receiver"}, &testHandler{})
	}
	receiverConn := nextAgent(t, s)
	if err := receiverConn.CompleteAt("id-b", sdkReceiverUnique, true); err != nil {
		t.Fatalf("Complete receiver: %v", err)
	}
	route.Attach(receiverConn, "id-b", sdkReceiverUnique)
	waitRegisteredNow(t, receiver)

	return &sdkFixture{
		s:              s,
		client:         c,
		sender:         sender,
		receiver:       receiver,
		senderEvents:   senderEvents,
		receiverEvents: receiverEvents,
		receiveDir:     policy.GetReceiveDir(),
	}
}

func waitRegisteredNow(t *testing.T, a *Agent) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := a.WaitRegistered(ctx); err != nil {
		t.Fatalf("WaitRegistered: %v", err)
	}
}

func writeSDKFile(t *testing.T, size int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "report.txt")
	content := make([]byte, size)
	for i := range content {
		content[i] = byte('A' + i%26)
	}
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatalf("writing the source: %v", err)
	}
	return path
}

// collectKinds reads n events and returns their kinds.
func collectKinds(t *testing.T, h *eventRecorder, n int) []FileEventKind {
	t.Helper()
	kinds := make([]FileEventKind, 0, n)
	for i := 0; i < n; i++ {
		kinds = append(kinds, h.next(t).Kind)
	}
	return kinds
}

func TestSDKInlineTransfer(t *testing.T) {
	f := newSDKFixture(t, true, true)
	path := writeSDKFile(t, 4096)
	want, _ := os.ReadFile(path)

	offer, err := f.sender.SendFile(context.Background(), sdkReceiverUnique, path, FileOptions{Note: "please"})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if offer.State != TransferHashing {
		t.Errorf("state = %v, want hashing", offer.State)
	}
	if offer.Delivery != "inline" {
		t.Errorf("delivery = %q, want inline", offer.Delivery)
	}

	senderKinds := collectKinds(t, f.senderEvents, 3)
	wantSender := []FileEventKind{FileOfferSent, FileAccepted, FileCompleted}
	if !equalKinds(senderKinds, wantSender) {
		t.Errorf("sender events = %v, want %v", senderKinds, wantSender)
	}

	offered := f.receiverEvents.next(t)
	if offered.Kind != FileOffered {
		t.Fatalf("receiver first event = %v, want offered", offered.Kind)
	}
	if offered.Notice == "" || !strings.Contains(offered.Notice, "unverified") {
		t.Errorf("offer notice = %q, want the unverified clause", offered.Notice)
	}
	if !strings.Contains(offered.Notice, "AcceptFile and DeclineFile") {
		t.Errorf("offer notice = %q, want the default tools phrase", offered.Notice)
	}
	if offered.Transfer.Delivery != "inline" {
		t.Errorf("offered transfer Delivery = %q, want inline", offered.Transfer.Delivery)
	}
	received := f.receiverEvents.next(t)
	if received.Kind != FileReceived {
		t.Fatalf("receiver second event = %v, want received", received.Kind)
	}

	incoming := f.receiver.Transfers().Incoming
	if len(incoming) != 1 || incoming[0].State != TransferCompleted || incoming[0].LocalPath == "" {
		t.Fatalf("receiver transfers = %+v", incoming)
	}
	if incoming[0].Ended.IsZero() {
		t.Error("completed receiver transfer Ended is zero, want the terminal time")
	}
	got, err := os.ReadFile(incoming[0].LocalPath)
	if err != nil {
		t.Fatalf("reading the received file: %v", err)
	}
	if string(got) != string(want) {
		t.Errorf("received content differs from the source")
	}
	outgoing := f.sender.Transfers().Outgoing
	if len(outgoing) != 1 || outgoing[0].State != TransferCompleted {
		t.Fatalf("sender transfers = %+v", outgoing)
	}
	if outgoing[0].Ended.IsZero() {
		t.Error("completed sender transfer Ended is zero, want the terminal time")
	}
}

func TestSDKOfferWithoutFileHandlerDeclined(t *testing.T) {
	f := newSDKFixture(t, false, false)
	path := writeSDKFile(t, 8)
	if _, err := f.sender.SendFile(context.Background(), sdkReceiverUnique, path, FileOptions{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	// declined not_supported, which may arrive without a preceding offer_sent.
	dec := f.senderEvents.nextKind(t, FileDeclined)
	if dec.Kind != FileDeclined || dec.Transfer.Reason != "not_supported" {
		t.Fatalf("sender event = %v/%q, want declined/not_supported", dec.Kind, dec.Transfer.Reason)
	}
	if n := len(f.receiver.Transfers().Incoming); n != 0 {
		t.Errorf("receiver listed %d offers, want none", n)
	}
}

func TestSDKNeverSendRefuses(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{
		GetFilePolicy: peerstest.FilePolicyAnswer(peerstest.DefaultFilePolicy()),
	})
	conn := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: path, Kind: localclient.KindUser},
	})
	c := NewClient(ClientOptions{Connector: conn, Logger: slog.New(slog.DiscardHandler), NeverSend: []string{filepath.Dir(path)}})
	t.Cleanup(func() { _ = c.Close() })

	a := register(t, c, AgentOptions{Name: "alice", StableID: "never-send"}, &testHandler{})
	ac := nextAgent(t, s)
	if err := ac.CompleteAt("id-a", peerstest.UniqueAddress("alice", "never-send"), true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	waitRegisteredNow(t, a)

	src := filepath.Join(filepath.Dir(path), "x.txt")
	if err := os.WriteFile(src, []byte("x"), 0o600); err != nil {
		t.Fatalf("writing the source: %v", err)
	}
	_, err := a.SendFile(context.Background(), "bob@hostB", src, FileOptions{})
	if err == nil {
		t.Fatal("SendFile succeeded under a never-send entry")
	}
	if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "never-send entry") {
		t.Errorf("error = %v, want invalid_argument naming the never-send entry", err)
	}
}

func TestSDKFileMethodsNeedRegistration(t *testing.T) {
	// A connector to a socket with no server keeps the agent Connecting.
	conn := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: filepath.Join(t.TempDir(), "absent.sock"), Kind: localclient.KindUser},
	})
	c := NewClient(ClientOptions{Connector: conn, Logger: slog.New(slog.DiscardHandler)})
	t.Cleanup(func() { _ = c.Close() })
	h := newEventRecorder()
	a, err := c.Register(AgentOptions{Name: "alice", StableID: "not-registered"}, h)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}

	if _, err := a.SendFile(context.Background(), "bob@hostB", "/x", FileOptions{}); !errors.Is(err, ErrNotRegistered) {
		t.Errorf("SendFile error = %v, want ErrNotRegistered", err)
	}
	if _, err := a.AcceptFile(context.Background(), "id"); !errors.Is(err, ErrNotRegistered) {
		t.Errorf("AcceptFile error = %v, want ErrNotRegistered", err)
	}
	if err := a.DeclineFile(context.Background(), "id", ""); !errors.Is(err, ErrNotRegistered) {
		t.Errorf("DeclineFile error = %v, want ErrNotRegistered", err)
	}
	if err := a.CancelTransfer(context.Background(), "id"); !errors.Is(err, ErrNotRegistered) {
		t.Errorf("CancelTransfer error = %v, want ErrNotRegistered", err)
	}
	if list := a.Transfers(); len(list.Incoming) != 0 || len(list.Outgoing) != 0 {
		t.Errorf("Transfers = %+v, want empty", list)
	}
}

func equalKinds(a, b []FileEventKind) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestFileEventKindValuesAndWords checks each kind's value and lowercase word,
// and that zero and an undefined value still render.
func TestFileEventKindValuesAndWords(t *testing.T) {
	cases := []struct {
		kind FileEventKind
		word string
	}{
		{FileOffered, "offered"},
		{FileOfferSent, "offer_sent"},
		{FileAccepted, "accepted"},
		{FileDeclined, "declined"},
		{FileReceived, "received"},
		{FileCompleted, "completed"},
		{FileFailed, "failed"},
		{FileCancelled, "cancelled"},
		{FileExpired, "expired"},
	}
	for i, tc := range cases {
		if got, want := int(tc.kind), i+1; got != want {
			t.Errorf("%s value = %d, want %d", tc.word, got, want)
		}
		if got := tc.kind.String(); got != tc.word {
			t.Errorf("%d.String() = %q, want %q", int(tc.kind), got, tc.word)
		}
	}
	if got := FileEventKind(0).String(); got != "unknown" {
		t.Errorf("zero kind renders as %q, want %q", got, "unknown")
	}
	if got := FileEventKind(99).String(); got != "99" {
		t.Errorf("undefined kind renders as %q, want %q", got, "99")
	}
}

// TestTransferStateValuesAndWords checks each state's value and lowercase word,
// and that zero and an undefined value still render.
func TestTransferStateValuesAndWords(t *testing.T) {
	cases := []struct {
		state TransferState
		word  string
	}{
		{TransferHashing, "hashing"},
		{TransferOffered, "offered"},
		{TransferAccepted, "accepted"},
		{TransferTransferring, "transferring"},
		{TransferCompleted, "completed"},
		{TransferFailed, "failed"},
		{TransferDeclined, "declined"},
		{TransferCancelled, "cancelled"},
		{TransferExpired, "expired"},
	}
	for i, tc := range cases {
		if got, want := int(tc.state), i+1; got != want {
			t.Errorf("%s value = %d, want %d", tc.word, got, want)
		}
		if got := tc.state.String(); got != tc.word {
			t.Errorf("%d.String() = %q, want %q", int(tc.state), got, tc.word)
		}
	}
	if got := TransferState(0).String(); got != "unknown" {
		t.Errorf("zero state renders as %q, want %q", got, "unknown")
	}
	if got := TransferState(99).String(); got != "99" {
		t.Errorf("undefined state renders as %q, want %q", got, "99")
	}
}

// TestFileTransferTypesShape checks that the declared types carry the members
// the contract fixes.
func TestFileTransferTypesShape(t *testing.T) {
	var _ FileHandler = fileHandlerFunc(nil)
	offer := FileOffer{OfferID: "id", Delivery: "inline", Size: 3, State: TransferHashing}
	if offer.OfferID != "id" || offer.Delivery != "inline" || offer.Size != 3 || offer.State != TransferHashing {
		t.Fatalf("FileOffer members = %+v", offer)
	}
	tr := Transfer{
		OfferID: "id", Peer: "p", Name: "n", SHA256: "s", Reason: "r", LocalPath: "/l",
		Incoming: true, Size: 1, Bytes: 1, State: TransferCompleted, SecurityWarning: true,
	}
	if tr.OfferID != "id" || tr.Peer != "p" || tr.Name != "n" || tr.SHA256 != "s" ||
		tr.Reason != "r" || tr.LocalPath != "/l" || !tr.Incoming || tr.Size != 1 ||
		tr.Bytes != 1 || tr.State != TransferCompleted || !tr.SecurityWarning {
		t.Fatalf("Transfer members = %+v", tr)
	}
	list := TransferList{Incoming: []Transfer{tr}, Outgoing: nil}
	if len(list.Incoming) != 1 || list.Outgoing != nil {
		t.Fatalf("TransferList members = %+v", list)
	}
}

type fileHandlerFunc func(context.Context, FileEvent)

func (f fileHandlerFunc) HandleFile(ctx context.Context, e FileEvent) {
	if f != nil {
		f(ctx, e)
	}
}

func assertFileError(t *testing.T, err error, sentinel error, code Code) {
	t.Helper()
	if !errors.Is(err, sentinel) {
		t.Errorf("error = %v, want one matching %v", err, sentinel)
	}
	var pe *Error
	if !errors.As(err, &pe) {
		t.Errorf("error %v is not a *peers.Error", err)
	} else if pe.Code != code {
		t.Errorf("error code = %v, want %v", pe.Code, code)
	}
}

func TestSDKErrorMapping(t *testing.T) {
	f := newSDKFixture(t, true, false)
	missing := "00000000-0000-4000-8000-000000000000"
	if _, err := f.receiver.AcceptFile(context.Background(), missing); err != nil {
		assertFileError(t, err, ErrNotFound, CodeNotFound)
	} else {
		t.Fatal("AcceptFile with an unknown id succeeded")
	}
	if err := f.receiver.DeclineFile(context.Background(), missing, ""); err != nil {
		assertFileError(t, err, ErrNotFound, CodeNotFound)
	} else {
		t.Fatal("DeclineFile with an unknown id succeeded")
	}
	if err := f.receiver.CancelTransfer(context.Background(), missing); err != nil {
		assertFileError(t, err, ErrNotFound, CodeNotFound)
	} else {
		t.Fatal("CancelTransfer with an unknown id succeeded")
	}
	absent := filepath.Join(t.TempDir(), "missing")
	if _, err := f.sender.SendFile(context.Background(), sdkReceiverUnique, absent, FileOptions{}); err != nil {
		assertFileError(t, err, ErrInvalidArgument, CodeInvalidArgument)
	} else {
		t.Fatal("SendFile of a missing file succeeded")
	}
}

func TestSDKOfferSentNoticeHasExpires(t *testing.T) {
	f := newSDKFixture(t, true, true)
	path := writeSDKFile(t, 64)
	if _, err := f.sender.SendFile(context.Background(), sdkReceiverUnique, path, FileOptions{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	ev := f.senderEvents.next(t)
	if ev.Kind != FileOfferSent {
		t.Fatalf("report = %v, want offer_sent", ev.Kind)
	}
	if !strings.Contains(ev.Notice, `"expires":`) {
		t.Errorf("offer-sent notice has no expiry: %q", ev.Notice)
	}
}

func TestSDKDeclineFile(t *testing.T) {
	f := newSDKFixture(t, true, false)
	path := writeSDKFile(t, 8)
	if _, err := f.sender.SendFile(context.Background(), sdkReceiverUnique, path, FileOptions{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	offered := f.receiverEvents.next(t)
	if offered.Kind != FileOffered {
		t.Fatalf("receiver report = %v, want offered", offered.Kind)
	}
	if err := f.receiver.DeclineFile(context.Background(), offered.Transfer.OfferID, "no thanks"); err != nil {
		t.Fatalf("DeclineFile: %v", err)
	}
	dec := f.senderEvents.nextKind(t, FileDeclined)
	if dec.Kind != FileDeclined || dec.Transfer.Reason != "declined" {
		t.Fatalf("sender report = %v/%q, want declined/declined", dec.Kind, dec.Transfer.Reason)
	}
	if got := f.receiver.Transfers().Incoming[0]; got.State != TransferDeclined || got.Reason != "declined" {
		t.Errorf("receiver transfer = %+v, want declined with reason", got)
	}
}

func TestSDKCancelTransfer(t *testing.T) {
	f := newSDKFixture(t, true, false)
	path := writeSDKFile(t, 8)
	offer, err := f.sender.SendFile(context.Background(), sdkReceiverUnique, path, FileOptions{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if ev := f.receiverEvents.next(t); ev.Kind != FileOffered {
		t.Fatalf("receiver report = %v, want offered", ev.Kind)
	}
	_ = f.senderEvents.next(t) // offer_sent
	if err := f.sender.CancelTransfer(context.Background(), offer.OfferID); err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
	if ev := f.receiverEvents.next(t); ev.Kind != FileCancelled {
		t.Fatalf("receiver report = %v, want cancelled", ev.Kind)
	}
	if got := f.receiver.Transfers().Incoming[0].State; got != TransferCancelled {
		t.Errorf("receiver state = %v, want cancelled", got)
	}
}

// closingHandler closes its agent from inside HandleFile.
type closingHandler struct {
	a         *Agent
	inHandler chan struct{}
	release   chan struct{}
	done      chan struct{}
	once      sync.Once
}

func (h *closingHandler) Deliver(context.Context, Message) Outcome { return Accepted }
func (h *closingHandler) HandleFile(context.Context, FileEvent) {
	h.once.Do(func() {
		close(h.inHandler)
		<-h.release
		h.a.Close()
		close(h.done)
	})
}

func TestSDKCloseFromFileHandler(t *testing.T) {
	cases := []struct {
		name     string
		external bool
	}{
		{"handler_only", false},
		{"external_in_progress", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			route := peerstest.NewFileRoute()
			policy := peerstest.DefaultFilePolicy()
			policy.NoWriteDirs = nil
			policy.NeverSend = nil
			policy.ReceiveDir = filepath.Join(t.TempDir(), "inbox")
			s := peerstest.Start(t, path, peerstest.Handlers{
				Send: route.Send, GetFilePolicy: peerstest.FilePolicyAnswer(policy), ReportFileEvent: peerstest.FileEventAnswer(),
			})
			conn := localclient.NewConnectorWith(localclient.ConnectorOptions{Target: &localclient.Target{Path: path, Kind: localclient.KindUser}})
			c := NewClient(ClientOptions{Connector: conn, Logger: slog.New(slog.DiscardHandler)})
			t.Cleanup(func() { _ = c.Close() })

			senderH := newEventRecorder()
			sender := register(t, c, AgentOptions{Name: "alice", StableID: "close-sender"}, senderH)
			sc := nextAgent(t, s)
			if err := sc.CompleteAt("id-a", sdkSenderUnique, true); err != nil {
				t.Fatalf("Complete sender: %v", err)
			}
			route.Attach(sc, "id-a", sdkSenderUnique)
			waitRegisteredNow(t, sender)

			h := &closingHandler{inHandler: make(chan struct{}), release: make(chan struct{}), done: make(chan struct{})}
			receiver := register(t, c, AgentOptions{Name: "bob", StableID: "close-receiver"}, h)
			h.a = receiver
			rc := nextAgent(t, s)
			if err := rc.CompleteAt("id-b", sdkReceiverUnique, true); err != nil {
				t.Fatalf("Complete receiver: %v", err)
			}
			route.Attach(rc, "id-b", sdkReceiverUnique)
			waitRegisteredNow(t, receiver)

			src := writeSDKFile(t, 8)
			if _, err := sender.SendFile(context.Background(), sdkReceiverUnique, src, FileOptions{}); err != nil {
				t.Fatalf("SendFile: %v", err)
			}
			<-h.inHandler
			var externalDone chan struct{}
			if tc.external {
				// An external Close is in progress and waits for the report
				// goroutine; the handler's Close must then return at once.
				externalDone = make(chan struct{})
				go func() {
					receiver.Close()
					close(externalDone)
				}()
				time.Sleep(100 * time.Millisecond)
			}
			close(h.release)
			select {
			case <-h.done:
			case <-time.After(5 * time.Second):
				t.Fatal("Close called from HandleFile did not return")
			}
			if externalDone != nil {
				select {
				case <-externalDone:
				case <-time.After(5 * time.Second):
					t.Fatal("the external Close did not return")
				}
			}
		})
	}
}

func TestSDKFileNoticeTools(t *testing.T) {
	const tools = "accept_file_custom and decline_file_custom"
	f := newSDKFixtureTools(t, true, true, tools)
	path := writeSDKFile(t, 16)
	if _, err := f.sender.SendFile(context.Background(), sdkReceiverUnique, path, FileOptions{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if ev := f.senderEvents.next(t); ev.Kind != FileOfferSent || ev.Transfer.Delivery != "inline" {
		t.Fatalf("sender report = %v/%q, want offer_sent with inline delivery", ev.Kind, ev.Transfer.Delivery)
	}
	offered := f.receiverEvents.next(t)
	if offered.Kind != FileOffered {
		t.Fatalf("receiver report = %v, want offered", offered.Kind)
	}
	if !strings.Contains(offered.Notice, tools) {
		t.Errorf("offer notice = %q, want FileNoticeTools %q", offered.Notice, tools)
	}
}

// newFileCloseFixture starts a server with a sender and a receiver whose
// Handler is h, each registered and attached to a FileRoute.
func newFileCloseFixture(t *testing.T, h Handler) (sender, receiver *Agent) {
	t.Helper()
	path := peerstest.SocketPath(t)
	route := peerstest.NewFileRoute()
	policy := peerstest.DefaultFilePolicy()
	policy.NoWriteDirs = nil
	policy.NeverSend = nil
	policy.ReceiveDir = filepath.Join(t.TempDir(), "inbox")
	s := peerstest.Start(t, path, peerstest.Handlers{
		Send: route.Send, GetFilePolicy: peerstest.FilePolicyAnswer(policy), ReportFileEvent: peerstest.FileEventAnswer(),
	})
	conn := localclient.NewConnectorWith(localclient.ConnectorOptions{Target: &localclient.Target{Path: path, Kind: localclient.KindUser}})
	c := NewClient(ClientOptions{Connector: conn, Logger: slog.New(slog.DiscardHandler)})
	t.Cleanup(func() { _ = c.Close() })

	sender = register(t, c, AgentOptions{Name: "alice", StableID: "close-sender"}, newEventRecorder())
	sc := nextAgent(t, s)
	if err := sc.CompleteAt("id-a", sdkSenderUnique, true); err != nil {
		t.Fatalf("Complete sender: %v", err)
	}
	route.Attach(sc, "id-a", sdkSenderUnique)
	waitRegisteredNow(t, sender)

	receiver = register(t, c, AgentOptions{Name: "bob", StableID: "close-receiver"}, h)
	rc := nextAgent(t, s)
	if err := rc.CompleteAt("id-b", sdkReceiverUnique, true); err != nil {
		t.Fatalf("Complete receiver: %v", err)
	}
	route.Attach(rc, "id-b", sdkReceiverUnique)
	waitRegisteredNow(t, receiver)
	return sender, receiver
}

// blockNoCloseHandler blocks in HandleFile and never calls Close.
type blockNoCloseHandler struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (h *blockNoCloseHandler) Deliver(context.Context, Message) Outcome { return Accepted }
func (h *blockNoCloseHandler) HandleFile(context.Context, FileEvent) {
	h.once.Do(func() {
		close(h.entered)
		<-h.release
	})
}

// closeThenBlockHandler closes its agent in HandleFile and then blocks there.
type closeThenBlockHandler struct {
	a       *Agent
	closed  chan struct{}
	release chan struct{}
	once    sync.Once
}

func (h *closeThenBlockHandler) Deliver(context.Context, Message) Outcome { return Accepted }
func (h *closeThenBlockHandler) HandleFile(context.Context, FileEvent) {
	h.once.Do(func() {
		h.a.Close()
		close(h.closed)
		<-h.release
	})
}

func TestSecondCloseWaitsWhileHandlerRuns(t *testing.T) {
	h := &blockNoCloseHandler{entered: make(chan struct{}), release: make(chan struct{})}
	sender, receiver := newFileCloseFixture(t, h)
	src := writeSDKFile(t, 8)
	if _, err := sender.SendFile(context.Background(), sdkReceiverUnique, src, FileOptions{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	<-h.entered

	firstDone := make(chan struct{})
	go func() {
		receiver.Close()
		close(firstDone)
	}()
	time.Sleep(100 * time.Millisecond)
	secondDone := make(chan struct{})
	go func() {
		receiver.Close()
		close(secondDone)
	}()
	time.Sleep(100 * time.Millisecond)
	select {
	case <-secondDone:
		t.Fatal("a second Close returned while HandleFile was still running")
	default:
	}

	close(h.release)
	select {
	case <-firstDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the first Close did not return")
	}
	select {
	case <-secondDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the second Close did not return")
	}
}

func TestExternalCloseWaitsForReportGoroutine(t *testing.T) {
	h := &closeThenBlockHandler{closed: make(chan struct{}), release: make(chan struct{})}
	sender, receiver := newFileCloseFixture(t, h)
	h.a = receiver
	src := writeSDKFile(t, 8)
	if _, err := sender.SendFile(context.Background(), sdkReceiverUnique, src, FileOptions{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	// The handler's Close returned inside HandleFile; the report goroutine still
	// runs there. A concurrent external Close must wait for it to exit.
	<-h.closed
	externalDone := make(chan struct{})
	go func() {
		receiver.Close()
		close(externalDone)
	}()
	time.Sleep(100 * time.Millisecond)
	select {
	case <-externalDone:
		t.Fatal("an external Close returned while the report goroutine still ran")
	default:
	}
	close(h.release)
	select {
	case <-externalDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the external Close did not return")
	}
}
