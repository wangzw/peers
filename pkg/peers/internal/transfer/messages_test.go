package transfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"golang.org/x/sys/unix"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// fakeLocal is a LocalClient whose file RPCs a test scripts; every other method
// is the nil embedded interface and must not be called.
type fakeLocal struct {
	localpb.LocalClient

	mu         sync.Mutex
	sends      []*localpb.SendRequest
	sendCtxs   []context.Context
	reports    []*localpb.FileEventRequest
	progress   []*localpb.ReportFileProgressRequest
	sendFn     func(*localpb.SendRequest) error
	ctxFn      func(context.Context, *localpb.SendRequest) error
	policyFn   func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error)
	progressFn func(*localpb.ReportFileProgressRequest) error

	transferClient localpb.LocalClient
	recordSink     *recordSink
}

func (f *fakeLocal) Transfer(ctx context.Context, opts ...grpc.CallOption) (localpb.Local_TransferClient, error) {
	f.mu.Lock()
	real := f.transferClient
	sink := f.recordSink
	f.mu.Unlock()
	if real == nil {
		return nil, status.Error(codes.Unimplemented, "transfer unavailable")
	}
	stream, err := real.Transfer(ctx, opts...)
	if err != nil {
		return nil, err
	}
	if sink == nil {
		return stream, nil
	}
	return &recordingStream{Local_TransferClient: stream, sink: sink}, nil
}

func (f *fakeLocal) Send(ctx context.Context, req *localpb.SendRequest, _ ...grpc.CallOption) (*localpb.SendResponse, error) {
	// A send on a finished context fails and is not recorded, as a real client
	// would never carry it.
	if err := ctx.Err(); err != nil {
		return nil, status.Error(codes.Canceled, err.Error())
	}
	f.mu.Lock()
	f.sends = append(f.sends, req)
	f.sendCtxs = append(f.sendCtxs, ctx)
	fn := f.sendFn
	ctxFn := f.ctxFn
	f.mu.Unlock()
	if ctxFn != nil {
		if err := ctxFn(ctx, req); err != nil {
			return nil, err
		}
	}
	if fn != nil {
		if err := fn(req); err != nil {
			return nil, err
		}
	}
	return &localpb.SendResponse{}, nil
}

func (f *fakeLocal) GetFilePolicy(ctx context.Context, req *localpb.FilePolicyRequest, _ ...grpc.CallOption) (*localpb.FilePolicy, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	fn := f.policyFn
	f.mu.Unlock()
	if fn != nil {
		return fn(req)
	}
	return testPolicy(), nil
}

func (f *fakeLocal) setPolicy(fn func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error)) {
	f.mu.Lock()
	f.policyFn = fn
	f.mu.Unlock()
}

func (f *fakeLocal) setTransferClient(c localpb.LocalClient) {
	f.mu.Lock()
	f.transferClient = c
	f.mu.Unlock()
}

func (f *fakeLocal) setSend(fn func(*localpb.SendRequest) error) {
	f.mu.Lock()
	f.sendFn = fn
	f.mu.Unlock()
}

func (f *fakeLocal) setSendCtx(fn func(context.Context, *localpb.SendRequest) error) {
	f.mu.Lock()
	f.ctxFn = fn
	f.mu.Unlock()
}

func (f *fakeLocal) ReportFileEvent(_ context.Context, req *localpb.FileEventRequest, _ ...grpc.CallOption) (*localpb.FileEventResponse, error) {
	f.mu.Lock()
	f.reports = append(f.reports, req)
	f.mu.Unlock()
	return &localpb.FileEventResponse{}, nil
}

func (f *fakeLocal) ReportFileProgress(_ context.Context, req *localpb.ReportFileProgressRequest, _ ...grpc.CallOption) (*localpb.ReportFileProgressResponse, error) {
	f.mu.Lock()
	f.progress = append(f.progress, req)
	fn := f.progressFn
	f.mu.Unlock()
	if fn != nil {
		if err := fn(req); err != nil {
			return nil, err
		}
	}
	return &localpb.ReportFileProgressResponse{}, nil
}

func (f *fakeLocal) recordedProgress() []*localpb.ReportFileProgressRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*localpb.ReportFileProgressRequest(nil), f.progress...)
}

func (f *fakeLocal) setProgressFn(fn func(*localpb.ReportFileProgressRequest) error) {
	f.mu.Lock()
	f.progressFn = fn
	f.mu.Unlock()
}

func (f *fakeLocal) recordedSends() []*localpb.SendRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*localpb.SendRequest(nil), f.sends...)
}

func (f *fakeLocal) recordedReports() []*localpb.FileEventRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*localpb.FileEventRequest(nil), f.reports...)
}

func (f *fakeLocal) lastSendCtx() context.Context {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.sendCtxs) == 0 {
		return nil
	}
	return f.sendCtxs[len(f.sendCtxs)-1]
}

// testPolicy returns the default file policy of the configuration.
func testPolicy() *localpb.FilePolicy {
	return &localpb.FilePolicy{
		ReceiveQuotaMib: 10240,
		MinFreeMib:      1024,
		OfferLifetime:   durationpb.New(30 * time.Minute),
		ResumeWindow:    durationpb.New(5 * time.Minute),
		StallTimeout:    durationpb.New(2 * time.Minute),
	}
}

// newSendEngine builds an engine over one fake local client and agent id.
func newSendEngine(local localpb.LocalClient, agentID string, sink *reportSink) *Engine {
	return NewEngine(EngineConfig{
		Local:   func() (localpb.LocalClient, string, bool) { return local, agentID, true },
		OnEvent: sink.onEvent,
	})
}

func writeFile(t *testing.T, size int) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "f.txt")
	content := make([]byte, size)
	for i := range content {
		content[i] = byte('a' + i%26)
	}
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatalf("writing the test file: %v", err)
	}
	return path
}

func TestSendFileInlineReturnsHashing(t *testing.T) {
	sink := newReportSink(1)
	local := &fakeLocal{}
	e := newSendEngine(local, "agent-1", sink)
	defer e.Close()

	path := writeFile(t, 10)
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if offer.State != StateHashing {
		t.Errorf("state = %v, want hashing", offer.State)
	}
	if offer.Delivery != deliveryInline {
		t.Errorf("delivery = %q, want inline", offer.Delivery)
	}
	if offer.Size != 10 {
		t.Errorf("size = %d, want 10", offer.Size)
	}
	if !ValidOfferID(offer.OfferID) {
		t.Errorf("offer id %q is not canonical", offer.OfferID)
	}

	select {
	case <-sink.done:
	case <-time.After(3 * time.Second):
		t.Fatal("offer-sent report did not arrive")
	}
	ev := sink.events()[0]
	if ev.Kind != KindOfferSent || ev.Transfer.State != StateOffered {
		t.Fatalf("report = %v/%v, want offer_sent/offered", ev.Kind, ev.Transfer.State)
	}
	if ev.Transfer.Delivery != "inline" {
		t.Errorf("offer-sent Delivery = %q, want inline", ev.Transfer.Delivery)
	}
	if len(ev.Transfer.SHA256) != 64 {
		t.Errorf("sha256 = %q, want 64 hex digits", ev.Transfer.SHA256)
	}

	sends := local.recordedSends()
	if len(sends) != 1 {
		t.Fatalf("got %d sends, want 1", len(sends))
	}
	sent := sends[0]
	if !ValidOfferID(sent.GetMessageId()) {
		t.Errorf("message id %q is not canonical", sent.GetMessageId())
	}
	fo := sent.GetFile().GetOffer()
	if fo == nil {
		t.Fatal("send carried no offer")
	}
	if fo.GetSha256() != ev.Transfer.SHA256 {
		t.Errorf("offer sha256 = %q, want %q", fo.GetSha256(), ev.Transfer.SHA256)
	}
	if fo.GetExpiresInMs() != uint64((30 * time.Minute).Milliseconds()) {
		t.Errorf("expires_in_ms = %d, want the offer lifetime", fo.GetExpiresInMs())
	}
	if sent.GetToAddress() != "bob@hostB" {
		t.Errorf("to_address = %q", sent.GetToAddress())
	}
	e.mu.Lock()
	stored := e.entries[offer.OfferID].offerMsgID
	e.mu.Unlock()
	if stored != sent.GetMessageId() {
		t.Errorf("stored offer message id = %q, want %q", stored, sent.GetMessageId())
	}
}

func TestSendFileChannelReturnsHashing(t *testing.T) {
	sink := newReportSink(1)
	local := &fakeLocal{}
	e := newSendEngine(local, "agent-1", sink)
	defer e.Close()

	path := writeFile(t, InlineMax+1)
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if offer.Delivery != deliveryChannel || offer.State != StateHashing {
		t.Fatalf("offer = %+v, want a channel transfer in hashing", offer)
	}
	if ev := sink.next(t); ev.Kind != KindOfferSent || ev.Transfer.Delivery != deliveryChannel {
		t.Fatalf("report = %v/%q, want offer_sent/channel", ev.Kind, ev.Transfer.Delivery)
	}
	sends := local.recordedSends()
	if len(sends) != 1 {
		t.Fatalf("got %d sends, want one offer", len(sends))
	}
	sent := sends[0].GetFile().GetOffer()
	if sent.GetDelivery() != deliveryChannel || len(sent.GetKey()) != 32 {
		t.Errorf("offer delivery/key = %q/%d, want channel with a 32-byte key", sent.GetDelivery(), len(sent.GetKey()))
	}
}

func TestSendFilePolicyUnavailable(t *testing.T) {
	sink := newReportSink(1)
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return nil, status.Error(codes.Unavailable, "policy runner down")
	}}
	e := newSendEngine(local, "agent-1", sink)
	defer e.Close()

	path := writeFile(t, 4)
	_, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	var ee *Error
	if !errors.As(err, &ee) || ee.Code != "invalid_argument" {
		t.Fatalf("error = %v, want an invalid_argument engine error", err)
	}
	if !strings.HasPrefix(ee.Text, "file policy unavailable: ") {
		t.Errorf("text = %q, want the unavailable-policy prefix", ee.Text)
	}
}

func TestSendFileFreshMessageID(t *testing.T) {
	sink := newReportSink(2)
	local := &fakeLocal{}
	e := newSendEngine(local, "agent-1", sink)
	defer e.Close()

	path := writeFile(t, 5)
	for i := 0; i < 2; i++ {
		if _, err := e.SendFile(context.Background(), "bob@hostB", path, Options{}); err != nil {
			t.Fatalf("SendFile %d: %v", i, err)
		}
	}
	select {
	case <-sink.done:
	case <-time.After(3 * time.Second):
		t.Fatal("offer-sent reports did not arrive")
	}
	sends := local.recordedSends()
	if len(sends) != 2 {
		t.Fatalf("got %d sends, want 2", len(sends))
	}
	if sends[0].GetMessageId() == sends[1].GetMessageId() {
		t.Errorf("both offers used message id %q", sends[0].GetMessageId())
	}
	for _, s := range sends {
		if !ValidOfferID(s.GetMessageId()) {
			t.Errorf("message id %q is not canonical", s.GetMessageId())
		}
	}
}

func TestSendFileNeverSendRefusesSecond(t *testing.T) {
	sink := newReportSink(1)
	local := &fakeLocal{}
	e := newSendEngine(local, "agent-1", sink)
	defer e.Close()

	path := writeFile(t, 6)
	if _, err := e.SendFile(context.Background(), "bob@hostB", path, Options{}); err != nil {
		t.Fatalf("first SendFile: %v", err)
	}
	select {
	case <-sink.done:
	case <-time.After(3 * time.Second):
		t.Fatal("first offer report did not arrive")
	}

	// The next policy adds the file's directory to never_send.
	local.setPolicy(func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		p := testPolicy()
		p.NeverSend = []string{filepath.Dir(path)}
		return p, nil
	})
	_, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	var ee *Error
	if !errors.As(err, &ee) || ee.Code != "invalid_argument" || !strings.Contains(ee.Text, "never-send entry") {
		t.Fatalf("second SendFile error = %v, want a never-send refusal", err)
	}
}

func TestSendFileBusyDeclined(t *testing.T) {
	sink := newReportSink(1)
	local := &fakeLocal{sendFn: func(*localpb.SendRequest) error {
		return peerstestErrorStatus(codes.ResourceExhausted, localpb.ErrorCode_ERROR_CODE_BUSY, "too many offers")
	}}
	e := newSendEngine(local, "agent-1", sink)
	defer e.Close()

	path := writeFile(t, 3)
	if _, err := e.SendFile(context.Background(), "bob@hostB", path, Options{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	select {
	case <-sink.done:
	case <-time.After(3 * time.Second):
		t.Fatal("declined report did not arrive")
	}
	ev := sink.events()[0]
	if ev.Kind != KindDeclined || ev.Transfer.State != StateDeclined || ev.Transfer.Reason != "busy" {
		t.Fatalf("report = %v/%v/%q, want declined/declined/busy", ev.Kind, ev.Transfer.State, ev.Transfer.Reason)
	}
}

func TestSendFileDefiniteRefusalExpired(t *testing.T) {
	sink := newReportSink(1)
	local := &fakeLocal{sendFn: func(*localpb.SendRequest) error {
		return peerstestErrorStatus(codes.InvalidArgument, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "bad offer")
	}}
	e := newSendEngine(local, "agent-1", sink)
	defer e.Close()

	path := writeFile(t, 3)
	if _, err := e.SendFile(context.Background(), "bob@hostB", path, Options{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	select {
	case <-sink.done:
	case <-time.After(3 * time.Second):
		t.Fatal("expired report did not arrive")
	}
	ev := sink.events()[0]
	if ev.Kind != KindExpired || ev.Transfer.State != StateExpired || ev.Transfer.Reason != "expired" {
		t.Fatalf("report = %v/%v/%q, want expired/expired/expired", ev.Kind, ev.Transfer.State, ev.Transfer.Reason)
	}
}

// peerstestErrorStatus builds a gRPC status with exactly one ErrorDetail.
func peerstestErrorStatus(code codes.Code, errCode localpb.ErrorCode, message string) error {
	st := status.New(code, message)
	detailed, err := st.WithDetails(&localpb.ErrorDetail{Code: errCode, Message: message})
	if err != nil {
		return st.Err()
	}
	return detailed.Err()
}

// makeOffer builds a valid offer message of size bytes with delivery.
func makeOffer(offerID string, size int, delivery string) *localpb.FileMessage {
	offer := &localpb.FileOffer{
		Path:        "/home/alice/x.txt",
		RealPath:    "/home/alice/x.txt",
		Name:        "x.txt",
		PathType:    "file",
		Size:        uint64(size),
		Sha256:      strings.Repeat("ab", 32),
		Mode:        0o644,
		Owner:       &localpb.FileOwner{Uid: 1000, Name: "alice"},
		Modified:    "2026-12-14T00:00:00Z",
		Delivery:    delivery,
		ExpiresInMs: 1000,
		MediaType:   "text/plain",
	}
	if delivery == deliveryChannel {
		offer.Key = make([]byte, 32)
	}
	return &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Offer{Offer: offer}}
}

// makeOfferWithData builds a valid offer whose size and SHA-256 match raw.
func makeOfferWithData(offerID string, raw []byte, delivery string) *localpb.FileMessage {
	sum := sha256.Sum256(raw)
	fm := makeOffer(offerID, len(raw), delivery)
	fm.GetOffer().Sha256 = hex.EncodeToString(sum[:])
	return fm
}

func offerDelivery(fm *localpb.FileMessage, allowed bool) *localpb.Delivery {
	return &localpb.Delivery{
		File:                fm,
		SenderUniqueAddress: "alice [3f2a1c]@" + testFingerprint,
		SenderAllowed:       allowed,
	}
}

// receivePolicy returns a policy that writes into dir.
func receivePolicy(dir string) *localpb.FilePolicy {
	p := testPolicy()
	p.ReceiveDir = dir
	return p
}

func newReceiveEngine(t *testing.T, local *fakeLocal, sink *reportSink, accept bool) *Engine {
	return NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return local, "agent-1", true },
		AcceptOffers: accept,
		OnEvent:      sink.onEvent,
	})
}

func TestHandleOfferAdmits(t *testing.T) {
	sink := newReportSink(1)
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()

	offerID := "11111111-1111-4111-8111-111111111111"
	if after := e.Dispatch(offerDelivery(makeOffer(offerID, 5, deliveryInline), true)); after != nil {
		after()
	}
	select {
	case <-sink.done:
	case <-time.After(3 * time.Second):
		t.Fatal("offered report did not arrive")
	}
	ev := sink.events()[0]
	if ev.Kind != KindOffered || ev.Transfer.State != StateOffered || !ev.Transfer.Incoming {
		t.Fatalf("report = %v/%v, want offered/offered incoming", ev.Kind, ev.Transfer.State)
	}
	if ev.Source == nil || ev.Source.Name != "x.txt" || ev.Source.SenderAddress != "alice [3f2a1c]@"+testFingerprint {
		t.Errorf("source = %+v", ev.Source)
	}
	if ev.Transfer.Name != "x.txt" {
		t.Errorf("offered transfer Name = %q, want x.txt", ev.Transfer.Name)
	}
	if ev.Transfer.Delivery != "inline" {
		t.Errorf("offered transfer Delivery = %q, want inline", ev.Transfer.Delivery)
	}
	if !ev.Transfer.Ended.IsZero() {
		t.Errorf("offered transfer Ended = %v, want zero while active", ev.Transfer.Ended)
	}
	if ev.Local == nil || ev.Local.ReceiveDir != dir {
		t.Errorf("local = %+v, want receiving dir %q", ev.Local, dir)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("receiving directory exists before AcceptFile: %v", err)
	}
	list := e.Transfers()
	if len(list.Incoming) != 1 || list.Incoming[0].State != StateOffered || list.Incoming[0].Name != "x.txt" || list.Incoming[0].Delivery != "inline" {
		t.Fatalf("transfers = %+v, want one offered with Name x.txt and inline delivery", list)
	}
}

func TestHandleOfferSenderNotAllowed(t *testing.T) {
	sink := newReportSink(1)
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()

	offerID := "22222222-2222-4222-8222-222222222222"
	after := e.Dispatch(offerDelivery(makeOffer(offerID, 5, deliveryInline), false))
	if after == nil {
		t.Fatal("no decline returned")
	}
	after()
	sends := local.recordedSends()
	if len(sends) != 1 {
		t.Fatalf("got %d sends, want one decline", len(sends))
	}
	if got := sends[0].GetFile().GetDecline().GetReason(); got != "sender_not_allowed" {
		t.Errorf("decline reason = %q, want sender_not_allowed", got)
	}
	if len(sink.events()) != 0 {
		t.Errorf("sender_not_allowed reported to the agent: %v", sink.events())
	}
	if n := len(e.Transfers().Incoming); n != 0 {
		t.Errorf("sender_not_allowed listed %d transfers", n)
	}
}

func TestHandleOfferPolicyUnavailable(t *testing.T) {
	sink := newReportSink(1)
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return nil, errors.New("policy runner down")
	}}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()

	offerID := "33333333-3333-4333-8333-333333333333"
	after := e.Dispatch(offerDelivery(makeOffer(offerID, 5, deliveryInline), true))
	if after == nil {
		t.Fatal("no decline returned")
	}
	after()
	select {
	case <-sink.done:
	case <-time.After(3 * time.Second):
		t.Fatal("declined report did not arrive")
	}
	if got := local.recordedSends()[0].GetFile().GetDecline().GetReason(); got != "policy_unavailable" {
		t.Errorf("decline reason = %q, want policy_unavailable", got)
	}
	ev := sink.events()[0]
	if ev.Kind != KindDeclined || ev.Transfer.Reason != "policy_unavailable" {
		t.Fatalf("report = %v/%q, want declined/policy_unavailable", ev.Kind, ev.Transfer.Reason)
	}
}

func TestHandleOfferWriteRefused(t *testing.T) {
	sink := newReportSink(1)
	root := t.TempDir()
	dir := filepath.Join(root, "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		p := receivePolicy(dir)
		p.NoWriteDirs = []string{root}
		return p, nil
	}}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()

	offerID := "44444444-4444-4444-8444-444444444444"
	after := e.Dispatch(offerDelivery(makeOffer(offerID, 5, deliveryInline), true))
	if after == nil {
		t.Fatal("no decline returned")
	}
	after()
	select {
	case <-sink.done:
	case <-time.After(3 * time.Second):
		t.Fatal("declined report did not arrive")
	}
	if got := local.recordedSends()[0].GetFile().GetDecline().GetReason(); got != "write_refused" {
		t.Errorf("decline reason = %q, want write_refused", got)
	}
	if got := sink.events()[0]; got.Kind != KindDeclined || got.Transfer.Reason != "write_refused" {
		t.Fatalf("report = %v/%q", got.Kind, got.Transfer.Reason)
	}
	got := sink.events()[0].Transfer
	if got.Delivery != "inline" {
		t.Errorf("declined delivery = %q, want inline", got.Delivery)
	}
	if got.Ended.IsZero() {
		t.Error("declined transfer Ended is zero, want the terminal time")
	}
	if r := local.recordedReports(); len(r) != 1 || r[0].GetKind() != localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED {
		t.Errorf("reports = %+v, want one file_write_refused", r)
	}
}

func TestHandleOfferAdmitsChannel(t *testing.T) {
	sink := newReportSink(1)
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()

	offerID := "55555555-5555-4555-8555-555555555555"
	if after := e.Dispatch(offerDelivery(makeOffer(offerID, InlineMax+1, deliveryChannel), true)); after != nil {
		t.Fatal("a channel offer was declined instead of reported")
	}
	ev := sink.next(t)
	if ev.Kind != KindOffered || ev.Transfer.Delivery != deliveryChannel {
		t.Fatalf("report = %v/%q, want offered/channel", ev.Kind, ev.Transfer.Delivery)
	}
	if n := len(e.Transfers().Incoming); n != 1 {
		t.Errorf("channel offer listed %d transfers, want 1", n)
	}
}

func TestHandleOfferWithoutHandlerNotSupported(t *testing.T) {
	sink := newReportSink(1)
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	e := newReceiveEngine(t, local, sink, false)
	defer e.Close()

	offerID := "66666666-6666-4666-8666-666666666666"
	after := e.Dispatch(offerDelivery(makeOffer(offerID, 5, deliveryInline), true))
	if after == nil {
		t.Fatal("no decline returned")
	}
	after()
	if got := local.recordedSends()[0].GetFile().GetDecline().GetReason(); got != "not_supported" {
		t.Errorf("decline reason = %q, want not_supported", got)
	}
	if n := len(e.Transfers().Incoming); n != 0 {
		t.Errorf("offer declined not_supported listed %d transfers", n)
	}
}

func TestAcceptFile(t *testing.T) {
	sink := newReportSink(1)
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()

	offerID := "77777777-7777-4777-8777-777777777777"
	e.Dispatch(offerDelivery(makeOffer(offerID, 5, deliveryInline), true))
	select {
	case <-sink.done:
	case <-time.After(3 * time.Second):
		t.Fatal("offered report did not arrive")
	}

	gotDir, err := e.AcceptFile(context.Background(), offerID)
	if err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	if gotDir != dir {
		t.Errorf("directory = %q, want %q", gotDir, dir)
	}
	sends := local.recordedSends()
	if len(sends) != 1 {
		t.Fatalf("got %d sends, want one accept", len(sends))
	}
	accept := sends[0].GetFile().GetAccept()
	if accept == nil || len(accept.GetToken()) != 32 {
		t.Fatalf("accept = %+v, want a 32-byte token", accept)
	}
	if !ValidOfferID(sends[0].GetMessageId()) {
		t.Errorf("accept message id %q is not canonical", sends[0].GetMessageId())
	}
	entries, rerr := os.ReadDir(dir)
	if rerr != nil {
		t.Fatalf("reading the receiving directory: %v", rerr)
	}
	if len(entries) != 1 || !strings.HasPrefix(entries[0].Name(), partPrefix) {
		t.Fatalf("receiving directory holds %v, want one part file", entries)
	}

	if _, err := e.AcceptFile(context.Background(), offerID); err == nil {
		t.Fatal("second AcceptFile succeeded")
	} else {
		var ee *Error
		if !errors.As(err, &ee) || ee.Code != "invalid_argument" || !strings.Contains(ee.Text, "not waiting for a decision") {
			t.Fatalf("second AcceptFile error = %v", err)
		}
	}
}

func TestAcceptFileUnknown(t *testing.T) {
	sink := newReportSink(1)
	local := &fakeLocal{}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()

	_, err := e.AcceptFile(context.Background(), "deadbeef-0000-4000-8000-000000000000")
	var ee *Error
	if !errors.As(err, &ee) || ee.Code != "not_found" || !strings.HasPrefix(ee.Text, "no transfer ") {
		t.Fatalf("error = %v, want not_found", err)
	}
}

func TestDeclineFile(t *testing.T) {
	sink := newReportSink(1)
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()

	offerID := "88888888-8888-4888-8888-888888888888"
	e.Dispatch(offerDelivery(makeOffer(offerID, 5, deliveryInline), true))
	select {
	case <-sink.done:
	case <-time.After(3 * time.Second):
		t.Fatal("offered report did not arrive")
	}
	if err := e.DeclineFile(context.Background(), offerID, "not now"); err != nil {
		t.Fatalf("DeclineFile: %v", err)
	}
	sends := local.recordedSends()
	if len(sends) != 1 {
		t.Fatalf("got %d sends, want one decline", len(sends))
	}
	decline := sends[0].GetFile().GetDecline()
	if decline.GetReason() != "declined" || decline.GetNote() != "not now" {
		t.Errorf("decline = %+v, want declined/not now", decline)
	}
	if got := e.Transfers().Incoming[0].State; got != StateDeclined {
		t.Errorf("state = %v, want declined", got)
	}
}

func TestHandleAcceptSenderSide(t *testing.T) {
	sink := newReportSink(2)
	local := &fakeLocal{}
	e := newSendEngine(local, "agent-1", sink)
	defer e.Close()

	path := writeFile(t, 4)
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	// Wait for the offer-sent report, then act on an accept.
	if ev := sink.next(t); ev.Kind != KindOfferSent {
		t.Fatalf("first report = %v, want offer_sent", ev.Kind)
	}
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: make([]byte, 32)}}}
	e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob@hostB"})
	last := sink.next(t)
	if last.Kind != KindAccepted {
		t.Errorf("report = %v, want accepted", last.Kind)
	}
	if list := e.Transfers().Outgoing; len(list) != 1 || list[0].State != StateAccepted {
		t.Fatalf("outgoing = %+v, want one accepted", list)
	}
}

func TestHandleDeclineSenderSide(t *testing.T) {
	sink := newReportSink(2)
	local := &fakeLocal{}
	e := newSendEngine(local, "agent-1", sink)
	defer e.Close()

	path := writeFile(t, 4)
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if ev := sink.next(t); ev.Kind != KindOfferSent {
		t.Fatalf("first report = %v, want offer_sent", ev.Kind)
	}
	decline := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: "declined", Note: "nope"}}}
	e.Dispatch(&localpb.Delivery{File: decline, SenderUniqueAddress: "bob@hostB"})
	last := sink.next(t)
	if last.Kind != KindDeclined || last.Source == nil || last.Source.DeclineNote != "nope" {
		t.Errorf("last report = %+v, want declined with note nope", last)
	}
	if list := e.Transfers().Outgoing; len(list) != 1 || list[0].State != StateDeclined || list[0].Reason != "declined" {
		t.Fatalf("outgoing = %+v, want one declined", list)
	}
}

func TestOfferIDCollisionDeclined(t *testing.T) {
	sink := newReportSink(1)
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()

	offerID := "99999999-9999-4999-8999-999999999999"
	e.Dispatch(offerDelivery(makeOffer(offerID, 5, deliveryInline), true))
	select {
	case <-sink.done:
	case <-time.After(3 * time.Second):
		t.Fatal("offered report did not arrive")
	}

	other := &localpb.Delivery{
		File:                makeOffer(offerID, 6, deliveryInline),
		SenderUniqueAddress: "carol [aa11bb]@" + testFingerprint,
		SenderAllowed:       true,
	}
	after := e.Dispatch(other)
	if after == nil {
		t.Fatal("collision produced no decline")
	}
	after()
	sends := local.recordedSends()
	if len(sends) != 1 || sends[0].GetFile().GetDecline().GetReason() != "invalid_argument" {
		t.Fatalf("sends = %+v, want one invalid_argument decline", sends)
	}
	// The first offer's id still names it.
	if _, err := e.AcceptFile(context.Background(), offerID); err != nil {
		t.Fatalf("AcceptFile after collision: %v", err)
	}
}

// routeFunc returns a Send answer that hands each file message to dst and runs
// dst's answer, simulating the Broker's delivery.
func routeFunc(dst *Engine, senderAddr string, allowed bool) func(*localpb.SendRequest) error {
	return func(req *localpb.SendRequest) error {
		if req.GetFile() == nil {
			return nil
		}
		// This route stands in for a Broker whose parties are not eligible for a
		// direct copy, so it strips the local-only block as such a Broker does.
		if accept := req.GetFile().GetAccept(); accept != nil && accept.GetLocalDirectCopy() != nil {
			accept.LocalDirectCopy = nil
		}
		after := dst.Dispatch(&localpb.Delivery{
			File:                req.GetFile(),
			SenderUniqueAddress: senderAddr,
			SenderAllowed:       allowed,
		})
		if after != nil {
			after()
		}
		return nil
	}
}

// TestAcceptUsesSenderAddressFromAccept checks that the sender takes the
// receiving agent's full-fingerprint unique address from the accept delivery and
// addresses its later messages there, not to the address the offer went to.
func TestAcceptUsesSenderAddressFromAccept(t *testing.T) {
	sink := newReportSink(4)
	local := &fakeLocal{}
	e := newSendEngine(local, "agent-1", sink)
	defer e.Close()

	path := writeFile(t, 16)
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if ev := sink.next(t); ev.Kind != KindOfferSent {
		t.Fatalf("report = %v, want offer_sent", ev.Kind)
	}
	receiver := "bob [bbbbbb]@" + testFingerprint
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: make([]byte, 32)}}}
	if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: receiver}); after != nil {
		after()
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		sends := local.recordedSends()
		if len(sends) >= 2 && sends[len(sends)-1].GetFile().GetContent() != nil {
			if got := sends[0].GetToAddress(); got != "bob@hostB" {
				t.Errorf("offer to_address = %q, want bob@hostB", got)
			}
			if got := sends[len(sends)-1].GetToAddress(); got != receiver {
				t.Fatalf("content to_address = %q, want the accept's sender unique address %q", got, receiver)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("content was not sent after the accept: %+v", sends)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestAcceptOpensTransferWithAcceptSenderAddress checks that a channel sender
// opens its Transfer stream naming the receiving agent by the full-fingerprint
// unique address the accept delivery carried.
func TestAcceptOpensTransferWithAcceptSenderAddress(t *testing.T) {
	clock := newFakeClock()
	policy := policyAt(filepath.Join(t.TempDir(), "inbox"), 30*time.Minute, 24*time.Hour)
	policy.StallTimeout = durationpb.New(30 * time.Minute)
	recvPriv, recvPub := channelKeyPair(t)
	client := &fakeTransferClient{receiverPriv: recvPriv, receiverPub: recvPub, status: status.Error(codes.Canceled, "cancelled"), policy: policy}
	sink := newReportSink(8)
	e := NewEngine(EngineConfig{
		Local:   func() (localpb.LocalClient, string, bool) { return client, "a", true },
		clock:   clock,
		OnEvent: sink.onEvent,
	})
	t.Cleanup(e.Close)
	path, _ := writePatternFile(t, InlineMax+50_000)
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	sink.next(t) // offer_sent
	e.mu.Lock()
	client.senderPub = e.entries[offer.OfferID].privateKey.PublicKey().Bytes()
	e.mu.Unlock()
	receiver := "bob [bbbbbb]@" + testFingerprint
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: make([]byte, 32), Key: recvPub}}}
	if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: receiver}); after != nil {
		after()
	}
	sink.next(t) // accepted
	deadline := time.Now().Add(2 * time.Second)
	for {
		peers := client.openPeerAddresses()
		if len(peers) > 0 {
			if peers[0] != receiver {
				t.Fatalf("TransferOpen peer_address = %q, want the accept's sender unique address %q", peers[0], receiver)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the sender opened no Transfer stream after the accept")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestInlineTransferCompletes(t *testing.T) {
	aSink := newReportSink(3)
	bSink := newReportSink(2)
	dir := filepath.Join(t.TempDir(), "inbox")
	aLocal := &fakeLocal{}
	bLocal := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	aEng := NewEngine(EngineConfig{
		Local:   func() (localpb.LocalClient, string, bool) { return aLocal, "a", true },
		OnEvent: aSink.onEvent,
	})
	bEng := NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return bLocal, "b", true },
		AcceptOffers: true,
		OnEvent:      bSink.onEvent,
	})
	defer aEng.Close()
	defer bEng.Close()
	const bAddr = "bob [bb]@" + testFingerprint
	aLocal.setSend(routeFunc(bEng, bAddr, true))
	bLocal.setSend(routeFunc(aEng, "alice@"+testFingerprint, true))

	path := writeFile(t, 2048)
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the source: %v", err)
	}
	offer, err := aEng.SendFile(context.Background(), bAddr, path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if ev := aSink.next(t); ev.Kind != KindOfferSent {
		t.Fatalf("sender report = %v, want offer_sent", ev.Kind)
	}
	if ev := bSink.next(t); ev.Kind != KindOffered {
		t.Fatalf("receiver report = %v, want offered", ev.Kind)
	}
	if _, err := bEng.AcceptFile(context.Background(), offer.OfferID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	if ev := aSink.next(t); ev.Kind != KindAccepted {
		t.Fatalf("sender report = %v, want accepted", ev.Kind)
	}
	if last := aSink.next(t); last.Kind != KindCompleted || last.Transfer.State != StateCompleted {
		t.Fatalf("sender report = %v/%v, want completed/completed", last.Kind, last.Transfer.State)
	}
	if last := bSink.next(t); last.Kind != KindReceived || last.Transfer.State != StateCompleted {
		t.Fatalf("receiver report = %v/%v, want received/completed", last.Kind, last.Transfer.State)
	}

	list := bEng.Transfers().Incoming
	if len(list) != 1 || list[0].State != StateCompleted || list[0].LocalPath == "" {
		t.Fatalf("incoming = %+v, want one completed transfer with a local path", list)
	}
	got, err := os.ReadFile(list[0].LocalPath)
	if err != nil {
		t.Fatalf("reading the received file: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("received %d bytes, want %d", len(got), len(want))
	}
	if list[0].Bytes != int64(len(want)) {
		t.Errorf("bytes = %d, want %d", list[0].Bytes, len(want))
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 || strings.HasPrefix(entries[0].Name(), partPrefix) {
		t.Errorf("receiving directory holds %v, want one published file and no part file", entries)
	}
}

// acceptIncoming admits an offer into e and accepts it, returning the offer id,
// the issued token and the receiving directory.
func acceptIncoming(t *testing.T, e *Engine) (string, []byte, string) {
	t.Helper()
	offerID := "abcdefab-0000-4000-8000-000000000001"
	if after := e.Dispatch(offerDelivery(makeOfferWithData(offerID, []byte("hello"), deliveryInline), true)); after != nil {
		after()
	}
	dir, err := e.AcceptFile(context.Background(), offerID)
	if err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	e.mu.Lock()
	token := append([]byte(nil), e.entries[offerID].token...)
	e.mu.Unlock()
	return offerID, token, dir
}

func newAcceptedReceiver(t *testing.T, dir string) (*Engine, *fakeLocal, *reportSink) {
	t.Helper()
	sink := newReportSink(2)
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	e := newReceiveEngine(t, local, sink, true)
	return e, local, sink
}

func TestInlineTokenRejected(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, local, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID, _, _ := acceptIncoming(t, e)
	sink.next(t)

	wrong := make([]byte, 32)
	content := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: wrong, Raw: []byte("hello")}}}
	if after := e.Dispatch(&localpb.Delivery{File: content, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
		after()
	}
	if got := sink.next(t); got.Kind != KindFailed || got.Transfer.Reason != "token_rejected" || !got.Transfer.SecurityWarning {
		t.Fatalf("report = %v/%q/%v, want failed/token_rejected/warning", got.Kind, got.Transfer.Reason, got.Transfer.SecurityWarning)
	}
	assertPartGone(t, dir)
	assertResult(t, local, "failed", "token_rejected", true)
	assertReport(t, local, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED)
}

func TestInlineSizeMismatch(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, local, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID, token, _ := acceptIncoming(t, e)
	sink.next(t)

	content := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte("hell")}}}
	if after := e.Dispatch(&localpb.Delivery{File: content, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
		after()
	}
	if got := sink.next(t); got.Kind != KindFailed || got.Transfer.Reason != "size_mismatch" || !got.Transfer.SecurityWarning {
		t.Fatalf("report = %v/%q, want size_mismatch", got.Kind, got.Transfer.Reason)
	}
	assertPartGone(t, dir)
	assertResult(t, local, "failed", "size_mismatch", true)
	assertReport(t, local, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH)
}

func TestInlineChecksumMismatch(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, local, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID, token, _ := acceptIncoming(t, e)
	sink.next(t)

	content := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte("HELLO")}}}
	if after := e.Dispatch(&localpb.Delivery{File: content, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
		after()
	}
	if got := sink.next(t); got.Kind != KindFailed || got.Transfer.Reason != "checksum_mismatch" || !got.Transfer.SecurityWarning {
		t.Fatalf("report = %v/%q, want checksum_mismatch", got.Kind, got.Transfer.Reason)
	}
	assertPartGone(t, dir)
	assertResult(t, local, "failed", "checksum_mismatch", true)
	assertReport(t, local, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH)
}

// TestInlineFailedReportAfterPartRemoved checks inside the report callback
// that the part file is already gone when the failure is reported.
func TestInlineFailedReportAfterPartRemoved(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, _, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID, _, _ := acceptIncoming(t, e)
	sink.next(t) // offered

	e.mu.Lock()
	ent := e.entries[offerID]
	e.mu.Unlock()
	ev := assertReportAfterPartRemoved(t, e, sink, ent, dir, KindFailed, func() {
		wrong := make([]byte, 32)
		content := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: wrong, Raw: []byte("hello")}}}
		if after := e.Dispatch(&localpb.Delivery{File: content, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
			after()
		}
	})
	if ev.Transfer.Reason != "token_rejected" {
		t.Fatalf("report reason = %q, want token_rejected", ev.Transfer.Reason)
	}
}

func TestSenderFailReleasesPartBeforeReport(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, _, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID, _, _ := acceptIncoming(t, e)
	sink.next(t) // offered

	e.mu.Lock()
	ent := e.entries[offerID]
	e.mu.Unlock()
	ev := assertReportAfterPartRemoved(t, e, sink, ent, dir, KindFailed, func() {
		e.senderFail(ent, "connection_lost")
	})
	if ev.Transfer.Reason != "connection_lost" {
		t.Fatalf("report reason = %q, want connection_lost", ev.Transfer.Reason)
	}
}

func TestResultEndReleasesPartBeforeReport(t *testing.T) {
	cases := []struct {
		outcome string
		kind    EventKind
	}{
		{"failed", KindFailed},
		{"cancelled", KindCancelled},
		{"expired", KindExpired},
	}
	for _, tc := range cases {
		t.Run(tc.outcome, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "inbox")
			e, _, sink := newAcceptedReceiver(t, dir)
			defer e.Close()
			offerID, _, _ := acceptIncoming(t, e)
			sink.next(t) // offered

			e.mu.Lock()
			ent := e.entries[offerID]
			e.mu.Unlock()
			assertReportAfterPartRemoved(t, e, sink, ent, dir, tc.kind, func() {
				res := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: tc.outcome, Reason: tc.outcome}}}
				e.Dispatch(&localpb.Delivery{File: res, SenderUniqueAddress: "alice@" + testFingerprint})
			})
		})
	}
}

func assertPartGone(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("reading the receiving directory: %v", err)
	}
	for _, ent := range entries {
		if strings.HasPrefix(ent.Name(), partPrefix) {
			t.Errorf("part file %q left behind", ent.Name())
		}
	}
}

func assertPartPresent(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading the receiving directory: %v", err)
	}
	for _, ent := range entries {
		if strings.HasPrefix(ent.Name(), partPrefix) {
			return
		}
	}
	t.Fatalf("the receiving directory %q holds no part file", dir)
}

// assertReportAfterPartRemoved runs trigger while holding the entry's
// operation lock and checks that no report of kind arrives before the entry's
// resources are released. It returns the report once the part file is gone.
func assertReportAfterPartRemoved(t *testing.T, e *Engine, sink *reportSink, ent *entry, dir string, kind EventKind, trigger func()) Event {
	t.Helper()
	assertPartPresent(t, dir)
	e.mu.Lock()
	offerID := ent.offerID
	if ent.lifeDone == nil {
		ent.lifeDone = make(chan struct{})
	}
	lifeDone := ent.lifeDone
	e.mu.Unlock()

	ent.opMu.Lock()
	held := true
	release := func() {
		if held {
			held = false
			ent.opMu.Unlock()
		}
	}
	defer release()

	go trigger()
	select {
	case <-lifeDone:
	case <-time.After(3 * time.Second):
		t.Fatal("the transfer did not end")
	}
	// Acquiring e.mu waits until the terminal transition returned from its
	// lock. A marker report enqueued now follows any report that transition
	// queued, and reportLoop preserves that order.
	e.mu.Lock()
	state := ent.state
	e.mu.Unlock()
	if !state.terminal() {
		t.Fatalf("state = %v, want a terminal state before checking the report order", state)
	}
	const markerID = "terminal-report-order-marker"
	e.enqueueReport(Event{Kind: KindOffered, Transfer: Transfer{OfferID: markerID}})
	for {
		select {
		case ev := <-sink.ch:
			if ev.Transfer.OfferID == markerID {
				goto marker
			}
			if ev.Kind == kind && ev.Transfer.OfferID == offerID {
				release()
				t.Fatalf("%v report arrived while the entry held its file resources", kind)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("the marker report did not arrive")
		}
	}
marker:
	release()
	for {
		ev := sink.next(t)
		if ev.Kind == kind && ev.Transfer.OfferID == offerID {
			assertPartGone(t, dir)
			return ev
		}
	}
}

func assertResult(t *testing.T, local *fakeLocal, outcome, reason string, warning bool) {
	t.Helper()
	sends := local.recordedSends()
	if len(sends) == 0 {
		t.Fatal("no send recorded")
	}
	res := sends[len(sends)-1].GetFile().GetResult()
	if res == nil {
		t.Fatalf("last send is not a result: %+v", sends[len(sends)-1].GetFile())
	}
	if res.GetOutcome() != outcome || res.GetReason() != reason || res.GetSecurityWarning() != warning {
		t.Errorf("result = %q/%q/%v, want %q/%q/%v", res.GetOutcome(), res.GetReason(), res.GetSecurityWarning(), outcome, reason, warning)
	}
}

func assertReport(t *testing.T, local *fakeLocal, kind localpb.AuditEventKind) {
	t.Helper()
	reports := local.recordedReports()
	if len(reports) != 1 || reports[0].GetKind() != kind {
		t.Errorf("reports = %+v, want one %v", reports, kind)
	}
}

func TestCancelPendingIncoming(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	sink := newReportSink(2)
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()

	offerID := "abcdefab-0000-4000-8000-000000000002"
	e.Dispatch(offerDelivery(makeOffer(offerID, 5, deliveryInline), true))
	if ev := sink.next(t); ev.Kind != KindOffered {
		t.Fatalf("report = %v, want offered", ev.Kind)
	}
	if err := e.CancelTransfer(context.Background(), offerID); err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
	if ev := sink.next(t); ev.Kind != KindCancelled || ev.Transfer.State != StateCancelled {
		t.Fatalf("report = %v/%v, want cancelled", ev.Kind, ev.Transfer.State)
	}
	if got := local.recordedSends()[0].GetFile().GetResult(); got.GetOutcome() != "cancelled" {
		t.Errorf("result = %+v, want cancelled", got)
	}
}

func TestCancelAcceptedIncomingDeletesPart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, _, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID, _, _ := acceptIncoming(t, e)
	sink.next(t)

	if err := e.CancelTransfer(context.Background(), offerID); err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
	if got := sink.next(t); got.Kind != KindCancelled {
		t.Fatalf("report = %v, want cancelled", got.Kind)
	}
	assertPartGone(t, dir)
}

func TestCancelOfferedOutgoing(t *testing.T) {
	sink := newReportSink(2)
	local := &fakeLocal{}
	e := newSendEngine(local, "agent-1", sink)
	defer e.Close()

	path := writeFile(t, 5)
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if ev := sink.next(t); ev.Kind != KindOfferSent {
		t.Fatalf("report = %v, want offer_sent", ev.Kind)
	}
	if err := e.CancelTransfer(context.Background(), offer.OfferID); err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
	if ev := sink.next(t); ev.Kind != KindCancelled {
		t.Fatalf("report = %v, want cancelled", ev.Kind)
	}
	sends := local.recordedSends()
	last := sends[len(sends)-1].GetFile().GetResult()
	if last == nil || last.GetOutcome() != "cancelled" {
		t.Errorf("last send = %+v, want a cancelled result", last)
	}
}

func TestCancelledResultEndsIncoming(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, local, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID, _, _ := acceptIncoming(t, e)
	sink.next(t)

	res := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "cancelled", Reason: "cancelled"}}}
	e.Dispatch(&localpb.Delivery{File: res, SenderUniqueAddress: "alice@" + testFingerprint})
	if got := sink.next(t); got.Kind != KindCancelled || got.Transfer.State != StateCancelled {
		t.Fatalf("report = %v/%v, want cancelled", got.Kind, got.Transfer.State)
	}
	assertPartGone(t, dir)
	_ = local
}

func TestInlineSourceChangedAfterOffer(t *testing.T) {
	sink := newReportSink(3)
	local := &fakeLocal{}
	e := newSendEngine(local, "agent-1", sink)
	defer e.Close()

	path := writeFile(t, 16)
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if ev := sink.next(t); ev.Kind != KindOfferSent {
		t.Fatalf("report = %v, want offer_sent", ev.Kind)
	}
	// Change the file after it was offered.
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("opening the file: %v", err)
	}
	if _, err := f.Write([]byte("x")); err != nil {
		t.Fatalf("appending: %v", err)
	}
	_ = f.Close()

	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: make([]byte, 32)}}}
	after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob@hostB"})
	if after != nil {
		after()
	}
	if ev := sink.next(t); ev.Kind != KindAccepted {
		t.Fatalf("report = %v, want accepted", ev.Kind)
	}
	if ev := sink.next(t); ev.Kind != KindFailed || ev.Transfer.Reason != "source_changed" {
		t.Fatalf("report = %v/%q, want failed/source_changed", ev.Kind, ev.Transfer.Reason)
	}
	sends := local.recordedSends()
	last := sends[len(sends)-1].GetFile().GetResult()
	if last == nil || last.GetOutcome() != "failed" || last.GetReason() != "source_changed" || last.GetSecurityWarning() {
		t.Errorf("result = %+v, want failed source_changed without a warning", last)
	}
}

func TestConcurrentAcceptOneWins(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	sink := newReportSink(1)
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()

	offerID := "abcdefab-0000-4000-8000-000000000010"
	e.Dispatch(offerDelivery(makeOffer(offerID, 5, deliveryInline), true))
	sink.next(t)

	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, errs[i] = e.AcceptFile(context.Background(), offerID)
		}(i)
	}
	wg.Wait()

	ok := 0
	for _, err := range errs {
		if err == nil {
			ok++
			continue
		}
		var ee *Error
		if !errors.As(err, &ee) || ee.Code != "invalid_argument" {
			t.Errorf("losing AcceptFile error = %v, want invalid_argument", err)
		}
	}
	if ok != 1 {
		t.Fatalf("%d AcceptFile calls succeeded, want exactly 1", ok)
	}
	if sends := local.recordedSends(); len(sends) != 1 {
		t.Errorf("got %d sends, want one accept", len(sends))
	}
}

func TestAcceptDuringOfferSendAccepted(t *testing.T) {
	sink := newReportSink(2)
	local := &fakeLocal{}
	var e *Engine
	local.setSend(func(req *localpb.SendRequest) error {
		if req.GetFile().GetOffer() == nil {
			return nil
		}
		accept := &localpb.FileMessage{
			OfferId: req.GetFile().GetOfferId(),
			Kind:    &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: make([]byte, 32)}},
		}
		// An engine that makes a reply wait on the offer send would deadlock if
		// Dispatch ran here on the send goroutine.
		go func() {
			if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob@" + testFingerprint}); after != nil {
				after()
			}
		}()
		return nil
	})
	e = NewEngine(EngineConfig{
		Local:   func() (localpb.LocalClient, string, bool) { return local, "a", true },
		OnEvent: sink.onEvent,
	})
	defer e.Close()

	path := writeFile(t, 4)
	if _, err := e.SendFile(context.Background(), "bob@"+testFingerprint, path, Options{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if ev := sink.next(t); ev.Kind != KindOfferSent {
		t.Fatalf("first report = %v, want offer_sent", ev.Kind)
	}
	if ev := sink.next(t); ev.Kind != KindAccepted {
		t.Fatalf("second report = %v, want accepted", ev.Kind)
	}
	list := e.Transfers().Outgoing
	if len(list) != 1 || (list[0].State != StateAccepted && list[0].State != StateTransferring) {
		t.Fatalf("outgoing = %+v, want accepted or transferring", list)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		sends := local.recordedSends()
		if len(sends) >= 2 && sends[len(sends)-1].GetFile().GetContent() != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("content was not sent after an accept during the offer send: %+v", sends)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestSourceReleasedAtDecline(t *testing.T) {
	sink := newReportSink(2)
	local := &fakeLocal{}
	e := newSendEngine(local, "a", sink)
	defer e.Close()

	path := writeFile(t, 4)
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	sink.next(t)

	e.mu.Lock()
	src := e.entries[offer.OfferID].source
	e.mu.Unlock()
	if src == nil {
		t.Fatal("the source was dropped before the decline")
	}
	decline := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: "declined"}}}
	e.Dispatch(&localpb.Delivery{File: decline, SenderUniqueAddress: "bob@hostB"})
	sink.next(t)

	e.mu.Lock()
	ent := e.entries[offer.OfferID]
	hasSource := ent.source != nil
	hasInline := ent.inline != nil
	e.mu.Unlock()
	if hasSource || hasInline {
		t.Errorf("declined transfer kept source=%v inline=%v", hasSource, hasInline)
	}
	if err := src.f.Close(); !errors.Is(err, os.ErrClosed) {
		t.Errorf("source descriptor is still open after the decline: %v", err)
	}
}

func TestLateContentAfterCancelIgnored(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, local, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID, token, _ := acceptIncoming(t, e)
	sink.next(t)

	if err := e.CancelTransfer(context.Background(), offerID); err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
	sink.next(t)
	events := len(sink.events())
	sends := len(local.recordedSends())

	content := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte("hello")}}}
	if after := e.Dispatch(&localpb.Delivery{File: content, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
		t.Error("late content produced a response")
	}
	if got := len(local.recordedSends()); got != sends {
		t.Errorf("late content sent %d messages", got-sends)
	}
	if got := len(sink.events()); got != events {
		t.Errorf("late content reported %d events", got-events)
	}
	if got := e.Transfers().Incoming[0].State; got != StateCancelled {
		t.Errorf("state = %v, want cancelled", got)
	}
	if err := e.DeclineFile(context.Background(), offerID, "x"); err == nil {
		t.Error("DeclineFile after cancel succeeded")
	} else {
		var ee *Error
		if !errors.As(err, &ee) || ee.Code != "invalid_argument" {
			t.Errorf("DeclineFile after cancel = %v, want invalid_argument", err)
		}
	}
}

func TestSourceChangedResultNotifiesReceiver(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, _, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID, _, _ := acceptIncoming(t, e)
	sink.next(t)

	res := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "failed", Reason: "source_changed"}}}
	e.Dispatch(&localpb.Delivery{File: res, SenderUniqueAddress: "alice@" + testFingerprint})
	got := sink.next(t)
	if got.Kind != KindFailed || got.Transfer.Reason != "source_changed" || got.Transfer.SecurityWarning {
		t.Fatalf("report = %v/%q/%v, want failed/source_changed/no warning", got.Kind, got.Transfer.Reason, got.Transfer.SecurityWarning)
	}
	assertPartGone(t, dir)
}

func TestBrokerCallsCarryCallerDeadline(t *testing.T) {
	deadline := time.Now().Add(time.Minute)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	dir := filepath.Join(t.TempDir(), "inbox")
	policyFn := func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return receivePolicy(dir), nil }

	// AcceptFile carries the caller's deadline on its accept send.
	acceptLocal := &fakeLocal{policyFn: policyFn}
	acceptEng := newReceiveEngine(t, acceptLocal, newReportSink(1), true)
	acceptID := "abcdefab-0000-4000-8000-000000000020"
	acceptEng.Dispatch(offerDelivery(makeOffer(acceptID, 5, deliveryInline), true))
	if _, err := acceptEng.AcceptFile(ctx, acceptID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	assertDeadline(t, acceptLocal.lastSendCtx(), deadline)
	acceptEng.Close()

	// DeclineFile carries the caller's deadline on its decline send.
	declineLocal := &fakeLocal{policyFn: policyFn}
	declineEng := newReceiveEngine(t, declineLocal, newReportSink(1), true)
	declineID := "abcdefab-0000-4000-8000-000000000021"
	declineEng.Dispatch(offerDelivery(makeOffer(declineID, 5, deliveryInline), true))
	if err := declineEng.DeclineFile(ctx, declineID, "no"); err != nil {
		t.Fatalf("DeclineFile: %v", err)
	}
	assertDeadline(t, declineLocal.lastSendCtx(), deadline)
	declineEng.Close()

	// CancelTransfer carries the caller's deadline on its result send.
	cancelLocal := &fakeLocal{policyFn: policyFn}
	cancelEng := newReceiveEngine(t, cancelLocal, newReportSink(1), true)
	cancelID := "abcdefab-0000-4000-8000-000000000022"
	cancelEng.Dispatch(offerDelivery(makeOffer(cancelID, 5, deliveryInline), true))
	if err := cancelEng.CancelTransfer(ctx, cancelID); err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
	assertDeadline(t, cancelLocal.lastSendCtx(), deadline)
	cancelEng.Close()
}

func assertDeadline(t *testing.T, ctx context.Context, want time.Time) {
	t.Helper()
	if ctx == nil {
		t.Fatal("no send context was recorded")
	}
	got, ok := ctx.Deadline()
	if !ok || !got.Equal(want) {
		t.Errorf("send context deadline = %v (%v), want %v", got, ok, want)
	}
}

func TestAcceptNoWriteReportsAndClosesDir(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "inbox")
	sink := newReportSink(1)
	local := &fakeLocal{}
	local.setPolicy(func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return receivePolicy(dir), nil })
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()

	offerID := "abcdefab-0000-4000-8000-000000000030"
	e.Dispatch(offerDelivery(makeOffer(offerID, 5, deliveryInline), true))
	sink.next(t)

	local.setPolicy(func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		p := receivePolicy(dir)
		p.NoWriteDirs = []string{root}
		return p, nil
	})
	_, err := e.AcceptFile(context.Background(), offerID)
	var ee *Error
	if !errors.As(err, &ee) || ee.Code != "invalid_argument" || !strings.Contains(ee.Text, "no-write entry") {
		t.Fatalf("AcceptFile error = %v, want a no-write refusal", err)
	}
	reports := local.recordedReports()
	if len(reports) != 1 || reports[0].GetKind() != localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED {
		t.Errorf("reports = %+v, want one file_write_refused", reports)
	}
}

func TestCompletedResultRepeatedWithNewID(t *testing.T) {
	aSink := newReportSink(3)
	bSink := newReportSink(2)
	dir := filepath.Join(t.TempDir(), "inbox")
	aLocal := &fakeLocal{}
	bLocal := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	aEng := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return aLocal, "a", true }, OnEvent: aSink.onEvent})
	bEng := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return bLocal, "b", true }, AcceptOffers: true, OnEvent: bSink.onEvent})
	defer aEng.Close()
	defer bEng.Close()
	const bAddr = "bob [bb]@" + testFingerprint
	aLocal.setSend(routeFunc(bEng, bAddr, true))
	bLocal.setSend(routeFunc(aEng, "alice@"+testFingerprint, true))

	path := writeFile(t, 64)
	want, _ := os.ReadFile(path)
	offer, err := aEng.SendFile(context.Background(), bAddr, path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	aSink.next(t) // offer_sent
	bSink.next(t) // offered
	if _, err := bEng.AcceptFile(context.Background(), offer.OfferID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	aSink.next(t) // accepted
	aSink.next(t) // completed
	bSink.next(t) // received

	before := len(bLocal.recordedSends())
	completedID := bLocal.recordedSends()[before-1].GetMessageId()
	bEng.mu.Lock()
	token := append([]byte(nil), bEng.entries[offer.OfferID].token...)
	bEng.mu.Unlock()
	events := len(bSink.events())

	repeat := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: want}}}
	if after := bEng.Dispatch(&localpb.Delivery{File: repeat, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
		after()
	}
	sends := bLocal.recordedSends()
	if len(sends) != before+1 {
		t.Fatalf("got %d sends, want one repeated result", len(sends)-before)
	}
	got := sends[before].GetMessageId()
	if got == completedID {
		t.Errorf("the repeated result reused message id %q, want a new one", got)
	}
	if !ValidOfferID(got) {
		t.Errorf("repeated result message id %q is not canonical", got)
	}
	if got := len(bSink.events()); got != events {
		t.Errorf("repeated content reported %d events", got-events)
	}
}

// waitDecision reads reports until one ends the offer's decision or failure,
// then returns every report delivered so far.
func waitDecision(t *testing.T, sink *reportSink) []Event {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-sink.ch:
			switch ev.Kind {
			case KindAccepted, KindDeclined, KindExpired, KindFailed, KindCompleted, KindCancelled:
				return sink.events()
			}
		case <-deadline:
			t.Fatal("decision report did not arrive")
			return nil
		}
	}
}

// waitOfferSendIdle waits for the entry's first offer send to release sendMu
// and for any report it enqueues after releasing it to reach the sink.
func waitOfferSendIdle(t *testing.T, e *Engine, offerID string) {
	t.Helper()
	e.mu.Lock()
	ent := e.entries[offerID]
	e.mu.Unlock()
	if ent == nil {
		t.Fatalf("transfer %s is not in the table", offerID)
	}
	deadline := time.Now().Add(3 * time.Second)
	for !ent.sendMu.TryLock() {
		if time.Now().After(deadline) {
			t.Fatal("the offer send still holds sendMu")
		}
		time.Sleep(time.Millisecond)
	}
	ent.sendMu.Unlock()
	time.Sleep(20 * time.Millisecond)
}

// eventKinds returns the kind of each report in order.
func eventKinds(events []Event) []EventKind {
	kinds := make([]EventKind, len(events))
	for i, ev := range events {
		kinds[i] = ev.Kind
	}
	return kinds
}

// sameKinds reports whether events have exactly the kinds want in order.
func sameKinds(events []Event, want []EventKind) bool {
	if len(events) != len(want) {
		return false
	}
	for i := range want {
		if events[i].Kind != want[i] {
			return false
		}
	}
	return true
}

// TestDeclineDuringOfferSendReportsOfferSentFirst checks that a decline
// dispatched while the offer's first send is in flight reports offer_sent
// first and then the decline, for a send that succeeds and one that fails
// retryably, and that the offer is not sent again.
func TestDeclineDuringOfferSendReportsOfferSentFirst(t *testing.T) {
	const declineReason = "not_wanted"
	for _, tc := range []struct {
		name     string
		offerErr error
	}{
		{name: "send succeeds"},
		{name: "delivery unknown", offerErr: peerstestErrorStatus(codes.Unavailable, localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, "unknown")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newFakeClock()
			sink := newReportSink(2)
			local := &fakeLocal{}
			var e *Engine
			local.setSend(func(req *localpb.SendRequest) error {
				if req.GetFile().GetOffer() == nil {
					return nil
				}
				decline := &localpb.FileMessage{OfferId: req.GetFile().GetOfferId(), Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: declineReason}}}
				dispatched := make(chan struct{})
				go func() {
					if after := e.Dispatch(&localpb.Delivery{File: decline, SenderUniqueAddress: "bob@hostB"}); after != nil {
						after()
					}
					close(dispatched)
				}()
				select {
				case <-dispatched:
				case <-time.After(2 * time.Second):
				}
				return tc.offerErr
			})
			e = NewEngine(EngineConfig{
				Local:   func() (localpb.LocalClient, string, bool) { return local, "a", true },
				clock:   clock,
				OnEvent: sink.onEvent,
			})
			defer e.Close()

			path := writeFile(t, 8)
			offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
			if err != nil {
				t.Fatalf("SendFile: %v", err)
			}
			waitDecision(t, sink)
			waitOfferSendIdle(t, e, offer.OfferID)
			events := sink.events()
			if !sameKinds(events, []EventKind{KindOfferSent, KindDeclined}) {
				t.Fatalf("reports = %v, want [offer_sent declined]", eventKinds(events))
			}
			if events[0].Transfer.State != StateOffered {
				t.Errorf("offer_sent report state = %v, want offered", events[0].Transfer.State)
			}
			if events[1].Transfer.State != StateDeclined || events[1].Transfer.Reason != declineReason {
				t.Fatalf("declined report = %v/%q, want declined/%q", events[1].Transfer.State, events[1].Transfer.Reason, declineReason)
			}
			if got := e.Transfers().Outgoing[0].State; got != StateDeclined {
				t.Errorf("state = %v, want declined", got)
			}
			clock.advance(2 * time.Second)
			if sends := sendsOfKind(local, "offer"); len(sends) != 1 {
				t.Errorf("offer sends = %d, want only the first", len(sends))
			}
		})
	}
}

// TestReplyDuringOfferSendOutlivesRefusal checks that an accept or decline
// arriving while the offer's first send is in flight prevails over that send's
// definite or busy refusal.
func TestReplyDuringOfferSendOutlivesRefusal(t *testing.T) {
	t.Run("accept then definite refusal", func(t *testing.T) {
		sink := newReportSink(2)
		local := &fakeLocal{}
		var e *Engine
		local.setSend(func(req *localpb.SendRequest) error {
			if req.GetFile().GetOffer() == nil {
				return nil
			}
			accept := &localpb.FileMessage{
				OfferId: req.GetFile().GetOfferId(),
				Kind:    &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: make([]byte, 32)}},
			}
			dispatched := make(chan struct{})
			go func() {
				if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob@" + testFingerprint}); after != nil {
					after()
				}
				close(dispatched)
			}()
			select {
			case <-dispatched:
			case <-time.After(2 * time.Second):
			}
			return peerstestErrorStatus(codes.InvalidArgument, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "bad offer")
		})
		e = NewEngine(EngineConfig{
			Local:   func() (localpb.LocalClient, string, bool) { return local, "a", true },
			OnEvent: sink.onEvent,
		})
		defer e.Close()

		path := writeFile(t, 4)
		offer, err := e.SendFile(context.Background(), "bob@"+testFingerprint, path, Options{})
		if err != nil {
			t.Fatalf("SendFile: %v", err)
		}
		waitDecision(t, sink)
		waitOfferSendIdle(t, e, offer.OfferID)
		events := sink.events()
		if !sameKinds(events, []EventKind{KindOfferSent, KindAccepted}) {
			t.Fatalf("reports = %v, want [offer_sent accepted]", eventKinds(events))
		}
		state := e.Transfers().Outgoing[0].State
		if state != StateAccepted && state != StateTransferring {
			t.Fatalf("state = %v, want accepted or transferring", state)
		}
		deadline := time.Now().Add(2 * time.Second)
		for {
			if sends := sendsOfKind(local, "content"); len(sends) == 1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("content was not sent after the accept during the offer send: %+v", local.recordedSends())
			}
			time.Sleep(5 * time.Millisecond)
		}
	})

	t.Run("decline then busy refusal", func(t *testing.T) {
		const declineReason = "not_wanted"
		sink := newReportSink(2)
		local := &fakeLocal{}
		var e *Engine
		local.setSend(func(req *localpb.SendRequest) error {
			if req.GetFile().GetOffer() == nil {
				return nil
			}
			decline := &localpb.FileMessage{OfferId: req.GetFile().GetOfferId(), Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: declineReason}}}
			dispatched := make(chan struct{})
			go func() {
				if after := e.Dispatch(&localpb.Delivery{File: decline, SenderUniqueAddress: "bob@hostB"}); after != nil {
					after()
				}
				close(dispatched)
			}()
			select {
			case <-dispatched:
			case <-time.After(2 * time.Second):
			}
			return peerstestErrorStatus(codes.ResourceExhausted, localpb.ErrorCode_ERROR_CODE_BUSY, "too many offers")
		})
		e = NewEngine(EngineConfig{
			Local:   func() (localpb.LocalClient, string, bool) { return local, "a", true },
			OnEvent: sink.onEvent,
		})
		defer e.Close()

		path := writeFile(t, 4)
		offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
		if err != nil {
			t.Fatalf("SendFile: %v", err)
		}
		waitDecision(t, sink)
		waitOfferSendIdle(t, e, offer.OfferID)
		events := sink.events()
		if !sameKinds(events, []EventKind{KindOfferSent, KindDeclined}) {
			t.Fatalf("reports = %v, want [offer_sent declined]", eventKinds(events))
		}
		if events[1].Transfer.State != StateDeclined || events[1].Transfer.Reason != declineReason {
			t.Fatalf("declined report = %v/%q, want declined/%q", events[1].Transfer.State, events[1].Transfer.Reason, declineReason)
		}
		out := e.Transfers().Outgoing[0]
		if out.State != StateDeclined || out.Reason != declineReason {
			t.Errorf("state/reason = %v/%q, want declined/%q", out.State, out.Reason, declineReason)
		}
	})
}

// TestAcceptDuringOfferResendNoPeerRace checks that an accept arriving while
// a retryable first offer send starts the resend does not race with the
// resend's peer read.
func TestAcceptDuringOfferResendNoPeerRace(t *testing.T) {
	clock := newFakeClock()
	sink := newReportSink(2)
	local := &fakeLocal{}
	var e *Engine
	resendStarted := make(chan struct{})
	acceptDone := make(chan struct{})
	var once sync.Once
	local.setSend(func(req *localpb.SendRequest) error {
		if req.GetFile().GetOffer() == nil {
			return nil
		}
		offerID := req.GetFile().GetOfferId()
		once.Do(func() {
			go func() {
				defer close(acceptDone)
				<-resendStarted
				accept := &localpb.FileMessage{
					OfferId: offerID,
					Kind:    &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: make([]byte, 32)}},
				}
				if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob@" + testFingerprint}); after != nil {
					after()
				}
			}()
		})
		return peerstestErrorStatus(codes.Unavailable, localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, "unknown")
	})
	e = NewEngine(EngineConfig{
		Local:   func() (localpb.LocalClient, string, bool) { return local, "a", true },
		clock:   clock,
		OnEvent: sink.onEvent,
	})
	defer e.Close()
	old := beforeOfferResend
	beforeOfferResend = func() {
		close(resendStarted)
		time.Sleep(50 * time.Millisecond)
	}
	defer func() { beforeOfferResend = old }()

	path := writeFile(t, 4)
	if _, err := e.SendFile(context.Background(), "bob@hostB", path, Options{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	select {
	case <-acceptDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the accept did not finish")
	}
	events := waitDecision(t, sink)
	if !sameKinds(events, []EventKind{KindOfferSent, KindAccepted}) {
		t.Fatalf("reports = %v, want [offer_sent accepted]", eventKinds(events))
	}
	state := e.Transfers().Outgoing[0].State
	if state != StateAccepted && state != StateTransferring {
		t.Fatalf("state = %v, want accepted or transferring", state)
	}
}

func TestCancelDuringFinishPublishesOnce(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, local, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID, token, _ := acceptIncoming(t, e)
	sink.next(t)

	entered := make(chan struct{})
	release := make(chan struct{})
	old := beforePartFinish
	beforePartFinish = func() {
		close(entered)
		<-release
	}
	defer func() { beforePartFinish = old }()

	content := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte("hello")}}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if after := e.Dispatch(&localpb.Delivery{File: content, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
			after()
		}
	}()
	<-entered
	cancelErr := make(chan error, 1)
	go func() { cancelErr <- e.CancelTransfer(context.Background(), offerID) }()
	time.Sleep(50 * time.Millisecond)
	close(release)
	<-done
	if err := <-cancelErr; err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}

	// Publication began before the cancel, so the transfer ends completed and
	// the agent learns the path.
	list := e.Transfers().Incoming
	if len(list) != 1 || list[0].State != StateCompleted || list[0].LocalPath == "" {
		t.Fatalf("incoming = %+v, want completed with a local path", list)
	}
	// One report for the completion, none for a cancel. The report is delivered
	// on the engine's report goroutine, so wait for it rather than reading the
	// queue immediately.
	if ev := sink.next(t); ev.Kind != KindReceived || ev.Transfer.State != StateCompleted {
		t.Fatalf("report = %v/%v, want received/completed", ev.Kind, ev.Transfer.State)
	}
	select {
	case extra := <-sink.ch:
		t.Errorf("unexpected report %v after the completion", extra.Kind)
	case <-time.After(200 * time.Millisecond):
	}
	if got := len(sink.events()); got != 2 {
		t.Errorf("got %d reports, want offered and received only", got)
	}
	results := 0
	for _, req := range local.recordedSends() {
		if r := req.GetFile().GetResult(); r != nil {
			results++
		}
	}
	if results != 1 {
		t.Errorf("got %d results, want exactly 1", results)
	}
}

func TestTransfersDuringCompletionRace(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, _, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID, token, _ := acceptIncoming(t, e)
	sink.next(t)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = e.Transfers()
			}
		}
	}()
	content := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte("hello")}}}
	if after := e.Dispatch(&localpb.Delivery{File: content, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
		after()
	}
	close(stop)
	wg.Wait()
	if got := e.Transfers().Incoming[0].State; got != StateCompleted {
		t.Errorf("state = %v, want completed", got)
	}
}

func TestCompletedOutgoingKeepsName(t *testing.T) {
	sink := newReportSink(2)
	local := &fakeLocal{}
	e := newSendEngine(local, "a", sink)
	defer e.Close()
	path := writeFile(t, 4)
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	sink.next(t) // offer_sent
	accept := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: make([]byte, 32)}}}
	if after := e.Dispatch(&localpb.Delivery{File: accept, SenderUniqueAddress: "bob@hostB"}); after != nil {
		after()
	}
	res := &localpb.FileMessage{OfferId: offer.OfferID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "completed", Bytes: 4}}}
	e.Dispatch(&localpb.Delivery{File: res, SenderUniqueAddress: "bob@hostB"})
	list := e.Transfers().Outgoing
	if len(list) != 1 || list[0].Name != "f.txt" {
		t.Fatalf("outgoing = %+v, want Name f.txt", list)
	}
}

func TestOfferSentCarriesExpiry(t *testing.T) {
	sink := newReportSink(1)
	local := &fakeLocal{}
	e := newSendEngine(local, "a", sink)
	defer e.Close()
	path := writeFile(t, 4)
	if _, err := e.SendFile(context.Background(), "bob@hostB", path, Options{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	ev := sink.next(t)
	if ev.Kind != KindOfferSent {
		t.Fatalf("report = %v, want offer_sent", ev.Kind)
	}
	if ev.Source == nil || ev.Source.Expires.IsZero() {
		t.Errorf("offer-sent source has no expiry: %+v", ev.Source)
	}
}

func TestCancelDuringHashingSendsCancelled(t *testing.T) {
	sink := newReportSink(1)
	local := &fakeLocal{}
	attempted := make(chan struct{}, 1)
	local.setSend(func(req *localpb.SendRequest) error {
		if req.GetFile().GetOffer() != nil {
			attempted <- struct{}{}
			return peerstestErrorStatus(codes.Unavailable, localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, "unknown")
		}
		return nil
	})
	e := newSendEngine(local, "a", sink)
	defer e.Close()
	path := writeFile(t, 4)
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	<-attempted
	time.Sleep(20 * time.Millisecond)
	if err := e.CancelTransfer(context.Background(), offer.OfferID); err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
	found := false
	for _, req := range local.recordedSends() {
		if r := req.GetFile().GetResult(); r != nil && r.GetOutcome() == "cancelled" && req.GetFile().GetOfferId() == offer.OfferID {
			found = true
		}
	}
	if !found {
		t.Error("cancelling a hashing transfer after the offer send sent no cancelled result")
	}
}

func TestDeclineFileSetsReason(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, _, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID := "abcdefab-0000-4000-8000-000000000040"
	if after := e.Dispatch(offerDelivery(makeOffer(offerID, 5, deliveryInline), true)); after != nil {
		after()
	}
	sink.next(t) // offered
	if got := e.Transfers().Incoming[0]; !got.Ended.IsZero() {
		t.Errorf("offered transfer Ended = %v, want zero while active", got.Ended)
	}
	if err := e.DeclineFile(context.Background(), offerID, "no"); err != nil {
		t.Fatalf("DeclineFile: %v", err)
	}
	got := e.Transfers().Incoming[0]
	if got.Reason != "declined" {
		t.Errorf("reason = %q, want declined", got.Reason)
	}
	if got.Ended.IsZero() {
		t.Error("declined transfer Ended is zero, want the terminal time")
	}
}

func TestPublishReplySurvivesClose(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, local, sink := newAcceptedReceiver(t, dir)
	offerID, token, _ := acceptIncoming(t, e)
	sink.next(t) // offered

	content := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte("hello")}}}
	after := e.Dispatch(&localpb.Delivery{File: content, SenderUniqueAddress: "alice@" + testFingerprint})
	if after == nil {
		t.Fatal("the content got no answer")
	}

	// Closing begins after the publication finished but before its answer ran;
	// Close itself must send the completed result.
	e.MarkClosing()
	e.Close()
	after()

	found := false
	for _, req := range local.recordedSends() {
		if r := req.GetFile().GetResult(); r != nil && r.GetOutcome() == "completed" {
			found = true
		}
	}
	if !found {
		t.Error("Close dropped the completed answer of a finished publication")
	}
}

func TestPublishReplyInFlightSurvivesClose(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, local, sink := newAcceptedReceiver(t, dir)
	offerID, token, _ := acceptIncoming(t, e)
	sink.next(t) // offered

	started := make(chan struct{})
	allow := make(chan struct{})
	delivered := make(chan struct{})
	local.setSendCtx(func(ctx context.Context, req *localpb.SendRequest) error {
		if req.GetFile().GetResult() == nil {
			return nil
		}
		close(started)
		select {
		case <-ctx.Done():
			return status.Error(codes.Canceled, "answer cancelled")
		case <-allow:
		}
		if err := ctx.Err(); err != nil {
			return status.Error(codes.Canceled, err.Error())
		}
		close(delivered)
		return nil
	})

	content := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte("hello")}}}
	after := e.Dispatch(&localpb.Delivery{File: content, SenderUniqueAddress: "alice@" + testFingerprint})
	if after == nil {
		t.Fatal("the content got no answer")
	}
	done := make(chan struct{})
	go func() {
		after()
		close(done)
	}()
	<-started

	closed := make(chan struct{})
	go func() {
		e.Close()
		close(closed)
	}()
	// Wait until the engine's own context is cancelled, so releasing the answer
	// cannot race the close.
	deadline := time.Now().Add(3 * time.Second)
	for e.ctx.Err() == nil {
		if time.Now().After(deadline) {
			t.Fatal("Close did not cancel the engine's context")
		}
		time.Sleep(time.Millisecond)
	}
	close(allow)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the answer outlived its bound")
	}
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not return")
	}
	select {
	case <-delivered:
	case <-time.After(time.Second):
		t.Error("closing cancelled the completed answer in flight")
	}
}

func TestCompletedContentRepeatLeavesOneFileAndNoReports(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, local, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID, token, _ := acceptIncoming(t, e)
	sink.next(t) // offered

	content := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte("hello")}}}
	if after := e.Dispatch(&localpb.Delivery{File: content, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
		after()
	}
	sink.next(t) // received
	before := len(local.recordedSends())

	repeat := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte("hello")}}}
	if after := e.Dispatch(&localpb.Delivery{File: repeat, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
		after()
	}
	sends := local.recordedSends()
	if len(sends) != before+1 {
		t.Fatalf("got %d new sends, want one stored result", len(sends)-before)
	}
	if r := sends[len(sends)-1].GetFile().GetResult(); r == nil || r.GetOutcome() != "completed" {
		t.Fatalf("answer = %+v, want the completed result again", sends[len(sends)-1].GetFile())
	}
	if got := len(local.recordedReports()); got != 0 {
		t.Errorf("the repeated content made %d FileEvent reports, want none", got)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading the receiving directory: %v", err)
	}
	if len(entries) != 1 {
		t.Errorf("receiving directory holds %d entries, want one file", len(entries))
	}
}

func TestCompletedContentWrongToken(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, local, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID, token, _ := acceptIncoming(t, e)
	sink.next(t)

	content := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte("hello")}}}
	if after := e.Dispatch(&localpb.Delivery{File: content, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
		after()
	}
	sink.next(t) // received

	before := len(local.recordedSends())
	wrong := make([]byte, 32)
	bad := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: wrong, Raw: []byte("HELLO")}}}
	if after := e.Dispatch(&localpb.Delivery{File: bad, SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
		after()
	}
	sends := local.recordedSends()
	if len(sends) != before+1 {
		t.Fatalf("got %d new sends, want one token_rejected result", len(sends)-before)
	}
	r := sends[len(sends)-1].GetFile().GetResult()
	if r == nil || r.GetOutcome() != "failed" || r.GetReason() != "token_rejected" || !r.GetSecurityWarning() {
		t.Errorf("result = %+v, want failed token_rejected with a warning", r)
	}
	if got := e.Transfers().Incoming[0].State; got != StateCompleted {
		t.Errorf("state = %v, want completed", got)
	}
}

func TestCloseDuringHashingAndTransfersRace(t *testing.T) {
	local := &fakeLocal{}
	local.setSend(func(req *localpb.SendRequest) error {
		if req.GetFile().GetOffer() != nil {
			return peerstestErrorStatus(codes.Unavailable, localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, "unknown")
		}
		return nil
	})
	e := NewEngine(EngineConfig{
		Local:   func() (localpb.LocalClient, string, bool) { return local, "a", true },
		OnEvent: func(Event) {},
	})
	for i := 0; i < 4; i++ {
		if _, err := e.SendFile(context.Background(), "bob@hostB", writeFile(t, 8+i), Options{}); err != nil {
			t.Fatalf("SendFile: %v", err)
		}
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = e.Transfers()
			}
		}
	}()
	e.Close()
	close(stop)
	wg.Wait()
}

// fullReceiveDir returns a receiving directory holding a file larger than a
// one-mebibyte quota.
func fullReceiveDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "inbox")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	big := make([]byte, 2<<20)
	if err := os.WriteFile(filepath.Join(dir, "big"), big, 0o600); err != nil {
		t.Fatalf("writing the usage file: %v", err)
	}
	return dir
}

func TestOfferQuotaDecline(t *testing.T) {
	dir := fullReceiveDir(t)
	sink := newReportSink(1)
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		p := receivePolicy(dir)
		p.ReceiveQuotaMib = 1
		return p, nil
	}}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()
	offerID := "abcdefab-0000-4000-8000-000000000050"
	after := e.Dispatch(offerDelivery(makeOfferWithData(offerID, []byte("hello"), deliveryInline), true))
	if after == nil {
		t.Fatal("no decline returned")
	}
	after()
	if got := local.recordedSends()[0].GetFile().GetDecline().GetReason(); got != "quota" {
		t.Errorf("decline reason = %q, want quota", got)
	}
	ev := sink.next(t)
	if ev.Kind != KindDeclined || ev.Transfer.Reason != "quota" {
		t.Fatalf("report = %v/%q, want declined/quota", ev.Kind, ev.Transfer.Reason)
	}
}

func TestOfferNoSpaceDecline(t *testing.T) {
	sink := newReportSink(1)
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		p := receivePolicy(dir)
		p.MinFreeMib = 1 << 30
		return p, nil
	}}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()
	offerID := "abcdefab-0000-4000-8000-000000000051"
	after := e.Dispatch(offerDelivery(makeOfferWithData(offerID, []byte("hello"), deliveryInline), true))
	if after == nil {
		t.Fatal("no decline returned")
	}
	after()
	if got := local.recordedSends()[0].GetFile().GetDecline().GetReason(); got != "no_space" {
		t.Errorf("decline reason = %q, want no_space", got)
	}
	ev := sink.next(t)
	if ev.Kind != KindDeclined || ev.Transfer.Reason != "no_space" {
		t.Fatalf("report = %v/%q, want declined/no_space", ev.Kind, ev.Transfer.Reason)
	}
}

func TestOfferSenderNotAllowedBeforeQuota(t *testing.T) {
	dir := fullReceiveDir(t)
	sink := newReportSink(1)
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		p := receivePolicy(dir)
		p.ReceiveQuotaMib = 1
		return p, nil
	}}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()
	offerID := "abcdefab-0000-4000-8000-000000000052"
	after := e.Dispatch(offerDelivery(makeOfferWithData(offerID, []byte("hello"), deliveryInline), false))
	if after == nil {
		t.Fatal("no decline returned")
	}
	after()
	if got := local.recordedSends()[0].GetFile().GetDecline().GetReason(); got != "sender_not_allowed" {
		t.Errorf("decline reason = %q, want sender_not_allowed before quota", got)
	}
	if len(sink.events()) != 0 {
		t.Errorf("sender_not_allowed reported: %v", sink.events())
	}
}

func TestOfferReservationReleasedBetweenOffers(t *testing.T) {
	sink := newReportSink(2)
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		p := receivePolicy(dir)
		p.ReceiveQuotaMib = 1
		return p, nil
	}}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()
	for _, id := range []string{"abcdefab-0000-4000-8000-000000000060", "abcdefab-0000-4000-8000-000000000061"} {
		if after := e.Dispatch(offerDelivery(makeOffer(id, 600000, deliveryInline), true)); after != nil {
			after()
		}
	}
	sink.next(t)
	sink.next(t)
	if n := len(e.Transfers().Incoming); n != 2 {
		t.Fatalf("admitted %d offers, want 2 (a reservation leaked between them)", n)
	}
}

func TestSendFileHonorsCallerContext(t *testing.T) {
	sink := newReportSink(1)
	local := &fakeLocal{}
	e := newSendEngine(local, "a", sink)
	defer e.Close()
	path := writeFile(t, 4)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := e.SendFile(ctx, "bob@hostB", path, Options{}); err == nil {
		t.Fatal("SendFile with an ended context succeeded")
	}
}

func TestInlineBoundaryExactlyInlineMax(t *testing.T) {
	sink := newReportSink(1)
	local := &fakeLocal{}
	e := newSendEngine(local, "a", sink)
	defer e.Close()
	path := writeFile(t, InlineMax)
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile at InlineMax: %v", err)
	}
	if offer.Delivery != deliveryInline {
		t.Errorf("delivery = %q, want inline at exactly InlineMax", offer.Delivery)
	}
	sink.next(t)
}

func TestCloseRemovesPartFile(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, _, sink := newAcceptedReceiver(t, dir)
	offerID, _, _ := acceptIncoming(t, e)
	_ = offerID
	sink.next(t)
	e.Close()
	entries, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, ent := range entries {
		if strings.HasPrefix(ent.Name(), partPrefix) {
			t.Errorf("Close left the part file %q", ent.Name())
		}
	}
}

func TestSendOfferGrewPastInline(t *testing.T) {
	local := &fakeLocal{}
	e := newSendEngine(local, "a", newReportSink(1))
	defer e.Close()
	policy, err := ParsePolicy(testPolicy())
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	path := writeFile(t, 10)
	src, err := OpenSource(context.Background(), policy, SourceRequest{Path: path, WorkDir: filepath.Dir(path)})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := f.Write(make([]byte, InlineMax)); err != nil {
		t.Fatalf("grow: %v", err)
	}
	_ = f.Close()

	ent := &entry{offerID: "abcdefab-0000-4000-8000-000000000070", peer: "bob", name: src.name, source: src, size: 10, state: StateHashing}
	e.mu.Lock()
	e.addLocked(ent)
	e.mu.Unlock()
	e.sendOffer(ent, policy)

	e.mu.Lock()
	state, reason := ent.state, ent.reason
	e.mu.Unlock()
	if state != StateFailed || reason != "source_changed" {
		t.Fatalf("state = %v/%q, want failed/source_changed", state, reason)
	}
	if sends := local.recordedSends(); len(sends) != 0 {
		t.Errorf("a channel offer without a key was sent: %+v", sends)
	}
}

func TestCreatePartFailureText(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	sink := newReportSink(1)
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()
	offerID := "abcdefab-0000-4000-8000-000000000071"
	e.Dispatch(offerDelivery(makeOfferWithData(offerID, []byte("hello"), deliveryInline), true))
	sink.next(t)

	old := drawName
	drawName = func() (string, error) { return "fixedname", nil }
	defer func() { drawName = old }()
	// Hold the colliding name locked so the directory's cleanup keeps it, and
	// CreatePart's exclusive create fails with EEXIST on every attempt.
	collide, err := os.OpenFile(filepath.Join(dir, partPrefix+"fixedname"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatalf("pre-creating the colliding part name: %v", err)
	}
	defer func() { _ = collide.Close() }()
	if err := unix.Flock(int(collide.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatalf("locking the colliding name: %v", err)
	}
	_, err = e.AcceptFile(context.Background(), offerID)
	var ee *Error
	if !errors.As(err, &ee) || ee.Code != "invalid_argument" || !strings.Contains(ee.Text, "the receiving directory") {
		t.Fatalf("AcceptFile error = %v, want the receiving directory text", err)
	}
}

func TestCancelWhileDeciding(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	sink := newReportSink(1)
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls int
	var mu sync.Mutex
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n > 1 {
			close(entered)
			<-release
		}
		return receivePolicy(dir), nil
	}}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()
	offerID := "abcdefab-0000-4000-8000-000000000072"
	e.Dispatch(offerDelivery(makeOfferWithData(offerID, []byte("hello"), deliveryInline), true))
	sink.next(t)

	acceptDone := make(chan error, 1)
	go func() { _, err := e.AcceptFile(context.Background(), offerID); acceptDone <- err }()
	<-entered
	if err := e.CancelTransfer(context.Background(), offerID); err == nil {
		t.Error("CancelTransfer during a decision succeeded")
	} else {
		var ee *Error
		if !errors.As(err, &ee) || ee.Code != "invalid_argument" {
			t.Errorf("CancelTransfer during a decision = %v, want invalid_argument", err)
		}
	}
	close(release)
	if err := <-acceptDone; err != nil {
		t.Errorf("AcceptFile after the cancel: %v", err)
	}
}

// resultCount counts the result messages a fake recorded.
func resultCount(local *fakeLocal) int {
	n := 0
	for _, req := range local.recordedSends() {
		if req.GetFile().GetResult() != nil {
			n++
		}
	}
	return n
}

func TestCompletedContentWrongBytesCorrectToken(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "inbox")
	e, local, sink := newAcceptedReceiver(t, dir)
	defer e.Close()
	offerID, token, _ := acceptIncoming(t, e)
	sink.next(t)

	content := func(raw string) *localpb.FileMessage {
		return &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte(raw)}}}
	}
	if after := e.Dispatch(&localpb.Delivery{File: content("hello"), SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
		after()
	}
	sink.next(t) // received

	before := len(local.recordedSends())
	if after := e.Dispatch(&localpb.Delivery{File: content("HELLO"), SenderUniqueAddress: "alice@" + testFingerprint}); after != nil {
		after()
	}
	sends := local.recordedSends()
	if len(sends) != before+1 {
		t.Fatalf("got %d new sends, want one token_rejected result", len(sends)-before)
	}
	r := sends[len(sends)-1].GetFile().GetResult()
	if r == nil || r.GetOutcome() != "failed" || r.GetReason() != "token_rejected" || !r.GetSecurityWarning() {
		t.Errorf("result = %+v, want failed token_rejected with a warning", r)
	}
	if got := e.Transfers().Incoming[0].State; got != StateCompleted {
		t.Errorf("state = %v, want completed", got)
	}
	if got := len(sink.events()); got != 2 {
		t.Errorf("got %d reports, want no report for the repeat", got)
	}
}

func TestCancelOrdersAfterOfferSend(t *testing.T) {
	local := &fakeLocal{}
	entered := make(chan struct{})
	release := make(chan struct{})
	local.setSend(func(req *localpb.SendRequest) error {
		if req.GetFile().GetOffer() != nil {
			close(entered)
			<-release
			return peerstestErrorStatus(codes.Unavailable, localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, "unknown")
		}
		return nil
	})
	e := newSendEngine(local, "a", newReportSink(1))
	defer e.Close()

	path := writeFile(t, 4)
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	<-entered
	cancelErr := make(chan error, 1)
	go func() { cancelErr <- e.CancelTransfer(context.Background(), offer.OfferID) }()
	time.Sleep(50 * time.Millisecond)
	if n := resultCount(local); n != 0 {
		t.Errorf("a cancelled result was sent before the offer send returned (%d results)", n)
	}
	close(release)
	if err := <-cancelErr; err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
	offerIdx, cancelIdx := -1, -1
	for i, req := range local.recordedSends() {
		if req.GetFile().GetOffer() != nil {
			offerIdx = i
		}
		if r := req.GetFile().GetResult(); r != nil && r.GetOutcome() == "cancelled" {
			cancelIdx = i
		}
	}
	if offerIdx < 0 || cancelIdx < 0 || offerIdx > cancelIdx {
		t.Errorf("offer index %d, cancelled result index %d, want the offer first", offerIdx, cancelIdx)
	}
}

func TestSendOfferUsesVerifiedSize(t *testing.T) {
	local := &fakeLocal{}
	e := newSendEngine(local, "a", newReportSink(1))
	defer e.Close()
	policy, err := ParsePolicy(testPolicy())
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	path := writeFile(t, 10)
	src, err := OpenSource(context.Background(), policy, SourceRequest{Path: path, WorkDir: filepath.Dir(path)})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := f.Write(make([]byte, 10)); err != nil {
		t.Fatalf("grow: %v", err)
	}
	_ = f.Close()

	ent := &entry{offerID: "abcdefab-0000-4000-8000-000000000080", peer: "bob", name: src.name, source: src, size: 10, state: StateHashing}
	e.mu.Lock()
	e.addLocked(ent)
	e.mu.Unlock()
	e.sendOffer(ent, policy)

	e.mu.Lock()
	size := ent.size
	e.mu.Unlock()
	if size != 20 {
		t.Errorf("ent.size = %d, want the verified size 20", size)
	}
	for _, req := range local.recordedSends() {
		if o := req.GetFile().GetOffer(); o != nil && o.GetSize() != 20 {
			t.Errorf("offer size = %d, want 20", o.GetSize())
		}
	}
}

func TestCancelReleasesSendMuBeforeResult(t *testing.T) {
	local := &fakeLocal{}
	entered := make(chan struct{})
	release := make(chan struct{})
	local.setSend(func(req *localpb.SendRequest) error {
		if r := req.GetFile().GetResult(); r != nil && r.GetOutcome() == "cancelled" {
			close(entered)
			<-release
		}
		return nil
	})
	sink := newReportSink(1)
	e := newSendEngine(local, "a", sink)
	defer e.Close()

	path := writeFile(t, 4)
	offer, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	sink.next(t) // offer_sent; the offer send has finished

	e.mu.Lock()
	ent := e.entries[offer.OfferID]
	e.mu.Unlock()
	if ent == nil {
		t.Fatal("the transfer is not listed")
	}
	cancelDone := make(chan error, 1)
	go func() { cancelDone <- e.CancelTransfer(context.Background(), offer.OfferID) }()
	<-entered
	if !ent.sendMu.TryLock() {
		t.Error("CancelTransfer still holds sendMu while the cancelled result is sent")
	} else {
		ent.sendMu.Unlock()
	}
	close(release)
	if err := <-cancelDone; err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
}
