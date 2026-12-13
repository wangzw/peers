package transfer

import (
	"context"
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

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// fakeLocal is a LocalClient whose file RPCs a test scripts; every other method
// is the nil embedded interface and must not be called.
type fakeLocal struct {
	localpb.LocalClient

	mu       sync.Mutex
	sends    []*localpb.SendRequest
	reports  []*localpb.FileEventRequest
	sendFn   func(*localpb.SendRequest) error
	policyFn func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error)
}

func (f *fakeLocal) Send(_ context.Context, req *localpb.SendRequest, _ ...grpc.CallOption) (*localpb.SendResponse, error) {
	f.mu.Lock()
	f.sends = append(f.sends, req)
	fn := f.sendFn
	f.mu.Unlock()
	if fn != nil {
		if err := fn(req); err != nil {
			return nil, err
		}
	}
	return &localpb.SendResponse{}, nil
}

func (f *fakeLocal) GetFilePolicy(_ context.Context, req *localpb.FilePolicyRequest, _ ...grpc.CallOption) (*localpb.FilePolicy, error) {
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

func (f *fakeLocal) ReportFileEvent(_ context.Context, req *localpb.FileEventRequest, _ ...grpc.CallOption) (*localpb.FileEventResponse, error) {
	f.mu.Lock()
	f.reports = append(f.reports, req)
	f.mu.Unlock()
	return &localpb.FileEventResponse{}, nil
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
}

func TestSendFileRefusesChannel(t *testing.T) {
	sink := newReportSink(1)
	local := &fakeLocal{}
	e := newSendEngine(local, "agent-1", sink)
	defer e.Close()

	path := writeFile(t, InlineMax+1)
	_, err := e.SendFile(context.Background(), "bob@hostB", path, Options{})
	var ee *Error
	if !errors.As(err, &ee) || ee.Code != "invalid_argument" || ee.Text != channelUnavailableText {
		t.Fatalf("error = %v, want invalid_argument %q", err, channelUnavailableText)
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
	if ev.Kind != KindExpired || ev.Transfer.State != StateExpired {
		t.Fatalf("report = %v/%v, want expired/expired", ev.Kind, ev.Transfer.State)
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
	if ev.Local == nil || ev.Local.ReceiveDir != dir {
		t.Errorf("local = %+v, want receiving dir %q", ev.Local, dir)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("receiving directory exists before AcceptFile: %v", err)
	}
	list := e.Transfers()
	if len(list.Incoming) != 1 || list.Incoming[0].State != StateOffered {
		t.Fatalf("transfers = %+v", list)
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
	if r := local.recordedReports(); len(r) != 1 || r[0].GetKind() != localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED {
		t.Errorf("reports = %+v, want one file_write_refused", r)
	}
}

func TestHandleOfferChannelNotSupported(t *testing.T) {
	sink := newReportSink(1)
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	e := newReceiveEngine(t, local, sink, true)
	defer e.Close()

	offerID := "55555555-5555-4555-8555-555555555555"
	after := e.Dispatch(offerDelivery(makeOffer(offerID, InlineMax+1, deliveryChannel), true))
	if after == nil {
		t.Fatal("no decline returned")
	}
	after()
	if got := local.recordedSends()[0].GetFile().GetDecline().GetReason(); got != "not_supported" {
		t.Errorf("decline reason = %q, want not_supported", got)
	}
	if len(sink.events()) != 0 {
		t.Errorf("channel offer reported: %v", sink.events())
	}
	if n := len(e.Transfers().Incoming); n != 0 {
		t.Errorf("channel offer listed %d transfers", n)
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
