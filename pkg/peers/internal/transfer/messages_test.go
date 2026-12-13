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
