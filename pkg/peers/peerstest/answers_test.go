package peerstest

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

func TestDefaultFilePolicyMatchesI17(t *testing.T) {
	p := DefaultFilePolicy()
	if p.GetReceiveDir() != "" {
		t.Errorf("receive_dir = %q, want empty", p.GetReceiveDir())
	}
	if p.GetReceiveQuotaMib() != 10240 || p.GetMinFreeMib() != 1024 {
		t.Errorf("quota/min free = %d/%d, want 10240/1024", p.GetReceiveQuotaMib(), p.GetMinFreeMib())
	}
	if got, want := p.GetOfferLifetime().AsDuration(), 30*time.Minute; got != want {
		t.Errorf("offer_lifetime = %v, want %v", got, want)
	}
	if got, want := p.GetResumeWindow().AsDuration(), 5*time.Minute; got != want {
		t.Errorf("resume_window = %v, want %v", got, want)
	}
	if got, want := p.GetStallTimeout().AsDuration(), 2*time.Minute; got != want {
		t.Errorf("stall_timeout = %v, want %v", got, want)
	}
	wantNoWrite := []string{
		"/etc", "/usr", "/bin", "/sbin", "/lib", "/lib32", "/lib64", "/boot",
		"/System", "/Library", "/private/etc",
		"~/.ssh", "~/.gnupg", "~/.aws", "~/.config", "~/.local", "~/.bashrc.d",
		"~/.zshrc.d", "~/.ipython", "~/.mozilla", "~/.vscode", "~/.cursor",
		"~/.peers", "~/.claude", "~/.codex", "~/Library/LaunchAgents",
		".git", ".claude", ".github", "site-packages",
	}
	if !equalStrings(p.GetNoWriteDirs(), wantNoWrite) {
		t.Errorf("no_write_dirs = %v, want the I-17 default", p.GetNoWriteDirs())
	}
	wantNever := []string{
		"/proc", "/sys", "/dev", "~/.ssh", "~/.gnupg", "~/.aws", "~/.azure",
		"~/.kube", "~/.docker/config.json", "~/.config/gcloud", "~/.config/gh",
		"~/.config/op", "~/.netrc", "~/.git-credentials", "~/.npmrc", "~/.pypirc",
		"~/.cargo/credentials.toml", "~/.password-store", "~/.local/share/keyrings",
		"~/.peers", "~/.claude/.credentials.json", "~/.codex/auth.json",
		"/etc/peers", "/var/lib/peers", "/etc/shadow", "/etc/ssh",
	}
	if !equalStrings(p.GetNeverSend(), wantNever) {
		t.Errorf("never_send = %v, want the I-17 default", p.GetNeverSend())
	}
}

func equalStrings(a, b []string) bool {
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

func TestFilePolicyAnswer(t *testing.T) {
	p := DefaultFilePolicy()
	p.ReceiveDir = "/x/inbox"
	answer := FilePolicyAnswer(p)
	got, err := answer(context.Background(), &localpb.FilePolicyRequest{AgentId: "a"})
	if err != nil {
		t.Fatalf("FilePolicyAnswer: %v", err)
	}
	if got != p {
		t.Errorf("FilePolicyAnswer returned %p, want %p", got, p)
	}
}

func TestFileEventAnswer(t *testing.T) {
	answer := FileEventAnswer()
	resp, err := answer(context.Background(), &localpb.FileEventRequest{AgentId: "a"})
	if err != nil || resp == nil {
		t.Fatalf("FileEventAnswer = %v, %v", resp, err)
	}
}

// fileRouteFixture opens two agents on one route and returns them with their
// client streams.
type fileRouteFixture struct {
	route  *FileRoute
	s      *Server
	cc     *grpc.ClientConn
	conn   map[string]*AgentConn
	stream map[string]localpb.Local_RegisterAgentClient
	addr   map[string]string
}

func newFileRouteFixture(t *testing.T) *fileRouteFixture {
	t.Helper()
	path := SocketPath(t)
	route := NewFileRoute()
	// These tests drive raw registration streams without the SDK's report loop.
	route.SetWaitReports(false)
	s := Start(t, path, Handlers{Send: route.Send})
	cc := dial(t, path)
	ctx, cancel := waitContext(t)
	defer cancel()
	f := &fileRouteFixture{route: route, s: s, cc: cc, conn: map[string]*AgentConn{}, stream: map[string]localpb.Local_RegisterAgentClient{}, addr: map[string]string{}}
	for _, a := range []struct{ id, name, seed string }{{"id-a", "alice", "a"}, {"id-b", "bob", "b"}} {
		st := agentStream(t, cc)
		sendRegistration(t, st, &localpb.Registration{Name: a.name, StableId: a.id})
		c, err := s.NextAgent(ctx)
		if err != nil {
			t.Fatalf("NextAgent %s: %v", a.name, err)
		}
		addr := UniqueAddress(a.name, a.seed)
		route.Attach(c, a.id, addr)
		f.conn[a.id], f.stream[a.id], f.addr[a.id] = c, st, addr
	}
	return f
}

// reattach opens a new registration stream for an agent whose earlier one ended.
func (f *fileRouteFixture) reattach(t *testing.T, id, name, seed string) {
	t.Helper()
	st := agentStream(t, f.cc)
	sendRegistration(t, st, &localpb.Registration{Name: name, StableId: id})
	ctx, cancel := waitContext(t)
	defer cancel()
	c, err := f.s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent %s: %v", name, err)
	}
	f.route.Attach(c, id, UniqueAddress(name, seed))
	f.conn[id], f.stream[id] = c, st
}

func (f *fileRouteFixture) send(t *testing.T, from, to string, fm *localpb.FileMessage, msgID string) (*localpb.SendResponse, error) {
	t.Helper()
	return f.route.Send(context.Background(), &localpb.SendRequest{AgentId: from, ToAddress: f.addr[to], File: fm, MessageId: msgID})
}

func (f *fileRouteFixture) recv(t *testing.T, to string) *localpb.Delivery {
	t.Helper()
	down, err := f.stream[to].Recv()
	if err != nil {
		t.Fatalf("recv for %s: %v", to, err)
	}
	dl := down.GetDelivery()
	if dl == nil {
		t.Fatalf("recv for %s returned %v, want a delivery", to, down.GetEvent())
	}
	return dl
}

// report reports one delivery accepted from the given agent.
func (f *fileRouteFixture) report(t *testing.T, to string, deliveryID uint64) {
	t.Helper()
	if err := f.stream[to].Send(&localpb.AgentUp{Event: &localpb.AgentUp_DeliveryReport{
		DeliveryReport: &localpb.DeliveryReport{DeliveryId: deliveryID, Outcome: localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED},
	}}); err != nil {
		t.Fatalf("reporting delivery %d from %s: %v", deliveryID, to, err)
	}
}

func TestFileRouteFollowsSentByAndOfferState(t *testing.T) {
	f := newFileRouteFixture(t)
	offer := func() *localpb.FileMessage {
		return &localpb.FileMessage{OfferId: "11111111-1111-4111-8111-111111111111", Kind: &localpb.FileMessage_Offer{Offer: &localpb.FileOffer{
			Path: "/a/x", RealPath: "/a/x", Name: "x", PathType: "file", Size: 1, Sha256: strings.Repeat("ab", 32), Delivery: "inline",
		}}}
	}
	if _, err := f.send(t, "id-a", "id-b", offer(), "00000000-0000-4000-8000-000000000001"); err != nil {
		t.Fatalf("offer: %v", err)
	}
	dl := f.recv(t, "id-b")
	if dl.GetSenderUniqueAddress() != f.addr["id-a"] || !dl.GetSenderAllowed() || dl.GetTimeLimitMs() == 0 {
		t.Fatalf("offer delivery = %+v", dl)
	}

	// Content before the accept is refused.
	content := &localpb.FileMessage{OfferId: "11111111-1111-4111-8111-111111111111", Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Raw: []byte("x")}}}
	if _, err := f.send(t, "id-a", "id-b", content, "00000000-0000-4000-8000-000000000002"); err == nil {
		t.Fatal("content before the accept was accepted")
	}

	accept := &localpb.FileMessage{OfferId: "11111111-1111-4111-8111-111111111111", Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: make([]byte, 32)}}}
	if _, err := f.send(t, "id-b", "id-a", accept, "00000000-0000-4000-8000-000000000003"); err != nil {
		t.Fatalf("accept: %v", err)
	}
	if dl := f.recv(t, "id-a"); dl.GetSenderAllowed() {
		t.Errorf("accept delivery has sender_allowed set")
	}
	if _, err := f.send(t, "id-a", "id-b", content, "00000000-0000-4000-8000-000000000004"); err != nil {
		t.Fatalf("content: %v", err)
	}
	f.recv(t, "id-b")
	result := &localpb.FileMessage{OfferId: "11111111-1111-4111-8111-111111111111", Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "completed"}}}
	if _, err := f.send(t, "id-b", "id-a", result, "00000000-0000-4000-8000-000000000005"); err != nil {
		t.Fatalf("result: %v", err)
	}
	f.recv(t, "id-a")

	// An answer from the wrong side is refused.
	if _, err := f.send(t, "id-a", "id-b", accept, "00000000-0000-4000-8000-000000000006"); err == nil {
		t.Fatal("an accept from the offer's sender was routed")
	}
}

func TestFileRouteDedupesMessageID(t *testing.T) {
	f := newFileRouteFixture(t)
	fm := &localpb.FileMessage{OfferId: "22222222-2222-4222-8222-222222222222", Kind: &localpb.FileMessage_Offer{Offer: &localpb.FileOffer{
		Path: "/a/x", RealPath: "/a/x", Name: "x", PathType: "file", Size: 1, Sha256: strings.Repeat("ab", 32), Delivery: "inline",
	}}}
	if _, err := f.send(t, "id-a", "id-b", fm, "00000000-0000-4000-8000-000000000007"); err != nil {
		t.Fatalf("first send: %v", err)
	}
	f.recv(t, "id-b")
	before := f.route.delivery.Load()
	if _, err := f.send(t, "id-a", "id-b", fm, "00000000-0000-4000-8000-000000000007"); err != nil {
		t.Fatalf("repeated send: %v", err)
	}
	if after := f.route.delivery.Load(); after != before {
		t.Errorf("a repeated message id delivered again (%d -> %d)", before, after)
	}
}

func TestFileRouteTextAndMessageID(t *testing.T) {
	f := newFileRouteFixture(t)
	if _, err := f.route.Send(context.Background(), &localpb.SendRequest{AgentId: "id-a", ToAddress: f.addr["id-b"], Message: "hello"}); err != nil {
		t.Fatalf("text send: %v", err)
	}
	dl := f.recv(t, "id-b")
	if dl.GetText() != "hello" || dl.GetFile() != nil {
		t.Errorf("text delivery = %+v", dl)
	}
	if !routeUUIDValid(dl.GetMessageId()) {
		t.Errorf("generated message id %q is not canonical", dl.GetMessageId())
	}
	if _, err := f.route.Send(context.Background(), &localpb.SendRequest{AgentId: "id-a", ToAddress: f.addr["id-b"]}); err == nil {
		t.Fatal("an empty message was delivered")
	}
}

// TestUniqueAddressAndCompleteAt checks that UniqueAddress carries a 64-digit
// fingerprint and CompleteAt sends it as both addresses with a derived sender
// field.
func TestUniqueAddressAndCompleteAt(t *testing.T) {
	addr := UniqueAddress("alice", "a")
	at := strings.LastIndexByte(addr, '@')
	if at < 0 || len(addr[at+1:]) != 64 {
		t.Fatalf("UniqueAddress = %q, want a 64-digit fingerprint", addr)
	}
	path := SocketPath(t)
	s := Start(t, path, Handlers{})
	cc := dial(t, path)
	ctx, cancel := waitContext(t)
	defer cancel()
	st := agentStream(t, cc)
	sendRegistration(t, st, &localpb.Registration{Name: "alice", StableId: "a"})
	c, err := s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent: %v", err)
	}
	if err := c.CompleteAt("id-a", addr, true); err != nil {
		t.Fatalf("CompleteAt: %v", err)
	}
	down, err := st.Recv()
	if err != nil {
		t.Fatalf("recv: %v", err)
	}
	rc := down.GetRegistrationComplete()
	if rc == nil || rc.GetAgentUniqueAddress() != addr || rc.GetAgentAddress() != addr {
		t.Fatalf("registration_complete = %+v, want the unique address", rc)
	}
	if got, want := rc.GetAgentSenderField(), SenderField(addr, addr); got != want {
		t.Fatalf("AgentSenderField = %q, want %q", got, want)
	}
}

// TestSenderField checks that SenderField returns the name, "#", and the first
// 12 lowercase hex digits of the fingerprint UniqueAddress derives from the
// same seed.
func TestSenderField(t *testing.T) {
	const name = "alice@hostB"
	addr := UniqueAddress(name, "seed")
	fp := addr[strings.LastIndexByte(addr, '@')+1:]
	field := SenderField(name, "seed")
	if want := name + "#" + fp[:12]; field != want {
		t.Fatalf("SenderField = %q, want %q", field, want)
	}
	if len(field) != len(name)+1+12 {
		t.Fatalf("SenderField = %q, want 12 hex digits after #", field)
	}
	for _, c := range field[len(name)+1:] {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			t.Fatalf("SenderField = %q, want lowercase hex digits after #", field)
		}
	}
}

func fileOffer(id string) *localpb.FileMessage {
	return &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Offer{Offer: &localpb.FileOffer{
		Path: "/a/x", RealPath: "/a/x", Name: "x", PathType: "file", Size: 1, Sha256: strings.Repeat("ab", 32), Delivery: "inline",
	}}}
}

func fileAccept(id string) *localpb.FileMessage {
	return &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: make([]byte, 32)}}}
}

func fileDecline(id string) *localpb.FileMessage {
	return &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: "declined"}}}
}

func fileResult(id, outcome, reason string) *localpb.FileMessage {
	return &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: outcome, Reason: reason}}}
}

func fileContent(id string) *localpb.FileMessage {
	return &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Raw: []byte("x")}}}
}

func TestFileRouteResultSidesAndEnded(t *testing.T) {
	f := newFileRouteFixture(t)
	const id1 = "33333333-3333-4333-8333-333333333333"
	step := func(from, to string, fm *localpb.FileMessage, id, toRecv string) {
		t.Helper()
		if _, err := f.send(t, from, to, fm, id); err != nil {
			t.Fatalf("send %T: %v", fm.GetKind(), err)
		}
		if toRecv != "" {
			f.recv(t, toRecv)
		}
	}
	step("id-a", "id-b", fileOffer(id1), "00000000-0000-4000-8000-000000000101", "id-b")
	step("id-b", "id-a", fileAccept(id1), "00000000-0000-4000-8000-000000000102", "id-a")

	// A completed result from the offer's sender is refused.
	if _, err := f.send(t, "id-a", "id-b", fileResult(id1, "completed", ""), "00000000-0000-4000-8000-000000000103"); err == nil {
		t.Error("a completed result from the sender was routed")
	}
	// source_changed from the receiver is refused.
	if _, err := f.send(t, "id-b", "id-a", fileResult(id1, "failed", "source_changed"), "00000000-0000-4000-8000-000000000104"); err == nil {
		t.Error("source_changed from the receiver was routed")
	}
	// token_rejected from the sender is refused.
	if _, err := f.send(t, "id-a", "id-b", fileResult(id1, "failed", "token_rejected"), "00000000-0000-4000-8000-000000000105"); err == nil {
		t.Error("token_rejected from the sender was routed")
	}
	// A completed result from the receiver ends the offer.
	step("id-b", "id-a", fileResult(id1, "completed", ""), "00000000-0000-4000-8000-000000000106", "id-a")
	// Content after the end is refused.
	if _, err := f.send(t, "id-a", "id-b", fileContent(id1), "00000000-0000-4000-8000-000000000107"); err == nil {
		t.Error("content after the offer ended was routed")
	}

	// A decline ends a fresh offer; a later result is refused.
	const id2 = "44444444-4444-4444-8444-444444444444"
	step("id-a", "id-b", fileOffer(id2), "00000000-0000-4000-8000-000000000108", "id-b")
	step("id-b", "id-a", fileDecline(id2), "00000000-0000-4000-8000-000000000109", "id-a")
	if _, err := f.send(t, "id-a", "id-b", fileResult(id2, "cancelled", ""), "00000000-0000-4000-8000-000000000110"); err == nil {
		t.Error("a result after a decline was routed")
	}
}

func TestFileRouteDefiniteRefusalDeduped(t *testing.T) {
	f := newFileRouteFixture(t)
	// An accept for an offer that does not exist is refused.
	const mid = "00000000-0000-4000-8000-000000000120"
	if _, err := f.send(t, "id-b", "id-a", fileAccept("55555555-5555-4555-8555-555555555555"), mid); err == nil {
		t.Fatal("an accept for an unknown offer was routed")
	}
	before := f.route.delivery.Load()
	if _, err := f.send(t, "id-b", "id-a", fileAccept("55555555-5555-4555-8555-555555555555"), mid); err == nil {
		t.Fatal("the repeated refusal returned success")
	}
	if after := f.route.delivery.Load(); after != before {
		t.Errorf("a refused message was delivered again (%d -> %d)", before, after)
	}
}

func TestFileRouteResultAddressedToWrongSide(t *testing.T) {
	f := newFileRouteFixture(t)
	const id = "66666666-6666-4666-8666-666666666666"
	if _, err := f.send(t, "id-a", "id-b", fileOffer(id), "00000000-0000-4000-8000-000000000201"); err != nil {
		t.Fatalf("offer: %v", err)
	}
	f.recv(t, "id-b")
	if _, err := f.send(t, "id-b", "id-a", fileAccept(id), "00000000-0000-4000-8000-000000000202"); err != nil {
		t.Fatalf("accept: %v", err)
	}
	f.recv(t, "id-a")
	// A completed result from the receiver but addressed to the receiver.
	if _, err := f.send(t, "id-b", "id-b", fileResult(id, "completed", ""), "00000000-0000-4000-8000-000000000203"); err == nil {
		t.Error("a completed result addressed to the receiver was routed")
	}
}

func TestFileRouteStateAfterFailedDelivery(t *testing.T) {
	f := newFileRouteFixture(t)
	f.conn["id-b"].End()
	const id = "77777777-7777-4777-8777-777777777777"
	if _, err := f.send(t, "id-a", "id-b", fileOffer(id), "00000000-0000-4000-8000-000000000211"); err == nil {
		t.Fatal("an offer to an ended destination succeeded")
	}
	f.route.mu.Lock()
	_, ok := f.route.offers[id]
	f.route.mu.Unlock()
	if ok {
		t.Error("the offer was recorded before its delivery succeeded")
	}
}

func TestFileRouteWaitsForReport(t *testing.T) {
	f := newFileRouteFixture(t)
	f.route.SetWaitReports(true)
	const (
		id  = "88888888-8888-4888-8888-888888888888"
		mid = "00000000-0000-4000-8000-000000000221"
	)
	done := make(chan error, 1)
	go func() {
		_, err := f.route.Send(context.Background(), &localpb.SendRequest{
			AgentId:   "id-a",
			ToAddress: f.addr["id-b"],
			File:      fileOffer(id),
			MessageId: mid,
		})
		done <- err
	}()
	dl := f.recv(t, "id-b")
	// Give a premature return time to show itself.
	time.Sleep(100 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("Send returned before the delivery report: %v", err)
	default:
	}
	if err := f.stream["id-b"].Send(&localpb.AgentUp{Event: &localpb.AgentUp_DeliveryReport{
		DeliveryReport: &localpb.DeliveryReport{DeliveryId: dl.GetDeliveryId(), Outcome: localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED},
	}}); err != nil {
		t.Fatalf("reporting the delivery: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Send: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Send did not return after the report")
	}
}

func TestFileRouteRetryAfterFailedDelivery(t *testing.T) {
	f := newFileRouteFixture(t)
	const (
		id        = "99999999-9999-4999-8999-999999999999"
		declineID = "00000000-0000-4000-8000-000000000302"
	)
	if _, err := f.send(t, "id-a", "id-b", fileOffer(id), "00000000-0000-4000-8000-000000000300"); err != nil {
		t.Fatalf("offer: %v", err)
	}
	f.recv(t, "id-b")

	// The decline's destination ends; the send fails and must not end the offer.
	f.conn["id-a"].End()
	decline := fileDecline(id)
	if _, err := f.send(t, "id-b", "id-a", decline, declineID); err == nil {
		t.Fatal("a decline to an ended destination succeeded")
	}
	f.route.mu.Lock()
	state := f.route.offers[id].state
	f.route.mu.Unlock()
	if state != "offered" {
		t.Fatalf("state after a failed decline = %q, want offered", state)
	}

	f.reattach(t, "id-a", "alice", "a")
	if _, err := f.send(t, "id-b", "id-a", decline, declineID); err != nil {
		t.Fatalf("the same decline after the destination returned: %v", err)
	}
	f.recv(t, "id-a")
	f.route.mu.Lock()
	state, ended := f.route.offers[id].state, f.route.offers[id].ended
	f.route.mu.Unlock()
	if state != "declined" || !ended {
		t.Errorf("state = %q ended=%v, want declined and ended", state, ended)
	}
}

func TestFileRouteResultRetryAfterFailedDelivery(t *testing.T) {
	f := newFileRouteFixture(t)
	const id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	if _, err := f.send(t, "id-a", "id-b", fileOffer(id), "00000000-0000-4000-8000-000000000311"); err != nil {
		t.Fatalf("offer: %v", err)
	}
	f.recv(t, "id-b")
	if _, err := f.send(t, "id-b", "id-a", fileAccept(id), "00000000-0000-4000-8000-000000000312"); err != nil {
		t.Fatalf("accept: %v", err)
	}
	f.recv(t, "id-a")

	f.conn["id-a"].End()
	result := fileResult(id, "completed", "")
	if _, err := f.send(t, "id-b", "id-a", result, "00000000-0000-4000-8000-000000000313"); err == nil {
		t.Fatal("a result to an ended destination succeeded")
	}
	f.reattach(t, "id-a", "alice", "a")
	if _, err := f.send(t, "id-b", "id-a", result, "00000000-0000-4000-8000-000000000313"); err != nil {
		t.Fatalf("the same result after the destination returned: %v", err)
	}
	f.recv(t, "id-a")
	f.route.mu.Lock()
	state := f.route.offers[id].state
	f.route.mu.Unlock()
	if state != "completed" {
		t.Errorf("state = %q, want completed", state)
	}
}

func TestFileRouteContentDuringAcceptHandoff(t *testing.T) {
	f := newFileRouteFixture(t)
	f.route.SetWaitReports(true)
	const (
		id        = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
		offerID   = "00000000-0000-4000-8000-000000000401"
		acceptID  = "00000000-0000-4000-8000-000000000402"
		contentID = "00000000-0000-4000-8000-000000000403"
	)
	offerDone := make(chan error, 1)
	go func() {
		_, err := f.route.Send(context.Background(), &localpb.SendRequest{AgentId: "id-a", ToAddress: f.addr["id-b"], File: fileOffer(id), MessageId: offerID})
		offerDone <- err
	}()
	odl := f.recv(t, "id-b")
	f.report(t, "id-b", odl.GetDeliveryId())
	if err := <-offerDone; err != nil {
		t.Fatalf("offer: %v", err)
	}

	acceptDone := make(chan error, 1)
	go func() {
		_, err := f.route.Send(context.Background(), &localpb.SendRequest{AgentId: "id-b", ToAddress: f.addr["id-a"], File: fileAccept(id), MessageId: acceptID})
		acceptDone <- err
	}()
	adl := f.recv(t, "id-a") // the accept is in flight; its report is withheld

	contentDone := make(chan error, 1)
	go func() {
		_, err := f.route.Send(context.Background(), &localpb.SendRequest{AgentId: "id-a", ToAddress: f.addr["id-b"], File: fileContent(id), MessageId: contentID})
		contentDone <- err
	}()
	cdl := f.recv(t, "id-b")
	f.report(t, "id-b", cdl.GetDeliveryId())
	if err := <-contentDone; err != nil {
		t.Fatalf("content during the accept handoff: %v", err)
	}

	f.report(t, "id-a", adl.GetDeliveryId())
	if err := <-acceptDone; err != nil {
		t.Fatalf("accept: %v", err)
	}
}

func TestTransferSplicePairsAndCopies(t *testing.T) {
	path := SocketPath(t)
	Start(t, path, Handlers{Transfer: TransferSplice()})
	cc := dial(t, path)
	a := sendTransferOpen(t, cc, "a", "offer-1", "b@hostB")
	b := sendTransferOpen(t, cc, "b", "offer-1", "a@hostA")
	recvOpened(t, a)
	recvOpened(t, b)

	if err := a.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Record{Record: []byte("a-to-b")}}); err != nil {
		t.Fatalf("a send: %v", err)
	}
	if got := recvRecord(t, b); string(got) != "a-to-b" {
		t.Errorf("b received %q, want a-to-b", got)
	}
	if err := b.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Record{Record: []byte("b-to-a")}}); err != nil {
		t.Fatalf("b send: %v", err)
	}
	if got := recvRecord(t, a); string(got) != "b-to-a" {
		t.Errorf("a received %q, want b-to-a", got)
	}
}

func TestTransferSpliceOneEndEndsTheOther(t *testing.T) {
	path := SocketPath(t)
	Start(t, path, Handlers{Transfer: TransferSplice()})
	cc := dial(t, path)
	a := sendTransferOpen(t, cc, "a", "offer-2", "b@hostB")
	b := sendTransferOpen(t, cc, "b", "offer-2", "a@hostA")
	recvOpened(t, a)
	recvOpened(t, b)

	if err := a.CloseSend(); err != nil {
		t.Fatalf("a close: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		for {
			_, err := b.Recv()
			if err != nil {
				done <- err
				return
			}
		}
	}()
	select {
	case err := <-done:
		if status.Code(err) != codes.Unavailable {
			t.Errorf("b's stream ended with %v, want Unavailable", err)
		}
	case <-ctx.Done():
		t.Fatal("one side's end did not end the other")
	}
}

// sendTransferOpen opens one Transfer stream and sends its open message.
func sendTransferOpen(t *testing.T, cc *grpc.ClientConn, agentID, offerID, peer string) localpb.Local_TransferClient {
	t.Helper()
	ctx, cancel := waitContext(t)
	t.Cleanup(cancel)
	stream, err := localpb.NewLocalClient(cc).Transfer(ctx)
	if err != nil {
		t.Fatalf("Transfer: %v", err)
	}
	if err := stream.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Open{Open: &localpb.TransferOpen{
		AgentId: agentID, OfferId: offerID, PeerAddress: peer,
	}}}); err != nil {
		t.Fatalf("sending open: %v", err)
	}
	return stream
}

// recvOpened reads the Opened answer of a joined stream.
func recvOpened(t *testing.T, stream localpb.Local_TransferClient) {
	t.Helper()
	down, err := stream.Recv()
	if err != nil {
		t.Fatalf("receiving opened: %v", err)
	}
	if got := down.GetOpened().GetPath(); got != localpb.TransferPath_TRANSFER_PATH_LOCAL {
		t.Fatalf("opened path = %v, want LOCAL", got)
	}
}

// recvRecord receives one record from a Transfer stream.
func recvRecord(t *testing.T, stream localpb.Local_TransferClient) []byte {
	t.Helper()
	down, err := stream.Recv()
	if err != nil {
		t.Fatalf("receiving a record: %v", err)
	}
	return down.GetRecord()
}

func TestTransferSpliceRefusesAStreamThatDoesNotOpen(t *testing.T) {
	path := SocketPath(t)
	Start(t, path, Handlers{Transfer: TransferSplice()})
	ctx, cancel := waitContext(t)
	defer cancel()
	stream, err := localpb.NewLocalClient(dial(t, path)).Transfer(ctx)
	if err != nil {
		t.Fatalf("Transfer: %v", err)
	}
	if err := stream.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Record{Record: []byte("x")}}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if _, err := stream.Recv(); err == nil {
		t.Fatal("a stream that did not open was served")
	}
}

func TestTransferSpliceDropsAnUnpairedStreamOnCancel(t *testing.T) {
	path := SocketPath(t)
	Start(t, path, Handlers{Transfer: TransferSplice()})
	ctx, cancel := waitContext(t)
	stream, err := localpb.NewLocalClient(dial(t, path)).Transfer(ctx)
	if err != nil {
		t.Fatalf("Transfer: %v", err)
	}
	if err := stream.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Open{Open: &localpb.TransferOpen{
		AgentId: "a", OfferId: "offer-cancel", PeerAddress: "b@hostB",
	}}}); err != nil {
		t.Fatalf("sending open: %v", err)
	}
	cancel()
	if _, err := stream.Recv(); err == nil {
		t.Fatal("the unpaired stream did not end on cancel")
	}
}

func TestTransferSpliceIgnoresASecondOpen(t *testing.T) {
	path := SocketPath(t)
	Start(t, path, Handlers{Transfer: TransferSplice()})
	cc := dial(t, path)
	a := sendTransferOpen(t, cc, "a", "offer-3", "b@hostB")
	b := sendTransferOpen(t, cc, "b", "offer-3", "a@hostA")
	recvOpened(t, a)
	recvOpened(t, b)
	if err := a.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Open{Open: &localpb.TransferOpen{
		AgentId: "a", OfferId: "offer-3", PeerAddress: "b@hostB",
	}}}); err != nil {
		t.Fatalf("second open: %v", err)
	}
	if err := a.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Record{Record: []byte("after")}}); err != nil {
		t.Fatalf("record send: %v", err)
	}
	if got := recvRecord(t, b); string(got) != "after" {
		t.Errorf("b received %q, want after", got)
	}
}

func TestTransferSpliceDeliversAQueuedRecordBeforeTheEnd(t *testing.T) {
	path := SocketPath(t)
	Start(t, path, Handlers{Transfer: TransferSplice()})
	cc := dial(t, path)
	a := sendTransferOpen(t, cc, "a", "offer-4", "b@hostB")
	b := sendTransferOpen(t, cc, "b", "offer-4", "a@hostA")
	recvOpened(t, a)
	recvOpened(t, b)
	if err := a.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Record{Record: []byte("queued")}}); err != nil {
		t.Fatalf("record send: %v", err)
	}
	if err := a.CloseSend(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if got := recvRecord(t, b); string(got) != "queued" {
		t.Errorf("b received %q, want the queued record", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := b.Recv()
		done <- err
	}()
	select {
	case err := <-done:
		if status.Code(err) != codes.Unavailable {
			t.Errorf("b's stream ended with %v, want Unavailable", err)
		}
	case <-ctx.Done():
		t.Fatal("the queued record was not followed by the stream's end")
	}
}

func TestTransferSpliceDoesNotCrossOffers(t *testing.T) {
	path := SocketPath(t)
	Start(t, path, Handlers{Transfer: TransferSplice()})
	cc := dial(t, path)
	a1 := sendTransferOpen(t, cc, "a", "offer-5", "b@hostB")
	b1 := sendTransferOpen(t, cc, "b", "offer-5", "a@hostA")
	a2 := sendTransferOpen(t, cc, "a", "offer-6", "b@hostB")
	b2 := sendTransferOpen(t, cc, "b", "offer-6", "a@hostA")
	recvOpened(t, a1)
	recvOpened(t, b1)
	recvOpened(t, a2)
	recvOpened(t, b2)
	if err := a1.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Record{Record: []byte("one")}}); err != nil {
		t.Fatalf("send one: %v", err)
	}
	if err := a2.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Record{Record: []byte("two")}}); err != nil {
		t.Fatalf("send two: %v", err)
	}
	if got := recvRecord(t, b1); string(got) != "one" {
		t.Errorf("b1 received %q, want one", got)
	}
	if got := recvRecord(t, b2); string(got) != "two" {
		t.Errorf("b2 received %q, want two", got)
	}
}

func TestTransferSpliceSendsOpenedOnceToEachSide(t *testing.T) {
	path := SocketPath(t)
	Start(t, path, Handlers{Transfer: TransferSplice()})
	cc := dial(t, path)
	a := sendTransferOpen(t, cc, "a", "offer-7", "b@hostB")
	b := sendTransferOpen(t, cc, "b", "offer-7", "a@hostA")
	recvOpened(t, a)
	recvOpened(t, b)
	// A record from b reaches a only after a's own Opened, and b receives no
	// second Opened.
	if err := b.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Record{Record: []byte("later")}}); err != nil {
		t.Fatalf("send: %v", err)
	}
	down, err := a.Recv()
	if err != nil {
		t.Fatalf("a recv: %v", err)
	}
	if down.GetOpened() != nil {
		t.Fatal("a received a second Opened")
	}
	if got := down.GetRecord(); string(got) != "later" {
		t.Errorf("a received %q, want later", got)
	}
}

func TestUpdateStatusAnswers(t *testing.T) {
	path := SocketPath(t)
	Start(t, path, Handlers{
		UpdateStatus: UpdateStatusAnswer("1.2.3"),
	})
	client := localpb.NewLocalClient(dial(t, path))
	ctx, cancel := waitContext(t)
	defer cancel()
	resp, err := client.UpdateStatus(ctx, &localpb.UpdateStatusRequest{})
	if err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}
	if resp.GetCurrentVersion() != "1.2.3" {
		t.Errorf("current version = %q, want 1.2.3", resp.GetCurrentVersion())
	}

	path2 := SocketPath(t)
	Start(t, path2, Handlers{UpdateStatus: UpdateStatusFailure(codes.PermissionDenied, "not allowed")})
	client2 := localpb.NewLocalClient(dial(t, path2))
	if _, err := client2.UpdateStatus(ctx, &localpb.UpdateStatusRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Errorf("UpdateStatus failure = %v, want PermissionDenied", err)
	}
}

func TestListBrokersAnswer(t *testing.T) {
	path := SocketPath(t)
	Start(t, path, Handlers{ListBrokers: ListBrokersAnswer(ListedBroker{Alias: "hostB", IsPeer: true})})
	client := localpb.NewLocalClient(dial(t, path))
	ctx, cancel := waitContext(t)
	defer cancel()
	resp, err := client.ListBrokers(ctx, &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	if len(resp.GetBrokers()) != 1 || resp.GetBrokers()[0].GetAlias() != "hostB" {
		t.Errorf("brokers = %v, want hostB", resp.GetBrokers())
	}
}

func TestEveryHandlerCanAnswer(t *testing.T) {
	path := SocketPath(t)
	s := Start(t, path, Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{}, nil
		},
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{}, nil
		},
		ListTopics: func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
			return &localpb.ListTopicsResponse{}, nil
		},
		Connect: func(context.Context, *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
			return &localpb.ConnectResponse{}, nil
		},
		Disconnect: func(context.Context, *localpb.DisconnectRequest) (*localpb.DisconnectResponse, error) {
			return &localpb.DisconnectResponse{}, nil
		},
		CreatePairingKey: func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
			return &localpb.CreatePairingKeyResponse{}, nil
		},
		GetConfig: func(context.Context, *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
			return &localpb.GetConfigResponse{}, nil
		},
		SetConfig: func(context.Context, *localpb.SetConfigRequest) (*localpb.SetConfigResponse, error) {
			return &localpb.SetConfigResponse{}, nil
		},
		Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
			return &localpb.StatusResponse{}, nil
		},
		Audit: func(*localpb.AuditRequest, localpb.Local_AuditServer) error { return nil },
	})
	if s.Path() != path {
		t.Errorf("Path = %q, want %q", s.Path(), path)
	}
	client := localpb.NewLocalClient(dial(t, path))
	ctx, cancel := waitContext(t)
	defer cancel()
	if _, err := client.ListAgents(ctx, &localpb.ListAgentsRequest{}); err != nil {
		t.Errorf("ListAgents: %v", err)
	}
	if _, err := client.JoinTopic(ctx, &localpb.JoinTopicRequest{}); err != nil {
		t.Errorf("JoinTopic: %v", err)
	}
	if _, err := client.LeaveTopic(ctx, &localpb.LeaveTopicRequest{}); err != nil {
		t.Errorf("LeaveTopic: %v", err)
	}
	if _, err := client.ListTopics(ctx, &localpb.ListTopicsRequest{}); err != nil {
		t.Errorf("ListTopics: %v", err)
	}
	if _, err := client.Connect(ctx, &localpb.ConnectRequest{}); err != nil {
		t.Errorf("Connect: %v", err)
	}
	if _, err := client.Disconnect(ctx, &localpb.DisconnectRequest{}); err != nil {
		t.Errorf("Disconnect: %v", err)
	}
	if _, err := client.CreatePairingKey(ctx, &localpb.CreatePairingKeyRequest{}); err != nil {
		t.Errorf("CreatePairingKey: %v", err)
	}
	if _, err := client.GetConfig(ctx, &localpb.GetConfigRequest{}); err != nil {
		t.Errorf("GetConfig: %v", err)
	}
	if _, err := client.SetConfig(ctx, &localpb.SetConfigRequest{}); err != nil {
		t.Errorf("SetConfig: %v", err)
	}
	if _, err := client.Status(ctx, &localpb.StatusRequest{}); err != nil {
		t.Errorf("Status: %v", err)
	}
	audit, err := client.Audit(ctx, &localpb.AuditRequest{})
	if err != nil {
		t.Fatalf("Audit: %v", err)
	}
	if err := audit.CloseSend(); err != nil {
		t.Errorf("Audit close: %v", err)
	}
}

func TestTransferSpliceSendsOpenedBeforeAQueuedRecord(t *testing.T) {
	path := SocketPath(t)
	Start(t, path, Handlers{Transfer: TransferSplice()})
	for i := 0; i < 100; i++ {
		offerID := "offer-order-" + string(rune('a'+i%26)) + string(rune('a'+(i/26)%26))
		cc := dial(t, path)
		a, err := localpb.NewLocalClient(cc).Transfer(context.Background())
		if err != nil {
			t.Fatalf("Transfer: %v", err)
		}
		b, err := localpb.NewLocalClient(cc).Transfer(context.Background())
		if err != nil {
			t.Fatalf("Transfer: %v", err)
		}
		if err := a.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Open{Open: &localpb.TransferOpen{
			AgentId: "a", OfferId: offerID, PeerAddress: "b@hostB",
		}}}); err != nil {
			t.Fatalf("a open: %v", err)
		}
		if err := a.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Record{Record: []byte("queued")}}); err != nil {
			t.Fatalf("a record: %v", err)
		}
		if err := b.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Open{Open: &localpb.TransferOpen{
			AgentId: "b", OfferId: offerID, PeerAddress: "a@hostA",
		}}}); err != nil {
			t.Fatalf("b open: %v", err)
		}
		for _, stream := range []localpb.Local_TransferClient{a, b} {
			down, err := stream.Recv()
			if err != nil {
				t.Fatalf("recv: %v", err)
			}
			if down.GetOpened() == nil {
				t.Fatalf("iteration %d: a record arrived before Opened", i)
			}
		}
	}
}

func TestTransferSpliceLeavesAnUnpairedStreamUnopened(t *testing.T) {
	path := SocketPath(t)
	Start(t, path, Handlers{Transfer: TransferSplice()})
	ctx, cancel := waitContext(t)
	stream, err := localpb.NewLocalClient(dial(t, path)).Transfer(ctx)
	if err != nil {
		t.Fatalf("Transfer: %v", err)
	}
	if err := stream.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Open{Open: &localpb.TransferOpen{
		AgentId: "a", OfferId: "offer-alone", PeerAddress: "b@hostB",
	}}}); err != nil {
		t.Fatalf("open: %v", err)
	}
	short, shortCancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer shortCancel()
	done := make(chan *localpb.TransferDown, 1)
	go func() {
		down, _ := stream.Recv()
		done <- down
	}()
	select {
	case down := <-done:
		if down != nil {
			t.Fatalf("an unpaired stream received %v before any partner", down)
		}
	case <-short.Done():
	}
	cancel()
}
