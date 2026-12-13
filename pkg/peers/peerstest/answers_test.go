package peerstest

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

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
