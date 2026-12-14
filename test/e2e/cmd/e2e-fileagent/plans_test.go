//go:build e2e

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/wangzw/peers/internal/testkit/transfertest"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

const testBound = 10 * time.Second

type testSink struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *testSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *testSink) all() []map[string]any {
	s.mu.Lock()
	raw := s.buf.String()
	s.mu.Unlock()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var ev map[string]any
		if err := json.Unmarshal([]byte(line), &ev); err == nil {
			out = append(out, ev)
		}
	}
	return out
}

func (s *testSink) mark() int { return len(s.all()) }

func (s *testSink) wait(t *testing.T, from int, what string, match func(map[string]any) bool) map[string]any {
	t.Helper()
	deadline := time.Now().Add(testBound)
	for {
		events := s.all()
		for i := from; i < len(events); i++ {
			if match(events[i]) {
				return events[i]
			}
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("%s: no matching event within %s; events: %v", what, testBound, events[from:])
			return nil
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func evStr(m map[string]any, key string) string {
	v, _ := m[key].(string)
	return v
}

func evBool(m map[string]any, key string) bool {
	v, _ := m[key].(bool)
	return v
}

func evNum(m map[string]any, key string) float64 {
	v, _ := m[key].(float64)
	return v
}

type fixture struct {
	t      *testing.T
	server *peerstest.Server
	route  *peerstest.FileRoute
	cc     *grpc.ClientConn
	client localpb.LocalClient
	sink   *testSink
	d      *driver
	ctx    context.Context
	cancel context.CancelFunc
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	path := peerstest.SocketPath(t)
	route := peerstest.NewFileRoute()
	server := peerstest.Start(t, path, peerstest.Handlers{
		Send:            route.Send,
		Transfer:        peerstest.TransferSplice(),
		GetFilePolicy:   peerstest.FilePolicyAnswer(peerstest.DefaultFilePolicy()),
		ReportFileEvent: peerstest.FileEventAnswer(),
	})
	cc, err := grpc.NewClient("unix://"+path, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dialing %s: %v", path, err)
	}
	client := localpb.NewLocalClient(cc)
	sink := &testSink{}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	d := &driver{
		out:    newEmitter(sink),
		agents: map[string]*agent{},
		ctx:    ctx,
		cancel: cancel,
	}
	d.conn = &localclient.Conn{CC: cc, Client: client}
	f := &fixture{t: t, server: server, route: route, cc: cc, client: client, sink: sink, d: d, ctx: ctx, cancel: cancel}
	t.Cleanup(func() {
		cancel()
		_ = cc.Close()
		server.Stop()
	})
	return f
}

type driverBinding struct {
	key    string
	name   string
	id     string
	unique string
}

func (f *fixture) registerDriver(key, name string, topics ...string) driverBinding {
	f.t.Helper()
	id := "agent-" + key
	unique := peerstest.UniqueAddress(name, "seed-"+key)
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(f.ctx, testBound)
		defer cancel()
		conn, err := f.server.NextAgent(ctx)
		if err != nil {
			done <- err
			return
		}
		if reg := conn.First.GetRegistration(); reg.GetName() != name {
			done <- fmt.Errorf("registration named %q, want %q", reg.GetName(), name)
			return
		}
		if err := conn.CompleteAt(id, unique, false); err != nil {
			done <- err
			return
		}
		f.route.Attach(conn, id, unique)
		done <- nil
	}()
	if err := f.d.handle(command{Cmd: "register", Agent: key, Name: name, Topics: topics}); err != nil {
		f.t.Fatalf("register %s: %v", key, err)
	}
	if err := <-done; err != nil {
		f.t.Fatalf("completing registration of %s: %v", key, err)
	}
	f.sink.wait(f.t, 0, "registered "+key, func(m map[string]any) bool {
		return evStr(m, "event") == "registered" && evStr(m, "agent") == key
	})
	return driverBinding{key: key, name: name, id: id, unique: unique}
}

type peerAgent struct {
	f          *fixture
	id         string
	name       string
	unique     string
	stream     localpb.Local_RegisterAgentClient
	upMu       sync.Mutex
	deliveries chan *localpb.Delivery
	cancel     context.CancelFunc
}

func (f *fixture) registerPeer(name string) *peerAgent {
	f.t.Helper()
	id := "peer-" + name
	unique := peerstest.UniqueAddress(name, "peer-"+name)
	ctx, cancel := context.WithCancel(f.ctx)
	stream, err := f.client.RegisterAgent(ctx)
	if err != nil {
		f.t.Fatalf("RegisterAgent: %v", err)
	}
	if err := stream.Send(&localpb.AgentUp{Event: &localpb.AgentUp_Registration{
		Registration: &localpb.Registration{Name: name, StableId: "peer-" + name},
	}}); err != nil {
		f.t.Fatalf("sending registration: %v", err)
	}
	nextCtx, nextCancel := context.WithTimeout(f.ctx, testBound)
	defer nextCancel()
	conn, err := f.server.NextAgent(nextCtx)
	if err != nil {
		f.t.Fatalf("NextAgent: %v", err)
	}
	if err := conn.CompleteAt(id, unique, false); err != nil {
		f.t.Fatalf("CompleteAt: %v", err)
	}
	f.route.Attach(conn, id, unique)
	p := &peerAgent{f: f, id: id, name: name, unique: unique, stream: stream, deliveries: make(chan *localpb.Delivery, 16), cancel: cancel}
	f.t.Cleanup(cancel)
	go p.read()
	return p
}

func (p *peerAgent) read() {
	for {
		down, err := p.stream.Recv()
		if err != nil {
			return
		}
		d := down.GetDelivery()
		if d == nil {
			continue
		}
		p.upMu.Lock()
		_ = p.stream.Send(&localpb.AgentUp{Event: &localpb.AgentUp_DeliveryReport{
			DeliveryReport: &localpb.DeliveryReport{
				DeliveryId: d.GetDeliveryId(),
				Outcome:    localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED,
			},
		}})
		p.upMu.Unlock()
		select {
		case p.deliveries <- d:
		default:
			go func() { p.deliveries <- d }()
		}
	}
}

func (p *peerAgent) nextDelivery() *localpb.Delivery {
	p.f.t.Helper()
	select {
	case d := <-p.deliveries:
		return d
	case <-time.After(testBound):
		p.f.t.Fatalf("peer %s received no delivery within %s", p.name, testBound)
		return nil
	}
}

func (p *peerAgent) sendFile(to string, fm *localpb.FileMessage, msgID string) error {
	if msgID == "" {
		msgID = newUUID()
	}
	ctx, cancel := context.WithTimeout(p.f.ctx, testBound)
	defer cancel()
	_, err := p.f.client.Send(ctx, &localpb.SendRequest{
		AgentId: p.id, ToAddress: to, File: fm, MessageId: msgID,
	})
	return err
}

func (p *peerAgent) mustSendFile(to string, fm *localpb.FileMessage) {
	p.f.t.Helper()
	if err := p.sendFile(to, fm, ""); err != nil {
		p.f.t.Fatalf("peer send file: %v", err)
	}
}

func (p *peerAgent) sendAccept(to, offerID string, token, key []byte) {
	p.f.t.Helper()
	p.mustSendFile(to, &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Accept{
		Accept: &localpb.FileAccept{Token: token, Key: key},
	}})
}

func (p *peerAgent) sendResult(to, offerID, outcome, reason string, bytes uint64, warning bool) {
	p.f.t.Helper()
	p.mustSendFile(to, &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Result{
		Result: &localpb.FileResult{Outcome: outcome, Reason: reason, Bytes: bytes, SecurityWarning: warning},
	}})
}

func (p *peerAgent) sendContent(to, offerID string, token, raw []byte, name, mediaType string) {
	p.f.t.Helper()
	p.mustSendFile(to, &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{
		Content: &localpb.FileContent{Token: token, Raw: raw, Name: name, MediaType: mediaType},
	}})
}

func (f *fixture) waitEvent(from int, what string, match func(map[string]any) bool) map[string]any {
	f.t.Helper()
	return f.sink.wait(f.t, from, what, match)
}

func testDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func testOffer(offerID, name string, size int, sha, delivery string, key []byte) *localpb.FileOffer {
	return &localpb.FileOffer{
		Path: "/e2e/" + name, RealPath: "/e2e/" + name, Name: name,
		PathType: "file", Size: uint64(size), Sha256: sha, Mode: 0o644,
		Owner: &localpb.FileOwner{Uid: 1000, Name: "tester"}, Modified: "2026-12-14T01:02:03Z",
		Delivery: delivery, Key: key, ExpiresInMs: 1800000, MediaType: "text/plain",
	}
}

func testTempFile(t *testing.T, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "source.bin")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("writing source: %v", err)
	}
	return path
}

// TestInlineSendPlans exercises the inline sending plans and the inline
// receiving plan.
func TestInlineSendPlans(t *testing.T) {
	f := newFixture(t)
	alpha := f.registerDriver("alpha", "alpha")
	peer := f.registerPeer("beta")
	data := []byte("hello inline")
	path := testTempFile(t, data)
	token := bytes.Repeat([]byte{0x11}, 32)

	offerInline := func(plan string, raw []byte, options map[string]any) (string, int) {
		from := f.sink.mark()
		if err := f.d.handle(command{
			Cmd: "offer", Agent: "alpha", To: peer.unique, FileName: "hello.txt", Size: uint64(len(raw)),
			SHA256: testDigest(raw), Delivery: "inline", MediaType: "text/plain",
			Source: path, Plan: plan, Options: options,
		}); err != nil {
			t.Fatalf("offer: %v", err)
		}
		sent := f.waitEvent(from, "offer_sent "+plan, func(m map[string]any) bool {
			return evStr(m, "event") == "offer_sent" && evBool(m, "ok")
		})
		return evStr(sent, "offer_id"), from
	}

	t.Run("inline_honest", func(t *testing.T) {
		from := f.sink.mark()
		if err := f.d.handle(command{
			Cmd: "offer", Agent: "alpha", To: peer.unique, FileName: "hello.txt", Size: uint64(len(data)),
			SHA256: testDigest(data), Delivery: "inline", MediaType: "text/plain", Source: path, Plan: "inline_honest",
		}); err != nil {
			t.Fatalf("offer: %v", err)
		}
		sent := f.waitEvent(from, "offer_sent", func(m map[string]any) bool { return evStr(m, "event") == "offer_sent" && evBool(m, "ok") })
		offerID := evStr(sent, "offer_id")
		d := peer.nextDelivery()
		if d.GetFile().GetOffer() == nil || d.GetFile().GetOfferId() != offerID {
			t.Fatalf("peer delivery = %v, want offer %s", d, offerID)
		}
		peer.sendAccept(alpha.unique, offerID, token, nil)
		contentDel := peer.nextDelivery()
		content := contentDel.GetFile().GetContent()
		if content == nil || !bytes.Equal(content.GetRaw(), data) || !bytes.Equal(content.GetToken(), token) {
			t.Fatalf("peer content = %v, want %q with the accept token", content, data)
		}
		peer.sendResult(alpha.unique, offerID, "completed", "", uint64(len(data)), false)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "outcome") == "completed"
		})
	})

	t.Run("inline_plan_mutations", func(t *testing.T) {
		cases := []struct {
			plan      string
			check     func(*localpb.FileContent) bool
			wantToken bool
			wantSize  int
			reason    string
		}{
			{"wrong_token_inline", func(c *localpb.FileContent) bool { return !bytes.Equal(c.GetToken(), token) }, false, len(data), "token_rejected"},
			{"inline_plus_one", func(c *localpb.FileContent) bool { return len(c.GetRaw()) == len(data)+1 }, true, len(data) + 1, "size_mismatch"},
			{"inline_minus_one", func(c *localpb.FileContent) bool { return len(c.GetRaw()) == len(data)-1 }, true, len(data) - 1, "size_mismatch"},
			{"inline_bad_digest", func(c *localpb.FileContent) bool {
				return len(c.GetRaw()) == len(data) && !bytes.Equal(c.GetRaw(), data)
			}, true, len(data), "checksum_mismatch"},
		}
		for _, tc := range cases {
			from := f.sink.mark()
			if err := f.d.handle(command{
				Cmd: "offer", Agent: "alpha", To: peer.unique, FileName: "hello.txt", Size: uint64(len(data)),
				SHA256: testDigest(data), Delivery: "inline", MediaType: "text/plain", Source: path, Plan: tc.plan,
			}); err != nil {
				t.Fatalf("%s offer: %v", tc.plan, err)
			}
			sent := f.waitEvent(from, "offer_sent", func(m map[string]any) bool { return evStr(m, "event") == "offer_sent" && evBool(m, "ok") })
			offerID := evStr(sent, "offer_id")
			peer.nextDelivery()
			peer.sendAccept(alpha.unique, offerID, token, nil)
			del := peer.nextDelivery()
			content := del.GetFile().GetContent()
			if content == nil || !tc.check(content) {
				t.Fatalf("%s content = %v, check failed", tc.plan, content)
			}
			if len(content.GetRaw()) != tc.wantSize {
				t.Fatalf("%s raw size = %d, want %d", tc.plan, len(content.GetRaw()), tc.wantSize)
			}
			peer.sendResult(alpha.unique, offerID, "failed", tc.reason, 0, tc.reason != "connection_lost")
			f.waitEvent(from, tc.plan+" plan_done", func(m map[string]any) bool {
				return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == tc.reason
			})
		}
	})

	t.Run("nothing_after_accept", func(t *testing.T) {
		offerID, from := offerInline("nothing_after_accept", data, nil)
		peer.nextDelivery()
		peer.sendAccept(alpha.unique, offerID, token, nil)
		f.waitEvent(from, "plan_waiting", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_waiting" && evStr(m, "offer_id") == offerID
		})
		select {
		case d := <-peer.deliveries:
			t.Fatalf("peer received delivery %v, want none after the accept", d)
		default:
		}
		peer.sendResult(alpha.unique, offerID, "failed", "expired", 0, false)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "expired"
		})
	})

	t.Run("inline_honest_receive", func(t *testing.T) {
		offerID := newUUID()
		from := f.sink.mark()
		peer.mustSendOfferTo(t, alpha, offerID, "peer.txt", data, "inline")
		offerEv := f.waitEvent(from, "offer", func(m map[string]any) bool { return evStr(m, "event") == "offer" && evStr(m, "offer_id") == offerID })
		if evStr(offerEv, "file_name") != "peer.txt" {
			t.Fatalf("offer event = %v", offerEv)
		}
		acceptFrom := f.sink.mark()
		if err := f.d.handle(command{Cmd: "accept", Agent: "alpha", OfferID: offerID, Plan: "honest"}); err != nil {
			t.Fatalf("accept: %v", err)
		}
		f.waitEvent(acceptFrom, "accept_sent", func(m map[string]any) bool { return evStr(m, "event") == "accept_sent" && evBool(m, "ok") })
		acceptDel := peer.nextDelivery()
		accept := acceptDel.GetFile().GetAccept()
		if accept == nil || len(accept.GetToken()) != 32 {
			t.Fatalf("peer accept delivery = %v", acceptDel)
		}
		peer.sendContent(alpha.unique, offerID, accept.GetToken(), data, "peer.txt", "text/plain")
		f.waitEvent(from, "content", func(m map[string]any) bool {
			return evStr(m, "event") == "content" && evStr(m, "offer_id") == offerID && evBool(m, "digest_match")
		})
		resultDel := peer.nextDelivery()
		if r := resultDel.GetFile().GetResult(); r == nil || r.GetOutcome() != "completed" {
			t.Fatalf("peer result delivery = %v, want completed", resultDel)
		}
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "outcome") == "completed"
		})
	})
}

// mustSendOfferTo makes peer p offer an inline or channel file to the driver
// agent alpha.
func (p *peerAgent) mustSendOfferTo(t *testing.T, alpha driverBinding, offerID, name string, data []byte, delivery string) {
	t.Helper()
	var keys transfertest.Keys
	var pub []byte
	if delivery == "channel" {
		k, err := transfertest.NewKeys()
		if err != nil {
			t.Fatalf("NewKeys: %v", err)
		}
		keys = k
		pub = k.Public
		_ = keys
	}
	offer := testOffer(offerID, name, len(data), testDigest(data), delivery, pub)
	fm := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Offer{Offer: offer}}
	p.mustSendFile(alpha.unique, fm)
}

// TestChannelHonestSender exercises the channel_honest sending plan against a
// peer receiver built with transfertest.
func TestChannelHonestSender(t *testing.T) {
	f := newFixture(t)
	alpha := f.registerDriver("alpha", "alpha")
	peer := f.registerPeer("beta")
	data := bytes.Repeat([]byte("0123456789abcdef"), 1<<16)
	path := testTempFile(t, data)
	from := f.sink.mark()
	if err := f.d.handle(command{
		Cmd: "offer", Agent: "alpha", To: peer.unique, FileName: "big.bin", Size: uint64(len(data)),
		SHA256: testDigest(data), Delivery: "channel", MediaType: "application/octet-stream",
		Source: path, Plan: "channel_honest",
	}); err != nil {
		t.Fatalf("offer: %v", err)
	}
	sent := f.waitEvent(from, "offer_sent", func(m map[string]any) bool { return evStr(m, "event") == "offer_sent" && evBool(m, "ok") })
	offerID := evStr(sent, "offer_id")
	offerDel := peer.nextDelivery()
	offer := offerDel.GetFile().GetOffer()
	if offer == nil || len(offer.GetKey()) != 32 {
		t.Fatalf("offer delivery = %v, want channel offer with key", offerDel)
	}
	peerKeys, err := transfertest.NewKeys()
	if err != nil {
		t.Fatalf("NewKeys: %v", err)
	}
	token := bytes.Repeat([]byte{0x22}, 32)
	peer.sendAccept(alpha.unique, offerID, token, peerKeys.Public)
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	stream, _, err := transfertest.Open(ctx, f.client, peer.id, offerID, alpha.unique)
	if err != nil {
		t.Fatalf("peer Transfer: %v", err)
	}
	defer func() { _ = stream.Close() }()
	start, abort, err := readStart(stream)
	if err != nil || abort != nil {
		t.Fatalf("readStart: %v abort=%v", err, abort)
	}
	if start.GetOfferId() != offerID || !bytes.Equal(start.GetToken(), token) {
		t.Fatalf("Start = %v, want offer %s with the accepted token", start, offerID)
	}
	readyNonce, _ := randomNonce()
	session, ready, err := receiverReady(peerKeys, offer.GetKey(), offerID, start, readyNonce, 0)
	if err != nil {
		t.Fatalf("receiverReady: %v", err)
	}
	if err := stream.Send(ready); err != nil {
		t.Fatalf("send Ready: %v", err)
	}
	var got []byte
	done := false
	for !done {
		raw, err := stream.Recv()
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		body, err := session.Open(raw)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		switch {
		case body.GetData() != nil:
			d := body.GetData()
			if d.GetOffset() != uint64(len(got)) {
				t.Fatalf("data offset = %d, want %d", d.GetOffset(), len(got))
			}
			got = append(got, d.GetData()...)
		case body.GetEnd() != nil:
			done = true
			ack, _ := session.Seal(&localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: uint64(len(got))}}})
			_ = stream.Send(ack)
			doneBody, _ := session.Seal(&localpb.SealedBody{Body: &localpb.SealedBody_Done{Done: &localpb.TransferDone{}}})
			_ = stream.Send(doneBody)
		}
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("received %d bytes, want %d matching the source", len(got), len(data))
	}
	peer.sendResult(alpha.unique, offerID, "completed", "", uint64(len(data)), false)
	f.waitEvent(from, "plan_done", func(m map[string]any) bool {
		return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "outcome") == "completed"
	})
}

// TestChannelHonestReceiver exercises the honest receiving plan against a peer
// sender built with transfertest.
func TestChannelHonestReceiver(t *testing.T) {
	f := newFixture(t)
	alpha := f.registerDriver("alpha", "alpha")
	peer := f.registerPeer("beta")
	data := bytes.Repeat([]byte("abcdefgh"), 1<<17) // 1 MiB
	offerID := newUUID()
	senderKeys, err := transfertest.NewKeys()
	if err != nil {
		t.Fatalf("NewKeys: %v", err)
	}
	offer := testOffer(offerID, "recv.bin", len(data), testDigest(data), "channel", senderKeys.Public)
	from := f.sink.mark()
	peer.mustSendFile(alpha.unique, &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Offer{Offer: offer}})
	f.waitEvent(from, "offer", func(m map[string]any) bool { return evStr(m, "event") == "offer" && evStr(m, "offer_id") == offerID })
	acceptFrom := f.sink.mark()
	if err := f.d.handle(command{Cmd: "accept", Agent: "alpha", OfferID: offerID, Plan: "honest"}); err != nil {
		t.Fatalf("accept: %v", err)
	}
	f.waitEvent(acceptFrom, "accept_sent", func(m map[string]any) bool { return evStr(m, "event") == "accept_sent" && evBool(m, "ok") })
	acceptDel := peer.nextDelivery()
	accept := acceptDel.GetFile().GetAccept()
	if accept == nil || len(accept.GetToken()) != 32 || len(accept.GetKey()) != 32 {
		t.Fatalf("accept delivery = %v, want channel accept", acceptDel)
	}
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	stream, _, err := transfertest.Open(ctx, f.client, peer.id, offerID, alpha.unique)
	if err != nil {
		t.Fatalf("peer Transfer: %v", err)
	}
	defer func() { _ = stream.Close() }()
	startNonce, _ := randomNonce()
	if err := stream.Send(transfertest.Start(offerID, accept.GetToken(), startNonce)); err != nil {
		t.Fatalf("send Start: %v", err)
	}
	rawReady, err := stream.Recv()
	if err != nil {
		t.Fatalf("recv Ready: %v", err)
	}
	rec, err := transfertest.Decode(rawReady)
	if err != nil || rec.GetReady() == nil {
		t.Fatalf("Ready record = %v err=%v", rec, err)
	}
	session, resume, err := senderSession(senderKeys, accept.GetKey(), offerID, startNonce, rec.GetReady())
	if err != nil {
		t.Fatalf("senderSession: %v", err)
	}
	offset := resume
	for offset < uint64(len(data)) {
		n := len(data) - int(offset)
		if n > 65536 {
			n = 65536
		}
		body := &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: offset, Data: data[offset : offset+uint64(n)]}}}
		record, err := session.Seal(body)
		if err != nil {
			t.Fatalf("Seal data: %v", err)
		}
		if err := stream.Send(record); err != nil {
			t.Fatalf("send data: %v", err)
		}
		offset += uint64(n)
	}
	endRecord, _ := session.Seal(&localpb.SealedBody{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}})
	if err := stream.Send(endRecord); err != nil {
		t.Fatalf("send End: %v", err)
	}
	sawDone := false
	for !sawDone {
		raw, err := stream.Recv()
		if err != nil {
			t.Fatalf("recv after End: %v", err)
		}
		body, err := session.Open(raw)
		if err != nil {
			t.Fatalf("Open after End: %v", err)
		}
		if body.GetDone() != nil {
			sawDone = true
		}
	}
	resultDel := peer.nextDelivery()
	if r := resultDel.GetFile().GetResult(); r == nil || r.GetOutcome() != "completed" || r.GetBytes() != uint64(len(data)) {
		t.Fatalf("result delivery = %v, want completed with %d bytes", resultDel, len(data))
	}
	f.waitEvent(from, "plan_done", func(m map[string]any) bool {
		return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "outcome") == "completed"
	})
}

// TestPolicyAndEventCommands checks the request_policy and report_event
// commands against the peerstest handlers.
func TestPolicyAndEventCommands(t *testing.T) {
	f := newFixture(t)
	alpha := f.registerDriver("alpha", "alpha")
	_ = alpha
	from := f.sink.mark()
	if err := f.d.handle(command{Cmd: "request_policy", Agent: "alpha"}); err != nil {
		t.Fatalf("request_policy: %v", err)
	}
	ev := f.waitEvent(from, "file_policy", func(m map[string]any) bool { return evStr(m, "event") == "file_policy" })
	if !evBool(ev, "ok") || !evBool(ev, "policy_available") {
		t.Fatalf("file_policy event = %v", ev)
	}
	policy, _ := ev["policy"].(map[string]any)
	if policy == nil || evNum(policy, "receive_quota_mib") != 10240 {
		t.Fatalf("policy = %v", ev)
	}
	from = f.sink.mark()
	if err := f.d.handle(command{Cmd: "report_event", Agent: "alpha", Kind: "file_write_refused", Detail: "/x"}); err != nil {
		t.Fatalf("report_event: %v", err)
	}
	f.waitEvent(from, "event_reported", func(m map[string]any) bool { return evStr(m, "event") == "event_reported" && evBool(m, "ok") })
	calls := f.server.Calls()
	found := false
	for _, call := range calls {
		if call.Method == "ReportFileEvent" {
			found = true
		}
	}
	if !found {
		t.Fatalf("server calls %v hold no ReportFileEvent", calls)
	}
}

// TestOfferBatch checks that offer_batch sends fresh offers and reports their
// outcomes.
func TestOfferBatch(t *testing.T) {
	f := newFixture(t)
	alpha := f.registerDriver("alpha", "alpha")
	peer := f.registerPeer("beta")
	_ = alpha
	from := f.sink.mark()
	if err := f.d.handle(command{
		Cmd: "offer_batch", Agent: "alpha", To: peer.unique, Count: 3,
		FileName: "batch.txt", Size: 4, SHA256: testDigest([]byte("data")),
		Delivery: "inline", MediaType: "text/plain", Data: "data",
	}); err != nil {
		t.Fatalf("offer_batch: %v", err)
	}
	ev := f.waitEvent(from, "offers_sent", func(m map[string]any) bool { return evStr(m, "event") == "offers_sent" })
	if int(evNum(ev, "made")) != 3 || int(evNum(ev, "failed")) != 0 {
		t.Fatalf("offers_sent = %v, want 3 made", ev)
	}
	for i := 0; i < 3; i++ {
		d := peer.nextDelivery()
		if d.GetFile().GetOffer() == nil {
			t.Fatalf("delivery %d = %v, want an offer", i, d)
		}
	}
	// The batch's offers are distinct.
	offers, _ := ev["offers"].([]any)
	if len(offers) != 3 {
		t.Fatalf("offer ids = %v, want 3", ev["offers"])
	}
}

// TestInlineReceiveRecord checks the record receiving plan over an inline
// content delivery.
func TestInlineReceiveRecord(t *testing.T) {
	f := newFixture(t)
	alpha := f.registerDriver("alpha", "alpha")
	peer := f.registerPeer("beta")
	_ = peer
	data := []byte("record me")
	offerID := newUUID()
	from := f.sink.mark()
	peer.mustSendOfferTo(t, alpha, offerID, "r.txt", data, "inline")
	f.waitEvent(from, "offer", func(m map[string]any) bool { return evStr(m, "event") == "offer" && evStr(m, "offer_id") == offerID })
	acceptFrom := f.sink.mark()
	if err := f.d.handle(command{Cmd: "accept", Agent: "alpha", OfferID: offerID, Plan: "record"}); err != nil {
		t.Fatalf("accept: %v", err)
	}
	f.waitEvent(acceptFrom, "accept_sent", func(m map[string]any) bool { return evStr(m, "event") == "accept_sent" && evBool(m, "ok") })
	acceptDel := peer.nextDelivery()
	token := acceptDel.GetFile().GetAccept().GetToken()
	peer.sendContent(alpha.unique, offerID, token, data, "r.txt", "text/plain")
	ev := f.waitEvent(from, "plan_done record", func(m map[string]any) bool {
		return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "plan") == "record"
	})
	if int(evNum(ev, "received_bytes")) != len(data) || evStr(ev, "received_sha256") != testDigest(data) {
		t.Fatalf("record plan_done = %v, want %d bytes and digest %s", ev, len(data), testDigest(data))
	}
}

// offerChannelPlan sends a channel offer from alpha to peer with the given plan
// and options, and accepts it from the peer with fresh keys and token.
func offerChannelPlan(t *testing.T, f *fixture, alpha driverBinding, peer *peerAgent, size int, plan string, options map[string]any) (string, int, *localpb.FileOffer, []byte, transfertest.Keys) {
	t.Helper()
	from := f.sink.mark()
	if err := f.d.handle(command{
		Cmd: "offer", Agent: "alpha", To: peer.unique, FileName: "file.bin", Size: uint64(size),
		SHA256: testDigest([]byte("x")), Delivery: "channel", MediaType: "application/octet-stream",
		Plan: plan, Options: options,
	}); err != nil {
		t.Fatalf("offer %s: %v", plan, err)
	}
	sent := f.waitEvent(from, "offer_sent", func(m map[string]any) bool {
		return evStr(m, "event") == "offer_sent" && evBool(m, "ok")
	})
	offerID := evStr(sent, "offer_id")
	del := peer.nextDelivery()
	offer := del.GetFile().GetOffer()
	if offer == nil || len(offer.GetKey()) != 32 {
		t.Fatalf("%s: offer delivery = %v, want a channel offer with a key", plan, del)
	}
	keys, err := transfertest.NewKeys()
	if err != nil {
		t.Fatalf("NewKeys: %v", err)
	}
	token := bytes.Repeat([]byte{0x33}, 32)
	peer.sendAccept(alpha.unique, offerID, token, keys.Public)
	f.waitEvent(from, "accepted", func(m map[string]any) bool {
		return evStr(m, "event") == "accepted" && evStr(m, "offer_id") == offerID
	})
	return offerID, from, offer, token, keys
}

// peerReceiverHandshakeFull reads Start and sends Ready with resume.
func peerReceiverHandshakeFull(t *testing.T, ctx context.Context, f *fixture, peer *peerAgent, alpha driverBinding, offerID string, senderPub, token []byte, keys transfertest.Keys, resume uint64) (*transfertest.Stream, *transfertest.Session, *localpb.TransferStart) {
	t.Helper()
	stream, _, err := transfertest.Open(ctx, f.client, peer.id, offerID, alpha.unique)
	if err != nil {
		t.Fatalf("peer Transfer: %v", err)
	}
	start, abort, err := readStart(stream)
	if err != nil || abort != nil {
		t.Fatalf("readStart: %v abort=%v", err, abort)
	}
	// The hostile plans may present another token; the test still answers with a
	// receiver Ready so the sender's handshake completes.
	_ = token
	readyNonce, _ := randomNonce()
	session, ready, err := receiverReady(keys, senderPub, offerID, start, readyNonce, resume)
	if err != nil {
		t.Fatalf("receiverReady: %v", err)
	}
	if err := stream.Send(ready); err != nil {
		t.Fatalf("send Ready: %v", err)
	}
	return stream, session, start
}

// peerSenderHandshake opens the peer's Transfer stream, sends Start and waits
// for Ready, returning the sender's sealing session and resume offset.
func peerSenderHandshake(t *testing.T, ctx context.Context, f *fixture, peer *peerAgent, alpha driverBinding, offerID string, senderKeys transfertest.Keys, token, receiverPub []byte, startOfferID string) (*transfertest.Stream, *transfertest.Session, uint64) {
	t.Helper()
	if startOfferID == "" {
		startOfferID = offerID
	}
	stream, _, err := transfertest.Open(ctx, f.client, peer.id, offerID, alpha.unique)
	if err != nil {
		t.Fatalf("peer Transfer: %v", err)
	}
	startNonce, _ := randomNonce()
	if err := stream.Send(transfertest.Start(startOfferID, token, startNonce)); err != nil {
		t.Fatalf("send Start: %v", err)
	}
	return peerFinishHandshake(t, stream, senderKeys, receiverPub, offerID, startNonce)
}

func peerFinishHandshake(t *testing.T, stream *transfertest.Stream, senderKeys transfertest.Keys, receiverPub []byte, offerID string, startNonce []byte) (*transfertest.Stream, *transfertest.Session, uint64) {
	t.Helper()
	raw, err := stream.Recv()
	if err != nil {
		t.Fatalf("recv Ready: %v", err)
	}
	rec, err := transfertest.Decode(raw)
	if err != nil || rec.GetReady() == nil {
		t.Fatalf("Ready record = %v err=%v", rec, err)
	}
	session, resume, err := senderSession(senderKeys, receiverPub, offerID, startNonce, rec.GetReady())
	if err != nil {
		t.Fatalf("senderSession: %v", err)
	}
	return stream, session, resume
}

func peerSendBody(t *testing.T, stream *transfertest.Stream, session *transfertest.Session, body *localpb.SealedBody) {
	t.Helper()
	record, err := session.Seal(body)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := stream.Send(record); err != nil {
		t.Fatalf("send record: %v", err)
	}
}

func peerRecvBody(t *testing.T, stream *transfertest.Stream, session *transfertest.Session) *localpb.SealedBody {
	t.Helper()
	raw, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	body, err := session.Open(raw)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return body
}

func peerSendData(t *testing.T, stream *transfertest.Stream, session *transfertest.Session, offset uint64, n int) {
	t.Helper()
	peerSendBody(t, stream, session, &localpb.SealedBody{Body: &localpb.SealedBody_Data{
		Data: &localpb.TransferData{Offset: offset, Data: make([]byte, n)},
	}})
}

// TestChannelHostileSenderPlans exercises the channel sending plans.
func TestChannelHostileSenderPlans(t *testing.T) {
	t.Run("wrong_token_connection", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, _, token, _ := offerChannelPlan(t, f, alpha, peer, 1<<20, "wrong_token_connection", nil)
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, _, err := transfertest.Open(ctx, f.client, peer.id, offerID, alpha.unique)
		if err != nil {
			t.Fatalf("peer Transfer: %v", err)
		}
		defer func() { _ = stream.Close() }()
		start, abort, err := readStart(stream)
		if err != nil || abort != nil {
			t.Fatalf("readStart: %v abort=%v", err, abort)
		}
		if bytes.Equal(start.GetToken(), token) {
			t.Fatal("the wrong_token_connection plan presented the accepted token")
		}
		_ = stream.Send(transfertest.Abort("token_rejected", ""))
		peer.sendResult(alpha.unique, offerID, "failed", "token_rejected", 0, true)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "token_rejected"
		})
	})

	t.Run("start_other_offer", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		other := newUUID()
		offerID, from, _, _, _ := offerChannelPlan(t, f, alpha, peer, 1<<20, "start_other_offer", map[string]any{"other_offer_id": other})
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, _, err := transfertest.Open(ctx, f.client, peer.id, offerID, alpha.unique)
		if err != nil {
			t.Fatalf("peer Transfer: %v", err)
		}
		defer func() { _ = stream.Close() }()
		start, abort, err := readStart(stream)
		if err != nil || abort != nil {
			t.Fatalf("readStart: %v abort=%v", err, abort)
		}
		if start.GetOfferId() != other {
			t.Fatalf("Start offer id = %q, want %q", start.GetOfferId(), other)
		}
		_ = stream.Send(transfertest.Abort("protocol_error", ""))
		peer.sendResult(alpha.unique, offerID, "failed", "protocol_error", 0, false)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "protocol_error"
		})
	})

	for _, tc := range []struct {
		plan string
		want int
	}{
		{"pieces_of_one", 1},
		{"empty_piece", 0},
	} {
		t.Run(tc.plan, func(t *testing.T) {
			f := newFixture(t)
			alpha := f.registerDriver("alpha", "alpha")
			peer := f.registerPeer("beta")
			offerID, from, offer, token, keys := offerChannelPlan(t, f, alpha, peer, 1<<20, tc.plan, nil)
			ctx, cancel := context.WithCancel(f.ctx)
			defer cancel()
			stream, session, _ := peerReceiverHandshakeFull(t, ctx, f, peer, alpha, offerID, offer.GetKey(), token, keys, 0)
			defer func() { _ = stream.Close() }()
			body := peerRecvBody(t, stream, session)
			if body.GetData() == nil || len(body.GetData().GetData()) != tc.want {
				t.Fatalf("first piece = %v, want %d bytes", body, tc.want)
			}
			peer.sendResult(alpha.unique, offerID, "failed", "protocol_error", 0, false)
			f.waitEvent(from, "plan_done", func(m map[string]any) bool {
				return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "protocol_error"
			})
		})
	}

	for _, tc := range []struct {
		plan          string
		size          int
		wantBodies    int
		wantEnd       bool
		wantFirstSize int
		wantFirstByte byte
		reason        string
	}{
		{"one_byte_more", 65536, 2, false, 65536, 0, "size_mismatch"},
		{"one_byte_fewer", 65536, 1, true, 65535, 0, "size_mismatch"},
		{"another_digest", 65536, 1, true, 65536, 0xff, "checksum_mismatch"},
	} {
		tc := tc
		t.Run(tc.plan, func(t *testing.T) {
			f := newFixture(t)
			alpha := f.registerDriver("alpha", "alpha")
			peer := f.registerPeer("beta")
			offerID, from, offer, token, keys := offerChannelPlan(t, f, alpha, peer, tc.size, tc.plan, nil)
			ctx, cancel := context.WithCancel(f.ctx)
			defer cancel()
			stream, session, _ := peerReceiverHandshakeFull(t, ctx, f, peer, alpha, offerID, offer.GetKey(), token, keys, 0)
			defer func() { _ = stream.Close() }()
			var bodies []*localpb.SealedBody
			var sawEnd bool
			for len(bodies) < tc.wantBodies || (tc.wantEnd && !sawEnd) {
				body := peerRecvBody(t, stream, session)
				switch {
				case body.GetData() != nil:
					bodies = append(bodies, body)
				case body.GetEnd() != nil:
					sawEnd = true
				default:
					t.Fatalf("unexpected body %v", body)
				}
			}
			if tc.wantEnd != sawEnd {
				t.Fatalf("sawEnd = %v, want %v", sawEnd, tc.wantEnd)
			}
			first := bodies[0].GetData()
			if len(bodies) != tc.wantBodies || len(first.GetData()) != tc.wantFirstSize || first.GetData()[0] != tc.wantFirstByte {
				t.Fatalf("bodies = %v, first len %d first byte %v, want %d bodies, len %d, first byte %v",
					len(bodies), len(first.GetData()), first.GetData()[0], tc.wantBodies, tc.wantFirstSize, tc.wantFirstByte)
			}
			if tc.plan == "one_byte_more" {
				extra := bodies[1].GetData()
				if extra.GetOffset() != 65536 || len(extra.GetData()) != 1 {
					t.Fatalf("second body = %v, want offset 65536 with 1 byte", extra)
				}
			}
			peer.sendResult(alpha.unique, offerID, "failed", tc.reason, 0, true)
			f.waitEvent(from, "plan_done", func(m map[string]any) bool {
				return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == tc.reason
			})
		})
	}

	t.Run("corrupt_sealed_data", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, offer, token, keys := offerChannelPlan(t, f, alpha, peer, 65536, "corrupt_sealed_data", nil)
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, session, _ := peerReceiverHandshakeFull(t, ctx, f, peer, alpha, offerID, offer.GetKey(), token, keys, 0)
		defer func() { _ = stream.Close() }()
		raw, err := stream.Recv()
		if err != nil {
			t.Fatalf("Recv corrupted record: %v", err)
		}
		if _, err := session.Open(raw); err == nil {
			t.Fatal("the corrupted sealed record authenticated")
		}
		peer.sendResult(alpha.unique, offerID, "failed", "checksum_mismatch", 0, true)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "checksum_mismatch"
		})
	})

	t.Run("one_past_size", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, offer, token, keys := offerChannelPlan(t, f, alpha, peer, 65536, "one_past_size", nil)
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, session, _ := peerReceiverHandshakeFull(t, ctx, f, peer, alpha, offerID, offer.GetKey(), token, keys, 0)
		defer func() { _ = stream.Close() }()
		body1 := peerRecvBody(t, stream, session)
		body2 := peerRecvBody(t, stream, session)
		if body1.GetData().GetOffset() != 0 || len(body1.GetData().GetData()) != 65536 {
			t.Fatalf("first body = %v", body1)
		}
		if body2.GetData().GetOffset() != 65536 || len(body2.GetData().GetData()) != 65536 {
			t.Fatalf("second body = %v, want a block at offset 65536", body2)
		}
		peer.sendResult(alpha.unique, offerID, "failed", "size_mismatch", 0, true)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "size_mismatch"
		})
	})

	t.Run("stall_1mib", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, offer, token, keys := offerChannelPlan(t, f, alpha, peer, 2<<20, "stall_1mib", nil)
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, session, _ := peerReceiverHandshakeFull(t, ctx, f, peer, alpha, offerID, offer.GetKey(), token, keys, 0)
		defer func() { _ = stream.Close() }()
		var got uint64
		for got < 1<<20 {
			body := peerRecvBody(t, stream, session)
			if body.GetData() == nil {
				t.Fatalf("body = %v, want data", body)
			}
			got += uint64(len(body.GetData().GetData()))
		}
		time.Sleep(50 * time.Millisecond)
		peer.sendResult(alpha.unique, offerID, "failed", "connection_lost", 0, false)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "connection_lost"
		})
	})

	for _, plan := range []string{"rate_8kib", "pieces_64k_every_8s"} {
		t.Run(plan, func(t *testing.T) {
			f := newFixture(t)
			alpha := f.registerDriver("alpha", "alpha")
			peer := f.registerPeer("beta")
			offerID, from, offer, token, keys := offerChannelPlan(t, f, alpha, peer, 131072, plan, map[string]any{"interval_ms": 30})
			ctx, cancel := context.WithCancel(f.ctx)
			defer cancel()
			stream, session, _ := peerReceiverHandshakeFull(t, ctx, f, peer, alpha, offerID, offer.GetKey(), token, keys, 0)
			defer func() { _ = stream.Close() }()
			var offsets []uint64
			var times []time.Time
			for done := false; !done; {
				body := peerRecvBody(t, stream, session)
				switch {
				case body.GetData() != nil:
					offsets = append(offsets, body.GetData().GetOffset())
					times = append(times, time.Now())
					_ = stream.Send
					peerSendBody(t, stream, session, &localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: body.GetData().GetOffset() + uint64(len(body.GetData().GetData()))}}})
				case body.GetEnd() != nil:
					done = true
				}
			}
			if len(offsets) != 2 {
				t.Fatalf("%s offsets = %v, want 2 pieces", plan, offsets)
			}
			if gap := times[1].Sub(times[0]); gap < 20*time.Millisecond {
				t.Fatalf("%s pieces arrived %s apart, want the paced interval", plan, gap)
			}
			peerSendBody(t, stream, session, &localpb.SealedBody{Body: &localpb.SealedBody_Done{Done: &localpb.TransferDone{}}})
			peer.sendResult(alpha.unique, offerID, "completed", "", 131072, false)
			f.waitEvent(from, "plan_done", func(m map[string]any) bool {
				return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "outcome") == "completed"
			})
			f.waitEvent(from, "ack", func(m map[string]any) bool { return evStr(m, "event") == "ack" && evStr(m, "offer_id") == offerID })
		})
	}

	t.Run("drop_reopen_20s_sender", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, offer, token, keys := offerChannelPlan(t, f, alpha, peer, 2<<20, "drop_reopen_20s", map[string]any{"interval_ms": 30, "ack_wait_ms": 100})
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, session, _ := peerReceiverHandshakeFull(t, ctx, f, peer, alpha, offerID, offer.GetKey(), token, keys, 0)
		var got uint64
		for got < 1<<20 {
			body := peerRecvBody(t, stream, session)
			if body.GetData() == nil {
				t.Fatalf("body = %v, want data", body)
			}
			got += uint64(len(body.GetData().GetData()))
		}
		peerSendBody(t, stream, session, &localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: got}}})
		// Wait for the sender to drop this connection.
		for {
			if _, err := stream.Recv(); err != nil {
				break
			}
		}
		_ = stream.Close()
		stream2, _, err := transfertest.Open(ctx, f.client, peer.id, offerID, alpha.unique)
		if err != nil {
			t.Fatalf("second peer Transfer: %v", err)
		}
		defer func() { _ = stream2.Close() }()
		start2, abort2, err := readStart(stream2)
		if err != nil || abort2 != nil {
			t.Fatalf("second readStart: %v abort=%v", err, abort2)
		}
		readyNonce2, _ := randomNonce()
		_, ready2, err := receiverReady(keys, offer.GetKey(), offerID, start2, readyNonce2, got)
		if err != nil {
			t.Fatalf("second receiverReady: %v", err)
		}
		if err := stream2.Send(ready2); err != nil {
			t.Fatalf("second Ready: %v", err)
		}
		f.waitEvent(from, "second stream_opened", func(m map[string]any) bool {
			count := 0
			for _, ev := range f.sink.all()[from:] {
				if evStr(ev, "event") == "stream_opened" && evStr(ev, "offer_id") == offerID {
					count++
				}
			}
			return count >= 2
		})
		peer.sendResult(alpha.unique, offerID, "failed", "connection_lost", 0, false)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "connection_lost"
		})
	})

	t.Run("idle_after_start_sender", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, offer, token, keys := offerChannelPlan(t, f, alpha, peer, 1<<20, "idle_after_start", nil)
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, _, _ := peerReceiverHandshakeFull(t, ctx, f, peer, alpha, offerID, offer.GetKey(), token, keys, 0)
		defer func() { _ = stream.Close() }()
		time.Sleep(30 * time.Millisecond)
		peer.sendResult(alpha.unique, offerID, "failed", "connection_lost", 0, false)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "connection_lost"
		})
	})

	t.Run("connection_every_20s_no_token", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, _, _, _ := offerChannelPlan(t, f, alpha, peer, 1<<20, "connection_every_20s_no_token", map[string]any{"interval_ms": 40})
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stop := make(chan struct{})
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case <-stop:
					return
				default:
				}
				stream, _, err := transfertest.Open(ctx, f.client, peer.id, offerID, alpha.unique)
				if err != nil {
					time.Sleep(5 * time.Millisecond)
					continue
				}
				for {
					if _, err := stream.Recv(); err != nil {
						break
					}
				}
				_ = stream.Close()
			}
		}()
		f.waitEvent(from, "stream_opened", func(m map[string]any) bool {
			return evStr(m, "event") == "stream_opened" && evStr(m, "offer_id") == offerID
		})
		peer.sendResult(alpha.unique, offerID, "failed", "expired", 0, false)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "expired"
		})
		close(stop)
	})
}

// setupReceiverChannelPlan sends a channel offer from the peer to alpha and
// accepts it with the given receiving plan.
func setupReceiverChannelPlan(t *testing.T, f *fixture, alpha driverBinding, peer *peerAgent, size int, plan string, options map[string]any) (string, int, []byte, *localpb.FileAccept, transfertest.Keys) {
	t.Helper()
	offerID := newUUID()
	senderKeys, err := transfertest.NewKeys()
	if err != nil {
		t.Fatalf("NewKeys: %v", err)
	}
	offer := testOffer(offerID, "recv.bin", size, testDigest([]byte("x")), "channel", senderKeys.Public)
	from := f.sink.mark()
	peer.mustSendFile(alpha.unique, &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Offer{Offer: offer}})
	f.waitEvent(from, "offer", func(m map[string]any) bool {
		return evStr(m, "event") == "offer" && evStr(m, "offer_id") == offerID
	})
	if err := f.d.handle(command{Cmd: "accept", Agent: alpha.key, OfferID: offerID, Plan: plan, Options: options}); err != nil {
		t.Fatalf("accept %s: %v", plan, err)
	}
	f.waitEvent(from, "accept_sent", func(m map[string]any) bool {
		return evStr(m, "event") == "accept_sent" && evStr(m, "offer_id") == offerID && evBool(m, "ok")
	})
	del := peer.nextDelivery()
	acc := del.GetFile().GetAccept()
	if acc == nil || len(acc.GetToken()) != 32 || len(acc.GetKey()) != 32 {
		t.Fatalf("%s: accept delivery = %v, want channel accept", plan, del)
	}
	return offerID, from, acc.GetToken(), acc, senderKeys
}

func TestChannelReceivePlans(t *testing.T) {
	t.Run("no_open", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, _, _, _ := setupReceiverChannelPlan(t, f, alpha, peer, 1<<20, "no_open", nil)
		before := len(f.sink.all())
		_ = before
		peer.sendResult(alpha.unique, offerID, "failed", "expired", 0, false)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "expired"
		})
		for _, ev := range f.sink.all()[from:] {
			if evStr(ev, "event") == "stream_opened" && evStr(ev, "offer_id") == offerID {
				t.Fatalf("no_open opened a Transfer stream: %v", ev)
			}
		}
	})

	t.Run("no_start", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, token, _, _ := setupReceiverChannelPlan(t, f, alpha, peer, 1<<20, "no_start", nil)
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		conns := 0
		sendOnce := func() *transfertest.Stream {
			stream, _, err := transfertest.Open(ctx, f.client, peer.id, offerID, alpha.unique)
			if err != nil {
				t.Fatalf("peer Transfer: %v", err)
			}
			conns++
			nonce, _ := randomNonce()
			if err := stream.Send(transfertest.Start(offerID, token, nonce)); err != nil {
				t.Fatalf("send Start: %v", err)
			}
			return stream
		}
		stream := sendOnce()
		f.waitEvent(from, "start_received", func(m map[string]any) bool {
			return evStr(m, "event") == "start_received" && evStr(m, "offer_id") == offerID
		})
		_ = stream.Close()
		f.waitEvent(from, "stream_ended", func(m map[string]any) bool {
			return evStr(m, "event") == "stream_ended" && evStr(m, "offer_id") == offerID && evStr(m, "plan") == "no_start"
		})
		stream2 := sendOnce()
		defer func() { _ = stream2.Close() }()
		f.waitEvent(from, "second start_received", func(m map[string]any) bool {
			count := 0
			for _, ev := range f.sink.all()[from:] {
				if evStr(ev, "event") == "start_received" && evStr(ev, "offer_id") == offerID {
					count++
				}
			}
			return count >= 2
		})
		peer.sendResult(alpha.unique, offerID, "failed", "expired", 0, false)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "expired"
		})
	})

	t.Run("stop_ack", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, token, accept, senderKeys := setupReceiverChannelPlan(t, f, alpha, peer, 131072, "stop_ack", nil)
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, session, _ := peerSenderHandshake(t, ctx, f, peer, alpha, offerID, senderKeys, token, accept.GetKey(), "")
		defer func() { _ = stream.Close() }()
		peerSendData(t, stream, session, 0, 65536)
		time.Sleep(40 * time.Millisecond)
		peer.sendResult(alpha.unique, offerID, "failed", "connection_lost", 0, false)
		ev := f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "connection_lost"
		})
		if evNum(ev, "acks") != 0 {
			t.Fatalf("stop_ack sent %v acks, want 0", evNum(ev, "acks"))
		}
	})

	t.Run("slow_8kib", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, token, accept, senderKeys := setupReceiverChannelPlan(t, f, alpha, peer, 131072, "slow_8kib", map[string]any{"pace_ms": 30})
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, session, _ := peerSenderHandshake(t, ctx, f, peer, alpha, offerID, senderKeys, token, accept.GetKey(), "")
		defer func() { _ = stream.Close() }()
		peerSendData(t, stream, session, 0, 65536)
		peerSendData(t, stream, session, 65536, 65536)
		time.Sleep(50 * time.Millisecond)
		peer.sendResult(alpha.unique, offerID, "failed", "connection_lost", 0, false)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "connection_lost"
		})
	})

	t.Run("ack_unsent", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, token, accept, senderKeys := setupReceiverChannelPlan(t, f, alpha, peer, 131072, "ack_unsent", nil)
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, session, _ := peerSenderHandshake(t, ctx, f, peer, alpha, offerID, senderKeys, token, accept.GetKey(), "")
		defer func() { _ = stream.Close() }()
		body := peerRecvBody(t, stream, session)
		if body.GetAck() == nil || body.GetAck().GetOffset() != 1 || body.GetAck().GetOffset() > 131072 {
			t.Fatalf("ack = %v, want offset 1 within the offered size", body)
		}
		peer.sendResult(alpha.unique, offerID, "failed", "protocol_error", 0, false)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "protocol_error"
		})
	})

	t.Run("ack_regress", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, token, accept, senderKeys := setupReceiverChannelPlan(t, f, alpha, peer, 131072, "ack_regress", nil)
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, session, _ := peerSenderHandshake(t, ctx, f, peer, alpha, offerID, senderKeys, token, accept.GetKey(), "")
		defer func() { _ = stream.Close() }()
		peerSendData(t, stream, session, 0, 65536)
		peerSendData(t, stream, session, 65536, 65536)
		ack1 := peerRecvBody(t, stream, session)
		ack2 := peerRecvBody(t, stream, session)
		if ack1.GetAck() == nil || ack2.GetAck() == nil || ack2.GetAck().GetOffset() >= ack1.GetAck().GetOffset() {
			t.Fatalf("acks = %v then %v, want a regression", ack1, ack2)
		}
		peer.sendResult(alpha.unique, offerID, "failed", "protocol_error", 0, false)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "protocol_error"
		})
	})

	t.Run("ack_every_piece", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, token, accept, senderKeys := setupReceiverChannelPlan(t, f, alpha, peer, 131072, "ack_every_piece", nil)
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, session, _ := peerSenderHandshake(t, ctx, f, peer, alpha, offerID, senderKeys, token, accept.GetKey(), "")
		defer func() { _ = stream.Close() }()
		peerSendData(t, stream, session, 0, 65536)
		ack1 := peerRecvBody(t, stream, session)
		peerSendData(t, stream, session, 65536, 65536)
		ack2 := peerRecvBody(t, stream, session)
		if ack1.GetAck() == nil || ack2.GetAck() == nil || ack1.GetAck().GetOffset() != 65536 || ack2.GetAck().GetOffset() != 131072 {
			t.Fatalf("acks = %v then %v, want one per piece", ack1, ack2)
		}
		peer.sendResult(alpha.unique, offerID, "failed", "protocol_error", 0, false)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "protocol_error"
		})
	})

	t.Run("ack_resume0_after_8mib", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, token, accept, senderKeys := setupReceiverChannelPlan(t, f, alpha, peer, 262144, "ack_resume0_after_8mib", map[string]any{"resume0_after_bytes": 131072, "drop_wait_ms": 20})
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, session, _ := peerSenderHandshake(t, ctx, f, peer, alpha, offerID, senderKeys, token, accept.GetKey(), "")
		peerSendData(t, stream, session, 0, 65536)
		peerSendData(t, stream, session, 65536, 65536)
		ack := peerRecvBody(t, stream, session)
		if ack.GetAck() == nil || ack.GetAck().GetOffset() != 131072 {
			t.Fatalf("ack = %v, want 131072", ack)
		}
		for {
			if _, err := stream.Recv(); err != nil {
				break
			}
		}
		_ = stream.Close()
		stream2, _, err := transfertest.Open(ctx, f.client, peer.id, offerID, alpha.unique)
		if err != nil {
			t.Fatalf("second peer Transfer: %v", err)
		}
		defer func() { _ = stream2.Close() }()
		startNonce2, _ := randomNonce()
		if err := stream2.Send(transfertest.Start(offerID, token, startNonce2)); err != nil {
			t.Fatalf("second Start: %v", err)
		}
		rawReady, err := stream2.Recv()
		if err != nil {
			t.Fatalf("second Ready recv: %v", err)
		}
		rec, err := transfertest.Decode(rawReady)
		if err != nil || rec.GetReady() == nil {
			t.Fatalf("second Ready = %v err=%v", rec, err)
		}
		_, resume2, err := senderSession(senderKeys, accept.GetKey(), offerID, startNonce2, rec.GetReady())
		if err != nil {
			t.Fatalf("second senderSession: %v", err)
		}
		if resume2 != 0 {
			t.Fatalf("second Ready resume = %d, want 0 after acking 131072", resume2)
		}
		peer.sendResult(alpha.unique, offerID, "failed", "protocol_error", 0, false)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "protocol_error"
		})
	})

	t.Run("drop_after_ack_1mib", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, token, accept, senderKeys := setupReceiverChannelPlan(t, f, alpha, peer, 524288, "drop_after_ack_1mib", map[string]any{"limit_bytes": 131072, "drop_wait_ms": 20})
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, session, resume := peerSenderHandshake(t, ctx, f, peer, alpha, offerID, senderKeys, token, accept.GetKey(), "")
		if resume != 0 {
			t.Fatalf("first resume = %d, want 0", resume)
		}
		peerSendData(t, stream, session, 0, 65536)
		peerSendData(t, stream, session, 65536, 65536)
		ack1 := peerRecvBody(t, stream, session)
		if ack1.GetAck() == nil || ack1.GetAck().GetOffset() != 131072 {
			t.Fatalf("first ack = %v, want 131072", ack1)
		}
		for {
			if _, err := stream.Recv(); err != nil {
				break
			}
		}
		_ = stream.Close()
		stream2, _, err := transfertest.Open(ctx, f.client, peer.id, offerID, alpha.unique)
		if err != nil {
			t.Fatalf("second peer Transfer: %v", err)
		}
		defer func() { _ = stream2.Close() }()
		startNonce2, _ := randomNonce()
		if err := stream2.Send(transfertest.Start(offerID, token, startNonce2)); err != nil {
			t.Fatalf("second Start: %v", err)
		}
		rawReady, err := stream2.Recv()
		if err != nil {
			t.Fatalf("second Ready recv: %v", err)
		}
		rec, _ := transfertest.Decode(rawReady)
		if rec.GetReady() == nil {
			t.Fatalf("second Ready record = %v", rec)
		}
		session2, resume2, err := senderSession(senderKeys, accept.GetKey(), offerID, startNonce2, rec.GetReady())
		if err != nil {
			t.Fatalf("second senderSession: %v", err)
		}
		if resume2 != 131072 {
			t.Fatalf("second resume = %d, want 131072", resume2)
		}
		peerSendData(t, stream2, session2, 131072, 65536)
		peerSendData(t, stream2, session2, 196608, 65536)
		ack2 := peerRecvBody(t, stream2, session2)
		if ack2.GetAck() == nil || ack2.GetAck().GetOffset() != 262144 {
			t.Fatalf("second ack = %v, want 262144", ack2)
		}
		peer.sendResult(alpha.unique, offerID, "failed", "connection_lost", 0, false)
		ev := f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "connection_lost"
		})
		if evNum(ev, "connections") < 2 || evNum(ev, "acks") < 2 {
			t.Fatalf("plan_done = %v, want at least 2 connections and 2 acks", ev)
		}
	})

	t.Run("drop_after_unacked_30mib", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, token, accept, senderKeys := setupReceiverChannelPlan(t, f, alpha, peer, 524288, "drop_after_unacked_30mib", map[string]any{"limit_bytes": 131072})
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, session, _ := peerSenderHandshake(t, ctx, f, peer, alpha, offerID, senderKeys, token, accept.GetKey(), "")
		peerSendData(t, stream, session, 0, 65536)
		peerSendData(t, stream, session, 65536, 65536)
		for {
			if _, err := stream.Recv(); err != nil {
				break
			}
		}
		_ = stream.Close()
		stream2, _, err := transfertest.Open(ctx, f.client, peer.id, offerID, alpha.unique)
		if err != nil {
			t.Fatalf("second peer Transfer: %v", err)
		}
		defer func() { _ = stream2.Close() }()
		startNonce2, _ := randomNonce()
		if err := stream2.Send(transfertest.Start(offerID, token, startNonce2)); err != nil {
			t.Fatalf("second Start: %v", err)
		}
		rawReady, err := stream2.Recv()
		if err != nil {
			t.Fatalf("second Ready recv: %v", err)
		}
		rec, _ := transfertest.Decode(rawReady)
		session2, resume2, err := senderSession(senderKeys, accept.GetKey(), offerID, startNonce2, rec.GetReady())
		if err != nil {
			t.Fatalf("second senderSession: %v", err)
		}
		if resume2 != 0 {
			t.Fatalf("resume = %d, want 0 after unacknowledged drops", resume2)
		}
		peerSendData(t, stream2, session2, 0, 65536)
		peerSendData(t, stream2, session2, 65536, 65536)
		peer.sendResult(alpha.unique, offerID, "failed", "connection_lost", 0, false)
		ev := f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "connection_lost"
		})
		if evNum(ev, "acks") != 0 || evNum(ev, "connections") < 2 {
			t.Fatalf("plan_done = %v, want 0 acks and at least 2 connections", ev)
		}
	})

	t.Run("drop_reopen_20s_receiver", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, token, accept, senderKeys := setupReceiverChannelPlan(t, f, alpha, peer, 262144, "drop_reopen_20s", map[string]any{"limit_bytes": 65536, "interval_ms": 50, "drop_wait_ms": 20})
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, session, _ := peerSenderHandshake(t, ctx, f, peer, alpha, offerID, senderKeys, token, accept.GetKey(), "")
		peerSendData(t, stream, session, 0, 65536)
		ack := peerRecvBody(t, stream, session)
		if ack.GetAck() == nil || ack.GetAck().GetOffset() != 65536 {
			t.Fatalf("ack = %v, want 65536", ack)
		}
		for {
			if _, err := stream.Recv(); err != nil {
				break
			}
		}
		_ = stream.Close()
		stream2, _, err := transfertest.Open(ctx, f.client, peer.id, offerID, alpha.unique)
		if err != nil {
			t.Fatalf("second peer Transfer: %v", err)
		}
		defer func() { _ = stream2.Close() }()
		startNonce2, _ := randomNonce()
		if err := stream2.Send(transfertest.Start(offerID, token, startNonce2)); err != nil {
			t.Fatalf("second Start: %v", err)
		}
		rawReady, err := stream2.Recv()
		if err != nil {
			t.Fatalf("second Ready recv: %v", err)
		}
		rec, _ := transfertest.Decode(rawReady)
		session2, resume2, err := senderSession(senderKeys, accept.GetKey(), offerID, startNonce2, rec.GetReady())
		if err != nil {
			t.Fatalf("second senderSession: %v", err)
		}
		if resume2 != 65536 {
			t.Fatalf("second resume = %d, want 65536", resume2)
		}
		peerSendData(t, stream2, session2, 65536, 65536)
		time.Sleep(30 * time.Millisecond)
		peer.sendResult(alpha.unique, offerID, "failed", "connection_lost", 0, false)
		ev := f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "connection_lost"
		})
		if evNum(ev, "connections") < 2 {
			t.Fatalf("plan_done = %v, want at least 2 connections", ev)
		}
	})

	t.Run("abort_token_text", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, token, _, _ := setupReceiverChannelPlan(t, f, alpha, peer, 1<<20, "abort_token_text", map[string]any{"detail": "secret diagnostic text"})
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, _, err := transfertest.Open(ctx, f.client, peer.id, offerID, alpha.unique)
		if err != nil {
			t.Fatalf("peer Transfer: %v", err)
		}
		defer func() { _ = stream.Close() }()
		startNonce, _ := randomNonce()
		if err := stream.Send(transfertest.Start(offerID, token, startNonce)); err != nil {
			t.Fatalf("send Start: %v", err)
		}
		raw, err := stream.Recv()
		if err != nil {
			t.Fatalf("recv Abort: %v", err)
		}
		rec, err := transfertest.Decode(raw)
		if err != nil || rec.GetAbort() == nil {
			t.Fatalf("record = %v err=%v, want a clear Abort", rec, err)
		}
		if rec.GetAbort().GetReason() != "token_rejected" || rec.GetAbort().GetDetail() != "secret diagnostic text" {
			t.Fatalf("Abort = %v", rec.GetAbort())
		}
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "token_rejected"
		})
	})

	t.Run("idle_after_start_receiver", func(t *testing.T) {
		f := newFixture(t)
		alpha := f.registerDriver("alpha", "alpha")
		peer := f.registerPeer("beta")
		offerID, from, token, accept, senderKeys := setupReceiverChannelPlan(t, f, alpha, peer, 1<<20, "idle_after_start", nil)
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		stream, _, _ := peerSenderHandshake(t, ctx, f, peer, alpha, offerID, senderKeys, token, accept.GetKey(), "")
		defer func() { _ = stream.Close() }()
		time.Sleep(30 * time.Millisecond)
		peer.sendResult(alpha.unique, offerID, "failed", "connection_lost", 0, false)
		f.waitEvent(from, "plan_done", func(m map[string]any) bool {
			return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "reason") == "connection_lost"
		})
	})
}

// TestRecordIncomingEarlyEnd checks that record_incoming fails connection_lost
// when the receiving side's stream ends before its recording duration.
func TestRecordIncomingEarlyEnd(t *testing.T) {
	f := newFixture(t)
	alpha := f.registerDriver("alpha", "alpha")
	peer := f.registerPeer("beta")
	offerID, from, offer, token, keys := offerChannelPlan(t, f, alpha, peer, 1<<20, "record_incoming", map[string]any{"duration_ms": 5000})
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	stream, _, _ := peerReceiverHandshakeFull(t, ctx, f, peer, alpha, offerID, offer.GetKey(), token, keys, 0)
	_ = stream.Close()
	f.waitEvent(from, "record_incoming plan_done", func(m map[string]any) bool {
		return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID &&
			evStr(m, "plan") == "record_incoming" && evStr(m, "reason") == "connection_lost"
	})
}

// TestWriteFastAndRecordIncoming pairs the write_fast receiving plan with the
// record_incoming sending plan between two e2e-fileagent agents.
func TestWriteFastAndRecordIncoming(t *testing.T) {
	f := newFixture(t)
	alpha := f.registerDriver("alpha", "alpha")
	beta := f.registerDriver("beta", "beta")
	_ = alpha
	from := f.sink.mark()
	if err := f.d.handle(command{
		Cmd: "offer", Agent: "alpha", To: beta.unique, FileName: "fast.bin", Size: 1 << 20,
		SHA256: testDigest([]byte("x")), Delivery: "channel", MediaType: "application/octet-stream",
		Plan: "record_incoming", Options: map[string]any{"duration_ms": 300},
	}); err != nil {
		t.Fatalf("offer: %v", err)
	}
	sent := f.waitEvent(from, "offer_sent", func(m map[string]any) bool { return evStr(m, "event") == "offer_sent" && evBool(m, "ok") })
	offerID := evStr(sent, "offer_id")
	betaOffer := f.waitEvent(from, "offer at beta", func(m map[string]any) bool {
		return evStr(m, "event") == "offer" && evStr(m, "agent") == "beta" && evStr(m, "offer_id") == offerID
	})
	_ = betaOffer
	acceptFrom := f.sink.mark()
	if err := f.d.handle(command{
		Cmd: "accept", Agent: "beta", OfferID: offerID, Plan: "write_fast",
		Options: map[string]any{"duration_ms": 1000},
	}); err != nil {
		t.Fatalf("accept: %v", err)
	}
	f.waitEvent(acceptFrom, "accept_sent", func(m map[string]any) bool { return evStr(m, "event") == "accept_sent" && evBool(m, "ok") })
	done := f.waitEvent(from, "record_incoming plan_done", func(m map[string]any) bool {
		return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "plan") == "record_incoming"
	})
	if evStr(done, "outcome") != "completed" {
		t.Fatalf("record_incoming plan_done = %v", done)
	}
	arrivals, ok := done["arrivals_per_second"].([]any)
	if !ok || len(arrivals) == 0 {
		t.Fatalf("arrivals_per_second is missing: %v", done)
	}
	f.waitEvent(from, "write_fast plan_done", func(m map[string]any) bool {
		return evStr(m, "event") == "plan_done" && evStr(m, "offer_id") == offerID && evStr(m, "plan") == "write_fast"
	})
}

// TestWaitResultEventsDrainsLateAck checks that a result cancelling a plan
// waits for the sender reader to stop and handles an acknowledgement the
// reader just read, instead of returning before it is queued.
func TestWaitResultEventsDrainsLateAck(t *testing.T) {
	f := newFixture(t)
	alpha := &agent{key: "alpha", d: f.d}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cancel()
	o := &outgoingOffer{offerID: "late-ack-offer", result: &resultInfo{Outcome: "completed"}}
	sm := &planSummary{}
	events := make(chan senderReaderEvent)
	go func() {
		time.Sleep(50 * time.Millisecond)
		events <- senderReaderEvent{ack: 4096}
		close(events)
	}()
	from := f.sink.mark()
	outcome, reason := alpha.waitResultEvents(ctx, o, "late_ack", sm, events, testBound)
	if outcome != "" || reason != "" {
		t.Fatalf("waitResultEvents = %q, %q; want empty outcome and reason", outcome, reason)
	}
	if sm.Acks != 1 || sm.LastAck != 4096 {
		t.Fatalf("acknowledgements = %d, last %d; want 1 and 4096", sm.Acks, sm.LastAck)
	}
	f.waitEvent(from, "ack event", func(m map[string]any) bool {
		return evStr(m, "event") == "ack" && evStr(m, "offer_id") == o.offerID && evNum(m, "offset") == 4096
	})
}
