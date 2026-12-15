package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// nopLocalClient is a non-nil localpb.LocalClient for the preflight check; no
// file tool calls it.
type nopLocalClient struct{ localpb.LocalClient }

// fileTestAccess is a registrationAccess that names one file agent.
type fileTestAccess struct {
	status Status
	agent  fileAgent
}

func (a *fileTestAccess) Status() Status { return a.status }
func (a *fileTestAccess) Refresh()       {}

func (a *fileTestAccess) Client(context.Context) (localpb.LocalClient, error) {
	return a.status.Client, nil
}

func (a *fileTestAccess) Join(context.Context, string, bool, string) ([]string, error) {
	return nil, nil
}

func (a *fileTestAccess) Leave(context.Context, string) ([]string, error) {
	return nil, nil
}

func (a *fileTestAccess) FileAgent() fileAgent { return a.agent }

// fakeFileAgent stands in for a session's *peers.Agent and records each call's
// inputs, so a test fails when a handler drops or changes a parameter.
type fakeFileAgent struct {
	send    func(context.Context, string, string, peers.FileOptions) (peers.FileOffer, error)
	accept  func(context.Context, string) (string, error)
	decline func(context.Context, string, string) error
	cancel  func(context.Context, string) error
	list    func() peers.TransferList
	listBy  func(context.Context) peers.TransferList

	gotTo, gotPath, gotNote      string
	gotAcceptID                  string
	gotDeclineID, gotDeclineNote string
	gotCancelID                  string
	sendDeadline                 time.Time
	acceptDeadline               time.Time
	declineDeadline              time.Time
	cancelDeadline               time.Time
	listDeadline                 time.Time
	haveSend, haveAccept         bool
	haveDecline, haveCancel      bool
	haveList                     bool
}

func (a *fakeFileAgent) SendFile(ctx context.Context, to, path string, o peers.FileOptions) (peers.FileOffer, error) {
	a.gotTo, a.gotPath, a.gotNote = to, path, o.Note
	a.sendDeadline, a.haveSend = ctx.Deadline()
	if a.send == nil {
		return peers.FileOffer{}, nil
	}
	return a.send(ctx, to, path, o)
}

func (a *fakeFileAgent) AcceptFile(ctx context.Context, offerID string) (string, error) {
	a.gotAcceptID = offerID
	a.acceptDeadline, a.haveAccept = ctx.Deadline()
	if a.accept == nil {
		return "", nil
	}
	return a.accept(ctx, offerID)
}

func (a *fakeFileAgent) DeclineFile(ctx context.Context, offerID, note string) error {
	a.gotDeclineID, a.gotDeclineNote = offerID, note
	a.declineDeadline, a.haveDecline = ctx.Deadline()
	if a.decline == nil {
		return nil
	}
	return a.decline(ctx, offerID, note)
}

func (a *fakeFileAgent) CancelTransfer(ctx context.Context, offerID string) error {
	a.gotCancelID = offerID
	a.cancelDeadline, a.haveCancel = ctx.Deadline()
	if a.cancel == nil {
		return nil
	}
	return a.cancel(ctx, offerID)
}

func (a *fakeFileAgent) Transfers() peers.TransferList {
	if a.list == nil {
		return peers.TransferList{}
	}
	return a.list()
}

// transfersBy lets a test observe the list call's deadline.
func (a *fakeFileAgent) transfersBy(ctx context.Context) peers.TransferList {
	a.listDeadline, a.haveList = ctx.Deadline()
	if a.listBy != nil {
		return a.listBy(ctx)
	}
	return a.Transfers()
}

// newFileHandlers returns handlers whose registration holds agent.
func newFileHandlers(t *testing.T, agent fileAgent) *handlers {
	t.Helper()
	status := Status{Phase: PhaseConnected, AgentID: "agent-1", Client: nopLocalClient{}}
	access := &fileTestAccess{status: status, agent: agent}
	st := &statusStore{}
	st.Update(func(s *Status) { *s = status })
	return &handlers{st: st, access: access}
}

// TestFileToolParameters checks that each tool hands its parameters to the
// agent unchanged.
func TestFileToolParameters(t *testing.T) {
	agent := &fakeFileAgent{
		send: func(context.Context, string, string, peers.FileOptions) (peers.FileOffer, error) {
			return peers.FileOffer{OfferID: "o1", Delivery: "inline", Size: 42, State: peers.TransferHashing}, nil
		},
		accept: func(context.Context, string) (string, error) { return "/work/.peers-received", nil },
	}
	h := newFileHandlers(t, agent)

	if _, err := h.SendFile(context.Background(), SendFileIn{To: "bob@hostB", Path: "a.txt", Note: "hello"}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if agent.gotTo != "bob@hostB" || agent.gotPath != "a.txt" || agent.gotNote != "hello" {
		t.Errorf("SendFile got (%q, %q, %q), want (bob@hostB, a.txt, hello)", agent.gotTo, agent.gotPath, agent.gotNote)
	}

	if _, err := h.AcceptFile(context.Background(), AcceptFileIn{OfferID: "accept-1"}); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	if agent.gotAcceptID != "accept-1" {
		t.Errorf("AcceptFile got offer id %q, want accept-1", agent.gotAcceptID)
	}

	if _, err := h.DeclineFile(context.Background(), DeclineFileIn{OfferID: "decline-1", Note: "no thanks"}); err != nil {
		t.Fatalf("DeclineFile: %v", err)
	}
	if agent.gotDeclineID != "decline-1" || agent.gotDeclineNote != "no thanks" {
		t.Errorf("DeclineFile got (%q, %q), want (decline-1, no thanks)", agent.gotDeclineID, agent.gotDeclineNote)
	}

	if _, err := h.CancelTransfer(context.Background(), CancelTransferIn{OfferID: "cancel-1"}); err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
	if agent.gotCancelID != "cancel-1" {
		t.Errorf("CancelTransfer got offer id %q, want cancel-1", agent.gotCancelID)
	}
}

// TestFileToolStructuredContent checks each file tool's structured result.
func TestFileToolStructuredContent(t *testing.T) {
	agent := &fakeFileAgent{
		send: func(context.Context, string, string, peers.FileOptions) (peers.FileOffer, error) {
			return peers.FileOffer{OfferID: "o1", Delivery: "inline", Size: 42, State: peers.TransferHashing}, nil
		},
		accept: func(context.Context, string) (string, error) { return "/work/.peers-received", nil },
	}
	h := newFileHandlers(t, agent)

	sent, err := h.SendFile(context.Background(), SendFileIn{To: "bob@hostB", Path: "a.txt", Note: "n"})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if sent.OfferID != "o1" || sent.Delivery != "inline" || sent.Size != 42 || sent.State != "hashing" {
		t.Errorf("SendFile = %+v", sent)
	}
	if sent.Result == "" {
		t.Error("SendFile result is empty")
	}

	accepted, err := h.AcceptFile(context.Background(), AcceptFileIn{OfferID: "o1"})
	if err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	if accepted.OfferID != "o1" || accepted.Directory != "/work/.peers-received" || accepted.Result == "" {
		t.Errorf("AcceptFile = %+v", accepted)
	}

	declined, err := h.DeclineFile(context.Background(), DeclineFileIn{OfferID: "o1", Note: "no"})
	if err != nil || declined.Result == "" {
		t.Errorf("DeclineFile = %+v, %v", declined, err)
	}

	cancelled, err := h.CancelTransfer(context.Background(), CancelTransferIn{OfferID: "o1"})
	if err != nil || cancelled.Result == "" {
		t.Errorf("CancelTransfer = %+v, %v", cancelled, err)
	}
}

// TestCancelFinishedTransferWithoutChange checks that cancelling a finished
// transfer that the call leaves untouched does not report a cancellation.
func TestCancelFinishedTransferWithoutChange(t *testing.T) {
	agent := &fakeFileAgent{
		list: func() peers.TransferList {
			return peers.TransferList{Incoming: []peers.Transfer{{
				OfferID: "done", State: peers.TransferCompleted, Size: 1,
			}}}
		},
	}
	h := newFileHandlers(t, agent)

	out, err := h.CancelTransfer(context.Background(), CancelTransferIn{OfferID: "done"})
	if err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
	if out.Result == cancelTransferResult {
		t.Errorf("result = %q, want it not to report a cancellation", out.Result)
	}
}

// TestListTransfersEntries checks each entry's members, the delivery of an
// inline and a channel transfer, and that a JSON decoder reads the other side's
// strings as the original values.
func TestListTransfersEntries(t *testing.T) {
	rawPeer := "bob\n" + string(rune(0x202E)) + "@hostB"
	rawName := "a\n" + string(rune(0x202E)) + "b.txt"
	agent := &fakeFileAgent{list: func() peers.TransferList {
		return peers.TransferList{
			Incoming: []peers.Transfer{{
				OfferID: "in1", Peer: rawPeer, Name: rawName, Delivery: "inline",
				Size: 100, SHA256: "abc", State: peers.TransferCompleted,
				Bytes: 100, Reason: "", LocalPath: "/work/.peers-received/peers-x",
			}},
			Outgoing: []peers.Transfer{{
				OfferID: "out1", Peer: "carol@hostC", Name: "big.bin", Delivery: "channel",
				Size: 1, State: peers.TransferOffered, Bytes: 0, Reason: "refused",
			}},
		}
	}}
	h := newFileHandlers(t, agent)

	out, err := h.ListTransfers(context.Background(), NoArgs{})
	if err != nil {
		t.Fatalf("ListTransfers: %v", err)
	}
	if out.Truncated {
		t.Error("truncated is true for two small entries")
	}
	if len(out.Incoming) != 1 || len(out.Outgoing) != 1 {
		t.Fatalf("entries = %d incoming, %d outgoing", len(out.Incoming), len(out.Outgoing))
	}
	in := out.Incoming[0]
	if in.OfferID != "in1" || in.Size != 100 || in.Delivery != "inline" || in.SHA256 != "abc" ||
		in.State != "completed" || in.Bytes != 100 || in.LocalPath != "/work/.peers-received/peers-x" {
		t.Errorf("incoming entry = %+v", in)
	}
	o := out.Outgoing[0]
	if o.Delivery != "channel" || string(o.Reason) != envelope.QuoteUntrusted("refused") {
		t.Errorf("outgoing entry = %+v", o)
	}

	encoded, err := json.Marshal(out)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(encoded), "\\u202e") {
		t.Errorf("encoded result does not carry the escaped U+202E: %s", encoded)
	}
	if strings.ContainsRune(string(encoded), rune(0x202E)) {
		t.Error("encoded result carries a literal U+202E")
	}

	// A decoder yields the original strings, not a second layer of quoting.
	var decoded struct {
		Incoming []struct {
			Peer   string `json:"peer"`
			Name   string `json:"name"`
			Reason string `json:"reason"`
		} `json:"incoming"`
		Outgoing []struct {
			Reason string `json:"reason"`
		} `json:"outgoing"`
	}
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(decoded.Incoming) != 1 || decoded.Incoming[0].Peer != rawPeer || decoded.Incoming[0].Name != rawName {
		t.Errorf("decoded incoming = %+v, want peer %q and name %q", decoded.Incoming, rawPeer, rawName)
	}
	if decoded.Incoming[0].Reason != "" {
		t.Errorf("decoded incoming reason = %q, want it left out", decoded.Incoming[0].Reason)
	}
	if len(decoded.Outgoing) != 1 || decoded.Outgoing[0].Reason != "refused" {
		t.Errorf("decoded outgoing reason = %+v, want refused", decoded.Outgoing)
	}
}

// longTransfer returns a transfer with long strings, its delivery and the time
// it ended (zero while active).
func longTransfer(id string, state peers.TransferState, ended time.Time) peers.Transfer {
	long := strings.Repeat("a", 9000)
	return peers.Transfer{
		OfferID:  id,
		Peer:     long,
		Name:     long,
		Delivery: "inline",
		Reason:   long,
		Size:     10,
		State:    state,
		Ended:    ended,
	}
}

// TestListTransfersTruncation checks that finished entries are left out,
// active entries stay, and the remaining quoted fields are truncated with the
// marker.
func TestListTransfersTruncation(t *testing.T) {
	base := time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC)
	var incoming []peers.Transfer
	// 30 finished entries and 50 active ones, all with long strings.
	for i := 0; i < 30; i++ {
		incoming = append(incoming, longTransfer(fmt.Sprintf("done%d", i), peers.TransferCompleted, base.Add(time.Duration(i)*time.Minute)))
	}
	for i := 0; i < 50; i++ {
		incoming = append(incoming, longTransfer(fmt.Sprintf("live%d", i), peers.TransferTransferring, time.Time{}))
	}
	h := newFileHandlers(t, &fakeFileAgent{list: func() peers.TransferList {
		return peers.TransferList{Incoming: incoming}
	}})

	out, err := h.ListTransfers(context.Background(), NoArgs{})
	if err != nil {
		t.Fatalf("ListTransfers: %v", err)
	}
	if !out.Truncated {
		t.Error("truncated is false")
	}
	if len(out.Incoming) != 50 {
		t.Errorf("kept %d entries, want the 50 active ones", len(out.Incoming))
	}
	for _, entry := range out.Incoming {
		if !strings.HasPrefix(entry.OfferID, "live") {
			t.Errorf("kept finished entry %q", entry.OfferID)
		}
		for name, field := range map[string]string{"peer": string(entry.Peer), "name": string(entry.Name), "reason": string(entry.Reason)} {
			if !strings.Contains(field, " [truncated]") {
				t.Errorf("%s of %q is not marked truncated: %q", name, entry.OfferID, field)
			}
		}
	}
	encoded, err := json.Marshal(out)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if len(encoded) > envelope.MaxFrameBytes {
		t.Errorf("result is %d bytes, want at most %d", len(encoded), envelope.MaxFrameBytes)
	}
}

// TestListTransfersDropsOldestFinished checks that the earliest Ended is left
// out first within one list.
func TestListTransfersDropsOldestFinished(t *testing.T) {
	base := time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC)
	var incoming []peers.Transfer
	for i := 0; i < 60; i++ {
		incoming = append(incoming, longTransfer(fmt.Sprintf("t%d", i), peers.TransferCompleted, base.Add(time.Duration(60-i)*time.Minute)))
	}
	h := newFileHandlers(t, &fakeFileAgent{list: func() peers.TransferList {
		return peers.TransferList{Incoming: incoming}
	}})

	out, err := h.ListTransfers(context.Background(), NoArgs{})
	if err != nil {
		t.Fatalf("ListTransfers: %v", err)
	}
	if len(out.Incoming) >= len(incoming) {
		t.Errorf("kept %d entries, want fewer than %d", len(out.Incoming), len(incoming))
	}
	if got := out.Incoming[0].OfferID; got != "t0" {
		t.Errorf("newest entry = %q, want t0", got)
	}
	last := out.Incoming[len(out.Incoming)-1].OfferID
	if got := fmt.Sprintf("t%d", len(out.Incoming)-1); last != got {
		t.Errorf("oldest kept entry = %q, want %q", last, got)
	}
}

// TestListTransfersTruncatedByShortening checks that shortening quoted strings
// alone sets truncated, with no finished entry to leave out.
func TestListTransfersTruncatedByShortening(t *testing.T) {
	var incoming []peers.Transfer
	for i := 0; i < 50; i++ {
		incoming = append(incoming, longTransfer(fmt.Sprintf("live%d", i), peers.TransferTransferring, time.Time{}))
	}
	h := newFileHandlers(t, &fakeFileAgent{list: func() peers.TransferList {
		return peers.TransferList{Incoming: incoming}
	}})

	out, err := h.ListTransfers(context.Background(), NoArgs{})
	if err != nil {
		t.Fatalf("ListTransfers: %v", err)
	}
	if !out.Truncated {
		t.Error("truncated is false after shortening quoted strings")
	}
	if len(out.Incoming) != len(incoming) {
		t.Errorf("kept %d entries, want all %d active ones", len(out.Incoming), len(incoming))
	}
	for _, entry := range out.Incoming {
		if !strings.Contains(string(entry.Name), " [truncated]") {
			t.Errorf("name of %q is not marked truncated", entry.OfferID)
		}
	}
	encoded, err := json.Marshal(out)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if len(encoded) > envelope.MaxFrameBytes {
		t.Errorf("result is %d bytes, want at most %d", len(encoded), envelope.MaxFrameBytes)
	}
}

// TestDropOldestFinishedUsesEnded checks that the entry dropped is the one with
// the earliest Ended, not the last finished one in its list.
func TestDropOldestFinishedUsesEnded(t *testing.T) {
	base := time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC)
	incoming := []peers.Transfer{
		{OfferID: "newest", State: peers.TransferCompleted, Ended: base.Add(10 * time.Minute)},
		{OfferID: "oldest", State: peers.TransferCompleted, Ended: base.Add(time.Minute)},
		{OfferID: "newer", State: peers.TransferCompleted, Ended: base.Add(5 * time.Minute)},
		{OfferID: "active", State: peers.TransferTransferring},
	}
	var outgoing []peers.Transfer
	if !dropOldestFinished(&incoming, &outgoing) {
		t.Fatal("nothing was dropped")
	}
	for _, entry := range incoming {
		if entry.OfferID == "oldest" {
			t.Fatal("the earliest-ended entry was kept")
		}
	}
	if len(incoming) != 3 {
		t.Errorf("kept %d entries, want 3", len(incoming))
	}
}

// TestListTransfersOrdersByEnded checks that entries are dropped by their Ended
// time across both lists, not by their position in one list. Both lists are
// newest first, and every outgoing entry ended before every incoming one.
func TestListTransfersOrdersByEnded(t *testing.T) {
	base := time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC)
	var incoming, outgoing []peers.Transfer
	for i := 0; i < 30; i++ {
		outgoing = append(outgoing, longTransfer(fmt.Sprintf("out%d", i), peers.TransferCompleted, base.Add(time.Duration(29-i)*time.Minute)))
	}
	for i := 0; i < 30; i++ {
		incoming = append(incoming, longTransfer(fmt.Sprintf("in%d", i), peers.TransferCompleted, base.Add(time.Duration(59-i)*time.Minute)))
	}
	h := newFileHandlers(t, &fakeFileAgent{list: func() peers.TransferList {
		return peers.TransferList{Incoming: incoming, Outgoing: outgoing}
	}})

	out, err := h.ListTransfers(context.Background(), NoArgs{})
	if err != nil {
		t.Fatalf("ListTransfers: %v", err)
	}
	if len(out.Incoming) != len(incoming) {
		t.Errorf("kept %d incoming entries, want every one, because the outgoing entries ended earlier", len(out.Incoming))
	}
	if len(out.Outgoing) == 0 || len(out.Outgoing) >= len(outgoing) {
		t.Fatalf("kept %d outgoing entries, want some but not all", len(out.Outgoing))
	}
	// The kept outgoing entries are the latest-ended prefix; the earliest-ended
	// tail was dropped first.
	for i, entry := range out.Outgoing {
		if want := fmt.Sprintf("out%d", i); entry.OfferID != want {
			t.Errorf("outgoing entry %d = %q, want %q", i, entry.OfferID, want)
		}
	}
}

// TestFileToolDeadlines checks that every file tool runs under its own limit,
// observed through the call's deadline.
func TestFileToolDeadlines(t *testing.T) {
	assertDeadline := func(t *testing.T, name string, ok bool, deadline time.Time, want time.Duration) {
		t.Helper()
		if !ok {
			t.Fatalf("%s did not see a deadline", name)
		}
		remaining := time.Until(deadline)
		if remaining > want || remaining < want-2*time.Second {
			t.Errorf("%s remaining = %s, want about %s", name, remaining, want)
		}
	}

	t.Run("send_file", func(t *testing.T) {
		agent := &fakeFileAgent{}
		h := newFileHandlers(t, agent)
		if _, err := h.SendFile(context.Background(), SendFileIn{To: "b", Path: "p"}); err != nil {
			t.Fatalf("SendFile: %v", err)
		}
		assertDeadline(t, "send_file", agent.haveSend, agent.sendDeadline, fileTransferRPCTimeout)
	})
	t.Run("accept_file", func(t *testing.T) {
		agent := &fakeFileAgent{}
		h := newFileHandlers(t, agent)
		if _, err := h.AcceptFile(context.Background(), AcceptFileIn{OfferID: "o"}); err != nil {
			t.Fatalf("AcceptFile: %v", err)
		}
		assertDeadline(t, "accept_file", agent.haveAccept, agent.acceptDeadline, fileTransferRPCTimeout)
	})
	t.Run("decline_file", func(t *testing.T) {
		agent := &fakeFileAgent{}
		h := newFileHandlers(t, agent)
		if _, err := h.DeclineFile(context.Background(), DeclineFileIn{OfferID: "o"}); err != nil {
			t.Fatalf("DeclineFile: %v", err)
		}
		assertDeadline(t, "decline_file", agent.haveDecline, agent.declineDeadline, fileTransferRPCTimeout)
	})
	t.Run("cancel_transfer", func(t *testing.T) {
		agent := &fakeFileAgent{}
		h := newFileHandlers(t, agent)
		if _, err := h.CancelTransfer(context.Background(), CancelTransferIn{OfferID: "o"}); err != nil {
			t.Fatalf("CancelTransfer: %v", err)
		}
		assertDeadline(t, "cancel_transfer", agent.haveCancel, agent.cancelDeadline, fileTransferRPCTimeout)
	})
	t.Run("list_transfers", func(t *testing.T) {
		agent := &fakeFileAgent{}
		h := newFileHandlers(t, agent)
		if _, err := h.ListTransfers(context.Background(), NoArgs{}); err != nil {
			t.Fatalf("ListTransfers: %v", err)
		}
		assertDeadline(t, "list_transfers", agent.haveList, agent.listDeadline, listTransfersRPCTimeout)
	})
}

// newRealFileAgent starts a peerstest Broker answering h, registers one agent,
// and returns it.
func newRealFileAgent(t *testing.T, h peerstest.Handlers) *peers.Agent {
	t.Helper()
	path := peerstest.SocketPath(t)
	srv := peerstest.Start(t, path, h)
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: path, Kind: localclient.KindUser},
	})
	c := peers.NewClient(peers.ClientOptions{Connector: connector, Logger: writerTestLogger()})
	t.Cleanup(func() { _ = c.Close() })
	agent, err := c.Register(peers.AgentOptions{Name: "alice", StableID: "857-errors"},
		peers.HandlerFunc(func(context.Context, peers.Message) peers.Outcome { return peers.Accepted }))
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	ac := runNextAgent(t, srv)
	if err := ac.Complete("id-a", "alice@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := agent.WaitRegistered(ctx); err != nil {
		t.Fatalf("WaitRegistered: %v", err)
	}
	return agent
}

// readyPolicy returns a file policy with an existing receiving directory.
func readyPolicy(t *testing.T) *localpb.FilePolicy {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "inbox")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatalf("receiving directory: %v", err)
	}
	policy := peerstest.DefaultFilePolicy()
	policy.ReceiveDir = dir
	// The test's temporary directory may lie below a no-write entry, such as
	// .claude when the checkout is a worktree.
	policy.NoWriteDirs = nil
	return policy
}

// TestFileToolErrorsFromTheEngine checks the tool error text and code for the
// engine's own refusals.
func TestFileToolErrorsFromTheEngine(t *testing.T) {
	const unknown = "00000000-0000-4000-8000-000000000000"
	agent := newRealFileAgent(t, peerstest.Handlers{
		GetFilePolicy:   peerstest.FilePolicyAnswer(readyPolicy(t)),
		ReportFileEvent: peerstest.FileEventAnswer(),
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	h := newFileHandlers(t, agent)

	for _, tc := range []struct {
		name string
		call func() error
		code string
		text string
	}{
		{
			name: "accept an unknown id",
			call: func() error { _, err := h.AcceptFile(context.Background(), AcceptFileIn{OfferID: unknown}); return err },
			code: "not_found", text: "no transfer " + unknown,
		},
		{
			name: "decline an unknown id",
			call: func() error {
				_, err := h.DeclineFile(context.Background(), DeclineFileIn{OfferID: unknown})
				return err
			},
			code: "not_found", text: "no transfer " + unknown,
		},
		{
			name: "cancel an unknown id",
			call: func() error {
				_, err := h.CancelTransfer(context.Background(), CancelTransferIn{OfferID: unknown})
				return err
			},
			code: "not_found", text: "no transfer " + unknown,
		},
		{
			name: "send a directory",
			call: func() error {
				_, err := h.SendFile(context.Background(), SendFileIn{To: "bob@hostB", Path: t.TempDir()})
				return err
			},
			code: "invalid_argument", text: "is a directory; pack it into one file first",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call()
			if err == nil {
				t.Fatal("call succeeded")
			}
			got := err.Error()
			if !strings.Contains(got, tc.text) || !strings.Contains(got, "(code: "+tc.code+")") {
				t.Errorf("error = %q, want %q and code %s", got, tc.text, tc.code)
			}
		})
	}
}

// TestAcceptDeclineAnOutgoingOrFinishedTransfer checks that accepting an
// outgoing offer and declining a finished transfer are invalid arguments.
func TestAcceptDeclineAnOutgoingOrFinishedTransfer(t *testing.T) {
	agent := newRealFileAgent(t, peerstest.Handlers{
		GetFilePolicy:   peerstest.FilePolicyAnswer(readyPolicy(t)),
		ReportFileEvent: peerstest.FileEventAnswer(),
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	h := newFileHandlers(t, agent)

	source := filepath.Join(t.TempDir(), "report.txt")
	if err := os.WriteFile(source, []byte("content"), 0o600); err != nil {
		t.Fatalf("writing the source: %v", err)
	}
	offer, err := agent.SendFile(context.Background(), "bob@hostB", source, peers.FileOptions{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}

	_, err = h.AcceptFile(context.Background(), AcceptFileIn{OfferID: offer.OfferID})
	if err == nil || !strings.Contains(err.Error(), "not waiting for a decision") || !strings.Contains(err.Error(), "(code: invalid_argument)") {
		t.Errorf("AcceptFile of an outgoing offer = %v, want invalid_argument", err)
	}

	// Wait until the offer is out, then cancel it so it is finished.
	deadline := time.Now().Add(10 * time.Second)
	for {
		state, ok := transferState(agent.Transfers(), offer.OfferID)
		if ok && state != peers.TransferHashing {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the offer never left hashing")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, err := h.CancelTransfer(context.Background(), CancelTransferIn{OfferID: offer.OfferID}); err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}
	_, err = h.DeclineFile(context.Background(), DeclineFileIn{OfferID: offer.OfferID})
	if err == nil || !strings.Contains(err.Error(), "not waiting for a decision") || !strings.Contains(err.Error(), "(code: invalid_argument)") {
		t.Errorf("DeclineFile of a finished transfer = %v, want invalid_argument", err)
	}
}

// TestFileToolPolicyUnavailable checks the text when the file policy cannot be
// obtained.
func TestFileToolPolicyUnavailable(t *testing.T) {
	agent := newRealFileAgent(t, peerstest.Handlers{
		GetFilePolicy: func(context.Context, *localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
			return nil, fmt.Errorf("the policy service failed")
		},
		ReportFileEvent: peerstest.FileEventAnswer(),
	})
	h := newFileHandlers(t, agent)

	source := filepath.Join(t.TempDir(), "report.txt")
	if err := os.WriteFile(source, []byte("content"), 0o600); err != nil {
		t.Fatalf("writing the source: %v", err)
	}
	_, err := h.SendFile(context.Background(), SendFileIn{To: "bob@hostB", Path: source})
	if err == nil {
		t.Fatal("SendFile succeeded without a policy")
	}
	if !strings.HasPrefix(err.Error(), "send_file failed: file policy unavailable:") ||
		!strings.Contains(err.Error(), "(code: invalid_argument)") {
		t.Errorf("error = %v, want the file policy unavailable text", err)
	}
}

// TestFileToolAfterClose checks that a closed agent reports not_registered.
func TestFileToolAfterClose(t *testing.T) {
	agent := newRealFileAgent(t, peerstest.Handlers{
		GetFilePolicy:   peerstest.FilePolicyAnswer(readyPolicy(t)),
		ReportFileEvent: peerstest.FileEventAnswer(),
	})
	h := newFileHandlers(t, agent)
	agent.Close()

	_, err := h.SendFile(context.Background(), SendFileIn{To: "bob@hostB", Path: "a.txt"})
	if err == nil || !strings.Contains(err.Error(), "(code: not_registered)") {
		t.Errorf("error = %v, want not_registered", err)
	}
}

// fileNoticeWriter records the messages written to it.
type fileNoticeWriter struct {
	mu    sync.Mutex
	msgs  []peers.Message
	wrote chan struct{}
}

func newFileNoticeWriter() *fileNoticeWriter {
	return &fileNoticeWriter{wrote: make(chan struct{}, 4)}
}

func (w *fileNoticeWriter) Write(_ context.Context, d peers.Message) peers.Outcome {
	w.mu.Lock()
	w.msgs = append(w.msgs, d)
	w.mu.Unlock()
	w.wrote <- struct{}{}
	return peers.Accepted
}

func (w *fileNoticeWriter) snapshot() []peers.Message {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]peers.Message(nil), w.msgs...)
}

// TestFileDeliveryWritesOnlyTheNotice checks that a file delivery between two
// agents writes exactly one notice into the receiving session, from peers file
// transfer, and nothing else.
func TestFileDeliveryWritesOnlyTheNotice(t *testing.T) {
	policy := readyPolicy(t)
	route := peerstest.NewFileRoute()
	path := peerstest.SocketPath(t)
	srv := peerstest.Start(t, path, peerstest.Handlers{
		Send:            route.Send,
		GetFilePolicy:   peerstest.FilePolicyAnswer(policy),
		ReportFileEvent: peerstest.FileEventAnswer(),
	})
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: path, Kind: localclient.KindUser},
	})

	senderClient := peers.NewClient(peers.ClientOptions{Connector: connector, Logger: writerTestLogger()})
	t.Cleanup(func() { _ = senderClient.Close() })
	receiverClient := peers.NewClient(peers.ClientOptions{Connector: connector, Logger: writerTestLogger()})
	t.Cleanup(func() { _ = receiverClient.Close() })

	sender, err := senderClient.Register(peers.AgentOptions{Name: "alice", StableID: "857-send"},
		peers.HandlerFunc(func(context.Context, peers.Message) peers.Outcome { return peers.Accepted }))
	if err != nil {
		t.Fatalf("Register sender: %v", err)
	}
	senderConn := runNextAgent(t, srv)
	if err := senderConn.Complete("id-a", "alice@hostA", true); err != nil {
		t.Fatalf("Complete sender: %v", err)
	}
	const (
		senderUnique   = "alice [aaaaaa]@1111111111111111111111111111111111111111111111111111111111111111"
		receiverUnique = "bob [bbbbbb]@2222222222222222222222222222222222222222222222222222222222222222"
	)
	route.Attach(senderConn, "id-a", senderUnique)

	writer := newFileNoticeWriter()
	spec := agentTypeSpec{
		name:         "file-test",
		timing:       registerAtStart,
		instructions: func(bool) string { return "" },
		newWriter: func(typeEnv, identity, *slog.Logger) deliveryWriter {
			return writer
		},
	}
	ctrl := &registrationController{
		log:    writerTestLogger(),
		client: receiverClient,
		st:     &statusStore{},
		topics: &sessionTopicList{compute: func(context.Context) adapter.DefaultTopicsResult {
			return adapter.DefaultTopicsResult{Settled: true}
		}},
		spec:     spec,
		onDemand: &onDemandConn{connector: connector},
	}
	ctrl.begin()
	t.Cleanup(ctrl.stop)
	ctrl.openRegistration(identity{name: "bob", stableID: "857-recv"})
	receiverConn := runNextAgent(t, srv)
	if err := receiverConn.Complete("id-b", "bob@hostB", true); err != nil {
		t.Fatalf("Complete receiver: %v", err)
	}
	route.Attach(receiverConn, "id-b", receiverUnique)

	var receiver *peers.Agent
	deadline := time.Now().Add(10 * time.Second)
	for {
		if a, ok := ctrl.FileAgent().(*peers.Agent); ok && a != nil {
			receiver = a
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the receiver's registration never opened")
		}
		time.Sleep(2 * time.Millisecond)
	}

	for _, a := range []*peers.Agent{sender, receiver} {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := a.WaitRegistered(ctx); err != nil {
			cancel()
			t.Fatalf("WaitRegistered: %v", err)
		}
		cancel()
	}

	source := filepath.Join(t.TempDir(), "report.txt")
	if err := os.WriteFile(source, []byte("the file's content"), 0o600); err != nil {
		t.Fatalf("writing the source: %v", err)
	}
	if _, err := sender.SendFile(context.Background(), receiverUnique, source, peers.FileOptions{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}

	select {
	case <-writer.wrote:
	case <-time.After(10 * time.Second):
		t.Fatal("the receiving session got no notice")
	}
	time.Sleep(100 * time.Millisecond)

	msgs := writer.snapshot()
	if len(msgs) != 1 {
		t.Fatalf("the receiving session got %d writes, want 1: %v", len(msgs), msgs)
	}
	if msgs[0].From != envelope.FileNoticeSender {
		t.Errorf("notice from = %q, want %q", msgs[0].From, envelope.FileNoticeSender)
	}
	if !strings.Contains(msgs[0].Text, "file transfer:") {
		t.Errorf("notice text = %q, want a file-transfer notice", msgs[0].Text)
	}
	if !strings.Contains(msgs[0].Text, "accept_file and decline_file") {
		t.Errorf("notice text = %q, want the adapter's tools phrase", msgs[0].Text)
	}
	if strings.Contains(msgs[0].Text, "the file's content") {
		t.Error("the notice carries file content")
	}
}

// TestFileToolBeforeRegistration checks that a file tool before the
// registration behaves as the other tools that need the agent identity.
func TestFileToolBeforeRegistration(t *testing.T) {
	h := &handlers{}
	_, err := h.SendFile(context.Background(), SendFileIn{To: "bob@hostB", Path: "a.txt"})
	if err == nil {
		t.Fatal("SendFile succeeded without a registration")
	}
	if !strings.Contains(err.Error(), "send_file failed") || !strings.Contains(err.Error(), "(code: internal)") {
		t.Errorf("error = %v", err)
	}
}
