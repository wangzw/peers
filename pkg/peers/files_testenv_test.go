//go:build peers_testenv

package peers

import (
	"context"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/internal/transfer"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// closePhaseRecorder records the file events that arrive once the receiver's
// close has begun. It can hold the report goroutine on the offered event, so a
// later report stays queued until the close.
type closePhaseRecorder struct {
	mu      sync.Mutex
	closing bool
	after   int
	accept  func(string)
	hold    chan struct{}
}

func (h *closePhaseRecorder) Deliver(context.Context, Message) Outcome { return Accepted }

func (h *closePhaseRecorder) HandleFile(_ context.Context, e FileEvent) {
	h.mu.Lock()
	if h.closing {
		h.after++
	}
	accept := h.accept
	hold := h.hold
	h.mu.Unlock()
	if e.Kind == FileOffered && accept != nil {
		go accept(e.Transfer.OfferID)
		if hold != nil {
			<-hold
		}
	}
}

func (h *closePhaseRecorder) markClosing() {
	h.mu.Lock()
	h.closing = true
	h.mu.Unlock()
}

func (h *closePhaseRecorder) setHold(c chan struct{}) {
	h.mu.Lock()
	h.hold = c
	h.mu.Unlock()
}

func (h *closePhaseRecorder) afterClose() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.after
}

// newCloseTestAgents starts a sender and a receiver over one test server.
func newCloseTestAgents(t *testing.T) (sender, receiver *Agent, senderEvents *eventRecorder, receiverEvents *closePhaseRecorder) {
	t.Helper()
	path := peerstest.SocketPath(t)
	route := peerstest.NewFileRoute()
	policy := peerstest.DefaultFilePolicy()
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

	senderEvents = newEventRecorder()
	sender = register(t, c, AgentOptions{Name: "alice", StableID: "sdk-sender"}, senderEvents)
	senderConn := nextAgent(t, s)
	if err := senderConn.CompleteAt("id-a", sdkSenderUnique, true); err != nil {
		t.Fatalf("Complete sender: %v", err)
	}
	route.Attach(senderConn, "id-a", sdkSenderUnique)
	waitRegisteredNow(t, sender)

	receiverEvents = &closePhaseRecorder{}
	receiver = register(t, c, AgentOptions{Name: "bob", StableID: "sdk-receiver"}, receiverEvents)
	receiverEvents.accept = func(offerID string) {
		_, _ = receiver.AcceptFile(context.Background(), offerID)
	}
	receiverConn := nextAgent(t, s)
	if err := receiverConn.CompleteAt("id-b", sdkReceiverUnique, true); err != nil {
		t.Fatalf("Complete receiver: %v", err)
	}
	route.Attach(receiverConn, "id-b", sdkReceiverUnique)
	waitRegisteredNow(t, receiver)
	return sender, receiver, senderEvents, receiverEvents
}

// waitSenderReports waits until the sender reports one of the wanted kinds.
func waitSenderReports(t *testing.T, events *eventRecorder, want ...FileEventKind) {
	t.Helper()
	for {
		ev := events.next(t)
		for _, k := range want {
			if ev.Kind == k {
				return
			}
		}
		switch ev.Kind {
		case FileCancelled, FileFailed:
			t.Fatalf("the sender reported %v, want %v", ev.Kind, want)
		}
	}
}

// waitEngineClosing waits until the receiver's engine has begun closing.
func waitEngineClosing(t *testing.T, a *Agent) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !transfer.EngineClosingForTest(a.engine) {
		if time.Now().After(deadline) {
			t.Fatal("the receiver's engine did not begin closing")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestSDKCloseDuringPublicationSendsCompleted(t *testing.T) {
	sender, receiver, senderEvents, receiverEvents := newCloseTestAgents(t)

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	transfer.BlockPublicationForTest(func() {
		once.Do(func() { close(entered) })
		<-release
	})
	t.Cleanup(func() { transfer.BlockPublicationForTest(nil) })

	if _, err := sender.SendFile(context.Background(), sdkReceiverUnique, writeSDKFile(t, 64), FileOptions{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the receiver did not start publishing")
	}

	receiverEvents.markClosing()
	closed := make(chan struct{})
	go func() {
		receiver.Close()
		close(closed)
	}()
	waitEngineClosing(t, receiver)
	close(release)
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the receiver's Close did not return")
	}

	waitSenderReports(t, senderEvents, FileCompleted)
	if got := receiverEvents.afterClose(); got != 0 {
		t.Errorf("the receiver's handler ran %d times after its close began", got)
	}
}

func TestSDKQueuedReportDroppedAtClose(t *testing.T) {
	sender, receiver, senderEvents, receiverEvents := newCloseTestAgents(t)

	holdOffered := make(chan struct{})
	receiverEvents.setHold(holdOffered)

	if _, err := sender.SendFile(context.Background(), sdkReceiverUnique, writeSDKFile(t, 64), FileOptions{}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	// The publication completes while the report goroutine still holds the
	// offered event, so the received report waits in the queue.
	waitSenderReports(t, senderEvents, FileCompleted)

	receiverEvents.markClosing()
	closed := make(chan struct{})
	go func() {
		receiver.Close()
		close(closed)
	}()
	waitEngineClosing(t, receiver)
	close(holdOffered)
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the receiver's Close did not return")
	}

	if got := receiverEvents.afterClose(); got != 0 {
		t.Errorf("the receiver's handler ran %d times after its close began", got)
	}
}
