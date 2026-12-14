package transfertest

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

func connectTestClient(t *testing.T, handlers peerstest.Handlers) localpb.LocalClient {
	t.Helper()
	sock := peerstest.SocketPath(t)
	peerstest.Start(t, sock, handlers)
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := connector.Connect(ctx)
	if err != nil {
		t.Fatalf("connecting to the test server: %v", err)
	}
	t.Cleanup(func() { _ = conn.CC.Close() })
	return conn.Client
}

func TestStreamAgainstPeerstest(t *testing.T) {
	client := connectTestClient(t, peerstest.Handlers{Transfer: peerstest.TransferSplice()})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	const offerID = "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47"

	type openResult struct {
		stream *Stream
		path   localpb.TransferPath
		err    error
	}
	senderCh := make(chan openResult, 1)
	go func() {
		st, path, err := Open(ctx, client, "agent-s", offerID, "peer-r")
		senderCh <- openResult{st, path, err}
	}()
	receiver, receiverPath, err := Open(ctx, client, "agent-r", offerID, "peer-s")
	if err != nil {
		t.Fatalf("opening the receiver's stream: %v", err)
	}
	sender := <-senderCh
	if sender.err != nil {
		t.Fatalf("opening the sender's stream: %v", sender.err)
	}
	if receiverPath != localpb.TransferPath_TRANSFER_PATH_LOCAL || sender.path != localpb.TransferPath_TRANSFER_PATH_LOCAL {
		t.Errorf("opened paths = %v and %v, want TRANSFER_PATH_LOCAL", receiverPath, sender.path)
	}

	toReceiver := []byte("the sender's record")
	if err := sender.stream.Send(toReceiver); err != nil {
		t.Fatalf("sender Send: %v", err)
	}
	got, err := receiver.Recv()
	if err != nil {
		t.Fatalf("receiver Recv: %v", err)
	}
	if !bytes.Equal(got, toReceiver) {
		t.Errorf("receiver got %q, want %q", got, toReceiver)
	}

	toSender := []byte("the receiver's record")
	if err := receiver.Send(toSender); err != nil {
		t.Fatalf("receiver Send: %v", err)
	}
	got, err = sender.stream.Recv()
	if err != nil {
		t.Fatalf("sender Recv: %v", err)
	}
	if !bytes.Equal(got, toSender) {
		t.Errorf("sender got %q, want %q", got, toSender)
	}

	if err := sender.stream.Close(); err != nil {
		t.Fatalf("sender Close: %v", err)
	}
	if err := receiver.Close(); err != nil {
		t.Fatalf("receiver Close: %v", err)
	}
}

func TestOpenRefusesUnimplementedTransfer(t *testing.T) {
	client := connectTestClient(t, peerstest.Handlers{})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, _, err := Open(ctx, client, "agent-s", "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47", "peer-r"); err == nil {
		t.Error("Open succeeded against a server that implements no Transfer RPC")
	}
}
