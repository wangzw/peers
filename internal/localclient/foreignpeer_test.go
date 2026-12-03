package localclient

import (
	"context"
	"net"
	"os"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/testkit/fakelocal"
)

// TestDialRefusesForeignPeer checks that Dial refuses a Broker socket taken
// over by another account before Hello is sent.
func TestDialRefusesForeignPeer(t *testing.T) {
	path := fakelocal.SocketPath(t)
	srv := fakelocal.Start(t, path, fakelocal.Handlers{})

	old := peerUID
	peerUID = func(net.Conn) (uint32, error) { return uint32(os.Geteuid()) + 1, nil }
	t.Cleanup(func() { peerUID = old })

	cc, client, err := Dial(Target{Path: path, Kind: KindUser})
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = cc.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	if _, err := Hello(ctx, client); err == nil {
		t.Fatal("Hello connected to a Broker socket served by another account")
	} else if !strings.Contains(err.Error(), "served by uid") {
		t.Errorf("Hello error = %q, want it to name the peer uid", err)
	}
	for _, c := range srv.Calls() {
		if c.Method == "Hello" {
			t.Fatal("the fake Broker received Hello over a connection served by another account")
		}
	}
}
