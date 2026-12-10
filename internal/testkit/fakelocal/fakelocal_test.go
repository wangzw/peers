package fakelocal

import (
	"context"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// TestSelector checks that Selector connects to a fake Local server.
func TestSelector(t *testing.T) {
	t.Parallel()
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{})

	gotPath, dial, err := Selector(path)(context.Background())
	if err != nil {
		t.Fatalf("Selector: %v", err)
	}
	if gotPath != path {
		t.Fatalf("Selector path = %q, want %q", gotPath, path)
	}
	cc, client, err := dial()
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := client.Hello(ctx, &localpb.HelloRequest{})
	if err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if got := resp.GetProtocolVersion(); got != localpb.ProtocolVersion {
		t.Fatalf("Hello protocol version = %d, want %d", got, localpb.ProtocolVersion)
	}
}
