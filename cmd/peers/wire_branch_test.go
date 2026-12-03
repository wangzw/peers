package main

import (
	"context"
	"testing"

	"github.com/wangzw/peers/internal/testkit/fakelocal"
)

// TestRealDepsPeerNames checks that the completion dep returns the paired
// Broker's alias through PeerNames.
func TestRealDepsPeerNames(t *testing.T) {
	path := fakelocal.SocketPath(t)
	fakelocal.Start(t, path, fakelocal.Handlers{
		ListBrokers: fakelocal.ListBrokersAnswer(fakelocal.ListedBroker{Alias: "hostB", IsPeer: true}),
	})
	previous := findBroker
	findBroker = fakelocal.Selector(path)
	t.Cleanup(func() { findBroker = previous })

	d := realDeps("v")
	names, err := d.peerNames(context.Background())
	if err != nil {
		t.Fatalf("peerNames: %v", err)
	}
	if len(names) != 1 || names[0] != "hostB" {
		t.Errorf("peerNames = %q, want the paired alias hostB", names)
	}
}
