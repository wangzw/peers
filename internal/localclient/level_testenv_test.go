//go:build peers_testenv

package localclient

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/testkit/fakelocal"
)

// TestFindAtLevelReportsDeadTestSocket reports a dead test socket as an error at
// the user level.
func TestFindAtLevelReportsDeadTestSocket(t *testing.T) {
	missing := filepath.Join(shortTempDir(t), "absent.sock")
	t.Setenv("PEERS_TEST_SOCKET", missing)
	s := &selector{}
	_, _, err := s.findAtLevel(context.Background(), false)
	if err == nil || !strings.Contains(err.Error(), "PEERS_TEST_SOCKET") {
		t.Fatalf("findAtLevel error = %v, want it to name PEERS_TEST_SOCKET", err)
	}
}

// TestFindForLevelReturnsDialer selects a live test socket and opens a
// connection to it.
func TestFindForLevelReturnsDialer(t *testing.T) {
	path := fakelocal.SocketPath(t)
	fakelocal.Start(t, path, fakelocal.Handlers{})
	t.Setenv("PEERS_TEST_SOCKET", path)

	target, err := FindForLevel(context.Background(), false, true)
	if err != nil {
		t.Fatalf("FindForLevel: %v", err)
	}
	if target.Path != path {
		t.Fatalf("path = %q, want %q", target.Path, path)
	}
	cc, client, err := Dial(target)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	if client == nil {
		t.Fatal("Dial returned no client")
	}
	_ = cc.Close()
}
