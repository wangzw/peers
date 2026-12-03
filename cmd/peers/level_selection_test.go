package main

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/wangzw/peers/internal/testkit/fakelocal"
)

// rpcHits counts the RPCs the fake Broker received, keyed by method; the fake
// serves on its own goroutine, so a mutex guards the counters.
type rpcHits struct {
	mu      sync.Mutex
	methods map[string]int
}

func (h *rpcHits) add(method string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.methods[method]++
}

func (h *rpcHits) count(method string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.methods[method]
}

func startAccountSelection(t *testing.T) (*rpcHits, *app, *bytes.Buffer) {
	t.Helper()

	hits := &rpcHits{methods: make(map[string]int)}
	path := fakelocal.SocketPath(t)
	fakelocal.Start(t, path, fakelocal.RecordingHandlers(hits.add))

	original := findBroker
	t.Cleanup(func() { findBroker = original })
	findBroker = fakelocal.Selector(path)

	stderr := new(bytes.Buffer)
	a := &app{
		stdin:   strings.NewReader(""),
		stdout:  new(bytes.Buffer),
		stderr:  stderr,
		version: "v0.0.0-test",
		deps:    realDeps("v0.0.0-test"),
	}
	return hits, a, stderr
}

func assertAccountRouting(t *testing.T, a *app, hits *rpcHits, args []string, method string, stderr *bytes.Buffer) {
	t.Helper()

	before := hits.count(method)
	if got := a.run(context.Background(), args); got != exitOK {
		t.Fatalf("%v = %d, want %d (stderr %q)", args, got, exitOK, stderr.String())
	}
	if got := hits.count(method) - before; got != 1 {
		t.Fatalf("%v reached the selected Broker %d times, want 1", args, got)
	}
}

// TestStatusUsesTheAccountSelector checks that service status reaches the
// Broker the account selector picks.
func TestStatusUsesTheAccountSelector(t *testing.T) {
	hits, a, stderr := startAccountSelection(t)
	assertAccountRouting(t, a, hits, []string{"service", "status"}, "Status", stderr)
}

// TestAuditUsesTheAccountSelector checks that service audit reaches the Broker
// the account selector picks.
func TestAuditUsesTheAccountSelector(t *testing.T) {
	hits, a, stderr := startAccountSelection(t)
	assertAccountRouting(t, a, hits, []string{"service", "audit"}, "Audit", stderr)
}

// TestOnlineUsesTheAccountSelector checks that service online reaches the
// Broker the account selector picks.
func TestOnlineUsesTheAccountSelector(t *testing.T) {
	hits, a, stderr := startAccountSelection(t)
	assertAccountRouting(t, a, hits, []string{"service", "online"}, "SetConfig", stderr)
}

// TestOfflineUsesTheAccountSelector checks that service offline reaches the
// Broker the account selector picks.
func TestOfflineUsesTheAccountSelector(t *testing.T) {
	hits, a, stderr := startAccountSelection(t)
	assertAccountRouting(t, a, hits, []string{"service", "offline"}, "SetConfig", stderr)
}
