//go:build peers_testenv

package main

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
)

type openDirResult struct {
	sel  termcmd.Selector
	done func()
	err  error
}

// TestOpenDirWaitsForTestDirHold checks that openDir in a peers_testenv build
// holds the directory and waits until the path PEERS_TEST_DIR_HOLD names
// exists before returning its selector.
func TestOpenDirWaitsForTestDirHold(t *testing.T) {
	p := filepath.Join(t.TempDir(), "persist")
	if _, err := broker.InitDir(p, "hold-test"); err != nil {
		t.Fatalf("InitDir: %v", err)
	}
	hold := filepath.Join(t.TempDir(), "hold")
	t.Setenv("PEERS_TEST_DIR_HOLD", hold)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan openDirResult, 1)
	real := realDeps("test")
	go func() {
		sel, done, err := real.openDir(ctx, p, io.Discard)
		result <- openDirResult{sel: sel, done: done, err: err}
	}()

	select {
	case r := <-result:
		if r.done != nil {
			r.done()
		}
		t.Fatalf("openDir returned before the hold path existed: err=%v", r.err)
	case <-time.After(100 * time.Millisecond):
	}

	if err := os.WriteFile(hold, []byte("continue"), 0o600); err != nil {
		t.Fatalf("creating the hold path: %v", err)
	}
	select {
	case r := <-result:
		if r.err != nil {
			t.Fatalf("openDir: %v", r.err)
		}
		if r.done == nil {
			t.Fatal("openDir returned a nil done")
		}
		defer r.done()
		if r.sel == nil {
			t.Fatal("openDir returned a nil selector")
		}
		path, dial, err := r.sel(context.Background())
		if err != nil {
			t.Fatalf("selector: %v", err)
		}
		if path != p {
			t.Errorf("selector socket path = %q, want %q", path, p)
		}
		if dial == nil {
			t.Error("selector returned a nil dialer")
		}
	case <-time.After(5 * time.Second):
		cancel()
		r := <-result
		if r.done != nil {
			r.done()
		}
		t.Fatal("openDir did not return after the hold path appeared")
	}
}
