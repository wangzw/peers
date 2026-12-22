//go:build !peers_testenv

package main

import (
	"context"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
)

// TestDirHoldIgnoredInReleaseBuild checks that a release build reads no
// PEERS_TEST_DIR_HOLD variable and waits for no path it names.
func TestDirHoldIgnoredInReleaseBuild(t *testing.T) {
	t.Setenv("PEERS_TEST_DIR_HOLD", filepath.Join(t.TempDir(), "missing"))

	done := make(chan error, 1)
	go func() { done <- waitDirHold(context.Background()) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("waitDirHold: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("waitDirHold waited in a release build")
	}

	p := filepath.Join(t.TempDir(), "persist")
	if _, err := broker.InitDir(p, "release-hold"); err != nil {
		t.Fatalf("InitDir: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type result struct {
		sel  termcmd.Selector
		done func()
		err  error
	}
	results := make(chan result, 1)
	real := realDeps("test")
	go func() {
		sel, openDone, err := real.openDir(ctx, p, io.Discard)
		results <- result{sel: sel, done: openDone, err: err}
	}()
	select {
	case r := <-results:
		if r.err != nil {
			t.Fatalf("openDir: %v", r.err)
		}
		if r.done == nil {
			t.Fatal("openDir returned a nil done")
		}
		defer r.done()
		path, dial, err := r.sel(ctx)
		if err != nil {
			t.Fatalf("selector: %v", err)
		}
		if path != p {
			t.Errorf("selector socket path = %q, want %q", path, p)
		}
		if dial == nil {
			t.Error("selector returned a nil dialer")
		}
	case <-time.After(2 * time.Second):
		cancel()
		r := <-results
		if r.done != nil {
			r.done()
		}
		t.Fatal("openDir waited for PEERS_TEST_DIR_HOLD in a release build")
	}
}
