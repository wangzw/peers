//go:build peers_testenv

package broker

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// runHold starts holdSessionMemory in a goroutine and returns a channel closed
// when it returns.
func runHold(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		holdSessionMemory(ctx)
		close(done)
	}()
	return done
}

// TestHoldSessionMemoryWaitsUntilFileRemoved checks that a named existing file
// holds the call until the file is removed.
func TestHoldSessionMemoryWaitsUntilFileRemoved(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hold")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("write hold file: %v", err)
	}
	t.Setenv(testHoldSessionMemoryEnv, path)

	done := runHold(context.Background())
	select {
	case <-done:
		t.Fatal("holdSessionMemory returned while its file existed")
	case <-time.After(50 * time.Millisecond):
	}

	if err := os.Remove(path); err != nil {
		t.Fatalf("remove hold file: %v", err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("holdSessionMemory did not return after its file was removed")
	}
}

// TestHoldSessionMemoryReturnsAtOnce checks that an unset variable, a missing
// path and a directory path do not hold.
func TestHoldSessionMemoryReturnsAtOnce(t *testing.T) {
	t.Run("unset", func(t *testing.T) {
		t.Setenv(testHoldSessionMemoryEnv, "")
		waitHoldReturns(t, context.Background(), "unset variable")
	})

	t.Run("missing path", func(t *testing.T) {
		t.Setenv(testHoldSessionMemoryEnv, filepath.Join(t.TempDir(), "missing"))
		waitHoldReturns(t, context.Background(), "missing path")
	})

	t.Run("directory path", func(t *testing.T) {
		t.Setenv(testHoldSessionMemoryEnv, t.TempDir())
		waitHoldReturns(t, context.Background(), "directory path")
	})

	t.Run("missing path then existing file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "hold")
		t.Setenv(testHoldSessionMemoryEnv, path)
		waitHoldReturns(t, context.Background(), "missing path at first call")

		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatalf("write hold file: %v", err)
		}
		done := runHold(context.Background())
		select {
		case <-done:
			t.Fatal("a later call did not read the variable again and hold on the created file")
		case <-time.After(50 * time.Millisecond):
		}
		if err := os.Remove(path); err != nil {
			t.Fatalf("remove hold file: %v", err)
		}
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("holdSessionMemory did not return after its file was removed")
		}
	})
}

// TestHoldSessionMemoryReturnsWhenContextEnds checks that a held call returns
// when its context is cancelled while the file still exists.
func TestHoldSessionMemoryReturnsWhenContextEnds(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hold")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("write hold file: %v", err)
	}
	t.Setenv(testHoldSessionMemoryEnv, path)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runHold(ctx)
	select {
	case <-done:
		t.Fatal("holdSessionMemory returned before its context ended")
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("holdSessionMemory did not return after its context ended")
	}
}

// waitHoldReturns checks that a hold call that should not wait returns
// promptly.
func waitHoldReturns(t *testing.T, ctx context.Context, what string) {
	t.Helper()
	done := runHold(ctx)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("holdSessionMemory blocked for %s", what)
	}
}
