package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/mcpserver/termcmd"
)

// TestAddDirFlag checks that addDirFlag registers --dir with the shared help
// text and stores its value.
func TestAddDirFlag(t *testing.T) {
	var dir string
	cmd := &cobra.Command{Use: "x", RunE: func(*cobra.Command, []string) error { return nil }}
	addDirFlag(cmd, &dir)
	flag := cmd.Flags().Lookup("dir")
	if flag == nil {
		t.Fatal("addDirFlag did not register --dir")
	}
	if flag.Usage != dirFlagHelp {
		t.Errorf("--dir usage = %q, want %q", flag.Usage, dirFlagHelp)
	}
	if err := cmd.ParseFlags([]string{"--dir", "/abs/persist"}); err != nil {
		t.Fatalf("parse --dir: %v", err)
	}
	if dir != "/abs/persist" {
		t.Errorf("--dir value = %q, want /abs/persist", dir)
	}
}

// TestSelectorEmptyDirUsesFindBroker checks that an empty dir returns
// deps.findBroker and a done that does nothing without calling openDir.
func TestSelectorEmptyDirUsesFindBroker(t *testing.T) {
	sentinel := termcmd.Selector(func(context.Context) (string, termcmd.Dialer, error) {
		return "sentinel.sock", nil, nil
	})
	called := false
	a := &app{
		stdout: io.Discard,
		stderr: io.Discard,
		deps: deps{
			findBroker: sentinel,
			openDir: func(context.Context, string, io.Writer) (termcmd.Selector, func(), error) {
				called = true
				return nil, nil, errors.New("openDir was called for an empty dir")
			},
		},
	}
	sel, done, err := a.selector(context.Background(), "")
	if err != nil {
		t.Fatalf("selector: %v", err)
	}
	if called {
		t.Fatal("selector called openDir for an empty dir")
	}
	if done == nil {
		t.Fatal("selector returned a nil done")
	}
	path, _, err := sel(context.Background())
	if err != nil || path != "sentinel.sock" {
		t.Fatalf("selector path = %q, err %v, want sentinel.sock", path, err)
	}
	done()
}

// TestSelectorRelativeDirIsUsageError checks that a relative dir is a usage
// error naming --dir and openDir is not called.
func TestSelectorRelativeDirIsUsageError(t *testing.T) {
	called := false
	a := &app{
		stdout: io.Discard,
		stderr: io.Discard,
		deps: deps{
			openDir: func(context.Context, string, io.Writer) (termcmd.Selector, func(), error) {
				called = true
				return nil, nil, nil
			},
		},
	}
	sel, done, err := a.selector(context.Background(), filepath.Join("relative", "persist"))
	if err == nil {
		t.Fatal("selector accepted a relative dir")
	}
	if sel != nil || done != nil {
		t.Error("selector returned a non-nil selector or done with an error")
	}
	if called {
		t.Fatal("selector called openDir for a relative dir")
	}
	var exit *exitError
	if !errors.As(err, &exit) || exit.code != exitUsage {
		t.Fatalf("error = %v, want a usage exit error", err)
	}
	if !strings.Contains(err.Error(), "--dir") || !strings.Contains(err.Error(), "must be an absolute path") {
		t.Errorf("error = %q, want it to name --dir and the absolute-path rule", err)
	}
}

// TestSelectorAbsoluteDirCallsOpenDir checks that an absolute dir reaches
// openDir with the command's stderr, and that its selector and done pass back.
func TestSelectorAbsoluteDirCallsOpenDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "persist")
	sentinel := termcmd.Selector(func(context.Context) (string, termcmd.Dialer, error) {
		return dir, nil, nil
	})
	stderr := new(bytes.Buffer)
	var gotDir string
	var gotStderr io.Writer
	doneCalled := false
	a := &app{
		stdout: io.Discard,
		stderr: stderr,
		deps: deps{
			openDir: func(_ context.Context, d string, w io.Writer) (termcmd.Selector, func(), error) {
				gotDir, gotStderr = d, w
				return sentinel, func() { doneCalled = true }, nil
			},
		},
	}
	sel, done, err := a.selector(context.Background(), dir)
	if err != nil {
		t.Fatalf("selector: %v", err)
	}
	if gotDir != dir {
		t.Errorf("openDir dir = %q, want %q", gotDir, dir)
	}
	if gotStderr != stderr {
		t.Errorf("openDir stderr = %T, want a.stderr", gotStderr)
	}
	path, _, err := sel(context.Background())
	if err != nil || path != dir {
		t.Fatalf("selector path = %q, err %v, want %q", path, err, dir)
	}
	done()
	if !doneCalled {
		t.Fatal("done did not call openDir's done")
	}
}

// TestSelectorReturnsOpenDirError checks that openDir's error is returned.
func TestSelectorReturnsOpenDirError(t *testing.T) {
	want := errors.New("the persistence directory /abs/persist is in use by another process")
	a := &app{
		stderr: io.Discard,
		deps: deps{
			openDir: func(context.Context, string, io.Writer) (termcmd.Selector, func(), error) {
				return nil, nil, want
			},
		},
	}
	_, _, err := a.selector(context.Background(), filepath.Join(t.TempDir(), "persist"))
	if !errors.Is(err, want) {
		t.Fatalf("selector error = %v, want %v", err, want)
	}
}
