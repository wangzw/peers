//go:build linux

package ptytest

import (
	"bufio"
	"testing"
	"time"

	"golang.org/x/term"
)

// TestOpenPassesALine checks that the slave of the returned pair is a terminal
// and that a line written to the master arrives at the slave.
func TestOpenPassesALine(t *testing.T) {
	master, slave, err := Open()
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	t.Cleanup(func() {
		_ = master.Close()
		_ = slave.Close()
	})

	if _, err := master.Write([]byte("hello, terminal\n")); err != nil {
		t.Fatalf("write to the master: %v", err)
	}

	lines := make(chan string, 1)
	errs := make(chan error, 1)
	go func() {
		line, err := bufio.NewReader(slave).ReadString('\n')
		if err != nil {
			errs <- err
			return
		}
		lines <- line
	}()

	select {
	case got := <-lines:
		if got != "hello, terminal\n" {
			t.Fatalf("slave read %q, want %q", got, "hello, terminal\n")
		}
	case err := <-errs:
		t.Fatalf("read from the slave: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the line from the slave")
	}

	if !term.IsTerminal(int(slave.Fd())) {
		t.Fatal("term.IsTerminal(the slave) = false, want true")
	}
}
