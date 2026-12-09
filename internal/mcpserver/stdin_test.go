package mcpserver

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// rawPipe returns the ends of a pipe whose read end is a blocking descriptor,
// as the process inherits its standard input, not the non-blocking kind
// os.Pipe returns. The caller closes the ends it owns.
func rawPipe(t *testing.T) (r, w *os.File) {
	t.Helper()
	var fds [2]int
	if err := unix.Pipe(fds[:]); err != nil {
		t.Fatalf("creating a pipe: %v", err)
	}
	return os.NewFile(uintptr(fds[0]), "stdin"), os.NewFile(uintptr(fds[1]), "stdin-write")
}

// rawSocketpair returns the ends of a blocking stream socket pair.
func rawSocketpair(t *testing.T) (r, w *os.File) {
	t.Helper()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("creating a socket pair: %v", err)
	}
	return os.NewFile(uintptr(fds[0]), "stdin"), os.NewFile(uintptr(fds[1]), "stdin-write")
}

// held keeps a file alive for the rest of the process. A file made over a
// descriptor that another file already wraps must not be finalized, or its
// finalizer would close a number the test has since reused.
var held []*os.File

func hold(f *os.File) { held = append(held, f) }

// flagsOf returns the descriptor status flags of f.
func flagsOf(t *testing.T, f *os.File) int {
	t.Helper()
	flags, err := unix.FcntlInt(f.Fd(), unix.F_GETFL, 0)
	if err != nil {
		t.Fatalf("reading the descriptor flags: %v", err)
	}
	return flags
}

// cleanupFiles closes the peer and the file the test read through, and keeps
// the original file alive so its finalizer cannot close the descriptor twice.
func cleanupFiles(f, peer, got *os.File) func() {
	return func() {
		if got != nil {
			_ = got.Close()
		}
		if peer != nil {
			_ = peer.Close()
		}
		hold(f)
	}
}

// TestPollableFilePipe checks that a blocking pipe is handed to the runtime
// poller: the returned file accepts a read deadline and carries O_NONBLOCK,
// while the reads and the end of input stay as they were. Darwin converts no
// named pipe, so there the file is returned unchanged.
func TestPollableFilePipe(t *testing.T) {
	f, w := rawPipe(t)
	var got *os.File
	t.Cleanup(func() {
		if got == nil {
			hold(f)
			_ = w.Close()
			return
		}
		cleanupFiles(f, w, got)()
	})
	if err := f.SetReadDeadline(time.Now().Add(time.Hour)); !errors.Is(err, os.ErrNoDeadline) {
		t.Fatalf("a blocking pipe's SetReadDeadline = %v, want os.ErrNoDeadline", err)
	}

	var err error
	got, err = pollableFile(f)
	if err != nil {
		t.Fatalf("pollableFile: %v", err)
	}
	if runtime.GOOS == "darwin" {
		if got != f {
			t.Fatalf("pollableFile converted a pipe on darwin")
		}
		if flags := flagsOf(t, f); flags&unix.O_NONBLOCK != 0 {
			t.Fatalf("descriptor flags = %#o, want O_NONBLOCK clear", flags)
		}
		return
	}
	if err := got.SetReadDeadline(time.Now().Add(time.Hour)); err != nil {
		t.Fatalf("the read end pollableFile returns rejects a read deadline: %v", err)
	}
	if err := got.SetReadDeadline(time.Time{}); err != nil {
		t.Fatalf("clearing the read deadline: %v", err)
	}
	if flags := flagsOf(t, got); flags&unix.O_NONBLOCK == 0 {
		t.Fatalf("descriptor flags = %#o, want O_NONBLOCK set", flags)
	}

	if _, err := w.Write([]byte("hello")); err != nil {
		t.Fatalf("writing to the pipe: %v", err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(got, buf); err != nil {
		t.Fatalf("reading through the pollable file: %v", err)
	}
	if string(buf) != "hello" {
		t.Fatalf("read %q, want %q", buf, "hello")
	}

	if err := w.Close(); err != nil {
		t.Fatalf("closing the write end: %v", err)
	}
	if n, err := got.Read(buf); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("read after the write end closed = %d, %v; want 0, EOF", n, err)
	}
}

// TestPollableFileSocket checks that a socket is taken over like a pipe, and
// that reads and the end of input survive the conversion.
func TestPollableFileSocket(t *testing.T) {
	f, w := rawSocketpair(t)
	var got *os.File
	t.Cleanup(func() {
		if got == nil {
			hold(f)
			_ = w.Close()
			return
		}
		cleanupFiles(f, w, got)()
	})
	if err := f.SetReadDeadline(time.Now().Add(time.Hour)); !errors.Is(err, os.ErrNoDeadline) {
		t.Fatalf("a blocking socket's SetReadDeadline = %v, want os.ErrNoDeadline", err)
	}

	var err error
	got, err = pollableFile(f)
	if err != nil {
		t.Fatalf("pollableFile: %v", err)
	}
	if err := got.SetReadDeadline(time.Now().Add(time.Hour)); err != nil {
		t.Fatalf("the read end pollableFile returns rejects a read deadline: %v", err)
	}
	if err := got.SetReadDeadline(time.Time{}); err != nil {
		t.Fatalf("clearing the read deadline: %v", err)
	}
	if flags := flagsOf(t, got); flags&unix.O_NONBLOCK == 0 {
		t.Fatalf("descriptor flags = %#o, want O_NONBLOCK set", flags)
	}

	if _, err := w.Write([]byte("hello")); err != nil {
		t.Fatalf("writing to the socket: %v", err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(got, buf); err != nil {
		t.Fatalf("reading through the pollable file: %v", err)
	}
	if string(buf) != "hello" {
		t.Fatalf("read %q, want %q", buf, "hello")
	}

	if err := w.Close(); err != nil {
		t.Fatalf("closing the peer socket: %v", err)
	}
	if n, err := got.Read(buf); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("read after the peer closed = %d, %v; want 0, EOF", n, err)
	}
}

// TestPollableFileRegularFile checks that a regular file is left as it is: the
// same file, still blocking, read as before.
func TestPollableFileRegularFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input")
	if err := os.WriteFile(path, []byte("content"), 0o600); err != nil {
		t.Fatalf("writing the input file: %v", err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("opening the input file: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })

	got, err := pollableFile(f)
	if err != nil {
		t.Fatalf("pollableFile: %v", err)
	}
	if got != f {
		t.Fatalf("pollableFile replaced a regular file")
	}
	if flags := flagsOf(t, f); flags&unix.O_NONBLOCK != 0 {
		t.Fatalf("descriptor flags = %#o, want O_NONBLOCK clear", flags)
	}
	data, err := io.ReadAll(got)
	if err != nil {
		t.Fatalf("reading the regular file: %v", err)
	}
	if string(data) != "content" {
		t.Fatalf("read %q, want %q", data, "content")
	}
}

// TestPollableFileDevNull checks that a character device is left as it is.
func TestPollableFileDevNull(t *testing.T) {
	f, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatalf("opening %s: %v", os.DevNull, err)
	}
	t.Cleanup(func() { _ = f.Close() })

	got, err := pollableFile(f)
	if err != nil {
		t.Fatalf("pollableFile: %v", err)
	}
	if got != f {
		t.Fatalf("pollableFile replaced a character device")
	}
	if flags := flagsOf(t, f); flags&unix.O_NONBLOCK != 0 {
		t.Fatalf("descriptor flags = %#o, want O_NONBLOCK clear", flags)
	}
	var buf [1]byte
	if n, err := got.Read(buf[:]); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("read from %s = %d, %v; want 0, EOF", os.DevNull, n, err)
	}
}

// TestPollableFileAlreadyPollable checks a descriptor that was non-blocking
// before it was wrapped, as os.Stdin is when the process starts with O_NONBLOCK
// set: it is already served by the poller and must be returned as it is, not
// wrapped a second time into a file the poller refuses.
func TestPollableFileAlreadyPollable(t *testing.T) {
	var fds [2]int
	if err := unix.Pipe(fds[:]); err != nil {
		t.Fatalf("creating a pipe: %v", err)
	}
	if err := unix.SetNonblock(fds[0], true); err != nil {
		t.Fatalf("making the read end non-blocking: %v", err)
	}
	f := os.NewFile(uintptr(fds[0]), "stdin")
	w := os.NewFile(uintptr(fds[1]), "stdin-write")
	var got *os.File
	t.Cleanup(func() {
		if got != nil {
			_ = got.Close()
		}
		_ = w.Close()
		hold(f)
	})
	if err := f.SetReadDeadline(time.Time{}); err != nil {
		t.Fatalf("a descriptor made non-blocking before NewFile did not join the poller: %v", err)
	}

	var err error
	got, err = pollableFile(f)
	if err != nil {
		t.Fatalf("pollableFile: %v", err)
	}
	if err := got.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("the read end pollableFile returns rejects a read deadline: %v", err)
	}
	go func() {
		time.Sleep(50 * time.Millisecond)
		_, _ = w.Write([]byte("x"))
	}()
	buf := make([]byte, 1)
	n, err := got.Read(buf)
	if err != nil || n != 1 || string(buf[:n]) != "x" {
		t.Fatalf("read = %d, %v (%q); want 1, nil with %q", n, err, buf[:n], "x")
	}
}

// TestPollableFileRestoresBlockingWhenRegistrationFails checks the path where a
// descriptor joined the runtime poller through one file and a second file over
// it is refused with EEXIST: the descriptor is cleared back to blocking, so a
// read through the returned file waits for data instead of failing with EAGAIN.
// A pipe joins the poller only on Linux, so the test runs only there.
func TestPollableFileRestoresBlockingWhenRegistrationFails(t *testing.T) {
	if runtime.GOOS == "darwin" {
		t.Skip("darwin converts no pipe, so this path cannot be reached through one")
	}
	var fds [2]int
	if err := unix.Pipe(fds[:]); err != nil {
		t.Fatalf("creating a pipe: %v", err)
	}
	f := os.NewFile(uintptr(fds[0]), "stdin")
	w := os.NewFile(uintptr(fds[1]), "stdin-write")
	// A second file over the descriptor joins it to the poller; making the
	// descriptor blocking again leaves it registered, so the file
	// pollableFile builds is refused.
	if err := unix.SetNonblock(fds[0], true); err != nil {
		t.Fatalf("making the read end non-blocking: %v", err)
	}
	reg := os.NewFile(uintptr(fds[0]), "registered")
	if err := reg.SetReadDeadline(time.Time{}); err != nil {
		t.Fatalf("the descriptor did not join the poller: %v", err)
	}
	if err := unix.SetNonblock(fds[0], false); err != nil {
		t.Fatalf("making the read end blocking again: %v", err)
	}

	got, err := pollableFile(f)
	if err != nil {
		t.Fatalf("pollableFile: %v", err)
	}
	t.Cleanup(func() {
		if got != nil {
			_ = got.Close()
		}
		_ = w.Close()
		hold(f)
		hold(reg)
	})

	if flags, err := unix.FcntlInt(uintptr(fds[0]), unix.F_GETFL, 0); err != nil {
		t.Fatalf("reading the descriptor flags: %v", err)
	} else if flags&unix.O_NONBLOCK != 0 {
		t.Errorf("descriptor flags = %#o, want O_NONBLOCK clear", flags)
	}

	go func() {
		time.Sleep(50 * time.Millisecond)
		_, _ = w.Write([]byte("x"))
	}()
	buf := make([]byte, 1)
	n, err := got.Read(buf)
	if err != nil || n != 1 || string(buf[:n]) != "x" {
		t.Fatalf("read = %d, %v (%q); want 1, nil with %q", n, err, buf[:n], "x")
	}
}

// TestPollableFileSharedWithOutput checks that standard input is left blocking
// when it shares its open file description with standard output, because the
// non-blocking flag would otherwise reach output the server does not poll.
func TestPollableFileSharedWithOutput(t *testing.T) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("creating a socket pair: %v", err)
	}
	dupfd, err := unix.Dup(fds[0])
	if err != nil {
		t.Fatalf("duplicating the socket: %v", err)
	}
	f := os.NewFile(uintptr(fds[0]), "stdin")
	peer := os.NewFile(uintptr(fds[1]), "stdin-write")
	out := os.NewFile(uintptr(dupfd), "stdout")
	old := os.Stdout
	os.Stdout = out
	t.Cleanup(func() {
		os.Stdout = old
		_ = f.Close()
		_ = peer.Close()
		_ = out.Close()
	})

	got, err := pollableFile(f)
	if err != nil {
		t.Fatalf("pollableFile: %v", err)
	}
	if got != f {
		t.Fatalf("pollableFile converted standard input that shares its file description with standard output")
	}
	if flags := flagsOf(t, f); flags&unix.O_NONBLOCK != 0 {
		t.Fatalf("descriptor flags = %#o, want O_NONBLOCK clear", flags)
	}
}

// TestRunReadsStdinThroughPoller checks the transport Run builds when none is
// given: reading standard input from a blocking pipe or socket makes its
// descriptor non-blocking, so reads are served by the runtime poller. Darwin
// converts no named pipe, so there only the socket pair is tested; on other
// systems both are.
func TestRunReadsStdinThroughPoller(t *testing.T) {
	t.Run("socketpair", func(t *testing.T) {
		testRunReadsStdinThroughPoller(t, rawSocketpair)
	})
	if runtime.GOOS != "darwin" {
		t.Run("pipe", func(t *testing.T) {
			testRunReadsStdinThroughPoller(t, rawPipe)
		})
	}
}

func testRunReadsStdinThroughPoller(t *testing.T, newPair func(*testing.T) (r, w *os.File)) {
	r, w := newPair(t)
	old := os.Stdin
	os.Stdin = r
	t.Cleanup(func() {
		os.Stdin = old
		hold(r)
	})
	dir := t.TempDir()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = Run(ctx, Options{
			emptyAgentType: true,
			getenv:         func(string) string { return "" },
			getwd:          func() (string, error) { return dir, nil },
		})
	}()

	deadline := time.Now().Add(5 * time.Second)
	var flags int
	for {
		got, err := unix.FcntlInt(r.Fd(), unix.F_GETFL, 0)
		if err == nil {
			flags = got
			if flags&unix.O_NONBLOCK != 0 {
				break
			}
		}
		if time.Now().After(deadline) {
			cancel()
			_ = w.Close()
			<-done
			t.Fatalf("standard input did not become non-blocking; descriptor flags = %#o", flags)
		}
		time.Sleep(time.Millisecond)
	}

	cancel()
	_ = w.Close()
	<-done
}
