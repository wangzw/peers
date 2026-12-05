package mcpserver

import (
	"io"
	"log/slog"
	"os"
	"runtime"
	"syscall"
	"time"
)

// pollableFile returns a file whose reads the runtime poller serves when the
// process's standard input is a pipe or a socket, and returns it unchanged
// otherwise. Only the process's own standard input is passed here.
func pollableFile(f *os.File) (*os.File, error) {
	return pollableInput(f, os.Stdout)
}

// pollableInput converts f to a poller-backed file unless it is already one, is
// of a kind the poller does not serve, or shares its file with out. The last
// case matters because a pipe or socket used for both input and output would
// leave the output non-blocking, and the server does not read that output
// through the poller.
func pollableInput(f, out *os.File) (*os.File, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !pollableKind(info.Mode()) {
		return f, nil
	}
	// A descriptor that already joined the poller needs no conversion. Asking
	// Fd for its number would undo that for a file os.Pipe or os.Open made
	// non-blocking, because Fd restores blocking mode before returning it.
	if f.SetReadDeadline(time.Time{}) == nil {
		return f, nil
	}
	if sameFile(f, out) {
		return f, nil
	}
	fd := int(f.Fd())
	if err := syscall.SetNonblock(fd, true); err != nil {
		return nil, err
	}
	polled := os.NewFile(uintptr(fd), f.Name())
	if polled != nil && polled.SetReadDeadline(time.Time{}) == nil {
		return polled, nil
	}
	// The new file did not join the poller, so restore the blocking mode this
	// function set and read through the new file, whose reads then block.
	if err := syscall.SetNonblock(fd, false); err != nil {
		slog.Default().Warn("cannot restore blocking mode on standard input after a failed poller registration", "error", err)
		if polled == nil {
			return f, nil
		}
		return polled, nil
	}
	if polled == nil {
		return f, nil
	}
	return polled, nil
}

// pollableKind reports whether the runtime poller serves a descriptor with this
// mode. On Darwin the poller reports no event when the last writer closes a
// named pipe and cannot tell one from an anonymous pipe, so only a socket is
// converted there.
func pollableKind(mode os.FileMode) bool {
	if mode&os.ModeSocket != 0 {
		return true
	}
	return mode&os.ModeNamedPipe != 0 && runtime.GOOS != "darwin"
}

// sameFile reports whether a and b name the same file, judged by device and
// inode. A pipe's two ends and a FIFO opened twice name the same file, so the
// check is conservative and leaves such a descriptor unconverted.
func sameFile(a, b *os.File) bool {
	if b == nil {
		return false
	}
	ai, err := a.Stat()
	if err != nil {
		return false
	}
	bi, err := b.Stat()
	if err != nil {
		return false
	}
	as, ok := ai.Sys().(*syscall.Stat_t)
	if !ok {
		return false
	}
	bs, ok := bi.Sys().(*syscall.Stat_t)
	if !ok {
		return false
	}
	return uint64(as.Dev) == uint64(bs.Dev) && as.Ino == bs.Ino
}

type nopWriteCloser struct{ io.Writer }

func (nopWriteCloser) Close() error { return nil }
