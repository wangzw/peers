//go:build !linux

package main

import "io"

// awaitExit blocks until the process pid has exited without reaping it. x/sys/unix
// offers no Waitid on these platforms, so the exit is observed through the
// invocation's stdout: the leader holds its write end open for its whole life,
// and reaching EOF waits for it to exit while cmd.Wait still collects it.
func awaitExit(_ int, stream io.Reader) error {
	_, err := io.Copy(io.Discard, stream)
	return err
}
