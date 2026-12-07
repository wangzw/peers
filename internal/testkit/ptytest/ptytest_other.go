//go:build !linux

// Package ptytest opens pseudo-terminal pairs for tests.
package ptytest

import (
	"errors"
	"os"
)

// Open always fails on platforms other than Linux.
func Open() (master, slave *os.File, err error) {
	return nil, nil, errors.New("pseudo-terminals are only available on Linux")
}

// EchoEnabled always fails on platforms other than Linux.
func EchoEnabled(int) (bool, error) {
	return false, errors.New("pseudo-terminals are only available on Linux")
}
