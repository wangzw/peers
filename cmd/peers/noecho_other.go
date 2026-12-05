//go:build !linux && !darwin

package main

import "errors"

// noEcho is unsupported where the main package is not built for a release.
func noEcho(int) (func(), error) {
	return nil, errors.New("the no-echo terminal is unsupported on this platform")
}
