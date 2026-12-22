//go:build !peers_testenv

package main

import "context"

// waitDirHold does nothing in a release build; it reads no environment
// variable.
func waitDirHold(context.Context) error { return nil }
