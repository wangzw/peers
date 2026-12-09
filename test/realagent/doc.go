// Package realagent runs real agent programs against a stub model in
// containers the tests start.
//
// The tests that start an agent program compile only with the realagent build
// tag, so make test, make e2e and make check never start one. See README.md for
// the stub model's control file and request log formats.
package realagent
