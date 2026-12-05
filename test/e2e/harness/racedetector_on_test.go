//go:build race

package harness

// raceEnabled reports that the test binary was built with the race detector.
// The detector reschedules a busy goroutine too often for the dump test to see
// it on its thread, so that assertion runs only in the un-instrumented build.
const raceEnabled = true
