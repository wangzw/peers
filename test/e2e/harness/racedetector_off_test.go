//go:build !race

package harness

// raceEnabled reports that the test binary was built with the race detector;
// see racedetector_on_test.go.
const raceEnabled = false
