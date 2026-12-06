// This file carries no e2e build tag so that the test-binary verdict and the
// option check compile and are tested without docker.

package syscontainer

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// testBinaryPass matches a top-level PASS line. A subtest's PASS line is
// indented and does not satisfy a wanted top-level name.
var testBinaryPass = regexp.MustCompile(`^--- PASS: (\S+) \(`)

// testBinarySkipOrFail matches a SKIP or FAIL line at any depth, subtests
// included.
var testBinarySkipOrFail = regexp.MustCompile(`^\s*--- (SKIP|FAIL): (\S+)`)

// noTestsWarning is what the testing package prints when -test.run matches
// nothing; a run that matches no test must fail even when wantPass is empty.
const noTestsWarning = "testing: warning: no tests to run"

// resolveTestBinaryOptions resolves opts and requires AsRoot, because a test
// binary run through RunTestBinary exists to exercise a behaviour a requirement
// says runs as root.
func resolveTestBinaryOptions(opts ...RunOption) (runConfig, error) {
	cfg, err := resolveRunOptions(opts...)
	if err != nil {
		return cfg, err
	}
	if !cfg.rootSet {
		return cfg, fmt.Errorf("RunTestBinary needs AsRoot with the requirement its root run exercises")
	}
	if cfg.hostname != "" {
		return cfg, fmt.Errorf("RunTestBinary does not support RunHostname")
	}
	return cfg, nil
}

// testBinaryVerdict reports why a go test -v run of a staged test binary failed,
// or nil when every wanted top-level test passed and nothing skipped or failed.
// runErr is the error the run returned, which is non-nil for a non-zero exit.
func testBinaryVerdict(output string, wantPass []string, runErr error) error {
	var skipped, failed []string
	passed := make(map[string]bool)
	noTests := false
	for _, line := range strings.Split(output, "\n") {
		if strings.Contains(line, noTestsWarning) {
			noTests = true
			continue
		}
		if m := testBinaryPass.FindStringSubmatch(line); m != nil {
			passed[m[1]] = true
			continue
		}
		if m := testBinarySkipOrFail.FindStringSubmatch(line); m != nil {
			if m[1] == "SKIP" {
				skipped = append(skipped, m[2])
			} else {
				failed = append(failed, m[2])
			}
		}
	}

	var problems []string
	if runErr != nil {
		problems = append(problems, fmt.Sprintf("the test binary exited with an error: %v", runErr))
	}
	if noTests {
		problems = append(problems, "no tests matched the -test.run pattern")
	}
	if len(skipped) > 0 {
		problems = append(problems, "tests skipped: "+strings.Join(skipped, ", "))
	}
	if len(failed) > 0 {
		problems = append(problems, "tests failed: "+strings.Join(failed, ", "))
	}
	var missing []string
	for _, name := range wantPass {
		if !passed[name] {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		problems = append(problems, "no top-level PASS line for: "+strings.Join(missing, ", "))
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}

// runBinaryTestTimeout bounds one staged test binary; it matches the pair
// binaries' bound and stays below the outer e2e bound, E2E_TIMEOUT.
const runBinaryTestTimeout = 5 * time.Minute

// testBinaryArgv is the command line for a staged test binary: only the tests
// matching run, verbose, once, and bounded by runBinaryTestTimeout.
func testBinaryArgv(path, run string) []string {
	return []string{
		path,
		"-test.run", run,
		"-test.v",
		"-test.count=1",
		"-test.timeout=" + runBinaryTestTimeout.String(),
	}
}

// plainService is the compose service RunTestBinary drives, taken from Plain so
// the two cannot drift apart.
const plainService = string(Plain)

// validateTestBinaryService rejects a service RunTestBinary cannot drive.
func validateTestBinaryService(service string) error {
	if service != plainService {
		return fmt.Errorf("RunTestBinary supports only the %q service, got %q", plainService, service)
	}
	return nil
}
