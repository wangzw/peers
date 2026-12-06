// This file carries no e2e build tag so that the verdict and the option check
// are tested without docker.

package syscontainer

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

// TestTestBinaryVerdict checks every way a go test -v run of a staged test
// binary can fail the caller.
func TestTestBinaryVerdict(t *testing.T) {
	const allPass = "=== RUN   TestA\n--- PASS: TestA (0.00s)\n" +
		"=== RUN   TestB\n--- PASS: TestB (0.00s)\nPASS\nok  \tpackages\t0.01s\n"

	cases := []struct {
		name     string
		output   string
		wantPass []string
		runErr   error
		want     string // substring the error must carry; empty means no error
	}{
		{
			name:     "all pass",
			output:   allPass,
			wantPass: []string{"TestA", "TestB"},
		},
		{
			name:     "subtest pass does not replace a missing top-level name",
			output:   "=== RUN   TestA\n--- PASS: TestA (0.00s)\n    --- PASS: TestA/sub (0.00s)\n",
			wantPass: []string{"TestA", "TestB"},
			want:     "no top-level PASS line for: TestB",
		},
		{
			name:     "top-level skip",
			output:   "--- SKIP: TestA (0.00s)\n",
			wantPass: []string{"TestA"},
			want:     "tests skipped: TestA",
		},
		{
			name:     "subtest skip",
			output:   "--- PASS: TestA (0.00s)\n    --- SKIP: TestA/sub (0.00s)\n",
			wantPass: []string{"TestA"},
			want:     "tests skipped: TestA/sub",
		},
		{
			name:     "subtest fail",
			output:   "--- PASS: TestA (0.00s)\n    --- FAIL: TestA/sub (0.00s)\n",
			wantPass: []string{"TestA"},
			want:     "tests failed: TestA/sub",
		},
		{
			name:     "missing name",
			output:   "--- PASS: TestA (0.00s)\n",
			wantPass: []string{"TestA", "TestB"},
			want:     "no top-level PASS line for: TestB",
		},
		{
			name:   "no tests matched",
			output: "testing: warning: no tests to run\nPASS\nok  \tpackages\t0.01s\n",
			want:   "no tests matched",
		},
		{
			name:     "non-zero exit",
			output:   "--- PASS: TestA (0.00s)\nFAIL\n",
			wantPass: []string{"TestA"},
			runErr:   errors.New("exit status 1"),
			want:     "exited with an error",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := testBinaryVerdict(tc.output, tc.wantPass, tc.runErr)
			switch {
			case tc.want == "":
				if err != nil {
					t.Fatalf("testBinaryVerdict = %v, want nil", err)
				}
			case err == nil:
				t.Fatalf("testBinaryVerdict = nil, want an error containing %q", tc.want)
			case !strings.Contains(err.Error(), tc.want):
				t.Fatalf("testBinaryVerdict = %q, want it to contain %q", err, tc.want)
			}
		})
	}
}

// TestResolveTestBinaryOptions checks that a run without AsRoot fails before any
// container starts, and that a root run is accepted.
func TestResolveTestBinaryOptions(t *testing.T) {
	if _, err := resolveTestBinaryOptions(); err == nil {
		t.Fatal("resolveTestBinaryOptions with no options succeeded, want an error")
	}
	if _, err := resolveTestBinaryOptions(AsUser("peer")); err == nil {
		t.Fatal("resolveTestBinaryOptions with AsUser succeeded, want an error")
	}
	if _, err := resolveTestBinaryOptions(AsRoot("REQ-broker-config-118"), RunEnv("X=1")); err != nil {
		t.Fatalf("resolveTestBinaryOptions with AsRoot: %v", err)
	}
	if _, err := resolveTestBinaryOptions(AsRoot("REQ-broker-config-118"), RunHostname("hostA")); err == nil {
		t.Fatal("resolveTestBinaryOptions accepted RunHostname, want an error")
	} else if !strings.Contains(err.Error(), "RunHostname") {
		t.Fatalf("resolveTestBinaryOptions error = %q, want it to name RunHostname", err)
	}
}

// TestTestBinaryArgv checks that the inner command line selects only the
// requested tests and bounds the run with a timeout.
func TestTestBinaryArgv(t *testing.T) {
	got := testBinaryArgv("/opt/peers-test/runbinary/helper.test", `^(TestA|TestB)$`)
	want := []string{
		"/opt/peers-test/runbinary/helper.test",
		"-test.run", `^(TestA|TestB)$`,
		"-test.v",
		"-test.count=1",
		"-test.timeout=" + runBinaryTestTimeout.String(),
	}
	if !slices.Equal(got, want) {
		t.Fatalf("testBinaryArgv = %v, want %v", got, want)
	}
	if runBinaryTestTimeout <= 0 {
		t.Errorf("runBinaryTestTimeout = %v, want a positive bound", runBinaryTestTimeout)
	}
}

// TestValidateTestBinaryService checks that only the plain container is
// accepted, so a caller asking for another service fails before any container
// starts.
func TestValidateTestBinaryService(t *testing.T) {
	if err := validateTestBinaryService(plainService); err != nil {
		t.Fatalf("validateTestBinaryService(%q) = %v, want nil", plainService, err)
	}
	for _, service := range []string{"systemd", "unknown"} {
		if err := validateTestBinaryService(service); err == nil {
			t.Errorf("validateTestBinaryService(%q) = nil, want an error", service)
		}
	}
}
