//go:build e2e

package syscontainer

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// RunTestBinary stages a Linux test binary on the read-only mount and runs it
// in a fresh Plain container as root. The options must include AsRoot naming the
// requirement the run exercises; any other service is rejected. The binary runs
// only the top-level tests matching run; every name in wantPass must report a
// top-level PASS, and any SKIP or FAIL line, subtests included, or a non-zero
// exit fails t.
func RunTestBinary(t *testing.T, svc Service, binary, run string, wantPass []string, opts ...RunOption) {
	t.Helper()
	t.Parallel()

	if InContainer() {
		t.Fatalf("syscontainer: RunTestBinary was called inside the container")
	}
	cfg, err := resolveTestBinaryOptions(opts...)
	if err != nil {
		t.Fatalf("syscontainer: %v", err)
	}
	if err := validateTestBinaryService(string(svc)); err != nil {
		t.Fatalf("syscontainer: %v", err)
	}
	data, err := os.ReadFile(binary)
	if err != nil {
		t.Fatalf("syscontainer: reading the test binary %s: %v", binary, err)
	}
	staged := StageArtifact(t, filepath.Join("runbinary", filepath.Base(binary)), data, 0o755)

	c := newTestContainer(t, "", svc, cfg.noRelayAccount, cfg.extraEnv...)
	out, err := c.command(c.runArgs(runKindRun, svc, cfg, nil, testBinaryArgv(staged, run))...).CombinedOutput()

	if len(out) > 0 {
		t.Logf("syscontainer: output of %s in %s:\n%s", t.Name(), c.project, strings.TrimSpace(string(out)))
	}
	if verdict := testBinaryVerdict(string(out), wantPass, err); verdict != nil {
		if err != nil {
			if diagnostic := c.exitDiagnostic(err); diagnostic != "" {
				t.Fatalf("syscontainer: %s in the %s container: %v\n%s", verdict, svc, err, diagnostic)
			}
		}
		t.Fatalf("syscontainer: %s in the %s container", verdict, svc)
	}
}
