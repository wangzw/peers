//go:build e2e

package e2e

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// TestBrokerHelperRealIdentity runs the broker helper tests that need root in
// the plain e2e container as root. The helper's permission check runs in a
// process started as root that drops to the caller's credentials
// (REQ-broker-config-129), so the tests of the child's real identity and of the
// target account's credentials exercise that behaviour only as root.
func TestBrokerHelperRealIdentity(t *testing.T) {
	if syscontainer.InContainer() {
		t.Skip("the staged helper test binary runs inside the container")
	}

	binary := buildBrokerHelperTestBinary(t)
	syscontainer.RunTestBinary(t, syscontainer.Plain, binary,
		`^(TestAccessCheckChildKeepsRootRealIdentity|TestRootAccessCheckUsesTargetCredentials)$`,
		[]string{
			"TestAccessCheckChildKeepsRootRealIdentity",
			"TestRootAccessCheckUsesTargetCredentials",
		},
		syscontainer.AsRoot("REQ-broker-config-129"),
	)
}

// buildBrokerHelperTestBinary builds the broker helper package's tests for
// linux, matching syscontainer's own test-binary build: no cgo, GOOS=linux and
// the host's GOARCH. The image has no race runtime and the binary is not
// instrumented for coverage, so neither is added.
func buildBrokerHelperTestBinary(t *testing.T) string {
	t.Helper()

	root := goModuleRoot(t)
	out := filepath.Join(t.TempDir(), "helper.test")
	cmd := exec.Command("go", "test", "-c", "-o", out, "./internal/broker/helper")
	cmd.Dir = root
	cmd.Env = append(os.Environ(),
		"CGO_ENABLED=0",
		"GOOS=linux",
		"GOARCH="+runtime.GOARCH,
	)
	if combined, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("building the broker helper test binary: %v\n%s", err, strings.TrimSpace(string(combined)))
	}
	return out
}

// goModuleRoot returns the module root from go env GOMOD.
func goModuleRoot(t *testing.T) string {
	t.Helper()

	out, err := exec.Command("go", "env", "GOMOD").Output()
	if err != nil {
		t.Fatalf("go env GOMOD: %v", err)
	}
	gomod := strings.TrimSpace(string(out))
	if gomod == "" || gomod == os.DevNull {
		t.Fatalf("go env GOMOD = %q, but the test needs a module", gomod)
	}
	return filepath.Dir(gomod)
}
