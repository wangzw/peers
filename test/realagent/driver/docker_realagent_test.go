//go:build realagent

package driver

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

// noDockerEnv makes TestBuildImageFailsWithoutDocker run as the child that
// calls BuildImage with no docker on PATH.
const noDockerEnv = "PEERS_TEST_BUILDIMAGE_NO_DOCKER"

// TestBuildImageFailsWithoutDocker checks that BuildImage fails the test, not
// skips it, when Docker is unavailable. testing.TB cannot be implemented
// outside package testing, so the test re-runs itself in a subprocess whose
// PATH holds no docker and inspects how that subprocess ended: a failed test
// exits nonzero and names Docker, a skipped one exits zero.
func TestBuildImageFailsWithoutDocker(t *testing.T) {
	if os.Getenv(noDockerEnv) == "1" {
		BuildImage(t, "unused.Dockerfile")
		t.Fatal("BuildImage returned without failing")
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestBuildImageFailsWithoutDocker$", "-test.v")
	cmd.Env = append(os.Environ(), noDockerEnv+"=1", "PATH="+t.TempDir())
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("BuildImage passed or skipped without Docker:\n%s", out)
	}
	if !strings.Contains(string(out), "docker is required") {
		t.Fatalf("the failure does not say Docker is required:\n%s", out)
	}
}
