//go:build !e2e

// This file runs only without the e2e build tag, so the image consistency check
// is a unit test that make test runs without docker, like the root guard.

package syscontainer

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestSystemImageSupportsSudoEnvAndBootEvidence checks that the system image's
// sudoers drop-in sets the secure_path SudoEnv uses and that the image creates
// e2elog in systemd-journal, so a root command can carry sudo's environment and
// the boot evidence can be read without root.
func TestSystemImageSupportsSudoEnvAndBootEvidence(t *testing.T) {
	root := rootGuardModuleRoot(t)
	path := filepath.Join(root, "test", "e2e", "compose", "system", "Dockerfile")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	text := string(data)

	if !strings.Contains(text, `secure_path="`+sudoSecurePath+`"`) {
		t.Errorf("the system Dockerfile does not set secure_path=%q, which SudoEnv sets", sudoSecurePath)
	}

	joined := strings.ReplaceAll(text, "\\\n", " ")
	created := false
	for _, line := range strings.Split(joined, "\n") {
		if strings.Contains(line, "useradd") && strings.Contains(line, "e2elog") &&
			strings.Contains(line, "systemd-journal") {
			created = true
			break
		}
	}
	if !created {
		t.Errorf("the system Dockerfile does not create e2elog in systemd-journal")
	}
}
