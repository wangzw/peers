//go:build e2e_darwin

package system

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
)

const (
	adminGroupRecordPath = "/var/lib/peers/admin-group"
	nestedGroupProbe     = "peers-admin-probe"
)

// TestSystemInstallCountsNestedAdminGroupMember checks that an existing peers
// group whose member listing includes a nested group is refused by a system
// installation that did not name the group, that the nested group is named among
// the members, and that no configuration file is generated
// (REQ-broker-config-043). The installation is the system installation of
// REQ-broker-config-096, so the test runs as root.
func TestSystemInstallCountsNestedAdminGroupMember(t *testing.T) {
	resetSystemService(t)
	t.Cleanup(func() { resetSystemService(t) })

	peersExisted := groupExists(t, "peers")
	if !peersExisted {
		mustRun(t, "dseditgroup", "-o", "create", "peers")
	}
	if groupExists(t, nestedGroupProbe) {
		t.Fatalf("probe group %s already exists", nestedGroupProbe)
	}
	mustRun(t, "dseditgroup", "-o", "create", nestedGroupProbe)
	mustRun(t, "dseditgroup", "-o", "edit", "-a", nestedGroupProbe, "-t", "group", "peers")
	t.Cleanup(func() {
		ignoreRun("dseditgroup", "-o", "edit", "-d", nestedGroupProbe, "-t", "group", "peers")
		ignoreRun("dseditgroup", "-o", "delete", nestedGroupProbe)
		if !peersExisted {
			ignoreRun("dseditgroup", "-o", "delete", "peers")
		}
	})

	preserveSystemFile(t, adminGroupRecordPath)
	preserveSystemFile(t, systemConfigPath)
	_ = os.Remove(adminGroupRecordPath)
	_ = os.Remove(systemConfigPath)

	res := dsutil.RunProgram(t, installedBinary, "peers-broker", "install")
	if res.ExitCode == 0 {
		t.Fatalf("peers-broker install succeeded although the peers group lists the nested group %s\nstdout: %s\nstderr: %s",
			nestedGroupProbe, res.Stdout, res.Stderr)
	}
	combined := res.Stdout + res.Stderr
	for _, want := range []string{nestedGroupProbe, "admin-group"} {
		if !strings.Contains(combined, want) {
			t.Errorf("the installation error does not mention %q:\n%s", want, combined)
		}
	}
	if _, err := os.Stat(systemConfigPath); err == nil {
		t.Errorf("the failed installation generated %s", systemConfigPath)
	}
}

func groupExists(t *testing.T, name string) bool {
	t.Helper()
	return exec.Command("dscl", ".", "-read", "/Groups/"+name).Run() == nil
}
