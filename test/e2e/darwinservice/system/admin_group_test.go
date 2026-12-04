//go:build e2e_darwin

package system

import (
	"os/exec"
	"strings"
	"testing"
)

const (
	adminGroupRecordPath = "/var/lib/peers/admin-group"
	nestedGroupProbe     = "peers-admin-probe"
)

// TestSystemInstallCountsNestedAdminGroupMember checks that an existing peers
// group whose member listing includes a nested group is refused by a system
// installation that did not name the group, that the nested group is named among
// the members, and that no configuration file is generated
// (REQ-broker-config-043).
func TestSystemInstallCountsNestedAdminGroupMember(t *testing.T) {
	resetSystemService(t)
	t.Cleanup(func() { resetSystemService(t) })

	peersExisted := groupExists(t, "peers")
	if !peersExisted {
		mustSudo(t, "dseditgroup", "-o", "create", "peers")
	}
	if groupExists(t, nestedGroupProbe) {
		t.Fatalf("probe group %s already exists", nestedGroupProbe)
	}
	mustSudo(t, "dseditgroup", "-o", "create", nestedGroupProbe)
	mustSudo(t, "dseditgroup", "-o", "edit", "-a", nestedGroupProbe, "-t", "group", "peers")
	t.Cleanup(func() {
		_ = sudo("dseditgroup", "-o", "edit", "-d", nestedGroupProbe, "-t", "group", "peers")
		_ = sudo("dseditgroup", "-o", "delete", nestedGroupProbe)
		if !peersExisted {
			_ = sudo("dseditgroup", "-o", "delete", "peers")
		}
	})

	preserveSystemFile(t, adminGroupRecordPath)
	preserveSystemFile(t, systemConfigPath)
	_ = sudo("rm", "-f", adminGroupRecordPath)
	_ = sudo("rm", "-f", systemConfigPath)

	res := runSudo(t, installedBinary, "service", "install")
	if res.ExitCode == 0 {
		t.Fatalf("service install succeeded although the peers group lists the nested group %s\nstdout: %s\nstderr: %s",
			nestedGroupProbe, res.Stdout, res.Stderr)
	}
	combined := res.Stdout + res.Stderr
	for _, want := range []string{nestedGroupProbe, "admin-group"} {
		if !strings.Contains(combined, want) {
			t.Errorf("the installation error does not mention %q:\n%s", want, combined)
		}
	}
	if err := sudo("test", "-e", systemConfigPath); err == nil {
		t.Errorf("the failed installation generated %s", systemConfigPath)
	}
}

func groupExists(t *testing.T, name string) bool {
	t.Helper()
	return exec.Command("sudo", "-n", "dscl", ".", "-read", "/Groups/"+name).Run() == nil
}
