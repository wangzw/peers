//go:build e2e

package syscontainer

import (
	"os"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/progname"
)

// StartSystemService installs and starts the system Broker through systemd.
// When configYAML is non-empty it is written to the system configuration file
// (owner root, mode 0600) before the installation; the service is stopped when
// the test ends. Use Run(t, Systemd) to get a container whose process 1 is
// systemd.
func StartSystemService(t *testing.T, configYAML string) {
	t.Helper()
	if !InContainer() {
		t.Fatalf("syscontainer: StartSystemService runs inside the container")
	}
	if !systemdIsPID1() {
		t.Fatalf("syscontainer: StartSystemService needs the systemd container; systemd is not process 1")
	}

	if configYAML != "" {
		writeSystemConfig(t, configYAML)
	}

	// REQ-broker-config-096: the system container's test process runs as root
	// to install and run the system-level service.
	install := RunAsProgram(t, "root", nil, progname.Broker, "install")
	if install.ExitCode != 0 {
		t.Fatalf("syscontainer: peers-broker install: exit %d\n%s\n%s",
			install.ExitCode, strings.TrimSpace(install.Stdout), strings.TrimSpace(install.Stderr))
	}
	WaitFor(t, "the system service socket "+systemSocketPath, func() bool {
		_, err := os.Stat(systemSocketPath)
		return err == nil
	})

	t.Cleanup(func() {
		stop := Command("root", nil, "systemctl", "stop", "peers.service")
		if out, err := stop.CombinedOutput(); err != nil {
			t.Logf("syscontainer: systemctl stop peers.service: %v\n%s", err, strings.TrimSpace(string(out)))
		}
	})
}

func systemdIsPID1() bool {
	stat, err := os.ReadFile("/proc/1/comm")
	if err != nil {
		return false
	}
	return strings.TrimSpace(string(stat)) == "systemd"
}
