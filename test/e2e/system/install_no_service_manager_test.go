//go:build e2e

package e2e

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// TestREQBrokerConfig130_InstallWithoutServiceManager checks the install script
// on a Linux host whose first process is not systemd: it installs the binary
// and the MCP registration, registers no Broker service, writes the
// configuration template and prints the command that starts the Broker.
func TestREQBrokerConfig130_InstallWithoutServiceManager(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsUser("2100:2100"))
		return
	}

	if _, err := os.Stat("/run/systemd/system"); !os.IsNotExist(err) {
		t.Fatalf("/run/systemd/system exists (stat error %v); this test needs a host whose first process is not systemd", err)
	}
	if _, err := exec.LookPath("systemctl"); err != nil {
		t.Fatalf("systemctl is not on PATH: %v", err)
	}
	// REQ-broker-config-131 needs an account with no ~/.peers before the first
	// install; the install run below is the one it examines.
	if _, err := os.Lstat(installUserConfigDir); !os.IsNotExist(err) {
		t.Fatalf("%s exists before the install; this test needs no user configuration directory", installUserConfigDir)
	}

	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	configPath := filepath.Join(installUserConfigDir, "config.yaml")

	var first syscontainer.Result
	t.Run("REQ-broker-config-130", func(t *testing.T) {
		first = runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh")
		if first.ExitCode != 0 {
			t.Fatalf("sh ./install.sh as %s: exit %d\nstdout: %s\nstderr: %s",
				installAccount, first.ExitCode, strings.TrimSpace(first.Stdout), strings.TrimSpace(first.Stderr))
		}

		const reason = "install.sh: no Broker service was registered: systemd is not running on this host."
		if !strings.Contains(first.Stdout, reason) {
			t.Errorf("stdout does not contain %q:\n%s", reason, first.Stdout)
		}
		if want := filepath.Join(filepath.Dir(installUserPrefix), brokerProgram) + " run"; installSummaryStart(t, first.Stdout) != want {
			t.Errorf("start line = %q, want %q", installSummaryStart(t, first.Stdout), want)
		}
		if _, err := os.Stat(installUserUnitPath); !os.IsNotExist(err) {
			t.Errorf("a user unit file exists at %s: %v", installUserUnitPath, err)
		}
		if procs := syscontainer.Pids(brokerProgram, "run"); len(procs) != 0 {
			t.Errorf("a Broker runs after the install: %v", procs)
		}
		assertInstallVersion(t, installAccount, installUserEnv(), installUserPrefix)
		assertInstallMCPRegistration(t, installAccount, installUserEnv(), installUserPrefix)
		if calls := installMCPAddCalls(t); len(calls) != 1 {
			t.Errorf("mcp add calls = %d, want 1; log:\n%s", len(calls), installClaudeLog(t))
		}
	})

	t.Run("REQ-broker-config-131", func(t *testing.T) {
		if first.ExitCode != 0 {
			t.Skip("the install of REQ-broker-config-130 did not succeed")
		}

		dirInfo, err := os.Lstat(installUserConfigDir)
		if err != nil {
			t.Fatalf("lstat %s: %v", installUserConfigDir, err)
		}
		if !dirInfo.IsDir() {
			t.Fatalf("%s is not a directory", installUserConfigDir)
		}
		if perm := dirInfo.Mode().Perm(); perm != 0o700 {
			t.Errorf("%s mode = %#o, want 0700", installUserConfigDir, perm)
		}
		if st, ok := dirInfo.Sys().(*syscall.Stat_t); !ok {
			t.Errorf("cannot read the owner of %s", installUserConfigDir)
		} else if st.Uid != installUID {
			t.Errorf("%s is owned by uid %d, want %d", installUserConfigDir, st.Uid, installUID)
		}

		fileInfo, err := os.Lstat(configPath)
		if err != nil {
			t.Fatalf("lstat %s: %v", configPath, err)
		}
		if perm := fileInfo.Mode().Perm(); perm != 0o600 {
			t.Errorf("%s mode = %#o, want 0600", configPath, perm)
		}
		if st, ok := fileInfo.Sys().(*syscall.Stat_t); !ok {
			t.Errorf("cannot read the owner of %s", configPath)
		} else if st.Uid != installUID {
			t.Errorf("%s is owned by uid %d, want %d", configPath, st.Uid, installUID)
		}
		if want := "config:     " + configPath + " (generated)"; !strings.Contains(first.Stdout, want) {
			t.Errorf("stdout does not contain %q:\n%s", want, first.Stdout)
		}

		data, err := os.ReadFile(configPath)
		if err != nil {
			t.Fatalf("reading %s: %v", configPath, err)
		}
		if want := config.Template(config.ModeUser); !bytes.Equal(data, want) {
			t.Errorf("%s does not hold the user template:\n got: %q\nwant: %q", configPath, data, want)
		}

		start := installSummaryStart(t, first.Stdout)
		fields := strings.Fields(start)
		if len(fields) != 2 || fields[1] != "run" {
			t.Fatalf("start command = %q, want \"<binary> run\"", start)
		}
		broker := syscontainer.StartUserBrokerPath(t, fields[0], installAccount, installUserEnv())
		harness.Eventually(t, 10*time.Second, "peers-broker status to report the Broker running", func() (bool, string) {
			res := runWithEnv(t, installAccount, installUserEnv(), filepath.Join(filepath.Dir(installUserPrefix), brokerProgram), "status")
			return res.ExitCode == 0 && strings.Contains(res.Stdout, "Broker service, user level"),
				fmt.Sprintf("status exit %d: %s", res.ExitCode, strings.TrimSpace(res.Stdout+res.Stderr))
		})
		if err := procsig.SendSignal(broker.PID, syscall.SIGTERM); err != nil {
			t.Fatalf("stopping the Broker: %v", err)
		}
		harness.Eventually(t, 10*time.Second, "the Broker to exit", func() (bool, string) {
			return !procsig.Alive(broker.PID), "the Broker is still running"
		})

		second := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh")
		if second.ExitCode != 0 {
			t.Fatalf("the second sh ./install.sh as %s: exit %d\nstdout: %s\nstderr: %s",
				installAccount, second.ExitCode, strings.TrimSpace(second.Stdout), strings.TrimSpace(second.Stderr))
		}
		if want := "config:     " + configPath + " (kept)"; !strings.Contains(second.Stdout, want) {
			t.Errorf("the second install does not print %q:\n%s", want, second.Stdout)
		}
		after, err := os.ReadFile(configPath)
		if err != nil {
			t.Fatalf("reading %s after the second install: %v", configPath, err)
		}
		if !bytes.Equal(data, after) {
			t.Errorf("the second install changed the configuration file")
		}
	})
}

// installSummaryStart returns the start command the no-service summary printed.
func installSummaryStart(t *testing.T, stdout string) string {
	t.Helper()
	for _, line := range strings.Split(stdout, "\n") {
		if value, ok := strings.CutPrefix(strings.TrimSpace(line), "start:"); ok {
			return strings.TrimSpace(value)
		}
	}
	t.Fatalf("the summary has no start line:\n%s", stdout)
	return ""
}
