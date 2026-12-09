//go:build e2e

package e2e

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// TestREQBrokerConfig132_ServiceRunCreatesConfigDirectory checks that a user
// Broker started with no configuration directory creates one with the
// permission the Broker requires.
func TestREQBrokerConfig132_ServiceRunCreatesConfigDirectory(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain)
		return
	}

	const account = "peer"
	dataDir := filepath.Join("/home", account, ".peers")
	if _, err := os.Lstat(dataDir); !os.IsNotExist(err) {
		t.Fatalf("%s exists before the Broker starts", dataDir)
	}

	broker := syscontainer.StartUserBroker(t, account)

	harness.Eventually(t, 10*time.Second, "peers-broker status to report the Broker running", func() (bool, string) {
		status := syscontainer.RunAsProgram(t, account, nil, brokerProgram, "status")
		return status.ExitCode == 0 && strings.Contains(status.Stdout, "Broker service, user level"),
			fmt.Sprintf("status exit %d: %s", status.ExitCode, strings.TrimSpace(status.Stdout+status.Stderr))
	})

	info, err := os.Lstat(dataDir)
	if err != nil {
		t.Fatalf("lstat %s: %v", dataDir, err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", dataDir)
	}
	if perm := info.Mode().Perm(); perm != 0o700 {
		t.Errorf("%s mode = %#o, want 0700", dataDir, perm)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("cannot read the owner of %s", dataDir)
	}
	if want := syscontainer.AccountUID(t, account); st.Uid != want {
		t.Errorf("%s is owned by uid %d, want %d", dataDir, st.Uid, want)
	}

	if err := procsig.SendSignal(broker.PID, syscall.SIGTERM); err != nil {
		t.Fatalf("stopping the Broker: %v", err)
	}
}
