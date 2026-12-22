//go:build conformance

package conformance

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/conformance/lineproto"
)

// TestConformanceDegraded has a Broker run with diagnostics only and checks
// that the agent waits with broker_degraded and registers once it recovers.
func TestConformanceDegraded(t *testing.T) {
	forEachLanguage(t, "diagnostics-only", func(t *testing.T, lang *language) {
		s := newScenario(t, lang)
		// An audit log that is a directory makes the Broker's data unavailable,
		// so it starts in a diagnostics-only run and answers on the socket.
		if err := s.makeAuditLogUnavailable(); err != nil {
			t.Fatalf("making the audit log unavailable: %v", err)
		}
		broker := s.StartBroker(brokerOptions{Args: []string{"--allow-degraded"}})

		driver := s.StartDriver(lang, driverOptions{Socket: s.mode == modeHost})
		driver.Do(lineproto.Command{Cmd: "register", ID: "register", Name: "alpha", StableID: "alpha-1", Handler: "accept"})
		state := pollState(t, driver, "a", func(state lineproto.Event) bool {
			return state.Phase == "waiting" && state.Sentinel == "broker_degraded"
		}, 30*time.Second)
		// The error is the code's name and the Broker's own reported reason,
		// taken from the startup_failed entry the Broker logged.
		if want := "broker_degraded: " + brokerFailureReason(t, s, broker); state.Error != want {
			t.Errorf("the degraded error = %q, want %q", state.Error, want)
		}

		// Recover the data directory and make the Broker reload its
		// configuration, which is what a diagnostics-only run retries on.
		if err := s.recoverAuditLog(broker.config); err != nil {
			t.Fatalf("recovering the audit log: %v", err)
		}
		driver.Do(lineproto.Command{Cmd: "wait_registered", ID: "wait", TimeoutMS: 70000})
		if state := driver.Do(lineproto.Command{Cmd: "state", ID: "state-after"}); state.Phase != "registered" {
			t.Errorf("the agent's state after recovery = %+v, want registered", state)
		}
		driver.Exit()
	})
}

// brokerFailureReason returns the last startup_failed error the Broker logged,
// the second source the degraded state's reason is compared with.
func brokerFailureReason(t *testing.T, s *scenario, broker *brokerHandle) string {
	t.Helper()
	data, err := s.ReadFile("conformance", broker.logFile)
	if err != nil {
		t.Fatalf("reading the Broker log: %v", err)
	}
	var reason string
	for _, line := range strings.Split(string(data), "\n") {
		var entry struct {
			Event string `json:"event"`
			Error string `json:"error"`
		}
		if json.Unmarshal([]byte(line), &entry) != nil {
			continue
		}
		if entry.Event == "startup_failed" && entry.Error != "" {
			reason = entry.Error
		}
	}
	if reason == "" {
		t.Fatalf("the Broker log holds no startup_failed entry:\n%s", data)
	}
	return reason
}

// makeAuditLogUnavailable puts a directory where the Broker appends its audit
// log, whichever mode the run uses.
func (s *scenario) makeAuditLogUnavailable() error {
	if s.mode == modeContainer {
		if out, err := s.containerExec("conformance", "mkdir", "-m", "0700", "-p", "/home/conformance/.peers/state"); err != nil {
			return fmt.Errorf("%v: %s", err, out)
		}
		if out, err := s.containerExec("conformance", "mkdir", "-m", "0700", "/home/conformance/.peers/state/audit.log"); err != nil {
			return fmt.Errorf("%v: %s", err, out)
		}
		return nil
	}
	if err := os.MkdirAll(filepath.Join(s.home, ".peers", "state"), 0o700); err != nil {
		return err
	}
	return os.Mkdir(filepath.Join(s.home, ".peers", "state", "audit.log"), 0o700)
}

// recoverAuditLog removes the directory standing in for the audit log and
// rewrites the configuration, so the diagnostics-only run retries.
func (s *scenario) recoverAuditLog(config string) error {
	if s.mode == modeContainer {
		if out, err := s.containerExec("conformance", "rmdir", "/home/conformance/.peers/state/audit.log"); err != nil {
			return fmt.Errorf("%v: %s", err, out)
		}
		return s.containerWriteFile("conformance", "/home/conformance/.peers/config.yaml", []byte(config))
	}
	if err := os.Remove(filepath.Join(s.home, ".peers", "state", "audit.log")); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(s.home, ".peers", "config.yaml"), []byte(config), 0o600)
}
