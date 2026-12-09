//go:build e2e_darwin

package darwinservice

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestUserService checks that installing the user service starts it, that it
// answers `peers-broker status`, and that uninstall removes it.
func TestUserService(t *testing.T) {
	resetUserService(t)
	t.Cleanup(func() { resetUserService(t) })

	domain := dsutil.UserDomain(t)
	t.Logf("using the launchd domain %s", domain)

	res := dsutil.RunProgram(t, installedBinary, progname.Broker, "install")
	if res.ExitCode != 0 {
		t.Fatalf("peers-broker install: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	plist := filepath.Join(os.Getenv("HOME"), "Library", "LaunchAgents", serviceLabel+".plist")
	if _, err := os.Stat(plist); err != nil {
		t.Fatalf("plist %s after install: %v", plist, err)
	}
	assertProgramArguments(t, plist, installedBinary)

	pid := waitForPID(t, domain, serviceStartBound)
	t.Logf("launchd started the user Broker with pid %d", pid)

	socket := fmt.Sprintf("/tmp/peers-%d/broker.sock", os.Getuid())
	dsutil.WaitFor(t, serviceStartBound, "the user Broker socket "+socket, func() (bool, string) {
		_, err := os.Stat(socket)
		return err == nil, fmt.Sprint(err)
	})

	var status dsutil.Result
	dsutil.WaitFor(t, serviceStartBound, "peers-broker status to connect to the user Broker", func() (bool, string) {
		status = dsutil.RunProgram(t, installedBinary, progname.Broker, "status")
		return status.ExitCode == 0, fmt.Sprintf("exit %d\nstdout: %s\nstderr: %s", status.ExitCode, status.Stdout, status.Stderr)
	})
	t.Logf("peers-broker status connected to the user Broker: %s", status.Stdout)

	res = dsutil.RunProgram(t, installedBinary, progname.Broker, "remove")
	if res.ExitCode != 0 {
		t.Fatalf("peers-broker remove: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	waitForGone(t, domain, serviceStopBound)
	if dsutil.ProcessAlive(pid) {
		t.Errorf("pid %d still runs after uninstall", pid)
	}
	if _, err := os.Stat(plist); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("plist %s still exists after uninstall: %v", plist, err)
	}
}

// assertProgramArguments checks that the plist starts the peers-broker link
// with "run --allow-degraded".
func assertProgramArguments(t *testing.T, path, binary string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	dsutil.AssertProgramArguments(t, path, data, []string{progname.Path(binary, progname.Broker), "run", "--allow-degraded"})
}

func resetUserService(t *testing.T) {
	t.Helper()
	_ = progname.Command(context.Background(), installedBinary, progname.Broker, "remove").Run()
	bootout(fmt.Sprintf("gui/%d", os.Getuid()))
	_ = os.Remove(filepath.Join(os.Getenv("HOME"), "Library", "LaunchAgents", serviceLabel+".plist"))
}

const (
	reloginUserPort = "17445"
	reloginPeerPort = "17446"
	// reloginRecoveryBound covers installation readiness, launchd's default
	// 10-second ThrottleInterval and the user Broker's 2-second reconnect
	// maximum.
	reloginRecoveryBound = 30 * time.Second
	mutationEnv          = "PEERS_E2E_MUTATION"
)

// TestUserServiceRestoresLinkAfterRelogin checks that reloading the user plist,
// as launchd does at login, starts a new Broker whose link to the peer
// reconnects.
func TestUserServiceRestoresLinkAfterRelogin(t *testing.T) {
	resetUserService(t)
	t.Cleanup(func() { resetUserService(t) })
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		logPath := filepath.Join(os.Getenv("HOME"), "Library", "Logs", "peers", "broker.log")
		if data, err := os.ReadFile(logPath); err == nil {
			t.Logf("user Broker log %s:\n%s", logPath, data)
		}
	})

	_ = os.Remove(filepath.Join(os.Getenv("HOME"), ".peers", "peers.json"))
	dsutil.WriteUserConfig(t, ":"+reloginUserPort)

	peer := harness.NewLocalHost(t, harness.LocalOptions{Name: "relogin-peer"})
	peer.StartBroker(t, harness.BrokerSpec{Args: []string{"--listen", "127.0.0.1:" + reloginPeerPort}})
	peerSession := peer.StartSession(t, harness.SessionSpec{Name: "relogin-peer-session", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, peerSession, eventTimeout)
	pairing := peerSession.Call(t, "create_pairing_key", nil)
	pairing.MustOK(t)
	keyOut, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(pairing.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	dsutil.WaitFor(t, serviceStartBound, "the peer Broker to listen on 127.0.0.1:"+reloginPeerPort, func() (bool, string) {
		conn, err := net.DialTimeout("tcp", "127.0.0.1:"+reloginPeerPort, 200*time.Millisecond)
		if err != nil {
			return false, err.Error()
		}
		_ = conn.Close()
		return true, ""
	})

	res := dsutil.RunProgram(t, installedBinary, progname.Broker, "install")
	if res.ExitCode != 0 {
		t.Fatalf("peers-broker install: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	userSocket := fmt.Sprintf("/tmp/peers-%d/broker.sock", os.Getuid())
	dsutil.WaitFor(t, serviceStartBound, "the user Broker socket "+userSocket, func() (bool, string) {
		_, err := os.Stat(userSocket)
		return err == nil, fmt.Sprint(err)
	})

	alias := dsutil.ConnectBroker(t, userSocket, "127.0.0.1:"+reloginPeerPort, keyOut.Key, eventTimeout)
	dsutil.WaitForLink(t, userSocket, alias, reloginRecoveryBound)

	domain := dsutil.UserDomain(t)
	beforePID := waitForPID(t, domain, serviceStartBound)
	t.Logf("user Broker pid before the simulated login: %d", beforePID)

	mutation := os.Getenv(mutationEnv)
	if mutation == "break-link" {
		peer.StopBroker(t, syscall.SIGTERM)
		t.Logf("mutation break-link: the peer Broker was stopped")
	}

	plist := filepath.Join(os.Getenv("HOME"), "Library", "LaunchAgents", serviceLabel+".plist")
	bootout(domain)
	switch mutation {
	case "skip-bootstrap":
		t.Logf("mutation skip-bootstrap: the plist was not bootstrapped")
	default:
		if err := exec.Command("launchctl", "bootstrap", domain, plist).Run(); err != nil {
			t.Fatalf("launchctl bootstrap %s %s: %v", domain, plist, err)
		}
	}

	afterPID := waitForNewPID(t, domain, beforePID, reloginRecoveryBound)
	t.Logf("user Broker pid after the simulated login: %d", afterPID)
	dsutil.WaitForLink(t, userSocket, alias, reloginRecoveryBound)
}
