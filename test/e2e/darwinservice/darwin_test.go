//go:build e2e_darwin

package darwinservice

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
)

// TestSystemService checks that installing the system service starts it under
// launchd, that launchd restarts it after a kill, and that uninstall removes it.
func TestSystemService(t *testing.T) {
	resetSystemService(t)
	t.Cleanup(func() { resetSystemService(t) })

	res := dsutil.Run(t, "sudo", "-n", installedBinary, "service", "install")
	if res.ExitCode != 0 {
		t.Fatalf("service install as root: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	if _, err := os.Stat(daemonPlist); err != nil {
		t.Fatalf("plist %s after install: %v", daemonPlist, err)
	}
	assertProgramArguments(t, daemonPlist, installedBinary)

	pid := waitForPID(t, "system", serviceStartBound)
	t.Logf("launchd started the system Broker with pid %d", pid)

	killPID(t, pid, true)
	restarted := waitForNewPID(t, "system", pid, restartBound)
	t.Logf("launchd restarted the system Broker with pid %d", restarted)

	res = dsutil.Run(t, "sudo", "-n", installedBinary, "service", "remove")
	if res.ExitCode != 0 {
		t.Fatalf("service remove as root: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	waitForGone(t, "system", serviceStopBound)
	if dsutil.ProcessAlive(restarted) {
		t.Errorf("pid %d still runs after uninstall", restarted)
	}
	if _, err := os.Stat(daemonPlist); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("plist %s still exists after uninstall: %v", daemonPlist, err)
	}
}

// TestUserService checks that installing the user service starts it, that it
// answers `peers service status`, and that uninstall removes it.
func TestUserService(t *testing.T) {
	resetUserService(t)
	t.Cleanup(func() { resetUserService(t) })

	domain := dsutil.UserDomain(t)
	t.Logf("using the launchd domain %s", domain)

	res := dsutil.Run(t, installedBinary, "service", "install")
	if res.ExitCode != 0 {
		t.Fatalf("service install: exit %d\nstdout: %s\nstderr: %s",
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
	dsutil.WaitFor(t, serviceStartBound, "peers service status to connect to the user Broker", func() (bool, string) {
		status = dsutil.Run(t, installedBinary, "service", "status")
		return status.ExitCode == 0, fmt.Sprintf("exit %d\nstdout: %s\nstderr: %s", status.ExitCode, status.Stdout, status.Stderr)
	})
	t.Logf("peers service status connected to the user Broker: %s", status.Stdout)

	res = dsutil.Run(t, installedBinary, "service", "remove")
	if res.ExitCode != 0 {
		t.Fatalf("service remove: exit %d\nstdout: %s\nstderr: %s",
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

// assertProgramArguments checks that the plist starts binary with
// "service run --allow-degraded".
func assertProgramArguments(t *testing.T, path, binary string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	dsutil.AssertProgramArguments(t, path, data, []string{binary, "service", "run", "--allow-degraded"})
}

func resetSystemService(t *testing.T) {
	t.Helper()
	_ = sudo(installedBinary, "service", "remove")
	bootout("system")
	_ = sudo("rm", "-f", daemonPlist)
}

func resetUserService(t *testing.T) {
	t.Helper()
	_ = exec.Command(installedBinary, "service", "remove").Run()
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
// as launchd does at login, starts a new Broker whose link to the system peer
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
	_ = sudo("rm", "-f", "/var/lib/peers/peers.json")
	dsutil.WriteUserConfig(t, ":"+reloginUserPort)
	peer := startSystemPeer(t)

	res := dsutil.Run(t, installedBinary, "service", "install")
	if res.ExitCode != 0 {
		t.Fatalf("service install: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	userSocket := fmt.Sprintf("/tmp/peers-%d/broker.sock", os.Getuid())
	dsutil.WaitFor(t, serviceStartBound, "the user Broker socket "+userSocket, func() (bool, string) {
		_, err := os.Stat(userSocket)
		return err == nil, fmt.Sprint(err)
	})

	key := createSystemPairingKey(t)
	alias := dsutil.ConnectBroker(t, userSocket, "127.0.0.1:"+reloginPeerPort, key, eventTimeout)
	dsutil.WaitForLink(t, userSocket, alias, reloginRecoveryBound)

	domain := dsutil.UserDomain(t)
	beforePID := waitForPID(t, domain, serviceStartBound)
	t.Logf("user Broker pid before the simulated login: %d", beforePID)

	mutation := os.Getenv(mutationEnv)
	if mutation == "break-link" {
		peer.stop(t)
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

type systemPeer struct {
	pid     int
	done    chan struct{}
	log     *os.File
	stopped bool
}

func startSystemPeer(t *testing.T) *systemPeer {
	t.Helper()
	if _, err := unixPeerPID(systemSocketPath); err == nil {
		t.Fatalf("a system Broker already answers on %s; stop it before this test", systemSocketPath)
	}
	ensureSystemConfig(t)
	logFile, err := os.CreateTemp("", "peers-system-broker-*.log")
	if err != nil {
		t.Fatalf("creating the peer log: %v", err)
	}
	cmd := exec.Command("sudo", "-n", installedBinary, "service", "run", "--listen", ":"+reloginPeerPort)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		t.Fatalf("starting the peer Broker: %v", err)
	}
	peer := &systemPeer{pid: cmd.Process.Pid, done: make(chan struct{}), log: logFile}
	go func() { _ = cmd.Wait(); close(peer.done) }()
	t.Cleanup(func() { peer.stop(t) })

	dsutil.WaitFor(t, serviceStartBound, "the peer Broker socket "+systemSocketPath, func() (bool, string) {
		_, err := os.Stat(systemSocketPath)
		return err == nil, fmt.Sprint(err)
	})
	dsutil.WaitFor(t, serviceStartBound, "the peer Broker to listen on 127.0.0.1:"+reloginPeerPort, func() (bool, string) {
		conn, err := net.DialTimeout("tcp", "127.0.0.1:"+reloginPeerPort, 200*time.Millisecond)
		if err != nil {
			return false, err.Error()
		}
		_ = conn.Close()
		return true, ""
	})
	if pid, err := unixPeerPID(systemSocketPath); err == nil {
		peer.pid = pid
	}
	t.Logf("the peer Broker runs with pid %d on port %s", peer.pid, reloginPeerPort)
	return peer
}

func ensureSystemConfig(t *testing.T) {
	t.Helper()
	const path = "/etc/peers/config.yaml"
	if _, err := os.Stat(path); err == nil {
		return
	}
	if err := sudo("mkdir", "-p", filepath.Dir(path)); err != nil {
		t.Fatalf("creating the system configuration directory: %v", err)
	}
	tmp, err := os.CreateTemp("", "peers-system-config-*")
	if err != nil {
		t.Fatalf("creating the system configuration: %v", err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if _, err := tmp.WriteString("# system Broker configuration for the end-to-end test\n"); err != nil {
		_ = tmp.Close()
		t.Fatalf("writing the system configuration: %v", err)
	}
	if err := tmp.Close(); err != nil {
		t.Fatalf("closing the system configuration: %v", err)
	}
	if err := sudo("install", "-o", "root", "-g", "wheel", "-m", "0600", tmp.Name(), path); err != nil {
		t.Fatalf("installing the system configuration: %v", err)
	}
}

func (p *systemPeer) stop(t *testing.T) {
	t.Helper()
	if p.stopped {
		return
	}
	p.stopped = true
	if err := sudo("kill", "-TERM", strconv.Itoa(p.pid)); err != nil {
		t.Logf("stopping the peer Broker: %v", err)
	}
	// These bounds are failure-path escalations, not waits a correct run
	// depends on, so neither may fail the test.
	select {
	case <-p.done:
	case <-time.After(10 * time.Second):
		_ = sudo("kill", "-9", strconv.Itoa(p.pid))
		select {
		case <-p.done:
		case <-time.After(5 * time.Second):
			t.Logf("the peer Broker did not exit")
		}
	}
	_ = p.log.Close()
	if t.Failed() {
		if data, err := os.ReadFile(p.log.Name()); err == nil {
			t.Logf("peer Broker log:\n%s", data)
		}
	}
}

func unixPeerPID(path string) (int, error) {
	conn, err := net.DialTimeout("unix", path, time.Second)
	if err != nil {
		return 0, err
	}
	defer func() { _ = conn.Close() }()
	unixConn, ok := conn.(*net.UnixConn)
	if !ok {
		return 0, fmt.Errorf("%s is not a Unix socket", path)
	}
	raw, err := unixConn.SyscallConn()
	if err != nil {
		return 0, err
	}
	var (
		pid     int
		credErr error
	)
	if err := raw.Control(func(fd uintptr) {
		pid, credErr = unix.GetsockoptInt(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERPID)
	}); err != nil {
		return 0, err
	}
	if credErr != nil {
		return 0, credErr
	}
	if pid == 0 {
		return 0, fmt.Errorf("%s has no peer pid", path)
	}
	return pid, nil
}

func createSystemPairingKey(t *testing.T) string {
	t.Helper()
	binary, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	cmd := exec.Command("sudo", "-n", "env", roleEnv+"="+systemPairKeyRole, binary)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("creating a system pairing key: %v\n%s", err, stderr.String())
	}
	key := strings.TrimSpace(string(out))
	if key == "" {
		t.Fatal("the system pairing key is empty")
	}
	return key
}
