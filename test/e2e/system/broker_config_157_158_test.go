//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	// proxyVarsRelayName is the Broker's relay entry the test reaches only
	// through the test CONNECT proxy.
	proxyVarsRelayName = "proxied"

	// proxyVarsRelayUser is the relay user whose key the entry holds.
	proxyVarsRelayUser = "proxied"

	// proxyVarsRelayPort is the port the relay serves on. The relay listens on
	// loopback only and advertises the container's address, so a direct dial to
	// the entry fails and only the proxy's redirect reaches the relay.
	proxyVarsRelayPort = "17444"

	// proxyVarsNextArtifact and proxyVarsNextChecksums stage the release the
	// update serves. The content is the next release with only the relay unit
	// marker, so no other scenario stages this name.
	proxyVarsNextArtifact  = "proxy-vars-next-" + relayUpdateNewVersion + ".tar.gz"
	proxyVarsNextChecksums = "proxy-vars-next-checksums-" + relayUpdateNewVersion + ".txt"

	// proxyVarsBound bounds a wait that spans a service restart and the Broker's
	// re-registration through the proxy.
	proxyVarsBound = 60 * time.Second
)

// TestProxyVariablesKeptAcrossReinstallAndUpdate covers REQ-broker-config-157
// and REQ-broker-config-158 on Linux at the system level: HTTPS_PROXY and
// NO_PROXY in a drop-in of the Broker and the relay services survive
// `peers service install` run again and `peers update`, systemctl still shows
// them, and the Broker still registers at its relay through the proxy that the
// variables name. The relay is reachable only through that proxy: it listens on
// loopback and its advertising address is the container's own address, so a
// direct dial is refused.
func TestProxyVariablesKeptAcrossReinstallAndUpdate(t *testing.T) {
	if !syscontainer.InContainer() {
		relayUpdateStageOld(t)
		relayUpdateStageNextRelease(t, proxyVarsNextArtifact, proxyVarsNextChecksums)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-088"))
		return
	}

	target := proxyVarsTarget(t)
	proxy := proxyVarsStartProxy(t, target)
	proxyURL := "http://" + proxy.Addr()

	proxyVarsInstall(t, target)
	// The relay listens on loopback, so the advertised address is unreachable
	// directly and the proxy's redirect is the only way to it.
	if conn, err := net.DialTimeout("tcp", target, 2*time.Second); err == nil {
		_ = conn.Close()
		t.Fatalf("a direct dial to %s succeeded, want the relay reachable only through the proxy", target)
	}

	brokerUnit := brokerUnitPath(t, "root")
	relayUnit := relayFilesFor(t, "root").Unit
	proxyVarsWriteDropIn(t, brokerUnit, proxyURL)
	proxyVarsWriteDropIn(t, relayUnit, proxyURL)
	mustRun(t, "root", nil, "systemctl", "daemon-reload")
	mustRun(t, "root", nil, "systemctl", "restart", relayUnitName)
	waitRelayRunning(t, "root", relayUpdateOldVersion)
	mustRun(t, "root", nil, "systemctl", "restart", "peers.service")
	selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, relayUpdateOldVersion)

	proxyVarsWaitRegistered(t, proxy, target, proxy.Addr(), 0)
	proxyVarsAssertEnvironment(t, brokerUnit, "Broker", proxyURL)
	proxyVarsAssertEnvironment(t, relayUnit, "relay", proxyURL)

	t.Run("REQ-broker-config-157 install again keeps the proxy variables", func(t *testing.T) {
		beforeConnects := proxyVarsConnectCount(proxy, target)
		beforeBroker, _ := relayUpdateBrokerPID(t, "root")
		brokerDropIn := proxyVarsReadDropIn(t, brokerUnit)
		relayDropIn := proxyVarsReadDropIn(t, relayUnit)

		mustRun(t, "root", nil, selfUpdateBinary, "service", "install")
		if after, _ := relayUpdateBrokerPID(t, "root"); after == beforeBroker {
			t.Errorf("the Broker kept main process id %d across the reinstall, want it restarted", beforeBroker)
		}
		proxyVarsAssertEnvironment(t, brokerUnit, "Broker", proxyURL)
		proxyVarsWaitRegistered(t, proxy, target, proxy.Addr(), beforeConnects)
		proxyVarsAssertDropIn(t, brokerUnit, brokerDropIn)
		proxyVarsAssertDropIn(t, relayUnit, relayDropIn)

		// The relay service, installed again over itself.
		beforeConnects = proxyVarsConnectCount(proxy, target)
		beforeRelay, _ := relayMainPID(t, "root")
		mustRun(t, "root", nil, selfUpdateBinary, "service", "install", "--relay")
		waitRelayRunning(t, "root", relayUpdateOldVersion)
		if after, _ := relayMainPID(t, "root"); after == beforeRelay {
			t.Errorf("the relay kept main process id %d across the reinstall, want it restarted", beforeRelay)
		}
		proxyVarsAssertEnvironment(t, relayUnit, "relay", proxyURL)
		proxyVarsWaitRegistered(t, proxy, target, proxy.Addr(), beforeConnects)
		proxyVarsAssertDropIn(t, brokerUnit, brokerDropIn)
		proxyVarsAssertDropIn(t, relayUnit, relayDropIn)
	})

	t.Run("REQ-broker-config-158 update keeps the proxy variables", func(t *testing.T) {
		fake := relayUpdateFake(t, proxyVarsNextArtifact, proxyVarsNextChecksums)
		beforeConnects := proxyVarsConnectCount(proxy, target)
		beforeBroker, _ := relayUpdateBrokerPID(t, "root")
		beforeRelay, _ := relayMainPID(t, "root")
		brokerDropIn := proxyVarsReadDropIn(t, brokerUnit)
		relayDropIn := proxyVarsReadDropIn(t, relayUnit)

		res := relayUpdateRunSystemSuccess(t, fake)
		relayUpdateAssertSuccess(t, res,
			"Installed peers "+relayUpdateNewVersion+" at "+selfUpdateBinary+".",
			relayUpdateRestartedLine("system", "Broker"),
			relayUpdateRestartedLine("system", "relay"))

		if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+relayUpdateNewVersion {
			t.Fatalf("the installed binary reports %q, want %q", got, "peers "+relayUpdateNewVersion)
		}
		selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, relayUpdateNewVersion)
		waitRelayRunning(t, "root", relayUpdateNewVersion)
		if after, _ := relayUpdateBrokerPID(t, "root"); after == beforeBroker {
			t.Errorf("the Broker kept main process id %d across the update, want it restarted", beforeBroker)
		}
		if after, _ := relayMainPID(t, "root"); after == beforeRelay {
			t.Errorf("the relay kept main process id %d across the update, want it restarted", beforeRelay)
		}

		proxyVarsAssertEnvironment(t, brokerUnit, "Broker", proxyURL)
		proxyVarsAssertEnvironment(t, relayUnit, "relay", proxyURL)
		// The next release's marker in the rewritten relay unit proves the
		// post-update step rewrote it rather than leaving the old definition.
		if got := string(updateReadFile(t, relayUnit)); !strings.Contains(got, relayNextUnitEnv) {
			t.Errorf("the updated relay unit does not carry the next release's %s:\n%s", relayNextUnitEnv, got)
		}
		proxyVarsWaitRegistered(t, proxy, target, proxy.Addr(), beforeConnects)
		proxyVarsAssertDropIn(t, brokerUnit, brokerDropIn)
		proxyVarsAssertDropIn(t, relayUnit, relayDropIn)
	})
}

// proxyVarsTarget returns the container's non-loopback address with the relay
// port: the address the relay advertises and the only CONNECT target the proxy
// redirects to the loopback listener.
func proxyVarsTarget(t *testing.T) string {
	t.Helper()

	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatalf("listing the container's addresses: %v", err)
	}
	for _, addr := range addrs {
		ipNet, ok := addr.(*net.IPNet)
		if !ok {
			continue
		}
		ip := ipNet.IP.To4()
		if ip == nil || ip.IsLoopback() {
			continue
		}
		return net.JoinHostPort(ip.String(), proxyVarsRelayPort)
	}
	t.Fatal("the container has no non-loopback IPv4 address")
	return ""
}

// proxyVarsStartProxy starts the test CONNECT proxy and redirects the relay's
// advertised address to its loopback listener.
func proxyVarsStartProxy(t *testing.T, target string) *node.ConnectProxy {
	t.Helper()

	proxy, err := node.StartConnectProxy(node.ConnectProxyConfig{
		Listen:   "127.0.0.1:0",
		Redirect: map[string]string{target: net.JoinHostPort("127.0.0.1", proxyVarsRelayPort)},
	})
	if err != nil {
		t.Fatalf("starting the test CONNECT proxy: %v", err)
	}
	t.Cleanup(func() { _ = proxy.Close() })
	return proxy
}

// proxyVarsInstall installs the old release as the system relay and Broker
// services, with the relay serving the advertised address on loopback only.
func proxyVarsInstall(t *testing.T, target string) {
	t.Helper()

	setConfigValues(t, "root", relayFilesFor(t, "root").Config, map[string]any{
		"relay.address": target,
		"relay.listen":  net.JoinHostPort("127.0.0.1", proxyVarsRelayPort),
		"relay.tls":     "self_signed",
		"update.check":  false,
	})
	syscontainer.CopyReleaseArtifact(t, relayUpdateOldArtifact, selfUpdateBinary, 0o755)
	mustRun(t, "root", nil, "chown", "0:0", selfUpdateBinary)
	mustRun(t, "root", nil, "chmod", "0755", selfUpdateBinary)
	mustRun(t, "root", nil, selfUpdateBinary, "service", "install", "--relay")
	waitRelayRunning(t, "root", relayUpdateOldVersion)

	key := issueRelayKey(t, "root", proxyVarsRelayUser)
	setConfigValues(t, "root", selfUpdateConfigPath, map[string]any{
		"broker.listen": ":17443",
		"update.check":  false,
		"relays." + proxyVarsRelayName + ".address":           target,
		"relays." + proxyVarsRelayName + ".api_key":           key,
		"relays." + proxyVarsRelayName + ".trust_self_signed": true,
	})
	mustRun(t, "root", nil, selfUpdateBinary, "service", "install")
	selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, relayUpdateOldVersion)
}

// proxyVarsWriteDropIn writes the proxy variables to a drop-in of unit; the
// caller reloads the service manager.
func proxyVarsWriteDropIn(t *testing.T, unit, proxyURL string) {
	t.Helper()

	writeOwnedFile(t, proxyVarsDropInPath(unit),
		[]byte("[Service]\nEnvironment=HTTPS_PROXY="+proxyURL+"\nEnvironment=NO_PROXY=127.0.0.1\n"), 0, 0, 0o644)
}

// proxyVarsDropInPath is the drop-in the test writes for unit.
func proxyVarsDropInPath(unit string) string {
	return filepath.Join(unit+".d", "proxy.conf")
}

// proxyVarsReadDropIn returns the drop-in's bytes.
func proxyVarsReadDropIn(t *testing.T, unit string) []byte {
	t.Helper()

	data, err := os.ReadFile(proxyVarsDropInPath(unit))
	if err != nil {
		t.Fatalf("reading the drop-in of %s: %v", unit, err)
	}
	return data
}

// proxyVarsAssertDropIn checks that the step left the drop-in byte for byte.
func proxyVarsAssertDropIn(t *testing.T, unit string, want []byte) {
	t.Helper()

	if got := proxyVarsReadDropIn(t, unit); string(got) != string(want) {
		t.Errorf("the drop-in of %s changed across the step\nbefore:\n%s\nafter:\n%s", unit, want, got)
	}
}

// proxyVarsAssertEnvironment checks that systemctl still shows the variables
// for unitPath's unit and that the running kind service carries them.
func proxyVarsAssertEnvironment(t *testing.T, unitPath, kind, proxyURL string) {
	t.Helper()

	name := filepath.Base(unitPath)
	res := runWithEnv(t, "root", nil, "systemctl", "show", "-p", "Environment", name)
	if res.ExitCode != 0 {
		t.Fatalf("systemctl show -p Environment %s: exit %d\nstdout:\n%s\nstderr:\n%s",
			name, res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{"HTTPS_PROXY=" + proxyURL, "NO_PROXY=127.0.0.1"} {
		if !strings.Contains(res.Stdout, want) {
			t.Errorf("systemctl show -p Environment %s does not carry %q:\n%s", name, want, res.Stdout)
		}
	}
	relayUpdateAssertProcessEnvironment(t, "root", kind, "HTTPS_PROXY="+proxyURL, "NO_PROXY=127.0.0.1")
}

// proxyVarsWaitRegistered waits until the proxy recorded a CONNECT beyond
// before and the Broker reports the relay registered through the proxy.
func proxyVarsWaitRegistered(t *testing.T, proxy *node.ConnectProxy, target, proxyAddr string, before int) {
	t.Helper()

	harness.Eventually(t, proxyVarsBound, "the Broker to register at the relay through the proxy", func() (bool, string) {
		if n := proxyVarsConnectCount(proxy, target); n <= before {
			return false, fmt.Sprintf("%d CONNECTs to the relay, want more than %d", n, before)
		}
		res := runWithEnv(t, "root", nil, syscontainer.PeersBinary(), "service", "status")
		if res.ExitCode != 0 {
			return false, fmt.Sprintf("peers service status exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if want := "relay " + proxyVarsRelayName + ": reached through proxy " + proxyAddr; !strings.Contains(res.Stdout, want) {
			return false, "the status does not state " + want + ":\n" + res.Stdout
		}
		for _, line := range strings.Split(res.Stdout, "\n") {
			fields := strings.Fields(line)
			if len(fields) >= 3 && fields[0] == proxyVarsRelayName && fields[2] == "registered" {
				return true, ""
			}
		}
		return false, "the relay row is not registered:\n" + res.Stdout
	})
}

// proxyVarsConnectCount returns how many CONNECTs to target the proxy recorded.
func proxyVarsConnectCount(proxy *node.ConnectProxy, target string) int {
	n := 0
	for _, record := range proxy.Connects() {
		if record.Target == target {
			n++
		}
	}
	return n
}
