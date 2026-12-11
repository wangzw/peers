//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	brokerRunLevelSystemPort = "17461"
	brokerRunLevelPeerPort   = "17462"
	brokerRunLevelRootPort   = "17463"
	brokerRunLevelOtherPort  = "17464"

	brokerRunLevelSystemAlias = "run-level-system"
	brokerRunLevelPeerAlias   = "run-level-peer"
	brokerRunLevelRootAlias   = "run-level-root"
)

// TestBrokerRunLevel checks REQ-broker-config-118: peers-broker run started by
// root serves the system level's configuration file, and started by an ordinary
// account serves that account's, each on its own listen port and under its own
// alias. The root account's configuration file names a third port and alias, so
// a run that read it instead of the system file shows them.
func TestBrokerRunLevel(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	writeAccountFile(t, "root", "/root/.peers/config.yaml",
		fmt.Sprintf("broker:\n  alias: %s\n  listen: \"127.0.0.1:%s\"\n", brokerRunLevelRootAlias, brokerRunLevelRootPort))
	writeAccountFile(t, "peer", "/home/peer/.peers/config.yaml",
		fmt.Sprintf("broker:\n  alias: %s\n  listen: \"127.0.0.1:%s\"\n", brokerRunLevelPeerAlias, brokerRunLevelPeerPort))
	writeAccountFile(t, "other", "/home/other/.peers/config.yaml",
		fmt.Sprintf("broker:\n  listen: \"127.0.0.1:%s\"\n", brokerRunLevelOtherPort))

	// other's Broker is the peer that pairs with whichever Broker the run
	// starts.
	syscontainer.StartUserBroker(t, "other")

	t.Run("REQ-broker-config-118 as root the system level", func(t *testing.T) {
		system := syscontainer.StartSystemBroker(t,
			fmt.Sprintf("broker:\n  alias: %s\n  listen: \"127.0.0.1:%s\"\n", brokerRunLevelSystemAlias, brokerRunLevelSystemPort))
		defer system.Stop(t)

		brokerRunLevelWaitListening(t, brokerRunLevelSystemPort)
		brokerRunLevelAssertNotListening(t, brokerRunLevelRootPort)

		key, address := levelOutKeyCreate(t, "root", "system")
		alias := levelOutConnect(t, "other", address, key, "user")
		if alias != brokerRunLevelSystemAlias {
			t.Errorf("a peer pairing with the Broker root runs sees alias %q, want the system level's %q",
				alias, brokerRunLevelSystemAlias)
		} else {
			levelOutPeers(t, "other", "broker", "disconnect", alias)
		}
	})

	t.Run("REQ-broker-config-118 as an account its user level", func(t *testing.T) {
		syscontainer.StartUserBroker(t, "peer")

		brokerRunLevelWaitListening(t, brokerRunLevelPeerPort)
		brokerRunLevelAssertNotListening(t, brokerRunLevelRootPort)
		brokerRunLevelAssertNotListening(t, brokerRunLevelSystemPort)

		key, address := levelOutKeyCreate(t, "peer", "user")
		if alias := levelOutConnect(t, "other", address, key, "user"); alias != brokerRunLevelPeerAlias {
			t.Errorf("a peer pairing with the Broker peer runs sees alias %q, want the account's %q",
				alias, brokerRunLevelPeerAlias)
		}
	})
}

// brokerRunLevelWaitListening waits until a TCP connection to the loopback
// address on port succeeds.
func brokerRunLevelWaitListening(t *testing.T, port string) {
	t.Helper()

	address := "127.0.0.1:" + port
	harness.Eventually(t, 20*time.Second, "a listener on "+address, func() (bool, string) {
		conn, err := net.DialTimeout("tcp", address, time.Second)
		if err != nil {
			return false, err.Error()
		}
		_ = conn.Close()
		return true, ""
	})
}

// brokerRunLevelAssertNotListening requires that nothing accepts a connection
// on the loopback address on port.
func brokerRunLevelAssertNotListening(t *testing.T, port string) {
	t.Helper()

	address := "127.0.0.1:" + port
	conn, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		return
	}
	_ = conn.Close()
	t.Errorf("a process listens on %s, want nothing there", address)
}
