//go:build e2e_darwin

package dsutil

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/test/e2e/node"
)

// ConnectBroker pairs the Broker behind socket with address using key and
// returns the alias the pairing assigned.
func ConnectBroker(t *testing.T, socket, address, key string, timeout time.Duration) string {
	t.Helper()
	oracle, err := node.DialOracle(socket)
	if err != nil {
		t.Fatalf("dialing the Broker: %v", err)
	}
	defer func() { _ = oracle.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	resp, err := oracle.Connect(ctx, address, key)
	if err != nil {
		t.Fatalf("pairing with %s: %v", address, err)
	}
	alias := resp.GetAlias()
	if alias == "" {
		t.Fatal("the pairing returned an empty alias")
	}
	t.Logf("paired with %s as %q", address, alias)
	return alias
}

// WaitForLink waits for the Broker behind socket to report the link to alias
// as connected.
func WaitForLink(t *testing.T, socket, alias string, bound time.Duration) {
	t.Helper()
	WaitFor(t, bound, "the link to "+alias+" to be connected", func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		oracle, err := node.DialOracle(socket)
		if err != nil {
			return false, err.Error()
		}
		defer func() { _ = oracle.Close() }()
		resp, err := oracle.ListBrokers(ctx)
		if err != nil {
			return false, err.Error()
		}
		for _, broker := range resp.GetBrokers() {
			if broker.GetAlias() == alias {
				return broker.GetStatus() == localpb.BrokerStatus_BROKER_STATUS_CONNECTED,
					formatStatus(broker)
			}
		}
		return false, "alias " + alias + " is not listed"
	})
}

func formatStatus(broker *localpb.BrokerInfo) string {
	return fmt.Sprintf("status = %s, link = %s", broker.GetStatus(), broker.GetLinkState())
}
