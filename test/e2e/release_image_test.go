//go:build e2e

package e2e

import (
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
)

// TestReleaseImageV063NodeStarts checks that a node on the v0.6.3 image starts
// that release's Broker with its own command tree and that the Broker reports
// version 0.6.3.
func TestReleaseImageV063NodeStarts(t *testing.T) {
	t.Parallel()
	image := harness.ReleaseImage(t, "v0.6.3")
	c := harness.Up(t, harness.TopoFlat(2).WithHostImage("hostB", image))
	hostB := c.Node("hostB")

	start := hostB.StartBroker(t, harness.BrokerSpec{Args: []string{"--user"}})
	if !start.Running {
		t.Fatalf("the v0.6.3 Broker did not start: exit %d, stderr %q", start.ExitCode, start.StderrLast)
	}

	res, detail := hostB.Oracle().Status(t)
	if detail != nil {
		t.Fatalf("Status on the v0.6.3 Broker: %v", detail)
	}
	if res.GetCurrentVersion() != "0.6.3" {
		t.Fatalf("current_version = %q, want 0.6.3", res.GetCurrentVersion())
	}
}
