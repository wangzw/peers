package harness

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path"
	"testing"

	"github.com/wangzw/peers/test/e2e/ctl"
)

const caCertificatesDir = "/usr/local/share/ca-certificates"

// TrustCA installs caPEM into the node's system certificate store as a root
// authority and rebuilds the bundle, so every process started afterwards
// verifies certificates issued by it. The node agent may write only the
// account home and /tmp, so the file is staged in /tmp and moved into place as
// root. Installing the same certificate twice is harmless.
func (c *Cluster) TrustCA(t testing.TB, node string, caPEM []byte) {
	t.Helper()
	client, ok := c.clients[node]
	if !ok {
		t.Fatalf("harness: cluster %s has no node %q", c.project, node)
	}
	sum := sha256.Sum256(caPEM)
	name := "peers-test-ca-" + hex.EncodeToString(sum[:]) + ".crt"
	staged := path.Join("/tmp", name)
	if err := client.WriteFile(context.Background(), ctl.FileWriteRequest{Path: staged, Data: caPEM, Mode: 0o644}); err != nil {
		t.Fatalf("harness: staging the test CA on node %s: %v", node, err)
	}
	c.Root(t, node, "mv", staged, path.Join(caCertificatesDir, name))
	c.Root(t, node, "update-ca-certificates")
}
