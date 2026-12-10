package harness

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path"
	"testing"

	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// TrustCA makes host trust the authority in caPEM for every process the harness
// starts after the call. The file goes through the node agent into the trust
// directory, which a child reads as SSL_CERT_DIR; a process already running
// keeps the roots it started with, and installing the same certificate twice is
// harmless. The directory is created 0755 and must belong to the node's account
// and not be writable by group or others, so every process the node starts can
// read the authorities and none can replace them; the control directory above
// it is reachable only by that account.
func (c *Cluster) TrustCA(t testing.TB, host string, caPEM []byte) {
	t.Helper()
	client, ok := c.clients[host]
	if !ok {
		t.Fatalf("harness: cluster %s has no node %q", c.project, host)
	}
	if err := client.EnsureTrustDir(context.Background()); err != nil {
		t.Fatalf("harness: preparing the trust directory on node %s: %v", host, err)
	}
	sum := sha256.Sum256(caPEM)
	name := "peers-test-ca-" + hex.EncodeToString(sum[:]) + ".crt"
	if err := client.WriteFile(context.Background(), ctl.FileWriteRequest{
		Path: path.Join(node.TrustDir, name),
		Data: caPEM,
		Mode: 0o644,
	}); err != nil {
		t.Fatalf("harness: writing the test CA on node %s: %v", host, err)
	}
}
