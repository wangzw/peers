//go:build realagent

package realagent

import (
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/testkit/socktest"
)

// scenarioSocketRel is the longest path from a scenario root to an inbox socket
// the harness binds on the host, so a root that holds this path holds every
// one the harness binds.
const scenarioSocketRel = "senderpeer/inbox.sock"

// scenarioRoot returns the host directory a scenario mounts at MountPath. The
// inbox sockets bind on the host, and sun_path is 103 bytes, so socktest.DirRel
// creates the root under TMPDIR only when scenarioSocketRel fits there, and
// under /tmp otherwise; t.TempDir names its root after the test and can exceed
// that. The directory is removed in its cleanup, which runs after the
// container's because driver.Start registers its own later.
func scenarioRoot(t *testing.T) string {
	t.Helper()
	return socktest.DirRel(t, "realagent", scenarioSocketRel)
}

// TestScenarioRootBindsInboxUnderLongTmpdir checks that a TMPDIR too long for
// an inbox socket path does not stop the harness binding it: the scenario root
// falls back to a shorter directory, and the inbox socket binds.
func TestScenarioRootBindsInboxUnderLongTmpdir(t *testing.T) {
	long := filepath.Join(t.TempDir(), strings.Repeat("x", 100))
	if err := os.MkdirAll(long, 0o755); err != nil {
		t.Fatalf("creating the long TMPDIR: %v", err)
	}
	if got := len(filepath.Join(long, "realagent0123456789", scenarioSocketRel)); got <= socktest.MaxPath {
		t.Fatalf("the long TMPDIR leaves a %d-byte inbox socket path, within the %d-byte budget; the test proves nothing", got, socktest.MaxPath)
	}
	t.Setenv("TMPDIR", long)

	root := scenarioRoot(t)
	socket := filepath.Join(root, scenarioSocketRel)
	if err := os.MkdirAll(filepath.Dir(socket), 0o755); err != nil {
		t.Fatalf("creating the inbox directory: %v", err)
	}
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("binding the inbox socket %q (%d bytes): %v", socket, len(socket), err)
	}
	if err := listener.Close(); err != nil {
		t.Fatalf("closing the inbox socket: %v", err)
	}
	if strings.HasPrefix(root, long+string(filepath.Separator)) {
		t.Fatalf("the scenario root %q stayed under the long TMPDIR %q", root, long)
	}
}
