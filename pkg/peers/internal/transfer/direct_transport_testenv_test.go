//go:build peers_testenv

package transfer

import (
	"bytes"
	"os"
	"testing"

	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// TestDirectTransportOldCapabilityFallsBack checks that an adapter without the
// direct-transport capability takes the sealed splice, as a release before the
// direct transport does.
func TestDirectTransportOldCapabilityFallsBack(t *testing.T) {
	t.Setenv("PEERS_TEST_FILE_NO_DIRECT_TRANSPORT", "1")
	s := newDirectTestServer(t, directTestOptions{})
	p := newChannelPair(t, nil, peerstest.Handlers{Transfer: s.serve})
	_, _, content := p.startChannelTransfer(t)
	p.awaitBoth(t)
	got, err := os.ReadFile(p.bEng.Transfers().Incoming[0].LocalPath)
	if err != nil || !bytes.Equal(got, content) {
		t.Fatalf("received file differs: %v", err)
	}
	s.mu.Lock()
	handoffs, splices := s.handoffs, s.splices
	s.mu.Unlock()
	if handoffs != 0 || splices != 1 {
		t.Fatalf("handoffs=%d splices=%d, want 0/1", handoffs, splices)
	}
}
