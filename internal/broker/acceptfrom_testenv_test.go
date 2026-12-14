//go:build peers_testenv

package broker

import (
	"os"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// TestAcceptFromTwoDigitPrefix checks that with the shortest prefix lowered to
// two digits, set_config refuses an entry two peers share and the same entry in a
// loaded list matches neither.
func TestAcceptFromTwoDigitPrefix(t *testing.T) {
	t.Setenv("PEERS_TEST_ACCEPT_FROM_MIN_PREFIX", "2")
	restore := config.ApplyAcceptFromMinPrefixForTest()
	t.Cleanup(restore)

	self := mustFP(t, strings.Repeat("a", 64))
	sharedA := mustFP(t, "6e"+strings.Repeat("1", 62))
	sharedB := mustFP(t, "6e"+strings.Repeat("2", 62))
	tb := newTestBroker(t, func(d *Deps) {
		d.Pairing = &fingerprintPairing{
			fakePairing: &fakePairing{peers: []pairing.Peer{
				peerRef("hostB", sharedA),
				peerRef("hostC", sharedB),
			}},
			fingerprint: self,
		}
	})
	tb.cfg.setValue("files.accept_from", config.Value{Kind: config.KindStringList, Strings: []string{"*"}})
	tb.b.startAcceptFrom()

	ctx := auditCallerContext(uint32(os.Geteuid()), "alice")
	_, err := tb.b.SetConfig(ctx, &localpb.SetConfigRequest{Key: "files.accept_from", Value: "['*@6e']"})
	detail := errorDetailOf(t, err)
	if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("code = %v, want INVALID_ARGUMENT", detail.GetCode())
	}
	if !strings.Contains(detail.GetMessage(), "names more than one Broker") {
		t.Errorf("message = %q, want the more-than-one-Broker text", detail.GetMessage())
	}

	// The same entry in a loaded list resolves to no Broker, so it matches
	// neither peer.
	tb.cfg.setValue("files.accept_from", config.Value{Kind: config.KindStringList, Strings: []string{"*@6e"}})
	if tb.b.acceptFrom.allows([32]byte(sharedA), "any") || tb.b.acceptFrom.allows([32]byte(sharedB), "any") {
		t.Error("an ambiguous entry in a loaded list matched a sender")
	}
}
