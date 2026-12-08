package helperpb_test

import (
	"testing"

	"github.com/wangzw/peers/internal/broker/helperpb"
)

// TestProtocolVersionIsOne pins the access-check protocol version at 1.
func TestProtocolVersionIsOne(t *testing.T) {
	if helperpb.ProtocolVersion != 1 {
		t.Fatalf("ProtocolVersion = %d, want 1", helperpb.ProtocolVersion)
	}
}
