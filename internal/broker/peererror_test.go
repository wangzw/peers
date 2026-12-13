package broker

import (
	"testing"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// TestPeerErrorBusyOnlyForFileOffer checks that busy is kept only for a file
// offer and otherwise becomes delivery_unknown.
func TestPeerErrorBusyOnlyForFileOffer(t *testing.T) {
	d := newDelivery(deliveryDeps{})
	peer := fakenetPeer(20)
	detail := &localpb.ErrorDetail{
		Code:    localpb.ErrorCode_ERROR_CODE_BUSY,
		Message: "Not sent: frontend has too many open file offers",
	}
	if got := d.peerError(peer, "hostB", detail, true); got.Code != localpb.ErrorCode_ERROR_CODE_BUSY {
		t.Fatalf("file offer busy = %v, want busy", got.Code)
	}
	if got := d.peerError(peer, "hostB", detail, false); got.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		t.Fatalf("non-offer busy = %v, want delivery_unknown", got.Code)
	}
}
