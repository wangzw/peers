//go:build peers_testenv

package broker

import (
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// TestFileSpliceOrdinaryWriteErrorEndsBothStreams checks that an ordinary write
// error on a local splice direction ends both streams promptly with
// connection_lost, so the adapters see the stream end and can reopen, instead
// of stopping only that direction while the other stream stays open. It uses
// the test hook that drops the first local transfer after a byte, as the
// conformance channel-sealed scenario does.
func TestFileSpliceOrdinaryWriteErrorEndsBothStreams(t *testing.T) {
	t.Setenv("PEERS_TEST_FILE_FORCE_SEALED", "1")
	t.Setenv("PEERS_TEST_FILE_DROP_LOCAL_AFTER", "1")
	previous := testDropLocalOnce.Swap(false)
	t.Cleanup(func() { testDropLocalOnce.Store(previous) })

	tb := newTransferBroker(t)
	_, _, senderStream, receiverStream := openLocalSplice(t, tb, transferTestOffer)

	// The first record passes; the hook drops the next write with an ordinary
	// error while both streams stay healthy.
	if err := senderStream.Send(transferRecord([]byte("a"))); err != nil {
		t.Fatalf("send the first record: %v", err)
	}
	if got := recvTransferRecord(t, receiverStream); string(got) != "a" {
		t.Fatalf("receiver got %q, want a", got)
	}
	if err := senderStream.Send(transferRecord([]byte("b"))); err != nil {
		t.Fatalf("send the second record: %v", err)
	}

	const endDeadline = eventTimeout
	streams := []struct {
		name   string
		stream localpb.Local_TransferClient
	}{
		{"sender", senderStream},
		{"receiver", receiverStream},
	}
	for _, s := range streams {
		next := startRecv(s.stream)
		select {
		case got := <-next:
			if got.err == nil {
				t.Fatalf("%s stream received %q after the write error, want it to end", s.name, got.rec)
			}
			if detail := errorDetailOf(t, got.err); detail.Code != localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST {
				t.Fatalf("%s stream ended with %v, want connection_lost", s.name, detail.Code)
			}
		case <-time.After(endDeadline):
			t.Fatalf("%s stream did not end within %s after the ordinary local write error", s.name, endDeadline)
		}
	}
}
