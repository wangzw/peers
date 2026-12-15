//go:build peers_testenv

package transfer

import (
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

var directTransportDropOnce atomic.Bool
var directTransportPauseOnce atomic.Bool

// testDirectTransportNoConnect makes the adapter skip the handoff connection
// when PEERS_TEST_FILE_HANDOFF_NO_CONNECT is "1".
func testDirectTransportNoConnect() bool {
	return os.Getenv("PEERS_TEST_FILE_HANDOFF_NO_CONNECT") == "1"
}

// testDirectTransportHello modifies the handoff hello for refusal tests.
func testDirectTransportHello(hello *localpb.DirectTransferHello) {
	if os.Getenv("PEERS_TEST_FILE_HANDOFF_WRONG_OFFER") == "1" {
		hello.OfferId = "00000000-0000-4000-8000-000000000000"
	}
	if os.Getenv("PEERS_TEST_FILE_HANDOFF_WRONG_TOKEN") == "1" && len(hello.Token) > 0 {
		hello.Token = append([]byte(nil), hello.Token...)
		hello.Token[0] ^= 0xff
	}
	if os.Getenv("PEERS_TEST_FILE_HANDOFF_WRONG_ROLE") == "1" && hello.Role != "" {
		if hello.Role == "sender" {
			hello.Role = "receiver"
		} else {
			hello.Role = "sender"
		}
	}
}

// testDirectTransportCapability omits the capability when
// PEERS_TEST_FILE_NO_DIRECT_TRANSPORT is "1", as an earlier adapter does.
func testDirectTransportCapability() bool {
	return os.Getenv("PEERS_TEST_FILE_NO_DIRECT_TRANSPORT") != "1"
}

// testDirectTransportDropAfter reports whether the receiver should close its
// direct socket once it verified PEERS_TEST_FILE_DIRECT_TRANSPORT_DROP_AFTER
// bytes, so an end-to-end test exercises resume.
func testDirectTransportDropAfter(verified uint64) bool {
	value := os.Getenv("PEERS_TEST_FILE_DIRECT_TRANSPORT_DROP_AFTER")
	if value == "" {
		return false
	}
	limit, err := strconv.ParseUint(value, 10, 64)
	if err != nil || verified < limit {
		return false
	}
	return directTransportDropOnce.CompareAndSwap(false, true)
}

// testDirectTransportPause blocks the receiver once it verified the configured
// byte count, so a test can inspect or cancel the transfer.
func testDirectTransportPause(verified uint64) {
	value := os.Getenv("PEERS_TEST_FILE_DIRECT_TRANSPORT_PAUSE_AFTER")
	if value == "" {
		return
	}
	limitText, durationText, hasDuration := strings.Cut(value, ":")
	limit, err := strconv.ParseUint(limitText, 10, 64)
	if err != nil || verified < limit {
		return
	}
	delay := 15 * time.Second
	if hasDuration {
		ms, err := strconv.ParseInt(durationText, 10, 64)
		if err != nil || ms < 0 {
			return
		}
		delay = time.Duration(ms) * time.Millisecond
	}
	if directTransportPauseOnce.CompareAndSwap(false, true) {
		time.Sleep(delay)
	}
}

// testDirectTransportCompleted writes PEERS_TEST_FILE_DIRECT_TRANSPORT_DONE_MARKER
// after a direct-transport receiver publishes, proving the direct path ran.
func testDirectTransportCompleted() {
	path := os.Getenv("PEERS_TEST_FILE_DIRECT_TRANSPORT_DONE_MARKER")
	if path == "" {
		return
	}
	_ = os.WriteFile(path, []byte("direct"), 0o600)
}
