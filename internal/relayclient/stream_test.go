package relayclient

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/config"
)

// newStreamRecord returns a live record with a live registration token, for the
// stream reader tests.
func newStreamRecord(token uint64) *record {
	c := &Client{clock: realClock{}, logger: slog.Default()}
	return &record{
		client:    c,
		entry:     config.RelayEntry{Name: "home", Address: "relay.test:443"},
		phase:     phaseLive,
		liveToken: token,
		haltCh:    make(chan struct{}),
		logLimits: map[string]*logLimit{},
	}
}

// TestSupersededOnStaleStreamIsIgnored checks REQ-relay-050: a superseded event
// on a registration stream the record no longer uses changes nothing, while one
// on the current stream halts the record.
func TestSupersededOnStaleStreamIsIgnored(t *testing.T) {
	stale := newStreamRecord(2)
	sse := newSSEStream(strings.NewReader("event: superseded\ndata: {}\n\n"))
	stale.readStream(context.Background(), sse, 1, make(chan *Error, 1))
	if stale.isHalted() {
		t.Fatal("a superseded event on a stale stream halted the record")
	}

	current := newStreamRecord(1)
	sse = newSSEStream(strings.NewReader("event: superseded\ndata: {}\n\n"))
	current.readStream(context.Background(), sse, 1, make(chan *Error, 1))
	if !current.isHalted() {
		t.Fatal("a superseded event on the current stream did not halt the record")
	}
}
