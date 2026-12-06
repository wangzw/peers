package node

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

// TestRelayClientMalformedEventIsAVisibleBadEvent checks that an event whose
// data does not decode is recorded as a bad event, not under the event name it
// claimed.
func TestRelayClientMalformedEventIsAVisibleBadEvent(t *testing.T) {
	leg := &relayClientLeg{done: make(chan struct{}), first: make(chan RelayClientAnswer, 1)}
	// The relay advertises a dial event whose data is not a dial object. The
	// stream has no registered event, so the connection is never touched.
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader("event: dial\ndata: not json\n\n")),
	}
	leg.readRegistrationStream(nil, resp)

	events := leg.eventsResult()
	sawBad := false
	for _, event := range events.Events {
		if event.Kind == "dial" {
			t.Fatalf("node: a malformed dial was recorded as a dial event: %+v", event)
		}
		if event.Kind == "bad event" {
			sawBad = true
		}
	}
	if !sawBad {
		t.Fatalf("node: events = %+v, want a bad event marker", events.Events)
	}
}
