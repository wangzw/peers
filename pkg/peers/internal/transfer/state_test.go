package transfer

import "testing"

func TestStateString(t *testing.T) {
	cases := map[State]string{
		0:                 "unknown",
		StateHashing:      "hashing",
		StateOffered:      "offered",
		StateAccepted:     "accepted",
		StateTransferring: "transferring",
		StateCompleted:    "completed",
		StateFailed:       "failed",
		StateDeclined:     "declined",
		StateCancelled:    "cancelled",
		StateExpired:      "expired",
	}
	for s, want := range cases {
		if got := s.String(); got != want {
			t.Errorf("State(%d).String() = %q, want %q", int(s), got, want)
		}
	}
}

func TestEventKindString(t *testing.T) {
	cases := map[EventKind]string{
		0:             "unknown",
		KindOffered:   "offered",
		KindOfferSent: "offer_sent",
		KindAccepted:  "accepted",
		KindDeclined:  "declined",
		KindReceived:  "received",
		KindCompleted: "completed",
		KindFailed:    "failed",
		KindCancelled: "cancelled",
		KindExpired:   "expired",
	}
	for k, want := range cases {
		if got := k.String(); got != want {
			t.Errorf("EventKind(%d).String() = %q, want %q", int(k), got, want)
		}
	}
}

func TestStateTerminal(t *testing.T) {
	terminal := []State{StateCompleted, StateFailed, StateDeclined, StateCancelled, StateExpired}
	for _, s := range terminal {
		if !s.terminal() {
			t.Errorf("%s.terminal() = false, want true", s)
		}
	}
	for _, s := range []State{StateHashing, StateOffered, StateAccepted, StateTransferring} {
		if s.terminal() {
			t.Errorf("%s.terminal() = true, want false", s)
		}
	}
}
