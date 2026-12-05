package relayserver

import (
	"context"
	"testing"
	"time"
)

func runForwardForFrames(t *testing.T, sides sideInfo) (dialer, target *memoryDataConn, bw *fakeBandwidth, m *meter, done <-chan closeResult, cancel context.CancelFunc) {
	t.Helper()
	dialer = newMemoryDataConn()
	target = newMemoryDataConn()
	bw = newFakeBandwidth()
	m = testMeter()
	ctx, cancel := context.WithCancel(context.Background())
	results := make(chan closeResult, 1)
	go func() { results <- forward(ctx, dialer, target, sides, bw, m) }()
	return dialer, target, bw, m, results, cancel
}

func frameSides() sideInfo {
	return sideInfo{
		dialerUser:   "alice",
		targetUser:   "bob",
		idleTimeout:  func() time.Duration { return time.Hour },
		pingInterval: time.Hour,
		frameTimeout: time.Hour,
		writeTimeout: time.Hour,
	}
}

// TestForwardFramingCloses checks that a text, oversized, empty, fragmented or
// otherwise malformed message closes the sending side with its cause and the
// other with peer_closed.
func TestForwardFramingCloses(t *testing.T) {
	tests := []struct {
		name string
		kind testFrameKind
		body []byte
		want closeCause
	}{
		{name: "text", kind: testText, body: []byte("hello"), want: causeTextMessage},
		{name: "too_big", kind: testTooBig, body: []byte("big"), want: causeMessageTooBig},
		{name: "fragmented", kind: testFragmented, body: []byte("part"), want: causeProtocolError},
		{name: "protocol", kind: testProtocol, body: []byte("bad"), want: causeProtocolError},
		{name: "empty_binary", kind: testBinary, body: nil, want: causeProtocolError},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dialer, target, _, _, done, cancel := runForwardForFrames(t, frameSides())
			defer cancel()

			dialer.send(test.kind, test.body)
			result := waitForward(t, done)
			if result.cause != test.want {
				t.Fatalf("closeResult cause = %v, want %v", result.cause, test.want)
			}
			_, _, _, dialerCloses, dialerCause := dialer.snapshot()
			_, _, _, targetCloses, targetCause := target.snapshot()
			if dialerCloses != 1 || targetCloses != 1 {
				t.Fatalf("close calls = %d/%d, want 1/1", dialerCloses, targetCloses)
			}
			if dialerCause != test.want {
				t.Fatalf("dialer close cause = %v, want %v", dialerCause, test.want)
			}
			if targetCause != causePeerClosed {
				t.Fatalf("target close cause = %v, want peer_closed", targetCause)
			}
		})
	}
}

// TestForwardCloseFrame checks that a side that sends a close frame ends the
// relayed connection with peer_closed.
func TestForwardCloseFrame(t *testing.T) {
	dialer, target, _, _, done, cancel := runForwardForFrames(t, frameSides())
	defer cancel()

	dialer.send(testClose, []byte("bye"))
	result := waitForward(t, done)
	if result.cause != causePeerClosed {
		t.Fatalf("closeResult cause = %v, want peer_closed", result.cause)
	}
	_, _, _, _, dialerCause := dialer.snapshot()
	_, _, _, _, targetCause := target.snapshot()
	if dialerCause != causeSelfClosed {
		t.Fatalf("dialer close cause = %v, want the self-closed cause", dialerCause)
	}
	if targetCause != causePeerClosed {
		t.Fatalf("target close cause = %v, want peer_closed", targetCause)
	}
}

// TestForwardAnswersOnePingPerSecond checks that two Pings within one second
// get one Pong carrying the first Ping's payload.
func TestForwardAnswersOnePingPerSecond(t *testing.T) {
	dialer, _, _, _, done, cancel := runForwardForFrames(t, frameSides())

	dialer.send(testPing, []byte("first"))
	dialer.send(testPing, []byte("second"))

	select {
	case payload := <-dialer.pongCh:
		if string(payload) != "first" {
			t.Fatalf("Pong payload = %q, want %q", payload, "first")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no Pong")
	}
	select {
	case payload := <-dialer.pongCh:
		t.Fatalf("second Pong in the same second with payload %q", payload)
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	waitForward(t, done)
}

// TestForwardPongAllowance checks that Pongs answering the relay's own Pings
// do not count, that two counted control frames a second do not close a side,
// and that a third counted control frame within one second does.
func TestForwardPongAllowance(t *testing.T) {
	t.Run("answering relay pings", func(t *testing.T) {
		sides := frameSides()
		sides.pingInterval = 20 * time.Millisecond
		dialer, _, _, _, done, cancel := runForwardForFrames(t, sides)
		defer cancel()

		for range 5 {
			waitForSignal(t, dialer.pingCh, "a relay Ping")
			dialer.send(testPong, nil)
		}
		time.Sleep(50 * time.Millisecond)
		_, _, _, dialerCloses, _ := dialer.snapshot()
		if dialerCloses != 0 {
			t.Fatal("Pongs answering the relay's Pings counted as control frames")
		}
		cancel()
		waitForward(t, done)
	})

	t.Run("third within one second", func(t *testing.T) {
		dialer, target, _, _, done, cancel := runForwardForFrames(t, frameSides())
		defer cancel()

		dialer.send(testPong, nil)
		dialer.send(testPong, nil)
		dialer.send(testPong, nil)
		result := waitForward(t, done)
		if result.cause != causeProtocolError {
			t.Fatalf("closeResult cause = %v, want protocol_error", result.cause)
		}
		_, _, _, _, dialerCause := dialer.snapshot()
		_, _, _, _, targetCause := target.snapshot()
		if dialerCause != causeProtocolError {
			t.Fatalf("dialer close cause = %v, want protocol_error", dialerCause)
		}
		if targetCause != causePeerClosed {
			t.Fatalf("target close cause = %v, want peer_closed", targetCause)
		}
	})

	t.Run("several windows", func(t *testing.T) {
		dialer, _, _, _, done, cancel := runForwardForFrames(t, frameSides())
		defer cancel()

		waitReadStarted(t, dialer, 1)
		for window := 1; window <= 3; window++ {
			dialer.send(testPong, nil)
			dialer.send(testPong, nil)
			waitReadStarted(t, dialer, 2)
			_, _, _, dialerCloses, _ := dialer.snapshot()
			if dialerCloses != 0 {
				t.Fatalf("two control frames in window %d closed the side", window)
			}
			time.Sleep(1100 * time.Millisecond)
		}
		cancel()
		waitForward(t, done)
	})
}

// TestForwardControlFrameAllowance checks that Pings and close frames count
// toward the control-frame allowance, not only Pongs.
func TestForwardControlFrameAllowance(t *testing.T) {
	t.Run("pings", func(t *testing.T) {
		dialer, target, _, _, done, cancel := runForwardForFrames(t, frameSides())
		defer cancel()

		dialer.send(testPing, []byte("one"))
		dialer.send(testPing, []byte("two"))
		dialer.send(testPing, []byte("three"))
		result := waitForward(t, done)
		if result.cause != causeProtocolError {
			t.Fatalf("closeResult cause = %v, want protocol_error", result.cause)
		}
		_, _, _, _, dialerCause := dialer.snapshot()
		_, _, _, _, targetCause := target.snapshot()
		if dialerCause != causeProtocolError {
			t.Fatalf("dialer close cause = %v, want protocol_error", dialerCause)
		}
		if targetCause != causePeerClosed {
			t.Fatalf("target close cause = %v, want peer_closed", targetCause)
		}
	})

	t.Run("close frame", func(t *testing.T) {
		dialer, target, _, _, done, cancel := runForwardForFrames(t, frameSides())
		defer cancel()

		dialer.send(testPong, nil)
		dialer.send(testPong, nil)
		dialer.send(testClose, []byte("bye"))
		result := waitForward(t, done)
		if result.cause != causeProtocolError {
			t.Fatalf("closeResult cause = %v, want protocol_error", result.cause)
		}
		_, _, _, _, dialerCause := dialer.snapshot()
		_, _, _, _, targetCause := target.snapshot()
		if dialerCause != causeProtocolError {
			t.Fatalf("dialer close cause = %v, want protocol_error", dialerCause)
		}
		if targetCause != causePeerClosed {
			t.Fatalf("target close cause = %v, want peer_closed", targetCause)
		}
	})
}

// TestForwardOutstandingPingsCapped checks that pings a side does not answer
// do not accumulate credit for uncounted Pongs.
func TestForwardOutstandingPingsCapped(t *testing.T) {
	sides := frameSides()
	sides.pingInterval = 10 * time.Millisecond
	dialer, _, _, _, done, cancel := runForwardForFrames(t, sides)
	defer cancel()

	for range 5 {
		waitForSignal(t, dialer.pingCh, "a relay Ping")
	}
	for range 5 {
		dialer.send(testPong, nil)
	}
	result := waitForward(t, done)
	if result.cause != causeProtocolError {
		t.Fatalf("closeResult cause = %v, want protocol_error", result.cause)
	}
}

// TestForwardControlFramesCostNothing checks that control frames take no
// bandwidth tokens and add no usage.
func TestForwardControlFramesCostNothing(t *testing.T) {
	dialer, _, bw, m, done, cancel := runForwardForFrames(t, frameSides())

	payload := []byte("payload")
	dialer.send(testBinary, payload)
	dialer.send(testPing, []byte("ping"))
	dialer.send(testPing, []byte("ping"))

	select {
	case <-dialer.pongCh:
	case <-time.After(5 * time.Second):
		t.Fatal("no Pong")
	}
	time.Sleep(50 * time.Millisecond)

	calls := bw.recorded()
	if len(calls) != 1 {
		t.Fatalf("bandwidth calls = %v, want only the payload", calls)
	}
	if calls[0].cost != len(payload) {
		t.Fatalf("bandwidth cost = %d, want %d", calls[0].cost, len(payload))
	}
	if got := m.usage().Users["alice"].BytesSent; got != int64(len(payload)) {
		t.Fatalf("alice bytes_sent = %d, want %d", got, len(payload))
	}
	cancel()
	waitForward(t, done)
}
