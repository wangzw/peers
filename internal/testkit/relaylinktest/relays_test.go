package relaylinktest

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relayclient"
)

// eventTimeout bounds a wait on an event the fake produces.
const eventTimeout = 30 * time.Second

const (
	fakeRelayOne = "r1.example:17444"
	fakeRelayTwo = "r2.example:17444"
	fakeRelayID  = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
)

// TestFakeRelaysDialJoinsRegisteredAccept checks that Dial returns one end of a
// connected pair and hands the other end to the registered accept function,
// with both ends' RemoteAddr naming the relay.
func TestFakeRelaysDialJoinsRegisteredAccept(t *testing.T) {
	relays := NewFakeRelays()
	accepted := make(chan net.Conn, 1)
	relays.Register(fakeRelayOne, fakeRelayID, func(c net.Conn) { accepted <- c })

	conn, err := relays.Dial(context.Background(), fakeRelayOne, fakeRelayID, relayclient.PurposeLink)
	if err != nil {
		t.Fatalf("Dial() error = %v", err)
	}
	defer func() { _ = conn.Close() }()
	if got, want := conn.RemoteAddr().Network(), "relay"; got != want {
		t.Fatalf("dial RemoteAddr().Network() = %q, want %q", got, want)
	}
	if got, want := conn.RemoteAddr().String(), "relay://"+fakeRelayOne; got != want {
		t.Fatalf("dial RemoteAddr() = %q, want %q", got, want)
	}

	var acceptConn net.Conn
	select {
	case acceptConn = <-accepted:
	case <-time.After(eventTimeout):
		t.Fatal("accept function was not called")
	}
	defer func() { _ = acceptConn.Close() }()
	if got, want := acceptConn.RemoteAddr().Network(), "relay"; got != want {
		t.Fatalf("accept RemoteAddr().Network() = %q, want %q", got, want)
	}
	if got, want := acceptConn.RemoteAddr().String(), "relay://"+fakeRelayOne; got != want {
		t.Fatalf("accept RemoteAddr() = %q, want %q", got, want)
	}

	go func() {
		if _, err := conn.Write([]byte("hi")); err != nil {
			t.Errorf("write through the relayed connection: %v", err)
		}
	}()
	buf := make([]byte, 2)
	if _, err := io.ReadFull(acceptConn, buf); err != nil {
		t.Fatalf("read through the relayed connection: %v", err)
	}
	if string(buf) != "hi" {
		t.Fatalf("read %q, want %q", buf, "hi")
	}
}

// TestFakeRelaysDialUnregisteredTarget checks that Dial to a pair with no
// accept function returns a TargetNotRegistered relay error.
func TestFakeRelaysDialUnregisteredTarget(t *testing.T) {
	relays := NewFakeRelays()
	_, err := relays.Dial(context.Background(), fakeRelayOne, fakeRelayID, relayclient.PurposeLink)
	var relayErr *relayclient.Error
	if !errors.As(err, &relayErr) {
		t.Fatalf("Dial() error = %v, want *relayclient.Error", err)
	}
	if relayErr.Reason != relayclient.TargetNotRegistered {
		t.Fatalf("Dial() reason = %v, want %v", relayErr.Reason, relayclient.TargetNotRegistered)
	}
	if relayErr.Relay != fakeRelayOne {
		t.Fatalf("Dial() relay = %q, want %q", relayErr.Relay, fakeRelayOne)
	}
	if got := relays.DialCount(fakeRelayOne); got != 1 {
		t.Fatalf("DialCount() = %d, want 1", got)
	}
}

// TestFakeRelaysDialScriptedError checks that a scripted error is returned for
// every Dial at its relay until cleared, taking precedence over registration.
func TestFakeRelaysDialScriptedError(t *testing.T) {
	relays := NewFakeRelays()
	scripted := &relayclient.Error{Reason: relayclient.UserLimit, Relay: fakeRelayOne}
	relays.SetDialError(fakeRelayOne, scripted)

	_, err := relays.Dial(context.Background(), fakeRelayOne, fakeRelayID, relayclient.PurposeLink)
	if !errors.Is(err, scripted) {
		t.Fatalf("Dial() error = %v, want the scripted error", err)
	}
	var relayErr *relayclient.Error
	if !errors.As(err, &relayErr) || relayErr.Reason != relayclient.UserLimit {
		t.Fatalf("Dial() error = %v, want a UserLimit relay error", err)
	}

	relays.SetDialError(fakeRelayOne, nil)
	accepted := make(chan net.Conn, 1)
	relays.Register(fakeRelayOne, fakeRelayID, func(c net.Conn) { accepted <- c })
	conn, err := relays.Dial(context.Background(), fakeRelayOne, fakeRelayID, relayclient.PurposeLink)
	if err != nil {
		t.Fatalf("Dial() after clearing the error = %v", err)
	}
	defer func() { _ = conn.Close() }()
	select {
	case c := <-accepted:
		_ = c.Close()
	case <-time.After(eventTimeout):
		t.Fatal("accept function was not called")
	}
}

// TestFakeRelaysDialContextDone checks that Dial fails at once with the
// context's error when the context is already done.
func TestFakeRelaysDialContextDone(t *testing.T) {
	relays := NewFakeRelays()
	relays.Register(fakeRelayOne, fakeRelayID, func(net.Conn) {})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := relays.Dial(ctx, fakeRelayOne, fakeRelayID, relayclient.PurposeLink)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Dial() error = %v, want one wrapping context.Canceled", err)
	}
}

// TestFakeRelaysUsableAndCounts checks Usable's default and override and the
// per-relay Dial and Usable counts.
func TestFakeRelaysUsableAndCounts(t *testing.T) {
	relays := NewFakeRelays()
	if !relays.Usable(fakeRelayOne) {
		t.Fatal("Usable() = false for a relay not set false, want true")
	}
	relays.SetUsable(fakeRelayOne, false)
	if relays.Usable(fakeRelayOne) {
		t.Fatal("Usable() = true for a relay set false")
	}
	if !relays.Usable(fakeRelayTwo) {
		t.Fatal("Usable() = false for another relay, want true")
	}
	relays.SetUsable(fakeRelayOne, true)
	if !relays.Usable(fakeRelayOne) {
		t.Fatal("Usable() = false after being set true")
	}
	if got := relays.UsableCount(fakeRelayOne); got != 3 {
		t.Fatalf("UsableCount(%q) = %d, want 3", fakeRelayOne, got)
	}
	if got := relays.UsableCount(fakeRelayTwo); got != 1 {
		t.Fatalf("UsableCount(%q) = %d, want 1", fakeRelayTwo, got)
	}

	relays.Register(fakeRelayOne, fakeRelayID, func(c net.Conn) { _ = c.Close() })
	relays.Register(fakeRelayTwo, fakeRelayID, func(c net.Conn) { _ = c.Close() })
	for i := 0; i < 2; i++ {
		conn, err := relays.Dial(context.Background(), fakeRelayOne, fakeRelayID, relayclient.PurposeLink)
		if err != nil {
			t.Fatalf("Dial(%q) error = %v", fakeRelayOne, err)
		}
		_ = conn.Close()
	}
	conn, err := relays.Dial(context.Background(), fakeRelayTwo, fakeRelayID, relayclient.PurposeLink)
	if err != nil {
		t.Fatalf("Dial(%q) error = %v", fakeRelayTwo, err)
	}
	_ = conn.Close()
	if got := relays.DialCount(fakeRelayOne); got != 2 {
		t.Fatalf("DialCount(%q) = %d, want 2", fakeRelayOne, got)
	}
	if got := relays.DialCount(fakeRelayTwo); got != 1 {
		t.Fatalf("DialCount(%q) = %d, want 1", fakeRelayTwo, got)
	}
	if got := relays.DialCount("r3.example:17444"); got != 0 {
		t.Fatalf("DialCount() = %d for an undialed relay, want 0", got)
	}
	if got := relays.TotalDials(); got != 3 {
		t.Fatalf("TotalDials() = %d, want 3", got)
	}
}

// TestFakeRelaysRegisteredSince checks that RegisteredSince reports what
// SetRegisteredSince set and the zero time otherwise.
func TestFakeRelaysRegisteredSince(t *testing.T) {
	relays := NewFakeRelays()
	if got := relays.RegisteredSince(fakeRelayOne); !got.IsZero() {
		t.Fatalf("RegisteredSince() = %v before any set, want the zero time", got)
	}

	since := time.Unix(1_700_000_000, 0)
	relays.SetRegisteredSince(fakeRelayOne, since)
	if got := relays.RegisteredSince(fakeRelayOne); !got.Equal(since) {
		t.Fatalf("RegisteredSince() = %v, want %v", got, since)
	}
	if got := relays.RegisteredSince(fakeRelayTwo); !got.IsZero() {
		t.Fatalf("RegisteredSince() = %v for an unset relay, want the zero time", got)
	}
}

// TestRelayConnAddress checks that RelayConn replaces RemoteAddr with the
// relay's address and leaves the connection usable.
func TestRelayConnAddress(t *testing.T) {
	dialEnd, otherEnd := net.Pipe()
	defer func() { _ = otherEnd.Close() }()
	conn := RelayConn(dialEnd, fakeRelayOne)
	defer func() { _ = conn.Close() }()

	if got, want := conn.RemoteAddr().Network(), "relay"; got != want {
		t.Fatalf("RemoteAddr().Network() = %q, want %q", got, want)
	}
	if got, want := conn.RemoteAddr().String(), "relay://"+fakeRelayOne; got != want {
		t.Fatalf("RemoteAddr() = %q, want %q", got, want)
	}

	go func() {
		if _, err := conn.Write([]byte("x")); err != nil {
			t.Errorf("write through the wrapped connection: %v", err)
		}
	}()
	buf := make([]byte, 1)
	if _, err := io.ReadFull(otherEnd, buf); err != nil {
		t.Fatalf("read through the wrapped connection: %v", err)
	}
	if buf[0] != 'x' {
		t.Fatalf("read %q, want %q", buf, "x")
	}
}

// TestFakeRelaysRegisterPurpose checks that a purpose-aware registration
// receives the connection type of the Dial and replaces an earlier
// registration.
func TestFakeRelaysRegisterPurpose(t *testing.T) {
	relays := NewFakeRelays()
	plain := make(chan net.Conn, 1)
	relays.Register(fakeRelayOne, fakeRelayID, func(c net.Conn) { plain <- c })

	got := make(chan relayclient.Purpose, 2)
	relays.RegisterPurpose(fakeRelayOne, fakeRelayID, func(c net.Conn, p relayclient.Purpose) {
		got <- p
		_ = c.Close()
	})

	for _, purpose := range []relayclient.Purpose{relayclient.PurposeLink, relayclient.PurposeFile} {
		conn, err := relays.Dial(context.Background(), fakeRelayOne, fakeRelayID, purpose)
		if err != nil {
			t.Fatalf("Dial(%v): %v", purpose, err)
		}
		_ = conn.Close()
		select {
		case p := <-got:
			if p != purpose {
				t.Fatalf("accept purpose = %v, want %v", p, purpose)
			}
		case <-time.After(eventTimeout):
			t.Fatal("the purpose-aware accept function was not called")
		}
	}
	select {
	case <-plain:
		t.Fatal("the plain registration was called after RegisterPurpose")
	default:
	}
}

// TestFakeRelaysAdmitFileCount checks that AdmitFileCalls counts calls and the
// scripted error is returned.
func TestFakeRelaysAdmitFileCount(t *testing.T) {
	relays := NewFakeRelays()
	conn, other := net.Pipe()
	defer func() { _ = conn.Close() }()
	defer func() { _ = other.Close() }()

	if err := relays.AdmitFile(conn); err != nil {
		t.Fatalf("AdmitFile: %v", err)
	}
	scripted := errors.New("at the cap")
	relays.SetAdmitFileError(scripted)
	if err := relays.AdmitFile(conn); !errors.Is(err, scripted) {
		t.Fatalf("AdmitFile = %v, want the scripted error", err)
	}
	if got := relays.AdmitFileCalls(); got != 2 {
		t.Fatalf("AdmitFileCalls() = %d, want 2", got)
	}
}

// TestFakeRelaysConcurrentDial checks that concurrent Dials and Usable calls
// stay consistent.
func TestFakeRelaysConcurrentDial(t *testing.T) {
	relays := NewFakeRelays()
	relays.Register(fakeRelayOne, fakeRelayID, func(c net.Conn) { _ = c.Close() })

	const count = 16
	errs := make(chan error, count)
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := relays.Dial(context.Background(), fakeRelayOne, fakeRelayID, relayclient.PurposeLink)
			if err != nil {
				errs <- err
				return
			}
			_ = conn.Close()
			if !relays.Usable(fakeRelayOne) {
				errs <- errors.New("Usable() = false")
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent use: %v", err)
	}
	if got := relays.DialCount(fakeRelayOne); got != count {
		t.Fatalf("DialCount() = %d, want %d", got, count)
	}
	if got := relays.UsableCount(fakeRelayOne); got != count {
		t.Fatalf("UsableCount() = %d, want %d", got, count)
	}
}
