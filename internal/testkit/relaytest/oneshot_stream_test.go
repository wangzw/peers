package relaytest

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/wangzw/peers/relayproto"
)

// TestHoldNextDialAnswerActsOnce checks that only the next dial answer is held:
// a second dial answers without any release.
func TestHoldNextDialAnswerActsOnce(t *testing.T) {
	r := New(t, Options{})
	target := newProtoPeer(t, r, protoKey("a"))
	target.register()
	dialer := newProtoPeer(t, r, protoKey("b"))

	release := r.HoldNextDialAnswer()
	t.Cleanup(release)
	ch := dialer.dialAsync(target.rendezvous)
	name, data, ok := target.eventWithin(2 * time.Second)
	if !ok || name != relayproto.EventDial {
		t.Fatalf("first target event = %q, want dial", name)
	}
	var ev relayproto.Dial
	_ = json.Unmarshal([]byte(data), &ev)
	target.accept(ev.DialID)
	select {
	case <-ch:
		t.Fatal("the first dial answer arrived while held")
	case <-time.After(dialHoldTimeout):
	}
	release()

	// The second dial must answer on its own, without another release.
	if _, second := dialAndAccept(t, dialer, target); second.DialID == "" {
		t.Fatal("the second dial event carried no dial id")
	}
}

// TestDropNextDialEventActsOnce checks that only the next dial notification is
// dropped: a dial to another target reaches it.
func TestDropNextDialEventActsOnce(t *testing.T) {
	r := New(t, Options{})
	first := newProtoPeer(t, r, protoKey("a"))
	first.register()
	second := newProtoPeer(t, r, protoKey("c"))
	second.register()

	r.DropNextDialEvent()
	newProtoPeer(t, r, protoKey("b")).dialAsync(first.rendezvous)
	if name, _, ok := first.eventWithin(500 * time.Millisecond); ok && name == relayproto.EventDial {
		t.Fatal("the first dial notification reached its target after DropNextDialEvent")
	}
	if _, ev := dialAndAccept(t, newProtoPeer(t, r, protoKey("d")), second); ev.DialID == "" {
		t.Fatal("the next dial notification did not reach its target")
	}
}

// TestSetDialAnswerEndpointsActsOnce checks that only the next dial answer states
// the set endpoints: a second answer carries the engine's own endpoints.
func TestSetDialAnswerEndpointsActsOnce(t *testing.T) {
	r := New(t, Options{})
	target := newProtoPeer(t, r, protoKey("a"))
	target.register()
	dialer := newProtoPeer(t, r, protoKey("b"))

	chosen := relayproto.Endpoint{Protocol: "unknown", URL: "wss://other.example:443/v2/connect"}
	r.SetDialAnswerEndpoints(chosen)
	first, _ := dialAndAccept(t, dialer, target)
	if len(first.Endpoints) != 1 || first.Endpoints[0] != chosen {
		t.Fatalf("first answer endpoints = %+v, want the set value", first.Endpoints)
	}
	second, _ := dialAndAccept(t, dialer, target)
	if len(second.Endpoints) == 1 && second.Endpoints[0] == chosen {
		t.Fatalf("second answer endpoints = %+v, still the set value", second.Endpoints)
	}
}

// TestSetDialEventEndpointsActsOnce checks that only the next dial notification
// states the set endpoints: a second notification carries the engine's own.
func TestSetDialEventEndpointsActsOnce(t *testing.T) {
	r := New(t, Options{})
	target := newProtoPeer(t, r, protoKey("a"))
	target.register()
	dialer := newProtoPeer(t, r, protoKey("b"))

	chosen := relayproto.Endpoint{Protocol: "unknown", URL: "wss://other.example:443/v2/connect"}
	r.SetDialEventEndpoints(chosen)
	_, first := dialAndAccept(t, dialer, target)
	if len(first.Endpoints) != 1 || first.Endpoints[0] != chosen {
		t.Fatalf("first event endpoints = %+v, want the set value", first.Endpoints)
	}
	_, second := dialAndAccept(t, dialer, target)
	if len(second.Endpoints) == 1 && second.Endpoints[0] == chosen {
		t.Fatalf("second event endpoints = %+v, still the set value", second.Endpoints)
	}
}

// TestOversizeLineActsOnce checks that only the next registration stream sends an
// oversize line: a later stream stays within the bound.
func TestOversizeLineActsOnce(t *testing.T) {
	r := New(t, Options{})
	r.OversizeLineNext(9 << 10)
	first := newProtoPeer(t, r, protoKey("a"))
	first.register()
	if !hasLineOver(first, 8<<10, 3*time.Second) {
		t.Fatal("no line over 8 KiB arrived on the first stream")
	}
	second := newProtoPeer(t, r, protoKey("c"))
	second.register()
	if hasLineOver(second, 8<<10, time.Second) {
		t.Fatal("the second stream carried an oversize line")
	}
}

// hasLineOver reports whether a line longer than n arrives within d.
func hasLineOver(p *protoPeer, n int, d time.Duration) bool {
	lengths := make(chan int, 16)
	go func() {
		for {
			line, err := p.reader.ReadString('\n')
			if err != nil {
				return
			}
			lengths <- len(line)
		}
	}()
	deadline := time.After(d)
	for {
		select {
		case got := <-lengths:
			if got > n {
				return true
			}
		case <-deadline:
			return false
		}
	}
}

// TestStallRegistrationsActsOnOpenStreamsOnly checks that StallRegistrations
// stops only the streams open at the call: a stream opened later keeps its
// heartbeats.
func TestStallRegistrationsActsOnOpenStreamsOnly(t *testing.T) {
	r := New(t, Options{Durations: Durations{
		HeartbeatInterval:   5 * time.Second,
		RegistrationTimeout: 60 * time.Second,
	}})
	stalled := newProtoPeer(t, r, protoKey("a"))
	stalled.register()
	r.StallRegistrations()
	later := newProtoPeer(t, r, protoKey("c"))
	later.register()
	if name, _, ok := later.eventWithin(7 * time.Second); !ok || name != relayproto.EventHeartbeat {
		t.Fatalf("a later stream event = %q, want heartbeat", name)
	}
}

// TestSupersedeActsOnItsRegistrationOnly checks that Supersede ends only the
// stream for its rendezvous id: a second call reports no registration, and
// another stream keeps its heartbeats.
func TestSupersedeActsOnItsRegistrationOnly(t *testing.T) {
	r := New(t, Options{Durations: Durations{
		HeartbeatInterval:   5 * time.Second,
		RegistrationTimeout: 60 * time.Second,
	}})
	first := newProtoPeer(t, r, protoKey("a"))
	first.register()
	other := newProtoPeer(t, r, protoKey("c"))
	other.register()
	if !r.Supersede(first.rendezvous) {
		t.Fatal("the first Supersede reported no registration")
	}
	deadline := time.Now().Add(8 * time.Second)
	for r.Registered(first.rendezvous) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if r.Supersede(first.rendezvous) {
		t.Fatal("the second Supersede reported a registration that was already ended")
	}
	if name, _, ok := other.eventWithin(7 * time.Second); !ok || name != relayproto.EventHeartbeat {
		t.Fatalf("the other stream event = %q, want heartbeat", name)
	}
}

// TestSetKeyStateActsOnItsKeyOnly checks that SetKeyState changes only the named
// key: another valid key of the same relay user still authenticates.
func TestSetKeyStateActsOnItsKeyOnly(t *testing.T) {
	keyA, keyB := protoKey("a"), protoKey("b")
	r := New(t, Options{Users: []User{{Name: "home", Keys: []Key{
		{ID: "aaaaaaaa", Secret: keyA},
		{ID: "bbbbbbbb", Secret: keyB},
	}}}})
	r.SetKeyState("home", "aaaaaaaa", KeyRevoked)
	pA := newProtoPeer(t, r, keyA)
	if code := meRefusalCode(t, pA); code != string(relayproto.CodeKeyRevoked) {
		t.Errorf("the changed key code = %q, want key_revoked", code)
	}
	pB := newProtoPeer(t, r, keyB)
	if resp, _ := pB.do(http.MethodGet, relayproto.PathMe, nil, ""); resp.StatusCode != http.StatusOK {
		t.Errorf("the other key status = %d, want 200", resp.StatusCode)
	}
}

// TestSetUsersActsOnTheNewSet checks that SetUsers adopts exactly the new set: a
// removed key is refused and a key of the new set is accepted.
func TestSetUsersActsOnTheNewSet(t *testing.T) {
	r := New(t, Options{Users: []User{{Name: "home", Keys: []Key{{ID: "aaaaaaaa", Secret: protoKey("a")}}}}})
	r.SetUsers(User{Name: "other", Keys: []Key{{ID: "bbbbbbbb", Secret: protoKey("b")}}})
	if code := meRefusalCode(t, newProtoPeer(t, r, protoKey("a"))); code != string(relayproto.CodeKeyUnknown) {
		t.Errorf("the removed key code = %q, want key_unknown", code)
	}
	if resp, _ := newProtoPeer(t, r, protoKey("b")).do(http.MethodGet, relayproto.PathMe, nil, ""); resp.StatusCode != http.StatusOK {
		t.Errorf("the adopted key status = %d, want 200", resp.StatusCode)
	}
}

// TestRestartServesNewConnections checks that Restart drops the old state but
// serves a fresh registration and splice normally.
func TestRestartServesNewConnections(t *testing.T) {
	r := New(t, Options{})
	target := newProtoPeer(t, r, protoKey("a"))
	target.register()
	dialer := newProtoPeer(t, r, protoKey("b"))
	_, _, answer := splice(t, dialer, target)
	r.Restart(t)
	if _, err := dialer.connect(answer.Token); err == nil {
		t.Fatal("the old token was accepted after the restart")
	}

	freshTarget := newProtoPeer(t, r, protoKey("a"))
	freshTarget.register()
	freshDialer := newProtoPeer(t, r, protoKey("b"))
	toTarget, fromDialer, _ := splice(t, freshDialer, freshTarget)
	buf := make([]byte, 64)
	payload := []byte("after restart")
	if err := toTarget.WriteBinary(payload); err != nil {
		t.Fatalf("write after the restart: %v", err)
	}
	frame, err := fromDialer.NextFrame(buf)
	if err != nil || frame.N != len(payload) || string(buf[:frame.N]) != string(payload) {
		t.Fatalf("read after the restart = %q (err %v), want %q", buf[:frame.N], err, payload)
	}
}
