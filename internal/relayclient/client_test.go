package relayclient

import (
	"net"
	"testing"

	"github.com/wangzw/peers/internal/testkit/relaytest"
)

// TestNewRequiresOptions checks that New rejects a missing required option.
func TestNewRequiresOptions(t *testing.T) {
	if _, err := New(Options{}); err == nil {
		t.Fatal("New accepted empty Options")
	}
	if _, err := New(Options{Identity: relaytest.NewIdentity(t)}); err == nil {
		t.Fatal("New accepted Options without Settings")
	}
	if _, err := New(Options{Identity: relaytest.NewIdentity(t), Settings: &fakeSettings{}}); err == nil {
		t.Fatal("New accepted Options without OnAccepted")
	}
}

// TestCloseIsIdempotent checks that a second Close does nothing.
func TestCloseIsIdempotent(t *testing.T) {
	c, err := New(Options{
		Identity:   relaytest.NewIdentity(t),
		Settings:   &fakeSettings{},
		OnAccepted: func(net.Conn) {},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	c.Close()
	c.Close()
	if len(c.States()) != 0 {
		t.Error("States is not empty after Close")
	}
}
