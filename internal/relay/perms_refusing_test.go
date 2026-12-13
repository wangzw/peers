package relay

import (
	"testing"

	"github.com/wangzw/peers/pkg/macacl"
)

// TestRelayRefusingRights states the macOS refusing set literally against the
// design's rule: any allow entry of another account refuses a relay file,
// whatever right it grants, read included, because the users and keys file
// holds key hashes.
func TestRelayRefusingRights(t *testing.T) {
	// Every bit is refused, so no right an entry can grant escapes the set.
	want := macacl.Rights(^uint32(0))
	if relayRefusingRights != want {
		t.Fatalf("relayRefusingRights = %#x, want %#x", relayRefusingRights, want)
	}

	owner := [16]byte{0x6e, 0x07, 0xbe, 0x5c, 0x36, 0x09, 0x45, 0xf1, 0x8c, 0x49, 0x4b, 0x27, 0x5c, 0x42, 0x0f, 0x5b}
	other := [16]byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xf0, 0x01}
	// 1<<1 is KAUTH_VNODE_READ_DATA: a read-only entry is refused too.
	if !macacl.EntryRefuses(true, other, owner, macacl.Rights(1<<1), relayRefusingRights) {
		t.Fatal("a read entry for another account was accepted, want refused")
	}
	// The owner's own entry never refuses, however wide the set.
	if macacl.EntryRefuses(true, owner, owner, macacl.Rights(1<<1), relayRefusingRights) {
		t.Fatal("the owner's own entry was refused")
	}
}
