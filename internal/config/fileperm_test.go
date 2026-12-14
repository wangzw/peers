package config

import (
	"os"
	"testing"

	"github.com/wangzw/peers/pkg/macacl"
)

// TestRootOnlyWritableFor checks the owner-and-mode rule across root-owned,
// group-writable and other-owner cases.
func TestRootOnlyWritableFor(t *testing.T) {
	cases := []struct {
		name string
		uid  uint32
		mode os.FileMode
		want bool
	}{
		{"root owns a 0600 file", 0, 0o600, true},
		{"root owns a 0640 file", 0, 0o640, true},
		{"root owns a group-writable file", 0, 0o620, false},
		{"root owns an other-writable file", 0, 0o602, false},
		{"root owns a 0660 file", 0, 0o660, false},
		{"another account owns a 0600 file", 1000, 0o600, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := rootOnlyWritableFor(tc.uid, tc.mode); got != tc.want {
				t.Errorf("rootOnlyWritableFor(%d, %#o) = %v, want %v", tc.uid, tc.mode, got, tc.want)
			}
		})
	}
}

// TestConfigFileRefusingRights states the macOS refusing set literally against
// design-config.md: every write right the design names, and delete, refuse a
// configuration file another principal can modify; a read-only entry is
// accepted.
func TestConfigFileRefusingRights(t *testing.T) {
	want := macacl.WriteData | macacl.AppendData | macacl.WriteAttributes |
		macacl.WriteExtendedAttributes | macacl.WriteSecurity | macacl.TakeOwnership |
		macacl.GenericAll | macacl.GenericWrite | macacl.Delete
	if configFileRefusingRights != want {
		t.Fatalf("configFileRefusingRights = %#x, want %#x", configFileRefusingRights, want)
	}

	owner := [16]byte{0x6e, 0x07, 0xbe, 0x5c, 0x36, 0x09, 0x45, 0xf1, 0x8c, 0x49, 0x4b, 0x27, 0x5c, 0x42, 0x0f, 0x5b}
	other := [16]byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xf0, 0x01}
	for _, right := range []struct {
		name  string
		right macacl.Rights
	}{
		{"write data", macacl.WriteData},
		{"append", macacl.AppendData},
		{"write attributes", macacl.WriteAttributes},
		{"write extended attributes", macacl.WriteExtendedAttributes},
		{"write security", macacl.WriteSecurity},
		{"change owner", macacl.TakeOwnership},
		{"generic all", macacl.GenericAll},
		{"generic write", macacl.GenericWrite},
		{"delete", macacl.Delete},
	} {
		if !macacl.EntryRefuses(true, other, owner, right.right, configFileRefusingRights) {
			t.Errorf("a %s entry for another account was accepted, want refused", right.name)
		}
	}
	// 1<<1 is KAUTH_VNODE_READ_DATA: a read-only entry is accepted.
	if macacl.EntryRefuses(true, other, owner, macacl.Rights(1<<1), configFileRefusingRights) {
		t.Error("a read entry for another account was refused, want accepted")
	}
}
