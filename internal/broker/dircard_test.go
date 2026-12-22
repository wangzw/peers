package broker

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

var dirCardRelayKey = "prk_" + strings.Repeat("0", 52)

func loadDirCardConfig(t *testing.T, relays []config.RelayEntry) {
	t.Helper()
	config.Close()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	opts := config.EmbeddedOptions{PersistDir: t.TempDir(), Relays: relays, Offline: true, Logger: logger}
	if err := config.LoadEmbedded(opts); err != nil {
		t.Fatalf("LoadEmbedded: %v", err)
	}
	t.Cleanup(config.Close)
}

func writeDirCardRelays(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "relays.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write relays.yaml: %v", err)
	}
	config.Close()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := config.LoadEmbedded(config.EmbeddedOptions{PersistDir: dir, Offline: true, Logger: logger}); err != nil {
		t.Fatalf("LoadEmbedded: %v", err)
	}
	t.Cleanup(config.Close)
	return dir
}

func dirCardWantRelay(t *testing.T, relay string, fp [32]byte) config.AdvertisedAddr {
	t.Helper()
	canonical, err := relayaddr.Canonical(relay)
	if err != nil {
		t.Fatalf("relayaddr.Canonical(%q): %v", relay, err)
	}
	id, err := relayaddr.ID(canonical, fp)
	if err != nil {
		t.Fatalf("relayaddr.ID(%q): %v", canonical, err)
	}
	return config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: relayaddr.Format(canonical, id)}
}

// TestDirCardAddressesRegisteringEntries checks that one registering entry and
// one not set to register give exactly one relay item derived from the
// fingerprint.
func TestDirCardAddressesRegisteringEntries(t *testing.T) {
	loadDirCardConfig(t, []config.RelayEntry{
		{Name: "home", Address: "relay1.example:17443", Register: true},
		{Name: "office", Address: "relay2.example:17443", Register: false},
	})
	fp := [32]byte{1, 2, 3, 4}
	config.SetLocalFingerprint(fp)

	got := dirCardAddresses()
	want := []config.AdvertisedAddr{dirCardWantRelay(t, "relay1.example:17443", fp)}
	if len(got) != len(want) || got[0] != want[0] {
		t.Fatalf("dirCardAddresses() = %+v, want %+v", got, want)
	}
}

// TestDirCardAddressesStoredAPIKeyOrder checks that stored entries keep file
// order and that an entry storing api_key still contributes its item.
func TestDirCardAddressesStoredAPIKeyOrder(t *testing.T) {
	body := fmt.Sprintf(`relays:
  vpn:
    address: relay2.example:17443
    api_key: %s
    register: true
  office:
    address: relay3.example:17443
    api_key: %s
    register: false
  home:
    address: relay1.example:443
    api_key: %s
    register: true
`, dirCardRelayKey, dirCardRelayKey, dirCardRelayKey)
	writeDirCardRelays(t, body)
	fp := [32]byte{9, 8, 7}
	config.SetLocalFingerprint(fp)

	got := dirCardAddresses()
	want := []config.AdvertisedAddr{
		dirCardWantRelay(t, "relay2.example:17443", fp),
		dirCardWantRelay(t, "relay1.example:443", fp),
	}
	if len(got) != len(want) {
		t.Fatalf("dirCardAddresses() = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("item %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

// TestDirCardAddressesNoRegisteringEntry checks that a directory whose entries
// are none set to register has no card addresses.
func TestDirCardAddressesNoRegisteringEntry(t *testing.T) {
	loadDirCardConfig(t, []config.RelayEntry{
		{Name: "home", Address: "relay1.example:17443", Register: false},
	})
	config.SetLocalFingerprint([32]byte{5})
	if got := dirCardAddresses(); len(got) != 0 {
		t.Fatalf("dirCardAddresses() = %+v, want none", got)
	}
}

// TestDirCardUsable checks the item kinds and spellings dirCardUsable accepts
// and whether a relay entry exists for the relay.
func TestDirCardUsable(t *testing.T) {
	const relay = "relay.example:17443"
	relayAddr := dirCardWantRelay(t, relay, [32]byte{1}).Addr
	otherAddr := dirCardWantRelay(t, "other.example:17443", [32]byte{2}).Addr
	id, err := relayaddr.ID(relay, [32]byte{1})
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	upperAddr := relayaddr.Format("RELAY.Example:17443", id)

	loadDirCardConfig(t, []config.RelayEntry{
		{Name: "home", Address: relay, Register: true},
	})

	cases := []struct {
		name string
		item config.AdvertisedAddr
		want bool
	}{
		{"legal direct", config.AdvertisedAddr{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"}, true},
		{"malformed direct", config.AdvertisedAddr{Kind: config.AdvertisedKindDirect, Addr: "no-port"}, false},
		{"legal relay with an entry", config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: relayAddr}, true},
		{"non-canonical relay spelling", config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: upperAddr}, true},
		{"legal relay without an entry", config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: otherAddr}, false},
		{"malformed relay", config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: relay}, false},
		{"unknown kind", config.AdvertisedAddr{Kind: "future", Addr: "198.51.100.4:17443"}, false},
	}
	for _, tc := range cases {
		if got := dirCardUsable(tc.item); got != tc.want {
			t.Errorf("%s: dirCardUsable(%+v) = %v, want %v", tc.name, tc.item, got, tc.want)
		}
	}
}

// TestDirCardAddressesNoConnection checks that building the card's addresses
// and usability test opens no connection to a relay named by an entry.
func TestDirCardAddressesNoConnection(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	relay := ln.Addr().String()
	loadDirCardConfig(t, []config.RelayEntry{
		{Name: "loopback", Address: relay, Register: true},
	})
	fp := [32]byte{0x42}
	config.SetLocalFingerprint(fp)

	got := dirCardAddresses()
	want := []config.AdvertisedAddr{dirCardWantRelay(t, relay, fp)}
	if len(got) != 1 || got[0] != want[0] {
		t.Fatalf("dirCardAddresses() = %+v, want %+v", got, want)
	}
	for _, a := range append(got, config.AdvertisedAddr{Kind: config.AdvertisedKindDirect, Addr: relay}) {
		if !dirCardUsable(a) {
			t.Fatalf("dirCardUsable(%+v) = false, want true", a)
		}
	}

	if err := ln.(*net.TCPListener).SetDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
		t.Fatalf("SetDeadline: %v", err)
	}
	conn, err := ln.Accept()
	if err == nil {
		_ = conn.Close()
		t.Fatal("the loopback relay accepted a connection")
	}
	if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
		t.Fatalf("Accept error = %v, want a timeout", err)
	}
}
