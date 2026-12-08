package directory

import (
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory/directorypb"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// TestValidPublicTopicName checks the byte length, UTF-8 and control-character
// rules of validPublicTopicName.
func TestValidPublicTopicName(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want bool
	}{
		{"one byte", "a", true},
		{"256 bytes", strings.Repeat("n", 256), true},
		{"257 bytes", strings.Repeat("n", 257), false},
		{"empty", "", false},
		{"multi-byte UTF-8", "话题", true},
		{"newline", "a\nb", false},
		{"escape", "a\x1bb", false},
		{"invalid UTF-8", "a\xffb", false},
	}
	for _, tc := range cases {
		if got := validPublicTopicName(tc.in); got != tc.want {
			t.Errorf("validPublicTopicName(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

// TestValidDirectAddr checks the host and port rules of validDirectAddr.
func TestValidDirectAddr(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want bool
	}{
		{"host name", "example:443", true},
		{"ipv4", "198.51.100.4:17443", true},
		{"ipv6", "[2001:db8::1]:443", true},
		{"port with leading zeros", "SERVICE.Example:017443", true},
		{"largest port", "example:65535", true},
		{"port zero", "example:0", false},
		{"port above 65535", "example:65536", false},
		{"empty port", "example:", false},
		{"no port", "example", false},
		{"empty host", ":443", false},
		{"space in host", "exa mple:443", false},
		{"tab in host", "exa\tmple:443", false},
		{"escape in host", "\x1bexample:443", false},
		{"no-break space in host", "exa mple:443", false},
		{"253-byte host", strings.Repeat("h", 253) + ":443", true},
		{"254-byte host", strings.Repeat("h", 254) + ":443", false},
		{"signed port", "example:+443", false},
		{"hex port", "example:0x1bb", false},
		{"garbage", "not an address", false},
	}
	for _, tc := range cases {
		if got := validDirectAddr(tc.in); got != tc.want {
			t.Errorf("%s: validDirectAddr(%q) = %v, want %v", tc.name, tc.in, got, tc.want)
		}
	}
}

// TestRecognizeRelay checks which strings recognizeRelay accepts and the
// canonical spelling and relay it returns.
func TestRecognizeRelay(t *testing.T) {
	relay := "relay.example:17443"
	id, err := relayaddr.ID(relay, [32]byte{1})
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	canonical := relayaddr.Format(relay, id)

	accepted := []struct {
		name      string
		in        string
		wantCanon string
		wantRelay string
	}{
		{"canonical address", canonical, canonical, relay},
		{"upper-case host and id", relayaddr.Format("RELAY.Example:17443", strings.ToUpper(id)), canonical, relay},
	}
	for _, tc := range accepted {
		gotCanon, gotRelay, ok := recognizeRelay(tc.in)
		if !ok || gotCanon != tc.wantCanon || gotRelay != tc.wantRelay {
			t.Errorf("%s: recognizeRelay(%q) = %q, %q, %v; want %q, %q, true",
				tc.name, tc.in, gotCanon, gotRelay, ok, tc.wantCanon, tc.wantRelay)
		}
	}

	for _, in := range []string{relay, "relay://relay.example:17443/short", ""} {
		gotCanon, gotRelay, ok := recognizeRelay(in)
		if ok || gotCanon != "" || gotRelay != "" {
			t.Errorf("recognizeRelay(%q) = %q, %q, %v; want empty, empty, false", in, gotCanon, gotRelay, ok)
		}
	}
}

// TestKnownAddrsSkipsMalformedDirectAddresses checks that knownAddrs skips
// malformed direct addresses and keeps every entry that passes the syntax
// check.
func TestKnownAddrsSkipsMalformedDirectAddresses(t *testing.T) {
	card := &directorypb.BrokerCard{Addresses: []*directorypb.AdvertisedAddress{
		{Kind: "direct", Addr: "\x1b198.51.100.5:17443"},
		{Kind: "direct", Addr: "198.51.100.4:17443"},
		{Kind: "direct", Addr: "no-port"},
		{Kind: "relay", Addr: "relay.example:17443"},
		{Kind: "direct", Addr: "198.51.100.6:17443"},
	}}

	want := []config.AdvertisedAddr{
		{Kind: "direct", Addr: "198.51.100.4:17443"},
		{Kind: "direct", Addr: "198.51.100.6:17443"},
	}
	if got := knownAddrs(card); !reflect.DeepEqual(got, want) {
		t.Fatalf("knownAddrs = %v, want %v", got, want)
	}
}
