package transfer

import (
	"bytes"
	"strings"
	"testing"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// testFingerprint is a full lowercase fingerprint.
const testFingerprint = "abababababababababababababababababababababababababababababababab"

// offeredMessage returns a valid offer of a 10-byte inline file.
func offeredMessage() *localpb.FileMessage {
	offer := offeredFile()
	return &localpb.FileMessage{
		OfferId: "7c1e0000-0000-4000-8000-000000000000",
		Kind:    &localpb.FileMessage_Offer{Offer: offer},
	}
}

// offeredFile returns the offer member of offeredMessage.
func offeredFile() *localpb.FileOffer {
	return &localpb.FileOffer{
		Path:      "/w/report.txt",
		RealPath:  "/w/report.txt",
		Name:      "report.txt",
		PathType:  "file",
		Size:      10,
		Sha256:    strings.Repeat("a", 64),
		Mode:      0o644,
		Owner:     &localpb.FileOwner{Uid: 1000, Name: "alice"},
		Modified:  "2024-01-02T03:04:05Z",
		Delivery:  "inline",
		MediaType: "text/plain",
		Note:      "a note",
	}
}

// TestCheckOfferValid checks that a complete offer passes.
func TestCheckOfferValid(t *testing.T) {
	if field, ok := CheckOffer(offeredMessage(), testFingerprint); !ok {
		t.Fatalf("CheckOffer = %q, false; want a valid offer", field)
	}
}

// TestCheckOfferRules checks one case per rule, at its boundary.
func TestCheckOfferRules(t *testing.T) {
	long := strings.Repeat("a", 63)
	cases := []struct {
		name   string
		field  string
		mutate func(*localpb.FileMessage, *localpb.FileOffer)
	}{
		{"offer id uppercase", "offer_id", func(m *localpb.FileMessage, _ *localpb.FileOffer) {
			m.OfferId = "7C1E0000-0000-4000-8000-000000000000"
		}},
		{"offer id without hyphens", "offer_id", func(m *localpb.FileMessage, _ *localpb.FileOffer) {
			m.OfferId = "7c1e0000000040008000000000000000"
		}},
		{"offer id not a uuid", "offer_id", func(m *localpb.FileMessage, _ *localpb.FileOffer) {
			m.OfferId = "not-a-uuid"
		}},
		{"path relative", "path", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Path = "w/report.txt"
		}},
		{"path too long", "path", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Path = "/" + strings.Repeat("a", MaxPathBytes)
		}},
		{"real path relative", "real_path", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.RealPath = "w/report.txt"
		}},
		{"real path too long", "real_path", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.RealPath = "/" + strings.Repeat("a", MaxPathBytes)
		}},
		{"name empty", "name", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Name = ""
		}},
		{"name dot", "name", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Name = "."
		}},
		{"name backslash", "name", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Name = "a\\b"
		}},
		{"name control", "name", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Name = "a\x01b"
		}},
		{"name too long", "name", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Name = strings.Repeat("a", MaxNameBytes+1)
		}},
		{"name not the base name", "name", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Name = "other.txt"
		}},
		{"note too long", "note", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Note = strings.Repeat("a", MaxNoteBytes+1)
		}},
		{"owner name too long", "owner.name", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Owner.Name = strings.Repeat("a", MaxOwnerBytes+1)
		}},
		{"media type without subtype", "media_type", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.MediaType = "text"
		}},
		{"media type leading punctuation", "media_type", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.MediaType = "!text/plain"
		}},
		{"media type part too long", "media_type", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.MediaType = long + "a/plain"
		}},
		{"media type too long", "media_type", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.MediaType = long + "/" + long + "/plain"
		}},
		{"mode above 07777", "mode", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Mode = 0o10000
		}},
		{"modified not a timestamp", "modified", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Modified = "yesterday"
		}},
		{"path type unknown", "path_type", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.PathType = "directory"
		}},
		{"size above 2^53-1", "size", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Size = 1 << 53
			o.Delivery = "channel"
			o.Key = make([]byte, 32)
		}},
		{"sha256 uppercase", "sha256", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Sha256 = strings.Repeat("A", 64)
		}},
		{"sha256 short", "sha256", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Sha256 = strings.Repeat("a", 63)
		}},
		{"delivery wrong for size", "delivery", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Delivery = "channel"
			o.Key = make([]byte, 32)
		}},
		{"inline with a key", "key", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Key = make([]byte, 32)
		}},
		{"channel without a key", "key", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Size = InlineMax + 1
			o.Delivery = "channel"
			o.Key = nil
		}},
		{"channel key short", "key", func(_ *localpb.FileMessage, o *localpb.FileOffer) {
			o.Size = InlineMax + 1
			o.Delivery = "channel"
			o.Key = make([]byte, 31)
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m := offeredMessage()
			c.mutate(m, m.GetOffer())
			field, ok := CheckOffer(m, testFingerprint)
			if ok {
				t.Fatalf("CheckOffer accepted the offer; want %q", c.field)
			}
			if field != c.field {
				t.Fatalf("field = %q, want %q", field, c.field)
			}
		})
	}
}

// TestCheckOfferBoundaries checks the sizes and lengths accepted at the limit.
func TestCheckOfferBoundaries(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*localpb.FileOffer)
	}{
		{"path at 4096 bytes", func(o *localpb.FileOffer) {
			o.Name = strings.Repeat("a", MaxNameBytes)
			o.Path = "/" + strings.Repeat("b", MaxPathBytes-1-MaxNameBytes-1) + "/" + o.Name
			o.RealPath = o.Path
		}},
		{"name at 255 bytes", func(o *localpb.FileOffer) {
			o.Name = strings.Repeat("a", MaxNameBytes)
			o.Path = "/w/" + o.Name
			o.RealPath = o.Path
		}},
		{"note at 4096 bytes", func(o *localpb.FileOffer) { o.Note = strings.Repeat("a", MaxNoteBytes) }},
		{"owner name at 256 bytes", func(o *localpb.FileOffer) { o.Owner.Name = strings.Repeat("a", MaxOwnerBytes) }},
		{"mode 07777", func(o *localpb.FileOffer) { o.Mode = 0o7777 }},
		{"size zero", func(o *localpb.FileOffer) { o.Size = 0 }},
		{"inline at 750000", func(o *localpb.FileOffer) { o.Size = InlineMax }},
		{"channel at 750001", func(o *localpb.FileOffer) {
			o.Size = InlineMax + 1
			o.Delivery = "channel"
			o.Key = make([]byte, 32)
		}},
		{"size at 2^53-1", func(o *localpb.FileOffer) {
			o.Size = maxOfferSize
			o.Delivery = "channel"
			o.Key = make([]byte, 32)
		}},
		{"symlink path type", func(o *localpb.FileOffer) { o.PathType = "symlink" }},
		{"no owner", func(o *localpb.FileOffer) { o.Owner = nil }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m := offeredMessage()
			c.mutate(m.GetOffer())
			if field, ok := CheckOffer(m, testFingerprint); !ok {
				t.Fatalf("CheckOffer refused at the limit: %q", field)
			}
		})
	}
}

// TestCheckOfferFingerprint checks the sender fingerprint rule.
func TestCheckOfferFingerprint(t *testing.T) {
	for _, fp := range []string{"", "abc", strings.Repeat("A", 64), strings.Repeat("a", 63), strings.Repeat("g", 64)} {
		if field, ok := CheckOffer(offeredMessage(), fp); ok || field != "sender_unique_address" {
			t.Fatalf("fingerprint %q: field = %q, ok = %v; want sender_unique_address", fp, field, ok)
		}
	}
}

// TestCheckOfferExactBytes checks the exact-byte length limits on members that
// are not UTF-8.
func TestCheckOfferExactBytes(t *testing.T) {
	name255 := bytes.Repeat([]byte{0xff}, 255)
	name256 := bytes.Repeat([]byte{0xff}, 256)
	basePath := func(name []byte, total int) []byte {
		filler := total - 1 - 1 - len(name)
		out := append([]byte("/"), bytes.Repeat([]byte{0xfe}, filler)...)
		out = append(out, '/')
		return append(out, name...)
	}
	cases := []struct {
		name   string
		path   []byte
		file   []byte
		field  string
		accept bool
	}{
		{"name at 255 exact bytes", basePath(name255, 300), name255, "", true},
		{"name at 256 exact bytes", basePath(name256, 400), name256, "name", false},
		{"path at 4096 exact bytes", basePath(name255, 4096), name255, "", true},
		{"path at 4097 exact bytes", basePath(name255, 4097), name255, "path", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m := offeredMessage()
			o := m.GetOffer()
			o.Name, o.NameBytes = replaceInvalid(string(c.file)), c.file
			o.Path, o.PathBytes = replaceInvalid(string(c.path)), c.path
			o.RealPath, o.RealPathBytes = o.Path, c.path
			field, ok := CheckOffer(m, testFingerprint)
			if ok != c.accept {
				t.Fatalf("CheckOffer = %q, %v; want accepted %v", field, ok, c.accept)
			}
			if !ok && field != c.field {
				t.Fatalf("field = %q, want %q", field, c.field)
			}
		})
	}
}

// TestExactMember checks the member and bytes pair rules.
func TestExactMember(t *testing.T) {
	cases := []struct {
		name  string
		text  string
		raw   []byte
		ok    bool
		exact string
	}{
		{"utf-8 member", "abc", nil, true, "abc"},
		{"invalid member without bytes", "a\xff", nil, false, ""},
		{"valid utf-8 bytes", "abc", []byte("abc"), false, ""},
		{"not the replacement form", "a?", []byte("a\xff"), false, ""},
		{"replacement form", "a�", []byte("a\xff"), true, "a\xff"},
		{"one replacement per byte", "��", []byte("\xe2\x82"), true, "\xe2\x82"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			exact, ok := exactMember(c.text, c.raw)
			if ok != c.ok {
				t.Fatalf("exactMember = %v, want %v", ok, c.ok)
			}
			if ok && string(exact) != c.exact {
				t.Fatalf("exact = %x, want %x", exact, c.exact)
			}
		})
	}
}

// TestValidOfferID checks the canonical UUID rule without a version or variant
// check.
func TestValidOfferID(t *testing.T) {
	valid := []string{
		"7c1e0000-0000-4000-8000-000000000000",
		"00000000-0000-5000-8000-000000000000",
		"00000000-0000-4000-0000-000000000000",
		"ffffffff-ffff-ffff-ffff-ffffffffffff",
	}
	for _, id := range valid {
		if !ValidOfferID(id) {
			t.Errorf("ValidOfferID(%q) = false, want true", id)
		}
	}
	invalid := []string{
		"",
		"7c1e0000-0000-4000-8000-00000000000",
		"7C1E0000-0000-4000-8000-000000000000",
		"7c1e0000000040008000000000000000",
		"7c1e0000-0000-4000-8000-00000000000g",
		"7c1e0000_0000-4000-8000-000000000000",
	}
	for _, id := range invalid {
		if ValidOfferID(id) {
			t.Errorf("ValidOfferID(%q) = true, want false", id)
		}
	}
}
