package broker

import (
	"strings"
	"testing"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

const checkOfferID = "11111111-2222-4333-8444-555555555555"

// validOffer returns an offer that passes the check, for a test to break one
// member of.
func validOffer() *localpb.FileMessage {
	return &localpb.FileMessage{
		OfferId: checkOfferID,
		Kind: &localpb.FileMessage_Offer{Offer: &localpb.FileOffer{
			Path:        "/home/alice/report.bin",
			RealPath:    "/home/alice/report.bin",
			Name:        "report.bin",
			PathType:    "file",
			Size:        512,
			Sha256:      strings.Repeat("a", 64),
			Mode:        0o644,
			Owner:       &localpb.FileOwner{Uid: 1000, Name: "alice"},
			Modified:    "2026-12-13T10:00:00Z",
			Delivery:    "inline",
			ExpiresInMs: 1800000,
			MediaType:   "application/octet-stream",
		}},
	}
}

func localOfferContext(m *localpb.FileMessage) offerCheckContext {
	o := m.GetOffer()
	return offerCheckContext{
		Fingerprint: testFingerprint,
		URL:         offerURL(testFingerprint, m.GetOfferId()),
		Filename:    o.GetName(),
		MediaType:   o.GetMediaType(),
	}
}

// TestOfferCheck checks each offer rule against the failed member's name.
func TestOfferCheck(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(m *localpb.FileMessage, ctx *offerCheckContext)
		failed string
	}{
		{"valid", func(*localpb.FileMessage, *offerCheckContext) {}, ""},
		{"offer id not a UUID", func(m *localpb.FileMessage, _ *offerCheckContext) { m.OfferId = "not-a-uuid" }, "offer_id"},
		{"offer id uppercase", func(m *localpb.FileMessage, _ *offerCheckContext) {
			m.OfferId = "AAAAAAAA-BBBB-4CCC-8DDD-EEEEEEEEEEEE"
		}, "offer_id"},
		{"offer id of another version is accepted", func(m *localpb.FileMessage, ctx *offerCheckContext) {
			m.OfferId = "11111111-2222-1333-8444-555555555555"
			ctx.URL = offerURL(testFingerprint, m.OfferId)
		}, ""},
		{"path relative", func(m *localpb.FileMessage, _ *offerCheckContext) { m.GetOffer().Path = "report.bin" }, "path"},
		{"path too long", func(m *localpb.FileMessage, ctx *offerCheckContext) {
			m.GetOffer().Path = "/" + strings.Repeat("a", maxPathBytes)
		}, "path"},
		{"real path too long", func(m *localpb.FileMessage, _ *offerCheckContext) {
			m.GetOffer().RealPath = "/" + strings.Repeat("a", maxPathBytes)
		}, "real_path"},
		{"real path relative", func(m *localpb.FileMessage, _ *offerCheckContext) { m.GetOffer().RealPath = "x/report.bin" }, "real_path"},
		{"name empty", func(m *localpb.FileMessage, ctx *offerCheckContext) { m.GetOffer().Name = ""; ctx.Filename = "" }, "name"},
		{"name dot", func(m *localpb.FileMessage, ctx *offerCheckContext) { m.GetOffer().Name = "."; ctx.Filename = "." }, "name"},
		{"name dotdot", func(m *localpb.FileMessage, ctx *offerCheckContext) { m.GetOffer().Name = ".."; ctx.Filename = ".." }, "name"},
		{"name slash", func(m *localpb.FileMessage, ctx *offerCheckContext) { m.GetOffer().Name = "a/b"; ctx.Filename = "a/b" }, "name"},
		{"name parent traversal", func(m *localpb.FileMessage, ctx *offerCheckContext) {
			m.GetOffer().Name = "../conftest.py"
			ctx.Filename = "../conftest.py"
		}, "name"},
		{"name backslash", func(m *localpb.FileMessage, ctx *offerCheckContext) { m.GetOffer().Name = `a\b`; ctx.Filename = `a\b` }, "name"},
		{"name control character", func(m *localpb.FileMessage, ctx *offerCheckContext) {
			m.GetOffer().Name = "a\x07b"
			ctx.Filename = "a\x07b"
		}, "name"},
		{"name C1 control", func(m *localpb.FileMessage, ctx *offerCheckContext) {
			m.GetOffer().Name = "a\u0085b"
			ctx.Filename = "a\u0085b"
		}, "name"},
		{"name DEL", func(m *localpb.FileMessage, ctx *offerCheckContext) {
			m.GetOffer().Name = "a\x7fb"
			ctx.Filename = "a\x7fb"
		}, "name"},
		{"name not the base of path", func(m *localpb.FileMessage, ctx *offerCheckContext) {
			m.GetOffer().Name = "other.bin"
			ctx.Filename = "other.bin"
		}, "name"},
		{"filename differs", func(m *localpb.FileMessage, ctx *offerCheckContext) { ctx.Filename = "other.bin" }, "filename"},
		{"note too long", func(m *localpb.FileMessage, _ *offerCheckContext) {
			m.GetOffer().Note = strings.Repeat("n", maxNoteBytes+1)
		}, "note"},
		{"owner missing", func(m *localpb.FileMessage, _ *offerCheckContext) { m.GetOffer().Owner = nil }, "owner"},
		{"owner name too long", func(m *localpb.FileMessage, _ *offerCheckContext) {
			m.GetOffer().Owner = &localpb.FileOwner{Uid: 1000, Name: strings.Repeat("o", maxOwnerBytes+1)}
		}, "owner.name"},
		{"media type no slash", func(m *localpb.FileMessage, _ *offerCheckContext) { m.GetOffer().MediaType = "text" }, "media_type"},
		{"media type empty subtype", func(m *localpb.FileMessage, _ *offerCheckContext) { m.GetOffer().MediaType = "text/" }, "media_type"},
		{"media type two slashes", func(m *localpb.FileMessage, _ *offerCheckContext) { m.GetOffer().MediaType = "a/b/c" }, "media_type"},
		{"media type begins with punctuation", func(m *localpb.FileMessage, _ *offerCheckContext) { m.GetOffer().MediaType = "!/text" }, "media_type"},
		{"media type control characters", func(m *localpb.FileMessage, _ *offerCheckContext) {
			m.GetOffer().MediaType = strings.Repeat("\x01", 3<<20)
		}, "media_type"},
		{"media type differs from the file part", func(m *localpb.FileMessage, ctx *offerCheckContext) { ctx.MediaType = "text/plain" }, "media_type"},
		{"url names another Broker", func(m *localpb.FileMessage, ctx *offerCheckContext) {
			ctx.URL = offerURL(strings.Repeat("f", 64), m.GetOfferId())
		}, "url"},
		{"url names another offer", func(m *localpb.FileMessage, ctx *offerCheckContext) {
			ctx.URL = offerURL(testFingerprint, "99999999-2222-4333-8444-555555555555")
		}, "url"},
		{"mode out of range", func(m *localpb.FileMessage, _ *offerCheckContext) { m.GetOffer().Mode = 0o10000 }, "mode"},
		{"modified not a time", func(m *localpb.FileMessage, _ *offerCheckContext) { m.GetOffer().Modified = "yesterday" }, "modified"},
		{"size above 2^53-1", func(m *localpb.FileMessage, _ *offerCheckContext) { m.GetOffer().Size = maxFileSize + 1 }, "size"},
		{"sha256 uppercase", func(m *localpb.FileMessage, _ *offerCheckContext) { m.GetOffer().Sha256 = strings.Repeat("A", 64) }, "sha256"},
		{"sha256 short", func(m *localpb.FileMessage, _ *offerCheckContext) { m.GetOffer().Sha256 = strings.Repeat("a", 63) }, "sha256"},
		{"path type undefined", func(m *localpb.FileMessage, _ *offerCheckContext) { m.GetOffer().PathType = "directory" }, "path_type"},
		{"delivery undefined", func(m *localpb.FileMessage, _ *offerCheckContext) { m.GetOffer().Delivery = "carrier-pigeon" }, "delivery"},
		{"delivery does not match size", func(m *localpb.FileMessage, _ *offerCheckContext) {
			m.GetOffer().Size = InlineMaxBytes + 1
		}, "delivery"},
		{"channel key missing", func(m *localpb.FileMessage, _ *offerCheckContext) {
			o := m.GetOffer()
			o.Size = InlineMaxBytes + 1
			o.Delivery = "channel"
		}, "key"},
		{"inline key present", func(m *localpb.FileMessage, _ *offerCheckContext) {
			m.GetOffer().Key = make([]byte, 32)
		}, "key"},
		{"peer sender id malformed", func(m *localpb.FileMessage, ctx *offerCheckContext) {
			ctx.FromPeer = true
			ctx.SenderRef = "6a1b2c"
			ctx.SenderID = "xyz"
		}, "sender_id"},
		{"peer sender id not beginning with ref", func(m *localpb.FileMessage, ctx *offerCheckContext) {
			ctx.FromPeer = true
			ctx.SenderRef = "aaaaaa"
			ctx.SenderID = strings.Repeat("b", 64)
		}, "sender_id"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := validOffer()
			ctx := localOfferContext(m)
			tc.mutate(m, &ctx)
			if got := offerCheck(m, ctx); got != tc.failed {
				t.Fatalf("offerCheck = %q, want %q", got, tc.failed)
			}
		})
	}
}

// TestOfferCheckPeerSenderID checks the sender_id rule a peer's offer carries.
func TestOfferCheckPeerSenderID(t *testing.T) {
	m := validOffer()
	ctx := localOfferContext(m)
	ctx.FromPeer = true
	ctx.SenderRef = "6a1b2c"
	ctx.SenderID = "6a1b2c" + strings.Repeat("d", 58)
	if got := offerCheck(m, ctx); got != "" {
		t.Fatalf("offerCheck = %q, want pass", got)
	}
}

// TestOfferCheckExactBytes checks the non-UTF-8 rules: sizes and comparisons
// measure the exact bytes, and a member must be the replacement form of its
// <member>_bytes.
func TestOfferCheckExactBytes(t *testing.T) {
	build := func(nameBytesLen int) (*localpb.FileMessage, offerCheckContext) {
		exact := strings.Repeat("\xff", nameBytesLen)
		replacement := replaceInvalidUTF8([]byte(exact))
		m := validOffer()
		o := m.GetOffer()
		o.Path = "/home/alice/" + replacement
		o.RealPath = o.Path
		o.Name = replacement
		o.NameBytes = []byte(exact)
		o.PathBytes = []byte("/home/alice/" + exact)
		o.RealPathBytes = o.PathBytes
		ctx := localOfferContext(m)
		ctx.Filename = replacement
		return m, ctx
	}

	t.Run("name of 255 bytes 0xff passes", func(t *testing.T) {
		m, ctx := build(255)
		if got := offerCheck(m, ctx); got != "" {
			t.Fatalf("offerCheck = %q, want pass", got)
		}
	})
	t.Run("name of 256 bytes 0xff is refused", func(t *testing.T) {
		m, ctx := build(256)
		if got := offerCheck(m, ctx); got != "name" {
			t.Fatalf("offerCheck = %q, want name", got)
		}
	})
	t.Run("member not the replacement form is refused", func(t *testing.T) {
		m, ctx := build(3)
		m.GetOffer().Name = "�"
		ctx.Filename = "�"
		if got := offerCheck(m, ctx); got != "name" {
			t.Fatalf("offerCheck = %q, want name", got)
		}
	})
	t.Run("valid-UTF-8 member bytes are refused", func(t *testing.T) {
		m, ctx := build(3)
		m.GetOffer().NameBytes = []byte("abc")
		m.GetOffer().Name = "abc"
		ctx.Filename = "abc"
		if got := offerCheck(m, ctx); got != "name" {
			t.Fatalf("offerCheck = %q, want name", got)
		}
	})
	t.Run("truncated sequence becomes one U+FFFD per byte", func(t *testing.T) {
		if got := replaceInvalidUTF8([]byte("\xe2\x82")); got != "��" {
			t.Fatalf("replaceInvalidUTF8 = %q, want two U+FFFD", got)
		}
	})
}

// TestKindCheck checks each non-offer kind's closed sets and bounds.
func TestKindCheck(t *testing.T) {
	token := make([]byte, 32)
	cases := []struct {
		name   string
		m      *localpb.FileMessage
		failed string
	}{
		{"accept valid", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token}}}, ""},
		{"accept short token", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token[:31]}}}, "token"},
		{"accept bad key", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token, Key: make([]byte, 31)}}}, "key"},
		{"decline valid", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: "declined"}}}, ""},
		{"decline undefined reason", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: "because"}}}, "reason"},
		{"decline note of 4097 bytes", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: "declined", Note: strings.Repeat("n", 4097)}}}, "note"},
		{"decline note of 4096 bytes passes", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: "declined", Note: strings.Repeat("n", 4096)}}}, ""},
		{"content valid", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte("x")}}}, ""},
		{"content short token", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token[:1]}}}, "token"},
		{"content raw over 750000", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: make([]byte, InlineMaxBytes+1)}}}, "raw"},
		{"result completed", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "completed", Bytes: 3}}}, ""},
		{"result outcome undefined", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "abandoned"}}}, "outcome"},
		{"result completed with a reason", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "completed", Reason: "write_failed"}}}, "reason"},
		{"result cancelled", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "cancelled", Reason: "cancelled"}}}, ""},
		{"result expired", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "expired", Reason: "expired"}}}, ""},
		{"result expired with another reason", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "expired", Reason: "cancelled"}}}, "reason"},
		{"result failed source_changed", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "failed", Reason: "source_changed"}}}, ""},
		{"result failed undefined reason", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "failed", Reason: "unspecified"}}}, "reason"},
		{"result connection_lost with security warning", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "failed", Reason: "connection_lost", SecurityWarning: true}}}, "security_warning"},
		{"result token_rejected with security warning", &localpb.FileMessage{OfferId: checkOfferID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "failed", Reason: "token_rejected", SecurityWarning: true}}}, ""},
		{"undefined offer id", &localpb.FileMessage{OfferId: "x", Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token}}}, "offer_id"},
		{"non-UUID id on a decline", &localpb.FileMessage{OfferId: "not-a-uuid", Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: "declined"}}}, "offer_id"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := kindCheck(tc.m); got != tc.failed {
				t.Fatalf("kindCheck = %q, want %q", got, tc.failed)
			}
		})
	}
}

func TestDirectCopyCheck(t *testing.T) {
	valid := &localpb.LocalDirectCopy{SocketPath: "/home/alice/dc.sock", Token: make([]byte, 32)}
	if got := directCopyCheck(nil); got != "" {
		t.Errorf("nil block = %q, want valid", got)
	}
	if got := directCopyCheck(valid); got != "" {
		t.Errorf("valid block = %q, want valid", got)
	}
	cases := []struct {
		name string
		dc   *localpb.LocalDirectCopy
		want string
	}{
		{"short token", &localpb.LocalDirectCopy{SocketPath: valid.SocketPath, Token: make([]byte, 31)}, "local_direct_copy.token"},
		{"empty path", &localpb.LocalDirectCopy{SocketPath: "", Token: valid.Token}, "local_direct_copy.socket_path"},
		{"relative path", &localpb.LocalDirectCopy{SocketPath: "dc.sock", Token: valid.Token}, "local_direct_copy.socket_path"},
		{"path with NUL", &localpb.LocalDirectCopy{SocketPath: "/home/a\x00b", Token: valid.Token}, "local_direct_copy.socket_path"},
		{"long path", &localpb.LocalDirectCopy{SocketPath: "/" + strings.Repeat("a", 104), Token: valid.Token}, "local_direct_copy.socket_path"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := directCopyCheck(tc.dc); got != tc.want {
				t.Fatalf("directCopyCheck = %q, want %q", got, tc.want)
			}
		})
	}
}
