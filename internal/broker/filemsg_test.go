package broker

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/wangzw/peers/internal/broker/deliverpb"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

const testFingerprint = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func fullOffer(offerID string) *localpb.FileMessage {
	return &localpb.FileMessage{
		OfferId: offerID,
		Kind: &localpb.FileMessage_Offer{Offer: &localpb.FileOffer{
			Path:        "/home/alice/data/report.bin",
			RealPath:    "/srv/data/report.bin",
			Name:        "report.bin",
			PathType:    "symlink",
			Size:        512,
			Sha256:      strings.Repeat("a", 64),
			Mode:        0o640,
			Owner:       &localpb.FileOwner{Uid: 1000, Name: "alice"},
			Modified:    "2026-12-13T10:00:00Z",
			Delivery:    "inline",
			ExpiresInMs: 1800000,
			Note:        "please review",
			MediaType:   "application/octet-stream",
		}},
	}
}

// TestFileMsgRoundTripEachKind checks that every kind round trips one to one.
func TestFileMsgRoundTripEachKind(t *testing.T) {
	offerID := "11111111-2222-4333-8444-555555555555"
	token := bytes.Repeat([]byte{0xab}, 32)
	key := bytes.Repeat([]byte{0xcd}, 32)
	cases := []struct {
		name string
		msg  *localpb.FileMessage
	}{
		{"offer inline", fullOffer(offerID)},
		{"accept", &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token}}}},
		{"accept channel", &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token, Key: key}}}},
		{"decline", &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: "declined", Note: "no thanks"}}}},
		{"content", &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{Token: token, Raw: []byte("hello"), Name: "report.bin", MediaType: "text/plain"}}}},
		{"result", &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "completed", Bytes: 512}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body, err := encodeFileBody(tc.msg, testFingerprint)
			if err != nil {
				t.Fatalf("encodeFileBody: %v", err)
			}
			env, failed, err := decodeFileBody(body)
			if err != nil {
				t.Fatalf("decodeFileBody: %v", err)
			}
			if failed != "" {
				t.Fatalf("decodeFileBody failed member %q", failed)
			}
			if !proto.Equal(tc.msg, env.Message) {
				t.Fatalf("round trip mismatch:\n got %v\nwant %v", env.Message, tc.msg)
			}
		})
	}
}

// TestFileMsgOfferURL checks the offer's file-part URL.
func TestFileMsgOfferURL(t *testing.T) {
	offerID := "11111111-2222-4333-8444-555555555555"
	body, err := encodeFileBody(fullOffer(offerID), testFingerprint)
	if err != nil {
		t.Fatalf("encodeFileBody: %v", err)
	}
	if got := body.GetParts()[1].GetUrl(); got != offerURL(testFingerprint, offerID) {
		t.Fatalf("offer url = %q, want %q", got, offerURL(testFingerprint, offerID))
	}
}

// TestFileMsgA2AFieldNumbers checks that Part and Message keep A2A 1.0.0's field
// numbers.
func TestFileMsgA2AFieldNumbers(t *testing.T) {
	partFields := (&deliverpb.Part{}).ProtoReflect().Descriptor().Fields()
	wantPart := map[string]int32{"text": 1, "raw": 2, "url": 3, "data": 4, "filename": 6, "media_type": 7}
	for name, number := range wantPart {
		fd := partFields.ByTextName(name)
		if fd == nil {
			t.Fatalf("Part has no field %q", name)
		}
		if got := int32(fd.Number()); got != number {
			t.Fatalf("Part.%s number = %d, want %d", name, got, number)
		}
	}
	msgFields := (&deliverpb.Message{}).ProtoReflect().Descriptor().Fields()
	wantMsg := map[string]int32{"message_id": 1, "role": 4, "parts": 5}
	for name, number := range wantMsg {
		fd := msgFields.ByTextName(name)
		if fd == nil {
			t.Fatalf("Message has no field %q", name)
		}
		if got := int32(fd.Number()); got != number {
			t.Fatalf("Message.%s number = %d, want %d", name, got, number)
		}
	}
}

// TestFileMsgBase64URL checks that token and key travel as base64url without
// padding.
func TestFileMsgBase64URL(t *testing.T) {
	token := bytes.Repeat([]byte{0xfb}, 32)
	msg := &localpb.FileMessage{
		OfferId: "11111111-2222-4333-8444-555555555555",
		Kind:    &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token}},
	}
	body, err := encodeFileBody(msg, testFingerprint)
	if err != nil {
		t.Fatalf("encodeFileBody: %v", err)
	}
	raw, ok := body.GetParts()[0].GetData().GetStructValue().GetFields()["token"]
	if !ok {
		t.Fatal("data part has no token")
	}
	got := raw.GetStringValue()
	if strings.ContainsAny(got, "+/=") {
		t.Fatalf("token %q is not base64url without padding", got)
	}
	if want := base64.RawURLEncoding.EncodeToString(token); got != want {
		t.Fatalf("token = %q, want %q", got, want)
	}
}

// TestFileMsgNonUTF8Bytes checks that a non-UTF-8 name travels in name_bytes and
// that the file part's filename is the replacement form.
func TestFileMsgNonUTF8Bytes(t *testing.T) {
	exact := bytes.Repeat([]byte{0xff}, 255)
	replacement := strings.Repeat("�", 255)
	offerID := "11111111-2222-4333-8444-555555555555"
	msg := fullOffer(offerID)
	o := msg.GetOffer()
	o.Path = "/home/alice/" + replacement
	o.RealPath = o.Path
	o.Name = replacement
	o.NameBytes = exact
	o.PathBytes = []byte("/home/alice/" + string(exact))
	o.RealPathBytes = o.PathBytes
	body, err := encodeFileBody(msg, testFingerprint)
	if err != nil {
		t.Fatalf("encodeFileBody: %v", err)
	}
	fields := body.GetParts()[0].GetData().GetStructValue().GetFields()
	got, ok := fields["name_bytes"]
	if !ok {
		t.Fatal("data part has no name_bytes")
	}
	if want := base64.StdEncoding.EncodeToString(exact); got.GetStringValue() != want {
		t.Fatalf("name_bytes = %q, want standard base64 %q", got.GetStringValue(), want)
	}
	if body.GetParts()[1].GetFilename() != replacement {
		t.Fatalf("file part filename = %q, want the replacement form", body.GetParts()[1].GetFilename())
	}
	env, failed, err := decodeFileBody(body)
	if err != nil || failed != "" {
		t.Fatalf("decode: %v %q", err, failed)
	}
	if !bytes.Equal(env.Message.GetOffer().GetNameBytes(), exact) {
		t.Fatalf("decoded name_bytes = %x, want %x", env.Message.GetOffer().GetNameBytes(), exact)
	}
}

// strictOfferFields returns the data-part members of a valid offer.
func strictOfferFields() map[string]any {
	return map[string]any{
		"type":          fileTypeOffer,
		"offer_id":      checkOfferID,
		"path":          "/home/alice/report.bin",
		"real_path":     "/home/alice/report.bin",
		"name":          "report.bin",
		"path_type":     "file",
		"size":          float64(512),
		"sha256":        strings.Repeat("a", 64),
		"mode":          float64(0o644),
		"owner":         map[string]any{"uid": float64(1000), "name": "alice"},
		"modified":      "2026-12-13T10:00:00Z",
		"delivery":      "inline",
		"expires_in_ms": float64(1800000),
		"note":          "",
	}
}

// strictBody builds a one-data-part body with the given members and optional
// extra parts.
func strictBody(t *testing.T, members map[string]any, parts ...*deliverpb.Part) *deliverpb.Message {
	t.Helper()
	st, err := structpb.NewStruct(members)
	if err != nil {
		t.Fatalf("structpb.NewStruct: %v", err)
	}
	all := []*deliverpb.Part{{Content: &deliverpb.Part_Data{Data: structpb.NewStructValue(st)}}}
	all = append(all, parts...)
	return &deliverpb.Message{Role: deliverpb.Role_ROLE_USER, Parts: all}
}

func strictOfferBody(t *testing.T, mutate func(fields map[string]any, body *deliverpb.Message)) *deliverpb.Message {
	t.Helper()
	fields := strictOfferFields()
	body := strictBody(t, fields, &deliverpb.Part{
		Filename:  "report.bin",
		MediaType: "application/octet-stream",
		Content:   &deliverpb.Part_Url{Url: offerURL(testFingerprint, checkOfferID)},
	})
	if mutate != nil {
		mutate(fields, body)
	}
	// Rebuild the data part after a mutation.
	if mutate != nil {
		body = strictBody(t, fields, body.GetParts()[1:]...)
	}
	return body
}

// TestFileMsgDecodeRefusesShape checks that every malformed shape is refused
// with the failed member's name.
func TestFileMsgDecodeRefusesShape(t *testing.T) {
	token := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	cases := []struct {
		name   string
		build  func(t *testing.T) *deliverpb.Message
		failed string
	}{
		{"role unspecified", func(t *testing.T) *deliverpb.Message {
			b := strictOfferBody(t, nil)
			b.Role = deliverpb.Role_ROLE_UNSPECIFIED
			return b
		}, "role"},
		{"data part with filename", func(t *testing.T) *deliverpb.Message {
			b := strictOfferBody(t, nil)
			b.Parts[0].Filename = "x"
			return b
		}, "filename"},
		{"data part with media type", func(t *testing.T) *deliverpb.Message {
			b := strictOfferBody(t, nil)
			b.Parts[0].MediaType = "text/plain"
			return b
		}, "media_type"},
		{"part with an unknown field", func(t *testing.T) *deliverpb.Message {
			b := strictOfferBody(t, nil)
			b.Parts[1].ProtoReflect().SetUnknown([]byte{0x28, 0x01}) // field 5, the reserved metadata
			return b
		}, "part"},
		{"text beside data", func(t *testing.T) *deliverpb.Message {
			return &deliverpb.Message{Role: deliverpb.Role_ROLE_USER, Parts: []*deliverpb.Part{{Content: &deliverpb.Part_Text{Text: "hi"}}}}
		}, "text"},
		{"no parts", func(t *testing.T) *deliverpb.Message {
			return &deliverpb.Message{Role: deliverpb.Role_ROLE_USER}
		}, "parts"},
		{"three parts", func(t *testing.T) *deliverpb.Message {
			b := strictOfferBody(t, nil)
			b.Parts = append(b.Parts, &deliverpb.Part{})
			return b
		}, "parts"},
		{"data is not an object", func(t *testing.T) *deliverpb.Message {
			return &deliverpb.Message{Role: deliverpb.Role_ROLE_USER, Parts: []*deliverpb.Part{{Content: &deliverpb.Part_Data{Data: structpb.NewStringValue("x")}}}}
		}, "data"},
		{"unknown type", func(t *testing.T) *deliverpb.Message {
			return strictOfferBody(t, func(f map[string]any, _ *deliverpb.Message) { f["type"] = "peers.file.other" })
		}, "type"},
		{"missing type", func(t *testing.T) *deliverpb.Message {
			return strictOfferBody(t, func(f map[string]any, _ *deliverpb.Message) { delete(f, "type") })
		}, "type"},
		{"missing offer id", func(t *testing.T) *deliverpb.Message {
			return strictOfferBody(t, func(f map[string]any, _ *deliverpb.Message) { delete(f, "offer_id") })
		}, "offer_id"},
		{"offer missing file part", func(t *testing.T) *deliverpb.Message {
			b := strictOfferBody(t, nil)
			b.Parts = b.Parts[:1]
			return b
		}, "parts"},
		{"offer file part with raw", func(t *testing.T) *deliverpb.Message {
			b := strictOfferBody(t, nil)
			b.Parts[1].Content = &deliverpb.Part_Raw{Raw: []byte("x")}
			return b
		}, "raw"},
		{"offer file part missing url", func(t *testing.T) *deliverpb.Message {
			b := strictOfferBody(t, nil)
			b.Parts[1].Content = nil
			return b
		}, "url"},
		{"offer file part missing filename", func(t *testing.T) *deliverpb.Message {
			b := strictOfferBody(t, nil)
			b.Parts[1].Filename = ""
			return b
		}, "filename"},
		{"offer file part missing media type", func(t *testing.T) *deliverpb.Message {
			b := strictOfferBody(t, nil)
			b.Parts[1].MediaType = ""
			return b
		}, "media_type"},
		{"content with url", func(t *testing.T) *deliverpb.Message {
			return strictBody(t, map[string]any{"type": fileTypeContent, "offer_id": checkOfferID, "token": token},
				&deliverpb.Part{Filename: "a", MediaType: "text/plain", Content: &deliverpb.Part_Url{Url: "peers-file://x/y"}})
		}, "url"},
		{"content missing raw", func(t *testing.T) *deliverpb.Message {
			return strictBody(t, map[string]any{"type": fileTypeContent, "offer_id": checkOfferID, "token": token},
				&deliverpb.Part{Filename: "a", MediaType: "text/plain"})
		}, "raw"},
		{"accept with a second part", func(t *testing.T) *deliverpb.Message {
			return strictBody(t, map[string]any{"type": fileTypeAccept, "offer_id": checkOfferID, "token": token}, &deliverpb.Part{})
		}, "parts"},
		{"decline with a second part", func(t *testing.T) *deliverpb.Message {
			return strictBody(t, map[string]any{"type": fileTypeDecline, "offer_id": checkOfferID, "reason": "declined"}, &deliverpb.Part{})
		}, "parts"},
		{"result with a second part", func(t *testing.T) *deliverpb.Message {
			return strictBody(t, map[string]any{"type": fileTypeResult, "offer_id": checkOfferID, "outcome": "completed", "bytes": float64(0)}, &deliverpb.Part{})
		}, "parts"},
		{"data followed by a text part", func(t *testing.T) *deliverpb.Message {
			b := strictOfferBody(t, nil)
			b.Parts[1] = &deliverpb.Part{Content: &deliverpb.Part_Text{Text: "hi"}}
			return b
		}, "text"},
		{"missing size", func(t *testing.T) *deliverpb.Message {
			return strictOfferBody(t, func(f map[string]any, _ *deliverpb.Message) { delete(f, "size") })
		}, "size"},
		{"negative size", func(t *testing.T) *deliverpb.Message {
			return strictOfferBody(t, func(f map[string]any, _ *deliverpb.Message) { f["size"] = float64(-1) })
		}, "size"},
		{"fractional size", func(t *testing.T) *deliverpb.Message {
			return strictOfferBody(t, func(f map[string]any, _ *deliverpb.Message) { f["size"] = 1.5 })
		}, "size"},
		{"size above 2^53-1", func(t *testing.T) *deliverpb.Message {
			return strictOfferBody(t, func(f map[string]any, _ *deliverpb.Message) { f["size"] = float64(maxFileSize + 1) })
		}, "size"},
		{"mode above 07777", func(t *testing.T) *deliverpb.Message {
			return strictOfferBody(t, func(f map[string]any, _ *deliverpb.Message) { f["mode"] = float64(4294967717) })
		}, "mode"},
		{"mode not a number", func(t *testing.T) *deliverpb.Message {
			return strictOfferBody(t, func(f map[string]any, _ *deliverpb.Message) { f["mode"] = "420" })
		}, "mode"},
		{"owner uid negative", func(t *testing.T) *deliverpb.Message {
			return strictOfferBody(t, func(f map[string]any, _ *deliverpb.Message) {
				f["owner"] = map[string]any{"uid": float64(-1), "name": "alice"}
			})
		}, "owner.uid"},
		{"missing owner", func(t *testing.T) *deliverpb.Message {
			return strictOfferBody(t, func(f map[string]any, _ *deliverpb.Message) { delete(f, "owner") })
		}, "owner"},
		{"missing expires_in_ms", func(t *testing.T) *deliverpb.Message {
			return strictOfferBody(t, func(f map[string]any, _ *deliverpb.Message) { delete(f, "expires_in_ms") })
		}, "expires_in_ms"},
		{"name_bytes empty", func(t *testing.T) *deliverpb.Message {
			return strictOfferBody(t, func(f map[string]any, _ *deliverpb.Message) { f["name_bytes"] = "" })
		}, "name_bytes"},
		{"name_bytes valid UTF-8", func(t *testing.T) *deliverpb.Message {
			return strictOfferBody(t, func(f map[string]any, _ *deliverpb.Message) {
				b := base64.StdEncoding.EncodeToString([]byte("abc"))
				f["name_bytes"] = b
			})
		}, "name_bytes"},
		{"name_bytes not the replacement form", func(t *testing.T) *deliverpb.Message {
			return strictOfferBody(t, func(f map[string]any, _ *deliverpb.Message) {
				b := base64.StdEncoding.EncodeToString([]byte{0xff, 0xff})
				f["name_bytes"] = b
			})
		}, "name_bytes"},
		{"accept key empty", func(t *testing.T) *deliverpb.Message {
			return strictBody(t, map[string]any{"type": fileTypeAccept, "offer_id": checkOfferID, "token": token, "key": ""})
		}, "key"},
		{"accept token missing", func(t *testing.T) *deliverpb.Message {
			return strictBody(t, map[string]any{"type": fileTypeAccept, "offer_id": checkOfferID})
		}, "token"},
		{"accept token with a newline", func(t *testing.T) *deliverpb.Message {
			return strictBody(t, map[string]any{"type": fileTypeAccept, "offer_id": checkOfferID, "token": token[:10] + "\n" + token[10:]})
		}, "token"},
		{"accept token with non-zero trailing bits", func(t *testing.T) *deliverpb.Message {
			raw := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
			return strictBody(t, map[string]any{"type": fileTypeAccept, "offer_id": checkOfferID, "token": raw[:len(raw)-1] + "B"})
		}, "token"},
		{"decline reason missing", func(t *testing.T) *deliverpb.Message {
			return strictBody(t, map[string]any{"type": fileTypeDecline, "offer_id": checkOfferID})
		}, "reason"},
		{"decline reason not a string", func(t *testing.T) *deliverpb.Message {
			return strictBody(t, map[string]any{"type": fileTypeDecline, "offer_id": checkOfferID, "reason": float64(7)})
		}, "reason"},
		{"result outcome missing", func(t *testing.T) *deliverpb.Message {
			return strictBody(t, map[string]any{"type": fileTypeResult, "offer_id": checkOfferID, "bytes": float64(0)})
		}, "outcome"},
		{"result bytes missing", func(t *testing.T) *deliverpb.Message {
			return strictBody(t, map[string]any{"type": fileTypeResult, "offer_id": checkOfferID, "outcome": "completed"})
		}, "bytes"},
		{"result security warning not a bool", func(t *testing.T) *deliverpb.Message {
			return strictBody(t, map[string]any{"type": fileTypeResult, "offer_id": checkOfferID, "outcome": "failed", "reason": "token_rejected", "bytes": float64(0), "security_warning": "true"})
		}, "security_warning"},
		{"completed with a numeric reason", func(t *testing.T) *deliverpb.Message {
			return strictBody(t, map[string]any{"type": fileTypeResult, "offer_id": checkOfferID, "outcome": "completed", "reason": float64(7), "bytes": float64(0)})
		}, "reason"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env, failed, err := decodeFileBody(tc.build(t))
			if err != nil {
				t.Fatalf("decodeFileBody: %v", err)
			}
			if env != nil {
				t.Fatalf("decodeFileBody returned an envelope for a malformed message")
			}
			if failed != tc.failed {
				t.Fatalf("failed member = %q, want %q", failed, tc.failed)
			}
		})
	}
}

// TestFileMsgDecodeOversizeDataPart checks that a data part over 128 KiB is
// refused.
func TestFileMsgDecodeOversizeDataPart(t *testing.T) {
	body := strictOfferBody(t, func(f map[string]any, _ *deliverpb.Message) {
		f["note"] = strings.Repeat("n", maxDataPartBytes)
	})
	if _, failed, _ := decodeFileBody(body); failed != "data" {
		t.Fatalf("failed member = %q, want data", failed)
	}
}

// TestFileMsgOmitsEmptyOptionalMembers checks that an empty note or reason and a
// false security warning are not encoded.
func TestFileMsgOmitsEmptyOptionalMembers(t *testing.T) {
	id := "11111111-2222-4333-8444-555555555555"
	dataFields := func(m *localpb.FileMessage) map[string]*structpb.Value {
		t.Helper()
		body, err := encodeFileBody(m, testFingerprint)
		if err != nil {
			t.Fatalf("encodeFileBody: %v", err)
		}
		return body.GetParts()[0].GetData().GetStructValue().GetFields()
	}
	result := &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "completed"}}}
	if fields := dataFields(result); fields["reason"] != nil || fields["security_warning"] != nil {
		t.Fatalf("a completed result encoded an empty reason or a false security warning")
	}
	decline := &localpb.FileMessage{OfferId: id, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: "declined"}}}
	if fields := dataFields(decline); fields["note"] != nil {
		t.Fatalf("an empty decline note was encoded")
	}
	offer := fullOffer(id)
	offer.GetOffer().Note = ""
	if fields := dataFields(offer); fields["note"] != nil {
		t.Fatalf("an empty offer note was encoded")
	}
}

// TestFileMsgLocalDirectCopyNotOnLink checks that the local-only direct-copy
// block of an accept is never encoded in the link's A2A body.
func TestFileMsgLocalDirectCopyNotOnLink(t *testing.T) {
	offerID := "11111111-2222-4333-8444-555555555555"
	accept := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{
		Token: bytes.Repeat([]byte{0x22}, 32),
		Key:   bytes.Repeat([]byte{0x33}, 32),
		LocalDirectCopy: &localpb.LocalDirectCopy{
			SocketPath: "/home/alice/dc.sock",
			Token:      bytes.Repeat([]byte{0x44}, 32),
		},
	}}}
	parts, err := encodeFileParts(accept, strings.Repeat("ab", 32))
	if err != nil {
		t.Fatalf("encodeFileParts: %v", err)
	}
	if _, ok := parts[0].GetData().GetStructValue().GetFields()["local_direct_copy"]; ok {
		t.Fatal("the encoded accept carries local_direct_copy on the link")
	}
	env, failed, err := decodeFileBody(&deliverpb.Message{Role: deliverpb.Role_ROLE_USER, Parts: parts})
	if err != nil || failed != "" {
		t.Fatalf("decodeFileBody = %v, %q", err, failed)
	}
	if got := env.Message.GetAccept().GetLocalDirectCopy(); got != nil {
		t.Fatalf("decoded accept has direct-copy block %+v, want none", got)
	}
}
