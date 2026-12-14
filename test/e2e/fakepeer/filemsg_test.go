//go:build e2e

package main

import (
	"bytes"
	"encoding/base64"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/structpb"

	"github.com/wangzw/peers/internal/broker/deliverpb"
	"github.com/wangzw/peers/internal/pairing"
)

const testOfferID = "123e4567-e89b-42d3-a456-426614174000"

func testFingerprint() string {
	var fp pairing.Fingerprint
	for i := range fp {
		fp[i] = byte(i)
	}
	return fp.String()
}

func validOfferSpec() *fileSendSpec {
	return &fileSendSpec{
		Kind:        "offer",
		OfferID:     testOfferID,
		Path:        "/home/alice/link.txt",
		RealPath:    "/srv/data/real.txt",
		Name:        "link.txt",
		PathType:    "symlink",
		Size:        10,
		Sha256:      strings.Repeat("ab", 32),
		Mode:        0o640,
		Owner:       &fileOwnerSpec{UID: 1000, Name: "alice"},
		Modified:    "2026-01-02T03:04:05Z",
		Delivery:    "inline",
		ExpiresInMs: 1800000,
		Note:        "a note",
		MediaType:   "text/plain",
	}
}

func ptrString(s string) *string { return &s }

func dataOf(t *testing.T, parts []*deliverpb.Part) map[string]any {
	t.Helper()
	if len(parts) == 0 {
		t.Fatal("the message has no parts")
	}
	sv := parts[0].GetData().GetStructValue()
	if sv == nil {
		t.Fatalf("part 0 is not a data part: %v", parts[0])
	}
	return sv.AsMap()
}

func requireFilePart(t *testing.T, parts []*deliverpb.Part, filename, mediaType string) *deliverpb.Part {
	t.Helper()
	if len(parts) != 2 {
		t.Fatalf("the message has %d parts, want 2", len(parts))
	}
	p := parts[1]
	if p.GetFilename() != filename {
		t.Errorf("file part filename = %q, want %q", p.GetFilename(), filename)
	}
	if p.GetMediaType() != mediaType {
		t.Errorf("file part media_type = %q, want %q", p.GetMediaType(), mediaType)
	}
	if p.GetText() != "" || p.GetData() != nil {
		t.Errorf("file part carries text %q or data %v", p.GetText(), p.GetData())
	}
	return p
}

// TestBuildFilePartsOffer checks the offer shape of I-22: a data part with the
// offer's members and a file part carrying the base name, the media type and
// the sending Broker's URL, and no content.
func TestBuildFilePartsOffer(t *testing.T) {
	fp := testFingerprint()
	parts, err := buildFileParts(validOfferSpec(), fp)
	if err != nil {
		t.Fatalf("build offer: %v", err)
	}
	data := dataOf(t, parts)
	want := map[string]any{
		"type":          fileTypeOffer,
		"offer_id":      testOfferID,
		"path":          "/home/alice/link.txt",
		"real_path":     "/srv/data/real.txt",
		"name":          "link.txt",
		"path_type":     "symlink",
		"size":          float64(10),
		"sha256":        strings.Repeat("ab", 32),
		"mode":          float64(0o640),
		"modified":      "2026-01-02T03:04:05Z",
		"delivery":      "inline",
		"expires_in_ms": float64(1800000),
		"note":          "a note",
		"owner":         map[string]any{"uid": float64(1000), "name": "alice"},
	}
	if !reflect.DeepEqual(data, want) {
		t.Errorf("offer data part = %#v, want %#v", data, want)
	}
	fpPart := requireFilePart(t, parts, "link.txt", "text/plain")
	if got, want := fpPart.GetUrl(), "peers-file://"+fp+"/"+testOfferID; got != want {
		t.Errorf("offer file part url = %q, want %q", got, want)
	}
	if fpPart.GetRaw() != nil {
		t.Errorf("offer file part carries raw content %q", fpPart.GetRaw())
	}
	if fpPart.GetContent() == nil {
		t.Error("offer file part carries no content branch")
	}
	if _, ok := fpPart.GetContent().(*deliverpb.Part_Url); !ok {
		t.Errorf("offer file part content is %T, want url", fpPart.GetContent())
	}

	// An offer without a note leaves the member out.
	noNote := validOfferSpec()
	noNote.Note = ""
	parts, err = buildFileParts(noNote, fp)
	if err != nil {
		t.Fatalf("build offer without note: %v", err)
	}
	data = dataOf(t, parts)
	if _, ok := data["note"]; ok {
		t.Errorf("an offer with no note carries note %v", data["note"])
	}

	// Bytes members use standard base64; the channel key uses base64url.
	withBytes := validOfferSpec()
	withBytes.PathBytes = []byte{0xff, 0xfe}
	withBytes.RealPathBytes = []byte{0xfd}
	withBytes.NameBytes = []byte{0xfc}
	withBytes.Key = bytes.Repeat([]byte{7}, 32)
	withBytes.Size = 750001
	withBytes.Delivery = "channel"
	parts, err = buildFileParts(withBytes, fp)
	if err != nil {
		t.Fatalf("build offer with bytes: %v", err)
	}
	data = dataOf(t, parts)
	for member, raw := range map[string][]byte{
		"path_bytes":      withBytes.PathBytes,
		"real_path_bytes": withBytes.RealPathBytes,
		"name_bytes":      withBytes.NameBytes,
	} {
		if got, want := data[member], base64.StdEncoding.EncodeToString(raw); got != want {
			t.Errorf("%s = %v, want %q", member, got, want)
		}
	}
	if got, want := data["key"], base64.RawURLEncoding.EncodeToString(withBytes.Key); got != want {
		t.Errorf("offer key = %v, want %q", got, want)
	}
}

// TestBuildFilePartsOtherKinds checks accept, decline, content and result
// against the shapes of I-22.
func TestBuildFilePartsOtherKinds(t *testing.T) {
	fp := testFingerprint()
	token := bytes.Repeat([]byte{0xab}, 32)
	key := bytes.Repeat([]byte{0xcd}, 32)
	raw := []byte("inline bytes")

	t.Run("accept", func(t *testing.T) {
		parts, err := buildFileParts(&fileSendSpec{Kind: "accept", OfferID: testOfferID, Token: token}, fp)
		if err != nil {
			t.Fatalf("build accept: %v", err)
		}
		if len(parts) != 1 {
			t.Fatalf("accept has %d parts, want 1", len(parts))
		}
		data := dataOf(t, parts)
		if data["type"] != fileTypeAccept || data["offer_id"] != testOfferID {
			t.Errorf("accept data = %v", data)
		}
		if got, want := data["token"], base64.RawURLEncoding.EncodeToString(token); got != want {
			t.Errorf("accept token = %v, want %q", got, want)
		}
		if _, ok := data["key"]; ok {
			t.Errorf("inline accept carries key %v", data["key"])
		}
		channel, err := buildFileParts(&fileSendSpec{Kind: "accept", OfferID: testOfferID, Token: token, Key: key}, fp)
		if err != nil {
			t.Fatalf("build channel accept: %v", err)
		}
		data = dataOf(t, channel)
		if got, want := data["key"], base64.RawURLEncoding.EncodeToString(key); got != want {
			t.Errorf("accept key = %v, want %q", got, want)
		}
	})

	t.Run("decline", func(t *testing.T) {
		parts, err := buildFileParts(&fileSendSpec{Kind: "decline", OfferID: testOfferID, Reason: "declined", Note: "no thanks"}, fp)
		if err != nil {
			t.Fatalf("build decline: %v", err)
		}
		if len(parts) != 1 {
			t.Fatalf("decline has %d parts, want 1", len(parts))
		}
		data := dataOf(t, parts)
		want := map[string]any{"type": fileTypeDecline, "offer_id": testOfferID, "reason": "declined", "note": "no thanks"}
		if !reflect.DeepEqual(data, want) {
			t.Errorf("decline data = %#v, want %#v", data, want)
		}
		bare, err := buildFileParts(&fileSendSpec{Kind: "decline", OfferID: testOfferID, Reason: "declined"}, fp)
		if err != nil {
			t.Fatalf("build decline without note: %v", err)
		}
		if _, ok := dataOf(t, bare)["note"]; ok {
			t.Error("a decline without a note carries one")
		}
	})

	t.Run("content", func(t *testing.T) {
		parts, err := buildFileParts(&fileSendSpec{
			Kind: "content", OfferID: testOfferID, Token: token, Raw: raw, Name: "file.txt", MediaType: "text/plain",
		}, fp)
		if err != nil {
			t.Fatalf("build content: %v", err)
		}
		data := dataOf(t, parts)
		if data["type"] != fileTypeContent || data["token"] != base64.RawURLEncoding.EncodeToString(token) {
			t.Errorf("content data = %v", data)
		}
		if _, ok := data["raw"]; ok {
			t.Error("content data part carries raw bytes")
		}
		fpPart := requireFilePart(t, parts, "file.txt", "text/plain")
		if got := fpPart.GetRaw(); !bytes.Equal(got, raw) {
			t.Errorf("content file part raw = %q, want %q", got, raw)
		}
		if fpPart.GetUrl() != "" {
			t.Errorf("content file part carries url %q", fpPart.GetUrl())
		}
	})

	t.Run("result", func(t *testing.T) {
		parts, err := buildFileParts(&fileSendSpec{Kind: "result", OfferID: testOfferID, Outcome: "completed", Bytes: 10}, fp)
		if err != nil {
			t.Fatalf("build completed result: %v", err)
		}
		want := map[string]any{"type": fileTypeResult, "offer_id": testOfferID, "outcome": "completed", "bytes": float64(10)}
		if got := dataOf(t, parts); !reflect.DeepEqual(got, want) {
			t.Errorf("completed result data = %#v, want %#v", got, want)
		}
		failed, err := buildFileParts(&fileSendSpec{
			Kind: "result", OfferID: testOfferID, Outcome: "failed", Reason: "checksum_mismatch", Bytes: 5, SecurityWarning: true,
		}, fp)
		if err != nil {
			t.Fatalf("build failed result: %v", err)
		}
		want = map[string]any{
			"type": fileTypeResult, "offer_id": testOfferID, "outcome": "failed",
			"reason": "checksum_mismatch", "bytes": float64(5), "security_warning": true,
		}
		if got := dataOf(t, failed); !reflect.DeepEqual(got, want) {
			t.Errorf("failed result data = %#v, want %#v", got, want)
		}
		unmarked, err := buildFileParts(&fileSendSpec{
			Kind: "result", OfferID: testOfferID, Outcome: "failed", Reason: "checksum_mismatch", Bytes: 5,
		}, fp)
		if err != nil {
			t.Fatalf("build unmarked checksum result: %v", err)
		}
		if _, ok := dataOf(t, unmarked)["security_warning"]; ok {
			t.Error("an unmarked checksum result carries security_warning")
		}
	})
}

// TestBuildFilePartsBrokenOffers checks that each broken rule of
// REQ-file-transfer-099 is encoded faithfully: the broken member travels where
// I-22 places it, so a receiving Broker sees the value it must refuse.
func TestBuildFilePartsBrokenOffers(t *testing.T) {
	fp := testFingerprint()
	threeMiBControls := strings.Repeat("\x01", 3<<20)
	cases := []struct {
		name   string
		mutate func(*fileSendSpec)
		check  func(t *testing.T, parts []*deliverpb.Part)
	}{
		{
			name:   "offer id not a UUID",
			mutate: func(s *fileSendSpec) { s.OfferID = "offer-1" },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if got := dataOf(t, parts)["offer_id"]; got != "offer-1" {
					t.Errorf("offer_id = %v, want offer-1", got)
				}
				if got, want := parts[1].GetUrl(), "peers-file://"+fp+"/offer-1"; got != want {
					t.Errorf("url = %q, want %q", got, want)
				}
			},
		},
		{
			name:   "empty name",
			mutate: func(s *fileSendSpec) { s.Name = "" },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if got := dataOf(t, parts)["name"]; got != "" {
					t.Errorf("name = %v, want empty", got)
				}
				if got := parts[1].GetFilename(); got != "" {
					t.Errorf("filename = %q, want empty", got)
				}
			},
		},
		{
			name:   "dot name",
			mutate: func(s *fileSendSpec) { s.Name = "." },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if dataOf(t, parts)["name"] != "." || parts[1].GetFilename() != "." {
					t.Errorf("name = %v filename = %q, want dot", dataOf(t, parts)["name"], parts[1].GetFilename())
				}
			},
		},
		{
			name:   "dot dot name",
			mutate: func(s *fileSendSpec) { s.Name = ".." },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if dataOf(t, parts)["name"] != ".." || parts[1].GetFilename() != ".." {
					t.Errorf("name = %v filename = %q, want dot dot", dataOf(t, parts)["name"], parts[1].GetFilename())
				}
			},
		},
		{
			name:   "name with slash",
			mutate: func(s *fileSendSpec) { s.Name = "../conftest.py" },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if dataOf(t, parts)["name"] != "../conftest.py" || parts[1].GetFilename() != "../conftest.py" {
					t.Errorf("name = %v filename = %q, want ../conftest.py", dataOf(t, parts)["name"], parts[1].GetFilename())
				}
			},
		},
		{
			name:   "name with a slash in the middle",
			mutate: func(s *fileSendSpec) { s.Name = "a/b" },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if dataOf(t, parts)["name"] != "a/b" || parts[1].GetFilename() != "a/b" {
					t.Errorf("name = %v filename = %q, want a/b", dataOf(t, parts)["name"], parts[1].GetFilename())
				}
			},
		},
		{
			name:   "name with backslash",
			mutate: func(s *fileSendSpec) { s.Name = `a\b` },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if dataOf(t, parts)["name"] != `a\b` {
					t.Errorf("name = %v, want a\\b", dataOf(t, parts)["name"])
				}
			},
		},
		{
			name:   "name with NUL",
			mutate: func(s *fileSendSpec) { s.Name = "a\x00b" },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if dataOf(t, parts)["name"] != "a\x00b" {
					t.Errorf("name = %q, want a NUL inside", dataOf(t, parts)["name"])
				}
			},
		},
		{
			name:   "name with control character",
			mutate: func(s *fileSendSpec) { s.Name = "a\x01b" },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if dataOf(t, parts)["name"] != "a\x01b" {
					t.Errorf("name = %q, want a control character inside", dataOf(t, parts)["name"])
				}
			},
		},
		{
			name:   "name over 255 bytes",
			mutate: func(s *fileSendSpec) { s.Name = strings.Repeat("n", 256) },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if got := len(dataOf(t, parts)["name"].(string)); got != 256 {
					t.Errorf("name is %d bytes, want 256", got)
				}
			},
		},
		{
			name:   "name differs from base name of path",
			mutate: func(s *fileSendSpec) { s.Name = "other.txt" },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				data := dataOf(t, parts)
				if data["name"] != "other.txt" || data["path"] != "/home/alice/link.txt" {
					t.Errorf("name = %v path = %v", data["name"], data["path"])
				}
			},
		},
		{
			name: "name differs from file part filename",
			mutate: func(s *fileSendSpec) {
				s.FilePart = &filePartSpec{Filename: ptrString("other.txt")}
			},
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if dataOf(t, parts)["name"] != "link.txt" || parts[1].GetFilename() != "other.txt" {
					t.Errorf("data name = %v filename = %q, want link.txt and other.txt", dataOf(t, parts)["name"], parts[1].GetFilename())
				}
			},
		},
		{
			name:   "path not absolute",
			mutate: func(s *fileSendSpec) { s.Path = "link.txt" },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if dataOf(t, parts)["path"] != "link.txt" {
					t.Errorf("path = %v, want link.txt", dataOf(t, parts)["path"])
				}
			},
		},
		{
			name:   "real path not absolute",
			mutate: func(s *fileSendSpec) { s.RealPath = "real.txt" },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if dataOf(t, parts)["real_path"] != "real.txt" {
					t.Errorf("real_path = %v, want real.txt", dataOf(t, parts)["real_path"])
				}
			},
		},
		{
			name:   "path over 4096 bytes",
			mutate: func(s *fileSendSpec) { s.Path = "/" + strings.Repeat("p", 4096) },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if got := len(dataOf(t, parts)["path"].(string)); got != 4097 {
					t.Errorf("path is %d bytes, want 4097", got)
				}
			},
		},
		{
			name:   "real path over 4096 bytes",
			mutate: func(s *fileSendSpec) { s.RealPath = "/" + strings.Repeat("p", 4096) },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if got := len(dataOf(t, parts)["real_path"].(string)); got != 4097 {
					t.Errorf("real_path is %d bytes, want 4097", got)
				}
			},
		},
		{
			name:   "note over 4096 bytes",
			mutate: func(s *fileSendSpec) { s.Note = strings.Repeat("n", 4097) },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if got := len(dataOf(t, parts)["note"].(string)); got != 4097 {
					t.Errorf("note is %d bytes, want 4097", got)
				}
			},
		},
		{
			name:   "owner name over 256 bytes",
			mutate: func(s *fileSendSpec) { s.Owner = &fileOwnerSpec{UID: 1, Name: strings.Repeat("o", 257)} },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				owner := dataOf(t, parts)["owner"].(map[string]any)
				if got := len(owner["name"].(string)); got != 257 {
					t.Errorf("owner name is %d bytes, want 257", got)
				}
			},
		},
		{
			name:   "media type without a slash",
			mutate: func(s *fileSendSpec) { s.MediaType = "textplain" },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if parts[1].GetMediaType() != "textplain" {
					t.Errorf("media_type = %q, want textplain", parts[1].GetMediaType())
				}
			},
		},
		{
			name:   "media type over 127 bytes",
			mutate: func(s *fileSendSpec) { s.MediaType = "text/" + strings.Repeat("a", 123) },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if got := len(parts[1].GetMediaType()); got != 128 {
					t.Errorf("media_type is %d bytes, want 128", got)
				}
			},
		},
		{
			name:   "media type of control characters",
			mutate: func(s *fileSendSpec) { s.MediaType = threeMiBControls },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if parts[1].GetMediaType() != threeMiBControls {
					t.Errorf("media_type is %d bytes, want the %d control characters", len(parts[1].GetMediaType()), len(threeMiBControls))
				}
			},
		},
		{
			name: "url names another Broker",
			mutate: func(s *fileSendSpec) {
				s.FilePart = &filePartSpec{URL: ptrString("peers-file://" + strings.Repeat("0", 64) + "/" + testOfferID)}
			},
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if got := parts[1].GetUrl(); !strings.Contains(got, strings.Repeat("0", 64)) {
					t.Errorf("url = %q, want another fingerprint", got)
				}
			},
		},
		{
			name: "url names another offer",
			mutate: func(s *fileSendSpec) {
				s.FilePart = &filePartSpec{URL: ptrString("peers-file://" + fp + "/00000000-0000-4000-8000-000000000000")}
			},
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if got := parts[1].GetUrl(); !strings.HasSuffix(got, "/00000000-0000-4000-8000-000000000000") {
					t.Errorf("url = %q, want another offer id", got)
				}
			},
		},
		{
			name:   "mode over 07777",
			mutate: func(s *fileSendSpec) { s.Mode = 0o10000 },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if got := dataOf(t, parts)["mode"]; got != float64(0o10000) {
					t.Errorf("mode = %v, want 4096", got)
				}
			},
		},
		{
			name:   "modified not a date and time",
			mutate: func(s *fileSendSpec) { s.Modified = "not-a-date" },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if dataOf(t, parts)["modified"] != "not-a-date" {
					t.Errorf("modified = %v, want not-a-date", dataOf(t, parts)["modified"])
				}
			},
		},
		{
			name:   "path type not defined",
			mutate: func(s *fileSendSpec) { s.PathType = "directory" },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if dataOf(t, parts)["path_type"] != "directory" {
					t.Errorf("path_type = %v, want directory", dataOf(t, parts)["path_type"])
				}
			},
		},
		{
			name:   "delivery not defined",
			mutate: func(s *fileSendSpec) { s.Delivery = "stream" },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if dataOf(t, parts)["delivery"] != "stream" {
					t.Errorf("delivery = %v, want stream", dataOf(t, parts)["delivery"])
				}
			},
		},
		{
			name: "inline delivery of a channel-size file",
			mutate: func(s *fileSendSpec) {
				s.Size = 750001
				s.Delivery = "inline"
			},
			check: func(t *testing.T, parts []*deliverpb.Part) {
				data := dataOf(t, parts)
				if data["delivery"] != "inline" || data["size"] != float64(750001) {
					t.Errorf("delivery = %v size = %v", data["delivery"], data["size"])
				}
			},
		},
		{
			name: "channel delivery of an inline-size file",
			mutate: func(s *fileSendSpec) {
				s.Delivery = "channel"
				s.Key = bytes.Repeat([]byte{9}, 32)
			},
			check: func(t *testing.T, parts []*deliverpb.Part) {
				data := dataOf(t, parts)
				if data["delivery"] != "channel" || data["size"] != float64(10) {
					t.Errorf("delivery = %v size = %v", data["delivery"], data["size"])
				}
			},
		},
		{
			name: "channel offer without a key",
			mutate: func(s *fileSendSpec) {
				s.Size = 750001
				s.Delivery = "channel"
			},
			check: func(t *testing.T, parts []*deliverpb.Part) {
				data := dataOf(t, parts)
				if _, ok := data["key"]; ok {
					t.Errorf("channel offer carries key %v", data["key"])
				}
				if data["delivery"] != "channel" {
					t.Errorf("delivery = %v, want channel", data["delivery"])
				}
			},
		},
		{
			name: "channel offer with a short key",
			mutate: func(s *fileSendSpec) {
				s.Size = 750001
				s.Delivery = "channel"
				s.Key = bytes.Repeat([]byte{9}, 31)
			},
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if _, ok := dataOf(t, parts)["key"]; !ok {
					t.Error("channel offer carries no key")
				}
			},
		},
		{
			name:   "inline offer with a key",
			mutate: func(s *fileSendSpec) { s.Key = bytes.Repeat([]byte{9}, 32) },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if _, ok := dataOf(t, parts)["key"]; !ok {
					t.Error("inline offer carries no key")
				}
			},
		},
		{
			name:   "sha256 not hexadecimal",
			mutate: func(s *fileSendSpec) { s.Sha256 = "not-a-digest" },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if dataOf(t, parts)["sha256"] != "not-a-digest" {
					t.Errorf("sha256 = %v", dataOf(t, parts)["sha256"])
				}
			},
		},
		{
			name:   "size over the limit",
			mutate: func(s *fileSendSpec) { s.Size = 1 << 53 },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if got := dataOf(t, parts)["size"]; got != float64(1<<53) {
					t.Errorf("size = %v, want %v", got, float64(1<<53))
				}
			},
		},
		{
			name:   "path_bytes not the replacement form",
			mutate: func(s *fileSendSpec) { s.PathBytes = []byte("valid") },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if got, want := dataOf(t, parts)["path_bytes"], base64.StdEncoding.EncodeToString([]byte("valid")); got != want {
					t.Errorf("path_bytes = %v, want %q", got, want)
				}
			},
		},
		{
			name:   "missing owner",
			mutate: func(s *fileSendSpec) { s.Data = map[string]any{"owner": nil} },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if _, ok := dataOf(t, parts)["owner"]; ok {
					t.Error("offer carries owner")
				}
			},
		},
		{
			name:   "missing file part",
			mutate: func(s *fileSendSpec) { s.OmitFilePart = true },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if len(parts) != 1 {
					t.Errorf("offer has %d parts, want 1 without the file part", len(parts))
				}
			},
		},
		{
			name: "file part missing its media type",
			mutate: func(s *fileSendSpec) {
				s.FilePart = &filePartSpec{MediaType: ptrString("")}
			},
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if len(parts) != 2 || parts[1].GetMediaType() != "" {
					t.Errorf("file part media_type = %q, want empty", parts[len(parts)-1].GetMediaType())
				}
			},
		},
		{
			name:   "data member replaced by a wrong type",
			mutate: func(s *fileSendSpec) { s.Data = map[string]any{"size": "ten"} },
			check: func(t *testing.T, parts []*deliverpb.Part) {
				if dataOf(t, parts)["size"] != "ten" {
					t.Errorf("size = %v, want the string ten", dataOf(t, parts)["size"])
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := validOfferSpec()
			tc.mutate(spec)
			parts, err := buildFileParts(spec, fp)
			if err != nil {
				t.Fatalf("build offer: %v", err)
			}
			tc.check(t, parts)
		})
	}
}

// TestBuildRawPartsRoundTrip checks that raw parts of every content branch
// encode and decode faithfully.
func TestBuildRawPartsRoundTrip(t *testing.T) {
	want := []wirePart{
		{Content: "data", Data: map[string]any{"type": fileTypeOffer, "offer_id": testOfferID, "size": float64(3)}},
		{Content: "url", URL: "peers-file://x/y", Filename: "link.txt", MediaType: "text/plain"},
		{Content: "raw", Raw: []byte("bytes"), Filename: "file.txt", MediaType: "text/plain"},
		{Content: "text", Text: "hello"},
		{Content: "none", Filename: "empty"},
	}
	parts, err := buildRawParts(want)
	if err != nil {
		t.Fatalf("build raw parts: %v", err)
	}
	got := decodeWireParts(parts)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("raw parts round trip = %#v, want %#v", got, want)
	}
	if _, err := buildRawParts([]wirePart{{Content: "unknown"}}); err == nil {
		t.Error("buildRawParts accepted an unknown content branch")
	}
	if _, err := buildFileParts(nil, "fp"); err == nil {
		t.Error("buildFileParts accepted a missing spec")
	}
	if _, err := buildFileParts(&fileSendSpec{Kind: "other"}, "fp"); err == nil {
		t.Error("buildFileParts accepted an unknown kind")
	}
}

// TestDecodeFileEvent checks that a received file message is reported with its
// role, kind, offer id and each part's members.
func TestDecodeFileEvent(t *testing.T) {
	fp := testFingerprint()
	offerParts, err := buildFileParts(validOfferSpec(), fp)
	if err != nil {
		t.Fatalf("build offer: %v", err)
	}
	req := &deliverpb.DeliverRequest{
		MessageId:  testOfferID,
		SenderName: "alpha",
		SenderRef:  "abcdef",
		SenderId:   "abcdef" + strings.Repeat("0", 58),
		TargetName: "beta",
		Body:       &deliverpb.Message{MessageId: testOfferID, Role: deliverpb.Role_ROLE_USER, Parts: offerParts},
	}
	var peer pairing.Fingerprint
	peer[0] = 0xaa
	ev := decodeFileEvent(peer, req)
	if ev.Event != "file_message" || ev.Peer != peer.String() || ev.Sender != "alpha" || ev.Target != "beta" || ev.MessageID != testOfferID {
		t.Errorf("decoded event = %+v", ev)
	}
	if ev.Role != "user" || ev.Kind != fileTypeOffer || ev.OfferID != testOfferID {
		t.Errorf("decoded event role=%q kind=%q offerID=%q", ev.Role, ev.Kind, ev.OfferID)
	}
	if len(ev.Parts) != 2 || ev.Parts[0].Content != "data" || ev.Parts[1].Content != "url" {
		t.Fatalf("decoded parts = %+v", ev.Parts)
	}
	if ev.Parts[0].Data["type"] != fileTypeOffer || ev.Parts[0].Data["name"] != "link.txt" {
		t.Errorf("decoded data part = %v", ev.Parts[0].Data)
	}
	if ev.Parts[1].Filename != "link.txt" || ev.Parts[1].MediaType != "text/plain" ||
		ev.Parts[1].URL != "peers-file://"+fp+"/"+testOfferID {
		t.Errorf("decoded file part = %+v", ev.Parts[1])
	}

	// An inline content message reports its file part's raw bytes.
	raw := []byte("inline")
	contentParts, err := buildFileParts(&fileSendSpec{
		Kind: "content", OfferID: testOfferID, Token: bytes.Repeat([]byte{1}, 32), Raw: raw, Name: "f", MediaType: "text/plain",
	}, fp)
	if err != nil {
		t.Fatalf("build content: %v", err)
	}
	req.Body.Parts = contentParts
	ev = decodeFileEvent(peer, req)
	if ev.Kind != fileTypeContent || len(ev.Parts) != 2 || ev.Parts[1].Content != "raw" || !bytes.Equal(ev.Parts[1].Raw, raw) {
		t.Errorf("decoded content event = %+v", ev)
	}

	// A structural part with no content branch is reported as none.
	if got := decodeWireParts([]*deliverpb.Part{{Filename: "f"}}); len(got) != 1 || got[0].Content != "none" {
		t.Errorf("decoded empty part = %+v", got)
	}
	// A data part holding a non-struct value still reports its branch.
	val, _ := structpb.NewValue("scalar")
	if got := decodeWireParts([]*deliverpb.Part{{Content: &deliverpb.Part_Data{Data: val}}}); len(got) != 1 || got[0].Content != "data" || got[0].Data != nil {
		t.Errorf("decoded scalar data part = %+v", got)
	}
}

// TestFileCommandDecode checks that a file_send command decodes its file spec
// and raw parts.
func TestFileCommandDecode(t *testing.T) {
	cmd, err := decodeCommand([]byte(`{"cmd":"file_send","peer":"aa","target":"beta","sender":"alpha","sender_ref":"abcdef","message_id":"123e4567-e89b-42d3-a456-426614174000","file":{"kind":"decline","offer_id":"123e4567-e89b-42d3-a456-426614174000","reason":"declined","note":"no","data":{"extra":true}}}`))
	if err != nil {
		t.Fatalf("decode file_send: %v", err)
	}
	if cmd.Cmd != "file_send" || cmd.Peer != "aa" || cmd.Target != "beta" || cmd.Sender != "alpha" || cmd.SenderRef != "abcdef" {
		t.Fatalf("decoded command = %+v", cmd)
	}
	if cmd.File == nil || cmd.File.Kind != "decline" || cmd.File.Reason != "declined" || cmd.File.Data["extra"] != true {
		t.Fatalf("decoded file spec = %+v", cmd.File)
	}
	raw, err := decodeCommand([]byte(`{"cmd":"file_send","parts":[{"content":"data","data":{"type":"peers.file.result","offer_id":"x","outcome":"completed","bytes":0}}]}`))
	if err != nil {
		t.Fatalf("decode file_send with parts: %v", err)
	}
	if raw.Parts == nil || len(raw.Parts) != 1 || raw.Parts[0].Content != "data" {
		t.Fatalf("decoded parts = %+v", raw.Parts)
	}
	empty, err := decodeCommand([]byte(`{"cmd":"file_send","parts":[]}`))
	if err != nil {
		t.Fatalf("decode file_send with empty parts: %v", err)
	}
	if empty.Parts == nil || len(empty.Parts) != 0 {
		t.Fatalf("decoded empty parts = %#v, want a non-nil empty list", empty.Parts)
	}
}
