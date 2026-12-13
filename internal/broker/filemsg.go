package broker

import (
	"encoding/base64"
	"fmt"
	"math"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/wangzw/peers/internal/broker/deliverpb"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// The data part's "type" values, one per file-message kind.
const (
	fileTypeOffer   = "peers.file.offer"
	fileTypeAccept  = "peers.file.accept"
	fileTypeDecline = "peers.file.decline"
	fileTypeContent = "peers.file.content"
	fileTypeResult  = "peers.file.result"
)

// maxDataPartBytes is the encoded size a file message's data part may reach.
const maxDataPartBytes = 128 << 10

// InlineMaxBytes is the largest file that travels inline; a larger file uses a
// file-transfer connection.
const InlineMaxBytes = 750000

// fileScheme is the URL scheme of an offer's file part; only the sending Broker
// can resolve it.
const fileScheme = "peers-file://"

// fileEnvelope is a decoded file message: the typed message and the file part's
// members, which the typed message does not carry (an offer's URL) or carries
// only there (the offer's media type, and inline content's name and media type).
type fileEnvelope struct {
	Message   *localpb.FileMessage
	URL       string
	Filename  string
	MediaType string
}

// encodeFileBody builds the A2A Message body of a file message. fingerprint is
// the sending Broker's full 64-digit fingerprint, from which an offer's URL is
// built. The returned Message carries the message id zero: the caller sets it.
func encodeFileBody(m *localpb.FileMessage, fingerprint string) (*deliverpb.Message, error) {
	parts, err := encodeFileParts(m, fingerprint)
	if err != nil {
		return nil, err
	}
	return &deliverpb.Message{Role: deliverpb.Role_ROLE_USER, Parts: parts}, nil
}

// encodeFileParts builds the parts of a file message, refusing a message whose
// kind is unset.
func encodeFileParts(m *localpb.FileMessage, fingerprint string) ([]*deliverpb.Part, error) {
	data := map[string]any{
		"type":     fileKindType(m),
		"offer_id": m.GetOfferId(),
	}
	var filePart *deliverpb.Part
	switch kind := m.GetKind().(type) {
	case *localpb.FileMessage_Offer:
		o := kind.Offer
		if o == nil {
			return nil, fmt.Errorf("offer is nil")
		}
		data["path"] = o.GetPath()
		data["real_path"] = o.GetRealPath()
		data["name"] = o.GetName()
		data["path_type"] = o.GetPathType()
		data["size"] = o.GetSize()
		data["sha256"] = o.GetSha256()
		data["mode"] = o.GetMode()
		data["modified"] = o.GetModified()
		data["delivery"] = o.GetDelivery()
		data["expires_in_ms"] = o.GetExpiresInMs()
		if o.GetNote() != "" {
			data["note"] = o.GetNote()
		}
		if owner := o.GetOwner(); owner != nil {
			data["owner"] = map[string]any{"uid": owner.GetUid(), "name": owner.GetName()}
		}
		if len(o.GetPathBytes()) > 0 {
			data["path_bytes"] = base64.StdEncoding.EncodeToString(o.GetPathBytes())
		}
		if len(o.GetRealPathBytes()) > 0 {
			data["real_path_bytes"] = base64.StdEncoding.EncodeToString(o.GetRealPathBytes())
		}
		if len(o.GetNameBytes()) > 0 {
			data["name_bytes"] = base64.StdEncoding.EncodeToString(o.GetNameBytes())
		}
		if len(o.GetKey()) > 0 {
			data["key"] = base64.RawURLEncoding.EncodeToString(o.GetKey())
		}
		filePart = &deliverpb.Part{
			Filename:  o.GetName(),
			MediaType: o.GetMediaType(),
			Content:   &deliverpb.Part_Url{Url: offerURL(fingerprint, m.GetOfferId())},
		}
	case *localpb.FileMessage_Accept:
		a := kind.Accept
		if a == nil {
			return nil, fmt.Errorf("accept is nil")
		}
		data["token"] = base64.RawURLEncoding.EncodeToString(a.GetToken())
		if len(a.GetKey()) > 0 {
			data["key"] = base64.RawURLEncoding.EncodeToString(a.GetKey())
		}
	case *localpb.FileMessage_Decline:
		d := kind.Decline
		if d == nil {
			return nil, fmt.Errorf("decline is nil")
		}
		data["reason"] = d.GetReason()
		if d.GetNote() != "" {
			data["note"] = d.GetNote()
		}
	case *localpb.FileMessage_Content:
		c := kind.Content
		if c == nil {
			return nil, fmt.Errorf("content is nil")
		}
		data["token"] = base64.RawURLEncoding.EncodeToString(c.GetToken())
		filePart = &deliverpb.Part{
			Filename:  c.GetName(),
			MediaType: c.GetMediaType(),
			Content:   &deliverpb.Part_Raw{Raw: c.GetRaw()},
		}
	case *localpb.FileMessage_Result:
		r := kind.Result
		if r == nil {
			return nil, fmt.Errorf("result is nil")
		}
		data["outcome"] = r.GetOutcome()
		if r.GetReason() != "" {
			data["reason"] = r.GetReason()
		}
		data["bytes"] = r.GetBytes()
		if r.GetSecurityWarning() {
			data["security_warning"] = true
		}
	default:
		return nil, fmt.Errorf("file message has no kind")
	}
	st, err := structpb.NewStruct(data)
	if err != nil {
		return nil, fmt.Errorf("cannot encode the data part: %w", err)
	}
	parts := []*deliverpb.Part{{Content: &deliverpb.Part_Data{Data: structpb.NewStructValue(st)}}}
	if filePart != nil {
		parts = append(parts, filePart)
	}
	return parts, nil
}

// fileKindType returns the data part's "type" for m's kind.
func fileKindType(m *localpb.FileMessage) string {
	switch m.GetKind().(type) {
	case *localpb.FileMessage_Offer:
		return fileTypeOffer
	case *localpb.FileMessage_Accept:
		return fileTypeAccept
	case *localpb.FileMessage_Decline:
		return fileTypeDecline
	case *localpb.FileMessage_Content:
		return fileTypeContent
	case *localpb.FileMessage_Result:
		return fileTypeResult
	default:
		return ""
	}
}

// offerURL builds an offer's file-part URL.
func offerURL(fingerprint, offerID string) string {
	return fileScheme + fingerprint + "/" + offerID
}

// decodeFileBody decodes the A2A Message body of a file message, validating
// every member strictly. A failure returns the failed member's fixed name: the
// decoded envelope is nil and the error is nil.
func decodeFileBody(body *deliverpb.Message) (*fileEnvelope, string, error) {
	if body.GetRole() != deliverpb.Role_ROLE_USER {
		return nil, "role", nil
	}
	parts := body.GetParts()
	if len(parts) == 0 || len(parts) > 2 {
		return nil, "parts", nil
	}
	for _, p := range parts {
		if len(p.ProtoReflect().GetUnknown()) > 0 {
			return nil, "part", nil
		}
	}
	// The data part carries only its content branch, never a file part's members.
	if parts[0].GetFilename() != "" {
		return nil, "filename", nil
	}
	if parts[0].GetMediaType() != "" {
		return nil, "media_type", nil
	}
	if parts[0].GetText() != "" {
		return nil, "text", nil
	}
	data := parts[0].GetData()
	if data == nil {
		return nil, "data", nil
	}
	if proto.Size(parts[0]) > maxDataPartBytes {
		return nil, "data", nil
	}
	obj := data.GetStructValue()
	if obj == nil {
		return nil, "data", nil
	}
	fields := obj.GetFields()
	kind, failed := stringMember(fields, "type", true)
	if failed != "" {
		return nil, failed, nil
	}
	offerID, failed := stringMember(fields, "offer_id", true)
	if failed != "" {
		return nil, failed, nil
	}
	m := &localpb.FileMessage{OfferId: offerID}
	env := &fileEnvelope{Message: m}

	switch kind {
	case fileTypeOffer:
		o, failed := decodeOfferMembers(fields)
		if failed != "" {
			return nil, failed, nil
		}
		filePart, failed := filePartAt(parts, 1)
		if failed != "" {
			return nil, failed, nil
		}
		if filePart.GetRaw() != nil {
			return nil, "raw", nil
		}
		if filePart.GetUrl() == "" {
			return nil, "url", nil
		}
		if filePart.GetFilename() == "" {
			return nil, "filename", nil
		}
		if filePart.GetMediaType() == "" {
			return nil, "media_type", nil
		}
		// An offer's media type travels in the file part.
		o.MediaType = filePart.GetMediaType()
		m.Kind = &localpb.FileMessage_Offer{Offer: o}
		env.URL = filePart.GetUrl()
		env.Filename = filePart.GetFilename()
		env.MediaType = filePart.GetMediaType()
	case fileTypeAccept:
		if len(parts) != 1 {
			return nil, "parts", nil
		}
		a := &localpb.FileAccept{}
		if a.Token, failed = bytesMember(fields, "token", base64.RawURLEncoding, true); failed != "" {
			return nil, failed, nil
		}
		if a.Key, failed = bytesMember(fields, "key", base64.RawURLEncoding, false); failed != "" {
			return nil, failed, nil
		}
		m.Kind = &localpb.FileMessage_Accept{Accept: a}
	case fileTypeDecline:
		if len(parts) != 1 {
			return nil, "parts", nil
		}
		d := &localpb.FileDecline{}
		if d.Reason, failed = stringMember(fields, "reason", true); failed != "" {
			return nil, failed, nil
		}
		if d.Note, failed = stringMember(fields, "note", false); failed != "" {
			return nil, failed, nil
		}
		m.Kind = &localpb.FileMessage_Decline{Decline: d}
	case fileTypeContent:
		c := &localpb.FileContent{}
		if c.Token, failed = bytesMember(fields, "token", base64.RawURLEncoding, true); failed != "" {
			return nil, failed, nil
		}
		filePart, failed := filePartAt(parts, 1)
		if failed != "" {
			return nil, failed, nil
		}
		if filePart.GetUrl() != "" {
			return nil, "url", nil
		}
		if filePart.GetRaw() == nil {
			return nil, "raw", nil
		}
		c.Name = filePart.GetFilename()
		c.MediaType = filePart.GetMediaType()
		c.Raw = filePart.GetRaw()
		m.Kind = &localpb.FileMessage_Content{Content: c}
		env.Filename = filePart.GetFilename()
		env.MediaType = filePart.GetMediaType()
	case fileTypeResult:
		if len(parts) != 1 {
			return nil, "parts", nil
		}
		r := &localpb.FileResult{}
		if r.Outcome, failed = stringMember(fields, "outcome", true); failed != "" {
			return nil, failed, nil
		}
		if r.Reason, failed = stringMember(fields, "reason", false); failed != "" {
			return nil, failed, nil
		}
		bytes, failed := uintMember(fields, "bytes", math.MaxInt64, true)
		if failed != "" {
			return nil, failed, nil
		}
		r.Bytes = bytes
		if r.SecurityWarning, failed = boolMember(fields, "security_warning", false); failed != "" {
			return nil, failed, nil
		}
		m.Kind = &localpb.FileMessage_Result{Result: r}
	default:
		return nil, "type", nil
	}
	return env, "", nil
}

// decodeOfferMembers decodes an offer's data-part members; the file part's
// media type is read separately.
func decodeOfferMembers(fields map[string]*structpb.Value) (*localpb.FileOffer, string) {
	o := &localpb.FileOffer{}
	var failed string
	if o.Path, failed = stringMember(fields, "path", true); failed != "" {
		return nil, failed
	}
	if o.RealPath, failed = stringMember(fields, "real_path", true); failed != "" {
		return nil, failed
	}
	if o.Name, failed = stringMember(fields, "name", true); failed != "" {
		return nil, failed
	}
	if o.PathType, failed = stringMember(fields, "path_type", true); failed != "" {
		return nil, failed
	}
	if o.Size, failed = uintMember(fields, "size", maxFileSize, true); failed != "" {
		return nil, failed
	}
	if o.Sha256, failed = stringMember(fields, "sha256", true); failed != "" {
		return nil, failed
	}
	mode, failed := uintMember(fields, "mode", 0o7777, true)
	if failed != "" {
		return nil, failed
	}
	o.Mode = uint32(mode)
	if o.Modified, failed = stringMember(fields, "modified", true); failed != "" {
		return nil, failed
	}
	if o.Delivery, failed = stringMember(fields, "delivery", true); failed != "" {
		return nil, failed
	}
	if o.ExpiresInMs, failed = uintMember(fields, "expires_in_ms", math.MaxInt64, true); failed != "" {
		return nil, failed
	}
	if o.Note, failed = stringMember(fields, "note", false); failed != "" {
		return nil, failed
	}
	owner, failed := ownerMember(fields, "owner")
	if failed != "" {
		return nil, failed
	}
	o.Owner = owner
	if o.PathBytes, failed = bytesMember(fields, "path_bytes", base64.StdEncoding, false); failed != "" {
		return nil, failed
	}
	if o.RealPathBytes, failed = bytesMember(fields, "real_path_bytes", base64.StdEncoding, false); failed != "" {
		return nil, failed
	}
	if o.NameBytes, failed = bytesMember(fields, "name_bytes", base64.StdEncoding, false); failed != "" {
		return nil, failed
	}
	// A present <member>_bytes must be the exact bytes the member's replacement
	// replacement form was made from.
	for _, member := range []struct {
		name  string
		value string
		raw   []byte
	}{
		{"path_bytes", o.Path, o.PathBytes},
		{"real_path_bytes", o.RealPath, o.RealPathBytes},
		{"name_bytes", o.Name, o.NameBytes},
	} {
		if _, present := fields[member.name]; present && !bytesReplacementForm(member.value, member.raw) {
			return nil, member.name
		}
	}
	if o.Key, failed = bytesMember(fields, "key", base64.RawURLEncoding, false); failed != "" {
		return nil, failed
	}
	return o, ""
}

// ownerMember decodes the required owner object.
func ownerMember(fields map[string]*structpb.Value, name string) (*localpb.FileOwner, string) {
	v, ok := fields[name]
	if !ok {
		return nil, name
	}
	obj := v.GetStructValue()
	if obj == nil {
		return nil, name
	}
	uid, failed := uintMember(obj.GetFields(), "uid", math.MaxUint32, true)
	if failed != "" {
		return nil, "owner.uid"
	}
	owner := &localpb.FileOwner{Uid: uint32(uid)}
	if owner.Name, failed = stringMember(obj.GetFields(), "name", false); failed != "" {
		return nil, "owner.name"
	}
	return owner, ""
}

// filePartAt returns parts[i] when it exists, carries only the shared content
// branch, and has no unknown field; otherwise it returns the failed member's
// name.
func filePartAt(parts []*deliverpb.Part, i int) (*deliverpb.Part, string) {
	if i >= len(parts) {
		return nil, "parts"
	}
	p := parts[i]
	if len(p.ProtoReflect().GetUnknown()) > 0 {
		return nil, "part"
	}
	if p.GetText() != "" {
		return nil, "text"
	}
	if p.GetData() != nil {
		return nil, "data"
	}
	return p, ""
}

func stringMember(fields map[string]*structpb.Value, name string, required bool) (string, string) {
	v, ok := fields[name]
	if !ok {
		if required {
			return "", name
		}
		return "", ""
	}
	s, ok := v.GetKind().(*structpb.Value_StringValue)
	if !ok {
		return "", name
	}
	return s.StringValue, ""
}

// uintMember decodes a non-negative integer member no greater than max.
func uintMember(fields map[string]*structpb.Value, name string, max uint64, required bool) (uint64, string) {
	v, ok := fields[name]
	if !ok {
		if required {
			return 0, name
		}
		return 0, ""
	}
	n, ok := v.GetKind().(*structpb.Value_NumberValue)
	if !ok {
		return 0, name
	}
	if n.NumberValue < 0 || n.NumberValue != math.Trunc(n.NumberValue) || n.NumberValue > float64(max) {
		return 0, name
	}
	return uint64(n.NumberValue), ""
}

func boolMember(fields map[string]*structpb.Value, name string, required bool) (bool, string) {
	v, ok := fields[name]
	if !ok {
		if required {
			return false, name
		}
		return false, ""
	}
	b, ok := v.GetKind().(*structpb.Value_BoolValue)
	if !ok {
		return false, name
	}
	return b.BoolValue, ""
}

// bytesMember decodes a canonical base64 byte member. An absent optional member
// is zero; a present one must be a non-empty string in the encoding's canonical
// form, so trailing garbage, newlines and non-zero padding bits are refused.
func bytesMember(fields map[string]*structpb.Value, name string, enc *base64.Encoding, required bool) ([]byte, string) {
	v, ok := fields[name]
	if !ok {
		if required {
			return nil, name
		}
		return nil, ""
	}
	s, ok := v.GetKind().(*structpb.Value_StringValue)
	if !ok || s.StringValue == "" {
		return nil, name
	}
	strict := enc.Strict()
	b, err := strict.DecodeString(s.StringValue)
	if err != nil || strict.EncodeToString(b) != s.StringValue {
		return nil, name
	}
	return b, ""
}

// fileOfferID returns the offer id a file message's data part names, or "".
func fileOfferID(body *deliverpb.Message) string {
	parts := body.GetParts()
	if len(parts) == 0 {
		return ""
	}
	obj := parts[0].GetData().GetStructValue()
	if obj == nil {
		return ""
	}
	id, _ := stringMember(obj.GetFields(), "offer_id", false)
	return id
}

// bytesReplacementForm reports whether member is the replacement form of raw:
// raw is not valid UTF-8 and member equals it with each invalid byte written as
// U+FFFD.
func bytesReplacementForm(member string, raw []byte) bool {
	return len(raw) > 0 && !utf8.Valid(raw) && member == replaceInvalidUTF8(raw)
}
