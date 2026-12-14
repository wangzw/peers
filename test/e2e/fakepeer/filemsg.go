//go:build e2e

package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/wangzw/peers/internal/broker/deliverpb"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// The data part's type values, one per file-message kind.
const (
	fileTypeOffer   = "peers.file.offer"
	fileTypeAccept  = "peers.file.accept"
	fileTypeDecline = "peers.file.decline"
	fileTypeContent = "peers.file.content"
	fileTypeResult  = "peers.file.result"

	fileScheme = "peers-file://"
)

// fileOwnerSpec is the owner object of an offer.
type fileOwnerSpec struct {
	UID  uint32 `json:"uid"`
	Name string `json:"name"`
}

// filePartSpec overrides members of the generated file part. A nil pointer
// keeps the generated value; a non-nil one replaces it, empty included.
type filePartSpec struct {
	Filename  *string `json:"filename,omitempty"`
	MediaType *string `json:"media_type,omitempty"`
	URL       *string `json:"url,omitempty"`
	// Raw is base64 standard encoding of the inline content bytes.
	Raw  *string `json:"raw,omitempty"`
	Omit bool    `json:"omit,omitempty"`
}

// fileSendSpec describes one file message in the A2A shape of I-22. The builder
// adds every member of the chosen kind with the given values, then applies
// Data: a non-nil value replaces the member, a nil value removes it.
type fileSendSpec struct {
	Kind    string `json:"kind"`
	OfferID string `json:"offer_id"`

	// Offer members.
	Path          string         `json:"path,omitempty"`
	PathBytes     []byte         `json:"path_bytes,omitempty"`
	RealPath      string         `json:"real_path,omitempty"`
	RealPathBytes []byte         `json:"real_path_bytes,omitempty"`
	Name          string         `json:"name,omitempty"`
	NameBytes     []byte         `json:"name_bytes,omitempty"`
	PathType      string         `json:"path_type,omitempty"`
	Size          uint64         `json:"size,omitempty"`
	Sha256        string         `json:"sha256,omitempty"`
	Mode          uint32         `json:"mode,omitempty"`
	Owner         *fileOwnerSpec `json:"owner,omitempty"`
	Modified      string         `json:"modified,omitempty"`
	Delivery      string         `json:"delivery,omitempty"`
	Key           []byte         `json:"key,omitempty"`
	ExpiresInMs   uint64         `json:"expires_in_ms,omitempty"`
	Note          string         `json:"note,omitempty"`
	MediaType     string         `json:"media_type,omitempty"`

	// Accept member (Token is shared with Content).
	Token []byte `json:"token,omitempty"`
	// Decline member (Note is shared with an offer).
	Reason string `json:"reason,omitempty"`
	// Content member.
	Raw []byte `json:"raw,omitempty"`
	// Result members.
	Outcome         string `json:"outcome,omitempty"`
	Bytes           uint64 `json:"bytes,omitempty"`
	SecurityWarning bool   `json:"security_warning,omitempty"`

	// Data replaces or removes data-part members after the kind's defaults.
	Data map[string]any `json:"data,omitempty"`
	// FilePart overrides members of the generated file part.
	FilePart *filePartSpec `json:"file_part,omitempty"`
	// OmitFilePart leaves out the file part entirely, even for offer and content.
	OmitFilePart bool `json:"omit_file_part,omitempty"`
}

// wirePart is one A2A Part in a file_send command or a file_message event.
type wirePart struct {
	Content   string         `json:"content"`
	Text      string         `json:"text,omitempty"`
	Raw       []byte         `json:"raw,omitempty"`
	URL       string         `json:"url,omitempty"`
	Data      map[string]any `json:"data,omitempty"`
	Filename  string         `json:"filename,omitempty"`
	MediaType string         `json:"media_type,omitempty"`
}

// fileMessageEvent reports one file message a Broker delivered to this fake
// peer, decoded as an A2A 1.0.0 Message.
type fileMessageEvent struct {
	Event     string     `json:"event"`
	Peer      string     `json:"peer"`
	Sender    string     `json:"sender"`
	SenderRef string     `json:"sender_ref"`
	SenderID  string     `json:"sender_id,omitempty"`
	Target    string     `json:"target"`
	MessageID string     `json:"message_id"`
	Role      string     `json:"role"`
	Kind      string     `json:"kind,omitempty"`
	OfferID   string     `json:"offer_id,omitempty"`
	Parts     []wirePart `json:"parts"`
}

// fileSentEvent reports the result of one file_send command.
type fileSentEvent struct {
	Event     string `json:"event"`
	Peer      string `json:"peer"`
	MessageID string `json:"message_id"`
	Target    string `json:"target"`
	Delivered bool   `json:"delivered"`
	Code      string `json:"code,omitempty"`
	Message   string `json:"message,omitempty"`
}

// buildFileParts encodes spec as the A2A Message parts of I-22. fingerprint is
// the sending Broker's full 64-digit fingerprint, from which an offer's URL is
// built.
func buildFileParts(spec *fileSendSpec, fingerprint string) ([]*deliverpb.Part, error) {
	if spec == nil {
		return nil, fmt.Errorf("file is missing")
	}
	data := map[string]any{"offer_id": spec.OfferID}
	var filePart *deliverpb.Part
	switch spec.Kind {
	case "offer":
		data["type"] = fileTypeOffer
		data["path"] = spec.Path
		data["real_path"] = spec.RealPath
		data["name"] = spec.Name
		data["path_type"] = spec.PathType
		data["size"] = float64(spec.Size)
		data["sha256"] = spec.Sha256
		data["mode"] = float64(spec.Mode)
		data["modified"] = spec.Modified
		data["delivery"] = spec.Delivery
		data["expires_in_ms"] = float64(spec.ExpiresInMs)
		if spec.Note != "" {
			data["note"] = spec.Note
		}
		owner := spec.Owner
		if owner == nil {
			owner = &fileOwnerSpec{}
		}
		data["owner"] = map[string]any{"uid": float64(owner.UID), "name": owner.Name}
		if len(spec.PathBytes) > 0 {
			data["path_bytes"] = base64.StdEncoding.EncodeToString(spec.PathBytes)
		}
		if len(spec.RealPathBytes) > 0 {
			data["real_path_bytes"] = base64.StdEncoding.EncodeToString(spec.RealPathBytes)
		}
		if len(spec.NameBytes) > 0 {
			data["name_bytes"] = base64.StdEncoding.EncodeToString(spec.NameBytes)
		}
		if len(spec.Key) > 0 {
			data["key"] = base64.RawURLEncoding.EncodeToString(spec.Key)
		}
		filePart = &deliverpb.Part{
			Filename:  spec.Name,
			MediaType: spec.MediaType,
			Content:   &deliverpb.Part_Url{Url: fileScheme + fingerprint + "/" + spec.OfferID},
		}
	case "accept":
		data["type"] = fileTypeAccept
		data["token"] = base64.RawURLEncoding.EncodeToString(spec.Token)
		if len(spec.Key) > 0 {
			data["key"] = base64.RawURLEncoding.EncodeToString(spec.Key)
		}
	case "decline":
		data["type"] = fileTypeDecline
		data["reason"] = spec.Reason
		if spec.Note != "" {
			data["note"] = spec.Note
		}
	case "content":
		data["type"] = fileTypeContent
		data["token"] = base64.RawURLEncoding.EncodeToString(spec.Token)
		filePart = &deliverpb.Part{
			Filename:  spec.Name,
			MediaType: spec.MediaType,
			Content:   &deliverpb.Part_Raw{Raw: spec.Raw},
		}
	case "result":
		data["type"] = fileTypeResult
		data["outcome"] = spec.Outcome
		if spec.Reason != "" {
			data["reason"] = spec.Reason
		}
		data["bytes"] = float64(spec.Bytes)
		if spec.SecurityWarning {
			data["security_warning"] = true
		}
	default:
		return nil, fmt.Errorf("unknown file kind %q", spec.Kind)
	}
	for k, v := range spec.Data {
		if v == nil {
			delete(data, k)
		} else {
			data[k] = v
		}
	}
	if spec.OmitFilePart {
		filePart = nil
	} else if spec.FilePart != nil {
		fp := spec.FilePart
		if fp.Omit {
			filePart = nil
		} else {
			if filePart == nil {
				filePart = &deliverpb.Part{}
			}
			if fp.Filename != nil {
				filePart.Filename = *fp.Filename
			}
			if fp.MediaType != nil {
				filePart.MediaType = *fp.MediaType
			}
			if fp.URL != nil {
				filePart.Content = &deliverpb.Part_Url{Url: *fp.URL}
			}
			if fp.Raw != nil {
				raw, err := base64.StdEncoding.DecodeString(*fp.Raw)
				if err != nil {
					return nil, fmt.Errorf("decode file part raw: %w", err)
				}
				filePart.Content = &deliverpb.Part_Raw{Raw: raw}
			}
		}
	}
	st, err := structpb.NewStruct(data)
	if err != nil {
		return nil, fmt.Errorf("encode data part: %w", err)
	}
	parts := []*deliverpb.Part{{Content: &deliverpb.Part_Data{Data: structpb.NewStructValue(st)}}}
	if filePart != nil {
		parts = append(parts, filePart)
	}
	return parts, nil
}

// buildRawParts converts wire parts directly to A2A parts.
func buildRawParts(wire []wirePart) ([]*deliverpb.Part, error) {
	parts := make([]*deliverpb.Part, 0, len(wire))
	for i, w := range wire {
		p := &deliverpb.Part{Filename: w.Filename, MediaType: w.MediaType}
		switch w.Content {
		case "text":
			p.Content = &deliverpb.Part_Text{Text: w.Text}
		case "raw":
			p.Content = &deliverpb.Part_Raw{Raw: w.Raw}
		case "url":
			p.Content = &deliverpb.Part_Url{Url: w.URL}
		case "data":
			data := w.Data
			if data == nil {
				data = map[string]any{}
			}
			st, err := structpb.NewStruct(data)
			if err != nil {
				return nil, fmt.Errorf("part %d: encode data: %w", i, err)
			}
			p.Content = &deliverpb.Part_Data{Data: structpb.NewStructValue(st)}
		case "", "none":
			// no content branch
		default:
			return nil, fmt.Errorf("part %d: unknown content %q", i, w.Content)
		}
		parts = append(parts, p)
	}
	return parts, nil
}

// decodeWireParts reports each A2A part faithfully.
func decodeWireParts(parts []*deliverpb.Part) []wirePart {
	out := make([]wirePart, 0, len(parts))
	for _, p := range parts {
		w := wirePart{Filename: p.GetFilename(), MediaType: p.GetMediaType()}
		switch c := p.GetContent().(type) {
		case *deliverpb.Part_Text:
			w.Content = "text"
			w.Text = c.Text
		case *deliverpb.Part_Raw:
			w.Content = "raw"
			w.Raw = append([]byte(nil), c.Raw...)
		case *deliverpb.Part_Url:
			w.Content = "url"
			w.URL = c.Url
		case *deliverpb.Part_Data:
			w.Content = "data"
			if sv := c.Data.GetStructValue(); sv != nil {
				w.Data = sv.AsMap()
			}
		default:
			w.Content = "none"
		}
		out = append(out, w)
	}
	return out
}

// isFileBody reports whether an A2A Message body carries a file message: its
// first part is a data part.
func isFileBody(body *deliverpb.Message) bool {
	parts := body.GetParts()
	return len(parts) > 0 && parts[0].GetData() != nil
}

// fileDataFields returns the data part's type and offer_id when they are
// strings.
func fileDataFields(parts []*deliverpb.Part) (kind, offerID string) {
	for _, p := range parts {
		sv := p.GetData().GetStructValue()
		if sv == nil {
			continue
		}
		fields := sv.GetFields()
		if v, ok := fields["type"]; ok {
			kind = v.GetStringValue()
		}
		if v, ok := fields["offer_id"]; ok {
			offerID = v.GetStringValue()
		}
		break
	}
	return kind, offerID
}

// decodeFileEvent reports a received file message and its parts.
func decodeFileEvent(peer pairing.Fingerprint, req *deliverpb.DeliverRequest) fileMessageEvent {
	body := req.GetBody()
	parts := body.GetParts()
	kind, offerID := fileDataFields(parts)
	return fileMessageEvent{
		Event:     "file_message",
		Peer:      peer.String(),
		Sender:    req.GetSenderName(),
		SenderRef: req.GetSenderRef(),
		SenderID:  req.GetSenderId(),
		Target:    req.GetTargetName(),
		MessageID: req.GetMessageId(),
		Role:      roleName(body.GetRole()),
		Kind:      kind,
		OfferID:   offerID,
		Parts:     decodeWireParts(parts),
	}
}

func roleName(r deliverpb.Role) string {
	switch r {
	case deliverpb.Role_ROLE_USER:
		return "user"
	case deliverpb.Role_ROLE_AGENT:
		return "agent"
	default:
		return "unspecified"
	}
}

func roleFromName(s string) (deliverpb.Role, error) {
	switch s {
	case "", "user", "ROLE_USER":
		return deliverpb.Role_ROLE_USER, nil
	case "agent", "ROLE_AGENT":
		return deliverpb.Role_ROLE_AGENT, nil
	case "unspecified", "ROLE_UNSPECIFIED":
		return deliverpb.Role_ROLE_UNSPECIFIED, nil
	default:
		return deliverpb.Role_ROLE_UNSPECIFIED, fmt.Errorf("unknown role %q", s)
	}
}

// chooseFilePeer picks the peer a file_send command addresses: the named one,
// or the single established peer when none is named.
func chooseFilePeer(name string, established *peerSet) (pairing.Fingerprint, error) {
	if name != "" {
		return parseFingerprint(name)
	}
	peers := established.snapshot()
	if len(peers) != 1 {
		return pairing.Fingerprint{}, fmt.Errorf("peer is required when %d peers are linked", len(peers))
	}
	return peers[0], nil
}

// handleFileSend sends one file message to a target local agent of the paired
// Broker and reports the delivery result.
func handleFileSend(cmd command, selfFingerprint string, l *link.Link, established *peerSet, e *emitter) {
	peer, err := chooseFilePeer(cmd.Peer, established)
	if err != nil {
		e.emit(errorEvent{Event: "error", Message: "file_send: " + err.Error()})
		return
	}
	var parts []*deliverpb.Part
	if cmd.Parts != nil {
		parts, err = buildRawParts(cmd.Parts)
	} else {
		parts, err = buildFileParts(cmd.File, selfFingerprint)
	}
	if err != nil {
		e.emit(errorEvent{Event: "error", Message: "file_send: " + err.Error()})
		return
	}
	role, err := roleFromName(cmd.Role)
	if err != nil {
		e.emit(errorEvent{Event: "error", Message: "file_send: " + err.Error()})
		return
	}
	messageID := cmd.MessageID
	if messageID == "" {
		messageID = newUUID()
	}
	senderID := cmd.SenderID
	if senderID == "" && fileHasOffer(parts) {
		senderID = defaultSenderID(cmd.SenderRef)
	}
	req := &deliverpb.DeliverRequest{
		MessageId:       messageID,
		SenderName:      cmd.Sender,
		SenderRef:       cmd.SenderRef,
		TargetName:      cmd.Target,
		TargetRef:       cmd.TargetRef,
		RemainingBudget: durationpb.New(commandTimeout),
		SenderId:        senderID,
		Body: &deliverpb.Message{
			MessageId: messageID,
			Role:      role,
			Parts:     parts,
		},
	}
	payload, err := proto.Marshal(req)
	if err != nil {
		e.emit(errorEvent{Event: "error", Message: "file_send: " + err.Error()})
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	reply, sent, err := l.Request(ctx, peer, link.Frame{Kind: link.FrameKind(deliverpb.KindDeliver), Payload: payload})
	if err != nil {
		e.emit(errorEvent{Event: "error", Message: fmt.Sprintf("file_send: request sent=%v: %v", sent, err)})
		return
	}
	if reply.Kind != link.FrameKind(deliverpb.KindDeliverResult) {
		e.emit(errorEvent{Event: "error", Message: fmt.Sprintf("file_send: unexpected reply kind %d", reply.Kind)})
		return
	}
	res := new(deliverpb.DeliverResult)
	if err := proto.Unmarshal(reply.Payload, res); err != nil {
		e.emit(errorEvent{Event: "error", Message: "file_send: decode result: " + err.Error()})
		return
	}
	ev := fileSentEvent{
		Event:     "file_sent",
		Peer:      peer.String(),
		MessageID: messageID,
		Target:    cmd.Target,
	}
	switch r := res.GetResult().(type) {
	case *deliverpb.DeliverResult_Delivered:
		ev.Delivered = true
	case *deliverpb.DeliverResult_Error:
		if r.Error != nil {
			ev.Code = errorCodeName(r.Error.GetCode())
			ev.Message = r.Error.GetMessage()
		}
	default:
		e.emit(errorEvent{Event: "error", Message: "file_send: the delivery result carries no outcome"})
		return
	}
	e.emit(ev)
}

// fileHasOffer reports whether parts carry an offer's data part.
func fileHasOffer(parts []*deliverpb.Part) bool {
	kind, _ := fileDataFields(parts)
	return kind == fileTypeOffer
}

// defaultSenderID returns a full 64-digit identifier beginning with ref, the
// shape an offer's sender_id carries.
func defaultSenderID(ref string) string {
	if len(ref) >= 64 {
		return ref[:64]
	}
	return ref + strings.Repeat("0", 64-len(ref))
}

// errorCodeName writes an error code as its wire word, such as invalid_argument.
func errorCodeName(c localpb.ErrorCode) string {
	return strings.ToLower(strings.TrimPrefix(c.String(), "ERROR_CODE_"))
}

// newUUID returns a random version 4 UUID in canonical lowercase form.
func newUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("fakepeer: crypto/rand failed: " + err.Error())
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
