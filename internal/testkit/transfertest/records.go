package transfertest

import (
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// maxRecordBytes is the largest serialized record a Transfer stream carries:
// 64 KiB of file data plus room for its framing.
const maxRecordBytes = 65_536 + 512

// errRecordTooLarge reports a record above maxRecordBytes.
var errRecordTooLarge = errors.New("transfertest: a record is larger than 66048 bytes")

// errEmptyBody reports a sealed body with no body set.
var errEmptyBody = errors.New("transfertest: an empty sealed body")

// marshalRecord serializes one record and refuses one above maxRecordBytes.
func marshalRecord(r *localpb.TransferRecord) ([]byte, error) {
	raw, err := proto.Marshal(r)
	if err != nil {
		return nil, err
	}
	if len(raw) > maxRecordBytes {
		return nil, errRecordTooLarge
	}
	return raw, nil
}

// mustRecord serializes one record the protocol cannot reject, panicking on a
// failure that would be a programming error.
func mustRecord(r *localpb.TransferRecord) []byte {
	raw, err := marshalRecord(r)
	if err != nil {
		panic("transfertest: " + err.Error())
	}
	return raw
}

// decodeRecord parses one record and refuses one above maxRecordBytes.
func decodeRecord(record []byte) (*localpb.TransferRecord, error) {
	if len(record) > maxRecordBytes {
		return nil, errRecordTooLarge
	}
	rec := &localpb.TransferRecord{}
	if err := proto.Unmarshal(record, rec); err != nil {
		return nil, fmt.Errorf("transfertest: a malformed record: %w", err)
	}
	return rec, nil
}

// marshalBody serializes one sealed body, refusing an empty one.
func marshalBody(b *localpb.SealedBody) ([]byte, error) {
	if b == nil || b.GetBody() == nil {
		return nil, errEmptyBody
	}
	return proto.Marshal(b)
}

// unmarshalBody parses one sealed body, refusing one with no body set.
func unmarshalBody(raw []byte) (*localpb.SealedBody, error) {
	b := &localpb.SealedBody{}
	if err := proto.Unmarshal(raw, b); err != nil {
		return nil, fmt.Errorf("transfertest: a malformed sealed body: %w", err)
	}
	if b.GetBody() == nil {
		return nil, errEmptyBody
	}
	return b, nil
}

// Start returns the serialized clear-text Start record of one connection.
func Start(offerID string, token, nonce []byte) []byte {
	return mustRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Start{Start: &localpb.TransferStart{
		OfferId: offerID,
		Token:   token,
		Nonce:   nonce,
	}}})
}

// Ready seals the receiver's first body, Resume{resume}, under s and returns
// the serialized Ready record carrying nonce and the sealed resume.
func Ready(s *Session, nonce []byte, resume uint64) []byte {
	ciphertext, err := s.sealBody(&localpb.SealedBody{Body: &localpb.SealedBody_Resume{Resume: &localpb.TransferResume{Offset: resume}}})
	if err != nil {
		panic("transfertest: sealing the Ready resume: " + err.Error())
	}
	return mustRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Ready{Ready: &localpb.TransferReady{
		Nonce:  nonce,
		Resume: ciphertext,
	}}})
}

// Abort returns the serialized clear-text Abort record.
func Abort(reason, detail string) []byte {
	return mustRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Abort{Abort: &localpb.TransferAbort{
		Reason: reason,
		Detail: detail,
	}}})
}

// Decode parses one serialized record, clear-text or sealed.
func Decode(record []byte) (*localpb.TransferRecord, error) {
	return decodeRecord(record)
}
