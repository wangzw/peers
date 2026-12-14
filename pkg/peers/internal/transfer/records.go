package transfer

import (
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// MaxDataRecord is the largest serialized record a Transfer stream carries: a
// 64 KiB block plus room for its framing.
const MaxDataRecord = BlockSize + 512

// errRecordTooLarge reports a record above MaxDataRecord.
var errRecordTooLarge = errors.New("transfer: a record is larger than 66048 bytes")

// marshalRecord serializes one record and refuses one above MaxDataRecord.
func marshalRecord(r *localpb.TransferRecord) ([]byte, error) {
	raw, err := proto.Marshal(r)
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxDataRecord {
		return nil, errRecordTooLarge
	}
	return raw, nil
}

// unmarshalRecord parses one record and refuses one above MaxDataRecord.
func unmarshalRecord(raw []byte) (*localpb.TransferRecord, error) {
	if len(raw) > MaxDataRecord {
		return nil, errRecordTooLarge
	}
	rec := &localpb.TransferRecord{}
	if err := proto.Unmarshal(raw, rec); err != nil {
		return nil, fmt.Errorf("transfer: a malformed record: %w", err)
	}
	return rec, nil
}

// marshalBody serializes one sealed body.
func marshalBody(b *localpb.SealedBody) ([]byte, error) {
	if b == nil || b.GetBody() == nil {
		return nil, errors.New("transfer: an empty sealed body")
	}
	return proto.Marshal(b)
}

// unmarshalBody parses one sealed body.
func unmarshalBody(raw []byte) (*localpb.SealedBody, error) {
	b := &localpb.SealedBody{}
	if err := proto.Unmarshal(raw, b); err != nil {
		return nil, fmt.Errorf("transfer: a malformed sealed body: %w", err)
	}
	if b.GetBody() == nil {
		return nil, errors.New("transfer: an empty sealed body")
	}
	return b, nil
}

// dataRecordReason applies the Data rules of the record table to a body the
// receiver has already authenticated and ordered. It returns the reason a
// breach ends the transfer with, or "".
func dataRecordReason(offset uint64, n int, size uint64) string {
	if n == 0 || n > BlockSize {
		return "protocol_error"
	}
	if n != BlockSize && offset+uint64(n) != size {
		return "protocol_error"
	}
	if offset > size || uint64(n) > size-offset {
		return "size_mismatch"
	}
	return ""
}

// readyOffsetReason checks a Ready.offset against the acknowledged offset and
// the highest sent offset, clamped to the size. It returns the reason a breach
// ends the transfer with, or "".
func readyOffsetReason(off, acked, sent uint64, size uint64) string {
	if off%BlockSize != 0 && off != size {
		return "protocol_error"
	}
	high := sent
	if size < high {
		high = size
	}
	if off < acked || off > high {
		return "protocol_error"
	}
	return ""
}

// ackOffsetReason checks that an Ack.offset moves forward and lies within what
// was sent. It returns the reason a breach ends the transfer with, or "".
func ackOffsetReason(off, acked, sent uint64) string {
	if off <= acked || off > sent {
		return "protocol_error"
	}
	return ""
}

// ackLimit returns the most Ack bodies one connection carries, its two
// quotients rounded down.
func ackLimit(bytesSent uint64, sinceStart time.Duration) int {
	return int(bytesSent/(4<<20)) + int(sinceStart/(10*time.Second)) + 2
}

// byteCapExceeded reports whether a transfer sent more than its data allowance.
func byteCapExceeded(sent, size uint64) bool {
	return sent > 2*size+64<<20
}

// clearAbortReason reports whether reason may travel in a clear Abort.
func clearAbortReason(reason string) bool {
	return reason == "token_rejected" || reason == "protocol_error"
}

// sealedAbortReason reports whether reason may end a transfer from a sealed
// Abort, the closed set of the design's failure semantics.
func sealedAbortReason(reason string) bool {
	switch reason {
	case "token_rejected", "size_mismatch", "checksum_mismatch", "source_changed",
		"write_failed", "no_space", "connection_lost", "expired", "cancelled", "protocol_error":
		return true
	}
	return false
}
