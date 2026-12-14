package transfer

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

func TestRecordRoundTrip(t *testing.T) {
	records := []*localpb.TransferRecord{
		{Record: &localpb.TransferRecord_Start{Start: &localpb.TransferStart{
			OfferId: "11111111-1111-4111-8111-111111111111",
			Token:   make([]byte, 32),
			Nonce:   make([]byte, 16),
		}}},
		{Record: &localpb.TransferRecord_Ready{Ready: &localpb.TransferReady{
			Nonce:  make([]byte, 16),
			Resume: []byte("sealed"),
		}}},
		{Record: &localpb.TransferRecord_Sealed{Sealed: []byte("ciphertext")}},
		{Record: &localpb.TransferRecord_Abort{Abort: &localpb.TransferAbort{Reason: "protocol_error", Detail: "bad"}}},
	}
	for _, want := range records {
		raw, err := marshalRecord(want)
		if err != nil {
			t.Fatalf("marshalRecord(%v): %v", want, err)
		}
		got, err := unmarshalRecord(raw)
		if err != nil {
			t.Fatalf("unmarshalRecord: %v", err)
		}
		if !proto.Equal(got, want) {
			t.Errorf("round trip = %v, want %v", got, want)
		}
	}
}

func TestRecordSizeBound(t *testing.T) {
	// A sealed record whose serialization is exactly MaxDataRecord: the sealed
	// field carries a 1-byte tag and a 3-byte length for this payload size.
	atBound := &localpb.TransferRecord{Record: &localpb.TransferRecord_Sealed{Sealed: make([]byte, MaxDataRecord-4)}}
	raw, err := marshalRecord(atBound)
	if err != nil {
		t.Fatalf("a record of exactly MaxDataRecord bytes was refused: %v", err)
	}
	if len(raw) != MaxDataRecord {
		t.Fatalf("record length = %d, want %d", len(raw), MaxDataRecord)
	}
	if _, err := unmarshalRecord(raw); err != nil {
		t.Fatalf("unmarshalRecord at the bound: %v", err)
	}

	over := &localpb.TransferRecord{Record: &localpb.TransferRecord_Sealed{Sealed: make([]byte, MaxDataRecord-3)}}
	if _, err := marshalRecord(over); err == nil {
		t.Error("marshalRecord accepted a record above MaxDataRecord")
	}
	if _, err := unmarshalRecord(make([]byte, MaxDataRecord+1)); err == nil {
		t.Error("unmarshalRecord accepted a record above MaxDataRecord")
	}
	if _, err := unmarshalRecord([]byte{0xff}); err == nil {
		t.Error("unmarshalRecord accepted a malformed record")
	}
}

func TestMaxDataRecordValue(t *testing.T) {
	if MaxDataRecord != 65536+512 {
		t.Fatalf("MaxDataRecord = %d, want 66048", MaxDataRecord)
	}
}

func TestSealedBodyRoundTrip(t *testing.T) {
	bodies := []*localpb.SealedBody{
		{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: 65536, Data: []byte("block")}}},
		{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: 131072}}},
		{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}},
		{Body: &localpb.SealedBody_Done{Done: &localpb.TransferDone{}}},
		{Body: &localpb.SealedBody_Abort{Abort: &localpb.TransferAbort{Reason: "checksum_mismatch"}}},
		{Body: &localpb.SealedBody_Resume{Resume: &localpb.TransferResume{Offset: 262144}}},
	}
	for _, want := range bodies {
		raw, err := marshalBody(want)
		if err != nil {
			t.Fatalf("marshalBody(%v): %v", want, err)
		}
		got, err := unmarshalBody(raw)
		if err != nil {
			t.Fatalf("unmarshalBody: %v", err)
		}
		if !proto.Equal(got, want) {
			t.Errorf("round trip = %v, want %v", got, want)
		}
	}
}

func TestDataRecordReason(t *testing.T) {
	const size = 200_000
	cases := []struct {
		name   string
		offset uint64
		n      int
		size   uint64
		want   string
	}{
		{"full block", 0, BlockSize, size, ""},
		{"full block late", 131_072, BlockSize, size, ""},
		{"final short block", 196_608, 3_392, size, ""},
		{"a file of one short block", 0, 3_392, 3_392, ""},
		{"empty piece", 0, 0, size, "protocol_error"},
		{"short piece not at size", 0, 100, size, "protocol_error"},
		{"short piece past size", 196_608, 3_000, size, "protocol_error"},
		{"full block past size", 196_608, BlockSize, size, "size_mismatch"},
		{"block starting past size", 200_000, BlockSize, size, "size_mismatch"},
		{"final block reaching past size", 196_608, 3_393, size, "protocol_error"},
		{"overlong final block", 0, BlockSize + 1, BlockSize + 1, "protocol_error"},
	}
	for _, c := range cases {
		if got := dataRecordReason(c.offset, c.n, c.size); got != c.want {
			t.Errorf("%s: dataRecordReason(%d, %d, %d) = %q, want %q", c.name, c.offset, c.n, c.size, got, c.want)
		}
	}
}

func TestReadyOffsetReason(t *testing.T) {
	const size = 1_000_000
	cases := []struct {
		name          string
		off, acked, s uint64
		want          string
	}{
		{"start", 0, 0, 0, ""},
		{"at the end of what was sent", 131_072, 0, 131_072, ""},
		{"at the acknowledged offset", 131_072, 131_072, 262_144, ""},
		{"at the size", size, 0, size, ""},
		{"at the size inside the sent range", size, 0, size + 1, ""},
		{"not a multiple", 100, 0, 131_072, "protocol_error"},
		{"below the acknowledged offset", 65_536, 131_072, 262_144, "protocol_error"},
		{"past what was sent", 196_608, 0, 131_072, "protocol_error"},
		{"clamped by the size", 131_072, 0, size, ""},
	}
	for _, c := range cases {
		if got := readyOffsetReason(c.off, c.acked, c.s, size); got != c.want {
			t.Errorf("%s: readyOffsetReason(%d, %d, %d) = %q, want %q", c.name, c.off, c.acked, c.s, got, c.want)
		}
	}
}

func TestReadyOffsetReasonClampsToSize(t *testing.T) {
	// The highest sent offset exceeds the size; the Ready may not pass the size.
	if got := readyOffsetReason(1_000_000+65_536, 0, 2_000_000, 1_000_000); got != "protocol_error" {
		t.Errorf("readyOffsetReason past size = %q, want protocol_error", got)
	}
}

func TestAckOffsetReason(t *testing.T) {
	cases := []struct {
		name             string
		off, acked, sent uint64
		want             string
	}{
		{"first", 65_536, 0, 65_536, ""},
		{"later", 131_072, 65_536, 131_072, ""},
		{"not past the acknowledged offset", 65_536, 65_536, 131_072, "protocol_error"},
		{"below the acknowledged offset", 0, 65_536, 131_072, "protocol_error"},
		{"past what was sent", 196_608, 0, 131_072, "protocol_error"},
	}
	for _, c := range cases {
		if got := ackOffsetReason(c.off, c.acked, c.sent); got != c.want {
			t.Errorf("%s: ackOffsetReason(%d, %d, %d) = %q, want %q", c.name, c.off, c.acked, c.sent, got, c.want)
		}
	}
}

func TestAckLimit(t *testing.T) {
	cases := []struct {
		name    string
		bytes   uint64
		elapsed time.Duration
		want    int
	}{
		{"nothing sent", 0, 0, 2},
		{"just under 4 MiB", 4<<20 - 1, 9 * time.Second, 2},
		{"4 MiB and 10 seconds", 4 << 20, 10 * time.Second, 4},
		{"three quotients", 12<<20 + 1, 29 * time.Second, 7},
		{"rounded down", 8<<20 - 1, 19 * time.Second, 4},
	}
	for _, c := range cases {
		if got := ackLimit(c.bytes, c.elapsed); got != c.want {
			t.Errorf("%s: ackLimit(%d, %v) = %d, want %d", c.name, c.bytes, c.elapsed, got, c.want)
		}
	}
}

func TestByteCap(t *testing.T) {
	const size = 1_000_000
	if byteCapExceeded(2*size+64<<20, size) {
		t.Error("the cap refused its exact bound")
	}
	if !byteCapExceeded(2*size+64<<20+1, size) {
		t.Error("the cap admitted one byte past its bound")
	}
}
