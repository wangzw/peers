package transfertest

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	if len(s)%2 != 0 {
		t.Fatalf("hex string %q has an odd length", s)
	}
	out := make([]byte, len(s)/2)
	for i := 0; i < len(out); i++ {
		hi, ok := hexNibble(s[2*i])
		if !ok {
			t.Fatalf("hex string %q is malformed", s)
		}
		lo, ok := hexNibble(s[2*i+1])
		if !ok {
			t.Fatalf("hex string %q is malformed", s)
		}
		out[i] = hi<<4 | lo
	}
	return out
}

func hexNibble(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}

func testSessionPair(t *testing.T) (sender, receiver *Session, senderKeys, receiverKeys Keys) {
	t.Helper()
	var err error
	senderKeys, err = NewKeys()
	if err != nil {
		t.Fatalf("NewKeys sender: %v", err)
	}
	receiverKeys, err = NewKeys()
	if err != nil {
		t.Fatalf("NewKeys receiver: %v", err)
	}
	offerID := "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47"
	startNonce := bytes.Repeat([]byte{0x41}, connectionNonceBytes)
	readyNonce := bytes.Repeat([]byte{0x51}, connectionNonceBytes)
	sender, err = NewSession(senderKeys, receiverKeys.Public, offerID, startNonce, readyNonce, true)
	if err != nil {
		t.Fatalf("NewSession sender: %v", err)
	}
	receiver, err = NewSession(receiverKeys, senderKeys.Public, offerID, startNonce, readyNonce, false)
	if err != nil {
		t.Fatalf("NewSession receiver: %v", err)
	}
	return sender, receiver, senderKeys, receiverKeys
}

func TestSessionRoundTrip(t *testing.T) {
	sender, receiver, _, _ := testSessionPair(t)
	senderBodies := []*localpb.SealedBody{
		{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: 0, Data: bytes.Repeat([]byte("a"), 65_536)}}},
		{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: 65_536, Data: []byte("tail")}}},
		{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}},
	}
	for i, want := range senderBodies {
		record, err := sender.Seal(want)
		if err != nil {
			t.Fatalf("sender Seal %d: %v", i, err)
		}
		got, err := receiver.Open(record)
		if err != nil {
			t.Fatalf("receiver Open %d: %v", i, err)
		}
		if !proto.Equal(got, want) {
			t.Errorf("sender body %d round trip = %v, want %v", i, got, want)
		}
	}
	receiverBodies := []*localpb.SealedBody{
		{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: 65_536}}},
		{Body: &localpb.SealedBody_Done{Done: &localpb.TransferDone{}}},
	}
	for i, want := range receiverBodies {
		record, err := receiver.Seal(want)
		if err != nil {
			t.Fatalf("receiver Seal %d: %v", i, err)
		}
		got, err := sender.Open(record)
		if err != nil {
			t.Fatalf("sender Open %d: %v", i, err)
		}
		if !proto.Equal(got, want) {
			t.Errorf("receiver body %d round trip = %v, want %v", i, got, want)
		}
	}
	if sender.sendCount != uint64(len(senderBodies)) || receiver.recvCount != uint64(len(senderBodies)) {
		t.Errorf("sender's direction counters = %d sent and %d received, want %d each", sender.sendCount, receiver.recvCount, len(senderBodies))
	}
	if receiver.sendCount != uint64(len(receiverBodies)) || sender.recvCount != uint64(len(receiverBodies)) {
		t.Errorf("receiver's direction counters = %d sent and %d received, want %d each", receiver.sendCount, sender.recvCount, len(receiverBodies))
	}
}

func TestSessionRejectsTampering(t *testing.T) {
	sender, receiver, senderKeys, receiverKeys := testSessionPair(t)
	body := &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: 0, Data: []byte("hello")}}}
	record, err := sender.Seal(body)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}

	// An altered tag does not authenticate.
	parsed, err := Decode(record)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	tampered := proto.Clone(parsed).(*localpb.TransferRecord)
	tampered.GetSealed()[len(tampered.GetSealed())-1] ^= 0x01
	tamperedRaw, err := marshalRecord(tampered)
	if err != nil {
		t.Fatalf("marshalRecord: %v", err)
	}
	if _, err := receiver.Open(tamperedRaw); !errors.Is(err, errSealedAuthentication) {
		t.Errorf("opening an altered tag = %v, want errSealedAuthentication", err)
	}

	// A record out of counter order does not authenticate.
	second, err := sender.Seal(body)
	if err != nil {
		t.Fatalf("second Seal: %v", err)
	}
	if _, err := receiver.Open(second); !errors.Is(err, errSealedAuthentication) {
		t.Errorf("opening the second record first = %v, want errSealedAuthentication", err)
	}
	if _, err := receiver.Open(record); err != nil {
		t.Fatalf("opening the first record after the refused one: %v", err)
	}
	if _, err := receiver.Open(second); err != nil {
		t.Fatalf("opening the second record in order: %v", err)
	}

	// The receiver's direction key cannot open the sender's ciphertext.
	receiverAsSender, err := NewSession(receiverKeys, senderKeys.Public, "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47",
		bytes.Repeat([]byte{0x41}, connectionNonceBytes), bytes.Repeat([]byte{0x51}, connectionNonceBytes), true)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	if _, err := receiverAsSender.Open(record); !errors.Is(err, errSealedAuthentication) {
		t.Errorf("opening under the wrong direction = %v, want errSealedAuthentication", err)
	}

	// Another offer id derives other keys.
	otherOffer, err := NewSession(receiverKeys, senderKeys.Public, "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d",
		bytes.Repeat([]byte{0x41}, connectionNonceBytes), bytes.Repeat([]byte{0x51}, connectionNonceBytes), false)
	if err != nil {
		t.Fatalf("NewSession other offer: %v", err)
	}
	if _, err := otherOffer.Open(record); !errors.Is(err, errSealedAuthentication) {
		t.Errorf("opening under another offer id = %v, want errSealedAuthentication", err)
	}

	// A record with no sealed body is refused.
	if _, err := receiver.Open(Start("7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47", make([]byte, 32), make([]byte, 16))); !errors.Is(err, errNotSealed) {
		t.Errorf("opening a clear-text record = %v, want errNotSealed", err)
	}
}

func TestSessionSealPlaintext(t *testing.T) {
	sender, receiver, senderKeys, receiverKeys := testSessionPair(t)
	plaintext := []byte{0xff, 0x00, 0xaa}
	record, err := sender.SealPlaintext(plaintext)
	if err != nil {
		t.Fatalf("SealPlaintext: %v", err)
	}
	rec, err := Decode(record)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	ciphertext := rec.GetSealed()
	if ciphertext == nil {
		t.Fatalf("the record carries no sealed bytes: %v", rec)
	}
	receiver.mu.Lock()
	opened, err := receiver.recv.Open(nil, sealNonce(receiver.recvCount), ciphertext, sealAAD(receiver.offerID, receiver.recvDir))
	if err == nil {
		receiver.recvCount++
	}
	receiver.mu.Unlock()
	if err != nil {
		t.Fatalf("opening the plaintext at counter 0: %v", err)
	}
	if !bytes.Equal(opened, plaintext) {
		t.Errorf("opened plaintext = %x, want %x", opened, plaintext)
	}
	// The sender's counter advanced, so the next sealed body is counter 1.
	end, err := sender.Seal(&localpb.SealedBody{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}})
	if err != nil {
		t.Fatalf("Seal(End): %v", err)
	}
	// Open refuses plaintext that is not one SealedBody with one body set.
	failReceiver, err := NewSession(receiverKeys, senderKeys.Public, "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47",
		bytes.Repeat([]byte{0x41}, connectionNonceBytes), bytes.Repeat([]byte{0x51}, connectionNonceBytes), false)
	if err != nil {
		t.Fatalf("NewSession failReceiver: %v", err)
	}
	if _, err := failReceiver.Open(record); err == nil || errors.Is(err, errSealedAuthentication) {
		t.Errorf("opening the plaintext as a sealed body = %v, want a parse refusal", err)
	}
	body, err := failReceiver.Open(end)
	if err != nil {
		t.Fatalf("opening the End record after the plaintext record: %v", err)
	}
	if body.GetEnd() == nil {
		t.Errorf("opened body = %v, want End", body)
	}
}

func TestSessionRefusesAnAllZeroSecret(t *testing.T) {
	own, err := NewKeys()
	if err != nil {
		t.Fatalf("NewKeys: %v", err)
	}
	offerID := "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47"
	nonce := make([]byte, connectionNonceBytes)
	if _, err := NewSession(own, make([]byte, 32), offerID, nonce, nonce, true); !errors.Is(err, errBadKey) {
		t.Errorf("NewSession with an all-zero public key = %v, want errBadKey", err)
	}
	other, err := NewKeys()
	if err != nil {
		t.Fatalf("NewKeys: %v", err)
	}
	if _, err := NewSession(own, other.Public, "not-a-uuid", nonce, nonce, true); !errors.Is(err, errBadOfferID) {
		t.Errorf("NewSession with a malformed offer id = %v, want errBadOfferID", err)
	}
	if _, err := NewSession(own, other.Public, offerID, make([]byte, 15), nonce, true); err == nil {
		t.Error("NewSession accepted a 15-byte Start nonce")
	}
	if _, err := NewSession(own, other.Public, offerID, nonce, make([]byte, 17), true); err == nil {
		t.Error("NewSession accepted a 17-byte Ready nonce")
	}
}

// sealVector is one entry of test/conformance/testdata/file-transfer-sealing.json.
type sealVector struct {
	Name           string `json:"name"`
	Kind           string `json:"kind"`
	OfferID        string `json:"offer_id"`
	StartNonceHex  string `json:"start_nonce_hex"`
	ReadyNonceHex  string `json:"ready_nonce_hex"`
	OwnPrivateHex  string `json:"own_private_hex"`
	OtherPublicHex string `json:"other_public_hex"`
	Sender         bool   `json:"sender"`
	Counter        uint64 `json:"counter"`
	BodyHex        string `json:"body_hex,omitempty"`
	KeyHex         string `json:"key_hex,omitempty"`
	SealedHex      string `json:"sealed_hex"`
	RecordHex      string `json:"record_hex,omitempty"`
	RecordBytes    int    `json:"record_bytes,omitempty"`
	OK             *bool  `json:"ok,omitempty"`
}

// TestSealingVectors checks every known-answer vector of the shared sealing
// file against this package's implementation.
func TestSealingVectors(t *testing.T) {
	path := filepath.Join("..", "..", "..", "test", "conformance", "testdata", "file-transfer-sealing.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	var vectors []sealVector
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatalf("parsing %s: %v", path, err)
	}
	if len(vectors) == 0 {
		t.Fatalf("%s holds no vectors", path)
	}
	for _, v := range vectors {
		v := v
		t.Run(v.Name, func(t *testing.T) {
			ownPrivate := mustHex(t, v.OwnPrivateHex)
			otherPublic := mustHex(t, v.OtherPublicHex)
			startNonce := mustHex(t, v.StartNonceHex)
			readyNonce := mustHex(t, v.ReadyNonceHex)
			ownKeys := Keys{Private: ownPrivate}
			ownPublic, err := publicOf(ownPrivate)
			if err != nil {
				t.Fatalf("publicOf: %v", err)
			}
			ownKeys.Public = ownPublic
			sealed := mustHex(t, v.SealedHex)
			switch v.Kind {
			case "seal":
				id, err := offerIDBytes(v.OfferID)
				if err != nil {
					t.Fatalf("offerIDBytes: %v", err)
				}
				secret, err := sharedSecret(ownKeys, otherPublic)
				if err != nil {
					t.Fatalf("sharedSecret: %v", err)
				}
				dir := directionReceiverToSender
				if v.Sender {
					dir = directionSenderToReceiver
				}
				key, err := deriveSealKey(secret, id, startNonce, readyNonce, dir)
				if err != nil {
					t.Fatalf("deriveSealKey: %v", err)
				}
				if hex.EncodeToString(key) != v.KeyHex {
					t.Fatalf("derived key = %x, want %s", key, v.KeyHex)
				}
				session, err := NewSession(ownKeys, otherPublic, v.OfferID, startNonce, readyNonce, v.Sender)
				if err != nil {
					t.Fatalf("NewSession: %v", err)
				}
				session.sendCount = v.Counter
				body, err := unmarshalBody(mustHex(t, v.BodyHex))
				if err != nil {
					t.Fatalf("unmarshalBody: %v", err)
				}
				record, err := session.Seal(body)
				if err != nil {
					t.Fatalf("Seal: %v", err)
				}
				if v.RecordHex != "" && hex.EncodeToString(record) != v.RecordHex {
					t.Fatalf("record = %x, want %s", record, v.RecordHex)
				}
				if v.RecordBytes != 0 && len(record) != v.RecordBytes {
					t.Fatalf("record = %d bytes, want %d", len(record), v.RecordBytes)
				}
				rec, err := Decode(record)
				if err != nil {
					t.Fatalf("Decode(sealed record): %v", err)
				}
				if !bytes.Equal(rec.GetSealed(), sealed) {
					t.Fatalf("sealed bytes = %x, want %s", rec.GetSealed(), v.SealedHex)
				}
			case "open":
				// Opening the vector uses the direction's key as the receiving key.
				session, err := NewSession(ownKeys, otherPublic, v.OfferID, startNonce, readyNonce, !v.Sender)
				if err != nil {
					t.Fatalf("NewSession: %v", err)
				}
				session.recvCount = v.Counter
				record, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Sealed{Sealed: sealed}})
				if err != nil {
					t.Fatalf("marshalRecord: %v", err)
				}
				body, err := session.Open(record)
				want := v.OK != nil && *v.OK
				if want && err != nil {
					t.Fatalf("Open failed on a vector that must open: %v", err)
				}
				if !want && err == nil {
					t.Fatalf("Open succeeded on a vector that must fail")
				}
				if want && v.BodyHex != "" {
					plain, err := proto.Marshal(body)
					if err != nil {
						t.Fatalf("proto.Marshal: %v", err)
					}
					if hex.EncodeToString(plain) != v.BodyHex {
						t.Fatalf("opened body = %x, want %s", plain, v.BodyHex)
					}
				}
			default:
				t.Fatalf("unknown vector kind %q", v.Kind)
			}
		})
	}
}
