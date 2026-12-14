package transfer

import (
	"bytes"
	"crypto/ecdh"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"golang.org/x/crypto/chacha20poly1305"
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// updateSealVectors rewrites the shared sealing vectors from this package's
// implementation.
var updateSealVectors = flag.Bool("update-seal-vectors", false, "rewrite test/conformance/testdata/file-transfer-sealing.json")

// sealVector is one entry of the shared known-answer file.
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

// sealVectorPath is the shared vector file, relative to this package.
var sealVectorPath = filepath.Join("..", "..", "..", "..", "test", "conformance", "testdata", "file-transfer-sealing.json")

// fixed vector material: two private keys, one offer id and two nonces.
var (
	vectorOfferID      = "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47"
	vectorOtherOfferID = "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d"
	vectorSenderKey    = sequential(0x01, 32)
	vectorRecvKey      = sequential(0x21, 32)
	vectorStartNonce   = sequential(0x41, 16)
	vectorReadyNonce   = sequential(0x51, 16)
)

// sequential returns n bytes beginning at first.
func sequential(first byte, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = first + byte(i)
	}
	return b
}

// publicOf returns the X25519 public key of a private key.
func publicOf(t *testing.T, priv []byte) []byte {
	t.Helper()
	k, err := ecdh.X25519().NewPrivateKey(priv)
	if err != nil {
		t.Fatalf("NewPrivateKey: %v", err)
	}
	return k.PublicKey().Bytes()
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("hex %q: %v", s, err)
	}
	return b
}

func TestSealingRoundTrip(t *testing.T) {
	secret := mustAgree(t, vectorSenderKey, publicOf(t, vectorRecvKey))
	id := [16]byte{}
	copy(id[:], mustHex(t, "7c1e9a214b8d4c3e9f2a6d5b1e0c8a47"))
	sender, err := newSealSession(secret, vectorOfferID, vectorStartNonce, vectorReadyNonce, true)
	if err != nil {
		t.Fatalf("newSealSession sender: %v", err)
	}
	receiver, err := newSealSession(secret, vectorOfferID, vectorStartNonce, vectorReadyNonce, false)
	if err != nil {
		t.Fatalf("newSealSession receiver: %v", err)
	}

	bodies := []*localpb.SealedBody{
		{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: 0, Data: bytes.Repeat([]byte("a"), BlockSize)}}},
		{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: BlockSize, Data: []byte("tail")}}},
		{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}},
	}
	for i, want := range bodies {
		_, rec, err := sender.seal(want)
		if err != nil {
			t.Fatalf("seal %d: %v", i, err)
		}
		got, err := receiver.open(rec)
		if err != nil {
			t.Fatalf("open %d: %v", i, err)
		}
		if !proto.Equal(got, want) {
			t.Errorf("body %d round trip = %v, want %v", i, got, want)
		}
	}
	// The receiver's direction is sealed and opened too.
	_, rec, err := receiver.seal(&localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: BlockSize}}})
	if err != nil {
		t.Fatalf("receiver seal: %v", err)
	}
	if _, err := sender.open(rec); err != nil {
		t.Fatalf("sender open of the receiver's body: %v", err)
	}
}

func TestSealingRejectsTampering(t *testing.T) {
	secret := mustAgree(t, vectorSenderKey, publicOf(t, vectorRecvKey))
	send, err := newSealSession(secret, vectorOfferID, vectorStartNonce, vectorReadyNonce, true)
	if err != nil {
		t.Fatalf("newSealSession: %v", err)
	}
	recv, err := newSealSession(secret, vectorOfferID, vectorStartNonce, vectorReadyNonce, false)
	if err != nil {
		t.Fatalf("newSealSession: %v", err)
	}
	body := &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: 0, Data: []byte("hello")}}}

	_, rec, err := send.seal(body)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}

	parsed, err := unmarshalRecord(rec)
	if err != nil {
		t.Fatalf("unmarshalRecord: %v", err)
	}
	tampered := proto.Clone(parsed).(*localpb.TransferRecord)
	tampered.GetSealed()[0] ^= 0x01
	tamperedRaw, err := marshalRecord(tampered)
	if err != nil {
		t.Fatalf("marshalRecord: %v", err)
	}
	if _, err := recv.open(tamperedRaw); err == nil {
		t.Error("a tampered ciphertext opened")
	}

	// The same record at another counter must not open.
	second, err := newSealSession(secret, vectorOfferID, vectorStartNonce, vectorReadyNonce, false)
	if err != nil {
		t.Fatalf("newSealSession: %v", err)
	}
	_, rec2, err := send.seal(body)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	if _, err := second.open(rec2); err == nil {
		t.Error("a record opened out of counter order")
	}
	if _, err := second.open(rec); err != nil {
		t.Fatalf("the first record did not open: %v", err)
	}
}

func TestSealingRejectsWrongDirectionAndOfferID(t *testing.T) {
	secret := mustAgree(t, vectorSenderKey, publicOf(t, vectorRecvKey))
	send, err := newSealSession(secret, vectorOfferID, vectorStartNonce, vectorReadyNonce, true)
	if err != nil {
		t.Fatalf("newSealSession: %v", err)
	}
	_, rec, err := send.seal(&localpb.SealedBody{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}})
	if err != nil {
		t.Fatalf("seal: %v", err)
	}

	// Both sides of another offer id cannot open it.
	otherID, err := newSealSession(secret, vectorOtherOfferID, vectorStartNonce, vectorReadyNonce, false)
	if err != nil {
		t.Fatalf("newSealSession: %v", err)
	}
	if _, err := otherID.open(rec); err == nil {
		t.Error("a record opened under another offer id")
	}

	// The receiver's direction key cannot open the sender's ciphertext.
	id := [16]byte{}
	copy(id[:], mustHex(t, "7c1e9a214b8d4c3e9f2a6d5b1e0c8a47"))
	key, err := deriveSealKey(secret, id, vectorStartNonce, vectorReadyNonce, directionReceiverToSender)
	if err != nil {
		t.Fatalf("deriveSealKey: %v", err)
	}
	aead, err := chacha20poly1305.New(key)
	if err != nil {
		t.Fatalf("chacha20poly1305.New: %v", err)
	}
	recParsed, err := unmarshalRecord(rec)
	if err != nil {
		t.Fatalf("unmarshalRecord: %v", err)
	}
	if _, err := aead.Open(nil, sealNonce(0), recParsed.GetSealed(), sealAAD(id, directionReceiverToSender)); err == nil {
		t.Error("the receiver's direction key opened the sender's ciphertext")
	}
}

func TestSealingRefusesAnAllZeroSecret(t *testing.T) {
	priv, err := ecdh.X25519().NewPrivateKey(vectorSenderKey)
	if err != nil {
		t.Fatalf("NewPrivateKey: %v", err)
	}
	if _, err := agreeSecret(priv, make([]byte, 32)); !errors.Is(err, errBadKey) {
		t.Errorf("agreeSecret with a low-order key = %v, want errBadKey", err)
	}
	if _, err := agreeSecret(priv, make([]byte, 31)); !errors.Is(err, errBadKey) {
		t.Errorf("agreeSecret with a 31-byte public key = %v, want errBadKey", err)
	}
}

// mustAgree returns the X25519 secret of a private key and a peer public key.
func mustAgree(t *testing.T, priv, peerPublic []byte) []byte {
	t.Helper()
	k, err := ecdh.X25519().NewPrivateKey(priv)
	if err != nil {
		t.Fatalf("NewPrivateKey: %v", err)
	}
	secret, err := agreeSecret(k, peerPublic)
	if err != nil {
		t.Fatalf("agreeSecret: %v", err)
	}
	return secret
}

// buildSealVectors builds the shared vector list from the implementation.
func buildSealVectors(t *testing.T) []sealVector {
	t.Helper()
	id := [16]byte{}
	copy(id[:], mustHex(t, "7c1e9a214b8d4c3e9f2a6d5b1e0c8a47"))
	otherID := [16]byte{}
	copy(otherID[:], mustHex(t, "1a2b3c4d5e6f4a7b8c9d0e1f2a3b4c5d"))
	senderPub := publicOf(t, vectorSenderKey)
	recvPub := publicOf(t, vectorRecvKey)
	trueValue := true
	falseValue := false

	bodies := []struct {
		name    string
		ownPriv []byte
		peerPub []byte
		sender  bool
		counter uint64
		body    *localpb.SealedBody
	}{
		{
			name: "sender-first-block", ownPriv: vectorSenderKey, peerPub: recvPub, sender: true, counter: 0,
			body: &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: 0, Data: blocksOf(100)}}},
		},
		{
			name: "receiver-resume-zero", ownPriv: vectorRecvKey, peerPub: senderPub, sender: false, counter: 0,
			body: &localpb.SealedBody{Body: &localpb.SealedBody_Resume{Resume: &localpb.TransferResume{Offset: 0}}},
		},
		{
			name: "sender-final-short-block", ownPriv: vectorSenderKey, peerPub: recvPub, sender: true, counter: 33,
			body: &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: 33 * BlockSize, Data: blocksOf(4_096)}}},
		},
		{
			name: "receiver-resume-mid", ownPriv: vectorRecvKey, peerPub: senderPub, sender: false, counter: 2,
			body: &localpb.SealedBody{Body: &localpb.SealedBody_Resume{Resume: &localpb.TransferResume{Offset: 131_072}}},
		},
		{
			name: "receiver-ack", ownPriv: vectorRecvKey, peerPub: senderPub, sender: false, counter: 3,
			body: &localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: 4 << 20}}},
		},
		{
			name: "sender-end", ownPriv: vectorSenderKey, peerPub: recvPub, sender: true, counter: 34,
			body: &localpb.SealedBody{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}},
		},
		{
			name: "sealed-record-at-the-size-bound", ownPriv: vectorSenderKey, peerPub: recvPub, sender: true, counter: 35,
			body: &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: 0, Data: blocksOf(66_020)}}},
		},
	}

	var vectors []sealVector
	for _, b := range bodies {
		secret := mustAgree(t, b.ownPriv, b.peerPub)
		dir := directionReceiverToSender
		if b.sender {
			dir = directionSenderToReceiver
		}
		key, err := deriveSealKey(secret, id, vectorStartNonce, vectorReadyNonce, dir)
		if err != nil {
			t.Fatalf("deriveSealKey: %v", err)
		}
		plain, err := marshalBody(b.body)
		if err != nil {
			t.Fatalf("marshalBody: %v", err)
		}
		aead, err := chacha20poly1305.New(key)
		if err != nil {
			t.Fatalf("chacha20poly1305.New: %v", err)
		}
		sealed := aead.Seal(nil, sealNonce(b.counter), plain, sealAAD(id, dir))
		record, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Sealed{Sealed: sealed}})
		if err != nil {
			t.Fatalf("marshalRecord: %v", err)
		}
		vectors = append(vectors, sealVector{
			Name: b.name, Kind: "seal",
			OfferID: vectorOfferID, StartNonceHex: hex.EncodeToString(vectorStartNonce), ReadyNonceHex: hex.EncodeToString(vectorReadyNonce),
			OwnPrivateHex: hex.EncodeToString(b.ownPriv), OtherPublicHex: hex.EncodeToString(b.peerPub),
			Sender: b.sender, Counter: b.counter,
			BodyHex: hex.EncodeToString(plain), KeyHex: hex.EncodeToString(key),
			SealedHex: hex.EncodeToString(sealed), RecordBytes: len(record),
			RecordHex: hex.EncodeToString(record),
			OK:        &trueValue,
		})
	}

	// The tampered first block: one ciphertext byte flipped.
	first := vectors[0]
	sealed := mustHex(t, first.SealedHex)
	sealed[0] ^= 0x80
	vectors = append(vectors, sealVector{
		Name: "tampered-ciphertext", Kind: "open",
		OfferID: vectorOfferID, StartNonceHex: first.StartNonceHex, ReadyNonceHex: first.ReadyNonceHex,
		OwnPrivateHex: first.OwnPrivateHex, OtherPublicHex: first.OtherPublicHex,
		Sender: first.Sender, Counter: first.Counter,
		SealedHex: hex.EncodeToString(sealed), OK: &falseValue,
	})
	// The first block's ciphertext at another counter.
	vectors = append(vectors, sealVector{
		Name: "wrong-counter", Kind: "open",
		OfferID: vectorOfferID, StartNonceHex: first.StartNonceHex, ReadyNonceHex: first.ReadyNonceHex,
		OwnPrivateHex: first.OwnPrivateHex, OtherPublicHex: first.OtherPublicHex,
		Sender: first.Sender, Counter: first.Counter + 1,
		SealedHex: first.SealedHex, OK: &falseValue,
	})
	// The first block's ciphertext under the other direction's key.
	vectors = append(vectors, sealVector{
		Name: "wrong-direction", Kind: "open",
		OfferID: vectorOfferID, StartNonceHex: first.StartNonceHex, ReadyNonceHex: first.ReadyNonceHex,
		OwnPrivateHex: first.OwnPrivateHex, OtherPublicHex: first.OtherPublicHex,
		Sender: !first.Sender, Counter: first.Counter,
		SealedHex: first.SealedHex, OK: &falseValue,
	})
	// The first block's ciphertext under another offer id's key.
	vectors = append(vectors, sealVector{
		Name: "wrong-offer-id", Kind: "open",
		OfferID: vectorOtherOfferID, StartNonceHex: first.StartNonceHex, ReadyNonceHex: first.ReadyNonceHex,
		OwnPrivateHex: first.OwnPrivateHex, OtherPublicHex: first.OtherPublicHex,
		Sender: first.Sender, Counter: first.Counter,
		SealedHex: first.SealedHex, OK: &falseValue,
	})
	return vectors
}

// blocksOf returns n bytes with a fixed pattern.
func blocksOf(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i%251) + 1
	}
	return b
}

func TestSealingVectors(t *testing.T) {
	if *updateSealVectors {
		vectors := buildSealVectors(t)
		raw, err := json.MarshalIndent(vectors, "", "  ")
		if err != nil {
			t.Fatalf("marshal vectors: %v", err)
		}
		if err := os.WriteFile(sealVectorPath, append(raw, '\n'), 0o644); err != nil {
			t.Fatalf("writing %s: %v", sealVectorPath, err)
		}
	}

	raw, err := os.ReadFile(sealVectorPath)
	if err != nil {
		t.Fatalf("reading %s: %v", sealVectorPath, err)
	}
	var vectors []sealVector
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatalf("parsing %s: %v", sealVectorPath, err)
	}
	if len(vectors) == 0 {
		t.Fatal("the vector file is empty")
	}
	for _, v := range vectors {
		t.Run(v.Name, func(t *testing.T) {
			ownID := [16]byte{}
			copy(ownID[:], decodeUUID(t, v.OfferID))
			secret := mustAgree(t, mustHex(t, v.OwnPrivateHex), mustHex(t, v.OtherPublicHex))
			dir := directionReceiverToSender
			if v.Sender {
				dir = directionSenderToReceiver
			}
			key, err := deriveSealKey(secret, ownID, mustHex(t, v.StartNonceHex), mustHex(t, v.ReadyNonceHex), dir)
			if err != nil {
				t.Fatalf("deriveSealKey: %v", err)
			}
			if v.Kind == "seal" && hex.EncodeToString(key) != v.KeyHex {
				t.Fatalf("derived key = %x, want %s", key, v.KeyHex)
			}
			aead, err := chacha20poly1305.New(key)
			if err != nil {
				t.Fatalf("chacha20poly1305.New: %v", err)
			}
			sealed := mustHex(t, v.SealedHex)
			switch v.Kind {
			case "seal":
				plain := mustHex(t, v.BodyHex)
				got := aead.Seal(nil, sealNonce(v.Counter), plain, sealAAD(ownID, dir))
				if !bytes.Equal(got, sealed) {
					t.Fatalf("sealed bytes = %x, want %s", got, v.SealedHex)
				}
				record, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Sealed{Sealed: sealed}})
				if err != nil {
					t.Fatalf("marshalRecord: %v", err)
				}
				if v.RecordHex != "" && hex.EncodeToString(record) != v.RecordHex {
					t.Fatalf("record = %x, want %s", record, v.RecordHex)
				}
				if v.RecordBytes != 0 && len(record) != v.RecordBytes {
					t.Fatalf("record = %d bytes, want %d", len(record), v.RecordBytes)
				}
				if v.Name == "sealed-record-at-the-size-bound" && len(record) != MaxDataRecord {
					t.Fatalf("the size-bound record is %d bytes, want %d", len(record), MaxDataRecord)
				}
				body, err := unmarshalBody(plain)
				if err != nil {
					t.Fatalf("unmarshalBody: %v", err)
				}
				if body.GetBody() == nil {
					t.Fatal("the vector body is empty")
				}
			case "open":
				plain, err := aead.Open(nil, sealNonce(v.Counter), sealed, sealAAD(ownID, dir))
				want := v.OK != nil && *v.OK
				if want && err != nil {
					t.Fatalf("open failed: %v", err)
				}
				if !want && err == nil {
					t.Fatalf("open succeeded on a vector that must fail")
				}
				if want && v.BodyHex != "" && hex.EncodeToString(plain) != v.BodyHex {
					t.Fatalf("opened body = %x, want %s", plain, v.BodyHex)
				}
			default:
				t.Fatalf("unknown vector kind %q", v.Kind)
			}
		})
	}
}

// uuidBytes decodes a canonical UUID to its 16 bytes.
func decodeUUID(t *testing.T, id string) []byte {
	t.Helper()
	hexed := make([]byte, 0, 32)
	for _, c := range []byte(id) {
		if c != '-' {
			hexed = append(hexed, c)
		}
	}
	return mustHex(t, string(hexed))
}

func TestSealSessionSerializesConcurrentSeals(t *testing.T) {
	secret := mustAgree(t, vectorSenderKey, publicOf(t, vectorRecvKey))
	session, err := newSealSession(secret, vectorOfferID, vectorStartNonce, vectorReadyNonce, true)
	if err != nil {
		t.Fatalf("newSealSession: %v", err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if _, _, err := session.seal(&localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: 1}}}); err != nil {
					t.Errorf("seal: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestSealingVectorFileMatchesImplementation(t *testing.T) {
	want, err := json.MarshalIndent(buildSealVectors(t), "", "  ")
	if err != nil {
		t.Fatalf("marshal vectors: %v", err)
	}
	want = append(want, '\n')
	got, err := os.ReadFile(sealVectorPath)
	if err != nil {
		t.Fatalf("reading %s: %v", sealVectorPath, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("the committed sealing vectors differ from the implementation; run go test -update-seal-vectors")
	}
}

// sealPlainForTest seals arbitrary plaintext under the session's sending
// direction, advancing its counter; a body that does not decode can travel this
// way.
func (s *sealSession) sealPlainForTest(plain []byte) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	ct := s.send.Seal(nil, sealNonce(s.sendCount), plain, sealAAD(s.offerID, s.sendDir))
	s.sendCount++
	return ct
}

// sealWrongDirectionForTest seals a body under the receiving direction's key.
func (s *sealSession) sealWrongDirectionForTest(plain []byte) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recv.Seal(nil, sealNonce(0), plain, sealAAD(s.offerID, s.recvDir))
}
