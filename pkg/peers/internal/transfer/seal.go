package transfer

import (
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"

	"golang.org/x/crypto/chacha20poly1305"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

const (
	// sealKeyBytes is the length of one direction's key.
	sealKeyBytes = 32
	// sealNonceBytes is the length of a Start or Ready nonce and of an AEAD nonce.
	sealNonceBytes = 12
	// startNonceBytes is the length of the nonce a Start or Ready record carries.
	startNonceBytes = 16
	// directionSenderToReceiver is the direction byte of the sender's key.
	directionSenderToReceiver byte = 0x01
	// directionReceiverToSender is the direction byte of the receiver's key.
	directionReceiverToSender byte = 0x02
)

// sealInfoPrefix prefixes the HKDF info of a direction's key.
var sealInfoPrefix = []byte("peers-file v1")

// errBadKey reports a key agreement that yields no usable secret.
var errBadKey = errors.New("transfer: the key agreement produced no secret")

// errSealAuthentication reports a sealed body that does not authenticate.
var errSealAuthentication = errors.New("transfer: a sealed body does not authenticate")

// errSealedBodyMalformed reports a body that authenticates but does not decode.
var errSealedBodyMalformed = errors.New("transfer: a sealed body does not decode")

// errNotSealed reports a record that carries no sealed body.
var errNotSealed = errors.New("transfer: the record carries no sealed body")

// newEphemeralKey draws one side's X25519 key pair and returns its private key
// and public key.
func newEphemeralKey() (*ecdh.PrivateKey, []byte, error) {
	priv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	return priv, priv.PublicKey().Bytes(), nil
}

// agreeSecret returns the X25519 secret of a private key and the other side's
// public key, refusing a malformed key and the all-zero secret of a low-order
// point.
func agreeSecret(priv *ecdh.PrivateKey, otherPublic []byte) ([]byte, error) {
	pub, err := ecdh.X25519().NewPublicKey(otherPublic)
	if err != nil {
		return nil, errBadKey
	}
	secret, err := priv.ECDH(pub)
	if err != nil {
		// crypto/ecdh refuses the all-zero secret of a low-order point here.
		return nil, errBadKey
	}
	return secret, nil
}

// offerIDBytes decodes a canonical UUID to its 16 bytes.
func offerIDBytes(id string) ([16]byte, error) {
	var out [16]byte
	if !ValidOfferID(id) {
		return out, fmt.Errorf("transfer: %q is not a canonical UUID", id)
	}
	raw := make([]byte, 0, 32)
	for i := 0; i < len(id); i++ {
		if id[i] != '-' {
			raw = append(raw, id[i])
		}
	}
	if _, err := hex.Decode(out[:], raw); err != nil {
		return out, err
	}
	return out, nil
}

// deriveSealKey derives one connection's key for one direction from the shared
// secret, the offer id and the connection's nonces.
func deriveSealKey(secret []byte, offerID [16]byte, startNonce, readyNonce []byte, direction byte) ([]byte, error) {
	if len(startNonce) != startNonceBytes || len(readyNonce) != startNonceBytes {
		return nil, errors.New("transfer: a Start or Ready nonce is not 16 bytes")
	}
	salt := make([]byte, 0, 16+16+16)
	salt = append(salt, offerID[:]...)
	salt = append(salt, startNonce...)
	salt = append(salt, readyNonce...)
	info := make([]byte, 0, len(sealInfoPrefix)+1)
	info = append(info, sealInfoPrefix...)
	info = append(info, direction)
	key, err := hkdf.Key(sha256.New, secret, salt, string(info), sealKeyBytes)
	if err != nil {
		return nil, err
	}
	return key, nil
}

// sealNonce returns the 12-byte big-endian nonce of one sealed body.
func sealNonce(counter uint64) []byte {
	var nonce [sealNonceBytes]byte
	binary.BigEndian.PutUint64(nonce[sealNonceBytes-8:], counter)
	return nonce[:]
}

// sealAAD returns the associated data of one direction's sealed bodies.
func sealAAD(offerID [16]byte, direction byte) []byte {
	aad := make([]byte, 0, 17)
	aad = append(aad, offerID[:]...)
	aad = append(aad, direction)
	return aad
}

// sealSession seals and opens the bodies of one file-transfer connection. A new
// connection, a resume included, builds a new session.
type sealSession struct {
	offerID [16]byte
	sendDir byte
	recvDir byte
	send    cipher.AEAD
	recv    cipher.AEAD
	// mu guards the two counters, so concurrent seals take distinct nonces.
	mu        sync.Mutex
	sendCount uint64
	recvCount uint64
}

// newSealSession builds one connection's keys from the shared secret, the offer
// id and the connection's nonces.
func newSealSession(secret []byte, offerID string, startNonce, readyNonce []byte, sender bool) (*sealSession, error) {
	id, err := offerIDBytes(offerID)
	if err != nil {
		return nil, err
	}
	sendDir, recvDir := directionSenderToReceiver, directionReceiverToSender
	if !sender {
		sendDir, recvDir = recvDir, sendDir
	}
	sendKey, err := deriveSealKey(secret, id, startNonce, readyNonce, sendDir)
	if err != nil {
		return nil, err
	}
	recvKey, err := deriveSealKey(secret, id, startNonce, readyNonce, recvDir)
	if err != nil {
		return nil, err
	}
	send, err := chacha20poly1305.New(sendKey)
	if err != nil {
		return nil, err
	}
	recv, err := chacha20poly1305.New(recvKey)
	if err != nil {
		return nil, err
	}
	return &sealSession{offerID: id, sendDir: sendDir, recvDir: recvDir, send: send, recv: recv}, nil
}

// sealBody seals one body and returns its ciphertext, advancing the sending
// counter.
func (s *sealSession) sealBody(body *localpb.SealedBody) ([]byte, error) {
	plain, err := marshalBody(body)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ciphertext := s.send.Seal(nil, sealNonce(s.sendCount), plain, sealAAD(s.offerID, s.sendDir))
	s.sendCount++
	return ciphertext, nil
}

// seal seals one body and returns its ciphertext and the record that carries
// it.
func (s *sealSession) seal(body *localpb.SealedBody) (ciphertext, record []byte, err error) {
	ciphertext, err = s.sealBody(body)
	if err != nil {
		return nil, nil, err
	}
	record, err = marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Sealed{Sealed: ciphertext}})
	if err != nil {
		return nil, nil, err
	}
	return ciphertext, record, nil
}

// openSealed opens one sealed body's ciphertext, advancing the receiving
// counter.
func (s *sealSession) openSealed(ciphertext []byte) (*localpb.SealedBody, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	plain, err := s.recv.Open(nil, sealNonce(s.recvCount), ciphertext, sealAAD(s.offerID, s.recvDir))
	if err != nil {
		return nil, errSealAuthentication
	}
	s.recvCount++
	body, err := unmarshalBody(plain)
	if err != nil {
		return nil, errSealedBodyMalformed
	}
	return body, nil
}

// open opens the body of one sealed record.
func (s *sealSession) open(record []byte) (*localpb.SealedBody, error) {
	rec, err := unmarshalRecord(record)
	if err != nil {
		return nil, err
	}
	ciphertext := rec.GetSealed()
	if ciphertext == nil {
		return nil, errNotSealed
	}
	return s.openSealed(ciphertext)
}
