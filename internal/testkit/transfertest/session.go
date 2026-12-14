package transfertest

import (
	"crypto/cipher"
	"crypto/hkdf"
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
	// aeadNonceBytes is the length of one sealed body's AEAD nonce.
	aeadNonceBytes = 12
	// connectionNonceBytes is the length of a Start or Ready nonce.
	connectionNonceBytes = 16
	// directionSenderToReceiver is the direction byte of the sender's key.
	directionSenderToReceiver byte = 0x01
	// directionReceiverToSender is the direction byte of the receiver's key.
	directionReceiverToSender byte = 0x02
)

// sealInfoPrefix prefixes the HKDF info of a direction's key.
var sealInfoPrefix = []byte("peers-file v1")

var (
	// errBadOfferID reports an offer id that is not a canonical lowercase UUID.
	errBadOfferID = errors.New("transfertest: the offer id is not a canonical lowercase UUID")
	// errSealedAuthentication reports a sealed body that does not authenticate.
	errSealedAuthentication = errors.New("transfertest: a sealed body does not authenticate")
	// errNotSealed reports a record that carries no sealed body.
	errNotSealed = errors.New("transfertest: the record carries no sealed body")
)

// Session seals and opens the bodies of one file-transfer connection, as
// design-sdk-transfer.md "Keys and Sealing" states. It holds one direction's
// key for each side and the counter of bodies sealed or opened in each
// direction.
type Session struct {
	offerID [16]byte
	sendDir byte
	recvDir byte
	send    cipher.AEAD
	recv    cipher.AEAD

	// mu guards the two counters, so concurrent seals take distinct nonces and
	// an opened body advances the receiving counter exactly once.
	mu        sync.Mutex
	sendCount uint64
	recvCount uint64
}

// NewSession builds the sealing session of one connection from own's key pair,
// the other side's public key, the offer id and the connection's Start and
// Ready nonces. sender is true on the sending side.
func NewSession(own Keys, otherPublic []byte, offerID string, startNonce, readyNonce []byte, sender bool) (*Session, error) {
	id, err := offerIDBytes(offerID)
	if err != nil {
		return nil, err
	}
	if len(startNonce) != connectionNonceBytes || len(readyNonce) != connectionNonceBytes {
		return nil, fmt.Errorf("transfertest: the Start and Ready nonces are %d and %d bytes, want %d each", len(startNonce), len(readyNonce), connectionNonceBytes)
	}
	secret, err := sharedSecret(own, otherPublic)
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
	return &Session{offerID: id, sendDir: sendDir, recvDir: recvDir, send: send, recv: recv}, nil
}

// offerIDBytes decodes a canonical lowercase UUID to its 16 bytes.
func offerIDBytes(id string) ([16]byte, error) {
	var out [16]byte
	if len(id) != 36 {
		return out, errBadOfferID
	}
	raw := make([]byte, 0, 32)
	for i := 0; i < len(id); i++ {
		c := id[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return out, errBadOfferID
			}
			continue
		}
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return out, errBadOfferID
		}
		raw = append(raw, c)
	}
	if _, err := hex.Decode(out[:], raw); err != nil {
		return out, errBadOfferID
	}
	return out, nil
}

// deriveSealKey derives one connection's key for one direction from the shared
// secret, the offer id and the connection's nonces.
func deriveSealKey(secret []byte, offerID [16]byte, startNonce, readyNonce []byte, direction byte) ([]byte, error) {
	if len(startNonce) != connectionNonceBytes || len(readyNonce) != connectionNonceBytes {
		return nil, fmt.Errorf("transfertest: the Start and Ready nonces are %d and %d bytes, want %d each", len(startNonce), len(readyNonce), connectionNonceBytes)
	}
	salt := make([]byte, 0, 16+connectionNonceBytes+connectionNonceBytes)
	salt = append(salt, offerID[:]...)
	salt = append(salt, startNonce...)
	salt = append(salt, readyNonce...)
	info := make([]byte, 0, len(sealInfoPrefix)+1)
	info = append(info, sealInfoPrefix...)
	info = append(info, direction)
	return hkdf.Key(sha256.New, secret, salt, string(info), sealKeyBytes)
}

// sealNonce returns the 12-byte big-endian nonce of one sealed body.
func sealNonce(counter uint64) []byte {
	var nonce [aeadNonceBytes]byte
	binary.BigEndian.PutUint64(nonce[aeadNonceBytes-8:], counter)
	return nonce[:]
}

// sealAAD returns the associated data of one direction's sealed bodies.
func sealAAD(offerID [16]byte, direction byte) []byte {
	aad := make([]byte, 0, 17)
	aad = append(aad, offerID[:]...)
	aad = append(aad, direction)
	return aad
}

// sealBody seals one sealed body and returns its ciphertext, advancing the
// sending counter.
func (s *Session) sealBody(b *localpb.SealedBody) ([]byte, error) {
	plain, err := marshalBody(b)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ciphertext := s.send.Seal(nil, sealNonce(s.sendCount), plain, sealAAD(s.offerID, s.sendDir))
	s.sendCount++
	return ciphertext, nil
}

// Seal seals b and returns the serialized TransferRecord that carries it,
// advancing the sending counter.
func (s *Session) Seal(b *localpb.SealedBody) ([]byte, error) {
	ciphertext, err := s.sealBody(b)
	if err != nil {
		return nil, err
	}
	return marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Sealed{Sealed: ciphertext}})
}

// SealPlaintext seals arbitrary bytes as the next sealed record of this
// direction and returns the serialized TransferRecord that carries it,
// advancing the sending counter. It writes no SealedBody wrapper, so the peer
// opens whatever bytes it was given.
func (s *Session) SealPlaintext(plaintext []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ciphertext := s.send.Seal(nil, sealNonce(s.sendCount), plaintext, sealAAD(s.offerID, s.sendDir))
	s.sendCount++
	return marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Sealed{Sealed: ciphertext}})
}

// openSealed opens one sealed ciphertext, advancing the receiving counter only
// when the body authenticates.
func (s *Session) openSealed(ciphertext []byte) (*localpb.SealedBody, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	plain, err := s.recv.Open(nil, sealNonce(s.recvCount), ciphertext, sealAAD(s.offerID, s.recvDir))
	if err != nil {
		return nil, errSealedAuthentication
	}
	s.recvCount++
	return unmarshalBody(plain)
}

// Open opens the sealed body of record, which must be a serialized
// TransferRecord{sealed}.
func (s *Session) Open(record []byte) (*localpb.SealedBody, error) {
	rec, err := decodeRecord(record)
	if err != nil {
		return nil, err
	}
	ciphertext := rec.GetSealed()
	if ciphertext == nil {
		return nil, errNotSealed
	}
	return s.openSealed(ciphertext)
}
