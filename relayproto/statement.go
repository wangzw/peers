package relayproto

import (
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"math/big"
)

var (
	errPublicKeyLength    = errors.New("relayproto: public key is not 32 bytes")
	errPublicKeyCanonical = errors.New("relayproto: public key is not a canonically encoded point")
	errPublicKeyPoint     = errors.New("relayproto: public key is not a point of Ed25519")
	errPublicKeyOrder     = errors.New("relayproto: public key is of small order")

	// fieldP is 2^255 - 19, the prime of the Ed25519 field.
	fieldP = func() *big.Int {
		p := new(big.Int).Lsh(big.NewInt(1), 255)
		return p.Sub(p, big.NewInt(19))
	}()
	// curveD is the curve constant -121665/121666 modulo fieldP.
	curveD = func() *big.Int {
		d := new(big.Int).Mul(big.NewInt(-121665), new(big.Int).ModInverse(big.NewInt(121666), fieldP))
		return d.Mod(d, fieldP)
	}()
	// sqrtM1 is a square root of -1 modulo fieldP.
	sqrtM1 = func() *big.Int {
		e := new(big.Int).Sub(fieldP, big.NewInt(1))
		e.Rsh(e, 2)
		return new(big.Int).Exp(big.NewInt(2), e, fieldP)
	}()
)

// RegistrationStatement returns the bytes a Broker signs with its Ed25519
// identity key to register: the label "peers relay register v2", a zero byte,
// the 32-byte nonce, the canonical address, a zero byte and the rendezvous id.
func RegistrationStatement(nonce []byte, canonical, rendezvousID string) []byte {
	const label = "peers relay register v2"
	out := make([]byte, 0, len(label)+1+len(nonce)+len(canonical)+1+len(rendezvousID))
	out = append(out, label...)
	out = append(out, 0)
	out = append(out, nonce...)
	out = append(out, canonical...)
	out = append(out, 0)
	return append(out, rendezvousID...)
}

// Fingerprint returns the SHA-256 of the DER SubjectPublicKeyInfo of an
// Ed25519 public key, the 32-byte fingerprint a rendezvous id is derived from.
func Fingerprint(publicKey ed25519.PublicKey) [32]byte {
	h := sha256.New()
	_, _ = h.Write([]byte{0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00})
	_, _ = h.Write(publicKey)
	var out [32]byte
	h.Sum(out[:0])
	return out
}

// CheckPublicKey reports whether b is the 32-byte canonical encoding of a point
// of Ed25519 whose order does not divide 8. The error names the defect and
// never the bytes.
func CheckPublicKey(b []byte) error {
	if len(b) != ed25519.PublicKeySize {
		return errPublicKeyLength
	}
	var enc [32]byte
	copy(enc[:], b)
	sign := enc[31] >> 7
	enc[31] &= 0x7f
	y := littleEndianInt(enc[:])
	if y.Cmp(fieldP) >= 0 {
		return errPublicKeyCanonical
	}

	y2 := new(big.Int).Mul(y, y)
	y2.Mod(y2, fieldP)
	u := new(big.Int).Sub(y2, big.NewInt(1))
	u.Mod(u, fieldP)
	v := new(big.Int).Mul(curveD, y2)
	v.Add(v, big.NewInt(1))
	v.Mod(v, fieldP)
	invV := new(big.Int).ModInverse(v, fieldP)
	if invV == nil {
		return errPublicKeyPoint
	}
	x2 := new(big.Int).Mul(u, invV)
	x2.Mod(x2, fieldP)
	x := sqrtModP(x2)
	if x == nil {
		return errPublicKeyPoint
	}
	if x.Sign() == 0 && sign != 0 {
		return errPublicKeyCanonical
	}
	if x.Bit(0) != uint(sign) {
		x.Sub(fieldP, x)
	}
	if isSmallOrder(x, y) {
		return errPublicKeyOrder
	}
	return nil
}

// sqrtModP returns a square root of a modulo fieldP, or nil when a has none.
func sqrtModP(a *big.Int) *big.Int {
	e := new(big.Int).Add(fieldP, big.NewInt(3))
	e.Rsh(e, 3)
	x := new(big.Int).Exp(a, e, fieldP)
	if squareEquals(x, a) {
		return x
	}
	x.Mul(x, sqrtM1)
	x.Mod(x, fieldP)
	if squareEquals(x, a) {
		return x
	}
	return nil
}

// squareEquals reports whether x squared is a modulo fieldP.
func squareEquals(x, a *big.Int) bool {
	s := new(big.Int).Mul(x, x)
	s.Mod(s, fieldP)
	return s.Cmp(a) == 0
}

// littleEndianInt returns the integer whose little-endian encoding is b.
func littleEndianInt(b []byte) *big.Int {
	reversed := make([]byte, len(b))
	for i := range b {
		reversed[len(b)-1-i] = b[i]
	}
	return new(big.Int).SetBytes(reversed)
}

// edwardsPoint is an affine point of the Ed25519 curve.
type edwardsPoint struct {
	x, y *big.Int
}

// isSmallOrder reports whether the point is one of the eight points whose order
// divides 8.
func isSmallOrder(x, y *big.Int) bool {
	p := edwardsPoint{x: x, y: y}
	for i := 0; i < 3; i++ {
		p = addPoints(p, p)
	}
	return p.x.Sign() == 0 && p.y.Cmp(big.NewInt(1)) == 0
}

// addPoints returns the sum of two Ed25519 points.
func addPoints(a, b edwardsPoint) edwardsPoint {
	t := new(big.Int).Mul(a.x, b.x)
	t.Mul(t, a.y)
	t.Mul(t, b.y)
	t.Mul(t, curveD)
	t.Mod(t, fieldP)

	xNum := new(big.Int).Mul(a.x, b.y)
	xNum.Add(xNum, new(big.Int).Mul(b.x, a.y))
	xNum.Mod(xNum, fieldP)
	xDen := new(big.Int).Add(big.NewInt(1), t)
	xDen.Mod(xDen, fieldP)
	x := new(big.Int).Mul(xNum, new(big.Int).ModInverse(xDen, fieldP))
	x.Mod(x, fieldP)

	yNum := new(big.Int).Mul(a.y, b.y)
	yNum.Add(yNum, new(big.Int).Mul(a.x, b.x))
	yNum.Mod(yNum, fieldP)
	yDen := new(big.Int).Sub(big.NewInt(1), t)
	yDen.Mod(yDen, fieldP)
	y := new(big.Int).Mul(yNum, new(big.Int).ModInverse(yDen, fieldP))
	y.Mod(y, fieldP)
	return edwardsPoint{x: x, y: y}
}
