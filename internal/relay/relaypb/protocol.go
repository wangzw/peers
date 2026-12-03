// Package relaypb defines the relay protocol messages and their wire format.
package relaypb

import (
	"encoding/binary"
	"errors"
	"io"

	"google.golang.org/protobuf/proto"
)

// ALPN is the TLS ALPN protocol name the relay protocol uses.
const ALPN = "peers-relay/1"

// ProtocolVersion is the protocol_version a client sends in ClientHello.
const ProtocolVersion uint32 = 1

// MaxFrameSize is the largest frame body the codec accepts, in bytes.
const MaxFrameSize = 16 << 10

// ExporterLabel is the TLS exporter label of the registration statement's keying material.
const ExporterLabel = "EXPORTER-peers-relay-register"

// ExporterLength is the number of exported bytes the registration statement carries.
const ExporterLength = 32

// ErrFrameTooLarge reports a frame body larger than MaxFrameSize.
var ErrFrameTooLarge = errors.New("relaypb: frame body exceeds the size limit")

// WriteFrame writes m to w as a 4-byte big-endian length followed by the body,
// in one Write call. It returns ErrFrameTooLarge, writing nothing, when the
// encoded body exceeds MaxFrameSize, and is not safe for concurrent use.
func WriteFrame(w io.Writer, m proto.Message) error {
	body, err := proto.Marshal(m)
	if err != nil {
		return err
	}
	if len(body) > MaxFrameSize {
		return ErrFrameTooLarge
	}
	frame := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(frame, uint32(len(body)))
	copy(frame[4:], body)
	n, err := w.Write(frame)
	if err != nil {
		return err
	}
	if n != len(frame) {
		return io.ErrShortWrite
	}
	return nil
}

// ReadFrame reads one frame from r into m, reading exactly the header and body
// and no further byte. A stated length over MaxFrameSize returns
// ErrFrameTooLarge without reading the body; a short read returns io.EOF before
// a frame and io.ErrUnexpectedEOF inside one; an invalid body returns the
// decoding error. A zero-length frame decodes as an empty message. It is not
// safe for concurrent use.
func ReadFrame(r io.Reader, m proto.Message) error {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return err
	}
	n := binary.BigEndian.Uint32(header[:])
	if n > MaxFrameSize {
		return ErrFrameTooLarge
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		if errors.Is(err, io.EOF) {
			return io.ErrUnexpectedEOF
		}
		return err
	}
	return proto.Unmarshal(body, m)
}

// RegistrationStatement returns the bytes a Broker signs to register under
// rendezvousID: the fixed prefix, a zero byte, the exported keying material,
// the relay address, another zero byte and the rendezvous id. It copies its
// inputs without checking their lengths.
func RegistrationStatement(exported []byte, relayAddress, rendezvousID string) []byte {
	const prefix = "peers relay register v1"
	statement := make([]byte, 0, len(prefix)+1+len(exported)+len(relayAddress)+1+len(rendezvousID))
	statement = append(statement, prefix...)
	statement = append(statement, 0)
	statement = append(statement, exported...)
	statement = append(statement, relayAddress...)
	statement = append(statement, 0)
	statement = append(statement, rendezvousID...)
	return statement
}
