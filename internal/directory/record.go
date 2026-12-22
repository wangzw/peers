package directory

import (
	"bytes"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory/directorypb"
	"github.com/wangzw/peers/internal/pairing"
)

// Errors returned by record signing and parsing, matched with errors.Is.
var (
	errBadSignature   = errors.New("bad signature")
	errMalformed      = errors.New("malformed record")
	errRecordTooLarge = fmt.Errorf("%w: raw exceeds %d bytes", errMalformed, maxRecordRaw)
)

// checkError is one failed check of a record body. It carries the sentinel the
// directory's record path reports and the reason text a card text check names.
type checkError struct {
	sentinel error
	reason   string
}

func (e *checkError) Error() string { return e.reason }
func (e *checkError) Unwrap() error { return e.sentinel }

func recordCheckErr(sentinel error, format string, args ...any) error {
	return &checkError{sentinel: sentinel, reason: fmt.Sprintf(format, args...)}
}

// recordPathError reduces a body check failure to the value the directory's
// record path has always returned.
func recordPathError(err error) error {
	if err == nil {
		return nil
	}
	var ce *checkError
	if errors.As(err, &ce) {
		return ce.sentinel
	}
	return err
}

const maxRecordRaw = 64 << 10

const maxRecordObjectLen = 4 << 10

func signRecord(body *directorypb.RecordBody, sign func([]byte) []byte) (*storedRecord, error) {
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("cannot marshal the record body: %w", err)
	}
	if len(raw) > maxRecordRaw {
		return nil, errRecordTooLarge
	}
	sig := sign(raw)
	if len(sig) == 0 {
		return nil, ErrNoIdentity
	}
	rec, err := parseRecord(&directorypb.Record{Raw: raw, Signature: sig})
	if err != nil {
		return nil, err
	}
	return rec, nil
}

func parseRecord(r *directorypb.Record) (*storedRecord, error) {
	raw, sig := r.GetRaw(), r.GetSignature()
	body, fp, err := checkRecord(raw, sig, raw)
	if err != nil {
		return nil, recordPathError(err)
	}
	return &storedRecord{
		id: recordID{
			publisher: fp,
			kind:      body.GetKind(),
			object:    body.GetObject(),
		},
		raw:     append([]byte(nil), raw...),
		sig:     append([]byte(nil), sig...),
		body:    body,
		version: body.GetVersion(),
		expires: body.GetExpires().AsTime(),
	}, nil
}

// checkRecord decodes raw, verifies sig over signed (raw alone for a directory
// record, the card signing context followed by raw for a card text), and
// applies the record body checks. The directory path and ParseCard share it and
// differ only in what the signature covers.
func checkRecord(raw, sig, signed []byte) (*directorypb.RecordBody, pairing.Fingerprint, error) {
	if len(raw) == 0 {
		return nil, pairing.Fingerprint{}, recordCheckErr(errMalformed, "raw bytes are empty")
	}
	if len(sig) == 0 {
		return nil, pairing.Fingerprint{}, recordCheckErr(errMalformed, "signature is empty")
	}
	if len(raw) > maxRecordRaw {
		return nil, pairing.Fingerprint{}, recordCheckErr(errRecordTooLarge, "raw exceeds %d bytes", maxRecordRaw)
	}

	var body directorypb.RecordBody
	if err := proto.Unmarshal(raw, &body); err != nil {
		return nil, pairing.Fingerprint{}, recordCheckErr(errMalformed, "raw bytes do not decode as a record body: %v", err)
	}

	pub := body.GetPublicKey()
	if len(pub) != 32 {
		return nil, pairing.Fingerprint{}, recordCheckErr(errMalformed, "public key is not 32 bytes")
	}
	if !pairing.Verify(pub, signed, sig) {
		return nil, pairing.Fingerprint{}, recordCheckErr(errBadSignature, "signature does not verify")
	}

	fp := pairing.FingerprintOf(pub)
	publisher := body.GetPublisher()
	if len(publisher) != 32 || !bytes.Equal(publisher, fp[:]) {
		return nil, pairing.Fingerprint{}, recordCheckErr(errBadSignature, "publisher is not the fingerprint of the public key")
	}

	if card, ok := body.Payload.(*directorypb.RecordBody_BrokerCard); ok {
		if countDirectAddrs(card.BrokerCard) > config.MaxDirectAdvertised ||
			countRelayAddrs(card.BrokerCard) > config.MaxRelayAdvertised {
			return nil, pairing.Fingerprint{}, &cardOverCapError{publisher: fp}
		}
	}

	kind := body.GetKind()
	if kind == directorypb.RecordKind_RECORD_KIND_UNSPECIFIED {
		return nil, pairing.Fingerprint{}, recordCheckErr(errMalformed, "record kind is not specified")
	}
	switch p := body.Payload.(type) {
	case *directorypb.RecordBody_BrokerCard:
		if kind != directorypb.RecordKind_RECORD_KIND_BROKER_CARD {
			return nil, pairing.Fingerprint{}, recordCheckErr(errMalformed, "record kind does not match the broker card payload")
		}
		if body.GetObject() != "" {
			return nil, pairing.Fingerprint{}, recordCheckErr(errMalformed, "card object name is not empty")
		}
		if !validCardAlias(p.BrokerCard.GetAlias()) {
			return nil, pairing.Fingerprint{}, recordCheckErr(errMalformed, "card alias does not meet the alias rules")
		}
	case *directorypb.RecordBody_TopicAnnouncement:
		name := p.TopicAnnouncement.GetName()
		if kind != directorypb.RecordKind_RECORD_KIND_TOPIC_ANNOUNCEMENT ||
			name == "" || body.GetObject() != name {
			return nil, pairing.Fingerprint{}, recordCheckErr(errMalformed, "record kind or object does not match the topic announcement payload")
		}
	case *directorypb.RecordBody_Revocation:
		if p.Revocation.GetRevokedKind() != kind {
			return nil, pairing.Fingerprint{}, recordCheckErr(errMalformed, "record kind does not match the revocation payload")
		}
	case nil:
		// A nil payload is accepted so that a record this version does not
		// understand still propagates.
	default:
		return nil, pairing.Fingerprint{}, recordCheckErr(errMalformed, "record payload is not recognized")
	}

	if body.GetExpires() == nil {
		return nil, pairing.Fingerprint{}, recordCheckErr(errMalformed, "record expiry is missing")
	}

	return &body, fp, nil
}

func validCardAlias(s string) bool {
	if len(s) == 0 || len(s) > config.AliasMaxLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case 'A' <= c && c <= 'Z', 'a' <= c && c <= 'z', '0' <= c && c <= '9',
			c == '.', c == '-', c == '_':
		default:
			return false
		}
	}
	return true
}

func countDirectAddrs(card *directorypb.BrokerCard) int {
	n := 0
	for _, a := range card.GetAddresses() {
		if a.GetKind() == config.AdvertisedKindDirect {
			n++
		}
	}
	return n
}

func countRelayAddrs(card *directorypb.BrokerCard) int {
	n := 0
	for _, a := range card.GetAddresses() {
		if a.GetKind() == config.AdvertisedKindRelay {
			n++
		}
	}
	return n
}

// knownAddrs returns the card's legally spelled direct and relay items in card
// order, a relay item in canonical spelling. Items of any other kind and items
// that are not legally spelled are left out.
func knownAddrs(card *directorypb.BrokerCard) []config.AdvertisedAddr {
	if card == nil {
		return nil
	}
	var addrs []config.AdvertisedAddr
	for _, a := range card.GetAddresses() {
		switch a.GetKind() {
		case config.AdvertisedKindDirect:
			if validDirectAddr(a.GetAddr()) {
				addrs = append(addrs, config.AdvertisedAddr{Kind: config.AdvertisedKindDirect, Addr: a.GetAddr()})
			}
		case config.AdvertisedKindRelay:
			if canonical, _, ok := recognizeRelay(a.GetAddr()); ok {
				addrs = append(addrs, config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: canonical})
			}
		}
	}
	return addrs
}

func (r *storedRecord) recordVersion() *directorypb.RecordVersion {
	return &directorypb.RecordVersion{Id: r.id.toProto(), Version: r.version}
}

func (r *storedRecord) wire() *directorypb.Record {
	return &directorypb.Record{Raw: r.raw, Signature: r.sig}
}

func (r *storedRecord) isRevocation() bool {
	if r == nil || r.body == nil {
		return false
	}
	_, ok := r.body.Payload.(*directorypb.RecordBody_Revocation)
	return ok
}

func idFromProto(id *directorypb.RecordId) (recordID, bool) {
	pub := id.GetPublisher()
	if len(pub) != 32 || len(id.GetObject()) > maxRecordObjectLen {
		return recordID{}, false
	}
	var publisher Fingerprint
	copy(publisher[:], pub)
	return recordID{
		publisher: publisher,
		kind:      id.GetKind(),
		object:    id.GetObject(),
	}, true
}

func (id recordID) toProto() *directorypb.RecordId {
	return &directorypb.RecordId{
		Publisher: id.publisher[:],
		Kind:      id.kind,
		Object:    id.object,
	}
}
