package directory

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory/directorypb"
	"github.com/wangzw/peers/internal/pairing"
)

const cardPrefix = "pcard1."

// cardSigningContext is the context a card text's signature covers before the
// record's raw bytes. The leading zero byte is a protobuf tag of field number
// 0, which no decoder accepts, so the signed bytes fail record decoding.
const cardSigningContext = "\x00peers card exchange v1"

// ExportCard returns the card text of the Broker with identity id, alias and
// addresses: a card record body with version now in milliseconds and expiry now
// plus 7 days, signed under the card signing context, neither stored nor counted
// as issued.
func ExportCard(id Identity, alias string, addresses []config.AdvertisedAddr, now time.Time) (string, error) {
	if id == nil {
		return "", ErrNoIdentity
	}
	fp := id.Fingerprint()
	body := &directorypb.RecordBody{
		Publisher: append([]byte(nil), fp[:]...),
		PublicKey: id.PublicKey(),
		Kind:      directorypb.RecordKind_RECORD_KIND_BROKER_CARD,
		Version:   cardVersion(now),
		Expires:   timestamppb.New(now.Add(recordTTL)),
		Payload: &directorypb.RecordBody_BrokerCard{BrokerCard: &directorypb.BrokerCard{
			Alias:     alias,
			Addresses: cardProtoAddrs(CardAddrsWithinCaps(addresses)),
		}},
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(body)
	if err != nil {
		return "", fmt.Errorf("cannot marshal the card record body: %w", err)
	}
	if len(raw) > maxRecordRaw {
		return "", errRecordTooLarge
	}
	signed := make([]byte, 0, len(cardSigningContext)+len(raw))
	signed = append(signed, cardSigningContext...)
	signed = append(signed, raw...)
	sig := id.Sign(signed)
	if len(sig) == 0 {
		return "", ErrNoIdentity
	}
	return cardPrefix + base64.RawURLEncoding.EncodeToString(raw) + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func cardVersion(now time.Time) uint64 {
	if ms := now.UnixMilli(); ms > 0 {
		return uint64(ms)
	}
	return 0
}

// ParseCard decodes and verifies a card text: the signature under the card
// signing context, then the checks Accepting a Record makes for a card except
// the version and the expiry; the error names the reason.
func ParseCard(text string) (pairing.CardInfo, error) {
	if !strings.HasPrefix(text, cardPrefix) {
		return pairing.CardInfo{}, errors.New("invalid card: prefix is not pcard1")
	}
	parts := strings.Split(text, ".")
	if len(parts) != 3 {
		return pairing.CardInfo{}, fmt.Errorf("invalid card: expected 3 parts, got %d", len(parts))
	}
	enc := base64.RawURLEncoding.Strict()
	raw, err := enc.DecodeString(parts[1])
	if err != nil {
		return pairing.CardInfo{}, fmt.Errorf("invalid card: raw bytes are not valid base64url: %w", err)
	}
	sig, err := enc.DecodeString(parts[2])
	if err != nil {
		return pairing.CardInfo{}, fmt.Errorf("invalid card: signature is not valid base64url: %w", err)
	}
	signed := make([]byte, 0, len(cardSigningContext)+len(raw))
	signed = append(signed, cardSigningContext...)
	signed = append(signed, raw...)
	body, fp, err := checkRecord(raw, sig, signed)
	if err != nil {
		return pairing.CardInfo{}, fmt.Errorf("invalid card: %w", err)
	}
	if body.GetKind() != directorypb.RecordKind_RECORD_KIND_BROKER_CARD {
		return pairing.CardInfo{}, fmt.Errorf("invalid card: record kind %s is not broker card", body.GetKind())
	}
	card := body.GetBrokerCard()
	if card == nil {
		return pairing.CardInfo{}, errors.New("invalid card: payload is not a broker card")
	}
	return pairing.CardInfo{
		Fingerprint: fp,
		PublicKey:   append([]byte(nil), body.GetPublicKey()...),
		Alias:       card.GetAlias(),
		Addresses:   knownAddrs(card),
	}, nil
}
