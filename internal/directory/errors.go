package directory

import (
	"errors"
	"fmt"

	"github.com/wangzw/peers/internal/config"
)

// cardOverCapError reports a validly signed card whose advertised address list
// holds more than config.MaxDirectAdvertised direct items or more than
// config.MaxRelayAdvertised relay items. It carries the publisher so the audit
// event can name the publisher rather than the link peer that passed the card
// on.
type cardOverCapError struct {
	publisher Fingerprint
}

func (e *cardOverCapError) Error() string {
	return fmt.Sprintf("card advertised address list exceeds %d direct or %d relay items",
		config.MaxDirectAdvertised, config.MaxRelayAdvertised)
}

// Sentinel errors. Callers match them with errors.Is.
var (
	// ErrNotPublic is returned by DeclarePublicTopic when the Broker is not
	// public.
	ErrNotPublic = errors.New("the Broker is not public; set broker.public to true first")
	// ErrQuotaExceeded is returned when a publisher's live, unrevoked public
	// topic declarations reach directory.max_topics_per_publisher.
	ErrQuotaExceeded = errors.New("public topic quota exceeded")
	// ErrInvalidTopic is returned when a public topic name is empty.
	ErrInvalidTopic = errors.New("invalid topic name")
	// ErrInvalidDescription is returned when a public topic description is
	// longer than 256 bytes, is not valid UTF-8 or contains control
	// characters.
	ErrInvalidDescription = errors.New("invalid public topic description")
	// ErrClosed is returned when the Directory is used after Close.
	ErrClosed = errors.New("the directory is closed")
	// ErrNoIdentity is returned when no local identity is available.
	ErrNoIdentity = errors.New("no local identity is available")
)
