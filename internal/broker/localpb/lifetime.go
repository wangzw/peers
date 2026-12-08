package localpb

import (
	"errors"
	"time"
)

// Pairing key lifetime bounds. Both front ends and the Broker use these values
// so a chosen validity is judged the same everywhere.
const (
	// DefaultPairingKeyLifetime is the validity of a one-time pairing key when
	// none is chosen.
	DefaultPairingKeyLifetime = 10 * time.Minute
	// MaxPairingKeyLifetime is the longest validity a one-time pairing key may
	// be given.
	MaxPairingKeyLifetime = 24 * time.Hour
	// PairingKeyLifetimeRule states the accepted lifetime in words.
	PairingKeyLifetimeRule = "a duration greater than 0 and at most 24h, such as 30m, 2h or 24h"
)

// ValidPairingKeyLifetime reports whether d is an accepted key lifetime: greater
// than zero and at most MaxPairingKeyLifetime.
func ValidPairingKeyLifetime(d time.Duration) bool {
	return d > 0 && d <= MaxPairingKeyLifetime
}

// ParsePairingKeyLifetime parses s as a Go duration and checks the lifetime
// bounds. Any failure returns an error whose text says what is wanted.
func ParsePairingKeyLifetime(s string) (time.Duration, error) {
	d, err := time.ParseDuration(s)
	if err != nil || !ValidPairingKeyLifetime(d) {
		return 0, errors.New("want " + PairingKeyLifetimeRule)
	}
	return d, nil
}
