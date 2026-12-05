package relay

import (
	"crypto/tls"
	"errors"
	"time"
)

// loadOrCreateSelfSigned returns the relay's self-signed certificate for host
// from <dir>/tls, generating and writing a new pair when no valid pair is
// kept. It returns the certificate, its notAfter and whether it generated the
// pair.
func loadOrCreateSelfSigned(dir, host string, now time.Time) (tls.Certificate, time.Time, bool, error) {
	return tls.Certificate{}, time.Time{}, false, errors.New("not implemented")
}
