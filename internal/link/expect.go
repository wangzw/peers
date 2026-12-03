package link

import "fmt"

// identityCheck reports whether the fingerprint an endpoint presents is
// acceptable; nil means no expectation.
type identityCheck func(presented Fingerprint) bool

// identityMismatchError is the handshake error when the endpoint fails the
// check.
type identityMismatchError struct{ Presented Fingerprint }

func (e *identityMismatchError) Error() string {
	return fmt.Sprintf("the endpoint presented fingerprint %s, which is not an expected identity", e.Presented)
}
