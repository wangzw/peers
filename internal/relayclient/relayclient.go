// Package relayclient is the Broker's side of the relay protocol. For every
// relay entry in the Broker's configuration it keeps one record: it holds the
// relay registration there when the entry is set to register, computes the
// relay state and its detail, dials through the relay when link or pairing
// asks it to, and answers the relay's join offers by opening accept legs.
package relayclient

import (
	"crypto/x509"
	"errors"
	"fmt"
	"time"
)

// Status is one configured relay's name, canonical address, state and detail.
type Status struct {
	// Name is the entry's name.
	Name string
	// Address is the entry's canonical host:port.
	Address string
	// State is the relay's registration state.
	State State
	// Detail is the text of the latest failure or stop shown with the state.
	Detail string
}

// State is a relay's registration state.
type State uint8

// The relay states.
const (
	Registering        State = iota + 1 // "registering"
	Registered                          // "registered"
	RegistrationFailed                  // "registration failed"
	RegistrationOff                     // "registration off"
)

// String returns the state's spelling, with spaces.
func (s State) String() string {
	switch s {
	case Registering:
		return "registering"
	case Registered:
		return "registered"
	case RegistrationFailed:
		return "registration failed"
	case RegistrationOff:
		return "registration off"
	default:
		return "unknown"
	}
}

// Reason is the reason a relay operation failed; ReasonNone is used only with
// a stop after supersession.
type Reason uint8

// The failure reasons.
const (
	// ReasonNone is used only with a stop after supersession.
	ReasonNone Reason = iota
	// Unreachable means the relay could not be reached.
	Unreachable
	// CertificateUnverified means the relay's certificate could not be verified.
	CertificateUnverified
	// KeyRejected means the relay rejected the API key.
	KeyRejected
	// NoKey means the address names a relay with no configured API key.
	NoKey
	// TargetNotRegistered means the target is not registered at the relay.
	TargetNotRegistered
	// UserLimit means the relay refused because this relay user exceeded a
	// limit.
	UserLimit
	// CannotJoin means the relay cannot join the connection at this time.
	CannotJoin
)

// StopCause is why the Broker stopped using a relay; NotStopped means it is in
// use.
type StopCause uint8

// The stop causes.
const (
	// NotStopped means the relay is in normal use.
	NotStopped StopCause = iota
	// StoppedKeyRejected means the relay rejected the API key on a leg.
	StoppedKeyRejected
	// StoppedSuperseded means another registration under the same identity
	// superseded this one.
	StoppedSuperseded
)

// Error is every failure Dial returns.
type Error struct {
	// Reason is the reason the operation failed.
	Reason Reason
	// Stopped is set when the relay is not used because the Broker stopped
	// using it.
	Stopped StopCause
	// Relay is the relay's canonical host:port.
	Relay string
	// Name is the entry's name; empty for NoKey.
	Name string
	// RetryAfter is the wait the relay stated, for UserLimit.
	RetryAfter time.Duration
	// Cause is the underlying network or TLS error, if any.
	Cause error
}

// Error returns the reason text, then the relay and the cause. A certificate
// failure names the kind of failure in a fixed sentence instead of showing the
// certificate's own text. A set Stopped decides the text before Reason.
func (e *Error) Error() string {
	relay := fmt.Sprintf("relay %s (%s)", e.Name, e.Relay)

	switch e.Stopped {
	case StoppedKeyRejected:
		return fmt.Sprintf("relay rejected the API key: %s is not used until its entry in the configuration file changes or the Broker restarts", relay)
	case StoppedSuperseded:
		return fmt.Sprintf("%s is not used: its registration was superseded by another registration under the same identity; it is used again when its entry in the configuration file changes or the Broker restarts", relay)
	}

	switch e.Reason {
	case Unreachable:
		return withCause("relay unreachable: "+relay, e.Cause)
	case CertificateUnverified:
		return certificateUnverifiedText("relay certificate could not be verified: "+relay, e.Cause)
	case KeyRejected:
		return "relay rejected the API key: " + relay
	case NoKey:
		return fmt.Sprintf("no API key for the relay named in the address: %s has no entry in the configuration file", e.Relay)
	case TargetNotRegistered:
		return "target not registered at the relay: " + relay
	case UserLimit:
		msg := "relay refused: this relay user exceeded a limit: " + relay
		if e.RetryAfter > 0 {
			msg += "; retry after " + roundUpSecond(e.RetryAfter).String()
		}
		return msg
	case CannotJoin:
		return "relay cannot join the connection at this time: " + relay
	default:
		return relay
	}
}

// withCause appends cause to text when cause is not nil.
func withCause(text string, cause error) string {
	if cause == nil {
		return text
	}
	return text + ": " + cause.Error()
}

// Unwrap returns the underlying network or TLS error, so the cause stays
// reachable through errors.As and errors.Is.
func (e *Error) Unwrap() error { return e.Cause }

// certificateUnverifiedText appends a fixed sentence naming the certificate
// failure. The cause is built from the relay's certificate, whose names and
// strings the relay controls, so none of the cause's text is shown.
func certificateUnverifiedText(text string, cause error) string {
	if cause == nil {
		return text
	}
	return text + ": " + certificateProblem(cause)
}

// certificateProblem returns a fixed sentence for a failed certificate check.
func certificateProblem(cause error) string {
	if errors.Is(cause, errFingerprintMismatch) {
		return "the certificate does not match the configured fingerprint"
	}
	var hostname x509.HostnameError
	var hostnamePtr *x509.HostnameError
	if errors.As(cause, &hostname) || errors.As(cause, &hostnamePtr) {
		return "the certificate does not name this host"
	}
	var unknownAuthority x509.UnknownAuthorityError
	var unknownAuthorityPtr *x509.UnknownAuthorityError
	if errors.As(cause, &unknownAuthority) || errors.As(cause, &unknownAuthorityPtr) {
		return "the certificate is signed by an untrusted authority"
	}
	var invalid x509.CertificateInvalidError
	var invalidPtr *x509.CertificateInvalidError
	if errors.As(cause, &invalid) {
		return certificateInvalidText(invalid.Reason)
	}
	if errors.As(cause, &invalidPtr) {
		return certificateInvalidText(invalidPtr.Reason)
	}
	return "the certificate could not be verified"
}

// certificateInvalidText names the reason a certificate was rejected without
// repeating any name or detail the certificate carries.
func certificateInvalidText(reason x509.InvalidReason) string {
	switch reason {
	case x509.Expired:
		return "the certificate has expired or is not yet valid"
	case x509.CANotAuthorizedForThisName:
		return "its authority does not permit one of the certificate's names"
	case x509.UnconstrainedName:
		return "its authority's name constraints do not cover one of the certificate's names"
	case x509.CANotAuthorizedForExtKeyUsage:
		return "its authority does not permit the certificate's extended key usage"
	case x509.NotAuthorizedToSign:
		return "the certificate is not authorized to sign other certificates"
	case x509.TooManyIntermediates:
		return "the certificate chain has too many intermediates"
	case x509.IncompatibleUsage:
		return "the certificate's key usage does not permit this connection"
	case x509.NameMismatch:
		return "a certificate in the chain does not match the name of the one it issues"
	case x509.NameConstraintsWithoutSANs:
		return "the certificate's authority has name constraints but the certificate has no subject alternative names"
	case x509.NoValidChains:
		return "no valid certificate chain leads to a trusted authority"
	default:
		return "the certificate is invalid"
	}
}

// roundUpSecond rounds d up to a whole second.
func roundUpSecond(d time.Duration) time.Duration {
	if rest := d % time.Second; rest != 0 {
		return d + time.Second - rest
	}
	return d
}
