// Package relayclient is the Broker's side of relay protocol version 2. For
// every relay entry in the Broker's configuration it keeps one record: it holds
// the relay registration there when the entry is set to register, reports the
// relay's state and facts, dials through the relay when link or pairing asks it
// to, and answers the relay's dial events by accepting relayed connections.
package relayclient

import (
	"crypto/x509"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// Status is one configured relay's name, address, state, detail and facts.
type Status struct {
	// Name is the entry's name.
	Name string
	// Address is the entry's canonical host:port.
	Address string
	// Proxy is the host:port of the HTTP proxy the relay is reached through;
	// empty when the connection is direct or the proxy variable is unusable.
	Proxy string
	// State is the relay's registration state.
	State State
	// Detail is the text of the latest failure or stop shown with the state.
	Detail string
	// Stopped is why the Broker stopped using the relay; NotStopped while the
	// relay is in use.
	Stopped StopCause
	// RegisteredSince is when the current registration began; zero unless the
	// record is registered.
	RegisteredSince time.Time
	// NextAttempt is when the next registration attempt is due; zero when none
	// is scheduled.
	NextAttempt time.Time
	// RelayAsked is the wait the relay stated for the next attempt, uncapped;
	// zero when the relay stated none.
	RelayAsked time.Time
	// Capped reports whether the wait the relay asked for was capped.
	Capped bool
	// DialWaitUntil is when the record's dial wait ends; zero when none runs.
	DialWaitUntil time.Time
	// Notice is the whole sentence about a refused dial of the last hour, or
	// empty.
	Notice string
	// Facts holds the validated GET /v2/me answer for the current record, or
	// nil until one has answered.
	Facts *RelayFacts
}

// RelayFacts is the validated GET /v2/me answer for one relay record.
type RelayFacts struct {
	// Canonical is the relay's canonical host:port.
	Canonical string
	// User is the relay user of the presented key.
	User string
	// KeyID is the id of the presented key.
	KeyID string
	// Limits are the limits in force for the relay user.
	Limits relayproto.MeLimits
	// Usage is the usage of the relay user.
	Usage relayproto.MeUsage
	// AsOf is when the answer was received.
	AsOf time.Time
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
	// RelayFull means the relay is full.
	RelayFull
	// QuotaExhausted means this relay user's traffic quota is used up.
	QuotaExhausted
	// FileConnectionsFull means this Broker's relayed file-transfer
	// connections through the relay are at their cap.
	FileConnectionsFull
)

// reasonText returns the sentence that names the reason alone.
func reasonText(r Reason) string {
	switch r {
	case Unreachable:
		return "relay unreachable"
	case CertificateUnverified:
		return "relay certificate could not be verified"
	case KeyRejected:
		return "relay rejected the API key"
	case NoKey:
		return "no API key for the relay named in the address"
	case TargetNotRegistered:
		return "target not registered at the relay"
	case UserLimit:
		return "relay refused: this relay user exceeded a limit"
	case CannotJoin:
		return "relay cannot join the connection at this time"
	case RelayFull:
		return "relay is full"
	case QuotaExhausted:
		return "relay refused: this relay user's traffic quota is used up"
	default:
		return ""
	}
}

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

// KeyRefusal is the cause the relay gave for rejecting the API key; the zero
// value means none.
type KeyRefusal uint8

// The key refusals.
const (
	// KeyUnknown means the relay does not know the key.
	KeyUnknown KeyRefusal = iota + 1
	// KeyRevoked means the key was revoked.
	KeyRevoked
	// UserDisabled means the relay user of the key is disabled.
	UserDisabled
)

// Error is every failure Dial returns.
type Error struct {
	// Reason is the reason the operation failed.
	Reason Reason
	// Stopped is set when the relay is not used because the Broker stopped
	// using it.
	Stopped StopCause
	// KeyRefusal is the cause of a KeyRejected failure.
	KeyRefusal KeyRefusal
	// Relay is the canonical host:port the operation named.
	Relay string
	// Name is the entry's name; empty for NoKey.
	Name string
	// RetryAfter is the wait still to run when the failure states one.
	RetryAfter time.Duration
	// Limit is the wire limit value the failure names, or
	// dials_per_target_per_minute; LimitName gives the Broker's name.
	Limit string
	// LimitValue is the value GET /v2/me reported for that limit; zero means
	// the value is unknown.
	LimitValue int64
	// ResetsAt is when the traffic quota period ends, for QuotaExhausted.
	ResetsAt time.Time
	// DialWaitUntil is when the dial wait this failure started, or the held
	// dial ran into, ends; zero when none.
	DialWaitUntil time.Time
	// Canonical is the relay's canonical address when the client knows one that
	// differs from the entry's address.
	Canonical string
	// Code is the relay's validated error code; empty for a failure the Broker
	// detected itself.
	Code string
	// Cause is the underlying network, TLS or protocol error, if any.
	Cause error

	// sentence is the fixed text a validated protocol value contributes to
	// Error; empty when Cause supplies the text instead.
	sentence string
	// held is the number of relayed file-transfer connections the FileConnectionsFull
	// text names.
	held int
	// statedRaw is the wait the relay stated, uncapped, when it states one.
	statedRaw time.Duration
	// message is the relay's own error message, cut and cleaned for a Debug log.
	message string
	// noKeyEntry is the address of the entry that reaches Relay by another
	// spelling, for the "no API key" text; empty otherwise.
	noKeyEntry string
	// apiKeyEnv is the api_key_env of the entry whose key was refused, so the
	// remedy names the variable that holds the key.
	apiKeyEnv string
	// source is where the client's entries came from, so the texts give the
	// remedy that fits; the zero value is EntryFromConfigFile, which an *Error
	// built outside the client keeps.
	source EntrySource
	// persistDir is the session's persistence directory, when the client keeps
	// one, so a startup-option remedy names the between-sessions --dir command.
	persistDir string
}

// keyVariable returns the variable that holds the refused entry's key.
func (e *Error) keyVariable() string {
	if e.apiKeyEnv != "" {
		return e.apiKeyEnv
	}
	return config.RelayKeyVariable(e.Name)
}

// startupEnd returns the ending of a startup-option text that names a --relay
// option: the null persistence directory sentence, or the between-sessions
// peers relay command that changes or adds the stored entry.
func (e *Error) startupEnd() string {
	return startupEnding(e.persistDir, e.Name)
}

// startupEnding returns the ending of an embedded Broker's remedy text that
// names a --relay option: with no persistence directory, the sentence stating
// that a --relay option replaces the stored entries; with one, the
// between-sessions peers relay command naming the entry (or adding one when
// name is empty).
func startupEnding(persistDir, name string) string {
	if persistDir == "" {
		return replacementEnd
	}
	if name == "" {
		return "; between sessions, peers relay add <entry name> --address <host:port> --dir " + persistDir + " adds a stored entry, its key in PEERS_RELAY_API_KEY_<NAME>"
	}
	return "; between sessions, peers relay change " + name + " --dir " + persistDir + " changes the stored entry"
}

// Error returns the failure's text: the reason of REQ-relay-016, then the
// entry and relay, then the specifics of P3 §11.
func (e *Error) Error() string {
	return e.text("relay " + e.Name + " (" + relayaddr.Display(e.Relay) + ")")
}

// LimitName returns the Broker's name for the limit the failure names, the
// name Error writes; empty when Limit is empty or names no known limit.
func (e *Error) LimitName() string { return limitText(e.Limit) }

// text returns the failure's text with label, the entry and relay part; an
// empty label gives the detail text without that part.
func (e *Error) text(label string) string {
	const (
		keyStopTail   = "; this relay is not used until its entry changes, with peers relay change "
		resumeTail    = "; it is used again when its entry changes, with peers relay change "
		relaysFileEnd = " or in relays.yaml, or the Broker restarts"
	)
	startup := e.source == EntryFromStartupOption
	switch e.Stopped {
	case StoppedKeyRejected:
		if startup {
			return join("relay rejected the API key", label, keyRefusalText(e.KeyRefusal)) +
				"; this relay is not used until the session restarts with a new key in " +
				e.keyVariable() + " or a new --relay option for it" + e.startupEnd()
		}
		return join("relay rejected the API key", label, keyRefusalText(e.KeyRefusal)) + keyStopTail + e.Name + relaysFileEnd
	case StoppedSuperseded:
		if startup {
			superseded := "its registration was superseded by another registration under the same identity; it is used again when the session restarts"
			if label == "" {
				return superseded
			}
			return label + " is not used: " + superseded
		}
		superseded := "its registration was superseded by another registration under the same identity" + resumeTail + e.Name + relaysFileEnd
		if label == "" {
			return superseded
		}
		return label + " is not used: " + superseded
	}
	switch e.Reason {
	case Unreachable:
		return join("relay unreachable", label, e.extra())
	case CertificateUnverified:
		return join("relay certificate could not be verified", label, e.extra())
	case KeyRejected:
		return join("relay rejected the API key", label, keyRefusalText(e.KeyRefusal))
	case NoKey:
		if startup {
			text := "no API key for the relay named in the address: " + relayaddr.Display(e.Relay) +
				" has no --relay option in the session's MCP server configuration"
			if e.noKeyEntry != "" {
				return text + "; the relay of entry " + e.Name + " (" + relayaddr.Display(e.noKeyEntry) + ") states that its address is " + relayaddr.Display(e.Relay) + ", and the addresses must match" + e.startupEnd()
			}
			return text + "; add one, with its key in its PEERS_RELAY_API_KEY_<NAME> variable, and restart the session" + e.startupEnd()
		}
		text := "no API key for the relay named in the address: " + relayaddr.Display(e.Relay) + " has no entry in relays.yaml"
		if e.noKeyEntry != "" {
			return text + "; the relay of entry " + e.Name + " (" + relayaddr.Display(e.noKeyEntry) + ") states that its address is " + relayaddr.Display(e.Relay) + ", and the addresses must match"
		}
		return text + "; add one with peers relay add"
	case TargetNotRegistered:
		text := join("target not registered at the relay", label, "")
		if e.Canonical != "" {
			text += "; the relay states that its address is " + relayaddr.Display(e.Canonical) + ", and relay addresses must use the spelling of the relay's own address"
		}
		return text
	case UserLimit:
		text := join("relay refused: this relay user exceeded a limit", label, "")
		if limit := e.LimitName(); limit != "" {
			text += ": " + limit
			if e.LimitValue != 0 {
				text += " (" + strconv.FormatInt(e.LimitValue, 10) + ")"
			}
		}
		if e.RetryAfter > 0 {
			text += "; retry after " + roundUpSecond(e.RetryAfter).String()
		}
		return text
	case QuotaExhausted:
		return join("relay refused: this relay user's traffic quota is used up", label, "until "+formatTime(e.ResetsAt))
	case RelayFull:
		if label == "" {
			return "relay is full: carries as many connections as it allows"
		}
		return "relay is full: " + label + " carries as many connections as it allows"
	case FileConnectionsFull:
		return join("relay busy for file transfers", label,
			"this Broker holds "+strconv.Itoa(e.held)+" relayed file-transfer connections, half of its relayed connections limit")
	case CannotJoin:
		return join("relay cannot join the connection at this time", label, e.sentence)
	default:
		if text := reasonText(e.Reason); text != "" {
			return text
		}
		return label
	}
}

// extra returns the fixed sentence a validated protocol value contributes, or a
// Broker sentence chosen by the reason. It never returns the text of an
// arbitrary cause, so a relay's own bytes cannot reach an error text.
func (e *Error) extra() string {
	if e.sentence != "" {
		return e.sentence
	}
	var field *relayproto.FieldError
	if errors.As(e.Cause, &field) {
		return field.Error()
	}
	if e.Cause == nil {
		return ""
	}
	if e.Reason == CertificateUnverified {
		return "the certificate could not be verified"
	}
	return "the connection to the relay failed"
}

// join joins the non-empty parts with ": ".
func join(parts ...string) string {
	kept := parts[:0]
	for _, part := range parts {
		if part != "" {
			kept = append(kept, part)
		}
	}
	return strings.Join(kept, ": ")
}

// Unwrap returns the underlying cause, so it stays reachable through errors.As
// and errors.Is.
func (e *Error) Unwrap() error { return e.Cause }

const replacementEnd = "; a --relay option replaces every relay entry stored in the session's persistence directory"

// EntrySource says where the relay entries come from, which decides the
// remedy the texts give.
type EntrySource uint8

const (
	// EntryFromConfigFile: entries come from relays.yaml and the peers relay
	// commands; the default.
	EntryFromConfigFile EntrySource = iota
	// EntryFromStartupOption: entries of an embedded Broker, from the --relay
	// options of its MCP server configuration or, without them, from its
	// persistence directory, where only a --relay option replaces them.
	EntryFromStartupOption
)

// Purpose is a relayed connection's connection type.
type Purpose = relayproto.Purpose

const (
	// PurposeLink is a link or a pairing handshake.
	PurposeLink = relayproto.PurposeLink
	// PurposeFile is a file-transfer connection.
	PurposeFile = relayproto.PurposeFile
)

// Options configures New.
type Options struct {
	// Identity is the Broker's relay identity; required.
	Identity Identity
	// Settings supplies the configured relays and the link timings; required.
	Settings Settings
	// OnAccepted receives each accepted relayed connection and its connection
	// type; required.
	OnAccepted func(conn net.Conn, purpose Purpose)
	// RootCAs verifies relay certificates; nil means the system roots.
	RootCAs *x509.CertPool
	// Clock is the time source of every wait and time limit; nil means real time.
	Clock Clock
	// Rand is the source of wait offsets; nil means a source seeded from the
	// operating system. It is not safe for concurrent use.
	Rand *rand.Rand
	// Logger receives diagnostic logs; nil means slog.Default.
	Logger *slog.Logger
	// Version is sent as the User-Agent version; empty means peers/dev.
	Version string
	// EntrySource selects the remedy texts; the zero value keeps the
	// configuration-file texts.
	EntrySource EntrySource
	// PersistDir is the session's persistence directory; when set, a
	// startup-option remedy that names a --relay option ends by naming the
	// between-sessions peers relay command that changes the stored entry.
	PersistDir string
	// OnRegistered is called with the entry's address each time a record
	// becomes live; nil means no call.
	OnRegistered func(relay string)
	// OnAttemptWait, when set, is called with the time of each registration
	// attempt as it starts, on its own goroutine, so the hook never stalls the
	// record's loop and no probe or registration-off wait is reported.
	OnAttemptWait func(when time.Time)
	// LookupEnv reads the proxy variables; nil means os.LookupEnv. New reads
	// them once, so a change needs a process restart.
	LookupEnv func(string) (string, bool)
	// route selects how a relay address is reached; nil means the proxy
	// variables LookupEnv reads. Tests set it to force a route the
	// environment's loopback rules would otherwise bypass.
	route func(address string) proxyRoute
}

// Clock is the time source of every wait and time limit of the client, except
// the HTTP transport's own idle and response-header timeouts, which net/http
// measures in real time.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
	// AfterFunc calls f after d and returns a function that stops the timer and
	// reports whether it prevented the call.
	AfterFunc(d time.Duration, f func()) (stop func() bool)
}

// Identity is the Broker's relay identity.
type Identity interface {
	// PublicKey returns the Ed25519 identity public key.
	PublicKey() []byte
	// Fingerprint returns the identity fingerprint.
	Fingerprint() [32]byte
	// Sign signs data with the identity key.
	Sign(data []byte) []byte
}

// Settings is the configuration view the client depends on.
type Settings interface {
	// Relays returns the configured relay entries in file order.
	Relays() []config.RelayEntry
	// ReconnectMin returns the base wait between registration attempts.
	ReconnectMin() time.Duration
	// ReconnectMax returns the maximum wait between registration attempts.
	ReconnectMax() time.Duration
	// ReconnectGrace returns how long after a lost registration later attempts
	// are spaced by ReconnectMin.
	ReconnectGrace() time.Duration
	// DialTimeout returns the TCP and TLS timeout of one connection.
	DialTimeout() time.Duration
}
