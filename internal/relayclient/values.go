package relayclient

import (
	"errors"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

const (
	// relayBodyLimit is the largest refusal body a relay may send. The client
	// reads one byte more so it can tell an oversize body from a full one.
	relayBodyLimit = 16 << 10
	// statedWaitCap is the longest wait the Broker honours from a relay.
	statedWaitCap = 10 * time.Minute
	// limitDialsPerTargetPerMinute is the limit name dial_rate_limited carries.
	limitDialsPerTargetPerMinute = "dials_per_target_per_minute"
	// maxLoggedMessageBytes is the longest relay message a run-log line shows.
	maxLoggedMessageBytes = 256
)

// failureFromAnswer maps a relay answer that is not a success to an *Error.
// body is the answer's body, at most relayBodyLimit+1 bytes; facts is the
// record's latest GET /v2/me answer, nil when none has answered.
func failureFromAnswer(entry config.RelayEntry, status int, body []byte, facts *RelayFacts) *Error {
	if status >= 300 && status < 400 {
		return protocolError(entry, "redirect")
	}
	if len(body) > relayBodyLimit {
		return protocolError(entry, "body")
	}
	decoded, err := relayproto.DecodeErrorBody(body)
	if err != nil {
		var field *relayproto.FieldError
		if errors.As(err, &field) {
			return protocolError(entry, field.Field)
		}
		return protocolError(entry, "body")
	}
	obj := decoded.Error
	if obj.Code.Status() == 0 {
		return protocolError(entry, string(obj.Code))
	}
	if obj.Code.Status() != status {
		return protocolError(entry, "status "+strconv.Itoa(status))
	}
	return refusalError(entry, obj, facts)
}

// protocolError returns the error of an answer that fails P1 §2's checks. It
// names the field, code, redirect or status that failed, never the content.
func protocolError(entry config.RelayEntry, field string) *Error {
	return &Error{
		Reason: Unreachable,
		Name:   entry.Name,
		Relay:  entry.Address,
		Cause:  &relayproto.FieldError{Field: field},
	}
}

// refusalError maps a decoded relay error object to an *Error, given the
// record's latest relay facts.
func refusalError(entry config.RelayEntry, obj relayproto.ErrorObject, facts *RelayFacts) *Error {
	e := &Error{
		Name:       entry.Name,
		Relay:      entry.Address,
		apiKeyEnv:  entry.APIKeyEnv,
		Code:       string(obj.Code),
		RetryAfter: retryWait(obj),
		statedRaw:  rawStatedWait(obj),
		message:    logMessage(obj.Message),
	}
	if facts != nil && facts.Canonical != "" && facts.Canonical != entry.Address {
		e.Canonical = facts.Canonical
	}
	switch obj.Code {
	case relayproto.CodeKeyUnknown, relayproto.CodeKeyRevoked, relayproto.CodeUserDisabled:
		e.Reason = KeyRejected
		e.KeyRefusal = keyRefusalFor(obj.Code)
	case relayproto.CodeUserLimit:
		e.Reason = UserLimit
		e.Limit = string(obj.Limit)
		e.LimitValue = limitValue(obj.Limit, facts)
	case relayproto.CodeDialRateLimited:
		e.Reason = UserLimit
		e.Limit = limitDialsPerTargetPerMinute
		if facts != nil {
			e.LimitValue = facts.Limits.DialsPerTargetPerMinute
		}
	case relayproto.CodeQuotaExhausted:
		e.Reason = QuotaExhausted
		if obj.ResetsAt != nil {
			e.ResetsAt = *obj.ResetsAt
		}
	case relayproto.CodeRateLimited:
		e.Reason = Unreachable
		e.sentence = "the relay is rate limiting this key"
	case relayproto.CodeRelayFull:
		e.Reason = RelayFull
	case relayproto.CodeTargetNotRegistered:
		e.Reason = TargetNotRegistered
	case relayproto.CodeTargetUnavailable:
		e.Reason = CannotJoin
		e.sentence = targetUnavailableText(obj.Cause)
	case relayproto.CodeTokenExpired:
		e.Reason = CannotJoin
		e.sentence = "the data connection started too late"
	case relayproto.CodeTokenUsed:
		e.Reason = CannotJoin
		e.sentence = "the data connection was already taken"
	case relayproto.CodePairTimeout:
		e.Reason = CannotJoin
		e.sentence = "the other side did not connect"
	case relayproto.CodeRelayStopping:
		e.Reason = Unreachable
		e.sentence = "the relay is stopping"
	case relayproto.CodeUnsupportedVersion:
		e.Reason = Unreachable
		e.sentence = "the relay does not speak relay protocol version 2"
	case relayproto.CodeAddressMismatch:
		// The record handles a mismatched address as a registration stop; the
		// error text keeps P1 §7's sentence in case it is shown.
		e.Reason = Unreachable
		e.Canonical = obj.CanonicalAddress
		e.sentence = "relay names itself " + relayaddr.Display(obj.CanonicalAddress) + "; relay entry " + entry.Name + " names it " + relayaddr.Display(entry.Address) + ", and the two must match"
	default:
		e.Reason = Unreachable
		e.Cause = &relayproto.FieldError{Field: string(obj.Code)}
	}
	return e
}

// keyRefusalFor returns the key refusal code names, or zero for another code.
func keyRefusalFor(code relayproto.Code) KeyRefusal {
	switch code {
	case relayproto.CodeKeyUnknown:
		return KeyUnknown
	case relayproto.CodeKeyRevoked:
		return KeyRevoked
	case relayproto.CodeUserDisabled:
		return UserDisabled
	}
	return 0
}

// keyRefusalText returns the sentence of a key refusal.
func keyRefusalText(r KeyRefusal) string {
	switch r {
	case KeyUnknown:
		return "the relay does not know this key"
	case KeyRevoked:
		return "the key was revoked"
	case UserDisabled:
		return "the relay user of this key is disabled"
	}
	return ""
}

// limitText returns the Broker's name for a wire limit value.
func limitText(limit string) string {
	switch relayproto.Limit(limit) {
	case relayproto.LimitRegistrations:
		return "registrations"
	case relayproto.LimitRelayedConnections:
		return "relayed connections"
	case relayproto.LimitAttemptsPerMinute:
		return "attempts per minute"
	case relayproto.LimitPendingDials:
		return "pending dials to one relay user"
	case relayproto.LimitTargetShare:
		return "share of one relay user's relayed connections"
	case relayproto.LimitControlConnections:
		return "control-plane connections"
	case relayproto.LimitQuota:
		return "traffic quota"
	case relayproto.LimitMaxRelayedConnections:
		return "relayed connections"
	case relayproto.LimitMaxConnections:
		return "connections"
	}
	if limit == limitDialsPerTargetPerMinute {
		return "dials to this target per minute"
	}
	return ""
}

// limitValue returns the value GET /v2/me reported for limit, or zero when it
// reports none. The share of another relay user's connections and the pending
// dials have no value there.
func limitValue(limit relayproto.Limit, facts *RelayFacts) int64 {
	if facts == nil {
		return 0
	}
	switch limit {
	case relayproto.LimitRegistrations:
		return facts.Limits.Registrations
	case relayproto.LimitRelayedConnections:
		return facts.Limits.RelayedConnections
	case relayproto.LimitAttemptsPerMinute:
		return facts.Limits.AttemptsPerMinute
	case relayproto.LimitControlConnections:
		return facts.Limits.ControlConnections
	}
	return 0
}

// retryWait returns the wait a refusal states, capped at statedWaitCap, or
// zero when it states none.
func retryWait(obj relayproto.ErrorObject) time.Duration {
	return cappedWait(rawStatedWait(obj))
}

// rawStatedWait returns the wait a refusal states, uncapped, or zero.
func rawStatedWait(obj relayproto.ErrorObject) time.Duration {
	if obj.RetryAfterMS == nil || *obj.RetryAfterMS <= 0 {
		return 0
	}
	return time.Duration(*obj.RetryAfterMS) * time.Millisecond
}

// targetUnavailableText returns the sentence for a target_unavailable cause.
func targetUnavailableText(cause string) string {
	switch cause {
	case relayproto.CauseTargetBusy:
		return "the target is at a limit of its relay user"
	case relayproto.CauseNoAnswer:
		return "the target did not answer"
	case relayproto.CauseDeclined:
		return "the target declined"
	}
	return ""
}

// failureDetail returns a failure's text without the entry and relay part.
func failureDetail(e *Error) string { return e.text("") }

// stopDetail returns a stopped record's text without the entry part.
func stopDetail(e *Error) string { return e.text("") }

// addressMismatchDetail returns the registration-failed detail for a relay that
// states a canonical address other than the entry's, with the remedy that fits
// where the entries came from.
func addressMismatchDetail(name, entryAddress, canonical string, source EntrySource, persistDir string) string {
	entryDisplay := relayaddr.Display(entryAddress)
	canonicalDisplay := relayaddr.Display(canonical)
	text := "the relay states that its address is " + canonicalDisplay +
		"; relay entry " + name + " names it " + entryDisplay + ", and the two must match" +
		"; check that " + canonicalDisplay + " is the relay you intend, and only then change "
	if source == EntryFromStartupOption {
		return text + "the address in its --relay option and restart the session" + startupEnding(persistDir, name)
	}
	return text + "the entry with peers relay change " + name + " --address " + canonicalDisplay
}

// fileCap returns the most relayed file-transfer connections one relay may
// carry for this Broker: half of its relayed-connections limit, rounded down,
// and at least one.
func fileCap(relayedConnections int64) int {
	n := int(relayedConnections / 2)
	if n < 1 {
		return 1
	}
	return n
}

// dialFailureDetail returns a registration-off record's latest dial failure.
func dialFailureDetail(e *Error) string {
	return "the latest dial through this relay failed: " + e.Error()
}

// stoppedDialDetail returns a stopped registration-off record's detail.
func stoppedDialDetail(e *Error) string {
	return "dialing through this relay has stopped: " + stopDetail(e)
}

// dialWaitDetail returns a registration-off record's dial wait detail.
func dialWaitDetail(until time.Time) string {
	return "dials through this relay wait until " + formatTime(until) + " as the relay asked"
}

// usableEndpoint returns the first endpoint usable for a relay at entryAddress:
// a websocket endpoint on wss at that host and port, at /v2/connect, with no
// query, fragment or user information.
func usableEndpoint(endpoints []relayproto.Endpoint, entryAddress string) (relayproto.Endpoint, bool) {
	for _, endpoint := range endpoints {
		if endpoint.Protocol != relayproto.ProtocolWebSocket || strings.Contains(endpoint.URL, "#") {
			continue
		}
		u, err := url.Parse(endpoint.URL)
		if err != nil {
			continue
		}
		if u.Scheme != "wss" || u.Host != entryAddress || u.Path != relayproto.PathConnect {
			continue
		}
		if u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			continue
		}
		return endpoint, true
	}
	return relayproto.Endpoint{}, false
}

// logMessage returns a relay message as a run-log line at Debug may show it:
// cut to 256 bytes and with control characters replaced.
func logMessage(message string) string {
	cleaned := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return unicode.ReplacementChar
		}
		return r
	}, message)
	if len(cleaned) <= maxLoggedMessageBytes {
		return cleaned
	}
	cut := maxLoggedMessageBytes
	for cut > 0 && !utf8.RuneStart(cleaned[cut]) {
		cut--
	}
	return cleaned[:cut]
}

// noticeText returns the notice sentence about a dial refused at a relay user
// limit, or empty when there is none to show.
func noticeText(at time.Time, limit relayproto.Limit) string {
	if at.IsZero() {
		return ""
	}
	name := limitText(string(limit))
	if name == "" {
		return ""
	}
	return "a dial to this Broker was refused at " + formatTime(at) + " because this relay user is at its " + name + " limit"
}

// formatTime formats t as RFC 3339 in UTC to the second.
func formatTime(t time.Time) string { return t.UTC().Format(time.RFC3339) }

// roundUpSecond rounds d up to a whole second.
func roundUpSecond(d time.Duration) time.Duration {
	if rest := d % time.Second; rest != 0 {
		return d + time.Second - rest
	}
	return d
}
