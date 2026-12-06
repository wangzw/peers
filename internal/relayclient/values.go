package relayclient

import (
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/relayproto"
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
	return nil
}

// refusalError maps a decoded relay error object to an *Error, given the
// record's latest relay facts.
func refusalError(entry config.RelayEntry, obj relayproto.ErrorObject, facts *RelayFacts) *Error {
	return nil
}

// keyRefusalFor returns the key refusal code names, or zero for another code.
func keyRefusalFor(code relayproto.Code) KeyRefusal { return 0 }

// keyRefusalText returns the sentence of a key refusal.
func keyRefusalText(r KeyRefusal) string { return "" }

// limitText returns the Broker's name for a wire limit value.
func limitText(limit string) string { return "" }

// limitValue returns the value GET /v2/me reported for limit, or zero when it
// reports none.
func limitValue(limit relayproto.Limit, facts *RelayFacts) int64 { return 0 }

// retryWait returns the wait a refusal states, capped, or zero.
func retryWait(obj relayproto.ErrorObject) time.Duration { return 0 }

// failureDetail returns a failure's text without the entry and relay part.
func failureDetail(e *Error) string { return "" }

// stopDetail returns a stopped record's text without the entry part.
func stopDetail(e *Error) string { return "" }

// addressMismatchDetail returns the registration-failed detail for a relay that
// states a canonical address other than the entry's.
func addressMismatchDetail(name, entryAddress, canonical string) string { return "" }

// dialFailureDetail returns a registration-off record's latest dial failure.
func dialFailureDetail(e *Error) string { return "" }

// stoppedDialDetail returns a stopped registration-off record's detail.
func stoppedDialDetail(e *Error) string { return "" }

// dialWaitDetail returns a registration-off record's dial wait detail.
func dialWaitDetail(until time.Time) string { return "" }

// usableEndpoint returns the first endpoint usable for a relay at entryAddress.
func usableEndpoint(endpoints []relayproto.Endpoint, entryAddress string) (relayproto.Endpoint, bool) {
	return relayproto.Endpoint{}, false
}

// logMessage returns a relay message as a run-log line may show it.
func logMessage(message string) string { return "" }

// noticeText returns the notice sentence about a refused dial, or empty.
func noticeText(at time.Time, limit relayproto.Limit) string { return "" }

// formatTime formats t as RFC 3339 in UTC to the second.
func formatTime(t time.Time) string { return "" }

// roundUpSecond rounds d up to a whole second.
func roundUpSecond(d time.Duration) time.Duration { return 0 }
