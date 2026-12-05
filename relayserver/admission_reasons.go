package relayserver

// closeReason is why an unauthenticated connection closed. reasonNone is the
// zero value; it adds to a source's count and to no reason.
type closeReason int

// The close reasons; each other than reasonNone and untrusted_forwarding has
// one field on the connection log's unauthenticated line.
const (
	reasonNone closeReason = iota
	reasonEvicted
	reasonRefusedAtAccept
	reasonDeadline
	reasonPeerClosed
	reasonSourceLimit
	reasonRelayFull
	reasonTLSAlert
	reasonTLSRelayV1
	reasonTLSFailed
	reasonNotHTTP
	reasonBadRequest
	reasonKeyMissing
	reasonKeyUnknown
	reasonTokenInvalid
	// numCloseReasons is the number of close reasons, reasonNone included.
	numCloseReasons
)

// String returns the field name the connection log uses for r, or the empty
// string for reasonNone.
func (r closeReason) String() string {
	switch r {
	case reasonEvicted:
		return "evicted"
	case reasonRefusedAtAccept:
		return "refused_at_accept"
	case reasonDeadline:
		return "deadline"
	case reasonPeerClosed:
		return "peer_closed"
	case reasonSourceLimit:
		return "source_limit"
	case reasonRelayFull:
		return "relay_full"
	case reasonTLSAlert:
		return "tls_alert"
	case reasonTLSRelayV1:
		return "tls_relay_v1"
	case reasonTLSFailed:
		return "tls_failed"
	case reasonNotHTTP:
		return "not_http"
	case reasonBadRequest:
		return "bad_request"
	case reasonKeyMissing:
		return "key_missing"
	case reasonKeyUnknown:
		return "key_unknown"
	case reasonTokenInvalid:
		return "token_invalid"
	default:
		return ""
	}
}
