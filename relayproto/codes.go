package relayproto

const (
	// Version is the relay protocol version this package defines.
	Version = 2
	// PathPrefix is the prefix of every path of version 2.
	PathPrefix = "/v2/"
	// Subprotocol is the WebSocket subprotocol a data connection offers.
	Subprotocol = "peers-relay.v2"
	// TokenPrefix is the prefix of every data-plane token.
	TokenPrefix = "prt_"
	// APIKeyPrefix is the prefix of every relay API key.
	APIKeyPrefix = "prk_"
)

const (
	// PathInfo is the path of the supported-versions endpoint.
	PathInfo = PathPrefix + "info"
	// PathMe is the path of the caller's relay user, limits and usage.
	PathMe = PathPrefix + "me"
	// PathNonces is the path of the nonce endpoint.
	PathNonces = PathPrefix + "nonces"
	// PathRegistrations is the path of the registration endpoint.
	PathRegistrations = PathPrefix + "registrations"
	// PathDials is the path of the dial endpoint.
	PathDials = PathPrefix + "dials"
	// PathConnect is the path of the WebSocket data connection.
	PathConnect = PathPrefix + "connect"
	// ProtocolWebSocket is the only data-plane protocol name of version 2.
	ProtocolWebSocket = "websocket"
)

// Code is an error code of the relay error model.
type Code string

const (
	// CodeKeyMissing reports no usable bearer credential.
	CodeKeyMissing Code = "key_missing"
	// CodeKeyUnknown reports a well-formed key the relay does not hold.
	CodeKeyUnknown Code = "key_unknown"
	// CodeKeyRevoked reports a key the relay marks revoked.
	CodeKeyRevoked Code = "key_revoked"
	// CodeUserDisabled reports a valid key of a disabled relay user.
	CodeUserDisabled Code = "user_disabled"
	// CodeAddressMismatch reports a registration statement naming another address.
	CodeAddressMismatch Code = "address_mismatch"
	// CodeBadRequest reports a malformed request.
	CodeBadRequest Code = "bad_request"
	// CodeRequestTooLarge reports a body over the request bound.
	CodeRequestTooLarge Code = "request_too_large"
	// CodeBadRendezvousID reports a rendezvous id of the wrong form.
	CodeBadRendezvousID Code = "bad_rendezvous_id"
	// CodeNonceInvalid reports a nonce that is unknown, expired or used.
	CodeNonceInvalid Code = "nonce_invalid"
	// CodeBadRegistration reports an invalid public key, id or signature.
	CodeBadRegistration Code = "bad_registration"
	// CodeUserLimit reports a relay user at one of its limits.
	CodeUserLimit Code = "user_limit"
	// CodeDialRateLimited reports too many dials to one rendezvous id.
	CodeDialRateLimited Code = "dial_rate_limited"
	// CodeQuotaExhausted reports a relay user whose traffic quota is used up.
	CodeQuotaExhausted Code = "quota_exhausted"
	// CodeRelayFull reports the relay at a relay-wide connection limit.
	CodeRelayFull Code = "relay_full"
	// CodeTargetNotRegistered reports no registration for the rendezvous id.
	CodeTargetNotRegistered Code = "target_not_registered"
	// CodeTargetUnavailable reports a target that cannot be joined.
	CodeTargetUnavailable Code = "target_unavailable"
	// CodeDialNotFound reports an accept or decline naming no dial for the caller.
	CodeDialNotFound Code = "dial_not_found"
	// CodeRegistrationNotFound reports a keepalive for a registration that ended.
	CodeRegistrationNotFound Code = "registration_not_found"
	// CodeTokenInvalid reports a token of the wrong form, wrong MAC or no dial.
	CodeTokenInvalid Code = "token_invalid"
	// CodeTokenExpired reports a token whose lifetime passed.
	CodeTokenExpired Code = "token_expired"
	// CodeTokenUsed reports a token whose slot is already taken.
	CodeTokenUsed Code = "token_used"
	// CodePairTimeout reports a data connection whose other side did not arrive.
	CodePairTimeout Code = "pair_timeout"
	// CodeRateLimited reports nonce or me requests over the rate per key.
	CodeRateLimited Code = "rate_limited"
	// CodeUnsupportedVersion reports a path under another version prefix.
	CodeUnsupportedVersion Code = "unsupported_version"
	// CodeNotFound reports an unknown path.
	CodeNotFound Code = "not_found"
	// CodeMethodNotAllowed reports a known path with another method.
	CodeMethodNotAllowed Code = "method_not_allowed"
	// CodeRelayStopping reports a relay that is stopping.
	CodeRelayStopping Code = "relay_stopping"
)

// Status returns the HTTP status the code carries, and 0 for a code this
// version does not define.
func (c Code) Status() int {
	switch c {
	case CodeKeyMissing, CodeKeyUnknown, CodeKeyRevoked, CodeTokenInvalid, CodeTokenExpired, CodeTokenUsed:
		return 401
	case CodeUserDisabled, CodeQuotaExhausted:
		return 403
	case CodeAddressMismatch:
		return 409
	case CodeBadRequest, CodeBadRendezvousID, CodeNonceInvalid, CodeBadRegistration:
		return 400
	case CodeRequestTooLarge:
		return 413
	case CodeUserLimit, CodeDialRateLimited, CodeRateLimited:
		return 429
	case CodeRelayFull, CodeTargetUnavailable, CodePairTimeout, CodeRelayStopping:
		return 503
	case CodeTargetNotRegistered, CodeDialNotFound, CodeRegistrationNotFound, CodeUnsupportedVersion, CodeNotFound:
		return 404
	case CodeMethodNotAllowed:
		return 405
	}
	return 0
}

// Limit names a relay limit an error or event reports.
type Limit string

const (
	// LimitRegistrations is the number of live registrations of a relay user.
	LimitRegistrations Limit = "registrations"
	// LimitRelayedConnections is the number of relayed connections of a relay user.
	LimitRelayedConnections Limit = "relayed_connections"
	// LimitAttemptsPerMinute is the registration and dial attempts of a relay user.
	LimitAttemptsPerMinute Limit = "attempts_per_minute"
	// LimitPendingDials is the pending dials of a dialer relay user per target user.
	LimitPendingDials Limit = "pending_dials"
	// LimitTargetShare is a dialer relay user's share of another user's connections.
	LimitTargetShare Limit = "target_share"
	// LimitControlConnections is the control-plane connections of a relay user.
	LimitControlConnections Limit = "control_connections"
	// LimitQuota is the traffic quota of a relay user.
	LimitQuota Limit = "quota"
	// LimitMaxRelayedConnections is the relay-wide relayed connection limit.
	LimitMaxRelayedConnections Limit = "max_relayed_connections"
	// LimitMaxConnections is the relay-wide TCP connection limit.
	LimitMaxConnections Limit = "max_connections"
)

// CloseCode is a WebSocket close code a data connection carries.
type CloseCode uint16

const (
	// CloseNormal is sent by a Broker that closes its data connection.
	CloseNormal CloseCode = 1000
	// CloseRelayStopping reports a relay that is stopping.
	CloseRelayStopping CloseCode = 1001
	// CloseTextMessage reports a text message.
	CloseTextMessage CloseCode = 1003
	// CloseMessageTooBig reports a message over the payload bound.
	CloseMessageTooBig CloseCode = 1009
	// ClosePeerClosed reports the other side closing, failing or stalling a write.
	ClosePeerClosed CloseCode = 4000
	// CloseIdleTimeout reports a relayed connection with no payload byte.
	CloseIdleTimeout CloseCode = 4001
	// CloseKeyInvalid reports a key the dial recorded that is no longer valid.
	CloseKeyInvalid CloseCode = 4002
	// CloseQuotaExhausted reports a relay user whose traffic quota is used up.
	CloseQuotaExhausted CloseCode = 4003
	// CloseProtocolError reports a framing fault.
	CloseProtocolError CloseCode = 4004
	// ClosePingTimeout reports a side that sent no frame in time.
	ClosePingTimeout CloseCode = 4005
)

// Reason returns the reason string the close code carries, and "" for
// CloseNormal and any other code.
func (c CloseCode) Reason() string {
	switch c {
	case CloseRelayStopping:
		return "relay_stopping"
	case CloseTextMessage:
		return "text_message"
	case CloseMessageTooBig:
		return "message_too_big"
	case ClosePeerClosed:
		return "peer_closed"
	case CloseIdleTimeout:
		return "idle_timeout"
	case CloseKeyInvalid:
		return "key_invalid"
	case CloseQuotaExhausted:
		return "quota_exhausted"
	case CloseProtocolError:
		return "protocol_error"
	case ClosePingTimeout:
		return "ping_timeout"
	}
	return ""
}
