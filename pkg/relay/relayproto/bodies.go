package relayproto

import "time"

// ErrorBody is the body of every relay refusal.
type ErrorBody struct {
	Error ErrorObject `json:"error"`
}

// ErrorObject is the error object of a refusal. The fields after Message are
// present only with the codes that define them.
type ErrorObject struct {
	Code             Code       `json:"code"`                        // the refusal's code
	Message          string     `json:"message"`                     // English text for logs, never shown to a user
	Limit            Limit      `json:"limit,omitempty"`             // the limit the code names
	RetryAfterMS     *int64     `json:"retry_after_ms,omitempty"`    // wait advice in milliseconds
	ResetsAt         *time.Time `json:"resets_at,omitempty"`         // when a quota period ends
	CanonicalAddress string     `json:"canonical_address,omitempty"` // the relay's canonical address
	Cause            string     `json:"cause,omitempty"`             // why a target is unavailable
	Detail           string     `json:"detail,omitempty"`            // what a registration got wrong
	Supported        []int      `json:"supported,omitempty"`         // the protocol versions the relay supports
}

// InfoResponse is the body of GET /v2/info.
type InfoResponse struct {
	Versions []int `json:"versions"` // the supported protocol versions
}

// MeResponse is the body of GET /v2/me.
type MeResponse struct {
	Address string   `json:"address"` // the relay's canonical address
	User    string   `json:"user"`    // the relay user of the presented key
	KeyID   string   `json:"key_id"`  // the id of the presented key
	Limits  MeLimits `json:"limits"`
	Usage   MeUsage  `json:"usage"`
}

// MeLimits holds the limits in force for a relay user.
type MeLimits struct {
	Registrations           int64  `json:"registrations"`               // live registrations
	RelayedConnections      int64  `json:"relayed_connections"`         // relayed connections
	ControlConnections      int64  `json:"control_connections"`         // control-plane connections
	AttemptsPerMinute       int64  `json:"attempts_per_minute"`         // registration and dial attempts
	DialsPerTargetPerMinute int64  `json:"dials_per_target_per_minute"` // dials to one rendezvous id
	Bandwidth               int64  `json:"bandwidth"`                   // bytes per second sent
	Quota                   int64  `json:"quota"`                       // bytes per period, 0 for none
	QuotaPeriod             string `json:"quota_period"`                // day, week or month
}

// MeUsage holds the usage of a relay user.
type MeUsage struct {
	Registrations      int64      `json:"registrations"`             // live registrations
	RelayedConnections int64      `json:"relayed_connections"`       // relayed connections
	ControlConnections int64      `json:"control_connections"`       // control-plane connections
	BytesSent          int64      `json:"bytes_sent"`                // cumulative bytes charged
	QuotaUsed          *int64     `json:"quota_used,omitempty"`      // bytes charged in the quota period
	QuotaResetsAt      *time.Time `json:"quota_resets_at,omitempty"` // when the quota period ends
}

// NonceResponse is the body of a successful POST /v2/nonces.
type NonceResponse struct {
	Nonce       string `json:"nonce"`         // the nonce, base64url
	ExpiresInMS int64  `json:"expires_in_ms"` // its lifetime in milliseconds
}

// RegistrationRequest is the body of POST /v2/registrations.
type RegistrationRequest struct {
	PublicKey    string `json:"public_key"`    // the identity public key, 32 bytes base64url
	Address      string `json:"address"`       // the relay's canonical address
	RendezvousID string `json:"rendezvous_id"` // the rendezvous id to register
	Nonce        string `json:"nonce"`         // the nonce, base64url
	Signature    string `json:"signature"`     // the signature over the registration statement, 64 bytes base64url
}

// DialRequest is the body of POST /v2/dials.
type DialRequest struct {
	RendezvousID string  `json:"rendezvous_id"` // the rendezvous id to dial
	Purpose      Purpose `json:"purpose"`       // the connection type; required
}

// DialResponse is the answer to a successful POST /v2/dials.
type DialResponse struct {
	DialID      string     `json:"dial_id"`       // the dial's id, 16 bytes base64url
	Token       string     `json:"token"`         // the dialer's token
	ExpiresInMS int64      `json:"expires_in_ms"` // the token's lifetime in milliseconds
	Endpoints   []Endpoint `json:"endpoints"`     // the data-plane endpoints, in preference order
	Address     string     `json:"address"`       // the relay's canonical address
}

// AcceptResponse is the answer to a successful POST /v2/dials/{dial_id}/accept.
type AcceptResponse struct {
	Token       string     `json:"token"`         // the target's token
	ExpiresInMS int64      `json:"expires_in_ms"` // the token's lifetime in milliseconds
	Endpoints   []Endpoint `json:"endpoints"`     // the data-plane endpoints, in preference order
}

// DeclineRequest is the body of POST /v2/dials/{dial_id}/decline.
type DeclineRequest struct {
	Reason DeclineReason `json:"reason"` // why the dial is declined
}

// Endpoint is one data-plane endpoint a dial or accept answer offers.
type Endpoint struct {
	Protocol string `json:"protocol"` // the protocol name
	URL      string `json:"url"`      // the endpoint's URL
}

// DeclineReason is the reason of a decline request.
type DeclineReason string

const (
	// DeclineBusy declines a dial the target's budget for the dialer does not allow.
	DeclineBusy DeclineReason = "busy"
	// DeclineUnsupportedProtocol declines a dial with no endpoint the target supports.
	DeclineUnsupportedProtocol DeclineReason = "unsupported_protocol"
)

// Causes of target_unavailable.
const (
	// CauseTargetBusy reports the target's relay user at a limit.
	CauseTargetBusy = "target_busy"
	// CauseNoAnswer reports a dial the target did not answer.
	CauseNoAnswer = "no_answer"
	// CauseDeclined reports a dial the target declined.
	CauseDeclined = "declined"
)

// Details of bad_registration.
const (
	// DetailPublicKey reports a public key that is invalid or of small order.
	DetailPublicKey = "public_key"
	// DetailRendezvousID reports an id not derived from the public key.
	DetailRendezvousID = "rendezvous_id"
	// DetailSignature reports a signature that does not verify.
	DetailSignature = "signature"
)

const (
	// ReasonDialerGone is the reason of a dial_cancelled event.
	ReasonDialerGone = "dialer_gone"
	// ReasonRelayStopping is the reason of a closing event.
	ReasonRelayStopping = "relay_stopping"
)

// Quota periods.
const (
	// QuotaPeriodDay is a quota period of one day.
	QuotaPeriodDay = "day"
	// QuotaPeriodWeek is a quota period of one week.
	QuotaPeriodWeek = "week"
	// QuotaPeriodMonth is a quota period of one month.
	QuotaPeriodMonth = "month"
)
