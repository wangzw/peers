# relayproto

`relayproto` defines what a [relay](../../glossary.md) and a [Broker](../../glossary.md) must agree on for relay protocol version 2: the version and paths, the error codes and the error object, the bodies of the control-plane endpoints, the registration-stream events, the data-plane close codes, the token and relay API key forms, the registration statement, and the decoding of the values a Broker accepts from a relay. It is the package `github.com/wangzw/peers/pkg/relay/relayproto`, a subpackage of `pkg/relay` rather than a package under `internal/`, so that a program outside this module can import it. It holds no state and performs no I/O: every function is a pure function of its arguments, and the types are data.

## Responsibilities

- Define the protocol version, the path prefix, the WebSocket subprotocol, the token prefix and the relay API key prefix, and the fixed control-plane and data-plane paths.
- Define the error code of every refusal with the HTTP status it carries, and the error object that carries a code, a message and the optional fields a code defines.
- Define the bodies of the info, me, nonce, registration, dial, accept and decline endpoints, and the endpoint object of a data-plane endpoint list.
- Define the names and data of the registration-stream events, and an `Event` value for each.
- Define the data-plane close codes and their reason strings, and the endpoint protocol name.
- Define the wire form of a data-plane token and of a relay API key, and the forms of the values a Broker accepts from a relay.
- Build the registration statement a Broker signs with its identity key, compute the fingerprint a rendezvous id is derived from, and check a Broker identity public key.
- Decode the control-plane answers and the registration-stream events a Broker accepts from a relay, with every value checked against its form.

### Non-Responsibilities

- Does not perform HTTP: it defines the paths and bodies, and the caller makes the requests.
- Does not frame or negotiate WebSocket messages.
- Does not lay out a token's fields or compute its MAC, and does not verify a token; the relay's engine does.
- Does not set, report or enforce a limit.
- Does not choose which endpoint a Broker uses for a relay entry.
- Does not derive a rendezvous id; [relayaddr](design-relayaddr.md) does.

## External Interface Contract

```go
const Version = 2
const PathPrefix = "/v2/"
const Subprotocol = "peers-relay.v2"
const TokenPrefix = "prt_"
const APIKeyPrefix = "prk_"

const (
	PathInfo          = PathPrefix + "info"
	PathMe            = PathPrefix + "me"
	PathNonces        = PathPrefix + "nonces"
	PathRegistrations = PathPrefix + "registrations"
	PathDials         = PathPrefix + "dials"
	PathConnect       = PathPrefix + "connect"
)
const ProtocolWebSocket = "websocket"

type Code string
func (Code) Status() int
type Limit string
type CloseCode uint16
func (CloseCode) Reason() string

type ErrorBody struct{ Error ErrorObject }
type ErrorObject struct{ ... }
type InfoResponse struct{ ... }
type MeResponse struct{ ... }
type MeLimits struct{ ... }
type MeUsage struct{ ... }
type NonceResponse struct{ ... }
type RegistrationRequest struct{ ... }
type DialRequest struct{ ... }
type DialResponse struct{ ... }
type AcceptResponse struct{ ... }
type DeclineRequest struct{ ... }
type Endpoint struct{ ... }
type DeclineReason string
type Purpose string // PurposeLink "link", PurposeFile "file"

type Event interface{ EventName() string }
type Registered struct{ ... }
type Heartbeat struct{ ... }
type Dial struct{ ... }
type DialCancelled struct{ ... }
type DialRefused struct{ ... }
type Superseded struct{}
type KeyInvalid struct{ ... }
type Closing struct{ ... }

func RegistrationStatement(nonce []byte, canonical, rendezvousID string) []byte
func Fingerprint(ed25519.PublicKey) [32]byte
func CheckPublicKey([]byte) error

func ValidRendezvousID(string) bool
func ValidUser(string) bool
func ValidKeyID(string) bool
func ValidID(string) bool
func ValidToken(string) bool
func ValidNonce(string) bool
func ValidCodeForm(string) bool
func ValidAPIKey(string) bool
func ValidPurpose(Purpose) bool

func DecodeInfo([]byte) (InfoResponse, error)
func DecodeMe([]byte) (MeResponse, error)
func DecodeNonce([]byte) (NonceResponse, error)
func DecodeDialResponse([]byte) (DialResponse, error)
func DecodeAcceptResponse([]byte) (AcceptResponse, error)
func DecodeErrorBody([]byte) (ErrorBody, error)
func DecodeEvent(name string, data []byte) (Event, error)
var ErrUnknownEvent error

type FieldError struct{ Field string }
func (*FieldError) Error() string
```

Within version 2 the names and values are only added to. A change of meaning takes a new path prefix, served beside `/v2/` for as long as the relay supports both.

## Dependencies

The standard library and [relayaddr](design-relayaddr.md). It references no package under `internal/` and not the engine `pkg/relay`, which the dependency check enforces.

## Core Data Structures

The error object carries the wire fields below. A field marked with a code appears only with the codes that define it.

| Field | Type | Presence |
|---|---|---|
| `code` | string | always |
| `message` | string | always |
| `limit` | string | with the codes that name a limit |
| `retry_after_ms` | integer | with the codes that give wait advice |
| `resets_at` | RFC 3339 time | `quota_exhausted` |
| `canonical_address` | string | `address_mismatch` |
| `cause` | string | `target_unavailable` |
| `detail` | string | `bad_registration` |
| `supported` | array of integers | `unsupported_version` |

The control-plane bodies carry these JSON fields:

| Body | Fields |
|---|---|
| info answer | `versions` |
| me answer | `address`, `user`, `key_id`, `limits`, `usage` |
| me limits | `registrations`, `relayed_connections`, `control_connections`, `attempts_per_minute`, `dials_per_target_per_minute`, `bandwidth`, `quota`, `quota_period` |
| me usage | `registrations`, `relayed_connections`, `control_connections`, `bytes_sent`, `quota_used`, `quota_resets_at` |
| nonce answer | `nonce`, `expires_in_ms` |
| registration request | `public_key`, `address`, `rendezvous_id`, `nonce`, `signature` |
| dial request | `rendezvous_id`, `purpose` |
| dial answer | `dial_id`, `token`, `expires_in_ms`, `endpoints`, `address` |
| accept answer | `token`, `expires_in_ms`, `endpoints` |
| decline request | `reason` |
| endpoint | `protocol`, `url` |

The registration-stream events carry these JSON fields:

| Event | Fields |
|---|---|
| `registered` | `registration_id`, `rendezvous_id`, `address`, `heartbeat_interval_ms`, `registration_timeout_ms` |
| `heartbeat` | `time` |
| `dial` | `dial_id`, `dialer_tag`, `expires_in_ms`, `endpoints`, `purpose` |
| `dial_cancelled` | `dial_id`, `reason` |
| `dial_refused` | `limit`, `dialer_tag` |
| `superseded` | none; the value is `{}` |
| `key_invalid` | `code` |
| `closing` | `reason` |

`purpose` is the relayed connection's [connection type](../../glossary.md): `link` for a link or a pairing handshake, `file` for a file-transfer connection. It is required in the dial request and in the `dial` event, with no default (`REQ-relay-135`); the relay refuses a dial request without it as `bad_request`, stores it with the dial and applies the per-connection bandwidth of that connection type.

Durations are integer fields whose names end in `_ms`; times are RFC 3339 with a zero offset. Binary values are unpadded base64url.

## Core Algorithms and Flows

### Registration Statement

A Broker signs this byte string with its Ed25519 identity key:

```text
"peers relay register v2" ‖ 0x00 ‖ nonce (32 bytes) ‖ canonical address ‖ 0x00 ‖ rendezvous id
```

The statement begins with the byte `0x70`, the first byte of its label. No other signature the identity key makes can be read as a statement: the inner TLS 1.3 handshake signs content beginning with 64 bytes `0x20` ([REF-tls13-handshake](../../references.md)), a certificate is signed over DER beginning with `0x30`, and a directory record is signed over a protobuf encoding beginning with `0x0a`.

### Fingerprint

The fingerprint is the SHA-256 of the DER encoding of the SubjectPublicKeyInfo of the Broker's Ed25519 identity key ([REF-ed25519-pkix](../../references.md)). That encoding is the 12 bytes `30 2a 30 05 06 03 2b 65 70 03 21 00` followed by the 32-byte public key. The relay derives the fingerprint from a registration's `public_key` the same way.

### Public-Key Check

An identity public key is accepted only when it is the 32-byte canonical encoding of a point of Ed25519 whose order does not divide 8 ([REF-eddsa](../../references.md)). The check:

1. Requires exactly 32 bytes.
2. Reads `y` little-endian from the low 255 bits and requires `y < 2^255 − 19`.
3. Solves `x² = (y² − 1) / (d y² + 1)` in the field; a value with no square root is not a point.
4. Refuses `x = 0` with the sign bit set, a non-canonical encoding.
5. Multiplies the point by 8 and refuses the point when the result is the identity, so its order divides 8.

The check uses the standard library only; `crypto/ed25519` accepts non-canonical encodings, so the point is decoded here.

### Decoding

Each `Decode*` function accepts one JSON object and checks every field against its wire form. Values a Broker accepts from a relay are these:

| Value | Form |
|---|---|
| `address`, `canonical_address` | a `host:port` that `relayaddr.Canonical` returns unchanged |
| `user` | 1 to 32 characters of `[a-z0-9][a-z0-9_-]*` |
| `key_id` | 8 characters of `0123456789abcdefghjkmnpqrstvwxyz` |
| `registration_id`, `dial_id`, `dialer_tag` | 22 base64url characters |
| `token` | `prt_` and 78 base64url characters |
| `nonce` | 43 base64url characters |
| `code` | 1 to 32 characters of `[a-z0-9_]`; a code this version does not define is returned as decoded with status 0 |
| `limit`, `cause`, `detail`, `reason`, `purpose` | one of the values the protocol defines for the field |
| `limits.quota_period` | `day`, `week` or `month`; absent only while `limits.quota` is 0 |
| integers | JSON integers from 0 to 2^53 − 1 |
| times | RFC 3339 with a zero offset |
| `endpoints` | at most 8 entries; an entry whose `protocol` is not 1 to 32 characters of `[a-z0-9-]` or whose `url` exceeds 512 bytes is dropped |

A required field missing from an error object is an error: `canonical_address` for `address_mismatch`, `cause` for `target_unavailable`, `detail` for `bad_registration`, `limit` for `user_limit` and `relay_full`, `resets_at` for `quota_exhausted` and `supported` for `unsupported_version`. In the `dial` event `purpose` is required. In the body of `GET /v2/me` every integer of `limits` and every `usage` counter is required; `usage.quota_used` and `usage.quota_resets_at` may be absent only while `limits.quota` is 0 and are required when it is positive. A missing required field is an error naming that field (`limits.bandwidth`, `usage.quota_used`). Unknown JSON fields and unknown event names are ignored by a receiver.

## Error and Failure Semantics

The form checks return a boolean. `CheckPublicKey` returns nil only for an accepted key, and otherwise an error naming the defect: length, non-canonical encoding, not a point, or small order; the error never contains the key bytes. The decoders return a `*FieldError`, whose `Error` is `protocol error (<field>)`; the field is the JSON name, dotted inside a nested object, the array's name for an entry, and `body` for input that is not one JSON object. `DecodeEvent` returns `ErrUnknownEvent` for a name this version does not define. No function panics on any input.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Protocol constants and paths | Implemented | `pkg/relay/relayproto/codes.go` |
| Error codes and their HTTP statuses | Implemented | `pkg/relay/relayproto/codes.go` `Code.Status` |
| Error object and control-plane bodies | Implemented | `pkg/relay/relayproto/bodies.go` |
| Registration-stream events | Implemented | `pkg/relay/relayproto/events.go` |
| Close codes and reason strings | Implemented | `pkg/relay/relayproto/codes.go` `CloseCode.Reason` |
| Token and relay API key forms | Implemented | `pkg/relay/relayproto/forms.go` |
| Registration statement and fingerprint | Implemented | `pkg/relay/relayproto/statement.go` `RegistrationStatement`, `Fingerprint` |
| Public-key check | Implemented | `pkg/relay/relayproto/statement.go` `CheckPublicKey` |
| Decoding of answers and events | Implemented | `pkg/relay/relayproto/decode.go` `DecodeInfo`, `DecodeMe`, `DecodeNonce`, `DecodeDialResponse`, `DecodeAcceptResponse`, `DecodeErrorBody`, `DecodeEvent` |
| The connection type in the dial request and the `dial` event | Implemented | `pkg/relay/relayproto/bodies.go`, `events.go`, `decode.go`, `forms.go` |
