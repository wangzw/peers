# relayserver

`relayserver` is the relay's engine, the importable package `relay` at `github.com/wangzw/peers/pkg/relay`, which holds everything about relay protocol version 2, the limits and forwarding, and reads no file: a program supplies relay users, limits, usage storage and log output through interfaces, and `peers-relay run` (`internal/relay`) is one such program. Its subpackages `pkg/relay/relayaddr`, `pkg/relay/relayproto` and `pkg/relay/relayws` are the modules [relayaddr](design-relayaddr.md), [relayproto](design-relayproto.md) and [relayws](design-relayws.md), and none of them imports the engine. Its exported interface is unstable until the owner declares otherwise: an incompatible change is allowed in a minor release and listed in `CHANGELOG.md`.

## Responsibilities

- Counts, per relay user, per relay API key and relay-wide, live registrations, relayed connections, pending dials, the dialer's share with its handshake window, control-plane connections, attempts and per-key and per-target rates, and the payload bytes each relay user sends in its traffic quota period; refuses a request beyond a limit or a used-up quota with the limit's name and a retry delay where one applies; meters bandwidth per relayed connection by its [connection type](../../glossary.md), per relay user and relay-wide with a minimum cost per message and never closes a connection for bandwidth, and closes a relay user's connections with 4003 when its quota is used up.
- Admits connections before authentication: holds at most `relay.max_unauthenticated` unauthenticated connections, evicts the least advanced one past its first second when a new one arrives, shortens their deadlines as the slots fill, limits them per source with the client address taken from trusted gateways only, bounds all open connections by `relay.max_connections`, and counts why each unauthenticated connection closed.
- Forwards the payload of binary messages between the two data connections of a relayed connection through one fixed buffer per direction, charging bandwidth and usage to the sending side's relay user; ends a relayed connection, by a close cause per side, for silence, idleness, a stalled write or a framing fault; counts usage per relay user and relay-wide, saves it through `UsageStore` and reports usage lines and warnings through `EventSink`.
- Serves relay protocol version 2 over HTTP/1.1 and WebSocket: authenticates every request and answers it by the protocol's error model, holds registrations as their event streams, holds dials, each with the [connection type](../../glossary.md) its dialer names, until the target accepts or declines, issues and checks the one-time tokens of data connections, pairs and splices the two data connections of a dial, and serves a listener with admission and TLS or an `http.Handler` without them.

### Non-Responsibilities

- Reading or writing files, formatting log lines and writing the status record: the program's (`internal/relay`).
- Deciding which relay users and keys exist and which limits each relay user has: the program's, through `UserSource` and `LimitSource`.
- Opening outgoing connections: the engine dials nothing.
- Protection at the TLS level towards clients when a gateway terminates TLS (handshake floods, slow handshakes, per-address connection rates, the number of client connections): the gateway's.

## External Interface Contract

A program uses the engine only through the exported names below, listed in the order of the parts under Core Algorithms and Flows; the stability stated above covers all of them. Admission exports nothing: the engine reports its counts in its snapshot and its per-source summaries as events.

The limits ledger exports the following types and functions.

```go
// Limits are the limits in force for one relay user.
type Limits struct {
    // Registrations is the number of live registrations the relay user may hold.
    Registrations int
    // RelayedConnections is the number of relayed connections the relay user
    // may hold, as the dialer's user from a dial's creation and as the target's
    // user from the splice.
    RelayedConnections int
    // ControlConnections is the number of control-plane connections the relay
    // user may hold. A value below 1 means four times Registrations.
    ControlConnections int
    // AttemptsPerMinute is the number of registration and dial requests the
    // relay user may make in any 60 seconds.
    AttemptsPerMinute int
    // DialsPerTargetPerMinute is the number of dials the relay user may make to
    // one rendezvous id in any 60 seconds.
    DialsPerTargetPerMinute int
    // Bandwidth is the rate, in bytes per second, at which the relay user's
    // sending sides may forward data.
    Bandwidth int64
    // LinkConnectionBandwidth is the rate, in bytes per second, at which the
    // relay user's sending side of one relayed connection whose connection type is link may
    // forward data.
    LinkConnectionBandwidth int64
    // FileConnectionBandwidth is the same rate for one relayed connection of
    // connection type file.
    FileConnectionBandwidth int64
    // Quota is the payload bytes the relay user may send in one quota period;
    // zero means no quota.
    Quota int64
    // QuotaPeriod is the calendar period Quota covers.
    QuotaPeriod QuotaPeriod
}

// QuotaPeriod is the calendar period a relay user's traffic quota covers.
type QuotaPeriod string

const (
    // QuotaPeriodDay is a calendar day, from 00:00 UTC.
    QuotaPeriodDay QuotaPeriod = "day"
    // QuotaPeriodWeek is a calendar week, from Monday 00:00 UTC.
    QuotaPeriodWeek QuotaPeriod = "week"
    // QuotaPeriodMonth is a calendar month, from the first day 00:00 UTC.
    QuotaPeriodMonth QuotaPeriod = "month"
)

// DefaultLimits returns the relay's default per-user limits. ControlConnections
// is zero, which means four times the same value's Registrations.
func DefaultLimits() Limits

// LimitSource supplies the limits in force for a relay user, with the product's
// per-user overrides already applied. LimitsFor is called with the engine's
// mutex held, so it must return without blocking and must not call into the
// engine.
type LimitSource interface {
    // LimitsFor returns the limits configured for user. A value may be partial:
    // the ledger replaces non-positive fields with DefaultLimits, derives
    // ControlConnections from Registrations when it is below 1, turns a
    // negative Quota into zero and an unknown QuotaPeriod into a month.
    LimitsFor(user string) Limits
}

// Clock supplies the time the ledger and the engine use. Implementations must
// be safe for concurrent use.
type Clock interface {
    // Now returns the current time.
    Now() time.Time
    // NewTimer returns a Timer that delivers on its channel once d has passed.
    NewTimer(d time.Duration) Timer
}

// Timer is a single-event timer.
type Timer interface {
    // C returns the channel the timer delivers on. It delivers once when the
    // duration has passed.
    C() <-chan time.Time
    // Stop reports whether it stopped a timer that had not fired, as
    // time.Timer.Stop does.
    Stop() bool
}

// SystemClock returns a Clock backed by time.Now and time.NewTimer.
func SystemClock() Clock
```

The defaults are `Registrations` 64, `RelayedConnections` 32, `ControlConnections` 0, `AttemptsPerMinute` 600, `DialsPerTargetPerMinute` 120, `Bandwidth` 1048576, `LinkConnectionBandwidth` 1048576, `FileConnectionBandwidth` 524288, `Quota` 0 and `QuotaPeriod` `month`. A limits value is read through one rule: a `ControlConnections` below 1 becomes four times `Registrations`; every other field below 1, except `Quota`, becomes its default; a `Quota` below 0 becomes 0; an unknown `QuotaPeriod` becomes a month. These values are the single definition of the relay's per-user defaults.

The forwarder and meter export the usage store, the usage snapshot and the events a program turns into log lines and a usage file.

```go
type UsageStore interface {
	Load() (UsageSnapshot, error)
	Save(UsageSnapshot) error
}

type UsageSnapshot struct {
	SavedAt time.Time
	Relay   RelayUsage
	Users   map[string]UserUsage
}

type RelayUsage struct {
	Since                    time.Time
	BytesForwarded           int64
	RelayedConnectionsOpened int64
}

type UserUsage struct {
	Since                    time.Time
	BytesSent                int64
	RelayedConnectionsOpened int64
	Throttled                time.Duration
	QuotaPeriodStart         time.Time
	QuotaUsed                int64
}

var ErrUsageRestored error

type EventSink interface {
	Event(Event)
}

type Event interface {
	isEvent()
}

type RelayedConnectionClosed struct {
	DialID          string
	DialerUser      string
	DialerKeyID     string
	TargetUser      string
	TargetKeyID     string
	RendezvousID    string
	DialerClient    netip.Addr
	TargetClient    netip.Addr
	DialerProtocol  string
	TargetProtocol  string
	BytesFromDialer int64
	BytesFromTarget int64
	Duration        time.Duration
	Throttled       time.Duration
	CloseReason     string
}

type DialFailed struct {
	DialID        string
	DialerUser    string
	DialerKeyID   string
	TargetUser    string
	RendezvousID  string
	DialerClient  netip.Addr
	Duration      time.Duration
	CloseReason   string
	DeclineReason string
}

type RegistrationClosed struct {
	RegistrationID string
	User           string
	KeyID          string
	RendezvousID   string
	Client         netip.Addr
	Duration       time.Duration
	DialsNotified  int
	CloseReason    string
}

type RequestRefused struct {
	User         string
	KeyID        string
	Endpoint     string
	Code         string
	Limit        string
	Cause        string
	RendezvousID string
	Client       netip.Addr
}

type RequestRefusalsSuppressed struct {
	User  string
	Count int
}

type UnauthenticatedSummary struct {
	Source              netip.Addr
	Sources             int
	Count               int
	Evicted             int
	RefusedAtAccept     int
	Deadline            int
	PeerClosed          int
	SourceLimit         int
	RelayFull           int
	TLSAlert            int
	TLSRelayV1          int
	TLSFailed           int
	NotHTTP             int
	BadRequest          int
	KeyMissing          int
	KeyUnknown          int
	TokenInvalid        int
	UntrustedForwarding int
}

type UsageLine struct {
	User                     string
	BytesSent                int64
	BytesSentTotal           int64
	RelayedConnections       int
	RelayedConnectionsOpened int
	Registrations            int
	Throttled                time.Duration
	QuotaUsed                *int64
}

type RelayUsageLine struct {
	BytesForwarded           int64
	BytesForwardedTotal      int64
	RelayedConnections       int
	RelayedConnectionsOpened int
	ThrottledConnections     int
}

type QuotaUsedUp struct {
	User     string
	Quota    int64
	ResetsAt time.Time
}

type WarningRaised struct {
	Code    string
	Message string
}

type WarningCleared struct {
	Code string
}
```

`UsageStore` and `EventSink` are called from the engine's goroutines, outside every lock that guards the engine's state; the one exception is the warnings mutex, held across a warning event's `EventSink` call so that a raise and its clear cannot be emitted out of order. An implementation is safe for concurrent use, does not block for long, and does not call back into the engine: a `Reconfigure` from a warning event would take the warnings mutex again and deadlock. A nil `UsageStore` counts without persistence: nothing is loaded and saves do nothing. A nil `EventSink` drops events.

`UsageStore.Load` returns the counters to continue from. An error that wraps `ErrUsageRestored` returns the counters restored from a backup with it: the engine continues from them and raises `usage_restored`, whose message names the snapshot's `SavedAt`. Any other error makes the engine start from zero and raise `usage_reset`. Both warnings are kept until the engine stops.

The control plane exports the following names.

```go
// Mode is how the engine terminates the TLS of a served listener.
type Mode string

const (
	ModeOff        Mode = "off"
	ModeSelfSigned Mode = "self_signed"
)

// Config is the engine's configuration.
type Config struct {
	Address                     string          // the relay's canonical host:port
	Mode                        Mode
	TLS                         *tls.Config     // the certificate of self_signed mode
	TrustedGateways             []netip.Prefix
	ClientAddressHeader         string
	MaxConnections              int
	MaxUnauthenticated          int
	MaxUnauthenticatedPerSource int
	MaxRelayedConnections       int
	Bandwidth                   int64
	HandshakeTimeout            time.Duration
	HeartbeatInterval           time.Duration
	RegistrationTimeout         time.Duration
	StreamWriteTimeout          time.Duration
	AcceptTimeout               time.Duration
	TokenLifetime               time.Duration
	PairTimeout                 time.Duration
	IdleTimeout                 time.Duration
	UsageLogInterval            time.Duration
}

// DefaultConfig returns the engine's default configuration.
func DefaultConfig() Config

// Deps are the engine's dependencies, supplied by the program.
type Deps struct {
	Users        UserSource
	Limits       LimitSource
	Usage        UsageStore
	Events       EventSink
	DialerTagKey [32]byte
	Clock        Clock
	Rand         io.Reader
}

// UserSource supplies the relay users and keys the engine authenticates
// against. HasUser reports whether the source holds the relay user, whatever
// the state of its keys.
type UserSource interface {
	Lookup(hash [32]byte) (KeyInfo, bool)
	HasUser(user string) bool
}

// KeyInfo is what a UserSource reports about one key.
type KeyInfo struct {
	User  string
	KeyID string
	State KeyState
}

// KeyState is the state of a relay API key.
type KeyState int

const (
	KeyValid     KeyState = iota + 1
	KeyRevoked
	UserDisabled
)

// Server is the relay engine.
type Server struct{ /* unexported fields */ }

// New returns a server that applies cfg and uses d.
func New(cfg Config, d Deps) (*Server, error)

// Serve serves the relay on l until Shutdown.
func (s *Server) Serve(l net.Listener) error
// Handler returns the engine's HTTP handler.
func (s *Server) Handler() http.Handler
// Reconfigure applies cfg to a running server.
func (s *Server) Reconfigure(cfg Config) error
// SetUsers adopts users as the source requests authenticate against.
func (s *Server) SetUsers(users UserSource) (finish func())
// Snapshot returns a consistent copy of the engine's live state.
func (s *Server) Snapshot() Snapshot
// Shutdown stops the engine and waits for its connections to close.
func (s *Server) Shutdown(ctx context.Context) error

// Snapshot is a consistent copy of the engine's live state.
type Snapshot struct {
	Now time.Time
	Connections, Unauthenticated, Evictions, Registrations, PendingDials int
	RelayedConnections, MaxRelayedConnections, ThrottledConnections       int
	RelayThrottledConnections                                             int
	BytesForwarded                                                        int64
	Warnings                                                              []Warning
	Usage                                                                 []UsageRecord
}

// Warning is one warning the engine carries.
type Warning struct{ Code, Message string }

// UsageRecord is one relay user's usage in a Snapshot.
type UsageRecord struct {
	User                     string
	Registrations            int
	RelayedConnections       int
	ControlConnections       int
	BytesSent                int64
	RelayedConnectionsOpened int64
	Throttled                time.Duration
	Since                    time.Time
	Quota                    int64
	QuotaUsed                int64
	QuotaResetsAt            time.Time
}

// PerRelayedConnection and PerOtherConnection return the stated heap one
// connection holds in mode.
func PerRelayedConnection(mode Mode) int64
func PerOtherConnection(mode Mode) int64
```

The points of extension are `UserSource`, `LimitSource`, `UsageStore` and `EventSink`; `Snapshot` is a report. The engine takes plain values for the relay's address and mode, the TLS certificate, the trusted gateways and the client address header, the caps, the timeouts and the dialer tag key. The key a `UserSource.Lookup` receives is the SHA-256 of the whole relay API key, `prk_` included.

`New` and `Reconfigure` validate and return an error whose text is `relayserver: <Field>: <reason>`, naming the configuration or dependency field and wrapping no sentinel. `New` refuses an `Address` that `relayaddr.Canonical` does not accept or that is not already canonical, so the program canonicalizes it first; a self-signed configuration supplies a certificate and leaves `GetConfigForClient` unset; in off mode `TLS` is nil. `Reconfigure` refuses a changed `Address` or `Mode`, ignores `TLS`, and applies every other field to the running engine: the caps and the relay-wide limits at once, the trusted gateways and the header at once, `HandshakeTimeout` to later connections, `HeartbeatInterval` and `RegistrationTimeout` to later registrations, `AcceptTimeout` to later dials, `TokenLifetime` to later tokens, `PairTimeout` to later data connections, and `StreamWriteTimeout`, `IdleTimeout` and `UsageLogInterval` at once. Limits are read from `LimitSource` at every check, so a changed answer applies at once; the engine has no limits setter. A `connection_caps` warning the change raises or clears is emitted before `Reconfigure` returns.

`SetUsers` adopts the source: requests authenticate against it once `SetUsers` returns. `finish` looks up every key hash a live registration, dial or relayed connection recorded in the new source and ends what depends on a key the source no longer accepts; it is idempotent and safe to call from any goroutine. `SetUsers` calls the meter's `retain(src.HasUser)` when it adopts the source, after the closes the adoption causes, that is at the end of `finish`, so the counters of a relay user the source no longer holds are dropped; a users file the program does not adopt never reaches `SetUsers` and changes no counter.

`Snapshot` returns a consistent copy under the engine's locks. `Now` is the engine clock's time when the snapshot was taken, the same time the meter rolled quota counters at. `Usage` holds one record per relay user for which the engine holds live counts or persisted counters, sorted by user name; `Quota`, `QuotaUsed` and `QuotaResetsAt` are set only for a relay user with a quota, the reset time computed from the same `Now`. `Warnings` holds the warnings the engine derives from its own state, `connection_caps` and `untrusted_forwarding` and the meter's `usage_reset` or `usage_restored`.

`Shutdown` stops accepting, writes `closing` with reason `relay_stopping` on every stream, answers waiting dialers and waiting data connections 503 `relay_stopping`, closes spliced data connections with 1001 `relay_stopping`, saves usage, emits pending counts, and returns once every connection has closed; when its context ends first it closes the rest and returns the context's error. `Serve` returns `http.ErrServerClosed` after `Shutdown`, and a second `Serve` returns it too.

The stated figures are 160 KiB and 32 KiB per relayed and other connection in off mode, and 240 KiB and 64 KiB in self-signed mode; the benchmark `BenchmarkMemoryPerRelayedConnection` holds them. The engine's wire behaviour follows `relayproto`, which grows only by additions within protocol version 2.

## Dependencies

`relayserver` imports no package under `internal/`. It imports the standard library, `relayproto`, `relayaddr` and `relayws` and nothing else: the limits ledger, admission and the forwarder and meter use the standard library only, and the control plane also uses the other three.

## Core Algorithms and Flows

The engine has four parts, described below in this order: the limits ledger counts and refuses, admission holds connections before authentication, the forwarder and meter carry and count relayed bytes, and the control plane serves the protocol and joins the other three.

### Limits ledger

The ledger holds one set of default per-user limits, replaced key by key for single relay users, a set of relay-wide limits, and the protocol's fixed rules, which are not configuration keys. A lowered limit applies to requests made after the change; what is already held over it stays until it ends. Every refusal names the limit that refused it, except that a dialer is never told which limit of the target's relay user refused it. The dialer's share is a limit of the dialer's relay user towards another relay user and is checked only when a dial is requested.

#### What each limit counts

| Limit | Scope | Taken | Released | Refusal |
|---|---|---|---|---|
| `limits.registrations` | relay user | when the `registered` event is written; a same-user supersession takes over the count it replaces | when the registration ends | 429 `user_limit`, `registrations` |
| `limits.relayed_connections` | relay user | the dialer's user at the dial's creation; the target's user at the splice | when the dial fails or the relayed connection closes | dialer's user: 429 `user_limit`, `relayed_connections`; target's user at the dial or the splice: 503 `target_unavailable`, `target_busy` and `dial_refused` |
| Pending dials | dialer's user and target's user | at the dial's creation | at the splice or the dial's end | 429 `user_limit`, `pending_dials` |
| Dialer's share | dialer's user towards another target user | pending dials, and spliced connections while their handshake window runs | when the dial fails, the window ends or the connection closes | at the dial only: 429 `user_limit`, `target_share`, with no value |
| `relay.max_relayed_connections` | relay | every dial once, from creation to close | when the dial fails or the connection closes | 503 `relay_full`, `max_relayed_connections` |
| `limits.control_connections` | relay user | at the authenticated request; a trusted-gateway connection only while it carries a request or a stream | at close or when another user's request authenticates; for a gateway, when the request's answer is written or the stream ends | 429 `user_limit`, `control_connections`, and the connection is closed |
| `limits.attempts_per_minute` | relay user | registration and dial requests that pass the attempt check, and accepts and declines that name no dial notified to the user | as each entry leaves the 60-second window | 429 `user_limit`, `attempts_per_minute`, `retry_after_ms` |
| `limits.dials_per_target_per_minute` | relay user and rendezvous id | a dial that passes the check, registered or not | as each entry leaves the window | 429 `dial_rate_limited`, `retry_after_ms` |
| Per-key rates | relay API key | `POST /v2/nonces` and `GET /v2/me` requests, at most `limits.registrations` + 10 per kind | as each entry leaves the window | 429 `rate_limited`, `retry_after_ms` |
| `limits.link_connection_bandwidth`, `limits.file_connection_bandwidth` | one direction of one relayed connection, by the connection's connection type | the cost of every binary message that direction forwards, at the sending relay user's value (`REQ-relay-133`, `REQ-relay-134`) | refilled continuously | none; the sender waits |
| `limits.bandwidth` | relay user | the cost of every binary message the user's side sends | refilled continuously | none; the sender waits |
| `relay.bandwidth` | relay | the cost of every forwarded binary message | refilled continuously | none; every sender waits |
| `limits.quota` | relay user | payload bytes the user's sides send in the quota period (calendar day, week from Monday 00:00 UTC or month from the first day 00:00 UTC), the same bytes the meter counts in `BytesSent` and `QuotaUsed` | at the period's end and when the effective period changes | dialer: 403 `quota_exhausted`, `quota`, with `resets_at`; target at the dial or the splice: 503 `target_unavailable`, `target_busy` and `dial_refused` with `quota`; reaching the quota: 4003 `quota_exhausted` on every relayed connection of the user; a quota of 0 sets no quota |

Every rate is a sliding window of exactly 60 seconds: an entry made at time t leaves at t + 60 s. `retryAfter` is the time until enough entries have left that the count falls below the limit, which is the time the entry that must leave leaves the window; while the limit is unchanged that is the oldest entry, and after a lowered limit it is a later entry than the oldest.

A relay user's state is dropped when it holds no count, no window entry and a full bucket, so the ledger's memory stays bounded by what is held and by the attempt limit. The bucket is refilled to the current time before that check, a seam call checks the user it touched at its end, and a sweep over every user runs at most once per 60-second window, triggered by a seam call with no goroutine and no timer. A user whose last call was an attempt, a per-key request or a refused dial is therefore dropped once its windows empty, even if no later call names that user.

#### Control-plane connections from a trusted gateway

A direct connection is charged to the user of its latest authenticated request, idle or not, from that request until the connection closes or another user's request authenticates on it. When another user authenticates, the old user's charge is released before the new one is checked. A connection from a trusted gateway is charged only while it carries an open registration stream or a request in flight, because a gateway spreads the requests of many clients over pooled connections and charging an idle pooled connection would make one user's count depend on other users' traffic. A request whose user would go above the limit is answered 429 and its connection is closed; a refused charge takes nothing, and closing a connection releases whatever it holds.

#### Per-target windows

The per-target dial-rate windows are kept per relay user as a map from rendezvous id to request times. Every dial request that reaches the per-target check is also an attempt, so a user has at most `limits.attempts_per_minute` ids in the map at once and the map is bounded by the attempt limit. An entry whose window empties is dropped. The pending dials and the places in the dialer's share are a second map, keyed by the target relay user, because the pending-dial limit and the share are counted per target relay user. The per-key windows are kept per key id in the same way.

#### A dial to the user's own registration

When the dialer's relay user and the target registration's relay user are the same, the dial counts once against that user from its creation and once more from the splice, and once against `relay.max_relayed_connections`. It does not count towards the target share. Each byte is charged once, to that user, because each byte has one sending side.

A dial to the user's own registration reserves both of its counts against the user's limit on relayed connections when it is admitted: the limit must have room for the two counts and for the second count of every other admitted, unspliced same-user dial. Other dials see the reservations, so the splice takes the reserved second count without a limit check and an admitted same-user dial is never refused at the splice for this limit. The relay's usage counts the connection once from its creation and twice after the splice. A dial that would not fit both counts is refused at the request with 429 `user_limit` and `relayed_connections`, rather than refused at the splice with `target_unavailable`.

#### Reservations and the handshake window

A reservation is the set of counts one dial holds. From its creation it holds the dialer user's relayed connection, the dialer user's pending dial towards the target's user, the relay's relayed connection and, when the two users differ, a place in the dialer's share of the target user. A dial to the user's own registration also reserves the target user's second relayed connection from its creation, and the splice takes that reserved count; a dial between different users takes the target user's relayed connection at the splice in place of the pending dial. The place in the dialer's share stays until the handshake window ends. A reservation is released exactly once, by whichever ending comes first.

The handshake window is the 20 seconds after the splice. The relay cannot see inside the end-to-end TLS, so it bounds the inner handshake by time: a target Broker closes a new link connection whose first frame has not arrived within 10 seconds, and one whose hello has not completed within 10 seconds after that, so a connection still open when the window ends has completed its hello. The place in the dialer's share counts only while the clock is before the window's end and the reservation is not released; no timer is involved.

```mermaid
stateDiagram-v2
    [*] --> Pending: dial request passes every check, dialer, pending, relay and dialer share counts taken
    Pending --> Accepted: target accepts with a key of the registration's user, both tokens issued
    Pending --> Released: declined, accept_timeout, dialer gone, key invalid, relay stopping
    Accepted --> Pairing: first data connection presents its token
    Accepted --> Released: token_lifetime passes with no data connection
    Pairing --> Forwarding: second data connection arrives, target count taken in place of pending, dialer share kept, 101 to both
    Pairing --> Released: pair_timeout, or the target user at its limit at the splice
    Forwarding --> Forwarding: handshake window ends, dialer share released
    Forwarding --> Released: either side closes, idle_timeout, ping_timeout, write deadline, key invalid, quota used up, relay stopping
    Released --> [*]: counts returned, one log line written
```

The diagram shows the states of one dial and the counts they hold. It cannot show that the pending count towards the target user ends at the splice while the share place survives the splice for the rest of its window, or that a refused splice returns the reservation's counts as though the dial had ended.

#### Check order

A dial is checked in the wire contract's order: the attempt rate, the dialer user's relayed connections, the per-target rate, the dialer user's traffic quota, that a registration exists, the pending dials towards the target user, the dialer's share, the relay-wide relayed connections, the target user's relayed connections and the target user's traffic quota. An attempt is counted for every dial that passes the attempt check, and a per-target entry for every dial that passes the per-target check, whatever a later check decides. The dialer's quota refusal is 403 `quota_exhausted` with `resets_at` set to the period end; the target's quota refusal answers the dialer 503 `target_unavailable` with cause `target_busy` and writes `dial_refused` with `limit: quota` on the target's registration, at most once a minute as the target's relayed-connection refusal does.

A splice of a dial between different users checks the target user's relayed-connection count against its limit and then the target user's traffic quota; when both admit, it counts the target user and moves the pending count to the target, keeping the share place until the window ends. A refusal by the target's quota answers both data connections 503 `target_unavailable` cause `target_busy`, writes `dial_refused` with `limit: quota` on the target's registration and emits the dial failed event with reason `target_busy`. A splice of a same-user dial takes the second count reserved at admission without a limit check, so it is never refused for that user's limit, and checks no target quota either. Neither splice checks the dialer's share, because the dial's place was taken when the dial was created, so a splice is never refused for the share.

#### Bandwidth

Each direction of a relayed connection has one sending side. A binary message costs its payload length and at least 512 bytes. Before the relay writes it, it takes the cost in tokens from the direction's own bucket, then from the sending relay user's bucket and then from the relay-wide bucket, waiting until each has them. A direction's bucket refills at the sending relay user's `limits.link_connection_bandwidth` or `limits.file_connection_bandwidth`, chosen by the connection type stored with the dial; a user's bucket refills at the user's `limits.bandwidth` and the relay-wide bucket at `relay.bandwidth`, each holding at most one second's worth; all start full. A direction's bucket lives as long as its relayed connection. The cost is taken in parts of at most one second's worth, so a bandwidth below the cost of one message still carries data. A part is reserved, waited for and only then is the next reserved; when the context ends during a wait, only the part being waited for is returned to its bucket and the caller reports the time it has waited so far, so a cancelled sender never returns tokens for parts it already consumed and the bucket stays within its capacity. Parts are reserved in the order callers ask, so waiting senders are served in turn and none starves. No connection is closed for bandwidth: when the relay-wide bucket is empty, every sender waits its turn and every relayed connection slows.

The time a sender waits is summed per connection and per relay user. Status shows how many relayed connections wait now and how many of those wait for the relay-wide bucket. A bucket uses the rate in force at each refill, so a changed limit applies to the next refill.

#### The traffic quota

The traffic quota is enforced. `Limits` carries `Quota` and `QuotaPeriod`, and a quota of zero means none. A relay user's `quota_used` is the payload bytes its sides send through the relay, the same bytes the meter counts in `BytesSent` and adds to `QuotaUsed`, not the 512-byte minimum cost. The count covers the calendar day from 00:00 UTC, the week from Monday 00:00 UTC or the month from the first day 00:00 UTC, and `resets_at` is the start of the next period. The meter rolls each user with that user's effective `QuotaPeriod`; when the effective period changes so that the current period start differs from the stored `quota_period_start`, the count resets to zero and the new period start is stored. `quota_used` and `quota_period_start` are persisted with the usage file, and a period boundary passed while the relay is down is applied on the next roll.

A quota is exhausted when `quota > 0` and `quota_used >= quota`. The checks are the dial's fourth check, the quota half of the dial's last check and the quota half of the splice check; a same-user dial checks the quota once as the dialer and skips the target quota check, as a same-user splice does. The dialer's refusal is 403 `quota_exhausted` naming the quota with its reset time, and a target's refusal is a busy target as the limits table states. A check that finds a user's quota used up claims `QuotaUsedUp` once for that user and period and asks to close every established relayed connection whose dialer or target is that user; while a counted message that crossed the quota is still being forwarded, it defers the claim and the close to that forward's completion, so the crossing message is not cancelled before it is forwarded.

In forwarding, the message that brings the user's count to or past the quota is counted and forwarded, then the user's quota is treated as used up: `QuotaUsedUp{User, Quota, ResetsAt}` is emitted once per user per period and every established relayed connection of the user closes with 4003 `quota_exhausted` on both sides and close reason `quota_exhausted`. The forwarder declares that close cause before emitting the event and closing the user's other connections, so a concurrent close frame, timeout or shutdown cannot replace it; its completion runs on every exit path after the count, so the event is emitted even if the connection ends before the write. A message found over the quota before counting is dropped without counting its bytes or forwarding it. The notified state resets when the period rolls, when the quota is raised above the used bytes and when the quota is removed, so a raised quota allows traffic again in the same period. A quota lowered below the used bytes takes effect at the next check: a later dial or splice is refused, and an established connection closes when its next message would be forwarded; no periodic scan runs, so an idle connection closes only by its idle timeout.

### Admission

A connection is **unauthenticated** from its TCP accept until its first request presents a valid relay API key or a valid token. An unauthenticated connection carries at most one request: the relay writes the answer to it and then closes the connection.

A connection is at one **progress level**, from least to most progressed:

1. accepted, with no byte received;
2. TLS handshake in progress, in `self_signed` mode only;
3. TLS complete or, in `off` mode, at least one byte received, with the request headers incomplete;
4. request headers complete, with the credential being checked.

A connection moves only forward through the levels. Eviction, the effective deadline and the per-source limit end it at any level before authentication. A connection to be answered `relay_full` holds no slot.

```mermaid
stateDiagram-v2
    [*] --> L1: TCP accepted, slot free or one evicted
    [*] --> Refused: every held connection within its first second
    L1 --> L2: first TLS byte, self_signed mode
    L1 --> L3: first byte, off mode
    L2 --> L3: TLS complete
    L3 --> L4: request headers complete
    L4 --> Authenticated: valid relay API key or token
    L4 --> Closed: refused or Origin header, answer written then closed
    L1 --> Closed: evicted after its first second, effective deadline, source limit, peer closed
    L2 --> Closed: evicted after its first second, effective deadline, TLS failed
    L3 --> Closed: evicted after its first second, effective deadline, bad request
    Refused --> [*]
    Closed --> [*]
    Authenticated --> [*]: leaves admission, counted against its relay user or dial
```

**Eviction.** A connection cannot be evicted during the first second after its TCP accept. When a connection arrives while `relay.max_unauthenticated` connections are held, the relay closes the evictable connection at the lowest level, and within that level the connection that entered it earliest, then admits the new one; with every held connection within its first second, the new connection is closed at accept.

**Effective deadline.** Each connection keeps the `relay.handshake_timeout` in force at its accept as its base. With `h` connections held in slots and `m` the value of `relay.max_unauthenticated`, the deadline is the base while `2h ≤ m`. Above that it is the base times `1 − 0.8 × (h − m/2) / (m/2)`, reaching one fifth of the base at `h ≥ m` and never falling below the smaller of the base and 1 second. A sweep every 250 ms computes the effective deadline from the occupancy it sees and closes every unauthenticated connection whose age since accept exceeds the shortest effective deadline any sweep has computed for it since its accept, so a shortened deadline applies to existing connections as well as new ones. The allowance never grows back: a batch of closures, or a raised `relay.max_unauthenticated`, does not lengthen the deadline of a connection that was held while the relay was fuller. The deadline applies at every level, level 4 included.

**Order of the checks at accept.** The checks run in this order, and the bookkeeping of the result is one critical section:

1. With `relay.max_connections` connections open, not counting those to be answered `relay_full`, the new connection is marked to be answered `503 relay_full` with `limit: "max_connections"` while fewer than 64 such connections are open, and is closed at accept otherwise. Both count `relay_full`.
2. A TCP peer outside `relay.trusted_gateways` whose source already holds `relay.max_unauthenticated_per_source` connections in slots has its connection closed at accept and counted `source_limit`.
3. With every slot taken, the evictable connection is closed and counted `evicted`, and the new connection is admitted; with none evictable, the new connection is closed at accept and counted `refused_at_accept`.
4. Otherwise the new connection is admitted at level 1.

A connection to be answered `relay_full` holds no slot and no per-source count; whatever ends it counts `relay_full`.

**Client address and source.** The peer address comes from the connection's remote address, and an IPv4-mapped IPv6 address is taken as IPv4. The source is the IPv4 address, or the /64 prefix of an IPv6 address written as a prefix (`2001:db8:1:2::/64`); a remote address that carries no IP address has the source `unknown`. For a peer outside `relay.trusted_gateways` the client address is the peer. For a peer inside them, the client address comes from the header named by `relay.client_address_header`, all its field lines in order: `X-Forwarded-For` and `Forwarded` (names compared case-insensitively) are read as comma-separated entries, and the `Forwarded` entries are the `for=` parameter of each element, which may be quoted, may carry an IPv6 address in brackets and may carry a port, and elements without `for=` are skipped ([REF-forwarded-header](../../references.md)). An `X-Forwarded-For` entry may take the same forms as a `Forwarded` `for=` value: a bracketed IPv6 address and an appended port, the port dropped. The entries are read from the right; entries that parse and lie in `relay.trusted_gateways` are skipped, and the first other entry is the client address if it parses as an IP address without a zone. Any other header name is read as a single address: exactly one value that parses. In every other case (header missing, no entry left, an entry or value that does not parse, `unknown`, an obfuscated identifier) the client address is the peer. Nothing of the header's text is kept.

**Per-source limit.** With a TCP peer outside `relay.trusted_gateways` the source is known at accept, and a connection beyond `relay.max_unauthenticated_per_source` for its source is closed at accept. With a TCP peer in `relay.trusted_gateways` the source is known only when the request headers are complete: the gateway's own address is exempt from the per-source limit, and the limit applies at level 4 to the header's source, closing a connection beyond it. A gateway that reuses one upstream connection for requests of several clients makes the per-source count per connection, not per client. Logs and summaries carry only the resolved client address or source, never the text of a forwarding header.

**Untrusted forwarding.** A request whose TCP peer is outside `relay.trusted_gateways` but that carries `relay.client_address_header`, `Forwarded` or `X-Forwarded-For` is counted. Status carries the number of such requests in the last 10 minutes and the TCP peer seen most recently, and the per-source summary counts them as `untrusted_forwarding`, not part of `count`. This shows an operator a gateway that is in front of the relay but not configured as trusted, which makes every client behind it one source.

**Reason counts.** Each closed unauthenticated connection adds to at most one reason of its source's summary, and to `count` always:

| Field | The connection closed because |
|---|---|
| `evicted` | its slot was taken by a newer connection |
| `refused_at_accept` | every held connection was within its first second |
| `deadline` | the effective handshake deadline passed, including a client that sent nothing |
| `peer_closed` | the client closed or reset it before a complete request, as a port scan or a TCP health check does |
| `source_limit` | its source held `relay.max_unauthenticated_per_source` connections |
| `relay_full` | `relay.max_connections` was reached |
| `tls_alert` | in `self_signed` mode, the client aborted the TLS handshake with an alert, as a Broker does that does not trust the relay's self-signed certificate |
| `tls_relay_v1` | in `self_signed` mode, the client offered ALPN `peers-relay/1` and no protocol the relay serves |
| `tls_failed` | in `self_signed` mode, any other TLS failure |
| `not_http` | the first bytes were not an HTTP request |
| `bad_request` | a malformed request, a request with an `Origin` header, a method the endpoint does not take, headers over 8 KiB, or a body over 4 KiB before authentication |
| `key_missing`, `key_unknown` | the request was refused with that code |
| `token_invalid` | a data connection presented a token refused as `token_invalid` |

A close with no reason adds to `count` and to no reason. Each summary lists at most 100 single sources, those with the highest `count`, and one `other` entry summing the rest; every single-source entry has `sources` 1. The table between two summaries holds at most 4096 sources: a source first seen while it is full adds to the `other` entry only, its count, its reasons and one to `other`'s `sources` for each record, because a source outside the table is never remembered. `other`'s `sources` is one for each source in the table that is folded into it and one for each record of a source beyond the table, so it is an upper bound on the number of distinct sources it covers rather than that number. A source with only untrusted forwarding is listed like any other, and the summary resets the counts.

Admission by eviction still lets an attacker with many sources evict honest connections that need more than a second to progress, and close new connections at accept by a flood of them, which a gateway or the network in front of the relay must absorb.

### Forwarder and meter

A relayed connection joins two data connections, one held by the dialer and one by the target. Each carries binary messages of the two Brokers' end-to-end TLS byte stream; message boundaries carry no meaning and the relay may re-chunk. Only a binary message sent as one frame with the final bit set and at most 32 KiB is forwarded. A text message closes the side that sent it with `text_message`, a larger message with `message_too_big`, and an empty binary message, a fragmented message or any other framing fault with `protocol_error`; the other side closes with `peer_closed`. The relay sends one Pong per side per second for the Pings that side sends, carrying the Ping's payload, and leaves further Pings in that second unanswered. Every Ping, Pong and close frame a side sends counts as a control frame, except a Pong that answers a Ping the relay sent to that side; a side that sends more than two counted control frames within one second closes with `protocol_error`.

The forwarder holds one buffer of 32 KiB per direction, taken from a pool when forwarding starts and returned when the relayed connection ends. It holds no other copy of the relayed bytes. Each direction reads one message from its sending side into that buffer, counts its payload bytes to the sending side's relay user, takes the message's cost in bandwidth tokens from that user's bucket and then from the relay-wide bucket, adds the time waited to the connection's and the user's throttled time, and writes the payload to the other side; the direction's bucket is taken before the user's and the relay-wide ones. The context of a bandwidth wait ends when the relayed connection ends, and its error ends the direction. Control frames cost no tokens and add no usage; the payload bytes are counted when read, before they are written.

Each side has a Ping timer of 30 seconds, a frame deadline of 60 seconds, and a write deadline of 30 seconds for payload, Ping, Pong and close frames alike. A side that sends no frame of any kind for 60 seconds closes with `ping_timeout`; a relayed connection on which no payload byte passes in either direction for `relay.idle_timeout` closes on both sides with `idle_timeout`; a write that does not return within 30 seconds closes that side with `write_timeout`. The other side of such a close always closes with `peer_closed`. The idle timeout is read each time its timer is armed, so a changed value applies the next time the timer starts. While a direction waits for tokens, the sending side's frame and Ping timers pause and resume with the time they had left, and the idle timer does not fire. A bandwidth wait therefore never ends a connection.

A side that sends a close frame or fails ends the relayed connection with `peer_closed`: that side closes with the cause for a side that closed itself and the other with `peer_closed`. The control plane ends a relayed connection by cancelling its context with `key_invalid`, `quota_exhausted` or `relay_stopping`; both sides close with that cause, and a cancellation without one counts as `relay_stopping`. The forwarder closes a side by a close cause; the control plane maps each cause to its close code and reason string.

A data connection exposes five calls: read one frame into a buffer, write a payload, send a Ping, answer a Ping with a Pong, and close with a cause. A read returns a payload only for one complete binary message; every other frame returns an error naming its kind, and any other error means the connection failed. `Close` is idempotent, the first cause winning, and makes a pending call return an error.

The meter keeps the relay user's and the relay's cumulative counters: payload bytes sent, relayed connections opened, and the time the user's sides waited for bandwidth. It also keeps the current quota-period counters, counted per user with that user's effective `QuotaPeriod` and rolled when the current period start under it differs from the stored `quota_period_start`, which also covers a changed effective period. Every quota path reads the clock after taking the meter's mutex and uses that one reading for the roll and the reported reset time, so a call waiting on the mutex cannot roll a newer period back. The meter never calls the limit source or takes the ledger mutex while holding its own mutex: it reads the effective quota limits before taking its mutex, and the ledger's quota check reads the meter through a method that takes the effective limit as an argument, so the lock order is always the ledger's mutex before the meter's. A user's first count sets its `since` time. The control plane calls the meter's save each minute and at stop; it writes a snapshot through `UsageStore` with the current time only when a persisted counter changed, holding no lock across the store, and a failed save leaves the change pending for the next call. Saves run one at a time: a save marks a save in progress under the meter's mutex, and a save that finds one in progress waits for it without holding a lock, then writes the counters as they are then. A load continues from the stored counters; a store error that wraps `ErrUsageRestored` continues from the counters the store restored and raises `usage_restored`, whose message names the snapshot's `SavedAt`, and any other load error starts from zero and raises `usage_reset`. The meter reports either warning once, keeps it until the engine stops and never clears it. Each usage interval the meter reports one line per relay user that holds a registration or relayed connection, was marked active, sent a byte, opened a relayed connection or waited for bandwidth since the previous line, then one relay line; a user with a quota has its `QuotaUsed` on that line. Crossing the quota counts the message and marks a crossing message in flight; the meter claims `QuotaUsedUp` once per user per period and asks to close the user's connections only after the last in-flight crossing message reports completion, with the notified state reset by a period roll, a raised quota above the used bytes or the removal of the quota; the meter passes the exhaustion to the control plane outside its mutex, which emits the event and closes the user's connections outside the ledger mutex. When the control plane adopts a new user source, the counters of a relay user the source no longer holds are dropped, so a user removed and added again starts from zero; a forwarding direction still charging that user does not recreate the counters until the user opens a relayed connection, is marked active again, or the next user source is adopted. No event carries a key, key hash, token, nonce, signature, public key, refused rendezvous id, forwarding header text or relayed byte.

### Control plane

The control plane serves `GET /v2/info`, `GET /v2/me`, `POST /v2/nonces`, `POST /v2/registrations`, `POST /v2/registrations/{registration_id}/keepalive`, `POST /v2/dials`, `POST /v2/dials/{dial_id}/accept`, `POST /v2/dials/{dial_id}/decline` and `GET /v2/connect` over HTTP/1.1, and holds the registry of live registrations and dials. Every request is checked in one order: the `Origin` header, then the path and method, then a declared body over 4 KiB, then the credential, then the per-user control-plane connection limit, then the per-key rate of nonces and `me`, then the endpoint's own checks. `POST /v2/dials` requires `purpose`, `link` or `file`, and refuses a body without it, or with another value, as `bad_request`; the dial keeps the connection type, the `dial` event carries it to the target, and the forwarder of the splice reads it (`REQ-relay-135`). Every response carries `Cache-Control: no-store` and no `Access-Control-*` header; a 401 carries `WWW-Authenticate: Bearer error="invalid_token"`; a response with `retry_after_ms` carries `Retry-After` in whole seconds, rounded up. A refusal whose 401, 403, 404 or 429 it is closes the connection after the answer, as does every answer before the credential was accepted and every answer to `GET /v2/info`.

A registration is validated in the protocol's order: the body decodes and the rendezvous id has the fixed form, the relay user's attempts are below `limits.attempts_per_minute`, the named address equals the relay's canonical address, the nonce was issued to the relay user and is unexpired and unused, the public key is canonical and not of small order and the rendezvous id is derived from its fingerprint, and the signature verifies over `relayproto.RegistrationStatement`. The nonce is used up from its check on, an attempt is counted from its check on, and the id is never logged when refused. The registration then lives as its Server-Sent Events stream, `registered` first with the values in force at creation, a `heartbeat` every `HeartbeatInterval`, and at most 64 queued events; a write that does not complete within `StreamWriteTimeout` ends the registration. One registration exists per rendezvous id: a second one takes effect when its `registered` event is written, then the relay writes `superseded` on the old stream and closes it, releasing the old registration's count only if the old stream is a different user's; a failed write of the new `registered` restores the old registration: if a later registration already holds the rendezvous id the old one is superseded, and if the later one has ended the old one is restored and takes a count again. A keepalive answers 204, is ignored within 5 seconds, and answers 404 `registration_not_found` for another user's or an ended registration. A registration ends when no keepalive arrives for `RegistrationTimeout`, when its stream closes or fails to write, when superseded, or with `key_invalid` or `closing`.

A dial is checked in the protocol's order through one critical section of the limits ledger, and its reservation is held in the registry. The dialer's request is held open until the target accepts, declines, the accept timeout passes, a key of the dial becomes invalid, the relay stops, or the dialer abandons the request; the outcomes and the events the target's stream receives are the ones the limits ledger's dial state diagram shows. The `dial` event carries only the dialer tag and the endpoint list, the decline reason lives only in the log as the `DeclineReason` of the dial failed line, and a full event queue answers the dial with the outcome another path gave it, or `no_answer` when this path ended it, without touching the stream, and reports the dial once. The accept and the decline are answered only for a dial notified to the caller's relay user; any other counts an attempt and is answered 429 `user_limit` or 404 `dial_not_found`. A dial from a Broker of one relay user to a Broker registered there under a different relay user that is at `limits.relayed_connections` is refused, and at the dial the relay writes `dial_refused` with that limit and the dial's dialer tag on the target's registration, at most once a minute per limit and registration; a refusal within that minute writes nothing (`REQ-broker-config-137`). A refusal found at the splice writes the same event on the target's registration, with no requirement behind that write. A dial between two Brokers of the same relay user is refused to the dialer and writes nothing on the target's registration.

The two data connections of an accepted dial present their one-time tokens at `GET /v2/connect`. The token's form, the dial record its dial id names, the MAC computed with that record's relay user and key id, and its expiry are checked before the upgrade; relayws.Accept answers 400 `bad_request` for a request that is not an upgrade with the subprotocol; then the token takes its purpose's single slot, and a slot taken meanwhile is answered 401 `token_used`. The token is the `prt_`-prefixed base64url of version 2, its purpose, the dial id, the expiry in Unix milliseconds and an HMAC-SHA256 over the first 26 bytes, the relay user and the key id. A data connection waits for its peer until `PairTimeout` from its own arrival and is then joined through the limits ledger's splice check; the two sides are completed together and forwarded, and a pair timeout or a splice refusal is answered 503 `pair_timeout` or `target_unavailable` `target_busy`. A dial that is accepted but never paired ends at `TokenLifetime` with `token_lifetime`.

In self-signed mode the engine terminates TLS with TLS 1.3 as its only version and ALPN `http/1.1` as its only protocol; a handshake failure is counted as `tls_relay_v1` when the ClientHello offers `peers-relay/1` and not `http/1.1`, `tls_alert` when the client aborted with an alert, `deadline` when the admission deadline ended it, `peer_closed` when the client closed or reset it, and `tls_failed` otherwise.

The engine calls `EventSink.Event` synchronously and outside every lock that guards its state; the warning events it derives are emitted under the warnings mutex, which orders a raise and its clear. It bounds `RequestRefused` to ten per relay user per minute and reports the rest in one `RequestRefusalsSuppressed` when the minute ends, reports `UnauthenticatedSummary` once a minute from admission's summaries and the pending counts at `Shutdown`, and raises and clears the `connection_caps` and `untrusted_forwarding` warnings it derives from its own state; the meter's `usage_reset` and `usage_restored` warnings are listed but never cleared.

Three test injection points can be installed only in a build with the `peers_testenv` tag; a release build has no way to set any and compiles the call sites as no-ops. `registeredWriteTestHook` runs at the start of the registered event write, after the registration is installed and before any byte is written, and can hold the write or make it fail. `afterFinishSnapshotTestHook` runs in `SetUsers`'s `finish` after it takes its snapshot of registrations and dials and releases the shared mutex, before it ends any of them, and can hold the finish. `afterDialsUnlockTestHook` runs in `handleDials` after the dial is recorded and the shared mutex is released, before its event is queued, and can end the registration or hold the handler. A test uses them to time a supersession against the registered write, to exercise the failed-write rollback, to pair a dial in the window `endAcceptedDial` re-checks, and to end a registration between the dial's recording and its queue send, without real-time waits.

A `peers_testenv` build also reads `PEERS_TEST_RELAY_TIME_DIVISOR`, so an end-to-end test waits out divided durations instead of the real ones. An integer of at least 2 divides the heartbeat interval a registration stream runs at and advertises in `registered`; the period of the per-minute tasks, which flush the refusal windows, emit the summaries, sync the warnings and save the usage; `UsageLogInterval` as the usage loop arms it; the data-connection ping interval, frame timeout and write timeout, whether taken from the defaults or from the values that override them; and the control-frame window. An unset, empty, non-integer or below-2 value divides nothing, so a `peers_testenv` build without the variable behaves as a release build, and a release build has no such variable. The division happens where a duration is used, after validation, so the configuration keys keep their undivided values and bounds. `RegistrationTimeout`, the registration keepalive spacing, the handshake and accept timeouts, `TokenLifetime`, `PairTimeout`, `StreamWriteTimeout`, the relayed connection idle timeout, the bandwidth bucket's one-second depth, the per-minute rate windows that truncate time to the minute, and the relay program's file watches and version check stay undivided, so a test that sets the factor still works against Brokers and programs whose own intervals are real.

A `peers_testenv` build's default engine clock is `SystemClock` plus the Go duration in the file `PEERS_TEST_RELAY_CLOCK_OFFSET_FILE` names: the file is read on every `Now`, so a changed file moves the clock at once, and an unset variable, a missing or unreadable file or content that is not a Go duration adds no offset. A release build has no such variable and uses `SystemClock` unchanged. A test uses it to advance the relay past a quota period boundary and pair again.

### Embedding as an http.Handler

Served through Handler, the engine sees requests, not connections: admission before authentication, the per-source limit, Config.MaxConnections, the per-user limit on control-plane connections, the idle close of authenticated connections and the closing of a connection after the answers that close one are not applied, and a program that embeds the handler must provide equivalent protection in its own server. The client address of a request served through the handler comes from the request's remote address under the same trusted-gateway rule and is used only in events.

## Concurrency and Transaction Boundaries

The control plane's registry and the limits ledger share one mutex, held only to check and update tables and counts; admission and the meter each have their own. No lock of the engine is held across a network read or write, a bandwidth wait, the closing of a connection, or a call into `UsageStore` or `EventSink`, except that the warnings mutex is held across a warning event's `EventSink` call so that a raise and its clear cannot be emitted out of order; it guards no other state.

Each dial's checks and its reservation are one critical section under the shared mutex, and each splice's check and counts another. `LimitSource.LimitsFor` is called under that mutex, so it must return without blocking and must not call into the engine. A bandwidth wait holds no lock: the ledger takes the mutex only to read limits and to check and update a bucket.

Eviction and the admission of the new connection are one critical section under admission's own lock, which is never held across a read, a write or the closing of a connection.

The forwarder's termination state and its count of directions waiting for tokens sit under one mutex; each direction accumulates the bytes it read without a lock, and the two totals are read after both directions have returned. Each direction's control-frame window and unanswered Pings sit under its own mutex, and each pausable timer under its own. The forwarder holds no lock across a read, a write or a bandwidth wait, and before it returns it stops its timers and waits for a callback that has already started to finish. The meter holds its mutex only to read or update counters, calls `UsageStore` and `EventSink` outside it, and runs its saves one at a time. A data connection's `Close` is idempotent, so a direction that wakes after the relayed connection ended does not close a side twice.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Limits ledger | Implemented | `pkg/relay/ledger.go` `newLedger` |
| Admission | Implemented | `pkg/relay/admission.go` `newAdmission` |
| Forwarder and meter | Implemented | `pkg/relay/forward.go` `forward`, `pkg/relay/meter.go` `newMeter` |
| Control plane | Implemented | `pkg/relay/server.go` `New` |
| Traffic quota (REQ-relay-099) | Implemented | `pkg/relay/ledger.go` `quotaRefusal`, `pkg/relay/ledger_dials.go` `dial`, `splice`, `pkg/relay/meter.go` `addCounted`, `finishCrossing`, `quotaState`, `rollQuotaLocked`, `pkg/relay/forward.go` `quotaUsedUp`, `finishQuotaCrossing`, `pkg/relay/server.go` `handleQuotaExhausted`, `closeUserConnections`, `pkg/relay/clock_testenv.go` `offsetClock` |
| The connection type of a dial | Implemented | `pkg/relay/registry.go` `handleDials` |
| Per-connection bandwidth by connection type | Implemented | `pkg/relay/ledger_bandwidth.go` `takeBandwidth`, `pkg/relay/forward.go` `forwardMessage` |
