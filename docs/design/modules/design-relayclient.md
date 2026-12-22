# relayclient

`relayclient` is the [Broker](../../glossary.md)'s side of relay protocol version 2. For every relay entry in the Broker's configuration it keeps one record: it probes the relay, holds the [registration stream](../../glossary.md) for an entry set to register, computes the [relay state](../../glossary.md) and its detail, dials through the relay for [link](design-link.md) and [pairing](design-pairing.md), accepts [dial notifications](../../glossary.md) within budgets and hands the [data connections](../../glossary.md) to `link`. It owns everything outside a [relayed connection](../../glossary.md), from TCP up to the 101 that opens a data connection, and nothing inside it: the inner TLS handshake and the pairing or link protocol are `link`'s and `pairing`'s, exactly as on a direct connection.

The wire contract, the endpoints, the codes and the forms a Broker accepts are in [relayproto](design-relayproto.md); the canonical address and the [rendezvous id](../../glossary.md) are in [relayaddr](design-relayaddr.md); the WebSocket framing is in [relayws](design-relayws.md); the relay program is in [relay](design-relay.md).

On a first read, take State at a Glance under Core Data Structures, then the Worked Example and Waiting Between Attempts under Core Algorithms and Flows. The External Interface Contract and the message and detail tables under Error and Failure Semantics are reference.

## Responsibilities

- Reach every connection it makes to a relay, a control request, a registration stream or a data connection alike, through the HTTP proxy the environment names for that relay, and report a failed proxy step as that relay's failure (`REQ-relay-118` to `REQ-relay-132`).
- Hold a [registration stream](../../glossary.md) at every relay whose entry is set to register, verifying the relay's certificate inside the TLS handshake before the [relay API key](../../glossary.md) is sent (`REQ-relay-006`), and keep the registration alive with a keepalive and the stream's heartbeats (`REQ-relay-078`).
- After a registration fails or is lost, register again without user action: the first attempt after a loss after only a random offset, later attempts within `link.reconnect_grace` spaced by `link.reconnect_min`, and otherwise by a wait that grows from `link.reconnect_min` to `link.reconnect_max`, never below a wait the relay states and never above the 10-minute cap (`REQ-relay-012`, `REQ-relay-030` to `REQ-relay-033`, `REQ-relay-072`, `REQ-relay-106`).
- Stop registering at and dialing through a relay that rejects the relay API key on any request or on the registration stream, or that supersedes the registration the Broker currently uses, whatever the entry's registration setting; ignore a supersession notice on a stream the record no longer uses; resume when that relay's entry changes or the Broker restarts (`REQ-relay-034`, `REQ-relay-036`, `REQ-relay-050`, `REQ-relay-100`).
- Report each configured relay's relay state, exactly one of `registered`, `registering`, `registration failed` and `registration off`, and its detail: the latest registration failure with the waiting text, the stop, or for a relay with registration off the latest dial failure and whether dialing has stopped (`REQ-broker-discovery-020` to `REQ-broker-discovery-025`).
- Keep the latest dial to this Broker that a relay reports refusing at the relay user's limit as a notice naming the time and the limit, for one hour (`REQ-broker-config-137`).
- Dial a rendezvous id through a configured relay with the [connection type](../../glossary.md) the caller names, `link` or `file`, and return the data connection, or a failure naming one of the reasons of `REQ-relay-016` that arise at the relay; fail without connecting when no entry names the relay, when the record is stopped, or while a wait the relay stated for a dial or a rendezvous id is running (`REQ-relay-016`, `REQ-relay-053`, `REQ-relay-056` to `REQ-relay-058`).
- Accept each [dial notification](../../glossary.md) on the current registration stream within the budgets per [dialer tag](../../glossary.md) and per record, decline it `busy` or `unsupported_protocol` when a budget is full or no data-plane protocol is usable, and hand the opened data connection to `link` with the connection type the dial event carries (`REQ-relay-005`, `REQ-relay-075`, `REQ-broker-pairing-043`).
- Count this Broker's relayed connections of connection type `file` per relay, dialed and accepted together across all peers, an accepted one only once `link` has authenticated the peer and admits it, and refuse a `file` dial, decline a `file` dial notification and refuse an admission beyond half of the relayed-connection limit the relay reports for this Broker's relay user, so that file transfers never take the relay slots a link needs to come back and unauthenticated dials cannot hold the cap (`REQ-file-transfer-041`, `REQ-relay-135`).
- Check every value a relay sends against its fixed form before showing, logging or using it, name a value that fails and never its content, and never follow a redirect (`REQ-relay-107`).
- Report a relay that names a canonical address other than the entry's at `GET /me` as still usable for dialing and stop registration at it until the entry changes (`REQ-relay-080`).
- Report whether any relay registration is held, which decides whether a Broker that does not listen can create a pairing key (`REQ-broker-pairing-036`, `REQ-broker-pairing-041`).
- Apply a change of relay entries while the Broker runs: a changed or added entry starts afresh, a removed entry's streams end.

### Non-Responsibilities

- Does not run the inner TLS handshake, check the other Broker's identity, or run `Hello` or the pairing handshake; `link` and `pairing` do, and `link` reports an endpoint that is not the expected Broker.
- Does not choose which relay addresses to dial or in which order; `link` orders a peer's candidates, and `pairing` holds them.
- Does not compose the [advertised address](../../glossary.md) list; `config` adds a relay address for every entry set to register, whatever its relay state (`REQ-broker-config-077`).
- Does not store relay entries or API keys and does not validate them; `config` does.
- Does not rewrite the entry with the canonical address a relay states; the entry's address decides the rendezvous id and the advertised relay address, so only a person changes it.
- Does not map its results into the local interface, tool results or terminal output; [broker](design-broker.md) does.
- Does not own the send semantics of a link while it reconnects, nor the peer reachability states; those requirements are `link` and `broker`'s, and the client supplies only the causes they report.
- Does not retry a dial: a pairing that fails through a relay is not retried (`REQ-relay-051`), and `link` decides when the next redial happens.
- Does not persist anything: a stopped relay is a fact of the running process only.
- Does not speak SOCKS, accept a proxy configuration key, or route anything but a connection to a relay through a proxy.

## External Interface Contract

Called by `broker`, which constructs and wires it, and through narrow interfaces by `link` and `pairing`. The signatures are stable within the repository; the relay states, the details and the failure texts are shown to people and agents and are stable.

```go
// New constructs a client that has not started; it opens no connection.
func New(opts Options) (*Client, error)

type Options struct {
    Identity     Identity             // broker adapts *pairing.Pairing to it
    Settings     Settings             // config's relay entries and link timings
    OnAccepted   func(conn net.Conn, purpose Purpose) // receives each accepted data connection and its purpose; broker wires link.AcceptRelayed
    RootCAs      *x509.CertPool       // nil: the system roots
    Clock        Clock                // nil: the real clock
    Rand         *rand.Rand           // nil: seeded from the operating system; the source of wait offsets
    Logger       *slog.Logger
    Version      string               // User-Agent version; empty means peers/dev
    OnRegistered func(relay string)   // called with the entry's address each time a record becomes live
    OnAttemptWait func(when time.Time) // called with the time of each registration attempt as it starts, on its own goroutine; never for a probe or registration-off wait
    EntrySource  EntrySource          // where the entries come from, which decides the remedy the texts name; the zero value is EntryFromConfigFile
    PersistDir   string               // the embedded Broker's persistence directory; empty without one
}

type EntrySource uint8 // EntryFromConfigFile, EntryFromStartupOption

type Identity interface {
    PublicKey() []byte          // the Ed25519 identity public key
    Fingerprint() [32]byte
    Sign(data []byte) []byte    // Ed25519 with the identity key
}

type Settings interface {
    Relays() []config.RelayEntry   // in file order
    ReconnectMin() time.Duration
    ReconnectMax() time.Duration
    ReconnectGrace() time.Duration
    DialTimeout() time.Duration
}

type Clock interface {
    Now() time.Time
    AfterFunc(d time.Duration, f func()) (stop func() bool)
}
```

The `Clock` is the time source of every wait and time limit of the client, except the HTTP transport's own idle and response-header timeouts, which `net/http` measures in real time. A test that drives the client's clock can wait for the channel the client reports each live loop's timer arm on, so it advances the clock only after the arm.

```go
func (c *Client) Start()
func (c *Client) Reconfigure(entries []config.RelayEntry)
func (c *Client) Dial(ctx context.Context, relay, id string, purpose Purpose) (net.Conn, error)
func (c *Client) Usable(relay string) bool
func (c *Client) RegisteredSince(relay string) time.Time
// AdmitFile counts c, an accepted connection of type file, toward its relay's cap on
// file-transfer connections until c closes; it fails FileConnectionsFull at the cap.
func (c *Client) AdmitFile(conn net.Conn) error
func (c *Client) AnyRegistered() bool
func (c *Client) States() []Status
func (c *Client) Close()

type Status struct {
    Name, Address   string
    State           State
    Detail          string
    Stopped         StopCause     // NotStopped while the relay is in use
    RegisteredSince time.Time     // zero unless registered
    NextAttempt     time.Time     // zero when no attempt is scheduled
    RelayAsked      time.Time     // the wait the relay stated, uncapped
    Capped          bool          // whether that wait was capped at 10 minutes
    DialWaitUntil   time.Time     // zero when no dial wait runs
    Notice          string        // the dial-refused sentence of the last hour, or empty
    Facts           *RelayFacts   // nil until GET /me has answered for the current record
    Proxy           string        // the proxy host:port the entry's connections go through; empty when direct, never a user or password
}

type RelayFacts struct {
    Canonical, User, KeyID string
    Limits                 relayproto.MeLimits
    Usage                  relayproto.MeUsage
    AsOf                   time.Time
}

// Purpose is a relayed connection's connection type; the relay applies its per-connection
// bandwidth by it, and link checks it against the connection's first frame.
type Purpose = relayproto.Purpose
const (
    PurposeLink = relayproto.PurposeLink // a link or a pairing handshake
    PurposeFile = relayproto.PurposeFile // a file-transfer connection
)

type State uint8
const (
    Registering State = iota + 1 // "registering"
    Registered                   // "registered"
    RegistrationFailed           // "registration failed"
    RegistrationOff              // "registration off"
)

type Error struct {
    Reason        Reason
    Stopped       StopCause
    KeyRefusal    KeyRefusal
    Relay         string        // the canonical host:port the operation named
    Name          string        // the entry's name; empty for NoKey
    RetryAfter    time.Duration // the wait still to run, when the failure states one
    Limit         string        // the wire limit value, or dials_per_target_per_minute; LimitName gives the Broker's name
    LimitValue    int64         // the value GET /me reported; 0 means unknown
    ResetsAt      time.Time     // for QuotaExhausted
    DialWaitUntil time.Time     // when the dial wait this failure started, or the held dial ran into, ends; zero when none
    Canonical     string        // the relay's canonical address when it differs from the entry's
    Code          string        // the relay's validated error code; empty for a Broker-detected failure
    Cause         error         // the underlying network, TLS or protocol error
}

func (e *Error) LimitName() string // the Broker's name for Limit, the name Error() writes; empty when Limit is empty or unknown

type Reason uint8
const (
    ReasonNone Reason = iota // only with Stopped == StoppedSuperseded
    Unreachable
    CertificateUnverified
    KeyRejected
    NoKey
    TargetNotRegistered
    UserLimit
    CannotJoin
    RelayFull
    QuotaExhausted
    FileConnectionsFull // this Broker's relayed file-transfer connections through the relay are at their cap
)

type StopCause uint8
const (
    NotStopped StopCause = iota
    StoppedKeyRejected
    StoppedSuperseded
)

type KeyRefusal uint8
const (
    KeyUnknown KeyRefusal = iota + 1
    KeyRevoked
    UserDisabled
)

type Addr struct {
    Relay     string // canonical host:port
    DialerTag string // empty for a dialed connection
}

type CloseError struct {
    Code   int
    Reason string
}
```

A failed proxy step is an `Unreachable` error whose cause names the step; `Status.Proxy` gives the proxy's host and port for display, never its user or password, and is empty when the entry is reached directly (`REQ-relay-128` to `REQ-relay-131`).

A connection that `Dial` returns or `OnAccepted` receives is a data connection handed out as a `net.Conn` whose bytes are the payload of the WebSocket binary messages. Its `RemoteAddr()` is an `Addr`: `Network()` is `relay`, and `String()` is `relay://<host:port>` for a dialed connection and `relay://<host:port>#<dialer tag>` for an accepted one (`REQ-broker-pairing-043`). The `#` keeps an accepted connection's remote address apart from a relay address, which never contains one. A close frame from the relay makes `Read` return a `*CloseError` with the code and, when it is the protocol's reason for that code, the reason string.

`link` uses the client through its interface `link.RelayDialer`, which `*Client` satisfies with `Dial`, `Usable`, `RegisteredSince` and `AdmitFile`; `link` dials a link or a pairing with `PurposeLink` and a file-transfer connection with `PurposeFile`, and admits an accepted file-transfer connection with `AdmitFile`; `link` reads `RegisteredSince` to tell whether it already held a registration at a relay when a relayed dial was interrupted. When a dial fails with a `UserLimit` error, `link` records the error's `LimitName()`, not `Limit`, so the peer status detail names the limit as `Error()` does. `pairing` uses `AnyRegistered` through a function `broker` installs. `broker` builds each relay's row of the Relays table and the `relays` item of `list_brokers` from `States`, maps an `*Error` from a pairing to its relay failure reason with the message of `Error()`, and wires `OnAccepted` to `link.AcceptRelayed` and `OnRegistered` to `link.KickRelay`.

## Dependencies

| Dependency | Use |
|---|---|
| [config](design-config.md) | `config.RelayEntry` and the settings interface; `broker` adapts the configuration to `Settings` |
| [relayaddr](design-relayaddr.md) | the rendezvous id to register under, and the canonical form to find an entry for a relay |
| [relayproto](design-relayproto.md) | the paths, codes, request and answer bodies, the registration statement, the decoders and the form checks |
| [relayws](design-relayws.md) | the WebSocket client handshake and framing of a data connection |
| `internal/netdial` | the TCP dial of every connection, carrying the purpose a test build sends to the dial proxy |

`relayclient` imports neither `link` nor `pairing`: the identity arrives through the `Identity` interface and accepted data connections leave through the `OnAccepted` callback, both wired by `broker`, so the dependency runs from `broker` and `link`'s interface down to `relayclient` and never back. It imports nothing of `relay`: it speaks relay protocol version 2 through `relayproto` and `relayws`.

`broker` constructs the client after `pairing` is open, gives it the version this process reports, wires `OnAccepted` to `link.AcceptRelayed`, wires `OnRegistered` to `link.KickRelay`, gives it to `link` as its relay dialer, subscribes `Reconfigure` to relay entry changes, and starts it once `link` can accept connections. In a local-only degraded run, in which `link` does not listen, `broker` does not start it, so the Broker holds no relay registration and takes no dialed connection either; `Dial` does not depend on `Start`, so dials through a relay to peers for which the Broker is the dialer still work.

## UML Diagrams

The diagram below is a record's position in its registration loop, and the relay state each phase shows. A record set to register moves through `probe`, `nonce`, `register`, `live` and `wait`; a key refusal, an address mismatch or a supersession leaves it `halted`, and only a change of the entry or a restart of the Broker starts a fresh record.

```mermaid
stateDiagram-v2
    state "probe" as Probe
    state "nonce" as Nonce
    state "register" as Register
    state "live" as Live
    state "wait" as Wait
    state "halted" as Halted
    [*] --> Probe: record created, register true
    Probe --> Nonce: canonical address equals the entry address
    Probe --> Halted: canonical address differs, or a key refusal
    Probe --> Wait: relay unreachable, certificate failure or protocol error
    Nonce --> Register: nonce obtained, statement signed
    Nonce --> Wait: failure other than a key refusal
    Nonce --> Halted: key refusal
    Register --> Live: event registered read
    Register --> Wait: refusal or failure other than below
    Register --> Halted: key refusal or address_mismatch
    Live --> Wait: stream lost, closed, closing event, protocol error, or keepalive 404
    Live --> Halted: superseded or key_invalid on the current stream, or a key refusal on any request
    Wait --> Nonce: wait over, canonical address known
    Wait --> Probe: wait over, canonical address unknown
    Halted --> [*]: entry changed or Broker restarted
```

The diagram below computes the wait before the next registration attempt.

```mermaid
flowchart TD
    F["attempt failed or registration lost"] --> K{"key refusal, supersession or address mismatch?"}
    K -- yes --> H["halted: no further attempt"]
    K -- no --> L{"registration lost?"}
    L -- yes --> Z["n = 0, loss time recorded; wait = uniform offset in 0 to reconnect_min/2"]
    L -- no --> G{"within reconnect_grace of the latest loss?"}
    G -- yes --> B1["base = reconnect_min; n unchanged"]
    G -- no --> B2["base = min of reconnect_min x 2^n and reconnect_max; n = n + 1 after a failed attempt"]
    B1 --> M
    B2 --> M{"user_limit, relay_full, certificate, unsupported_version or bad_registration?"}
    M -- yes --> X["base = reconnect_max"]
    M -- no --> R
    X --> R{"relay stated a wait?"}
    R -- yes --> C["asked = min of the stated time and now + 10 minutes; base = max of base and asked"]
    R -- no --> O["wait = base + uniform offset in 0 to base/2"]
    C --> O
```

The diagram below is the relay certificate check, run inside every TLS handshake before any request is written.

```mermaid
flowchart TD
    S["relay certificate chain"] --> V{"verifies against the roots for the entry's host?"}
    V -- yes --> OK["accepted"]
    V -- no --> T{"relays.name.trust_self_signed?"}
    T -- false --> SS{"leaf self-issued with a valid signature by its own key?"}
    SS -- yes --> E1["refused: the relay presents a self-signed certificate, with the remedy"]
    SS -- no --> E2["refused: the fixed sentence for the cause"]
    T -- true --> L{"leaf self-issued, self-signed, within validity, names the entry's host?"}
    L -- yes --> OK
    L -- no --> E3["refused: the fixed sentence for the cause"]
```

The diagram below is one dial notification accepted within the budgets.

```mermaid
sequenceDiagram
    participant R as Relay
    participant C as relayclient record
    participant L as link
    participant P as pairing
    R-->>C: event dial, dial_id, dialer_tag, endpoints
    C->>C: validate the event, dialer_tag included, an invalid event ending the stream
    alt tag has 4 accepts in flight, or record has 16
        C->>R: POST /v2/dials/{dial_id}/decline, busy
        R-->>C: 204
    else no usable endpoint in the event
        C->>R: POST /v2/dials/{dial_id}/decline, unsupported_protocol
        R-->>C: 204
    else within budget, endpoint chosen
        C->>R: POST /v2/dials/{dial_id}/accept
        R-->>C: 200 token
        C->>R: GET /v2/connect, Upgrade websocket, Bearer token
        R-->>C: 101 when the dialer's side arrives
        C->>L: OnAccepted, remote address relay://host:port#tag
        L->>L: unauthenticated limits per relay and tag, per relay, overall
        L->>P: pairing request, source relay://host:port#tag
        P->>P: attempt limits per relay and tag, per relay, overall
    end
```

The four diagrams below are one registration, a dial through to spliced data, a key revoked while a link is up, and the registration stream dropping and resuming. Every request passes a gateway when one is deployed; the gateway forwards requests and responses unchanged and is left out of the first three.

```mermaid
sequenceDiagram
    participant T as Broker T
    participant R as Relay
    T->>R: GET /v2/me, Bearer key
    R-->>T: 200 address, user, limits, usage
    T->>R: POST /v2/nonces, Bearer key
    R-->>T: 201 nonce, expires_in_ms 30000
    T->>T: sign statement over nonce, canonical address, rendezvous id
    T->>R: POST /v2/registrations, public_key, address, rendezvous_id, nonce, signature
    R->>R: key, attempt rate, address, nonce used up, public key, id, signature, registrations limit
    R-->>T: 200 text/event-stream
    R-->>T: event registered, registration_id, address, heartbeat_interval_ms
    loop every heartbeat interval
        R-->>T: event heartbeat
        T->>R: POST /v2/registrations/registration_id/keepalive
        R-->>T: 204
    end
```

```mermaid
sequenceDiagram
    participant D as Dialer Broker D
    participant R as Relay
    participant T as Target Broker T
    Note over R,T: T holds a registration stream for rendezvous id idT
    D->>R: POST /v2/dials, rendezvous_id idT
    R->>R: key, attempts, quota, D's relayed connections, per-target rate, idT registered, pending dials, target share, relay total, T's user limits
    R->>R: create dial, count it for D's user, as pending and for the relay
    R-->>T: event dial, dial_id, dialer_tag, expires_in_ms, endpoints
    T->>T: an endpoint it supports, and budget for this relay and dialer tag
    T->>R: POST /v2/dials/dial_id/accept
    R-->>T: 200 token T, endpoints
    R-->>D: 200 dial_id, token D, endpoints, address
    T->>R: GET /v2/connect, Upgrade websocket, Bearer token T
    D->>R: GET /v2/connect, Upgrade websocket, Bearer token D
    R->>R: both tokens valid for the dial, slots dial and accept taken
    R->>R: count the dial for T's user from the splice, end it as pending
    R-->>T: 101 Switching Protocols
    R-->>D: 101 Switching Protocols
    D->>T: inner TLS 1.3 in binary messages, T's certificate checked against idT first
    D->>T: pairing handshake or Hello, then the link
```

```mermaid
sequenceDiagram
    participant A as Relay administrator
    participant R as Relay
    participant T as Broker T, key k1
    participant D as Broker D
    Note over D,T: relayed link spliced, T's registration stream open under k1
    A->>R: peers-relay key revoke k1, users file replaced
    R->>R: adopt file, collect streams, dials and data connections that recorded k1
    R-->>T: event key_invalid, code key_revoked, then stream closed
    R-->>T: WebSocket close 4002 key_invalid
    R-->>D: WebSocket close 4002 key_invalid
    R->>R: status record users_digest updated
    R-->>A: command sees the adoption and returns
    T->>T: stop using the relay, the key was revoked
    D->>R: POST /v2/dials, rendezvous_id idT
    R-->>D: 404 target_not_registered
```

```mermaid
sequenceDiagram
    participant T as Broker T
    participant G as Gateway
    participant R as Relay
    participant D as Broker D
    Note over T,G: network path drops, no close reaches either end
    R-->>G: event heartbeat, accepted into the gateway's buffer
    D->>R: POST /v2/dials, rendezvous_id idT
    R-->>G: event dial, accepted into the gateway's buffer, never delivered
    T->>T: no event for three heartbeat intervals, stream lost
    R-->>D: 503 target_unavailable, cause no_answer, at accept_timeout
    R->>R: no keepalive for registration_timeout, registration ends
    T->>G: after the backoff wait, POST /v2/nonces
    G->>R: forwarded
    R-->>T: 201 nonce
    T->>G: POST /v2/registrations
    G->>R: forwarded
    R-->>T: event registered, new registration_id, no earlier event replayed
```

## Core Data Structures

One record per relay entry, in memory, keyed by the entry's name:

| Field | Content |
|---|---|
| Entry | name, canonical address, relay API key, `register`, `trust_self_signed` |
| Generation | a number new for every fresh record; a result that arrives for an older generation changes nothing |
| Relay facts | the validated `GET /me` answer: canonical address, relay user, key id, limits, usage and the time it was read |
| Phase | one of `probe`, `nonce`, `register`, `live`, `wait`, `halted` |
| Stop | not stopped; stopped after a key refusal; stopped after a supersession |
| Registration stop | set when the relay's canonical address differs from the entry's; it stops registering only |
| Failures | `n`, the consecutive failed attempts that count toward the growing wait |
| Next attempt | the time of the next attempt, the time the relay asked for and whether that wait was capped |
| Registration | the registration id, the heartbeat interval, the time the registration began and the token of the current stream |
| Loss | the time the latest registration was lost |
| Dial waits | the time before which no dial through the record, or to one rendezvous id, is attempted, with the failure that set it; at most 64 ids, the oldest dropped |
| Accepts | the accepts in flight per dialer tag and in total, and the pending accepts a `dial_cancelled` may still cancel |
| Notice | the latest `dial_refused` event, kept for one hour |
| Latest dial failure | for an entry with registration off, the latest dial failure |
| Log limiter | per kind of relay-triggered Warn line, the time of the latest line and the number suppressed since |
| Learned canonical | a canonical address a dial answer stated when it differs from the entry's |

The relay state shown to people is computed from the entry's registration setting, the stop and the phase:

| Phase | Meaning | Relay state with `register: true` |
|---|---|---|
| `probe` | `GET /me` in flight | `registering` |
| `nonce` | `POST /v2/nonces` in flight | `registering` |
| `register` | `POST /v2/registrations` sent, `registered` not yet read | `registering` |
| `live` | the registration stream is open and its `registered` event was read | `registered` |
| `wait` | waiting for the next attempt | `registering` |
| `halted` | stopped, or registration stopped | `registration failed` |

An entry with `register: false` is always `registration off`; its record probes, never registers, and is `halted` once stopped. An address mismatch does not halt such an entry, since it registers nothing.

### State at a Glance

| State | What it means | What is happening (record) | Mental image |
|---|---|---|---|
| `registered` | The Broker holds a registration at this relay | Reading the registration stream, sending a keepalive each heartbeat, accepting dial notifications | The line to the switchboard is up and the Broker can be rung |
| `registering` | Set to register, not registered yet, still trying | Probing, opening a registration, or waiting for the next attempt; the detail gives the latest failure and the next attempt | Redialing the switchboard after a busy signal, a little later each time |
| `registration failed` | Set to register, stopped: the relay rejected the key, superseded the registration, or its address differs from the entry's | Nothing: no registration attempt until the entry changes or the Broker restarts | The pass was taken away; the phone stays on the hook |
| `registration off` | Configured not to register | Dialing through the relay when `link` or `pairing` asks, unless a rejected key stopped that; the detail gives the latest dial failure or the stop | A public phone used only to call out |

A closed client holds no record: `Close` drops every record, those a concurrent `Reconfigure` is shutting down included, so after it no relay is registered and `States` returns nothing.

## Core Algorithms and Flows

### Worked Example

Broker B has one relay entry `home`, address `relay.example.net:17444`, key `K`, register true, with `link.reconnect_min` 1 s, `link.reconnect_max` 1 min and `link.reconnect_grace` 20 s.

| Step | Event | Record `home` after the step |
|---|---|---|
| 1 | B starts; `Start` makes the first probe, then the first registration attempt at once | generation 1, `registering`, n = 0, facts from `GET /me`, detail empty |
| 2 | B's registration stream opens and the relay sends `registered` | `registered`, n = 0, detail empty, `RegisteredSince` set; `OnRegistered` called once |
| 3 | The relay administrator revokes `K`; the relay sends `key_invalid` with `key_revoked` and closes the stream | `registration failed`, stopped after a rejected key, detail "the key was revoked"; no further request reaches the relay |
| 4 | `link` finds `Usable("relay.example.net:17444")` false and skips P's relay address; `Dial` fails at once | unchanged; the pairing fails with "relay rejected the API key: relay home (relay.example.net:17444): the key was revoked" |
| 5 | A person writes a new key `K2` into `home`; `Reconfigure` sees the entry changed | generation 2, `registering`, n = 0, detail empty; the first probe and attempt run at once |
| 6 | B registers with `K2` | `registered`; `link`'s next round may dial through the relay again |

A result of generation 1 that arrives after step 5 belongs to generation 1 and changes nothing in generation 2.

### Learning About the Relay

The record calls `GET /me` when it is created, before an attempt whose canonical address is still unknown, after a data connection of this record closes with 4002 `key_invalid` or 4003 `quota_exhausted`, and every 5 minutes while the record is not halted. It does so for every entry, registration on or off.

- A key refusal halts the record with that refusal, so an entry with registration off learns of a bad key before its first dial.
- An `address` different from the entry's address sets the registration stop for an entry set to register: the record makes no registration attempt and shows `registration failed` with the address-mismatch detail. Dials through the entry continue.
- An answer that fails a form check is a protocol error. It and any other failure leave the facts as they were; a failed probe before a registration attempt counts as a failed attempt.

The record never rewrites its entry with the canonical address. Dials use the entry's address; the relay's own address is learned only so a later text can name the spelling the relay uses, and so a dial to an address no entry names can say which entry reaches that relay.

### Registration and the Registration Stream

An attempt, for an entry set to register and neither halted nor waiting:

1. `POST /v2/nonces`, answered within 10 seconds. A stated wait makes the attempt fail with it.
2. Derive the rendezvous id from the entry's canonical address and the Broker's fingerprint, sign the registration statement with the identity key, and send `POST /v2/registrations` with `Accept: text/event-stream`. The response headers and the `registered` event must arrive within 15 seconds of sending.
3. A 200 whose first event is not `registered` is a protocol error: "relay unreachable: protocol error (first event was not registered)". `nonce_invalid` makes the record obtain one new nonce and repeat step 2 once; a second `nonce_invalid` fails the attempt as relay unreachable.
4. On a valid `registered` event the phase becomes `live`, `n` becomes 0, the detail is cleared, and the record keeps the registration id, the time the registration began and the heartbeat interval, clamped to 5 to 60 seconds (a `peers_testenv` build may lower the floor, see Test Hooks). The record then calls `OnRegistered` with the entry's canonical address, outside the client's mutex.

While `live` the record sends `POST /v2/registrations/{registration_id}/keepalive` every heartbeat interval, each with a time limit of one heartbeat interval. The registration is lost when no event arrives for three heartbeat intervals, when the connection fails or closes, after a `closing` event, when a keepalive is answered `registration_not_found`, or on a protocol error in the stream. The stream reader accepts lines of at most 8 KiB and a `data:` value of at most 4 KiB; a longer line ends the stream as a protocol error. It ignores comment lines, `id:` and `retry:` fields, and events it does not know.

| Event | What the record does |
|---|---|
| `registered` | only as the first event; a later one is a protocol error |
| `heartbeat` | updates the time of the last event |
| `dial` | accepts or declines it (see Accepting Dial Notifications) |
| `dial_cancelled` | cancels an accept for that dial that has not yet opened its data connection |
| `dial_refused` | sets the notice to the limit and the time; writes a Warn line naming the limit, under the log limiter |
| `superseded` | on the current stream, halts after a supersession; on a stream the record no longer uses, ignored |
| `key_invalid` | halts with the refusal its code names, when it is on the current stream |
| `closing` | the registration is lost; the next attempt waits as after any loss |

The Warn lines that relay events cause, for `dial_refused` and for a dial declined for want of a usable endpoint, are written at most once a minute per kind; a line suppressed within the minute is counted, and the next line of that kind adds `(<count> similar lines suppressed)`. The notice is updated on every event regardless. Data connections already handed out and accepts in flight are not closed when the registration ends, is superseded or the record halts.

### Waiting Between Attempts

The first attempt of a fresh record is immediate. After a lost registration, `n` is reset to 0 and the loss time is recorded; the first attempt follows after only an offset drawn uniformly from `[0, link.reconnect_min/2)`. Within `link.reconnect_grace` of the loss, later attempts after a failed attempt use `link.reconnect_min` as the base and `n` does not grow; outside it the base is `min(link.reconnect_min × 2^n, link.reconnect_max)` and `n` grows by one after a failed attempt. A `user_limit` or `relay_full` refusal, any certificate failure, `unsupported_version` and `bad_registration` use `link.reconnect_max` as the base instead, the grace period included. When the relay states a wait, the record takes the time it names, caps it at 10 minutes from now, and makes the base the longer of the base so far and the capped wait. The wait is the base plus an offset drawn uniformly from `[0, base/2)`. The same 10-minute cap bounds every wait a relay states, registration, probe and dial alike. A `peers_testenv` build may shorten the cap through `PEERS_TEST_RELAY_CLIENT_WAIT_CAP` (Test Hooks).

While it waits the detail ends with `; next attempt at <time>`, and when the relay stated a wait, with `; the relay asked to wait until <time>; next attempt at <time>`, adding ` (the wait the relay asked for is capped at <cap>)` when the cap applied, `<cap>` being `10 minutes` in a release build and the shortened value in a `peers_testenv` build. Times are RFC 3339 in UTC.

### Stopping and Resuming

The record halts, and the Broker stops using the relay, on a key refusal on any request or on a `key_invalid` event (stopped after a key refusal), on a `superseded` event on the current stream (stopped after a supersession), or on an `address_mismatch`, or a canonical address from `GET /me` that differs from the entry's (registration stop). A stopped record opens no registration attempt and fails `Dial` at once; with registration on it shows `registration failed`, and with registration off it stays `registration off` and the detail says that dialing has stopped and why. A registration stop stops only registration, and dialing continues.

A record resumes only when its entry changes, any field of it, or the Broker restarts. No tool, pairing or relay event resumes a halted record. `Reconfigure` compares the new entries with the records by name: an entry with any value changed, and a new entry, get a fresh record with a new generation, not stopped and with an immediate first attempt when set to register; an entry that disappeared has its stream ended and its record removed.

### Dialing Through a Relay

`Dial(ctx, relay, id, purpose)` finds the record whose entry address equals `relay`, after canonicalizing it. With none, it fails `NoKey` without connecting; when some entry's learned canonical address equals `relay`, the text names that entry and says the addresses must match. A stopped record fails with the stop, without connecting. A record that is shutting down fails `Dial` as a canceled request does, without connecting; a dial in flight when its record shuts down, its entry removed or replaced, or on `Close`, is cancelled and returns that failure. Before the record's dial wait, or the dial wait of this rendezvous id, ends, it fails with the reason that set it, the time left and the wait's end in `DialWaitUntil`, without connecting. A `file` dial fails `FileConnectionsFull` without connecting while this Broker's relayed file-transfer connections through that relay are at their cap. Otherwise it sends `POST /v2/dials` with the rendezvous id in lowercase and the connection type in `purpose`, with a limit of 15 seconds and never beyond `ctx`, validates the answer, chooses the first usable endpoint, and opens the data connection within 15 seconds of the 200, never beyond `ctx`. When no endpoint is usable it opens no data connection and fails as relay unreachable with "no supported data-plane protocol". It never retries; a cancelled context ends the request, which makes the relay drop the dial.

| Code | Reason | Record |
|---|---|---|
| `key_unknown`, `key_revoked`, `user_disabled` | `KeyRejected` | halts |
| `user_limit` | `UserLimit`, with the limit and, when known, its value | with a stated wait, the record's dial wait until the capped time |
| `dial_rate_limited` | `UserLimit`, limit "dials to this target per minute", with the value `GET /me` reported for it when known | the rendezvous id's dial wait until the capped time |
| `quota_exhausted` | `QuotaExhausted`, with `resets_at` | the record's dial wait until the capped `resets_at` |
| `relay_full` | `RelayFull` | nothing; the caller's backoff decides |
| `target_not_registered` | `TargetNotRegistered` | nothing |
| `target_unavailable` | `CannotJoin`, with its cause | nothing |
| `token_expired`, `token_used`, `pair_timeout` | `CannotJoin`, with the code's text | nothing |
| `relay_stopping` | `Unreachable`, "the relay is stopping" | nothing |
| `unsupported_version` | `Unreachable`, "the relay does not speak relay protocol version 2" | nothing |
| any other code, a value that fails its check, a 3xx, an undefined status | `Unreachable`, with the protocol-error cause | nothing |
| a connection or TLS failure | `Unreachable` or `CertificateUnverified` | nothing |

For an entry with registration off, every failure becomes the latest dial failure shown in the detail, and a success clears it. A failure whose row sets a dial wait, and the failure of a dial held by a running wait, carry that wait's end as the record stores it in `DialWaitUntil`; every other failure leaves it zero.

### Accepting Dial Notifications

A valid `dial` event on the current stream of a `live` record is declined at once when a budget is full or no endpoint is usable, and accepted otherwise. The budgets are 4 accepts in flight per dialer tag and 16 per record, counted from the `dial` event until the data connection is handed to `link` or fails. When a budget is full the record declines `busy`; when no endpoint of the event is usable it declines `unsupported_protocol` with a run-log Warn line naming the cause, under the log limiter. An accepted dial sends `POST /v2/dials/{dial_id}/accept` within the smaller of `expires_in_ms` and 10 seconds, opens the data connection within 15 seconds of the answer, and passes it to `OnAccepted` outside every lock. A key refusal halts the record; `dial_not_found` and every other failure are written to the run log at Debug and change neither state nor detail. A `dial_cancelled` event cancels an accept that has not yet opened its data connection.

A `dial` event carries the connection type the dialer named, `link` or `file`; an event without one, or with another value, is a protocol error. A `file` dial is declined `busy` while this Broker's relayed file-transfer connections through that relay are at their cap.

The cap on relayed file-transfer connections through one relay is half of `MeLimits.RelayedConnections` from the record's latest `GET /v2/me` answer, rounded down and at least 1, and 1 while no answer has arrived. A dialed connection of type `file` counts from the dial until it closes. An accepted one counts from `AdmitFile`, which `link` calls after the TLS handshake authenticated a peer and just before it answers `KindDataAccept`, until it closes; before that it is bounded only by `link`'s quota on unauthenticated connections, so a relay user that dials with type `file` and stalls the handshake takes no file-transfer slot ([link](design-link.md)). Either counts whichever peer it serves; one of type `link` is not counted. The count is kept per relay's canonical address on the client, so a fresh record that `Reconfigure` makes for an entry with a changed field shares the connections still held through that relay. The relay still enforces its own `relayed_connections` limit over both connection types.

After the handoff the dialer tag goes on counting in `link` and `pairing`: `link` admits at most 8 unauthenticated connections per relay and tag, 16 per relay and 64 in all, and `pairing` counts unmatched pairing requests per minute with the per-source, per-relay and overall factors its own requirements give. The tag is computed by the relay, which is untrusted, so the per-relay limit is what bounds a relay that mints a new tag for every dial; the per-tag limit shares that allowance fairly among the dialer relay users of an honest relay.

### Reaching a Relay Through a Proxy

The client reads the proxy environment once, when `New` constructs it, and keeps the result for the process's life; restarting the process is what makes a changed `HTTPS_PROXY` take effect (`REQ-relay-121`). For each relay entry it selects the proxy Go's proxy-selection rules name for `https://<entry host:port>`: `HTTPS_PROXY` or `https_proxy`, bypassed by `NO_PROXY` or `no_proxy`, with a loopback or `localhost` relay always reached directly ([REF-httpproxy](../../references.md), `REQ-relay-118`, `REQ-relay-120`). `HTTP_PROXY` is not consulted for a relay (`REQ-relay-119`). A selection of no proxy leaves every connection direct, and every dial that reaches a Broker and not a relay stays direct (`REQ-relay-122`).

One relay-dial function opens every connection a record makes: the control requests, the registration stream and the data connection. It dials the proxy when one is selected, or the relay when none is, through `netdial.DialContext` with the connection's purpose, so the test dial proxy and fault injection keep working. To the proxy it sends `CONNECT <entry host:port> HTTP/1.1` ([REF-rfc9110-connect](../../references.md)), adding `Proxy-Authorization: Basic` when the proxy URL carries a user and password (`REQ-relay-125`); the proxy URL's scheme is `http`, or `https` with TLS to the proxy verified against `Options.RootCAs`, the system roots when that is nil (`REQ-relay-123`, `REQ-relay-124`). It reads the proxy's answer within the connection's dial timeout and the 16 KiB header bound, and a 2xx answer leaves the tunnel in place; any other answer fails the connection.

The relay needs no change: it cannot tell that a connection reached it through a proxy, and nothing in the proxy path asks it to. Every Broker behind one proxy connects from that proxy's address, so those Brokers share the relay's per-source limits, `relay.max_unauthenticated_per_source` among them (`REQ-relay-089`).

The two HTTP clients keep `Proxy` unset and reach the relay through the dial function's tunnel. The data connection and the TLS handshake of Verifying the Relay Before Sending the Key run on the tunnel exactly as they run on a direct connection, so the relay's certificate is checked end to end and the relay API key and tokens never cross a connection whose relay certificate fails (`REQ-relay-126`).

Every proxy failure is reported as relay unreachable, distinguishing the step that failed: the proxy could not be reached, it refused the `CONNECT` with a status code, it answered 407, the proxy URL's scheme is neither `http` nor `https`, or TLS to an `https` proxy failed verification. A value that does not parse is a failure of the same kind. The detail sentences are the proxy rows of Error and Failure Semantics (`REQ-relay-127`, `REQ-relay-128`).

A value that does not parse, or that names a scheme other than `http` or `https`, fails every relay dial with the sentence Error and Failure Semantics gives, and `New` writes one Error line when it constructs the client, naming the variable and that sentence and never the value, which may carry a password (`REQ-relay-127`).

When `New` or a later entry change selects a proxy for a relay, the client writes one run-log line at Info, in the run log's JSON form: the event is `relay_proxy_reached`, its fields are the entry's name and the proxy's `host:port`, and its `message` is `relay <name>: reached through proxy <host:port>`. It carries the proxy's host and port only and never its user or password (`REQ-relay-132`).

### The Data Connection

The record opens a data connection as a WebSocket: a new connection to the entry's host and port, direct or through the tunnel of Reaching a Relay Through a Proxy, TLS verified as below with ALPN `http/1.1` only, and one upgrade request `GET /v2/connect` carrying `Authorization: Bearer <token>`, `Sec-WebSocket-Protocol: peers-relay.v2`, no extensions and no `Origin` header. The upgrade response's headers are read within the 16 KiB bound. A response other than 101 is decoded as a relay error and mapped as a dial failure; a 101 without the subprotocol or with a wrong accept key is a protocol error.

The connection is handed out as a `net.Conn` whose bytes are the payload of binary messages. `Write` sends its bytes as binary messages of at most 32 KiB, one frame each, masked, never empty and never fragmented. `Read` returns payload bytes across message boundaries, answers a Ping with a Pong and ignores a Pong; a text message, a message over 32 KiB, a masked frame or a reserved bit closes the connection with 1003, 1009 or 1002 and returns an error. A close frame from the relay returns a `*CloseError` and closes the TCP connection. `Close` sends a close frame with 1000, waits at most one second for the relay's close frame, and closes TCP. Deadlines act on the TCP connection.

Memory per relayed connection on the Broker is 64 KiB of buffers: a 32 KiB read buffer, allocated once when the connection is handed out, because the frame reader reads a whole frame of up to 32 KiB into the caller's buffer, and a 32 KiB write buffer that the WebSocket client holds for masking. The TLS record buffers and the goroutines of the connection are counted separately.

### Verifying the Relay Before Sending the Key

Every connection to a relay, control plane or data plane, runs a TLS client handshake within `link.dial_timeout` with TLS 1.2 and 1.3, the host of the entry's address as server name, ALPN `http/1.1` only, the system roots or `Options.RootCAs`, and no client certificate. When a proxy is used, this handshake runs inside the `CONNECT` tunnel, so the certificate the Broker checks is the relay's own end to end (`REQ-relay-126`). The certificate check runs inside the handshake, before any request is written, so a relay that fails it never receives the relay API key or a token (`REQ-relay-006`). The refusal is "relay certificate could not be verified" followed by one fixed sentence for its cause:

| Cause | Sentence |
|---|---|
| Self-signed leaf, control off | `the relay presents a self-signed certificate; if this relay is yours, trust it with peers relay change <name> --trust-self-signed, or set relays.<name>.trust_self_signed: true in relays.yaml` |
| Name mismatch | `the certificate does not name this host` |
| Unknown authority | `the certificate is signed by an untrusted authority` |
| Expired or not yet valid | `the certificate has expired or is not yet valid` |
| Self-signed leaf with the control on, failing its own checks | `the relay's self-signed certificate does not name this host` or `the relay's self-signed certificate has expired or is not yet valid` |
| Anything else | `the certificate could not be verified` |

With `relays.<name>.trust_self_signed` on, the Broker checks no fingerprint and remembers nothing about the certificate, so a relay that generates a new certificate is accepted on the same terms.

### The HTTP Clients and What the Broker Accepts

Each record has two HTTP clients, the stream client for the registration stream and the request client for every other request, both on `net/http` with an `http.Transport` that dials TCP only through `netdial`, speaks HTTP/1.1 only, sets no `Proxy` and reaches the relay through the tunnel of Reaching a Relay Through a Proxy, bounds response headers to 16 KiB, and marks each dial with a purpose. Each `http.Client` never follows a redirect, so a 3xx answer is a protocol error and the key never reaches another URL. The stream client holds one connection for the life of the registration stream; the request client pools at most two idle connections, each closed after 30 seconds. Each request carries `User-Agent: peers/<version>` and never an `Origin` header.

Every value a relay sends is checked against its fixed form before use, and a value that fails makes the whole answer or event a protocol error whose cause names the field and never its content: "protocol error (<field>)" for a value, "protocol error (<code>)" or "protocol error (code)" for a code, "protocol error (body)" for a body that does not parse or exceeds its bound, "protocol error (redirect)" for a 3xx, and "protocol error (status <number>)" for a status the error model does not define. On the registration stream a protocol error ends the stream; in an answer it fails the request as relay unreachable. The relay's `message` is never parsed or shown, and is written only in a run-log line at Debug, cut to 256 bytes with control characters replaced, together with the entry name and the validated code.

A usable endpoint is an entry of a dial's `endpoints` whose protocol is `websocket` and whose URL is `wss://` at the entry's host and port, path `/v2/connect`, with no query, fragment or user information. Other entries are skipped.

### Test Hooks

Every connection goes through `netdial`, and a binary built with the `peers_testenv` build tag sends it to the test dial proxy with its purpose, `relay-request` for the request client, `relay-stream` for the stream client and `relay-data` for a data connection, so a proxy rule can target one kind of connection. Protocol faults, a refusal with a given code, a false supersession or a dropped dial notification, come from the fake relay in `internal/testkit/relaytest`, which runs the relay server engine behind a scriptable middleware; `relaytest.Options.Clock` runs that engine on a manual clock the test advances by hand, so its heartbeats and timeouts fire when the test says rather than in real time. End-to-end Brokers trust the cluster test authority through the node's trust directory, `node.TrustDir`, which the node adds to `SSL_CERT_DIR`. A record's dial to its proxy carries the same purpose as its dial to the relay, so a proxy rule that targets one kind of connection also targets the dial to the proxy. The end-to-end proxy is user-space test code: it accepts `CONNECT` and copies bytes without changing any network configuration. A binary built with the `peers_testenv` build tag and `PEERS_TEST_RELAY_CLIENT_PROBE_INTERVAL` set to a positive Go duration shortens the five-minute `GET /v2/me` refresh so an end-to-end test observes usage within seconds; a release build contains none of this code. A binary built with the `peers_testenv` build tag and `PEERS_TEST_RELAY_CLIENT_WAIT_CAP` set to a positive Go duration shortens the 10-minute cap on a wait a relay states, and the detail names the shortened cap, so an end-to-end test asserts the capped wait and its stated time in seconds rather than after ten minutes; a release build contains none of this code. A binary built with the `peers_testenv` build tag and `PEERS_TEST_RELAY_CLIENT_HEARTBEAT_FLOOR` set to a positive Go duration lowers the five-second floor the record keeps on a relay's stated heartbeat, for example to 500ms so an end-to-end test sends keepalives over a short relay heartbeat; the 60-second ceiling stays, an unset, unparsable or non-positive value keeps five seconds, and a release build contains none of this code.

## Error and Failure Semantics

`Error()` begins with the reason of `REQ-relay-016`, so each reason is distinguishable in a tool result and in `peers broker connect`'s output, then names the entry and the relay, then the specifics. No relay message text appears; the texts come from the Broker's sentences and the values a value check accepted.

Every `<host:port>`, `<canonical>` and `<entry address>` in these texts is written in `relayaddr.Display` form, a relay on port 443 without the port (`REQ-relay-111`). `<proxy>` is the proxy's `host:port`, never carrying a user or password (`REQ-relay-131`).

| Case | Message |
|---|---|
| Unreachable | `relay unreachable: relay <name> (<host:port>): <cause>` |
| Proxy unreachable | `relay unreachable: relay <name> (<host:port>): the proxy at <proxy> could not be reached: <cause>` |
| Proxy refused the tunnel | `relay unreachable: relay <name> (<host:port>): the proxy at <proxy> refused the tunnel with status <code>` |
| Proxy requires authentication | `relay unreachable: relay <name> (<host:port>): the proxy at <proxy> requires authentication` |
| Unsupported proxy scheme | `relay unreachable: relay <name> (<host:port>): <variable> holds a proxy URL with unsupported scheme <scheme>; only http and https are supported` |
| Unparsable proxy value | `relay unreachable: relay <name> (<host:port>): the proxy named by <variable> could not be parsed` |
| Proxy certificate | `relay unreachable: relay <name> (<host:port>): the proxy at <proxy> could not be verified: <cause>` |
| Certificate | `relay certificate could not be verified: relay <name> (<host:port>): <sentence of Verifying the Relay Before Sending the Key>` |
| `key_unknown` | `relay rejected the API key: relay <name> (<host:port>): the relay does not know this key` |
| `key_revoked` | `relay rejected the API key: relay <name> (<host:port>): the key was revoked` |
| `user_disabled` | `relay rejected the API key: relay <name> (<host:port>): the relay user of this key is disabled` |
| No entry | `no API key for the relay named in the address: <host:port> has no entry in relays.yaml; add one with peers relay add` |
| No entry, another spelling | `no API key for the relay named in the address: <host:port> has no entry in relays.yaml; the relay of entry <name> (<entry address>) states that its address is <host:port>, and the addresses must match` |
| Target not registered | `target not registered at the relay: relay <name> (<host:port>)`, adding `; the relay states that its address is <canonical>, and relay addresses must use the spelling of the relay's own address` when the learned address differs |
| `user_limit` | `relay refused: this relay user exceeded a limit: relay <name> (<host:port>): <limit> (<value>)`, the value left out when unknown, adding `; retry after <duration>` when stated |
| `dial_rate_limited` | `relay refused: this relay user exceeded a limit: relay <name> (<host:port>): dials to this target per minute (<value>); retry after <duration>`, the value left out when `GET /me` has not answered |
| `quota_exhausted` | `relay refused: this relay user's traffic quota is used up: relay <name> (<host:port>): until <resets_at>` |
| `relay_full` | `relay is full: relay <name> (<host:port>) carries as many connections as it allows` |
| `FileConnectionsFull` | `relay busy for file transfers: relay <name> (<host:port>): this Broker holds <n> relayed file-transfer connections, half of its relayed connections limit` |
| `target_unavailable` | `relay cannot join the connection at this time: relay <name> (<host:port>): the target <is at a limit of its relay user / did not answer / declined>` |
| `token_expired`, `token_used`, `pair_timeout` | `relay cannot join the connection at this time: relay <name> (<host:port>): <the data connection started too late / the data connection was already taken / the other side did not connect>` |
| stopped after a key refusal | `relay rejected the API key: relay <name> (<host:port>): <the refusal's sentence>; this relay is not used until its entry changes, with peers relay change <name> or in relays.yaml, or the Broker restarts` |
| stopped after a supersession | `relay <name> (<host:port>) is not used: its registration was superseded by another registration under the same identity; it is used again when its entry changes, with peers relay change <name> or in relays.yaml, or the Broker restarts` |

`Options.EntrySource` says where the entries come from, which decides the remedy a text names: `EntryFromConfigFile`, the zero value, for the system Broker and a user Broker, whose texts are those above, and `EntryFromStartupOption` for an [embedded Broker](../../glossary.md), whose entries come from the `--relay` options of its session's MCP server configuration or, with a persistence directory and no `--relay` option, from `P/relays.yaml`, and change only when the session restarts or, between sessions, through `peers relay add`, `change` and `remove` given `--dir <P>` ([broker](design-broker.md)). An embedded Broker's entries carry `EntryFromStartupOption` wherever they were read from, because no tool changes a stored entry during a run and a `--relay` option replaces them all. With `EntryFromStartupOption` the texts below replace the ones of the same case and name no configuration file; without `Options.PersistDir` they name no `peers relay` command, and each text that names a `--relay` option ends, as the table shows, by stating that a `--relay` option replaces every relay entry stored in the session's persistence directory; every other text is the same:

| Case | Text with `EntryFromStartupOption` |
|---|---|
| Self-signed leaf, control off | `the relay presents a self-signed certificate; if this relay is yours, add trust_self_signed=true to its --relay option in the session's MCP server configuration and restart the session; a --relay option replaces every relay entry stored in the session's persistence directory` |
| No entry | `no API key for the relay named in the address: <host:port> has no --relay option in the session's MCP server configuration; add one, with its key in its PEERS_RELAY_API_KEY_<NAME> variable, and restart the session; a --relay option replaces every relay entry stored in the session's persistence directory` |
| No entry, another spelling | `no API key for the relay named in the address: <host:port> has no --relay option in the session's MCP server configuration; the relay of entry <name> (<entry address>) states that its address is <host:port>, and the addresses must match; a --relay option replaces every relay entry stored in the session's persistence directory` |
| stopped after a key refusal | `relay rejected the API key: relay <name> (<host:port>): <the refusal's sentence>; this relay is not used until the session restarts with a new key in <variable> or a new --relay option for it; a --relay option replaces every relay entry stored in the session's persistence directory`, `<variable>` being the variable the entry's `api_key_env` names |
| stopped after a supersession | `relay <name> (<host:port>) is not used: its registration was superseded by another registration under the same identity; it is used again when the session restarts` |
| `registration failed` detail of a registration stop | `the relay states that its address is <canonical>; relay entry <name> names it <address>, and the two must match; check that <canonical> is the relay you intend, and only then change the address in its --relay option and restart the session; a --relay option replaces every relay entry stored in the session's persistence directory` |

When `Options.PersistDir` is set, each text that names a `--relay` option ends with `; between sessions, peers relay change <name> --dir <P> changes the stored entry` instead of `; a --relay option replaces every relay entry stored in the session's persistence directory`, `<name>` being the entry the text concerns; the text of the case "No entry", which concerns no entry, ends instead with `; between sessions, peers relay add <entry name> --address <host:port> --dir <P> adds a stored entry, its key in PEERS_RELAY_API_KEY_<NAME>`.

The limit names mapped from the wire `limit` are `registrations`, `relayed connections`, `attempts per minute`, `pending dials to one relay user`, `share of one relay user's relayed connections`, `control-plane connections`, `traffic quota` for `quota`, `relayed connections` for `max_relayed_connections` and `connections` for `max_connections`; `dial_rate_limited` is named `dials to this target per minute`. `Error.LimitName` returns this name, and an unknown value has none and is left out of the text; `Limit` keeps the wire value. The value is the one `GET /me` reported for that limit, left out when it reports none or has not answered. The share of another relay user's connections is always shown without a value.

The detail shown with a relay state:

| State | Detail |
|---|---|
| `registered` | empty |
| `registering` | the latest failure without the entry and relay part, then the waiting text; empty before the first failure |
| `registration failed` | the stop's text without the entry part, or for a registration stop: `the relay states that its address is <canonical>; relay entry <name> names it <address>, and the two must match; check that <canonical> is the relay you intend, and only then change the entry with peers relay change <name> --address <canonical>` |
| `registration off` | `the latest dial through this relay failed: <message>` until a dial succeeds or the entry changes; `dials through this relay wait until <time> as the relay asked` while a dial wait runs; once stopped, `dialing through this relay has stopped: <the stop's text>` |

The notice shown for a relay reads `a dial to this Broker was refused at <time> because this relay user is at its <limit> limit`, the limit being `relayed connections` or `traffic quota`, and is kept for one hour after the latest `dial_refused` the record read; a fresh record, after a restart of the Broker or a change of the entry, has none (`REQ-broker-config-137`). The relay's `message` is shown only at Debug. A relay that lies, refusing everything or claiming supersession, can make the Broker stop using it; that denies service through that relay only and changes nothing about trust between Brokers.

## Concurrency and Transaction Boundaries

The client keeps one mutex for the record map, and each record keeps its own state under the record's mutex. No network operation, wait or callback runs while a lock is held. Each record has one loop goroutine; while registered, a stream reader runs on its own goroutine and a keepalive runs on its own goroutine started by the loop's timer, so an answer that is slow or never arrives cannot delay the three-heartbeat silence loss; each accept and each data connection runs on its own goroutine and, for an accept, opens the data connection before handing it to `OnAccepted`. Every result is applied only if it belongs to the current registration stream. `Reconfigure` replaces records under the map mutex and, in the same hold, adds the replaced records to the client's set of records being shut down; after releasing the mutex it shuts each replaced record down, cancelling its loop and waiting for its accept, decline, probe and keepalive goroutines and its dials in flight, and removes the record from the set under the map mutex only after that wait has returned. `States` copies under the record mutex. The map mutex and a record's mutex are never held together, and neither is held while a record is shut down. `OnRegistered` and `OnAccepted` are called outside every lock; an accepted connection reaches `OnAccepted` on its accept's goroutine, so the wait for that goroutine keeps a delivery from outliving `Close`, and a delivery that would start after `Close` began closes the connection instead. `Close` marks the client closed and, in the same hold of the map mutex, takes the current records and the records in the set being shut down; it cancels every loop, ends every registration stream, cancels the accepts in flight, shuts each of those records down, whether or not a concurrent `Reconfigure` is shutting it down too, drops every record and returns after the goroutines of every record the client has started have exited, those of a record a concurrent `Reconfigure` replaced included; each record's loop closes the record's idle connections when it exits, and a record's shutdown waits for its dials in flight, which it cancels, before it closes its idle connections, so a record shut down before `Close` still has its pool closed after its last request. A data connection already handed out is not closed, and no callback runs after `Close` returns.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Probing the relay and keeping its facts | Implemented | `internal/relayclient/probe.go`, `internal/relayclient/record.go` `status` |
| Registration and the registration stream | Implemented | `internal/relayclient/register.go`, `internal/relayclient/stream.go` |
| Waits between registration attempts | Implemented | `internal/relayclient/wait.go`, `internal/relayclient/waitcap.go`, `internal/relayclient/record.go` `waitAfter` |
| Stopping and resuming | Implemented | `internal/relayclient/record.go` `haltKey`, `haltSuperseded`, `setRegistrationStop`, `internal/relayclient/client.go` `Reconfigure` |
| Relay states and details | Implemented | `internal/relayclient/record.go` `status`, `stateLocked`, `internal/relayclient/client.go` `States`, `Usable`, `AnyRegistered`, `RegisteredSince` |
| Dialing through a relay | Implemented | `internal/relayclient/dial.go` |
| Accepting dial notifications | Implemented | `internal/relayclient/accept.go` |
| Data connection | Implemented | `internal/relayclient/dataconn.go` |
| HTTP clients and value checks | Implemented | `internal/relayclient/transport.go`, `internal/relayclient/values.go` |
| Reaching a relay through the proxy the environment names | Implemented | `internal/relayclient/proxy.go` (`readProxyEnv`, `routeFor`, `dialRelay`, `exchangeCONNECT`), `internal/relayclient/client.go` (`New`), `internal/relayclient/record.go` (`newRecord`) |
| Reporting a proxy failure and the proxy host and port | Implemented | `internal/relayclient/proxy.go` (`proxySentenceError`), `internal/relayclient/transport.go` (`transportError`), `internal/relayclient/relayclient.go` (`Status.Proxy`), `internal/relayclient/record.go` (`status`, `newRecord`) |
| Verifying the relay's certificate | Implemented | `internal/relayclient/verify.go` |
| Remedy texts for entries from startup options (`EntrySource`) | Implemented | `internal/relayclient/relayclient.go` `EntrySource`, `Error.text`, `internal/relayclient/values.go` `addressMismatchDetail`, `internal/relayclient/verify.go` `verifyRelayCertificate` |
| The connection type on dials and accepts, the cap on relayed file-transfer connections and `AdmitFile` | Implemented | `internal/relayclient/dial.go`, `accept.go`, `record.go` |
| Remedy texts naming the entry's variable and `--dir` | Implemented | `internal/relayclient/relayclient.go` (`Options.PersistDir`, `Error.text`, `startupEnding`), `internal/relayclient/verify.go`, `internal/relayclient/values.go`, `internal/broker/relayassemble.go` |
