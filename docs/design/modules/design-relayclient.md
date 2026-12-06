# relayclient

`relayclient` is the [Broker](../../glossary.md)'s side of the relay protocol. For every relay entry in the Broker's configuration it keeps one record: it holds the [relay registration](../../glossary.md) there when the entry is set to register, computes the [relay state](../../glossary.md) and its detail, dials through the relay when [link](design-link.md) or [pairing](design-pairing.md) asks it to, and answers the relay's join offers by opening accept legs whose connections it hands to `link`. It owns the outer connection to a relay, from TCP up to the point where the relay has joined two legs; everything that runs inside a [relayed connection](../../glossary.md), from the inner TLS handshake on, is `link`'s and `pairing`'s, exactly as on a direct connection. The mental model is one telephone line per configured relay: kept open while the Broker should be reachable there, used to place outgoing calls, and cut off for good, until the configuration changes or the Broker restarts, once the relay says the Broker's pass is no longer valid or someone else has taken over its number.

The protocol itself, the legs and the relay's checks are in [relay](design-relay.md); the address format and the [rendezvous id](../../glossary.md) are in [relayaddr](design-relayaddr.md). The terms leg, registration leg, dial leg, accept leg and join are defined in the glossary of [relay](design-relay.md).

On a first read, take State at a Glance under Core Data Structures, then the Worked Example and Waiting Between Registration Attempts under Core Algorithms and Flows. The External Interface Contract and the reason texts under Error and Failure Semantics are reference.

## Responsibilities

- For each relay entry set to register, open a registration leg, verify the relay's certificate inside the TLS handshake before the [relay API key](../../glossary.md) is sent, register with a signature bound to that leg, and keep the leg alive with `Ping` and `Pong` (`REQ-broker-config-073`, `REQ-relay-006`, `REQ-relay-078`, `REQ-relay-009`).
- After a registration fails or is lost, register again without user action, spacing attempts by a growing wait with a random offset, at least as long as a wait the relay states, and at the maximum interval for limits and certificate failures (`REQ-relay-012`, `REQ-relay-030` to `REQ-relay-033`).
- Stop registering at and dialing through a relay that rejects the Broker's relay API key on any leg, or that supersedes the registration the Broker currently uses, whatever the entry's registration setting; ignore a supersession notice on a leg the Broker no longer uses; resume when that relay's entry changes or the Broker restarts (`REQ-relay-034`, `REQ-relay-036`, `REQ-relay-050`).
- Report each configured relay's relay state, exactly one of `registered`, `registering`, `registration failed` and `registration off`, and its detail: the latest registration failure, or for a relay with registration off the latest dial failure and whether dialing has stopped (`REQ-broker-discovery-020`, `REQ-broker-discovery-022`, `REQ-broker-discovery-023`, `REQ-broker-discovery-025`).
- Dial a rendezvous id through a configured relay and return the joined connection, or a failure naming one of the reasons of `REQ-relay-016` that arise at the relay; fail without connecting when no entry exists for the relay, when the relay is stopped, or while a wait the relay stated for a dial is running (`REQ-relay-014`, `REQ-relay-053`, `REQ-relay-056`, `REQ-relay-057`, `REQ-relay-058`).
- Answer each join offer on a registration leg by opening an accept leg and hand the joined connection to `link`'s inbound path (`REQ-relay-005`).
- Report whether any relay registration is held, which decides whether a Broker that does not listen can create a pairing key (`REQ-broker-pairing-036`, `REQ-broker-pairing-041`).
- Apply a change of relay entries while the Broker runs: a changed or added entry starts afresh, a removed entry's legs are closed.

### Non-Responsibilities

- Does not run the inner TLS handshake, check the other Broker's identity, or run `Hello` or the pairing handshake; `link` and `pairing` do, and `link` reports an endpoint that is not the expected Broker.
- Does not choose which relay addresses to dial or in which order; `link` orders a peer's candidates, and `pairing` holds them.
- Does not compose the [advertised address](../../glossary.md) list; [config](design-config.md) adds a relay address for every entry set to register, whatever its relay state (`REQ-broker-config-077`).
- Does not store relay entries or API keys and does not validate them; `config` does.
- Does not map its results into the local interface, tool results or terminal output; [broker](design-broker.md) does.
- Does not retry a dial: a pairing that fails through a relay is not retried (`REQ-relay-051`), and `link` decides when the next redial happens.
- Does not persist anything: a stopped relay is a fact of the running process only.

## External Interface Contract

Called by `broker`, which constructs and wires it, and through narrow interfaces by `link` and `pairing`. The signatures are stable within the repository; the relay states and the reason texts are shown to users and are stable as `broker`'s outputs are.

```go
// New constructs a client that has not started; it opens no connection.
func New(opts Options) (*Client, error)

type Options struct {
    Identity   Identity             // broker adapts *pairing.Pairing to it
    Settings   Settings             // config's relay entries and link timings
    OnAccepted func(conn net.Conn)  // receives each joined accept leg; broker wires link.AcceptRelayed
    RootCAs    *x509.CertPool       // nil: the system roots
    Clock      Clock                // nil: the real clock
    Rand       *rand.Rand           // nil: seeded from the operating system; math/rand/v2; the source of wait offsets
    Logger     *slog.Logger
}

type Identity interface {
    PublicKey() []byte          // the Ed25519 identity public key
    Fingerprint() [32]byte
    Sign(data []byte) []byte    // Ed25519 with the identity key
}

type Settings interface {
    Relays() []config.RelayEntry   // in file order
    ReconnectMin() time.Duration
    ReconnectMax() time.Duration
    KeepaliveInterval() time.Duration
    KeepaliveTimeout() time.Duration
    DialTimeout() time.Duration
}

// Clock is the time source of every wait and time limit of the client;
// it has the method set of link's Clock.
type Clock interface {
    Now() time.Time
    AfterFunc(d time.Duration, f func()) (stop func() bool)
}

// Start begins registering at every entry set to register.
func (c *Client) Start()

// Reconfigure applies the current relay entries; broker calls it from
// config's relay subscription.
func (c *Client) Reconfigure(entries []config.RelayEntry)

// Dial asks the relay at relay (canonical host:port) to join this side to the
// Broker registered under id, and returns the joined connection or an *Error.
func (c *Client) Dial(ctx context.Context, relay, id string) (net.Conn, error)

// Usable reports whether relay has an entry, is not stopped and has no dial
// wait running; link skips a relay candidate that is not usable.
func (c *Client) Usable(relay string) bool

// AnyRegistered reports whether some relay is in the registered state; it is
// false after Close.
func (c *Client) AnyRegistered() bool

// States returns every configured relay's name, canonical address, state and
// detail, in file order; after Close it returns nothing.
func (c *Client) States() []Status

// Close closes every leg and stops every loop and drops every record; it
// returns after the goroutines have exited.
func (c *Client) Close()

type Status struct {
    Name, Address string
    State         State
    Detail        string
}

type State uint8
const (
    Registering State = iota + 1 // "registering"
    Registered                   // "registered"
    RegistrationFailed           // "registration failed"
    RegistrationOff              // "registration off"
)

// Error is every failure Dial returns.
type Error struct {
    Reason     Reason
    Stopped    StopCause     // set when the relay is not used because the Broker stopped using it
    Relay      string        // canonical host:port
    Name       string        // the entry's name; empty for NoKey
    RetryAfter time.Duration // the wait the relay stated, for UserLimit
    Cause      error         // the underlying network or TLS error, if any
}

type Reason uint8
const (
    ReasonNone Reason = iota       // only with Stopped == StoppedSuperseded
    Unreachable                    // "relay unreachable"
    CertificateUnverified          // "relay certificate could not be verified"
    KeyRejected                    // "relay rejected the API key"
    NoKey                          // "no API key for the relay named in the address"
    TargetNotRegistered            // "target not registered at the relay"
    UserLimit                      // "relay refused: this relay user exceeded a limit"
    CannotJoin                     // "relay cannot join the connection at this time"
)

type StopCause uint8
const (
    NotStopped StopCause = iota
    StoppedKeyRejected
    StoppedSuperseded
)
```

`State.String` returns the relay states spelled with spaces as in the constants' comments; the local interface, `list_brokers` and the Relays table of `peers service status` show them in that spelling. `Reason` covers every reason of `REQ-relay-016` except "endpoint reached through the relay is not the Broker the address names", which arises inside the relayed connection and is `link`'s error. A relay the Broker has stopped using is not a further reason: a stop after a rejected key carries `KeyRejected`, and a stop after a supersession carries `ReasonNone`, both with `Stopped` set and with a message that names the relay, the cause and the two ways to resume.

A connection that `Dial` returns or `OnAccepted` receives is the leg's TLS connection after `Joined`, carrying raw bytes. Its `RemoteAddr()` has `Network() == "relay"` and `String() == "relay://<canonical host:port>"`, without a rendezvous id; this is how `link` and `pairing` recognize a relayed connection and count each relay as one source (`REQ-broker-pairing-043`). Its deadlines and `Close` act on the leg.

`link` uses the client through its own interface `link.RelayDialer`, which `*Client` satisfies with `Dial`, `Usable` and `RegisteredSince`; `link` reads `RegisteredSince` to tell whether it already held a registration at a relay when a relayed dial was interrupted. `pairing` uses `AnyRegistered` through a function `broker` installs. `broker` builds each relay's row of the Relays table and the `relays` item of `list_brokers` from `States`, and maps an `*Error` from a pairing to its relay failure error code with the message of `Error()`, and wires `OnAccepted` to `link.AcceptRelayed` and `OnRegistered` to `link.KickRelay`.

## Dependencies

| Dependency | Use |
|---|---|
| [config](design-config.md) | `config.RelayEntry` and the settings interface; `broker` adapts the configuration to `Settings` |
| [relayaddr](design-relayaddr.md) | the rendezvous id to register under, and the canonical form to find an entry for a relay |
| `internal/relay/relaypb` | the relay protocol messages, the framing and the registration statement |
| `internal/netdial` | the TCP dial of a leg; a test build sends it to the dial proxy |

`relayclient` imports neither `link` nor `pairing`: the identity arrives through the `Identity` interface and joined accept legs leave through the `OnAccepted` callback, both wired by `broker`, so the dependency runs from `broker` and `link`'s interface down to `relayclient` and never back. It imports nothing of `relay` other than the protocol messages.

`broker` constructs the client after `pairing` is open, wires `OnAccepted` to `link.AcceptRelayed`, wires `OnRegistered` to `link.KickRelay`, gives it to `link` as its relay dialer, subscribes `Reconfigure` to relay entry changes, and starts it once `link` can accept connections. In a local-only degraded run, in which `link` does not listen, `broker` does not start it until the listen bind succeeds, so the Broker holds no relay registration and takes no relayed connection either; `Dial` does not depend on `Start`, so dials through a relay to peers for which the Broker is the dialer still work.

## UML Diagrams

The diagram below is the relay state of one record. The stop caused by a rejected key or a supersession is the same condition whether or not the entry is set to register: with registration on it shows as `registration failed`, with registration off the state stays `registration off` and the detail carries the stop. Only a change of the entry or a restart of the Broker leaves either; a restart starts every record afresh because the stop is kept only in memory.

```mermaid
stateDiagram-v2
    state "registering" as Registering
    state "registered" as Registered
    state "registration failed" as Failed
    state "registration off" as Off
    [*] --> Registering: Broker starts or entry added, register true
    [*] --> Off: entry has register false
    Registering --> Registered: Registered
    Registering --> Registering: retryable failure, wait
    Registering --> Failed: KEY_REJECTED on any leg
    Registered --> Registering: leg lost or Pong missing
    Registered --> Failed: Superseded on the current leg, or KEY_REJECTED on a dial or accept leg
    Off --> Off: dial result updates the detail, KEY_REJECTED stops dialing
    Failed --> Registering: entry changed, register true
    Failed --> Off: entry changed, register false
    Registered --> Off: entry changed, register false
    Registering --> Off: entry changed, register false
    Off --> Registering: entry changed, register true
```

The diagram below computes the wait before the next registration attempt. It is the only place the random offset is added: redials of a link carry none.

```mermaid
flowchart TD
    F[registration attempt failed or leg lost] --> K{KEY_REJECTED?}
    K -- yes --> S[stop: registration failed, no further leg]
    K -- no --> B[base = min of reconnect_min times 2 to the n, and reconnect_max; n = n + 1]
    B --> M{USER_LIMIT, UNAVAILABLE or certificate not verified?}
    M -- yes --> X[base = reconnect_max]
    M -- no --> R{relay stated retry_after?}
    X --> R
    R -- yes --> L[base = max of base and retry_after]
    R -- no --> O[wait = base + uniform offset in 0 to base/2]
    L --> O
```

## Core Data Structures

One record per relay entry, in memory, keyed by the entry's name:

- the entry: name, canonical address, API key, self-signed trust setting, registration setting;
- a generation number, new for every fresh record; a result that arrives for an older generation changes nothing;
- the relay state and its detail;
- the stop cause: not stopped, stopped after a rejected key, or stopped after a supersession;
- the number of consecutive registration failures `n`;
- the current registration leg, if any;
- the time before which no dial is attempted, set from a dial refusal that states a wait;
- the number of accept legs being opened;
- for an entry with registration off, the latest dial failure.

### State at a Glance

| State | What it means | What is happening (record) | Mental image |
|---|---|---|---|
| `registered` | The Broker holds a relay registration at this relay | Sending `Ping` every `link.keepalive_interval`, opening an accept leg for each join offer | The line to the switchboard is up and the Broker can be rung |
| `registering` | Set to register, not registered yet, still trying | Opening a registration leg, or waiting for the next attempt; the detail gives the latest failure | Redialing the switchboard after a busy signal, a little later each time |
| `registration failed` | Set to register, stopped: the relay rejected the API key or superseded the registration in use | Nothing: no registration leg and no dial through this relay until the entry changes or the Broker restarts | The pass was taken away; the phone stays on the hook |
| `registration off` | Configured not to register | Dialing through the relay when `link` or `pairing` asks, unless a rejected key stopped that; the detail gives the latest dial failure or the stop | A public phone used only to call out |

A closed client holds no record: `Close` drops every record, so after it no relay is registered and `States` returns nothing.

## Core Algorithms and Flows

### Worked Example

Broker B has one relay entry `home`, address `relay.example.net:17444`, API key `K`, register true, with `link.reconnect_min` 1 s and `link.reconnect_max` 1 min. B's peer P is reachable only through the same relay, at `relay://relay.example.net:17444/idP`.

| Step | Event | Record `home` after the step |
|---|---|---|
| 1 | B starts; `Start` makes the first attempt at once | generation 1, `registering`, n = 0, detail empty, not stopped |
| 2 | The relay's certificate verifies; B registers and receives `Registered` | `registered`, n = 0, detail empty |
| 3 | The relay administrator revokes `K`; the relay closes the registration leg | `registering`, detail "relay unreachable: the relay closed the connection"; next attempt after 1 s plus an offset below 0.5 s |
| 4 | The attempt is refused `KEY_REJECTED` | `registration failed`, stopped after a rejected key, detail "relay rejected the API key; this relay is not used until its entry in the configuration file changes or the Broker restarts"; no leg |
| 5 | The link with P goes down; `link` finds `Usable("relay.example.net:17444")` false and skips P's relay address | unchanged; no connection reaches the relay |
| 6 | The user pairs with another Broker Q at `relay://relay.example.net:17444/idQ`; `Dial` fails at once | unchanged; the pairing fails with "relay rejected the API key: relay home (relay.example.net:17444) is not used until its entry in the configuration file changes or the Broker restarts" |
| 7 | The user writes a new key `K2` into `home` in the configuration file; `config` notifies, `Reconfigure` sees the entry changed | generation 2, `registering`, n = 0, detail empty, not stopped; the first attempt runs at once |
| 8 | B registers with `K2` | `registered`; `link`'s next round dials P through the relay again |

A `KEY_REJECTED` answer to a dial started in step 5 of generation 1 but arriving after step 7 belongs to generation 1 and does not stop generation 2.

### Verifying a Relay Before Sending the Key

Every leg begins with TCP to the entry's address and a TLS 1.3 client handshake offering ALPN `peers-relay/1` and presenting no client certificate, both within `link.dial_timeout`. The relay's certificate is checked inside the handshake (`tls.Config.VerifyConnection`), so a relay that fails the check never receives `ClientHello` and therefore never the key:

- The chain must verify against the system roots (or `Options.RootCAs`) for the entry's host name or IP address, and a chain that does is accepted whatever the entry's self-signed trust control says (`REQ-relay-006`).
- Otherwise, with `relays.<name>.trust_self_signed` off the certificate is refused, and when the leaf is self-issued and carries a valid signature by its own key the refusal says that the relay presents a self-signed certificate and names the remedy. With the control on, a leaf that is self-issued, carries a valid signature by its own key, names the entry's host and is within its validity period is accepted, and nothing about it is pinned, recorded or compared between connections, so a relay that generates a new certificate is accepted on the same terms, and so is an interceptor presenting a self-signed certificate for the same host (`REQ-relay-078`). Validity is judged against the host's current time.

The refusal names the cause in one of these fixed sentences:

| Cause | Sentence |
|---|---|
| Self-signed leaf, control off | `the relay presents a self-signed certificate; if this relay is yours, trust it with peers config relay change <name> --trust-self-signed, or set relays.<name>.trust_self_signed: true in the configuration file` |
| Name mismatch | `the certificate does not name this host` |
| Unknown authority | `the certificate is signed by an untrusted authority` |
| Expired or not yet valid | `the certificate has expired or is not yet valid` |
| Self-signed leaf with the control on, failing its own checks | `the relay's self-signed certificate does not name this host` or `the relay's self-signed certificate has expired or is not yet valid` |
| Anything else | `the certificate could not be verified` |

A failed check is "relay certificate could not be verified" followed by the sentence for its cause; a certificate the handshake cannot parse is `the certificate could not be verified`; any other failure to connect, or a protocol error, is "relay unreachable". The check lives in `verify.go`.

### Registering

The registration loop of an entry set to register, after the leg is verified:

1. Export 32 bytes of keying material from the leg with the label `EXPORTER-peers-relay-register` and an empty context, derive the rendezvous id from the entry's canonical address and the Broker's fingerprint, sign the registration statement of [relay](design-relay.md) with the identity key, and send `ClientHello{key, Register{public key, address, id, signature}}`.
2. Wait at most 15 s for the answer. `Registered` makes the record `registered`, sets n to 0 and clears the detail. `Refused` and every failure go to the wait below, except `KEY_REJECTED`, which stops the record.
3. While registered, send `Ping` every `link.keepalive_interval`; a `Pong` missing for `link.keepalive_timeout`, or the leg closing, makes the record `registering` and goes to the wait. The client closes a leg the moment it stops using it.
4. `JoinOffer` starts an accept leg (below). `Superseded` on the record's current leg stops the record after a supersession; on any other leg it is ignored (`REQ-relay-050`).

The relay's idle limit on a registration leg (2 minutes by default) is above the default keepalive interval of 15 s. A `link.keepalive_interval` above the relay's idle limit makes the relay close the leg and the Broker register again each time.

### Waiting Between Registration Attempts

The first attempt after `Start` or after a fresh record is immediate. After the n-th consecutive failure (n counting from 0) the base wait is `min(link.reconnect_min × 2^n, link.reconnect_max)`; a successful registration resets n to 0, so the first attempt after a lost registration waits `link.reconnect_min`. Three causes use `link.reconnect_max` as the base instead: a `USER_LIMIT` or `UNAVAILABLE` refusal of a registration, and a relay certificate that could not be verified (`REQ-relay-033`). When the refusal states `retry_after_ms`, the base is the longer of that and the base computed so far (`REQ-relay-032`). The wait is the base plus an offset drawn uniformly from `[0, base/2)`, so Brokers that lose their registrations together, as when a relay restarts, come back spread over half an interval (`REQ-relay-031`). `link.reconnect_min` and `link.reconnect_max` are read at each failure, so a change applies to the next wait.

### Stopping and Resuming

`KEY_REJECTED` on any leg of a record (registration, dial or accept) stops it after a rejected key; `Superseded` on its current registration leg stops it after a supersession (`REQ-relay-034`). A stopped record closes its registration leg, opens no further leg, makes `Usable` false and makes `Dial` fail at once with the stop. With registration on, the state becomes `registration failed`; with registration off, it stays `registration off` and the detail says that dialing has stopped and why (`REQ-broker-discovery-025`). Relayed connections already joined are not closed.

`Reconfigure` compares the new entries with the records by name. An entry with any of its values changed, and a new entry, get a fresh record with a new generation: not stopped, n = 0, detail empty, the state from its registration setting, and an immediate first attempt when set to register (`REQ-relay-036`). An entry that disappeared has its legs closed and its record removed; renaming an entry is a removal and an addition. Unchanged entries keep their records and legs. A restart of the Broker starts every record afresh. No command and no pairing resumes a stopped relay.

### Dialing Through a Relay

`Dial(ctx, relay, id)`:

1. Find the record whose canonical address equals `relay`. None: `NoKey`, without connecting (`REQ-relay-056`, `REQ-broker-pairing-046`).
2. Stopped: the stop error, without connecting (`REQ-relay-057`, `REQ-relay-058`).
3. Before the record's dial wait ends: `UserLimit` with the remaining wait, without connecting (`REQ-relay-053`).
4. Open and verify a leg, send `ClientHello{key, Dial{id}}`, and wait for the answer, at most 15 s and never beyond `ctx`.
5. `Joined`: return the connection. For an entry with registration off, the latest dial failure is cleared.
6. `Refused`: `KEY_REJECTED` stops the record and returns `KeyRejected`; `USER_LIMIT` returns `UserLimit` and, when the refusal states a wait, sets the record's dial wait to end then; `UNAVAILABLE` returns `CannotJoin`; `TARGET_NOT_REGISTERED` returns `TargetNotRegistered`; any other refusal returns `Unreachable`. For an entry with registration off, the failure becomes the detail.

`Dial` is the same for a redial of a known peer and for a pairing; the caller supplies the identity check that follows inside the connection. It never retries: `link` decides when its next round runs, and a pairing that fails is not retried.

### Test Hooks

`dialLeg` dials through `internal/netdial`. A binary built with the `peers_testenv` build tag and `PEERS_TEST_DIAL_PROXY` set sends every leg's TCP dial to the proxy at that unix socket, and a dial whose proxy cannot be reached fails instead of connecting directly; the classification of the resulting error is unchanged. A release build does not contain the hook ([ADR-e2e-faults-through-dial-proxy](../../adr/adr-e2e-faults-through-dial-proxy.md)).

### Answering a Join Offer

On `JoinOffer`, when fewer than 8 accept legs are being opened for this record, the client opens one: a verified leg with `ClientHello{key, Accept{join_id}}`, waiting at most 15 s for `Joined`, and then passes the connection to `OnAccepted`. A further offer while 8 are open is ignored; the relay answers that dialer `UNAVAILABLE` when its join times out. Eight equals `link`'s limit of unauthenticated connections per source, the most `link` would hold from one relay at once anyway. `KEY_REJECTED` on an accept leg stops the record; every other failure of an accept leg is logged at Debug level and changes neither state nor detail.

## Error and Failure Semantics

`Error()` begins with the reason text, so that each reason of `REQ-relay-016` is distinguishable in a tool result and in `peers broker connect`'s output, and continues with the relay and the cause. A certificate failure names only the kind of failure, never any text the certificate carries:

| Reason | Message |
|---|---|
| `Unreachable` | `relay unreachable: relay <name> (<host:port>): <cause>` |
| `CertificateUnverified` | `relay certificate could not be verified: relay <name> (<host:port>): <sentence of "Verifying a Relay Before Sending the Key">` |
| `KeyRejected` | `relay rejected the API key: relay <name> (<host:port>)` |
| `NoKey` | `no API key for the relay named in the address: <host:port> has no entry in the configuration file` |
| `TargetNotRegistered` | `target not registered at the relay: relay <name> (<host:port>)` |
| `UserLimit` | `relay refused: this relay user exceeded a limit: relay <name> (<host:port>)`, followed by `; retry after <duration>` when the relay stated a wait |
| `CannotJoin` | `relay cannot join the connection at this time: relay <name> (<host:port>)` |
| stopped after a rejected key | `relay rejected the API key: relay <name> (<host:port>) is not used until its entry in the configuration file changes or the Broker restarts` |
| stopped after a supersession | `relay <name> (<host:port>) is not used: its registration was superseded by another registration under the same identity; it is used again when its entry in the configuration file changes or the Broker restarts` |

The certificate failure is the sentence of the table in "Verifying a Relay Before Sending the Key" for its cause. The certificate supplies names, common names and details through these errors, so none of its text appears in the message.

The detail shown with a relay state, empty when `registered`:

| State | Detail |
|---|---|
| `registering` | the latest registration failure: `relay unreachable: <cause>`, `relay certificate could not be verified: <sentence of "Verifying a Relay Before Sending the Key">`, or `relay refused: limit exceeded` for a `USER_LIMIT` or `UNAVAILABLE` refusal; empty before the first failure |
| `registration failed` | `relay rejected the API key; this relay is not used until its entry in the configuration file changes or the Broker restarts`, or `registration superseded by another registration under the same identity; this relay is not used until its entry in the configuration file changes or the Broker restarts` |
| `registration off` | `the latest dial through this relay failed: <message>` until a dial through it succeeds or the entry changes; once stopped, `dialing through this relay has stopped: relay rejected the API key; it resumes when this relay's entry in the configuration file changes or the Broker restarts` |

The detail contains no API key, and no relay message is shown verbatim. Failures on accept legs and refusals the Broker cannot cause (`BAD_REGISTRATION`, `BAD_REQUEST`, `PROTOCOL_VERSION`, `JOIN_EXPIRED`) are logged with the relay's name and treated as "relay unreachable". A relay that lies, refusing everything or claiming supersession, can make the Broker stop using it; that denies service through that relay only and changes nothing about trust between Brokers.

## Concurrency and Transaction Boundaries

Each record set to register has one goroutine running its registration loop, with the leg's reader on a second goroutine while registered; each accept leg runs on its own goroutine; `Dial` runs on the caller's goroutine. All records are under one mutex, which is held only to read or change record fields and is never held across a network operation, a wait or a callback. Every result is applied only if the record's generation is still the one the operation started with. `Reconfigure` replaces records under the mutex and cancels the replaced records' loops after releasing it; `States` copies under the mutex. `OnAccepted` is called without the mutex held. `Close` cancels every loop, closes every leg and drops every record, and returns after the goroutines have exited; no callback runs after it returns.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Registration, keepalive and relay certificate verification | Implemented | `internal/relayclient/verify.go`, `internal/relayclient/leg.go`, `internal/relayclient/register.go` `Start`, `Reconfigure` |
| Waits between registration attempts | Implemented | `internal/relayclient/wait.go` |
| Stopping and resuming | Implemented | `internal/relayclient/client.go` `Reconfigure` |
| Relay states and details | Implemented | `internal/relayclient/client.go` `States`, `AnyRegistered` |
| Dialing through a relay | Implemented | `internal/relayclient/dial.go` `Dial`, `internal/relayclient/client.go` `Usable` |
| Answering join offers | Implemented | `internal/relayclient/join.go` |
