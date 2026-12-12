# localclient

`localclient` is the client side of the Broker's [local interface](../../glossary.md) that every local caller shares: it selects which running [Broker](../../glossary.md) serves the calling account, connects to that Broker's local socket only after checking which account answers on it, compares the local protocol version, and turns each way the connection can fail into one classified state with a sentence for the user. The [SDK](sdk/design-sdk.md), and through it the [MCP adapter](design-mcpserver.md) and the [command-line client](../../glossary.md), use it to reach their Broker; the terminal commands that talk to a running Broker use the same selection. When the caller supplies an in-process dialer, it connects to the session's [embedded Broker](../../glossary.md) through that dialer and selects and probes nothing. It never starts a Broker and never decides anything on a Broker's behalf. The mental model is a switchboard operator for one account: find the right Broker once, then keep ringing that same Broker until it answers. The package is `pkg/peers/localclient`. The Python and TypeScript SDKs implement the same selection, checks and classification in their own languages ([sdk-python](sdk/design-sdk-python.md), [sdk-typescript](sdk/design-sdk-typescript.md)); every text in this document is the same, byte for byte, in each of them.

## Responsibilities

- Select the Broker that serves the calling account: a running [user Broker](../../glossary.md) of the account when one answers, otherwise the [system Broker](../../glossary.md) when the account may connect to it; run as root, the system Broker (`REQ-broker-config-026`).
- Check the process credentials of the process answering on a local socket before sending any byte to it, and refuse a socket answered by an account that may not serve a Broker at that path.
- Exchange `Hello` and report whether the Broker speaks the caller's local protocol version, together with the level the Broker reports, so the caller can stop and explain a version mismatch (`REQ-broker-config-016`).
- When the caller supplies an embedded dialer, fix the target to the embedded Broker, never run the selection, and connect to it only through that dialer (`REQ-embedded-broker-001`, `REQ-embedded-broker-002`).
- After a connection to the selected Broker is lost, connect again only to the same socket or, for an embedded Broker, the same dialer, never to another Broker, and never start one (`REQ-broker-config-037`).
- Classify every failure to select, connect or say `Hello` into a state with a sentence that says what is wrong and how to start or reach a Broker, or, when an embedded Broker did not start, what failed (`REQ-broker-config-038`, `REQ-agent-messaging-038`).

### Non-Responsibilities

- Does not register agents, hold registration streams or decide when to retry them; the [SDK](sdk/design-sdk.md) owns the registration lifecycle and its backoff.
- Does not start, install or restart a Broker. A system Broker is started by its service manager; a user Broker by the user service manager or by the user in a terminal.
- Does not decide permission. Which calls an account may make is decided by [broker](design-broker.md) from the process credentials on its side of the socket.
- Does not compute where a Broker keeps its configuration or data; only the runtime directory and the local socket path, whose rules are listed in [config](design-config.md), matter here.

## External Interface Contract

The interface is called by the [SDK](sdk/design-sdk.md), by [mcpserver](design-mcpserver.md) and its `termcmd`, and by `cmd/peers`. The signatures are stable inside the repository; the texts are the stable part users see. The package is unstable: an incompatible change is allowed only in a minor release and is listed in the changelog.

```go
// Kind is the kind of Broker a target names.
type Kind int // KindUser, KindSystem, KindEmbedded

type Target struct {
    Path string // the local socket; empty for KindEmbedded
    Kind Kind
}

// Find selects the Broker that serves the calling account; it never starts one
// and never returns a KindEmbedded target.
// It returns ErrNoBroker when no Broker answers, a *NoPermissionError that also
// matches ErrNoBroker when this account may not connect to the system socket,
// and a *PeerMismatchError when a socket is answered by an account that may not
// serve it.
func Find(ctx context.Context) (Target, error)

// ErrNoBroker reports that no Broker answers for the calling account; its text
// is the "No Broker Available" text.
var ErrNoBroker error

// NoPermissionError reports that this account may not connect to the system
// socket; it matches ErrNoBroker and never says whether the Broker runs. Path
// and Kind name the socket and its kind.
type NoPermissionError struct{ Path string; Kind Kind }

// PeerMismatchError reports a socket answered by an account that may not serve
// the Broker at its path; its Error names the path and the answering uid.
type PeerMismatchError struct{ /* unexported fields */ }

// SystemRetryDeadline is how long Find keeps retrying a system socket that
// exists and may be connected to but has no process answering.
const SystemRetryDeadline = 10 * time.Second

// Dial opens a gRPC connection to t whose every underlying socket connection is
// checked by process credentials before gRPC writes a byte.
func Dial(t Target) (*grpc.ClientConn, localpb.LocalClient, error)

// Hello exchanges protocol versions; Compatible is false on a version mismatch.
// It is bounded only by ctx.
func Hello(ctx context.Context, c localpb.LocalClient) (HelloResult, error)

type HelloResult struct {
    Compatible    bool
    BrokerVersion uint32 // 0 when the Broker's refusal names none
    Level         localpb.ServiceLevel
    Refusal       string // the ErrorDetail message of a version_mismatch refusal, as the Broker sent it; empty otherwise
}

// Phase classifies why a Connector returned no connection.
type Phase int // PhaseNoBroker, PhaseUnavailable, PhaseRejected, PhaseVersionMismatch, PhaseEmbeddedFailed

// Connector selects a Broker on its first Connect and dials only that target
// afterwards.
type Connector struct{ ... }

func NewConnector() *Connector

// NewConnectorWith returns a Connector configured by o; NewConnector() equals
// NewConnectorWith(ConnectorOptions{}).
func NewConnectorWith(o ConnectorOptions) *Connector

// ConnectorOptions configures a Connector.
type ConnectorOptions struct {
    Target          *Target // non-nil: the selection is already made; the Connector dials only this target
    ProtocolVersion uint32  // sent in Hello and named in a mismatch; 0 means localpb.ProtocolVersion
    Caller          string  // the name of a non-MCP calling program; empty keeps every text as it is
    EmbeddedDial    func(context.Context) (net.Conn, error) // non-nil: the target is Target{Kind: KindEmbedded}; every connection comes from this function
}

// Connect returns a connection whose Hello succeeded and was compatible, or an
// *Unavailable describing why there is none. It returns ctx.Err() when ctx ends.
func (c *Connector) Connect(ctx context.Context) (*Conn, error)

// Conn is a connection whose Hello succeeded and was compatible.
type Conn struct {
    CC     *grpc.ClientConn // the caller closes it when done
    Client localpb.LocalClient
    Target Target
    Hello  HelloResult
}

type Unavailable struct {
    Phase  Phase  // PhaseNoBroker, PhaseUnavailable, PhaseRejected, PhaseVersionMismatch, PhaseEmbeddedFailed
    Detail string // what is wrong, for the user
    Remedy string // what to do, for the user; may be empty
}

// Error returns Detail, then ". To fix it, " and Remedy when Remedy is not
// empty.
func (u *Unavailable) Error() string

// Lost classifies, by probing the selected target, a connection from Connect
// that ended without an ErrorDetail from the Broker; it is never nil.
func (c *Connector) Lost(ctx context.Context) *Unavailable

// WaitMismatchEnd blocks until the connection kept after a PhaseVersionMismatch
// leaves READY or ctx ends, then closes it; it returns nil at once when none is
// kept, and ctx's error when ctx ends first.
func (c *Connector) WaitMismatchEnd(ctx context.Context) error

// UserSocketPath returns the calling account's user Broker socket; for root it
// is the system socket.
func UserSocketPath() string
```

`Unavailable.Detail` and `Unavailable.Remedy` are complete sentences an adapter shows as they are: the MCP adapter returns them as the explanation of a tool error, and the command-line client shows them as its state line. `Phase` decides the error code the MCP adapter attaches: `version_mismatch` for `PhaseVersionMismatch` and `internal` for the others. When `ConnectorOptions.Caller` is set, the texts name that calling program instead of this session and this MCP server and drop the clauses about a Claude Code session; an empty `Caller` keeps every text unchanged.

When `EmbeddedDial` is set, the Connector fixes its target to `Target{Kind: KindEmbedded}` and never calls `Find`; it probes no socket and checks no answering uid, because the Broker side reads the process credentials of the connection. It dials through `grpc.NewClient("passthrough:///embedded", grpc.WithContextDialer(...))` with the injected function, runs `Hello` and the version check as for any target, and reconnects only to that target. The function may block until the embedded Broker has started. It receives gRPC's per-attempt connect context, not the context of `Connect`, and `Connect` stops waiting after the 3-second `Hello` bound (`helloTimeout`). A startup still running at that point yields `PhaseUnavailable` and the next `Connect` dials again; a startup that failed makes the function return its failure at once. gRPC dials lazily and reports a failed dial as an `Unavailable` status wrapping the text, so the Connector wraps `EmbeddedDial` and keeps the dial result of each connection attempt separately, so that a dial returning after its connection closed never affects a later result. When `Hello` on the embedded target fails, it classifies that attempt's dial result instead of formatting the gRPC status: a context error from the dial, or `Hello` ending at its 3-second bound, gives `PhaseUnavailable` with `the embedded Broker is still starting; retry shortly`; an error of the dial that is not a context error gives `PhaseEmbeddedFailed`; and a connection the dial returned gives `PhaseUnavailable` with `the embedded Broker is stopping`. When `Hello` answers that the local protocol versions are not compatible, it gives `PhaseEmbeddedFailed`, not `PhaseVersionMismatch`, with `the embedded Broker did not start: ` followed by the version-mismatch detail. A connection `Hello` had accepted that is lost later reports `the embedded Broker is stopping` too, whatever a later attempt's dial returned. The MCP adapter maps `PhaseEmbeddedFailed` to its "embedded Broker failed" state ([mcpserver](design-mcpserver.md)). `EmbeddedDial` uses standard-library types only, so a caller that supplies it references no part of `broker`.

## Dependencies

`localclient` references `pkg/peers/localpb` for the client and messages of the local interface. It names the runtime directory and the local socket by the same rules as [config](design-config.md) without referencing it, because a package under `pkg/` references nothing under `internal/`. It does not reference the `broker` package, matching the module dependency graph, because the Broker and its clients run in different processes. Process credentials are read with `SO_PEERCRED` on Linux and `LOCAL_PEERCRED` on macOS.

## UML Diagrams

The activity below is the selection `Find` performs. A user socket that passes the process-credentials check ends the selection even when a system Broker also runs; the system socket is tried only when no user Broker answers. The diagram omits the 10-second retry of a refused system socket, described under "Selecting the Broker".

```mermaid
flowchart TD
    start([Find]) --> user{"a user socket candidate answers<br/>and passes the credentials check?"}
    user -- "one" --> pickUser[select it]
    user -- "both" --> lock{"one holds the account lock?"}
    lock -- yes --> pickLocked[select the locked one]
    lock -- no --> pickRule[select the one the location rule names]
    user -- "a candidate answers with the wrong account" --> mismatchUser([PeerMismatchError])
    user -- none --> root{"caller is root?"}
    root -- yes --> none([ErrNoBroker])
    root -- no --> sys{"system socket accepts<br/>and its peer is root?"}
    sys -- yes --> pickSys[select the system socket]
    sys -- "peer is not root" --> mismatchSys([PeerMismatchError])
    sys -- "missing, no right, or refused for 10 s" --> none
```

## Core Algorithms and Flows

### Selecting the Broker

`Find` takes the first that holds, in this order (`REQ-broker-config-026`):

| Order | Condition | Selected |
|---|---|---|
| One | A user Broker of this account answers on the local socket in the preferred or fallback runtime directory | The candidate that passes the process-credentials check; when both pass, the one whose account lock is held; when neither lock is held, the one the location rule names |
| Two | The system Broker's local socket exists, this account may connect, and the connection is accepted | That socket |
| Three | Neither holds | Nothing: `ErrNoBroker`, or a `*PeerMismatchError` when the system socket is answered by a non-root account |

An account has a user Broker exactly when one runs under it: a user Broker that is installed but not running does not count, and the account's callers then use the system Broker. Root's user socket and the system socket are the same path, so root always selects the system Broker, and the path is probed once.

Whether a Broker is available is judged by whether its local socket can be connected: a missing socket, a socket this account has no right to connect to and a refused connection all count as unavailable. An embedded Broker is never a candidate: it has no socket to probe, and a Connector with `EmbeddedDial` skips this selection entirely, so no selection reaches an embedded Broker and an embedded Broker never affects which Broker a terminal command selects ([ADR-broker-deployment-modes](../../adr/adr-broker-deployment-modes.md)).

Both user candidates are probed because another account may occupy the preferred runtime directory, delete it and create it again; as soon as one candidate passes the process-credentials check it is usable, and the other failing does not change the choice. An administrator restricts which accounts may use the system Broker with the system socket's file permission (`REQ-broker-config-027`); an account with no right to connect falls to the third step, with an error that still matches `ErrNoBroker` and is a `*NoPermissionError` naming the socket, so a command can say the account may not connect instead of reporting that the Broker is not running.

When the system socket exists and this account may connect but the connection is refused, `Find` retries with backoff for up to 10 seconds; a connection within that time selects the system Broker, and after 10 seconds without an answer it is unavailable. A Broker restart is exactly when another account may take over the socket, so when any probe during the retries finds the socket answered by an account that may not serve the system Broker, `Find` returns the mismatch at once instead of waiting out the 10 seconds.

### Checking the Answering Account

After connecting to a socket and before sending any byte, `localclient` reads the process credentials of the process on the other end and checks its effective uid: for this account's user socket it must equal the caller's effective uid, for the system socket it must be 0. A socket that fails the check is treated as unavailable, and the error names the path and the uid that answered. `Dial` checks every underlying connection gRPC opens and accepts only this account or root, whichever target it dials, so a socket another account takes over after selection is never used; the Python and TypeScript SDKs make the same check on a socket they connect themselves before their gRPC client writes to it ([ADR-sdk-account-check-on-own-socket](../../adr/adr-sdk-account-check-on-own-socket.md)). A mismatch on a user socket is reported as it is: starting another Broker could not bind that path either. No such check applies to an embedded target: the connection is one end of a socket pair inside the calling process, and the Broker side reads the process credentials of that process ([broker](design-broker.md)).

### Version Check

After connecting, the caller sends `Hello` with its `localpb.ProtocolVersion`. The Broker answers a `Hello` of its own version with that version and its level. It answers a `Hello` of another version with a `version_mismatch` error, keeps the connection open, and answers every later call on it except `Hello` with `version_mismatch`, also after a later `Hello` of the matching version. A Broker of an earlier release may instead answer with its own, different version; the caller treats both answers as a mismatch. `Hello` is bounded only by the caller's context; a `Connector` bounds its own `Hello` at 3 seconds so that a Broker that stops answering cannot hold up `Connect`, and a terminal command bounds it at the 10 seconds a unary call has ([broker](design-broker.md) "External Interface Contract"). `Connect` then returns `PhaseVersionMismatch`, keeps the connection until it leaves the READY state (the Broker exited or restarted), and only then lets the caller connect again, so it neither polls a mismatched Broker nor loses the moment the Broker restarts. The remedy names what to restart: for a user Broker, restart this account's Broker with the same peers version, by `peers-broker install` as a user service or `peers-broker run` in a terminal; for a system Broker, ask the administrator to restart the system service with the same version.

### Reconnecting

A `Connector` selects once. After a target has been selected, every later `Connect` dials that target only, whether the target is a user or a system Broker: the user Broker is restarted by the user service manager or by the user, the system Broker by its service manager, and a caller connected to one never switches to the other (`REQ-broker-config-037`). The wait between attempts is the caller's: [adapter](design-adapter.md) waits 250 milliseconds after the first failure, doubles the wait after each further failure up to 5 seconds, and resets it only when a registration completes.

### No Broker Available

When `Find` selects nothing, `Connect` returns `PhaseNoBroker` with a text that first says that, if the host has a system Broker, the administrator should be asked to start it, and then gives the two ways to start a user Broker: install and start it as a user service with `peers-broker install`, or run `peers-broker run` in a terminal (`REQ-broker-config-038`). After the user starts a Broker, or moves it to a free listen address and restarts it, the next `Connect` selects it (`REQ-broker-config-024`).

### Classifying a Lost or Failed Connection

| Situation | Phase | Detail |
|---|---|---|
| No candidate answers at selection | `PhaseNoBroker` | The text of "No Broker Available" |
| A socket is answered by an account that may not serve it, at selection or on reconnecting | `PhaseUnavailable` | The path and the uid that answered; at selection with no user Broker, followed by the ways to start a user Broker |
| The socket answers, the answering account is right, and the Broker closes the connection during the handshake | `PhaseRejected` | The Broker is running but refused this connection, perhaps because this account's or the host's connection count is full; retry shortly |
| The selected socket is missing or refuses the connection on reconnecting | `PhaseUnavailable` | For a user Broker, that the Broker is unavailable and the connection is retried in the background; for a system Broker, that the system Broker is unavailable and the administrator should be contacted |
| The socket answers with the right account but `Hello` fails otherwise | `PhaseUnavailable` | The Broker is running but not answering, followed by the original error; the connection is retried, and for a system Broker the administrator is asked to check it when it persists |
| This account may not connect to the selected socket, or the probe fails another way | `PhaseUnavailable` | `cannot reach the system Broker at <path>: <error>` for a system Broker, the same form with `the Broker` for a user Broker; it does not claim the Broker is running |
| The versions differ | `PhaseVersionMismatch` | Both protocol versions, with the remedy of "Version Check" |
| The embedded dialer has not returned when the 3-second `Hello` bound ends, because the embedded Broker is still starting | `PhaseUnavailable` | `the embedded Broker is still starting; retry shortly`, with no remedy that names starting or installing a Broker or `peers-broker` |
| The embedded dialer returns an error | `PhaseEmbeddedFailed` | `the embedded Broker did not start: <cause>`, with no remedy that names starting or installing a Broker or `peers-broker` |
| A version mismatch on the embedded target | `PhaseEmbeddedFailed` | The versions in the cause after `the embedded Broker did not start: `, with no remedy sentence |
| A connection the embedded target's `Hello` accepted is lost, or `Hello` fails after the dialer returned one | `PhaseUnavailable` | `the embedded Broker is stopping`, with no remedy sentence |

When a socket is missing or refuses the connection, the text never states that a Broker is running, because a Broker killed without removing its socket file looks the same. The sentence "Broker unavailable" appears once per text, followed by the original error.

## Error and Failure Semantics

`Find` and `Connect` return only the values in the table above or a cancelled context; no failure terminates the caller. A caller that keeps a `Connector` across failures recovers without user action once the selected Broker answers again (`REQ-agent-messaging-038`).

## Concurrency and Transaction Boundaries

`Find`, `Dial` and `Hello` hold no shared state and may run concurrently. A `Connector` serializes its `Connect` calls; the selected target is fixed after the first successful selection and is never changed by a later call.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Package `pkg/peers/localclient` | Implemented | `pkg/peers/localclient` |
| Selecting the Broker by account | Implemented | `pkg/peers/localclient/select.go` `Find` |
| Checking the answering account | Implemented | `pkg/peers/localclient/select.go` `Dial`; `pkg/peers/localclient/conn.go` `inspectSocket`; `pkg/peers/localclient/peercred.go` `systemPeerUID` |
| Version check | Implemented | `pkg/peers/localclient/conn.go` `Hello`; `pkg/peers/localclient/connector.go` `Connect`, `WaitMismatchEnd` |
| Level reported by `Hello` | Implemented | `pkg/peers/localclient/conn.go` `Hello` |
| Reconnecting to the selected Broker only | Implemented | `pkg/peers/localclient/connector.go` `Connector` |
| Embedded target through an injected dialer | Implemented | `pkg/peers/localclient/connector.go` `NewConnectorWith`, `Connect`, `Lost`; `pkg/peers/localclient/select.go` `KindEmbedded`, `Dial`; `pkg/peers/localclient/texts.go` |
| Classified failure states and texts | Implemented | `pkg/peers/localclient/connector.go` `Connect`, `Lost`; `pkg/peers/localclient/texts.go` |
