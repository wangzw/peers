# inbox

`inbox` is the only package that performs I/O against Claude Code's internal formats. It looks up a session's record in the [session registry](../../glossary.md), getting the session's name, status and [inbox socket](../../glossary.md) path, watches the registry directory for changes, and writes one signature-wrapped message frame into an inbox socket. Neither the registry nor the frame format carries a public compatibility promise, so the dependency on them is gathered here, and a Claude Code version change needs a change only here and in the pure rules of [envelope](design-envelope.md). Its only user is the `claude-code` agent type of the [MCP adapter](design-mcpserver.md), so it always runs inside a session's own MCP server process, as the account that session belongs to. The `codex` and `opencode` agent types use neither the inbox socket nor the session registry. The mental model is a pair of hands that can read one form and post one kind of letter, and does nothing it is not told.

## Responsibilities

- Look up a session record in the session registry under a configuration directory by the inbox socket path the caller gives, and return the session's current information (`REQ-agent-messaging-001`, `REQ-agent-messaging-036`).
- Watch the session registry directory for file changes and tell the caller which record changed; reread one record at the caller's request (`REQ-agent-messaging-005`, `REQ-agent-messaging-010`, `REQ-agent-messaging-012`).
- Write a message into an inbox socket, wrapped with the signature the caller gives, presenting the child token on the auth line when the caller gives one and sending no auth line otherwise, and classify the result as written, not written or uncertain ([ADR-inbox-write-by-mcp-adapter](../../adr/adr-inbox-write-by-mcp-adapter.md), `REQ-agent-messaging-022`, `REQ-agent-messaging-023`, `REQ-agent-messaging-086`).
- Carry no session identifier and no reply address in a frame (`REQ-agent-messaging-033`).

### Non-Responsibilities

- Does not decide whether a message should be delivered, and does no visibility check or deduplication; [topic](design-topic.md) and [broker](design-broker.md) own those.
- Does not retry. The write result is returned as it is; the Broker decides on a retry from the adapter's report.
- Does not receive delivery states reported back by a session and binds no socket ([ADR-inbox-write-is-success](../../adr/adr-inbox-write-is-success.md)).
- Does not decide whether a session registers, or under which name; [mcpserver](design-mcpserver.md) decides, with [envelope](design-envelope.md)'s name rule.
- Does not obtain the child token. The MCP adapter reads it from its own environment and passes it in; `inbox` never reads a token a session publishes for other processes.
- Does not compose or validate signatures and does not compute frame sizes; [broker](design-broker.md) composes the signature and [envelope](design-envelope.md) holds the cleaning, escaping and size rules this package applies.
- Does not read another account's session registry or the key files of the sessions in a directory.

## External Interface Contract

The interface is called by [mcpserver](design-mcpserver.md) only. The implementation follows Claude Code's internal formats; the signatures stay stable.

```go
// Lookup finds the record whose messagingSocketPath equals socketPath in the
// session registry under configDir; an empty configDir means this account's
// default. When several records name the path, the most recently modified one
// wins. It returns ErrNoRecord when no complete record names the path.
func Lookup(configDir, socketPath string) (Session, error)

// Reread rereads the record s came from. ErrNoRecord: deleted, no longer a regular
// file, or over the size cap. ErrPartial: a regular file whose content does not
// parse; the caller keeps the previous value.
func Reread(s Session) (Session, error)

// Watch watches the registry under configDir and calls onChange with the process
// id owning the record that was added, rewritten or deleted, or with 0 when the
// record cannot be told.
func Watch(configDir string, onChange func(pid int)) (stop func(), err error)

// Deliver writes one message to the inbox socket at socketPath with signature sig.
// A non-empty token is presented on the auth line; an empty token sends none.
// nil: written. ErrNotWritten: certainly not written. ErrUncertain: the frame may
// have been received. ErrBadSignature: sig would be altered by cleaning; nothing
// was written.
func Deliver(ctx context.Context, socketPath, sig, text, msgID, token string, timeout time.Duration) error

type Session struct {
    ConfigDir    string // the configuration directory holding the record
    PID          int    // the session process id, the record's file name
    Name         string // the session name as recorded
    Status       string // as recorded, possibly empty
    SocketPath   string // as recorded; empty before the inbox is bound
    PeerProtocol int    // the record's peerProtocol; 0 when missing or not a positive integer
    Parked       bool   // true when parkedJobId is a non-empty string in the record
}
```

`Deliver` returning nil means exactly this: the frame was written to the socket and the receiving session closed the connection. Whether the session then hands the message to its model at once, queues it, holds it for approval or drops it, `inbox` does not learn; that is what a send's success means for a Claude Code agent (`REQ-agent-messaging-015`). An idle session that receives a message its inbound controls admit starts processing it by itself (`REQ-agent-messaging-021`), which is Claude Code's behaviour on the receiving side ([REF-claude-code-cross-session-messaging](../../references.md)).

`Status` values are decided by Claude Code; the known values are `idle`, `busy`, `waiting` and `shell`, and [mcpserver](design-mcpserver.md) reports any other value, or none, as unknown.

## Dependencies

Frames, the signature wrapper and address encoding are written with claude-code-socket-transport ([REF-claude-code-socket-transport](../../references.md), [ADR-reuse-socket-transport-library](../../adr/adr-reuse-socket-transport-library.md)), whose source is vendored into `third_party` at the commit the references file records and is not updated from upstream automatically. The library implements the protocol derived from Claude Code v2.1.233. The session registry is read by this package itself, not through the library, and its changes are learned from the operating system's file-change notifications. `inbox` references [envelope](design-envelope.md) for signature validation and body escaping, and no other package of this project; the write deadline is passed in by the caller.

The library is called with these options:

| Option | Value | Effect |
|---|---|---|
| `Client.Token` | the token the caller gives, when not empty | Presented on the auth line, so the session can verify the writer as its own child |
| `Client.NoAuth` | `true` when the caller gives no token | No auth line; the library's own token discovery, which would fall back to a token the session publishes for other processes, is never reached |
| `Client.Timeout` | the write deadline the caller gives | The limit of one write; the effective deadline is the earlier of it and the caller's context deadline |
| send interface | send by socket address | The library does not look the target up in the registry, so it fills in no session identifier |
| `Message.FromName` | the sender field the caller gives: the sender's display address, `#` and its Broker's fingerprint prefix | The receiver shows the sender from it, and a reply copies it ([ADR-two-agent-addresses](../../adr/adr-two-agent-addresses.md)) |
| `Message.From` | empty | No reply address for Claude Code's own session messaging and no delivery states ([ADR-inbox-write-is-success](../../adr/adr-inbox-write-is-success.md), [ADR-two-agent-addresses](../../adr/adr-two-agent-addresses.md)) |
| `Message.SessionID` | empty | No session identifier: a frame carrying one that differs from the receiver's current identifier is dropped silently, and the identifier changes when a session runs `/clear` |
| `Message.Priority` | `next` | The message goes to the model at the next point it can be processed |
| `Message.MsgID` | the message identifier the caller gives | The link's message identifier, a canonical UUID, so logs on both sides correlate |

## Core Algorithms and Flows

### Looking Up a Session Record

The session registry is the `sessions` directory under the configuration directory, one file per session process, named by the process id plus `.json`; the process id comes from the file name, not from a `pid` field. An empty configuration directory means `.claude` in this account's home directory. `Lookup` reads every record in the directory and takes the one whose `messagingSocketPath` equals the given path, the most recently modified when several do. A half-written, empty or unparsable record is skipped and does not affect the others. The configuration directory and the socket path come from the MCP adapter's own environment; they only select which of this account's own records are read, and this package reads as this account. While a session lasts, `messagingSocketPath` in its record does not change, and it is empty before the inbox is bound.

### Lenient Parsing

A record is read for the fields `name`, `status`, `messagingSocketPath`, `peerProtocol` and `parkedJobId`; every other field is ignored and a missing field is not an error. Claude Code rewrites a record in place rather than by atomic replacement, so a read can meet half-written content: content that does not parse, including an empty file, gives `ErrPartial`, and the caller keeps the previous values until the next change notification. A record that is absent, is not a regular file (a symbolic link, FIFO, directory, device or socket) or exceeds 256 KiB gives `ErrNoRecord`; the caller treats the session as ended, and `Lookup` skips such files. `peerProtocol` is only read: when it is missing or not a positive integer, `PeerProtocol` is 0 and the record is still complete. `parkedJobId` is only read: a non-empty string makes `Parked` true, while a missing value, `null`, the empty string or a non-string value makes it false and leaves the record complete.

### Watching and Rereading

`Watch` installs one watch per configuration directory and calls back with the process id owning the record that changed. There is no periodic scan; the caller also rereads on demand before it uses a record. The last stop of a watched directory returns after the watcher's goroutine has exited, except when it is called from inside its callback, where waiting would deadlock.

The watch is placed on the deepest directory in which registry changes can be observed now: the registry directory when it exists, otherwise the configuration directory, otherwise the nearest existing ancestor. Startup and later changes use the same logic: when the configuration directory does not exist at start, `Watch` does not fail but watches the nearest ancestor and calls back once with 0, and as the configuration and registry directories appear the watch moves back down level by level. When not even an ancestor can be watched, `Watch` returns an error naming every directory whose watch failed and why. When a watch cannot be installed on a directory, for lack of permission or because the watch limit is reached, that round skips the directory and falls back level by level to the deepest one that can be watched; the next event retries every skipped directory once, so a directory that becomes watchable is picked up again. A fall-back caused by such failures calls back once with 0, and again only when the set of failing directories or their errors changes. When the registry or configuration directory itself is deleted or renamed, the operating system drops its watch even if the path has reappeared by the time the event is handled; on such an event `Watch` treats the watch as gone, selects the target again, installs a watch and reports the difference once from a snapshot. After installing a watch it checks the directory once more, so a directory created between the check and the installation is not missed. When the configuration directory is deleted, or no directory can be watched while running, it calls back once with 0 and recovers through the ancestor's changes, never failing silently.

### Writing

`Deliver` first checks the signature with `envelope.SignatureIntact`: an empty signature, one that cleaning would change, or one over 200 bytes gives `ErrBadSignature` and nothing is written, because the receiver would then deliver the message without a visible sender. It escapes the body with `envelope.EscapeBody`, connects to the socket, writes the auth line when a token was given, writes the frame as one line of JSON, half-closes, and waits for the receiver to close the connection. The body the receiver sees looks like:

```
<cross-session-message from-name="api-worker@hostA#6e604bee53a1">
body
</cross-session-message>
```

The result is classified as follows: a connection failure, or any error before a byte of the frame is written, is not written; the whole line written and the connection closed by the receiver is written; everything else, including a timeout while waiting for the close, is uncertain. The library does not report how many bytes it wrote when it fails during writing, so any failure in that phase is uncertain. Cancelling the caller's context does not interrupt the wait for the receiver's close once the frame is written; the write deadline ends it.

## Error and Failure Semantics

| Situation | Return | Explanation |
|---|---|---|
| No matching complete record | `ErrNoRecord` | The session has not bound an inbox, keeps no record, the configuration directory is wrong, the record is no longer a regular file or is over the size cap, or the session has ended |
| A regular-file record whose content does not parse | `ErrPartial` | The caller keeps the previous values |
| The signature is empty, would change under cleaning, or exceeds 200 bytes | `ErrBadSignature` | Nothing written |
| The socket cannot be connected, or an error before writing | `ErrNotWritten` | Safe to retry |
| A failure while writing, or no close from the receiver after writing | `ErrUncertain` | The frame may have been received; a retry may deliver it twice |
| The receiver read the frame and then dropped it | nil | `inbox` cannot know: an inbound policy refusal, the per-sender rate limit, a duplicate of the same sender's previous text within 30 seconds, or a full queue; every message the MCP adapter writes counts at the receiver as from one sender ([ADR-no-broker-rate-limiting](../../adr/adr-no-broker-rate-limiting.md)) |

Writing is not idempotent: the same message written twice arrives twice, and the receiver drops a repeat only when the same sender sends identical text within 30 seconds. The system deduplicates in the Broker before any hand-off.

When a Claude Code version makes the frame or registry format incompatible, it shows as `Lookup` finding no record, or `Deliver` returning nil while the session receives nothing. The second case cannot be detected by `inbox` and is caught only by verification with a real session.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Looking up and leniently parsing a session record | Implemented | `internal/inbox/session.go` `Lookup`, `Reread`, `parseRecord`, `protocolField` |
| Watching the registry directory and rereading | Implemented | `internal/inbox/watch.go` `Watch`, `watcher`, `scanAndNotify` |
| Writing a message and classifying the result | Implemented | `internal/inbox/deliver.go` `Deliver`, `classifySendError` |
| Presenting the child token when the caller gives one | Implemented | `internal/inbox/deliver.go` `Deliver` |
| Writing to a socket path rather than a looked-up session | Implemented | `internal/inbox/deliver.go` `Deliver` |
| Signature check and body escaping through `envelope` | Implemented | `internal/inbox/deliver.go` `Deliver` (`envelope.SignatureIntact`, `envelope.EscapeBody`) |
