# inbox

`inbox` is the only package that performs I/O against Claude Code's internal formats. It looks up a session's record in the [session registry](../../glossary.md), getting the session's name, status, [inbox socket](../../glossary.md) path, process, session id and job id, watches the registry directory for changes, finds in Claude Code's session transcripts the session a background session continues, and writes one signature-wrapped message frame into an inbox socket. Neither the registry, the transcripts nor the frame format carries a public compatibility promise, so the dependency on them is gathered here, and a Claude Code version change needs a change only here and in the pure rules of [envelope](design-envelope.md). Its only user is the `claude-code` agent type of the [MCP adapter](design-mcpserver.md), so it always runs inside a session's own MCP server process, as the account that session belongs to. The `codex` and `opencode` agent types use neither the inbox socket nor the session registry. The mental model is a pair of hands that can read one form and post one kind of letter, and does nothing it is not told.

## Responsibilities

- Look up a session record in the session registry under a configuration directory by the inbox socket path the caller gives, and return the session's current information (`REQ-agent-messaging-001`, `REQ-agent-messaging-036`).
- Read from a record the session id, the start time of the session process and the job id of a background session, so that the caller can report its [session key](../../glossary.md) (`REQ-topics-036` to `REQ-topics-041`).
- Watch the session registry directory for file changes and tell the caller which record changed; reread one record at the caller's request (`REQ-agent-messaging-005`, `REQ-agent-messaging-010`, `REQ-agent-messaging-012`).
- Find, among the session transcripts modified shortly before, the single line by which Claude Code records a move to a background session ending in a given session id, and return the id of the session it continues, reading only the tails of a bounded number of transcripts (`REQ-topics-037`, `REQ-agent-messaging-149`).
- In a build with the `peers_testenv` tag, record each file its reader opens, so that a test can check what the MCP adapter reads (`REQ-agent-messaging-149`).
- Write a message into an inbox socket, wrapped with the signature the caller gives, presenting the child token on the auth line when the caller gives one and sending no auth line otherwise, and classify the result as written, not written or uncertain ([ADR-inbox-write-by-mcp-adapter](../../adr/adr-inbox-write-by-mcp-adapter.md), `REQ-agent-messaging-022`, `REQ-agent-messaging-023`, `REQ-agent-messaging-086`).
- Carry no session identifier and no reply address in a frame (`REQ-agent-messaging-033`).

### Non-Responsibilities

- Does not decide whether a message should be delivered, and does no visibility check or deduplication; [topic](design-topic.md) and [broker](design-broker.md) own those.
- Does not retry. The write result is returned as it is; the Broker decides on a retry from the adapter's report.
- Does not receive delivery states reported back by a session and binds no socket ([ADR-inbox-write-is-success](../../adr/adr-inbox-write-is-success.md)).
- Does not decide whether a session registers, or under which name; [mcpserver](design-mcpserver.md) decides, with [envelope](design-envelope.md)'s name rule.
- Does not obtain the child token. The MCP adapter reads it from its own environment and passes it in; `inbox` never reads a token a session publishes for other processes.
- Does not compose or validate signatures and does not compute frame sizes; [broker](design-broker.md) composes the signature and [envelope](design-envelope.md) holds the cleaning, escaping and size rules this package applies.
- Does not read another account's session registry or the key files of the sessions in a directory, and reads no Claude Code file other than session registry records and the transcript tails `ContinuedFrom` reads (`REQ-agent-messaging-149`).
- Does not decide whether an agent is session-bound, what a session report carries or what the Broker does with it; [mcpserver](design-mcpserver.md) and [broker](design-broker.md) do.
- Runs no periodic scan of its own; the caller rereads on its own interval ([mcpserver](design-mcpserver.md)).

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

// ContinuedFrom returns the id of the session that sessionID continues after a
// move to a background session, from the continued-in line of a transcript under
// configDir; an empty configDir means this account's default. It returns "" when
// no line or more than one names sessionID.
func ContinuedFrom(configDir, sessionID string) string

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
    SessionID    string    // the record's sessionId; empty when missing or not a string
    StartedAt    time.Time // the record's startedAt, Unix milliseconds; zero when missing or not a positive integer
    JobID        string    // the record's jobId; empty when missing or not a string
}
```

On `/clear` and an in-process `/resume` Claude Code changes `sessionId` in place and keeps `startedAt`, so the process id together with `StartedAt` names one process for its whole life, and a reused process id comes with another `StartedAt`. A record carrying both is what lets [mcpserver](design-mcpserver.md) report a session key; `inbox` treats a record without them as complete. `JobID` is not empty for a background session's record, a move to a background session and a `/fork` alike.

`Deliver` returning nil means exactly this: the frame was written to the socket and the receiving session closed the connection. Whether the session then hands the message to its model at once, queues it, holds it for approval or drops it, `inbox` does not learn; that is what a send's success means for a Claude Code agent (`REQ-agent-messaging-015`). An idle session that receives a message its inbound controls admit starts processing it by itself (`REQ-agent-messaging-021`), which is Claude Code's behaviour on the receiving side ([REF-claude-code-cross-session-messaging](../../references.md)).

`Status` values are decided by Claude Code; the known values are `idle`, `busy`, `waiting` and `shell`, and [mcpserver](design-mcpserver.md) reports any other value, or none, as unknown.

## Dependencies

Frames, the signature wrapper and address encoding are written with claude-code-socket-transport ([REF-claude-code-socket-transport](../../references.md), [ADR-reuse-socket-transport-library](../../adr/adr-reuse-socket-transport-library.md)), whose source is vendored into `third_party` at the commit the references file records and is not updated from upstream automatically. The library implements the protocol derived from Claude Code v2.1.233. The session registry and the session transcripts are read by this package itself, not through the library, and the registry's changes are learned from the operating system's file-change notifications. `inbox` references [envelope](design-envelope.md) for signature validation and body escaping, and no other package of this project; the write deadline is passed in by the caller.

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

A record is read for the fields `name`, `status`, `messagingSocketPath`, `peerProtocol`, `parkedJobId`, `sessionId`, `startedAt` and `jobId`; every other field, `sessionSince`, `kind` and `procStart` among them, is ignored, and a missing field is not an error. Claude Code rewrites a record in place rather than by atomic replacement, so a read can meet half-written content: content that does not parse, including an empty file, gives `ErrPartial`, and the caller keeps the previous values until the next change notification. A record that is absent, is not a regular file (a symbolic link, FIFO, directory, device or socket) or exceeds 256 KiB gives `ErrNoRecord`; the caller treats the session as ended, and `Lookup` skips such files. `peerProtocol` is only read: when it is missing or not a positive integer, `PeerProtocol` is 0 and the record is still complete. `parkedJobId` is only read: a non-empty string makes `Parked` true, while a missing value, `null`, the empty string or a non-string value makes it false and leaves the record complete. `sessionId` and `jobId` are taken when they are strings and are empty otherwise; `startedAt` is taken when it is a positive integer of milliseconds since the Unix epoch and is zero otherwise. None of the three makes a record incomplete, so a record without them is still found and reread.

### Watching and Rereading

`Watch` installs one watch per configuration directory and calls back with the process id owning the record that changed. `Watch` runs no periodic scan; the caller rereads on demand before it uses a record and on its own interval, which covers a change notification lost without a watcher error (`REQ-agent-messaging-150`). The last stop of a watched directory returns after the watcher's goroutine has exited, except when it is called from inside its callback, where waiting would deadlock.

The watch is placed on the deepest directory in which registry changes can be observed now: the registry directory when it exists, otherwise the configuration directory, otherwise the nearest existing ancestor. Startup and later changes use the same logic: when the configuration directory does not exist at start, `Watch` does not fail but watches the nearest ancestor and calls back once with 0, and as the configuration and registry directories appear the watch moves back down level by level. When not even an ancestor can be watched, `Watch` returns an error naming every directory whose watch failed and why. When a watch cannot be installed on a directory, for lack of permission or because the watch limit is reached, that round skips the directory and falls back level by level to the deepest one that can be watched; the next event retries every skipped directory once, so a directory that becomes watchable is picked up again. A fall-back caused by such failures calls back once with 0, and again only when the set of failing directories or their errors changes. When the registry or configuration directory itself is deleted or renamed, the operating system drops its watch even if the path has reappeared by the time the event is handled; on such an event `Watch` treats the watch as gone, selects the target again, installs a watch and reports the difference once from a snapshot. After installing a watch it checks the directory once more, so a directory created between the check and the installation is not missed. When the configuration directory is deleted, or no directory can be watched while running, it calls back once with 0 and recovers through the ancestor's changes, never failing silently.

### Finding the Session a Background Session Continues

Claude Code keeps each conversation's transcript as a file of one JSON object per line, named by the session id, under `projects/<project>/` in the configuration directory. On a move to a background session it appends `{"type":"continued-in","sessionId":<original>,"continuedInSessionId":<new>,...}` to the original's transcript, 0.1 to 0.6 seconds before the background session's record appears. `ContinuedFrom(configDir, sessionID)` finds that line for the new session id. It reads the clock once and calls the unexported `continuedFrom(configDir, sessionID string, now time.Time)` with `time.Now()`, which takes these steps against `now`:

1. It lists the files `<configuration directory>/projects/*/*.jsonl`, an empty configuration directory meaning `.claude` in this account's home directory as for `Lookup`, and skips every entry that is not a regular file, a symbolic link included.
2. It keeps the files last modified at most 60 seconds before `now`, a file modified exactly 60 seconds before `now` or after it included, and, of those, the 32 most recently modified: a transcript with 31 newer ones in the window is read, and one with 32 newer ones is not.
3. From each it reads the last 4 KiB and takes the complete lines in it: if the read starts inside the file, it drops the first line of that range, also when the line starts exactly at the range's start, so that the reader never reads more than 4 KiB; a line that starts before that range, or has no terminating newline yet, is not taken.
4. A line matches when it parses as a JSON object whose `type` is `continued-in`, whose `continuedInSessionId` equals `sessionID`, and whose `sessionId` is a non-empty string other than `sessionID`.
5. With exactly one matching line it returns that line's `sessionId`; with none or more than one it returns the empty string.

One call opens at most 32 transcripts and reads at most 4 KiB of each, whatever the number of projects and transcripts the account has. A transcript that cannot be opened or read, and a line that does not parse, are skipped, and the function returns no error, because its caller treats every failure as no match. The line can be missed: it lies outside the last 4 KiB when Claude Code appended more after it, its transcript falls outside the window when the call comes more than 60 seconds after the move or 32 newer transcripts were modified since, and a second matching line makes the answer empty. In each case the background session starts in its default topics (`REQ-topics-040`). The unit tests of `ContinuedFrom` call `continuedFrom` with a fixed `now` and fix both edges of the window: a matching line in the 32nd most recently modified transcript is found, and one in the 33rd is not; a transcript last modified exactly 60 seconds before `now` is opened, and one last modified 60 seconds and 1 millisecond before it is not (`REQ-agent-messaging-149`).

### Writing

`Deliver` first checks the signature with `envelope.SignatureIntact`: an empty signature, one that cleaning would change, or one over 200 bytes gives `ErrBadSignature` and nothing is written, because the receiver would then deliver the message without a visible sender. It escapes the body with `envelope.EscapeBody`, connects to the socket, writes the auth line when a token was given, writes the frame as one line of JSON, half-closes, and waits for the receiver to close the connection. The body the receiver sees looks like:

```
<cross-session-message from-name="api-worker@hostA#6e604bee53a1">
body
</cross-session-message>
```

The result is classified as follows: a connection failure, or any error before a byte of the frame is written, is not written; the whole line written and the connection closed by the receiver is written; everything else, including a timeout while waiting for the close, is uncertain. The library does not report how many bytes it wrote when it fails during writing, so any failure in that phase is uncertain. Cancelling the caller's context does not interrupt the wait for the receiver's close once the frame is written; the write deadline ends it.

### Test Hooks

A binary built with the `peers_testenv` build tag and `PEERS_TEST_INBOX_OPEN_RECORD_FILE` set to a path appends to that file one line for each file this package opens to read it: the hook sits in `readRecordData` in `internal/inbox/session.go`, through which `Lookup`, `Reread` and the watch's snapshot in `internal/inbox/watch_snapshot.go` read session registry records, and in the transcript read of `ContinuedFrom`, so a record the watch's snapshot reads is recorded too. Each line is a JSON object with `pid`, the process id of the process that opened the file, `path`, the path opened, `offset`, where the read began, and `bytes`, how many bytes it read, each line written with one append so that several MCP server processes can share the file. A test checks the list against `REQ-agent-messaging-149` per session: it gives each simulated session its own file through the existing session environment options, `SessionSpec.Env` of the harness on a local or container node and `syscontainer.WithEnv` in the system container, which reach every MCP server process of that session, so it attributes every open to the original session's processes or to a background session's processes by the file it is in, and a session whose file has no line opened nothing; within one file, `pid` separates the processes of a session that ran several. Directory listings, the watch's events and the socket `Deliver` connects to are not recorded. The hook covers only the reads of this package, through which the MCP adapter reads every Claude Code file it reads ([mcpserver](design-mcpserver.md)); that the Broker opens none is checked with the Broker's file trace of `REQ-agent-messaging-088`, as `REQ-agent-messaging-149` states. A path the process cannot open records nothing, and a release build contains none of this code.

## Error and Failure Semantics

| Situation | Return | Explanation |
|---|---|---|
| No matching complete record | `ErrNoRecord` | The session has not bound an inbox, keeps no record, the configuration directory is wrong, the record is no longer a regular file or is over the size cap, or the session has ended |
| A regular-file record whose content does not parse | `ErrPartial` | The caller keeps the previous values |
| A complete record without `sessionId` or `startedAt` | the `Session`, with `SessionID` empty or `StartedAt` zero | The caller decides what the record is good for; [mcpserver](design-mcpserver.md) keeps its last valid session report |
| `ContinuedFrom` finds no matching line, or more than one, or cannot read a transcript | `""` for no single match; an unreadable transcript is skipped | The background session starts in its default topics |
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
| Reading `sessionId`, `startedAt` and `jobId` | Implemented | `internal/inbox/inbox.go` `Session`; `internal/inbox/session.go` `parseRecord`, `startedAtField` |
| Finding the session a background session continues (`ContinuedFrom`) | Implemented | `internal/inbox/continuedfrom.go` `ContinuedFrom`, `continuedFrom` |
| Recording the files the reader opens in a `peers_testenv` build | Implemented | `internal/inbox/openrecord_testenv.go` `recordOpen`; `internal/inbox/session.go` `readRecordData`; `internal/inbox/continuedfrom.go` `continuedInMatches` |
| Watching the registry directory and rereading | Implemented | `internal/inbox/watch.go` `Watch`, `watcher`, `scanAndNotify` |
| Writing a message and classifying the result | Implemented | `internal/inbox/deliver.go` `Deliver`, `classifySendError` |
| Presenting the child token when the caller gives one | Implemented | `internal/inbox/deliver.go` `Deliver` |
| Writing to a socket path rather than a looked-up session | Implemented | `internal/inbox/deliver.go` `Deliver` |
| Signature check and body escaping through `envelope` | Implemented | `internal/inbox/deliver.go` `Deliver` (`envelope.SignatureIntact`, `envelope.EscapeBody`) |
