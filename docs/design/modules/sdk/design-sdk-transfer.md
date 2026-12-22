# sdk-transfer

`sdk-transfer` is the file-transfer engine of the [SDK](../../../glossary.md): the package `transfer` at `pkg/peers/internal/transfer`, which only `pkg/peers` imports and which runs behind the file-transfer API of [sdk](design-sdk.md), together with the contract between two [adapters](../../../glossary.md) that every language's SDK implements. It reads the file on the sending adapter and writes it on the receiving one, under the [file policy](../../../glossary.md) the adapter's [Broker](../../../glossary.md) gives it; the Broker carries the control messages on the [link](../../../glossary.md) and forwards the records of a [file-transfer connection](../../../glossary.md) without reading them, and never opens a file of any account ([ADR-file-content-in-adapters](../../../adr/adr-file-content-in-adapters.md)). The mental model is a registered parcel with a receipt: the sender pins one regular file by an open descriptor and its SHA-256, the receiver decides and issues a one-time receipt, the bytes travel sealed so that only the two adapters can read them, and only a file that matches the receipt and the offer gets a name in the receiving directory. Between two adapters of one Broker that run under the same OS uid, the sender gives the receiver a read-only descriptor of the source over the receiver's private Unix socket instead ([ADR-file-local-direct-copy](../../../adr/adr-file-local-direct-copy.md)); other local adapters declaring direct transport exchange the same sealed records over a Broker-brokered Unix socketpair ([ADR-file-local-direct-transport](../../../adr/adr-file-local-direct-transport.md)).

Reading guide: Core Concepts, External Interface Contract and the Worked Example give the model. Core Data Structures fixes what two adapters, possibly in different languages, must produce identically. The remaining flows and Error and Failure Semantics are reference for implementers, and Concurrency and Transaction Boundaries is the final self-check.

## Core Concepts

A [file transfer](../../../glossary.md) moves one regular file from one [agent](../../../glossary.md) to another and is named by an offer id that the sending side chooses. It lives in the memory of the two adapter processes and of the Brokers between them, and nothing about it is written to disk except the file being received; the exit of either adapter ends it.

The sender commits to the content before the receiver decides. It opens the file once, keeps that descriptor until the transfer ends, hashes the content from it, and sends an [offer](../../../glossary.md), an A2A Message ([REF-a2a](../../../references.md), [ADR-a2a-message-body](../../../adr/adr-a2a-message-body.md)) that carries the given path, the resolved path, the owner, the permissions, the size and the SHA-256. Every later step reads through the same descriptor and compares the file's identity and times again, so a file swapped or changed after the offer fails as changed instead of travelling under the offer's checksum.

The receiver decides in two stages: the offer check and its local policy filter every offer before the agent learns of it, and then the agent itself accepts it; no offer from any sender is accepted without the agent's call. Accepting issues a [receive token](../../../glossary.md) and, for a file sent over a file-transfer connection, the receiver's half of an X25519 key agreement ([REF-x25519](../../../references.md)); for a channel offer it also offers its private direct-copy socket when it can create one. Content that arrives without the token, or that differs from what the token binds, is discarded and reported as a security event.

A file travels by one of two deliveries, chosen from its size alone. A file of at most 750 000 bytes travels inline, as a content message on the link. A larger file travels over a file-transfer connection between the two Brokers, which the Broker that opened the link's current connection opens, or between two adapters of one Broker over the sealed path. Each adapter writes and reads that connection's records on a `Transfer` stream it opens to its own Broker, and each Broker copies them one to one ([ADR-file-channel-forwarded-by-brokers](../../../adr/adr-file-channel-forwarded-by-brokers.md)). The two adapters seal every record after the opening exchange with ChaCha20-Poly1305 ([REF-chacha20-poly1305](../../../references.md)) under keys derived with HKDF ([REF-hkdf](../../../references.md)) from the key agreement, so the Brokers and any relay forward ciphertext only ([ADR-file-records-sealed-by-adapters](../../../adr/adr-file-records-sealed-by-adapters.md)). A connection that drops resumes from the receiver's verified offset while both adapter processes live, and every transfer that stops making verified progress ends by a bounded time. When both agents of one Broker are served by adapters of the same OS uid, a channel transfer copies the file directly from the sending adapter's descriptor to the receiving adapter over the receiver's private Unix socket instead: no Broker forwards content, no key is derived and no sealed record or Broker `Transfer` stream carries content or records; the receiver keeps a standby sealed `Transfer` stream ready beside its listener and abandons it when direct copy wins ([ADR-file-local-direct-copy](../../../adr/adr-file-local-direct-copy.md)). When both local adapters declare direct transport and the transfer is not such a direct copy, the Broker hands each adapter one end of a Unix socketpair through a one-time handoff, and the same sealed records flow directly over it while the `Transfer` streams serve only as cancellation and expiry control ([ADR-file-local-direct-transport](../../../adr/adr-file-local-direct-transport.md)).

The receiver gives no unverified data a final name. Bytes go into a hidden, locked part file created exclusively in the [receiving directory](../../../glossary.md); only after the size and the SHA-256 match the offer is the file published, without replacing anything, under a random name with no extension and mode `0600`. Any rename, mode change or move afterwards is the agent's own act; the offer's name, path, mode and note are the sender's unverified claims, and no notice presents them as something to apply.

## Responsibilities

- Refuse a send whose file policy cannot be obtained, whose path is not a regular file after following links, whose name is not one valid path component, or whose given or resolved path falls under the [never-send list](../../../glossary.md), before anything is sent (`REQ-file-transfer-004` to `REQ-file-transfer-007`, `REQ-file-transfer-009`, `REQ-file-transfer-012`, `REQ-file-transfer-014`).
- Hash the file from the descriptor it keeps open, keeping the SHA-256 of every 64 KiB block, send the offer with every item the receiver is told, and fail the transfer as changed when the file's identity, size or times differ before inline content, at each `Start` and before `End`, or when a block read for sending differs from its hash (`REQ-file-transfer-001`, `REQ-file-transfer-002`, `REQ-file-transfer-011`, `REQ-file-transfer-013`).
- Run the offer check and the id check on every incoming offer and the policy filter (allowed senders as the Broker decided them, the receiving directory's checks, quota, free space), and decline a refused offer with its reason before the agent learns of it, telling the agent only of the refusals it can act on (`REQ-file-transfer-018`, `REQ-file-transfer-019`, `REQ-file-transfer-021`, `REQ-file-transfer-048`, `REQ-file-transfer-049`, `REQ-file-transfer-099`, `REQ-file-transfer-101`, `REQ-file-transfer-116`).
- Accept an offer only when the agent asks: check the receiving directory against its rules, its file system, its ACL and the [no-write list](../../../glossary.md), reserve the size, issue the receive token and the key half, create a private direct-copy listener where one is usable, and send the accept (`REQ-file-transfer-023`, `REQ-file-transfer-046` to `REQ-file-transfer-049`, `REQ-file-transfer-116`).
- Deliver the content inline, as sealed records on a `Transfer` stream or over a Broker-brokered socketpair, or by direct copy over the adapters' private Unix socket, enforce the record rules on what the other side sends, report verified direct-transport progress to the Broker, resume a dropped connection or direct socket from the verified offset, fall back from a direct copy or direct-transport handoff that fails before content moves, end a direct copy that fails after content moves without resuming, end a transfer whose verified progress stops by the stall timeout, the resume window and the total lifetime, and end the transfer with a result both sides agree on (`REQ-file-transfer-034`, `REQ-file-transfer-036` to `REQ-file-transfer-038`, `REQ-file-transfer-043`, `REQ-file-transfer-044`, `REQ-file-transfer-098`, `REQ-file-transfer-103`, `REQ-file-transfer-105` to `REQ-file-transfer-108`, `REQ-file-transfer-110`, `REQ-file-transfer-111`).
- Verify the token, the size and the SHA-256 of what arrives, never write past the offered size (`REQ-file-transfer-109`), delete the part file on any failure, and report a mismatch as a security event to the Broker and as a warning to both agents, the sending side deriving its warning from the reason itself (`REQ-file-transfer-029` to `REQ-file-transfer-033`, `REQ-file-transfer-059`).
- Publish a verified file under a random name in the receiving directory without replacing or following anything, and delete part files left by a process that died, never its own (`REQ-file-transfer-045`, `REQ-file-transfer-051`, `REQ-file-transfer-052`).
- Keep the receiving directory within `files.receive_quota_mib` and the file system above `files.min_free_mib` of free space by accounting at the accept and allocating disk blocks only as verified data arrives, and refuse no file for its size alone (`REQ-file-transfer-060` to `REQ-file-transfer-062`, `REQ-file-transfer-084`, `REQ-file-transfer-085`).
- Expire, decline, cancel and abandon transfers by their lifetimes, by the agent's call and when the agent closes, telling the other side once, within the SDK's closing bound, without retrying (`REQ-file-transfer-024` to `REQ-file-transfer-026`, `REQ-file-transfer-071`).
- Report each state a transfer enters to the SDK, keep the agent's list of transfers, and decline every offer for a program that handles none (`REQ-file-transfer-057`, `REQ-file-transfer-058`, `REQ-file-transfer-072`, `REQ-file-transfer-074` to `REQ-file-transfer-076`, `REQ-file-transfer-097`).

### Non-Responsibilities

- Does not offer an API to programs, build notices or escape anything; the SDK's `peers` package wraps the engine, builds each `FileEvent` and its notice with [envelope](../design-envelope.md)'s quoting, and the engine passes on the other side's strings that passed the offer check unchanged ([sdk](design-sdk.md)).
- Does not keep the Broker's offer table, enforce which side may send which kind, match `files.accept_from`, dial a file-transfer connection or limit bandwidth; [broker](../design-broker.md) and [link](../design-link.md) do.
- Does not map its typed messages to the A2A shapes on the link or build the offer's file URL; the Broker does.
- Does not send directories, several files per offer or byte ranges, and applies neither the sender's mode, owner nor times on the receiver.
- Does not resume a transfer after its own process, the other adapter's process or a Broker restarts.
- Does not keep received files out of version control.

## External Interface Contract

The program-facing API (`SendFile`, `AcceptFile`, `DeclineFile`, `CancelTransfer`, `Transfers`, `FileHandler`, `FileEvent` and `Transfer`), its texts for an unavailable policy and an oversized offer, and its bounds for resending, reopening and closing are the SDK's ([sdk](design-sdk.md)). This sub-module's contract is what the two adapters exchange, in Core Data Structures, and the engine's behaviour behind that API, below. Every rule of this document binds the SDK of every language; [sdk-python](design-sdk-python.md) and [sdk-typescript](design-sdk-typescript.md) implement it in their own code, and the [conformance suite](design-sdk-conformance.md) runs one language's sender against another's receiver over the sealed path, including resume, direct copy, direct transport and direct-transport handoff fallback.

- `SendFile` returns once the policy and the path checks pass, with the transfer in `hashing`; hashing and sending the offer continue in the background.
- `AcceptFile` returns the receiving directory after its first attempt to send the accept, with the direct-copy block on a channel accept when a private listener could be created, the transfer then in `accepted` or in the state a definite refusal left it in. `DeclineFile` and `CancelTransfer` return after their first send attempt; a retryable failure keeps resending in the background.
- `Transfers` gives the agent's active transfers and its finished ones of the last hour, at most 100 finished ones, newest first, and is the authority for a transfer's state. An offer id names at most one of an agent's transfers in `Transfers`, because the engine refuses an incoming offer whose id any of them holds (Receiving an Offer), so the calls that take only an offer id are unambiguous.
- The engine reports a transfer to the SDK each time it enters a state other than `hashing` and `transferring`. An incoming offer declined with `sender_not_allowed`, `not_supported` or `invalid_argument` is neither reported nor listed, so the agent hears nothing of refusals it cannot act on; an offer over a pending-offer cap never reaches the engine, because a Broker refuses it.
- The sender's engine reports `offer_sent` at most once per outgoing transfer and, for every offer its Broker accepted, reports it before reporting `accepted` or `declined`, also when the receiving side's answer arrives while the offer is still being sent (`REQ-file-transfer-120`). An offer counts as accepted by its Broker once its first send attempt returns success or a retryable failure (`delivery_unknown`, `peer_unreachable`, `quota_exceeded` or a transport error; the offer is then resent until its lifetime ends), or once an accept or decline for it arrives after its first send began, whichever comes first. A first send refused `busy` ends the transfer `declined` with `busy`, and any other refusal of the first send ends it `expired`, both without `offer_sent`, unless a reply arrived during the first send.
- An agent whose program's `Handler` does not implement `FileHandler` declines every offer that passes the policy, at once, with `not_supported`. An agent whose program implements it accepts nothing until the program calls `AcceptFile`.
- Every string the engine reports from the other side, its paths, names, owner name, media type, mode, notes and reasons, has passed the offer check's format and length rules and is otherwise the other side's unverified claim; only the size and the SHA-256 of a completed incoming transfer are verified. The engine never reports the `detail` of an `Abort` the other side sent, only its reason.

### Texts the Engine Produces

Beyond the SDK's own rows, the engine returns these errors, the same in every language. A path in a text is written as a JSON string with the fixed quoted form of [envelope](../design-envelope.md)'s `QuoteUntrusted`, the same quoting the notices use, never a language's JSON encoder. The engine's own causes in a `cannot open <path>: <cause>` text are `the path is empty`, `the file changed while it was opened` and `the account database has no home for this account`. Wherever a text carries `<cause>`, it is the C library's `strerror` text for the errno with its first letter lowercased, and nothing else: no errno number or name, no path, and no wrapping of the runtime's own message. Every path the engine writes or returns is the joined path, the working directory joined with the configured or given value and the name beneath it without lexical cleaning; a descriptor's own path is never written or returned.

| Situation | Code | Text |
|---|---|---|
| The path names a directory | `invalid_argument` | `<path> is a directory; pack it into one file first` |
| The path names something other than a regular file | `invalid_argument` | `<path> is a <kind>; only a regular file can be sent`, `<kind>` being `device`, `FIFO`, `socket` or `file on a pseudo file system` |
| The given or resolved path, or another link of the file, falls under a never-send entry | `invalid_argument` | `<path> is under the never-send entry <entry>`, `<path>` being the path that hit (for a hard-link hit, the link found under the entry) and `<entry>` the entry as the list writes it, both quoted by `QuoteUntrusted`; when several entries match, `<entry>` is the first in the order `~/` entries first, then the others, each in list order |
| The file cannot be opened | `invalid_argument` | `cannot open <path>: <cause>` |
| The base name of the given path is not one valid path component | `invalid_argument` | `<path> has a name that cannot be offered: <rule>; rename the file first`, `<rule>` being `it is longer than 255 bytes` or `it contains a backslash or a control character` |
| A path longer than 4096 bytes | `invalid_argument` | `the path is longer than 4096 bytes` |
| A file larger than 2^53−1 bytes | `invalid_argument` | `<path> is larger than 9007199254740991 bytes` |
| A note longer than 4096 bytes | `invalid_argument` | `the note is longer than 4096 bytes` |
| An offer id the agent has no transfer for | `not_found` | `no transfer <offer_id>` |
| `AcceptFile` or `DeclineFile` on a transfer not waiting for a decision | `invalid_argument` | `transfer <offer_id> is <state>, not waiting for a decision` |
| The receiving directory fails its checks at `AcceptFile` | `invalid_argument` | `the receiving directory <dir> cannot be used: <cause>`, `<cause>` being `it is a symbolic link`, `it is not owned by this account`, `it is writable by group or others`, `its ACL lets another account write to it`, `it is on a memory-backed file system`, `it is under the no-write entry <entry>`, `the attribute is malformed`, `cannot read the access control list: <cause>`, `the extended security information is malformed`, `the account database has no home for this account` or the system's error |
| Quota or free space short at `AcceptFile` | `quota_exceeded` | `not enough room: <n> bytes needed, <m> available under <limit>`, `<n>` being the file's size and `<m>` the room the named limit leaves, never below zero: `<limit>` being `files.receive_quota_mib`, whose room is the quota less the counted usage and the other reservations, or `files.min_free_mib`, whose room is the free bytes less `files.min_free_mib` and the reserved bytes not yet allocated |

Every size limit and every comparison on `path`, `real_path` or `name` measures the exact bytes: the `<member>_bytes` bytes when they are present, and otherwise the member's UTF-8. The member's replacement form may then be up to three times longer. A note and an owner name have no `<member>_bytes`: each invalid byte in one is replaced by U+FFFD, and their 4096- and 256-byte limits measure the replaced form.

### Lifetimes

| Lifetime | Bound |
|---|---|
| A pending offer, on the receiver | the earlier of the offer's `expires_in_ms` and the receiver's `files.offer_lifetime`, counted from arrival |
| A pending offer, on the sender | the sender's `files.offer_lifetime`, counted from the first send; the offer's `expires_in_ms` carries it |
| A receive token with no content message and no `Start` presenting it, on the receiver | `files.resume_window`, counted from the accept (`REQ-file-transfer-033`) |
| An accepted `channel` transfer with no `Ready` yet, on the sender | `files.resume_window`, counted from the accept (`REQ-file-transfer-106`) |
| An accepted transfer without verified progress | `files.resume_window`, counted from its last verified progress, or from the accept before any; neither a new stream nor a refused one restarts it (`REQ-file-transfer-044`) |
| An open `Transfer` stream without verified progress | `files.stall_timeout`, counted from the later of the last verified progress and the stream's opening (`REQ-file-transfer-103`) |
| An accepted transfer in all | `size` / 65 536 seconds plus `files.resume_window`, counted from the accept (`REQ-file-transfer-105`) |
| `Ready`, on the sender, after it wrote `Start` | 30 seconds; the sender then closes the stream and counts a failed resume (`REQ-file-transfer-107`) |
| A finished transfer in `Transfers` | 1 hour, at most 100 entries |

Verified progress is, on the receiver, a rise of its verified offset, and on the sender, a rise of the acknowledged offset: the highest offset the receiver confirmed with `Ready`, `Ack` or `Done`, or with a direct-copy progress message. A receive token that passes its bound on the receiver, and a `channel` transfer that passes its bound without a `Ready` on the sender, end the transfer `expired` on that side, which deletes any part file and tells the other side with a result `expired`; a `Ready` that arrives first moves the sender to the bound without verified progress. On a direct copy the sender's first progress message acknowledges the handshake, and progress reaching `size` stops its resume window while the receiver publishes; its total bound still applies. On a direct transport the receiver reports verified progress to the Broker at `Ready`, while data arrives at least once per `min(1 second, files.resume_window / 2)`, and at `End`; the Broker extends the offer's progress clocks from those reports, and the engine's own progress, stall and total clocks apply as on a sealed connection. An accepted transfer that passes its bound without verified progress, its stream's stall bound or its total bound ends `failed` with `connection_lost` on the side that measured it, which deletes its part file and tells the other side with a result, and both agents are told. The resume window from the last verified progress, and not from a stream's close, keeps a side that reconnects without making progress from holding a transfer open.

## Dependencies

`transfer` belongs to the `sdk` node of the module dependency graph and references, among this project's packages, only `pkg/peers/localpb`, `pkg/peers/envelope` and `pkg/macacl`: from `localpb`, `Send` with a `file` message, the `file`, `sender_unique_address` and `sender_allowed` members of a `Delivery`, the `local_direct_copy` member of an accept, the direct-copy socket messages, `Transfer` with `TransferOpen.direct_transport` and `TransferDown.handoff`, `TransferHandoff`, `DirectTransferHello`, `DirectTransferGrant`, `ReportFileProgress`, `GetFilePolicy`, `ReportFileEvent` and `ListBrokers`, whose shapes [broker](../design-broker.md) specifies; from `envelope`, `QuoteUntrusted`, the quoted form a path gets in an error text; from `macacl`, `OthersMayWrite` and the `Rights` a receiving directory refuses, for the macOS access control list the receiving-directory check reads ([macacl](../design-macacl.md)). It reaches them through the `localpb.LocalClient` and the agent identifier the SDK's `Agent` gives it, and references neither the rest of `pkg/peers` nor any package under the top-level `internal/`. Outside the project it uses the cryptographic libraries [sdk](design-sdk.md) lists, and `golang.org/x/sys/unix` for the descriptor-relative calls and the Unix-socket credentials and `SCM_RIGHTS` messages.

## UML Diagrams

The state diagram fixes the lifecycle both sides share; `incoming` and `outgoing` transfers reach the same states by different events, listed in State at a Glance. Every terminal state closes the descriptor, deletes any part file and removes its inode from the registered ones, releases the reservation and drops the keys and the block hashes.

```mermaid
stateDiagram-v2
    [*] --> hashing: SendFile (outgoing)
    [*] --> offered: offer passes the policy (incoming)
    hashing --> offered: the first send succeeds or fails retryably, or a reply arrives during it
    hashing --> failed: source changed
    hashing --> declined: the first send is refused busy
    hashing --> expired: the first send is refused
    offered --> accepted: AcceptFile sent the accept, or accept received
    offered --> declined: decline sent or received, or offer refused busy on a resend
    offered --> expired: lifetime ends, or offer, accept or decline refused
    accepted --> transferring: content, Start or a direct copy arrives (receiver), Ready, content sent or direct progress arrives (sender)
    accepted --> expired: resume window ends with no content, Start, direct copy or progress (receiver or sender), or expired result
    transferring --> completed: end check passed
    transferring --> failed: mismatch, token rejected, source changed, protocol error, no progress within its bounds
    offered --> cancelled: CancelTransfer or cancelled result
    accepted --> cancelled: CancelTransfer or cancelled result
    transferring --> cancelled: CancelTransfer or cancelled result
    completed --> [*]
    failed --> [*]
    declined --> [*]
    cancelled --> [*]
    expired --> [*]
```

The sequence fixes the order of one transfer over a file-transfer connection. The offer and the accept travel on the link as file messages; the records travel on the two `Transfer` streams and the file-transfer connection between them, which the Broker that opened the link's current connection opens once its own adapter's stream is open; the other Broker admits it when its adapter's stream is open or opens within 10 seconds ([broker](../design-broker.md)). The receiver opens its stream only after the send of its accept has succeeded, when both Brokers already hold the offer as accepted. Only `Start`, `Ready`'s nonce and an `Abort` sent before the keys exist are in the clear.

```mermaid
sequenceDiagram
    participant S as Sending engine
    participant BA as Broker A
    participant BB as Broker B
    participant R as Receiving engine
    S->>BA: Send(offer: paths, size, sha256, sender key)
    BA->>BB: offer on the link
    BB->>R: Delivery(file offer)
    R->>BB: Send(accept: token, receiver key)
    BB->>BA: accept on the link
    BA->>S: Delivery(file accept)
    BB-->>R: Send succeeded
    R->>BB: Transfer(open offer id)
    S->>BA: Transfer(open offer id)
    BA->>BB: file-transfer connection: KindDataOpen, KindDataAccept
    S->>R: Start(offer id, token, sender nonce)
    R->>S: Ready(receiver nonce, sealed verified offset)
    S->>R: sealed Data records from the offset, then sealed End
    R->>S: sealed Done
    R->>BB: Send(result: completed)
    BB->>BA: result on the link
    BA->>S: Delivery(file result)
```

A direct-copy transfer between two adapters of one Broker exchanges no records through a Broker. The receiver sends the accept with `local_direct_copy`; the sender connects to the receiver's private Unix socket and sends its source descriptor with `SCM_RIGHTS`; the receiver copies the blocks, reports progress to the Broker and sends progress and the final outcome on the socket; the receiver sends the result through the Broker.

```mermaid
sequenceDiagram
    participant S as Sending engine
    participant B as Broker
    participant R as Receiving engine
    S->>B: Send(offer: paths, size, sha256, sender key)
    B->>R: Delivery(file offer)
    R->>B: Send(accept: token, receiver key, local_direct_copy)
    B->>S: Delivery(file accept with local_direct_copy)
    S->>R: direct socket: DirectCopySource with read-only source descriptor
    R->>S: direct socket: DirectCopyProgress(0)
    R->>R: read 64 KiB blocks, verify and write the part file
    R->>B: ReportFileProgress(verified offset)
    R->>S: direct socket: DirectCopyProgress(verified offset)
    R->>S: direct socket: DirectCopyOutcome(completed)
    R->>B: Send(result: completed)
    B->>S: Delivery(file result)
```

## Core Data Structures

### Values the Engine Writes

The members of the file messages are fixed by [broker](../design-broker.md); the engine computes their values as follows.

| Member | Value |
|---|---|
| offer `path` | the given path made absolute, links not resolved, at most 4096 exact bytes |
| offer `real_path` | the path of the open descriptor, at most 4096 exact bytes; equal to `path` when no link is on it |
| offer `name` | the base name of `path`, one path component of at most 255 exact bytes |
| offer `path_type` | `symlink` when `path` itself is a symbolic link, otherwise `file` |
| offer `size`, `sha256` | from the descriptor: the size, and 64 lowercase hex digits |
| offer `mode` | four octal digits of the file's mode, setuid, setgid and sticky included |
| offer `owner` | the file's uid, and its account name with each invalid byte replaced by U+FFFD, empty when the lookup fails or the replaced name is longer than 256 bytes; Python and TypeScript replace a lone surrogate with U+FFFD, as their encoders do |
| offer `modified` | the file's mtime, RFC 3339 in UTC at second precision ending in `Z`, the fraction truncated |
| offer `note` | the sending agent's note, empty when it gave none, each invalid byte replaced by U+FFFD, at most 4096 bytes as replaced; Python and TypeScript replace a lone surrogate with U+FFFD, as their encoders do |
| offer `media_type` | guessed from the extension, `application/octet-stream` when unknown or when the guess breaks the offer check's media type rule |
| offer `delivery` | `inline` when `size` is at most 750 000, otherwise `channel` |
| offer and accept `key` | `channel` only: the side's ephemeral X25519 public key, 32 bytes in base64url without padding; the receiver's key serves the sealed path when a direct copy does not establish |
| accept `token` | 32 bytes from the cryptographic random source, in base64url without padding |
| accept `local_direct_copy` | local interface only: `socket_path` of the receiver's private Unix listener and a separate `token` of 32 random bytes, sent on every channel accept while a listener could be created; the Broker keeps it only when both agents are local under the same registering uid and strips it otherwise; no key is derived from it; a transfer whose accept keeps it uses direct copy, not direct transport |
| `<member>_bytes` | the exact bytes of `path`, `real_path` or `name` in base64 when they are not UTF-8, the member then holding them with each invalid byte replaced by U+FFFD; the bytes must not be valid UTF-8 and the member must be their replacement form, otherwise the offer is malformed |
| offer id | a random (version 4) UUID in canonical lowercase form, never one of the agent's transfers in `Transfers` |

The media type comes from the name's extension: the part after its last `.` when that `.` is not the name's first byte, with only A–Z lowercased. An unknown extension, a name with no extension and a value that breaks the offer check's media type rule give `application/octet-stream`.

| Extension | Media type |
|---|---|
| `avif` | `image/avif` |
| `css` | `text/css` |
| `csv` | `text/csv` |
| `gif` | `image/gif` |
| `gz` | `application/gzip` |
| `htm`, `html` | `text/html` |
| `ico` | `image/vnd.microsoft.icon` |
| `jpeg`, `jpg` | `image/jpeg` |
| `js`, `mjs` | `text/javascript` |
| `json` | `application/json` |
| `md` | `text/markdown` |
| `mp3` | `audio/mpeg` |
| `mp4` | `video/mp4` |
| `ogg` | `audio/ogg` |
| `pdf` | `application/pdf` |
| `png` | `image/png` |
| `svg` | `image/svg+xml` |
| `tar` | `application/x-tar` |
| `toml` | `application/toml` |
| `txt` | `text/plain` |
| `wav` | `audio/wav` |
| `webm` | `video/webm` |
| `webp` | `image/webp` |
| `xml` | `application/xml` |
| `yaml`, `yml` | `application/yaml` |
| `zip` | `application/zip` |

### Offer Check

Both Brokers and the receiving engine run the same complete check on every offer ([broker](../design-broker.md), `REQ-file-transfer-099`); an offer fails it when any member breaks its rule below. The Brokers also check the `sender_id` that rides only between them. The engine runs the check although the Brokers did, so that a faulty Broker cannot pass an unchecked string to the agent.

| Member | Rule |
|---|---|
| `offer_id` | a canonical lowercase UUID, on the offer and on every later file message and `Start` |
| `path`, `real_path` | absolute, at most 4096 exact bytes (`<member>_bytes` decoded when present, else the member's UTF-8) |
| `name` | one path component: not empty, not `.` or `..`, no `/`, `\`, NUL or other control (Cc) character, at most 255 exact bytes, equal to the base name of `path` by exact bytes and to the file part's `filename` by the replacement form |
| `path_bytes`, `real_path_bytes`, `name_bytes` | present only with a member that is not UTF-8; the bytes must not be valid UTF-8 and the member must be their replacement form, one U+FFFD per invalid byte, otherwise the offer is malformed |
| `note` | at most 4096 bytes measured on the replaced form |
| `owner.name` | at most 256 bytes measured on the replaced form |
| `media_type` | `type/subtype`, each part 1 to 63 bytes of ASCII letters, digits and `!#$&-^_.+`, beginning with a letter or digit; at most 127 bytes in all |
| `url` | exactly `peers-file://<fingerprint>/<offer_id>`, `<fingerprint>` being the full fingerprint of the Broker the offer arrived from as the link authenticated it |
| `mode` | an integer from 0 to 07777 |
| `modified` | an RFC 3339 timestamp |
| `path_type` | `file` or `symlink` |
| `size` | from 0 to 2^53−1 |
| `sha256` | 64 lowercase hexadecimal digits |
| `delivery` | `inline` exactly when `size` is at most 750 000, otherwise `channel` |
| `key` | 32 bytes exactly when `delivery` is `channel`, absent otherwise |

The engine checks the members in this order, and the first failure names the member: `offer_id`, then a message without an offer member fails as `offer`, then `sender_unique_address` (the full fingerprint), `path` and `path_bytes`, `real_path` and `real_path_bytes`, `name` and `name_bytes` (a malformed pair fails as its `<member>_bytes`), `note`, `owner.name`, `media_type`, `mode`, `modified`, `path_type`, `size`, `sha256`, `delivery` and `key`. The `url` row and the equality of `name` with the file part's `filename` are the Brokers' checks, because the local interface carries neither the URL nor the file part's filename.

A decline or result from the other side must carry a `reason` from the closed set of Error and Failure Semantics and a `note` of at most 4096 bytes; an `Abort` a `detail` of at most 256 bytes. The engine ignores a message that breaks these rules, which only a faulty Broker passes on, and the transfer ends by its own lifetimes.

### Records

A record is one serialized `localpb.TransferRecord`, at most `link.MaxDataRecord` bytes (64 KiB of file data plus 512 bytes), carried as one `Transfer` stream message, one `KindData` frame, or a length-prefixed frame on a direct-transport socketpair: a 4-byte big-endian length from 1 to `MaxDataRecord` followed by the serialized record bytes. It is one of:

| Record | Direction | Content |
|---|---|---|
| `Start` | sender to receiver | `offer_id`, which must equal the offer the stream was opened for, `token` (32 bytes), `nonce` (16 random bytes), in the clear; the first record of every connection |
| `Ready` | receiver to sender | `nonce` (16 random bytes) in the clear, and the sealed `Resume{offset}` giving the verified offset to continue from |
| `sealed` | either | One sealed `SealedBody` |
| `Abort` | either | `reason` and `detail` (at most 256 bytes) in the clear; sent only before the keys exist, so only with `token_rejected` or `protocol_error` |

A `SealedBody` is one of:

| Body | Direction | Meaning |
|---|---|---|
| `Data{offset, bytes}` | sender to receiver | Exactly 65 536 bytes of the file, or, for the record that ends at `size`, the rest; `offset` must equal the receiver's next expected offset |
| `Ack{offset}` | receiver to sender | Progress, sent when 4 MiB were written since the last `Ack` of the connection, when the verified offset rose and 10 seconds passed since that `Ack` or the `Ready`, and after the last byte, never twice for one offset; it moves the sender's progress clock and changes nothing else |
| `End{}` | sender to receiver | The sender has sent every byte |
| `Done{}` | receiver to sender | The end check passed and the file is published |
| `Abort{reason, detail}` | either | Ends the transfer with a result reason |

The `Ack` timing keeps the sender's progress clock moving at any rate that delivers one `Data` record within `files.stall_timeout`, so a slow transfer that still makes progress ends only by its total lifetime (`REQ-file-transfer-119`). Each side enforces these rules on the records the other side sends, and a breach ends the transfer (`REQ-file-transfer-108`, `REQ-file-transfer-110`, `REQ-file-transfer-111`):

| Rule | Checked by | A breach ends it with |
|---|---|---|
| `Start.offer_id` equals the offer the stream was opened for; the stream's own transfer ends and no other transfer is touched | receiver | `protocol_error` |
| A `Data` record is not empty, and carries exactly 65 536 bytes unless `offset + len(bytes)` equals `size` | receiver | `protocol_error` |
| `offset + len(bytes)` is at most `size`, checked before anything is written | receiver | `size_mismatch` |
| `Ready.offset` is a multiple of 65 536 or equals `size`, and lies within [A, min(S, size)], A being the acknowledged offset and S the end of the highest `Data` record sent so far | sender | `protocol_error` |
| Each `Ack.offset` exceeds the acknowledged offset and is at most S; one connection carries at most (bytes sent on it) / 4 MiB + (seconds since its `Start`) / 10 + 2 `Ack` bodies, each quotient rounded down | sender | `protocol_error` |
| `Done` arrives only after `End` was sent | sender | `protocol_error` |
| A sealed body that passes authentication parses as one `SealedBody` with exactly one body set | either | `protocol_error` |
| A transfer has at most 16 resumes, each `Start` after the first being one and a connection closed for a late `Ready` counting too, and the sender sends at most 2 × `size` + 64 MiB of file data in all | sender | `connection_lost` |
| On a direct copy, the receiver's `DirectCopyProgress.verified_offset` is at most `size`, and after the first progress message only progress and outcome messages arrive | sender | `protocol_error` |
| A direct-transport frame's big-endian length is from 1 to `MaxDataRecord`, and its payload parses as one `TransferRecord` under the record rules | either | `protocol_error` |

### Keys and Sealing

A channel transfer makes an ephemeral X25519 key pair on each side for the sealed path; a direct copy does not derive keys. Each side makes an ephemeral X25519 key pair per offer. The shared secret is X25519 of a side's private key and the other side's public key; an all-zero secret ends the transfer with `protocol_error`. For each connection, each direction's key is the 32-byte output of HKDF-SHA256 with:

| Input | Bytes |
|---|---|
| input keying material | the shared secret |
| salt | the 16 bytes of the offer id's UUID, the sender's `Start` nonce, the receiver's `Ready` nonce |
| info | ASCII `peers-file v1` followed by one direction byte: `0x01` sender to receiver, `0x02` receiver to sender |

Each sealed body is ChaCha20-Poly1305 under its direction's key. The nonce is the 12-byte big-endian count of bodies that direction has sealed on this connection, starting at 0, the receiver's first being `Ready`'s `Resume`; the associated data is the 16 bytes of the offer id followed by the direction byte. Offsets travel inside the sealed body, and the counter binds the order. A new connection, a resume included, has new nonces and so new keys. The private keys and the shared secret stay in the adapter's memory and are dropped when the transfer ends.

### Names on the Receiver

| Name | Form |
|---|---|
| Receiving directory | `files.receive_dir`, joined to the process's working directory when relative without lexical cleaning, so the kernel resolves every component when the directory is opened; empty means `.peers-received` under the working directory; a trailing slash is ignored, so `/x/inbox/` and `/x/inbox` name the same directory. `AcceptFile` and the received notice give this joined path with the published name |
| Part file | `.peers-part-<id1>` |
| Published file | `peers-<id2>`, no extension |

`<id1>` and `<id2>` are independent 26-character values of `a`–`z` and `2`–`7`, 130 random bits each, so a part file's name reveals nothing of the published name.

### Policy Entries

The engine does not read `files.accept_from`, which `GetFilePolicy` does not carry: the Broker resolves each entry to the full fingerprint and, for an agent entry, the agent's full identifier when the entry is written, matches the sender of each offer against those, and puts the result on the delivery as `sender_allowed` ([broker](../design-broker.md)). The engine declines an offer whose delivery says the sender is not allowed.

In `files.never_send` and `files.no_write_dirs`, a leading `~/` is the home of the adapter's account, or of every account the account database lists when the adapter's effective uid is 0. The adapter's account's home is `HOME` when it is set and absolute, and otherwise its account database entry. The account database is `/etc/passwd`; on macOS it is joined by every directory directly under `/Users` other than `Shared`. A home directory elsewhere that only Directory Services knows is not covered. A `files.no_write_dirs` entry without `/` names a path component. A comparison is not normalization-insensitive: a name in a different Unicode normalization is a different name. On a case-insensitive volume each code point is folded to its simple lowercase, and an invalid byte is left unchanged. The effective never-send list is `files.never_send` plus the SDK's `ClientOptions.NeverSend`, which carries the persistence directory of an embedded Broker the process runs ([sdk](design-sdk.md)).

### State at a Glance

The actor is the engine of the side each row names.

| State | What it means | What is happening | Mental image |
|---|---|---|---|
| hashing | Outgoing only: the path passed its checks and the descriptor is open | The sender hashes from the descriptor, then hands the offer to its Broker | Weighing and sealing the parcel at the counter |
| offered | The offer is out and waits for the receiver's decision | Both sides count down the offer's lifetime; the sender resends the offer after a retryable failure; the receiver holds it for its agent, or declines it as the lifetime ends | A parcel notice in the recipient's letterbox |
| accepted | The receiver issued the token and reserved the space | The receiver holds the locked part file; the sender sends inline content, tries the direct-copy socket, or opens its `Transfer` stream with the direct-transport capability | The recipient signed for it; the courier is on the way |
| transferring | Content arrived with a valid token, a `Start` passed the token check, or a direct handshake passed | Sealed records flow on a stream, file-transfer connection or direct-transport socketpair, or the receiver copies the descriptor directly; after a dropped sealed connection or direct socket both reopen their streams and continue from the verified offset, within `files.resume_window` of the last verified progress; a dropped direct copy ends without resuming | The parcel is on the road, with short stops allowed |
| completed | The size and the SHA-256 matched and the file is published | The receiver answers a repeated `Start` or content message with the stored result | Delivered and signed off |
| failed | The transfer ended without a verified file | Nothing; each side sets its own security warning from the reason, for `token_rejected`, `size_mismatch` and `checksum_mismatch` | The parcel was refused at the door |
| declined | The receiver or its policy refused the offer, or a Broker refused it over a pending-offer cap | Nothing | Returned to sender unopened |
| cancelled | One side cancelled, or the receiving agent left | Nothing | Called back or abandoned |
| expired | The offer's lifetime, or the resume window after the accept, ended | Nothing | Left too long at the depot |

## Core Algorithms and Flows

### Worked Example

Agent `alice [3f2a1c]@a1b2c3d4e5f6` (account `alice`, uid 1000, on Broker A) sends `/home/alice/proj/report.pdf` to `bob@hostB` (account `bob`, uid 1001, working directory `/home/bob/work`, on Broker B); A is the dialer of the pair. `report.pdf` is a symbolic link to `/data/reports/q3.pdf`, a regular file of 3 145 728 bytes with mode `0644`. Both Brokers keep the default file policy, and Bob's agent accepts by hand.

| Step | Event | Sender | Receiver | `/home/bob/work/.peers-received` |
|---|---|---|---|---|
| 1 | `SendFile(ctx, "bob@hostB", "proj/report.pdf", FileOptions{})` from working directory `/home/alice`; the policy arrives; `path_type` is `symlink`, `real_path` is `/data/reports/q3.pdf`, under no never-send entry | `hashing`, descriptor open; `SendFile` returns offer id `7c1e…` with delivery `channel` | — | absent |
| 2 | Hashing ends; the offer goes out with the sender's public key | `offered`; device, inode, size, mtime and ctime recorded | — | absent |
| 3 | The offer passes Broker B's checks; Broker B finds the sender allowed (`files.accept_from` is `*`) and delivers it with `sender_allowed`; the offer passes the engine's offer check; quota and free space suffice; the engine reports the offer | `offered` | `offered`, expiring 30 minutes after arrival | absent |
| 4 | `AcceptFile("7c1e…")`: the engine creates the directory with mode `0700`, checks its owner, mode, ACL and file system, creates and locks `.peers-part-k3…` with mode `0600`, sets its length to 3 145 728, counts that size as reserved, sends the accept with the token and its public key, and, once that send succeeds, opens its `Transfer` stream | `offered` | `accepted`; progress clock starts | `.peers-part-k3…`, length 3 MiB, no blocks allocated |
| 5 | The accept reaches A's engine, which opens its `Transfer` stream; Broker A opens the file-transfer connection; `Start` passes the token check; `Ready` carries offset 0, within [0, 0]; the first `Data` makes the receiver allocate the whole 3 MiB, less than one 64 MiB segment | `transferring` | `transferring` | part file, 3 MiB allocated |
| 6 | After 32 `Data` records, 2 097 152 bytes, the connection drops; both streams end with `connection_lost` | `transferring`; descriptor, block hashes and keys kept; acknowledged offset 0, sent offset 2 097 152 | `transferring`; part file and hash state kept, verified offset 2 097 152 | part file, 2 MiB written |
| 7 | One second later both reopen, well within `files.stall_timeout` and `files.resume_window` of step 6's progress; a new connection; `Start` with a new nonce; `Ready` carries offset 2 097 152 under new keys, within [0, 2 097 152]; the sender's fstat matches step 2 and it sends from that offset, checking each block against its hash | `transferring`, one resume counted | `transferring` | part file |
| 8 | `End`; size and SHA-256 match; fsync; `peers-q7…` is linked and the part name removed; `Done` and a `completed` result go back | `completed` | `completed`, local path `/home/bob/work/.peers-received/peers-q7…` | `peers-q7…`, mode `0600` |

Before step 8 no file in the directory carried a name without a leading dot from this transfer. Bob's agent is told the offered name `report.pdf` as the sender's unverified claim; whether to rename the file, and to what, is its own decision.

### Sending

The engine keys each transfer by the other agent's unique address with its full fingerprint, the offer id and the direction: an incoming transfer takes that address from the offer delivery's `sender_unique_address`, and an outgoing transfer takes it from the accept delivery's `sender_unique_address`, replacing the address the agent gave `SendFile`, and uses it for its later messages and `TransferOpen.peer_address`.

1. Get the policy with `GetFilePolicy`; a failed call or an answer that does not parse refuses the send, and the engine never falls back to empty lists.
2. Make the given path absolute against the process's working directory without lexical cleaning, expanding a leading `~/` only; a path that is `~` alone names a file called `~`. An lstat of this path sets `path_type`.
3. Check the absolute given path as written and the given path with its directories resolved by the kernel against the effective never-send list, before the length checks. A hit refuses the send and is reported once with `ReportFileEvent` as `file_send_refused`.
4. Check the path's length, at most 4096 exact bytes.
5. Open the given path with the kernel following its links, with no `EvalSymlinks` before the open, and without opening a device or FIFO for reading. On Linux open with `O_PATH|O_CLOEXEC`, fstat it, refuse anything but a regular file (a file on procfs, sysfs, debugfs, securityfs or tracefs counts as not regular), then open `/proc/self/fd/<n>` with `O_RDONLY|O_CLOEXEC|O_NOCTTY` and require the same device and inode. On macOS stat the given path, refuse anything but a regular file before any open, then open it with `O_RDONLY|O_NONBLOCK|O_CLOEXEC|O_NOCTTY` and require the fstat to equal the stat in device, inode and type. `real_path` is the path of the open descriptor, read from `/proc/self/fd/<n>` on Linux (the ` (deleted)` suffix stripped only when fstat reports a link count of 0) and with `F_GETPATH` on macOS; every later check uses the descriptor and this path, never another lookup by name.
6. Check `real_path`, and when the descriptor's link count is above 1 another link of the file, against the never-send list. An entry matches as written and as resolved; a candidate's directory components are resolved through the kernel by opening its parent directory and reading the descriptor's path, and a parent that the kernel cannot open as a directory leaves the candidate compared as written, as the receiving directory's absent-component check does. An entry covers itself and every path below it by whole components, case-folded on a case-insensitive volume: on macOS `_PC_CASE_SENSITIVE` on the directory descriptor decides, and an error counts as case-insensitive. Comparisons are not normalization-insensitive, so two spellings of one name in different Unicode normalizations are different names. The hard-link walk compares the descriptor's device and inode with the regular files under the entries: it visits only entries on the file's device and never crosses into another device, visits `~/` entries first and then the others in list order, and each directory's entries in ascending byte order of their names; it examines at most 10 000 regular files and logs once when that bound cuts it short. When root resolves an entry inside another account's home, a link there is not followed and the entry is compared as written, and an account whose home is `/` is left out of that decision. A hit refuses the send and is reported once as `file_send_refused`, with the resolved path, each invalid byte replaced by U+FFFD, cut to 1024 bytes.
7. Check the base name of the given path against the offer check's component rule: a backslash or a control character is reported before the length.
8. A file larger than 2^53−1 bytes is refused before any read with the text of the Texts table.
9. Check the note length, measured on its replaced form.
10. Return the transfer in `hashing`. In the background: record the descriptor's device, inode, size, mtime and ctime, and hash from the descriptor. For an `inline` delivery the engine reads the whole content into memory once, hashes that buffer and later sends the same buffer; for a `channel` delivery it keeps the SHA-256 of every 64 KiB block beside the whole file's, 32 bytes per block. It then makes the key pair for a `channel` delivery, records the offer and sends it.

The engine writes the encoded size of the offer's data part as a defensive bound; within the path and note limits it stays below 128 KiB, so no accepted path and note reach it.

The offer is recorded before it is sent, so an accept or decline that arrives while the first send call is still in flight finds it: the engine acts on it at once, reporting `offer_sent` first and then the accept or decline, and the first send's outcome then changes nothing (`REQ-file-transfer-120`). Every read of the file after hashing is a positioned read bounded to [offset, `size`) on the kept descriptor; the engine compares each 64 KiB block it reads with that block's hash before sealing it, and a mismatch ends the transfer with `source_changed` without sending the block.

### Receiving an Offer

It applies the checks and the policy, fetched for each offer, before the agent learns of anything; the first failing step declines the offer with the reason in brackets:

1. The offer fails the offer check (`invalid_argument`, `REQ-file-transfer-099`); an offer whose `offer_id` is not a canonical UUID gets no answer at all, because the Brokers drop any answer naming such an id (`REQ-file-transfer-100`).
2. The offer id is held by any of the agent's transfers in `Transfers`, in either direction and with any peer (`invalid_argument`, `REQ-file-transfer-101`).
3. The policy cannot be obtained or parsed (`policy_unavailable`).
4. The delivery's `sender_allowed` is false (`sender_not_allowed`).
5. The receiving directory fails the checks of Accepting, run without creating it: when its last component is absent, the file system check applies to its parent and the no-write check to the path it would have (`write_refused`, `REQ-file-transfer-048`, `REQ-file-transfer-049`, `REQ-file-transfer-116`). A no-write hit is reported with `ReportFileEvent` as `file_write_refused`.
6. Quota or free space would be short (`quota`, `no_space`).

An offer declined at steps 3, 5 and 6 is reported to the SDK, which tells the agent in one line (`REQ-file-transfer-019`). An offer that passes every step enters `offered` and the engine reports it; it waits there for the agent's `AcceptFile` or `DeclineFile` or the end of its lifetime. The sender sees the specific reason of a decline. The Brokers have already run the offer check and enforced the pending-offer caps ([broker](../design-broker.md)), so an offer declined at step 1 is one only a faulty Broker passes on.

### Accepting

Accepting happens only by the agent's `AcceptFile`, and only for a transfer in `offered`; a second `AcceptFile` gets the text for a transfer not waiting for a decision. It runs the receiving directory's checks, checks the quota and free space and reserves the size in one step, creates and locks the part file, sets its length to `size` with `ftruncate`, which allocates no blocks, and registers the part file's inode as this process's own for that directory. The part file is created exclusively with mode `0600` and then `fchmod` to `0600` whatever the umask, and every lock taken on it is non-blocking (`LOCK_NB`); after taking the lock the engine compares the device and inode of the name (`fstatat` without following a link, relative to the directory's descriptor) with those of its descriptor, and a name that is gone or names another file closes the descriptor and retries with a new random name. A lock another descriptor took first fails with `EWOULDBLOCK` and makes the same retry. Creation tries at most 8 names, then fails with the last system error. It then draws the token, makes the key pair for a `channel` delivery, creates its private direct-copy listener when it can, and sends the accept with `local_direct_copy` while a listener exists; the token counts as issued once the accept is sent. For a `channel` delivery the receiver opens its `Transfer` stream once the send of the accept has succeeded, so that its Broker holds the offer as accepted when the stream's `TransferOpen`, with `direct_transport` set, arrives, and keeps the sealed path ready beside the direct-copy listener until one path wins. When the Broker keeps no direct-copy block, the direct-transport handoff takes over the sealed path; when it keeps the block, the standby sealed stream and the direct-copy socket race as described under Direct Copy.

The receiving directory's checks, the same ones an arriving offer meets (Receiving an Offer), open the working directory, follow links down to the parent of the last component, create the last component with `mkdirat` mode `0700` when it is absent, and open it with `openat(O_DIRECTORY|O_NOFOLLOW)`. The opened directory must pass, in this order:

1. It is owned by the adapter's effective uid and not writable by group or others.
2. Its ACL grants no other principal write, add or delete: on Linux, no named user or named group entry of its access ACL (`system.posix_acl_access`) has write permission; on macOS, the `kauth_filesec` ACL in the extended security information `fgetattrlist` returns for the directory's descriptor ([macacl](../design-macacl.md)), judged against the owner uid the ownership check's `fstat` read rather than a fresh stat, holds no allow entry filed against a principal other than the owner that grants `write_data` (`add_file`), `append_data` (`add_subdirectory`), `delete`, `delete_child`, `write_security`, `take_ownership` (`chown`), the generic-all bit or the generic-write bit, inherit-only entries included; an audit entry is not an allow entry. A deny entry never refuses the directory. An empty Linux attribute is no ACL, an attribute that does not parse refuses the directory with the system-error form of the text, and on macOS a short buffer, a wrong magic or an entry count beyond the buffer refuses it too.
3. It is not on a memory-backed file system: on Linux, `fstatfs` gives neither `TMPFS_MAGIC` nor `RAMFS_MAGIC` (`REQ-file-transfer-116`); on macOS, `f_fstypename` is not `tmpfs`.
4. Its canonical path, the path of its descriptor (`/proc/self/fd/<n>` on Linux, `F_GETPATH` on macOS), neither equals nor lies below a `files.no_write_dirs` entry resolved the same way, nor contains a component equal to an entry without `/`. Paths and components are compared case-folded when the directory's volume is case-insensitive, as the never-send check compares them. A hit is reported with `ReportFileEvent` as `file_write_refused`.

The checks cover the last component only; a directory above it that another account can write voids their guarantee (`REQ-file-transfer-047`). Every later file operation of the transfer is relative to this descriptor.

### Delivering the Content

The sender acts on an accept only for a transfer in `offered`; a later accept for the same transfer changes nothing and sends nothing.

Inline: on the accept, the sender compares fstat with the offer and sends a content message with the token and the buffer it hashed, once per transfer; a resend after a retryable failure carries the same message id. The receiver compares the token in constant time, requires `len(raw)` to equal `size` before writing, which a mismatch ends with `size_mismatch` without writing (`REQ-file-transfer-109`), writes the content into the part file and runs the end check.

Over a file-transfer connection: on the accept the sender opens its `Transfer` stream and writes `Start`. The receiver requires `Start.offer_id` to equal the stream's offer, compares the token in constant time and answers `Ready` with its nonce and the verified offset. Both derive the connection's keys. The sender checks `Ready.offset` against the record rules, compares fstat with the offer and sends `Data` from that offset in 64 KiB blocks, then `End`. The receiver opens each body, requires its counter order, its offset and its length by the record rules, requires `offset + len(bytes)` to be at most `size` before writing, allocates the next segment of the part file when the record reaches past what is allocated, writes at that offset, updates the running SHA-256 and sends `Ack` as the record rules time it. On `End` it runs the end check and answers `Done`.

A segment is 64 MiB, or the rest of `size` when less, allocated with `fallocate(2)` mode 0 on Linux and `F_PREALLOCATE` on macOS; on Linux `EOPNOTSUPP`, `ENOSYS` and `EINVAL` count as a file system without preallocation and succeed, and an `ENOSPC` or `EDQUOT` on a later write ends the transfer with `no_space`, as does a failed preallocation. Disk blocks are therefore allocated only as verified data arrives, and a transfer that stops holds at most one segment beyond the bytes it received.

The end check requires the written length to equal `size` and the SHA-256 to equal `sha256`, then calls fsync and publishes: `linkat` of the part file to the published name followed by `unlinkat` of the part name, or `renameat2(RENAME_NOREPLACE)` on Linux and `renameatx_np(RENAME_EXCL)` on macOS where hard links are unsupported. A name already taken draws a new `<id2>`. The receiver then sends the `completed` result.

### Direct Copy

When a channel accept carries `local_direct_copy`, the receiver has created a private listener: a directory `peers-dc-*` of mode `0700` under the process's temporary directory when it is not `/tmp`, then `/tmp`, holding a socket `s` of mode `0600` with a path of at most 103 bytes. When no base yields a path within the limit, the receiver omits the block and uses the sealed path. The listener is closed and its socket and directory removed when the transfer ends or the direct path loses. The receiver also opens its standby sealed `Transfer` stream beside the listener and keeps both ready until one path wins. The Broker keeps the block only for two local agents whose registering callers have the same uid; otherwise it arrives absent and the transfer takes the sealed path ([broker](../design-broker.md), [ADR-file-local-direct-copy](../../../adr/adr-file-local-direct-copy.md)).

The sender connects to `socket_path` and requires the server's peer credential (`SO_PEERCRED` on Linux, `LOCAL_PEERCRED` on macOS) to equal its effective uid. It then sends one `DirectCopySource` message carrying the offer id, the block's `token`, the size, the SHA-256, the digest of every 64 KiB block and the source descriptor's stat identity at hashing (device, inode, size, mode, uid, gid, mtime and ctime), with a duplicate of its read-only source descriptor attached to the first bytes of that frame by `SCM_RIGHTS`. Direct-copy messages are framed as a 4-byte big-endian length followed by a serialized `DirectCopyMessage`; one frame is at most 256 MiB, and a descriptor rides the first up to 4096 bytes of the source frame. The descriptor is read-only and the sender never writes the receiving part file; the receiver reads only through the descriptor it received and never opens the source path. The receiver requires the client's peer uid to equal its own, then verifies the offer id, the token in constant time, the size, the SHA-256, the block digest count and each digest's length, the stat's size, mode and owner against the offer, that the descriptor is a regular file opened read-only, and that its fstat equals the source message's stat identity. No mount namespace check is made: a descriptor crosses namespaces, and the receiver uses only the descriptor; the socket path is used as given, and an unreachable socket makes the sender fall back.

A direct handshake that fails before the receiver's first progress message is refused: the receiver closes that connection, discards its descriptor and keeps listening, and the sender closes its socket and proceeds with the sealed `Transfer` stream path. The receiver keeps its sealed path ready beside the listener, including its standby sealed `Transfer` stream, and whichever path establishes first wins, the other closing before content moves; when direct copy wins the standby stream is closed and abandoned before it sends any record. Once the handshake passes, the receiver sends `DirectCopyProgress{verified_offset: 0}`, which acknowledges it, and copies the source in 64 KiB blocks with positioned reads. Before each block and after the last it rechecks the descriptor's stat identity against the source message; it compares each block with its digest and writes it into the part file through the existing checks and allocation path. A changed stat identity or a block whose digest differs ends the copy with `source_changed`, which is accepted from the receiving side for a direct-copy transfer and records no security event. After each verified block the receiver reports its offset through `ReportFileProgress`, which extends the Broker's progress clocks, and sends `DirectCopyProgress{verified_offset}` to the sender. A Broker ended status aborts the copy: the receiver sends the matching `DirectCopyOutcome` (`cancelled`, `expired`, or `failed` with `connection_lost`) before closing and ends its transfer with that outcome. After the last block the receiver runs the end check; a final digest differing for another reason ends with `checksum_mismatch`, carries the security warning and reports `file_content_mismatch`. The receiver sends its outcome message, `completed` with the byte count or `failed` with the reason, and reports the result through the Broker by the existing path. The sender ends its transfer from the outcome message and sends no result of its own.

The sender treats a progress offset beyond `size`, and any message other than progress or outcome after the handshake acknowledgment, as `protocol_error`. When progress reaches `size` it stops its resume window while the receiver fsyncs and publishes; the total lifetime still applies. A direct-copy socket failure after the handshake acknowledgment ends the transfer with `connection_lost` without resuming or opening a sealed stream; a failure before it falls back to the sealed path. A direct copy opens no file-transfer connection and carries no content or record on a Broker `Transfer` stream; its receiver's standby sealed stream is abandoned when direct copy wins, and the direct path carries no sealed record and derives no key. The Broker's `files.bandwidth` and reverse rate do not apply to it, and its progress and total clocks bound it.

### Direct Transport

A sending and a receiving adapter use direct transport when both local to one Broker, both set `TransferOpen.direct_transport`, and the transfer is not a same-uid direct copy. Each adapter opens its `Transfer` stream and sends `TransferOpen` with the capability set, then reads the Broker's first `TransferDown`. `TransferOpened` means the sealed stream splice; `TransferHandoff` carries the Broker's handoff endpoint, token, offer id, agent id and role (`sender` or `receiver`). Before connecting, the adapter validates the token length (32 bytes) and that the offer id, agent id and role match its request; before writing the hello it reads the connected Unix socket's peer uid and requires the adapter's own effective uid or uid 0 (a system Broker); a mismatch, unreadable credential or mismatched field fails the handoff without writing any byte. It sends one `DirectTransferHello` frame with its token, offer id, agent id and role, and reads one `DirectTransferGrant` frame, whose first bytes carry one end of an `AF_UNIX` `SOCK_STREAM` socketpair in `SCM_RIGHTS` ancillary data, keeping the first descriptor and closing any others; a grant frame split across reads is accumulated to its declared length before parsing. Handoff frames are a 4-byte big-endian length followed by serialized protobuf, at most 4096 bytes. The adapter closes the handoff connection after receiving the grant, confirming receipt so the Broker can close its copies of the socketpair ends. Any failure before a descriptor is received (connect, peer uid, hello, a timeout before a descriptor arrives, a grant frame with no descriptor, `ready` false without a descriptor) closes the handoff connection and reads the next `TransferDown` on the same stream, bounded to exceed the Broker's 10-second handoff wait: the Broker's fallback sends `TransferOpened` with path `local`, and the adapter uses the stream splice there; a stream ending `connection_lost` retries with new streams. A failure after a descriptor was received (for example a malformed, zero-length or overlong header, a truncated or malformed body, a timeout before the frame completes, `ready` false, or constructing or registering the socket locally) closes the descriptor and returns retryable `connection_lost` at once, within the 10-second handoff bound and without waiting for a `TransferOpened` the Broker will not send.

After a successful grant, every record travels over the socketpair as a length-prefixed serialized `TransferRecord`, with the same `Start`, `Ready`, sealing, abort, resume and record rules as a file-transfer connection. The adapter sends no more `TransferUp` messages on the `Transfer` stream and reads none of its records; the Broker sends no `TransferDown` message on it. The adapter monitors the stream as the control channel. A stream ending with `CANCELLED` ends the transfer `cancelled` and closes the direct socket at once; `DEADLINE_EXCEEDED` ends it `expired` and closes the socket. A stream ending with another status, such as `UNAVAILABLE` for a completed or failed result, is recorded without closing the socket, because the peer's final record may still be buffered on it; a socket error then uses the recorded status when it maps to an ending, otherwise it counts as a dropped connection. An unexpected downstream message on the control stream while direct transport is active counts as a dropped connection and closes the socket. A dropped direct socket returns the channel engine to its reconnect loop, which opens new `Transfer` streams and makes a fresh handoff or splice attempt from the receiver's verified offset, within the existing resume, connection and byte limits.

On a direct-transport connection the receiving adapter reports its verified offset to the Broker through `ReportFileProgress` after it sends `Ready`, while data arrives at least once per `min(1 second, files.resume_window / 2)` of engine time, and at `End` with the full offset. A failed report ends the transfer by its Broker status: `CANCELLED` as cancelled, `DEADLINE_EXCEEDED` as expired, and any other error as `connection_lost` without sending a result. The Broker ends the `Transfer` streams with the offer's status on cancellation, expiry or unregister, and the adapters close the direct socket. A direct-transport transfer is not limited by `files.bandwidth` or a reverse per-connection rate, and the Broker's 120-second record-idle close does not apply; the engine's `files.stall_timeout`, `files.resume_window` and total lifetime bound it.

### Resuming

The verified offset is the number of bytes written to the part file, all received after a `Start` that passed the token check and in bodies that passed authentication, after a direct-copy handshake that passed and blocks that matched their digests, or after the direct-transport handshake passed and sealed records that authenticated arrived. While a transfer lives, the receiver keeps the part file open with its running SHA-256 state, the sender keeps its descriptor, and both keep their private keys. A stream that ends without `Done` or an `Abort` leaves the transfer in `transferring`; both sides reopen their streams on the SDK's backoff and the sender starts again with `Start`. The sender closes a stream on which no `Ready` arrived within 30 seconds of its `Start` and reopens it as after a drop. The Lifetimes bound every resume: the transfer fails with `connection_lost` when `files.resume_window` passes without verified progress, however often streams are opened or refused in between, when an open stream makes no verified progress for `files.stall_timeout`, when its total lifetime ends, and on the sender when the resume or byte caps of the record rules are reached. A direct copy does not resume: a failure after its handshake acknowledgment ends the transfer with `connection_lost`. A direct-transport socket failure resumes through new `Transfer` streams and a new handoff or splice, bounded by the same resume, stall, total and connection limits.

### Quota and Cleanup

The quota is an account kept at the accept, not an allocation. Every scan and cleanup of the directory goes through its descriptor, never a path name, and a system error from one is wrapped in the receiving directory's text. It counts, for every regular file directly in the receiving directory, whatever its name and whoever wrote it, its allocated size (`st_blocks`), except that an inode any of whose names is a `.peers-part-*` name counts at its length, which the accepting engine set to the offer's `size`, so the blocks a volume reports for preallocation change no quota verdict; a part file of any process therefore counts at its full size from the accept, and a hard-linked inode is counted once by its device and inode whatever the order the names are read in. Free space is the space available to an unprivileged writer on the directory's file system, `f_bavail × f_frsize` (`f_bsize` when `f_frsize` is 0), which must stay at least `files.min_free_mib` above `size` plus, for every `.peers-part-*` file directly in the receiving directory, its length less its allocated size, never below zero, whichever process accepted it and each inode counted once, plus this process's reservations that have no part file yet (`REQ-file-transfer-061`). Both are checked when an offer arrives and at accept, from the same scan of the directory; the accept's check and the reservation it allows happen in one step under the receiving directory's lock, so two agents of one process can never both pass before either reserves. The reservations and registered part files are shared by every agent of the process per receiving directory, keyed by the directory's device and inode, so two spellings of one directory share one account.

When an engine first opens a receiving directory, and before each quota scan of it, it deletes every `.peers-part-*` file there whose lock it can take and whose inode this process has not registered as its own, which removes the part files of a process that died. It examines each candidate with `fstatat` relative to the directory's descriptor, skips anything but a regular file without opening it, and opens a regular part file read-only with `O_RDONLY|O_NOFOLLOW|O_NONBLOCK`, so a FIFO or device named like a part file can neither block the cleanup nor be deleted. A locked part file belongs to a live transfer and stays. The lock is `flock`, whose exclusion between processes and whose survival of other descriptors' closes hold on a local file system; on a network file system that emulates `flock` with POSIX record locks, the registered inodes keep the process from deleting its own part files, and exclusion between processes is not guaranteed.

## Error and Failure Semantics

A transfer that one side ends is ended on the other by a result over the link, with its reason; who may send which reason is fixed by [broker](../design-broker.md), which drops a message from the wrong side. Every engine removes the receiving part file before it reports the transfer's terminal state.

| Reason | Ends in | Raised by | Security warning |
|---|---|---|---|
| `token_rejected` | failed | receiver: a token never issued for this offer, or a used token with content whose hash differs from the completed one | yes |
| `size_mismatch` | failed | receiver: inline content whose length differs from `size`, a `Data` record reaching past `size`, or an `End` short of `size`; nothing past `size` is ever written | yes |
| `checksum_mismatch` | failed | receiver: a SHA-256 differing from the offer, including a direct copy's final digest, or a sealed body that fails authentication, arrives out of counter order or carries an unexpected offset | yes |
| `source_changed` | failed | sender: fstat differs from the offer, a block read for sending differs from its hash, or the file cannot be read; direct-copy receiver: the source descriptor's stat differs from the source message, or a block's digest differs | no |
| `write_failed`, `no_space` | failed | receiver: a write, fsync, segment allocation or publication fails, or the file system is full | no |
| `connection_lost` | failed | either: no verified progress within `files.resume_window` or, on an open stream, within `files.stall_timeout`, the total lifetime ended, a content or result message undeliverable within the resume window, a `Transfer` stream refused, a direct-transport `ReportFileProgress` failed other than with cancellation or expiry, or a direct-copy socket failed after the handshake acknowledgment; sender: the resume or byte caps reached | no |
| `expired` | expired | either: the offer's lifetime ended, or the send of an offer, an accept or a decline was refused other than with `busy`; receiver: the resume window after the accept ended with no content and no `Start` presenting the token; sender: the resume window after the accept of a `channel` transfer ended with no `Ready` or direct progress; either side tells the other of an accepted transfer's expiry with a result `expired` | no |
| `cancelled` | cancelled | either: `CancelTransfer`, or the receiving agent leaving | no |
| `protocol_error` | failed | either: a record that breaks the record rules, a direct-transport frame out of bounds, a direct-copy message that breaks its rules or an unknown outcome, an all-zero shared secret, or a `Transfer` stream ended with `invalid_argument` | no |
| `invalid_argument` | declined | receiver: an offer that fails the offer check, or whose id one of the agent's transfers holds | no |

On a security reason the receiver reports `file_token_rejected` or `file_content_mismatch` with `ReportFileEvent` and sends the `failed` result once the report has answered. Each side sets the security warning of its own transfer from the reason alone; the sender ignores the `security_warning` member of a result it receives and reports nothing to its Broker, so the sending agent's warning is the sending side's text of `REQ-file-transfer-059`, which states that the receiver reports the mismatch, that the claim is unverified and that this host recorded nothing. A rejected token is answered with `Abort{token_rejected}` in the clear and ends the transfer with no retry. A `Start` or content message presenting the token of a transfer that already completed gets the stored result again over the link and raises nothing.

A file message whose send fails with `delivery_unknown`, `peer_unreachable` or `quota_exceeded` is sent again with the same message id, which the Broker's deduplication makes harmless. A send of an offer refused with `busy`, which a Broker answers for an offer over a pending-offer cap, ends the transfer locally as `declined` with `busy`. Any other refusal ends the transfer locally: an offer, an accept or a decline as `expired`, and a content or result message as `failed` with `connection_lost`. A first send refused before any reply arrives reports no `offer_sent` (`REQ-file-transfer-120`).

The Broker ends a `Transfer` stream with an `ErrorDetail`. `peer_unreachable`, `connection_lost` and `busy` count as a dropped connection and are retried; `refused`, which the Broker gives when it holds no accepted offer for this agent and peer, fails the transfer with `connection_lost`; `invalid_argument` fails it with `protocol_error`.

When the agent closes or its process exits, the engine sends `receiver_gone` declines for the offers waiting for its decision and `cancelled` results for its active transfers, within the SDK's bound and without retrying. A publication in progress is allowed to finish within that same bound, and its sender receives `completed` rather than `cancelled`; the record ends `completed` with its local path and end time. A publication the bound ends first sends nothing for its transfer, but the record still ends `completed` once the file is published, and no file event is reported after the close. A transfer whose other side went silent ends by its own lifetimes. A failed `ReportFileEvent` is logged at Warn and changes no transfer.

## Concurrency and Transaction Boundaries

The SDK hands file deliveries to the engine through the agent's ordinary dispatcher, one delivery at a time within its time limit. The engine reports a file delivery `ACCEPTED` once it has acted on it, whatever the action, and sends any file message in response only after the report, so no report waits on a send. The engine acts on an accept or decline for an offer whose first send is in flight at once, never waiting for that send to return (`REQ-file-transfer-120`). Hashing, resending, each transfer's `Transfer` stream, its direct-transport control monitor and its direct socket or direct-copy socket run on goroutines or tasks of their own, and one transfer has at most one open sealed connection or direct socket and one direct-copy socket. The engine's table of transfers is guarded by one lock per agent that is never held across a network call, a file operation or a report to the SDK. The engine reports one agent's state changes in the order the transfers entered them.

The reservations against the quota and the registered part-file inodes are shared by every agent of the process, per receiving directory, under one lock held only while a reservation or a registration is counted or changed. Across processes the part file's exclusive creation, its lock and its length are the only coordination, so two adapters checking the quota at the same moment can together exceed it by the size of one file each.

Publication is the one step that must not stop halfway: the published name appears atomically, and a failure between linking and unlinking leaves the part file, which the cleanup deletes once the transfer's end has removed it from the registered inodes.

### Test Hooks

A Go binary built with the `peers_testenv` build tag reads these environment variables in the engine, each in a file compiled only under that tag; a release build contains none of them, and the Python and TypeScript SDKs have no counterpart:

| Variable | Effect | For |
|---|---|---|
| `PEERS_TEST_FILE_RESEND_INLINE` | Set to `1`, the sending engine sends the content message of an inline transfer once more after the transfer completed, under the content message's original message id and as a resend after `delivery_unknown` does, so that the Broker answers it with the stored outcome and writes no audit record | `REQ-file-transfer-032` |
| `PEERS_TEST_FILE_FINISHED_RETENTION` | A positive duration; replaces the hour for which the engine keeps a finished transfer in its list | `REQ-file-transfer-097` |
| `PEERS_TEST_FILE_LINK_AT_PUBLISH` | Names a file; before publishing, the receiving engine creates a symbolic link to it at the first published name it drew | `REQ-file-transfer-051` |
| `PEERS_TEST_FILE_NO_SPACE_AFTER` | A number of bytes; the receiving engine's writes and segment allocations of a transfer fail with `ENOSPC` once that many bytes of it were written | `REQ-file-transfer-085` |
| `PEERS_TEST_FILE_AVAILABLE_BYTES` | A number of bytes; the receiving engine takes it, less the space its own part files in the receiving directory hold allocated, as the space available to an ordinary account on the receiving directory's volume, in place of what the file system reports | `REQ-file-transfer-061`, `REQ-file-transfer-084` |
| `PEERS_TEST_FILE_DIRECT_COPY_CHANGE_AFTER` | A number of bytes; once a direct-copy receiver has verified that many bytes, it appends one byte to the source through the source descriptor's path, so the next stat or block check ends the copy with `source_changed` | `REQ-file-transfer-036` |
| `PEERS_TEST_FILE_DIRECT_COPY_HASH_MISMATCH` | Set to `1`, the receiving engine's final SHA-256 of a direct copy differs from the offer, so the transfer ends with `checksum_mismatch` and records `file_content_mismatch` | `REQ-file-transfer-036` |
| `PEERS_TEST_FILE_DIRECT_COPY_PAUSE_AFTER` | A number of bytes, optionally `bytes:milliseconds`; once a direct-copy receiver has verified that many bytes, it pauses once for that long, 15 seconds without a duration, so a test can end the session or inspect the Broker during the copy | `REQ-file-transfer-026`, `REQ-file-transfer-036`, `REQ-file-transfer-037` |
| `PEERS_TEST_FILE_DIRECT_COPY_DONE_MARKER` | Names a file; the receiving engine writes `direct` there after a direct copy publishes | `REQ-file-transfer-036`, `REQ-file-transfer-037` |
| `PEERS_TEST_FILE_NO_DIRECT_TRANSPORT` | Set to `1`, the adapter omits the direct-transport capability in `TransferOpen`, like a release before direct transport | `REQ-file-transfer-036`, `REQ-file-transfer-076` |
| `PEERS_TEST_FILE_HANDOFF_WRONG_TOKEN` | Set to `1`, the adapter flips the first byte of the handoff token, so the Broker refuses and audits the handoff and the transfer falls back to the splice | `REQ-file-transfer-036`, `REQ-file-transfer-064` |
| `PEERS_TEST_FILE_HANDOFF_WRONG_OFFER` | Set to `1`, an adapter sends a different canonical offer id in `DirectTransferHello`, so the Broker fails the handoff and audits it and the transfer falls back | `REQ-file-transfer-036`, `REQ-file-transfer-064` |
| `PEERS_TEST_FILE_HANDOFF_WRONG_ROLE` | Set to `1`, an adapter sends the other role in `DirectTransferHello`, so the Broker fails the handoff and audits it | `REQ-file-transfer-036`, `REQ-file-transfer-064` |
| `PEERS_TEST_FILE_HANDOFF_NO_CONNECT` | Set to `1`, the adapter skips connecting to the handoff endpoint, so the Broker's bounded wait expires and it falls back to the splice | `REQ-file-transfer-036`, `REQ-file-transfer-117` |
| `PEERS_TEST_FILE_DIRECT_TRANSPORT_DROP_AFTER` | A number of bytes; once a direct-transport receiver has verified that many bytes, it closes the direct socket once, so the adapters resume from that offset | `REQ-file-transfer-036`, `REQ-file-transfer-111` |
| `PEERS_TEST_FILE_DIRECT_TRANSPORT_PAUSE_AFTER` | A number of bytes, optionally `bytes:milliseconds`; once a direct-transport receiver has verified that many bytes, it pauses once for that long, 15 seconds without a duration | `REQ-file-transfer-026`, `REQ-file-transfer-036` |
| `PEERS_TEST_FILE_DIRECT_TRANSPORT_DONE_MARKER` | Names a file; the receiving engine writes `direct` there after a direct-transport transfer publishes | `REQ-file-transfer-036`, `REQ-file-transfer-037` |

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Sending checks, hashing and offers | Implemented | `pkg/peers/internal/transfer/source.go` `OpenSource`, `Source`; `neversend.go` `newEntryMatcher`, `entryMatcher`; `name.go` `checkComponent`, `memberBytes`; `mediatype.go` `guessMediaType` |
| Offer check, receiving policy filter, accepting and the receiving directory's checks | Implemented | `pkg/peers/internal/transfer/offercheck.go` `CheckOffer`, `ValidOfferID`; `recvdir.go` `OpenReceiveDir`, `ReceiveDir` |
| Inline delivery | Implemented | `pkg/peers/internal/transfer/messages.go` `Engine.Dispatch`, `handleOffer`, `handleAccept`, `handleDecline`, `sendInlineContent`, `handleContent`, `contentMatches`, `handleResult`, `CancelTransfer` |
| Records, sealing and resume over `Transfer` streams | Implemented | `pkg/peers/internal/transfer/records.go` `marshalRecord`, `dataRecordReason`, `readyOffsetReason`, `ackOffsetReason`, `ackLimit`; `seal.go` `newEphemeralKey`, `agreeSecret`, `newSealSession`; `channel_send.go` `runChannelSend`, `channelSendOnce`; `channel_recv.go` `runChannelRecv`, `channelRecvOnce`, `handleStart`, `recvBody`, `recvEnd`; `lifetimes.go` `armTotalBoundLocked`, `totalExpired` |
| Same-uid direct copy and its fallback | Implemented | `pkg/peers/internal/transfer/direct.go` `newDirectListener`, `directSourceMessage`, `sendFrameWithFD`, `readDirectSource`, `verifyDirectSource`; `direct_linux.go` `unixPeerUID`, `direct_darwin.go` `unixPeerUID`; `direct_send.go` `runDirectSend`, `directFallback`, `directNoteProgress`, `directHandleOutcome`; `direct_recv.go` `runDirectRecv`, `directRecvConn`, `directRecvCopy`, `directRecvReportEnded`, `directRecvFail`, `directRecvPublish`; `direct_testenv.go`; `direct_release.go`; `channel_recv.go` `afterAcceptSent`; `messages.go` `AcceptFile` |
| Direct transport over a Broker-brokered socketpair and its fallback | Implemented | `pkg/peers/internal/transfer/direct_transport.go` `clientDirectHandoff`, `recvHandoffGrant`, `openChannelConn`, `channelConn.startDirectControl`, `writeDirectFrame`, `readDirectFrame`, `directReportProgress`, `directProgressEnded`; `channel_send.go` `channelConn.sendRecord`, `recvRecord`, `status`, `stopDirect`, `awaitControlError`; `channel_recv.go` `channelRecvOnce`, `handleStart`, `recvBody`, `recvEnd`; `direct_transport_testenv.go`; `direct_transport_release.go` |
| Publication, quota and part-file cleanup | Implemented | `pkg/peers/internal/transfer/part.go` `Part`, `ReceiveDir.CreatePart`; `quota.go` `ReceiveDir.Reserve`; `cleanup.go` |
| State reports to the SDK and the list of transfers | Implemented | `pkg/peers/internal/transfer/engine.go` `Engine`, `eventLocked`, `transitionLocked`, `Transfers`; `lifetimes.go`; `resend.go`; `list.go`; `pkg/peers/files.go` `Agent.handleFileEvent`; `pkg/peers/filenotice.go` `fileNotice` |
