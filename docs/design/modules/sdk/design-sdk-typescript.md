# sdk-typescript

The TypeScript SDK is the [SDK](../../../glossary.md) for Node.js programs written in TypeScript or JavaScript: the npm package `@wangzw85/peers` at `sdk/typescript`, an ECMAScript module with type declarations ([ADR-native-sdks-over-local-interface](../../../adr/adr-native-sdks-over-local-interface.md)). It implements the contract of [sdk](design-sdk.md) and the Broker selection, account check, version check and texts of [localclient](../design-localclient.md) in TypeScript, over messages and a gRPC client generated from `pkg/peers/localpb/local.proto`, with a small native addon for what Node.js cannot do itself: read a Unix socket's peer credentials, test the account lock, provide the file-transfer engine's descriptor-relative operations and serve the direct-copy Unix socket, `SCM_RIGHTS` descriptor passing and peer-uid checks, and the direct-transport handoff and socketpair frames. It owns the TypeScript API, the mapping of the contract's contexts onto `AbortSignal` and call timeouts, the addon and its prebuilt binaries; it owns none of the contract's rules. The mental model is the Go SDK's tenant on Node's event loop, whose every connection to the Broker passes through a gate that writes nothing until the addon has confirmed who answers.

Reading guide: Core Concepts, External Interface Contract and the Worked Example give the model; the remaining flows are reference for implementers.

## Core Concepts

The gRPC client is Connect-ES ([REF-connect-es](../../../references.md)) with its gRPC transport over Node's `http2` module. That transport passes its `nodeOptions` to `http2.connect`, whose `createConnection` callback returns the duplex stream a session runs on ([REF-node-http2](../../../references.md)); the SDK supplies that callback, so every HTTP/2 session, the first and every reconnection, runs on a connection the SDK opened ([ADR-sdk-account-check-on-own-socket](../../../adr/adr-sdk-account-check-on-own-socket.md)). Node.js has no API for a socket's peer credentials, so the connection is made by the addon, in a worker thread, which connects the socket, reads the credentials and returns the descriptor and the answering uid; the callback returns at once a gate stream that buffers what the session writes, and attaches the checked descriptor as a `net.Socket` before releasing anything to it. What the socket returns, the gate hands to the session one complete HTTP/2 frame at a time.

A Go context's deadline is a call's `timeoutMs`, which Connect-ES sends as the gRPC deadline, and its cancellation is an `AbortSignal`.

## Responsibilities

- Implement the contract of [sdk](design-sdk.md) for Node.js 22 or later on Linux and macOS, on x86-64 and arm64, with the same states, results, error codes, texts, delivery reports, store calls, session reports and session values as the Go SDK (`REQ-sdk-016`, `REQ-sdk-020`, `REQ-sdk-021`, `REQ-sdk-022`).
- Select this account's Broker by the rules of [localclient](../design-localclient.md) "Selecting the Broker", reading no environment variable, or dial only the socket path the program gives, as the user Broker target [sdk](design-sdk.md) describes (`REQ-sdk-002`).
- Connect every socket to the Broker through the addon and check the answering account before any byte is written, on the first connection and on every reconnection; the handoff client connection to the Broker's direct-handoff socket likewise checks the peer uid is this process's effective uid or 0 before it writes the hello. Build every Connect-ES transport through one factory that always sets `createConnection`. Open no TCP connection and no other socket except the private Unix-socket listener and client connection of a direct copy between two adapters of one Broker that run under the same operating-system account, the handoff client connection to the Broker's direct-handoff socket, and the direct-transport socketpair end received from the Broker; the addon's direct-copy functions make the direct-copy sockets under `peers-dc-*` in the temporary directory, mode `0700` and `0600`, and serve only the same-uid direct-copy handshake.
- Exchange `Hello` on each new connection and treat both forms of a version mismatch as a mismatch, without ending the program (`REQ-sdk-012`).
- Pass each call's `timeoutMs` to the Broker as the call's gRPC deadline, and bound nothing beyond the time bounds of [sdk](design-sdk.md) "Time Bounds".
- Reject with the error class of each Broker refusal's code, carrying the Broker's code, message, Broker fingerprint and relay reason.
- Ship the messages and service descriptors generated from `local.proto`, unchanged in proto package, and the addon prebuilt for every supported platform, so installing the package compiles nothing.
- Reach the Broker with no `peers` command and no Go toolchain on the host (`REQ-sdk-019`).
- Serve a fake Local server for programs' tests at `@wangzw85/peers/testing`, with the capabilities of [sdk](design-sdk.md) "Testing Support".
- Implement the file-transfer engine of [sdk](design-sdk.md) and [sdk-transfer](design-sdk-transfer.md) at parity with the Go SDK, with `node:crypto` for SHA-256, the block hashes, X25519, HKDF-SHA256 and ChaCha20-Poly1305, `node:fs` for the part file's `ftruncate` and the sender's positioned reads, and the addon's file functions for the descriptor-relative, allocation, lock and ACL calls `node:fs` lacks; a package whose addon lacks them declines every offer and sends no file (`REQ-file-transfer-076`). For a same-uid direct copy between two adapters of one Broker, `transfer/direct.ts` and the engine create a private Unix-socket listener in a `peers-dc-*` directory of mode `0700` under the temporary directory or `/tmp`, with a socket named `s` of mode `0600` and a path of at most 103 bytes; the addon's direct-copy functions listen, accept with the peer uid, connect with the peer uid, send and receive 4-byte big-endian length-prefixed `DirectCopyMessage` frames with `SCM_RIGHTS` on the first frame for the sender's duplicated read-only source descriptor, and check that a received descriptor is read-only; the engine verifies the source's stat identity and block digests, reports verified offsets through `ReportFileProgress` and `DirectCopyProgress`, and falls back to the sealed path before any content moves when the handshake fails. The direct path derives no connection key and writes no sealed record ([ADR-file-local-direct-copy](../../../adr/adr-file-local-direct-copy.md)). For a direct transport between two adapters of one Broker, `transfer/channel.ts` sends `TransferOpen.direct_transport` only when the addon provides the direct handoff functions including `directRegisterFd` (an older addon omits the capability and gets the sealed splice at once), validates the handoff fields, connects to the handoff endpoint with the addon's `connect`, checks the peer uid before writing a framed `DirectTransferHello`, bounds the handoff exchange with the caller's `AbortSignal` and a 10-second step deadline, receives a framed `DirectTransferGrant` with a whole-frame deadline (the native addon reports whether a descriptor was received even when the frame times out or fails), registers that descriptor with `directRegisterFd` so the addon's `sendFrame` and `recvFrame` carry raw length-prefixed `TransferRecord` frames over it (validating the frame length before allocation and keeping a partially read frame until complete), monitors the `Transfer` stream as the control channel, reports verified progress through `reportFileProgress`, falls back to the sealed splice when the handoff fails or times out before a descriptor arrives, with a bounded 12-second answer wait, retries immediately when a frame or local step fails or times out after receiving a descriptor, and reopens new `Transfer` streams to resume a dropped direct socket; the addon's direct socket functions from the same-uid direct copy provide the Unix-socket and `SCM_RIGHTS` operations ([ADR-file-local-direct-transport](../../../adr/adr-file-local-direct-transport.md)).

### Non-Responsibilities

- Runs on no JavaScript runtime but Node.js, and on no host but Linux and macOS: the package declares its platforms, and loading it elsewhere throws an error naming the platform.
- Offers no embedded-Broker dialer and no injectable connector; the socket path option is the only way to name the Broker.
- Writes no file other than the part files and received files of its agents' transfers, in their receiving directory, and the temporary `peers-dc-*` directory and socket `s` of a direct copy, which it removes when the transfer ends or the direct path loses; reads no environment variable, and contains no code that reads a `PEERS_TEST_` variable; the addon is loaded from the package and never compiled or downloaded at install or run time; `@wangzw85/peers/testing` writes only the temporary directory of its socket, and only when a test starts it.
- Does not wrap the local interface calls the Go SDK does not wrap; `Agent.local` gives the generated client for them.
- Offers no counterpart of `AgentOptions.InboxSocketPath`.
- Offers no counterpart of `ClientOptions.NeverSend`: a program in this language runs no embedded Broker, whose persistence directory is what the Go field carries for the MCP adapter, and adds its own paths to `files.never_send`.

## External Interface Contract

```ts
export interface ClientOptions { program?: string; socketPath?: string; logger?: Logger }
export class Client {
  constructor(options?: ClientOptions);
  register(options: AgentOptions, handler: Handler): Promise<Agent>;
  close(): Promise<void>;
  [Symbol.asyncDispose](): Promise<void>; // close()
}
export interface AgentOptions {
  name: string; stableId: string; status?: Status; topics?: Topic[]; store?: Store;
  onState?: (state: State) => void;
  onRegistered?: (agent: Agent, first: boolean, autoJoin: boolean, signal: AbortSignal) => void | Promise<void>;
  onMembership?: (topics: Topic[]) => void;
  onDropped?: (topic: string, err: BrokerError) => void;
  fileHandler?: FileHandler; // absent: every offer that passes the policy is declined not_supported
  session?: (signal: AbortSignal) => SessionReport | Promise<SessionReport>; // present: a session-bound agent; topics must be empty
  sessionMemory?: SessionValue; // the value the program remembers for the agent's session key; only with session
  onSessionValue?: (value: SessionValue) => void;
}
export interface SessionReport { pid: number; startedAt: Date; sessionId: string; continuedFrom?: string } // continuedFrom: the id of an earlier session this session continues, absent when none; no default topics: a program's agent has none
export interface SessionValue { sessionId: string; name: string; topics: Topic[]; updatedAt: Date }
export type FileHandler = (event: FileEvent, signal: AbortSignal) => void | Promise<void>;
export type FileEventKind = "offered" | "offer_sent" | "accepted" | "declined" | "received" | "completed" | "failed" | "cancelled" | "expired";
export type TransferState = "hashing" | "offered" | "accepted" | "transferring" | "completed" | "failed" | "declined" | "cancelled" | "expired";
export interface FileOffer { offerId: string; delivery: "inline" | "channel"; size: number; state: TransferState }
export interface Transfer { offerId: string; peer: string; name: string; sha256: string; incoming: boolean; delivery: "inline" | "channel"; size: number; bytes: number; state: TransferState; reason: string; localPath: string; securityWarning: boolean; ended?: Date }
export interface TransferList { incoming: Transfer[]; outgoing: Transfer[] }
export interface FileEvent { kind: FileEventKind; transfer: Transfer; notice: string }
export type Handler = (message: Message, signal: AbortSignal) => Outcome | Promise<Outcome>;
export interface CallOptions { signal?: AbortSignal; timeoutMs?: number }

export class Agent {
  get state(): State;
  get sessionMemory(): SessionValue | undefined; // undefined while the agent holds none
  waitRegistered(options?: CallOptions): Promise<void>;
  send(to: string, text: string, options?: CallOptions): Promise<void>;
  sendTopic(topic: string, text: string, options?: CallOptions): Promise<SendResult[]>;
  join(topic: Topic, options?: CallOptions): Promise<string[]>;
  joinIf(topic: Topic, cond: () => boolean, options?: CallOptions): Promise<boolean>;
  leave(name: string, options?: CallOptions): Promise<string[]>;
  leaveJoined(names: string[], options?: CallOptions): Promise<string[]>;
  listAgents(filter?: AgentFilter, options?: CallOptions): Promise<AgentList>;
  listTopics(options?: CallOptions): Promise<TopicList>;
  rename(name: string): void;          // throws InvalidNameError before sending
  setStatus(status: Status): void;
  reportSession(report: SessionReport): void; // throws InvalidArgumentError before sending
  local(): LocalClient | undefined;    // generated client on the agent's connection
  sendFile(to: string, path: string, options?: CallOptions & { note?: string }): Promise<FileOffer>;
  acceptFile(offerId: string, options?: CallOptions): Promise<string>; // the receiving directory
  declineFile(offerId: string, options?: CallOptions & { note?: string }): Promise<void>;
  cancelTransfer(offerId: string, options?: CallOptions): Promise<void>;
  transfers(): TransferList;
  close(): Promise<void>;
}
export function checkName(name: string): void; // throws InvalidNameError; envelope.CheckName

export type Outcome = "accepted" | "not_accepted" | "uncertain";
export type Phase = "connecting" | "waiting" | "registered" | "refused" | "closed";
export type Status = "unset" | "unknown" | "idle" | "busy" | "waiting" | "shell";
export type Direction = "incoming" | "outgoing";
export interface Topic { name: string; public?: boolean; description?: string }
export interface Message { id: string; from: string; text: string; deadline: number } // performance.now() clock
export interface State { phase: Phase; err?: PeersError; agentId: string; address: string; uniqueAddress: string; senderField: string; autoJoin: boolean; sessionScanInterval: number } // sessionScanInterval in milliseconds, 0 before the first completion
export interface SendResult { to: string; err?: PeersError }
export interface AgentFilter { topic?: string; broker?: string; name?: string }
export interface AgentInfo { address: string; uniqueAddress: string; previousName: string; account: string; sharedTopics: string[]; status: Status }
export interface AgentList { self: string; selfUnique: string; selfSender: string; agents: AgentInfo[] }
export interface PublicTopic { name: string; description: string; publisherFingerprint: string; publisherAlias: string; declarers: number }
export interface TopicList { joined: string[]; public: PublicTopic[] }
export interface Record { dir: Direction; at: Date; id: string; peer: string; text: string; result: "sent" | "unknown" | "not_sent" | ""; err?: unknown }
export interface Store {
  loadTopics(): Promise<Topic[]>;
  saveTopics(topics: Topic[]): Promise<void>;
  appendRecord(record: Record): Promise<void>;
}
export interface Logger { debug(msg: string, attrs?: object): void; warn(msg: string, attrs?: object): void; error(msg: string, attrs?: object): void }

export const Code: { readonly NotFound: 3; /* one per localpb.ErrorCode, same numbers */ };
export class PeersError extends Error {}
export class InvalidNameError extends PeersError { readonly rule: string }
export type UnavailablePhase = "no_broker" | "unavailable" | "rejected" | "version_mismatch";
export class BrokerUnavailableError extends PeersError { readonly phase: UnavailablePhase; readonly detail: string; readonly remedy: string }
export class BrokerError extends PeersError { readonly code: number; readonly reason: string; readonly text: string; readonly broker: string; readonly relayReason: string }
export class InvalidArgumentError extends BrokerError {} // one subclass per code, <CodeName>Error
export class VersionMismatchError extends BrokerError { readonly unavailable?: BrokerUnavailableError }
export class DeliveryUnknownError extends BrokerError { readonly brokerAnswered: boolean }
export const version: string;
```

The contract's names map to TypeScript names as follows; every name not listed maps by changing its case to TypeScript's.

| Go | TypeScript |
|---|---|
| `NewClient(ClientOptions{Program, Logger})` | `new Client({ program, logger })` |
| `ConnectorOptions.Target` with `KindUser` | `new Client({ socketPath })`: the selection is skipped and only that socket is dialed, as the user Broker target of [sdk](design-sdk.md), with the same probes, classification and texts |
| `AgentOptions` and the handler | `register(options, handler)` |
| a call's `context.Context` | the call's `timeoutMs` and `signal` |
| a handler's context | the handler's `signal`, aborted at the delivery's time limit |
| `OnRegistered`'s context | `onRegistered`'s `signal`, aborted when its completion ends |
| `Error.Message` | `BrokerError.text`; `message` is `<code name>: <text>`, except for a `DeliveryUnknownError` the SDK produces itself |
| `errors.Is(err, ErrNotFound)` | `err instanceof NotFoundError` |
| `*envelope.NameError` | `InvalidNameError`, matching no code's class |
| `*localclient.Unavailable` in `State.Err` | `BrokerUnavailableError` |
| `Record.Result` | the same strings, `""` for an incoming record |
| `envelope.CheckName` | `checkName` |
| a `Handler` that also implements `FileHandler` | `AgentOptions.fileHandler` |
| `Transfer.Size`, `Transfer.Bytes`, `FileOffer.Size` | `number`, exact up to 2^53 − 1, the bound the offer's `size` has on the link |
| `AgentOptions.Session` and its context | `AgentOptions.session` and its own per-call `signal`, aborted when the agent closes while the call is pending |
| `SessionReport.DefaultTopics` | none: the session report of a program's agent carries no default topics |
| `Agent.ReportSession` | `Agent.reportSession`, throwing instead of returning the error |
| `AgentOptions.OnSessionValue` | `AgentOptions.onSessionValue` |
| `AgentOptions.SessionMemory` | `AgentOptions.sessionMemory`, absent for none |
| `Agent.SessionMemory` | the `Agent.sessionMemory` getter, `undefined` while the agent holds no memory |
| `SessionReport.StartedAt`, `SessionValue.UpdatedAt` | `Date` values; an invalid `startedAt` fails check 4 |
| `State.SessionScanInterval` | `state.sessionScanInterval`, in milliseconds |

Rules the TypeScript API adds to the contract:

- A call whose `signal` is already aborted when its request would be written rejects with a `PeersError` whose text is `the send was not made: <cause>` or `the listing was not made: <cause>` and whose `cause` is the signal's reason, sends nothing, and a `send` records `not_sent`.
- A `send` whose `signal` is aborted, or whose `timeoutMs` passes, after its request was written rejects with `DeliveryUnknownError` with `brokerAnswered` false, whose `message` is the contract's delivery-unknown text with its cause and no code name, and records `unknown`.
- `waitRegistered` rejects with the signal's reason when its signal aborts while the agent is still connecting, and with an error named `TimeoutError` when its own `timeoutMs` ends.
- A handler that throws or rejects is reported `UNCERTAIN` with the detail `handler panicked`.
- `onRegistered`'s `signal` aborts when its completion ends, at the next `registration_complete`, a `not_registered` or the end of the stream; the next `onRegistered` call is made only after the promise the previous call returned has settled, and not at all when its own completion ends first.
- `session` is the one callback that may wait, as the contract allows. It is called right before every registration frame and may return a promise, which the SDK awaits as long as it takes, sending no registration frame of the agent meanwhile, while deliveries, topic calls and the other callbacks go on. Each call receives its own `signal`, which aborts when the agent closes while the call is pending and is detached once the call settles, so listeners the callback adds do not accumulate across attempts; `close` waits for a pending `session` call to settle before it resolves, discarding a result or rejection that arrives after the abort. `session` must not close its own agent, because `close` waits for the loop that calls the callback, so a callback that closes its agent never returns. A synchronous `session` runs on the event loop and must not block it. A throw or a rejection, other than one after the agent closed, is handled as a failed report of [sdk](design-sdk.md) "Session-Bound Agents": no frame is sent, `state.err` is an `InvalidArgumentError` with the contract's text for a failed `Session` and the thrown value as its `cause`; a thrown or returned value that cannot be converted to a string contributes its type to the text, and the SDK tries again after the registration backoff.
- `register` with `session` and a non-empty `topics`, with `sessionMemory` and no `session`, or with a `sessionMemory` that fails check 5 rejects with `InvalidArgumentError` and the contract's text before anything starts, and calls no store method.
- `state.sessionScanInterval` is `0` when the completion carries no interval, an interval that is not positive, or a `Duration` that `durationpb.Duration.IsValid` rejects: seconds and nanos of opposite signs, `|nanos|` at least `1000000000`, or `|seconds|` above `315576000000`.
- A Broker `invalid_argument` refusal on a session-bound agent's registration stream, a refused `session_report` included, moves the agent to `refused` with the Broker's `InvalidArgumentError` and a zero `sessionScanInterval`, makes `waitRegistered` reject with it, and retries after the registration backoff without waiting for a rename, entering `connecting` with no error when the retry begins. A `permission_denied` refusal waits for a rename as for a plain agent.
- Each session value replaces the session memory when its frame is read, in arrival order; its topic memory replacement, `onSessionValue` and then `onMembership` run on the topic queue, off the registration read loop and in arrival order with the agent's topic calls.
- The package, the Broker and the adapters come from one release. Against a Broker of an earlier release, which ignores the session fields, an agent registered with `session` registers without topics and without an error, and the package neither refuses the registration nor joins topics itself, as [sdk](design-sdk.md) "Session-Bound Agents" states.
- Every callback other than `session`, `onSessionValue` included, must not block; an exception one of them throws is logged at error and ignored.
- An open `Client` keeps Node's event loop alive; `close` ends its connections, and the process may then exit. A process that exits with agents open ends their connections, and the Broker removes the agents (`REQ-sdk-011`).
- The logger defaults to one that discards everything.

The package is unstable: an incompatible change is allowed only in a minor release, is listed in the changelog as breaking for Node.js programs and is never made in a patch release. Only the exports of the package's entry point are its API; the generated code under `gen/` is not, and `local()` returns a generated type whose shape follows `local.proto`.

### Distribution

The package is an ECMAScript module with type declarations, built with `tsc` into `dist/`, exporting its entry point and `./testing`, declaring `engines.node >=22`, `os` Linux and Darwin and `cpu` x64 and arm64, and no install script. Its runtime dependencies are `@connectrpc/connect`, `@connectrpc/connect-node`, `@bufbuild/protobuf` ([REF-protobuf-es](../../../references.md)) and `node-gyp-build` ([REF-node-gyp-build](../../../references.md)), each at the exact version the SDK was tested with. The addon is prebuilt with prebuildify ([REF-prebuildify](../../../references.md)) into `prebuilds/<platform>-<arch>/peers.node` for `linux-x64`, `linux-arm64`, `darwin-x64` and `darwin-arm64`, the Linux ones against glibc 2.35. The version is the peers release's version: the source tree holds `0.0.0-dev` in `package.json`, and the release build writes the release's version there before packing; the export `version` reads it.

```
sdk/typescript/
├── package.json  package-lock.json  tsconfig.json
├── binding.gyp                   # the addon build, at the package root with "gypfile": false
├── src/
│   ├── index.ts                  # the public API above
│   ├── client.ts  agent.ts  delivery.ts  topics.ts  store.ts
│   ├── errors.ts  status.ts  names.ts  native.ts  timeout.ts
│   ├── unicodeTables.ts          # generated from Go's unicode and strconv, committed
│   ├── testing.ts                # FakeBroker for programs' tests
│   ├── localclient/              # selection, account check, gate, Hello, texts
│   ├── transfer/                 # the file-transfer engine: file-system layer, sealed records, resume, direct copy and direct transport
│   └── gen/pkg/peers/localpb/local_pb.ts  # generated from local.proto, committed
├── native/
│   ├── peercred.c                # the addon's connection and account-lock functions, plain C over Node-API
│   ├── files.c                   # the addon's file functions
│   └── direct.c                  # the addon's direct-copy and direct-transport socket and SCM_RIGHTS functions
└── test/                         # unit tests, with a fake Local server in Connect-ES
```

## Dependencies

The SDK depends on Node's `net`, `http2`, `fs`, `child_process`, `perf_hooks` and `crypto` modules, the last for the file-transfer engine ([REF-x25519](../../../references.md), [REF-hkdf](../../../references.md), [REF-chacha20-poly1305](../../../references.md)), on Connect-ES and its Node transport, on the Protobuf-ES runtime, and on `node-gyp-build` to load the addon. The addon is written in C against Node-API ([REF-node-api](../../../references.md)) at Node-API version 8, so one binary per platform loads on every supported Node.js release; `native/direct.c` uses libuv worker threads and POSIX Unix sockets with `SCM_RIGHTS` and peer credentials, not Node's network modules. `src/gen/` is generated by `protoc-gen-es` through buf, as a development dependency only, and `src/unicodeTables.ts` from the Go toolchain's `unicode` and `strconv` packages; the name rule uses no Unicode property of the JavaScript engine. The SDK references no Go package; it shares `pkg/peers/localpb/local.proto` with the Go SDK and the Broker, and the contract with [sdk](design-sdk.md). No Go package references it.

## UML Diagrams

The sequence fixes the gate: the HTTP/2 session may write its preface into the gate at once, but nothing reaches the socket until the addon has connected it in a worker thread and the uid has passed the check, and what the Broker answers reaches the session one complete HTTP/2 frame per event-loop turn. The same order runs on every reconnection the transport makes, each on a new gate.

```mermaid
sequenceDiagram
    participant H as http2 session
    participant G as SDK gate stream
    participant A as addon worker thread
    participant B as Broker local socket
    H->>G: createConnection() returns the gate
    H->>G: HTTP/2 preface (buffered)
    G->>A: connectChecked(path, 1000 ms)
    A->>B: connect(2)
    A->>A: read SO_PEERCRED or LOCAL_PEERCRED
    A-->>G: descriptor and uid
    alt the uid may serve this socket
        G->>B: attach net.Socket on the descriptor, flush the buffer
        B-->>G: HTTP/2 frames
        G-->>H: one complete frame per event-loop turn
    else another account answers
        G->>G: close the descriptor, destroy the gate with the mismatch error
    end
```

## Core Data Structures

The public types are those of the External Interface Contract. The addon, built from `native/peercred.c`, `native/files.c` and `native/direct.c`, exports the functions below and nothing else; every descriptor it returns carries close-on-exec, and every error carries the POSIX errno name as `code`, the numeric errno in `errno`, and the C library's text for it as the message. `src/native.ts` wraps `native/direct.c`'s synchronous and callback functions as the promise-based `DirectFunctions` (`listen`, `close`, `accept`, `connect`, `sendFrame`, `recvFrame`, `isReadOnly`) that `transfer/direct.ts` and the engine use, and exposes them through `directIO()` and the optional `nativeDirectFunctions`. Every text of the engine forms its `<cause>` from that text through `strerror(errno)`, lowercased at the first letter, never from the runtime's own error message:

| Function | Behaviour |
|---|---|
| `connectChecked(path, timeoutMs, callback)` | In a libuv worker thread: create an `AF_UNIX` stream socket with close-on-exec, set atomically by the creating call on Linux (`SOCK_CLOEXEC`, not `fcntl` afterwards) and by `fcntl` immediately after creation on macOS, whose `socket(2)` takes no such flag; connect it to `path` within `timeoutMs`, read the peer credentials (`SO_PEERCRED` on Linux, `LOCAL_PEERCRED` at level `SOL_LOCAL` on macOS), and call back with `{ fd, uid }` on Linux or `{ fd, uid, version }` on macOS, `version` being the `cr_version` read, refusing with `EPROTO`, closing the socket, when it is not `XUCRED_VERSION`; or call back with an error whose `code` is the errno name (`ENOENT`, `ECONNREFUSED`, `ENOTSOCK`, `EACCES`, `EPERM`, `EAGAIN`, `ETIMEDOUT`, `EPROTO`) after closing the socket |
| `accountLockHeld(path, euid)` | Synchronously: open `path` with `O_RDWR \| O_NOFOLLOW \| O_CLOEXEC`, require that the caller's effective uid owns it, try `flock(LOCK_EX \| LOCK_NB)`, and return true exactly when that fails with `EWOULDBLOCK`; a lock it obtains it releases at once |
| `openatCreate(dirFd, name)` | Synchronously: create `name` in the directory `dirFd` with `O_CREAT \| O_EXCL \| O_NOFOLLOW \| O_WRONLY \| O_CLOEXEC` and mode 0600, and return its descriptor; an existing name or a link fails |
| `openDirNoFollow(dirFd, name, create)` | Synchronously: when `create` is true and `name` is absent, create it in `dirFd` with `mkdirat` and mode 0700; open it with `O_DIRECTORY \| O_NOFOLLOW \| O_CLOEXEC` and return the descriptor, so a link as the last component fails |
| `descriptorPath(fd)` | Synchronously: the exact bytes of the path of the file `fd` names, as a Buffer, the `readlink` of `/proc/self/fd/<fd>` on Linux and `fcntl(F_GETPATH)` on macOS, so a path that is not valid UTF-8 keeps its bytes |
| `linkatNoReplace(dirFd, from, to)` and `unlinkat(dirFd, name)` | Synchronously: `linkat` without following a link, which never replaces `to`, and `unlinkat` of a regular file |
| `renameNoReplace(dirFd, from, to)` | Synchronously: `renameat2(dirFd, from, dirFd, to, RENAME_NOREPLACE)` on Linux and `renameatx_np(dirFd, from, dirFd, to, RENAME_EXCL)` on macOS, relative to the directory descriptor, for a file system without hard links |
| `fstatfsType(fd)` | Synchronously: the file system type of `fd` from `fstatfs`, the `f_type` number on Linux and the `f_fstypename` string on macOS, by which the sender tells a pseudo file system and the receiver a memory-backed one |
| `fallocate(fd, offset, length)` | Synchronously: allocate disk blocks for `length` bytes from `offset`, one segment of the part file, with `fallocate(2)` mode 0 on Linux, where `EOPNOTSUPP`, `ENOSYS` and `EINVAL` mean a file system that allocates as data arrives and `ENOSPC` is no space; on macOS `F_PREALLOCATE` with `F_PEOFPOSMODE`, `fst_offset` 0 and `fst_length` the length, first contiguous and then with any allocation, where `ENOTSUP`, `EINVAL` and `ENOTTY` succeed and `ENOSPC` is no space |
| `flock(fd, exclusive, nonBlocking)` | Synchronously: `flock` on `fd`, returning false when a non-blocking lock is held elsewhere; the engine relies on its local-file-system semantics and on its registered part-file inodes, as [sdk-transfer](design-sdk-transfer.md) "Quota and Cleanup" states |
| `aclGrantsOthersWrite(fd, ownerUid)` | Synchronously: true when the directory's ACL lets a principal other than its owner write, add or delete, by the rule of [sdk-transfer](design-sdk-transfer.md) "Accepting": the named user and named group entries of `system.posix_acl_access` on Linux, and on macOS the extended ACL from `acl_get_fd_np` with `ACL_TYPE_EXTENDED`, where the owner's UUID is `mbr_uid_to_uuid(ownerUid)` for the uid the ownership check reads from the directory's `fstat` (its non-zero return is the errno, which refuses the directory with that errno's system text), an allow entry whose principal UUID is neither it nor the well-known owner principal, and is not the well-known nobody principal, grants `write_data`/`add_file`, `append_data`/`add_subdirectory`, `delete`, `delete_child`, `write_security`, `change_owner`, or the generic write or all right, an entry that only applies through inheritance is counted, a deny entry never refuses, a mapping failure refuses the directory with the system error text, and a directory whose ACL cannot be read is unusable |
| `aclEntryRefuses(allow, qualifier, owner, rights)` | Synchronously: the entry decision `aclGrantsOthersWrite` applies to one entry, exposed so the platform-independent test injects a qualifier: true when `allow` is true, `rights` holds a right of the write set in [sdk-transfer](design-sdk-transfer.md) "Accepting", and the 16-byte `qualifier` is neither `owner` nor the well-known owner or nobody principal |
| `aclGrantsOthersWriteWith(fd, ownerUid, mapUid)` | Synchronously: the check `aclGrantsOthersWrite` runs, with `mapUid(ownerUid)` supplying the owner's 16-byte UUID in place of `mbr_uid_to_uuid`, or a non-zero errno that refuses the directory with that errno's system text, so a test can make the mapping fail; the engine calls `aclGrantsOthersWrite`, not this |
| `getpwuidName(uid)` | Synchronously: the exact bytes of the account name of `uid` from the account database, empty when the lookup fails |
| `fstatatNoFollow(dirFd, name)` | Synchronously: `fstatat` with `AT_SYMLINK_NOFOLLOW` relative to the directory descriptor, returning the entry's device, inode and mode |
| `isCaseSensitive(fd)` | Synchronously: whether the volume holding the directory descriptor is case-sensitive, always true on Linux and `fpathconf(fd, _PC_CASE_SENSITIVE)` on macOS, an error counting as case-insensitive |
| `openatRead(dirFd, name)` | Synchronously: open the regular file `name` in `dirFd` with `O_RDONLY \| O_NOFOLLOW \| O_NONBLOCK`, returning its descriptor |
| `listDir(dirFd)` | Synchronously: the directory's entries read through its descriptor, each with its exact name bytes, device, inode, mode, size and blocks |
| `statfsAvailable(fd)` | Synchronously: the bytes `fstatfs` on the descriptor reports available to an ordinary writer |
| `strerror(errno)` | Synchronously: the C library's text for the errno, from which every text's `<cause>` is formed by lowercasing its first letter |
| `descriptorCloseOnExec(fd)` | Synchronously: report whether `fd` carries `FD_CLOEXEC` in its descriptor flags, read with `fcntl(fd, F_GETFD)`; a test uses it to assert that a descriptor the addon returned is not inherited by a child process |
| `directListen(path)` | Synchronously: create an `AF_UNIX` stream socket with close-on-exec and non-blocking mode, and a socket inode no larger than the `sun_path` limit; bind it at `path`, chmod the path to `0600`, listen with a backlog of 16, and return its descriptor, registering it in the addon's descriptor table; on failure close the socket and unlink `path` |
| `directClose(fd)` | Synchronously: close a descriptor registered by `directListen` or `directConnect`, cancelling any worker-thread operation using it and waking its poll, and remove it from the addon's table |
| `directAccept(listenFd, timeoutMs, callback)` | In a libuv worker thread: wait up to `timeoutMs` (at most `INT_MAX` milliseconds, no deadline when negative) for a connection on `listenFd`; on acceptance set close-on-exec and non-blocking on the new descriptor, read its peer uid (`SO_PEERCRED` on Linux, `LOCAL_PEERCRED` at level `SOL_LOCAL` with `XUCRED_VERSION` check on macOS), register it, and call back with `{ fd, uid }`; call back with an error carrying the errno name on timeout, close, peer-credential failure or `ENFILE` slot exhaustion; a closed or cancelled listener reports `ECANCELED` |
| `directConnect(path, timeoutMs, callback)` | In a libuv worker thread: create an `AF_UNIX` stream socket with close-on-exec and non-blocking mode, connect it to `path` within `timeoutMs` (checking `SO_ERROR` after poll), read its peer uid (`SO_PEERCRED` or `LOCAL_PEERCRED` with the version check), register it, and call back with `{ fd, uid }`; call back with an error carrying the errno name after closing the socket on any failure, including a closed or cancelled operation (`ECANCELED`) |
| `directSendFrame(fd, data, passFd, timeoutMs, callback)` | In a libuv worker thread: write the buffer to `fd`, polling for writability until `timeoutMs`; when `passFd` is at least 0, attach that descriptor with `SCM_RIGHTS` to the first bytes written and close nothing the caller owns; call back with null on success or an error carrying the errno name, including `ECANCELED` when `directClose` closes `fd` during the operation |
| `directRecvFrame(fd, timeoutMs, callback)` | In a libuv worker thread: read a 4-byte big-endian frame length within `timeoutMs`, reject zero or more than 256 MiB with `EMSGSIZE` and end-of-stream with `ECONNRESET`, read exactly that many bytes, and call back with `{ data: Buffer, fd }` where `fd` is the descriptor received with `SCM_RIGHTS` (set close-on-exec) or -1; a copy of a received descriptor beyond the first is closed, and any failure closes a received descriptor and reports the errno name, including `ECANCELED` when `directClose` closes `fd` |
| `directIsReadOnly(fd)` | Synchronously: report whether `fd`'s access mode from `fcntl(fd, F_GETFL)` is `O_RDONLY`, so the receiver can refuse a descriptor that is not read-only |

The selection reads the errno names the way [localclient](../design-localclient.md) reads Go's errors: `ECONNREFUSED` and `ENOTSOCK` on the system socket start its retries, `EACCES` and `EPERM` mark the candidate not permitted and the SDK reports no Broker with the no-Broker text, as localclient's `Connector` does, and the others make the candidate unavailable. The caller's effective uid is `process.geteuid()`; on macOS the fallback runtime directory comes from `/usr/bin/getconf DARWIN_USER_TEMP_DIR`, run through `child_process.execFile` with a 5-second timeout and cached for the process after its first success.

## Core Algorithms and Flows

### Worked Example

Account `u` (uid 501) on macOS runs a Node.js program that registers `bot` with the stable identifier string `room-7` and the socket path `/var/folders/xy/T/peers/broker.sock`.

| Step | Event | Connection | Agent state |
|---|---|---|---|
| 1 | `await client.register({ name: "bot", stableId: "room-7" }, h)`: the local checks pass; no store | none | connecting |
| 2 | The socket path is fixed as the target; nothing is selected or probed | none | connecting |
| 3 | The transport calls `createConnection`; the SDK returns a gate; the session writes its preface into it; the addon connects in a worker thread and returns uid 501 | the gate attaches the socket and flushes the preface | connecting |
| 4 | `Hello` with version 1 is answered with version 1; the SDK opens `RegisterAgent` and sends the registration | same | connecting |
| 5 | `registration_complete` arrives | same | registered |
| 6 | The program awaits `send("worker@hostB", "hello", { timeoutMs: 30000 })`; the request carries `grpc-timeout: 30000m`; the Broker answers success | same | registered |
| 7 | The account's Broker is replaced by a process of uid 502 at the same path; the connection drops and its gate closes; on reconnection a new gate's `connectChecked` returns uid 502 | the reconnection fails with `the user Broker socket ... is served by uid 502, not this account (501)`; nothing was written | connecting, `err` a `BrokerUnavailableError` |

### Opening and Checking a Connection

The client builds one Connect-ES gRPC transport per connection slot, with base URL `http://localhost`, HTTP/2, its idle timeout disabled, and `nodeOptions.createConnection` set to the gate factory. Every transport comes from one factory function that sets `createConnection` unconditionally and passes no `sessionManager`, because Connect-ES ignores `nodeOptions` when a `sessionManager` is given; without `createConnection`, `http2.connect` would dial the base URL's host over TCP, so no other code builds a transport or opens a connection. Every call of `createConnection` creates a new gate, which runs its own `connectChecked`, so every reconnection the transport makes runs the check again. The gate is a duplex stream: writes are buffered while the addon's `connectChecked` runs; when it returns a uid equal to the caller's effective uid or 0, the gate wraps the descriptor in `new net.Socket({ fd, readable: true, writable: true })`, writes the buffer to it and passes the session's later writes on to it; when the uid is another or the connect fails, the gate closes the descriptor and is destroyed with the contract's text for that case, and the session fails without having written a byte. The selection probes call `connectChecked` with the kind-specific check of [localclient](../design-localclient.md) "Checking the Answering Account" and a 1-second bound, and close the descriptor afterwards.

The gate does not pipe the socket into the session. It collects what the socket returns and hands the session one complete HTTP/2 frame per event-loop turn, each frame delimited by the length in its 9-byte header, keeping a partial frame for a later turn until its remaining bytes have arrived; when the socket ends, the gate ends its readable side only after every buffered frame has been delivered.

Each transport carries at most 64 registration streams; the client builds another when every open one is full, marks one dead when its gate closes, and closes it after its last stream ends. Connect-ES keeps the HTTP/2 session private, so the close of the SDK's own gate is the signal that the connection is lost and the Broker went away; the transport's idle timeout is off so that no idle session closes a gate. After a version mismatch the SDK keeps the transport and connects again only once the gate of that connection has closed.

The SDK's unit tests run on Node.js 22 and 24 and check, through the gate, that a reconnection runs the check again, as a second `connectChecked` on a new gate; that the connection ends after a version mismatch and the SDK connects again only then; and that a Broker error answered trailers-only, such as `FAILED_PRECONDITION`, reaches the caller as the Broker's error. A gate test whose server writes a complete response in one write, once a success and once a trailers-only error, runs on Node.js 24. On macOS, the addon's credential read is tested on a socket the test process answers itself: the test asserts that the uid read equals `process.geteuid()` exactly, not only that the check accepts it, because a `struct xucred` read at a wrong offset gives uid 0, which the check accepts as root; it asserts that `cr_version` equals `XUCRED_VERSION`; and it runs the refusal path with an expected uid the test chooses.

### Deadlines and Abort Signals

`timeoutMs` becomes one absolute deadline, computed when the call enters and covering the whole call: the wait for the per-agent topic queue and every RPC of it, each RPC sending the remaining time as the `grpc-timeout` header, floored to an integer, at least 1 while time remains, so the Broker computes its send budget from it as from a Go context's deadline; `signal` becomes the call's `signal`. A call given neither sends no deadline and starts no timer. Once the Broker has accepted a join or a leave, the SDK's remembering, saving and notification are not bounded by that deadline, so a save that outlasts it does not turn an accepted change into a failure. The SDK keeps only the bounds of [sdk](design-sdk.md) "Time Bounds".

### Dispatching Deliveries

The dispatcher of a registration is one promise chain that takes the queued deliveries in order. For each it computes the deadline as `performance.now()` at arrival plus `time_limit_ms`, reports `NOT_ACCEPTED` with the detail `waited past its time limit` when the deadline has passed, and otherwise calls the handler with an `AbortSignal` that aborts at the deadline. A handler settled in time has its outcome reported, after `appendRecord` for `accepted`; one that throws or rejects is reported `UNCERTAIN` with the detail `handler panicked`; one not settled at the deadline is reported `UNCERTAIN` with the detail `time limit reached`, its later settlement is ignored, and the dispatcher moves to the next delivery. A handler that blocks the event loop cannot be interrupted at its deadline; its report goes out when it returns control.

### Store Calls

Each agent has one promise queue for its store calls, which run one at a time. A store call is given no signal, and an operation whose signal aborts still has its queued store call run to its end, which keeps the contract's context without its cancellation. For a plain agent, `loadTopics` runs inside `register` before the agent starts; for one registered with it, `register` checks `topics` first and calls neither `loadTopics` nor `saveTopics`, then or later, while `appendRecord` runs as for any agent (`REQ-sdk-014`).

### Applying the Name Rule

`checkName` gives the verdict Go's `envelope.CheckName` gives for the bytes the SDK sends. A JavaScript string may hold lone surrogates, which `TextEncoder` and the protobuf runtime encode as U+FFFD; the check applies to that encoding, so the rules of [envelope](../design-envelope.md) see U+FFFD in their place and the 128-byte bound counts UTF-8 bytes, not UTF-16 code units. Every character class comes from the generated tables, not from the engine's regular-expression properties: a control or format character is one in Go's `Cc` or `Cf` table; whitespace is what `unicode.IsSpace` accepts; an uppercase letter is a code point `unicode.ToLower` changes, applied one code point at a time; a readable character is one `strconv.IsPrint` accepts. The tables carry the Unicode version of the Go toolchain that builds the Broker. The stable identifier string is checked on its UTF-8 encoding the same way. The conformance suite's name vectors fix the result, including lone surrogates and multibyte names of exactly 128 and 129 bytes.

### Generating the Local Interface Code

`make gen` runs buf with a template for the SDK that limits its input to `pkg/peers/localpb/local.proto` and runs `protoc-gen-es` from the SDK's installed development dependencies as a local plugin, with `target=ts` and `import_extension=js`, into `sdk/typescript/src/gen/`. The output is committed; `make gen-check` regenerates it and fails on a difference.

### Building and Publishing

Whether a release tag publishes the TypeScript SDK follows from the tagged commit through the Makefile's `TS_SDK_RELEASE`, which the Release workflow's `release-check` job reads. It is `on`, so a release tag runs the build, pack, verification and publish steps below. With it `off` a release tag runs none of them and publishes its GitHub release once the Python SDK is on PyPI; because the switch comes from the tagged commit, a release's behaviour follows from that commit.

A release builds the addon on a native runner for each supported platform, `linux-x64`, `linux-arm64`, `darwin-x64` and `darwin-arm64`; each Linux build must require no glibc newer than 2.35. The four prebuilds go into one tarball packed from the tagged commit after `make sdk-version` writes the release's version into `package.json`; packing fails unless the tarball holds exactly the four `prebuilds/<platform>-<arch>/peers.node` files, its `package.json` version is the release's `X.Y.Z`, and no file contains the string `PEERS_TEST_`. An install of the packed tarball must load its addon from `prebuilds/<platform>-<arch>/peers.node` through `node-gyp-build` and hold no `build/`, so the packed package is the prebuilt one and not a local build.

The release installs the tarball on each of the four platforms and runs the conformance suite's scenarios against a Broker built from the same commit: the Linux platforms in the suite's container mode, which runs every TypeScript scenario on Node.js 22 and 24, the macOS platforms in its host mode, first on Node.js 22 and again on Node.js 24 for the TypeScript scenarios. Each platform also installs the tarball and requires the package's exported `version` to be the release's `X.Y.Z`.

Only after the goreleaser job has created the GitHub release as a draft does the release publish the tarball to the npm registry through trusted publishing with provenance ([REF-npm-trusted-publishing](../../../references.md)). A version that already exists in the registry is not published again, so the publishing job can run again. The draft is published only after every registry upload job of the run that ran has succeeded, PyPI and npm alike, so the website and the latest-release lookups see a release only when its packages are on the registries; a failed upload leaves the draft in place and rerunning the failed jobs finishes the run. A prerelease tag builds and publishes no TypeScript SDK.

## Error and Failure Semantics

A Broker refusal arrives as a `ConnectError` whose details hold the Broker's `ErrorDetail`, decoded from the `grpc-status-details-bin` trailer ([REF-grpc-error-model](../../../references.md)); the SDK rejects with the `BrokerError` subclass of its code, and a code it does not know as `BrokerError` with the number. A failure without an `ErrorDetail` is rejected as Connect-ES reported it, except where the contract maps it: in `send`, codes `unavailable`, `unknown`, `deadline_exceeded` and `canceled`, and a session lost after the request was written, reject with `DeliveryUnknownError` with `brokerAnswered` false, whose `message` is the contract's delivery-unknown text, cause included, with no code name before it; a `delivery_unknown` refusal the Broker answers is a `DeliveryUnknownError` with `brokerAnswered` true and the `message` of every `BrokerError`. A `RegisterAgent` answered `unimplemented` becomes the contract's version mismatch.

`state.err` holds a `BrokerUnavailableError` while the Broker cannot be reached, a `BrokerError` for a refusal or while the Broker runs with diagnostics only, and a `VersionMismatchError` for a mismatch, whose `unavailable` holds the connector's `BrokerUnavailableError` when the mismatch came from `Hello`. A missing prebuild for the platform throws at import with a message naming the platform and architecture.

## Concurrency and Transaction Boundaries

Node runs the SDK on one thread; the addon's `connectChecked`, account check and direct-copy and direct-transport accept, connect, send and receive operations are the only work on libuv worker threads, and they touch no JavaScript value; the addon keeps one descriptor table with a mutex so `directClose` cancels a worker operation that is polling or waiting on the descriptor and a late descriptor is closed rather than leaked. The contract's serializations hold through promise chains: the deliveries of one registration go to the handler one at a time, the topic calls of one agent, the restoring round included, and each session value's topic memory replacement and callbacks wait on one per-agent queue, in arrival order and off the stream's read loop, and the store calls of one agent run on their own queue one at a time. `onMembership` and `onDropped` run while the topic queue is held, so they must not call `join`, `joinIf`, `leave` or `leaveJoined`. `onSessionValue`, like `onMembership` and `onDropped`, runs on the topic queue, so a `join`, `joinIf`, `leave` or `leaveJoined` called from it is queued after the round in progress. `close` resolves after the agent's work has ended, the handler in progress included at most at that delivery's deadline, and after a pending `session` call has settled. `session` must not close its own agent, because `close` waits for the loop that calls the callback.

## Extension Points

### Testing Support

`@wangzw85/peers/testing` exports `FakeBroker`, whose static `start()` serves the local interface with Connect-ES's Node server adapter on an `http2` server listening on a Unix socket in a temporary directory short enough for a socket path, and whose `close()` stops it and removes the directory; a test passes its `socketPath` to `Client`. It answers `Hello` with the SDK's protocol version; `nextAgent()` resolves to each `RegisterAgent` stream in arrival order as a `FakeAgentConn`, on which the test reads upstream frames with `recv()` and answers with `complete`, `notRegistered`, `changed`, `deliver`, `refuse` and `end`; `complete` takes `senderField` and then `sessionScanInterval` as its trailing parameters, and when `senderField` is empty the event carries `<address>#` followed by the first 12 hexadecimal digits of the digest the default unique address uses, recorded as `senderField`; `changed` updates `senderField` from a non-empty `agentSenderField`; each unary call is answered by a handler the test sets, recorded in order in `calls`; `agentStreams` counts the open `RegisterAgent` streams, including one whose first frame has not arrived; `stop()` and `restart()` end every stream and serve again on the same path. For session-bound agents, the connection records each session report a `Registration` or `session_report` frame carries in `sessionReports`, memory included, and `sessionValue(value)` sends a `SessionValue` the test supplies; the fake keeps no session entry. It runs in the test's own process, so the account check accepts it. `ErrorStatus(code, message)` returns the refusal a handler throws, a `ConnectError` carrying the gRPC status Go's `Error.GRPCStatus` gives that code and one `ErrorDetail` with the code and message: invalid argument for `INVALID_ARGUMENT` and `TOO_LARGE`, not found for `NOT_FOUND`, failed precondition for `AMBIGUOUS`, `NOT_VISIBLE`, `NOT_REGISTERED`, `VERSION_MISMATCH`, `PAIRING_REJECTED`, `BROKER_OFFLINE`, `BROKER_DEGRADED` and `REFUSED`, permission denied for `PERMISSION_DENIED`, unavailable for `PEER_UNREACHABLE`, `INBOX_UNWRITABLE`, `RELAY_FAILED` and `CONNECTION_LOST`, unknown for `DELIVERY_UNKNOWN`, resource exhausted for `QUOTA_EXCEEDED` and `BUSY`, and internal for `INTERNAL` and every other code. The handlers include `audit`, which returns the `AuditEvent`s the test wants and ends the stream when the iterable ends, and the file-transfer handlers `getFilePolicy`, `reportFileEvent` and `reportFileProgress`, recorded in `calls` like every other call. `defaultFilePolicy()` returns the `files.*` defaults of [config](../design-config.md), `filePolicyAnswer(policy)` returns a `getFilePolicy` handler answering one policy, and `relayFiles()` installs a `send` handler that relays a file message between attached agents with the sender's unique address and `sender_allowed`, answering a repeated message id with its stored outcome and an unknown address with `not_found`, and strips a local-only `local_direct_copy` block from an accept before delivery unless its option `keepDirectCopy` is true, as a Broker does for ineligible parties. The `transfer` handler serves `Transfer`, and `transferSplice()` returns one that pairs the two agents' streams of an offer id, answers each with `TransferOpened` and `TRANSFER_PATH_LOCAL` once both are open, copies records one to one, and ends the partner with `connection_lost` when one stream ends. It is part of the package's unstable API and is not loaded by the package's entry point. The fake serves every unary call of the local interface, `ExportCard` and `AddPeer` included; a call other than `Hello` whose handler the test does not set answers `Unimplemented`, and `Hello` without a handler answers the SDK's protocol version.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Native addon and its prebuilds | Implemented | `sdk/typescript/native/peercred.c` `connectChecked`, `accountLockHeld`; `sdk/typescript/native/files.c`; `sdk/typescript/native/direct.c` `transfer_direct_init`, `directListen`, `directClose`, `directAccept`, `directConnect`, `directSendFrame`, `directRecvFrame`, `directIsReadOnly`; `sdk/typescript/src/native.ts` `loadNative`, `directFunctions`, `directIO` |
| Selection, account check, gate and `Hello` | Implemented | `sdk/typescript/src/localclient/select.ts` `select`; `sdk/typescript/src/localclient/check.ts` `checkConnectionAccount`; `sdk/typescript/src/localclient/connector.ts` `Connector.acquire` |
| Registration, re-registration and backoff | Implemented | `sdk/typescript/src/client.ts` `Client.register`; `sdk/typescript/src/agent.ts` `Agent.run` |
| Delivery dispatch and reports | Implemented | `sdk/typescript/src/delivery.ts` `Dispatcher` |
| Topic memory and restoration | Implemented | `sdk/typescript/src/topics.ts` `TopicMemory.restore`; `sdk/typescript/src/store.ts` `StoreQueue` |
| Typed operations, errors and the store | Implemented | `sdk/typescript/src/agent.ts` `Agent.send`; `sdk/typescript/src/errors.ts` `brokerErrorFrom`; `sdk/typescript/src/store.ts` `StoreQueue` |
| Name rule and its generated tables | Implemented | `sdk/typescript/src/names.ts` `checkName`; `sdk/typescript/src/unicodeTables.ts` `unicodeVersion` |
| Generated code and `make gen-check` | Implemented | `sdk/typescript/src/gen/pkg/peers/localpb/local_pb.ts`; `Makefile` `_gen` |
| `@wangzw85/peers/testing` | Implemented | `sdk/typescript/src/testing.ts` `FakeBroker` |
| Session-bound agents: `session`, `reportSession`, the local checks, the memory with `sessionMemory` in and out, `onSessionValue`, `state.sessionScanInterval`, the store rules and the session support of `@wangzw85/peers/testing` | Implemented | `sdk/typescript/src/session.ts`; `sdk/typescript/src/agent.ts` `AgentOptions.session`, `Agent.reportSession`, `Agent.sessionMemory`, `State.sessionScanInterval`; `sdk/typescript/src/client.ts` `Client.register`; `sdk/typescript/src/testing.ts` `FakeBroker.agentStreams`, `FakeAgentConn.sessionReports`, `FakeAgentConn.sessionValue`, `FakeAgentConn.complete` |
| Distribution and publishing | Implemented | `sdk/typescript/package.json`; `.github/workflows/release.yml` `sdk-addon`, `sdk-node-pack`, `sdk-verify`, `publish-npm`, `publish-release` |
| The addon's file functions and the engine's file-system layer | Implemented | `sdk/typescript/native/files.c`; `sdk/typescript/src/native.ts` `fileFunctions`; `sdk/typescript/src/transfer/source.ts` `openSource`; `sdk/typescript/src/transfer/recvDir.ts` `openReceiveDir` |
| File-transfer API with inline and channel delivery | Implemented | `sdk/typescript/src/agent.ts` `Agent.sendFile`; `sdk/typescript/src/transfer/engine.ts` `Engine`; `sdk/typescript/src/transfer/notice.ts` `quoteUntrusted` |
| Sealed records and resume | Implemented | `sdk/typescript/src/transfer/channel.ts` `runSender`, `runReceiver`; `sdk/typescript/src/transfer/seal.ts` `SealSession` |
| Same-uid direct copy, its private Unix socket and sealed fallback | Implemented | `sdk/typescript/src/transfer/direct.ts` `createDirectState`, `runDirectReceiver`, `runDirectSender`, `verifySource`; `sdk/typescript/src/transfer/engine.ts` direct-copy tasks, progress and fallback; `sdk/typescript/native/direct.c`; `sdk/typescript/src/native.ts` `DirectFunctions` |
| Direct transport over a Broker-brokered socketpair and its fallback | Implemented | `sdk/typescript/src/transfer/channel.ts` handoff client, `DirectChannelStream`, control monitor, progress and resume; `sdk/typescript/src/transfer/engine.ts` progress reporting; `sdk/typescript/src/native.ts` `registerFd`; `sdk/typescript/native/direct.c` `directRegisterFd`; `sdk/typescript/test/transfer/channel.test.ts`, `engine.test.ts`, `test/native.test.ts` |
| Fake handlers for `ExportCard`, `AddPeer` and `Redial` | Implemented | `sdk/typescript/src/testing.ts` `Handlers.exportCard`, `Handlers.addPeer`, `Handlers.redial`, `FakeBroker.implementation` |
