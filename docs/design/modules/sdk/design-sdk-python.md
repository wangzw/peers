# sdk-python

The Python SDK is the [SDK](../../../glossary.md) for Python programs: the distribution `peers-sdk`, import package `peers`, at `sdk/python` ([ADR-native-sdks-over-local-interface](../../../adr/adr-native-sdks-over-local-interface.md)). It implements the contract of [sdk](design-sdk.md) and the Broker selection, account check, version check and texts of [localclient](../design-localclient.md) in Python, over messages and a gRPC client generated from `pkg/peers/localpb/local.proto`. It owns the Python API, the mapping of the contract's contexts onto Python timeouts and task cancellation, and the way a connection to the Broker is opened and checked on Linux and macOS; it owns none of the contract's rules, which stay in [sdk](design-sdk.md) and [localclient](../design-localclient.md). The mental model is the Go SDK's tenant moved onto an asyncio event loop: each agent is a set of tasks on the loop that registered it, and every connection to the Broker is a socket the SDK opened and checked before handing it to the gRPC client.

Reading guide: Core Concepts, External Interface Contract and the Worked Example give the model; the remaining flows are reference for implementers.

## Core Concepts

The SDK is an asyncio library. A program creates a `Client` and awaits `register` inside a running event loop; from then on the agent's registration stream, its delivery dispatch, its topic restoration and its store calls are tasks on that loop, and every operation is a coroutine. The gRPC client is grpclib ([REF-grpclib](../../../references.md)), a pure-Python asyncio implementation, because it lets the SDK supply the socket of each connection: the SDK connects to the Broker's local socket, reads the answering process's credentials, and only then gives the socket to grpclib, on the first connection and on every reconnection ([ADR-sdk-account-check-on-own-socket](../../../adr/adr-sdk-account-check-on-own-socket.md)).

A Go context carries a deadline and a cancellation. Here a call takes a `timeout` in seconds, which the SDK passes to the Broker as the call's gRPC deadline, the way a Go context's deadline reaches the Broker, and the calling task's cancellation is the cancellation.

## Responsibilities

- Implement the contract of [sdk](design-sdk.md) for Python programs on CPython 3.11 or later on Linux and macOS, with the same states, results, error codes, texts, delivery reports, store calls, session reports and session values as the Go SDK (`REQ-sdk-015`, `REQ-sdk-020`, `REQ-sdk-021`, `REQ-sdk-022`).
- Select this account's Broker by the rules of [localclient](../design-localclient.md) "Selecting the Broker", reading no environment variable, or dial only the socket path the program gives, as the user Broker target [sdk](design-sdk.md) describes (`REQ-sdk-002`).
- Open every connection to the Broker itself, as an `AF_UNIX` socket made by its one connection factory, and check the answering account before any byte is written, on the first connection and on every reconnection; the handoff client connection to the Broker's direct-handoff socket likewise checks the peer uid is this process's effective uid or 0 before it writes the hello. Open no TCP connection and no other socket except the private Unix-socket listener and client connection of a direct copy between two adapters of one Broker that run under the same operating-system account, the handoff client connection to the Broker's direct-handoff socket, and the adapter socketpair end a direct transport receives from the Broker; the direct-copy sockets live under `peers-dc-*` in the temporary directory, are mode `0700` and `0600`, and serve only the same-uid direct-copy handshake.
- Exchange `Hello` on each new connection and treat both forms of a version mismatch as a mismatch, without ending the program (`REQ-sdk-012`).
- Pass each call's timeout to the Broker as the call's gRPC deadline, and bound nothing beyond the time bounds of [sdk](design-sdk.md) "Time Bounds".
- Raise each Broker refusal as the exception class of its error code, carrying the Broker's code, message, Broker fingerprint and relay reason.
- Ship the messages and the service client generated from `local.proto`, unchanged in proto package, with type information.
- Reach the Broker with no `peers` command and no Go toolchain on the host (`REQ-sdk-019`).
- Serve a fake Local server for programs' tests in `peers.testing`, with the capabilities of [sdk](design-sdk.md) "Testing Support".
- Implement the file-transfer engine of [sdk](design-sdk.md) and [sdk-transfer](design-sdk-transfer.md) at parity with the Go SDK: the same offers, tokens, records, checks, publication, notices and outcomes, with descriptor-relative `os` calls (`dir_fd`, `follow_symlinks=False`, and `os.link` with `src_dir_fd` and `dst_dir_fd` for publication), `fcntl.F_GETPATH` on macOS and `/proc/self/fd` on Linux for a descriptor's path, `fcntl.flock` for the part file's lock, with the local-file-system semantics and the registered inodes of [sdk-transfer](design-sdk-transfer.md) "Quota and Cleanup", `os.ftruncate` for the part file's length, `fallocate(2)` mode 0 through `ctypes` for each allocated segment on Linux, `os.getxattr` of `system.posix_acl_access` for the receiving directory's ACL on Linux, `os.pread` for the sender's positioned reads, `pwd.getpwuid` for the owner's name, `hashlib` for SHA-256 and the block hashes, `hmac` for HKDF-SHA256, and the `PyNaCl` package ([REF-pynacl](../../../references.md)) for X25519 and ChaCha20-Poly1305. The calls the standard library lacks go to the C library through `ctypes`: `fstatfs` for the file system type on both systems (`f_type` on Linux, `f_fstypename` on macOS), `acl_get_fd_np` and the ACL entry functions for the receiving directory's ACL on macOS, and `renameat2` with `RENAME_NOREPLACE` on Linux and `renameatx_np` with `RENAME_EXCL` relative to the directory descriptor on macOS for publication where hard links are unsupported; a segment's allocation on macOS is `fcntl.fcntl` with the `F_PREALLOCATE` command and a packed `fstore_t`. The engine therefore behaves as the Go SDK's on both systems (`REQ-file-transfer-076`). For a same-uid direct copy between two adapters of one Broker it creates a private Unix-socket listener in a `peers-dc-*` directory of mode `0700` under the temporary directory or `/tmp`, with a socket named `s` of mode `0600` and a path of at most 103 bytes; connects with peer-uid checks on both sides; exchanges 4-byte big-endian length-prefixed `DirectCopyMessage` frames with `socket.sendmsg` and `socket.recvmsg` carrying `SCM_RIGHTS` on the first frame for the sender's duplicated read-only source descriptor; reads blocks with `os.pread`; verifies the source's stat identity and block digests; reports verified offsets through `ReportFileProgress` and `DirectCopyProgress`; and falls back to the sealed path before any content moves when the handshake fails. The direct path derives no connection key and writes no sealed record, and its sockets are made only in `_localclient/_connection.py` (`create_direct_listener`, `new_direct_socket`, `connect_direct`), which is also the connection factory ([ADR-file-local-direct-copy](../../../adr/adr-file-local-direct-copy.md)). For the direct transport between two adapters of one Broker, `_channel.py` sends `TransferOpen.direct_transport`, validates the handoff fields and peer uid before connecting and writing the hello, bounds each handoff step and the post-failure stream wait (10 seconds for a step, 12 seconds for the Broker's answer), completes the handoff with `DirectTransferHello` and `DirectTransferGrant` and its `SCM_RIGHTS` socketpair end, frames raw `TransferRecord` bytes over the socketpair with a 4-byte big-endian length, monitors the `Transfer` stream as the control channel, reports verified progress through `ReportFileProgress`, falls back to the sealed splice when the handoff fails before a grant, retries immediately when a local step fails after receiving a grant, and reopens new `Transfer` streams to resume a dropped direct socket; closing a direct connection shuts the socket down so blocked reads and writes wake, and `_direct.py` holds the handoff frame helpers while `_localclient/_connection.py` wraps the received descriptor ([ADR-file-local-direct-transport](../../../adr/adr-file-local-direct-transport.md)).

### Non-Responsibilities

- Offers no synchronous API; a synchronous program runs its use of the SDK inside `asyncio.run`.
- Offers no embedded-Broker dialer and no injectable connector; the socket path option is the only way to name the Broker.
- Writes no file other than the part files and received files of its agents' transfers, in their receiving directory, and the temporary `peers-dc-*` directory and socket `s` of a direct copy, which it removes when the transfer ends or the direct path loses; reads no environment variable, and contains no code that reads a `PEERS_TEST_` variable; `peers.testing` writes only the temporary directory of its socket, and only when a test starts it.
- Does not wrap the local interface calls the Go SDK does not wrap; `Agent.local` gives the generated client for them.
- Offers no counterpart of `AgentOptions.InboxSocketPath`.
- Offers no counterpart of `ClientOptions.NeverSend`: a program in this language runs no embedded Broker, whose persistence directory is what the Go field carries for the MCP adapter, and adds its own paths to `files.never_send`.
- Does not run on hosts other than Linux and macOS: importing the package elsewhere succeeds, and `Client.register` raises `PeersError` naming the platform.

## External Interface Contract

```python
class Client:
    def __init__(self, *, program: str = "", socket_path: str | None = None,
                 logger: logging.Logger | None = None) -> None: ...
    async def register(self, *, name: str, stable_id: str, handler: Handler,
                       status: Status = Status.UNSET, topics: Sequence[Topic] = (),
                       store: Store | None = None,
                       on_state: Callable[[State], None] | None = None,
                       on_registered: Callable[[Agent, bool, bool], Awaitable[None] | None] | None = None,
                       on_membership: Callable[[list[Topic]], None] | None = None,
                       on_dropped: Callable[[str, BrokerError], None] | None = None,
                       session: Callable[[], SessionReport | Awaitable[SessionReport]] | None = None,
                       session_memory: SessionValue | None = None,
                       on_session_value: Callable[[SessionValue], None] | None = None) -> Agent: ...
    async def close(self) -> None: ...
    async def __aenter__(self) -> "Client": ...
    async def __aexit__(self, *exc: object) -> None: ...  # close()

Handler = Callable[[Message], Outcome | Awaitable[Outcome]]

class Agent:
    @property
    def state(self) -> State: ...
    @property
    def session_memory(self) -> SessionValue | None: ...  # None while the agent holds none
    async def wait_registered(self, *, timeout: float | None = None) -> None: ...
    async def send(self, to: str, text: str, *, timeout: float | None = None) -> None: ...
    async def send_topic(self, topic: str, text: str, *, timeout: float | None = None) -> list[SendResult]: ...
    async def join(self, topic: Topic, *, timeout: float | None = None) -> list[str]: ...
    async def join_if(self, topic: Topic, cond: Callable[[], bool], *, timeout: float | None = None) -> bool: ...
    async def leave(self, name: str, *, timeout: float | None = None) -> list[str]: ...
    async def leave_joined(self, names: Iterable[str], *, timeout: float | None = None) -> list[str]: ...
    async def list_agents(self, *, topic: str = "", broker: str = "", name: str = "",
                          timeout: float | None = None) -> AgentList: ...
    async def list_topics(self, *, timeout: float | None = None) -> TopicList: ...
    def rename(self, name: str) -> None: ...         # InvalidNameError before sending
    def set_status(self, status: Status) -> None: ...
    def report_session(self, report: SessionReport) -> None: ...  # InvalidArgumentError before sending
    def local(self) -> LocalStub | None: ...         # generated client on the agent's connection
    async def send_file(self, to: str, path: str, *, note: str = "",
                        timeout: float | None = None) -> FileOffer: ...
    async def accept_file(self, offer_id: str, *, timeout: float | None = None) -> str: ...  # the receiving directory
    async def decline_file(self, offer_id: str, *, note: str = "", timeout: float | None = None) -> None: ...
    async def cancel_transfer(self, offer_id: str, *, timeout: float | None = None) -> None: ...
    def transfers(self) -> TransferList: ...
    async def close(self) -> None: ...

def check_name(name: str) -> None: ...                # InvalidNameError; envelope.CheckName

class Outcome(StrEnum): ACCEPTED, NOT_ACCEPTED, UNCERTAIN
class Phase(StrEnum): CONNECTING, WAITING, REGISTERED, REFUSED, CLOSED
class Status(StrEnum): UNSET, UNKNOWN, IDLE, BUSY, WAITING, SHELL
class Direction(StrEnum): INCOMING, OUTGOING
class FileEventKind(StrEnum): OFFERED, OFFER_SENT, ACCEPTED, DECLINED, RECEIVED, COMPLETED, FAILED, CANCELLED, EXPIRED
class TransferState(StrEnum): HASHING, OFFERED, ACCEPTED, TRANSFERRING, COMPLETED, FAILED, DECLINED, CANCELLED, EXPIRED
FileHandler = Callable[[FileEvent], None | Awaitable[None]]

@dataclass(frozen=True)
class Topic: name: str; public: bool = False; description: str = ""
@dataclass(frozen=True)
class Message: id: str; sender: str; text: str; deadline: float  # deadline on the loop's clock
@dataclass(frozen=True)
class State: phase: Phase; err: PeersError | None; agent_id: str; address: str; unique_address: str; auto_join: bool; sender_field: str; session_scan_interval: float  # seconds, 0.0 before the first completion
@dataclass(frozen=True)
class SessionReport: pid: int; started_at: datetime; session_id: str; continued_from: str = ""  # the id of an earlier session this session continues, "" when none; no default topics: a program's agent has none
@dataclass(frozen=True)
class SessionValue: session_id: str; name: str; topics: list[Topic]; updated_at: datetime
@dataclass(frozen=True)
class SendResult: to: str; err: PeersError | None       # to: unique address
@dataclass(frozen=True)
class AgentInfo: address: str; unique_address: str; previous_name: str; account: str; shared_topics: list[str]; status: Status
@dataclass(frozen=True)
class AgentList: self_address: str; self_unique: str; agents: list[AgentInfo]; self_sender: str
@dataclass(frozen=True)
class PublicTopic: name: str; description: str; publisher_fingerprint: str; publisher_alias: str; declarers: int
@dataclass(frozen=True)
class TopicList: joined: list[str]; public: list[PublicTopic]
@dataclass(frozen=True)
class FileOffer: offer_id: str; delivery: str; size: int; state: TransferState
@dataclass(frozen=True)
class Transfer: offer_id: str; peer: str; name: str; sha256: str; incoming: bool; size: int; bytes: int; state: TransferState; reason: str; local_path: str; security_warning: bool; delivery: str; ended: datetime | None
@dataclass(frozen=True)
class TransferList: incoming: list[Transfer]; outgoing: list[Transfer]
@dataclass(frozen=True)
class FileEvent: kind: FileEventKind; transfer: Transfer; notice: str
@dataclass(frozen=True)
class Record: dir: Direction; at: datetime; id: str; peer: str; text: str; result: str; err: BaseException | None

class Store(Protocol):
    async def load_topics(self) -> list[Topic]: ...
    async def save_topics(self, topics: list[Topic]) -> None: ...
    async def append_record(self, record: Record) -> None: ...

class Code(IntEnum): ...  # one member per localpb.ErrorCode, same numbers, e.g. NOT_FOUND = 3
class PeersError(Exception): ...
class InvalidNameError(PeersError, ValueError): rule: str
class UnavailablePhase(StrEnum): NO_BROKER, UNAVAILABLE, REJECTED, VERSION_MISMATCH
class BrokerUnavailableError(PeersError): phase: UnavailablePhase; detail: str; remedy: str
class BrokerError(PeersError): code: Code | int; reason: str; message: str; broker: str; relay_reason: str
class InvalidArgumentError(BrokerError): ...  # one subclass per code, <CodeName>Error
class VersionMismatchError(BrokerError): unavailable: BrokerUnavailableError | None
class DeliveryUnknownError(BrokerError): broker_answered: bool
```

The contract's names map to Python names as follows; every name not listed maps by changing its case to Python's.

| Go | Python |
|---|---|
| `NewClient(ClientOptions{Program, Logger})` | `Client(program=..., logger=...)` |
| `ConnectorOptions.Target` with `KindUser` | `Client(socket_path=...)`: the selection is skipped and only that socket is dialed, as the user Broker target of [sdk](design-sdk.md), with the same probes, classification and texts |
| `AgentOptions` fields and the handler | keyword arguments of `Client.register` |
| a call's `context.Context` | the call's `timeout` and the calling task's cancellation |
| `OnRegistered`'s context | the task running the awaitable `on_registered` returned, cancelled when its completion ends |
| `Message.From` | `Message.sender` |
| `Error.Message` | `BrokerError.message`; `str(err)` is `<code name>: <message>`, except for a `DeliveryUnknownError` the SDK raises itself |
| `errors.Is(err, ErrNotFound)` | `isinstance(err, NotFoundError)` |
| `*envelope.NameError` | `InvalidNameError`, matching no code's class |
| `*localclient.Unavailable` in `State.Err` | `BrokerUnavailableError` |
| `Record.At` in UTC | an aware `datetime` in UTC |
| `envelope.CheckName` | `peers.check_name` |
| a `Handler` that also implements `FileHandler` | the `file_handler` keyword argument of `Client.register`; without it every offer that passes the policy is declined `not_supported` |
| `Agent.Transfers()` | `Agent.transfers()` |
| `AgentOptions.Session` and its context | the `session` keyword argument of `Client.register`, a callable taking no argument; an awaitable it returns runs as a task, and the task's cancellation when the agent closes is the context's end |
| `SessionReport.DefaultTopics` | none: the session report of a program's agent carries no default topics |
| `Agent.ReportSession` | `Agent.report_session`, raising instead of returning the error |
| `AgentOptions.OnSessionValue` | the `on_session_value` keyword argument |
| `AgentOptions.SessionMemory` | the `session_memory` keyword argument, None for none |
| `Agent.SessionMemory` | the `Agent.session_memory` property, None while the agent holds no memory |
| `SessionReport.StartedAt`, `SessionValue.UpdatedAt` | aware `datetime` values; a naive `started_at` fails check 4 |
| `State.SessionScanInterval` | `State.session_scan_interval`, in seconds |

Rules the Python API adds to the contract:

- `Client.register` must be awaited inside a running event loop; the client binds to that loop, and a later call from another loop raises `RuntimeError`.
- A call whose `timeout` is not positive when its request would be written raises `TimeoutError` with the text `the send was not made: <cause>` or `the listing was not made: <cause>`, sends nothing, and a `send` records `not_sent`.
- A `send` whose task is cancelled after its request was written records `unknown` and re-raises `CancelledError`; a `send` whose deadline passes after its request was written raises `DeliveryUnknownError` with `broker_answered` false, whose `str` is the contract's delivery-unknown text with its cause and no code name.
- `wait_registered` raises `TimeoutError` when its timeout ends while the agent is still connecting.
- A handler may be a coroutine function or a plain function; a plain function runs on the event loop and must not block it.
- `on_state`, `on_membership` and `on_dropped` are plain functions run on the event loop; `on_registered` may return an awaitable, which the SDK runs as a task. That task is cancelled when its completion ends, at the next `registration_complete`, a `not_registered` or the end of the stream; the next `on_registered` call is made only after the previous task has ended, and not at all when its own completion ends first. `on_session_value` is a plain function run on the event loop, like `on_membership`. None of these callbacks may block; an exception they raise is logged at Error and ignored.
- On each `session_value` the SDK converts the value and replaces `Agent.session_memory` when it reads the frame, in arrival order. A task serialized with the agent's topic calls then replaces the topic memory with the value's topics and calls `on_session_value`, then `on_membership`, in arrival order, off the registration stream's event handling; a topic call in flight holds up neither deliveries nor later stream events, and a join or leave in flight cannot overwrite a newer value's topic memory. The callbacks never run after `close` returns. A value whose `updated_at_ms` lies outside the range Python's `datetime` represents is read with `updated_at` clamped to the nearest representable time, and the stream goes on.
- `session` is the one callback that may wait, as the contract allows. It may be a coroutine function: the SDK runs the awaitable it returns as a task right before every registration frame and awaits it as long as it takes, sending no registration frame of the agent meanwhile, while deliveries, topic calls and the other callbacks go on; closing the agent cancels the task and waits for it to end. A plain function runs on the event loop and must not block it. A `session` callback must not close its own agent: `close` cancels the task that runs the callback and waits for it to end, so a callback that awaits `close` on its own agent receives `CancelledError` and the close completes. An `Exception` `session` raises, or a `CancelledError` close did not cause, or a result that is not a `SessionReport` or cannot be converted, is handled as a failed report of [sdk](design-sdk.md) "Session-Bound Agents": no frame is sent, `state.err` is an `InvalidArgumentError` with the contract's text for a failed `Session` and the exception or the generated `TypeError` as its `__cause__` (a failed check keeps the check's text and has no cause), and the SDK tries again after the registration backoff. `SystemExit`, `KeyboardInterrupt` and other `BaseException`s are not caught.
- `report_session` with a report while the agent is not registered drops it and keeps nothing; after `close` has begun the agent counts as not registered. The program reports the change again after the next completion. A report that is not a `SessionReport` raises `TypeError` to the caller.
- A `RegistrationComplete.session_scan_interval` that Go's `Duration.IsValid` rejects (seconds and nanos of opposite signs, `|nanos| >= 1e9`, or `|seconds| > 315576000000`) counts as absent, so `State.session_scan_interval` is `0.0`.
- `register` with `session` and a non-empty `topics`, with `session_memory` and no `session`, or with a `session_memory` that fails check 5 raises `InvalidArgumentError` with the contract's text before anything starts, and calls no store method. A `session_memory` whose `name` is not a `str`, whose `topics` are not `Topic` values or whose `updated_at` is not a `datetime` raises `TypeError` naming the field.
- The package, the Broker and the adapters come from one release. Against a Broker of an earlier release, which ignores the session fields, an agent registered with `session` registers without topics and without an error, and the package neither refuses the registration nor joins topics itself, as [sdk](design-sdk.md) "Session-Bound Agents" states.
- The logger defaults to the `peers` logger, to which the package adds only a `NullHandler`.

The package is unstable: an incompatible change is allowed only in a minor release, is listed in the changelog as breaking for Python programs and is never made in a patch release. The modules whose names begin with `_`, the generated ones included, are not part of the API; `local()` returns a generated type whose shape follows `local.proto`.

### Distribution

The distribution is a pure-Python wheel (`py3-none-any`) and a source distribution, built with hatchling from `sdk/python`, declaring `Requires-Python >=3.11` and the operating systems Linux and macOS. Its runtime dependencies are `PyNaCl`, for the file-transfer engine's X25519 and ChaCha20-Poly1305, which the standard library lacks (HKDF-SHA256 is derived with the standard library's `hmac` and `hashlib`), grpclib at the exact version the SDK was tested with, the protobuf runtime ([REF-protobuf-python](../../../references.md)) within one major version, and `googleapis-common-protos` for the `google.rpc.Status` the error details arrive in. The version is the peers release's version: the source tree holds the placeholder `0.0.0.dev0` in `peers/_version.py`, and the release build writes the release's version there before building; `peers.__version__` reads it.

```
sdk/python/
├── pyproject.toml
├── requirements-dev.txt          # hash-pinned development tools
├── update-requirements-dev.sh    # regenerates requirements-dev.txt
├── src/peers/
│   ├── __init__.py               # the public API above
│   ├── _version.py
│   ├── _client.py  _agent.py  _delivery.py  _topics.py  _store.py
│   ├── _errors.py  _status.py  _types.py  _operations.py  _names.py
│   ├── _unicode_tables.py        # generated from Go's unicode and strconv, committed
│   ├── testing.py                # FakeBroker for programs' tests
│   ├── _localclient/             # selection, account check, Hello and texts; _connection.py is the connection factory and direct-copy socket helpers
│   ├── _localpb/                 # generated from local.proto, committed
│   ├── _transfer/                # the file-transfer engine, with direct copy in _direct.py
│   └── py.typed
└── tests/                        # unit tests, with a fake Local server in grpclib
```

## Dependencies

The SDK depends on the Python standard library (`asyncio` with its subprocess support, `socket` including `sendmsg` and `recvmsg` with `SCM_RIGHTS` for direct copy and the direct-transport handoff, `fcntl`, `struct`, `logging`, `os`, `hashlib`, `hmac`, `pwd`, `ctypes` for the C library calls of the file-transfer engine, `tempfile` for `peers.testing` and the direct-copy socket directory), grpclib, the protobuf runtime, `googleapis-common-protos` and `PyNaCl` ([REF-x25519](../../../references.md), [REF-hkdf](../../../references.md), [REF-chacha20-poly1305](../../../references.md)). The name rule's Unicode tables are generated from the Go toolchain's `unicode` and `strconv` packages and committed in `_unicode_tables.py`; the SDK does not use Python's `unicodedata`. Its code in `_localpb` is generated by protoc through `grpcio-tools` ([REF-grpcio-tools](../../../references.md)) with the `python`, `pyi` and grpclib generators; `grpcio-tools` is a development dependency only. It references no Go package and no package under `internal/`; it shares `pkg/peers/localpb/local.proto` with the Go SDK and the Broker, and the contract with [sdk](design-sdk.md). No Go package references it.

## UML Diagrams

The sequence fixes what happens before grpclib may write a byte on a connection: the SDK connects the socket, checks the answering account, and only then hands the socket to grpclib, which writes the HTTP/2 preface. The same order runs on every reconnection grpclib asks for.

```mermaid
sequenceDiagram
    participant G as grpclib Channel
    participant S as SDK connection factory
    participant B as Broker local socket
    G->>S: create a connection
    S->>B: connect(2) on the selected path
    S->>S: read SO_PEERCRED or LOCAL_PEERCRED
    alt the answering account may serve this socket
        S->>G: the connected socket
        G->>B: HTTP/2 preface, then Hello
    else another account answers
        S->>S: close the socket
        S-->>G: the mismatch error, nothing written
    end
```

## Core Data Structures

The public types are those of the External Interface Contract. The peer credentials and the account lock are read the same way as in Go. On Linux the credentials are `struct ucred`, read with `getsockopt(SOL_SOCKET, SO_PEERCRED)` as three native ints (pid, uid, gid). On macOS they are `struct xucred`, read with `getsockopt` at level 0, the value of `SOL_LOCAL`, and option `LOCAL_PEERCRED`, a 76-byte structure whose `cr_uid` follows the version field; `socket.SOL_LOCAL` is not defined by CPython, and level `SOL_SOCKET` with the same option number returns another option. The account lock is `<runtime directory>/broker.lock`, opened with `O_RDWR | O_NOFOLLOW`, owned by the caller's effective uid, and held when `fcntl.flock(LOCK_EX | LOCK_NB)` fails with `EWOULDBLOCK`; a lock the SDK obtains it releases at once and counts as not held. On macOS the fallback runtime base is the output of `/usr/bin/getconf DARWIN_USER_TEMP_DIR`, run through `asyncio.create_subprocess_exec` within 5 seconds; a successful answer is kept for the process and a failure is asked again at the next selection.

## Core Algorithms and Flows

### Worked Example

Account `u` (uid 1001) on Linux runs a Python program that registers `bot` with the stable identifier string `room-7` and no socket path. Another account (uid 1002) has created `/tmp/peers-1001`, and `u`'s user Broker runs at `/run/user/1001/peers/broker.sock`.

| Step | Event | Connection | Agent state |
|---|---|---|---|
| 1 | `await client.register(name="bot", stable_id="room-7", handler=h)`: the name and the stable identifier pass the local checks; no store; the agent's task starts | none | connecting |
| 2 | Selection: `/tmp/peers-1001` is owned by uid 1002, so the runtime directory is the fallback; both candidates are probed; `/tmp/peers-1001/broker.sock` is missing, `/run/user/1001/peers/broker.sock` answers with uid 1001 | the fallback socket is selected and fixed | connecting |
| 3 | grpclib asks for a connection; the SDK connects, reads `SO_PEERCRED` (uid 1001, this account) and hands the socket over | one HTTP/2 connection, one stream slot used | connecting |
| 4 | `Hello` with version 1 is answered with version 1 within 3 seconds; the SDK opens `RegisterAgent` and sends the registration | same | connecting |
| 5 | `registration_complete{bot [<ref>]@<fp>}` arrives; the restoring round starts with an empty memory | same | registered |
| 6 | The Broker restarts; grpclib's connection is lost; the stream ends without an error detail | the connection is marked dead | connecting, `err` a `BrokerUnavailableError` |
| 7 | After 250 milliseconds the SDK reconnects to the same fallback socket, checks uid 1001 again, says `Hello` and registers the same statement | a new connection | registered, same unique address |

### Opening and Checking a Connection

The SDK subclasses grpclib's `Channel` and replaces the method that creates its connection. The replacement creates an `AF_UNIX` stream socket, connects it to the selected path through the event loop with the socket non-blocking, reads the peer credentials, and refuses the socket unless the effective uid is the caller's or 0; it then passes the connected socket to `loop.create_unix_connection` with grpclib's protocol factory, wrapped so that the SDK sees the protocol's `connection_lost`. `_localclient/_connection.py` is the only module of the SDK that creates sockets or connections: this factory makes and checks every Broker connection, selection probes included, the same module's direct-copy helpers make and check a same-uid peer's listening and client Unix sockets, and `direct_socket_from_fd` wraps the direct-transport socketpair descriptor received by `SCM_RIGHTS`; the module opens no TCP connection. After a version mismatch the SDK keeps the channel and connects again only once `connection_lost` has been called for its connection, which is how it learns that the Broker exited or restarted. The method is a private member of grpclib, so the SDK requires grpclib at one exact version, and the conformance suite and the SDK's unit tests exercise the replacement on every release. The selection probes use the same connect-and-read code with the kind-specific check of [localclient](../design-localclient.md) "Checking the Answering Account" and a 1-second bound, and close the socket afterwards.

Each `Channel` carries one HTTP/2 connection and at most 64 registration streams; the client opens another channel when every open one is full, marks a channel dead when its connection is lost, and closes it after its last stream ends.

The SDK's unit tests check the credential read on macOS, where the conformance suite's host mode reaches only a socket the check accepts; they run on macOS. On a socket the test process answers itself, the test asserts that the uid read equals `os.geteuid()` exactly, not only that the check accepts it, because a `struct xucred` read at a wrong offset gives uid 0, which the check accepts as root; it asserts that `cr_version` equals `XUCRED_VERSION`; and it runs the refusal path with an expected uid the test chooses, which refuses the socket with the contract's text and closes it with nothing written.

### Timeouts, Cancellation and the Deadline Sent to the Broker

A `timeout` becomes one absolute deadline, computed when the call enters and covering the whole call: the wait for the per-agent topic lock and every RPC of it, each RPC sending the remaining time as its `grpc-timeout` header, so the Broker computes its send budget from it as it does from a Go context's deadline ([broker](../design-broker.md) "Sending"). A call given no timeout sends no deadline and starts no timer. Once the Broker has accepted a join or a leave, the SDK's remembering, saving and notification ([sdk](design-sdk.md) store rules) are not bounded by that deadline, so a save that outlasts it does not turn an accepted change into a failure. The bounds of [sdk](design-sdk.md) "Time Bounds" are kept with `asyncio.timeout`, and the waits between attempts with `asyncio.sleep`.

### Dispatching Deliveries on the Event Loop

The dispatcher of a registration is one task that takes the queued deliveries in order. For each it computes the deadline as the loop's monotonic time at arrival plus `time_limit_ms`, reports `NOT_ACCEPTED` with the detail `waited past its time limit` when the deadline has passed, and otherwise runs the handler as a task and waits for it until the deadline. A handler that returns in time has its outcome reported, after `append_record` for `ACCEPTED`; a handler that raises is reported `UNCERTAIN` with the detail `handler panicked`; a handler still running at the deadline is reported `UNCERTAIN` with the detail `time limit reached` and cancelled, and the dispatcher moves to the next delivery without waiting for it. A handler that blocks the event loop cannot be interrupted at its deadline; its report goes out when it returns control.

### Store Calls

Each agent has one store task that runs its store calls one at a time from a queue. A store call enqueued by an operation runs to its end even when the calling task is cancelled, which is how the contract's context without its cancellation is kept: a send cancelled after its request was written still has its record appended. The calls stay one at a time after `close`: a call made once the queue is closed waits on the same lock the store task runs under, so it never runs beside one. For a plain agent, `load_topics` runs inside `register` before the agent starts; for one registered with it, `register` checks `topics` first and calls neither `load_topics` nor `save_topics`, then or later, while `append_record` runs as for any agent (`REQ-sdk-014`).

### Applying the Name Rule

`check_name` gives the verdict Go's `envelope.CheckName` gives for the same bytes. The name is first encoded as UTF-8 with each lone surrogate replaced by U+FFFD, as Node's `TextEncoder` encodes such a string and Go's JSON decoder reads it in the name vectors; the rules of [envelope](../design-envelope.md) then apply in their order to those code points, the 128-byte bound counts those bytes, and those bytes are what the SDK sends. Every character class comes from the generated tables, not from Python's string methods or `unicodedata`: a control or format character is one in Go's `Cc` or `Cf` table; whitespace is what `unicode.IsSpace` accepts, not `str.isspace`; an uppercase letter is a code point `unicode.ToLower` changes, applied one code point at a time; a readable character is one `strconv.IsPrint` accepts. The tables carry the Unicode version of the Go toolchain that builds the Broker, so no name gets a different verdict from the SDK and from the Broker. The stable identifier string is encoded the same way before its check. The conformance suite's name vectors fix the result, including lone surrogates and multibyte names of exactly 128 and 129 bytes.

### Generating the Local Interface Code

`make gen` runs protoc from `grpcio-tools` on `pkg/peers/localpb/local.proto` with the `python`, `pyi` and grpclib generators into `sdk/python/src/peers/_localpb/`, and rewrites the generated module's import of its messages to a package-relative import so no top-level module named `local_pb2` is installed. The output is committed; `make gen-check` regenerates it and fails on a difference. The same target writes `_unicode_tables.py` from the Go toolchain's tables.

### Building and Publishing

A release builds the wheel and the source distribution from the tagged commit with the release's version written into `_version.py`. The source distribution holds the package source and metadata only. The release checks that no file in either contains the string `PEERS_TEST_`, installs the wheel on Linux and macOS and runs the conformance suite's scenarios against a Broker built from the same commit, creates the GitHub release as a draft, uploads both distributions to the Python Package Index through trusted publishing ([REF-pypi-trusted-publishing](../../../references.md)), and publishes the draft last, so the release stays a draft until the registries have the packages. An upload of a version that already exists is skipped, so the publishing job can run again. A prerelease tag builds and publishes no Python SDK, and its draft is published without a registry upload.

## Error and Failure Semantics

A Broker refusal arrives as a gRPC status whose `grpc-status-details-bin` trailer holds a `google.rpc.Status` with the Broker's `ErrorDetail` ([REF-grpc-error-model](../../../references.md)); the SDK raises the `BrokerError` subclass of its code, and a code it does not know as `BrokerError` with the number. A failure without an `ErrorDetail` is raised as grpclib raised it, except where the contract maps it: in `send`, gRPC codes `UNAVAILABLE`, `UNKNOWN`, `DEADLINE_EXCEEDED` and `CANCELLED`, and a connection lost after the request was written, raise `DeliveryUnknownError` with `broker_answered` false, whose `str` is the contract's delivery-unknown text, cause included, with no code name before it; a `delivery_unknown` refusal the Broker answers is a `DeliveryUnknownError` with `broker_answered` true and the `str` of every `BrokerError`. A `RegisterAgent` answered `UNIMPLEMENTED` becomes the contract's version mismatch.

`State.err` holds a `BrokerUnavailableError` while the Broker cannot be reached, a `BrokerError` for a refusal or while the Broker runs with diagnostics only, and a `VersionMismatchError` for a mismatch, whose `unavailable` holds the connector's `BrokerUnavailableError` when the mismatch came from `Hello`. `str` of a `BrokerUnavailableError` is its detail followed, when there is a remedy, by `. To fix it, ` and the remedy, as in Go.

## Concurrency and Transaction Boundaries

A client and its agents run on one event loop and are not thread-safe; a thread other than the loop's reaches them through `asyncio.run_coroutine_threadsafe`. The contract's serializations hold on the loop: the deliveries of one registration go to the handler one at a time, the topic calls of one agent, the restoring round included, hold one `asyncio.Lock`, and the store calls of one agent run on its store task one at a time. `on_membership` and `on_dropped` run while the topic lock is held, so they must not call `join`, `join_if`, `leave` or `leave_joined`. `close` waits for the agent's tasks to end, the handler in progress included, at most until that delivery's deadline. When the event loop shuts down with agents still open, their tasks are cancelled, their connections close, and the Broker removes the agents (`REQ-sdk-011`).

## Extension Points

### Testing Support

`peers.testing` offers `FakeBroker`, an async context manager that serves the local interface with grpclib's server on a Unix socket in a temporary directory short enough for a socket path, which it creates on entry and removes on exit; a test passes its `socket_path` to `Client`. It answers `Hello` with the SDK's protocol version; `next_agent()` returns each `RegisterAgent` stream in arrival order as a `FakeAgentConn`, on which the test reads upstream frames with `recv()` and answers with `complete`, `not_registered`, `changed`, `deliver`, `refuse`, `refuse_and_reset` and `end`, and sends the response headers before any event with `open_downstream`; `complete` takes a keyword `sender_field`; when it is empty, the event carries `<address>#` followed by the first 12 hexadecimal digits of the digest the default unique address uses, and the connection records the value sent as `sender_field`; `changed` updates `sender_field` from a non-empty `agent_sender_field`; `refuse_and_reset` reproduces the two shapes a Go gRPC server produces when it aborts a refused stream: before the response headers, a trailers-only status followed by a stream reset, and after `open_downstream`, the status in trailers followed by `RST_STREAM(NO_ERROR)`; each unary call is answered by a handler the test sets, recorded in order in `calls`, where each `Call` records the method, the request and its `timeout` field, the remaining deadline in seconds when the request arrived or None when the caller gave none; `stop()` ends every stream and stops listening, and only `restart()` serves again on the same path. For session-bound agents, `complete` also takes a keyword `session_scan_interval` in seconds, the connection records each session report a `Registration` or `session_report` frame carries in `session_reports`, memory included, and `session_value(value)` sends a `SessionValue` the test supplies; the fake keeps no session entry. It runs in the test's own process, so the account check accepts it. It is part of the package's unstable API and imports grpclib's server only when it is imported. The fake serves every unary call of the local interface, `ExportCard` and `AddPeer` included; a call other than `Hello` whose handler the test does not set answers `Unimplemented`, and `Hello` without a handler answers the SDK's protocol version.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Selection, account check, connection and `Hello` | Implemented | `sdk/python/src/peers/_localclient/_connector.py` `Connector.connect`; `sdk/python/src/peers/_localclient/_connection.py` `CheckedChannel`; `sdk/python/src/peers/_localclient/_selection.py` `select_target` |
| Registration, re-registration and backoff | Implemented | `sdk/python/src/peers/_agent.py` `Agent._run` |
| Delivery dispatch and reports | Implemented | `sdk/python/src/peers/_delivery.py` `Dispatcher` |
| Topic memory and restoration | Implemented | `sdk/python/src/peers/_topics.py` `TopicMemory` |
| Typed operations, errors and the store | Implemented | `sdk/python/src/peers/_operations.py` `send`; `sdk/python/src/peers/_errors.py` `map_broker_error`; `sdk/python/src/peers/_store.py` `StoreQueue` |
| Name rule and its generated tables | Implemented | `sdk/python/src/peers/_names.py` `check_name`; `sdk/python/src/peers/_unicode_tables.py` |
| Generated code and `make gen-check` | Implemented | `sdk/python/src/peers/_localpb/`; `Makefile` `_gen-python` |
| `peers.testing` | Implemented | `sdk/python/src/peers/testing.py` `FakeBroker` |
| Session-bound agents: `session`, `report_session`, the local checks, the memory with `session_memory` in and out, `on_session_value`, `State.session_scan_interval`, the store rules and the session support of `peers.testing` | Implemented | `sdk/python/src/peers/_session.py` `check_report`, `check_memory_types`, `report_message`, `value_from_message`, `scan_interval`; `sdk/python/src/peers/_agent.py` `Agent._build_session_report`, `Agent._serve`, `Agent._handle_session_value`, `Agent._apply_session_value`, `Agent.report_session`; `sdk/python/src/peers/_client.py` `Client.register`; `sdk/python/src/peers/_topics.py` `TopicMemory.replace`; `sdk/python/src/peers/testing.py` `FakeAgentConn.session_reports`, `complete`, `session_value` |
| Distribution and publishing | Implemented | `sdk/python/pyproject.toml`; `.github/workflows/release.yml` `sdk-python-build`, `sdk-verify`, `publish-pypi`, `publish-release` |
| File-transfer file-system layer: sending checks, hashing, never-send list, offer check, receiving directory, quota, part files and publication | Implemented | `sdk/python/src/peers/_transfer/_source.py` `open_source`; `_offercheck.py` `check_offer`; `_recvdir.py` `open_receive_dir`; `_quota.py`; `_part.py` `Part` |
| File-transfer API, inline delivery, lifetimes, notices and the file support of `peers.testing` | Implemented | `sdk/python/src/peers/_agent.py` `Agent.send_file`, `accept_file`, `decline_file`, `cancel_transfer`, `transfers`; `sdk/python/src/peers/_transfer/_engine.py`; `sdk/python/src/peers/_transfer/_notice.py`; `sdk/python/src/peers/testing.py` `route_file_messages` |
| File-transfer engine and API at parity with the Go SDK | Implemented | `sdk/python/src/peers/_transfer/_channel.py`; `_records.py`; `_seal.py`; `_direct.py`; `sdk/python/src/peers/testing.py` `transfer_splice` |
| Same-uid direct copy, its private Unix socket and sealed fallback | Implemented | `sdk/python/src/peers/_localclient/_connection.py` `create_direct_listener`, `new_direct_socket`, `connect_direct`; `sdk/python/src/peers/_transfer/_direct.py` `start_receiver`, `_receiver_loop`, `verify_source`, `_receiver_copy`, `_publish`, `start_sender`, `_sender`, `_fallback`; `_engine.py`, `_channel.py`, `_source.py` `direct_source_message` |
| Direct transport over a Broker-brokered socketpair and its fallback | Implemented | `sdk/python/src/peers/_localclient/_connection.py` `direct_socket_from_fd`; `sdk/python/src/peers/_transfer/_direct.py` `send_handoff_hello`, `recv_handoff_grant`; `sdk/python/src/peers/_transfer/_channel.py` `Conn` direct socket transport, `open_stream`, control monitor, progress and resume; `sdk/python/tests/_transfer/test__channel.py`, `test__direct.py` |
| Fake handlers for `ExportCard`, `AddPeer` and `Redial` | Implemented | `sdk/python/src/peers/testing.py` `Handlers.export_card`, `Handlers.add_peer`, `Handlers.redial`, `UNARY_METHODS`, `_METHOD_TYPES` |
