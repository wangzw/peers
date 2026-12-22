"""A fake Local server for a program's own tests.

:class:`FakeBroker` serves the local interface on a Unix socket in a short
temporary directory. A test passes :attr:`FakeBroker.socket_path` to the client,
registers agents with :meth:`FakeBroker.next_agent`, answers them frame by
frame, and sets a handler for each unary call it wants answered. The server runs
in the test's own process, so the account check accepts it.

The module is part of the package's unstable API and is not imported by
``peers``'s entry point; grpclib's server is imported only when this module is.
"""

from __future__ import annotations

import asyncio
import collections
import hashlib
import os
import shutil
import tempfile
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, cast

from google.protobuf.duration_pb2 import Duration
from grpclib.const import Cardinality, Handler, Status
from grpclib.encoding.proto import ProtoStatusDetailsCodec
from grpclib.exceptions import GRPCError, StreamTerminatedError
from grpclib.metadata import encode_bin_value, encode_grpc_message
from grpclib.protocol import H2Protocol
from grpclib.server import Server, Stream
from h2.errors import ErrorCodes

from ._localclient import PROTOCOL_VERSION
from ._localpb import local_pb2

if TYPE_CHECKING:
    from grpclib._typing import IServable

# The longest Unix socket path that binds on both Linux and macOS, and the
# longest file name a test may join to the socket directory.
MAX_SOCKET_PATH = 103
MAX_SOCKET_NAME = 24
MAX_SOCKET_DIR_LEN = MAX_SOCKET_PATH - 1 - MAX_SOCKET_NAME

UNARY_METHODS = (
    "Hello",
    "ListAgents",
    "Send",
    "JoinTopic",
    "LeaveTopic",
    "ListTopics",
    "ListBrokers",
    "Connect",
    "Redial",
    "Disconnect",
    "CreatePairingKey",
    "ExportCard",
    "AddPeer",
    "GetConfig",
    "SetConfig",
    "Status",
    "UpdateStatus",
    "GetFilePolicy",
    "ReportFileEvent",
    "ReportFileProgress",
)

_GRPC_STATUS: dict[int, Status] = {
    local_pb2.ERROR_CODE_INVALID_ARGUMENT: Status.INVALID_ARGUMENT,
    local_pb2.ERROR_CODE_TOO_LARGE: Status.INVALID_ARGUMENT,
    local_pb2.ERROR_CODE_NOT_FOUND: Status.NOT_FOUND,
    local_pb2.ERROR_CODE_AMBIGUOUS: Status.FAILED_PRECONDITION,
    local_pb2.ERROR_CODE_NOT_VISIBLE: Status.FAILED_PRECONDITION,
    local_pb2.ERROR_CODE_NOT_REGISTERED: Status.FAILED_PRECONDITION,
    local_pb2.ERROR_CODE_VERSION_MISMATCH: Status.FAILED_PRECONDITION,
    local_pb2.ERROR_CODE_PAIRING_REJECTED: Status.FAILED_PRECONDITION,
    local_pb2.ERROR_CODE_BROKER_OFFLINE: Status.FAILED_PRECONDITION,
    local_pb2.ERROR_CODE_BROKER_DEGRADED: Status.FAILED_PRECONDITION,
    local_pb2.ERROR_CODE_PERMISSION_DENIED: Status.PERMISSION_DENIED,
    local_pb2.ERROR_CODE_PEER_UNREACHABLE: Status.UNAVAILABLE,
    local_pb2.ERROR_CODE_INBOX_UNWRITABLE: Status.UNAVAILABLE,
    local_pb2.ERROR_CODE_RELAY_FAILED: Status.UNAVAILABLE,
    local_pb2.ERROR_CODE_DELIVERY_UNKNOWN: Status.UNKNOWN,
    local_pb2.ERROR_CODE_QUOTA_EXCEEDED: Status.RESOURCE_EXHAUSTED,
    local_pb2.ERROR_CODE_INTERNAL: Status.INTERNAL,
    local_pb2.ERROR_CODE_CONNECTION_LOST: Status.UNAVAILABLE,
    local_pb2.ERROR_CODE_REFUSED: Status.FAILED_PRECONDITION,
    local_pb2.ERROR_CODE_BUSY: Status.RESOURCE_EXHAUSTED,
}


def broker_refusal(code: int, message: str) -> GRPCError:
    """The refusal a handler raises for a Broker error code.

    The gRPC status is the one Go's ``Error.GRPCStatus`` gives that code, and the
    error carries exactly one decoded ``ErrorDetail``.
    """
    status = _GRPC_STATUS.get(code, Status.INTERNAL)
    detail = local_pb2.ErrorDetail(
        code=cast("local_pb2.ErrorCode", code), message=message
    )
    return GRPCError(status, message, [detail])


def unimplemented(method: str) -> GRPCError:
    """The error an unset method answers."""
    return GRPCError(Status.UNIMPLEMENTED, f"peerstest: {method} not implemented")


DEFAULT_TIME_LIMIT_MS = 30_000

# The files.no_write_dirs default of design-config.md.
DEFAULT_NO_WRITE_DIRS = (
    "/etc",
    "/usr",
    "/bin",
    "/sbin",
    "/lib",
    "/lib32",
    "/lib64",
    "/boot",
    "/System",
    "/Library",
    "/private/etc",
    "~/.ssh",
    "~/.gnupg",
    "~/.aws",
    "~/.config",
    "~/.local",
    "~/.bashrc.d",
    "~/.zshrc.d",
    "~/.ipython",
    "~/.mozilla",
    "~/.vscode",
    "~/.cursor",
    "~/.peers",
    "~/.claude",
    "~/.codex",
    "~/Library/LaunchAgents",
    ".git",
    ".claude",
    ".github",
    "site-packages",
)

# The files.never_send default of design-config.md.
DEFAULT_NEVER_SEND = (
    "/proc",
    "/sys",
    "/dev",
    "~/.ssh",
    "~/.gnupg",
    "~/.aws",
    "~/.azure",
    "~/.kube",
    "~/.docker/config.json",
    "~/.config/gcloud",
    "~/.config/gh",
    "~/.config/op",
    "~/.netrc",
    "~/.git-credentials",
    "~/.npmrc",
    "~/.pypirc",
    "~/.cargo/credentials.toml",
    "~/.password-store",
    "~/.local/share/keyrings",
    "~/.peers",
    "~/.claude/.credentials.json",
    "~/.codex/auth.json",
    "/etc/peers",
    "/var/lib/peers",
    "/etc/shadow",
    "/etc/ssh",
)


def default_file_policy() -> local_pb2.FilePolicy:
    """The ``files.*`` defaults of design-config.md."""
    return local_pb2.FilePolicy(
        receive_dir="",
        receive_quota_mib=10240,
        min_free_mib=1024,
        no_write_dirs=list(DEFAULT_NO_WRITE_DIRS),
        never_send=list(DEFAULT_NEVER_SEND),
        offer_lifetime=Duration(seconds=1800),
        resume_window=Duration(seconds=300),
        stall_timeout=Duration(seconds=120),
    )


def file_policy_answer(
    policy: local_pb2.FilePolicy,
) -> Callable[[local_pb2.FilePolicyRequest], Awaitable[local_pb2.FilePolicy]]:
    """A ``Handlers.get_file_policy`` answer that returns *policy*."""

    async def answer(request: local_pb2.FilePolicyRequest) -> local_pb2.FilePolicy:
        return policy

    return answer


def route_file_messages(
    broker: FakeBroker,
    *,
    sender_allowed: bool = True,
    keep_local_direct_copy: bool = False,
) -> Callable[[local_pb2.SendRequest], Awaitable[local_pb2.SendResponse]]:
    """A ``Handlers.send`` answer that delivers file messages to fake agents.

    It follows the Broker's rules for the parts a program's tests depend on: a
    message id must be a canonical UUID and is deduplicated per sending agent
    with its stored answer; an offer id is held once and only by the message
    that first carried it; an accept, decline, content or result must come from
    the side and in the state its kind allows, and an accept moves the entry to
    ``accepted`` as the Broker does when it starts handing it on.  ``sender_allowed``
    fills the offer's delivery only.  Unless ``keep_local_direct_copy`` is true,
    an accept's local-only direct-copy block is stripped before delivery, as a
    Broker does for ineligible parties.
    """
    offers: dict[str, _FileOfferEntry] = {}
    dedupe: dict[tuple[str, str], object] = {}

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if not request.HasField("file"):
            return local_pb2.SendResponse()
        message_id = request.message_id
        if message_id and not _canonical_uuid(message_id):
            raise broker_refusal(
                local_pb2.ERROR_CODE_INVALID_ARGUMENT,
                "the message id is not a canonical UUID",
            )
        key = (request.agent_id, message_id) if message_id else None
        if key is not None and key in dedupe:
            stored = dedupe[key]
            if isinstance(stored, GRPCError):
                raise stored
            return cast("local_pb2.SendResponse", stored)
        try:
            response = await _route_one(
                broker,
                request,
                offers,
                sender_allowed=sender_allowed,
                keep_local_direct_copy=keep_local_direct_copy,
            )
        except GRPCError as exc:
            if key is not None:
                dedupe[key] = exc
            raise
        if key is not None:
            dedupe[key] = response
        return response

    return send


@dataclass
class _TransferStream:
    """One ``Transfer`` stream the splice holds."""

    stream: Stream[local_pb2.TransferUp, local_pb2.TransferDown]
    agent_id: str
    paired: asyncio.Event = field(default_factory=asyncio.Event)
    done: asyncio.Event = field(default_factory=asyncio.Event)
    peer: _TransferStream | None = None


class Splice:
    """A ``Handlers.transfer`` handler that joins two agents' streams of one offer.

    The first stream of an offer id waits for a stream of the same offer id
    from another agent.  Both then receive ``TransferOpened`` with
    ``TRANSFER_PATH_LOCAL``, and every record frame is copied to the other
    stream until either stream ends.  A stream whose peer ended is closed with
    ``connection_lost``; no side waits on a peer that is gone.

    ``waiting`` is the streams no peer has joined yet, which a test reads to
    tell when a cancelled stream has left it.
    """

    def __init__(self) -> None:
        self.waiting: dict[str, list[_TransferStream]] = {}

    async def __call__(
        self, stream: Stream[local_pb2.TransferUp, local_pb2.TransferDown]
    ) -> None:
        waiting = self.waiting
        first = await stream.recv_message()
        if first is None or first.WhichOneof("msg") != "open":
            return
        offer_id = first.open.offer_id
        mine = _TransferStream(stream, first.open.agent_id)
        try:
            peer = _take_waiting(waiting, offer_id, mine)
            if peer is None:
                waiting.setdefault(offer_id, []).append(mine)
                try:
                    await mine.paired.wait()
                except asyncio.CancelledError:
                    _drop_waiting(waiting, offer_id, mine)
                    raise
            else:
                mine.peer = peer
                peer.peer = mine
                opened = local_pb2.TransferDown(
                    opened=local_pb2.TransferOpened(path=local_pb2.TRANSFER_PATH_LOCAL)
                )
                try:
                    await peer.stream.send_message(opened)
                    await mine.stream.send_message(opened)
                except Exception:
                    try:
                        await _end_connection_lost(mine.stream)
                    except Exception:
                        pass
                    return
                finally:
                    peer.paired.set()
                    mine.paired.set()
            if mine.peer is not None:
                await _pump_until_end(mine, mine.peer)
        finally:
            mine.done.set()
            if mine.peer is not None:
                mine.peer.paired.set()


def transfer_splice() -> Splice:
    """A ``Handlers.transfer`` handler that joins two agents' streams of one offer."""
    return Splice()


async def _end_connection_lost(
    stream: Stream[local_pb2.TransferUp, local_pb2.TransferDown],
) -> None:
    """End a Transfer stream with UNAVAILABLE and a connection_lost ErrorDetail.

    The trailers are sent on the raw stream rather than through grpclib's
    ``send_trailing_metadata``, which resets a stream whose client side is still
    open after a non-OK status; the reset hides the status and its ErrorDetail
    from the client.
    """
    detail = local_pb2.ErrorDetail(
        code=local_pb2.ERROR_CODE_CONNECTION_LOST, message="connection_lost"
    )
    headers: list[tuple[str, str]] = []
    raw = stream._stream
    if not stream._send_initial_metadata_done:
        headers.append((":status", "200"))
        headers.append(("content-type", "application/grpc+proto"))
    headers.append(("grpc-status", str(Status.UNAVAILABLE.value)))
    headers.append(("grpc-message", encode_grpc_message("connection_lost")))
    codec = ProtoStatusDetailsCodec()
    encoded = codec.encode(Status.UNAVAILABLE, "connection_lost", [detail])
    headers.append(
        ("grpc-status-details-bin", encode_bin_value(encoded).decode("ascii"))
    )
    await raw.send_headers(headers, end_stream=True)
    stream._send_trailing_metadata_done = True


def _drop_waiting(
    waiting: dict[str, list[_TransferStream]],
    offer_id: str,
    mine: _TransferStream,
) -> None:
    """Forget a waiting stream whose client cancelled it."""
    candidates = waiting.get(offer_id)
    if not candidates or mine not in candidates:
        return
    candidates.remove(mine)
    if not candidates:
        waiting.pop(offer_id)


def _take_waiting(
    waiting: dict[str, list[_TransferStream]],
    offer_id: str,
    mine: _TransferStream,
) -> _TransferStream | None:
    """Remove and return a waiting stream of *offer_id* from another agent."""
    for candidate in waiting.get(offer_id, []):
        if candidate.agent_id != mine.agent_id:
            waiting[offer_id].remove(candidate)
            if not waiting[offer_id]:
                waiting.pop(offer_id)
            return candidate
    return None


async def _pump_until_end(mine: _TransferStream, peer: _TransferStream) -> None:
    """Copy *mine*'s records to *peer* until either stream ends."""
    pump = asyncio.create_task(_pump(mine.stream, peer.stream))
    ended = asyncio.create_task(peer.done.wait())
    try:
        done, _ = await asyncio.wait({pump, ended}, return_when=asyncio.FIRST_COMPLETED)
        if ended in done:
            if pump not in done:
                try:
                    await _end_connection_lost(mine.stream)
                except Exception:
                    pass
            return
    except Exception:
        try:
            await _end_connection_lost(mine.stream)
        except Exception:
            pass
    finally:
        # A cancelled handler must not wait on the pump's own cancellation.
        for task in (pump, ended):
            task.cancel()
            task.add_done_callback(_discard_outcome)


async def _pump(
    source: Stream[local_pb2.TransferUp, local_pb2.TransferDown],
    target: Stream[local_pb2.TransferUp, local_pb2.TransferDown],
) -> None:
    async for message in source:
        if message.WhichOneof("msg") != "record":
            continue
        await target.send_message(local_pb2.TransferDown(record=message.record))


@dataclass
class _FileOfferEntry:
    """One offer the fake route holds, by offer id."""

    sender_id: str
    receiver_id: str
    message_id: str
    state: str
    direct_copy: bool = False


def _canonical_uuid(value: str) -> bool:
    try:
        return str(uuid.UUID(value)) == value
    except ValueError:
        return False


def _result_side_allowed(
    outcome: str,
    reason: str,
    sender_side: bool,
    receiver_side: bool,
    *,
    direct_copy: bool = False,
) -> bool:
    """Whether the Sent-by table lets this side send the result."""
    if outcome == "completed":
        return receiver_side
    if outcome == "failed":
        if reason == "source_changed":
            return sender_side or (direct_copy and receiver_side)
        if reason in (
            "token_rejected",
            "size_mismatch",
            "checksum_mismatch",
            "write_failed",
            "no_space",
        ):
            return receiver_side
    # connection_lost, protocol_error, expired and cancelled come from either side.
    return sender_side or receiver_side


def _result_state_allowed(state: str, outcome: str) -> bool:
    """Whether a result may end an entry in *state*."""
    if state in ("accepted", "transferring"):
        return True
    # The Sent-by table lets either side end a pending offer as cancelled or
    # expired; the Broker drops an accept for a non-offered entry, not a result.
    return state == "offered" and outcome in ("cancelled", "expired")


def _file_kind(message: local_pb2.FileMessage) -> str:
    for kind in ("offer", "accept", "decline", "content", "result"):
        if message.HasField(kind):
            return kind
    return ""


async def _route_one(
    broker: FakeBroker,
    request: local_pb2.SendRequest,
    offers: dict[str, _FileOfferEntry],
    *,
    sender_allowed: bool,
    keep_local_direct_copy: bool,
) -> local_pb2.SendResponse:
    message = request.file
    offer_id = message.offer_id
    if not _canonical_uuid(offer_id):
        raise broker_refusal(
            local_pb2.ERROR_CODE_INVALID_ARGUMENT,
            "the offer id is not a canonical UUID",
        )
    source = broker._find_agent(agent_id=request.agent_id)
    kind = _file_kind(message)
    if kind == "offer":
        target = broker._find_agent(address=request.to_address)
        if target is None:
            raise broker_refusal(
                local_pb2.ERROR_CODE_NOT_FOUND, f"no agent at {request.to_address}"
            )
        if source is None:
            raise broker_refusal(
                local_pb2.ERROR_CODE_NOT_REGISTERED,
                "the sending agent is not registered",
            )
        if offer_id in offers:
            raise broker_refusal(
                local_pb2.ERROR_CODE_INVALID_ARGUMENT,
                "the offer id is already held",
            )
        offers[offer_id] = _FileOfferEntry(
            sender_id=source.agent_id,
            receiver_id=target.agent_id,
            message_id=request.message_id,
            state="offered",
        )
        await _deliver_file(target, source, request, allowed=sender_allowed)
        return local_pb2.SendResponse()
    entry = offers.get(offer_id)
    if entry is None:
        raise broker_refusal(
            local_pb2.ERROR_CODE_INVALID_ARGUMENT, "the offer is not held"
        )
    sender_side = request.agent_id == entry.sender_id
    receiver_side = request.agent_id == entry.receiver_id
    if kind in ("accept", "decline") and not receiver_side:
        raise broker_refusal(
            local_pb2.ERROR_CODE_INVALID_ARGUMENT,
            "the message comes from the wrong side",
        )
    if kind == "content" and not sender_side:
        raise broker_refusal(
            local_pb2.ERROR_CODE_INVALID_ARGUMENT,
            "the message comes from the wrong side",
        )
    if kind == "result" and not _result_side_allowed(
        message.result.outcome,
        message.result.reason,
        sender_side,
        receiver_side,
        direct_copy=entry.direct_copy,
    ):
        raise broker_refusal(
            local_pb2.ERROR_CODE_INVALID_ARGUMENT,
            "the message comes from the wrong side",
        )
    if kind in ("accept", "decline") and entry.state != "offered":
        raise broker_refusal(
            local_pb2.ERROR_CODE_INVALID_ARGUMENT,
            "the answer is not for an offered entry",
        )
    if kind == "content" and entry.state not in ("accepted", "transferring"):
        raise broker_refusal(
            local_pb2.ERROR_CODE_INVALID_ARGUMENT,
            "the answer is not for an accepted entry",
        )
    if kind == "result" and not _result_state_allowed(
        entry.state, message.result.outcome
    ):
        raise broker_refusal(
            local_pb2.ERROR_CODE_INVALID_ARGUMENT,
            "the answer is not for an accepted entry",
        )
    if kind == "content":
        target = broker._find_agent(agent_id=entry.receiver_id)
    elif kind == "result" and sender_side:
        target = broker._find_agent(agent_id=entry.receiver_id)
    else:
        target = broker._find_agent(agent_id=entry.sender_id)
    if target is None:
        raise broker_refusal(local_pb2.ERROR_CODE_NOT_FOUND, "the other agent is gone")
    previous = entry.state
    previous_direct = entry.direct_copy
    deliver_file: local_pb2.FileMessage = message
    if kind == "accept":
        entry.state = "accepted"
        if message.accept.HasField("local_direct_copy"):
            if keep_local_direct_copy:
                entry.direct_copy = True
            else:
                deliver_file = local_pb2.FileMessage()
                deliver_file.CopyFrom(message)
                deliver_file.accept.ClearField("local_direct_copy")
    elif kind == "decline":
        entry.state = "declined"
    elif kind == "content":
        entry.state = "transferring"
    elif kind == "result":
        entry.state = message.result.outcome
    try:
        await _deliver_file(
            target,
            source,
            request,
            allowed=False,
            file_message=deliver_file,
        )
    except BaseException:
        entry.state = previous
        entry.direct_copy = previous_direct
        raise
    return local_pb2.SendResponse()


async def _deliver_file(
    target: FakeAgentConn,
    source: FakeAgentConn | None,
    request: local_pb2.SendRequest,
    *,
    allowed: bool,
    file_message: local_pb2.FileMessage | None = None,
) -> None:
    delivery = local_pb2.Delivery(
        delivery_id=target.next_delivery_id(),
        message_id=request.message_id or str(uuid.uuid4()),
        sender=source.address if source is not None else "",
        sender_unique_address=source.unique_address if source is not None else "",
        text=request.message,
        time_limit_ms=DEFAULT_TIME_LIMIT_MS,
        file=request.file if file_message is None else file_message,
        sender_allowed=allowed,
    )
    await target.deliver(delivery)


def _default_unique_address(address: str) -> str:
    """A well-formed unique address for *address* when a test names none."""
    name = address.split("@", 1)[0] or "agent"
    fingerprint = hashlib.sha256(address.encode("utf-8")).hexdigest()
    return f"{name} [0]@{fingerprint}"


def _default_sender_field(address: str) -> str:
    """A well-formed sender field for *address* when a test names none."""
    fingerprint = hashlib.sha256(address.encode("utf-8")).hexdigest()
    return f"{address}#{fingerprint[:12]}"


def _duration_from_seconds(seconds: float) -> Duration:
    whole = int(seconds)
    nanos = round((seconds - whole) * 1_000_000_000)
    if nanos >= 1_000_000_000:
        whole += 1
        nanos -= 1_000_000_000
    elif nanos <= -1_000_000_000:
        whole -= 1
        nanos += 1_000_000_000
    return Duration(seconds=whole, nanos=nanos)


def _socket_dir(base: str) -> str:
    directory = tempfile.mkdtemp(prefix="peerstest-", dir=base)
    directory = os.path.abspath(directory)
    if len(directory) > MAX_SOCKET_DIR_LEN:
        shutil.rmtree(directory)
        raise OSError(
            f"temporary directory {directory} is {len(directory)} bytes, over the "
            f"{MAX_SOCKET_DIR_LEN}-byte limit"
        )
    os.chmod(directory, 0o700)
    return directory


def socket_dir() -> str:
    """A private directory short enough for a Unix socket path.

    It is created under the system temporary directory, or under ``/tmp`` when
    that path is too long for a 24-byte socket name within 103 bytes.
    """
    system = tempfile.gettempdir()
    try:
        return _socket_dir(system)
    except OSError as first:
        try:
            return _socket_dir("/tmp")
        except OSError as second:
            raise OSError(
                f"no temporary directory fits a Unix socket path: {system}: {first}; "
                f"/tmp: {second}"
            ) from second


def _discard_outcome(task: asyncio.Future[Any]) -> None:
    """Retrieve a task's exception so it is not reported as unhandled."""
    if not task.cancelled():
        task.exception()


@dataclass(frozen=True)
class Call:
    """One recorded request, in arrival order.

    ``timeout`` is the request's remaining deadline in seconds when it arrived,
    or None when the caller gave none.
    """

    method: str
    request: Any
    timeout: float | None = None


@dataclass
class Handlers:
    """Optional per-RPC behaviour; an unset method answers UNIMPLEMENTED.

    ``hello`` answers the SDK's protocol version when unset. A handler is an
    async callable that takes the request and returns the response, raising
    :func:`broker_refusal` to refuse; ``audit`` takes the request and a server
    stream and writes ``AuditEvent`` frames; ``transfer`` takes the server
    stream.
    """

    hello: (
        Callable[[local_pb2.HelloRequest], Awaitable[local_pb2.HelloResponse]] | None
    ) = None
    list_agents: (
        Callable[[local_pb2.ListAgentsRequest], Awaitable[local_pb2.ListAgentsResponse]]
        | None
    ) = None
    send: (
        Callable[[local_pb2.SendRequest], Awaitable[local_pb2.SendResponse]] | None
    ) = None
    join_topic: (
        Callable[[local_pb2.JoinTopicRequest], Awaitable[local_pb2.JoinTopicResponse]]
        | None
    ) = None
    leave_topic: (
        Callable[[local_pb2.LeaveTopicRequest], Awaitable[local_pb2.LeaveTopicResponse]]
        | None
    ) = None
    list_topics: (
        Callable[[local_pb2.ListTopicsRequest], Awaitable[local_pb2.ListTopicsResponse]]
        | None
    ) = None
    list_brokers: (
        Callable[
            [local_pb2.ListBrokersRequest], Awaitable[local_pb2.ListBrokersResponse]
        ]
        | None
    ) = None
    connect: (
        Callable[[local_pb2.ConnectRequest], Awaitable[local_pb2.ConnectResponse]]
        | None
    ) = None
    redial: (
        Callable[[local_pb2.RedialRequest], Awaitable[local_pb2.RedialResponse]] | None
    ) = None
    disconnect: (
        Callable[[local_pb2.DisconnectRequest], Awaitable[local_pb2.DisconnectResponse]]
        | None
    ) = None
    create_pairing_key: (
        Callable[
            [local_pb2.CreatePairingKeyRequest],
            Awaitable[local_pb2.CreatePairingKeyResponse],
        ]
        | None
    ) = None
    export_card: (
        Callable[[local_pb2.ExportCardRequest], Awaitable[local_pb2.ExportCardResponse]]
        | None
    ) = None
    add_peer: (
        Callable[[local_pb2.AddPeerRequest], Awaitable[local_pb2.AddPeerResponse]]
        | None
    ) = None
    get_config: (
        Callable[[local_pb2.GetConfigRequest], Awaitable[local_pb2.GetConfigResponse]]
        | None
    ) = None
    set_config: (
        Callable[[local_pb2.SetConfigRequest], Awaitable[local_pb2.SetConfigResponse]]
        | None
    ) = None
    status: (
        Callable[[local_pb2.StatusRequest], Awaitable[local_pb2.StatusResponse]] | None
    ) = None
    update_status: (
        Callable[
            [local_pb2.UpdateStatusRequest], Awaitable[local_pb2.UpdateStatusResponse]
        ]
        | None
    ) = None
    get_file_policy: (
        Callable[[local_pb2.FilePolicyRequest], Awaitable[local_pb2.FilePolicy]] | None
    ) = None
    report_file_event: (
        Callable[[local_pb2.FileEventRequest], Awaitable[local_pb2.FileEventResponse]]
        | None
    ) = None
    report_file_progress: (
        Callable[
            [local_pb2.ReportFileProgressRequest],
            Awaitable[local_pb2.ReportFileProgressResponse],
        ]
        | None
    ) = None
    audit: (
        Callable[
            [
                local_pb2.AuditRequest,
                Stream[local_pb2.AuditRequest, local_pb2.AuditEvent],
            ],
            Awaitable[None],
        ]
        | None
    ) = None
    transfer: (
        Callable[
            [Stream[local_pb2.TransferUp, local_pb2.TransferDown]], Awaitable[None]
        ]
        | None
    ) = None


class FakeAgentConn:
    """One open RegisterAgent stream, controlled by the test.

    ``session_reports`` records, in arrival order, each session report a
    ``Registration`` or ``session_report`` frame carried, memory included.
    """

    def __init__(
        self,
        broker: FakeBroker,
        stream: Stream[local_pb2.AgentUp, local_pb2.AgentDown],
        first: local_pb2.AgentUp,
        conn_id: int,
    ) -> None:
        self._broker = broker
        self._stream = stream
        self.first = first
        self.conn_id = conn_id
        self.agent_id = ""
        self.address = ""
        self.unique_address = ""
        self.sender_field = ""
        self.session_reports: list[local_pb2.SessionReport] = []
        self._delivery_counter = 0
        self._recv: asyncio.Queue[local_pb2.AgentUp | None] = asyncio.Queue()
        self._closed = False
        self._end_status: Status | None = None
        self._end_message = ""
        self._end_details: list[local_pb2.ErrorDetail] = []
        self._reset_after_end = False
        self._ended = asyncio.Event()
        self._done = asyncio.Event()

    def _record_session(self, frame: local_pb2.AgentUp) -> None:
        if frame.HasField("registration") and frame.registration.HasField("session"):
            self.session_reports.append(frame.registration.session)
        if frame.HasField("session_report"):
            self.session_reports.append(frame.session_report)

    async def recv(self, *, timeout: float | None = None) -> local_pb2.AgentUp | None:
        """The next frame the client sent, or None once the client ended its side."""
        if self._closed and self._recv.empty():
            return None
        getter = self._recv.get()
        if timeout is None:
            return await getter
        return await asyncio.wait_for(getter, timeout)

    async def send(self, down: local_pb2.AgentDown) -> None:
        """Write one downstream frame."""
        if self._ended.is_set():
            raise GRPCError(
                Status.UNAVAILABLE, "peerstest: register agent stream ended"
            )
        try:
            await self._stream.send_message(down)
        except (StreamTerminatedError, OSError) as exc:
            raise GRPCError(
                Status.UNAVAILABLE, "peerstest: register agent stream ended"
            ) from exc

    async def open_downstream(self) -> None:
        """Send the response headers before any event.

        A real Broker sends its initial headers when it accepts the stream and
        may end it later with non-OK trailers; this shape lets a test exercise
        that ending, unlike an ending whose trailers come before any headers.
        """
        if self._ended.is_set():
            raise GRPCError(
                Status.UNAVAILABLE, "peerstest: register agent stream ended"
            )
        try:
            await self._stream.send_initial_metadata()
        except (StreamTerminatedError, OSError) as exc:
            raise GRPCError(
                Status.UNAVAILABLE, "peerstest: register agent stream ended"
            ) from exc

    async def complete(
        self,
        agent_id: str,
        address: str,
        *,
        unique_address: str = "",
        auto_join: bool = False,
        sender_field: str = "",
        session_scan_interval: float = 0.0,
    ) -> None:
        """Send registration_complete, recording addresses and sender field.

        ``session_scan_interval`` is in seconds; 0.0 leaves the field absent and
        any other value, negative included, is sent as a Duration.
        """
        self.agent_id = agent_id
        self.address = address
        self.unique_address = unique_address or _default_unique_address(address)
        self.sender_field = sender_field or _default_sender_field(address)
        complete = local_pb2.RegistrationComplete(
            agent_id=agent_id,
            agent_address=address,
            auto_join=auto_join,
            agent_unique_address=self.unique_address,
            agent_sender_field=self.sender_field,
        )
        if session_scan_interval != 0.0:
            complete.session_scan_interval.CopyFrom(
                _duration_from_seconds(session_scan_interval)
            )
        await self.send(local_pb2.AgentDown(registration_complete=complete))

    def next_delivery_id(self) -> int:
        """The next delivery id on this stream, from 1."""
        self._delivery_counter += 1
        return self._delivery_counter

    async def not_registered(self, reason: int, detail: str) -> None:
        """Send a not_registered event."""
        await self.send(
            local_pb2.AgentDown(
                not_registered=local_pb2.RegistrationProblem(
                    reason=cast("local_pb2.NotRegisteredReason", reason), detail=detail
                )
            )
        )

    async def changed(self, event: local_pb2.AgentChangedEvent) -> None:
        """Send an agent_changed event, recording a non-empty sender field."""
        if event.agent_sender_field:
            self.sender_field = event.agent_sender_field
        await self.send(local_pb2.AgentDown(agent_changed=event))

    async def deliver(self, delivery: local_pb2.Delivery) -> None:
        """Send a delivery event."""
        await self.send(local_pb2.AgentDown(delivery=delivery))

    async def session_value(self, value: local_pb2.SessionValue) -> None:
        """Send a session_value event with *value*."""
        await self.send(local_pb2.AgentDown(session_value=value))

    def refuse(
        self, status: Status, detail: local_pb2.ErrorDetail | None = None
    ) -> None:
        """End the stream with *status* and, when given, one ErrorDetail."""
        if self._ended.is_set():
            return
        self._end_status = status
        if detail is not None:
            self._end_message = detail.message
            self._end_details = [detail]
        else:
            self._end_message = "peerstest: register agent stream refused"
        self._ended.set()

    def refuse_and_reset(
        self, status: Status, detail: local_pb2.ErrorDetail | None = None
    ) -> None:
        """Refuse like :meth:`refuse`, then abort the stream.

        A Go gRPC server aborts a refused stream in one of two shapes: a
        trailers-only status followed by a reset when it refuses before reading
        the request body, or, after :meth:`open_downstream`, the status in
        trailers followed by ``RST_STREAM(NO_ERROR)``. grpclib's
        ``send_trailing_metadata`` resets first, which hides the status.
        """
        self.refuse(status, detail)
        self._reset_after_end = True

    def end(self) -> None:
        """End the stream with UNAVAILABLE and no ErrorDetail."""
        if self._ended.is_set():
            return
        self._end_status = Status.UNAVAILABLE
        self._end_message = "peerstest: server ended the register agent stream"
        self._ended.set()

    async def wait_done(self) -> None:
        """Wait until the stream's handler has exited."""
        await self._done.wait()

    async def _send_end(self) -> None:
        """Send the trailers this test chose.

        The trailers are sent directly rather than through grpclib's
        ``send_trailing_metadata``, which resets a stream whose client side is
        still open after a non-OK status; the reset hides the status and its
        ErrorDetail from the client.
        """
        status = self._end_status
        if status is None:
            status = Status.UNAVAILABLE
        headers: list[tuple[str, str]] = []
        if not self._stream._send_initial_metadata_done:
            # A trailers-only ending carries the response headers itself; HTTP/2
            # forbids the pseudo-headers in a later HEADERS frame.
            headers.append((":status", "200"))
            headers.append(("content-type", "application/grpc+proto"))
        headers.append(("grpc-status", str(status.value)))
        if self._end_message:
            headers.append(("grpc-message", encode_grpc_message(self._end_message)))
        if self._end_details:
            codec = ProtoStatusDetailsCodec()
            encoded = codec.encode(status, self._end_message or None, self._end_details)
            headers.append(
                ("grpc-status-details-bin", encode_bin_value(encoded).decode("ascii"))
            )
        stream = self._stream._stream
        if self._reset_after_end:
            # A Go gRPC server that refuses a request before reading its body
            # sends the trailers and aborts the stream; the reset must follow
            # the headers in one write, because grpclib's
            # send_trailing_metadata resets first and hides the status.
            assert stream.id is not None
            h2_connection = stream._h2_connection
            h2_connection.send_headers(stream.id, headers, end_stream=True)
            h2_connection.reset_stream(stream.id, error_code=ErrorCodes.NO_ERROR)
            stream._transport.write(h2_connection.data_to_send())
        else:
            await stream.send_headers(headers, end_stream=True)
        self._stream._send_trailing_metadata_done = True

    def _finish(self) -> None:
        self._closed = True
        self._recv.put_nowait(None)
        self._done.set()


class _TrackingServer(Server):
    """A server that closes its connections when it stops."""

    def __init__(
        self, handlers: list[IServable], next_conn_id: Callable[[], int]
    ) -> None:
        super().__init__(handlers)
        self._protocols: set[H2Protocol] = set()
        self._next_conn_id = next_conn_id

    def _protocol_factory(self) -> H2Protocol:
        protocol = super()._protocol_factory()
        protocol.fake_conn_id = self._next_conn_id()  # type: ignore[attr-defined]
        self._protocols.add(protocol)
        return protocol

    def stop_accepting(self) -> None:
        """Close the listening socket, keeping accepted connections open."""
        if self._server is not None:
            self._server.close()

    def close(self) -> None:
        super().close()
        for protocol in list(self._protocols):
            try:
                protocol.connection.close()
            except AttributeError:
                pass


class _Service:
    """The Local service; every method is recorded and answered by a handler."""

    def __init__(self, broker: FakeBroker) -> None:
        self._broker = broker

    def __mapping__(self) -> dict[str, Handler]:
        mapping: dict[str, Handler] = {}
        for name in UNARY_METHODS:
            request_type, response_type = _METHOD_TYPES[name]
            mapping[f"/internal.broker.localpb.Local/{name}"] = Handler(
                self._unary(name),
                Cardinality.UNARY_UNARY,
                request_type,
                response_type,
            )
        mapping["/internal.broker.localpb.Local/RegisterAgent"] = Handler(
            self.RegisterAgent,
            Cardinality.STREAM_STREAM,
            local_pb2.AgentUp,
            local_pb2.AgentDown,
        )
        mapping["/internal.broker.localpb.Local/Register"] = Handler(
            self._register,
            Cardinality.STREAM_STREAM,
            local_pb2.RegisterRequest,
            local_pb2.RegisterResponse,
        )
        mapping["/internal.broker.localpb.Local/Audit"] = Handler(
            self.Audit,
            Cardinality.UNARY_STREAM,
            local_pb2.AuditRequest,
            local_pb2.AuditEvent,
        )
        mapping["/internal.broker.localpb.Local/Transfer"] = Handler(
            self.Transfer,
            Cardinality.STREAM_STREAM,
            local_pb2.TransferUp,
            local_pb2.TransferDown,
        )
        return mapping

    def _unary(self, name: str) -> Callable[[Stream[Any, Any]], Awaitable[None]]:
        async def answer(stream: Stream[Any, Any]) -> None:
            request = await stream.recv_message()
            timeout: float | None = None
            if stream.deadline is not None:
                timeout = stream.deadline.time_remaining()
            response = await self._broker._answer(name, request, timeout)
            await stream.send_message(response)

        return answer

    async def Transfer(
        self, stream: Stream[local_pb2.TransferUp, local_pb2.TransferDown]
    ) -> None:
        handler = self._broker._handlers.transfer
        if handler is None:
            # Read the first frame first: a stream handler that raises before
            # consuming the request makes grpclib reset the stream and drop the
            # status, which the client would then see as a terminated stream.
            await stream.recv_message()
            raise unimplemented("Transfer")
        await handler(stream)

    async def RegisterAgent(
        self, stream: Stream[local_pb2.AgentUp, local_pb2.AgentDown]
    ) -> None:
        first = await stream.recv_message()
        if first is None:
            return
        conn = FakeAgentConn(self._broker, stream, first, self._broker._conn_id(stream))
        conn._record_session(first)
        self._broker._agent_started(conn)
        reader = asyncio.create_task(self._read_agent(conn))
        reader.add_done_callback(_discard_outcome)
        ender = asyncio.create_task(conn._ended.wait())
        try:
            await asyncio.wait({reader, ender}, return_when=asyncio.FIRST_COMPLETED)
            if conn._ended.is_set():
                await conn._send_end()
                return
            # The client closed its sending side; the downstream stays open
            # until the test ends the stream.
            await conn._ended.wait()
            await conn._send_end()
        except asyncio.CancelledError:
            raise
        finally:
            if not ender.done():
                ender.cancel()
            self._broker._agent_finished(conn)

    async def _read_agent(self, conn: FakeAgentConn) -> None:
        try:
            while True:
                up = await conn._stream.recv_message()
                if up is not None:
                    conn._record_session(up)
                conn._recv.put_nowait(up)
                if up is None:
                    return
        except (StreamTerminatedError, OSError):
            conn._recv.put_nowait(None)

    async def _register(
        self, stream: Stream[local_pb2.RegisterRequest, local_pb2.RegisterResponse]
    ) -> None:
        raise unimplemented("Register")

    async def Audit(
        self, stream: Stream[local_pb2.AuditRequest, local_pb2.AuditEvent]
    ) -> None:
        request = await stream.recv_message()
        handler = self._broker._handlers.audit
        if handler is None:
            raise unimplemented("Audit")
        if request is None:
            return
        await handler(request, stream)


_METHOD_TYPES: dict[str, tuple[Any, Any]] = {
    "Hello": (local_pb2.HelloRequest, local_pb2.HelloResponse),
    "ListAgents": (local_pb2.ListAgentsRequest, local_pb2.ListAgentsResponse),
    "Send": (local_pb2.SendRequest, local_pb2.SendResponse),
    "JoinTopic": (local_pb2.JoinTopicRequest, local_pb2.JoinTopicResponse),
    "LeaveTopic": (local_pb2.LeaveTopicRequest, local_pb2.LeaveTopicResponse),
    "ListTopics": (local_pb2.ListTopicsRequest, local_pb2.ListTopicsResponse),
    "ListBrokers": (local_pb2.ListBrokersRequest, local_pb2.ListBrokersResponse),
    "Connect": (local_pb2.ConnectRequest, local_pb2.ConnectResponse),
    "Redial": (local_pb2.RedialRequest, local_pb2.RedialResponse),
    "Disconnect": (local_pb2.DisconnectRequest, local_pb2.DisconnectResponse),
    "CreatePairingKey": (
        local_pb2.CreatePairingKeyRequest,
        local_pb2.CreatePairingKeyResponse,
    ),
    "ExportCard": (local_pb2.ExportCardRequest, local_pb2.ExportCardResponse),
    "AddPeer": (local_pb2.AddPeerRequest, local_pb2.AddPeerResponse),
    "GetConfig": (local_pb2.GetConfigRequest, local_pb2.GetConfigResponse),
    "SetConfig": (local_pb2.SetConfigRequest, local_pb2.SetConfigResponse),
    "Status": (local_pb2.StatusRequest, local_pb2.StatusResponse),
    "UpdateStatus": (local_pb2.UpdateStatusRequest, local_pb2.UpdateStatusResponse),
    "GetFilePolicy": (local_pb2.FilePolicyRequest, local_pb2.FilePolicy),
    "ReportFileEvent": (local_pb2.FileEventRequest, local_pb2.FileEventResponse),
    "ReportFileProgress": (
        local_pb2.ReportFileProgressRequest,
        local_pb2.ReportFileProgressResponse,
    ),
}


class FakeBroker:
    """A fake Broker serving the local interface on a Unix socket."""

    def __init__(self, handlers: Handlers | None = None) -> None:
        self._handlers = handlers or Handlers()
        self._directory: str | None = None
        self._server: _TrackingServer | None = None
        self._calls: list[Call] = []
        self._ready: collections.deque[FakeAgentConn] = collections.deque()
        self._waiters: collections.deque[asyncio.Future[FakeAgentConn]] = (
            collections.deque()
        )
        self._agents: set[FakeAgentConn] = set()
        self._conn_counter = 0

    def _new_conn_id(self) -> int:
        self._conn_counter += 1
        return self._conn_counter

    @property
    def socket_path(self) -> str:
        """The socket the fake serves on; available once the context is entered."""
        if self._directory is None:
            raise RuntimeError("the fake Broker is not started")
        return os.path.join(self._directory, "broker.sock")

    @property
    def calls(self) -> list[Call]:
        """Every request received so far, in arrival order."""
        return list(self._calls)

    async def __aenter__(self) -> FakeBroker:
        await self._start()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.stop()
        if self._directory is not None:
            shutil.rmtree(self._directory, ignore_errors=True)
            self._directory = None

    async def _start(self) -> None:
        if self._server is not None:
            return
        self._directory = socket_dir()
        await self._serve()

    async def _serve(self) -> None:
        self._server = _TrackingServer(
            [cast("IServable", _Service(self))], self._new_conn_id
        )
        await self._server.start(path=self.socket_path)

    async def stop(self) -> None:
        """End every stream and stop listening; the socket directory stays."""
        # Stop accepting before ending the streams, as Go's peerstest does, so
        # a client that probes after its stream ends finds no listener.
        if self._server is not None:
            self._server.stop_accepting()
        for agent in list(self._agents):
            agent.end()
        for agent in list(self._agents):
            await agent.wait_done()
        self._ready.clear()
        for waiter in self._waiters:
            if not waiter.done():
                waiter.set_exception(
                    GRPCError(Status.UNAVAILABLE, "peerstest: server stopped")
                )
        self._waiters.clear()
        if self._server is not None:
            server = self._server
            self._server = None
            server.close()
            await server.wait_closed()
            if self._directory is not None:
                path = os.path.join(self._directory, "broker.sock")
                try:
                    os.unlink(path)
                except FileNotFoundError:
                    pass

    async def restart(self) -> None:
        """Stop and listen again on the same path with the same handlers."""
        await self.stop()
        await self._serve()

    async def next_agent(self, *, timeout: float | None = None) -> FakeAgentConn:
        """The next RegisterAgent stream whose first frame has arrived."""
        if self._ready:
            return self._ready.popleft()
        loop = asyncio.get_running_loop()
        waiter: asyncio.Future[FakeAgentConn] = loop.create_future()
        self._waiters.append(waiter)
        try:
            if timeout is None:
                return await waiter
            return await asyncio.wait_for(waiter, timeout)
        finally:
            if waiter in self._waiters:
                self._waiters.remove(waiter)

    def _find_agent(
        self, *, agent_id: str = "", address: str = ""
    ) -> FakeAgentConn | None:
        for agent in self._agents:
            if agent_id and agent.agent_id == agent_id:
                return agent
            if address and (
                agent.address == address or agent.unique_address == address
            ):
                return agent
        return None

    def _record(self, method: str, request: object, timeout: float | None) -> None:
        self._calls.append(Call(method, request, timeout))

    async def _answer(
        self, method: str, request: object, timeout: float | None
    ) -> object:
        self._record(method, request, timeout)
        handler = getattr(self._handlers, _HANDLER_ATTR[method])
        if handler is None:
            if method == "Hello":
                return local_pb2.HelloResponse(protocol_version=PROTOCOL_VERSION)
            raise unimplemented(method)
        answer: object = await handler(request)
        if answer is None:
            return _METHOD_TYPES[method][1]()
        return answer

    def _conn_id(self, stream: Stream[Any, Any]) -> int:
        transport = getattr(stream.peer, "_transport", None)
        protocol = None
        if transport is not None and hasattr(transport, "get_protocol"):
            protocol = transport.get_protocol()
        conn_id = getattr(protocol, "fake_conn_id", None)
        if conn_id is None:
            conn_id = id(transport)
        return int(conn_id)

    def _agent_started(self, conn: FakeAgentConn) -> None:
        self._record("RegisterAgent", conn.first, None)
        self._agents.add(conn)
        if self._waiters:
            waiter = self._waiters.popleft()
            if not waiter.done():
                waiter.set_result(conn)
        else:
            self._ready.append(conn)

    def _agent_finished(self, conn: FakeAgentConn) -> None:
        self._agents.discard(conn)
        conn._finish()


_HANDLER_ATTR = {
    "Hello": "hello",
    "ListAgents": "list_agents",
    "Send": "send",
    "JoinTopic": "join_topic",
    "LeaveTopic": "leave_topic",
    "ListTopics": "list_topics",
    "ListBrokers": "list_brokers",
    "Connect": "connect",
    "Redial": "redial",
    "Disconnect": "disconnect",
    "CreatePairingKey": "create_pairing_key",
    "ExportCard": "export_card",
    "AddPeer": "add_peer",
    "GetConfig": "get_config",
    "SetConfig": "set_config",
    "Status": "status",
    "UpdateStatus": "update_status",
    "GetFilePolicy": "get_file_policy",
    "ReportFileEvent": "report_file_event",
    "ReportFileProgress": "report_file_progress",
}
