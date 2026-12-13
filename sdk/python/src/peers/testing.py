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
import os
import shutil
import tempfile
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast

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
    "Disconnect",
    "CreatePairingKey",
    "GetConfig",
    "SetConfig",
    "Status",
    "UpdateStatus",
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


def _discard_outcome(task: asyncio.Task[None]) -> None:
    """Retrieve a reader task's exception so it is not reported as unhandled."""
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
    stream and writes ``AuditEvent`` frames.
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


class FakeAgentConn:
    """One open RegisterAgent stream, controlled by the test."""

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
        self._recv: asyncio.Queue[local_pb2.AgentUp | None] = asyncio.Queue()
        self._closed = False
        self._end_status: Status | None = None
        self._end_message = ""
        self._end_details: list[local_pb2.ErrorDetail] = []
        self._reset_after_end = False
        self._ended = asyncio.Event()
        self._done = asyncio.Event()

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
        self, agent_id: str, address: str, *, auto_join: bool = False
    ) -> None:
        """Send a registration_complete event."""
        await self.send(
            local_pb2.AgentDown(
                registration_complete=local_pb2.RegistrationComplete(
                    agent_id=agent_id,
                    agent_address=address,
                    auto_join=auto_join,
                )
            )
        )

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
        """Send an agent_changed event."""
        await self.send(local_pb2.AgentDown(agent_changed=event))

    async def deliver(self, delivery: local_pb2.Delivery) -> None:
        """Send a delivery event."""
        await self.send(local_pb2.AgentDown(delivery=delivery))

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
        mapping["/internal.broker.localpb.Local/GetFilePolicy"] = Handler(
            self._unimplemented_unary("GetFilePolicy"),
            Cardinality.UNARY_UNARY,
            local_pb2.FilePolicyRequest,
            local_pb2.FilePolicy,
        )
        mapping["/internal.broker.localpb.Local/ReportFileEvent"] = Handler(
            self._unimplemented_unary("ReportFileEvent"),
            Cardinality.UNARY_UNARY,
            local_pb2.FileEventRequest,
            local_pb2.FileEventResponse,
        )
        mapping["/internal.broker.localpb.Local/Transfer"] = Handler(
            self._unimplemented_stream,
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

    def _unimplemented_unary(
        self, name: str
    ) -> Callable[[Stream[Any, Any]], Awaitable[None]]:
        async def answer(stream: Stream[Any, Any]) -> None:
            request = await stream.recv_message()
            timeout: float | None = None
            if stream.deadline is not None:
                timeout = stream.deadline.time_remaining()
            self._broker._record(name, request, timeout)
            raise unimplemented(name)

        return answer

    async def _unimplemented_stream(self, stream: Stream[Any, Any]) -> None:
        # Read the first frame first: a stream handler that raises before
        # consuming the request makes grpclib reset the stream and drop the
        # status, which the client would then see as a terminated stream.
        await stream.recv_message()
        raise unimplemented("Transfer")

    async def RegisterAgent(
        self, stream: Stream[local_pb2.AgentUp, local_pb2.AgentDown]
    ) -> None:
        first = await stream.recv_message()
        if first is None:
            return
        conn = FakeAgentConn(self._broker, stream, first, self._broker._conn_id(stream))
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
    "Disconnect": (local_pb2.DisconnectRequest, local_pb2.DisconnectResponse),
    "CreatePairingKey": (
        local_pb2.CreatePairingKeyRequest,
        local_pb2.CreatePairingKeyResponse,
    ),
    "GetConfig": (local_pb2.GetConfigRequest, local_pb2.GetConfigResponse),
    "SetConfig": (local_pb2.SetConfigRequest, local_pb2.SetConfigResponse),
    "Status": (local_pb2.StatusRequest, local_pb2.StatusResponse),
    "UpdateStatus": (local_pb2.UpdateStatusRequest, local_pb2.UpdateStatusResponse),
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
    "Disconnect": "disconnect",
    "CreatePairingKey": "create_pairing_key",
    "GetConfig": "get_config",
    "SetConfig": "set_config",
    "Status": "status",
    "UpdateStatus": "update_status",
}
