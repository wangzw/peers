"""The sender and receiver of a channel transfer over ``Transfer`` streams.

Each stream starts with ``TransferOpen`` and waits for ``TransferOpened``; the
sender writes ``Start``, the receiver answers ``Ready``, and sealed records
carry the file until ``End`` and ``Done``.  A dropped stream is reopened on the
engine's backoff, and the transfer's lifetimes end it when progress stops.
"""

from __future__ import annotations

import asyncio
import hmac
import os
import secrets
import socket
from collections.abc import Awaitable
from dataclasses import dataclass, field
from typing import Any, cast

from grpclib.const import Status
from grpclib.exceptions import GRPCError, StreamTerminatedError

from .._localclient import _connection
from .._localpb import local_pb2
from .._types import FileEventKind, TransferState
from . import (
    _direct,
    _engine,
    _offercheck,
    _part,
    _policy,
    _quota,
    _records,
    _seal,
    _source,
)

STOP = 0
AGAIN = 1
CONTINUE = 2

_CLEAR_ABORT = frozenset({"token_rejected", "protocol_error"})
_SEALED_ABORT = frozenset(
    {
        "token_rejected",
        "size_mismatch",
        "checksum_mismatch",
        "source_changed",
        "write_failed",
        "no_space",
        "connection_lost",
        "expired",
        "cancelled",
        "protocol_error",
    }
)
_REPORT_TOKEN = local_pb2.AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED
_REPORT_CONTENT = local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH
_BACKOFF_CAP = _engine.RESEND_CAP

# The longest wait for one direct handoff step, and the longer bound for the
# Broker's answer on the Transfer stream after a failed handoff (exceeding the
# Broker's 10-second handoff wait).
HANDOFF_TIMEOUT = 10.0
HANDOFF_ANSWER_TIMEOUT = HANDOFF_TIMEOUT + 2.0


async def _wait_handoff(awaitable: Awaitable[Any], timeout: float) -> Any:
    """Await *awaitable*, raising TimeoutError after *timeout* on the engine clock."""
    task: asyncio.Future[Any] = asyncio.ensure_future(awaitable)
    timer: asyncio.Future[None] = asyncio.ensure_future(_engine._sleep(timeout))
    try:
        done, _pending = await asyncio.wait(
            {task, timer}, return_when=asyncio.FIRST_COMPLETED
        )
    except asyncio.CancelledError:
        for pending in (task, timer):
            pending.cancel()
        await asyncio.gather(task, timer, return_exceptions=True)
        raise
    if task in done:
        timer.cancel()
        await asyncio.gather(timer, return_exceptions=True)
        return task.result()
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    raise TimeoutError


def _discard(task: asyncio.Future[Any]) -> None:
    """Retrieve a task's outcome so a cancelled wait is not reported."""
    if not task.cancelled():
        task.exception()


class NotOpened(Exception):
    """The stream's first answer was not ``TransferOpened``."""


class StreamEnded(Exception):
    """The stream ended cleanly, without a record."""


async def _finish_stream(stream: Any) -> None:
    """End the outgoing side and surface the stream's trailing status.

    grpclib returns ``None`` from a stream message on an ended stream and
    raises the non-OK status only from ``recv_trailing_metadata``, which
    requires the client's own side to be ended first.
    """
    try:
        await stream.end()
    except Exception:
        pass
    try:
        await stream.recv_trailing_metadata()
    except (GRPCError, StreamTerminatedError):
        raise
    except Exception as exc:
        raise StreamEnded(str(exc)) from exc


def _trailer_status(stream: Any) -> GRPCError | None:
    """The non-OK status already received in a stream's headers or trailers.

    A stream a server ended with trailers and then reset cannot send an
    end-of-stream of its own, so grpclib's ``recv_trailing_metadata`` refuses
    to run; the status it would have raised is still readable.
    """
    raw = getattr(stream, "_stream", None)
    if raw is None:
        return None
    for headers in (getattr(raw, "trailers", None), getattr(raw, "headers", None)):
        if not headers:
            continue
        values = dict(headers)
        text = values.get("grpc-status")
        if text is None:
            continue
        try:
            code = int(text)
        except ValueError:
            continue
        if code == 0:
            return None
        try:
            status = Status(code)
        except ValueError:
            return GRPCError(Status.UNKNOWN, values.get("grpc-message", "unknown"))
        return GRPCError(status, values.get("grpc-message", ""))
    return None


async def _stream_status(stream: Any, exc: BaseException) -> BaseException:
    """The status a stream ended with when a local write failed without one.

    A server that sends non-OK trailers and then resets the stream, as a Go
    gRPC server does, makes the client's next write fail with a local
    ``StreamTerminatedError``.  The status is still in the trailers, so the
    sender reads them instead of taking the write error for a dropped stream.
    """
    if isinstance(exc, GRPCError) and exc.status is not Status.UNKNOWN:
        return exc
    try:
        await _finish_stream(stream)
    except (GRPCError, StreamTerminatedError) as read:
        return read
    except Exception:
        return _trailer_status(stream) or exc
    return _trailer_status(stream) or exc


async def _queue_get(
    queue: asyncio.Queue[tuple[str, Any]], timeout: float
) -> tuple[str, Any]:
    """Get from *queue*, timing out on the engine's clock."""
    getter: asyncio.Future[tuple[str, Any]] = asyncio.ensure_future(queue.get())
    timer: asyncio.Future[None] = asyncio.ensure_future(_engine._sleep(timeout))
    waiting: set[asyncio.Future[Any]] = {getter, timer}
    try:
        done, _ = await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
    except asyncio.CancelledError:
        for task in (getter, timer):
            task.cancel()
            task.add_done_callback(_discard)
        raise
    if timer in done and getter not in done:
        getter.cancel()
        raise TimeoutError
    timer.cancel()
    return getter.result()


async def _send_failed(
    conn: Conn, exc: BaseException, queue: asyncio.Queue[tuple[str, Any]] | None = None
) -> BaseException:
    """Map a failed write to the stream's status, preferring the reader's."""
    if isinstance(exc, GRPCError) and exc.status is not Status.UNKNOWN:
        return exc
    if queue is not None:
        try:
            kind, value = queue.get_nowait()
        except asyncio.QueueEmpty:
            kind, value = "", None
        if kind == "error" and isinstance(value, BaseException):
            return value
    if conn.direct:
        return conn.direct_ending(exc)
    status = await _stream_status(conn.stream, exc)
    if isinstance(status, (GRPCError, StreamTerminatedError)):
        return status
    if queue is not None:
        try:
            kind, value = await _queue_get(queue, 1.0)
        except TimeoutError:
            return status
        if kind == "error" and isinstance(value, BaseException):
            return value
    return status


@dataclass
class Conn:
    """One open ``Transfer`` stream and its per-connection state."""

    stream: Any
    opened: float
    last_ack: int = 0
    ready_seen: bool = False
    ready_sent: bool = False
    late_ready: bool = False
    closed: bool = False
    rules: _records.SenderConnection | None = None
    receiver: _records.Receiver | None = None
    ack_schedule: _records.AckSchedule | None = None
    send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    ack_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    timers: list[asyncio.Task[None]] = field(default_factory=list)
    workers: list[asyncio.Task[None]] = field(default_factory=list)
    # A Broker handoff replaces the record-bearing stream with a direct
    # socketpair end; the stream stays open only as the control channel.
    direct: bool = False
    direct_sock: socket.socket | None = None
    control_task: asyncio.Task[None] | None = None
    control_status: BaseException | None = None
    direct_error: BaseException | None = None
    last_report_at: float = 0.0
    last_reported: int = -1

    async def send(self, message: local_pb2.TransferUp) -> None:
        async with self.send_lock:
            await self.stream.send_message(message)

    async def send_record(self, record: bytes) -> None:
        if not self.direct:
            await self.send(local_pb2.TransferUp(record=record))
            return
        async with self.send_lock:
            await self._send_direct_record(record)

    async def seal_and_send(
        self, session: _seal.SealSession, body: local_pb2.SealedBody
    ) -> None:
        async with self.send_lock:
            record = session.seal_record(body)
            if self.direct:
                await self._send_direct_record(record)
                return
            await self.stream.send_message(local_pb2.TransferUp(record=record))

    async def _send_direct_record(self, record: bytes) -> None:
        if not 1 <= len(record) <= _records.MAX_RECORD_BYTES:
            raise _records.RecordError(
                "protocol_error", "a direct record frame is out of bounds"
            )
        sock = self.direct_sock
        if sock is None:
            raise self.direct_ending(
                ConnectionError("the direct-transfer socket is closed")
            )
        frame = len(record).to_bytes(4, "big") + record
        try:
            await _direct.send_bytes(sock, frame)
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            raise self.direct_ending(exc) from exc

    async def _recv_direct_record(self) -> bytes:
        sock = self.direct_sock
        if sock is None:
            raise self.direct_ending(
                ConnectionError("the direct-transfer socket is closed")
            )
        try:
            header = await _direct._recv_exact(sock, 4)
            length = int.from_bytes(header, "big")
            if length < 1 or length > _records.MAX_RECORD_BYTES:
                raise _records.RecordError(
                    "protocol_error", "a direct record frame is out of bounds"
                )
            return await _direct._recv_exact(sock, length)
        except asyncio.CancelledError:
            raise
        except _records.RecordError:
            raise
        except BaseException as exc:
            raise self.direct_ending(exc) from exc

    def direct_ending(self, exc: BaseException) -> BaseException:
        """Classify an ending after the direct transport stopped working."""
        if self.direct_error is not None:
            return self.direct_error
        status = self.control_status
        if status is not None and _stream_kind(status) in (
            "cancelled",
            "expired",
            "refused",
            "invalid",
        ):
            return status
        return exc

    async def recv_record(self) -> bytes:
        if self.direct:
            return await self._recv_direct_record()
        down = await self.stream.recv_message()
        if down is None:
            await _finish_stream(self.stream)
            raise StreamEnded("the stream ended")
        if down.WhichOneof("msg") != "record":
            raise _records.RecordError(
                "protocol_error", "a stream message that is not a record"
            )
        return bytes(down.record)

    async def finish(self) -> None:
        """End the stream's outgoing side, so the peer sees every record."""
        if self.direct:
            # The direct socket carries Done explicitly; the Transfer stream
            # remains the Broker's control channel.
            return
        try:
            await self.stream.end()
        except Exception:
            pass

    async def _close_direct_socket(self) -> None:
        sock = self.direct_sock
        self.direct_sock = None
        if sock is None:
            return
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            await asyncio.sleep(0)
        finally:
            try:
                sock.close()
            except OSError:
                pass

    async def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        current = asyncio.current_task()
        others = [t for t in self.timers + self.workers if t is not current]
        if self.control_task is not None and self.control_task is not current:
            others.append(self.control_task)
        for task in others:
            task.cancel()
        try:
            if others:
                await asyncio.gather(*others, return_exceptions=True)
        finally:
            try:
                await self._close_direct_socket()
            finally:
                await _cancel_stream(self.stream)


async def _cancel_stream(stream: Any) -> None:
    if stream is None:
        return
    for close in (stream.cancel, lambda: stream.__aexit__(None, None, None)):
        try:
            await close()
        except Exception:
            pass


async def open_stream(engine: _engine.Engine, record: _engine._Transfer) -> Conn:
    """Open one ``Transfer`` stream and wait for its ``TransferOpened``."""
    stream = engine._stub.Transfer.open()
    await stream.__aenter__()
    try:
        await stream.send_message(
            local_pb2.TransferUp(
                open=local_pb2.TransferOpen(
                    agent_id=engine._agent_id,
                    offer_id=record.offer_id,
                    peer_address=record.peer,
                    direct_transport=True,
                )
            )
        )
        down = await stream.recv_message()
    except asyncio.CancelledError:
        await _cancel_stream(stream)
        raise
    except BaseException as exc:
        status = await _stream_status(stream, exc)
        await _cancel_stream(stream)
        if status is not exc:
            raise status from exc
        raise
    if down is None:
        status = await _stream_status(stream, NotOpened("the stream was not opened"))
        await _cancel_stream(stream)
        raise status
    if down.WhichOneof("msg") == "handoff":
        try:
            direct = await _try_handoff(engine, record, stream, down.handoff)
        except asyncio.CancelledError:
            await _cancel_stream(stream)
            raise
        except BaseException:
            await _cancel_stream(stream)
            raise
        if direct is not None:
            return direct
        try:
            down = await _wait_handoff(stream.recv_message(), HANDOFF_ANSWER_TIMEOUT)
        except asyncio.CancelledError:
            await _cancel_stream(stream)
            raise
        except TimeoutError:
            await _cancel_stream(stream)
            raise ConnectionError(
                "the Broker did not answer the failed direct handoff"
            ) from None
        except BaseException as exc:
            status = await _stream_status(stream, exc)
            await _cancel_stream(stream)
            if status is not exc:
                raise status from exc
            raise
        if down is None:
            status = await _stream_status(
                stream, NotOpened("the stream was not opened")
            )
            await _cancel_stream(stream)
            raise status
    if down.WhichOneof("msg") != "opened":
        await _cancel_stream(stream)
        raise NotOpened("the stream was not opened")
    return Conn(stream, opened=_engine._now())


async def _try_handoff(
    engine: _engine.Engine,
    record: _engine._Transfer,
    stream: Any,
    handoff: local_pb2.TransferHandoff,
) -> Conn | None:
    """Collect the Broker's socketpair end; None leaves the stream to fall back."""
    role = "receiver" if record.incoming else "sender"
    if (
        not handoff.endpoint
        or len(handoff.token) != 32
        or handoff.offer_id != record.offer_id
        or handoff.agent_id != engine._agent_id
        or handoff.role != role
    ):
        return None
    handoff_sock: socket.socket | None = None
    fd = -1
    grant_fd_seen = False
    deadline = _engine._now() + HANDOFF_TIMEOUT

    def mark_grant_fd() -> None:
        nonlocal grant_fd_seen
        grant_fd_seen = True

    async def step(awaitable: Awaitable[Any]) -> Any:
        remaining = deadline - _engine._now()
        if remaining <= 0:
            close = getattr(awaitable, "close", None)
            if close is not None:
                close()
            raise TimeoutError
        return await _wait_handoff(awaitable, remaining)

    try:
        try:
            handoff_sock = _connection.new_direct_socket()
            await step(_connection.connect_direct(handoff_sock, handoff.endpoint))
            try:
                peer = _connection.peer_uid(handoff_sock)
            except OSError:
                return None
            if not _connection.peer_may_serve(peer, _connection.euid_of_process()):
                return None
            hello = local_pb2.DirectTransferHello(
                token=bytes(handoff.token),
                offer_id=handoff.offer_id,
                agent_id=handoff.agent_id,
                role=role,
            )
            await step(_direct.send_handoff_hello(handoff_sock, hello))
            grant, fd = await step(
                _direct.recv_handoff_grant(handoff_sock, mark_grant_fd)
            )
        except asyncio.CancelledError:
            raise
        except _direct.HandoffGrantError as exc:
            if exc.fd_seen:
                raise ConnectionError(
                    "the direct-transfer handoff failed after receiving its descriptor"
                ) from exc
            return None
        except TimeoutError as exc:
            if grant_fd_seen:
                raise ConnectionError(
                    "the direct-transfer handoff timed out after receiving its descriptor"
                ) from exc
            return None
        except BaseException as exc:
            if grant_fd_seen:
                raise ConnectionError(
                    "the direct-transfer handoff failed after receiving its descriptor"
                ) from exc
            return None
        if not grant.ready:
            raise ConnectionError(
                "the direct-transfer grant was not ready after receiving its descriptor"
            )
        adopted = fd
        fd = -1
        try:
            direct_sock = _connection.direct_socket_from_fd(adopted)
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            raise ConnectionError(
                "the granted direct-transfer socket could not be adopted"
            ) from exc
        conn = Conn(
            stream,
            opened=_engine._now(),
            direct=True,
            direct_sock=direct_sock,
        )
        try:
            conn.control_task = engine._track(
                asyncio.get_running_loop().create_task(_monitor_control(conn))
            )
        except BaseException:
            conn.direct_sock = None
            _direct._close_socket(direct_sock)
            raise
        return conn
    finally:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass
        if handoff_sock is not None:
            _direct._close_socket(handoff_sock)


async def _control_status(
    stream: Any, exc: BaseException | None
) -> BaseException | None:
    """The status a control stream ended with, or None for a clean end."""
    if isinstance(exc, GRPCError) and exc.status is not Status.UNKNOWN:
        return exc
    trailer = _trailer_status(stream)
    if trailer is not None:
        return trailer
    try:
        await _finish_stream(stream)
    except (GRPCError, StreamTerminatedError) as read:
        return _trailer_status(stream) or read
    except Exception as other:
        return _trailer_status(stream) or exc or other
    return _trailer_status(stream) or exc


def _abort_direct(conn: Conn, error: BaseException) -> None:
    """Record a terminal control-stream outcome and abort the direct socket."""
    if conn.direct_error is None:
        conn.direct_error = error
    sock = conn.direct_sock
    if sock is not None:
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


async def _monitor_control(conn: Conn) -> None:
    """Watch the control stream while the direct socket carries the records."""
    stream = conn.stream
    try:
        while True:
            down = await stream.recv_message()
            if down is not None:
                _abort_direct(
                    conn,
                    ConnectionError(
                        "the direct-transfer control stream carried a message"
                    ),
                )
                return
            status = await _control_status(stream, None)
            conn.control_status = status
            if status is not None and _stream_kind(status) in (
                "cancelled",
                "expired",
            ):
                _abort_direct(conn, status)
            return
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        status = await _control_status(stream, exc)
        conn.control_status = status
        if status is not None and _stream_kind(status) in ("cancelled", "expired"):
            _abort_direct(conn, status)
        return


def _stream_kind(exc: BaseException) -> str:
    if isinstance(exc, GRPCError):
        if exc.status is Status.CANCELLED:
            return "cancelled"
        if exc.status is Status.DEADLINE_EXCEEDED:
            return "expired"
        if exc.status is Status.FAILED_PRECONDITION:
            return "refused"
        if exc.status is Status.INVALID_ARGUMENT:
            return "invalid"
    if isinstance(exc, (StreamTerminatedError, OSError, NotOpened)):
        return "dropped"
    return "dropped"


# -- the sender --------------------------------------------------------------


async def run_sender(engine: _engine.Engine, record: _engine._Transfer) -> None:
    """Open the sender's streams until the transfer ends."""
    delay = 0.0
    while engine._channel_live(record):
        if delay:
            if not await engine._channel_wait(record, delay):
                return
        delay = 1.0 if delay == 0.0 else min(delay * 2, _BACKOFF_CAP)
        if await _sender_once(engine, record) != AGAIN:
            return


async def _sender_once(engine: _engine.Engine, record: _engine._Transfer) -> int:
    rules = record.sender_rules
    source = record.source
    private = record.private_key
    if rules is None or source is None or private is None:
        _sender_fail(engine, record, "source_changed")
        return STOP
    if not rules.can_start():
        _sender_fail(engine, record, "connection_lost")
        return STOP
    try:
        await engine._run_thread(_engine._locked, record.op_lock, source.unchanged)
    except _source.SourceChanged:
        _sender_fail(engine, record, "source_changed")
        return STOP
    try:
        secret = private.shared_secret(record.peer_public_key)
    except _seal.SealError as exc:
        _sender_fail(engine, record, exc.reason)
        return STOP

    try:
        conn = await open_stream(engine, record)
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        return await _sender_ended(engine, record, exc)
    if not engine._channel_live(record):
        await conn.close()
        return STOP
    record.conn = conn
    _arm_stall(engine, record, conn)

    start_nonce = secrets.token_bytes(_seal.NONCE_BYTES)
    try:
        connection_rules = rules.note_start(_engine._now())
    except _records.RecordError as exc:
        _sender_fail(engine, record, exc.reason)
        await engine._close_channel(record)
        return STOP
    conn.rules = connection_rules
    try:
        await conn.send_record(
            _records.encode_record(
                local_pb2.TransferRecord(
                    start=local_pb2.TransferStart(
                        offer_id=record.offer_id,
                        token=record.token,
                        nonce=start_nonce,
                    )
                )
            )
        )
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        return await _sender_ended(engine, record, exc)
    ready, outcome = await _sender_ready(engine, record, conn)
    if ready is None:
        return outcome
    try:
        session = _seal.SealSession(
            secret,
            record.offer_id,
            start_nonce,
            bytes(ready.nonce),
            sender=True,
        )
        resume_body = session.open_body(bytes(ready.resume))
        if resume_body.WhichOneof("body") != "resume":
            raise _records.RecordError("protocol_error", "Ready without a Resume")
    except BaseException:
        _sender_fail(engine, record, "protocol_error")
        return STOP
    offset = resume_body.resume.offset
    previous = rules.acked_offset
    try:
        connection_rules.check_ready(offset)
    except _records.RecordError as exc:
        _sender_fail(engine, record, exc.reason)
        return STOP
    record.session = session
    if record.state is TransferState.ACCEPTED:
        record.state = TransferState.TRANSFERRING
        engine._cancel_timer(record)
        _start_lifetimes(engine, record)
    if offset > previous:
        engine._mark_progress(record)

    queue: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
    reader: asyncio.Task[None] = engine._track(
        asyncio.get_running_loop().create_task(_read_bodies(conn, session, queue))
    )
    conn.workers.append(reader)

    return await _sender_send_data(engine, record, conn, session, offset, queue)


async def _sender_ready(
    engine: _engine.Engine, record: _engine._Transfer, conn: Conn
) -> tuple[local_pb2.TransferReady | None, int]:
    recv: asyncio.Future[bytes] = asyncio.ensure_future(conn.recv_record())
    timer: asyncio.Future[None] = asyncio.ensure_future(
        _engine._sleep(_policy.READY_TIMEOUT)
    )
    try:
        waiting: set[asyncio.Future[Any]] = {recv, timer}
        done, _ = await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
    except asyncio.CancelledError:
        for task in (recv, timer):
            task.cancel()
            task.add_done_callback(_discard)
        raise
    if timer in done and recv not in done:
        conn.late_ready = True
        recv.cancel()
        recv.add_done_callback(_discard)
        await engine._close_channel(record)
        return None, AGAIN
    timer.cancel()
    timer.add_done_callback(_discard)
    try:
        raw = recv.result()
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        return None, await _sender_ended(engine, record, exc)
    try:
        rec = _records.decode_record(raw)
    except _records.RecordError:
        _sender_fail(engine, record, "protocol_error")
        return None, STOP
    which = rec.WhichOneof("record")
    if which == "abort":
        abort = rec.abort
        if (
            abort.reason not in _CLEAR_ABORT
            or len(abort.detail.encode("utf-8")) > _policy.MAX_DETAIL_BYTES
        ):
            _sender_fail(engine, record, "protocol_error")
        else:
            future = _abort_end(engine, record, abort.reason)
            await _close_lost_connection(engine, record, future)
        return None, STOP
    if which != "ready":
        _sender_fail(engine, record, "protocol_error")
        return None, STOP
    conn.ready_seen = True
    return rec.ready, CONTINUE


async def _read_bodies(
    conn: Conn,
    session: _seal.SealSession,
    queue: asyncio.Queue[tuple[str, Any]],
) -> None:
    try:
        while True:
            raw = await conn.recv_record()
            try:
                body = session.open_record(raw)
            except (_seal.SealError, _records.RecordError) as exc:
                await queue.put(("error", exc))
                return
            await queue.put(("body", body))
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        await queue.put(("error", exc))


async def _sender_send_data(
    engine: _engine.Engine,
    record: _engine._Transfer,
    conn: Conn,
    session: _seal.SealSession,
    offset: int,
    queue: asyncio.Queue[tuple[str, Any]],
) -> int:
    source = record.source
    rules = conn.rules
    if source is None or rules is None:
        _sender_fail(engine, record, "source_changed")
        return STOP
    size = record.size
    off = offset
    while off < size:
        outcome = await _drain_sender(engine, record, conn, queue)
        if outcome != CONTINUE:
            return outcome
        length = min(_policy.BLOCK_SIZE, size - off)
        try:
            block = await engine._run_thread(
                _engine._locked, record.op_lock, source.read_block, off, length
            )
        except _source.SourceChanged:
            _sender_fail(engine, record, "source_changed")
            return STOP
        try:
            rules.note_data(off, length)
        except _records.RecordError as exc:
            _sender_fail(engine, record, exc.reason)
            return STOP
        body = local_pb2.SealedBody(data=local_pb2.TransferData(offset=off, data=block))
        try:
            await conn.seal_and_send(session, body)
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            return await _sender_ended(
                engine, record, await _send_failed(conn, exc, queue)
            )
        off += length
    try:
        await engine._run_thread(_engine._locked, record.op_lock, source.unchanged)
    except _source.SourceChanged:
        _sender_fail(engine, record, "source_changed")
        return STOP
    try:
        await conn.seal_and_send(
            session, local_pb2.SealedBody(end=local_pb2.TransferEnd())
        )
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        return await _sender_ended(engine, record, await _send_failed(conn, exc, queue))
    rules.note_end()
    while True:
        kind, value = await queue.get()
        outcome = await _sender_body(engine, record, conn, kind, value)
        if outcome != CONTINUE:
            return outcome


async def _drain_sender(
    engine: _engine.Engine,
    record: _engine._Transfer,
    conn: Conn,
    queue: asyncio.Queue[tuple[str, Any]],
) -> int:
    while True:
        try:
            kind, value = queue.get_nowait()
        except asyncio.QueueEmpty:
            return CONTINUE
        outcome = await _sender_body(engine, record, conn, kind, value)
        if outcome != CONTINUE:
            return outcome


async def _sender_body(
    engine: _engine.Engine,
    record: _engine._Transfer,
    conn: Conn,
    kind: str,
    value: Any,
) -> int:
    if kind == "error":
        exc = cast("BaseException", value)
        if isinstance(exc, (_seal.SealError, _records.RecordError)):
            # checksum_mismatch is the receiver's reason; the sender's own
            # record checks end a broken body with protocol_error.
            _sender_fail(engine, record, "protocol_error")
            return STOP
        return await _sender_ended(engine, record, exc)
    body = cast("local_pb2.SealedBody", value)
    which = body.WhichOneof("body")
    rules = conn.rules
    sender = record.sender_rules
    if rules is None or sender is None:
        _sender_fail(engine, record, "protocol_error")
        return STOP
    if which == "ack":
        offset = body.ack.offset
        previous = sender.acked_offset
        try:
            rules.check_ack(offset, _engine._now())
        except _records.RecordError as exc:
            _sender_fail(engine, record, exc.reason)
            return STOP
        if sender.acked_offset > previous:
            engine._mark_progress(record)
        return CONTINUE
    if which == "done":
        try:
            rules.check_done(body)
        except _records.RecordError as exc:
            _sender_fail(engine, record, exc.reason)
            return STOP
        record.awaiting_result = True
        engine._mark_progress(record)
        engine._start_timer(record, engine._resume(), engine._result_timeout)
        await engine._close_channel(record)
        return STOP
    if which == "abort":
        if body.abort.reason not in _SEALED_ABORT:
            _sender_fail(engine, record, "protocol_error")
            return STOP
        future = _abort_end(engine, record, body.abort.reason)
        await _close_lost_connection(engine, record, future)
        return STOP
    _sender_fail(engine, record, "protocol_error")
    return STOP


async def _sender_ended(
    engine: _engine.Engine, record: _engine._Transfer, exc: BaseException
) -> int:
    conn = record.conn
    late = conn is not None and conn.late_ready
    if conn is not None:
        if conn.direct:
            exc = conn.direct_ending(exc)
        elif not isinstance(exc, GRPCError):
            exc = await _stream_status(conn.stream, exc)
    if late:
        await engine._close_channel(record)
        return AGAIN
    if isinstance(exc, _records.RecordError):
        _sender_fail(engine, record, "protocol_error")
        return STOP
    kind = _stream_kind(exc)
    future: asyncio.Future[None] | None = None
    if kind == "cancelled":
        future = engine._start_local_end(
            record,
            TransferState.CANCELLED,
            "cancelled",
            event=FileEventKind.CANCELLED,
        )
    elif kind == "expired":
        future = engine._start_local_end(
            record,
            TransferState.EXPIRED,
            "expired",
            event=FileEventKind.EXPIRED,
        )
    elif kind == "refused":
        future = engine._start_fail_outgoing(record, "connection_lost")
    elif kind == "invalid":
        future = engine._start_fail_outgoing(record, "protocol_error")
    else:
        await engine._close_channel(record)
        return AGAIN
    if future is None:
        await engine._close_channel(record)
    return STOP


def _sender_fail(
    engine: _engine.Engine, record: _engine._Transfer, reason: str
) -> None:
    engine._start_fail_outgoing(record, reason)


def _abort_end(
    engine: _engine.Engine, record: _engine._Transfer, reason: str
) -> asyncio.Future[None] | None:
    return engine._start_abort_end(record, reason)


async def _close_lost_connection(
    engine: _engine.Engine,
    record: _engine._Transfer,
    future: asyncio.Future[None] | None,
) -> None:
    if future is None:
        await engine._close_channel(record)


# -- the receiver ------------------------------------------------------------


async def run_receiver(engine: _engine.Engine, record: _engine._Transfer) -> None:
    """Open the receiver's streams until the transfer ends."""
    delay = 0.0
    while engine._channel_live(record):
        if delay:
            if not await engine._channel_wait(record, delay):
                return
        delay = 1.0 if delay == 0.0 else min(delay * 2, _BACKOFF_CAP)
        if await _receiver_once(engine, record) != AGAIN:
            return


async def _receiver_once(engine: _engine.Engine, record: _engine._Transfer) -> int:
    try:
        conn = await open_stream(engine, record)
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        return await _receiver_ended(engine, record, exc)
    if not engine._channel_live(record):
        await conn.close()
        return STOP
    record.conn = conn
    _arm_stall(engine, record, conn)
    session: _seal.SealSession | None = None
    try:
        while True:
            raw = await conn.recv_record()
            try:
                rec = _records.decode_record(raw)
            except _records.RecordError:
                future = _begin_recv_fail(
                    engine, record, conn, "protocol_error", 0, session
                )
                await _close_lost_connection(engine, record, future)
                return STOP
            which = rec.WhichOneof("record")
            if which == "abort":
                if session is not None or conn.ready_sent:
                    future = _begin_recv_fail(
                        engine, record, conn, "protocol_error", 0, session
                    )
                    await _close_lost_connection(engine, record, future)
                    return STOP
                abort = rec.abort
                if (
                    abort.reason not in _CLEAR_ABORT
                    or len(abort.detail.encode("utf-8")) > _policy.MAX_DETAIL_BYTES
                ):
                    future = _begin_recv_fail(
                        engine, record, conn, "protocol_error", 0, None
                    )
                    await _close_lost_connection(engine, record, future)
                    return STOP
                future = _abort_end(engine, record, abort.reason)
                await _close_lost_connection(engine, record, future)
                return STOP
            if which == "start":
                if session is not None:
                    future = _begin_recv_fail(
                        engine, record, conn, "protocol_error", 0, session
                    )
                    await _close_lost_connection(engine, record, future)
                    return STOP
                outcome, session = await _handle_start(engine, record, conn, rec)
                if outcome != CONTINUE:
                    return outcome
                continue
            if which != "sealed":
                future = _begin_recv_fail(
                    engine, record, conn, "protocol_error", 0, session
                )
                await _close_lost_connection(engine, record, future)
                return STOP
            if session is None:
                future = _begin_recv_fail(
                    engine, record, conn, "protocol_error", 0, None
                )
                await _close_lost_connection(engine, record, future)
                return STOP
            try:
                body = session.open_body(bytes(rec.sealed))
            except _seal.NotAuthentic:
                future = _begin_recv_fail(
                    engine, record, conn, "checksum_mismatch", _REPORT_CONTENT, session
                )
                await _close_lost_connection(engine, record, future)
                return STOP
            except _records.RecordError:
                future = _begin_recv_fail(
                    engine, record, conn, "protocol_error", 0, session
                )
                await _close_lost_connection(engine, record, future)
                return STOP
            outcome = await _receiver_body(engine, record, conn, session, body)
            if outcome != CONTINUE:
                return outcome
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        return await _receiver_ended(engine, record, exc)


async def _report_progress(
    engine: _engine.Engine,
    record: _engine._Transfer,
    conn: Conn,
    offset: int,
) -> int:
    """Report a direct-transport receiver's verified offset to the Broker."""
    if not conn.direct:
        return CONTINUE
    try:
        await engine._stub.ReportFileProgress(
            local_pb2.ReportFileProgressRequest(
                agent_id=engine._agent_id,
                offer_id=record.offer_id,
                verified_offset=offset,
            )
        )
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        future: asyncio.Future[None] | None
        if isinstance(exc, GRPCError) and exc.status is Status.CANCELLED:
            future = engine._start_local_end(
                record,
                TransferState.CANCELLED,
                "cancelled",
                event=FileEventKind.CANCELLED,
            )
        elif isinstance(exc, GRPCError) and exc.status is Status.DEADLINE_EXCEEDED:
            future = engine._start_local_end(
                record,
                TransferState.EXPIRED,
                "expired",
                event=FileEventKind.EXPIRED,
            )
        else:
            future = engine._start_fail_incoming(
                record,
                "connection_lost",
                None,
                result=("failed", "connection_lost", False),
            )
        if future is None:
            await engine._close_channel(record)
        return STOP
    conn.last_report_at = _engine._now()
    conn.last_reported = offset
    return CONTINUE


async def _handle_start(
    engine: _engine.Engine,
    record: _engine._Transfer,
    conn: Conn,
    rec: local_pb2.TransferRecord,
) -> tuple[int, _seal.SealSession | None]:
    start = rec.start
    if record.state is TransferState.COMPLETED:
        if len(record.token) == 32 and hmac.compare_digest(
            record.token, bytes(start.token)
        ):
            await engine._notify_result(record, "completed", "", False)
        await engine._close_channel(record, terminal=True)
        return STOP, None
    if record.direct_choice == "direct":
        await engine._close_channel(record, terminal=False)
        return STOP, None
    try:
        _records.Receiver(offer_id=record.offer_id, size=record.size).check_start(rec)
    except _records.RecordError:
        future = _begin_recv_fail(engine, record, conn, "protocol_error", 0, None)
        await _close_lost_connection(engine, record, future)
        return STOP, None
    if len(record.token) != 32 or not hmac.compare_digest(
        record.token, bytes(start.token)
    ):
        future = _begin_recv_fail(
            engine, record, conn, "token_rejected", _REPORT_TOKEN, None
        )
        await _close_lost_connection(engine, record, future)
        return STOP, None
    offer = record.offer
    private = record.private_key
    if (
        len(start.nonce) != _seal.NONCE_BYTES
        or offer is None
        or len(offer.key) != _seal.KEY_BYTES
        or private is None
    ):
        future = _begin_recv_fail(engine, record, conn, "protocol_error", 0, None)
        await _close_lost_connection(engine, record, future)
        return STOP, None
    try:
        secret = private.shared_secret(bytes(offer.key))
    except _seal.SealError as exc:
        future = _begin_recv_fail(engine, record, conn, exc.reason, 0, None)
        await _close_lost_connection(engine, record, future)
        return STOP, None
    part = record.part
    if part is None:
        future = _begin_recv_fail(engine, record, conn, "protocol_error", 0, None)
        await _close_lost_connection(engine, record, future)
        return STOP, None
    from . import _direct

    if not await _direct.claim_sealed(engine, record):
        return STOP, None
    ready_nonce = secrets.token_bytes(_seal.NONCE_BYTES)
    try:
        session = _seal.SealSession(
            secret,
            record.offer_id,
            bytes(start.nonce),
            ready_nonce,
            sender=False,
        )
        verified = part.verified
        resume = session.seal_body(
            local_pb2.SealedBody(resume=local_pb2.TransferResume(offset=verified))
        )
        ready = _records.encode_record(
            local_pb2.TransferRecord(
                ready=local_pb2.TransferReady(nonce=ready_nonce, resume=resume)
            )
        )
        await conn.send_record(ready)
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        return await _receiver_ended(engine, record, exc), None
    conn.ready_sent = True
    conn.receiver = _records.Receiver(
        offer_id=record.offer_id, size=record.size, offset=verified
    )
    conn.last_ack = verified
    conn.ack_schedule = _records.AckSchedule(now=_engine._now(), offset=verified)
    if record.state is TransferState.ACCEPTED:
        record.state = TransferState.TRANSFERRING
        engine._cancel_timer(record)
        _start_lifetimes(engine, record)
    record.session = session
    if await _report_progress(engine, record, conn, verified) != CONTINUE:
        return STOP, None
    _arm_ack(engine, record, conn, session)
    return CONTINUE, session


async def _receiver_body(
    engine: _engine.Engine,
    record: _engine._Transfer,
    conn: Conn,
    session: _seal.SealSession,
    body: local_pb2.SealedBody,
) -> int:
    which = body.WhichOneof("body")
    if which == "data":
        part = record.part
        if part is None:
            future = _begin_recv_fail(engine, record, conn, "write_failed", 0, session)
            await _close_lost_connection(engine, record, future)
            return STOP
        try:
            receiver = conn.receiver
            if receiver is None:
                raise _records.RecordError(
                    "protocol_error", "a Data record before Ready"
                )
            receiver.check_data(body)
        except _records.RecordError as exc:
            report = _REPORT_CONTENT if exc.reason == "checksum_mismatch" else 0
            future = _begin_recv_fail(engine, record, conn, exc.reason, report, session)
            await _close_lost_connection(engine, record, future)
            return STOP
        offset = body.data.offset
        data = bytes(body.data.data)
        try:
            await engine._run_thread(
                _engine._locked, record.op_lock, part.write_at, offset, data
            )
        except _part.SizeMismatch:
            future = _begin_recv_fail(engine, record, conn, "size_mismatch", 0, session)
            await _close_lost_connection(engine, record, future)
            return STOP
        except _quota.NoSpace:
            future = _begin_recv_fail(engine, record, conn, "no_space", 0, session)
            await _close_lost_connection(engine, record, future)
            return STOP
        except _part.WriteFailed:
            future = _begin_recv_fail(engine, record, conn, "write_failed", 0, session)
            await _close_lost_connection(engine, record, future)
            return STOP
        end = offset + len(data)
        engine._mark_progress(record)
        if conn.direct and end > conn.last_reported:
            interval = min(1.0, engine._resume() / 2.0)
            if _engine._now() - conn.last_report_at >= interval:
                if await _report_progress(engine, record, conn, end) != CONTINUE:
                    return STOP
        schedule = conn.ack_schedule
        if schedule is not None and schedule.on_written(now=_engine._now(), offset=end):
            if await _send_ack(engine, record, conn, session, end) != CONTINUE:
                return STOP
        return CONTINUE
    if which == "end":
        return await _receiver_end(engine, record, conn, session)
    if which == "abort":
        if body.abort.reason not in _SEALED_ABORT:
            future = _begin_recv_fail(
                engine, record, conn, "protocol_error", 0, session
            )
            await _close_lost_connection(engine, record, future)
            return STOP
        future = _abort_end(engine, record, body.abort.reason)
        await _close_lost_connection(engine, record, future)
        return STOP
    future = _begin_recv_fail(engine, record, conn, "protocol_error", 0, session)
    await _close_lost_connection(engine, record, future)
    return STOP


async def _receiver_end(
    engine: _engine.Engine,
    record: _engine._Transfer,
    conn: Conn,
    session: _seal.SealSession,
) -> int:
    part = record.part
    if part is None:
        future = _begin_recv_fail(engine, record, conn, "write_failed", 0, session)
        await _close_lost_connection(engine, record, future)
        return STOP
    verified = part.verified
    if verified != record.size:
        future = _begin_recv_fail(engine, record, conn, "size_mismatch", 0, session)
        await _close_lost_connection(engine, record, future)
        return STOP
    if await _report_progress(engine, record, conn, verified) != CONTINUE:
        return STOP
    schedule = conn.ack_schedule
    if schedule is not None and schedule.on_end(now=_engine._now(), offset=verified):
        if await _send_ack(engine, record, conn, session, verified) != CONTINUE:
            return STOP
    if record.publishing:
        return STOP
    if engine._closed or not engine._channel_live(record):
        # The agent is closing or the transfer ended while the last Ack was
        # sent.
        await engine._close_channel(record)
        return STOP
    record.publishing = True
    try:
        path = await engine._run_thread(
            _engine._locked,
            record.op_lock,
            part.finish,
            record.sha256,
            on_cancel=lambda finished: engine._finalize_published(record, finished),
        )
    except asyncio.CancelledError:
        record.publishing = False
        raise
    except _part.ChecksumMismatch:
        record.publishing = False
        future = _begin_recv_fail(
            engine, record, conn, "checksum_mismatch", _REPORT_CONTENT, session
        )
        await _close_lost_connection(engine, record, future)
        return STOP
    except _part.SizeMismatch:
        record.publishing = False
        future = _begin_recv_fail(engine, record, conn, "size_mismatch", 0, session)
        await _close_lost_connection(engine, record, future)
        return STOP
    except _quota.NoSpace:
        record.publishing = False
        future = _begin_recv_fail(engine, record, conn, "no_space", 0, session)
        await _close_lost_connection(engine, record, future)
        return STOP
    except _part.WriteFailed:
        record.publishing = False
        future = _begin_recv_fail(engine, record, conn, "write_failed", 0, session)
        await _close_lost_connection(engine, record, future)
        return STOP
    try:
        try:
            await conn.seal_and_send(
                session, local_pb2.SealedBody(done=local_pb2.TransferDone())
            )
        except Exception:
            pass
        await conn.finish()
    except asyncio.CancelledError:
        engine._finalize_published(record, path)
        raise
    engine._start_complete_received(record, path)
    return STOP


async def _send_ack(
    engine: _engine.Engine,
    record: _engine._Transfer,
    conn: Conn,
    session: _seal.SealSession,
    offset: int,
) -> int:
    async with conn.ack_lock:
        if offset <= conn.last_ack:
            return CONTINUE
        try:
            await conn.seal_and_send(
                session,
                local_pb2.SealedBody(ack=local_pb2.TransferAck(offset=offset)),
            )
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            return await _receiver_ended(engine, record, exc)
        if offset > conn.last_ack:
            conn.last_ack = offset
    return CONTINUE


def _begin_recv_fail(
    engine: _engine.Engine,
    record: _engine._Transfer,
    conn: Conn,
    reason: str,
    report: int,
    session: _seal.SealSession | None,
) -> asyncio.Future[None] | None:
    security = reason in _offercheck.SECURITY_REASONS
    if report == 0:
        if reason in ("checksum_mismatch", "size_mismatch"):
            report = _REPORT_CONTENT
        elif reason == "token_rejected":
            report = _REPORT_TOKEN

    async def abort() -> None:
        if session is not None and conn.ready_sent:
            try:
                await conn.seal_and_send(
                    session,
                    local_pb2.SealedBody(abort=local_pb2.TransferAbort(reason=reason)),
                )
            except Exception:
                pass
        else:
            clear = reason if reason in _CLEAR_ABORT else "protocol_error"
            try:
                await conn.send_record(
                    _records.encode_record(
                        local_pb2.TransferRecord(
                            abort=local_pb2.TransferAbort(reason=clear)
                        )
                    )
                )
            except Exception:
                pass

    return engine._start_fail_incoming(
        record,
        reason,
        report or None,
        result=("failed", reason, security),
        pre=abort,
    )


async def _receiver_ended(
    engine: _engine.Engine, record: _engine._Transfer, exc: BaseException
) -> int:
    if record.direct_choice == "direct":
        await engine._close_channel(record, terminal=False)
        return STOP
    conn = record.conn
    if conn is not None:
        if conn.direct:
            exc = conn.direct_ending(exc)
        elif not isinstance(exc, GRPCError):
            exc = await _stream_status(conn.stream, exc)
    if isinstance(exc, _records.RecordError):
        end_future = engine._start_fail_incoming(
            record,
            "protocol_error",
            None,
            result=("failed", "protocol_error", False),
        )
        if end_future is None:
            await engine._close_channel(record)
        return STOP
    kind = _stream_kind(exc)
    future: asyncio.Future[None] | None = None
    if kind == "cancelled":
        future = engine._start_local_end(
            record,
            TransferState.CANCELLED,
            "cancelled",
            event=FileEventKind.CANCELLED,
        )
    elif kind == "expired":
        future = engine._start_local_end(
            record,
            TransferState.EXPIRED,
            "expired",
            event=FileEventKind.EXPIRED,
        )
    elif kind == "refused":
        future = engine._start_fail_incoming(
            record,
            "connection_lost",
            None,
            result=("failed", "connection_lost", False),
        )
    elif kind == "invalid":
        future = engine._start_fail_incoming(
            record,
            "protocol_error",
            None,
            result=("failed", "protocol_error", False),
        )
    else:
        await engine._close_channel(record)
        return AGAIN
    if future is None:
        await engine._close_channel(record)
    return STOP


# -- timers ------------------------------------------------------------------


def _start_lifetimes(engine: _engine.Engine, record: _engine._Transfer) -> None:
    engine._mark_progress(record)
    loop = asyncio.get_running_loop()
    record.channel_timers.append(
        engine._track(loop.create_task(_resume_watch(engine, record)))
    )
    record.channel_timers.append(
        engine._track(loop.create_task(_total_watch(engine, record)))
    )


async def _resume_watch(engine: _engine.Engine, record: _engine._Transfer) -> None:
    while engine._channel_live(record):
        base = record.progress or _engine._now()
        delay = base + engine._resume() - _engine._now()
        if delay > 0:
            await _engine._sleep(delay)
        if not engine._channel_live(record):
            return
        if record.progress > base:
            continue
        engine._start_channel_failed(record, "connection_lost")
        return


async def _total_watch(engine: _engine.Engine, record: _engine._Transfer) -> None:
    start = record.accept_time or _engine._now()
    delay = max(
        0.0,
        start + record.size // _policy.BLOCK_SIZE + engine._resume() - _engine._now(),
    )
    await _engine._sleep(delay)
    if engine._channel_live(record):
        engine._start_channel_failed(record, "connection_lost")


def _arm_stall(engine: _engine.Engine, record: _engine._Transfer, conn: Conn) -> None:
    async def watch() -> None:
        while not conn.closed and engine._channel_live(record):
            base = max(conn.opened, record.progress)
            delay = base + engine._stall_timeout() - _engine._now()
            if delay > 0:
                await _engine._sleep(delay)
            if conn.closed or not engine._channel_live(record):
                return
            if max(conn.opened, record.progress) > base:
                continue
            engine._start_channel_failed(record, "connection_lost")
            return

    loop = asyncio.get_running_loop()
    conn.timers.append(engine._track(loop.create_task(watch())))


def _arm_ack(
    engine: _engine.Engine,
    record: _engine._Transfer,
    conn: Conn,
    session: _seal.SealSession,
) -> None:
    async def tick() -> None:
        while not conn.closed and engine._channel_live(record):
            schedule = conn.ack_schedule
            if schedule is None:
                return
            delay = schedule.deadline - _engine._now()
            if delay > 0:
                await _engine._sleep(delay)
            if conn.closed or not engine._channel_live(record):
                return
            schedule = conn.ack_schedule
            if schedule is None:
                return
            now = _engine._now()
            if now < schedule.deadline:
                # An Ack during the sleep moved the next check later.
                continue
            part = record.part
            if part is None:
                return
            offset = part.verified
            if offset > conn.last_ack and schedule.on_written(now=now, offset=offset):
                if await _send_ack(engine, record, conn, session, offset) != CONTINUE:
                    return
                continue
            # Nothing to acknowledge: check again one interval later.
            schedule.defer(now)

    loop = asyncio.get_running_loop()
    conn.timers.append(engine._track(loop.create_task(tick())))
