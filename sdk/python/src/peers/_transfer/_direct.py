"""Direct copy between two same-user adapters of one Broker.

The receiving adapter listens on a private Unix socket named in its accept and
the sending adapter passes its read-only source descriptor over that socket
with SCM_RIGHTS.  The receiver verifies the descriptor, copies 64 KiB blocks
through the part file while checking their digests and the source's identity,
publishes the verified file and reports progress and the outcome to the Broker
and the sender.  A failed handshake before content moves falls back to the
sealed channel path.
"""

from __future__ import annotations

import asyncio
import fcntl
import hashlib
import hmac
import os
import socket
import stat
import struct
from array import array
from collections.abc import Callable
from typing import Any, cast

from grpclib.const import Status
from grpclib.exceptions import GRPCError

from .._localclient import _connection
from .._localpb import local_pb2
from .._types import FileEventKind, TransferState
from . import _engine, _offercheck, _part, _policy, _quota, _records, _seal, _source

_HEADER_BYTES = 4
_MAX_FRAME_BYTES = 256 << 20
_FIRST_CHUNK_BYTES = 4096
_HANDOFF_MAX_FRAME_BYTES = 4096
_REPORT_CONTENT = local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH
_SECURITY = _offercheck.SECURITY_REASONS
_ACTIVE_STATES = (TransferState.ACCEPTED, TransferState.TRANSFERRING)
_IDentity = tuple[int, int, int, int, int, int, int, int]


class HandshakeError(Exception):
    """A direct-copy handshake the receiver refused before content moved."""


class FrameError(Exception):
    """A direct-copy socket frame that does not decode or is out of bounds."""


class HandoffGrantError(FrameError):
    """A handoff grant frame that failed after a descriptor was received."""

    def __init__(self, message: str, *, fd_seen: bool = False) -> None:
        super().__init__(message)
        self.fd_seen = fd_seen


# -- framed direct-copy messages ---------------------------------------------


async def _wait_fd(sock: socket.socket, *, write: bool) -> None:
    """Wait until *sock* is ready for reading or writing on the running loop."""
    loop = asyncio.get_running_loop()
    future: asyncio.Future[None] = loop.create_future()
    fd = sock.fileno()

    def ready() -> None:
        if not future.done():
            future.set_result(None)

    if write:
        loop.add_writer(fd, ready)
    else:
        loop.add_reader(fd, ready)
    try:
        await future
    finally:
        if write:
            loop.remove_writer(fd)
        else:
            loop.remove_reader(fd)


async def send_bytes(sock: socket.socket, data: bytes | bytearray) -> None:
    """Write every byte of *data* to a non-blocking socket."""
    view = memoryview(data)
    while view:
        try:
            sent = sock.send(view)
        except BlockingIOError:
            await _wait_fd(sock, write=True)
            continue
        except InterruptedError:
            continue
        if sent <= 0:
            raise ConnectionError("the socket closed while sending")
        view = view[sent:]


def _encode_frame(message: local_pb2.DirectCopyMessage) -> bytes:
    body = cast("bytes", message.SerializeToString())
    if not body or len(body) > _MAX_FRAME_BYTES:
        raise FrameError("the direct-copy message is too large or empty")
    return len(body).to_bytes(_HEADER_BYTES, "big") + body


async def send_frame(sock: socket.socket, message: local_pb2.DirectCopyMessage) -> None:
    """Send one framed direct-copy message without ancillary data."""
    await send_bytes(sock, _encode_frame(message))


async def send_frame_with_fd(
    sock: socket.socket, message: local_pb2.DirectCopyMessage, fd: int
) -> None:
    """Send one framed message, attaching *fd* to its first bytes."""
    frame = _encode_frame(message)
    first = frame[:_FIRST_CHUNK_BYTES]
    ancdata = [
        (socket.SOL_SOCKET, socket.SCM_RIGHTS, array("i", [fd])),
    ]
    while True:
        try:
            sent = sock.sendmsg([first], ancdata)
        except BlockingIOError:
            await _wait_fd(sock, write=True)
            continue
        except InterruptedError:
            continue
        break
    if sent <= 0:
        raise ConnectionError("the socket closed while sending the source")
    if sent < len(frame):
        await send_bytes(sock, frame[sent:])


async def _recv_some(sock: socket.socket, size: int) -> bytes:
    while True:
        try:
            return sock.recv(size)
        except BlockingIOError:
            await _wait_fd(sock, write=False)
            continue
        except InterruptedError:
            continue


async def _recv_exact(sock: socket.socket, size: int) -> bytes:
    buffer = bytearray()
    while len(buffer) < size:
        chunk = await _recv_some(sock, size - len(buffer))
        if not chunk:
            raise EOFError("the direct-copy socket ended")
        buffer.extend(chunk)
    return bytes(buffer)


async def _parse_frame_prefix(
    sock: socket.socket, first: bytes
) -> local_pb2.DirectCopyMessage:
    if len(first) >= _HEADER_BYTES:
        header = first[:_HEADER_BYTES]
    else:
        header = first + await _recv_exact(sock, _HEADER_BYTES - len(first))
    length = int.from_bytes(header, "big")
    if length == 0 or length > _MAX_FRAME_BYTES:
        raise FrameError("the direct-copy frame is out of bounds")
    body = bytearray()
    if len(first) > _HEADER_BYTES:
        body.extend(first[_HEADER_BYTES:])
    if len(body) > length:
        raise FrameError("the direct-copy frame carries trailing bytes")
    if len(body) < length:
        body.extend(await _recv_exact(sock, length - len(body)))
    message = local_pb2.DirectCopyMessage()
    try:
        message.ParseFromString(bytes(body))
    except Exception as exc:
        raise FrameError(f"the direct-copy frame does not decode: {exc}") from exc
    if message.WhichOneof("msg") is None:
        raise FrameError("the direct-copy frame carries no message")
    return message


async def recv_frame(sock: socket.socket) -> local_pb2.DirectCopyMessage:
    """Read one framed direct-copy message without ancillary data."""
    header = await _recv_exact(sock, _HEADER_BYTES)
    length = int.from_bytes(header, "big")
    if length == 0 or length > _MAX_FRAME_BYTES:
        raise FrameError("the direct-copy frame is out of bounds")
    body = await _recv_exact(sock, length)
    message = local_pb2.DirectCopyMessage()
    try:
        message.ParseFromString(body)
    except Exception as exc:
        raise FrameError(f"the direct-copy frame does not decode: {exc}") from exc
    if message.WhichOneof("msg") is None:
        raise FrameError("the direct-copy frame carries no message")
    return message


async def recv_source(sock: socket.socket) -> tuple[local_pb2.DirectCopySource, int]:
    """Read the sender's first frame and its SCM_RIGHTS source descriptor."""
    item_size = struct.calcsize("i")
    ancsize = socket.CMSG_SPACE(item_size * 4)
    while True:
        try:
            data, ancdata, _flags, _addr = sock.recvmsg(4096, ancsize)
        except BlockingIOError:
            await _wait_fd(sock, write=False)
            continue
        except InterruptedError:
            continue
        break
    if not data:
        raise EOFError("the direct-copy socket ended")
    fds: list[int] = []
    for level, kind, value in ancdata:
        if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
            count = len(value) // item_size
            fds.extend(struct.unpack(f"{count}i", value[: count * item_size]))
    if not fds:
        raise HandshakeError("the source message carries no descriptor")
    fd = fds[0]
    for extra in fds[1:]:
        os.close(extra)
    try:
        os.set_inheritable(fd, False)
        message = await _parse_frame_prefix(sock, data)
        if message.WhichOneof("msg") != "source":
            raise HandshakeError("the first message carries no source")
        return message.source, fd
    except BaseException:
        os.close(fd)
        raise


# -- Broker direct-transport handoff -----------------------------------------


def _encode_handoff_hello(message: local_pb2.DirectTransferHello) -> bytes:
    body = cast("bytes", message.SerializeToString())
    if not body or len(body) > _HANDOFF_MAX_FRAME_BYTES:
        raise FrameError("the direct-transfer hello is too large or empty")
    return len(body).to_bytes(_HEADER_BYTES, "big") + body


async def send_handoff_hello(
    sock: socket.socket, message: local_pb2.DirectTransferHello
) -> None:
    """Send one framed ``DirectTransferHello`` on the handoff socket."""
    await send_bytes(sock, _encode_handoff_hello(message))


async def recv_handoff_grant(
    sock: socket.socket,
    on_fd: Callable[[], None] | None = None,
) -> tuple[local_pb2.DirectTransferGrant, int]:
    """Read the Broker's framed ``DirectTransferGrant`` and its socketpair fd.

    The descriptor may arrive in the same ``recvmsg`` as the frame or in an
    earlier or later one, so both the bytes and the first descriptor are
    collected until the whole frame is present.  Extra descriptors are closed.
    """
    item_size = struct.calcsize("i")
    ancsize = socket.CMSG_SPACE(item_size * 4)
    data = bytearray()
    fd = -1
    try:
        while True:
            try:
                chunk, ancdata, _flags, _addr = sock.recvmsg(4096, ancsize)
            except BlockingIOError:
                await _wait_fd(sock, write=False)
                continue
            except InterruptedError:
                continue
            if chunk:
                data.extend(chunk)
            for level, kind, value in ancdata:
                if level != socket.SOL_SOCKET or kind != socket.SCM_RIGHTS:
                    continue
                count = len(value) // item_size
                received = struct.unpack(f"{count}i", value[: count * item_size])
                for received_fd in received:
                    if fd < 0:
                        fd = received_fd
                        if on_fd is not None:
                            on_fd()
                    else:
                        os.close(received_fd)
            if not chunk:
                raise EOFError("the direct-transfer handoff socket ended")
            if len(data) < _HEADER_BYTES:
                continue
            length = int.from_bytes(data[:_HEADER_BYTES], "big")
            if length == 0 or length > _HANDOFF_MAX_FRAME_BYTES:
                raise FrameError("the direct-transfer grant is out of bounds")
            total = _HEADER_BYTES + length
            if len(data) < total:
                continue
            if len(data) > total:
                raise FrameError("the direct-transfer grant carries trailing bytes")
            if fd < 0:
                continue
            os.set_inheritable(fd, False)
            grant = local_pb2.DirectTransferGrant()
            try:
                grant.ParseFromString(bytes(data[_HEADER_BYTES:total]))
            except Exception as exc:
                raise FrameError(
                    f"the direct-transfer grant does not decode: {exc}"
                ) from exc
            return grant, fd
    except BaseException as exc:
        seen = fd >= 0
        if fd >= 0:
            os.close(fd)
        if isinstance(exc, asyncio.CancelledError):
            raise
        if seen and not isinstance(exc, HandoffGrantError):
            raise HandoffGrantError(str(exc), fd_seen=True) from exc
        raise


async def send_progress(sock: socket.socket, offset: int) -> None:
    """Send the receiver's verified offset to the sender."""
    await send_frame(
        sock,
        local_pb2.DirectCopyMessage(
            progress=local_pb2.DirectCopyProgress(verified_offset=offset)
        ),
    )


async def _send_outcome_best_effort(
    sock: socket.socket | None, outcome: str, reason: str, count: int
) -> None:
    if sock is None:
        return
    try:
        await send_frame(
            sock,
            local_pb2.DirectCopyMessage(
                outcome=local_pb2.DirectCopyOutcome(
                    outcome=outcome, reason=reason, bytes=count
                )
            ),
        )
    except asyncio.CancelledError:
        raise
    except (OSError, ConnectionError, FrameError, ValueError):
        pass


async def _send_terminal_outcome(
    record: _engine._Transfer,
    sock: socket.socket | None,
    outcome: str,
    reason: str,
    count: int,
) -> None:
    """Send one terminal outcome per direct copy."""
    if record.direct_outcome_sent:
        return
    record.direct_outcome_sent = True
    await _send_outcome_best_effort(sock, outcome, reason, count)


# -- source verification and block reading -----------------------------------


def _identity_from_stat(result: os.stat_result) -> _IDentity:
    return (
        result.st_dev,
        result.st_ino,
        result.st_size,
        result.st_mode & 0o7777,
        result.st_uid,
        result.st_gid,
        result.st_mtime_ns,
        result.st_ctime_ns,
    )


def _file_identity(fd: int) -> _IDentity:
    result = os.fstat(fd)
    if not stat.S_ISREG(result.st_mode):
        raise HandshakeError("the source is not a regular file")
    return _identity_from_stat(result)


def _expected_identity(source: local_pb2.DirectCopySource) -> _IDentity:
    info = source.stat
    return (
        info.dev,
        info.ino,
        info.size,
        info.mode,
        info.uid,
        info.gid,
        info.mtime_sec * 1_000_000_000 + info.mtime_nsec,
        info.ctime_sec * 1_000_000_000 + info.ctime_nsec,
    )


def verify_source(
    fd: int,
    offer: local_pb2.FileOffer,
    offer_id: str,
    sha256_hex: str,
    token: bytes,
    source: local_pb2.DirectCopySource,
) -> _IDentity:
    """Verify the source message and descriptor against the accepted offer."""
    if offer.delivery != _offercheck.DELIVERY_CHANNEL or not offer.HasField("owner"):
        raise HandshakeError("the offer is not a channel offer")
    if source.offer_id != offer_id:
        raise HandshakeError("the source names another offer")
    if (
        len(source.token) != 32
        or len(token) != 32
        or not hmac.compare_digest(source.token, token)
    ):
        raise HandshakeError("the source token does not match")
    if (
        source.size != offer.size
        or source.sha256 != offer.sha256
        or offer.sha256 != sha256_hex
    ):
        raise HandshakeError("the source metadata does not match the offer")
    block_count = (offer.size + _policy.BLOCK_SIZE - 1) // _policy.BLOCK_SIZE
    if len(source.block_sha256) != block_count:
        raise HandshakeError("the block digest count does not match the size")
    if any(len(digest) != 32 for digest in source.block_sha256):
        raise HandshakeError("a block digest is not 32 bytes")
    if not source.HasField("stat"):
        raise HandshakeError("the source message carries no stat")
    expected = _expected_identity(source)
    if (
        expected[2] != offer.size
        or expected[3] != offer.mode
        or expected[4] != offer.owner.uid
    ):
        raise HandshakeError("the source stat does not match the offer")
    flags = fcntl.fcntl(fd, fcntl.F_GETFL)
    if flags & os.O_ACCMODE != os.O_RDONLY:
        raise HandshakeError("the source descriptor is not read-only")
    if _file_identity(fd) != expected:
        raise HandshakeError("the descriptor stat differs from the source message")
    return expected


def _read_direct_block(
    fd: int,
    expected: _IDentity,
    offset: int,
    length: int,
    digest: bytes,
) -> bytes:
    """Read and verify one block and the source identity around it."""
    try:
        if _file_identity(fd) != expected:
            raise _source.SourceChanged("the source identity changed")
        data = os.pread(fd, length, offset)
        if len(data) != length:
            raise _source.SourceChanged("the source ended before its size")
        if hashlib.sha256(data).digest() != digest:
            raise _source.SourceChanged("a block differs from its digest")
        if _file_identity(fd) != expected:
            raise _source.SourceChanged("the source identity changed")
        return data
    except (OSError, HandshakeError) as exc:
        raise _source.SourceChanged(str(exc)) from exc


# -- accounting and lifetimes ------------------------------------------------


def _close_socket(sock: socket.socket | None) -> None:
    if sock is None:
        return
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    try:
        sock.close()
    except OSError:
        pass


def _sender_live(engine: _engine.Engine, record: _engine._Transfer) -> bool:
    return (
        not engine._closed and record.state in _ACTIVE_STATES and not record.publishing
    )


def _task(
    engine: _engine.Engine, record: _engine._Transfer, coro: Any
) -> asyncio.Task[Any]:
    task: asyncio.Task[Any] = engine._track(
        asyncio.get_running_loop().create_task(coro)
    )
    record.direct_tasks.append(task)

    def done(finished: asyncio.Task[Any]) -> None:
        if finished in record.direct_tasks:
            record.direct_tasks.remove(finished)

    task.add_done_callback(done)
    return task


def _active(engine: _engine.Engine, record: _engine._Transfer) -> bool:
    return (
        not engine._closed and record.state in _ACTIVE_STATES and not record.publishing
    )


def _start_lifetimes(engine: _engine.Engine, record: _engine._Transfer) -> None:
    if record.direct_timers_started:
        return
    record.direct_timers_started = True
    engine._mark_progress(record)
    _task(engine, record, _resume_watch(engine, record))
    _task(engine, record, _total_watch(engine, record))


async def _resume_watch(engine: _engine.Engine, record: _engine._Transfer) -> None:
    while _active(engine, record) and not record.direct_full:
        base = record.progress or _engine._now()
        delay = base + engine._resume() - _engine._now()
        if delay > 0:
            await _engine._sleep(delay)
        if not _active(engine, record) or record.direct_full:
            return
        if record.progress > base:
            continue
        await _lifetime_fail(engine, record, "connection_lost")
        return


async def _total_watch(engine: _engine.Engine, record: _engine._Transfer) -> None:
    start = record.accept_time or _engine._now()
    delay = max(
        0.0,
        start + record.size // _policy.BLOCK_SIZE + engine._resume() - _engine._now(),
    )
    await _engine._sleep(delay)
    if _active(engine, record):
        await _lifetime_fail(engine, record, "connection_lost")


async def _lifetime_fail(
    engine: _engine.Engine, record: _engine._Transfer, reason: str
) -> None:
    if not _active(engine, record):
        return
    if record.incoming:
        await _send_terminal_outcome(record, record.direct_conn, "failed", reason, 0)
        engine._start_fail_incoming(
            record,
            reason,
            None,
            result=("failed", reason, reason in _SECURITY),
        )
    else:
        engine._start_fail_outgoing(record, reason)


# -- receiver ----------------------------------------------------------------


def start_receiver(engine: _engine.Engine, record: _engine._Transfer) -> None:
    """Start accepting direct-copy connections for an accepted transfer."""
    if record.direct_listener is None or engine._closed:
        return
    _task(engine, record, _receiver_loop(engine, record))


def _receiver_can_listen(engine: _engine.Engine, record: _engine._Transfer) -> bool:
    return (
        not engine._closed
        and record.state in _ACTIVE_STATES
        and not record.publishing
        and record.direct_choice == ""
    )


async def _receiver_loop(engine: _engine.Engine, record: _engine._Transfer) -> None:
    while _receiver_can_listen(engine, record):
        listener = record.direct_listener
        if listener is None:
            return
        try:
            conn, _ = await asyncio.get_running_loop().sock_accept(listener.sock)
        except asyncio.CancelledError:
            raise
        except (OSError, ValueError):
            return
        conn.setblocking(False)
        if (
            not _receiver_can_listen(engine, record)
            or record.direct_listener is not listener
        ):
            _close_socket(conn)
            return
        record.direct_conn = conn
        keep_listening = await _receiver_conn(engine, record, listener, conn)
        if record.direct_choice == "direct":
            return
        if record.direct_conn is conn:
            record.direct_conn = None
        _close_socket(conn)
        if not keep_listening:
            return


async def _receiver_conn(
    engine: _engine.Engine,
    record: _engine._Transfer,
    listener: _connection.DirectListener,
    conn: socket.socket,
) -> bool:
    fd = -1
    try:
        try:
            uid = _connection.peer_uid(conn)
        except OSError:
            return True
        if uid != _connection.euid_of_process():
            return True
        try:
            source, fd = await recv_source(conn)
        except asyncio.CancelledError:
            raise
        except (HandshakeError, FrameError, EOFError, OSError, ValueError):
            return True
        if (
            not _receiver_can_listen(engine, record)
            or record.direct_listener is not listener
            or record.offer is None
        ):
            return False
        try:
            expected = verify_source(
                fd,
                record.offer,
                record.offer_id,
                record.sha256,
                record.direct_token,
                source,
            )
        except HandshakeError:
            return True
        # Send the handshake acknowledgement before claiming the direct path:
        # a sender that fails before receiving it falls back to the sealed path,
        # so the listener and the sealed stream must stay ready until it is
        # written.  The pending marker keeps the sealed path from claiming
        # while this send is in flight.
        wait = asyncio.Event()
        record.direct_ack_wait = wait
        record.direct_choice = "direct-pending"
        try:
            await send_progress(conn, 0)
        except asyncio.CancelledError:
            if record.direct_choice == "direct-pending":
                record.direct_choice = ""
            raise
        except BaseException:
            if record.direct_choice == "direct-pending":
                record.direct_choice = ""
            return True
        else:
            record.direct_ack_sent = True
        finally:
            if record.direct_ack_wait is wait:
                record.direct_ack_wait = None
            wait.set()
        if (
            engine._closed
            or record.state not in _ACTIVE_STATES
            or record.publishing
            or record.direct_listener is not listener
        ):
            if (
                record.state in (TransferState.CANCELLED, TransferState.EXPIRED)
                and record.direct_ack_sent
                and record.direct_conn is conn
            ):
                record.direct_choice = "direct"
            else:
                record.direct_choice = ""
            return False
        record.direct_choice = "direct"
        record.direct_conn = conn
        record.direct_listener = None
        await engine._run_thread(listener.close)
        await _stop_channel(engine, record)
        if record.state is TransferState.ACCEPTED:
            record.state = TransferState.TRANSFERRING
            engine._cancel_timer(record)
            engine._mark_progress(record)
            _start_lifetimes(engine, record)
        await _receiver_copy(engine, record, conn, fd, source, expected)
        return False
    finally:
        if fd >= 0:
            os.close(fd)


async def _stop_channel(engine: _engine.Engine, record: _engine._Transfer) -> None:
    task = record.channel_task
    record.channel_task = None
    if task is not None and task is not asyncio.current_task():
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    await engine._close_channel(record, terminal=False)


async def _receiver_copy(
    engine: _engine.Engine,
    record: _engine._Transfer,
    conn: socket.socket,
    fd: int,
    source: local_pb2.DirectCopySource,
    expected: _IDentity,
) -> None:
    part = record.part
    if part is None:
        await _fail_incoming(engine, record, conn, "write_failed", None)
        return
    size = record.size
    blocks = list(source.block_sha256)
    verified = 0
    while verified < size:
        if not _active(engine, record):
            return
        length = min(_policy.BLOCK_SIZE, size - verified)
        digest = blocks[verified // _policy.BLOCK_SIZE]
        try:
            data = await engine._run_thread(
                _read_direct_block, fd, expected, verified, length, digest
            )
        except asyncio.CancelledError:
            raise
        except _source.SourceChanged:
            await _fail_incoming(engine, record, conn, "source_changed", None)
            return
        part = record.part
        if part is None or not _active(engine, record):
            return
        try:
            await engine._run_thread(
                _engine._locked, record.op_lock, part.write_at, verified, data
            )
        except _part.SizeMismatch:
            await _fail_incoming(engine, record, conn, "size_mismatch", _REPORT_CONTENT)
            return
        except _quota.NoSpace:
            await _fail_incoming(engine, record, conn, "no_space", None)
            return
        except _part.WriteFailed:
            await _fail_incoming(engine, record, conn, "write_failed", None)
            return
        verified += len(data)
        record.verified = verified
        engine._mark_progress(record)
        try:
            await engine._stub.ReportFileProgress(
                local_pb2.ReportFileProgressRequest(
                    agent_id=engine._agent_id,
                    offer_id=record.offer_id,
                    verified_offset=verified,
                )
            )
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            await _ended_status(engine, record, conn, exc)
            return
        try:
            await send_progress(conn, verified)
        except asyncio.CancelledError:
            raise
        except BaseException:
            await _progress_write_failed(engine, record, conn, verified)
            return
    try:
        final = await engine._run_thread(_file_identity, fd)
    except (OSError, HandshakeError):
        await _fail_incoming(engine, record, conn, "source_changed", None)
        return
    if final != expected:
        await _fail_incoming(engine, record, conn, "source_changed", None)
        return
    await _publish(engine, record, conn)


async def _progress_write_failed(
    engine: _engine.Engine,
    record: _engine._Transfer,
    conn: socket.socket,
    verified: int,
) -> None:
    """Handle a progress write failure after checking whether the Broker ended it.

    A local cancel or expiry sends the Broker result before closing the direct
    socket; the socket may therefore fail just before that result arrives. Ask
    the Broker for the entry's ended status before reporting connection_lost.
    """
    if record.state in _TERMINAL:
        return
    try:
        await engine._stub.ReportFileProgress(
            local_pb2.ReportFileProgressRequest(
                agent_id=engine._agent_id,
                offer_id=record.offer_id,
                verified_offset=verified,
            )
        )
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        await _ended_status(engine, record, conn, exc)
        return
    await _fail_incoming(engine, record, conn, "connection_lost", None)


async def _fail_incoming(
    engine: _engine.Engine,
    record: _engine._Transfer,
    conn: socket.socket | None,
    reason: str,
    audit: int | None,
) -> None:
    await _send_terminal_outcome(record, conn, "failed", reason, 0)
    if audit is None and reason in ("checksum_mismatch", "size_mismatch"):
        audit = _REPORT_CONTENT
    engine._start_fail_incoming(
        record, reason, audit, result=("failed", reason, reason in _SECURITY)
    )


async def _ended_status(
    engine: _engine.Engine,
    record: _engine._Transfer,
    conn: socket.socket,
    exc: BaseException,
) -> None:
    if isinstance(exc, GRPCError) and exc.status is Status.CANCELLED:
        await _send_terminal_outcome(record, conn, "cancelled", "cancelled", 0)
        engine._start_local_end(
            record,
            TransferState.CANCELLED,
            "cancelled",
            event=FileEventKind.CANCELLED,
        )
        return
    if isinstance(exc, GRPCError) and exc.status is Status.DEADLINE_EXCEEDED:
        await _send_terminal_outcome(record, conn, "expired", "expired", 0)
        engine._start_local_end(
            record,
            TransferState.EXPIRED,
            "expired",
            event=FileEventKind.EXPIRED,
        )
        return
    await _send_terminal_outcome(record, conn, "failed", "connection_lost", 0)
    engine._start_abort_end(record, "connection_lost")


async def _publish(
    engine: _engine.Engine,
    record: _engine._Transfer,
    conn: socket.socket | None,
) -> None:
    if record.publishing:
        return
    part = record.part
    if part is None:
        await _fail_incoming(engine, record, conn, "write_failed", None)
        return
    if engine._closed or not _active(engine, record):
        return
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
        await _fail_incoming(engine, record, conn, "checksum_mismatch", _REPORT_CONTENT)
        return
    except _part.SizeMismatch:
        record.publishing = False
        await _fail_incoming(engine, record, conn, "size_mismatch", _REPORT_CONTENT)
        return
    except _quota.NoSpace:
        record.publishing = False
        await _fail_incoming(engine, record, conn, "no_space", None)
        return
    except _part.WriteFailed:
        record.publishing = False
        await _fail_incoming(engine, record, conn, "write_failed", None)
        return
    await _send_terminal_outcome(record, conn, "completed", "", record.size)
    engine._start_complete_received(record, path)


# -- sender ------------------------------------------------------------------


def start_sender(engine: _engine.Engine, record: _engine._Transfer) -> None:
    """Start the sender's direct-copy attempt for an accepted transfer."""
    if not _sender_live(engine, record):
        return
    _task(engine, record, _sender(engine, record))


async def _sender(engine: _engine.Engine, record: _engine._Transfer) -> None:
    fd = -1
    try:
        if not record.direct_path or len(record.direct_token) != 32:
            await _fallback(engine, record)
            return
        try:
            sock = _connection.new_direct_socket()
        except OSError:
            await _fallback(engine, record)
            return
        try:
            await _connection.connect_direct(sock, record.direct_path)
        except asyncio.CancelledError:
            _close_socket(sock)
            raise
        except BaseException:
            _close_socket(sock)
            await _fallback(engine, record)
            return
        try:
            peer = _connection.peer_uid(sock)
        except OSError:
            _close_socket(sock)
            await _fallback(engine, record)
            return
        if peer != _connection.euid_of_process() or not _sender_live(engine, record):
            _close_socket(sock)
            if peer != _connection.euid_of_process():
                await _fallback(engine, record)
            return
        record.direct_conn = sock
        source = record.source
        if source is None:
            record.direct_conn = None
            _close_socket(sock)
            await _fallback(engine, record)
            return
        try:
            message, fd = await engine._run_thread(
                _engine._locked,
                record.op_lock,
                source.direct_source_message,
                record.offer_id,
                record.direct_token,
            )
        except asyncio.CancelledError:
            raise
        except BaseException:
            await _fallback(engine, record)
            return
        try:
            await send_frame_with_fd(
                sock,
                local_pb2.DirectCopyMessage(source=message),
                fd,
            )
        except asyncio.CancelledError:
            raise
        except BaseException:
            await _fallback(engine, record)
            return
        finally:
            if fd >= 0:
                os.close(fd)
                fd = -1
        try:
            first = await recv_frame(sock)
        except asyncio.CancelledError:
            raise
        except BaseException:
            await _fallback(engine, record)
            return
        if first.WhichOneof("msg") != "progress":
            await _fallback(engine, record)
            return
        if not _note_sender_progress(engine, record, first.progress.verified_offset):
            return
        while True:
            try:
                message_in = await recv_frame(sock)
            except asyncio.CancelledError:
                raise
            except BaseException:
                if _sender_live(engine, record):
                    engine._start_fail_outgoing(
                        record, "connection_lost", announce=False
                    )
                return
            which = message_in.WhichOneof("msg")
            if which == "progress":
                if not _note_sender_progress(
                    engine, record, message_in.progress.verified_offset
                ):
                    return
            elif which == "outcome":
                _handle_outcome(engine, record, message_in.outcome)
                return
            else:
                if _sender_live(engine, record):
                    engine._start_fail_outgoing(
                        record, "protocol_error", announce=False
                    )
                return
    finally:
        if fd >= 0:
            os.close(fd)


def _note_sender_progress(
    engine: _engine.Engine, record: _engine._Transfer, offset: int
) -> bool:
    if not _sender_live(engine, record):
        return False
    if offset > record.size:
        engine._start_fail_outgoing(record, "protocol_error", announce=False)
        return False
    record.direct_acked = True
    record.acked = max(record.acked, offset)
    if offset == record.size:
        record.direct_full = True
    if record.state is TransferState.ACCEPTED:
        record.state = TransferState.TRANSFERRING
        engine._cancel_timer(record)
        engine._mark_progress(record)
        _start_lifetimes(engine, record)
    else:
        engine._mark_progress(record)
    return True


async def _fallback(engine: _engine.Engine, record: _engine._Transfer) -> None:
    conn = record.direct_conn
    record.direct_conn = None
    _close_socket(conn)
    if not _sender_live(engine, record):
        return
    private = record.private_key
    try:
        if private is None:
            raise _seal.BadKey("the key pair is closed")
        private.shared_secret(record.peer_public_key)
    except _seal.SealError as exc:
        engine._start_fail_outgoing(record, exc.reason)
        return
    if record.sender_rules is None:
        record.sender_rules = _records.Sender(size=record.size)
    engine._start_timer(record, engine._resume(), engine._expire_accepted_channel)
    engine._start_channel(record, sender=True)


def _handle_outcome(
    engine: _engine.Engine,
    record: _engine._Transfer,
    outcome: local_pb2.DirectCopyOutcome,
) -> None:
    if record.state in _TERMINAL or record.publishing:
        return
    kind = outcome.outcome
    if kind == "completed":
        if engine._claim_end(record, TransferState.COMPLETED, ""):
            record.bytes = int(outcome.bytes) or record.size
            steps = engine._cleanup_steps(record, event=FileEventKind.COMPLETED)
            engine._start_cleanup(record, steps)
    elif kind == "failed":
        engine._start_fail_outgoing(record, outcome.reason, announce=False)
    elif kind == "cancelled":
        engine._start_local_end(
            record,
            TransferState.CANCELLED,
            "cancelled",
            event=FileEventKind.CANCELLED,
        )
    elif kind == "expired":
        engine._start_local_end(
            record,
            TransferState.EXPIRED,
            "expired",
            event=FileEventKind.EXPIRED,
        )
    else:
        engine._start_fail_outgoing(record, "protocol_error", announce=False)


# -- lifecycle ---------------------------------------------------------------


async def cancel_tasks(engine: _engine.Engine, record: _engine._Transfer) -> None:
    """Stop direct-copy work without closing its connection or listener."""
    del engine
    current = asyncio.current_task()
    tasks = [task for task in record.direct_tasks if task is not current]
    record.direct_tasks = [task for task in record.direct_tasks if task is current]
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


async def close(engine: _engine.Engine, record: _engine._Transfer) -> None:
    """Cancel direct-copy work and close its sockets and listener."""
    await cancel_tasks(engine, record)
    conn = record.direct_conn
    record.direct_conn = None
    if conn is not None:
        _close_socket(conn)
    listener = record.direct_listener
    record.direct_listener = None
    if listener is not None:
        await engine._run_thread(listener.close)


async def claim_sealed(engine: _engine.Engine, record: _engine._Transfer) -> bool:
    """Claim the sealed path for a receiver; false when direct copy already won."""
    if record.direct_choice == "direct-pending":
        wait = record.direct_ack_wait
        if wait is not None:
            await wait.wait()
    if record.direct_choice == "direct":
        await engine._close_channel(record, terminal=False)
        return False
    if record.direct_choice == "sealed":
        return True
    if engine._closed or record.state not in _ACTIVE_STATES or record.publishing:
        return False
    record.direct_choice = "sealed"
    await close(engine, record)
    return True


_TERMINAL = frozenset(
    {
        TransferState.COMPLETED,
        TransferState.FAILED,
        TransferState.DECLINED,
        TransferState.CANCELLED,
        TransferState.EXPIRED,
    }
)
