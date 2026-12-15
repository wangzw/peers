"""Tests of the channel sender and receiver over Transfer streams."""

from __future__ import annotations

import array
import asyncio
import os
import secrets
import socket
import threading
import time
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from google.protobuf.duration_pb2 import Duration
from grpclib.const import Status
from grpclib.exceptions import GRPCError, StreamTerminatedError
from grpclib.metadata import encode_grpc_message
from h2.errors import ErrorCodes

from peers._localclient import _connection
from peers._localpb import local_pb2
from peers._transfer import (
    _channel,
    _direct,
    _engine,
    _part,
    _quota,
    _records,
    _seal,
    _source,
)
from peers._types import FileEventKind, TransferState
from peers.testing import broker_refusal

from .test__engine import (
    RECEIVER_ADDR,
    RECEIVER_ID,
    SENDER_ADDR,
    SENDER_ID,
    _gate_first_close_channel,
    advance_until,
    harness,
    install_clock,
    make_policy,
    published_files,
    pump,
    until,
    write_file,
)

BLOCK = 65_536


def _opened() -> local_pb2.TransferDown:
    return local_pb2.TransferDown(
        opened=local_pb2.TransferOpened(path=local_pb2.TRANSFER_PATH_LOCAL)
    )


async def _end_stream(stream: Any, status: Status) -> None:
    """End a stream the way a Go gRPC server does: trailers, then a reset.

    A non-OK status is followed by ``RST_STREAM(NO_ERROR)`` in one write, so a
    client that is still sending sees the stream end at the reset instead of
    the status, and must read the trailers to learn it.
    """
    headers = [
        ("grpc-status", str(status.value)),
        ("grpc-message", encode_grpc_message("scripted end")),
    ]
    if not stream._send_initial_metadata_done:
        headers[0:0] = [(":status", "200"), ("content-type", "application/grpc+proto")]
    raw = stream._stream
    if raw.id is not None and status is not Status.OK:
        connection = raw._h2_connection
        connection.send_headers(raw.id, headers, end_stream=True)
        connection.reset_stream(raw.id, error_code=ErrorCodes.NO_ERROR)
        raw._transport.write(connection.data_to_send())
    else:
        await raw.send_headers(headers, end_stream=True)
    stream._send_trailing_metadata_done = True


@dataclass
class _HandoffStream:
    stream: Any
    agent_id: str
    role: str
    peer: _HandoffStream | None = None
    paired: asyncio.Event = field(default_factory=asyncio.Event)


class HandoffBroker:
    """A Transfer handler that hands out direct socketpairs like a Broker.

    With no options it accepts both agents' ``TransferOpen`` frames, sends
    each a ``TransferHandoff``, and grants one end of an AF_UNIX socketpair
    through the handoff listener.  With ``fallback`` it also sends
    ``TransferOpened`` and relays records over the Transfer streams, as the
    Broker does after a failed handoff.  ``grant_ready`` and ``send_fd`` let a
    test make the handoff fail after the adapter connects.
    """

    def __init__(
        self,
        tmp_path: Path,
        *,
        missing_endpoint: bool = False,
        grant_ready: bool = True,
        send_fd: bool = True,
        fallback: bool = False,
        end_after_handoff: Status | None = None,
    ) -> None:
        self.missing_endpoint = missing_endpoint
        self.grant_ready = grant_ready
        self.send_fd = send_fd
        self.fallback = fallback
        self.end_after_handoff = end_after_handoff
        self.endpoint = str(tmp_path / ("m" if missing_endpoint else "s"))
        self.waiting: dict[str, _HandoffStream] = {}
        self.opens: list[local_pb2.TransferOpen] = []
        self.hellos: list[local_pb2.DirectTransferHello] = []
        self.protocol_errors: list[str] = []
        self.stream_records: list[local_pb2.TransferUp] = []
        self.unexpected_up: list[local_pb2.TransferUp] = []
        self.ends: list[socket.socket] = []
        self.pairings = 0
        self._tokens: dict[bytes, tuple[str, str, str, socket.socket, bool]] = {}
        self._listener: socket.socket | None = None
        self._accept_task: asyncio.Task[None] | None = None
        self._tasks: set[asyncio.Task[Any]] = set()
        self._closed = False
        self._end_event: asyncio.Event | None = None
        self._end_status: Status | None = None

    async def __aenter__(self) -> HandoffBroker:
        self._end_event = asyncio.Event()
        if not self.missing_endpoint:
            listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            listener.bind(self.endpoint)
            listener.listen(16)
            listener.setblocking(False)
            self._listener = listener
            self._accept_task = asyncio.get_running_loop().create_task(
                self._accept_loop()
            )
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self._closed = True
        if self._accept_task is not None:
            self._accept_task.cancel()
            await asyncio.gather(self._accept_task, return_exceptions=True)
            self._accept_task = None
        if self._listener is not None:
            self._listener.close()
            self._listener = None
        tasks = list(self._tasks)
        self._tasks.clear()
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        for sock in self.ends:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            _direct._close_socket(sock)
        self.ends.clear()
        if not self.missing_endpoint:
            try:
                os.unlink(self.endpoint)
            except FileNotFoundError:
                pass

    def end_control(self, status: Status) -> None:
        """End every open control stream with *status*."""
        self._end_status = status
        if self._end_event is not None:
            self._end_event.set()

    def drop_direct(self) -> None:
        """Shut down every handed-out socketpair end, dropping the links."""
        for sock in list(self.ends):
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def handler(self) -> Callable[[Any], Awaitable[None]]:
        async def handle(stream: Any) -> None:
            try:
                first = await stream.recv_message()
                if first is None or first.WhichOneof("msg") != "open":
                    return
                self.opens.append(first.open)
                offer_id = first.open.offer_id
                role = "sender" if first.open.agent_id == SENDER_ID else "receiver"
                mine = _HandoffStream(stream, first.open.agent_id, role)
                peer = self.waiting.pop(offer_id, None)
                if peer is None:
                    self.waiting[offer_id] = mine
                    await mine.paired.wait()
                    peer = mine.peer
                    if peer is None:
                        return
                else:
                    mine.peer = peer
                    peer.peer = mine
                    self.pairings += 1
                    await self._pair(offer_id, peer, mine)
                    peer.paired.set()
                    mine.paired.set()
                if self.fallback:
                    await self._pump(mine)
                else:
                    await self._watch_control(mine)
            except asyncio.CancelledError:
                raise
            except Exception:
                return

        return handle

    def _spawn(self, coroutine: Coroutine[Any, Any, None]) -> None:
        task = asyncio.get_running_loop().create_task(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _accept_loop(self) -> None:
        loop = asyncio.get_running_loop()
        listener = self._listener
        if listener is None:
            return
        while not self._closed:
            try:
                conn, _addr = await loop.sock_accept(listener)
            except asyncio.CancelledError:
                raise
            except OSError:
                return
            conn.setblocking(False)
            self._spawn(self._serve_handoff(conn))

    async def _serve_handoff(self, conn: socket.socket) -> None:
        try:
            header = await _direct._recv_exact(conn, 4)
            length = int.from_bytes(header, "big")
            if length == 0 or length > 4096:
                self.protocol_errors.append(f"hello length {length}")
                return
            body = await _direct._recv_exact(conn, length)
            hello = local_pb2.DirectTransferHello()
            try:
                hello.ParseFromString(body)
            except Exception as exc:
                self.protocol_errors.append(f"hello decode: {exc}")
                return
            self.hellos.append(hello)
            entry = self._tokens.get(bytes(hello.token))
            if entry is None:
                self.protocol_errors.append("unknown handoff token")
                return
            offer_id, agent_id, role, end_sock, ready = entry
            if (
                hello.offer_id != offer_id
                or hello.agent_id != agent_id
                or hello.role != role
            ):
                self.protocol_errors.append("hello fields do not match")
                return
            grant = local_pb2.DirectTransferGrant(ready=ready)
            body_out = grant.SerializeToString()
            frame = len(body_out).to_bytes(4, "big") + body_out
            if self.send_fd:
                ancdata = [
                    (
                        socket.SOL_SOCKET,
                        socket.SCM_RIGHTS,
                        array.array("i", [end_sock.fileno()]),
                    )
                ]
                while True:
                    try:
                        sent = conn.sendmsg([frame], ancdata)
                    except BlockingIOError:
                        await _direct._wait_fd(conn, write=True)
                        continue
                    except InterruptedError:
                        continue
                    break
                if sent <= 0:
                    self.protocol_errors.append("grant send failed")
                elif sent < len(frame):
                    await _direct.send_bytes(conn, frame[sent:])
            else:
                await _direct.send_bytes(conn, frame)
        except asyncio.CancelledError:
            raise
        except Exception:
            return
        finally:
            _direct._close_socket(conn)

    async def _pair(
        self, offer_id: str, first: _HandoffStream, second: _HandoffStream
    ) -> None:
        role_socks: dict[str, socket.socket] = {}
        if self._listener is not None:
            first_end, second_end = socket.socketpair(
                socket.AF_UNIX, socket.SOCK_STREAM
            )
            self.ends.extend([first_end, second_end])
            role_socks = {"sender": first_end, "receiver": second_end}
        for stream in (first, second):
            token = secrets.token_bytes(32)
            if stream.role in role_socks:
                self._tokens[token] = (
                    offer_id,
                    stream.agent_id,
                    stream.role,
                    role_socks[stream.role],
                    self.grant_ready,
                )
            handoff = local_pb2.TransferDown(
                handoff=local_pb2.TransferHandoff(
                    endpoint=self.endpoint,
                    token=token,
                    offer_id=offer_id,
                    agent_id=stream.agent_id,
                    role=stream.role,
                )
            )
            await stream.stream.send_message(handoff)
        if self.end_after_handoff is not None:
            for stream in (first, second):
                await _end_stream(stream.stream, self.end_after_handoff)
            return
        if self.fallback:
            for stream in (first, second):
                await stream.stream.send_message(_opened())

    async def _pump(self, mine: _HandoffStream) -> None:
        peer = mine.peer
        if peer is None:
            return
        try:
            while True:
                up = await mine.stream.recv_message()
                if up is None:
                    return
                self.stream_records.append(up)
                if up.WhichOneof("msg") == "record":
                    await peer.stream.send_message(
                        local_pb2.TransferDown(record=up.record)
                    )
        except (asyncio.CancelledError, Exception):
            return

    async def _watch_control(self, mine: _HandoffStream) -> None:
        event = self._end_event
        if event is None:
            return
        loop = asyncio.get_running_loop()
        recv_task: asyncio.Task[Any] | None = None
        end_task: asyncio.Task[Any] = loop.create_task(event.wait())
        try:
            while True:
                recv_task = loop.create_task(mine.stream.recv_message())
                done, _pending = await asyncio.wait(
                    {recv_task, end_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if end_task in done:
                    recv_task.cancel()
                    await asyncio.gather(recv_task, return_exceptions=True)
                    recv_task = None
                    if self._end_status is not None:
                        await _end_stream(mine.stream, self._end_status)
                    return
                message = recv_task.result()
                recv_task = None
                if message is None:
                    return
                self.unexpected_up.append(message)
        except asyncio.CancelledError:
            raise
        except Exception:
            return
        finally:
            end_task.cancel()
            if recv_task is not None:
                recv_task.cancel()
            pending = [task for task in (end_task, recv_task) if task is not None]
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)


@dataclass
class _Pair:
    stream: Any
    sender: bool = False
    peer: _Pair | None = None
    paired: asyncio.Event = field(default_factory=asyncio.Event)


class ScriptedTransfer:
    """A Transfer handler that pairs the two agents' streams and can misbehave.

    ``drop_after`` ends the first pairing after that many sender ``Data``
    records, as a dropped connection.  ``tamper`` flips one byte of the first
    sender sealed record.  ``end_once`` ends the first sender stream with that
    status before copying.  ``never_ready`` accepts the Start and stays silent.
    ``end_after_open`` ends every stream right after ``TransferOpened``, so the
    sender's next write meets a reset.  ``end_on_ready`` forwards the first
    Ready and then ends both streams.  ``drop_after_ready`` forwards the Ready
    and drops the connection once.  ``hold_first_ready`` never forwards the
    first pairing's Ready.  ``refuse_times`` limits ``refuse_open`` to that many
    opens; ``refuse_after`` refuses every open past that many.  ``gate_after``
    holds each sender sealed record from that one until the test releases it.
    ``hold_receiver_from`` stops forwarding receiver sealed records from that
    one, which holds a ``Done``.  ``inject_after_data`` injects a record into
    the receiver once that many sender sealed records went by.
    """

    def __init__(
        self,
        *,
        drop_after: int | None = None,
        tamper: bool = False,
        end_once: Status | None = None,
        never_ready: bool = False,
        stall_after: int | None = None,
        refuse_open: Status | None = None,
        refuse_times: int | None = None,
        refuse_after: int | None = None,
        inject_first: local_pb2.TransferRecord | None = None,
        inject_after_start: local_pb2.TransferRecord | None = None,
        inject_to_sender: local_pb2.TransferRecord | None = None,
        inject_after_data: tuple[int, local_pb2.TransferRecord] | None = None,
        drop_sealed_at: int | None = None,
        pause_after: int | None = None,
        drop_every: bool = False,
        abort_detail: local_pb2.TransferAbort | None = None,
        end_after_open: Status | None = None,
        end_on_ready: Status | None = None,
        drop_after_ready: bool = False,
        hold_first_ready: bool = False,
        gate_after: int | None = None,
        gate_each_after: int | None = None,
        hold_receiver_from: int | None = None,
    ) -> None:
        self.waiting: dict[str, _Pair] = {}
        self.drop_after = drop_after
        self.tamper = tamper
        self.end_once = end_once
        self.never_ready = never_ready
        self.stall_after = stall_after
        self.refuse_open = refuse_open
        self.refuse_times = refuse_times
        self.refuse_after = refuse_after
        self.inject_first = inject_first
        self.inject_after_start = inject_after_start
        self.injected_after = False
        self.inject_to_sender = inject_to_sender
        self.inject_after_data = inject_after_data
        self.injected_after_data = False
        self.drop_sealed_at = drop_sealed_at
        self.pause_after = pause_after
        self.drop_every = drop_every
        self.abort_detail = abort_detail
        self.end_after_open = end_after_open
        self.end_on_ready = end_on_ready
        self.drop_after_ready = drop_after_ready
        self.await_drop = False
        self.drop_status: Status | None = None
        self.drop_count = 0
        self.hold_first_ready = hold_first_ready
        self.gate_after = gate_after
        self.gate_each_after = gate_each_after
        self.hold_receiver_from = hold_receiver_from
        self.resume = asyncio.Event()
        self.gate = asyncio.Event()
        self.release_ready = asyncio.Event()
        self.gated = 0
        self.ready_held = False
        self.paused_at: int | None = None
        self.injected_first = False
        self.injected_sender = False
        self.sealed_seen = 0
        self.open_peers: list[str] = []
        self.receiver_sealed = 0
        self.sender_records: list[bytes] = []
        self.sender_data = 0
        self.dropped = False
        self.tampered = False
        self.ended_once = False
        self.pairings = 0
        self.opens = 0
        self.refused = 0

    def handler(self) -> Callable[[Any], Awaitable[None]]:
        async def handle(stream: Any) -> None:
            first = await stream.recv_message()
            if first is None or first.WhichOneof("msg") != "open":
                return
            self.opens += 1
            if (
                self.refuse_open is not None
                and self.refuse_after is None
                and (self.refuse_times is None or self.refused < self.refuse_times)
            ):
                self.refused += 1
                await _end_stream(stream, self.refuse_open)
                return
            if self.refuse_after is not None and self.opens > self.refuse_after:
                self.refused += 1
                status = self.refuse_open or Status.RESOURCE_EXHAUSTED
                await _end_stream(stream, status)
                return
            offer = first.open.offer_id
            self.open_peers.append(first.open.peer_address)
            mine = _Pair(stream)
            peer = self.waiting.pop(offer, None)
            if peer is None:
                self.waiting[offer] = mine
                await mine.paired.wait()
                peer = mine.peer
                if peer is None:
                    return
            else:
                mine.peer = peer
                peer.peer = mine
                self.pairings += 1
                await peer.stream.send_message(_opened())
                await mine.stream.send_message(_opened())
                if self.abort_detail is not None:
                    abort = local_pb2.TransferRecord(abort=self.abort_detail)
                    record = local_pb2.TransferDown(record=abort.SerializeToString())
                    await peer.stream.send_message(record)
                    await mine.stream.send_message(record)
                peer.paired.set()
                mine.paired.set()
                if self.end_after_open is not None:
                    await _end_stream(peer.stream, self.end_after_open)
                    await _end_stream(mine.stream, self.end_after_open)
                    return
            if peer is not None and mine.peer is not None:
                await self._pump(mine, peer)
                if (
                    self.hold_first_ready
                    and self.ready_held
                    and not self.release_ready.is_set()
                ):
                    # The held stream ends with the sender's; otherwise the
                    # receiver never notices the closed connection.
                    await _end_stream(peer.stream, Status.UNAVAILABLE)

        return handle

    async def _pump(self, mine: _Pair, peer: _Pair) -> None:
        try:
            while True:
                down = await mine.stream.recv_message()
                if down is None or down.WhichOneof("msg") != "record":
                    return
                record = _records.decode_record(bytes(down.record))
                which = record.WhichOneof("record")
                if which == "start":
                    mine.sender = True
                if mine.sender:
                    self.sender_records.append(bytes(down.record))
                if not mine.sender and which == "sealed":
                    self.receiver_sealed += 1
                    if (
                        self.hold_receiver_from is not None
                        and self.receiver_sealed >= self.hold_receiver_from
                    ):
                        continue
                if self.never_ready:
                    continue
                if (
                    mine.sender
                    and which == "start"
                    and self.inject_first is not None
                    and not self.injected_first
                ):
                    self.injected_first = True
                    await peer.stream.send_message(
                        local_pb2.TransferDown(
                            record=self.inject_first.SerializeToString()
                        )
                    )
                if (
                    mine.sender
                    and which == "start"
                    and self.inject_after_start is not None
                    and not self.injected_after
                ):
                    self.injected_after = True
                    await self._forward(peer, record)
                    await peer.stream.send_message(
                        local_pb2.TransferDown(
                            record=self.inject_after_start.SerializeToString()
                        )
                    )
                    continue
                if mine.sender and which == "start" and self.drop_every:
                    self.dropped = True
                    await _end_stream(mine.stream, Status.UNAVAILABLE)
                    await _end_stream(peer.stream, Status.UNAVAILABLE)
                    return
                if mine.sender and which == "sealed" and self.await_drop:
                    self.await_drop = False
                    self.drop_count += 1
                    status = self.drop_status or Status.UNAVAILABLE
                    await _end_stream(peer.stream, status)
                    await _end_stream(mine.stream, status)
                    return
                if mine.sender and which == "sealed":
                    self.sealed_seen += 1
                    if (
                        self.pause_after is not None
                        and self.sealed_seen == self.pause_after
                    ):
                        self.paused_at = self.sealed_seen
                        await self.resume.wait()
                    if (
                        self.drop_sealed_at is not None
                        and self.sealed_seen == self.drop_sealed_at
                    ):
                        continue
                    if (
                        self.gate_after is not None
                        and self.sealed_seen >= self.gate_after
                    ):
                        if self.gated == 0:
                            self.gated += 1
                            await self.gate.wait()
                            self.gate.clear()
                    if (
                        self.gate_each_after is not None
                        and self.sealed_seen >= self.gate_each_after
                    ):
                        self.gated += 1
                        await self.gate.wait()
                        self.gate.clear()
                if (
                    self.stall_after is not None
                    and mine.sender
                    and self.sender_data >= self.stall_after
                ):
                    continue
                if mine.sender and which == "sealed":
                    self.sender_data += 1
                    record = self._maybe_tamper(record)
                    if (
                        self.inject_after_data is not None
                        and not self.injected_after_data
                        and self.sender_data >= self.inject_after_data[0]
                    ):
                        self.injected_after_data = True
                        await self._forward(peer, record)
                        await peer.stream.send_message(
                            local_pb2.TransferDown(
                                record=self.inject_after_data[1].SerializeToString()
                            )
                        )
                        continue
                    if (
                        not self.dropped
                        and self.drop_after is not None
                        and self.sender_data >= self.drop_after
                    ):
                        self.dropped = True
                        await _end_stream(peer.stream, Status.UNAVAILABLE)
                        return
                if (
                    mine.sender
                    and which == "start"
                    and self.end_once is not None
                    and not self.ended_once
                ):
                    self.ended_once = True
                    await _end_stream(mine.stream, self.end_once)
                    await _end_stream(peer.stream, self.end_once)
                    return
                if not mine.sender and which == "ready":
                    if self.hold_first_ready and not self.ready_held:
                        self.ready_held = True
                        await self.release_ready.wait()
                    await self._forward(peer, record)
                    if self.inject_to_sender is not None and not self.injected_sender:
                        self.injected_sender = True
                        await peer.stream.send_message(
                            local_pb2.TransferDown(
                                record=self.inject_to_sender.SerializeToString()
                            )
                        )
                    if self.end_on_ready is not None and not self.ended_once:
                        self.ended_once = True
                        self.await_drop = True
                        self.drop_status = self.end_on_ready
                        continue
                    if self.drop_after_ready:
                        self.await_drop = True
                    continue
                await self._forward(peer, record)
        except (asyncio.CancelledError, Exception):
            return

    async def _forward(self, peer: _Pair, record: local_pb2.TransferRecord) -> None:
        await peer.stream.send_message(
            local_pb2.TransferDown(record=record.SerializeToString())
        )

    def _maybe_tamper(
        self, record: local_pb2.TransferRecord
    ) -> local_pb2.TransferRecord:
        if not self.tamper or self.tampered:
            return record
        sealed = bytearray(record.sealed)
        if not sealed:
            return record
        sealed[0] ^= 0x01
        self.tampered = True
        return local_pb2.TransferRecord(sealed=bytes(sealed))


async def _offer_and_accept(h: Any, tmp_path: Path, size: int) -> str:
    path = write_file(tmp_path, "big.bin", b"x" * size)
    offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
    await h.settle()
    return str(await h.receiver.accept_file(offer.offer_id))


def _terminal(h: Any, incoming: bool) -> bool:
    transfers = (
        h.receiver.transfers().incoming if incoming else h.sender.transfers().outgoing
    )
    return bool(transfers) and transfers[0].state in (
        TransferState.COMPLETED,
        TransferState.FAILED,
        TransferState.CANCELLED,
        TransferState.EXPIRED,
        TransferState.DECLINED,
    )


async def test_a_wrong_token_is_aborted_and_reported(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "big.bin", b"x" * 800_000)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        await h.receiver.accept_file(offer.offer_id)
        tampered = h.sent.pop(0)
        tampered.file.accept.token = b"z" * 32
        await h.deliver(tampered)
        await h.drive(
            lambda: (
                _terminal(h, False)
                and _terminal(h, True)
                and any(
                    report.kind == local_pb2.AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED
                    for report in h.audits
                )
            )
        )
        assert h.receiver.transfers().incoming[0].reason == "token_rejected"
        assert h.sender.transfers().outgoing[0].reason == "token_rejected"
        assert any(
            report.kind == local_pb2.AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED
            for report in h.audits
        ), [(report.kind, report.offer_id) for report in h.audits]


async def test_a_tampered_record_ends_checksum_mismatch(tmp_path: Path) -> None:
    script = ScriptedTransfer(tamper=True)
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(
            lambda: (
                _terminal(h, False)
                and _terminal(h, True)
                and any(
                    report.kind == local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH
                    for report in h.audits
                )
            )
        )
        assert h.receiver.transfers().incoming[0].reason == "checksum_mismatch"
        assert h.sender.transfers().outgoing[0].reason == "checksum_mismatch"
        assert any(
            report.kind == local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH
            for report in h.audits
        )


async def test_a_source_changed_between_start_is_source_changed(
    tmp_path: Path,
) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "big.bin", b"x" * 800_000)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        path.write_bytes(b"y" * 800_000)
        await h.receiver.accept_file(offer.offer_id)
        await h.drive(lambda: _terminal(h, False))
        assert h.sender.transfers().outgoing[0].reason == "source_changed"


async def test_no_plaintext_block_of_the_file_is_forwarded(tmp_path: Path) -> None:
    script = ScriptedTransfer()
    pattern = bytes(range(0x40, 0x80))
    async with harness(tmp_path, transfer=script.handler()) as h:
        path = write_file(tmp_path, "big.bin", pattern * 20_000)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        await h.receiver.accept_file(offer.offer_id)
        await h.drive(lambda: _terminal(h, False) and _terminal(h, True))
        assert script.sender_records
        assert pattern not in b"".join(script.sender_records)


async def test_a_dropped_stream_resumes_from_the_verified_offset(
    tmp_path: Path,
) -> None:
    size = 800_000
    blocks = (size + BLOCK - 1) // BLOCK
    script = ScriptedTransfer(drop_after=3)
    async with harness(tmp_path, transfer=script.handler()) as h:
        directory = await _offer_and_accept(h, tmp_path, size)
        await h.drive(
            lambda: _terminal(h, False) and _terminal(h, True),
            rounds=80000,
        )
        assert h.sender.transfers().outgoing[0].state is TransferState.COMPLETED, (
            h.sender.transfers().outgoing[0].reason,
            script.pairings,
            script.sender_data,
        )
        assert h.receiver.transfers().incoming[0].state is TransferState.COMPLETED
        assert script.pairings >= 2
        assert script.sender_data <= blocks + 3
        files = published_files(directory)
        assert files[0].read_bytes() == b"x" * size


@pytest.mark.parametrize(
    "status, state",
    [
        (Status.CANCELLED, TransferState.CANCELLED),
        (Status.DEADLINE_EXCEEDED, TransferState.EXPIRED),
    ],
)
async def test_a_cancelled_or_deadline_stream_ends_the_transfer(
    tmp_path: Path, status: Status, state: TransferState
) -> None:
    script = ScriptedTransfer(end_once=status)
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, False))
        assert h.sender.transfers().outgoing[0].state is state


@pytest.mark.parametrize(
    "status, reason",
    [
        (Status.FAILED_PRECONDITION, "connection_lost"),
        (Status.INVALID_ARGUMENT, "protocol_error"),
    ],
)
async def test_a_refused_or_invalid_stream_fails_the_transfer(
    tmp_path: Path, status: Status, reason: str
) -> None:
    script = ScriptedTransfer(end_once=status)
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, False))
        transfer = h.sender.transfers().outgoing[0]
        assert transfer.state is TransferState.FAILED
        assert transfer.reason == reason


async def test_an_unavailable_stream_reopens_and_completes(tmp_path: Path) -> None:
    script = ScriptedTransfer(end_once=Status.UNAVAILABLE)
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, False) and _terminal(h, True), rounds=80000)
        transfer = h.sender.transfers().outgoing[0]
        assert transfer.state is TransferState.COMPLETED, (
            transfer.reason,
            script.pairings,
            script.ended_once,
        )
        assert script.pairings >= 2


async def test_an_accepted_channel_without_ready_expires(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=5),
        stall_timeout=Duration(seconds=1000),
    )
    script = ScriptedTransfer(never_ready=True)
    async with harness(tmp_path, policy=policy, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await pump(400)
        await until(
            lambda: h.sender.transfers().outgoing[0].state is TransferState.ACCEPTED
        )
        # The accept armed the token's expiry; no Ready ever arrives.
        clock.advance(5)
        await until(lambda: _terminal(h, False), rounds=20000)
        transfer = h.sender.transfers().outgoing[0]
        assert transfer.state is TransferState.EXPIRED
        assert transfer.reason == "expired"
        assert script.pairings == 1


async def test_an_open_stream_without_progress_stalls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=1000),
        stall_timeout=Duration(seconds=2),
    )
    script = ScriptedTransfer(stall_after=2)
    async with harness(tmp_path, policy=policy, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await until(
            lambda: h.sender.transfers().outgoing[0].state is TransferState.TRANSFERRING
        )
        await advance_until(clock, lambda: _terminal(h, False), steps=1000)
        transfer = h.sender.transfers().outgoing[0]
        assert transfer.state is TransferState.FAILED
        assert transfer.reason == "connection_lost"
        assert clock.time <= 3
        await _await_failure(h)
        assert _failed_event(h.sender_events), h.sender_events


def _failed_results(h: Any) -> list[local_pb2.SendRequest]:
    return [
        request
        for request in h.history
        if request.file.HasField("result") and request.file.result.outcome == "failed"
    ]


def _failed_event(events: list[tuple[FileEventKind, Any]]) -> bool:
    return any(kind is FileEventKind.FAILED for kind, _transfer in events)


async def test_a_larger_file_acknowledges_progress(tmp_path: Path) -> None:
    size = 5 * 1024 * 1024
    async with harness(tmp_path) as h:
        directory = await _offer_and_accept(h, tmp_path, size)
        await h.drive(lambda: _terminal(h, False) and _terminal(h, True), rounds=200000)
        assert h.sender.transfers().outgoing[0].state is TransferState.COMPLETED
        files = published_files(directory)
        assert files[0].read_bytes() == b"x" * size


def _record_abort() -> local_pb2.TransferRecord:
    return local_pb2.TransferRecord(
        abort=local_pb2.TransferAbort(reason="token_rejected")
    )


def _record_ready() -> local_pb2.TransferRecord:
    return local_pb2.TransferRecord(ready=local_pb2.TransferReady(nonce=b"n" * 16))


@pytest.mark.parametrize(
    "status, reason",
    [
        (Status.FAILED_PRECONDITION, "connection_lost"),
        (Status.INVALID_ARGUMENT, "protocol_error"),
    ],
)
async def test_a_refused_open_fails_the_transfer(
    tmp_path: Path, status: Status, reason: str
) -> None:
    script = ScriptedTransfer(refuse_open=status)
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, False))
        transfer = h.sender.transfers().outgoing[0]
        assert transfer.state is TransferState.FAILED
        assert transfer.reason == reason


async def test_a_clear_abort_before_the_start_ends_the_receiver(
    tmp_path: Path,
) -> None:
    script = ScriptedTransfer(inject_first=_record_abort())
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, True))
        transfer = h.receiver.transfers().incoming[0]
        assert transfer.reason == "token_rejected", (transfer.state, transfer.reason)


async def test_a_record_where_a_start_belongs_is_protocol_error(
    tmp_path: Path,
) -> None:
    script = ScriptedTransfer(inject_first=_record_ready())
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, False))
        assert h.receiver.transfers().incoming[0].reason == "protocol_error"


async def test_a_non_sealed_record_to_the_sender_is_protocol_error(
    tmp_path: Path,
) -> None:
    script = ScriptedTransfer(inject_to_sender=_record_ready())
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, False))
        assert h.sender.transfers().outgoing[0].reason == "protocol_error"


@pytest.mark.parametrize(
    "factory, reason",
    [
        (lambda: _quota.NoSpace(1, 0, "files.min_free_mib"), "no_space"),
        (lambda: _part.WriteFailed("boom"), "write_failed"),
        (lambda: _part.SizeMismatch("x"), "size_mismatch"),
    ],
)
async def test_a_write_failure_ends_the_transfer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, factory: Any, reason: str
) -> None:
    def fail_write(self: Any, offset: int, data: bytes) -> None:
        raise factory()

    monkeypatch.setattr(_part.Part, "write_at", fail_write)
    async with harness(tmp_path) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, True))
        transfer = h.receiver.transfers().incoming[0]
        assert transfer.reason == reason, (transfer.state, transfer.reason)
        if reason in ("size_mismatch", "checksum_mismatch"):
            await h.drive(
                lambda: any(
                    report.kind == local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH
                    for report in h.audits
                )
            )
            reported = [
                report
                for report in h.audits
                if report.kind == local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH
            ]
            assert len(reported) == 1, [report.kind for report in h.audits]


@pytest.mark.parametrize(
    "factory, reason",
    [
        (lambda: _part.ChecksumMismatch("x"), "checksum_mismatch"),
        (lambda: _part.SizeMismatch("x"), "size_mismatch"),
    ],
)
async def test_a_publish_failure_ends_the_transfer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, factory: Any, reason: str
) -> None:
    def fail_finish(self: Any, sha256: str) -> str:
        raise factory()

    monkeypatch.setattr(_part.Part, "finish", fail_finish)
    async with harness(tmp_path) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, True))
        transfer = h.receiver.transfers().incoming[0]
        assert transfer.reason == reason, (transfer.state, transfer.reason)
        if reason in ("size_mismatch", "checksum_mismatch"):
            await h.drive(
                lambda: any(
                    report.kind == local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH
                    for report in h.audits
                )
            )
            reported = [
                report
                for report in h.audits
                if report.kind == local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH
            ]
            assert len(reported) == 1, [report.kind for report in h.audits]


async def test_no_progress_within_the_resume_window_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=1),
        stall_timeout=Duration(seconds=1000),
    )
    script = ScriptedTransfer(stall_after=2)
    async with harness(tmp_path, policy=policy, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await until(
            lambda: h.sender.transfers().outgoing[0].state is TransferState.TRANSFERRING
        )
        await advance_until(clock, lambda: _terminal(h, False), steps=2000)
        transfer = h.sender.transfers().outgoing[0]
        assert transfer.state is TransferState.FAILED
        assert transfer.reason == "connection_lost"
        assert clock.time <= 3
        await _await_failure(h)
        assert _failed_event(h.sender_events), h.sender_events
        await h.drive(lambda: _failed_event(h.receiver_events))
        receiver = h.receiver.transfers().incoming[0]
        assert receiver.state is TransferState.FAILED
        assert receiver.reason == "connection_lost"


def test_stream_end_classification() -> None:
    from grpclib.exceptions import GRPCError, StreamTerminatedError

    assert _channel._stream_kind(GRPCError(Status.CANCELLED, "x")) == "cancelled"
    assert _channel._stream_kind(GRPCError(Status.DEADLINE_EXCEEDED, "x")) == "expired"
    assert (
        _channel._stream_kind(GRPCError(Status.FAILED_PRECONDITION, "x")) == "refused"
    )
    assert _channel._stream_kind(GRPCError(Status.INVALID_ARGUMENT, "x")) == "invalid"
    assert _channel._stream_kind(GRPCError(Status.UNAVAILABLE, "x")) == "dropped"
    assert _channel._stream_kind(StreamTerminatedError("x")) == "dropped"
    assert _channel._stream_kind(OSError("x")) == "dropped"


async def test_a_record_after_the_start_is_protocol_error(
    tmp_path: Path,
) -> None:
    script = ScriptedTransfer(inject_after_start=_record_ready())
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, True))
        transfer = h.receiver.transfers().incoming[0]
        assert transfer.reason == "protocol_error", (transfer.state, transfer.reason)


@pytest.mark.parametrize("pause_after", [1, 13])
async def test_a_missing_part_ends_write_failed(
    tmp_path: Path, pause_after: int
) -> None:
    script = ScriptedTransfer(pause_after=pause_after)
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: script.paused_at == pause_after, rounds=200000)
        h.receiver._transfers[h.receiver.transfers().incoming[0].offer_id].part = None
        script.resume.set()
        await h.drive(lambda: _terminal(h, True))
        transfer = h.receiver.transfers().incoming[0]
        assert transfer.reason == "write_failed", (transfer.state, transfer.reason)


async def test_an_all_zero_accept_key_is_protocol_error(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "big.bin", b"x" * 800_000)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        await h.receiver.accept_file(offer.offer_id)
        tampered = h.sent.pop(0)
        tampered.file.accept.key = b"\x00" * 32
        await h.deliver(tampered)
        await h.drive(lambda: _terminal(h, False))
        assert h.sender.transfers().outgoing[0].reason == "protocol_error"


async def test_an_all_zero_offer_key_is_protocol_error(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "big.bin", b"x" * 800_000)
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await until(lambda: bool(h.sent))
        offer_request = h.sent.pop(0)
        offer_request.file.offer.key = b"\x00" * 32
        await h.deliver(offer_request)
        offer_id = offer_request.file.offer_id
        await h.receiver.accept_file(offer_id)
        await h.drive(lambda: _terminal(h, True))
        assert h.receiver.transfers().incoming[0].reason == "protocol_error"


async def test_a_result_ends_a_sender_in_its_backoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    script = ScriptedTransfer(drop_every=True)
    async with harness(tmp_path, transfer=script.handler()) as h:
        path = write_file(tmp_path, "big.bin", b"x" * 800_000)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        await h.receiver.accept_file(offer.offer_id)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await until(lambda: script.pairings >= 1)

        def sender_backoff() -> list[asyncio.Task[Any] | None]:
            return [
                task
                for deadline, _, task in clock._sleepers
                if abs(deadline - (clock.time + 1.0)) < 1e-6 and task in h.sender._tasks
            ]

        # The sender now waits out its one-second backoff on the test clock.
        await until(lambda: script.dropped and bool(sender_backoff()))
        assert sender_backoff()
        assert not _terminal(h, False)
        result = local_pb2.FileMessage(
            offer_id=offer.offer_id,
            result=local_pb2.FileResult(outcome="failed", reason="connection_lost"),
        )
        request = local_pb2.SendRequest(
            agent_id=RECEIVER_ID, to_address=SENDER_ADDR, file=result
        )
        await h.deliver(request)
        await h.drive(lambda: _terminal(h, False))
        assert h.sender.transfers().outgoing[0].reason == "connection_lost"
        await h.sender.wait_settled()


async def test_a_clear_abort_after_the_start_is_protocol_error(
    tmp_path: Path,
) -> None:
    script = ScriptedTransfer(inject_after_start=_record_abort())
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, True))
        transfer = h.receiver.transfers().incoming[0]
        assert transfer.reason == "protocol_error", (transfer.state, transfer.reason)


async def test_an_abort_detail_over_256_bytes_is_protocol_error(
    tmp_path: Path,
) -> None:
    abort = local_pb2.TransferRecord(
        abort=local_pb2.TransferAbort(reason="token_rejected", detail="é" * 200)
    )
    script = ScriptedTransfer(inject_first=abort)
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, True))
        transfer = h.receiver.transfers().incoming[0]
        assert transfer.reason == "protocol_error", (transfer.state, transfer.reason)


async def test_a_busy_offer_drops_the_channel_key(tmp_path: Path) -> None:
    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.file.HasField("offer"):
            raise broker_refusal(local_pb2.ERROR_CODE_BUSY, "busy")
        return local_pb2.SendResponse()

    async with harness(tmp_path, send_handler=send) as h:
        path = write_file(tmp_path, "big.bin", b"x" * 800_000)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.drive(
            lambda: h.sender.transfers().outgoing[0].state is TransferState.DECLINED
        )
        record = h.sender._transfers[offer.offer_id]
        assert record.cleanup_done is not None
        await record.cleanup_done
        assert record.private_key is None
        assert FileEventKind.DECLINED in h.kinds(h.sender_events)


MARKER = b"channel-test-fabricated-body"


class _NoopStream:
    """A stream a direct call of the channel's internals may close."""

    def __init__(self) -> None:
        self.sent: list[local_pb2.TransferUp] = []

    async def send_message(self, message: local_pb2.TransferUp) -> None:
        self.sent.append(message)

    async def cancel(self) -> None:
        return None

    async def __aexit__(self, *exc: Any) -> None:
        return None


def _marker() -> local_pb2.TransferRecord:
    return local_pb2.TransferRecord(sealed=MARKER)


def _data_body(offset: int, data: bytes) -> local_pb2.SealedBody:
    return local_pb2.SealedBody(data=local_pb2.TransferData(offset=offset, data=data))


def _fabricate(
    monkeypatch: pytest.MonkeyPatch,
    *,
    body: local_pb2.SealedBody | None = None,
    error: Callable[[], BaseException] | None = None,
) -> None:
    """Make the engine unwrap the marker record as *body* or raise *error*."""
    original_body = _seal.SealSession.open_body
    original_record = _seal.SealSession.open_record

    def open_body(self: Any, ciphertext: bytes) -> local_pb2.SealedBody:
        if bytes(ciphertext) == MARKER:
            if error is not None:
                raise error()
            assert body is not None
            return body
        return original_body(self, ciphertext)

    def open_record(self: Any, record: bytes) -> local_pb2.SealedBody:
        parsed = _records.decode_record(record)
        if parsed.WhichOneof("record") == "sealed" and bytes(parsed.sealed) == MARKER:
            if error is not None:
                raise error()
            assert body is not None
            return body
        return original_record(self, record)

    monkeypatch.setattr(_seal.SealSession, "open_body", open_body)
    monkeypatch.setattr(_seal.SealSession, "open_record", open_record)


async def _advance_to_next(clock: Any, below: float) -> None:
    """Advance to the earliest sleep, staying below *below* on the clock."""
    await until(lambda: min(clock.deadlines(), default=1e9) < below)
    clock.advance_to_next()
    await pump(20)


async def _await_failure(h: Any) -> None:
    """Let a failing transfer finish sending its result and event."""
    await until(lambda: _failed_event(h.sender_events) and bool(_failed_results(h)))


async def _accepted(h: Any, tmp_path: Path, size: int) -> str:
    directory = await _offer_and_accept(h, tmp_path, size)
    while h.sent:
        await h.deliver(h.sent.pop(0))
    return directory


def _sender_rules(h: Any) -> Any:
    transfer = h.sender.transfers().outgoing[0]
    record = h.sender._transfers[transfer.offer_id]
    assert record.sender_rules is not None
    return record.sender_rules


async def test_a_reconnect_without_progress_ends_at_the_resume_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=5),
        stall_timeout=Duration(seconds=1000),
    )
    script = ScriptedTransfer(drop_after_ready=True)
    async with harness(tmp_path, policy=policy, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await until(lambda: script.pairings >= 1)
        await until(lambda: script.drop_count >= 1)
        for _ in range(6):
            if _sender_rules(h).resumed >= 2 or _terminal(h, False):
                break
            await _advance_to_next(clock, 4.9)
            await pump(2000)
        transfer = h.sender.transfers().outgoing[0]
        record = h.sender._transfers[transfer.offer_id]
        # A reconnect that verifies nothing new does not restart the window.
        assert record.progress == 0.0
        assert _sender_rules(h).resumed >= 2
        assert not _terminal(h, False)
        clock.advance(5.0 - clock.time)
        await until(lambda: _terminal(h, False))
        assert clock.time == 5.0
        transfer = h.sender.transfers().outgoing[0]
        assert transfer.state is TransferState.FAILED
        assert transfer.reason == "connection_lost"
        await _await_failure(h)
        assert _failed_event(h.sender_events), h.sender_events


async def test_a_busy_refused_stream_is_not_a_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=100),
        stall_timeout=Duration(seconds=1000),
    )
    script = ScriptedTransfer(
        drop_after_ready=True,
        refuse_open=Status.RESOURCE_EXHAUSTED,
        refuse_after=2,
    )
    async with harness(tmp_path, policy=policy, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await until(lambda: script.pairings >= 1)
        await until(lambda: script.drop_count >= 1)
        for _ in range(8):
            if script.refused >= 3 or _terminal(h, False):
                break
            await _advance_to_next(clock, 99.0)
            await pump(2000)
        # A stream refused before its Start never used up a resume.
        assert script.refused >= 3
        assert _sender_rules(h).resumed == 0
        assert not _terminal(h, False)
        clock.advance(100.0 - clock.time)
        await until(lambda: _terminal(h, False))
        transfer = h.sender.transfers().outgoing[0]
        assert transfer.state is TransferState.FAILED
        assert transfer.reason == "connection_lost"
        assert clock.time == 100.0


async def test_a_busy_open_is_retried_and_the_transfer_completes(
    tmp_path: Path,
) -> None:
    script = ScriptedTransfer(refuse_open=Status.RESOURCE_EXHAUSTED, refuse_times=1)
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, False) and _terminal(h, True), rounds=200000)
        transfer = h.sender.transfers().outgoing[0]
        assert transfer.state is TransferState.COMPLETED, (
            transfer.reason,
            script.pairings,
            script.refused,
        )
        assert _sender_rules(h).resumed == 0


async def test_a_late_ready_reopens_and_counts_one_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=1000),
        stall_timeout=Duration(seconds=1000),
    )
    script = ScriptedTransfer(hold_first_ready=True)
    async with harness(tmp_path, policy=policy, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await until(lambda: script.ready_held)
        # The first Start's Ready timeout closes the stream; step to the
        # reconnect without jumping to the accepted expiry.
        await pump(400)
        for _ in range(8):
            if script.pairings >= 2:
                break
            deadlines = clock.deadlines()
            if deadlines and min(deadlines) < 999.0:
                clock.advance_to_next()
            await pump(400)
        await h.drive(lambda: _terminal(h, False) and _terminal(h, True), rounds=200000)
        transfer = h.sender.transfers().outgoing[0]
        assert transfer.state is TransferState.COMPLETED, (transfer.reason,)
        assert _sender_rules(h).resumed == 1


async def test_the_total_lifetime_ends_the_transfer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=100),
        stall_timeout=Duration(seconds=1000),
    )
    script = ScriptedTransfer(gate_after=1, hold_receiver_from=2)
    async with harness(tmp_path, policy=policy, transfer=script.handler()) as h:
        await _accepted(h, tmp_path, 800_000)
        await until(lambda: script.gated == 1)
        clock.advance(50)
        script.gate.set()
        # Deliver everything but the completed result, so the sender keeps
        # waiting for an outcome and only its total lifetime can end it.
        for _ in range(200000):
            while h.sent:
                request = h.sent.pop(0)
                if request.to_address == SENDER_ADDR and request.file.HasField(
                    "result"
                ):
                    continue
                await h.deliver(request)
            if _terminal(h, True):
                break
            await asyncio.sleep(0 if _ % 20 else 0.001)
        assert _terminal(h, True)
        assert not _terminal(h, False)
        # The total lifetime is size/65536 seconds plus the resume window.
        await advance_until(clock, lambda: _terminal(h, False), steps=4000)
        assert clock.time == 112.0
        transfer = h.sender.transfers().outgoing[0]
        assert transfer.state is TransferState.FAILED
        assert transfer.reason == "connection_lost"
        await _await_failure(h)
        assert _failed_event(h.sender_events), h.sender_events


async def test_the_ack_tick_rearms_after_an_ack(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=1000),
        stall_timeout=Duration(seconds=1000),
    )
    script = ScriptedTransfer(gate_each_after=64)
    async with harness(tmp_path, policy=policy, transfer=script.handler()) as h:
        await _accepted(h, tmp_path, 5 * 1024 * 1024)
        await h.drive(lambda: script.gated == 1, rounds=200000)
        clock.advance(1.0)
        script.gate.set()
        await h.drive(lambda: script.gated == 2, rounds=200000)
        # The fourth MiB is acknowledged immediately.
        await until(lambda: script.receiver_sealed >= 1)
        assert script.receiver_sealed == 1
        clock.advance(1.0)
        script.gate.set()
        await h.drive(lambda: script.gated == 3, rounds=200000)
        await pump(400)
        assert script.receiver_sealed == 1
        clock.advance(8.0)
        await pump(40)
        assert script.receiver_sealed == 1
        clock.advance(1.0)
        await pump(40)
        assert script.receiver_sealed == 2


@pytest.mark.parametrize(
    "failure, status, state",
    [
        ("ready", Status.CANCELLED, TransferState.CANCELLED),
        ("ready", Status.DEADLINE_EXCEEDED, TransferState.EXPIRED),
        ("open", Status.CANCELLED, TransferState.CANCELLED),
        ("open", Status.DEADLINE_EXCEEDED, TransferState.EXPIRED),
    ],
)
async def test_a_stream_status_after_a_failed_send_ends_the_transfer(
    tmp_path: Path,
    failure: str,
    status: Status,
    state: TransferState,
) -> None:
    if failure == "ready":
        script = ScriptedTransfer(end_on_ready=status)
    else:
        script = ScriptedTransfer(end_after_open=status)
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _accepted(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, False), rounds=200000)
        transfer = h.sender.transfers().outgoing[0]
        assert transfer.state is state, (transfer.state, transfer.reason)


async def test_a_cancel_waits_for_an_in_flight_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = threading.Event()
    release = threading.Event()
    original = _part.Part.write_at

    def blocked(self: _part.Part, offset: int, data: bytes) -> None:
        entered.set()
        release.wait(2)
        original(self, offset, data)

    monkeypatch.setattr(_part.Part, "write_at", blocked)
    async with harness(tmp_path) as h:
        await _accepted(h, tmp_path, 800_000)
        await asyncio.to_thread(entered.wait, 2)
        offer_id = h.receiver.transfers().incoming[0].offer_id
        cancel = asyncio.create_task(h.receiver.cancel_transfer(offer_id))
        await pump(40)
        assert not cancel.done()
        release.set()
        await until(lambda: cancel.done(), rounds=20000)
        await cancel
        assert h.receiver.transfers().incoming[0].state is TransferState.CANCELLED


async def test_a_done_before_the_end_is_protocol_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fabricate(monkeypatch, body=local_pb2.SealedBody(done=local_pb2.TransferDone()))
    script = ScriptedTransfer(inject_to_sender=_marker())
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, False))
        assert h.sender.transfers().outgoing[0].reason == "protocol_error"


async def test_a_start_for_a_completed_token_gets_the_stored_result(
    tmp_path: Path,
) -> None:
    async with harness(tmp_path) as h:
        await _accepted(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, True), rounds=200000)
        await h.drive(
            lambda: (
                len(h.receiver_events) >= 2
                and any(
                    request.file.HasField("result")
                    and request.file.result.outcome == "completed"
                    for request in h.history
                )
            ),
            rounds=200000,
        )
        incoming = h.receiver.transfers().incoming[0]
        assert incoming.state is TransferState.COMPLETED
        record = h.receiver._transfers[incoming.offer_id]
        completed_before = [
            request
            for request in h.history
            if request.file.HasField("result")
            and request.file.result.outcome == "completed"
        ]
        events_before = len(h.receiver_events)
        stream = _NoopStream()
        conn = _channel.Conn(stream, opened=0.0)
        start = local_pb2.TransferRecord(
            start=local_pb2.TransferStart(
                offer_id=record.offer_id,
                token=record.token,
                nonce=secrets.token_bytes(16),
            )
        )
        outcome, session = await _channel._handle_start(h.receiver, record, conn, start)
        assert outcome == _channel.STOP
        assert session is None
        completed = [
            request
            for request in h.history
            if request.file.HasField("result")
            and request.file.result.outcome == "completed"
        ]
        assert len(completed) == len(completed_before) + 1
        assert len(h.receiver_events) == events_before


async def test_a_start_naming_another_offer_is_protocol_error(
    tmp_path: Path,
) -> None:
    other = local_pb2.TransferRecord(
        start=local_pb2.TransferStart(
            offer_id="00000000-0000-4000-8000-000000000000",
            token=b"t" * 32,
            nonce=b"n" * 16,
        )
    )
    script = ScriptedTransfer(inject_first=other)
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, True))
        assert h.receiver.transfers().incoming[0].reason == "protocol_error"
        assert not [
            report
            for report in h.audits
            if report.kind == local_pb2.AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED
        ]


@pytest.mark.parametrize("incoming", [True, False])
async def test_a_sealed_body_that_does_not_parse_is_protocol_error_on_either_side(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, incoming: bool
) -> None:
    _fabricate(
        monkeypatch,
        error=lambda: _records.RecordError("protocol_error", "malformed"),
    )
    if incoming:
        script = ScriptedTransfer(inject_after_start=_marker())
    else:
        script = ScriptedTransfer(inject_to_sender=_marker())
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, incoming))
        transfer = (
            h.receiver.transfers().incoming[0]
            if incoming
            else h.sender.transfers().outgoing[0]
        )
        assert transfer.reason == "protocol_error", (transfer.state, transfer.reason)


@pytest.mark.parametrize(
    "body, after, reason",
    [
        (_data_body(1, b"z" * BLOCK), 1, "checksum_mismatch"),
        (_data_body(12 * BLOCK, b"y" * BLOCK), 12, "size_mismatch"),
    ],
)
async def test_a_data_rule_failure_ends_with_its_reason_and_reports_content(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    body: local_pb2.SealedBody,
    after: int,
    reason: str,
) -> None:
    _fabricate(monkeypatch, body=body)
    script = ScriptedTransfer(inject_after_data=(after, _marker()))
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, True))
        transfer = h.receiver.transfers().incoming[0]
        assert transfer.reason == reason, (transfer.state, transfer.reason)
        await until(
            lambda: any(
                report.kind == local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH
                for report in h.audits
            )
        )
        reports = [
            report
            for report in h.audits
            if report.kind == local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH
        ]
        assert len(reports) == 1, [report.kind for report in h.audits]


async def test_an_end_short_of_the_size_is_size_mismatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fabricate(monkeypatch, body=local_pb2.SealedBody(end=local_pb2.TransferEnd()))
    script = ScriptedTransfer(inject_after_data=(1, _marker()))
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, True))
        transfer = h.receiver.transfers().incoming[0]
        assert transfer.reason == "size_mismatch", (transfer.state, transfer.reason)
        await until(
            lambda: any(
                report.kind == local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH
                for report in h.audits
            )
        )


async def test_a_source_change_during_the_send_is_source_changed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = _source.Source.read_block
    calls = 0

    def read_block(self: Any, offset: int, length: int) -> bytes:
        nonlocal calls
        calls += 1
        if calls >= 3:
            raise _source.SourceChanged("the file changed")
        return original(self, offset, length)

    monkeypatch.setattr(_source.Source, "read_block", read_block)
    async with harness(tmp_path) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, False))
        transfer = h.sender.transfers().outgoing[0]
        assert transfer.reason == "source_changed", (transfer.state, transfer.reason)


async def test_the_resume_cap_ends_the_transfer_after_sixteen_resumes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=1000),
        stall_timeout=Duration(seconds=1000),
    )
    script = ScriptedTransfer(drop_every=True)
    async with harness(tmp_path, policy=policy, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        for _ in range(80):
            if _terminal(h, False):
                break
            deadlines = clock.deadlines()
            if deadlines and min(deadlines) < 999.0:
                clock.advance_to_next()
            await pump(400)
        transfer = h.sender.transfers().outgoing[0]
        assert transfer.state is TransferState.FAILED, (transfer.state, transfer.reason)
        assert transfer.reason == "connection_lost"
        assert _sender_rules(h).resumed == _records.MAX_RESUMES


async def test_a_clock_does_not_fail_a_publication_in_progress(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = threading.Event()
    release = threading.Event()
    original = _part.Part.finish

    def blocked(self: _part.Part, sha256: str) -> str:
        entered.set()
        release.wait(2)
        return original(self, sha256)

    monkeypatch.setattr(_part.Part, "finish", blocked)
    clock = install_clock(monkeypatch)
    policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=1),
        stall_timeout=Duration(seconds=1),
    )
    async with harness(tmp_path, policy=policy) as h:
        await _accepted(h, tmp_path, 800_000)
        await asyncio.to_thread(entered.wait, 2)
        clock.advance(5)
        await pump(40)
        # The receiver's publication is not failed by a clock; the sender's
        # own resume window may still run out while it waits for the result.
        assert not [
            request for request in _failed_results(h) if request.agent_id == RECEIVER_ID
        ]
        release.set()
        await h.drive(lambda: _terminal(h, False) and _terminal(h, True), rounds=200000)
        assert h.receiver.transfers().incoming[0].state is TransferState.COMPLETED


async def test_close_during_a_channel_publication_sends_completed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = threading.Event()
    release = threading.Event()
    original = _part.Part.finish

    def blocked(self: _part.Part, sha256: str) -> str:
        entered.set()
        release.wait(2)
        return original(self, sha256)

    monkeypatch.setattr(_part.Part, "finish", blocked)
    async with harness(tmp_path) as h:
        await _accepted(h, tmp_path, 800_000)
        await asyncio.to_thread(entered.wait, 2)
        close_task = asyncio.create_task(h.receiver.close())
        await pump(20)
        release.set()
        await until(lambda: close_task.done(), rounds=40000)
        await close_task
        incoming = h.receiver.transfers().incoming[0]
        assert incoming.state is TransferState.COMPLETED
        assert incoming.local_path
        assert FileEventKind.RECEIVED not in h.kinds(h.receiver_events)
        assert [
            request
            for request in h.history
            if request.file.HasField("result")
            and request.file.result.outcome == "completed"
        ]
        assert not _failed_results(h)


async def test_a_cancelled_finish_during_close_finalizes_the_channel_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = threading.Event()
    release = threading.Event()
    original = _part.Part.finish

    def blocked(self: _part.Part, sha256: str) -> str:
        entered.set()
        release.wait(2)
        return original(self, sha256)

    monkeypatch.setattr(_part.Part, "finish", blocked)
    clock = install_clock(monkeypatch)
    policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=1000),
        stall_timeout=Duration(seconds=1000),
    )
    async with harness(tmp_path, policy=policy) as h:
        directory = await _accepted(h, tmp_path, 800_000)
        await asyncio.to_thread(entered.wait, 2)
        close_task = asyncio.create_task(h.receiver.close())
        await pump(20)
        clock.advance(3.0)
        await pump(40)
        release.set()
        await until(lambda: close_task.done(), rounds=40000)
        await close_task
        incoming = h.receiver.transfers().incoming[0]
        assert incoming.state is TransferState.COMPLETED, (
            incoming.state,
            incoming.reason,
        )
        assert incoming.local_path
        assert await asyncio.to_thread(os.path.exists, incoming.local_path)
        assert published_files(directory)


class _RawStream:
    """The protocol-stream attributes ``_trailer_status`` reads."""

    def __init__(
        self,
        *,
        headers: list[tuple[str, str]] | None = None,
        trailers: list[tuple[str, str]] | None = None,
    ) -> None:
        self.headers = headers
        self.trailers = trailers


class _StatusStream:
    """A client stream a write failed on, with a scripted ending."""

    def __init__(
        self,
        *,
        raw: Any = None,
        end_exc: BaseException | None = None,
        trailing_exc: BaseException | None = None,
    ) -> None:
        self._stream = raw
        self._end_exc = end_exc
        self._trailing_exc = trailing_exc

    async def end(self) -> None:
        if self._end_exc is not None:
            raise self._end_exc

    async def recv_trailing_metadata(self) -> None:
        if self._trailing_exc is not None:
            raise self._trailing_exc


def test_the_trailer_status_reads_what_the_stream_received() -> None:
    assert _channel._trailer_status(object()) is None
    assert _channel._trailer_status(_StatusStream(raw=_RawStream())) is None
    assert (
        _channel._trailer_status(
            _StatusStream(raw=_RawStream(trailers=[("grpc-message", "x")]))
        )
        is None
    )
    assert (
        _channel._trailer_status(
            _StatusStream(raw=_RawStream(trailers=[("grpc-status", "abc")]))
        )
        is None
    )
    assert (
        _channel._trailer_status(
            _StatusStream(raw=_RawStream(headers=[("grpc-status", "0")]))
        )
        is None
    )
    error = _channel._trailer_status(
        _StatusStream(
            raw=_RawStream(
                trailers=[
                    ("grpc-status", str(Status.CANCELLED.value)),
                    ("grpc-message", "cancelled"),
                ]
            )
        )
    )
    assert isinstance(error, GRPCError)
    assert error.status is Status.CANCELLED
    headers_error = _channel._trailer_status(
        _StatusStream(raw=_RawStream(headers=[("grpc-status", "9")]))
    )
    assert isinstance(headers_error, GRPCError)
    assert headers_error.status is Status.FAILED_PRECONDITION
    unknown = _channel._trailer_status(
        _StatusStream(raw=_RawStream(trailers=[("grpc-status", "999")]))
    )
    assert isinstance(unknown, GRPCError)
    assert unknown.status is Status.UNKNOWN


async def test_the_stream_status_prefers_the_status_it_already_has() -> None:
    known = GRPCError(Status.CANCELLED, "cancelled")
    assert await _channel._stream_status(_StatusStream(), known) is known

    trailing = GRPCError(Status.DEADLINE_EXCEEDED, "expired")
    raised = await _channel._stream_status(
        _StatusStream(trailing_exc=trailing), OSError("write")
    )
    assert raised is trailing

    read = _channel._trailer_status(
        _StatusStream(raw=_RawStream(trailers=[("grpc-status", "9")]))
    )
    assert read is not None
    fallback = await _channel._stream_status(
        _StatusStream(
            raw=_RawStream(trailers=[("grpc-status", "9")]),
            end_exc=RuntimeError("closed"),
            trailing_exc=RuntimeError("not ended"),
        ),
        OSError("write"),
    )
    assert isinstance(fallback, GRPCError)
    assert fallback.status is read.status

    original = OSError("write")
    plain = await _channel._stream_status(_StatusStream(), original)
    assert plain is original


class _LateQueue(asyncio.Queue[tuple[str, Any]]):
    """A queue whose first read after the drain delivers one item."""

    def __init__(self, item: tuple[str, Any]) -> None:
        super().__init__()
        self._item = item

    def get_nowait(self) -> tuple[str, Any]:
        raise asyncio.QueueEmpty

    async def get(self) -> tuple[str, Any]:
        return self._item


async def test_a_failed_send_reads_the_readers_error_or_the_status() -> None:
    known = GRPCError(Status.INVALID_ARGUMENT, "bad")
    conn = _channel.Conn(_StatusStream(), opened=0.0)
    assert await _channel._send_failed(conn, known) is known

    reader = OSError("reader")
    queued = asyncio.Queue[tuple[str, Any]]()
    queued.put_nowait(("error", reader))
    assert await _channel._send_failed(conn, OSError("write"), queued) is reader

    late = OSError("late reader")
    assert (
        await _channel._send_failed(conn, OSError("write"), _LateQueue(("error", late)))
        is late
    )

    status_conn = _channel.Conn(
        _StatusStream(
            raw=_RawStream(trailers=[("grpc-status", str(Status.UNAVAILABLE.value))])
        ),
        opened=0.0,
    )
    status = await _channel._send_failed(status_conn, OSError("write"))
    assert isinstance(status, GRPCError)
    assert status.status is Status.UNAVAILABLE

    empty = asyncio.Queue[tuple[str, Any]]()
    timeout = await _channel._send_failed(conn, OSError("write"), empty)
    assert isinstance(timeout, OSError)


async def test_a_clean_stream_end_has_no_status() -> None:
    class _Clean:
        def __init__(self) -> None:
            self.ended = False

        async def end(self) -> None:
            self.ended = True

        async def recv_trailing_metadata(self) -> None:
            return None

    status = await _channel._stream_status(_Clean(), OSError("write"))
    assert isinstance(status, OSError)

    class _ProtocolFailure:
        async def end(self) -> None:
            return None

        async def recv_trailing_metadata(self) -> None:
            raise RuntimeError("Outgoing stream was not ended")

    with pytest.raises(_channel.StreamEnded):
        await _channel._finish_stream(_ProtocolFailure())


@pytest.mark.parametrize(
    "status, reason",
    [
        (Status.FAILED_PRECONDITION, "connection_lost"),
        (Status.INVALID_ARGUMENT, "protocol_error"),
    ],
)
async def test_a_refused_receiver_stream_fails_the_receiver(
    tmp_path: Path, status: Status, reason: str
) -> None:
    script = ScriptedTransfer(refuse_open=status)
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, True), rounds=20000)
        transfer = h.receiver.transfers().incoming[0]
        assert transfer.state is TransferState.FAILED
        assert transfer.reason == reason


@pytest.mark.parametrize("incoming", [True, False])
@pytest.mark.parametrize("reason", ["cancelled", "not_a_reason"])
async def test_a_sealed_abort_ends_the_transfer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, incoming: bool, reason: str
) -> None:
    _fabricate(
        monkeypatch,
        body=local_pb2.SealedBody(abort=local_pb2.TransferAbort(reason=reason)),
    )
    if incoming:
        script = ScriptedTransfer(inject_after_start=_marker())
    else:
        script = ScriptedTransfer(inject_to_sender=_marker())
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, incoming), rounds=20000)
        transfer = (
            h.receiver.transfers().incoming[0]
            if incoming
            else h.sender.transfers().outgoing[0]
        )
        expected = reason if reason in _channel._SEALED_ABORT else "protocol_error"
        assert transfer.reason == expected, (transfer.state, transfer.reason)
        engine = h.receiver if incoming else h.sender
        record = engine._transfers[transfer.offer_id]
        assert record.cleanup_done is not None
        await record.cleanup_done
        events = h.receiver_events if incoming else h.sender_events
        assert FileEventKind.FAILED in h.kinds(events)


async def test_an_ack_that_does_not_advance_ends_protocol_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fabricate(
        monkeypatch, body=local_pb2.SealedBody(ack=local_pb2.TransferAck(offset=0))
    )
    script = ScriptedTransfer(inject_to_sender=_marker())
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, False), rounds=20000)
        assert h.sender.transfers().outgoing[0].reason == "protocol_error"


async def test_a_data_body_to_the_sender_is_protocol_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fabricate(monkeypatch, body=_data_body(0, b"x" * BLOCK))
    script = ScriptedTransfer(inject_to_sender=_marker())
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, False), rounds=20000)
        assert h.sender.transfers().outgoing[0].reason == "protocol_error"


async def test_a_sealed_record_before_the_start_is_protocol_error(
    tmp_path: Path,
) -> None:
    script = ScriptedTransfer(inject_first=_marker())
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, True), rounds=20000)
        assert h.receiver.transfers().incoming[0].reason == "protocol_error"


async def test_close_leaves_nothing_running(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await h.sender.close()
        events = len(h.sender_events)
        sends = len([request for request in h.history if request.agent_id == SENDER_ID])
        await pump(300)
        assert len(h.sender_events) == events
        assert (
            len([request for request in h.history if request.agent_id == SENDER_ID])
            == sends
        )


async def test_a_write_queued_before_the_lock_never_reaches_a_closed_part(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = _engine._locked
    entered = threading.Event()
    gate = threading.Event()
    captured: list[BaseException] = []

    def locking(lock: Any, func: Any, *args: Any, **kwargs: Any) -> Any:
        if getattr(func, "__name__", "") == "write_at":
            entered.set()
            gate.wait(5)
            try:
                return original(lock, func, *args, **kwargs)
            except BaseException as exc:
                captured.append(exc)
                raise
        return original(lock, func, *args, **kwargs)

    monkeypatch.setattr(_engine, "_locked", locking)
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "big.bin", b"x" * 800_000)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        await h.receiver.accept_file(offer.offer_id)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await until(lambda: entered.is_set())
        await h.receiver.cancel_transfer(offer.offer_id)
        await pump(50)
        gate.set()
        await until(lambda: bool(captured))
        assert isinstance(captured[0], _part.WriteFailed)
        failed = [
            request
            for request in h.history
            if request.file.HasField("result")
            and request.file.result.outcome == "failed"
        ]
        assert failed == []


async def test_a_cancelled_channel_ends_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with harness(tmp_path) as h:
        directory = await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        transfer = h.sender.transfers().outgoing[0]
        record = h.sender._transfers[transfer.offer_id]
        conn = _channel.Conn(_NoopStream(), opened=0.0)
        record.conn = conn
        entered, gate = _gate_first_close_channel(monkeypatch, h.sender)
        before = [
            kind for kind, _ in h.sender_events if kind is FileEventKind.CANCELLED
        ]
        first = await _channel._sender_ended(
            h.sender, record, GRPCError(Status.CANCELLED, "cancelled")
        )
        cleanup = record.cleanup_done
        assert cleanup is not None
        await until(lambda: entered.is_set())
        second = await _channel._sender_ended(
            h.sender, record, GRPCError(Status.CANCELLED, "cancelled")
        )
        state_after = record.state
        same_cleanup = record.cleanup_done is cleanup
        closed = conn.closed
        remaining = record.conn
        gate.set()
        await cleanup
        assert first == _channel.STOP
        assert second == _channel.STOP
        assert state_after is TransferState.CANCELLED
        assert same_cleanup
        assert closed
        assert remaining is None
        after = [kind for kind, _ in h.sender_events if kind is FileEventKind.CANCELLED]
        assert len(after) == len(before) + 1
        assert directory


async def test_a_cancelled_sender_ignores_a_later_failed_result(
    tmp_path: Path,
) -> None:
    script = ScriptedTransfer(end_once=Status.CANCELLED)
    async with harness(tmp_path, transfer=script.handler()) as h:
        path = write_file(tmp_path, "big.bin", b"x" * 800_000)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        await h.receiver.accept_file(offer.offer_id)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await h.drive(lambda: _terminal(h, False))
        result = local_pb2.FileMessage(
            offer_id=offer.offer_id,
            result=local_pb2.FileResult(outcome="failed", reason="connection_lost"),
        )
        await h.deliver(
            local_pb2.SendRequest(
                agent_id=RECEIVER_ID, to_address=SENDER_ADDR, file=result
            )
        )
        await pump(50)
        transfer = h.sender.transfers().outgoing[0]
        assert transfer.state is TransferState.CANCELLED
        results = [
            request
            for request in h.history
            if request.agent_id == SENDER_ID and request.file.HasField("result")
        ]
        assert results == []


async def test_close_waits_for_a_channel_watcher(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        record = h.sender._transfers[h.sender.transfers().outgoing[0].offer_id]

        async def watcher() -> None:
            await asyncio.Event().wait()

        task = asyncio.get_running_loop().create_task(watcher())
        record.channel_timers.append(task)
        await h.sender.close()
        assert task.done()


async def test_a_repeated_start_does_not_move_the_receiver_progress(
    tmp_path: Path,
) -> None:
    async with harness(tmp_path) as h:
        await _accepted(h, tmp_path, 800_000)
        await h.drive(
            lambda: (
                h.receiver.transfers().incoming[0].state is TransferState.TRANSFERRING
            )
        )
        record = h.receiver._transfers[h.receiver.transfers().incoming[0].offer_id]
        before = record.progress
        conn = _channel.Conn(_NoopStream(), opened=0.0)
        start = local_pb2.TransferRecord(
            start=local_pb2.TransferStart(
                offer_id=record.offer_id,
                token=record.token,
                nonce=secrets.token_bytes(16),
            )
        )
        outcome, session = await _channel._handle_start(h.receiver, record, conn, start)
        assert outcome == _channel.CONTINUE
        assert session is not None
        assert record.progress == before


async def test_a_sender_abort_detail_over_256_bytes_is_protocol_error(
    tmp_path: Path,
) -> None:
    detail = local_pb2.TransferAbort(reason="token_rejected", detail="é" * 200)
    script = ScriptedTransfer(abort_detail=detail)
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        await h.drive(lambda: _terminal(h, False))
        assert h.sender.transfers().outgoing[0].reason == "protocol_error"


async def test_two_cancelled_endings_emit_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with harness(tmp_path) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        transfer = h.sender.transfers().outgoing[0]
        record = h.sender._transfers[transfer.offer_id]
        conn = _channel.Conn(_NoopStream(), opened=0.0)
        record.conn = conn
        entered, gate = _gate_first_close_channel(monkeypatch, h.sender)
        before = [
            kind for kind, _ in h.sender_events if kind is FileEventKind.CANCELLED
        ]
        tasks = [
            asyncio.create_task(
                _channel._sender_ended(
                    h.sender, record, GRPCError(Status.CANCELLED, "cancelled")
                )
            )
            for _ in range(2)
        ]
        await until(lambda: entered.is_set())
        cleanup = record.cleanup_done
        gate.set()
        results = await asyncio.gather(*tasks)
        assert cleanup is not None
        await cleanup
        assert results == [_channel.STOP, _channel.STOP]
        assert record.cleanup_done is cleanup
        assert record.state is TransferState.CANCELLED
        after = [kind for kind, _ in h.sender_events if kind is FileEventKind.CANCELLED]
        assert len(after) == len(before) + 1


async def test_a_completed_result_wins_against_a_cancel(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await h.drive(
            lambda: h.sender.transfers().outgoing[0].state is TransferState.TRANSFERRING
        )
        transfer = h.sender.transfers().outgoing[0]
        result = local_pb2.FileMessage(
            offer_id=transfer.offer_id,
            result=local_pb2.FileResult(outcome="completed", bytes=800_000),
        )
        delivery = h.sender

        async def deliver() -> None:
            answer = await delivery.handle_delivery(
                h.delivery(
                    local_pb2.SendRequest(
                        agent_id=RECEIVER_ID,
                        to_address=SENDER_ADDR,
                        file=result,
                    )
                )
            )
            await answer()

        async def cancel() -> None:
            try:
                await h.sender.cancel_transfer(transfer.offer_id)
            except Exception:
                pass

        await asyncio.gather(deliver(), cancel())
        await pump(50)
        terminal = [
            kind
            for kind, _ in h.sender_events
            if kind in (FileEventKind.COMPLETED, FileEventKind.CANCELLED)
        ]
        assert len(terminal) == 1
        assert h.sender.transfers().outgoing[0].state in (
            TransferState.COMPLETED,
            TransferState.CANCELLED,
        )
        if h.sender.transfers().outgoing[0].state is TransferState.COMPLETED:
            cancelled = [
                request
                for request in h.history
                if request.agent_id == SENDER_ID
                and request.file.HasField("result")
                and request.file.result.outcome == "cancelled"
            ]
            assert cancelled == []


async def test_a_cancelled_cleanup_leaves_the_record_terminal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with harness(tmp_path) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        record = h.sender._transfers[h.sender.transfers().outgoing[0].offer_id]
        gate = asyncio.Event()
        original = h.sender._close_channel

        async def slow_close(*args: Any, **kwargs: Any) -> None:
            await gate.wait()
            await original(*args, **kwargs)

        monkeypatch.setattr(h.sender, "_close_channel", slow_close)
        before = [
            kind for kind, _ in h.sender_events if kind is FileEventKind.CANCELLED
        ]
        task = asyncio.get_running_loop().create_task(
            h.sender.cancel_transfer(record.offer_id)
        )
        await until(lambda: record.state is TransferState.CANCELLED)
        task.cancel()
        await pump(20)
        done_before_gate = task.done()
        gate.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert done_before_gate
        assert record.cleanup_done is not None
        await record.cleanup_done
        assert record.state is TransferState.CANCELLED
        after = [kind for kind, _ in h.sender_events if kind is FileEventKind.CANCELLED]
        assert len(after) == len(before) + 1


async def test_the_accept_unique_address_becomes_the_sender_peer(
    tmp_path: Path,
) -> None:
    script = ScriptedTransfer()
    async with harness(tmp_path, transfer=script.handler()) as h:
        path = write_file(tmp_path, "big.bin", b"x" * 800_000)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        await h.receiver.accept_file(offer.offer_id)
        accepted = h.sent.pop(0)
        unique = "bob [9]@" + "c" * 64
        delivery = h.delivery(accepted)
        delivery.sender_unique_address = unique
        answer = await h.sender.handle_delivery(delivery)
        await answer()
        await h.drive(
            lambda: (
                bool(script.open_peers)
                and h.receiver.transfers().incoming[0].state is TransferState.COMPLETED
            ),
            rounds=200000,
        )
        assert h.sender._transfers[offer.offer_id].peer == unique
        assert unique in script.open_peers


async def test_progress_is_reported_during_a_channel_transfer(
    tmp_path: Path,
) -> None:
    size = 5 * 1024 * 1024
    script = ScriptedTransfer(pause_after=70)
    async with harness(tmp_path, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, size)
        await h.drive(lambda: script.paused_at == 70, rounds=400000)
        receiver_bytes = h.receiver.transfers().incoming[0].bytes
        assert 0 < receiver_bytes < size
        await h.drive(lambda: h.sender.transfers().outgoing[0].bytes > 0, rounds=200000)
        sender_bytes = h.sender.transfers().outgoing[0].bytes
        assert 0 < sender_bytes < size
        script.resume.set()
        await h.drive(lambda: _terminal(h, False) and _terminal(h, True), rounds=400000)
        assert h.sender.transfers().outgoing[0].bytes == size
        assert h.receiver.transfers().incoming[0].bytes == size


async def test_a_losing_recv_fail_sends_no_second_failed_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=1),
        stall_timeout=Duration(seconds=100),
    )
    script = ScriptedTransfer(pause_after=1)
    async with harness(tmp_path, policy=policy, transfer=script.handler()) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        record = h.receiver._transfers[h.receiver.transfers().incoming[0].offer_id]
        await h.drive(lambda: script.paused_at == 1, rounds=200000)
        clock.advance(2.0)
        await until(lambda: record.state is TransferState.FAILED)
        assert record.cleanup_done is not None
        await record.cleanup_done
        script.resume.set()
        # The later _recv_fail loses the claim: it sends no abort and no result.
        stream = _NoopStream()
        conn = _channel.Conn(stream, opened=0.0)
        future = _channel._begin_recv_fail(
            h.receiver,
            record,
            conn,
            "checksum_mismatch",
            _channel._REPORT_CONTENT,
            None,
        )
        assert future is None
        assert stream.sent == []
        await pump(100)
        receiver_failed = [
            request
            for request in h.history
            if request.agent_id == RECEIVER_ID
            and request.file.HasField("result")
            and request.file.result.outcome == "failed"
        ]
        assert len(receiver_failed) == 1, len(receiver_failed)
        assert receiver_failed[0].file.result.reason == "connection_lost"


async def test_close_during_done_after_finish_completes_the_transfer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = asyncio.Event()
    gate = asyncio.Event()
    original = _channel.Conn.finish

    async def slow_finish(self: Any) -> None:
        entered.set()
        await gate.wait()
        await original(self)

    monkeypatch.setattr(_channel.Conn, "finish", slow_finish)
    async with harness(tmp_path) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await until(lambda: entered.is_set())
        record = h.receiver._transfers[h.receiver.transfers().incoming[0].offer_id]
        await h.receiver.close()
        gate.set()
        assert record.state is TransferState.COMPLETED
        assert record.publishing is False


async def test_an_incoming_completed_result_is_ignored(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        record = h.receiver._transfers[h.receiver.transfers().incoming[0].offer_id]
        result = local_pb2.FileMessage(
            offer_id=record.offer_id,
            result=local_pb2.FileResult(outcome="completed", bytes=800_000),
        )
        answer = await h.receiver.handle_delivery(
            h.delivery(
                local_pb2.SendRequest(
                    agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=result
                )
            )
        )
        await answer()
        assert h.receiver.transfers().incoming[0].state is not (TransferState.COMPLETED)


@pytest.mark.parametrize(
    "ending, outcome",
    [
        ("recv_fail", "failed"),
        ("refused", "failed"),
        ("invalid", "failed"),
        ("expire", "expired"),
    ],
)
async def test_close_waiting_sends_no_result_for_an_ending(
    tmp_path: Path, ending: str, outcome: str
) -> None:
    entered = asyncio.Event()
    gate = asyncio.Event()

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if (
            request.agent_id == RECEIVER_ID
            and request.file.HasField("result")
            and request.file.result.outcome == "cancelled"
        ):
            entered.set()
            await gate.wait()
        return local_pb2.SendResponse()

    async with harness(tmp_path, send_handler=send) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        record = h.receiver._transfers[h.receiver.transfers().incoming[0].offer_id]
        close_task = asyncio.create_task(h.receiver.close())
        await until(lambda: entered.is_set())
        if ending == "recv_fail":
            stream = _NoopStream()
            conn = _channel.Conn(stream, opened=0.0)
            future = _channel._begin_recv_fail(
                h.receiver, record, conn, "protocol_error", 0, None
            )
            assert future is None
            assert stream.sent == []
        elif ending in ("refused", "invalid"):
            status = (
                Status.FAILED_PRECONDITION
                if ending == "refused"
                else Status.INVALID_ARGUMENT
            )
            assert (
                await _channel._receiver_ended(
                    h.receiver, record, GRPCError(status, "scripted")
                )
                == _channel.STOP
            )
        else:
            assert h.receiver._start_expire(record, tell=True) is None
        await pump(50)
        still_open = not close_task.done()
        state = record.state
        results = [
            request
            for request in h.history
            if request.agent_id == RECEIVER_ID
            and request.file.HasField("result")
            and request.file.result.outcome == outcome
        ]
        gate.set()
        await until(lambda: close_task.done())
        await close_task
        assert still_open
        assert state is TransferState.CANCELLED
        assert not results


async def test_an_ending_during_the_last_ack_prevents_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = asyncio.Event()
    gate = asyncio.Event()

    async def gated_send_ack(*args: Any, **kwargs: Any) -> int:
        entered.set()
        await gate.wait()
        return _channel.CONTINUE

    monkeypatch.setattr(_channel, "_send_ack", gated_send_ack)
    async with harness(tmp_path) as h:
        directory = await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await h.drive(lambda: entered.is_set(), rounds=40000)
        record = h.receiver._transfers[h.receiver.transfers().incoming[0].offer_id]
        assert h.receiver._claim_end(record, TransferState.CANCELLED, "cancelled")
        gate.set()
        await pump(300)
        await asyncio.sleep(0.05)
        assert record.state is TransferState.CANCELLED
        assert not record.publishing
        assert published_files(directory) == []
        assert not [
            request
            for request in h.history
            if request.agent_id == RECEIVER_ID
            and request.file.HasField("result")
            and request.file.result.outcome == "completed"
        ]


async def test_a_cancelled_queue_get_removes_its_waiter() -> None:
    queue: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
    task = asyncio.create_task(_channel._queue_get(queue, 100.0))
    await pump(20)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    queue.put_nowait(("body", 1))
    await pump(20)
    assert queue.qsize() == 1


class _ClosingStream:
    """A stream that records the calls Conn.close makes on it."""

    def __init__(self) -> None:
        self.cancelled = 0
        self.exited = 0
        self.sent: list[local_pb2.TransferUp] = []

    async def send_message(self, message: local_pb2.TransferUp) -> None:
        self.sent.append(message)

    async def cancel(self) -> None:
        self.cancelled += 1

    async def __aexit__(self, *exc: Any) -> None:
        self.exited += 1


async def test_a_cancelled_conn_close_still_cancels_its_stream() -> None:
    stream = _ClosingStream()
    conn = _channel.Conn(stream, opened=0.0)
    release = asyncio.Event()

    async def stubborn() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await release.wait()
            raise

    conn.timers.append(asyncio.create_task(stubborn()))
    close = asyncio.create_task(conn.close())
    await pump(20)
    assert not close.done()
    close.cancel()
    with pytest.raises(asyncio.CancelledError):
        await close
    assert stream.cancelled == 1
    assert stream.exited == 1
    assert conn.closed
    release.set()
    await pump(20)


async def test_read_block_after_a_cancelled_close_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = asyncio.Event()
    gate = asyncio.Event()
    async with harness(tmp_path) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await h.drive(
            lambda: h.sender.transfers().outgoing[0].state is TransferState.TRANSFERRING
        )
        record = h.sender._transfers[h.sender.transfers().outgoing[0].offer_id]
        source = record.source
        assert source is not None
        original = h.sender._close_channel

        async def slow_close(*args: Any, **kwargs: Any) -> None:
            entered.set()
            await gate.wait()
            await original(*args, **kwargs)

        monkeypatch.setattr(h.sender, "_close_channel", slow_close)
        task = asyncio.create_task(h.sender.cancel_transfer(record.offer_id))
        await until(lambda: entered.is_set())
        task.cancel()
        await pump(20)
        done_before_gate = task.done()
        # The caller's cancellation did not cancel the engine's cleanup.
        assert record.source is not None
        gate.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert done_before_gate
        assert record.cleanup_done is not None
        await record.cleanup_done
        assert record.source is None
        with pytest.raises(_source.SourceChanged):
            source.read_block(0, 65536)


async def test_a_channel_completion_runs_in_the_cleanup_task(
    tmp_path: Path,
) -> None:
    async with harness(tmp_path) as h:
        directory = await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await h.drive(
            lambda: (
                h.receiver.transfers().incoming[0].state is TransferState.COMPLETED
                and h.sender.transfers().outgoing[0].state is TransferState.COMPLETED
            )
        )
        record = h.receiver._transfers[h.receiver.transfers().incoming[0].offer_id]
        assert record.cleanup_done is not None
        await record.cleanup_done
        assert FileEventKind.RECEIVED in h.kinds(h.receiver_events)
        assert published_files(directory)
        assert [
            request
            for request in h.history
            if request.agent_id == RECEIVER_ID
            and request.file.HasField("result")
            and request.file.result.outcome == "completed"
        ]


async def test_receiver_end_does_not_swallow_its_task_cancellation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = asyncio.Event()
    gate = asyncio.Event()
    original = _channel.Conn.finish

    async def slow_finish(self: Any) -> None:
        entered.set()
        await gate.wait()
        await original(self)

    monkeypatch.setattr(_channel.Conn, "finish", slow_finish)
    async with harness(tmp_path) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await until(lambda: entered.is_set())
        record = h.receiver._transfers[h.receiver.transfers().incoming[0].offer_id]
        task = next(
            task
            for task in h.receiver._tasks
            if getattr(task.get_coro(), "__qualname__", "") == "run_receiver"
        )
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert record.state is TransferState.COMPLETED
        assert record.publishing is False
        assert record.local_path
        assert record.cleanup_done is not None
        gate.set()
        await record.cleanup_done


async def test_close_leaves_no_watcher_or_cleanup_pending(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=5),
        stall_timeout=Duration(seconds=100),
    )
    async with harness(tmp_path, policy=policy) as h:
        await _offer_and_accept(h, tmp_path, 800_000)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await h.drive(
            lambda: h.sender.transfers().outgoing[0].state is TransferState.TRANSFERRING
        )
        await h.sender.close()
        record = h.sender._transfers[h.sender.transfers().outgoing[0].offer_id]
        assert record.state is TransferState.CANCELLED
        assert record.cleanup_done is not None
        assert record.cleanup_done.done()
        assert not record.channel_timers
        clock.advance(10.0)
        await pump(100)
        assert record.state is TransferState.CANCELLED
        assert FileEventKind.FAILED not in h.kinds(h.sender_events)
        assert not [
            request
            for request in h.history
            if request.agent_id == SENDER_ID
            and request.file.HasField("result")
            and request.file.result.outcome == "failed"
        ]
        assert not h.sender._cleanups
        assert not [
            task
            for task in asyncio.all_tasks()
            if task is not asyncio.current_task()
            and getattr(task.get_coro(), "__qualname__", "")
            in (
                "_resume_watch",
                "_total_watch",
                "_arm_stall.<locals>.watch",
                "_arm_ack.<locals>.tick",
            )
        ]


async def test_a_losing_sender_stream_closes_its_connection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        record = h.sender._transfers[offer.offer_id]
        conn = _channel.Conn(_NoopStream(), opened=0.0)
        record.conn = conn
        entered, gate = _gate_first_close_channel(monkeypatch, h.sender)
        winner = h.sender._start_fail_outgoing(record, "connection_lost")
        assert winner is not None
        await until(lambda: entered.is_set())
        outcome = await _channel._sender_ended(
            h.sender, record, GRPCError(Status.FAILED_PRECONDITION, "refused")
        )
        closed = conn.closed
        remaining = record.conn
        gate.set()
        await winner
        assert outcome == _channel.STOP
        assert closed
        assert remaining is None


async def test_a_losing_receiver_stream_closes_its_connection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        record = h.receiver._transfers[offer_id]
        conn = _channel.Conn(_NoopStream(), opened=0.0)
        record.conn = conn
        entered, gate = _gate_first_close_channel(monkeypatch, h.receiver)
        winner = h.receiver._start_fail_incoming(record, "connection_lost", None)
        assert winner is not None
        await until(lambda: entered.is_set())
        outcome = await _channel._receiver_ended(
            h.receiver, record, GRPCError(Status.INVALID_ARGUMENT, "bad")
        )
        closed = conn.closed
        remaining = record.conn
        gate.set()
        await winner
        assert outcome == _channel.STOP
        assert closed
        assert remaining is None


async def test_the_sender_claims_a_note_start_failure_before_closing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail_start(self: Any, now: float) -> Any:
        raise _records.RecordError("connection_lost", "the transfer resumed too often")

    monkeypatch.setattr(_records.Sender, "note_start", fail_start)
    script = ScriptedTransfer()
    async with harness(tmp_path, transfer=script.handler()) as h:
        path = write_file(tmp_path, "big.bin", b"x" * 800_000)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        record = h.sender._transfers[offer.offer_id]
        entered, gate = _gate_first_close_channel(monkeypatch, h.sender)
        await h.receiver.accept_file(offer.offer_id)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await until(lambda: entered.is_set())
        state = record.state
        cleanup = record.cleanup_done
        gate.set()
        assert state is TransferState.FAILED
        assert cleanup is not None
        await cleanup
        assert not script.sender_records


async def test_a_fail_outgoing_claimed_before_close_announces_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=1),
        stall_timeout=Duration(seconds=100),
    )
    script = ScriptedTransfer(pause_after=1)
    async with harness(tmp_path, policy=policy, transfer=script.handler()) as h:
        path = write_file(tmp_path, "big.bin", b"x" * 750_001)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        await h.receiver.accept_file(offer.offer_id)
        while h.sent:
            await h.deliver(h.sent.pop(0))
        await h.drive(lambda: script.paused_at == 1, rounds=200000)
        record = h.sender._transfers[offer.offer_id]
        entered, gate = _gate_first_close_channel(monkeypatch, h.sender)
        clock.advance(2.0)
        await until(lambda: entered.is_set())
        assert record.state is TransferState.FAILED
        assert record.cleanup_done is not None
        close_task = asyncio.create_task(h.sender.close())
        await pump(20)
        gate.set()
        await asyncio.wait_for(close_task, 2)
        script.resume.set()
        failed = [
            request
            for request in h.history
            if request.agent_id == SENDER_ID
            and request.file.HasField("result")
            and request.file.result.outcome == "failed"
        ]
        assert len(failed) == 1
        assert failed[0].file.result.reason == "connection_lost"
        assert not [
            request
            for request in h.history
            if request.agent_id == SENDER_ID
            and request.file.HasField("result")
            and request.file.result.outcome == "cancelled"
        ]


async def test_a_sender_stream_that_opens_after_the_end_sends_no_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "big.bin", b"x" * 800_000)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        record = h.sender._transfers[offer.offer_id]
        record.peer_public_key = _seal.EphemeralKey.generate().public_bytes
        stream = _NoopStream()
        conn = _channel.Conn(stream, opened=0.0)

        async def opened(engine: Any, record: Any) -> Any:
            return conn

        monkeypatch.setattr(_channel, "open_stream", opened)
        entered, gate = _gate_first_close_channel(monkeypatch, h.sender)
        h.sender._start_local_end(
            record,
            TransferState.CANCELLED,
            "cancelled",
            event=FileEventKind.CANCELLED,
        )
        await until(lambda: entered.is_set())
        outcome = await _channel._sender_once(h.sender, record)
        sent = list(stream.sent)
        gate.set()
        assert record.cleanup_done is not None
        await record.cleanup_done
        assert outcome == _channel.STOP
        assert sent == []


class _EndedStream(_NoopStream):
    """A stream that ends at once when the receiver reads it."""

    async def recv_message(self) -> None:
        return None

    async def end(self) -> None:
        return None


async def test_a_receiver_stream_that_opens_after_the_end_closes_its_connection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        record = h.receiver._transfers[offer_id]
        stream = _EndedStream()
        conn = _channel.Conn(stream, opened=0.0)

        async def opened(engine: Any, record: Any) -> Any:
            return conn

        monkeypatch.setattr(_channel, "open_stream", opened)
        h.receiver._start_local_end(
            record,
            TransferState.CANCELLED,
            "cancelled",
            event=FileEventKind.CANCELLED,
        )
        assert record.cleanup_done is not None
        await record.cleanup_done
        outcome = await _channel._receiver_once(h.receiver, record)
        assert outcome == _channel.STOP
        assert conn.closed
        assert record.conn is None


@pytest.mark.parametrize(
    "body",
    [
        local_pb2.SealedBody(abort=local_pb2.TransferAbort(reason="cancelled")),
        local_pb2.SealedBody(ack=local_pb2.TransferAck(offset=0)),
    ],
    ids=["abort", "protocol_error"],
)
async def test_a_losing_receiver_stream_failure_closes_its_connection(
    tmp_path: Path, body: local_pb2.SealedBody
) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        record = h.receiver._transfers[offer_id]
        h.receiver._start_local_end(
            record,
            TransferState.CANCELLED,
            "cancelled",
            event=FileEventKind.CANCELLED,
        )
        assert record.cleanup_done is not None
        await record.cleanup_done
        conn = _channel.Conn(_NoopStream(), opened=0.0)
        record.conn = conn
        session: Any = None
        outcome = await _channel._receiver_body(h.receiver, record, conn, session, body)
        assert outcome == _channel.STOP
        assert conn.closed
        assert record.conn is None


async def test_a_channel_accept_starts_the_sender_stream_in_its_answer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    started = asyncio.Event()
    failed_sent = asyncio.Event()

    def changed(self: Any) -> None:
        raise _source.SourceChanged("the source changed")

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if (
            request.agent_id == SENDER_ID
            and request.file.HasField("result")
            and request.file.result.outcome == "failed"
        ):
            failed_sent.set()
        return local_pb2.SendResponse()

    monkeypatch.setattr(_source.Source, "unchanged", changed)
    async with harness(tmp_path, send_handler=send) as h:
        original_start = h.sender._start_channel

        def start(record: Any, *, sender: bool) -> None:
            started.set()
            original_start(record, sender=sender)

        monkeypatch.setattr(h.sender, "_start_channel", start)
        path = write_file(tmp_path, "big.bin", b"x" * 800_000)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        key = _seal.EphemeralKey.generate()
        accept = local_pb2.FileMessage(
            offer_id=offer.offer_id,
            accept=local_pb2.FileAccept(token=b"t" * 32, key=key.public_bytes),
        )
        key.close()
        request = local_pb2.SendRequest(
            agent_id=RECEIVER_ID, to_address=SENDER_ADDR, file=accept
        )
        answer = await h.sender.handle_delivery(h.delivery(request))
        assert not started.is_set()
        assert not failed_sent.is_set()
        await answer()
        await asyncio.wait_for(started.wait(), 2)
        await asyncio.wait_for(failed_sent.wait(), 2)
        failed = [
            sent
            for sent in h.history
            if sent.agent_id == SENDER_ID
            and sent.file.HasField("result")
            and sent.file.result.outcome == "failed"
        ]
        assert len(failed) == 1
        assert failed[0].file.result.reason == "source_changed"


async def test_direct_transport_carries_records_over_the_socketpair(
    tmp_path: Path, socket_dir: str
) -> None:
    content = bytes(index % 251 for index in range(800_000))
    broker = HandoffBroker(Path(socket_dir))
    async with broker:
        async with harness(tmp_path, transfer=broker.handler()) as h:
            path = write_file(tmp_path, "big.bin", content)
            offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
            await h.settle()
            directory = await h.receiver.accept_file(offer.offer_id)
            await h.drive(
                lambda: _terminal(h, False) and _terminal(h, True), rounds=80000
            )
            assert h.sender.transfers().outgoing[0].state is TransferState.COMPLETED
            assert h.receiver.transfers().incoming[0].state is TransferState.COMPLETED
            files = published_files(directory)
            assert len(files) == 1
            assert files[0].read_bytes() == content
            assert broker.pairings == 1
            assert broker.unexpected_up == []
            assert broker.protocol_errors == []
            assert len(broker.opens) == 2
            assert all(opened.direct_transport for opened in broker.opens)
            assert [hello.role for hello in broker.hellos].count("sender") == 1
            assert {hello.role for hello in broker.hellos} == {
                "sender",
                "receiver",
            }
            assert all(len(hello.token) == 32 for hello in broker.hellos)
            assert all(hello.offer_id == offer.offer_id for hello in broker.hellos)
            assert {hello.agent_id for hello in broker.hellos} == {
                SENDER_ID,
                RECEIVER_ID,
            }
            offsets = [request.verified_offset for request in h.progress]
            assert offsets
            assert offsets[0] == 0
            assert offsets[-1] == len(content)
            assert h.progress[-1].offer_id == offer.offer_id
            assert h.progress[-1].agent_id == RECEIVER_ID
            assert h.audits == []


@pytest.mark.parametrize(
    ("options", "close_after"),
    [
        ({"ready": False, "with_fd": True}, False),
        ({"raw_grant": b"\x00\x00\x00\x00", "with_fd": True}, False),
        ({"raw_grant": (4097).to_bytes(4, "big"), "with_fd": True}, False),
        ({"raw_grant": b"\x00\x00\x00\x05\xff", "with_fd": True}, True),
        ({"raw_grant": b"\x00\x00\x00\x01\xff", "with_fd": True}, False),
        (
            {
                "raw_grant": (100).to_bytes(4, "big") + b"\x08\x00",
                "with_fd": True,
            },
            False,
        ),
    ],
    ids=[
        "not-ready",
        "zero-header",
        "overlong-header",
        "truncated-body",
        "malformed-body",
        "stalled-body-after-fd",
    ],
)
async def test_handoff_post_grant_failures_retry_without_fallback(
    monkeypatch: pytest.MonkeyPatch,
    socket_dir: str,
    options: dict[str, Any],
    close_after: bool,
) -> None:
    path = os.path.join(socket_dir, "h")
    monkeypatch.setattr(_connection, "euid_of_process", lambda: 1000)
    monkeypatch.setattr(_connection, "peer_uid", lambda sock: 1000)
    monkeypatch.setattr(_channel, "HANDOFF_TIMEOUT", 0.3)
    engine: Any = _HandoffEngine()
    record = _handoff_record()
    handoff = _handoff_message(path)
    async with _HandoffServer(path, close_after_grant=close_after, **options) as server:
        started = time.monotonic()
        with pytest.raises(ConnectionError):
            await _channel._try_handoff(engine, record, _ControlStream(), handoff)
        elapsed = time.monotonic() - started
        assert elapsed < 2.0
        assert server.hellos


@pytest.mark.parametrize(
    "options",
    [
        {"missing_endpoint": True},
        {"send_fd": False},
    ],
    ids=["missing_endpoint", "no_fd"],
)
async def test_handoff_failure_falls_back_to_the_sealed_stream(
    tmp_path: Path, options: dict[str, Any], socket_dir: str
) -> None:
    size = 800_000
    broker = HandoffBroker(Path(socket_dir), fallback=True, **options)
    async with broker:
        async with harness(tmp_path, transfer=broker.handler()) as h:
            directory = await _offer_and_accept(h, tmp_path, size)
            await h.drive(
                lambda: _terminal(h, False) and _terminal(h, True), rounds=80000
            )
            assert h.sender.transfers().outgoing[0].state is TransferState.COMPLETED
            assert h.receiver.transfers().incoming[0].state is TransferState.COMPLETED
            files = published_files(directory)
            assert files[0].read_bytes() == b"x" * size
            assert broker.stream_records
            assert any(up.WhichOneof("msg") == "record" for up in broker.stream_records)
            assert broker.unexpected_up == []
            # The receiver reports progress only on the direct transport.
            assert h.progress == []
            assert broker.protocol_errors == []


@pytest.mark.parametrize(
    "status, state",
    [
        (Status.CANCELLED, TransferState.CANCELLED),
        (Status.DEADLINE_EXCEEDED, TransferState.EXPIRED),
    ],
)
async def test_a_stream_end_after_a_failed_handoff_classifies_the_end(
    tmp_path: Path, status: Status, state: TransferState, socket_dir: str
) -> None:
    broker = HandoffBroker(
        Path(socket_dir),
        missing_endpoint=True,
        end_after_handoff=status,
    )
    async with broker:
        async with harness(tmp_path, transfer=broker.handler()) as h:
            path = write_file(tmp_path, "big.bin", b"x" * 800_000)
            offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
            await h.settle()
            await h.receiver.accept_file(offer.offer_id)
            await h.drive(
                lambda: _terminal(h, False) and _terminal(h, True), rounds=40000
            )
            outgoing = h.sender.transfers().outgoing[0]
            incoming = h.receiver.transfers().incoming[0]
            assert outgoing.state is state, (outgoing.state, outgoing.reason)
            assert incoming.state is state, (incoming.state, incoming.reason)


@pytest.mark.parametrize(
    "status, state, reason",
    [
        (Status.CANCELLED, TransferState.CANCELLED, "cancelled"),
        (Status.DEADLINE_EXCEEDED, TransferState.EXPIRED, "expired"),
    ],
)
async def test_control_stream_status_ends_a_direct_transfer(
    tmp_path: Path,
    status: Status,
    state: TransferState,
    reason: str,
    socket_dir: str,
) -> None:
    broker = HandoffBroker(Path(socket_dir))
    ended = False

    async def end_on_progress(
        request: local_pb2.ReportFileProgressRequest,
    ) -> local_pb2.ReportFileProgressResponse:
        nonlocal ended
        del request
        if not ended:
            ended = True
            broker.end_control(status)
        return local_pb2.ReportFileProgressResponse()

    policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=1000),
        stall_timeout=Duration(seconds=1000),
    )
    async with broker:
        async with harness(
            tmp_path,
            policy=policy,
            transfer=broker.handler(),
            progress_handler=end_on_progress,
        ) as h:
            path = write_file(tmp_path, "big.bin", b"x" * 800_000)
            offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
            await h.settle()
            await h.receiver.accept_file(offer.offer_id)
            await h.drive(
                lambda: _terminal(h, False) and _terminal(h, True), rounds=80000
            )
            outgoing = h.sender.transfers().outgoing[0]
            incoming = h.receiver.transfers().incoming[0]
            assert outgoing.state is state, (outgoing.state, outgoing.reason)
            assert incoming.state is state, (incoming.state, incoming.reason)
            assert outgoing.reason == reason
            assert incoming.reason == reason
            record_sender = h.sender._transfers[offer.offer_id]
            record_receiver = h.receiver._transfers[offer.offer_id]
            await until(
                lambda: record_sender.conn is None and record_receiver.conn is None
            )
            for end in broker.ends:
                await _assert_socket_eof(end)


async def _assert_socket_eof(sock: socket.socket) -> None:
    loop = asyncio.get_running_loop()
    sock.setblocking(False)
    deadline = loop.time() + 2.0
    while True:
        remaining = deadline - loop.time()
        if remaining <= 0:
            raise AssertionError("the direct socket was not closed")
        try:
            data = await asyncio.wait_for(loop.sock_recv(sock, 65536), remaining)
        except (OSError, ConnectionError):
            return
        if data == b"":
            return


async def test_a_direct_socket_drop_resumes_with_a_new_handoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, socket_dir: str
) -> None:
    size = 2 * 1024 * 1024
    content = bytes(index % 239 for index in range(size))
    broker = HandoffBroker(Path(socket_dir))
    original = _part.Part.write_at
    entered = threading.Event()
    release = threading.Event()

    def gated_write(self: Any, offset: int, data: bytes) -> None:
        original(self, offset, data)
        if offset >= 2 * BLOCK and not entered.is_set():
            entered.set()
            release.wait(5)

    monkeypatch.setattr(_part.Part, "write_at", gated_write)
    try:
        async with broker:
            async with harness(tmp_path, transfer=broker.handler()) as h:
                path = write_file(tmp_path, "big.bin", content)
                offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
                await h.settle()
                directory = await h.receiver.accept_file(offer.offer_id)
                await h.drive(lambda: entered.is_set(), rounds=80000)
                assert broker.pairings == 1
                broker.drop_direct()
                release.set()
                await h.drive(
                    lambda: _terminal(h, False) and _terminal(h, True),
                    rounds=100000,
                )
                outgoing = h.sender.transfers().outgoing[0]
                incoming = h.receiver.transfers().incoming[0]
                assert outgoing.state is TransferState.COMPLETED, (
                    outgoing.state,
                    outgoing.reason,
                )
                assert incoming.state is TransferState.COMPLETED, (
                    incoming.state,
                    incoming.reason,
                )
                assert broker.pairings >= 2
                files = published_files(directory)
                assert files[0].read_bytes() == content
                offsets = [request.verified_offset for request in h.progress]
                assert offsets[-1] == size
                assert any(0 < offset < size for offset in offsets)
                assert all(request.offer_id == offer.offer_id for request in h.progress)
                assert broker.protocol_errors == []
                assert len(broker.hellos) >= 4
    finally:
        release.set()


async def test_direct_transport_reports_progress_on_the_engine_clock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, socket_dir: str
) -> None:
    clock = install_clock(monkeypatch)
    broker = HandoffBroker(Path(socket_dir))
    original = _part.Part.write_at
    entered = threading.Event()
    release = threading.Event()

    def gated_write(self: Any, offset: int, data: bytes) -> None:
        original(self, offset, data)
        if offset == 0 and not entered.is_set():
            entered.set()
            release.wait(5)

    monkeypatch.setattr(_part.Part, "write_at", gated_write)
    size = 12 * BLOCK
    content = b"p" * size
    policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=5),
        stall_timeout=Duration(seconds=1000),
    )
    try:
        async with broker:
            async with harness(tmp_path, policy=policy, transfer=broker.handler()) as h:
                path = write_file(tmp_path, "big.bin", content)
                offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
                await h.settle()
                directory = await h.receiver.accept_file(offer.offer_id)
                await h.drive(lambda: entered.is_set(), rounds=40000)
                assert h.progress
                assert h.progress[0].verified_offset == 0
                clock.advance(1.0)
                release.set()
                await h.drive(
                    lambda: _terminal(h, False) and _terminal(h, True),
                    rounds=80000,
                )
                files = published_files(directory)
                assert files[0].read_bytes() == content
                offsets = [request.verified_offset for request in h.progress]
                assert offsets[0] == 0
                assert offsets.count(BLOCK) == 1
                assert BLOCK in offsets
                assert offsets[-1] == size
                assert all(0 <= offset <= size for offset in offsets)
    finally:
        release.set()


async def test_direct_record_framing_bounds_and_error_classification() -> None:
    first, second = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    first.setblocking(False)
    second.setblocking(False)
    conn = _channel.Conn(stream=None, opened=0.0, direct=True, direct_sock=second)
    try:
        first.sendall(b"\x00\x00\x00\x00")
        with pytest.raises(_records.RecordError):
            await conn.recv_record()
        first.sendall((_records.MAX_RECORD_BYTES + 1).to_bytes(4, "big"))
        with pytest.raises(_records.RecordError):
            await conn.recv_record()
        payload = b"\x08\x01"
        first.sendall(len(payload).to_bytes(4, "big") + payload)
        assert await conn.recv_record() == payload
        with pytest.raises(_records.RecordError):
            await conn.send_record(b"")
        with pytest.raises(_records.RecordError):
            await conn.send_record(b"x" * (_records.MAX_RECORD_BYTES + 1))
        await conn.send_record(b"hi")
        header = await _direct._recv_exact(first, 4)
        assert int.from_bytes(header, "big") == 2
        assert await _direct._recv_exact(first, 2) == b"hi"
        first.close()
        with pytest.raises(Exception) as info:
            await conn.recv_record()
        assert _channel._stream_kind(info.value) == "dropped"
    finally:
        conn.direct_sock = None
        _direct._close_socket(first)
        _direct._close_socket(second)


def test_direct_ending_uses_the_recording_control_status() -> None:
    conn = _channel.Conn(stream=None, opened=0.0, direct=True)
    conn.control_status = GRPCError(Status.CANCELLED, "x")
    assert _channel._stream_kind(conn.direct_ending(OSError("closed"))) == "cancelled"
    conn.control_status = GRPCError(Status.DEADLINE_EXCEEDED, "x")
    assert _channel._stream_kind(conn.direct_ending(OSError("closed"))) == "expired"
    conn.control_status = GRPCError(Status.FAILED_PRECONDITION, "x")
    assert _channel._stream_kind(conn.direct_ending(OSError("closed"))) == "refused"
    conn.control_status = GRPCError(Status.INVALID_ARGUMENT, "x")
    assert _channel._stream_kind(conn.direct_ending(OSError("closed"))) == "invalid"
    conn.control_status = GRPCError(Status.UNAVAILABLE, "x")
    assert _channel._stream_kind(conn.direct_ending(OSError("closed"))) == "dropped"
    conn.control_status = None
    conn.direct_error = GRPCError(Status.DEADLINE_EXCEEDED, "x")
    assert _channel._stream_kind(conn.direct_ending(OSError("closed"))) == "expired"


class _ControlStream:
    """A fake control stream for testing the monitor directly."""

    def __init__(
        self,
        *,
        message: local_pb2.TransferDown | None = None,
        error: BaseException | None = None,
        end_error: BaseException | None = None,
    ) -> None:
        self._message = message
        self._error = error
        self._end_error = end_error

    async def recv_message(self) -> local_pb2.TransferDown | None:
        if self._error is not None:
            raise self._error
        return self._message

    async def end(self) -> None:
        return None

    async def recv_trailing_metadata(self) -> None:
        if self._end_error is not None:
            raise self._end_error

    async def cancel(self) -> None:
        return None

    async def __aexit__(self, *args: Any) -> None:
        return None


async def _monitor_case(
    stream: _ControlStream,
) -> tuple[_channel.Conn, BaseException | None]:
    first, second = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    second.setblocking(False)
    conn = _channel.Conn(stream=stream, opened=0.0, direct=True, direct_sock=second)
    try:
        await _channel._monitor_control(conn)
        return conn, conn.direct_error
    finally:
        conn.direct_sock = None
        _direct._close_socket(first)
        _direct._close_socket(second)


async def test_control_monitor_records_status_without_closing_on_clean_end() -> None:
    conn, error = await _monitor_case(_ControlStream())
    assert error is None
    assert conn.control_status is None


async def test_control_monitor_aborts_on_cancelled_and_deadline() -> None:
    stream = _ControlStream(end_error=GRPCError(Status.CANCELLED, "cancelled"))
    conn, error = await _monitor_case(stream)
    assert isinstance(error, GRPCError)
    assert error.status is Status.CANCELLED
    assert _channel._stream_kind(conn.direct_ending(OSError("x"))) == "cancelled"
    stream = _ControlStream(error=GRPCError(Status.DEADLINE_EXCEEDED, "expired"))
    conn, error = await _monitor_case(stream)
    assert isinstance(error, GRPCError)
    assert error.status is Status.DEADLINE_EXCEEDED
    assert _channel._stream_kind(conn.direct_ending(OSError("x"))) == "expired"


async def test_control_monitor_treats_a_message_as_dropped() -> None:
    stream = _ControlStream(message=_opened())
    conn, error = await _monitor_case(stream)
    assert isinstance(error, ConnectionError)
    assert _channel._stream_kind(conn.direct_ending(OSError("x"))) == "dropped"


async def test_direct_conn_rejects_use_without_a_socket() -> None:
    conn = _channel.Conn(stream=None, opened=0.0, direct=True)
    with pytest.raises(ConnectionError):
        await conn.send_record(b"x")
    with pytest.raises(ConnectionError):
        await conn.recv_record()
    assert _channel._stream_kind(conn.direct_ending(OSError("x"))) == "dropped"


@pytest.mark.parametrize(
    "status, state, reason",
    [
        (Status.CANCELLED, TransferState.CANCELLED, "cancelled"),
        (Status.DEADLINE_EXCEEDED, TransferState.EXPIRED, "expired"),
        (Status.UNAVAILABLE, TransferState.FAILED, "connection_lost"),
    ],
)
async def test_a_progress_report_failure_ends_the_direct_receiver(
    tmp_path: Path,
    status: Status,
    state: TransferState,
    reason: str,
    socket_dir: str,
) -> None:
    broker = HandoffBroker(Path(socket_dir))
    calls = 0

    async def fail_progress(
        request: local_pb2.ReportFileProgressRequest,
    ) -> local_pb2.ReportFileProgressResponse:
        nonlocal calls
        del request
        calls += 1
        raise GRPCError(status, "progress failed")

    policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=1000),
        stall_timeout=Duration(seconds=1000),
    )
    async with broker:
        async with harness(
            tmp_path,
            policy=policy,
            transfer=broker.handler(),
            progress_handler=fail_progress,
        ) as h:
            path = write_file(tmp_path, "big.bin", b"x" * 800_000)
            offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
            await h.settle()
            await h.receiver.accept_file(offer.offer_id)
            await h.drive(lambda: _terminal(h, True), rounds=40000)
            incoming = h.receiver.transfers().incoming[0]
            assert incoming.state is state, (incoming.state, incoming.reason)
            assert incoming.reason == reason
            assert calls >= 1


# -- broker handoff client checks -------------------------------------------


class _HandoffEngine:
    """The engine surface a direct handoff attempt uses."""

    def __init__(self, agent_id: str = SENDER_ID) -> None:
        self._agent_id = agent_id
        self.tasks: list[asyncio.Task[Any]] = []

    def _track(self, task: asyncio.Task[Any]) -> asyncio.Task[Any]:
        self.tasks.append(task)
        return task

    async def close(self) -> None:
        tasks = [task for task in self.tasks if not task.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self.tasks.clear()


class _HandoffServer:
    """A local handoff listener that parses hellos and grants socketpairs."""

    def __init__(
        self,
        path: str,
        *,
        send_grant: bool = True,
        ready: bool = True,
        with_fd: bool = True,
        raw_grant: bytes | None = None,
        close_after_grant: bool = False,
    ) -> None:
        self.path = path
        self.send_grant = send_grant
        self.ready = ready
        self.with_fd = with_fd
        self.raw_grant = raw_grant
        self.close_after_grant = close_after_grant
        self.hellos: list[local_pb2.DirectTransferHello] = []
        self.connections = 0
        self.header_received = False
        self.peers: list[socket.socket] = []
        self.grants: list[socket.socket] = []
        self._listener: socket.socket | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._conns: list[socket.socket] = []

    async def __aenter__(self) -> _HandoffServer:
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        listener.bind(self.path)
        listener.listen(4)
        listener.setblocking(False)
        self._listener = listener
        self._spawn(self._accept(listener))
        return self

    async def __aexit__(self, *exc: Any) -> None:
        tasks = list(self._tasks)
        self._tasks.clear()
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if self._listener is not None:
            self._listener.close()
            self._listener = None
        for conn in self._conns:
            _direct._close_socket(conn)
        self._conns.clear()
        for peer in self.peers:
            _direct._close_socket(peer)
        self.peers.clear()
        for grant in self.grants:
            _direct._close_socket(grant)
        self.grants.clear()
        try:
            os.unlink(self.path)
        except FileNotFoundError:
            pass

    def _spawn(self, coroutine: Any) -> None:
        task: asyncio.Task[None] = asyncio.get_running_loop().create_task(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _accept(self, listener: socket.socket) -> None:
        loop = asyncio.get_running_loop()
        while True:
            try:
                conn, _address = await loop.sock_accept(listener)
            except asyncio.CancelledError:
                raise
            except OSError:
                return
            conn.setblocking(False)
            self._conns.append(conn)
            self.connections += 1
            self._spawn(self._serve(conn))

    async def _serve(self, conn: socket.socket) -> None:
        try:
            try:
                header = await _direct._recv_exact(conn, 4)
            except (EOFError, OSError, ConnectionError):
                return
            self.header_received = True
            length = int.from_bytes(header, "big")
            body = await _direct._recv_exact(conn, length)
            hello = local_pb2.DirectTransferHello()
            hello.ParseFromString(body)
            self.hellos.append(hello)
            if not self.send_grant:
                await asyncio.Event().wait()
                return
            if self.raw_grant is not None:
                frame = self.raw_grant
            else:
                if self.ready:
                    encoded = bytes(
                        local_pb2.DirectTransferGrant(ready=True).SerializeToString()
                    )
                else:
                    encoded = b"\x08\x00"
                frame = len(encoded).to_bytes(4, "big") + encoded
            if self.with_fd:
                granted, peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
                granted.setblocking(False)
                peer.setblocking(False)
                self.peers.append(peer)
                ancdata = [
                    (
                        socket.SOL_SOCKET,
                        socket.SCM_RIGHTS,
                        array.array("i", [granted.fileno()]),
                    )
                ]
                sent = 0
                while sent <= 0:
                    try:
                        sent = conn.sendmsg([frame], ancdata)
                    except BlockingIOError:
                        await _direct._wait_fd(conn, write=True)
                    except InterruptedError:
                        continue
                self.grants.append(granted)
                if sent < len(frame):
                    await _direct.send_bytes(conn, frame[sent:])
            else:
                await _direct.send_bytes(conn, frame)
            if self.close_after_grant:
                await asyncio.sleep(0.02)
                _direct._close_socket(conn)
        except asyncio.CancelledError:
            raise
        except Exception:
            return


def _handoff_message(
    endpoint: str,
    *,
    token: bytes | None = None,
    offer_id: str = "offer-1",
    agent_id: str = SENDER_ID,
    role: str = "sender",
) -> local_pb2.TransferHandoff:
    return local_pb2.TransferHandoff(
        endpoint=endpoint,
        token=bytes([1] * 32) if token is None else token,
        offer_id=offer_id,
        agent_id=agent_id,
        role=role,
    )


def _handoff_record(*, offer_id: str = "offer-1", incoming: bool = False) -> Any:
    return SimpleNamespace(offer_id=offer_id, incoming=incoming)


async def test_handoff_rejects_another_uid_before_writing_the_hello(
    monkeypatch: pytest.MonkeyPatch, socket_dir: str
) -> None:
    path = os.path.join(socket_dir, "h")
    monkeypatch.setattr(_connection, "euid_of_process", lambda: 1000)
    monkeypatch.setattr(_connection, "peer_uid", lambda sock: 2000)
    engine: Any = _HandoffEngine()
    record = _handoff_record()
    handoff = _handoff_message(path)
    async with _HandoffServer(path) as server:
        assert (
            await _channel._try_handoff(engine, record, _ControlStream(), handoff)
            is None
        )
        await pump(40)
    assert server.connections == 1
    assert not server.header_received
    assert server.hellos == []


@pytest.mark.parametrize("uid", [0, 1000])
async def test_handoff_accepts_an_own_or_root_peer_uid(
    monkeypatch: pytest.MonkeyPatch, socket_dir: str, uid: int
) -> None:
    path = os.path.join(socket_dir, "h")
    monkeypatch.setattr(_connection, "euid_of_process", lambda: 1000)
    monkeypatch.setattr(_connection, "peer_uid", lambda sock: uid)
    engine: Any = _HandoffEngine()
    record = _handoff_record()
    handoff = _handoff_message(path)
    async with _HandoffServer(path) as server:
        conn = await _channel._try_handoff(engine, record, _ControlStream(), handoff)
        assert conn is not None
        assert conn.direct
        await pump(40)
        await conn.close()
        await engine.close()
        assert len(server.hellos) == 1
        hello = server.hellos[0]
        assert bytes(hello.token) == handoff.token
        assert hello.offer_id == handoff.offer_id
        assert hello.agent_id == handoff.agent_id
        assert hello.role == handoff.role


async def test_handoff_rejects_an_unreadable_peer_credential(
    monkeypatch: pytest.MonkeyPatch, socket_dir: str
) -> None:
    path = os.path.join(socket_dir, "h")
    monkeypatch.setattr(_connection, "euid_of_process", lambda: 1000)

    def unreadable(sock: socket.socket) -> int:
        del sock
        raise OSError("no peer credentials")

    monkeypatch.setattr(_connection, "peer_uid", unreadable)
    engine: Any = _HandoffEngine()
    record = _handoff_record()
    handoff = _handoff_message(path)
    async with _HandoffServer(path) as server:
        assert (
            await _channel._try_handoff(engine, record, _ControlStream(), handoff)
            is None
        )
        await pump(40)
    assert not server.header_received


@pytest.mark.parametrize(
    "field, value",
    [
        ("token", b"t" * 31),
        ("endpoint", ""),
        ("offer_id", "another-offer"),
        ("agent_id", RECEIVER_ID),
        ("role", "receiver"),
    ],
)
async def test_handoff_rejects_malformed_fields_before_connecting(
    monkeypatch: pytest.MonkeyPatch,
    socket_dir: str,
    field: str,
    value: Any,
) -> None:
    path = os.path.join(socket_dir, "h")
    connected = False
    made = False
    sent = False

    def fake_new() -> socket.socket:
        nonlocal made
        made = True
        raise OSError("must not create a handoff socket")

    async def fake_connect(sock: socket.socket, endpoint: str) -> None:
        nonlocal connected
        del sock, endpoint
        connected = True
        raise OSError("must not connect")

    async def fake_send(sock: socket.socket, message: Any) -> None:
        nonlocal sent
        del sock, message
        sent = True
        raise AssertionError("must not write the hello")

    monkeypatch.setattr(_connection, "new_direct_socket", fake_new)
    monkeypatch.setattr(_connection, "connect_direct", fake_connect)
    monkeypatch.setattr(_direct, "send_handoff_hello", fake_send)
    handoff = _handoff_message(path)
    setattr(handoff, field, value)
    engine: Any = _HandoffEngine()
    record = _handoff_record()
    assert (
        await _channel._try_handoff(engine, record, _ControlStream(), handoff) is None
    )
    assert not made
    assert not connected
    assert not sent


async def test_a_stuck_handoff_grant_times_out(
    monkeypatch: pytest.MonkeyPatch, socket_dir: str
) -> None:
    clock = install_clock(monkeypatch)
    path = os.path.join(socket_dir, "h")
    monkeypatch.setattr(_connection, "euid_of_process", lambda: 1000)
    monkeypatch.setattr(_connection, "peer_uid", lambda sock: 1000)
    engine: Any = _HandoffEngine()
    record = _handoff_record()
    handoff = _handoff_message(path)
    async with _HandoffServer(path, send_grant=False) as server:
        task = asyncio.create_task(
            _channel._try_handoff(engine, record, _ControlStream(), handoff)
        )
        try:
            await until(lambda: bool(server.hellos))
            await until(lambda: bool(clock.deadlines()))
            assert not task.done()
            assert min(clock.deadlines()) <= _channel.HANDOFF_TIMEOUT
            clock.advance(_channel.HANDOFF_TIMEOUT)
            done, _pending = await asyncio.wait({task}, timeout=1.0)
            assert task in done, "the handoff grant wait did not time out"
            assert task.result() is None
            assert clock.time == _channel.HANDOFF_TIMEOUT
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)


class _OpenStream:
    """A Transfer stream whose first answer and second answer are scripted."""

    def __init__(
        self,
        first: local_pb2.TransferDown,
        *,
        second_error: BaseException | None = None,
        second_end: bool = False,
    ) -> None:
        self.first = first
        self.second_error = second_error
        self.second_end = second_end
        self.calls = 0
        self.sent: list[local_pb2.TransferUp] = []
        self.cancelled = 0
        self.exited = 0
        self.second_entered = asyncio.Event()

    async def __aenter__(self) -> _OpenStream:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        self.exited += 1

    async def send_message(self, message: local_pb2.TransferUp) -> None:
        self.sent.append(message)

    async def cancel(self) -> None:
        self.cancelled += 1

    async def end(self) -> None:
        return None

    async def recv_trailing_metadata(self) -> None:
        return None

    async def recv_message(self) -> local_pb2.TransferDown | None:
        self.calls += 1
        if self.calls == 1:
            return self.first
        self.second_entered.set()
        if self.second_error is not None:
            raise self.second_error
        if self.second_end:
            return None
        await asyncio.Event().wait()
        return None


class _OpenEngine:
    """The engine surface ``open_stream`` uses."""

    def __init__(self, stream: _OpenStream, agent_id: str = SENDER_ID) -> None:
        self._agent_id = agent_id
        self._stub = SimpleNamespace(Transfer=SimpleNamespace(open=lambda: stream))


async def test_a_failed_handoff_waits_for_the_broker_with_a_timeout(
    monkeypatch: pytest.MonkeyPatch, socket_dir: str
) -> None:
    clock = install_clock(monkeypatch)
    handoff = _handoff_message(os.path.join(socket_dir, "h"), token=b"short")
    stream = _OpenStream(local_pb2.TransferDown(handoff=handoff))
    engine: Any = _OpenEngine(stream)
    record: Any = SimpleNamespace(
        offer_id="offer-1", peer=RECEIVER_ADDR, incoming=False
    )
    task = asyncio.create_task(_channel.open_stream(engine, record))
    try:
        await until(lambda: stream.second_entered.is_set())
        await until(lambda: bool(clock.deadlines()))
        assert not task.done()
        assert min(clock.deadlines()) <= _channel.HANDOFF_ANSWER_TIMEOUT
        clock.advance(_channel.HANDOFF_ANSWER_TIMEOUT)
        done, _pending = await asyncio.wait({task}, timeout=1.0)
        assert task in done, "the post-handoff wait did not time out"
        error = task.exception()
        assert isinstance(error, ConnectionError)
        assert _channel._stream_kind(error) == "dropped"
        assert stream.cancelled == 1
        assert stream.exited == 1
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize(
    "second_error, expected",
    [
        (GRPCError(Status.CANCELLED, "cancelled"), GRPCError),
        (GRPCError(Status.DEADLINE_EXCEEDED, "expired"), GRPCError),
        (GRPCError(Status.FAILED_PRECONDITION, "refused"), GRPCError),
        (GRPCError(Status.INVALID_ARGUMENT, "bad"), GRPCError),
        (GRPCError(Status.UNAVAILABLE, "connection lost"), GRPCError),
        (StreamTerminatedError("dropped"), StreamTerminatedError),
        (None, _channel.NotOpened),
    ],
)
async def test_a_failed_handoff_classifies_the_stream_end(
    socket_dir: str,
    second_error: BaseException | None,
    expected: type[BaseException],
) -> None:
    handoff = _handoff_message(os.path.join(socket_dir, "h"), token=b"short")
    stream = _OpenStream(
        local_pb2.TransferDown(handoff=handoff),
        second_error=second_error,
        second_end=second_error is None,
    )
    engine: Any = _OpenEngine(stream)
    record: Any = SimpleNamespace(
        offer_id="offer-1", peer=RECEIVER_ADDR, incoming=False
    )
    with pytest.raises(expected) as info:
        await _channel.open_stream(engine, record)
    if isinstance(second_error, GRPCError):
        assert isinstance(info.value, GRPCError)
        assert info.value.status is second_error.status
        assert _channel._stream_kind(info.value) == _channel._stream_kind(second_error)
    else:
        assert _channel._stream_kind(info.value) == "dropped"
    assert stream.cancelled == 1
    assert stream.exited == 1


async def test_a_local_failure_after_the_grant_retries_without_waiting_for_opened(
    monkeypatch: pytest.MonkeyPatch, socket_dir: str
) -> None:
    path = os.path.join(socket_dir, "h")
    monkeypatch.setattr(_connection, "euid_of_process", lambda: 1000)
    monkeypatch.setattr(_connection, "peer_uid", lambda sock: 1000)

    def fail_adopt(fd: int) -> socket.socket:
        os.close(fd)
        raise OSError("the granted socket could not be adopted")

    monkeypatch.setattr(_connection, "direct_socket_from_fd", fail_adopt)
    handoff = _handoff_message(path)
    stream = _OpenStream(
        local_pb2.TransferDown(handoff=handoff),
        second_error=AssertionError("must not wait for TransferOpened"),
    )
    engine: Any = _OpenEngine(stream)
    record: Any = SimpleNamespace(
        offer_id="offer-1", peer=RECEIVER_ADDR, incoming=False
    )
    async with _HandoffServer(path) as server:
        with pytest.raises(ConnectionError) as info:
            await _channel.open_stream(engine, record)
        assert _channel._stream_kind(info.value) == "dropped"
        assert stream.calls == 1
        assert stream.cancelled == 1
        await pump(40)
        assert len(server.hellos) == 1


# -- waking blocked direct sockets -----------------------------------------


async def test_closing_a_direct_conn_wakes_a_blocked_read() -> None:
    first, second = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    first.setblocking(False)
    second.setblocking(False)
    conn = _channel.Conn(
        stream=_ControlStream(), opened=0.0, direct=True, direct_sock=second
    )
    task = asyncio.create_task(conn.recv_record())
    try:
        await pump(40)
        assert not task.done()
        await conn.close()
        done, _pending = await asyncio.wait({task}, timeout=1.0)
        assert task in done, "the blocked direct read did not end"
        assert task.exception() is not None
        assert conn.direct_sock is None
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        conn.direct_sock = None
        _direct._close_socket(first)
        _direct._close_socket(second)


async def test_closing_a_direct_conn_wakes_a_blocked_write() -> None:
    first, second = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    first.setblocking(False)
    second.setblocking(False)
    second.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
    while True:
        try:
            second.send(b"z" * 65_536)
        except BlockingIOError:
            break
    conn = _channel.Conn(
        stream=_ControlStream(), opened=0.0, direct=True, direct_sock=second
    )
    task = asyncio.create_task(conn.send_record(b"x" * _records.MAX_RECORD_BYTES))
    try:
        await pump(40)
        assert not task.done()
        await conn.close()
        done, _pending = await asyncio.wait({task}, timeout=1.0)
        assert task in done, "the blocked direct write did not end"
        assert task.exception() is not None
        assert conn.direct_sock is None
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        conn.direct_sock = None
        _direct._close_socket(first)
        _direct._close_socket(second)


async def test_close_channel_cancels_and_awaits_the_channel_task(
    tmp_path: Path,
) -> None:
    async with harness(tmp_path) as h:
        record = _engine._Transfer(
            offer_id="offer-1", peer=RECEIVER_ADDR, incoming=False, size=0
        )
        h.sender._transfers[record.offer_id] = record

        async def blocked() -> None:
            await asyncio.Event().wait()

        task = asyncio.create_task(blocked())
        record.channel_task = task
        await pump(40)
        assert not task.done()
        await h.sender._close_channel(record, terminal=True)
        assert task.done()


@pytest.mark.parametrize("trigger", ["stall", "cancel"])
async def test_a_blocked_direct_read_ends_on_the_trigger(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    socket_dir: str,
    trigger: str,
) -> None:
    clock = install_clock(monkeypatch)
    sender_policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=1000),
        stall_timeout=Duration(seconds=1000),
    )
    receiver_policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=1000),
        stall_timeout=Duration(seconds=2),
    )
    entered = threading.Event()
    release = threading.Event()
    original = _source.Source.read_block

    def blocked_read(self: Any, offset: int, length: int) -> bytes:
        entered.set()
        release.wait(5)
        return original(self, offset, length)

    monkeypatch.setattr(_source.Source, "read_block", blocked_read)
    broker = HandoffBroker(Path(socket_dir))
    try:
        async with broker:
            async with harness(
                tmp_path,
                policy=sender_policy,
                receiver_policy=receiver_policy,
                transfer=broker.handler(),
            ) as h:
                try:
                    path = write_file(tmp_path, "big.bin", b"x" * 800_000)
                    offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
                    await h.settle()
                    await h.receiver.accept_file(offer.offer_id)
                    await h.drive(lambda: entered.is_set(), rounds=80000)
                    record = h.receiver._transfers[offer.offer_id]
                    task = record.channel_task
                    assert task is not None
                    await pump(100)
                    assert not task.done()
                    if trigger == "stall":
                        clock.advance(2.0)
                        await until(
                            lambda: record.state is TransferState.FAILED,
                            rounds=40000,
                        )
                        assert record.reason == "connection_lost"
                    else:
                        await h.receiver.cancel_transfer(offer.offer_id)
                        assert record.state is TransferState.CANCELLED
                    done, _pending = await asyncio.wait({task}, timeout=2.0)
                    assert task in done, "the blocked direct read did not end"
                    if record.cleanup_done is not None:
                        await asyncio.wait_for(asyncio.shield(record.cleanup_done), 2.0)
                finally:
                    release.set()
    finally:
        release.set()


@pytest.mark.parametrize("trigger", ["stall", "cancel"])
async def test_a_blocked_direct_write_ends_on_the_trigger(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    socket_dir: str,
    trigger: str,
) -> None:
    clock = install_clock(monkeypatch)
    sender_policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=1000),
        stall_timeout=Duration(seconds=2),
    )
    receiver_policy = make_policy(
        tmp_path,
        resume_window=Duration(seconds=1000),
        stall_timeout=Duration(seconds=1000),
    )
    entered = threading.Event()
    release = threading.Event()
    original_write = _part.Part.write_at

    def blocked_write(self: Any, offset: int, data: bytes) -> None:
        if offset == 0 and not entered.is_set():
            entered.set()
            release.wait(5)
        original_write(self, offset, data)

    monkeypatch.setattr(_part.Part, "write_at", blocked_write)
    holder: dict[str, Any] = {}
    write_blocked = asyncio.Event()
    original_wait = _direct._wait_fd

    async def spy_wait(sock: socket.socket, *, write: bool) -> None:
        record = holder.get("record")
        if (
            write
            and record is not None
            and record.conn is not None
            and sock is record.conn.direct_sock
        ):
            write_blocked.set()
        await original_wait(sock, write=write)

    monkeypatch.setattr(_direct, "_wait_fd", spy_wait)
    size = 2 * 1024 * 1024
    broker = HandoffBroker(Path(socket_dir))
    try:
        async with broker:
            async with harness(
                tmp_path,
                policy=sender_policy,
                receiver_policy=receiver_policy,
                transfer=broker.handler(),
            ) as h:
                try:
                    path = write_file(tmp_path, "big.bin", b"w" * size)
                    offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
                    sender_record = h.sender._transfers[offer.offer_id]
                    holder["record"] = sender_record
                    await h.settle()
                    await h.receiver.accept_file(offer.offer_id)
                    await h.drive(lambda: entered.is_set(), rounds=80000)
                    await h.drive(lambda: write_blocked.is_set(), rounds=80000)
                    task = sender_record.channel_task
                    assert task is not None
                    await pump(100)
                    assert not task.done()
                    if trigger == "stall":
                        clock.advance(2.0)
                        await until(
                            lambda: sender_record.state is TransferState.FAILED,
                            rounds=40000,
                        )
                        assert sender_record.reason == "connection_lost"
                    else:
                        await h.sender.cancel_transfer(offer.offer_id)
                        assert sender_record.state is TransferState.CANCELLED
                    done, _pending = await asyncio.wait({task}, timeout=2.0)
                    assert task in done, "the blocked direct write did not end"
                    if sender_record.cleanup_done is not None:
                        await asyncio.wait_for(
                            asyncio.shield(sender_record.cleanup_done), 2.0
                        )
                finally:
                    release.set()
    finally:
        release.set()
