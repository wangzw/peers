"""Tests of the direct-copy sender and receiver of a same-Broker transfer."""

from __future__ import annotations

import array
import asyncio
import hashlib
import os
import socket
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
from grpclib.const import Status
from grpclib.exceptions import GRPCError

from peers._localclient import _connection
from peers._localpb import local_pb2
from peers._transfer import _channel, _direct, _part, _quota, _source
from peers._types import FileEventKind, TransferState

from .test__engine import (
    RECEIVER_ADDR,
    Harness,
    harness,
    install_clock,
    published_files,
    until,
    write_file,
)

BLOCK = 65_536
INLINE_MAX = 750_000
CHANNEL_SIZE = INLINE_MAX + 2 * BLOCK + 123


def _source_for(
    offer_id: str,
    token: bytes,
    sha256_hex: str,
    path: str | Path,
) -> tuple[local_pb2.DirectCopySource, bytes]:
    data = Path(path).read_bytes()
    blocks = [
        hashlib.sha256(data[offset : offset + BLOCK]).digest()
        for offset in range(0, len(data), BLOCK)
    ]
    info = os.stat(path)
    mtime_ns = info.st_mtime_ns
    ctime_ns = info.st_ctime_ns
    message = local_pb2.DirectCopySource(
        offer_id=offer_id,
        token=token,
        size=len(data),
        sha256=sha256_hex,
        block_sha256=blocks,
        stat=local_pb2.DirectCopyStat(
            dev=info.st_dev,
            ino=info.st_ino,
            size=info.st_size,
            mode=info.st_mode & 0o7777,
            uid=info.st_uid,
            gid=info.st_gid,
            mtime_sec=mtime_ns // 1_000_000_000,
            mtime_nsec=mtime_ns % 1_000_000_000,
            ctime_sec=ctime_ns // 1_000_000_000,
            ctime_nsec=ctime_ns % 1_000_000_000,
        ),
    )
    return message, data


async def _raw_connect(direct_copy: local_pb2.LocalDirectCopy) -> socket.socket:
    sock = _connection.new_direct_socket()
    await _connection.connect_direct(sock, direct_copy.socket_path)
    return sock


async def _expect_closed(sock: socket.socket) -> None:
    loop = asyncio.get_running_loop()
    try:
        data = await asyncio.wait_for(loop.sock_recv(sock, 1), 2.0)
    except (ConnectionError, OSError, TimeoutError):
        return
    assert data == b"", f"connection still carried {data!r}"


@asynccontextmanager
async def _receiver_only(
    tmp_path: Path, content: bytes
) -> AsyncIterator[tuple[Harness, str, str, str, bytes, local_pb2.LocalDirectCopy]]:
    path = write_file(tmp_path, "big.bin", content)
    async with harness(tmp_path) as h:
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        directory = await h.receiver.accept_file(offer.offer_id)
        accepts = [request for request in h.history if request.file.HasField("accept")]
        assert accepts
        direct_copy = accepts[-1].file.accept.local_direct_copy
        assert direct_copy.socket_path
        yield h, offer.offer_id, directory, str(path), content, direct_copy


async def test_direct_copy_completes_without_sealed_records(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sealed_starts = []

    async def no_sealed_start(*args: Any, **kwargs: Any) -> Any:
        sealed_starts.append(1)
        raise AssertionError("a sealed Start crossed a direct copy")

    monkeypatch.setattr(_channel, "_handle_start", no_sealed_start)
    content = bytes(index % 251 for index in range(CHANNEL_SIZE))
    async with harness(tmp_path, keep_direct_copy=True) as h:
        path = write_file(tmp_path, "big.bin", content)

        def no_sender_channel(*args: Any, **kwargs: Any) -> None:
            raise AssertionError("the sender opened a sealed channel")

        monkeypatch.setattr(h.sender, "_start_channel", no_sender_channel)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        directory = await h.receiver.accept_file(offer.offer_id)
        await h.drive(
            lambda: (
                h.sender.transfers().outgoing[0].state is TransferState.COMPLETED
                and h.receiver.transfers().incoming[0].state is TransferState.COMPLETED
                and FileEventKind.COMPLETED in h.kinds(h.sender_events)
                and FileEventKind.RECEIVED in h.kinds(h.receiver_events)
            )
        )
        published = published_files(directory)
        assert len(published) == 1
        assert published[0].read_bytes() == content
        incoming = h.receiver.transfers().incoming[0]
        assert incoming.bytes == len(content)
        assert incoming.local_path == str(published[0])
        assert h.sender.transfers().outgoing[0].bytes == len(content)
        assert h.receiver._transfers[offer.offer_id].direct_choice == "direct"
        assert sealed_starts == []
        offsets = [request.verified_offset for request in h.progress]
        assert offsets
        assert offsets == sorted(set(offsets))
        assert offsets[0] == BLOCK
        assert offsets[-1] == len(content)
        assert h.progress[-1].offer_id == offer.offer_id
        assert h.audits == []
        assert h.kinds(h.sender_events) == [
            FileEventKind.OFFER_SENT,
            FileEventKind.ACCEPTED,
            FileEventKind.COMPLETED,
        ]
        assert h.kinds(h.receiver_events) == [
            FileEventKind.OFFERED,
            FileEventKind.RECEIVED,
        ]


async def test_direct_copy_falls_back_when_socket_is_missing(
    tmp_path: Path, socket_dir: str
) -> None:
    content = b"x" * CHANNEL_SIZE
    async with harness(tmp_path, keep_direct_copy=True) as h:
        path = write_file(tmp_path, "big.bin", content)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        directory = await h.receiver.accept_file(offer.offer_id)
        accept = h.sent.pop(0)
        accept.file.accept.local_direct_copy.socket_path = str(
            Path(socket_dir) / "missing.sock"
        )
        await h.deliver(accept)
        await h.drive(
            lambda: (
                h.sender.transfers().outgoing[0].state is TransferState.COMPLETED
                and h.receiver.transfers().incoming[0].state is TransferState.COMPLETED
            )
        )
        published = published_files(directory)
        assert len(published) == 1
        assert published[0].read_bytes() == content
        assert h.receiver._transfers[offer.offer_id].direct_choice == "sealed"
        assert h.progress == []


async def test_direct_copy_falls_back_when_receiver_refuses_token(
    tmp_path: Path,
) -> None:
    content = b"y" * CHANNEL_SIZE
    async with harness(tmp_path, keep_direct_copy=True) as h:
        path = write_file(tmp_path, "big.bin", content)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        directory = await h.receiver.accept_file(offer.offer_id)
        accept = h.sent.pop(0)
        token = accept.file.accept.local_direct_copy.token
        accept.file.accept.local_direct_copy.token = (
            bytes([token[0] ^ 0xFF]) + token[1:]
        )
        await h.deliver(accept)
        await h.drive(
            lambda: (
                h.sender.transfers().outgoing[0].state is TransferState.COMPLETED
                and h.receiver.transfers().incoming[0].state is TransferState.COMPLETED
            )
        )
        published = published_files(directory)
        assert len(published) == 1
        assert published[0].read_bytes() == content
        assert h.receiver._transfers[offer.offer_id].direct_choice == "sealed"
        assert h.progress == []


async def test_direct_copy_receiver_refuses_bad_handshakes_then_copies(
    tmp_path: Path,
) -> None:
    content = bytes(index % 239 for index in range(CHANNEL_SIZE))
    async with _receiver_only(tmp_path, content) as (
        h,
        offer_id,
        directory,
        path,
        data,
        direct_copy,
    ):
        record = h.receiver._transfers[offer_id]
        assert record.offer is not None
        message, _ = _source_for(offer_id, direct_copy.token, record.offer.sha256, path)
        fd = os.open(path, os.O_RDONLY)
        dir_fd = os.open(tmp_path, os.O_RDONLY)
        try:
            attempts = []
            wrong = local_pb2.DirectCopySource()
            wrong.CopyFrom(message)
            wrong.token = bytes([wrong.token[0] ^ 1]) + wrong.token[1:]
            attempts.append((wrong, fd))

            sock = await _raw_connect(direct_copy)
            try:
                await _direct.send_frame_with_fd(
                    sock, local_pb2.DirectCopyMessage(source=attempts[0][0]), fd
                )
                await _expect_closed(sock)
            finally:
                sock.close()

            sock = await _raw_connect(direct_copy)
            try:
                await _direct.send_frame(
                    sock, local_pb2.DirectCopyMessage(source=message)
                )
                await _expect_closed(sock)
            finally:
                sock.close()

            sock = await _raw_connect(direct_copy)
            try:
                await _direct.send_frame_with_fd(
                    sock, local_pb2.DirectCopyMessage(source=message), dir_fd
                )
                await _expect_closed(sock)
            finally:
                sock.close()
        finally:
            os.close(dir_fd)
            os.close(fd)
        assert h.receiver.transfers().incoming[0].state is TransferState.ACCEPTED
        assert not [request for request in h.history if request.file.HasField("result")]

        sock = await _raw_connect(direct_copy)
        fd = os.open(path, os.O_RDONLY)
        try:
            await _direct.send_frame_with_fd(
                sock, local_pb2.DirectCopyMessage(source=message), fd
            )
            await until(lambda: record.state is TransferState.COMPLETED)
            await h.receiver.wait_settled()
        finally:
            os.close(fd)
            sock.close()
        published = published_files(directory)
        assert len(published) == 1
        assert published[0].read_bytes() == data
        assert record.direct_choice == "direct"
        results = [request for request in h.history if request.file.HasField("result")]
        assert results[-1].file.result.outcome == "completed"
        assert results[-1].file.result.bytes == len(content)
        assert h.audits == []


async def test_direct_copy_receiver_block_digest_mismatch_is_source_changed(
    tmp_path: Path,
) -> None:
    content = b"d" * CHANNEL_SIZE
    async with _receiver_only(tmp_path, content) as (
        h,
        offer_id,
        directory,
        path,
        _data,
        direct_copy,
    ):
        record = h.receiver._transfers[offer_id]
        assert record.offer is not None
        message, _ = _source_for(offer_id, direct_copy.token, record.offer.sha256, path)
        digest = message.block_sha256[0]
        message.block_sha256[0] = bytes([digest[0] ^ 1]) + digest[1:]
        sock = await _raw_connect(direct_copy)
        fd = os.open(path, os.O_RDONLY)
        try:
            await _direct.send_frame_with_fd(
                sock, local_pb2.DirectCopyMessage(source=message), fd
            )
            await until(lambda: record.state is TransferState.FAILED)
            await h.receiver.wait_settled()
        finally:
            os.close(fd)
            sock.close()
        assert record.reason == "source_changed"
        assert not record.security_warning
        assert h.audits == []
        results = [request for request in h.history if request.file.HasField("result")]
        assert results[-1].file.result.outcome == "failed"
        assert results[-1].file.result.reason == "source_changed"
        assert not results[-1].file.result.security_warning
        assert published_files(directory) == []
        assert await asyncio.to_thread(os.listdir, directory) == []


async def test_direct_copy_receiver_checksum_mismatch_reports_security_event(
    tmp_path: Path,
) -> None:
    content = b"a" * CHANNEL_SIZE
    other_content = b"b" * CHANNEL_SIZE
    async with _receiver_only(tmp_path, content) as (
        h,
        offer_id,
        directory,
        _path,
        _data,
        direct_copy,
    ):
        record = h.receiver._transfers[offer_id]
        assert record.offer is not None
        other = write_file(tmp_path, "other.bin", other_content)
        message, _ = _source_for(
            offer_id, direct_copy.token, record.offer.sha256, other
        )
        sock = await _raw_connect(direct_copy)
        fd = os.open(other, os.O_RDONLY)
        try:
            await _direct.send_frame_with_fd(
                sock, local_pb2.DirectCopyMessage(source=message), fd
            )
            await until(lambda: record.state is TransferState.FAILED)
            await h.receiver.wait_settled()
        finally:
            os.close(fd)
            sock.close()
        assert record.reason == "checksum_mismatch"
        assert record.security_warning
        assert len(h.audits) == 1
        assert h.audits[0].kind == local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH
        results = [request for request in h.history if request.file.HasField("result")]
        assert results[-1].file.result.reason == "checksum_mismatch"
        assert results[-1].file.result.security_warning
        assert published_files(directory) == []
        assert await asyncio.to_thread(os.listdir, directory) == []


async def test_direct_copy_source_changed_by_stat_during_copy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = bytes(index % 241 for index in range(CHANNEL_SIZE))
    original = _direct._read_direct_block
    changed = False

    def read_and_change(
        fd: int,
        expected: tuple[int, int, int, int, int, int, int, int],
        offset: int,
        length: int,
        digest: bytes,
    ) -> bytes:
        nonlocal changed
        data = original(fd, expected, offset, length, digest)
        if offset == 0 and not changed:
            changed = True
            with open(path, "r+b") as handle:
                handle.write(b"Z" * len(content))
        return data

    path = write_file(tmp_path, "big.bin", content)
    monkeypatch.setattr(_direct, "_read_direct_block", read_and_change)
    async with harness(tmp_path, keep_direct_copy=True) as h:
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        directory = await h.receiver.accept_file(offer.offer_id)
        await h.drive(
            lambda: (
                h.sender.transfers().outgoing[0].state is TransferState.FAILED
                and h.receiver.transfers().incoming[0].state is TransferState.FAILED
            )
        )
        sender = h.sender.transfers().outgoing[0]
        receiver = h.receiver.transfers().incoming[0]
        assert sender.reason == "source_changed"
        assert not sender.security_warning
        assert receiver.reason == "source_changed"
        assert not receiver.security_warning
        assert h.receiver._transfers[offer.offer_id].direct_choice == "direct"
        assert h.audits == []
        assert published_files(directory) == []


@pytest.mark.parametrize(
    ("status", "state", "reason"),
    [
        (Status.CANCELLED, TransferState.CANCELLED, "cancelled"),
        (Status.DEADLINE_EXCEEDED, TransferState.EXPIRED, "expired"),
        (Status.UNAVAILABLE, TransferState.FAILED, "connection_lost"),
    ],
)
async def test_direct_copy_broker_ended_status_tells_sender(
    tmp_path: Path,
    status: Status,
    state: TransferState,
    reason: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    outcomes: list[str] = []
    original_outcome = _direct._send_outcome_best_effort

    async def count_outcome(
        sock: socket.socket | None, outcome: str, why: str, count: int
    ) -> None:
        outcomes.append(outcome)
        await original_outcome(sock, outcome, why, count)

    monkeypatch.setattr(_direct, "_send_outcome_best_effort", count_outcome)

    async def refuse_progress(
        request: local_pb2.ReportFileProgressRequest,
    ) -> local_pb2.ReportFileProgressResponse:
        raise GRPCError(status, "the offer ended")

    content = b"e" * CHANNEL_SIZE
    async with harness(
        tmp_path, keep_direct_copy=True, progress_handler=refuse_progress
    ) as h:
        path = write_file(tmp_path, "big.bin", content)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        directory = await h.receiver.accept_file(offer.offer_id)
        await h.drive(
            lambda: (
                h.sender.transfers().outgoing[0].state is state
                and h.receiver.transfers().incoming[0].state is state
            )
        )
        sender = h.sender.transfers().outgoing[0]
        receiver = h.receiver.transfers().incoming[0]
        assert sender.reason == reason
        assert receiver.reason == reason
        assert h.receiver._transfers[offer.offer_id].direct_choice == "direct"
        assert [
            request for request in h.history if request.file.HasField("result")
        ] == []
        assert published_files(directory) == []
        assert len(h.progress) == 1
        expected_outcome = {
            Status.CANCELLED: "cancelled",
            Status.DEADLINE_EXCEEDED: "expired",
            Status.UNAVAILABLE: "failed",
        }[status]
        assert outcomes == [expected_outcome]


async def test_direct_copy_cancel_ends_both_sides(
    tmp_path: Path,
) -> None:
    started = asyncio.Event()
    gate = asyncio.Event()
    first = True

    async def hold_progress(
        request: local_pb2.ReportFileProgressRequest,
    ) -> local_pb2.ReportFileProgressResponse:
        nonlocal first
        if first:
            first = False
            started.set()
            await gate.wait()
        return local_pb2.ReportFileProgressResponse()

    content = b"c" * CHANNEL_SIZE
    async with harness(
        tmp_path, keep_direct_copy=True, progress_handler=hold_progress
    ) as h:
        path = write_file(tmp_path, "big.bin", content)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        directory = await h.receiver.accept_file(offer.offer_id)
        await h.drive(
            lambda: (
                started.is_set()
                and h.sender.transfers().outgoing[0].state is TransferState.TRANSFERRING
            )
        )
        await h.sender.cancel_transfer(offer.offer_id)
        await h.drive(
            lambda: (
                h.sender.transfers().outgoing[0].state is TransferState.CANCELLED
                and h.receiver.transfers().incoming[0].state is TransferState.CANCELLED
            )
        )
        assert published_files(directory) == []
        assert len(h.progress) == 1
        assert h.receiver._transfers[offer.offer_id].direct_choice == "direct"


async def test_direct_copy_survives_publication_past_resume_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    entered = threading.Event()
    release = threading.Event()
    original = _part.Part.finish

    def blocked_finish(self: _part.Part, sha256: str) -> str:
        entered.set()
        release.wait(timeout=5.0)
        return original(self, sha256)

    monkeypatch.setattr(_part.Part, "finish", blocked_finish)
    content = b"p" * CHANNEL_SIZE
    async with harness(tmp_path, keep_direct_copy=True) as h:
        path = write_file(tmp_path, "big.bin", content)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        directory = await h.receiver.accept_file(offer.offer_id)
        await h.drive(lambda: entered.is_set(), rounds=40000)
        await until(lambda: h.sender.transfers().outgoing[0].bytes == len(content))
        clock.advance(6.0)
        release.set()
        await h.drive(
            lambda: (
                h.sender.transfers().outgoing[0].state is TransferState.COMPLETED
                and h.receiver.transfers().incoming[0].state is TransferState.COMPLETED
            )
        )
        published = published_files(directory)
        assert len(published) == 1
        assert published[0].read_bytes() == content


@pytest.mark.parametrize(
    ("mode", "reason"),
    [
        ("bad_progress", "protocol_error"),
        ("invalid_frame", "connection_lost"),
        ("unexpected_frame", "protocol_error"),
        ("close", "connection_lost"),
    ],
)
async def test_direct_sender_fails_after_ack(
    tmp_path: Path, mode: str, reason: str
) -> None:
    listener = _connection.create_direct_listener()
    try:
        content = b"s" * CHANNEL_SIZE
        async with harness(tmp_path, keep_direct_copy=True) as h:
            path = write_file(tmp_path, "big.bin", content)
            offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
            await h.settle()
            await h.receiver.accept_file(offer.offer_id)
            accept = h.sent.pop(0)
            accept.file.accept.local_direct_copy.socket_path = listener.path
            await h.deliver(accept)
            loop = asyncio.get_running_loop()
            conn, _ = await asyncio.wait_for(loop.sock_accept(listener.sock), 2.0)
            conn.setblocking(False)
            try:
                _source_message, fd = await _direct.recv_source(conn)
                os.close(fd)
                await _direct.send_progress(conn, 0)
                await h.drive(
                    lambda: (
                        h.sender.transfers().outgoing[0].state
                        is TransferState.TRANSFERRING
                    )
                )
                if mode == "bad_progress":
                    await _direct.send_progress(conn, CHANNEL_SIZE + 1)
                elif mode == "invalid_frame":
                    await _direct.send_bytes(conn, b"\x00\x00\x00\x00")
                elif mode == "unexpected_frame":
                    await _direct.send_frame(
                        conn,
                        local_pb2.DirectCopyMessage(
                            source=local_pb2.DirectCopySource()
                        ),
                    )
                else:
                    conn.close()
                await h.drive(
                    lambda: (
                        h.sender.transfers().outgoing[0].state is TransferState.FAILED
                    )
                )
                sender = h.sender.transfers().outgoing[0]
                assert sender.reason == reason
                assert not [
                    request for request in h.history if request.file.HasField("result")
                ]
            finally:
                conn.close()
    finally:
        await asyncio.to_thread(listener.close)


async def test_direct_sender_falls_back_when_first_frame_is_not_progress(
    tmp_path: Path,
) -> None:
    listener = _connection.create_direct_listener()
    try:
        content = b"b" * CHANNEL_SIZE
        async with harness(tmp_path, keep_direct_copy=True) as h:
            path = write_file(tmp_path, "big.bin", content)
            offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
            await h.settle()
            directory = await h.receiver.accept_file(offer.offer_id)
            accept = h.sent.pop(0)
            accept.file.accept.local_direct_copy.socket_path = listener.path
            await h.deliver(accept)
            loop = asyncio.get_running_loop()
            conn, _ = await asyncio.wait_for(loop.sock_accept(listener.sock), 2.0)
            conn.setblocking(False)
            try:
                _source_message, fd = await _direct.recv_source(conn)
                os.close(fd)
                await _direct.send_frame(
                    conn,
                    local_pb2.DirectCopyMessage(
                        outcome=local_pb2.DirectCopyOutcome(
                            outcome="failed", reason="write_failed"
                        )
                    ),
                )
            finally:
                conn.close()
            await h.drive(
                lambda: (
                    h.sender.transfers().outgoing[0].state is TransferState.COMPLETED
                    and h.receiver.transfers().incoming[0].state
                    is TransferState.COMPLETED
                )
            )
            published = published_files(directory)
            assert len(published) == 1
            assert published[0].read_bytes() == content
            assert h.receiver._transfers[offer.offer_id].direct_choice == "sealed"
            assert h.progress == []
    finally:
        await asyncio.to_thread(listener.close)


@pytest.mark.parametrize(
    ("stage", "reason"),
    [
        (stage, reason)
        for stage in ("write", "publish")
        for reason in ("size_mismatch", "no_space", "write_failed")
    ],
)
async def test_direct_copy_receiver_reports_write_and_publish_failures(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    stage: str,
    reason: str,
) -> None:
    def make_error() -> BaseException:
        if reason == "size_mismatch":
            return _part.SizeMismatch("test")
        if reason == "no_space":
            return _quota.NoSpace(1, 0, "quota")
        return _part.WriteFailed("test")

    def fail(*args: Any, **kwargs: Any) -> Any:
        raise make_error()

    content = b"f" * CHANNEL_SIZE
    async with _receiver_only(tmp_path, content) as (
        h,
        offer_id,
        directory,
        path,
        _data,
        direct_copy,
    ):
        record = h.receiver._transfers[offer_id]
        assert record.offer is not None
        message, _ = _source_for(offer_id, direct_copy.token, record.offer.sha256, path)
        if stage == "write":
            monkeypatch.setattr(_part.Part, "write_at", fail)
        else:
            monkeypatch.setattr(_part.Part, "finish", fail)
        sock = await _raw_connect(direct_copy)
        fd = os.open(path, os.O_RDONLY)
        try:
            await _direct.send_frame_with_fd(
                sock, local_pb2.DirectCopyMessage(source=message), fd
            )
            await until(lambda: record.state is TransferState.FAILED)
            await h.receiver.wait_settled()
        finally:
            os.close(fd)
            sock.close()
        assert record.reason == reason
        assert record.security_warning is (reason == "size_mismatch")
        if reason == "size_mismatch":
            assert len(h.audits) == 1
            assert h.audits[0].kind == local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH
        else:
            assert h.audits == []
        results = [request for request in h.history if request.file.HasField("result")]
        assert results
        assert results[-1].file.result.outcome == "failed"
        assert results[-1].file.result.reason == reason
        assert results[-1].file.result.security_warning is (reason == "size_mismatch")
        assert published_files(directory) == []
        assert await asyncio.to_thread(os.listdir, directory) == []


async def test_direct_cancel_sender_ends_both_cancelled(
    tmp_path: Path,
) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()
    calls = 0
    holder: list[Harness] = []

    async def progress_handler(
        request: local_pb2.ReportFileProgressRequest,
    ) -> local_pb2.ReportFileProgressResponse:
        nonlocal calls
        calls += 1
        if calls == 1:
            entered.set()
            await release.wait()
            return local_pb2.ReportFileProgressResponse()
        assert holder
        for sent in holder[0].history:
            if sent.file.HasField("result") and sent.file.offer_id == request.offer_id:
                outcome = sent.file.result.outcome
                if outcome == "cancelled":
                    raise GRPCError(Status.CANCELLED, "the offer was cancelled")
                if outcome == "expired":
                    raise GRPCError(Status.DEADLINE_EXCEEDED, "the offer expired")
        return local_pb2.ReportFileProgressResponse()

    content = b"m" * CHANNEL_SIZE
    async with harness(
        tmp_path, keep_direct_copy=True, progress_handler=progress_handler
    ) as h:
        holder.append(h)
        path = write_file(tmp_path, "big.bin", content)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        directory = await h.receiver.accept_file(offer.offer_id)
        await h.drive(
            lambda: (
                entered.is_set()
                and h.sender.transfers().outgoing[0].state is TransferState.TRANSFERRING
            )
        )
        await h.sender.cancel_transfer(offer.offer_id)
        release.set()
        await until(
            lambda: (
                h.sender.transfers().outgoing[0].state is TransferState.CANCELLED
                and h.receiver.transfers().incoming[0].state is TransferState.CANCELLED
            )
        )
        await h.sender.wait_settled()
        await h.receiver.wait_settled()
        assert calls >= 2
        assert FileEventKind.CANCELLED in h.kinds(h.sender_events)
        assert FileEventKind.CANCELLED in h.kinds(h.receiver_events)
        assert FileEventKind.FAILED not in h.kinds(h.sender_events)
        assert FileEventKind.FAILED not in h.kinds(h.receiver_events)
        assert published_files(directory) == []


async def test_direct_cancel_receiver_ends_both_cancelled(
    tmp_path: Path,
) -> None:
    entered = asyncio.Event()
    gate = asyncio.Event()

    async def hold_progress(
        request: local_pb2.ReportFileProgressRequest,
    ) -> local_pb2.ReportFileProgressResponse:
        del request
        if not entered.is_set():
            entered.set()
            await gate.wait()
        return local_pb2.ReportFileProgressResponse()

    content = b"n" * CHANNEL_SIZE
    async with harness(
        tmp_path, keep_direct_copy=True, progress_handler=hold_progress
    ) as h:
        path = write_file(tmp_path, "big.bin", content)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        directory = await h.receiver.accept_file(offer.offer_id)
        await h.drive(
            lambda: (
                entered.is_set()
                and h.sender.transfers().outgoing[0].state is TransferState.TRANSFERRING
            )
        )
        await h.receiver.cancel_transfer(offer.offer_id)
        await h.drive(
            lambda: (
                h.sender.transfers().outgoing[0].state is TransferState.CANCELLED
                and h.receiver.transfers().incoming[0].state is TransferState.CANCELLED
            )
        )
        await h.sender.wait_settled()
        await h.receiver.wait_settled()
        assert FileEventKind.CANCELLED in h.kinds(h.sender_events)
        assert FileEventKind.CANCELLED in h.kinds(h.receiver_events)
        assert FileEventKind.FAILED not in h.kinds(h.sender_events)
        assert FileEventKind.FAILED not in h.kinds(h.receiver_events)
        results = [request for request in h.history if request.file.HasField("result")]
        assert any(result.file.result.outcome == "cancelled" for result in results)
        assert published_files(directory) == []


async def test_direct_cancel_during_ack_window_ends_both_cancelled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ack_written = asyncio.Event()
    release_ack = asyncio.Event()
    original_progress = _direct.send_progress

    async def hold_ack(sock: socket.socket, offset: int) -> None:
        await original_progress(sock, offset)
        if offset == 0:
            ack_written.set()
            await release_ack.wait()

    monkeypatch.setattr(_direct, "send_progress", hold_ack)
    content = b"w" * CHANNEL_SIZE
    async with harness(tmp_path, keep_direct_copy=True) as h:
        path = write_file(tmp_path, "big.bin", content)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        directory = await h.receiver.accept_file(offer.offer_id)
        await h.drive(
            lambda: (
                ack_written.is_set()
                and h.sender.transfers().outgoing[0].state is TransferState.TRANSFERRING
            )
        )
        record = h.receiver._transfers[offer.offer_id]
        cancel_task = asyncio.create_task(h.receiver.cancel_transfer(offer.offer_id))
        await until(lambda: record.state is TransferState.CANCELLED)
        release_ack.set()
        await cancel_task
        await h.drive(
            lambda: (
                h.sender.transfers().outgoing[0].state is TransferState.CANCELLED
                and h.receiver.transfers().incoming[0].state is TransferState.CANCELLED
            )
        )
        await h.sender.wait_settled()
        await h.receiver.wait_settled()
        assert FileEventKind.CANCELLED in h.kinds(h.sender_events)
        assert FileEventKind.CANCELLED in h.kinds(h.receiver_events)
        assert FileEventKind.FAILED not in h.kinds(h.sender_events)
        assert FileEventKind.FAILED not in h.kinds(h.receiver_events)
        assert published_files(directory) == []


async def test_direct_expire_during_ack_window_ends_both_expired(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ack_written = asyncio.Event()
    release_ack = asyncio.Event()
    original_progress = _direct.send_progress

    async def hold_ack(sock: socket.socket, offset: int) -> None:
        await original_progress(sock, offset)
        if offset == 0:
            ack_written.set()
            await release_ack.wait()

    monkeypatch.setattr(_direct, "send_progress", hold_ack)
    content = b"x" * CHANNEL_SIZE
    async with harness(tmp_path, keep_direct_copy=True) as h:
        path = write_file(tmp_path, "big.bin", content)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        directory = await h.receiver.accept_file(offer.offer_id)
        await h.drive(
            lambda: (
                ack_written.is_set()
                and h.sender.transfers().outgoing[0].state is TransferState.TRANSFERRING
            )
        )
        record = h.receiver._transfers[offer.offer_id]
        future = h.receiver._start_expire(record, tell=True)
        assert future is not None
        await until(lambda: record.state is TransferState.EXPIRED)
        release_ack.set()
        await future
        await h.drive(
            lambda: (
                h.sender.transfers().outgoing[0].state is TransferState.EXPIRED
                and h.receiver.transfers().incoming[0].state is TransferState.EXPIRED
            )
        )
        await h.sender.wait_settled()
        await h.receiver.wait_settled()
        assert FileEventKind.EXPIRED in h.kinds(h.sender_events)
        assert FileEventKind.EXPIRED in h.kinds(h.receiver_events)
        assert FileEventKind.FAILED not in h.kinds(h.sender_events)
        assert FileEventKind.FAILED not in h.kinds(h.receiver_events)
        assert published_files(directory) == []


async def test_direct_sender_disconnect_before_ack_keeps_sealed_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    disconnected = asyncio.Event()
    original_recv = _direct.recv_frame
    original_progress = _direct.send_progress
    first = True

    async def disconnect_before_ack(sock: socket.socket) -> Any:
        nonlocal first
        if first:
            first = False
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            sock.close()
            disconnected.set()
            raise EOFError("the sender disconnected before progress(0)")
        return await original_recv(sock)

    async def hold_initial_progress(sock: socket.socket, offset: int) -> None:
        if offset == 0:
            await disconnected.wait()
            await asyncio.sleep(0)
        await original_progress(sock, offset)

    monkeypatch.setattr(_direct, "recv_frame", disconnect_before_ack)
    monkeypatch.setattr(_direct, "send_progress", hold_initial_progress)
    content = b"k" * CHANNEL_SIZE
    async with harness(tmp_path, keep_direct_copy=True) as h:
        path = write_file(tmp_path, "big.bin", content)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        directory = await h.receiver.accept_file(offer.offer_id)
        await h.drive(
            lambda: (
                h.sender.transfers().outgoing[0].state is TransferState.COMPLETED
                and h.receiver.transfers().incoming[0].state is TransferState.COMPLETED
            )
        )
        published = published_files(directory)
        assert len(published) == 1
        assert published[0].read_bytes() == content
        assert h.receiver._transfers[offer.offer_id].direct_choice == "sealed"
        assert h.progress == []


async def test_direct_sender_falls_back_on_socket_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail_socket() -> socket.socket:
        raise OSError("cannot create a direct-copy socket")

    monkeypatch.setattr(_connection, "new_direct_socket", fail_socket)
    content = b"z" * CHANNEL_SIZE
    async with harness(tmp_path, keep_direct_copy=True) as h:
        path = write_file(tmp_path, "big.bin", content)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        directory = await h.receiver.accept_file(offer.offer_id)
        await h.drive(
            lambda: (
                h.sender.transfers().outgoing[0].state is TransferState.COMPLETED
                and h.receiver.transfers().incoming[0].state is TransferState.COMPLETED
            )
        )
        published = published_files(directory)
        assert len(published) == 1
        assert published[0].read_bytes() == content
        assert h.receiver._transfers[offer.offer_id].direct_choice == "sealed"
        assert h.progress == []


async def test_direct_sender_falls_back_on_peer_uid_mismatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = _connection.peer_uid

    def wrong_uid(sock: socket.socket) -> int:
        return original(sock) + 1

    monkeypatch.setattr(_connection, "peer_uid", wrong_uid)
    content = b"u" * CHANNEL_SIZE
    async with harness(tmp_path, keep_direct_copy=True) as h:
        path = write_file(tmp_path, "big.bin", content)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        directory = await h.receiver.accept_file(offer.offer_id)
        await h.drive(
            lambda: (
                h.sender.transfers().outgoing[0].state is TransferState.COMPLETED
                and h.receiver.transfers().incoming[0].state is TransferState.COMPLETED
            )
        )
        published = published_files(directory)
        assert len(published) == 1
        assert published[0].read_bytes() == content
        assert h.receiver._transfers[offer.offer_id].direct_choice == "sealed"
        assert h.progress == []


async def test_direct_receiver_ignores_peer_uid_mismatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = _connection.peer_uid
    calls = 0

    def first_wrong_uid(sock: socket.socket) -> int:
        nonlocal calls
        calls += 1
        if calls == 1:
            return original(sock) + 1
        return original(sock)

    monkeypatch.setattr(_connection, "peer_uid", first_wrong_uid)
    content = b"w" * CHANNEL_SIZE
    async with _receiver_only(tmp_path, content) as (
        h,
        offer_id,
        directory,
        path,
        data,
        direct_copy,
    ):
        record = h.receiver._transfers[offer_id]
        assert record.offer is not None
        message, _ = _source_for(offer_id, direct_copy.token, record.offer.sha256, path)
        sock = await _raw_connect(direct_copy)
        fd = os.open(path, os.O_RDONLY)
        try:
            await _direct.send_frame_with_fd(
                sock, local_pb2.DirectCopyMessage(source=message), fd
            )
            await _expect_closed(sock)
        finally:
            os.close(fd)
            sock.close()
        await until(lambda: record.direct_conn is None)
        assert calls == 1
        assert record.state is TransferState.ACCEPTED
        assert record.direct_choice == ""
        assert record.direct_listener is not None
        sock = await _raw_connect(direct_copy)
        fd = os.open(path, os.O_RDONLY)
        try:
            await _direct.send_frame_with_fd(
                sock, local_pb2.DirectCopyMessage(source=message), fd
            )
            await until(lambda: record.state is TransferState.COMPLETED)
            await h.receiver.wait_settled()
        finally:
            os.close(fd)
            sock.close()
        assert calls == 2
        assert record.direct_choice == "direct"
        published = published_files(directory)
        assert len(published) == 1
        assert published[0].read_bytes() == data


async def test_direct_parse_frame_prefix_errors_on_split_and_bad_frames() -> None:
    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    left.setblocking(False)
    right.setblocking(False)
    try:
        frame = _direct._encode_frame(
            local_pb2.DirectCopyMessage(
                progress=local_pb2.DirectCopyProgress(verified_offset=9)
            )
        )
        await _direct.send_bytes(left, frame[2:])
        parsed = await _direct._parse_frame_prefix(right, frame[:2])
        assert parsed.progress.verified_offset == 9
        body = frame[4:]
        cases = [
            b"\x00\x00\x00\x00",
            len(body).to_bytes(4, "big") + body + b"x",
            b"\x00\x00\x00\x02\xff\xff",
            b"\x00\x00\x00\x02\x50\x01",
        ]
        for first in cases:
            with pytest.raises(_direct.FrameError):
                await _direct._parse_frame_prefix(right, first)
    finally:
        left.close()
        right.close()


async def test_direct_large_source_frame_with_fd(tmp_path: Path) -> None:
    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    left.setblocking(False)
    right.setblocking(False)
    source_path = write_file(tmp_path, "large.bin", b"large-frame-source")
    # Build a DirectCopySource whose serialized frame is larger than 8 MiB.
    digest = b"\x5a" * 32
    blocks = 300_000
    source = local_pb2.DirectCopySource(
        offer_id="11111111-2222-4333-8444-555555555555",
        token=b"\x07" * 32,
        size=blocks * BLOCK,
        sha256="ab" * 32,
        block_sha256=[digest] * blocks,
    )
    frame = _direct._encode_frame(local_pb2.DirectCopyMessage(source=source))
    assert len(frame) > 8 << 20
    fd = os.open(source_path, os.O_RDONLY)
    try:
        message = local_pb2.DirectCopyMessage(source=source)
        sender = asyncio.create_task(_direct.send_frame_with_fd(left, message, fd))
        received, received_fd = await _direct.recv_source(right)
        await sender
        try:
            assert len(received.block_sha256) == blocks
            assert received.block_sha256[0] == digest
            assert received.block_sha256[-1] == digest
            assert os.pread(received_fd, 18, 0) == b"large-frame-source"
        finally:
            os.close(received_fd)
    finally:
        os.close(fd)
        left.close()
        right.close()


async def test_direct_frame_rules_and_errors() -> None:
    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    left.setblocking(False)
    right.setblocking(False)
    try:
        await _direct.send_frame(
            left,
            local_pb2.DirectCopyMessage(
                progress=local_pb2.DirectCopyProgress(verified_offset=1)
            ),
        )
        with pytest.raises(_direct.HandshakeError):
            await _direct.recv_source(right)
        await _direct.send_bytes(left, b"\x00\x00\x00\x00")
        with pytest.raises(_direct.FrameError):
            await _direct.recv_frame(right)
        await _direct.send_bytes(left, b"\xff\xff\xff\xff")
        with pytest.raises(_direct.FrameError):
            await _direct.recv_frame(right)
        await _direct.send_bytes(left, b"\x00\x00\x00\x03\xff\xff\xff")
        with pytest.raises(_direct.FrameError):
            await _direct.recv_frame(right)
        await _direct.send_bytes(left, b"\x00\x00\x00\x04\x0a\x00\x00\x00")
        with pytest.raises(_direct.FrameError):
            await _direct.recv_frame(right)
        await _direct.send_bytes(left, b"\x00\x00\x00\x02\x50\x01")
        with pytest.raises(_direct.FrameError):
            await _direct.recv_frame(right)
    finally:
        left.close()
        right.close()
    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    left.setblocking(False)
    right.setblocking(False)
    try:
        left.close()
        with pytest.raises(EOFError):
            await _direct.recv_frame(right)
        with pytest.raises(EOFError):
            await _direct.recv_source(right)
    finally:
        right.close()
    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    left.setblocking(False)
    right.setblocking(False)
    try:
        await _direct.send_frame(
            right,
            local_pb2.DirectCopyMessage(
                progress=local_pb2.DirectCopyProgress(verified_offset=3)
            ),
        )
        got = await _direct.recv_frame(left)
        assert got.progress.verified_offset == 3
        with pytest.raises(_direct.FrameError):
            await _direct.send_frame(
                right,
                local_pb2.DirectCopyMessage(),
            )
    finally:
        left.close()
        right.close()


def test_direct_verify_source_rejects_invalid_inputs(tmp_path: Path) -> None:
    content = b"q" * 64
    path = write_file(tmp_path, "src.bin", content)
    digest = hashlib.sha256(content).digest()
    info = os.stat(path)
    offer = local_pb2.FileOffer(
        size=len(content),
        sha256=hashlib.sha256(content).hexdigest(),
        mode=info.st_mode & 0o7777,
        owner=local_pb2.FileOwner(uid=info.st_uid),
        delivery="channel",
    )
    token = b"t" * 32
    message, _ = _source_for(
        "11111111-2222-4333-8444-555555555555", token, offer.sha256, path
    )
    fd = os.open(path, os.O_RDONLY)
    try:
        expected = _direct.verify_source(
            fd,
            offer,
            message.offer_id,
            offer.sha256,
            token,
            message,
        )
        assert expected[2] == len(content)
    finally:
        os.close(fd)
    cases: list[tuple[str, Any]] = [
        ("bad delivery", lambda m, o: setattr(o, "delivery", "inline")),
        ("no owner", lambda m, o: o.ClearField("owner")),
        ("offer id", lambda m, o: setattr(m, "offer_id", "other")),
        ("short token", lambda m, o: setattr(m, "token", b"x" * 31)),
        ("bad token", lambda m, o: setattr(m, "token", b"x" * 32)),
        ("size", lambda m, o: setattr(m, "size", 1)),
        ("sha", lambda m, o: setattr(m, "sha256", "00" * 32)),
        ("block count", lambda m, o: m.ClearField("block_sha256")),
        ("short digest", lambda m, o: m.block_sha256.__setitem__(0, b"x")),
        ("no stat", lambda m, o: m.ClearField("stat")),
        ("stat size", lambda m, o: setattr(m.stat, "size", 1)),
        ("stat mode", lambda m, o: setattr(m.stat, "mode", 0o700)),
        ("stat uid", lambda m, o: setattr(m.stat, "uid", info.st_uid + 1)),
        ("stat identity", lambda m, o: setattr(m.stat, "ino", info.st_ino + 1)),
    ]
    for name, mutate in cases:
        clone = local_pb2.DirectCopySource()
        clone.CopyFrom(message)
        clone_offer = local_pb2.FileOffer()
        clone_offer.CopyFrom(offer)
        mutate(clone, clone_offer)
        fd = os.open(path, os.O_RDONLY)
        try:
            with pytest.raises(_direct.HandshakeError):
                _direct.verify_source(
                    fd,
                    clone_offer,
                    message.offer_id,
                    clone_offer.sha256,
                    token,
                    clone,
                )
        except AssertionError as exc:
            raise AssertionError(name) from exc
        finally:
            os.close(fd)
    directory_fd = os.open(tmp_path, os.O_RDONLY)
    try:
        with pytest.raises(_direct.HandshakeError):
            _direct.verify_source(
                directory_fd,
                offer,
                message.offer_id,
                offer.sha256,
                token,
                message,
            )
    finally:
        os.close(directory_fd)
    writable = os.open(path, os.O_RDWR)
    try:
        with pytest.raises(_direct.HandshakeError):
            _direct.verify_source(
                writable,
                offer,
                message.offer_id,
                offer.sha256,
                token,
                message,
            )
    finally:
        os.close(writable)
    read_fd = os.open(path, os.O_RDONLY)
    try:
        with pytest.raises(_source.SourceChanged):
            _direct._read_direct_block(read_fd, expected, 0, len(content), b"x" * 32)
        with pytest.raises(_source.SourceChanged):
            _direct._read_direct_block(read_fd, expected, 0, len(content) + 1, digest)
    finally:
        os.close(read_fd)


def _grant_frame(ready: bool) -> bytes:
    body = (
        bytes(local_pb2.DirectTransferGrant(ready=True).SerializeToString())
        if ready
        else b"\x08\x00"
    )
    return len(body).to_bytes(4, "big") + body


async def _send_grant_with_fd(sock: socket.socket, data: bytes, fd: int) -> None:
    ancdata = [
        (socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [fd])),
    ]
    sent = 0
    while sent < len(data):
        try:
            written = sock.sendmsg([data[sent:]], ancdata if sent == 0 else [])
        except BlockingIOError:
            await _direct._wait_fd(sock, write=True)
            continue
        except InterruptedError:
            continue
        assert written > 0
        sent += written


async def _grant_roundtrip(fd_first: bool) -> None:
    client, server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    end_a, end_b = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    client.setblocking(False)
    server.setblocking(False)
    received: socket.socket | None = None
    try:
        frame = _grant_frame(True)
        if fd_first:
            await _send_grant_with_fd(server, frame[:2], end_a.fileno())
            await _direct.send_bytes(server, frame[2:])
        else:
            await _direct.send_bytes(server, frame[:2])
            await _send_grant_with_fd(server, frame[2:], end_a.fileno())
        grant, fd = await _direct.recv_handoff_grant(client)
        assert grant.ready
        received = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM, fileno=fd)
        end_b.sendall(b"hi")
        end_b.setblocking(False)
        assert received.recv(2) == b"hi"
        end_b.setblocking(True)
    finally:
        if received is not None:
            received.close()
        _direct._close_socket(client)
        _direct._close_socket(server)
        _direct._close_socket(end_a)
        _direct._close_socket(end_b)


async def test_handoff_hello_and_grant_frames() -> None:
    hello = local_pb2.DirectTransferHello(
        token=b"t" * 32, offer_id="offer", agent_id="agent", role="sender"
    )
    encoded = _direct._encode_handoff_hello(hello)
    assert int.from_bytes(encoded[:4], "big") == len(encoded) - 4
    assert 0 < len(encoded) - 4 <= 4096
    decoded = local_pb2.DirectTransferHello()
    decoded.ParseFromString(encoded[4:])
    assert decoded == hello
    with pytest.raises(_direct.FrameError):
        _direct._encode_handoff_hello(local_pb2.DirectTransferHello())
    with pytest.raises(_direct.FrameError):
        _direct._encode_handoff_hello(local_pb2.DirectTransferHello(token=b"x" * 4096))
    await _grant_roundtrip(fd_first=True)
    await _grant_roundtrip(fd_first=False)


async def test_recv_handoff_grant_parses_split_descriptor_and_data() -> None:
    client, server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    end_a, end_b = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    client.setblocking(False)
    server.setblocking(False)
    try:
        frame = _grant_frame(True)
        await _send_grant_with_fd(server, frame[:2], end_a.fileno())
        await _direct.send_bytes(server, frame[2:])
        grant, fd = await _direct.recv_handoff_grant(client)
        assert grant.ready
        received = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM, fileno=fd)
        try:
            end_b.sendall(b"ok")
            end_b.setblocking(False)
            assert received.recv(2) == b"ok"
            end_b.setblocking(True)
        finally:
            received.close()
    finally:
        _direct._close_socket(client)
        _direct._close_socket(server)
        _direct._close_socket(end_a)
        _direct._close_socket(end_b)


async def test_recv_handoff_grant_rejects_bad_frames() -> None:
    client, server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    client.setblocking(False)
    server.setblocking(False)
    try:
        await _direct.send_bytes(server, (4097).to_bytes(4, "big"))
        with pytest.raises(_direct.FrameError):
            await _direct.recv_handoff_grant(client)
    finally:
        _direct._close_socket(client)
        _direct._close_socket(server)
    client, server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    client.setblocking(False)
    server.setblocking(False)
    try:
        await _direct.send_bytes(server, _grant_frame(True) + b"x")
        with pytest.raises(_direct.FrameError):
            await _direct.recv_handoff_grant(client)
    finally:
        _direct._close_socket(client)
        _direct._close_socket(server)


async def test_recv_handoff_grant_waits_for_a_split_frame() -> None:
    client, server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    end_a, end_b = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    client.setblocking(False)
    server.setblocking(False)
    try:
        frame = _grant_frame(True)
        task = asyncio.ensure_future(_direct.recv_handoff_grant(client))
        await asyncio.sleep(0.01)
        await _direct.send_bytes(server, frame[:2])
        await asyncio.sleep(0.01)
        await _send_grant_with_fd(server, frame[2:], end_a.fileno())
        grant, fd = await task
        assert grant.ready
        os.close(fd)
    finally:
        _direct._close_socket(client)
        _direct._close_socket(server)
        _direct._close_socket(end_a)
        _direct._close_socket(end_b)


async def test_recv_handoff_grant_rejects_a_malformed_grant() -> None:
    client, server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    end_a, end_b = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    client.setblocking(False)
    server.setblocking(False)
    try:
        await _send_grant_with_fd(server, b"\x00\x00\x00\x01\xff", end_a.fileno())
        with pytest.raises(_direct.FrameError):
            await _direct.recv_handoff_grant(client)
    finally:
        _direct._close_socket(client)
        _direct._close_socket(server)
        _direct._close_socket(end_a)
        _direct._close_socket(end_b)


@pytest.mark.parametrize(
    ("raw", "close_after"),
    [
        (b"\x00\x00\x00\x00", False),
        ((4097).to_bytes(4, "big"), False),
        (b"\x00\x00\x00\x05\xff", True),
        (b"\x00\x00\x00\x01\xff", False),
    ],
    ids=["zero-header", "overlong-header", "truncated-body", "malformed-body"],
)
async def test_recv_handoff_grant_marks_fd_seen_after_a_malformed_grant(
    raw: bytes, close_after: bool
) -> None:
    client, server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    end_a, end_b = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    client.setblocking(False)
    server.setblocking(False)
    try:
        await _send_grant_with_fd(server, raw, end_a.fileno())
        if close_after:
            _direct._close_socket(server)
        with pytest.raises(_direct.HandoffGrantError) as caught:
            await _direct.recv_handoff_grant(client)
        assert caught.value.fd_seen
    finally:
        _direct._close_socket(client)
        _direct._close_socket(server)
        _direct._close_socket(end_a)
        _direct._close_socket(end_b)


async def test_recv_handoff_grant_returns_not_ready_with_the_fd() -> None:
    client, server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    end_a, end_b = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    client.setblocking(False)
    server.setblocking(False)
    try:
        await _send_grant_with_fd(server, _grant_frame(False), end_a.fileno())
        grant, fd = await _direct.recv_handoff_grant(client)
        assert not grant.ready
        os.close(fd)
    finally:
        _direct._close_socket(client)
        _direct._close_socket(server)
        _direct._close_socket(end_a)
        _direct._close_socket(end_b)
