"""Tests of the file-transfer engine's sending, receiving and inline delivery."""

from __future__ import annotations

import asyncio
import logging
import os
import sys
import threading
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import grpclib.client
import pytest
from google.protobuf.duration_pb2 import Duration
from grpclib.const import Status
from grpclib.exceptions import GRPCError

from peers._errors import InvalidArgumentError, NotFoundError, QuotaExceededError
from peers._localpb import local_grpc, local_pb2
from peers._transfer import _engine, _part, _quota, _recvdir
from peers._transfer._engine import Engine, _Transfer
from peers._types import FileEventKind, Transfer, TransferState
from peers.testing import FakeBroker, Handlers, broker_refusal, file_policy_answer

SENDER_FP = "a" * 64
RECEIVER_FP = "b" * 64
SENDER_ADDR = f"alice [1]@{SENDER_FP}"
RECEIVER_ADDR = f"bob [2]@{RECEIVER_FP}"
SENDER_ID = "sender-id"
RECEIVER_ID = "receiver-id"
LOGGER = logging.getLogger("peers.tests.engine")

PolicyHandler = Callable[[local_pb2.FilePolicyRequest], Awaitable[local_pb2.FilePolicy]]


class FakeClock:
    """A monotonic clock the test advances, so timers need no real waits."""

    def __init__(self) -> None:
        self.time = 0.0
        self._sleepers: list[tuple[float, asyncio.Future[None]]] = []

    def now(self) -> float:
        return self.time

    async def sleep(self, delay: float) -> None:
        if delay <= 0:
            return
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._sleepers.append((self.time + delay, future))
        await future

    def advance(self, amount: float) -> None:
        self.time += amount
        ready = [future for deadline, future in self._sleepers if deadline <= self.time]
        self._sleepers = [
            (deadline, future)
            for deadline, future in self._sleepers
            if deadline > self.time
        ]
        for future in ready:
            if not future.done():
                future.set_result(None)

    def advance_to_next(self) -> bool:
        """Advance to the earliest pending sleep and wake it."""
        if not self._sleepers:
            return False
        deadline = min(deadline for deadline, _ in self._sleepers)
        if deadline > self.time:
            self.time = deadline
        ready = [future for deadline, future in self._sleepers if deadline <= self.time]
        self._sleepers = [
            (deadline, future)
            for deadline, future in self._sleepers
            if deadline > self.time
        ]
        for future in ready:
            if not future.done():
                future.set_result(None)
        return True


def install_clock(monkeypatch: pytest.MonkeyPatch) -> FakeClock:
    clock = FakeClock()
    monkeypatch.setattr(_engine, "_CLOCK", clock)
    return clock


async def pump(rounds: int = 200) -> None:
    """Let woken tasks, timers, worker threads and I/O run on the loop."""
    for index in range(rounds):
        await asyncio.sleep(0 if index % 20 else 0.001)


async def until(condition: Callable[[], bool], rounds: int = 2000) -> None:
    """Yield until *condition* holds, without waiting on real time."""
    for index in range(rounds):
        if condition():
            return
        await asyncio.sleep(0 if index % 20 else 0.001)
    raise AssertionError("condition did not hold")


async def advance_until(
    clock: FakeClock, condition: Callable[[], bool], steps: int = 200
) -> None:
    """Advance the fake clock to each pending sleep until *condition* holds."""
    for _ in range(steps):
        await pump(20)
        if condition():
            return
        if not clock.advance_to_next():
            await pump(20)
            if condition():
                return
    raise AssertionError("condition did not hold")


def make_policy(tmp_path: Path, **overrides: Any) -> local_pb2.FilePolicy:
    values: dict[str, Any] = {
        "receive_dir": str(tmp_path / "received"),
        "receive_quota_mib": 1024,
        "min_free_mib": 0,
        "no_write_dirs": [],
        "never_send": [],
        "offer_lifetime": Duration(seconds=30),
        "resume_window": Duration(seconds=5),
        "stall_timeout": Duration(seconds=2),
    }
    values.update(overrides)
    return local_pb2.FilePolicy(**values)


@dataclass
class Harness:
    sender: Engine
    receiver: Engine
    sent: list[local_pb2.SendRequest]
    history: list[local_pb2.SendRequest]
    audits: list[local_pb2.FileEventRequest]
    sender_events: list[tuple[FileEventKind, Transfer]]
    receiver_events: list[tuple[FileEventKind, Transfer]]
    fake: FakeBroker
    next_delivery: int = 0

    def _sender_address(self, agent_id: str) -> str:
        return SENDER_ADDR if agent_id == SENDER_ID else RECEIVER_ADDR

    def _target(self, to: str) -> Engine:
        return self.receiver if to == RECEIVER_ADDR else self.sender

    def delivery(
        self,
        request: local_pb2.SendRequest,
        *,
        sender_allowed: bool = True,
        file: local_pb2.FileMessage | None = None,
    ) -> local_pb2.Delivery:
        self.next_delivery += 1
        address = self._sender_address(request.agent_id)
        return local_pb2.Delivery(
            delivery_id=self.next_delivery,
            message_id=request.message_id or str(uuid.uuid4()),
            sender=address,
            sender_unique_address=address,
            file=request.file if file is None else file,
            sender_allowed=sender_allowed,
            time_limit_ms=30_000,
        )

    async def deliver(self, request: local_pb2.SendRequest) -> None:
        target = self._target(request.to_address)
        answer = await target.handle_delivery(self.delivery(request))
        await answer()

    async def settle(self, limit: int = 300) -> None:
        for _ in range(limit):
            await self.sender.wait_settled()
            await self.receiver.wait_settled()
            await asyncio.sleep(0)
            if not self.sent:
                return
            await self.deliver(self.sent.pop(0))
        raise AssertionError("the harness did not settle")

    @staticmethod
    def kinds(
        events: list[tuple[FileEventKind, Transfer]],
    ) -> list[FileEventKind]:
        return [kind for kind, _transfer in events]


@asynccontextmanager
async def harness(
    tmp_path: Path,
    *,
    policy: local_pb2.FilePolicy | None = None,
    policy_handler: PolicyHandler | None = None,
    receiver_policy: local_pb2.FilePolicy | None = None,
    receiver_handles_files: bool = True,
    send_handler: (
        Callable[[local_pb2.SendRequest], Awaitable[local_pb2.SendResponse]] | None
    ) = None,
    report_handler: (
        Callable[[local_pb2.FileEventRequest], Awaitable[local_pb2.FileEventResponse]]
        | None
    ) = None,
) -> AsyncIterator[Harness]:
    sent: list[local_pb2.SendRequest] = []
    history: list[local_pb2.SendRequest] = []
    audits: list[local_pb2.FileEventRequest] = []
    sender_events: list[tuple[FileEventKind, Transfer]] = []
    receiver_events: list[tuple[FileEventKind, Transfer]] = []

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        sent.append(request)
        history.append(request)
        if send_handler is not None:
            return await send_handler(request)
        return local_pb2.SendResponse()

    async def report(
        request: local_pb2.FileEventRequest,
    ) -> local_pb2.FileEventResponse:
        audits.append(request)
        if report_handler is not None:
            return await report_handler(request)
        return local_pb2.FileEventResponse()

    if policy_handler is not None:
        answer_policy = policy_handler
    elif receiver_policy is not None:

        async def answer_policy(
            request: local_pb2.FilePolicyRequest,
        ) -> local_pb2.FilePolicy:
            if request.agent_id == RECEIVER_ID:
                return receiver_policy
            return policy or make_policy(tmp_path)

    else:
        answer_policy = file_policy_answer(policy or make_policy(tmp_path))

    async with FakeBroker(
        Handlers(
            send=send,
            get_file_policy=answer_policy,
            report_file_event=report,
        )
    ) as fake:
        sender_channel = grpclib.client.Channel(path=fake.socket_path)
        receiver_channel = grpclib.client.Channel(path=fake.socket_path)
        sender = Engine(
            agent_id=SENDER_ID,
            stub=local_grpc.LocalStub(sender_channel),
            logger=LOGGER,
            report=lambda kind, transfer, notice: sender_events.append(
                (kind, transfer)
            ),
            work_dir=str(tmp_path),
        )
        receiver = Engine(
            agent_id=RECEIVER_ID,
            stub=local_grpc.LocalStub(receiver_channel),
            logger=LOGGER,
            report=lambda kind, transfer, notice: receiver_events.append(
                (kind, transfer)
            ),
            has_file_handler=receiver_handles_files,
            work_dir=str(tmp_path),
        )
        state = Harness(
            sender=sender,
            receiver=receiver,
            sent=sent,
            history=history,
            audits=audits,
            sender_events=sender_events,
            receiver_events=receiver_events,
            fake=fake,
        )
        try:
            yield state
        finally:
            await sender.close()
            await receiver.close()
            sender_channel.close()
            receiver_channel.close()


def write_file(tmp_path: Path, name: str, content: bytes) -> Path:
    path = tmp_path / name
    path.write_bytes(content)
    return path


def valid_offer(**overrides: Any) -> local_pb2.FileOffer:
    values: dict[str, Any] = {
        "path": "/tmp/a/report.bin",
        "real_path": "/tmp/a/report.bin",
        "name": "report.bin",
        "path_type": "file",
        "size": 5,
        "sha256": "ab" * 32,
        "mode": 0o644,
        "owner": local_pb2.FileOwner(uid=0, name="root"),
        "modified": "2026-12-14T00:00:00Z",
        "delivery": "inline",
        "media_type": "application/octet-stream",
    }
    values.update(overrides)
    return local_pb2.FileOffer(**values)


async def test_a_completed_inline_transfer(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"hello inline")
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        assert offer.state is TransferState.HASHING
        assert offer.delivery == "inline"
        assert offer.size == len(b"hello inline")

        await h.settle()
        incoming = h.receiver.transfers().incoming
        assert [entry.state for entry in incoming] == [TransferState.OFFERED]
        # An active transfer's ended is the zero value.
        assert incoming[0].ended is None
        offer_id = incoming[0].offer_id

        directory = await h.receiver.accept_file(offer_id)
        await h.settle()

        assert directory == str(tmp_path / "received")
        published = h.receiver.transfers().incoming[0]
        assert published.state is TransferState.COMPLETED
        assert published.bytes == len(b"hello inline")
        assert published.ended is not None
        received = await asyncio.to_thread(Path(published.local_path).read_bytes)
        assert received == b"hello inline"
        outgoing = h.sender.transfers().outgoing[0]
        assert outgoing.state is TransferState.COMPLETED
        assert outgoing.ended is not None
        # The record carries the offer's delivery.
        assert published.delivery == "inline"
        assert outgoing.delivery == "inline"

        assert h.kinds(h.sender_events) == [
            FileEventKind.OFFER_SENT,
            FileEventKind.ACCEPTED,
            FileEventKind.COMPLETED,
        ]
        assert h.kinds(h.receiver_events) == [
            FileEventKind.OFFERED,
            FileEventKind.RECEIVED,
        ]


async def test_every_file_message_carries_a_distinct_canonical_uuid(
    tmp_path: Path,
) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.accept_file(offer_id)
        await h.settle()

        message_ids = [request.message_id for request in h.history]
        assert message_ids
        assert len(set(message_ids)) == len(message_ids)
        for message_id in message_ids:
            assert str(uuid.UUID(message_id)) == message_id


async def test_policy_unavailable_declines_and_is_reported(
    tmp_path: Path,
) -> None:
    async def policy(
        request: local_pb2.FilePolicyRequest,
    ) -> local_pb2.FilePolicy:
        if request.agent_id == RECEIVER_ID:
            raise GRPCError(Status.UNAVAILABLE, "no policy")
        return make_policy(tmp_path)

    async with harness(tmp_path, policy_handler=policy) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        declines = [r for r in h.history if r.file.HasField("decline")]
        assert declines[0].file.decline.reason == "policy_unavailable"
        incoming = h.receiver.transfers().incoming
        assert [entry.reason for entry in incoming] == ["policy_unavailable"]
        assert h.kinds(h.receiver_events) == [FileEventKind.DECLINED]


async def test_sender_not_allowed_is_declined_and_not_reported(
    tmp_path: Path,
) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.sender.wait_settled()
        offer_request = h.sent.pop(0)
        answer = await h.receiver.handle_delivery(
            h.delivery(offer_request, sender_allowed=False)
        )
        await answer()
        decline = [r for r in h.history if r.file.HasField("decline")]
        assert decline[0].file.decline.reason == "sender_not_allowed"
        assert h.receiver.transfers().incoming == []
        assert h.receiver_events == []


async def test_an_engine_without_a_handler_declines_not_supported(
    tmp_path: Path,
) -> None:
    async with harness(tmp_path, receiver_handles_files=False) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        decline = [r for r in h.history if r.file.HasField("decline")]
        assert decline[0].file.decline.reason == "not_supported"
        assert h.receiver.transfers().incoming == []
        assert h.receiver_events == []


async def test_an_incoming_channel_offer_is_declined_not_supported(
    tmp_path: Path,
) -> None:
    async with harness(tmp_path) as h:
        offer = valid_offer(size=800_000, delivery="channel", key=b"k" * 32)
        offer_id = str(uuid.uuid4())
        message = local_pb2.FileMessage(offer_id=offer_id, offer=offer)
        request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=message
        )
        answer = await h.receiver.handle_delivery(h.delivery(request))
        await answer()
        decline = [r for r in h.history if r.file.HasField("decline")]
        assert decline[0].file.decline.reason == "not_supported"
        assert h.receiver.transfers().incoming == []
        assert h.receiver_events == []


async def test_an_invalid_offer_is_declined_invalid_argument(
    tmp_path: Path,
) -> None:
    async with harness(tmp_path) as h:
        offer = valid_offer(name="bad/name")
        offer_id = str(uuid.uuid4())
        message = local_pb2.FileMessage(offer_id=offer_id, offer=offer)
        request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=message
        )
        answer = await h.receiver.handle_delivery(h.delivery(request))
        await answer()
        decline = [r for r in h.history if r.file.HasField("decline")]
        assert decline[0].file.decline.reason == "invalid_argument"
        assert h.receiver.transfers().incoming == []
        assert h.receiver_events == []


@pytest.mark.parametrize(
    ("token_ok", "raw", "reason", "audit"),
    [
        (
            False,
            b"hello",
            "token_rejected",
            local_pb2.AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED,
        ),
        (
            True,
            b"sh",
            "size_mismatch",
            local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH,
        ),
        (
            True,
            b"HELLO",
            "checksum_mismatch",
            local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH,
        ),
    ],
)
async def test_a_bad_content_message_fails_both_sides_with_a_warning(
    tmp_path: Path,
    token_ok: bool,
    raw: bytes,
    reason: str,
    audit: int,
) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"hello")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.accept_file(offer_id)
        accept = h.sent.pop(0)
        token = bytes(accept.file.accept.token)
        if not token_ok:
            token = b"\x00" * 32
        content = local_pb2.FileMessage(
            offer_id=offer_id,
            content=local_pb2.FileContent(
                token=token, raw=raw, name="report.txt", media_type="text/plain"
            ),
        )
        request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=content
        )
        answer = await h.receiver.handle_delivery(h.delivery(request))
        await answer()

        failed = h.receiver.transfers().incoming[0]
        assert failed.state is TransferState.FAILED
        assert failed.reason == reason
        assert failed.security_warning is True
        assert [event.kind for event in h.audits] == [audit]

        result = h.sent.pop(0)
        assert result.file.result.outcome == "failed"
        assert result.file.result.reason == reason
        assert result.file.result.security_warning is True
        answer = await h.sender.handle_delivery(h.delivery(result))
        await answer()

        outgoing = h.sender.transfers().outgoing[0]
        assert outgoing.state is TransferState.FAILED
        assert outgoing.reason == reason
        assert outgoing.security_warning is True


async def test_second_accept_and_unknown_ids(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.accept_file(offer_id)
        with pytest.raises(InvalidArgumentError) as raised:
            await h.receiver.accept_file(offer_id)
        assert raised.value.message == (
            f"transfer {offer_id} is accepted, not waiting for a decision"
        )
        unknown = str(uuid.uuid4())
        with pytest.raises(NotFoundError) as not_found:
            await h.receiver.accept_file(unknown)
        assert not_found.value.message == f"no transfer {unknown}"
        with pytest.raises(NotFoundError):
            await h.receiver.decline_file(unknown)
        with pytest.raises(NotFoundError):
            await h.sender.cancel_transfer(unknown)


async def test_a_file_over_the_inline_limit_is_refused(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "big.bin", b"x" * 750_001)
        with pytest.raises(InvalidArgumentError) as raised:
            await h.sender.send_file(RECEIVER_ADDR, str(path))
        assert raised.value.message == "channel delivery is not available yet"


async def test_quota_short_declines_quota(tmp_path: Path) -> None:
    received = tmp_path / "received"
    received.mkdir(mode=0o700)
    received.chmod(0o700)
    (received / "filler.bin").write_bytes(b"x" * (2 * 1024 * 1024))
    async with harness(
        tmp_path, policy=make_policy(tmp_path, receive_quota_mib=1)
    ) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        decline = [r for r in h.history if r.file.HasField("decline")]
        assert decline[0].file.decline.reason == "quota"
        assert h.kinds(h.receiver_events) == [FileEventKind.DECLINED]


async def test_no_free_space_declines_no_space(tmp_path: Path) -> None:
    async with harness(
        tmp_path, policy=make_policy(tmp_path, min_free_mib=10**12)
    ) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        decline = [r for r in h.history if r.file.HasField("decline")]
        assert decline[0].file.decline.reason == "no_space"


async def test_a_no_write_directory_declines_write_refused(
    tmp_path: Path,
) -> None:
    (tmp_path / ".git").mkdir()
    async with harness(
        tmp_path,
        policy=make_policy(
            tmp_path,
            receive_dir=str(tmp_path / ".git" / "received"),
            no_write_dirs=[".git"],
        ),
    ) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        decline = [r for r in h.history if r.file.HasField("decline")]
        assert decline[0].file.decline.reason == "write_refused"
        assert h.kinds(h.receiver_events) == [FileEventKind.DECLINED]
        assert [event.kind for event in h.audits] == [
            local_pb2.AUDIT_EVENT_KIND_FILE_WRITE_REFUSED
        ]


async def test_an_offer_expires_at_the_earlier_lifetime(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    sender_policy = make_policy(tmp_path, offer_lifetime=Duration(seconds=10))
    receiver_policy = make_policy(tmp_path, offer_lifetime=Duration(nanos=50_000_000))
    async with harness(
        tmp_path, policy=sender_policy, receiver_policy=receiver_policy
    ) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        await pump()
        clock.advance(0.06)
        await until(lambda: bool(h.sent))
        await h.settle()
        assert h.receiver.transfers().incoming[0].state is TransferState.EXPIRED
        # The receiver's pending offer expires with a decline `expired`, so the
        # sender ends declined, not expired.
        outgoing = h.sender.transfers().outgoing[0]
        assert outgoing.state is TransferState.DECLINED
        assert outgoing.reason == "expired"
        assert FileEventKind.EXPIRED in h.kinds(h.receiver_events)
        assert FileEventKind.DECLINED in h.kinds(h.sender_events)


async def test_the_receiver_expiry_at_the_offer_shorter_lifetime(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    # The sender's own lifetime is the shorter one; the receiver expires at the
    # offer's expires_in_ms rather than its own lifetime.
    sender_policy = make_policy(tmp_path, offer_lifetime=Duration(nanos=50_000_000))
    receiver_policy = make_policy(tmp_path, offer_lifetime=Duration(seconds=10))
    async with harness(
        tmp_path, policy=sender_policy, receiver_policy=receiver_policy
    ) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        await pump()
        clock.advance(0.06)
        await until(lambda: bool(h.sent))
        await h.settle()
        assert h.receiver.transfers().incoming[0].state is TransferState.EXPIRED
        assert h.sender.transfers().outgoing[0].state is TransferState.EXPIRED


async def test_a_receive_token_expires_after_the_resume_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    receiver_policy = make_policy(tmp_path, resume_window=Duration(nanos=50_000_000))
    async with harness(tmp_path, receiver_policy=receiver_policy) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.accept_file(offer_id)
        h.sent.clear()
        await pump()
        clock.advance(0.06)
        await until(lambda: bool(h.sent))
        await h.settle()
        assert h.receiver.transfers().incoming[0].state is TransferState.EXPIRED
        assert h.sender.transfers().outgoing[0].state is TransferState.EXPIRED


async def test_an_offer_is_resent_with_the_same_message_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    monkeypatch.setattr(_engine, "RESEND_BASE", 1.0)
    monkeypatch.setattr(_engine, "RESEND_CAP", 2.0)
    attempts: list[tuple[str, float]] = []

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.file.HasField("offer"):
            attempts.append((request.message_id, clock.time))
            if len(attempts) <= 2:
                raise broker_refusal(local_pb2.ERROR_CODE_PEER_UNREACHABLE, "down")
        return local_pb2.SendResponse()

    async with harness(tmp_path, send_handler=send) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await advance_until(clock, lambda: len(attempts) >= 3)
        await h.sender.wait_settled()
        assert len(attempts) == 3
        assert len({message_id for message_id, _ in attempts}) == 1
        first, second, third = (moment for _, moment in attempts)
        assert second - first == 1.0
        assert third - second == 2.0
        assert h.sender.transfers().outgoing[0].state is TransferState.OFFERED


async def test_the_finished_list_keeps_the_newest_hundred(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        now = asyncio.get_running_loop().time()
        for index in range(101):
            record = _Transfer(offer_id=f"offer-{index}", peer="peer", incoming=False)
            record.state = TransferState.COMPLETED
            record.finished_at = now
            record.seq = index + 1
            h.sender._transfers[record.offer_id] = record
        listed = [entry.offer_id for entry in h.sender.transfers().outgoing]
        assert len(listed) == 100
        assert "offer-0" not in listed
        assert "offer-100" in listed
        # Newest first.
        assert listed[0] == "offer-100"
        assert listed[-1] == "offer-1"


async def test_a_finished_transfer_leaves_after_the_retention(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_engine, "FINISHED_RETENTION", 0.01)
    async with harness(tmp_path) as h:
        now = asyncio.get_running_loop().time()
        record = _Transfer(offer_id="old", peer="peer", incoming=False)
        record.state = TransferState.COMPLETED
        record.finished_at = now - 1
        record.seq = 1
        h.sender._transfers["old"] = record
        assert h.sender.transfers().outgoing == []


async def test_close_stops_waiting_at_its_bound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    state = {"hang": False}
    release = asyncio.Event()

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if state["hang"]:
            await release.wait()
        return local_pb2.SendResponse()

    async with harness(tmp_path, send_handler=send) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        assert h.sender.transfers().outgoing[0].state is TransferState.OFFERED
        state["hang"] = True
        close_task = asyncio.create_task(h.sender.close())
        await pump(20)
        clock.advance(_engine.CLOSE_TIMEOUT)
        await pump()
        # Close returns within its bound even though the Send never answers.
        await close_task
        release.set()
        await pump(10)
        assert clock.time == _engine.CLOSE_TIMEOUT
        results = [
            request
            for request in h.history
            if request.file.HasField("result")
            and request.file.result.outcome == "cancelled"
        ]
        declines = [r for r in h.history if r.file.HasField("decline")]
        assert len(results) == 1
        assert declines == []


async def test_a_repeated_content_after_completion_gets_the_stored_result(
    tmp_path: Path,
) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"hello")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.accept_file(offer_id)
        await h.settle()
        assert h.receiver.transfers().incoming[0].state is TransferState.COMPLETED

        accept = next(
            request for request in h.history if request.file.HasField("accept")
        )
        token = bytes(accept.file.accept.token)
        audits_before = len(h.audits)
        content = local_pb2.FileMessage(
            offer_id=offer_id,
            content=local_pb2.FileContent(
                token=token, raw=b"hello", name="report.txt", media_type="text/plain"
            ),
        )
        request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=content
        )
        answer = await h.receiver.handle_delivery(h.delivery(request))
        await answer()

        assert len(h.audits) == audits_before
        assert h.receiver.transfers().incoming[0].state is TransferState.COMPLETED
        completed = [
            request
            for request in h.history
            if request.file.HasField("result")
            and request.file.result.outcome == "completed"
        ]
        assert len(completed) >= 2


async def test_send_file_fails_when_the_policy_is_unavailable(
    tmp_path: Path,
) -> None:
    async def policy(
        request: local_pb2.FilePolicyRequest,
    ) -> local_pb2.FilePolicy:
        if request.agent_id == SENDER_ID:
            raise GRPCError(Status.UNAVAILABLE, "down")
        return make_policy(tmp_path)

    async with harness(tmp_path, policy_handler=policy) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        with pytest.raises(InvalidArgumentError) as raised:
            await h.sender.send_file(RECEIVER_ADDR, str(path))
        assert raised.value.message.startswith("file policy unavailable: ")


async def test_decline_file_sends_a_decline(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.decline_file(offer_id, note="no")
        decline = [
            request for request in h.history if request.file.HasField("decline")
        ][-1]
        assert decline.file.decline.reason == "declined"
        assert decline.file.decline.note == "no"
        assert h.receiver.transfers().incoming[0].state is TransferState.DECLINED


async def test_cancel_transfer_sends_a_result(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.sender.transfers().outgoing[0].offer_id
        await h.sender.cancel_transfer(offer_id)
        assert h.sender.transfers().outgoing[0].state is TransferState.CANCELLED
        result = [request for request in h.history if request.file.HasField("result")][
            -1
        ]
        assert result.file.result.outcome == "cancelled"


@pytest.mark.parametrize(
    ("outcome", "state", "reason"),
    [
        ("cancelled", TransferState.CANCELLED, "cancelled"),
        ("expired", TransferState.EXPIRED, "expired"),
        ("failed", TransferState.FAILED, "connection_lost"),
    ],
)
async def test_a_result_ends_the_sender(
    tmp_path: Path, outcome: str, state: TransferState, reason: str
) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.sender.transfers().outgoing[0].offer_id
        result = local_pb2.FileResult(
            outcome=outcome, reason=reason, security_warning=False
        )
        request = local_pb2.SendRequest(
            agent_id=RECEIVER_ID,
            to_address=SENDER_ADDR,
            file=local_pb2.FileMessage(offer_id=offer_id, result=result),
        )
        answer = await h.sender.handle_delivery(h.delivery(request))
        await answer()
        assert h.sender.transfers().outgoing[0].state is state


async def test_a_busy_offer_is_declined(tmp_path: Path) -> None:
    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.file.HasField("offer"):
            raise broker_refusal(local_pb2.ERROR_CODE_BUSY, "busy")
        return local_pb2.SendResponse()

    async with harness(tmp_path, send_handler=send) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.sender.wait_settled()
        outgoing = h.sender.transfers().outgoing[0]
        assert outgoing.state is TransferState.DECLINED
        assert outgoing.reason == "busy"
        assert FileEventKind.DECLINED in h.kinds(h.sender_events)


async def test_an_offer_that_cannot_be_sent_expires(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    monkeypatch.setattr(_engine, "RESEND_BASE", 1.0)
    attempts = {"offer": 0}

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.file.HasField("offer"):
            attempts["offer"] += 1
            raise broker_refusal(local_pb2.ERROR_CODE_PEER_UNREACHABLE, "down")
        return local_pb2.SendResponse()

    policy = make_policy(tmp_path, offer_lifetime=Duration(seconds=3))
    async with harness(tmp_path, policy=policy, send_handler=send) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await advance_until(
            clock,
            lambda: h.sender.transfers().outgoing[0].state is TransferState.EXPIRED,
        )
        await h.sender.wait_settled()
        assert h.sender.transfers().outgoing[0].state is TransferState.EXPIRED


async def test_content_that_cannot_be_sent_fails_the_sender(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    monkeypatch.setattr(_engine, "RESEND_BASE", 1.0)
    attempts = {"content": 0}

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.file.HasField("content"):
            attempts["content"] += 1
            raise broker_refusal(local_pb2.ERROR_CODE_PEER_UNREACHABLE, "down")
        return local_pb2.SendResponse()

    policy = make_policy(tmp_path, resume_window=Duration(seconds=3))
    async with harness(tmp_path, policy=policy, send_handler=send) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.sender.wait_settled()
        offer_id = h.sender.transfers().outgoing[0].offer_id
        accept = local_pb2.FileMessage(
            offer_id=offer_id, accept=local_pb2.FileAccept(token=b"t" * 32)
        )
        request = local_pb2.SendRequest(
            agent_id=RECEIVER_ID, to_address=SENDER_ADDR, file=accept
        )
        answer = await h.sender.handle_delivery(h.delivery(request))
        await answer()
        await advance_until(
            clock,
            lambda: h.sender.transfers().outgoing[0].state is TransferState.FAILED,
        )
        await h.sender.wait_settled()
        outgoing = h.sender.transfers().outgoing[0]
        assert outgoing.state is TransferState.FAILED
        assert outgoing.reason == "connection_lost"


async def test_a_changed_source_fails_before_content(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"hello")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.sender.wait_settled()
        offer_id = h.sender.transfers().outgoing[0].offer_id
        path.write_bytes(b"HELLO")
        accept = local_pb2.FileMessage(
            offer_id=offer_id, accept=local_pb2.FileAccept(token=b"t" * 32)
        )
        request = local_pb2.SendRequest(
            agent_id=RECEIVER_ID, to_address=SENDER_ADDR, file=accept
        )
        answer = await h.sender.handle_delivery(h.delivery(request))
        await answer()
        outgoing = h.sender.transfers().outgoing[0]
        assert outgoing.state is TransferState.FAILED
        assert outgoing.reason == "source_changed"


async def test_close_declines_incoming_offers(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        await h.receiver.close()
        declines = [
            request
            for request in h.history
            if request.file.HasField("decline")
            and request.file.decline.reason == "receiver_gone"
        ]
        assert declines


async def test_a_result_for_an_unknown_offer_is_ignored(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        result = local_pb2.FileResult(outcome="completed", reason="")
        request = local_pb2.SendRequest(
            agent_id=RECEIVER_ID,
            to_address=SENDER_ADDR,
            file=local_pb2.FileMessage(offer_id=str(uuid.uuid4()), result=result),
        )
        answer = await h.sender.handle_delivery(h.delivery(request))
        await answer()
        assert h.sender.transfers().outgoing == []


async def test_an_invalid_result_is_ignored(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.sender.transfers().outgoing[0].offer_id
        bad = local_pb2.FileResult(outcome="completed", reason="not allowed")
        request = local_pb2.SendRequest(
            agent_id=RECEIVER_ID,
            to_address=SENDER_ADDR,
            file=local_pb2.FileMessage(offer_id=offer_id, result=bad),
        )
        answer = await h.sender.handle_delivery(h.delivery(request))
        await answer()
        assert h.sender.transfers().outgoing[0].state is TransferState.OFFERED


async def test_accept_file_reports_a_quota_short(tmp_path: Path) -> None:
    policy = make_policy(tmp_path, receive_quota_mib=1)
    async with harness(tmp_path, policy=policy) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        received = tmp_path / "received"
        received.mkdir(mode=0o700)
        received.chmod(0o700)
        (received / "filler.bin").write_bytes(b"x" * (2 * 1024 * 1024))
        with pytest.raises(QuotaExceededError):
            await h.receiver.accept_file(offer_id)


async def test_a_finished_transfer_refuses_cancel_and_decline(
    tmp_path: Path,
) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"hello")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.accept_file(offer_id)
        await h.settle()
        with pytest.raises(InvalidArgumentError):
            await h.sender.cancel_transfer(offer_id)
        with pytest.raises(InvalidArgumentError):
            await h.receiver.decline_file(offer_id)


async def test_a_duplicate_offer_is_declined(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.sender.wait_settled()
        offer_request = h.history[-1]
        first = await h.receiver.handle_delivery(h.delivery(offer_request))
        await first()
        second = await h.receiver.handle_delivery(h.delivery(offer_request))
        await second()
        declines = [
            request for request in h.history if request.file.HasField("decline")
        ]
        assert declines[-1].file.decline.reason == "invalid_argument"
        assert len(h.receiver.transfers().incoming) == 1


async def test_content_for_an_unknown_offer_is_ignored(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        content = local_pb2.FileMessage(
            offer_id=str(uuid.uuid4()),
            content=local_pb2.FileContent(token=b"t" * 32, raw=b"x"),
        )
        request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=content
        )
        answer = await h.receiver.handle_delivery(h.delivery(request))
        await answer()
        assert h.receiver.transfers().incoming == []


async def test_a_report_failure_is_logged_and_changes_nothing(
    tmp_path: Path,
) -> None:
    async def report(
        request: local_pb2.FileEventRequest,
    ) -> local_pb2.FileEventResponse:
        raise GRPCError(Status.INTERNAL, "no audit")

    async with harness(tmp_path, report_handler=report) as h:
        path = write_file(tmp_path, "report.txt", b"hello")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.accept_file(offer_id)
        content = local_pb2.FileMessage(
            offer_id=offer_id,
            content=local_pb2.FileContent(
                token=b"\x00" * 32, raw=b"hello", name="x", media_type="text/plain"
            ),
        )
        request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=content
        )
        answer = await h.receiver.handle_delivery(h.delivery(request))
        await answer()
        assert h.receiver.transfers().incoming[0].state is TransferState.FAILED


async def test_send_file_times_out_during_the_policy_call(
    tmp_path: Path,
) -> None:
    async def policy(
        request: local_pb2.FilePolicyRequest,
    ) -> local_pb2.FilePolicy:
        if request.agent_id == SENDER_ID:
            await asyncio.sleep(1.0)
        return make_policy(tmp_path)

    async with harness(tmp_path, policy_handler=policy) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        with pytest.raises(TimeoutError) as raised:
            await h.sender.send_file(RECEIVER_ADDR, str(path), timeout=0.05)
        # The caller's deadline is the context error Go returns, not the
        # send-not-made text used when nothing was ever written.
        assert str(raised.value)
        assert "send was not made" not in str(raised.value)


# -- decisions, races and endings -------------------------------------------


def part_files(directory: str) -> list[str]:
    try:
        names = os.listdir(directory)
    except FileNotFoundError:
        return []
    return [name for name in names if name.startswith(".peers-part-")]


def fd_targets() -> set[str]:
    targets: set[str] = set()
    try:
        names = os.listdir("/proc/self/fd")
    except OSError:
        return targets
    for name in names:
        try:
            targets.add(os.readlink(f"/proc/self/fd/{name}"))
        except OSError:
            pass
    return targets


async def offer_and_accept(h: Harness) -> str:
    """Send a five-byte file, deliver its offer and accept it on the receiver."""
    path = write_file(h_path(h), "report.txt", b"hello")
    await h.sender.send_file(RECEIVER_ADDR, str(path))
    await h.sender.wait_settled()
    await h.deliver(h.sent.pop(0))
    offer_id = h.receiver.transfers().incoming[0].offer_id
    await h.receiver.accept_file(offer_id)
    return offer_id


def h_path(h: Harness) -> Path:
    return Path(h.sender._work_dir)


async def test_concurrent_accepts_take_one_decision(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        results = await asyncio.gather(
            h.receiver.accept_file(offer_id),
            h.receiver.accept_file(offer_id),
            return_exceptions=True,
        )
        assert sum(isinstance(result, str) for result in results) == 1
        assert sum(isinstance(result, InvalidArgumentError) for result in results) == 1
        accepts = [r for r in h.history if r.file.HasField("accept")]
        assert len(accepts) == 1
        assert len(part_files(str(tmp_path / "received"))) == 1


async def test_accept_racing_decline_sends_one_decision(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        results = await asyncio.gather(
            h.receiver.accept_file(offer_id),
            h.receiver.decline_file(offer_id),
            return_exceptions=True,
        )
        accepts = [r for r in h.history if r.file.HasField("accept")]
        declines = [r for r in h.history if r.file.HasField("decline")]
        assert len(accepts) + len(declines) == 1
        assert sum(isinstance(result, InvalidArgumentError) for result in results) == 1


async def test_accept_reports_a_no_write_hit_and_keeps_the_offer(
    tmp_path: Path,
) -> None:
    received = tmp_path / "received"
    received.mkdir(mode=0o700)
    received.chmod(0o700)
    calls = {"receiver": 0}

    async def policy(
        request: local_pb2.FilePolicyRequest,
    ) -> local_pb2.FilePolicy:
        if request.agent_id != RECEIVER_ID:
            return make_policy(tmp_path)
        calls["receiver"] += 1
        if calls["receiver"] == 1:
            return make_policy(tmp_path)
        return make_policy(tmp_path, no_write_dirs=[str(received)])

    async with harness(tmp_path, policy_handler=policy) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        with pytest.raises(InvalidArgumentError) as raised:
            await h.receiver.accept_file(offer_id)
        assert "cannot be used" in raised.value.message
        assert [event.kind for event in h.audits] == [
            local_pb2.AUDIT_EVENT_KIND_FILE_WRITE_REFUSED
        ]
        assert h.receiver.transfers().incoming[0].state is TransferState.OFFERED
        assert part_files(str(received)) == []
        if sys.platform == "linux":
            assert not any(target == str(received) for target in fd_targets())


async def test_the_first_send_carries_the_callers_deadline(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.accept_file(offer_id, timeout=5)
        call = next(
            call
            for call in h.fake.calls
            if call.method == "Send" and call.request.file.HasField("accept")
        )
        assert call.timeout is not None
        assert 0 < call.timeout <= 5

        second = write_file(tmp_path, "other.txt", b"more")
        await h.sender.send_file(RECEIVER_ADDR, str(second))
        await h.settle()
        other_id = h.receiver.transfers().incoming[-1].offer_id
        await h.receiver.decline_file(other_id, note="no", timeout=5)
        call = next(
            call
            for call in h.fake.calls
            if call.method == "Send"
            and call.request.file.HasField("decline")
            and call.request.file.offer_id == other_id
        )
        assert call.timeout is not None
        assert 0 < call.timeout <= 5

        outgoing = next(
            entry.offer_id
            for entry in h.sender.transfers().outgoing
            if entry.state is TransferState.OFFERED
        )
        await h.sender.cancel_transfer(outgoing, timeout=5)
        call = next(
            call
            for call in h.fake.calls
            if call.method == "Send"
            and call.request.file.HasField("result")
            and call.request.file.offer_id == outgoing
            and call.request.file.result.outcome == "cancelled"
        )
        assert call.timeout is not None
        assert 0 < call.timeout <= 5


async def test_a_decline_resend_keeps_its_id_and_message(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    monkeypatch.setattr(_engine, "RESEND_BASE", 1.0)
    attempts: list[tuple[str, bytes]] = []

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.file.HasField("decline"):
            attempts.append((request.message_id, request.file.SerializeToString()))
            if len(attempts) < 3:
                raise broker_refusal(local_pb2.ERROR_CODE_PEER_UNREACHABLE, "down")
        return local_pb2.SendResponse()

    async with harness(tmp_path, send_handler=send) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.decline_file(offer_id, note="no")
        await advance_until(clock, lambda: len(attempts) >= 3)
        await h.receiver.wait_settled()
        assert len(attempts) == 3
        assert len({message_id for message_id, _ in attempts}) == 1
        assert len({body for _, body in attempts}) == 1
        assert h.receiver.transfers().incoming[0].state is TransferState.DECLINED


async def test_a_result_resend_keeps_its_id_and_message(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    monkeypatch.setattr(_engine, "RESEND_BASE", 1.0)
    attempts: list[tuple[str, bytes]] = []

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.file.HasField("result"):
            attempts.append((request.message_id, request.file.SerializeToString()))
            if len(attempts) < 3:
                raise broker_refusal(local_pb2.ERROR_CODE_PEER_UNREACHABLE, "down")
        return local_pb2.SendResponse()

    async with harness(tmp_path, send_handler=send) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.sender.transfers().outgoing[0].offer_id
        await h.sender.cancel_transfer(offer_id)
        await advance_until(clock, lambda: len(attempts) >= 3)
        await h.sender.wait_settled()
        assert len(attempts) == 3
        assert len({message_id for message_id, _ in attempts}) == 1
        assert len({body for _, body in attempts}) == 1
        assert h.sender.transfers().outgoing[0].state is TransferState.CANCELLED


async def test_a_failed_transfer_leaves_no_part_file(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        offer_id = await offer_and_accept(h)
        accept = next(r for r in h.history if r.file.HasField("accept"))
        token = bytes(accept.file.accept.token)
        content = local_pb2.FileMessage(
            offer_id=offer_id,
            content=local_pb2.FileContent(
                token=token, raw=b"HELLO", name="report.txt", media_type="text/plain"
            ),
        )
        request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=content
        )
        answer = await h.receiver.handle_delivery(h.delivery(request))
        await answer()
        assert h.receiver.transfers().incoming[0].state is TransferState.FAILED
        assert part_files(str(tmp_path / "received")) == []


async def test_a_receive_token_expiry_leaves_no_part_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    receiver_policy = make_policy(tmp_path, resume_window=Duration(nanos=50_000_000))
    async with harness(tmp_path, receiver_policy=receiver_policy) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.accept_file(offer_id)
        assert len(part_files(str(tmp_path / "received"))) == 1
        await pump()
        clock.advance(0.06)
        await pump()
        await h.receiver.wait_settled()
        assert h.receiver.transfers().incoming[0].state is TransferState.EXPIRED
        assert part_files(str(tmp_path / "received")) == []


async def test_close_leaves_no_part_file(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        await offer_and_accept(h)
        assert len(part_files(str(tmp_path / "received"))) == 1
        await h.receiver.close()
        assert part_files(str(tmp_path / "received")) == []


async def test_the_receivers_pending_offer_expiry_sends_one_decline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    receiver_policy = make_policy(tmp_path, offer_lifetime=Duration(nanos=50_000_000))
    async with harness(tmp_path, receiver_policy=receiver_policy) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        before = len([r for r in h.history if r.file.HasField("decline")])
        await pump()
        clock.advance(0.06)
        await until(lambda: bool(h.sent))
        await h.receiver.wait_settled()
        declines = [r for r in h.history if r.file.HasField("decline")]
        assert len(declines) - before == 1
        assert declines[-1].file.decline.reason == "expired"
        assert h.receiver.transfers().incoming[0].state is TransferState.EXPIRED


async def test_the_senders_pending_offer_expiry_sends_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    sender_policy = make_policy(tmp_path, offer_lifetime=Duration(nanos=50_000_000))
    async with harness(tmp_path, policy=sender_policy) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.sender.wait_settled()
        sent_before = len(h.history)
        await pump()
        clock.advance(0.06)
        await pump()
        await h.sender.wait_settled()
        assert h.sender.transfers().outgoing[0].state is TransferState.EXPIRED
        assert len(h.history) == sent_before
        assert not [
            r
            for r in h.history
            if r.file.HasField("decline") or r.file.HasField("result")
        ]


async def test_an_accept_during_an_offer_resend_completes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    install_clock(monkeypatch)
    monkeypatch.setattr(_engine, "RESEND_BASE", 1.0)
    holder: dict[str, Harness] = {}
    offers = {"count": 0}

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        h = holder["h"]
        if request.file.HasField("offer"):
            offers["count"] += 1
            if offers["count"] == 1:
                # The first send reports delivery_unknown, but the offer arrived.
                await h.deliver(request)
                raise broker_refusal(local_pb2.ERROR_CODE_DELIVERY_UNKNOWN, "unknown")
            return local_pb2.SendResponse()
        await h.deliver(request)
        return local_pb2.SendResponse()

    async with harness(tmp_path, send_handler=send) as h:
        holder["h"] = h
        path = write_file(tmp_path, "report.txt", b"hello")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await pump()
        assert offers["count"] == 1
        assert h.sender.transfers().outgoing[0].state is TransferState.OFFERED
        offer_id = h.receiver.transfers().incoming[0].offer_id
        # The resend is asleep on the injected clock; the accept arrives first.
        await h.receiver.accept_file(offer_id)
        await pump()
        assert h.sender.transfers().outgoing[0].state is TransferState.COMPLETED
        assert h.receiver.transfers().incoming[0].state is TransferState.COMPLETED


async def test_an_accepted_inline_send_times_out_without_a_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    sender_policy = make_policy(tmp_path, resume_window=Duration(nanos=50_000_000))
    async with harness(tmp_path, policy=sender_policy) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.accept_file(offer_id)
        await h.deliver(h.sent.pop(0))  # the accept; the sender sends content
        # The content is never delivered, so no result comes back.
        await pump()
        clock.advance(0.06)
        await pump()
        await h.sender.wait_settled()
        outgoing = h.sender.transfers().outgoing[0]
        assert outgoing.state is TransferState.FAILED
        assert outgoing.reason == "connection_lost"


async def test_a_result_failure_does_not_overwrite_completion(tmp_path: Path) -> None:
    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.file.HasField("result"):
            raise broker_refusal(local_pb2.ERROR_CODE_INVALID_ARGUMENT, "no")
        return local_pb2.SendResponse()

    async with harness(tmp_path, send_handler=send) as h:
        path = write_file(tmp_path, "report.txt", b"hello")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.sender.wait_settled()
        await h.deliver(h.sent.pop(0))  # the offer
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.accept_file(offer_id)
        await h.deliver(h.sent.pop(0))  # the accept
        await h.deliver(h.sent.pop(0))  # the content; the result is refused
        assert h.receiver.transfers().incoming[0].state is TransferState.COMPLETED


async def test_a_result_failure_does_not_overwrite_cancellation(
    tmp_path: Path,
) -> None:
    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.file.HasField("result"):
            raise broker_refusal(local_pb2.ERROR_CODE_INVALID_ARGUMENT, "no")
        return local_pb2.SendResponse()

    async with harness(tmp_path, send_handler=send) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.sender.transfers().outgoing[0].offer_id
        await h.sender.cancel_transfer(offer_id)
        assert h.sender.transfers().outgoing[0].state is TransferState.CANCELLED


async def test_content_after_completion_with_the_same_token_but_other_bytes(
    tmp_path: Path,
) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"hello")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.accept_file(offer_id)
        await h.settle()
        assert h.receiver.transfers().incoming[0].state is TransferState.COMPLETED
        accept = next(r for r in h.history if r.file.HasField("accept"))
        token = bytes(accept.file.accept.token)
        audits_before = len(h.audits)
        content = local_pb2.FileMessage(
            offer_id=offer_id,
            content=local_pb2.FileContent(
                token=token, raw=b"HELLO", name="report.txt", media_type="text/plain"
            ),
        )
        request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=content
        )
        answer = await h.receiver.handle_delivery(h.delivery(request))
        await answer()
        assert h.receiver.transfers().incoming[0].state is TransferState.COMPLETED
        assert len(h.audits) == audits_before
        result = [r for r in h.history if r.file.HasField("result")][-1]
        assert result.file.result.outcome == "failed"
        assert result.file.result.reason == "token_rejected"


async def test_content_with_a_wrong_token_after_completion_reports_nothing(
    tmp_path: Path,
) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"hello")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.accept_file(offer_id)
        await h.settle()
        audits_before = len(h.audits)
        content = local_pb2.FileMessage(
            offer_id=offer_id,
            content=local_pb2.FileContent(
                token=b"\x00" * 32,
                raw=b"hello",
                name="report.txt",
                media_type="text/plain",
            ),
        )
        request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=content
        )
        answer = await h.receiver.handle_delivery(h.delivery(request))
        await answer()
        assert h.receiver.transfers().incoming[0].state is TransferState.COMPLETED
        assert len(h.audits) == audits_before


async def test_a_source_change_after_the_accept_tells_the_receiver(
    tmp_path: Path,
) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"hello")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.sender.wait_settled()
        await h.deliver(h.sent.pop(0))  # the offer
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.accept_file(offer_id)
        assert len(part_files(str(tmp_path / "received"))) == 1
        path.write_bytes(b"HELLO")
        await h.deliver(h.sent.pop(0))  # the accept; the sender finds a change
        result = h.sent.pop(0)
        assert result.file.result.outcome == "failed"
        assert result.file.result.reason == "source_changed"
        await h.deliver(result)
        incoming = h.receiver.transfers().incoming[0]
        assert incoming.state is TransferState.FAILED
        assert incoming.reason == "source_changed"
        assert part_files(str(tmp_path / "received")) == []


async def test_a_write_failure_at_accept_is_the_receiving_directory_text(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(directory: object, reservation: object) -> object:
        raise _part.WriteFailed("the disk said no")

    monkeypatch.setattr(_part, "create_part", fail)
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        with pytest.raises(InvalidArgumentError) as raised:
            await h.receiver.accept_file(offer_id)
        assert "cannot be used: the disk said no" in raised.value.message
        assert h.receiver.transfers().incoming[0].state is TransferState.OFFERED


@pytest.mark.skipif(sys.platform != "linux", reason="reads /proc/self/fd")
async def test_the_source_descriptor_closes_on_completion(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"hello")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        assert str(path) in fd_targets()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.accept_file(offer_id)
        await h.settle()
        assert h.sender.transfers().outgoing[0].state is TransferState.COMPLETED
        assert str(path) not in fd_targets()


@pytest.mark.skipif(sys.platform != "linux", reason="reads /proc/self/fd")
async def test_the_source_descriptor_closes_on_expiry_and_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    sender_policy = make_policy(tmp_path, offer_lifetime=Duration(nanos=50_000_000))
    async with harness(tmp_path, policy=sender_policy) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.sender.wait_settled()
        assert str(path) in fd_targets()
        await pump()
        clock.advance(0.06)
        await pump()
        await h.sender.wait_settled()
        assert h.sender.transfers().outgoing[0].state is TransferState.EXPIRED
        assert str(path) not in fd_targets()

    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.sender.wait_settled()
        assert str(path) in fd_targets()
        await h.sender.close()
        assert str(path) not in fd_targets()


async def test_exactly_the_inline_limit_sends(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "max.bin", b"x" * 750_000)
        offer = await h.sender.send_file(RECEIVER_ADDR, str(path))
        assert offer.size == 750_000
        assert offer.delivery == "inline"
        await h.sender.wait_settled()
        assert h.sender.transfers().outgoing[0].state is TransferState.OFFERED


async def test_an_offer_with_a_non_uuid_id_gets_no_answer(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        message = local_pb2.FileMessage(offer_id="not-a-uuid", offer=valid_offer())
        request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=message
        )
        answer = await h.receiver.handle_delivery(h.delivery(request))
        await answer()
        assert h.history == []
        assert h.receiver.transfers().incoming == []


async def test_the_policy_is_checked_before_the_sender(tmp_path: Path) -> None:
    async def policy(
        request: local_pb2.FilePolicyRequest,
    ) -> local_pb2.FilePolicy:
        if request.agent_id == RECEIVER_ID:
            raise GRPCError(Status.UNAVAILABLE, "no policy")
        return make_policy(tmp_path)

    async with harness(tmp_path, policy_handler=policy) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.sender.wait_settled()
        answer = await h.receiver.handle_delivery(
            h.delivery(h.sent.pop(0), sender_allowed=False)
        )
        await answer()
        decline = [r for r in h.history if r.file.HasField("decline")][-1]
        assert decline.file.decline.reason == "policy_unavailable"
        assert h.kinds(h.receiver_events) == [FileEventKind.DECLINED]


async def test_the_sender_filter_is_checked_before_the_quota(tmp_path: Path) -> None:
    received = tmp_path / "received"
    received.mkdir(mode=0o700)
    received.chmod(0o700)
    (received / "filler.bin").write_bytes(b"x" * (2 * 1024 * 1024))
    async with harness(
        tmp_path, policy=make_policy(tmp_path, receive_quota_mib=1)
    ) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.sender.wait_settled()
        answer = await h.receiver.handle_delivery(
            h.delivery(h.sent.pop(0), sender_allowed=False)
        )
        await answer()
        decline = [r for r in h.history if r.file.HasField("decline")][-1]
        assert decline.file.decline.reason == "sender_not_allowed"
        assert h.receiver_events == []


async def test_a_definitely_refused_decline_expires(tmp_path: Path) -> None:
    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.file.HasField("decline"):
            raise broker_refusal(local_pb2.ERROR_CODE_INVALID_ARGUMENT, "no")
        return local_pb2.SendResponse()

    async with harness(tmp_path, send_handler=send) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.decline_file(offer_id, note="no")
        incoming = h.receiver.transfers().incoming[0]
        assert incoming.state is TransferState.EXPIRED
        assert incoming.reason == "expired"


async def test_the_senders_warning_follows_the_local_reason(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.sender.transfers().outgoing[0].offer_id
        # The receiver's result claims no security warning, but its reason is a
        # security reason, and the sender's warning comes from its own reason.
        result = local_pb2.FileResult(
            outcome="failed", reason="token_rejected", security_warning=False
        )
        request = local_pb2.SendRequest(
            agent_id=RECEIVER_ID,
            to_address=SENDER_ADDR,
            file=local_pb2.FileMessage(offer_id=offer_id, result=result),
        )
        answer = await h.sender.handle_delivery(h.delivery(request))
        await answer()
        outgoing = h.sender.transfers().outgoing[0]
        assert outgoing.state is TransferState.FAILED
        assert outgoing.reason == "token_rejected"
        assert outgoing.security_warning is True


# -- deadlines, cancelled workers and result routing ------------------------


async def test_an_accept_send_timeout_keeps_the_transfer_accepted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    monkeypatch.setattr(_engine, "RESEND_BASE", 1.0)
    accept_ids: list[str] = []

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.file.HasField("accept"):
            accept_ids.append(request.message_id)
            if len(accept_ids) == 1:
                # The request was written and its deadline passed: uncertain.
                raise GRPCError(Status.DEADLINE_EXCEEDED, "late")
        return local_pb2.SendResponse()

    async with harness(tmp_path, send_handler=send) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        directory = await h.receiver.accept_file(offer_id)
        assert directory == str(tmp_path / "received")
        assert len(accept_ids) == 1
        assert h.receiver.transfers().incoming[0].state is TransferState.ACCEPTED
        await pump()  # let the resend task register its sleep
        clock.advance(1.0)
        await pump()
        await h.receiver.wait_settled()
        incoming = h.receiver.transfers().incoming[0]
        assert incoming.state is TransferState.ACCEPTED
        assert len(part_files(str(tmp_path / "received"))) == 1
        assert len(accept_ids) == 2
        assert len(set(accept_ids)) == 1


async def test_a_zero_timeout_commits_no_state(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        with pytest.raises(TimeoutError):
            await h.receiver.accept_file(offer_id, timeout=0)
        incoming = h.receiver.transfers().incoming[0]
        assert incoming.state is TransferState.OFFERED
        assert part_files(str(tmp_path / "received")) == []
        with pytest.raises(TimeoutError):
            await h.receiver.decline_file(offer_id, timeout=0)
        assert h.receiver.transfers().incoming[0].state is TransferState.OFFERED
        with pytest.raises(TimeoutError):
            await h.sender.cancel_transfer(
                h.sender.transfers().outgoing[0].offer_id, timeout=0
            )
        assert h.sender.transfers().outgoing[0].state is TransferState.OFFERED


@pytest.mark.skipif(sys.platform != "linux", reason="reads /proc/self/fd")
async def test_a_decline_closes_the_senders_source(tmp_path: Path) -> None:
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.sender.wait_settled()
        await h.deliver(h.sent.pop(0))  # the offer
        offer_id = h.receiver.transfers().incoming[0].offer_id
        assert str(path) in fd_targets()
        await h.receiver.decline_file(offer_id, note="no")
        await h.deliver(h.sent.pop(0))  # the decline
        assert h.sender.transfers().outgoing[0].state is TransferState.DECLINED
        assert str(path) not in fd_targets()


async def test_a_cancel_during_part_deletion_reports_no_security_event(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = threading.Event()
    release = threading.Event()
    original = _part.Part.abort

    def blocked(self: _part.Part) -> None:
        entered.set()
        release.wait(2)
        original(self)

    monkeypatch.setattr(_part.Part, "abort", blocked)
    async with harness(tmp_path) as h:
        offer_id = await offer_and_accept(h)
        accept = next(r for r in h.history if r.file.HasField("accept"))
        token = bytes(accept.file.accept.token)
        content = local_pb2.FileMessage(
            offer_id=offer_id,
            content=local_pb2.FileContent(
                token=token, raw=b"hello", name="report.txt", media_type="text/plain"
            ),
        )
        request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=content
        )
        cancel_task = asyncio.create_task(h.receiver.cancel_transfer(offer_id))
        await asyncio.to_thread(entered.wait, 2)
        assert entered.is_set()
        answer = await h.receiver.handle_delivery(h.delivery(request))
        await answer()
        release.set()
        await cancel_task
        terminal = [
            kind
            for kind, _transfer in h.receiver_events
            if kind
            in (
                FileEventKind.COMPLETED,
                FileEventKind.FAILED,
                FileEventKind.DECLINED,
                FileEventKind.CANCELLED,
                FileEventKind.EXPIRED,
            )
        ]
        assert terminal == [FileEventKind.CANCELLED]
        assert h.audits == []
        results = [r for r in h.history if r.file.HasField("result")]
        assert len(results) == 1
        assert results[0].file.result.outcome == "cancelled"
        assert not [
            r
            for r in h.sent
            if r.file.HasField("result") and r.file.result.outcome == "failed"
        ]


async def test_a_cancelled_decline_releases_the_offer(tmp_path: Path) -> None:
    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.file.HasField("decline"):
            await asyncio.sleep(1)
        return local_pb2.SendResponse()

    async with harness(tmp_path, send_handler=send) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(h.receiver.decline_file(offer_id), timeout=0.05)
        assert h.receiver.transfers().incoming[0].state is TransferState.OFFERED
        assert h.receiver._transfers[offer_id].pending_decision == ""
        await h.receiver.accept_file(offer_id)
        assert h.receiver.transfers().incoming[0].state is TransferState.ACCEPTED


async def test_a_failed_accept_after_the_offer_lifetime_expires_the_offer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    received = tmp_path / "received"
    received.mkdir(mode=0o700)
    received.chmod(0o700)
    calls = {"receiver": 0}

    async def policy(
        request: local_pb2.FilePolicyRequest,
    ) -> local_pb2.FilePolicy:
        if request.agent_id != RECEIVER_ID:
            return make_policy(tmp_path)
        calls["receiver"] += 1
        if calls["receiver"] == 1:
            return make_policy(tmp_path, offer_lifetime=Duration(nanos=100_000_000))
        await _engine._sleep(0.15)
        return make_policy(tmp_path, no_write_dirs=[str(received)])

    async with harness(tmp_path, policy_handler=policy) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        accept_task = asyncio.create_task(h.receiver.accept_file(offer_id))
        await pump(20)
        # The offer's timer fires while the accept is pending and is skipped.
        clock.advance(0.1)
        await pump()
        # The decision now fails; the offer's own deadline has passed.
        clock.advance(0.05)
        await pump()
        with pytest.raises(InvalidArgumentError):
            await accept_task
        await h.receiver.wait_settled()
        assert h.receiver.transfers().incoming[0].state is TransferState.EXPIRED


async def test_accept_preparation_past_the_deadline_commits_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    entered = threading.Event()
    release = threading.Event()
    original = _part.create_part

    def blocked(directory: Any, reservation: Any) -> Any:
        entered.set()
        release.wait(2)
        return original(directory, reservation)

    monkeypatch.setattr(_part, "create_part", blocked)
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        task = asyncio.create_task(h.receiver.accept_file(offer_id, timeout=1.0))
        await asyncio.to_thread(entered.wait, 2)
        clock.advance(2.0)
        release.set()
        with pytest.raises(TimeoutError):
            await task
        assert h.receiver.transfers().incoming[0].state is TransferState.OFFERED
        assert part_files(str(tmp_path / "received")) == []
        if sys.platform == "linux":
            assert not any(
                target == str(tmp_path / "received") for target in fd_targets()
            )


async def test_a_cancelled_decline_leaves_the_offer_to_expire(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    block = asyncio.Event()

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.file.HasField("decline"):
            await block.wait()
        return local_pb2.SendResponse()

    receiver_policy = make_policy(tmp_path, offer_lifetime=Duration(nanos=50_000_000))
    async with harness(
        tmp_path, receiver_policy=receiver_policy, send_handler=send
    ) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        task = asyncio.create_task(h.receiver.decline_file(offer_id))
        await pump(20)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert h.receiver.transfers().incoming[0].state is TransferState.OFFERED
        await pump()
        clock.advance(0.06)
        await pump()
        await h.receiver.wait_settled()
        assert h.receiver.transfers().incoming[0].state is TransferState.EXPIRED


async def test_a_resend_stops_at_the_offers_own_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    monkeypatch.setattr(_engine, "RESEND_BASE", 0.01)
    attempts = {"decline": 0}

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.file.HasField("decline"):
            attempts["decline"] += 1
            raise broker_refusal(local_pb2.ERROR_CODE_PEER_UNREACHABLE, "down")
        return local_pb2.SendResponse()

    # The offer's own deadline is the sender's 50 ms, well below the receiver's
    # 10 s lifetime; the resend must stop at the former.
    sender_policy = make_policy(tmp_path, offer_lifetime=Duration(nanos=50_000_000))
    receiver_policy = make_policy(tmp_path, offer_lifetime=Duration(seconds=10))
    async with harness(
        tmp_path,
        policy=sender_policy,
        receiver_policy=receiver_policy,
        send_handler=send,
    ) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        await h.receiver.decline_file(offer_id, note="no")
        await pump()
        clock.advance(0.06)
        await pump(200)
        await h.receiver.wait_settled()
        assert h.receiver.transfers().incoming[0].state is TransferState.EXPIRED
        stopped = attempts["decline"]
        await pump()
        clock.advance(1.0)
        await pump(100)
        assert attempts["decline"] == stopped


async def test_the_sender_stops_resending_content_after_the_transfer_ends(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    monkeypatch.setattr(_engine, "RESEND_BASE", 1.0)
    content_sends = {"count": 0}

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.file.HasField("content"):
            content_sends["count"] += 1
            raise broker_refusal(local_pb2.ERROR_CODE_PEER_UNREACHABLE, "down")
        return local_pb2.SendResponse()

    async with harness(tmp_path, send_handler=send) as h:
        path = write_file(tmp_path, "report.txt", b"hello")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.sender.transfers().outgoing[0].offer_id
        accept = local_pb2.FileMessage(
            offer_id=offer_id, accept=local_pb2.FileAccept(token=b"t" * 32)
        )
        request = local_pb2.SendRequest(
            agent_id=RECEIVER_ID, to_address=SENDER_ADDR, file=accept
        )
        answer = await h.sender.handle_delivery(h.delivery(request))
        await answer()
        assert content_sends["count"] == 1
        result = local_pb2.FileMessage(
            offer_id=offer_id,
            result=local_pb2.FileResult(outcome="failed", reason="connection_lost"),
        )
        request = local_pb2.SendRequest(
            agent_id=RECEIVER_ID, to_address=SENDER_ADDR, file=result
        )
        answer = await h.sender.handle_delivery(h.delivery(request))
        await answer()
        assert h.sender.transfers().outgoing[0].state is TransferState.FAILED
        await pump()
        clock.advance(1.0)
        await pump(200)
        await h.sender.wait_settled()
        assert content_sends["count"] == 1


async def test_two_contents_do_not_write_the_part_at_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = threading.Event()
    release = threading.Event()
    active = {"now": 0, "max": 0}
    original = _part.Part.write_at

    def blocked(self: _part.Part, offset: int, data: bytes) -> None:
        active["now"] += 1
        active["max"] = max(active["max"], active["now"])
        entered.set()
        release.wait(2)
        try:
            original(self, offset, data)
        finally:
            active["now"] -= 1

    monkeypatch.setattr(_part.Part, "write_at", blocked)
    async with harness(tmp_path) as h:
        offer_id = await offer_and_accept(h)
        accept = next(r for r in h.history if r.file.HasField("accept"))
        token = bytes(accept.file.accept.token)

        def request() -> local_pb2.SendRequest:
            message = local_pb2.FileMessage(
                offer_id=offer_id,
                content=local_pb2.FileContent(
                    token=token,
                    raw=b"hello",
                    name="report.txt",
                    media_type="text/plain",
                ),
            )
            return local_pb2.SendRequest(
                agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=message
            )

        async def deliver() -> None:
            answer = await h.receiver.handle_delivery(h.delivery(request()))
            await answer()

        first = asyncio.create_task(deliver())
        await asyncio.to_thread(entered.wait, 2)
        second = asyncio.create_task(deliver())
        await pump(20)
        release.set()
        await asyncio.gather(first, second)
        assert active["max"] == 1
        assert h.receiver.transfers().incoming[0].state is TransferState.COMPLETED


async def test_a_cancel_after_publication_begins_completes(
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
        offer_id = await offer_and_accept(h)
        accept = next(r for r in h.history if r.file.HasField("accept"))
        token = bytes(accept.file.accept.token)
        content = local_pb2.FileMessage(
            offer_id=offer_id,
            content=local_pb2.FileContent(
                token=token, raw=b"hello", name="report.txt", media_type="text/plain"
            ),
        )
        request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=content
        )

        async def deliver() -> None:
            answer = await h.receiver.handle_delivery(h.delivery(request))
            await answer()

        task = asyncio.create_task(deliver())
        await asyncio.to_thread(entered.wait, 2)
        await h.receiver.cancel_transfer(offer_id)
        release.set()
        await task
        incoming = h.receiver.transfers().incoming[0]
        assert incoming.state is TransferState.COMPLETED
        terminal = [
            kind
            for kind, _transfer in h.receiver_events
            if kind
            in (
                FileEventKind.COMPLETED,
                FileEventKind.FAILED,
                FileEventKind.DECLINED,
                FileEventKind.CANCELLED,
                FileEventKind.EXPIRED,
                FileEventKind.RECEIVED,
            )
        ]
        assert terminal == [FileEventKind.RECEIVED]


async def test_an_accept_cancelled_after_commit_expires(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    block = asyncio.Event()

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.file.HasField("accept"):
            await block.wait()
        return local_pb2.SendResponse()

    receiver_policy = make_policy(tmp_path, resume_window=Duration(nanos=50_000_000))
    async with harness(
        tmp_path, receiver_policy=receiver_policy, send_handler=send
    ) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        task = asyncio.create_task(h.receiver.accept_file(offer_id))
        await pump()
        assert h.receiver.transfers().incoming[0].state is TransferState.ACCEPTED
        assert len(part_files(str(tmp_path / "received"))) == 1
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        block.set()
        await pump()
        clock.advance(0.06)
        await pump()
        await h.receiver.wait_settled()
        assert h.receiver.transfers().incoming[0].state is TransferState.EXPIRED
        assert part_files(str(tmp_path / "received")) == []


async def test_a_cancel_during_release_closes_the_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = threading.Event()
    release = threading.Event()
    original = _part.Part.abort

    def blocked(self: _part.Part) -> None:
        entered.set()
        release.wait(2)
        original(self)

    monkeypatch.setattr(_part.Part, "abort", blocked)
    async with harness(tmp_path) as h:
        offer_id = await offer_and_accept(h)
        task = asyncio.create_task(h.receiver.cancel_transfer(offer_id))
        await asyncio.to_thread(entered.wait, 2)
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert part_files(str(tmp_path / "received")) == []
        if sys.platform == "linux":
            assert not any(
                target == str(tmp_path / "received") for target in fd_targets()
            )


async def test_an_expiry_during_publication_leaves_the_file_received(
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
    async with harness(tmp_path) as h:
        offer_id = await offer_and_accept(h)
        accept = next(r for r in h.history if r.file.HasField("accept"))
        token = bytes(accept.file.accept.token)
        content = local_pb2.FileMessage(
            offer_id=offer_id,
            content=local_pb2.FileContent(
                token=token, raw=b"hello", name="report.txt", media_type="text/plain"
            ),
        )
        request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=content
        )

        async def deliver() -> None:
            answer = await h.receiver.handle_delivery(h.delivery(request))
            await answer()

        task = asyncio.create_task(deliver())
        await asyncio.to_thread(entered.wait, 2)
        # The transfer timer ends while the file is being published.
        clock.advance(10.0)
        await pump()
        release.set()
        await task
        incoming = h.receiver.transfers().incoming[0]
        assert incoming.state is TransferState.COMPLETED
        terminal = [
            kind
            for kind, _transfer in h.receiver_events
            if kind
            in (
                FileEventKind.COMPLETED,
                FileEventKind.FAILED,
                FileEventKind.DECLINED,
                FileEventKind.CANCELLED,
                FileEventKind.EXPIRED,
                FileEventKind.RECEIVED,
            )
        ]
        assert terminal == [FileEventKind.RECEIVED]


async def test_a_cancel_during_open_receive_dir_leaks_no_descriptor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = threading.Event()
    release = threading.Event()
    original = _recvdir.open_receive_dir
    original_close = _recvdir.ReceiveDir.close
    closes = {"count": 0}

    def counted_close(self: _recvdir.ReceiveDir) -> None:
        closes["count"] += 1
        original_close(self)

    def blocked(policy: Any, *, work_dir: str, create: bool, report: Any) -> object:
        entered.set()
        release.wait(2)
        return original(policy, work_dir=work_dir, create=create, report=report)

    monkeypatch.setattr(_recvdir.ReceiveDir, "close", counted_close)
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        before = closes["count"]
        # Patch only the accept's call, after the offer's own check.
        entered.clear()
        monkeypatch.setattr(_recvdir, "open_receive_dir", blocked)
        task = asyncio.create_task(h.receiver.accept_file(offer_id))
        await asyncio.to_thread(entered.wait, 2)
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert h.receiver.transfers().incoming[0].state is TransferState.OFFERED
        assert closes["count"] > before
        assert part_files(str(tmp_path / "received")) == []
        if sys.platform == "linux":
            assert not any(
                target == str(tmp_path / "received") for target in fd_targets()
            )


async def test_a_cancel_during_reserve_releases_the_reservation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = threading.Event()
    release = threading.Event()
    original = _quota.reserve
    keys: list[tuple[int, int, str]] = []

    def blocked(directory: Any, size: int, policy: Any) -> Any:
        keys.append(_quota.directory_key(directory))
        entered.set()
        release.wait(2)
        return original(directory, size, policy)

    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        # Patch only the accept's call, after the offer's own check.
        entered.clear()
        monkeypatch.setattr(_quota, "reserve", blocked)
        task = asyncio.create_task(h.receiver.accept_file(offer_id))
        await asyncio.to_thread(entered.wait, 2)
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert keys
        assert all(key not in _quota._RESERVATIONS for key in keys)
        if sys.platform == "linux":
            assert not any(
                target == str(tmp_path / "received") for target in fd_targets()
            )


async def test_a_cancel_during_create_part_aborts_the_part(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = threading.Event()
    release = threading.Event()
    original = _part.create_part
    original_abort = _part.Part.abort
    aborts = {"count": 0}

    def blocked(directory: Any, reservation: Any) -> Any:
        entered.set()
        release.wait(2)
        return original(directory, reservation)

    def counted_abort(self: _part.Part) -> None:
        aborts["count"] += 1
        original_abort(self)

    monkeypatch.setattr(_part.Part, "abort", counted_abort)
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        before = aborts["count"]
        # Patch only the accept's call, after the offer's own check.
        entered.clear()
        monkeypatch.setattr(_part, "create_part", blocked)
        task = asyncio.create_task(h.receiver.accept_file(offer_id))
        await asyncio.to_thread(entered.wait, 2)
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert h.receiver.transfers().incoming[0].state is TransferState.OFFERED
        assert aborts["count"] > before
        assert part_files(str(tmp_path / "received")) == []
        if sys.platform == "linux":
            assert not any(
                target == str(tmp_path / "received") for target in fd_targets()
            )


async def test_a_cancel_during_the_offer_check_leaks_no_descriptor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = threading.Event()
    release = threading.Event()
    original = _recvdir.open_receive_dir
    original_close = _recvdir.ReceiveDir.close
    closes = {"count": 0}

    def counted_close(self: _recvdir.ReceiveDir) -> None:
        closes["count"] += 1
        original_close(self)

    def blocked(policy: Any, *, work_dir: str, create: bool, report: Any) -> object:
        entered.set()
        release.wait(2)
        return original(policy, work_dir=work_dir, create=create, report=report)

    monkeypatch.setattr(_recvdir, "open_receive_dir", blocked)
    monkeypatch.setattr(_recvdir.ReceiveDir, "close", counted_close)
    async with harness(tmp_path) as h:
        received = tmp_path / "received"
        received.mkdir(mode=0o700)
        received.chmod(0o700)
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.sender.wait_settled()
        request = h.sent.pop(0)
        before = closes["count"]
        task = asyncio.create_task(h.receiver.handle_delivery(h.delivery(request)))
        await asyncio.to_thread(entered.wait, 2)
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert h.receiver.transfers().incoming == []
        assert closes["count"] > before
        if sys.platform == "linux":
            assert not any(target == str(received) for target in fd_targets())


async def test_a_second_cancel_during_accept_cleanup_releases_everything(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = install_clock(monkeypatch)
    create_entered = threading.Event()
    create_release = threading.Event()
    abort_entered = threading.Event()
    abort_release = threading.Event()
    original_create = _part.create_part
    original_abort = _part.Part.abort

    def blocked_create(directory: Any, reservation: Any) -> Any:
        create_entered.set()
        create_release.wait(2)
        return original_create(directory, reservation)

    def blocked_abort(self: _part.Part) -> None:
        abort_entered.set()
        abort_release.wait(2)
        original_abort(self)

    monkeypatch.setattr(_part, "create_part", blocked_create)
    monkeypatch.setattr(_part.Part, "abort", blocked_abort)
    original_close = _recvdir.ReceiveDir.close
    closes = {"count": 0}

    def counted_close(self: _recvdir.ReceiveDir) -> None:
        closes["count"] += 1
        original_close(self)

    monkeypatch.setattr(_recvdir.ReceiveDir, "close", counted_close)
    async with harness(tmp_path) as h:
        path = write_file(tmp_path, "report.txt", b"data")
        await h.sender.send_file(RECEIVER_ADDR, str(path))
        await h.settle()
        offer_id = h.receiver.transfers().incoming[0].offer_id
        before = closes["count"]
        task = asyncio.create_task(h.receiver.accept_file(offer_id, timeout=1.0))
        await asyncio.to_thread(create_entered.wait, 2)
        clock.advance(2.0)  # the deadline passes while the part is created
        create_release.set()
        await asyncio.to_thread(abort_entered.wait, 2)
        task.cancel()
        task.cancel()
        abort_release.set()
        with pytest.raises((asyncio.CancelledError, TimeoutError)):
            await task
        record = h.receiver._transfers[offer_id]
        assert record.state is TransferState.OFFERED
        assert record.pending_decision == ""
        assert closes["count"] > before
        assert part_files(str(tmp_path / "received")) == []
        # The restored timer lets the pending offer expire.
        await advance_until(
            clock,
            lambda: h.receiver._transfers[offer_id].state is TransferState.EXPIRED,
        )
        if sys.platform == "linux":
            assert not any(
                target == str(tmp_path / "received") for target in fd_targets()
            )


async def test_a_cancelled_finish_finalizes_the_published_file(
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
        offer_id = await offer_and_accept(h)
        accept = next(r for r in h.history if r.file.HasField("accept"))
        token = bytes(accept.file.accept.token)
        content = local_pb2.FileMessage(
            offer_id=offer_id,
            content=local_pb2.FileContent(
                token=token, raw=b"hello", name="report.txt", media_type="text/plain"
            ),
        )
        request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=content
        )

        async def deliver() -> None:
            answer = await h.receiver.handle_delivery(h.delivery(request))
            await answer()

        task = asyncio.create_task(deliver())
        await asyncio.to_thread(entered.wait, 2)
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        await pump()
        incoming = h.receiver.transfers().incoming[0]
        assert incoming.state is TransferState.COMPLETED
        assert incoming.local_path
        assert incoming.ended is not None
        assert FileEventKind.RECEIVED in h.kinds(h.receiver_events)
        completed = [
            r
            for r in h.history
            if r.file.HasField("result") and r.file.result.outcome == "completed"
        ]
        assert completed


async def test_a_result_during_publication_is_ignored(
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
        offer_id = await offer_and_accept(h)
        accept = next(r for r in h.history if r.file.HasField("accept"))
        token = bytes(accept.file.accept.token)
        content = local_pb2.FileMessage(
            offer_id=offer_id,
            content=local_pb2.FileContent(
                token=token, raw=b"hello", name="report.txt", media_type="text/plain"
            ),
        )
        request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=content
        )

        async def deliver() -> None:
            answer = await h.receiver.handle_delivery(h.delivery(request))
            await answer()

        task = asyncio.create_task(deliver())
        await asyncio.to_thread(entered.wait, 2)
        failed = local_pb2.FileMessage(
            offer_id=offer_id,
            result=local_pb2.FileResult(outcome="failed", reason="connection_lost"),
        )
        result_request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=failed
        )
        answer = await h.receiver.handle_delivery(h.delivery(result_request))
        await answer()
        assert h.receiver.transfers().incoming[0].state is TransferState.TRANSFERRING
        release.set()
        await task
        assert h.receiver.transfers().incoming[0].state is TransferState.COMPLETED


async def test_wait_for_cancels_and_awaits_its_work() -> None:
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def inner() -> None:
        started.set()
        try:
            await asyncio.sleep(100)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    task = asyncio.create_task(_engine._wait_for(inner(), 1000))
    await asyncio.wait_for(started.wait(), 2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert cancelled.is_set()


async def test_close_during_publication_leaves_the_file_received(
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
    install_clock(monkeypatch)
    async with harness(tmp_path) as h:
        offer_id = await offer_and_accept(h)
        accept = next(r for r in h.history if r.file.HasField("accept"))
        token = bytes(accept.file.accept.token)
        content = local_pb2.FileMessage(
            offer_id=offer_id,
            content=local_pb2.FileContent(
                token=token, raw=b"hello", name="report.txt", media_type="text/plain"
            ),
        )
        request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=content
        )

        async def deliver() -> None:
            answer = await h.receiver.handle_delivery(h.delivery(request))
            await answer()

        task = asyncio.create_task(deliver())
        await asyncio.to_thread(entered.wait, 2)
        close_task = asyncio.create_task(h.receiver.close())
        await pump(20)
        # The publication finishes within the closing bound.
        release.set()
        await pump(20)
        await close_task
        await task
        incoming = h.receiver.transfers().incoming[0]
        assert incoming.state is TransferState.COMPLETED
        assert incoming.local_path
        assert incoming.ended is not None
        # The sender learns `completed`, not `cancelled`.
        completed = [
            r
            for r in h.history
            if r.file.HasField("result") and r.file.result.outcome == "completed"
        ]
        assert completed
        assert not [
            r
            for r in h.history
            if r.file.HasField("result") and r.file.result.outcome == "cancelled"
        ]
        # No file event is reported after the close.
        assert FileEventKind.RECEIVED not in h.kinds(h.receiver_events)


async def test_a_publication_failure_during_close_finishes_the_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = threading.Event()
    release = threading.Event()

    def blocked(self: _part.Part, sha256: str) -> str:
        entered.set()
        release.wait(2)
        raise _part.ChecksumMismatch("the content's SHA-256 differs from the offer")

    monkeypatch.setattr(_part.Part, "finish", blocked)
    install_clock(monkeypatch)
    async with harness(tmp_path) as h:
        offer_id = await offer_and_accept(h)
        accept = next(r for r in h.history if r.file.HasField("accept"))
        token = bytes(accept.file.accept.token)
        content = local_pb2.FileMessage(
            offer_id=offer_id,
            content=local_pb2.FileContent(
                token=token, raw=b"hello", name="report.txt", media_type="text/plain"
            ),
        )
        request = local_pb2.SendRequest(
            agent_id=SENDER_ID, to_address=RECEIVER_ADDR, file=content
        )

        async def deliver() -> None:
            answer = await h.receiver.handle_delivery(h.delivery(request))
            await answer()

        task = asyncio.create_task(deliver())
        await asyncio.to_thread(entered.wait, 2)
        close_task = asyncio.create_task(h.receiver.close())
        await pump(20)
        release.set()
        # The failed publication sets finished_event, so close returns before
        # the closing bound; the clock is never advanced.
        await until(lambda: close_task.done())
        await close_task
        await task
        incoming = h.receiver.transfers().incoming[0]
        assert incoming.state is TransferState.FAILED
        assert incoming.reason == "checksum_mismatch"


async def test_a_second_close_waits_for_the_first(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = threading.Event()
    release = threading.Event()
    original = _recvdir.ReceiveDir.close

    def blocked(self: _recvdir.ReceiveDir) -> None:
        entered.set()
        release.wait(2)
        original(self)

    async with harness(tmp_path) as h:
        await offer_and_accept(h)
        monkeypatch.setattr(_recvdir.ReceiveDir, "close", blocked)
        first = asyncio.create_task(h.receiver.close())
        await asyncio.to_thread(entered.wait, 2)
        second = asyncio.create_task(h.receiver.close())
        await pump(20)
        assert not second.done()
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        assert not second.done()
        release.set()
        await pump(20)
        await second
        assert part_files(str(tmp_path / "received")) == []
        # A skipped cleanup would leave the engine's background tasks and the
        # receiving directory's descriptor open.
        assert not h.receiver._tasks
        assert not h.receiver._timers
        if sys.platform == "linux":
            assert not any(
                target == str(tmp_path / "received") for target in fd_targets()
            )
