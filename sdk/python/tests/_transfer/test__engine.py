"""Tests of the file-transfer engine's sending, receiving and inline delivery."""

from __future__ import annotations

import asyncio
import logging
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

from peers._errors import InvalidArgumentError, NotFoundError
from peers._localpb import local_grpc, local_pb2
from peers._transfer._engine import Engine
from peers._types import FileEventKind, Transfer, TransferState
from peers.testing import FakeBroker, Handlers, file_policy_answer

SENDER_FP = "a" * 64
RECEIVER_FP = "b" * 64
SENDER_ADDR = f"alice [1]@{SENDER_FP}"
RECEIVER_ADDR = f"bob [2]@{RECEIVER_FP}"
SENDER_ID = "sender-id"
RECEIVER_ID = "receiver-id"
LOGGER = logging.getLogger("peers.tests.engine")

PolicyHandler = Callable[[local_pb2.FilePolicyRequest], Awaitable[local_pb2.FilePolicy]]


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
    receiver_handles_files: bool = True,
) -> AsyncIterator[Harness]:
    sent: list[local_pb2.SendRequest] = []
    history: list[local_pb2.SendRequest] = []
    audits: list[local_pb2.FileEventRequest] = []
    sender_events: list[tuple[FileEventKind, Transfer]] = []
    receiver_events: list[tuple[FileEventKind, Transfer]] = []

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        sent.append(request)
        history.append(request)
        return local_pb2.SendResponse()

    async def report(
        request: local_pb2.FileEventRequest,
    ) -> local_pb2.FileEventResponse:
        audits.append(request)
        return local_pb2.FileEventResponse()

    answer_policy = policy_handler or file_policy_answer(
        policy or make_policy(tmp_path)
    )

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
            report=lambda kind, transfer: sender_events.append((kind, transfer)),
            work_dir=str(tmp_path),
        )
        receiver = Engine(
            agent_id=RECEIVER_ID,
            stub=local_grpc.LocalStub(receiver_channel),
            logger=LOGGER,
            report=lambda kind, transfer: receiver_events.append((kind, transfer)),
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
        offer_id = incoming[0].offer_id

        directory = await h.receiver.accept_file(offer_id)
        await h.settle()

        assert directory == str(tmp_path / "received")
        published = h.receiver.transfers().incoming[0]
        assert published.state is TransferState.COMPLETED
        assert published.bytes == len(b"hello inline")
        received = await asyncio.to_thread(Path(published.local_path).read_bytes)
        assert received == b"hello inline"
        assert h.sender.transfers().outgoing[0].state is TransferState.COMPLETED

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
