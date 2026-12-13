"""The file-transfer engine behind one agent's file API.

The engine offers files, runs the receiver's offer check and policy filter,
accepts, declines and cancels transfers, delivers content inline, verifies it
and reports every state change to the SDK.  It is the Python form of
design-sdk-transfer.md behind the SDK's file API; every file-system call is
made off the event loop and the transfer table changes only on it.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import logging
import os
import secrets
import uuid
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from grpclib.const import Status
from grpclib.exceptions import GRPCError

from .._errors import (
    BusyError,
    DeliveryUnknownError,
    InvalidArgumentError,
    NotFoundError,
    PeersError,
    PeerUnreachableError,
    QuotaExceededError,
    map_broker_error,
)
from .._localpb import local_grpc, local_pb2
from .._status import Code
from .._types import FileEventKind, FileOffer, Transfer, TransferList, TransferState
from . import _notice, _offercheck, _part, _policy, _quota, _recvdir, _source
from ._notice import quote_untrusted

EventReport = Callable[[FileEventKind, Transfer, str], None]
SendAnswer = Callable[[], Awaitable[None]]

_TERMINAL = frozenset(
    {
        TransferState.COMPLETED,
        TransferState.FAILED,
        TransferState.DECLINED,
        TransferState.CANCELLED,
        TransferState.EXPIRED,
    }
)

_ACTIVE = frozenset(
    {
        TransferState.OFFERED,
        TransferState.ACCEPTED,
        TransferState.TRANSFERRING,
    }
)

_CHANNEL_UNAVAILABLE_TEXT = "channel delivery is not available yet"

# Backoff of a file message resent after a retryable failure, and the bounds of
# the finished list and of closing.
RESEND_BASE = 1.0
RESEND_CAP = 30.0
FINISHED_RETENTION = 3600.0
FINISHED_MAX = 100
CLOSE_TIMEOUT = 2.0


class _Clock:
    """The engine's monotonic clock and sleep, replaceable by tests."""

    def now(self) -> float:
        return asyncio.get_running_loop().time()

    async def sleep(self, delay: float) -> None:
        await asyncio.sleep(delay)


_CLOCK = _Clock()


def _now() -> float:
    return _CLOCK.now()


async def _sleep(delay: float) -> None:
    await _CLOCK.sleep(delay)


async def _wait_for(awaitable: Awaitable[Any], timeout: float) -> bool:
    """Wait up to *timeout* on the engine clock; return whether it finished."""
    task: asyncio.Future[Any] = asyncio.ensure_future(awaitable)
    timer: asyncio.Future[None] = asyncio.ensure_future(_sleep(timeout))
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
        return True
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    return False


def _retryable(exc: BaseException) -> bool:
    """Whether a failed file-message send is sent again."""
    if isinstance(
        exc,
        (
            PeerUnreachableError,
            DeliveryUnknownError,
            QuotaExceededError,
            TimeoutError,
        ),
    ):
        return True
    if isinstance(exc, PeersError):
        return False
    return isinstance(exc, GRPCError) and exc.status in (
        Status.UNAVAILABLE,
        Status.UNKNOWN,
        Status.DEADLINE_EXCEEDED,
        Status.CANCELLED,
    )


class _DeadlineExpired(Exception):
    """The caller's own timeout ended while the engine was waiting."""

    def __init__(self, cause: str) -> None:
        self.cause = cause
        super().__init__(cause)


def _is_deadline(exc: BaseException) -> bool:
    if isinstance(exc, TimeoutError):
        return True
    return isinstance(exc, GRPCError) and exc.status is Status.DEADLINE_EXCEEDED


@dataclass
class _Transfer:
    """One transfer's public fields and the engine's private state."""

    offer_id: str
    peer: str
    incoming: bool
    token: bytes = b""
    name: str = ""
    sha256: str = ""
    size: int = 0
    bytes: int = 0
    state: TransferState = TransferState.HASHING
    reason: str = ""
    local_path: str = ""
    security_warning: bool = False
    delivery: str = ""
    # When the transfer ended, or None while it is active.
    ended: datetime | None = None
    sender_address: str = ""
    message_id: str = ""
    source: _source.Source | None = None
    offer: local_pb2.FileOffer | None = None
    directory: _recvdir.ReceiveDir | None = None
    part: _part.Part | None = None
    content_sent: bool = False
    completed_result: tuple[str, str, bool] | None = None
    decline_note: str = ""
    expires_text: str = ""
    receive_dir: str = ""
    timer: asyncio.Task[None] | None = None
    finished_at: float | None = None
    seq: int = 0
    # Set synchronously when a decision starts, so a second decision refuses
    # before any await can interleave.  "accept" or "decline".
    pending_decision: str = ""
    # A part-file write or finish is running in a worker thread; an ending must
    # not abort the part from the event loop while it does.
    writing: bool = False
    # Publication has begun and must finish as the transfer's outcome.
    publishing: bool = False
    # Serializes the content writes of one transfer, so a cancelled task's
    # shielded worker and a later content message never write the part at once.
    write_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    # Set once the transfer enters a terminal state, so closing can wait for a
    # publication that is still running.
    finished_event: asyncio.Event = field(default_factory=asyncio.Event)
    # The offer's own lifetime bound, kept so a failed accept restores it.
    offer_deadline: float | None = None

    def public(self) -> Transfer:
        return Transfer(
            offer_id=self.offer_id,
            peer=self.peer,
            name=self.name,
            sha256=self.sha256,
            incoming=self.incoming,
            size=self.size,
            bytes=self.bytes,
            state=self.state,
            reason=self.reason,
            local_path=self.local_path,
            security_warning=self.security_warning,
            delivery=self.delivery,
            ended=self.ended,
        )


async def _noop() -> None:
    return None


def _fingerprint(unique_address: str) -> str:
    if "@" not in unique_address:
        return ""
    return unique_address.rsplit("@", 1)[1]


def _cause(exc: BaseException) -> str:
    return _policy.cause_text(exc)


def _map_error(exc: BaseException) -> BaseException:
    if isinstance(exc, GRPCError):
        mapped = map_broker_error(exc)
        if mapped is not exc:
            return mapped
    return exc


class Engine:
    """The file-transfer engine of one agent."""

    def __init__(
        self,
        *,
        agent_id: str,
        stub: local_grpc.LocalStub,
        logger: logging.Logger,
        report: EventReport | None = None,
        has_file_handler: bool = True,
        work_dir: str | None = None,
        tools: str = "accept_file and decline_file",
    ) -> None:
        self._agent_id = agent_id
        self._stub = stub
        self._logger = logger
        self._report = report or (lambda kind, transfer, notice: None)
        self._has_file_handler = has_file_handler
        self._work_dir = os.getcwd() if work_dir is None else work_dir
        self._tools = tools
        self._transfers: dict[str, _Transfer] = {}
        self._tasks: set[asyncio.Task[Any]] = set()
        self._timers: set[asyncio.Task[None]] = set()
        self._policy: _policy.Policy | None = None
        self._seq = 0
        self._closed = False
        self._close_task: asyncio.Task[None] | None = None

    # -- public API ---------------------------------------------------------

    async def send_file(
        self, to: str, path: str, *, note: str = "", timeout: float | None = None
    ) -> FileOffer:
        """Check *path*, start hashing and offering in the background."""
        try:
            policy = await self._get_policy(timeout)
        except _DeadlineExpired as exc:
            raise TimeoutError(exc.cause) from exc
        except _policy.PolicyError as exc:
            raise _policy.invalid_argument(f"file policy unavailable: {exc}") from exc
        reports: list[tuple[int, str]] = []

        def collect(kind: int, detail: str) -> None:
            reports.append((kind, detail))

        try:
            source = await asyncio.to_thread(
                _source.open_source,
                policy,
                path,
                work_dir=self._work_dir,
                note=note,
                report=collect,
            )
        finally:
            await self._flush(reports)
        if source.delivery == "channel":
            source.close()
            raise _policy.invalid_argument(_CHANNEL_UNAVAILABLE_TEXT)
        offer_id = str(uuid.uuid4())
        record = _Transfer(
            offer_id=offer_id,
            peer=to,
            incoming=False,
            size=source.size,
            delivery=source.delivery,
            source=source,
        )
        self._transfers[offer_id] = record
        self._spawn(self._hash_and_send(record, policy))
        return FileOffer(
            offer_id=offer_id,
            delivery=source.delivery,
            size=source.size,
            state=record.state,
        )

    async def accept_file(self, offer_id: str, *, timeout: float | None = None) -> str:
        """Accept an offered transfer and return the receiving directory."""
        record = self._incoming(offer_id)
        self._claim_decision(record)
        deadline = self._deadline(timeout)
        directory: _recvdir.ReceiveDir | None = None
        part: _part.Part | None = None
        committed = False
        try:
            try:
                policy = await self._get_policy(self._remaining(deadline))
            except _DeadlineExpired as exc:
                raise TimeoutError(exc.cause) from exc
            except _policy.PolicyError as exc:
                raise _policy.invalid_argument(
                    f"file policy unavailable: {exc}"
                ) from exc
            reports: list[tuple[int, str]] = []

            def collect(kind: int, detail: str) -> None:
                reports.append((kind, detail))

            display = directory_path(policy, self._work_dir)
            try:
                try:
                    directory = await self._run_thread(
                        _recvdir.open_receive_dir,
                        policy,
                        work_dir=self._work_dir,
                        create=True,
                        report=collect,
                        on_cancel=lambda opened: opened.close(),
                    )
                except _recvdir.DirError as exc:
                    raise _receiving_dir_error(display, exc.cause) from exc
                try:
                    reservation = await self._run_thread(
                        directory.reserve,
                        record.size,
                        policy,
                        on_cancel=lambda held: held.release(),
                    )
                    part = await self._run_thread(
                        directory.create_part,
                        reservation,
                        on_cancel=lambda created: created.abort(),
                    )
                except _quota.QuotaShort as exc:
                    raise QuotaExceededError(
                        code=Code.QUOTA_EXCEEDED, message=exc.text
                    ) from exc
                except _recvdir.DirError as exc:
                    raise _receiving_dir_error(display, exc.cause) from exc
                except _part.WriteFailed as exc:
                    raise _receiving_dir_error(display, str(exc)) from exc
            finally:
                await self._flush(reports)
            send_timeout = self._remaining(deadline)
            if deadline is not None and (send_timeout is None or send_timeout <= 0):
                # Nothing was written; the caller's deadline ended first.
                raise TimeoutError("the timeout ended before the request was written")
            record.directory = directory
            record.receive_dir = directory.path
            record.part = part
            record.token = secrets.token_bytes(32)
            record.state = TransferState.ACCEPTED
            record.pending_decision = ""
            committed = True
            self._cancel_timer(record)
            # Bound the accepted state even if the caller cancels while the
            # accept is being sent: the token then expires after the window.
            self._start_timer(record, policy.resume_window, self._expire_token)
            accept = local_pb2.FileMessage(
                offer_id=offer_id,
                accept=local_pb2.FileAccept(token=record.token),
            )
            message_id = str(uuid.uuid4())
            record.message_id = message_id
            await self._send_now_or_resend(
                record,
                accept,
                message_id,
                kind="accept",
                deadline=self._offer_deadline(record),
                timeout=send_timeout,
            )
            return directory.path
        except BaseException:
            if not committed:
                record.pending_decision = ""
                # Restore the offer's timer before the shielded cleanup, so a
                # second cancellation cannot skip it.
                self._restore_offer_timer(record)
                # One worker aborts the part and closes the directory, so a
                # second cancellation cannot skip the close.
                await self._run_thread(_release_resources, part, directory)
            raise

    async def decline_file(
        self, offer_id: str, *, note: str = "", timeout: float | None = None
    ) -> None:
        """Decline an offered transfer with ``declined`` and an optional note."""
        record = self._incoming(offer_id)
        self._claim_decision(record, "decline")
        self._cancel_timer(record)
        deadline = self._deadline(timeout)
        if deadline is not None and (self._remaining(deadline) or 0) <= 0:
            record.pending_decision = ""
            self._restore_offer_timer(record)
            raise TimeoutError("the timeout ended before the request was written")
        message = local_pb2.FileMessage(
            offer_id=offer_id,
            decline=local_pb2.FileDecline(reason="declined", note=note),
        )
        message_id = str(uuid.uuid4())
        try:
            error = await self._attempt(
                record, message, message_id, timeout=self._remaining(deadline)
            )
        except asyncio.CancelledError:
            if record.state is TransferState.OFFERED:
                record.pending_decision = ""
                self._restore_offer_timer(record)
            raise
        if error is None:
            self._end_declined(record, "declined", note)
            return
        if _retryable(error):
            self._spawn(
                self._resend_decision(
                    record,
                    message,
                    message_id,
                    note,
                    deadline=self._offer_deadline(record),
                )
            )
            return
        await self._definite(record, error, "decision")

    async def cancel_transfer(
        self, offer_id: str, *, timeout: float | None = None
    ) -> None:
        """Cancel an active transfer, telling the other side once."""
        record = self._transfers.get(offer_id)
        if record is None:
            raise _not_found(offer_id)
        if record.state not in _ACTIVE:
            raise _policy.invalid_argument(
                f"transfer {offer_id} is {record.state.value}, not active"
            )
        if record.publishing:
            # The file is being published and that outcome stands.
            return
        deadline = self._deadline(timeout)
        if deadline is not None and (self._remaining(deadline) or 0) <= 0:
            raise TimeoutError("the timeout ended before the request was written")
        self._cancel_timer(record)
        await self._end_local(record, TransferState.CANCELLED, "cancelled")
        self._emit(FileEventKind.CANCELLED, record)
        result = local_pb2.FileMessage(
            offer_id=offer_id,
            result=local_pb2.FileResult(outcome="cancelled", reason="cancelled"),
        )
        await self._send_now_or_resend(
            record,
            result,
            str(uuid.uuid4()),
            kind="result",
            deadline=_now() + self._resume(),
            timeout=self._remaining(deadline),
        )

    def transfers(self) -> TransferList:
        """The agent's active and finished transfers, newest finished first."""
        self._prune_finished()
        records = sorted(
            self._transfers.values(), key=lambda record: record.seq, reverse=True
        )
        incoming = [record.public() for record in records if record.incoming]
        outgoing = [record.public() for record in records if not record.incoming]
        return TransferList(incoming=incoming, outgoing=outgoing)

    def _prune_finished(self) -> None:
        now = _now()
        finished = sorted(
            (
                record
                for record in self._transfers.values()
                if record.state in _TERMINAL
            ),
            key=lambda record: record.seq,
            reverse=True,
        )
        for index, record in enumerate(finished):
            too_old = (
                record.finished_at is not None
                and now - record.finished_at > FINISHED_RETENTION
            )
            if index >= FINISHED_MAX or too_old:
                del self._transfers[record.offer_id]

    async def close(self) -> None:
        """Close once; a later close waits for the first, which cannot be
        skipped by its caller's cancellation."""
        if self._close_task is not None:
            await asyncio.shield(self._close_task)
            return
        if self._closed:
            return
        self._close_task = asyncio.ensure_future(self._close())
        await asyncio.shield(self._close_task)

    async def _close(self) -> None:
        """Tell the other side within the bound, then stop the background work."""
        if self._closed:
            return
        for record in list(self._transfers.values()):
            self._cancel_timer(record)
        sends: list[Awaitable[None]] = []
        for record in list(self._transfers.values()):
            if record.publishing:
                # A publication that has begun is completed, and its result is
                # `completed`, not `cancelled`.
                sends.append(self._completed_when_published(record))
                continue
            if record.incoming and record.state is TransferState.OFFERED:
                message = local_pb2.FileMessage(
                    offer_id=record.offer_id,
                    decline=local_pb2.FileDecline(reason="receiver_gone"),
                )
                sends.append(self._best_effort(record.peer, message))
            elif record.state in _ACTIVE:
                message = local_pb2.FileMessage(
                    offer_id=record.offer_id,
                    result=local_pb2.FileResult(
                        outcome="cancelled", reason="cancelled"
                    ),
                )
                sends.append(self._best_effort(record.peer, message))
        self._closed = True
        if sends:
            await _wait_for(
                asyncio.gather(*sends, return_exceptions=True), CLOSE_TIMEOUT
            )
        # Stop every background task and let a worker thread it awaits finish
        # before any descriptor that worker still uses is closed.
        tasks = list(self._tasks) + list(self._timers)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        for record in list(self._transfers.values()):
            await self._release(record)
            self._close_source(record)
        self._prune_finished()

    async def _best_effort(self, to: str, message: local_pb2.FileMessage) -> None:
        try:
            await self._send_file_message(to, message, str(uuid.uuid4()))
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self._logger.warning("closing message could not be sent: %s", exc)

    async def _completed_when_published(self, record: _Transfer) -> None:
        """Finish a publication within the closing bound and send `completed`."""
        if record.state is not TransferState.COMPLETED:
            await _wait_for(record.finished_event.wait(), CLOSE_TIMEOUT)
        if record.state is not TransferState.COMPLETED:
            return
        message = local_pb2.FileMessage(
            offer_id=record.offer_id,
            result=local_pb2.FileResult(
                outcome="completed", reason="", bytes=record.bytes
            ),
        )
        await self._best_effort(record.peer, message)

    def _lifetime(self) -> float:
        return self._policy.offer_lifetime if self._policy is not None else 30.0

    def _resume(self) -> float:
        return self._policy.resume_window if self._policy is not None else 300.0

    async def wait_settled(self, timeout: float = 5.0) -> None:
        """Wait until every background task the engine started has ended.

        The bound makes a task that a test never wakes fail rather than hang.
        """
        while self._tasks:
            _done, pending = await asyncio.wait(list(self._tasks), timeout=timeout)
            if pending:
                raise AssertionError("the engine did not settle")

    # -- delivery handling --------------------------------------------------

    async def handle_delivery(self, delivery: local_pb2.Delivery) -> SendAnswer:
        """Act on one file delivery; the returned coroutine sends any answer."""
        message = delivery.file
        if message.HasField("offer"):
            return await self._handle_offer(delivery, message)
        if message.HasField("accept"):
            return await self._handle_accept(delivery, message)
        if message.HasField("decline"):
            return await self._handle_decline(message)
        if message.HasField("content"):
            return await self._handle_content(message)
        if message.HasField("result"):
            return await self._handle_result(message)
        return _noop

    async def _handle_offer(
        self, delivery: local_pb2.Delivery, message: local_pb2.FileMessage
    ) -> SendAnswer:
        failed = _offercheck.check_offer(
            message, _fingerprint(delivery.sender_unique_address)
        )
        if failed is not None:
            if not _offercheck.valid_offer_id(message.offer_id):
                return _noop
            return self._decline_answer(
                delivery.sender_unique_address,
                message.offer_id,
                "invalid_argument",
            )
        if message.offer_id in self._transfers:
            return self._decline_answer(
                delivery.sender_unique_address,
                message.offer_id,
                "invalid_argument",
            )
        offer = message.offer
        try:
            policy = await self._get_policy(None)
        except (_policy.PolicyError, _DeadlineExpired):
            self._record_declined(delivery, message, "policy_unavailable", report=True)
            return self._decline_answer(
                delivery.sender_unique_address,
                message.offer_id,
                "policy_unavailable",
            )
        if not delivery.sender_allowed:
            return self._decline_answer(
                delivery.sender_unique_address,
                message.offer_id,
                "sender_not_allowed",
            )
        reports: list[tuple[int, str]] = []

        def collect(kind: int, detail: str) -> None:
            reports.append((kind, detail))

        try:
            directory = await self._run_thread(
                _recvdir.open_receive_dir,
                policy,
                work_dir=self._work_dir,
                create=False,
                report=collect,
                on_cancel=lambda opened: opened.close(),
            )
        except _recvdir.DirError:
            await self._flush(reports)
            self._record_declined(delivery, message, "write_refused", report=True)
            return self._decline_answer(
                delivery.sender_unique_address,
                message.offer_id,
                "write_refused",
            )
        try:
            reservation = await self._run_thread(
                directory.reserve,
                offer.size,
                policy,
                on_cancel=lambda held: held.release(),
            )
            reservation.release()
        except _quota.QuotaShort as exc:
            reason = "quota" if "receive_quota_mib" in exc.limit else "no_space"
            self._record_declined(delivery, message, reason, report=True)
            return self._decline_answer(
                delivery.sender_unique_address,
                message.offer_id,
                reason,
            )
        finally:
            directory.close()
            await self._flush(reports)
        if offer.delivery == _offercheck.DELIVERY_CHANNEL:
            return self._decline_answer(
                delivery.sender_unique_address,
                message.offer_id,
                "not_supported",
            )
        if not self._has_file_handler:
            return self._decline_answer(
                delivery.sender_unique_address,
                message.offer_id,
                "not_supported",
            )
        record = _Transfer(
            offer_id=message.offer_id,
            peer=delivery.sender_unique_address,
            incoming=True,
            name=offer.name,
            sha256=offer.sha256,
            size=offer.size,
            state=TransferState.OFFERED,
            offer=offer,
            delivery=offer.delivery,
        )
        self._transfers[message.offer_id] = record
        delay = policy.offer_lifetime
        if offer.expires_in_ms > 0:
            delay = min(delay, offer.expires_in_ms / 1000)
        record.expires_text = _expiry_text(delay)
        record.receive_dir = directory_path(policy, self._work_dir)
        record.offer_deadline = _now() + delay
        self._emit(FileEventKind.OFFERED, record)
        self._start_timer(record, delay, self._expire_offer)
        return _noop

    async def _handle_accept(
        self, delivery: local_pb2.Delivery, message: local_pb2.FileMessage
    ) -> SendAnswer:
        record = self._transfers.get(message.offer_id)
        if (
            record is None
            or record.incoming
            or record.state is not TransferState.OFFERED
        ):
            return _noop
        self._cancel_timer(record)
        record.token = bytes(message.accept.token)
        record.state = TransferState.ACCEPTED
        self._emit(FileEventKind.ACCEPTED, record)
        # Bound the wait for the receiver's answer the same way an accepted
        # transfer is bounded on its own side.
        self._start_timer(record, self._resume(), self._result_timeout)

        async def send_content() -> None:
            source = record.source
            offer = record.offer
            if source is None or offer is None:
                return
            try:
                await asyncio.to_thread(source.unchanged)
            except _source.SourceChanged:
                await self._fail_outgoing(record, "source_changed")
                return
            content = local_pb2.FileMessage(
                offer_id=record.offer_id,
                content=local_pb2.FileContent(
                    token=record.token,
                    raw=source.inline(),
                    name=offer.name,
                    media_type=offer.media_type,
                ),
            )
            message_id = str(uuid.uuid4())
            await self._send_now_or_resend(
                record,
                content,
                message_id,
                kind="content",
                deadline=_now() + self._resume(),
            )
            if record.state is TransferState.ACCEPTED:
                record.state = TransferState.TRANSFERRING
                record.bytes = record.size
                record.content_sent = True

        return send_content

    async def _handle_decline(self, message: local_pb2.FileMessage) -> SendAnswer:
        record = self._transfers.get(message.offer_id)
        if record is None or record.incoming:
            return _noop
        if record.state in _TERMINAL:
            return _noop
        if not _offercheck.check_reply(message):
            return _noop
        record.state = TransferState.DECLINED
        record.reason = message.decline.reason
        record.decline_note = message.decline.note
        self._cancel_timer(record)
        self._close_source(record)
        self._emit(FileEventKind.DECLINED, record)
        return _noop

    async def _handle_content(self, message: local_pb2.FileMessage) -> SendAnswer:
        record = self._transfers.get(message.offer_id)
        if record is None or not record.incoming:
            return _noop
        content = message.content
        token = bytes(content.token)
        raw = bytes(content.raw)
        if record.state in _TERMINAL:
            return await self._terminal_content_answer(record, token, raw)
        if record.part is None or not hmac.compare_digest(record.token, token):
            self._cancel_timer(record)
            await self._fail_incoming(
                record, "token_rejected", local_pb2.AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED
            )
            return self._result_answer(record, "failed", "token_rejected", True)
        if len(raw) != record.size:
            await self._fail_incoming(
                record,
                "size_mismatch",
                local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH,
            )
            return self._result_answer(record, "failed", "size_mismatch", True)
        published: str | None = None
        error: BaseException | None = None
        ended = False
        terminal_recheck = False
        async with record.write_lock:
            if record.state in _TERMINAL or record.part is None:
                terminal_recheck = True
            else:
                record.state = TransferState.TRANSFERRING
                record.writing = True
                self._cancel_timer(record)
                self._start_timer(record, self._resume(), self._transfer_timeout)
                try:
                    if record.part.verified < record.size:
                        await self._run_thread(record.part.write_at, 0, raw)
                    if record.state is not TransferState.TRANSFERRING or self._closed:
                        ended = True
                    else:
                        # Publication, once begun, is the transfer's outcome.
                        record.publishing = True
                        published = await self._run_thread(
                            record.part.finish,
                            record.sha256,
                            on_cancel=lambda path: self._finalize_published(
                                record, path
                            ),
                        )
                except _part.SizeMismatch as exc:
                    error = exc
                except _part.ChecksumMismatch as exc:
                    error = exc
                except (_part.WriteFailed, _quota.NoSpace) as exc:
                    error = exc
                finally:
                    record.writing = False
                    record.publishing = False
        if terminal_recheck:
            return await self._terminal_content_answer(record, token, raw)
        if published is not None and (
            record.state is not TransferState.TRANSFERRING or self._closed
        ):
            # The file was published; that outcome stands even though the agent
            # closed or an ending arrived while the bytes were being published.
            self._finalize_published(record, published)
            return _noop
        if ended or record.state is not TransferState.TRANSFERRING:
            # An ending arrived while the write ran; drop the part.
            await self._release(record, force=True)
            return _noop
        if error is not None:
            # A publication that failed ends here even while the agent closes;
            # _fail_incoming sets the terminal state and finished_event.
            if isinstance(error, _part.SizeMismatch):
                reason = "size_mismatch"
                audit: int | None = local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH
                security = True
            elif isinstance(error, _part.ChecksumMismatch):
                reason = "checksum_mismatch"
                audit = local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH
                security = True
            else:
                reason = _write_reason(error)
                audit = None
                security = False
            await self._fail_incoming(record, reason, audit)
            if self._closed:
                return _noop
            return self._result_answer(record, "failed", reason, security)
        if self._closed:
            await self._release(record, force=True)
            return _noop
        if published is not None:
            record.part = None
            self._cancel_timer(record)
            record.state = TransferState.COMPLETED
            record.bytes = record.size
            record.local_path = published
            record.completed_result = ("completed", "", False)
            await self._release(record)
            self._emit(FileEventKind.RECEIVED, record)
            return self._result_answer(record, "completed", "", False)
        await self._release(record, force=True)
        return _noop

    async def _terminal_content_answer(
        self, record: _Transfer, token: bytes, raw: bytes
    ) -> SendAnswer:
        """Answer content that arrives after the transfer ended, changing nothing."""
        if record.state is not TransferState.COMPLETED:
            # A cancelled, expired, failed or declined transfer already told the
            # other side its outcome; late content gets no token_rejected answer.
            return _noop
        if record.completed_result is not None and hmac.compare_digest(
            record.token, token
        ):
            digest = await self._run_thread(_sha256_hex, raw)
            if hmac.compare_digest(digest, record.sha256):
                outcome, reason, security = record.completed_result
                return self._result_answer(record, outcome, reason, security)
        return self._result_answer(record, "failed", "token_rejected", True)

    def _finalize_published(self, record: _Transfer, path: str) -> None:
        """Complete a transfer whose publication finished while being cancelled."""
        record.part = None
        record.bytes = record.size
        record.local_path = path
        record.completed_result = ("completed", "", False)
        record.state = TransferState.COMPLETED
        self._cancel_timer(record)
        directory = record.directory
        record.directory = None
        if directory is not None:
            try:
                directory.close()
            except OSError:
                pass
        self._emit(FileEventKind.RECEIVED, record)
        if not self._closed:
            self._spawn(self._notify_result(record, "completed", "", False))

    async def _handle_result(self, message: local_pb2.FileMessage) -> SendAnswer:
        record = self._transfers.get(message.offer_id)
        if record is None or record.state in _TERMINAL or record.publishing:
            return _noop
        if not _offercheck.check_reply(message):
            return _noop
        self._cancel_timer(record)
        result = message.result
        if result.outcome == "completed":
            record.state = TransferState.COMPLETED
            record.bytes = int(result.bytes) or record.size
            await self._release(record)
            self._close_source(record)
            self._emit(FileEventKind.COMPLETED, record)
        elif result.outcome == "failed":
            record.state = TransferState.FAILED
            record.reason = result.reason
            record.security_warning = result.reason in _SECURITY
            await self._release(record)
            self._close_source(record)
            self._emit(FileEventKind.FAILED, record)
        elif result.outcome == "cancelled":
            await self._end_local(record, TransferState.CANCELLED, "cancelled")
            self._emit(FileEventKind.CANCELLED, record)
        elif result.outcome == "expired":
            await self._end_local(record, TransferState.EXPIRED, "expired")
            self._emit(FileEventKind.EXPIRED, record)
        return _noop

    # -- transitions --------------------------------------------------------

    async def _hash_and_send(self, record: _Transfer, policy: _policy.Policy) -> None:
        source = record.source
        if source is None:
            return
        try:
            await self._run_thread(source.hash)
            offer = await self._run_thread(source.offer)
        except asyncio.CancelledError:
            raise
        except _source.SourceChanged as exc:
            await self._fail_outgoing(record, "source_changed")
            self._logger.warning("file source changed: %s", exc)
            return
        except BaseException as exc:
            record.state = TransferState.FAILED
            record.reason = "connection_lost"
            self._close_source(record)
            self._emit(FileEventKind.FAILED, record)
            self._logger.warning("file could not be hashed: %s", exc)
            return
        offer.expires_in_ms = int(policy.offer_lifetime * 1000)
        record.expires_text = _expiry_text(policy.offer_lifetime)
        record.offer = offer
        record.name = offer.name
        record.sha256 = offer.sha256
        record.size = offer.size
        record.delivery = offer.delivery
        record.message_id = str(uuid.uuid4())
        # The transfer counts as offered from the first attempt: a
        # delivery_unknown offer may have arrived, and an accept that follows
        # must find the transfer waiting.
        record.state = TransferState.OFFERED
        record.offer_deadline = _now() + policy.offer_lifetime
        self._emit(FileEventKind.OFFER_SENT, record)
        self._start_timer(record, policy.offer_lifetime, self._expire_offer)
        message = local_pb2.FileMessage(offer_id=record.offer_id, offer=offer)
        await self._deliver(
            record,
            message,
            record.message_id,
            kind="offer",
            deadline=record.offer_deadline,
        )

    # -- delivery, resends and lifetimes -----------------------------------

    async def _attempt(
        self,
        record: _Transfer,
        message: local_pb2.FileMessage,
        message_id: str,
        *,
        timeout: float | None = None,
    ) -> BaseException | None:
        try:
            await self._send_file_message(
                record.peer, message, message_id, timeout=timeout
            )
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            return _map_error(exc)
        return None

    async def _deliver(
        self,
        record: _Transfer,
        message: local_pb2.FileMessage,
        message_id: str,
        *,
        kind: str,
        deadline: float,
        first_sleep: bool = False,
    ) -> bool:
        delay = RESEND_BASE
        while True:
            if kind == "offer" and record.state is not TransferState.OFFERED:
                # The transfer was accepted or ended while the offer was being
                # resent; stop resending it.  Answers keep resending: a result
                # or content message reaches a transfer that already ended.
                return True
            if kind == "content" and record.state in _TERMINAL:
                # The transfer ended; drop the content buffer and stop resending.
                return False
            if first_sleep:
                first_sleep = False
                if _now() + delay > deadline:
                    await self._give_up(record, kind)
                    return False
                await _sleep(delay)
            error = await self._attempt(record, message, message_id)
            if error is None:
                return True
            if not _retryable(error):
                await self._definite(record, error, kind)
                return False
            if _now() + delay > deadline:
                await self._give_up(record, kind)
                return False
            await _sleep(delay)
            delay = min(delay * 2, RESEND_CAP)

    async def _send_now_or_resend(
        self,
        record: _Transfer,
        message: local_pb2.FileMessage,
        message_id: str,
        *,
        kind: str,
        deadline: float,
        timeout: float | None = None,
    ) -> None:
        error = await self._attempt(record, message, message_id, timeout=timeout)
        if error is None:
            return
        if _retryable(error):
            self._spawn(
                self._deliver(
                    record,
                    message,
                    message_id,
                    kind=kind,
                    deadline=deadline,
                    first_sleep=True,
                )
            )
            return
        await self._definite(record, error, kind)

    async def _resend_best_effort(
        self,
        to: str,
        message: local_pb2.FileMessage,
        message_id: str,
        deadline: float,
    ) -> None:
        delay = RESEND_BASE
        while True:
            if _now() + delay > deadline:
                return
            await _sleep(delay)
            try:
                await self._send_file_message(to, message, message_id)
                return
            except asyncio.CancelledError:
                raise
            except BaseException as exc:
                if not _retryable(_map_error(exc)):
                    self._logger.warning("file answer could not be sent: %s", exc)
                    return
            delay = min(delay * 2, RESEND_CAP)

    async def _definite(
        self, record: _Transfer, error: BaseException, kind: str
    ) -> None:
        if record.state in _TERMINAL:
            return
        if kind == "offer" and isinstance(error, BusyError):
            self._cancel_timer(record)
            record.state = TransferState.DECLINED
            record.reason = "busy"
            self._close_source(record)
            self._emit(FileEventKind.DECLINED, record)
            return
        if kind in ("offer", "accept", "decision"):
            await self._expire_local(record)
            return
        await self._fail_outgoing(record, "connection_lost")

    async def _give_up(self, record: _Transfer, kind: str) -> None:
        if record.state in _TERMINAL:
            return
        if kind in ("offer", "accept", "decision"):
            await self._expire_local(record)
            return
        await self._fail_outgoing(record, "connection_lost")

    async def _expire_local(self, record: _Transfer, *, tell: bool = False) -> None:
        """End the transfer expired, deleting its part file and closing the source."""
        if record.state in _TERMINAL or record.publishing:
            return
        self._cancel_timer(record)
        record.pending_decision = ""
        # Claim the terminal state before the worker cleanup, so a content that
        # arrives while the part is being deleted sees the ending, not a gap.
        record.state = TransferState.EXPIRED
        record.reason = "expired"
        record.security_warning = False
        await self._release(record)
        self._close_source(record)
        self._emit(FileEventKind.EXPIRED, record)
        if tell:
            await self._notify_result(record, "expired", "expired", False)

    async def _expire_offer(self, record: _Transfer) -> None:
        if record.state is not TransferState.OFFERED or record.pending_decision:
            return
        incoming = record.incoming
        await self._expire_local(record)
        if incoming:
            decline = local_pb2.FileMessage(
                offer_id=record.offer_id,
                decline=local_pb2.FileDecline(reason="expired"),
            )
            await self._best_effort(record.peer, decline)

    async def _expire_token(self, record: _Transfer) -> None:
        if record.state is TransferState.ACCEPTED:
            await self._expire_local(record, tell=True)

    async def _result_timeout(self, record: _Transfer) -> None:
        if record.state in (TransferState.ACCEPTED, TransferState.TRANSFERRING):
            await self._fail_outgoing(record, "connection_lost")

    async def _transfer_timeout(self, record: _Transfer) -> None:
        if record.state is TransferState.TRANSFERRING:
            await self._fail_incoming(record, "connection_lost", None)

    def _start_timer(
        self,
        record: _Transfer,
        delay: float,
        action: Callable[[_Transfer], Awaitable[None]],
    ) -> None:
        if self._closed:
            return
        self._cancel_timer(record)

        async def run() -> None:
            await _sleep(delay)
            record.timer = None
            await action(record)

        task: asyncio.Task[None] = asyncio.get_running_loop().create_task(run())
        self._timers.add(task)
        task.add_done_callback(self._timers.discard)
        record.timer = task

    @staticmethod
    def _cancel_timer(record: _Transfer) -> None:
        if record.timer is not None:
            record.timer.cancel()
            record.timer = None

    async def _fail_outgoing(self, record: _Transfer, reason: str) -> None:
        if record.state in _TERMINAL:
            return
        was_active = record.state in (
            TransferState.OFFERED,
            TransferState.ACCEPTED,
            TransferState.TRANSFERRING,
        )
        record.state = TransferState.FAILED
        record.reason = reason
        record.security_warning = reason in _SECURITY
        await self._release(record)
        self._close_source(record)
        self._emit(FileEventKind.FAILED, record)
        if was_active:
            await self._notify_result(record, "failed", reason, False)

    async def _notify_result(
        self, record: _Transfer, outcome: str, reason: str, security: bool
    ) -> None:
        message = local_pb2.FileMessage(
            offer_id=record.offer_id,
            result=local_pb2.FileResult(
                outcome=outcome,
                reason=reason,
                bytes=record.bytes,
                security_warning=security,
            ),
        )
        await self._send_now_or_resend(
            record,
            message,
            str(uuid.uuid4()),
            kind="result",
            deadline=_now() + self._resume(),
        )

    async def _fail_incoming(
        self,
        record: _Transfer,
        reason: str,
        audit_kind: int | None,
        *,
        security: bool | None = None,
    ) -> None:
        if record.state in _TERMINAL or record.publishing:
            return
        self._cancel_timer(record)
        # Claim the terminal state before the worker cleanup.
        record.state = TransferState.FAILED
        record.reason = reason
        is_security = reason in _SECURITY if security is None else security
        record.security_warning = is_security
        await self._release(record)
        if audit_kind is not None:
            await self._audit(audit_kind, record.offer_id)
        self._emit(FileEventKind.FAILED, record)

    async def _end_local(
        self, record: _Transfer, state: TransferState, reason: str
    ) -> None:
        if record.publishing:
            # The file is being published; that outcome stands.
            return
        self._cancel_timer(record)
        record.state = state
        record.reason = reason
        await self._release(record)
        self._close_source(record)

    async def _release(self, record: _Transfer, *, force: bool = False) -> None:
        """Delete the part file and close the directory off the event loop."""
        if (record.writing or record.publishing) and not force:
            return
        part = record.part
        directory = record.directory
        record.part = None
        record.directory = None
        if part is not None or directory is not None:
            # One worker does both, so a cancellation cannot skip the close.
            await self._run_thread(_release_resources, part, directory)

    @staticmethod
    def _close_source(record: _Transfer) -> None:
        source = record.source
        record.source = None
        if source is not None:
            source.close()

    def _record_declined(
        self,
        delivery: local_pb2.Delivery,
        message: local_pb2.FileMessage,
        reason: str,
        *,
        report: bool,
    ) -> None:
        if message.offer_id in self._transfers:
            return
        offer = message.offer
        record = _Transfer(
            offer_id=message.offer_id,
            peer=delivery.sender_unique_address,
            incoming=True,
            name=offer.name,
            sha256=offer.sha256,
            size=offer.size,
            state=TransferState.DECLINED,
            reason=reason,
            offer=offer,
            delivery=offer.delivery,
        )
        self._transfers[message.offer_id] = record
        if report:
            self._emit(FileEventKind.DECLINED, record)

    def _decline_answer(
        self,
        to: str,
        offer_id: str,
        reason: str,
    ) -> SendAnswer:
        message = local_pb2.FileMessage(
            offer_id=offer_id,
            decline=local_pb2.FileDecline(reason=reason),
        )
        message_id = str(uuid.uuid4())
        deadline = _now() + self._lifetime()

        async def send() -> None:
            try:
                await self._send_file_message(to, message, message_id)
            except asyncio.CancelledError:
                raise
            except BaseException as exc:
                if _retryable(_map_error(exc)):
                    self._spawn(
                        self._resend_best_effort(to, message, message_id, deadline)
                    )
                else:
                    self._logger.warning("decline could not be sent: %s", exc)

        return send

    def _result_answer(
        self, record: _Transfer, outcome: str, reason: str, security: bool
    ) -> SendAnswer:
        message = local_pb2.FileMessage(
            offer_id=record.offer_id,
            result=local_pb2.FileResult(
                outcome=outcome,
                reason=reason,
                bytes=record.bytes,
                security_warning=security,
            ),
        )
        message_id = str(uuid.uuid4())

        async def send() -> None:
            await self._send_now_or_resend(
                record,
                message,
                message_id,
                kind="result",
                deadline=_now() + self._resume(),
            )

        return send

    # -- helpers ------------------------------------------------------------

    def _incoming(self, offer_id: str) -> _Transfer:
        record = self._transfers.get(offer_id)
        if record is None:
            raise _not_found(offer_id)
        if not record.incoming:
            raise _not_found(offer_id)
        return record

    def _claim_decision(self, record: _Transfer, kind: str = "accept") -> None:
        """Take the one decision a pending offer admits, before any await."""
        if record.state is not TransferState.OFFERED or record.pending_decision:
            word = record.pending_decision or record.state.value
            if word == "accept":
                word = "accepted"
            elif word == "decline":
                word = "declined"
            raise _policy.invalid_argument(
                f"transfer {record.offer_id} is {word}, not waiting for a decision"
            )
        record.pending_decision = kind

    def _end_declined(self, record: _Transfer, reason: str, note: str) -> None:
        record.pending_decision = ""
        record.state = TransferState.DECLINED
        record.reason = reason
        record.decline_note = note
        self._emit(FileEventKind.DECLINED, record)

    def _restore_offer_timer(self, record: _Transfer) -> None:
        """Put the offer's expiry back after a decision that never happened."""
        if record.state is not TransferState.OFFERED:
            return
        deadline = record.offer_deadline
        if deadline is None:
            return
        remaining = deadline - _now()
        if remaining <= 0:
            self._spawn(self._expire_offer(record))
            return
        self._start_timer(record, remaining, self._expire_offer)

    async def _resend_decision(
        self,
        record: _Transfer,
        message: local_pb2.FileMessage,
        message_id: str,
        note: str,
        *,
        deadline: float,
    ) -> None:
        delay = RESEND_BASE
        while True:
            if (
                record.state is not TransferState.OFFERED
                or record.pending_decision != "decline"
            ):
                await self._give_up(record, "decision")
                return
            if _now() + delay > deadline:
                await self._give_up(record, "decision")
                return
            await _sleep(delay)
            error = await self._attempt(record, message, message_id)
            if error is None:
                self._end_declined(record, "declined", note)
                return
            if not _retryable(error):
                await self._definite(record, error, "decision")
                return
            delay = min(delay * 2, RESEND_CAP)

    async def _get_policy(self, timeout: float | None) -> _policy.Policy:
        if timeout is not None and timeout <= 0:
            raise _DeadlineExpired("the timeout ended before the request was written")
        try:
            answer = await self._stub.GetFilePolicy(
                local_pb2.FilePolicyRequest(agent_id=self._agent_id),
                timeout=timeout,
            )
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            if _is_deadline(exc):
                raise _DeadlineExpired(_cause(exc)) from exc
            raise _policy.PolicyError(_cause(exc)) from exc
        parsed = _policy.parse_policy(answer)
        self._policy = parsed
        return parsed

    async def _send_file_message(
        self,
        to: str,
        message: local_pb2.FileMessage,
        message_id: str,
        *,
        timeout: float | None = None,
    ) -> None:
        try:
            await self._stub.Send(
                local_pb2.SendRequest(
                    agent_id=self._agent_id,
                    to_address=to,
                    file=message,
                    message_id=message_id,
                ),
                timeout=timeout,
            )
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            raise _map_error(exc) from exc

    async def _audit(self, kind: int, offer_id: str) -> None:
        try:
            await self._stub.ReportFileEvent(
                local_pb2.FileEventRequest(
                    agent_id=self._agent_id,
                    kind=cast("local_pb2.AuditEventKind", kind),
                    offer_id=offer_id,
                )
            )
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self._logger.warning("file event report failed: %s", exc)

    async def _flush(self, reports: list[tuple[int, str]]) -> None:
        while reports:
            kind, detail = reports.pop(0)
            await self._audit_detail(kind, detail)

    async def _audit_detail(self, kind: int, detail: str) -> None:
        try:
            await self._stub.ReportFileEvent(
                local_pb2.FileEventRequest(
                    agent_id=self._agent_id,
                    kind=cast("local_pb2.AuditEventKind", kind),
                    detail=detail,
                )
            )
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self._logger.warning("file event report failed: %s", exc)

    def _emit(self, kind: FileEventKind, record: _Transfer) -> None:
        if record.state in _TERMINAL and record.finished_at is None:
            record.finished_at = _now()
            record.ended = datetime.now(UTC)
            self._seq += 1
            record.seq = self._seq
            record.finished_event.set()
        if self._closed:
            return
        transfer = record.public()
        self._report(
            kind,
            transfer,
            _notice.file_notice(
                kind,
                transfer,
                self._notice_source(record),
                self._notice_local(kind, record),
            ),
        )
        self._prune_finished()

    def _notice_source(self, record: _Transfer) -> _notice.NoticeSource:
        offer = record.offer
        if offer is None:
            return _notice.NoticeSource(
                sender_address=record.peer,
                decline_note=record.decline_note,
                expires=record.expires_text,
            )
        return _notice.NoticeSource(
            sender_address=record.peer,
            given_path=offer.path,
            real_path=offer.real_path,
            name=offer.name,
            path_type=offer.path_type,
            size=offer.size,
            sha256=offer.sha256,
            mode=offer.mode,
            owner_uid=offer.owner.uid,
            owner_name=offer.owner.name,
            modified=offer.modified,
            media_type=offer.media_type,
            note=offer.note,
            decline_note=record.decline_note,
            expires=record.expires_text,
        )

    def _notice_local(
        self, kind: FileEventKind, record: _Transfer
    ) -> _notice.NoticeLocal:
        receive_dir = record.receive_dir
        path = record.local_path
        mode = 0o600 if path else 0
        return _notice.NoticeLocal(
            receive_dir=receive_dir,
            path=path,
            mode=mode,
            checked=bool(path),
            tools=self._tools,
        )

    def _offer_deadline(self, record: _Transfer) -> float:
        """The offer's own expiry, which bounds an accept's or decline's resends."""
        if record.offer_deadline is not None:
            return record.offer_deadline
        return _now() + self._lifetime()

    async def _run_thread(
        self,
        function: Callable[..., Any],
        *args: Any,
        on_cancel: Callable[[Any], None] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Run *function* in a worker thread; on cancellation, let it finish.

        A cancelled await must not abandon the thread, because the caller then
        closes a descriptor the thread still uses.  The task is shielded, and a
        cancellation waits for the worker before it propagates; a value the
        worker produced is handed to *on_cancel* so nothing it opened leaks.
        """
        task: asyncio.Future[Any] = asyncio.ensure_future(
            asyncio.to_thread(function, *args, **kwargs)
        )
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    continue
                except BaseException:
                    pass
            if not task.cancelled() and task.exception() is None and on_cancel:
                try:
                    on_cancel(task.result())
                except Exception as exc:
                    # A cleanup error must not replace the cancellation.
                    self._logger.warning("cleanup after cancellation failed: %s", exc)
            raise

    def _spawn(self, coroutine: Coroutine[Any, Any, Any]) -> None:
        if self._closed:
            coroutine.close()
            return
        task: asyncio.Task[Any] = asyncio.get_running_loop().create_task(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    @staticmethod
    def _deadline(timeout: float | None) -> float | None:
        if timeout is None:
            return None
        return _now() + timeout

    @staticmethod
    def _remaining(deadline: float | None) -> float | None:
        if deadline is None:
            return None
        return max(0.0, deadline - _now())


_SECURITY = _offercheck.SECURITY_REASONS


def _sha256_hex(data: bytes) -> str:
    """A content digest, computed off the event loop."""
    return hashlib.sha256(data).hexdigest()


def _release_resources(
    part: _part.Part | None, directory: _recvdir.ReceiveDir | None
) -> None:
    """Delete a part file and close its directory in one worker call."""
    if part is not None:
        part.abort()
    if directory is not None:
        directory.close()


def _receiving_dir_error(directory: str, cause: str) -> InvalidArgumentError:
    return _policy.invalid_argument(
        f"the receiving directory {quote_untrusted(directory)} cannot be used: {cause}"
    )


def directory_path(policy: _policy.Policy, work_dir: str) -> str:
    """The receiving directory's configured path, for the engine's error texts."""
    value = policy.receive_dir or ".peers-received"
    if not os.path.isabs(value):
        value = os.path.join(work_dir, value)
    return value


def _expiry_text(seconds: float) -> str:
    moment = datetime.now(UTC) + timedelta(seconds=seconds)
    return moment.replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _not_found(offer_id: str) -> NotFoundError:
    return NotFoundError(code=Code.NOT_FOUND, message=f"no transfer {offer_id}")


def _write_reason(exc: BaseException) -> str:
    if isinstance(exc, _quota.NoSpace):
        return "no_space"
    text = str(exc).lower()
    if "space" in text or "enospc" in text:
        return "no_space"
    return "write_failed"
