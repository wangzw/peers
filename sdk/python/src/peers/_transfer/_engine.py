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
import threading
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
from .._localclient import _connection
from .._localpb import local_grpc, local_pb2
from .._status import Code
from .._types import FileEventKind, FileOffer, Transfer, TransferList, TransferState
from . import (
    _notice,
    _offercheck,
    _part,
    _policy,
    _quota,
    _records,
    _recvdir,
    _seal,
    _source,
)
from ._notice import quote_untrusted

EventReport = Callable[[FileEventKind, Transfer, str], None]
SendAnswer = Callable[[], Awaitable[None]]

# The dataclass field ``_Transfer.bytes`` shadows the built-in type inside the
# class body, so a second bytes field is annotated through this alias.
Bytes = bytes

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
class _PendingAnswer:
    """A result answer a dispatcher handler still owes after its report."""

    outcome: str
    reason: str
    security: bool
    message_id: str
    cleanup: asyncio.Future[None] | None
    done: asyncio.Future[None]
    task: asyncio.Task[None] | None = None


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
    # The highest verified (receiving) or acknowledged (sending) offset seen,
    # kept after the part or connection is released so a terminal transfer
    # keeps reporting its progress.
    verified: int = 0
    acked: int = 0
    state: TransferState = TransferState.HASHING
    reason: str = ""
    local_path: str = ""
    security_warning: bool = False
    delivery: str = ""
    # When the transfer ended, or None while it is active.
    ended: datetime | None = None
    sender_address: str = ""
    message_id: str = ""
    offer_sent: bool = False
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
    # Serializes every operation on this transfer's file resources (the source,
    # the part file and the receiving directory) in worker threads, so a close
    # waits for an in-flight read or write before it frees the descriptor.
    op_lock: threading.Lock = field(default_factory=threading.Lock)
    # Set once the transfer enters a terminal state, so closing can wait for a
    # publication that is still running.
    finished_event: asyncio.Event = field(default_factory=asyncio.Event)
    # The offer's own lifetime bound, kept so a failed accept restores it.
    offer_deadline: float | None = None
    # Channel transfer state: the sender's record rules, the ephemeral key
    # pair, the other side's public key and the current connection's session.
    sender_rules: _records.Sender | None = None
    private_key: _seal.EphemeralKey | None = None
    peer_public_key: Bytes = b""
    session: _seal.SealSession | None = None
    conn: Any = None
    # Direct-copy state: the private listener, the active Unix socket, the
    # receiver's path choice, and the sender's acknowledged offsets.
    direct_listener: Any = None
    direct_conn: Any = None
    direct_token: Bytes = b""
    direct_path: str = ""
    direct_choice: str = ""
    direct_ack_wait: asyncio.Event | None = None
    direct_ack_sent: bool = False
    direct_outcome_sent: bool = False
    direct_acked: bool = False
    direct_full: bool = False
    direct_timers_started: bool = False
    direct_tasks: list[asyncio.Task[Any]] = field(default_factory=list)
    channel_task: asyncio.Task[Any] | None = None
    awaiting_result: bool = False
    progress: float = 0.0
    accept_time: float = 0.0
    life_event: asyncio.Event = field(default_factory=asyncio.Event)
    channel_timers: list[asyncio.Task[None]] = field(default_factory=list)
    # The one engine-owned cleanup task of this transfer and the future its
    # callers await; set synchronously by the path that wins the ending.
    cleanup_done: asyncio.Future[None] | None = None
    terminal_emitted: bool = False
    hash_worker: asyncio.Future[Any] | None = None
    pending_answer: _PendingAnswer | None = None

    def public(self) -> Transfer:
        progress = self.acked
        if self.incoming:
            progress = self.verified
            part = self.part
            if part is not None:
                progress = max(progress, part.verified)
        elif self.sender_rules is not None:
            progress = max(progress, self.sender_rules.acked_offset)
        transferred = max(progress, self.bytes)
        return Transfer(
            offer_id=self.offer_id,
            peer=self.peer,
            name=self.name,
            sha256=self.sha256,
            incoming=self.incoming,
            size=self.size,
            bytes=transferred,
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
        self._cleanups: set[asyncio.Task[None]] = set()
        self._answer_sends: set[asyncio.Task[None]] = set()
        self._worker_waiting: set[asyncio.Task[Any]] = set()
        self._policy: _policy.Policy | None = None
        self._seq = 0
        self._closed = False
        self._announcing = True
        self._close_task: asyncio.Task[None] | None = None

    # -- public API ---------------------------------------------------------

    async def send_file(
        self, to: str, path: str, *, note: str = "", timeout: float | None = None
    ) -> FileOffer:
        """Check *path*, start hashing and offering in the background."""
        if self._closed:
            raise _policy.invalid_argument("the engine is closed")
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
        if self._closed:
            await asyncio.to_thread(source.close)
            raise _policy.invalid_argument("the engine is closed")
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
        if self._closed:
            raise _policy.invalid_argument("the engine is closed")
        record = self._incoming(offer_id)
        self._claim_decision(record)
        deadline = self._deadline(timeout)
        directory: _recvdir.ReceiveDir | None = None
        part: _part.Part | None = None
        direct_listener: _connection.DirectListener | None = None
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
            token = secrets.token_bytes(32)
            accept_time = _now()
            channel = record.delivery == _offercheck.DELIVERY_CHANNEL
            accept = local_pb2.FileMessage(
                offer_id=offer_id,
                accept=local_pb2.FileAccept(token=token),
            )
            key: _seal.EphemeralKey | None = None
            peer_public = b""
            direct_token = b""
            if channel:
                key = _seal.EphemeralKey.generate()
                if record.offer is not None:
                    peer_public = bytes(record.offer.key)
                accept.accept.key = key.public_bytes
                direct_token = secrets.token_bytes(32)
                try:
                    direct_listener = await self._run_thread(
                        _connection.create_direct_listener
                    )
                except OSError as exc:
                    self._logger.warning(
                        "direct copy unavailable; using the sealed channel: %s",
                        exc,
                    )
                if direct_listener is not None:
                    accept.accept.local_direct_copy.socket_path = direct_listener.path
                    accept.accept.local_direct_copy.token = direct_token
            if not self._claim_state(record, TransferState.ACCEPTED):
                if key is not None:
                    key.close()
                if direct_listener is not None:
                    await self._run_thread(direct_listener.close)
                raise _policy.invalid_argument(
                    f"transfer {offer_id} is {record.state.value}, "
                    "not waiting for a decision"
                )
            record.directory = directory
            record.receive_dir = directory.path
            record.part = part
            record.token = token
            record.accept_time = accept_time
            record.direct_listener = direct_listener
            record.direct_token = direct_token
            if key is not None:
                record.private_key = key
                record.peer_public_key = peer_public
            record.pending_decision = ""
            committed = True
            self._cancel_timer(record)
            # Bound the accepted state even if the caller cancels while the
            # accept is being sent: the token then expires after the window.
            self._start_timer(record, policy.resume_window, self._expire_token)
            message_id = str(uuid.uuid4())
            record.message_id = message_id

            def on_sent() -> None:
                if channel:
                    self._start_channel(record, sender=False)
                    if record.direct_listener is not None:
                        from . import _direct

                        _direct.start_receiver(self, record)

            future = await self._send_now_or_resend(
                record,
                accept,
                message_id,
                kind="accept",
                deadline=self._offer_deadline(record),
                timeout=send_timeout,
                on_sent=on_sent,
            )
            await self._await_cleanup(future)
            return directory.path
        except BaseException:
            if not committed:
                record.pending_decision = ""
                # Restore the offer's timer before the shielded cleanup, so a
                # second cancellation cannot skip it.
                self._restore_offer_timer(record)
                # One worker aborts the part and closes the directory, so a
                # second cancellation cannot skip the close.
                await self._run_thread(
                    _release_resources,
                    part,
                    directory,
                    None,
                    direct_listener,
                )
            raise

    async def decline_file(
        self, offer_id: str, *, note: str = "", timeout: float | None = None
    ) -> None:
        """Decline an offered transfer with ``declined`` and an optional note."""
        if self._closed:
            raise _policy.invalid_argument("the engine is closed")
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
            future = self._start_declined(record, "declined", note)
            await self._await_cleanup(future)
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
        future = self._definite(record, error, "decision")
        await self._await_cleanup(future)

    async def cancel_transfer(
        self, offer_id: str, *, timeout: float | None = None
    ) -> None:
        """Cancel an active transfer, telling the other side once."""
        if self._closed:
            raise _policy.invalid_argument("the engine is closed")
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
        future = self._start_local_end(
            record,
            TransferState.CANCELLED,
            "cancelled",
            event=FileEventKind.CANCELLED,
            result=("cancelled", "cancelled", False),
            result_deadline=deadline,
        )
        await self._await_cleanup(future)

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
        """End the transfers, await their cleanups within the bound, then stop
        the watchers and streams."""
        if self._closed:
            return
        self._closed = True
        for record in list(self._transfers.values()):
            self._cancel_timer(record)
        for record in list(self._transfers.values()):
            self._start_close_record(record)
        self._start_pending_answers()
        settled = await _wait_for(self._settle_cleanups(), CLOSE_TIMEOUT)
        if not settled:
            self._announcing = False
            tasks = list(self._cleanups) + list(self._answer_sends)
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
        await self._stop_watchers_and_streams()
        self._start_pending_answers()
        while self._cleanups or self._answer_sends:
            tasks = [
                task
                for task in list(self._cleanups) + list(self._answer_sends)
                if not task.done()
            ]
            if not tasks:
                break
            await asyncio.gather(*tasks, return_exceptions=True)
            self._start_pending_answers()
        for record in list(self._transfers.values()):
            if record.cleanup_done is None and not record.publishing:
                self._start_close_record(record)
        while self._cleanups:
            cleanups = list(self._cleanups)
            await asyncio.gather(*cleanups, return_exceptions=True)
        self._announcing = False
        self._prune_finished()

    def _start_pending_answers(self) -> None:
        for record in list(self._transfers.values()):
            pending = record.pending_answer
            if pending is not None:
                self._answer_task(record, pending)

    async def _settle_cleanups(self) -> None:
        """Wait until every cleanup has ended and no publication is pending."""
        while True:
            if self._closed:
                self._start_pending_answers()
            waiters: list[asyncio.Future[Any]] = []
            created: list[asyncio.Task[Any]] = []
            for record in list(self._transfers.values()):
                future = record.cleanup_done
                if future is not None:
                    if not future.done():
                        waiters.append(future)
                elif record.publishing:
                    waiter = asyncio.ensure_future(record.finished_event.wait())
                    created.append(waiter)
                    waiters.append(waiter)
                pending = record.pending_answer
                if pending is not None and pending.task is not None:
                    if not pending.task.done():
                        waiters.append(pending.task)
            if not waiters:
                return
            try:
                await asyncio.wait(waiters)
            finally:
                for task in created:
                    if not task.done():
                        task.cancel()
                if created:
                    await asyncio.gather(*created, return_exceptions=True)

    async def _stop_watchers_and_streams(self) -> None:
        """Cancel and await every watcher and stream the engine holds."""
        tasks: set[asyncio.Task[Any]] = set()
        tasks.update(self._tasks)
        tasks.update(self._timers)
        for record in list(self._transfers.values()):
            tasks.update(record.channel_timers)
            tasks.update(record.direct_tasks)
            conn = record.conn
            if conn is not None:
                tasks.update(getattr(conn, "timers", ()))
                tasks.update(getattr(conn, "workers", ()))
        tasks.discard(asyncio.current_task())
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        for record in list(self._transfers.values()):
            if record.conn is not None:
                await self._close_channel(record, terminal=True)

    async def _best_effort(self, to: str, message: local_pb2.FileMessage) -> None:
        try:
            await self._send_file_message(to, message, str(uuid.uuid4()))
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self._logger.warning("closing message could not be sent: %s", exc)

    def _lifetime(self) -> float:
        return self._policy.offer_lifetime if self._policy is not None else 30.0

    def _resume(self) -> float:
        return self._policy.resume_window if self._policy is not None else 300.0

    async def wait_settled(self, timeout: float = 5.0) -> None:
        """Wait until every background task the engine started has ended.

        The bound makes a task that a test never wakes fail rather than hang.
        """
        while True:
            pending = set(self._tasks) | set(self._cleanups) | set(self._answer_sends)
            if not pending:
                return
            _done, still = await asyncio.wait(list(pending), timeout=timeout)
            if still:
                raise AssertionError("the engine did not settle")

    # -- delivery handling --------------------------------------------------

    async def handle_delivery(self, delivery: local_pb2.Delivery) -> SendAnswer:
        """Act on one file delivery; the returned coroutine sends any answer."""
        if self._closed:
            return _noop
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
        self._report_offer_sent(record)
        self._cancel_timer(record)
        if delivery.sender_unique_address:
            record.peer = delivery.sender_unique_address
        record.token = bytes(message.accept.token)
        record.accept_time = _now()
        record.state = TransferState.ACCEPTED
        self._emit(FileEventKind.ACCEPTED, record)
        if record.delivery == _offercheck.DELIVERY_CHANNEL:
            record.peer_public_key = bytes(message.accept.key)
            if message.accept.HasField("local_direct_copy"):
                direct = message.accept.local_direct_copy
                record.direct_path = direct.socket_path
                record.direct_token = bytes(direct.token)

                async def start_direct() -> None:
                    if not self._channel_live(record):
                        return
                    self._start_timer(
                        record, self._resume(), self._expire_accepted_channel
                    )
                    from . import _direct

                    _direct.start_sender(self, record)

                return start_direct
            if (
                len(record.peer_public_key) != _seal.KEY_BYTES
                or record.private_key is None
            ):
                future = self._start_fail_outgoing(
                    record, "protocol_error", announce=False
                )
                if future is None:
                    return _noop
                return self._pending_answer(
                    record, "failed", "protocol_error", False, future
                )
            if record.sender_rules is None:
                record.sender_rules = _records.Sender(size=record.size)

            async def start_channel() -> None:
                if not self._channel_live(record):
                    return
                self._start_timer(record, self._resume(), self._expire_accepted_channel)
                self._start_channel(record, sender=True)

            return start_channel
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
                future = self._start_fail_outgoing(record, "source_changed")
                await self._await_cleanup(future)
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
        if record.state is TransferState.OFFERED:
            self._report_offer_sent(record)
        future = self._start_declined(
            record, message.decline.reason, message.decline.note
        )
        await self._await_cleanup(future)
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
            future = self._start_fail_incoming(
                record,
                "token_rejected",
                local_pb2.AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED,
            )
            if future is None:
                return _noop
            return self._pending_answer(
                record, "failed", "token_rejected", True, future
            )
        if len(raw) != record.size:
            future = self._start_fail_incoming(
                record,
                "size_mismatch",
                local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH,
            )
            if future is None:
                return _noop
            return self._pending_answer(record, "failed", "size_mismatch", True, future)
        published: str | None = None
        error: BaseException | None = None
        terminal_recheck = False
        completed: asyncio.Future[None] | None = None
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
                        await self._run_thread(
                            _locked, record.op_lock, record.part.write_at, 0, raw
                        )
                    if record.state is not TransferState.TRANSFERRING or self._closed:
                        pass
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
                        completed = self._start_complete_received(
                            record, published, announce=False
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
        if completed is not None:
            return self._pending_answer(record, "completed", "", False, completed)
        if record.state is not TransferState.TRANSFERRING:
            # An ending arrived while the write ran; its cleanup drops the part.
            return _noop
        if error is not None:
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
            future = self._start_fail_incoming(record, reason, audit)
            if future is None:
                return _noop
            return self._pending_answer(record, "failed", reason, security, future)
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
        self._start_complete_received(record, path)

    async def _handle_result(self, message: local_pb2.FileMessage) -> SendAnswer:
        record = self._transfers.get(message.offer_id)
        if record is None or record.state in _TERMINAL or record.publishing:
            return _noop
        if not _offercheck.check_reply(message):
            return _noop
        result = message.result
        future: asyncio.Future[None] | None = None
        if result.outcome == "completed":
            if record.incoming:
                return _noop
            if self._claim_end(record, TransferState.COMPLETED, ""):
                record.bytes = int(result.bytes) or record.size
                steps = self._cleanup_steps(record, event=FileEventKind.COMPLETED)
                future = self._start_cleanup(record, steps)
        elif result.outcome == "failed":
            if self._claim_end(
                record,
                TransferState.FAILED,
                result.reason,
                security=result.reason in _SECURITY,
            ):
                steps = self._cleanup_steps(record, event=FileEventKind.FAILED)
                future = self._start_cleanup(record, steps)
        elif result.outcome == "cancelled":
            future = self._start_local_end(
                record,
                TransferState.CANCELLED,
                "cancelled",
                event=FileEventKind.CANCELLED,
            )
        elif result.outcome == "expired":
            future = self._start_local_end(
                record,
                TransferState.EXPIRED,
                "expired",
                event=FileEventKind.EXPIRED,
            )
        await self._await_cleanup(future)
        return _noop

    # -- transitions --------------------------------------------------------

    async def _hash_and_send(self, record: _Transfer, policy: _policy.Policy) -> None:
        source = record.source
        if source is None:
            return

        aborted = threading.Event()

        def hash_and_offer() -> local_pb2.FileOffer:
            try:
                source.hash()
                return source.offer()
            finally:
                if aborted.is_set():
                    if record.source is source:
                        record.source = None
                    try:
                        source.close()
                    except OSError:
                        pass
                    if record.hash_worker is worker:
                        record.hash_worker = None

        worker: asyncio.Future[Any] = asyncio.ensure_future(
            asyncio.to_thread(hash_and_offer)
        )
        record.hash_worker = worker

        def source_done(finished: asyncio.Future[Any]) -> None:
            if finished.cancelled():
                aborted.set()
                return
            if record.hash_worker is worker:
                record.hash_worker = None
            finished.exception()
            if self._closed or record.state in _TERMINAL:
                if record.source is source:
                    record.source = None
                try:
                    source.close()
                except OSError:
                    pass

        worker.add_done_callback(source_done)
        try:
            offer = await asyncio.shield(worker)
        except asyncio.CancelledError:
            raise
        except _source.SourceChanged as exc:
            self._start_fail_outgoing(record, "source_changed")
            self._logger.warning("file source changed: %s", exc)
            return
        except BaseException as exc:
            self._start_fail_incoming(record, "connection_lost", None)
            self._logger.warning("file could not be hashed: %s", exc)
            return
        if self._closed or record.state in _TERMINAL:
            return
        offer.expires_in_ms = int(policy.offer_lifetime * 1000)
        record.expires_text = _expiry_text(policy.offer_lifetime)
        if record.delivery == _offercheck.DELIVERY_CHANNEL:
            key = _seal.EphemeralKey.generate()
            record.private_key = key
            record.sender_rules = _records.Sender(size=offer.size)
            offer.key = key.public_bytes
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
        on_sent: Callable[[], None] | None = None,
    ) -> bool:
        delay = RESEND_BASE
        while True:
            if self._closed:
                return False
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
                    self._give_up(record, kind)
                    return False
                await _sleep(delay)
            error = await self._attempt(record, message, message_id)
            if error is None:
                if kind == "offer":
                    self._report_offer_sent(record)
                if on_sent is not None:
                    on_sent()
                return True
            if not _retryable(error):
                self._definite(record, error, kind)
                return False
            if kind == "offer":
                self._report_offer_sent(record)
                if record.state is not TransferState.OFFERED:
                    # A reply answered the offer during this attempt.
                    return True
            if _now() + delay > deadline:
                self._give_up(record, kind)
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
        on_sent: Callable[[], None] | None = None,
    ) -> asyncio.Future[None] | None:
        error = await self._attempt(record, message, message_id, timeout=timeout)
        if error is None:
            if on_sent is not None:
                on_sent()
            return None
        if _retryable(error):
            self._spawn(
                self._deliver(
                    record,
                    message,
                    message_id,
                    kind=kind,
                    deadline=deadline,
                    first_sleep=True,
                    on_sent=on_sent,
                )
            )
            return None
        return self._definite(record, error, kind)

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

    def _definite(
        self, record: _Transfer, error: BaseException, kind: str
    ) -> asyncio.Future[None] | None:
        if record.state in _TERMINAL:
            return None
        if kind == "offer" and record.state is not TransferState.OFFERED:
            # A reply moved the offer on while its send was in flight.
            return None
        if kind == "offer" and isinstance(error, BusyError):
            return self._start_declined(record, "busy")
        if kind in ("offer", "accept", "decision"):
            return self._start_expire(record)
        return self._start_fail_outgoing(record, "connection_lost")

    def _give_up(self, record: _Transfer, kind: str) -> asyncio.Future[None] | None:
        if record.state in _TERMINAL:
            return None
        if kind in ("offer", "accept", "decision"):
            return self._start_expire(record)
        return self._start_fail_outgoing(record, "connection_lost")

    async def _expire_offer(self, record: _Transfer) -> None:
        if record.state is not TransferState.OFFERED or record.pending_decision:
            return
        self._start_expire(record, decline=record.incoming)

    async def _expire_token(self, record: _Transfer) -> None:
        if record.state is TransferState.ACCEPTED:
            self._start_expire(record, tell=True)

    async def _result_timeout(self, record: _Transfer) -> None:
        if record.state in (TransferState.ACCEPTED, TransferState.TRANSFERRING):
            self._start_fail_outgoing(record, "connection_lost")

    async def _transfer_timeout(self, record: _Transfer) -> None:
        if record.state is TransferState.TRANSFERRING:
            self._start_fail_incoming(record, "connection_lost", None)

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

    def _claim_end(
        self,
        record: _Transfer,
        state: TransferState,
        reason: str,
        *,
        security: bool = False,
    ) -> bool:
        """Claim a transfer's end in one synchronous step.

        The first caller wins; every later path re-checks and returns False.
        """
        if record.publishing or record.state in _TERMINAL:
            return False
        self._remember_progress(record)
        record.state = state
        record.reason = reason
        record.security_warning = security
        record.life_event.set()
        return True

    def _claim_completed(self, record: _Transfer) -> bool:
        """Claim a completed publication, which began while publishing."""
        if record.state in _TERMINAL or record.cleanup_done is not None:
            return False
        self._remember_progress(record)
        record.publishing = False
        record.state = TransferState.COMPLETED
        record.reason = ""
        record.security_warning = False
        record.life_event.set()
        return True

    def _claim_state(self, record: _Transfer, state: TransferState) -> bool:
        if record.publishing or record.state in _TERMINAL:
            return False
        record.state = state
        return True

    def _track(self, task: asyncio.Task[Any]) -> asyncio.Task[Any]:
        """Keep a watcher or stream task so closing cancels and awaits it."""
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def _await_cleanup(self, future: asyncio.Future[None] | None) -> bool:
        """Wait for a transfer's cleanup; only this caller's cancellation ends
        this wait early, and a cleanup cancelled by close resolves the future."""
        if future is None:
            return False
        await asyncio.shield(future)
        return True

    def _may_announce(self, allow_when_closing: bool = False) -> bool:
        return self._announcing

    def _pending_answer(
        self,
        record: _Transfer,
        outcome: str,
        reason: str,
        security: bool,
        cleanup: asyncio.Future[None] | None,
    ) -> SendAnswer:
        """Answer a file message after its delivery report, unless close takes
        the result over within its closing bound."""
        pending = _PendingAnswer(
            outcome=outcome,
            reason=reason,
            security=security,
            message_id=str(uuid.uuid4()),
            cleanup=cleanup,
            done=asyncio.get_running_loop().create_future(),
        )
        record.pending_answer = pending

        async def send() -> None:
            self._answer_task(record, pending)
            await self._await_cleanup(pending.done)

        return send

    def _answer_task(
        self, record: _Transfer, pending: _PendingAnswer
    ) -> asyncio.Task[None] | None:
        if pending.task is not None:
            return pending.task
        if pending.done.done():
            return None
        task: asyncio.Task[None] = asyncio.get_running_loop().create_task(
            self._send_pending_answer(record, pending)
        )
        pending.task = task
        self._answer_sends.add(task)

        def finished(done_task: asyncio.Task[None]) -> None:
            self._answer_sends.discard(done_task)
            if not done_task.cancelled():
                done_task.exception()
            if not pending.done.done():
                pending.done.set_result(None)

        task.add_done_callback(finished)
        return task

    async def _send_pending_answer(
        self, record: _Transfer, pending: _PendingAnswer
    ) -> None:
        try:
            await self._await_cleanup(pending.cleanup)
            if not self._may_announce():
                return
            message = local_pb2.FileMessage(
                offer_id=record.offer_id,
                result=local_pb2.FileResult(
                    outcome=pending.outcome,
                    reason=pending.reason,
                    bytes=record.bytes,
                    security_warning=pending.security,
                ),
            )
            if self._closed:
                await self._best_effort(record.peer, message)
            else:
                await self._send_now_or_resend(
                    record,
                    message,
                    pending.message_id,
                    kind="result",
                    deadline=_now() + self._resume(),
                )
        finally:
            if not pending.done.done():
                pending.done.set_result(None)

    def _start_cleanup(
        self,
        record: _Transfer,
        steps: Callable[[], Awaitable[None]],
    ) -> asyncio.Future[None]:
        """Start the transfer's one engine-owned cleanup task."""
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        record.cleanup_done = future

        async def run() -> None:
            try:
                await steps()
            except asyncio.CancelledError:
                raise
            except BaseException as exc:
                self._logger.warning("file transfer cleanup failed: %s", exc)
            finally:
                if not future.done():
                    future.set_result(None)

        task: asyncio.Task[None] = asyncio.get_running_loop().create_task(run())
        self._cleanups.add(task)

        def done(finished: asyncio.Task[None]) -> None:
            self._cleanups.discard(finished)
            if not finished.cancelled():
                finished.exception()
            if not future.done():
                future.set_result(None)

        task.add_done_callback(done)
        return future

    def _cleanup_steps(
        self,
        record: _Transfer,
        *,
        event: FileEventKind | None,
        result: tuple[str, str, bool] | None = None,
        decline: tuple[str, str] | None = None,
        audit: int | None = None,
        force_release: bool = False,
        close_source: bool = True,
        send_when_closing: bool = False,
        best_effort: bool = False,
        reset_decision: bool = False,
        result_deadline: float | None = None,
        pre: Callable[[], Awaitable[None]] | None = None,
    ) -> Callable[[], Awaitable[None]]:
        """Build the cleanup steps shared by the ending paths."""

        async def steps() -> None:
            try:
                if reset_decision:
                    record.pending_decision = ""
                if pre is not None:
                    await pre()
                self._cancel_timer(record)
                ack_wait = record.direct_ack_wait
                if ack_wait is not None:
                    await ack_wait.wait()
                has_direct = (
                    record.direct_conn is not None
                    or record.direct_listener is not None
                    or record.direct_tasks
                )
                if has_direct:
                    from . import _direct

                    await _direct.cancel_tasks(self, record)
                if record.channel_task is not None and (
                    record.direct_choice == "direct" or record.direct_ack_sent
                ):
                    from . import _direct

                    await _direct._stop_channel(self, record)
                announced = result is not None and self._may_announce(send_when_closing)
                if (
                    record.incoming
                    and (record.direct_choice == "direct" or record.direct_ack_sent)
                    and record.direct_conn is not None
                    and record.state in (TransferState.CANCELLED, TransferState.EXPIRED)
                ):
                    from . import _direct

                    outcome = (
                        "cancelled"
                        if record.state is TransferState.CANCELLED
                        else "expired"
                    )
                    await _direct._send_terminal_outcome(
                        record, record.direct_conn, outcome, record.reason or outcome, 0
                    )
                result_sent = False
                if announced and result is not None and record.direct_conn is not None:
                    outcome, reason, security = result
                    if best_effort:
                        await self._send_result_best_effort(
                            record, outcome, reason, security
                        )
                    else:
                        await self._notify_result(
                            record,
                            outcome,
                            reason,
                            security,
                            timeout=self._remaining(result_deadline),
                        )
                    result_sent = True
                await self._close_channel(record, terminal=True)
                await self._release(record, force=force_release)
                if close_source:
                    await self._close_source(record)
                if audit is not None:
                    await self._audit(audit, record.offer_id)
                if announced and result is not None and not result_sent:
                    outcome, reason, security = result
                    if best_effort:
                        await self._send_result_best_effort(
                            record, outcome, reason, security
                        )
                    else:
                        await self._notify_result(
                            record,
                            outcome,
                            reason,
                            security,
                            timeout=self._remaining(result_deadline),
                        )
                if decline is not None and self._may_announce(send_when_closing):
                    await self._send_decline_best_effort(record, decline[0], decline[1])
            finally:
                try:
                    await self._close_channel(record, terminal=True)
                    await self._release(record, force=force_release)
                    if close_source:
                        await self._close_source(record)
                finally:
                    if event is not None:
                        self._emit_terminal(event, record)

        return steps

    def _start_expire(
        self, record: _Transfer, *, tell: bool = False, decline: bool = False
    ) -> asyncio.Future[None] | None:
        if not self._claim_end(record, TransferState.EXPIRED, "expired"):
            return None
        steps = self._cleanup_steps(
            record,
            event=FileEventKind.EXPIRED,
            result=("expired", "expired", False) if tell else None,
            decline=("expired", "") if decline else None,
            reset_decision=True,
        )
        return self._start_cleanup(record, steps)

    def _start_fail_outgoing(
        self, record: _Transfer, reason: str, *, announce: bool = True
    ) -> asyncio.Future[None] | None:
        was_active = record.state in _ACTIVE
        if not self._claim_end(
            record, TransferState.FAILED, reason, security=reason in _SECURITY
        ):
            return None
        steps = self._cleanup_steps(
            record,
            event=FileEventKind.FAILED,
            result=("failed", reason, False) if was_active and announce else None,
        )
        return self._start_cleanup(record, steps)

    def _start_fail_incoming(
        self,
        record: _Transfer,
        reason: str,
        audit_kind: int | None = None,
        *,
        security: bool | None = None,
        result: tuple[str, str, bool] | None = None,
        best_effort: bool = False,
        pre: Callable[[], Awaitable[None]] | None = None,
    ) -> asyncio.Future[None] | None:
        is_security = reason in _SECURITY if security is None else security
        if not self._claim_end(
            record, TransferState.FAILED, reason, security=is_security
        ):
            return None
        steps = self._cleanup_steps(
            record,
            event=FileEventKind.FAILED,
            result=result,
            audit=audit_kind,
            best_effort=best_effort,
            pre=pre,
        )
        return self._start_cleanup(record, steps)

    def _start_local_end(
        self,
        record: _Transfer,
        state: TransferState,
        reason: str,
        *,
        event: FileEventKind | None = None,
        result: tuple[str, str, bool] | None = None,
        best_effort: bool = False,
        send_when_closing: bool = False,
        result_deadline: float | None = None,
    ) -> asyncio.Future[None] | None:
        if not self._claim_end(record, state, reason):
            return None
        steps = self._cleanup_steps(
            record,
            event=event,
            result=result,
            best_effort=best_effort,
            send_when_closing=send_when_closing,
            result_deadline=result_deadline,
        )
        return self._start_cleanup(record, steps)

    def _start_declined(
        self, record: _Transfer, reason: str, note: str = ""
    ) -> asyncio.Future[None] | None:
        if not self._claim_end(record, TransferState.DECLINED, reason):
            return None
        record.pending_decision = ""
        record.decline_note = note
        steps = self._cleanup_steps(
            record, event=FileEventKind.DECLINED, reset_decision=True
        )
        return self._start_cleanup(record, steps)

    def _start_abort_end(
        self, record: _Transfer, reason: str
    ) -> asyncio.Future[None] | None:
        if not self._claim_end(
            record, TransferState.FAILED, reason, security=reason in _SECURITY
        ):
            return None
        steps = self._cleanup_steps(
            record, event=FileEventKind.FAILED, force_release=True
        )
        return self._start_cleanup(record, steps)

    def _start_complete_received(
        self, record: _Transfer, path: str, *, announce: bool = True
    ) -> asyncio.Future[None] | None:
        if not self._claim_completed(record):
            return None
        record.part = None
        record.bytes = record.size
        record.local_path = path
        record.completed_result = ("completed", "", False)
        steps = self._cleanup_steps(
            record,
            event=FileEventKind.RECEIVED,
            result=("completed", "", False) if announce else None,
            send_when_closing=True,
        )
        return self._start_cleanup(record, steps)

    def _start_close_record(self, record: _Transfer) -> None:
        """End a transfer the closing engine still holds."""
        if record.cleanup_done is not None or record.publishing:
            return
        if record.state is TransferState.HASHING:
            if self._claim_end(record, TransferState.CANCELLED, "cancelled"):
                steps = self._cleanup_steps(record, event=FileEventKind.CANCELLED)
                self._start_cleanup(record, steps)
            return
        if record.state in _TERMINAL:
            return
        if record.incoming and record.state is TransferState.OFFERED:
            if not self._claim_end(record, TransferState.DECLINED, "receiver_gone"):
                return
            record.pending_decision = ""
            steps = self._cleanup_steps(
                record,
                event=FileEventKind.DECLINED,
                decline=("receiver_gone", ""),
                send_when_closing=True,
                reset_decision=True,
            )
            self._start_cleanup(record, steps)
            return
        if not self._claim_end(record, TransferState.CANCELLED, "cancelled"):
            return
        steps = self._cleanup_steps(
            record,
            event=FileEventKind.CANCELLED,
            result=("cancelled", "cancelled", False),
            send_when_closing=True,
            best_effort=True,
        )
        self._start_cleanup(record, steps)

    async def _notify_result(
        self,
        record: _Transfer,
        outcome: str,
        reason: str,
        security: bool,
        *,
        timeout: float | None = None,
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
            timeout=timeout,
        )

    async def _send_result_best_effort(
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
        await self._best_effort(record.peer, message)

    async def _send_decline_best_effort(
        self, record: _Transfer, reason: str, note: str
    ) -> None:
        message = local_pb2.FileMessage(
            offer_id=record.offer_id,
            decline=local_pb2.FileDecline(reason=reason, note=note),
        )
        await self._best_effort(record.peer, message)

    async def _release(self, record: _Transfer, *, force: bool = False) -> None:
        """Delete the part file and close the directory off the event loop."""
        if record.publishing and not force:
            return
        self._remember_progress(record)
        part = record.part
        directory = record.directory
        record.part = None
        record.directory = None
        if part is not None or directory is not None:
            # One worker does both, so a cancellation cannot skip the close.
            await self._run_thread(_release_resources, part, directory, record.op_lock)

    async def _close_source(self, record: _Transfer) -> None:
        if record.hash_worker is not None:
            return
        source = record.source
        record.source = None
        if source is not None:
            await self._run_thread(_locked, record.op_lock, source.close)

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
        self,
        record: _Transfer,
        outcome: str,
        reason: str,
        security: bool,
        *,
        cleanup: asyncio.Future[None] | None = None,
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
            await self._await_cleanup(cleanup)
            if self._closed and not self._announcing:
                return
            await self._send_now_or_resend(
                record,
                message,
                message_id,
                kind="result",
                deadline=_now() + self._resume(),
            )

        return send

    # -- channel transfers --------------------------------------------------

    def _channel_live(self, record: _Transfer) -> bool:
        """Whether a channel transfer may still open a stream."""
        return (
            not self._closed
            and record.direct_choice != "direct"
            and record.state
            in (
                TransferState.ACCEPTED,
                TransferState.TRANSFERRING,
            )
        )

    async def _channel_wait(self, record: _Transfer, delay: float) -> bool:
        """Sleep *delay*, returning False when the transfer ended first."""
        sleep = asyncio.ensure_future(_sleep(delay))
        life = asyncio.ensure_future(record.life_event.wait())
        for task in (sleep, life):
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
        try:
            done, _ = await asyncio.wait(
                {sleep, life}, return_when=asyncio.FIRST_COMPLETED
            )
        finally:
            for task in (sleep, life):
                task.cancel()
                task.add_done_callback(_discard_task)
        return sleep in done and life not in done and not self._closed

    async def _close_channel(
        self, record: _Transfer, *, terminal: bool = False
    ) -> None:
        """Drop a channel connection's stream and session.

        A dropped connection keeps the transfer's timers, its key pair and its
        life; ``terminal`` also ends them.
        """
        self._remember_progress(record)
        current = asyncio.current_task()
        if terminal:
            record.life_event.set()
            others = [t for t in record.channel_timers if t is not current]
            for task in others:
                task.cancel()
            if others:
                await asyncio.gather(*others, return_exceptions=True)
            record.channel_timers = [t for t in record.channel_timers if t is current]
        channel = record.channel_task
        if channel is not None and channel is not current:
            record.channel_task = None
            channel.cancel()
            if channel not in self._worker_waiting:
                await asyncio.gather(channel, return_exceptions=True)
        session = record.session
        record.session = None
        if session is not None:
            session.close()
        if terminal:
            key = record.private_key
            record.private_key = None
            if key is not None:
                key.close()
        conn = record.conn
        if conn is not None:
            await conn.close()
            if record.conn is conn:
                record.conn = None
        if terminal:
            await self._close_direct(record)

    async def _close_direct(self, record: _Transfer) -> None:
        """Cancel direct-copy work and close its sockets and listener."""
        from . import _direct

        await _direct.close(self, record)

    def _remember_progress(self, record: _Transfer) -> None:
        """Keep the progress a record still reports after its resources go."""
        if record.incoming:
            part = record.part
            if part is not None and part.verified > record.verified:
                record.verified = part.verified
        elif record.sender_rules is not None:
            acked = record.sender_rules.acked_offset
            if acked > record.acked:
                record.acked = acked

    def _mark_progress(self, record: _Transfer) -> None:
        self._remember_progress(record)
        record.progress = _now()

    def _stall_timeout(self) -> float:
        return self._policy.stall_timeout if self._policy is not None else 120.0

    def _start_channel(self, record: _Transfer, *, sender: bool) -> None:
        from . import _channel

        if not self._channel_live(record):
            return
        coroutine = (
            _channel.run_sender(self, record)
            if sender
            else _channel.run_receiver(self, record)
        )
        task = self._track(asyncio.get_running_loop().create_task(coroutine))
        record.channel_task = task

        def done(finished: asyncio.Task[Any]) -> None:
            if record.channel_task is finished:
                record.channel_task = None

        task.add_done_callback(done)

    def _start_channel_failed(self, record: _Transfer, reason: str) -> None:
        """Claim a channel transfer's lifetime failure and hand off its cleanup."""
        if not self._channel_live(record) or record.publishing:
            return
        if record.incoming:
            self._start_fail_incoming(
                record,
                reason,
                None,
                result=("failed", reason, False),
            )
        else:
            self._start_fail_outgoing(record, reason)

    async def _expire_accepted_channel(self, record: _Transfer) -> None:
        """Expire an accepted channel transfer that never received a Ready."""
        if record.state is TransferState.ACCEPTED:
            self._start_expire(record, tell=True)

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
                self._give_up(record, "decision")
                return
            if _now() + delay > deadline:
                self._give_up(record, "decision")
                return
            await _sleep(delay)
            error = await self._attempt(record, message, message_id)
            if error is None:
                self._start_declined(record, "declined", note)
                return
            if not _retryable(error):
                self._definite(record, error, "decision")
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

    def _report_offer_sent(self, record: _Transfer) -> None:
        """Report the once-only offer_sent event for an offered transfer."""
        if record.offer_sent or record.state is not TransferState.OFFERED:
            return
        record.offer_sent = True
        self._emit(FileEventKind.OFFER_SENT, record)

    def _emit_terminal(self, kind: FileEventKind, record: _Transfer) -> None:
        if record.terminal_emitted:
            return
        record.terminal_emitted = True
        self._emit(kind, record)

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
        current = asyncio.current_task()
        if current is not None:
            self._worker_waiting.add(current)
        try:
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
                        self._logger.warning(
                            "cleanup after cancellation failed: %s", exc
                        )
                raise
        finally:
            if current is not None:
                self._worker_waiting.discard(current)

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


def _discard_task(task: asyncio.Future[Any]) -> None:
    """Retrieve a task's outcome so a cancelled wait is not reported."""
    if not task.cancelled():
        task.exception()


def _release_resources(
    part: _part.Part | None,
    directory: _recvdir.ReceiveDir | None,
    lock: threading.Lock | None = None,
    listener: Any = None,
) -> None:
    """Delete a part file and close its directory in one worker call.

    The transfer's operation lock is taken first, so an in-flight read or
    write finishes before the descriptors close.
    """

    def release() -> None:
        if part is not None:
            part.abort()
        if directory is not None:
            directory.close()
        if listener is not None:
            listener.close()

    if lock is None:
        release()
        return
    with lock:
        release()


def _locked(
    lock: threading.Lock, function: Callable[..., Any], *args: Any, **kwargs: Any
) -> Any:
    """Run *function* under the transfer's file-operation lock."""
    with lock:
        return function(*args, **kwargs)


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
