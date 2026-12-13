"""The file-transfer engine behind one agent's file API.

The engine offers files, runs the receiver's offer check and policy filter,
accepts, declines and cancels transfers, delivers content inline, verifies it
and reports every state change to the SDK.  It is the Python form of
design-sdk-transfer.md behind the SDK's file API; every file-system call is
made off the event loop and the transfer table changes only on it.
"""

from __future__ import annotations

import asyncio
import hmac
import logging
import os
import secrets
import uuid
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from typing import Any, cast

from grpclib.exceptions import GRPCError

from .._errors import (
    BusyError,
    NotFoundError,
    QuotaExceededError,
    map_broker_error,
)
from .._localpb import local_grpc, local_pb2
from .._status import Code
from .._types import FileEventKind, FileOffer, Transfer, TransferList, TransferState
from . import _offercheck, _part, _policy, _quota, _recvdir, _source
from ._notice import quote_untrusted

EventReport = Callable[[FileEventKind, Transfer], None]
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
    sender_address: str = ""
    message_id: str = ""
    source: _source.Source | None = None
    offer: local_pb2.FileOffer | None = None
    directory: _recvdir.ReceiveDir | None = None
    part: _part.Part | None = None
    content_sent: bool = False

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
    ) -> None:
        self._agent_id = agent_id
        self._stub = stub
        self._logger = logger
        self._report = report or (lambda kind, transfer: None)
        self._has_file_handler = has_file_handler
        self._work_dir = os.getcwd() if work_dir is None else work_dir
        self._transfers: dict[str, _Transfer] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._closed = False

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
        if record.state is not TransferState.OFFERED:
            raise _policy.invalid_argument(
                f"transfer {offer_id} is {record.state.value}, "
                "not waiting for a decision"
            )
        deadline = self._deadline(timeout)
        try:
            policy = await self._get_policy(self._remaining(deadline))
        except _DeadlineExpired as exc:
            raise TimeoutError(exc.cause) from exc
        except _policy.PolicyError as exc:
            raise _policy.invalid_argument(f"file policy unavailable: {exc}") from exc
        reports: list[tuple[int, str]] = []

        def collect(kind: int, detail: str) -> None:
            reports.append((kind, detail))

        try:
            directory = await asyncio.to_thread(
                _recvdir.open_receive_dir,
                policy,
                work_dir=self._work_dir,
                create=True,
                report=collect,
            )
        except _recvdir.DirError as exc:
            raise _policy.invalid_argument(
                "the receiving directory "
                f"{quote_untrusted(directory_path(policy, self._work_dir))} "
                f"cannot be used: {exc.cause}"
            ) from exc
        try:
            reservation = await asyncio.to_thread(
                directory.reserve, record.size, policy
            )
            part = await asyncio.to_thread(directory.create_part, reservation)
        except _quota.QuotaShort as exc:
            directory.close()
            raise QuotaExceededError(
                code=Code.QUOTA_EXCEEDED, message=exc.text
            ) from exc
        except _part.WriteFailed as exc:
            directory.close()
            raise QuotaExceededError(
                code=Code.QUOTA_EXCEEDED, message=_cause(exc)
            ) from exc
        finally:
            await self._flush(reports)
        record.directory = directory
        record.part = part
        record.token = secrets.token_bytes(32)
        record.state = TransferState.ACCEPTED
        accept = local_pb2.FileMessage(
            offer_id=offer_id,
            accept=local_pb2.FileAccept(token=record.token),
        )
        message_id = str(uuid.uuid4())
        record.message_id = message_id
        try:
            await self._send_file_message(
                record.peer, accept, message_id, timeout=self._remaining(deadline)
            )
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            await self._send_failed(record, _map_error(exc))
        return directory.path

    async def decline_file(
        self, offer_id: str, *, note: str = "", timeout: float | None = None
    ) -> None:
        """Decline an offered transfer with ``declined`` and an optional note."""
        record = self._incoming(offer_id)
        if record.state is not TransferState.OFFERED:
            raise _policy.invalid_argument(
                f"transfer {offer_id} is {record.state.value}, "
                "not waiting for a decision"
            )
        message = local_pb2.FileMessage(
            offer_id=offer_id,
            decline=local_pb2.FileDecline(reason="declined", note=note),
        )
        record.state = TransferState.DECLINED
        record.reason = "declined"
        await self._send_file_message(
            record.peer, message, str(uuid.uuid4()), timeout=timeout
        )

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
        await self._end_local(record, TransferState.CANCELLED, "cancelled")
        result = local_pb2.FileMessage(
            offer_id=offer_id,
            result=local_pb2.FileResult(outcome="cancelled", reason="cancelled"),
        )
        await self._send_file_message(
            record.peer, result, str(uuid.uuid4()), timeout=timeout
        )

    def transfers(self) -> TransferList:
        """The agent's incoming and outgoing transfers."""
        incoming = [
            record.public() for record in self._transfers.values() if record.incoming
        ]
        outgoing = [
            record.public()
            for record in self._transfers.values()
            if not record.incoming
        ]
        return TransferList(incoming=incoming, outgoing=outgoing)

    async def close(self) -> None:
        """Stop the engine's background work."""
        self._closed = True
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)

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
        except _policy.PolicyError:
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
            directory = await asyncio.to_thread(
                _recvdir.open_receive_dir,
                policy,
                work_dir=self._work_dir,
                create=False,
                report=collect,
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
            reservation = await asyncio.to_thread(directory.reserve, offer.size, policy)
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
        )
        self._transfers[message.offer_id] = record
        self._emit(FileEventKind.OFFERED, record)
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
        record.token = bytes(message.accept.token)
        record.state = TransferState.ACCEPTED
        self._emit(FileEventKind.ACCEPTED, record)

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
            try:
                await self._send_file_message(
                    record.peer,
                    content,
                    message_id,
                    timeout=_policy.READY_TIMEOUT,
                )
            except BaseException as exc:
                await self._send_failed(record, _map_error(exc))
                return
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
        self._emit(FileEventKind.DECLINED, record)
        return _noop

    async def _handle_content(self, message: local_pb2.FileMessage) -> SendAnswer:
        record = self._transfers.get(message.offer_id)
        if record is None or not record.incoming:
            return _noop
        content = message.content
        token = bytes(content.token)
        if record.part is None or not hmac.compare_digest(record.token, token):
            await self._fail_incoming(
                record, "token_rejected", local_pb2.AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED
            )
            return self._result_answer(record, "failed", "token_rejected", True)
        raw = bytes(content.raw)
        if len(raw) != record.size:
            await self._fail_incoming(
                record,
                "size_mismatch",
                local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH,
            )
            return self._result_answer(record, "failed", "size_mismatch", True)
        try:
            await asyncio.to_thread(record.part.write_at, 0, raw)
            path = await asyncio.to_thread(record.part.finish, record.sha256)
        except _part.SizeMismatch:
            await self._fail_incoming(
                record,
                "size_mismatch",
                local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH,
            )
            return self._result_answer(record, "failed", "size_mismatch", True)
        except _part.ChecksumMismatch:
            await self._fail_incoming(
                record,
                "checksum_mismatch",
                local_pb2.AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH,
            )
            return self._result_answer(record, "failed", "checksum_mismatch", True)
        except (_part.WriteFailed, _quota.NoSpace) as exc:
            await self._fail_incoming(record, _write_reason(exc), None)
            return self._result_answer(record, "failed", _write_reason(exc), False)
        record.part = None
        if record.directory is not None:
            record.directory.close()
            record.directory = None
        record.state = TransferState.COMPLETED
        record.bytes = record.size
        record.local_path = path
        self._emit(FileEventKind.RECEIVED, record)
        return self._result_answer(record, "completed", "", False)

    async def _handle_result(self, message: local_pb2.FileMessage) -> SendAnswer:
        record = self._transfers.get(message.offer_id)
        if record is None or record.state in _TERMINAL:
            return _noop
        if not _offercheck.check_reply(message):
            return _noop
        result = message.result
        if result.outcome == "completed":
            record.state = TransferState.COMPLETED
            record.bytes = int(result.bytes) or record.size
            self._emit(FileEventKind.COMPLETED, record)
        elif result.outcome == "failed":
            if record.part is not None:
                record.part.abort()
                record.part = None
            if record.directory is not None:
                record.directory.close()
                record.directory = None
            record.state = TransferState.FAILED
            record.reason = result.reason
            record.security_warning = result.reason in _SECURITY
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
            await asyncio.to_thread(source.hash)
            offer = await asyncio.to_thread(source.offer)
        except _source.SourceChanged as exc:
            await self._fail_outgoing(record, "source_changed")
            self._logger.warning("file source changed: %s", exc)
            return
        except BaseException as exc:
            await self._send_failed(record, exc)
            return
        offer.expires_in_ms = int(policy.offer_lifetime * 1000)
        record.offer = offer
        record.name = offer.name
        record.sha256 = offer.sha256
        record.size = offer.size
        record.message_id = str(uuid.uuid4())
        message = local_pb2.FileMessage(offer_id=record.offer_id, offer=offer)
        try:
            await self._send_file_message(
                record.peer,
                message,
                record.message_id,
                timeout=_policy.READY_TIMEOUT,
            )
        except BaseException as exc:
            await self._send_failed(record, _map_error(exc))
            return
        record.state = TransferState.OFFERED
        self._emit(FileEventKind.OFFER_SENT, record)

    async def _send_failed(self, record: _Transfer, exc: BaseException) -> None:
        if isinstance(exc, BusyError):
            record.state = TransferState.DECLINED
            record.reason = "busy"
            self._emit(FileEventKind.DECLINED, record)
        else:
            reason = _reason_from_error(exc)
            await self._fail_outgoing(record, reason)

    async def _fail_outgoing(self, record: _Transfer, reason: str) -> None:
        record.state = TransferState.FAILED
        record.reason = reason
        self._emit(FileEventKind.FAILED, record)

    async def _fail_incoming(
        self,
        record: _Transfer,
        reason: str,
        audit_kind: int | None,
        *,
        security: bool | None = None,
    ) -> None:
        if record.part is not None:
            record.part.abort()
            record.part = None
        if record.directory is not None:
            record.directory.close()
            record.directory = None
        record.state = TransferState.FAILED
        record.reason = reason
        is_security = reason in _SECURITY if security is None else security
        record.security_warning = is_security
        if audit_kind is not None:
            await self._audit(audit_kind, record.offer_id)
        self._emit(FileEventKind.FAILED, record)

    async def _end_local(
        self, record: _Transfer, state: TransferState, reason: str
    ) -> None:
        if record.part is not None:
            record.part.abort()
            record.part = None
        if record.directory is not None:
            record.directory.close()
            record.directory = None
        record.state = state
        record.reason = reason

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

        async def send() -> None:
            try:
                await self._send_file_message(to, message, message_id)
            except BaseException as exc:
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
            try:
                await self._send_file_message(record.peer, message, message_id)
            except BaseException as exc:
                self._logger.warning("file result could not be sent: %s", exc)

        return send

    # -- helpers ------------------------------------------------------------

    def _incoming(self, offer_id: str) -> _Transfer:
        record = self._transfers.get(offer_id)
        if record is None:
            raise _not_found(offer_id)
        if not record.incoming:
            raise _not_found(offer_id)
        return record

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
        return _policy.parse_policy(answer)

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
        if self._closed:
            return
        self._report(kind, record.public())

    def _spawn(self, coroutine: Coroutine[Any, Any, None]) -> None:
        task: asyncio.Task[None] = asyncio.get_running_loop().create_task(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    @staticmethod
    def _deadline(timeout: float | None) -> float | None:
        if timeout is None:
            return None
        return asyncio.get_running_loop().time() + timeout

    @staticmethod
    def _remaining(deadline: float | None) -> float | None:
        if deadline is None:
            return None
        return max(0.0, deadline - asyncio.get_running_loop().time())


_SECURITY = _offercheck.SECURITY_REASONS


def directory_path(policy: _policy.Policy, work_dir: str) -> str:
    """The receiving directory's configured path, for the engine's error texts."""
    value = policy.receive_dir or ".peers-received"
    if not os.path.isabs(value):
        value = os.path.join(work_dir, value)
    return value


def _not_found(offer_id: str) -> NotFoundError:
    return NotFoundError(code=Code.NOT_FOUND, message=f"no transfer {offer_id}")


def _write_reason(exc: BaseException) -> str:
    if isinstance(exc, _quota.NoSpace):
        return "no_space"
    text = str(exc).lower()
    if "space" in text or "enospc" in text:
        return "no_space"
    return "write_failed"


def _reason_from_error(exc: BaseException) -> str:
    del exc
    return "connection_lost"
