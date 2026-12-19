"""One agent's registration, delivery dispatch and state."""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import random
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

from grpclib.const import Status
from grpclib.exceptions import GRPCError, StreamTerminatedError

from ._delivery import Dispatcher
from ._errors import (
    BrokerDegradedError,
    DeliveryUnknownError,
    InvalidArgumentError,
    NotRegisteredError,
    PeersError,
    VersionMismatchError,
    map_broker_error,
    no_default_topic_error,
    not_registered_error,
    not_session_bound_error,
    older_broker_error,
    session_failed_error,
)
from ._localpb import local_grpc, local_pb2
from ._names import check_name, wire_text
from ._operations import list_agents, list_topics, send, send_topic
from ._session import (
    check_report,
    copy_value,
    report_message,
    report_process,
    scan_interval,
    value_from_message,
)
from ._status import (
    Code,
    Direction,
    Outcome,
    Phase,
    reason_name,
    registration_status,
    report_status,
)
from ._status import Status as AgentStatus
from ._store import StoreQueue, append_record, save_topics
from ._topics import TopicMemory
from ._transfer._engine import Engine
from ._types import (
    AgentList,
    FileEvent,
    FileEventKind,
    FileHandler,
    FileOffer,
    Message,
    Record,
    SendResult,
    SessionReport,
    SessionValue,
    State,
    Store,
    Topic,
    TopicList,
    Transfer,
    TransferList,
)

if TYPE_CHECKING:
    from ._client import Client, _Lease

Handler = Callable[[Message], "Outcome | Awaitable[Outcome]"]
OnState = Callable[[State], None]
OnRegistered = Callable[["Agent", bool, bool], Awaitable[None] | None]
OnMembership = Callable[[list[Topic]], None]
OnDropped = Callable[[str, BaseException], None]
SessionCallback = Callable[[], SessionReport | Awaitable[SessionReport]]
OnSessionValue = Callable[[SessionValue], None]

BACKOFF_INITIAL = 0.25
BACKOFF_MAX = 5.0

_INVALID_ARGUMENT = local_pb2.ERROR_CODE_INVALID_ARGUMENT
_PERMISSION_DENIED = local_pb2.ERROR_CODE_PERMISSION_DENIED
_BROKER_DEGRADED = local_pb2.NOT_REGISTERED_REASON_BROKER_DEGRADED


async def _no_answer() -> None:
    return None


async def _await_result(awaitable: Awaitable[None]) -> None:
    await awaitable


async def _resolve_session(awaitable: Awaitable[Any]) -> Any:
    return await awaitable


async def _settle(*tasks: asyncio.Task[Any]) -> None:
    await asyncio.gather(*tasks, return_exceptions=True)


_CLOSED = object()


class _Stopped(Exception):
    """The client pool found the agent stopping."""


class Completion:
    """One registration's completion; ending it cancels the work it started."""

    def __init__(self) -> None:
        self.ended = asyncio.Event()
        self._tasks: set[asyncio.Task[Any]] = set()

    def attach(self, task: asyncio.Task[Any]) -> None:
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def end(self) -> None:
        self.ended.set()
        for task in list(self._tasks):
            if not task.done():
                task.cancel()


@dataclass
class _Stream:
    stream: Any
    stub: local_grpc.LocalStub
    name: str
    status: int | None
    send_queue: asyncio.Queue[local_pb2.AgentUp | None]
    events: asyncio.Queue[tuple[str, object]]
    active: bool = True
    session_carried: tuple[str, str] | None = None

    def enqueue(self, up: local_pb2.AgentUp | None) -> None:
        if self.active:
            self.send_queue.put_nowait(up)

    def report_delivery(self, delivery_id: int, outcome: int, detail: str) -> None:
        self.enqueue(
            local_pb2.AgentUp(
                delivery_report=local_pb2.DeliveryReport(
                    delivery_id=delivery_id,
                    outcome=_status_field(outcome),
                    detail=detail,
                )
            )
        )


@dataclass
class _Result:
    kind: str
    state_err: BaseException | None
    completed: bool
    refusal_code: int | None = None


def _status_field(value: object) -> Any:
    """A generated message's enum field, which takes the wire number."""
    return value


def _state_error(value: BaseException | None) -> PeersError | None:
    """The state's typed error; every caller passes an SDK error."""
    return cast("PeersError | None", value)


class Agent:
    """One agent's registration and everything the program does through it."""

    def __init__(
        self,
        client: Client,
        *,
        name: str,
        stable_id: str,
        handler: Handler,
        status: AgentStatus,
        topics: Iterable[Topic],
        store: Store | None,
        on_state: OnState | None,
        on_registered: OnRegistered | None,
        on_membership: OnMembership | None,
        on_dropped: OnDropped | None,
        file_handler: FileHandler | None = None,
        session: SessionCallback | None = None,
        session_memory: SessionValue | None = None,
        on_session_value: OnSessionValue | None = None,
    ) -> None:
        self._client = client
        self._logger: logging.Logger = client._logger
        self._name = wire_text(name)
        self._stable_id = wire_text(stable_id)
        self._handler: Handler = handler
        self._status: int | None = registration_status(status)
        self._on_state = on_state
        self._on_registered = on_registered
        self.on_membership = on_membership
        self.on_dropped = on_dropped
        self._loop = asyncio.get_running_loop()
        self._state = State(Phase.CONNECTING, None)
        self._has_state = False
        self._state_event = asyncio.Event()
        self._closed = False
        self._close_done = asyncio.Event()
        self._close_lock = asyncio.Lock()
        self._stop = asyncio.Event()
        self._stream: _Stream | None = None
        self._stub: local_grpc.LocalStub | None = None
        self._session = session
        self._session_bound = session is not None
        self._session_memory_value = session_memory
        self._on_session_value = on_session_value
        self._session_value_tail: asyncio.Task[None] | None = None
        self._session_value_tasks: set[asyncio.Task[None]] = set()
        self._process: tuple[int, int] | None = None
        self._refused_name = ""
        self._completions = 0
        self._completion: Completion | None = None
        self._on_registered_task: asyncio.Task[None] | None = None
        self._dispatchers: list[Dispatcher] = []
        self._retire_tasks: set[asyncio.Task[None]] = set()
        self._close_task: asyncio.Task[None] | None = None
        self._file_handler = file_handler
        self._engine: Engine | None = None
        self._file_tasks: set[asyncio.Task[None]] = set()
        self._store = store
        self._store_queue = StoreQueue(store) if store is not None else None
        self._memory = TopicMemory(self, list(topics))
        self.topic_lock = asyncio.Lock()
        self._retry = asyncio.Event()
        self._run_task: asyncio.Task[None] | None = None
        self._end_exc: BaseException | None = None
        self._completed = False
        # Injectable for tests: the sleeps the retry and restoring loops request,
        # and the jitter factor's source.
        self.sleep_impl: Callable[[float], Awaitable[None]] = asyncio.sleep
        self.random: Callable[[], float] = random.random

    # -- state ---------------------------------------------------------------

    @property
    def state(self) -> State:
        """The agent's latest state."""
        return self._state

    @property
    def logger(self) -> logging.Logger:
        """The client's logger, which the restoring round warns through."""
        return self._logger

    @property
    def session_memory(self) -> SessionValue | None:
        """A copy of the session value the agent holds, or None."""
        if self._session_memory_value is None:
            return None
        return copy_value(self._session_memory_value)

    def start(self) -> None:
        """Start the registration loop; the client calls this once."""
        self._run_task = self._loop.create_task(self._run())

    async def wait_registered(self, *, timeout: float | None = None) -> None:
        """Wait until the agent is registered."""
        deadline = None if timeout is None else self._loop.time() + timeout
        while True:
            state = self._state
            if state.phase is Phase.REGISTERED:
                return
            if state.phase is Phase.REFUSED:
                raise state.err if state.err is not None else not_registered_error()
            if state.phase is Phase.CLOSED:
                raise not_registered_error()
            if isinstance(state.err, VersionMismatchError):
                raise state.err
            event = self._state_event
            if deadline is None:
                await event.wait()
                continue
            remaining = deadline - self._loop.time()
            if remaining <= 0:
                raise TimeoutError("the agent is not registered yet")
            try:
                async with asyncio.timeout(remaining):
                    await event.wait()
            except TimeoutError:
                raise TimeoutError("the agent is not registered yet") from None

    def rename(self, name: str) -> None:
        """Make *name* the agent's name for every later registration."""
        name = wire_text(name)
        check_name(name)
        if self._closed:
            return
        self._name = name
        if self._state.phase is Phase.REGISTERED and self._stream is not None:
            self._stream.enqueue(
                local_pb2.AgentUp(name_report=local_pb2.NameReport(name=name))
            )
        elif self._state.phase is Phase.REFUSED and name != self._refused_name:
            self._retry.set()

    def set_status(self, status: AgentStatus) -> None:
        """Make *status* the agent's status and report it while registered."""
        if self._closed:
            return
        value = report_status(status)
        self._status = value
        if self._state.phase is Phase.REGISTERED and self._stream is not None:
            self._stream.enqueue(
                local_pb2.AgentUp(
                    status_report=local_pb2.StatusReport(status=_status_field(value))
                )
            )

    def report_session(self, report: SessionReport) -> None:
        """Report a changed session while the agent is registered.

        A report passed while the agent is not registered, or after ``close``
        has begun, is dropped; call this again after the next registration
        completion to send the change. A report that is not a ``SessionReport``
        raises ``TypeError``.
        """
        if not isinstance(report, SessionReport):
            raise TypeError(
                f"report_session requires a SessionReport, not {type(report).__name__}"
            )
        if not self._session_bound:
            raise not_session_bound_error()
        memory = (
            copy_value(self._session_memory_value)
            if self._session_memory_value is not None
            else None
        )
        check_report(report, memory=memory, process=self._process)
        stream = self._stream
        if (
            self._closed
            or self._state.phase is not Phase.REGISTERED
            or stream is None
            or not stream.active
        ):
            return
        continued_from = (
            "" if report.continued_from == report.session_id else report.continued_from
        )
        carried = (report.session_id, continued_from)
        if stream.session_carried == carried:
            return
        stream.enqueue(local_pb2.AgentUp(session_report=report_message(report, memory)))
        stream.session_carried = carried

    def local(self) -> local_grpc.LocalStub | None:
        """The generated client on the agent's connection, or None."""
        return self._stub

    def require_registered(self) -> None:
        if self._state.phase is not Phase.REGISTERED or self._stub is None:
            raise not_registered_error()

    def stub(self) -> local_grpc.LocalStub:
        """The current connection's generated client, or a not-registered error."""
        self.require_registered()
        stub = self._stub
        assert stub is not None
        return stub

    def agent_id(self) -> str:
        return self._state.agent_id

    # -- file transfers ------------------------------------------------------

    async def send_file(
        self, to: str, path: str, *, note: str = "", timeout: float | None = None
    ) -> FileOffer:
        """Offer one file to another agent."""
        self.require_registered()
        return await self._require_engine().send_file(
            to, path, note=note, timeout=timeout
        )

    async def accept_file(self, offer_id: str, *, timeout: float | None = None) -> str:
        """Accept an offered transfer and return the receiving directory."""
        self.require_registered()
        return await self._require_engine().accept_file(offer_id, timeout=timeout)

    async def decline_file(
        self, offer_id: str, *, note: str = "", timeout: float | None = None
    ) -> None:
        """Decline an offered transfer."""
        self.require_registered()
        await self._require_engine().decline_file(offer_id, note=note, timeout=timeout)

    async def cancel_transfer(
        self, offer_id: str, *, timeout: float | None = None
    ) -> None:
        """Cancel an active transfer."""
        self.require_registered()
        await self._require_engine().cancel_transfer(offer_id, timeout=timeout)

    def transfers(self) -> TransferList:
        """The agent's incoming and outgoing transfers."""
        engine = self._engine
        if engine is None:
            return TransferList()
        return engine.transfers()

    def _require_engine(self) -> Engine:
        engine = self._engine
        if engine is None:
            raise not_registered_error()
        return engine

    async def _dispatch_file(
        self, delivery: local_pb2.Delivery
    ) -> Callable[[], Awaitable[None]]:
        engine = self._engine
        if engine is None:
            return _no_answer
        return await engine.handle_delivery(delivery)

    def _report_file_event(
        self, kind: FileEventKind, transfer: Transfer, notice: str
    ) -> None:
        handler = self._file_handler
        if handler is None:
            return
        event = FileEvent(kind=kind, transfer=transfer, notice=notice)
        try:
            result = handler(event)
        except Exception:
            self._logger.error("file handler raised", exc_info=True)
            return
        if inspect.isawaitable(result):
            task = self._loop.create_task(_await_result(result))
            self._file_tasks.add(task)
            task.add_done_callback(self._file_task_done)

    def _file_task_done(self, task: asyncio.Task[None]) -> None:
        self._file_tasks.discard(task)
        if task.cancelled():
            return
        error = task.exception()
        if error is not None:
            self._logger.error("file handler raised", exc_info=error)

    async def _close_engine(self) -> None:
        engine = self._engine
        self._engine = None
        if engine is not None:
            try:
                await engine.close()
            except (asyncio.CancelledError, Exception):
                pass
        tasks = list(self._file_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._file_tasks.clear()

    # -- topic and store helpers --------------------------------------------

    async def membership_changed(self, topics: list[Topic]) -> None:
        """Save the new membership, then hand a copy to on_membership."""
        if self._session_bound:
            return
        cancelled: asyncio.CancelledError | None = None
        if self._store_queue is not None and self._store is not None:
            save = self._loop.create_task(
                self._store_queue.enqueue(save_topics(self._store, list(topics)))
            )
            try:
                await asyncio.shield(save)
            except asyncio.CancelledError as exc:
                cancelled = exc
            except Exception:
                self._logger.warning("saving the agent's topics failed")
            if cancelled is not None:
                # The save runs to its end and on_membership follows it. Shield
                # every wait, so a further caller cancellation cannot reach the
                # save task.
                while not save.done():
                    try:
                        await asyncio.shield(save)
                    except asyncio.CancelledError:
                        pass
                    except Exception:
                        self._logger.warning("saving the agent's topics failed")
        self._notify_membership(topics)
        if cancelled is not None:
            raise cancelled

    def _notify_membership(self, topics: list[Topic]) -> None:
        if self.on_membership is None:
            return
        try:
            self.on_membership(list(topics))
        except Exception:
            self._logger.exception("on_membership raised")

    def _notify_session_value(self, value: SessionValue) -> None:
        if self._on_session_value is None:
            return
        try:
            self._on_session_value(copy_value(value))
        except Exception:
            self._logger.exception("on_session_value raised")

    def dropped(self, topic: str, error: BaseException) -> None:
        """Report a topic the restoring round removed."""
        if self.on_dropped is not None:
            try:
                self.on_dropped(topic, error)
            except Exception:
                self._logger.exception("on_dropped raised")

    async def append_record(self, record: Record) -> None:
        """Append one record; a store failure changes no result."""
        if self._store_queue is None or self._store is None:
            return
        try:
            await self._store_queue.enqueue(append_record(self._store, record))
        except asyncio.CancelledError:
            raise
        except Exception:
            self._logger.warning("recording a message failed")

    # -- public operations ---------------------------------------------------

    async def join(self, topic: Topic, *, timeout: float | None = None) -> list[str]:
        """Join one topic and remember it once the Broker accepts."""
        if topic.name == "":
            raise no_default_topic_error()
        try:
            self.require_registered()
            deadline = self._deadline(timeout)
            return await self._memory.join(topic, deadline=deadline)
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            raise map_broker_error(exc) from exc

    async def join_if(
        self,
        topic: Topic,
        cond: Callable[[], bool],
        *,
        timeout: float | None = None,
    ) -> bool:
        """Join one topic if *cond* is true under the topic lock."""
        if topic.name == "":
            raise no_default_topic_error()
        try:
            self.require_registered()
            deadline = self._deadline(timeout)
            result, _ = await self._memory.join_if(topic, cond, deadline=deadline)
            return result
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            raise map_broker_error(exc) from exc

    async def leave(self, name: str, *, timeout: float | None = None) -> list[str]:
        """Leave one topic and forget it once the Broker accepts."""
        if name == "":
            raise no_default_topic_error()
        try:
            self.require_registered()
            deadline = self._deadline(timeout)
            return await self._memory.leave(name, deadline=deadline)
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            raise map_broker_error(exc) from exc

    async def leave_joined(
        self, names: Iterable[str], *, timeout: float | None = None
    ) -> list[str]:
        """Leave each of *names* the agent is in, under one topic lock."""
        try:
            self.require_registered()
            deadline = self._deadline(timeout)
            return await self._memory.leave_joined(list(names), deadline=deadline)
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            raise map_broker_error(exc) from exc

    def _deadline(self, timeout: float | None) -> float | None:
        if timeout is None:
            return None
        return self._loop.time() + timeout

    async def send(self, to: str, text: str, *, timeout: float | None = None) -> None:
        """Send text to one agent address."""
        await send(self, to, text, timeout=timeout)

    async def send_topic(
        self, topic: str, text: str, *, timeout: float | None = None
    ) -> list[SendResult]:
        """Send text to every agent visible in a topic."""
        return await send_topic(self, topic, text, timeout=timeout)

    async def list_agents(
        self,
        *,
        topic: str = "",
        broker: str = "",
        name: str = "",
        timeout: float | None = None,
    ) -> AgentList:
        """List the agents visible to this one."""
        return await list_agents(
            self, topic=topic, broker=broker, name=name, timeout=timeout
        )

    async def list_topics(self, *, timeout: float | None = None) -> TopicList:
        """List the agent's topics and the public topics it can see."""
        return await list_topics(self, timeout=timeout)

    # -- closing -------------------------------------------------------------

    async def close(self) -> None:
        """End the agent's registration and wait for its tasks.

        The shutdown runs in its own task, so cancelling this caller stops
        waiting for it without stopping the shutdown; a later close waits for
        the same task.
        """
        async with self._close_lock:
            if not self._closed:
                self._closed = True
                self._close_task = self._loop.create_task(self._finish_close())
        task = self._close_task
        assert task is not None
        await asyncio.shield(task)

    async def _finish_close(self) -> None:
        for dispatcher in self._dispatchers:
            dispatcher.mark_closing()
        await self._mark_closed()
        await self._close_engine()
        self._stop.set()
        await self._drain_session_values()
        if self._run_task is not None:
            try:
                await self._run_task
            except asyncio.CancelledError:
                pass
        for dispatcher in list(self._dispatchers):
            try:
                await dispatcher.close()
            except (asyncio.CancelledError, Exception):
                pass
        for task in list(self._retire_tasks):
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        self._dispatchers.clear()
        await self._cancel_on_registered()
        if self._completion is not None:
            self._completion.end()
            self._completion = None
        if self._store_queue is not None:
            await self._store_queue.close()
        self._client._forget_agent(self)
        self._close_done.set()

    async def _drain_session_values(self) -> None:
        tasks = list(self._session_value_tasks)
        for task in tasks:
            task.cancel()
        for task in tasks:
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass

    async def _cancel_on_registered(self) -> None:
        task = self._on_registered_task
        if task is not None and not task.done():
            task.cancel()
        if task is not None:
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass

    async def _mark_closed(self) -> None:
        self._state = State(Phase.CLOSED, None)
        self._has_state = True
        self._state_event.set()
        self._state_event = asyncio.Event()

    # -- state plumbing ------------------------------------------------------

    @staticmethod
    def _state_equal(left: State, right: State) -> bool:
        return (
            left.phase is right.phase
            and left.agent_id == right.agent_id
            and left.address == right.address
            and left.unique_address == right.unique_address
            and left.auto_join == right.auto_join
            and left.sender_field == right.sender_field
            and left.session_scan_interval == right.session_scan_interval
            and _error_equal(left.err, right.err)
        )

    async def _set_state(self, state: State) -> None:
        if self._closed and state.phase is not Phase.CLOSED:
            return
        if self._has_state and self._state_equal(self._state, state):
            return
        self._state = state
        self._has_state = True
        self._state_event.set()
        self._state_event = asyncio.Event()
        if state.phase is Phase.CLOSED or self._on_state is None:
            return
        try:
            self._on_state(state)
        except Exception:
            self._logger.exception("on_state raised")

    # -- the registration loop ----------------------------------------------

    async def _run(self) -> None:
        await self._set_state(State(Phase.CONNECTING, None))
        backoff = 0.0
        skip_wait = True
        while not self._stop.is_set():
            if not skip_wait:
                delay = _next_backoff(backoff)
                if not await self.sleep(delay):
                    return
                backoff = delay
            skip_wait = False
            try:
                lease = await self._client._acquire(self._stop)
            except asyncio.CancelledError:
                # A cancelled task, as at event-loop shutdown, ends by raising
                # so its cancellation is observable; a stop ends it normally.
                self._client._shutdown_pool()
                raise
            except _Stopped:
                return
            except BaseException as exc:
                if self._stop.is_set():
                    return
                await self._report_connect_failure(exc)
                continue
            try:
                result = await self._serve(lease)
            except asyncio.CancelledError:
                self._client._shutdown_pool()
                raise
            if result.completed:
                backoff = 0.0
            if result.kind == "closed":
                return
            if result.kind == "refused":
                if self._session_bound and result.refusal_code == _INVALID_ARGUMENT:
                    await self._set_state(
                        State(Phase.REFUSED, _state_error(result.state_err))
                    )
                    delay = _next_backoff(backoff)
                    if not await self.sleep(delay):
                        return
                    backoff = delay
                    await self._set_state(State(Phase.CONNECTING, None))
                    skip_wait = True
                    continue
                if self._refused_or_renamed(result.state_err):
                    await self._set_state(State(Phase.CONNECTING, None))
                    skip_wait = True
                    continue
                if not await self._wait_for_rename():
                    return
                await self._set_state(State(Phase.CONNECTING, None))
                skip_wait = True
                continue
            await self._set_state(
                State(Phase.CONNECTING, _state_error(result.state_err))
            )

    async def _report_connect_failure(self, exc: BaseException) -> None:
        from ._localclient import BrokerUnavailableError, UnavailablePhase

        if isinstance(exc, BrokerUnavailableError) and (
            exc.phase is UnavailablePhase.VERSION_MISMATCH
        ):
            wrapped = VersionMismatchError(
                code=Code.VERSION_MISMATCH, message=exc.detail, unavailable=exc
            )
            await self._set_state(State(Phase.CONNECTING, _state_error(wrapped)))
            await self._client._wait_mismatch_end(self._stop)
            return
        await self._set_state(State(Phase.CONNECTING, _state_error(exc)))

    def _refused_or_renamed(self, state_err: BaseException | None) -> bool:
        if self._closed:
            return False
        if self._name != self._refused_name:
            return True
        self._loop.create_task(
            self._set_state(State(Phase.REFUSED, _state_error(state_err)))
        )
        return False

    async def _wait_for_rename(self) -> bool:
        while True:
            if self._stop.is_set():
                return False
            if self._name != self._refused_name:
                return True
            if self._retry.is_set():
                self._retry.clear()
                continue
            waiter = self._loop.create_task(self._retry.wait())
            stopper = self._loop.create_task(self._stop.wait())
            try:
                done, _ = await asyncio.wait(
                    {waiter, stopper}, return_when=asyncio.FIRST_COMPLETED
                )
            finally:
                for task in (waiter, stopper):
                    if not task.done():
                        task.cancel()
            self._retry.clear()
            if stopper in done and self._stop.is_set():
                return False

    async def sleep(self, delay: float, *, cancel: asyncio.Event | None = None) -> bool:
        """Sleep *delay* seconds; False when the agent or *cancel* ended first."""
        if self._stop.is_set() or (cancel is not None and cancel.is_set()):
            return False
        sleeper: asyncio.Future[None] = asyncio.ensure_future(self.sleep_impl(delay))
        stopper: asyncio.Future[Any] = asyncio.ensure_future(self._stop.wait())
        waiters: set[asyncio.Future[Any]] = {sleeper, stopper}
        canceller: asyncio.Future[Any] | None = None
        if cancel is not None:
            canceller = asyncio.ensure_future(cancel.wait())
            waiters.add(canceller)
        try:
            done, _ = await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            for task in waiters:
                task.cancel()
            raise
        for task in waiters:
            if not task.done():
                task.cancel()
        return (
            sleeper in done
            and not self._stop.is_set()
            and (canceller is None or not canceller.done())
        )

    async def _build_session_report(
        self,
    ) -> tuple[local_pb2.SessionReport, tuple[int, int]] | None:
        report = await self._call_session()
        if report is _CLOSED:
            return None
        if not isinstance(report, SessionReport):
            cause = TypeError(
                f"the session callback returned {type(report).__name__}, "
                "not a SessionReport"
            )
            error = session_failed_error(cause)
            raise error from cause
        memory = (
            copy_value(self._session_memory_value)
            if self._session_memory_value is not None
            else None
        )
        try:
            check_report(report, memory=memory, process=self._process)
            message = report_message(report, memory)
            process = report_process(report)
        except InvalidArgumentError:
            raise
        except Exception as exc:
            error = session_failed_error(exc)
            raise error from exc
        return message, process

    async def _call_session(self) -> object:
        session = self._session
        assert session is not None
        if self._stop.is_set():
            return _CLOSED
        try:
            outcome = session()
        except asyncio.CancelledError as exc:
            if self._stop.is_set():
                return _CLOSED
            error = session_failed_error(exc)
            raise error from exc
        except Exception as exc:
            if self._stop.is_set():
                return _CLOSED
            error = session_failed_error(exc)
            raise error from exc
        result: object = outcome
        if inspect.isawaitable(outcome):
            result = await self._await_session(outcome)
            if result is _CLOSED:
                return _CLOSED
        if self._stop.is_set():
            return _CLOSED
        return result

    async def _await_session(self, awaitable: Awaitable[Any]) -> object:
        task: asyncio.Task[Any] = self._loop.create_task(_resolve_session(awaitable))
        stopper: asyncio.Task[bool] = self._loop.create_task(self._stop.wait())
        try:
            await asyncio.wait({task, stopper}, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            task.cancel()
            stopper.cancel()
            await _settle(task, stopper)
            raise
        if not stopper.done():
            stopper.cancel()
            await _settle(stopper)
        if self._stop.is_set():
            task.cancel()
            await _settle(task)
            return _CLOSED
        try:
            return task.result()
        except asyncio.CancelledError as exc:
            if self._stop.is_set():
                return _CLOSED
            error = session_failed_error(exc)
            raise error from exc
        except Exception as exc:
            if self._stop.is_set():
                return _CLOSED
            error = session_failed_error(exc)
            raise error from exc

    async def _serve(self, lease: _Lease) -> _Result:
        session_message: local_pb2.SessionReport | None = None
        session_process: tuple[int, int] | None = None
        if self._session_bound:
            try:
                built = await self._build_session_report()
            except InvalidArgumentError as exc:
                lease.release(dead=False)
                return _Result("connecting_refusal", exc, completed=False)
            if built is None:
                lease.release(dead=False)
                return _Result("closed", None, completed=False)
            session_message, session_process = built
        stream = lease.conn.stub.RegisterAgent.open()
        await stream.__aenter__()
        name = self._name
        status = self._status
        registration = local_pb2.Registration(
            name=name,
            stable_id=self._stable_id,
            status=_status_field(status),
        )
        if session_message is not None:
            registration.session.CopyFrom(session_message)
        first = local_pb2.AgentUp(registration=registration)
        try:
            await stream.send_message(first)
        except BaseException as exc:
            await _close_stream(stream)
            return await self._finish_stream(
                exc, lease, completed=False, stream_name=name
            )
        if session_process is not None and self._process is None:
            self._process = session_process

        s = _Stream(
            stream=stream,
            stub=lease.conn.stub,
            name=name,
            status=status,
            send_queue=asyncio.Queue(),
            events=asyncio.Queue(),
            session_carried=(
                (session_message.session_id, session_message.continued_from)
                if session_message is not None
                else None
            ),
        )
        self._stream = s
        self._stub = lease.conn.stub
        reader = self._loop.create_task(self._read(s))
        writer = self._loop.create_task(self._write(s))
        dispatcher = Dispatcher(
            self._handler,
            self._record_incoming,
            s.report_delivery,
            self._logger,
            file_dispatch=self._dispatch_file,
        )
        self._dispatchers.append(dispatcher)
        self._completed = False
        self._end_exc = None
        closing = False
        cancelled = False
        try:
            await self._process_events(s, dispatcher)
            closing = self._stop.is_set()
        finally:
            if closing:
                try:
                    await self._flush_closing(s, writer)
                except asyncio.CancelledError:
                    cancelled = True
            s.active = False
            if not writer.done():
                writer.cancel()
            if not reader.done():
                reader.cancel()
            for task in (reader, writer):
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
            await _close_stream(stream)
            await self._close_engine()
            self._stream = None
            self._stub = None
            if self._completion is not None:
                self._completion.end()
                self._completion = None
            self._memory.on_registration_lost()
            # The registration loop must not wait for the dispatcher, whose
            # running handler may last until its delivery's deadline.
            retire = self._loop.create_task(self._retire_dispatcher(dispatcher))
            self._retire_tasks.add(retire)
            retire.add_done_callback(self._retire_tasks.discard)
            # The stream's cleanup is done; the cancellation now propagates.
            if cancelled:
                raise asyncio.CancelledError()
        if self._stop.is_set():
            lease.release(dead=False)
            return _Result("closed", None, self._completed)
        return await self._finish_stream(
            self._end_exc, lease, completed=self._completed, stream_name=name
        )

    async def _flush_closing(self, s: _Stream, writer: asyncio.Task[None]) -> None:
        """Send the closing reports and wait for the writer to finish."""
        s.enqueue(None)
        try:
            await writer
        except asyncio.CancelledError:
            current = asyncio.current_task()
            cancelled_here = current is not None and current.cancelling() > 0
            if not writer.done():
                writer.cancel()
            try:
                await writer
            except (asyncio.CancelledError, Exception):
                pass
            # A writer that ended by cancellation is a normal end; a cancelled
            # caller re-raises after the writer has stopped.
            if cancelled_here:
                raise
        except Exception:
            pass

    async def _retire_dispatcher(self, dispatcher: Dispatcher) -> None:
        try:
            await dispatcher.close()
        except (asyncio.CancelledError, Exception):
            pass
        if dispatcher in self._dispatchers:
            self._dispatchers.remove(dispatcher)

    async def _process_events(self, s: _Stream, dispatcher: Dispatcher) -> None:
        ender = self._loop.create_task(self._events(s, dispatcher))
        stopper = self._loop.create_task(self._stop.wait())
        try:
            done, _ = await asyncio.wait(
                {ender, stopper}, return_when=asyncio.FIRST_COMPLETED
            )
        except asyncio.CancelledError:
            ender.cancel()
            stopper.cancel()
            raise
        if ender in done:
            stopper.cancel()
            try:
                self._end_exc = ender.result()
            except asyncio.CancelledError:
                self._end_exc = None
            return
        # Closing: keep taking events while the dispatcher settles the running
        # delivery, so a delivery arriving now is reported closing. The closing
        # loop becomes the stream's only reader.
        stopper.cancel()
        if not ender.done():
            ender.cancel()
        dispatcher.mark_closing()
        closer = self._loop.create_task(dispatcher.close())
        try:
            while not closer.done():
                getter = self._loop.create_task(s.events.get())
                try:
                    done_now, _ = await asyncio.wait(
                        {closer, getter}, return_when=asyncio.FIRST_COMPLETED
                    )
                except asyncio.CancelledError:
                    getter.cancel()
                    raise
                if getter in done_now:
                    kind, payload = getter.result()
                    if self._closing_event(dispatcher, kind, payload):
                        await closer
                        break
                else:
                    getter.cancel()
                    break
            while not s.events.empty():
                kind, payload = s.events.get_nowait()
                self._closing_event(dispatcher, kind, payload)
        finally:
            if not ender.done():
                ender.cancel()
            if not closer.done():
                closer.cancel()
            for task in (ender, closer):
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass

    def _closing_event(
        self, dispatcher: Dispatcher, kind: str, payload: object
    ) -> bool:
        """A closing stream hands over only deliveries; True once it ended."""
        if kind in ("end", "error"):
            return True
        if kind == "event":
            down = payload
            assert isinstance(down, local_pb2.AgentDown)
            if down.WhichOneof("event") == "delivery":
                dispatcher.dispatch(down.delivery)
        return False

    async def _events(self, s: _Stream, dispatcher: Dispatcher) -> BaseException | None:
        while True:
            kind, payload = await s.events.get()
            if kind == "end":
                return None
            if kind == "error":
                assert isinstance(payload, BaseException)
                return payload
            await self._handle_stream_event(s, dispatcher, kind, payload)

    async def _handle_stream_event(
        self, s: _Stream, dispatcher: Dispatcher, kind: str, payload: object
    ) -> None:
        if kind == "end":
            self._end_exc = None
            return
        if kind == "error":
            assert isinstance(payload, BaseException)
            self._end_exc = payload
            return
        down = payload
        assert isinstance(down, local_pb2.AgentDown)
        event = down.WhichOneof("event")
        if event == "registration_complete":
            await self._handle_complete(s, down.registration_complete)
        elif event == "not_registered":
            await self._handle_not_registered(down.not_registered)
        elif event == "agent_changed":
            await self._handle_changed(down.agent_changed)
        elif event == "session_value":
            self._handle_session_value(down.session_value)
        elif event == "delivery":
            dispatcher.dispatch(down.delivery)

    def _handle_session_value(self, message: local_pb2.SessionValue) -> None:
        if not self._session_bound or self._closed:
            return
        value = value_from_message(message)
        self._session_memory_value = copy_value(value)
        previous = self._session_value_tail
        task = self._loop.create_task(self._apply_session_value(value, previous))
        self._session_value_tail = task
        self._session_value_tasks.add(task)
        task.add_done_callback(self._session_value_tasks.discard)

    async def _apply_session_value(
        self, value: SessionValue, previous: asyncio.Task[None] | None
    ) -> None:
        if previous is not None:
            try:
                await previous
            except asyncio.CancelledError:
                if self._closed:
                    return
                raise
            except Exception:
                pass
        async with self.topic_lock:
            if self._closed:
                return
            self._memory.replace(value.topics)
            self._notify_session_value(value)
            self._notify_membership(value.topics)

    async def _handle_complete(
        self, s: _Stream, event: local_pb2.RegistrationComplete
    ) -> None:
        if self._completion is not None:
            self._completion.end()
        completion = Completion()
        self._completion = completion
        self._completions += 1
        first = self._completions == 1
        name = self._name
        status = self._status
        self._completed = True
        if self._engine is not None:
            await self._engine.close()
        self._engine = Engine(
            agent_id=event.agent_id,
            stub=s.stub,
            logger=self._logger,
            report=self._report_file_event,
            has_file_handler=self._file_handler is not None,
            work_dir=os.getcwd(),
        )
        await self._set_state(
            State(
                Phase.REGISTERED,
                None,
                agent_id=event.agent_id,
                address=event.agent_address,
                unique_address=event.agent_unique_address,
                auto_join=event.auto_join,
                sender_field=event.agent_sender_field,
                session_scan_interval=scan_interval(event),
            )
        )
        self._memory.on_registration_complete(completion)
        self._start_on_registered(completion, first, event.auto_join)
        if name != s.name:
            s.enqueue(local_pb2.AgentUp(name_report=local_pb2.NameReport(name=name)))
        if status != s.status:
            s.enqueue(
                local_pb2.AgentUp(
                    status_report=local_pb2.StatusReport(
                        status=_status_field(status if status is not None else 0)
                    )
                )
            )

    async def _handle_not_registered(
        self, problem: local_pb2.RegistrationProblem
    ) -> None:
        if self._completion is not None:
            self._completion.end()
            self._completion = None
        await self._set_state(
            State(Phase.WAITING, _state_error(_waiting_error(problem)))
        )

    async def _handle_changed(self, event: local_pb2.AgentChangedEvent) -> None:
        if self._state.phase is not Phase.REGISTERED:
            return
        await self._set_state(
            State(
                Phase.REGISTERED,
                self._state.err,
                agent_id=self._state.agent_id,
                address=event.agent_address,
                unique_address=event.agent_unique_address or self._state.unique_address,
                auto_join=self._state.auto_join,
                sender_field=event.agent_sender_field or self._state.sender_field,
                session_scan_interval=self._state.session_scan_interval,
            )
        )

    def _start_on_registered(
        self, completion: Completion, first: bool, auto_join: bool
    ) -> None:
        previous = self._on_registered_task
        task = self._loop.create_task(
            self._call_on_registered(completion, previous, first, auto_join)
        )
        self._on_registered_task = task
        completion.attach(task)

    async def _call_on_registered(
        self,
        completion: Completion,
        previous: asyncio.Task[None] | None,
        first: bool,
        auto_join: bool,
    ) -> None:
        if previous is not None:
            try:
                await previous
            except (asyncio.CancelledError, Exception):
                pass
        if completion.ended.is_set() or self._on_registered is None:
            return
        try:
            result = self._on_registered(self, first, auto_join)
            if inspect.isawaitable(result):
                await result
        except asyncio.CancelledError:
            raise
        except Exception:
            self._logger.exception("on_registered raised")

    async def _read(self, s: _Stream) -> None:
        try:
            while True:
                down = await s.stream.recv_message()
                if down is None:
                    # A Broker may end a live registration stream with non-OK
                    # trailers carrying its ErrorDetail. This stream's sending
                    # half stays open, so grpclib's recv_trailing_metadata
                    # refuses to read them; read the received trailers through
                    # the same status parsing instead.
                    protocol = s.stream._stream
                    if protocol.trailers is not None:
                        status, message, details = s.stream._process_grpc_status(
                            dict(protocol.trailers)
                        )
                        s.stream._raise_for_grpc_status(status, message, details)
                    s.events.put_nowait(("end", None))
                    return
                s.events.put_nowait(("event", down))
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            if isinstance(exc, StreamTerminatedError):
                # A Go gRPC server sends the refusal status in the response
                # headers and then resets the stream; grpclib cancels the
                # pending read before it parses them.
                protocol = s.stream._stream
                for presented in (protocol.headers, protocol.trailers):
                    if presented is None:
                        continue
                    status_map = dict(presented)
                    grpc_status = status_map.get("grpc-status")
                    if grpc_status is None or grpc_status == str(Status.OK.value):
                        continue
                    status, message, details = s.stream._process_grpc_status(status_map)
                    exc = GRPCError(status, message, details)
                    break
            s.events.put_nowait(("error", exc))

    async def _write(self, s: _Stream) -> None:
        try:
            while True:
                up = await s.send_queue.get()
                if up is None:
                    break
                await s.stream.send_message(up)
            await s.stream.end()
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            s.events.put_nowait(("error", exc))

    async def _finish_stream(
        self,
        exc: BaseException | None,
        lease: _Lease,
        *,
        completed: bool,
        stream_name: str,
    ) -> _Result:
        from ._localclient import UnavailablePhase

        if isinstance(exc, GRPCError):
            detail = _grpc_detail(exc)
            if detail is not None:
                mapped = map_broker_error(exc)
                lease.release(dead=False)
                if int(detail.code) in (_INVALID_ARGUMENT, _PERMISSION_DENIED):
                    self._refused_name = stream_name
                    return _Result("refused", mapped, completed, int(detail.code))
                return _Result("connecting_refusal", mapped, completed)
            if exc.status is Status.UNIMPLEMENTED:
                lease.release(dead=False)
                return _Result("connecting_refusal", older_broker_error(), completed)
        unavailable = await self._client._lost()
        lease.release(dead=True)
        if unavailable.phase is UnavailablePhase.VERSION_MISMATCH:
            return _Result(
                "connecting_unavailable",
                VersionMismatchError(
                    code=Code.VERSION_MISMATCH,
                    message=unavailable.detail,
                    unavailable=unavailable,
                ),
                completed,
            )
        return _Result("connecting_unavailable", unavailable, completed)

    async def _record_incoming(self, message: Message) -> None:
        await self.append_record(
            Record(
                dir=Direction.INCOMING,
                at=datetime.now(UTC),
                id=message.id,
                peer=message.sender,
                text=message.text,
                result="",
                err=None,
            )
        )


def _error_equal(left: BaseException | None, right: BaseException | None) -> bool:
    if left is None or right is None:
        return left is None and right is None
    from ._localclient import BrokerUnavailableError

    if isinstance(left, BrokerUnavailableError):
        return (
            isinstance(right, BrokerUnavailableError)
            and left.phase is right.phase
            and left.detail == right.detail
            and left.remedy == right.remedy
        )
    if isinstance(left, VersionMismatchError):
        return (
            isinstance(right, VersionMismatchError)
            and left.code == right.code
            and _error_equal(left.unavailable, right.unavailable)
        )
    if isinstance(left, DeliveryUnknownError):
        return (
            isinstance(right, DeliveryUnknownError)
            and left.broker_answered == right.broker_answered
            and left.message == right.message
        )
    if hasattr(left, "code") and hasattr(left, "message"):
        return (
            type(left) is type(right)
            and getattr(left, "code", None) == getattr(right, "code", None)
            and getattr(left, "reason", None) == getattr(right, "reason", None)
            and getattr(left, "message", None) == getattr(right, "message", None)
            and getattr(left, "broker", None) == getattr(right, "broker", None)
            and getattr(left, "relay_reason", None)
            == getattr(right, "relay_reason", None)
        )
    return type(left) is type(right) and str(left) == str(right)


def _next_backoff(value: float) -> float:
    if value <= 0:
        return BACKOFF_INITIAL
    return min(value * 2, BACKOFF_MAX)


def _waiting_error(problem: local_pb2.RegistrationProblem) -> BaseException:
    reason = int(problem.reason)
    if reason == _BROKER_DEGRADED:
        return BrokerDegradedError(
            code=Code.BROKER_DEGRADED,
            reason=reason_name(reason),
            message=problem.detail,
        )
    return NotRegisteredError(
        code=Code.NOT_REGISTERED,
        reason=reason_name(reason),
        message=problem.detail,
    )


def _grpc_detail(exc: GRPCError) -> local_pb2.ErrorDetail | None:
    if exc.details is None:
        return None
    for detail in exc.details:
        if isinstance(detail, local_pb2.ErrorDetail):
            return detail
    return None


async def _close_stream(stream: Any) -> None:
    try:
        await stream.cancel()
    except Exception:
        pass
    try:
        await stream.__aexit__(None, None, None)
    except Exception:
        pass
