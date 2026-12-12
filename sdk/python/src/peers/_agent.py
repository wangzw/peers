"""One agent's registration, delivery dispatch and state."""

from __future__ import annotations

import asyncio
import inspect
import logging
import random
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

from grpclib.const import Status
from grpclib.exceptions import GRPCError

from ._delivery import Dispatcher
from ._errors import (
    BrokerDegradedError,
    DeliveryUnknownError,
    NotRegisteredError,
    PeersError,
    VersionMismatchError,
    map_broker_error,
    no_default_topic_error,
    not_registered_error,
    older_broker_error,
)
from ._localpb import local_grpc, local_pb2
from ._names import check_name
from ._operations import list_agents, list_topics, send, send_topic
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
from ._types import (
    AgentList,
    Message,
    Record,
    SendResult,
    State,
    Store,
    Topic,
    TopicList,
)

if TYPE_CHECKING:
    from ._client import Client, _Lease

Handler = Callable[[Message], "Outcome | Awaitable[Outcome]"]
OnState = Callable[[State], None]
OnRegistered = Callable[["Agent", bool, bool], Awaitable[None] | None]
OnMembership = Callable[[list[Topic]], None]
OnDropped = Callable[[str, BaseException], None]

BACKOFF_INITIAL = 0.25
BACKOFF_MAX = 5.0

_INVALID_ARGUMENT = local_pb2.ERROR_CODE_INVALID_ARGUMENT
_PERMISSION_DENIED = local_pb2.ERROR_CODE_PERMISSION_DENIED
_BROKER_DEGRADED = local_pb2.NOT_REGISTERED_REASON_BROKER_DEGRADED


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
    ) -> None:
        self._client = client
        self._logger: logging.Logger = client._logger
        self._name = name
        self._stable_id = stable_id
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
        self._refused_name = ""
        self._completions = 0
        self._completion: Completion | None = None
        self._on_registered_task: asyncio.Task[None] | None = None
        self._dispatchers: list[Dispatcher] = []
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

    # -- topic and store helpers --------------------------------------------

    async def membership_changed(self, topics: list[Topic]) -> None:
        """Save the new membership, then hand a copy to on_membership."""
        if self._store_queue is not None and self._store is not None:
            try:
                await self._store_queue.enqueue(save_topics(self._store, list(topics)))
            except asyncio.CancelledError:
                raise
            except Exception:
                self._logger.warning("saving the agent's topics failed")
        if self.on_membership is not None:
            try:
                self.on_membership(list(topics))
            except Exception:
                self._logger.exception("on_membership raised")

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
            return await self._memory.join(topic, timeout=timeout)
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
            joined, _ = await self._memory.join_if(topic, cond, timeout=timeout)
            return joined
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
            return await self._memory.leave(name, timeout=timeout)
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
            return await self._memory.leave_joined(list(names), timeout=timeout)
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            raise map_broker_error(exc) from exc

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
        """End the agent's registration and wait for its tasks."""
        async with self._close_lock:
            if self._closed:
                await self._close_done.wait()
                return
            self._closed = True
            for dispatcher in self._dispatchers:
                dispatcher.mark_closing()
            await self._mark_closed()
            self._stop.set()
            if self._run_task is not None:
                await self._run_task
            for dispatcher in list(self._dispatchers):
                await dispatcher.close()
            self._dispatchers.clear()
            await self._cancel_on_registered()
            if self._completion is not None:
                self._completion.end()
                self._completion = None
            if self._store_queue is not None:
                await self._store_queue.close()
            self._client._forget_agent(self)
            self._close_done.set()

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
                return
            except _Stopped:
                return
            except BaseException as exc:
                if self._stop.is_set():
                    return
                await self._report_connect_failure(exc)
                continue
            result = await self._serve(lease)
            if result.completed:
                backoff = 0.0
            if result.kind == "closed":
                return
            if result.kind == "refused":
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
            await self._client._wait_mismatch_end()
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
            done, pending = await asyncio.wait(
                {waiter, stopper}, return_when=asyncio.FIRST_COMPLETED
            )
            for task in pending:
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
        done, pending = await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
        for task in pending:
            task.cancel()
        return (
            sleeper in done
            and not self._stop.is_set()
            and (canceller is None or not canceller.done())
        )

    async def _serve(self, lease: _Lease) -> _Result:
        stream = lease.conn.stub.RegisterAgent.open()
        await stream.__aenter__()
        name = self._name
        status = self._status
        first = local_pb2.AgentUp(
            registration=local_pb2.Registration(
                name=name,
                stable_id=self._stable_id,
                status=_status_field(status),
            )
        )
        try:
            await stream.send_message(first)
        except BaseException as exc:
            await _cancel_stream(stream)
            return await self._finish_stream(
                exc, lease, completed=False, stream_name=name
            )

        s = _Stream(
            stream=stream,
            stub=lease.conn.stub,
            name=name,
            status=status,
            send_queue=asyncio.Queue(),
            events=asyncio.Queue(),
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
        )
        self._dispatchers.append(dispatcher)
        self._completed = False
        try:
            await self._process_events(s, dispatcher)
        finally:
            dispatcher.mark_closing()
            await dispatcher.close()
            s.active = False
            for task in (reader, writer):
                if not task.done():
                    task.cancel()
            for task in (reader, writer):
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
            await _cancel_stream(stream)
            self._stream = None
            self._stub = None
            if self._completion is not None:
                self._completion.end()
                self._completion = None
            self._memory.on_registration_lost()
        if self._stop.is_set():
            lease.release(dead=False)
            return _Result("closed", None, self._completed)
        return await self._finish_stream(
            self._end_exc, lease, completed=self._completed, stream_name=name
        )

    async def _process_events(self, s: _Stream, dispatcher: Dispatcher) -> None:
        ender = self._loop.create_task(self._events(s, dispatcher))
        stopper = self._loop.create_task(self._stop.wait())
        done, pending = await asyncio.wait(
            {ender, stopper}, return_when=asyncio.FIRST_COMPLETED
        )
        for task in pending:
            task.cancel()
        if stopper in done and self._stop.is_set():
            if not ender.done():
                ender.cancel()
            self._end_exc = None
            return
        try:
            self._end_exc = ender.result()
        except asyncio.CancelledError:
            self._end_exc = None

    async def _events(self, s: _Stream, dispatcher: Dispatcher) -> BaseException | None:
        while True:
            kind, payload = await s.events.get()
            if kind == "end":
                return None
            if kind == "error":
                assert isinstance(payload, BaseException)
                return payload
            down = payload
            assert isinstance(down, local_pb2.AgentDown)
            event = down.WhichOneof("event")
            if event == "registration_complete":
                await self._handle_complete(s, down.registration_complete)
            elif event == "not_registered":
                await self._handle_not_registered(down.not_registered)
            elif event == "agent_changed":
                await self._handle_changed(down.agent_changed)
            elif event == "delivery":
                dispatcher.dispatch(down.delivery)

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
        await self._set_state(
            State(
                Phase.REGISTERED,
                None,
                agent_id=event.agent_id,
                address=event.agent_address,
                unique_address=event.agent_unique_address,
                auto_join=event.auto_join,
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
                    s.events.put_nowait(("end", None))
                    return
                s.events.put_nowait(("event", down))
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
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
                    return _Result("refused", mapped, completed)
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
            and left.message == right.message
            and left.unavailable == right.unavailable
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


async def _cancel_stream(stream: Any) -> None:
    try:
        await stream.cancel()
    except Exception:
        pass
