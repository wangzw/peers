"""Tests of one agent's registration lifecycle and delivery dispatch."""

import asyncio
import hashlib
import logging
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta, tzinfo
from typing import Any, cast

import pytest
from google.protobuf.duration_pb2 import Duration
from grpclib.const import Status as GRPCStatus

from peers._agent import Agent, _error_equal, _Result, _Stream
from peers._client import Client
from peers._delivery import Dispatcher
from peers._errors import (
    EARLIER_SESSION_ID_TEXT,
    NOT_SESSION_BOUND_TEXT,
    REMEMBERED_SESSION_ID_TEXT,
    SAME_PROCESS_TEXT,
    SESSION_ID_TEXT,
    SESSION_PROCESS_TEXT,
    BrokerDegradedError,
    InvalidArgumentError,
    NotRegisteredError,
    PermissionDeniedError,
    QuotaExceededError,
    VersionMismatchError,
)
from peers._localpb import local_pb2
from peers._status import Outcome, Phase, Status
from peers._types import (
    FileEvent,
    FileEventKind,
    Message,
    Record,
    SessionReport,
    SessionValue,
    State,
    Topic,
)
from peers.testing import FakeAgentConn, FakeBroker, Handlers, file_policy_answer
from tests._agent_support import (
    EPOCH,
    accept,
    error_detail,
    next_up,
    session_report,
    session_value,
    start_agent,
)


async def wait_until(condition: Callable[[], bool], timeout: float = 5.0) -> None:
    for _ in range(int(timeout * 100)):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition did not hold")


def current_phase(agent: Agent) -> Phase:
    return agent.state.phase


class RecordingStore:
    def __init__(self) -> None:
        self.topics: list[list[Topic]] = []
        self.records: list[Record] = []

    async def load_topics(self) -> list[Topic]:
        return []

    async def save_topics(self, topics: list[Topic]) -> None:
        self.topics.append(topics)

    async def append_record(self, record: Record) -> None:
        self.records.append(record)


def delivery(
    delivery_id: int, text: str = "hi", limit_ms: int = 4000
) -> local_pb2.Delivery:
    return local_pb2.Delivery(
        delivery_id=delivery_id,
        message_id=f"m-{delivery_id}",
        sender="sender@host",
        text=text,
        time_limit_ms=limit_ms,
    )


async def test_not_registered_puts_the_agent_in_waiting() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent = await client.register(name="bot", stable_id="id", handler=accept)
        conn = await fake.next_agent(timeout=5)
        await conn.not_registered(
            local_pb2.NOT_REGISTERED_REASON_BROKER_DEGRADED, "diagnostics only"
        )
        for _ in range(100):
            if agent.state.phase is Phase.WAITING:
                break
            await asyncio.sleep(0.01)
        assert agent.state.phase is Phase.WAITING
        assert isinstance(agent.state.err, BrokerDegradedError)
        assert agent.state.err.code == 19
        assert agent.state.err.reason == "broker_degraded"
        await agent.close()
        await client.close()


async def test_agent_changed_updates_a_registered_state() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, conn = await start_agent(fake, client)
        await conn.changed(
            local_pb2.AgentChangedEvent(
                agent_id="agent-1",
                agent_address="renamed@hostA",
                agent_unique_address="renamed [x]@fp",
            )
        )
        for _ in range(100):
            if agent.state.address == "renamed@hostA":
                break
            await asyncio.sleep(0.01)
        assert agent.state.address == "renamed@hostA"
        assert agent.state.unique_address == "renamed [x]@fp"
        await agent.close()
        await client.close()


async def test_registration_complete_sets_the_sender_field() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent = await client.register(name="bot", stable_id="id", handler=accept)
        conn = await fake.next_agent(timeout=5)
        await conn.complete(
            "agent-1", "bot@hostA", sender_field="bot@hostA#111111111111"
        )
        await agent.wait_registered(timeout=5)
        assert agent.state.sender_field == "bot@hostA#111111111111"
        await agent.close()
        await client.close()


async def test_registration_complete_without_a_sender_field_leaves_it_empty() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent = await client.register(name="bot", stable_id="id", handler=accept)
        conn = await fake.next_agent(timeout=5)
        await conn.send(
            local_pb2.AgentDown(
                registration_complete=local_pb2.RegistrationComplete(
                    agent_id="agent-1",
                    agent_address="bot@hostA",
                    agent_unique_address="bot [0]@" + "0" * 64,
                )
            )
        )
        await agent.wait_registered(timeout=5)
        assert agent.state.sender_field == ""
        await agent.close()
        await client.close()


async def test_agent_changed_replaces_and_keeps_the_sender_field() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent = await client.register(name="bot", stable_id="id", handler=accept)
        conn = await fake.next_agent(timeout=5)
        await conn.complete(
            "agent-1", "bot@hostA", sender_field="bot@hostA#111111111111"
        )
        await agent.wait_registered(timeout=5)
        await conn.changed(
            local_pb2.AgentChangedEvent(
                agent_id="agent-1",
                agent_address="renamed@hostA",
                agent_unique_address="renamed [x]@fp",
                agent_sender_field="renamed@hostA#222222222222",
            )
        )
        await wait_until(lambda: agent.state.address == "renamed@hostA")
        assert agent.state.sender_field == "renamed@hostA#222222222222"
        await conn.changed(
            local_pb2.AgentChangedEvent(
                agent_id="agent-1",
                agent_address="third@hostA",
                agent_unique_address="third [y]@fp",
            )
        )
        await wait_until(lambda: agent.state.address == "third@hostA")
        assert agent.state.sender_field == "renamed@hostA#222222222222"
        await agent.close()
        await client.close()


async def test_agent_changed_only_in_the_sender_field_calls_on_state() -> None:
    states: list[State] = []
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, conn = await start_agent(fake, client, on_state=states.append)
        count = len(states)
        await conn.changed(
            local_pb2.AgentChangedEvent(
                agent_id="agent-1",
                agent_address=agent.state.address,
                agent_unique_address=agent.state.unique_address,
                agent_sender_field="bot@hostA#ffffffffffff",
            )
        )
        await wait_until(lambda: agent.state.sender_field == "bot@hostA#ffffffffffff")
        assert len(states) == count + 1
        assert states[-1].sender_field == "bot@hostA#ffffffffffff"
        await agent.close()
        await client.close()


def test_state_equality_includes_the_sender_field() -> None:
    state = State(Phase.REGISTERED, None)
    assert Agent._state_equal(state, State(Phase.REGISTERED, None))
    assert not Agent._state_equal(
        state,
        State(Phase.REGISTERED, None, sender_field="bot@hostA#0123456789ab"),
    )


async def test_rename_and_set_status_report_while_registered() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, conn = await start_agent(fake, client)
        agent.rename("newname")
        up = await next_up(conn)
        assert up.WhichOneof("event") == "name_report"
        assert up.name_report.name == "newname"
        agent.set_status(Status.BUSY)
        up = await next_up(conn)
        assert up.WhichOneof("event") == "status_report"
        assert up.status_report.status == local_pb2.AGENT_STATUS_BUSY
        await agent.close()
        await client.close()


async def test_a_refused_registration_waits_for_a_rename() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent = await client.register(name="bot", stable_id="id", handler=accept)
        try:
            conn = await fake.next_agent(timeout=5)
            conn.refuse(
                GRPCStatus.INVALID_ARGUMENT,
                error_detail(local_pb2.ERROR_CODE_INVALID_ARGUMENT, "bad name"),
            )
            for _ in range(100):
                if agent.state.phase is Phase.REFUSED:
                    break
                await asyncio.sleep(0.01)
            assert agent.state.phase is Phase.REFUSED
            assert isinstance(agent.state.err, InvalidArgumentError)
            assert str(agent.state.err) == "invalid_argument: bad name"
            agent.rename("newbot")
            conn2 = await fake.next_agent(timeout=5)
            assert conn2.first.registration.name == "newbot"
            await conn2.complete("agent-1", "newbot@hostA")
            await agent.wait_registered(timeout=5)
        finally:
            await agent.close()
            await client.close()


async def test_unimplemented_register_agent_is_a_version_mismatch() -> None:
    # A Go Broker answers a RegisterAgent call it does not implement with a
    # trailers-only UNIMPLEMENTED; the agent classifies that stream end as a
    # version mismatch.
    from grpclib.exceptions import GRPCError

    class Lease:
        def __init__(self) -> None:
            self.released: list[bool] = []

        def release(self, *, dead: bool) -> None:
            self.released.append(dead)

    client = Client(socket_path="/nonexistent")
    agent = Agent(
        client,
        name="bot",
        stable_id="id",
        handler=accept,
        status=Status.UNSET,
        topics=[],
        store=None,
        on_state=None,
        on_registered=None,
        on_membership=None,
        on_dropped=None,
    )
    lease = Lease()
    result = await agent._finish_stream(
        GRPCError(GRPCStatus.UNIMPLEMENTED, "not implemented"),
        lease,  # type: ignore[arg-type]
        completed=False,
        stream_name="bot",
    )
    assert result.kind == "connecting_refusal"
    assert isinstance(result.state_err, VersionMismatchError)
    assert str(result.state_err) == (
        "version_mismatch: the running Broker is an older peers than this adapter; "
        "restart it with the installed peers"
    )
    assert lease.released == [False]
    await client.close()


async def test_re_registration_backs_off_and_resets_on_completion() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        delays: list[float] = []

        async def fast_sleep(delay: float) -> None:
            delays.append(delay)

        agent.sleep_impl = fast_sleep
        await fake.stop()
        await asyncio.sleep(0.2)
        assert delays[:3] == [0.25, 0.5, 1.0]

        await fake.restart()
        conn2 = await fake.next_agent(timeout=5)
        await conn2.complete("agent-1", "bot@hostA")
        await agent.wait_registered(timeout=5)
        count = len(delays)
        await fake.stop()
        await asyncio.sleep(0.2)
        assert delays[count] == 0.25
        await agent.close()
        await client.close()


async def test_delivery_outcomes_report_once() -> None:
    store = RecordingStore()

    async def not_accepted(message: object) -> Outcome:
        return Outcome.NOT_ACCEPTED

    async def raising(message: object) -> Outcome:
        raise RuntimeError("boom")

    async def late(message: object) -> Outcome:
        await asyncio.sleep(1)
        return Outcome.ACCEPTED

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, conn = await start_agent(fake, client, store=store, handler=accept)
        await conn.deliver(delivery(1))
        report = await next_up(conn)
        assert report.delivery_report.outcome == local_pb2.DELIVERY_OUTCOME_ACCEPTED
        assert len(store.records) == 1
        await agent.close()

        refused_store = RecordingStore()
        agent, conn = await start_agent(
            fake,
            client,
            name="ref",
            stable_id="id-ref",
            handler=not_accepted,
            store=refused_store,
        )
        await conn.deliver(delivery(1))
        report = await next_up(conn)
        assert report.delivery_report.outcome == local_pb2.DELIVERY_OUTCOME_NOT_ACCEPTED
        assert refused_store.records == []
        await agent.close()

        raising_store = RecordingStore()
        agent, conn = await start_agent(
            fake,
            client,
            name="raise",
            stable_id="id-raise",
            handler=raising,
            store=raising_store,
        )
        await conn.deliver(delivery(1))
        report = await next_up(conn)
        assert report.delivery_report.outcome == local_pb2.DELIVERY_OUTCOME_UNCERTAIN
        assert report.delivery_report.detail == "handler panicked"
        assert raising_store.records == []
        await agent.close()

        late_store = RecordingStore()
        agent, conn = await start_agent(
            fake,
            client,
            name="late",
            stable_id="id-late",
            handler=late,
            store=late_store,
        )
        await conn.deliver(delivery(1, limit_ms=20))
        report = await next_up(conn)
        assert report.delivery_report.outcome == local_pb2.DELIVERY_OUTCOME_UNCERTAIN
        assert report.delivery_report.detail == "time limit reached"
        assert late_store.records == []
        await agent.close()
        await client.close()


async def test_on_registered_task_is_cancelled_when_the_completion_ends() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        calls = 0
        started = asyncio.Event()
        cancelled = asyncio.Event()

        async def on_registered(agent: object, first: bool, auto: bool) -> None:
            nonlocal calls
            calls += 1
            if calls == 1:
                started.set()
                try:
                    await asyncio.sleep(10)
                except asyncio.CancelledError:
                    cancelled.set()
                    raise

        agent, conn = await start_agent(fake, client, on_registered=on_registered)
        await asyncio.wait_for(started.wait(), 5)
        await conn.not_registered(
            local_pb2.NOT_REGISTERED_REASON_BROKER_DEGRADED, "down"
        )
        await asyncio.wait_for(cancelled.wait(), 5)
        await conn.complete("agent-1", "bot@hostA")
        await agent.wait_registered(timeout=5)
        for _ in range(100):
            if calls == 2:
                break
            await asyncio.sleep(0.01)
        assert calls == 2
        await agent.close()
        await client.close()


async def test_a_refusal_after_headers_keeps_the_broker_error() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, conn = await start_agent(fake, client)
        conn.end()
        conn2 = await fake.next_agent(timeout=5)
        await conn2.open_downstream()
        conn2.refuse(
            GRPCStatus.RESOURCE_EXHAUSTED,
            error_detail(local_pb2.ERROR_CODE_QUOTA_EXCEEDED, "one agent only"),
        )
        await wait_until(lambda: isinstance(agent.state.err, QuotaExceededError))
        assert agent.state.phase is Phase.CONNECTING
        assert agent.state.err.code == 14
        assert str(agent.state.err) == "quota_exceeded: one agent only"
        await agent.close()
        await client.close()


async def test_a_reset_after_a_trailers_only_refusal_keeps_the_broker_error() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, conn = await start_agent(fake, client)
        conn.end()
        conn2 = await fake.next_agent(timeout=5)
        conn2.refuse_and_reset(
            GRPCStatus.RESOURCE_EXHAUSTED,
            error_detail(local_pb2.ERROR_CODE_QUOTA_EXCEEDED, "one agent only"),
        )
        try:
            await wait_until(lambda: isinstance(agent.state.err, QuotaExceededError))
        except AssertionError as exc:
            raise AssertionError(
                "expected QuotaExceededError, got "
                f"{type(agent.state.err).__name__}: {agent.state.err!r}"
            ) from exc
        assert agent.state.phase is Phase.CONNECTING
        assert agent.state.err.code == 14
        assert str(agent.state.err) == "quota_exceeded: one agent only"
        await agent.close()
        await client.close()


async def test_a_reset_after_started_headers_keeps_the_broker_error() -> None:
    # A server resets an already-started stream after the status in its
    # trailers; the client must read that status, not report unavailable.
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, conn = await start_agent(fake, client)
        conn.end()
        conn2 = await fake.next_agent(timeout=5)
        await conn2.open_downstream()
        conn2.refuse_and_reset(
            GRPCStatus.RESOURCE_EXHAUSTED,
            error_detail(local_pb2.ERROR_CODE_QUOTA_EXCEEDED, "one agent only"),
        )
        try:
            await wait_until(lambda: isinstance(agent.state.err, QuotaExceededError))
        except AssertionError as exc:
            raise AssertionError(
                "expected QuotaExceededError, got "
                f"{type(agent.state.err).__name__}: {agent.state.err!r}"
            ) from exc
        assert agent.state.phase is Phase.CONNECTING
        assert agent.state.err.code == 14
        assert str(agent.state.err) == "quota_exceeded: one agent only"
        await agent.close()
        await client.close()


async def test_a_reset_after_started_headers_refuses_and_records_the_name() -> None:
    # An invalid-argument refusal after the headers enters REFUSED and records
    # the refused name.
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, conn = await start_agent(fake, client)
        conn.end()
        conn2 = await fake.next_agent(timeout=5)
        await conn2.open_downstream()
        conn2.refuse_and_reset(
            GRPCStatus.INVALID_ARGUMENT,
            error_detail(local_pb2.ERROR_CODE_INVALID_ARGUMENT, "bad name"),
        )
        await wait_until(lambda: agent.state.phase is Phase.REFUSED)
        assert isinstance(agent.state.err, InvalidArgumentError)
        assert str(agent.state.err) == "invalid_argument: bad name"
        assert agent._refused_name == "bot"
        await agent.close()
        await client.close()


async def test_close_ends_a_version_mismatch_wait() -> None:
    async def version_two(
        request: local_pb2.HelloRequest,
    ) -> local_pb2.HelloResponse:
        return local_pb2.HelloResponse(protocol_version=2)

    from peers.testing import Handlers

    async with FakeBroker(Handlers(hello=version_two)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent = await client.register(name="bot", stable_id="id", handler=accept)
        await wait_until(lambda: isinstance(agent.state.err, VersionMismatchError))
        await asyncio.wait_for(agent.close(), 2)
        await asyncio.wait_for(client.close(), 2)


async def test_a_version_mismatch_is_seen_on_the_wire() -> None:
    async def version_two(
        request: local_pb2.HelloRequest,
    ) -> local_pb2.HelloResponse:
        return local_pb2.HelloResponse(protocol_version=2)

    from peers._localclient import UnavailablePhase
    from peers.testing import Handlers

    async with FakeBroker(Handlers(hello=version_two)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent = await client.register(name="bot", stable_id="id", handler=accept)
        delays: list[float] = []

        async def record_sleep(delay: float) -> None:
            delays.append(delay)
            await asyncio.sleep(0)

        agent.sleep_impl = record_sleep
        await wait_until(lambda: isinstance(agent.state.err, VersionMismatchError))
        error = agent.state.err
        assert isinstance(error, VersionMismatchError)
        assert error.unavailable is not None
        assert error.unavailable.phase is UnavailablePhase.VERSION_MISMATCH
        with pytest.raises(VersionMismatchError):
            await agent.wait_registered(timeout=1)
        hellos = [call for call in fake.calls if call.method == "Hello"]
        assert len(hellos) == 1
        # While the mismatch stays live the loop waits for it to end, so it
        # never reaches the backoff sleep; a loop that did not wait would keep
        # recording waits here.
        await asyncio.sleep(0.1)
        assert delays == []
        await agent.close()
        await client.close()


async def test_an_unimplemented_register_agent_on_the_wire_is_a_mismatch() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent = await client.register(name="bot", stable_id="id", handler=accept)
        conn = await fake.next_agent(timeout=5)
        conn.refuse(GRPCStatus.UNIMPLEMENTED)
        await wait_until(lambda: isinstance(agent.state.err, VersionMismatchError))
        error = agent.state.err
        assert isinstance(error, VersionMismatchError)
        assert str(error) == (
            "version_mismatch: the running Broker is an older peers than this "
            "adapter; restart it with the installed peers"
        )
        await agent.close()
        await client.close()


async def test_send_after_close_records_not_sent_without_hanging() -> None:
    store = RecordingStore()
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client, store=store)
        await agent.close()
        with pytest.raises(NotRegisteredError):
            await asyncio.wait_for(agent.send("a@b", "t"), 1)
        assert store.records[-1].result == "not_sent"
        await client.close()


async def test_a_lone_surrogate_name_is_replaced_on_the_wire() -> None:
    # chr(0xD800) is a lone surrogate; check_name accepts the replaced text and
    # protobuf accepts it, while the raw surrogate would raise UnicodeEncodeError.
    lone = chr(0xD800)
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent = await client.register(
            name="bot" + lone, stable_id="id" + lone, handler=accept
        )
        conn = await fake.next_agent(timeout=5)
        assert conn.first.registration.name == "bot" + chr(0xFFFD)
        assert conn.first.registration.stable_id == "id" + chr(0xFFFD)
        await conn.complete("agent-1", "bot@hostA")
        await agent.wait_registered(timeout=5)
        agent.rename("new" + lone)
        up = await next_up(conn)
        assert up.name_report.name == "new" + chr(0xFFFD)
        await agent.close()
        await client.close()


async def test_send_text_is_replaced_on_the_wire() -> None:
    seen: list[str] = []

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        seen.append(request.message)
        return local_pb2.SendResponse()

    from peers.testing import Handlers

    async with FakeBroker(Handlers(send=send)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        await agent.send("a@host", "hi" + chr(0xD800))
        assert seen == ["hi" + chr(0xFFFD)]
        await agent.close()
        await client.close()


async def test_an_unknown_not_registered_reason_is_rendered() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent = await client.register(name="bot", stable_id="id", handler=accept)
        conn = await fake.next_agent(timeout=5)
        await conn.not_registered(99, "details")
        await wait_until(lambda: agent.state.phase is Phase.WAITING)
        assert isinstance(agent.state.err, NotRegisteredError)
        assert agent.state.err.reason == "99"
        await conn.complete("agent-1", "bot@hostA")
        await agent.wait_registered(timeout=5)
        await agent.close()
        await client.close()


async def test_a_not_registered_reason_other_than_degraded() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent = await client.register(name="bot", stable_id="id", handler=accept)
        conn = await fake.next_agent(timeout=5)
        await conn.not_registered(
            local_pb2.NOT_REGISTERED_REASON_NAME_UNUSABLE, "pick another name"
        )
        await wait_until(lambda: agent.state.phase is Phase.WAITING)
        assert isinstance(agent.state.err, NotRegisteredError)
        assert agent.state.err.reason == "name_unusable"
        await agent.close()
        await client.close()


async def test_a_handler_cancelling_itself_does_not_stop_dispatch() -> None:
    calls = 0

    async def handler(message: object) -> Outcome:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise asyncio.CancelledError()
        return Outcome.ACCEPTED

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, conn = await start_agent(fake, client, handler=handler)
        await conn.deliver(delivery(1))
        first = await next_up(conn)
        await conn.deliver(delivery(2))
        second = await next_up(conn)
        assert first.delivery_report.outcome == local_pb2.DELIVERY_OUTCOME_UNCERTAIN
        assert first.delivery_report.detail == "handler panicked"
        assert second.delivery_report.outcome == local_pb2.DELIVERY_OUTCOME_ACCEPTED
        await asyncio.wait_for(agent.close(), 2)
        await client.close()


async def test_a_lost_stream_does_not_wait_for_a_running_handler() -> None:
    release = asyncio.Event()
    started = asyncio.Event()

    async def handler(message: object) -> Outcome:
        started.set()
        await release.wait()
        return Outcome.ACCEPTED

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, conn = await start_agent(fake, client, handler=handler)
        await conn.deliver(delivery(1, limit_ms=20000))
        await asyncio.wait_for(started.wait(), 5)
        try:
            await fake.restart()
            conn2 = await fake.next_agent(timeout=1)
            assert conn2.first.registration.name == "bot"
            await conn2.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
        finally:
            # Release the handler and close both sides whatever happened above,
            # so a failed reconnection leaves no stream, dispatcher or handler
            # waiting behind it.
            release.set()
            await agent.close()
            await client.close()


async def test_close_is_cancel_safe_and_finishes_everything() -> None:
    started = asyncio.Event()

    async def handler(message: object) -> Outcome:
        started.set()
        await asyncio.sleep(5)
        return Outcome.ACCEPTED

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, conn = await start_agent(fake, client, handler=handler)
        await conn.deliver(delivery(1, limit_ms=10000))
        await asyncio.wait_for(started.wait(), 5)
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.2):
                await agent.close()
        await asyncio.wait_for(client.close(), 7)
        await asyncio.wait_for(conn.wait_done(), 7)
        report = await conn.recv(timeout=1)
        while report is not None and not report.HasField("delivery_report"):
            report = await conn.recv(timeout=1)
        assert report is not None
        assert report.delivery_report.delivery_id == 1


async def test_a_delivery_arriving_during_close_is_reported_closing() -> None:
    started = asyncio.Event()

    async def handler(message: object) -> Outcome:
        started.set()
        await asyncio.sleep(3)
        return Outcome.ACCEPTED

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, conn = await start_agent(fake, client, handler=handler)
        await conn.deliver(delivery(1))
        await asyncio.wait_for(started.wait(), 5)
        close_task = asyncio.ensure_future(agent.close())
        # Deliver only after the dispatcher itself is closing, so the second
        # event takes the closing path rather than being queued behind the
        # first handler; the dispatcher settles both shapes with the same text.
        await wait_until(
            lambda: any(dispatcher._closing for dispatcher in agent._dispatchers)
        )
        await conn.deliver(delivery(2))
        report = await next_up(conn)
        while not report.HasField("delivery_report"):
            report = await next_up(conn)
        assert report.delivery_report.delivery_id == 2
        assert report.delivery_report.outcome == local_pb2.DELIVERY_OUTCOME_NOT_ACCEPTED
        assert report.delivery_report.detail == "closing"
        await asyncio.wait_for(close_task, 8)
        await client.close()


async def test_a_completion_during_close_does_not_call_on_registered() -> None:
    release = asyncio.Event()
    started = asyncio.Event()
    calls = 0

    async def handler(message: object) -> Outcome:
        started.set()
        await release.wait()
        return Outcome.ACCEPTED

    async def on_registered(agent: object, first: bool, auto: bool) -> None:
        nonlocal calls
        calls += 1

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, conn = await start_agent(
            fake, client, handler=handler, on_registered=on_registered
        )
        await wait_until(lambda: calls == 1)
        # A running handler keeps the dispatcher closing, so the closing loop
        # keeps reading the stream while the completion arrives.
        await conn.deliver(delivery(1))
        await asyncio.wait_for(started.wait(), 5)
        close_task = asyncio.ensure_future(agent.close())
        await wait_until(lambda: agent._stop.is_set())
        await asyncio.sleep(0.05)
        await conn.complete("agent-2", "bot@hostA")
        await asyncio.sleep(0.05)
        assert calls == 1
        release.set()
        await asyncio.wait_for(close_task, 8)
        assert calls == 1
        await client.close()


async def test_re_registration_backoff_reaches_the_cap_and_ignores_plain_ends() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        delays: list[float] = []

        async def fast_sleep(delay: float) -> None:
            delays.append(delay)

        agent.sleep_impl = fast_sleep
        await fake.stop()
        await wait_until(lambda: len(delays) >= 7)
        assert delays[:7] == [0.25, 0.5, 1.0, 2.0, 4.0, 5.0, 5.0]
        await fake.restart()
        conn2 = await fake.next_agent(timeout=5)
        # Take the index with the new stream open: while the Broker restarts,
        # failed connections append waits of their own, so an index taken
        # before the stream opens reads one of those instead of the wait the
        # ended stream earned.
        count = len(delays)
        conn2.end()
        await wait_until(lambda: len(delays) > count)
        assert delays[count] == 5.0
        await agent.close()
        await client.close()


async def test_a_state_change_after_close_is_ignored() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        await agent.close()
        await agent._set_state(State(Phase.CONNECTING, None))
        assert agent.state.phase is Phase.CLOSED
        await client.close()


async def test_sleep_returns_at_once_once_the_agent_stopped() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        await agent.close()
        assert await agent.sleep(10) is False
        await client.close()


class _LeaseStub:
    def release(self, *, dead: bool) -> None:
        return None


async def drive_one_refusal(
    monkeypatch: pytest.MonkeyPatch,
    *,
    renamed: bool,
    wait_returns: bool,
    kind: str = "refused",
    completed: bool = False,
    serves: list[tuple[str, bool]] | None = None,
    sleeps: list[float] | None = None,
) -> list[str]:
    client = Client(socket_path="/nonexistent")
    agent = Agent(
        client,
        name="bot",
        stable_id="id",
        handler=accept,
        status=Status.UNSET,
        topics=[],
        store=None,
        on_state=None,
        on_registered=None,
        on_membership=None,
        on_dropped=None,
    )
    agent._refused_name = "bot"
    if renamed:
        agent._name = "newbot"

    async def acquire(stop: asyncio.Event) -> _LeaseStub:
        return _LeaseStub()

    # Both the refused result and the completed mark describe one stream end,
    # so a multi-stream run lists them in the order the loop meets them.
    remaining = list(serves) if serves is not None else [(kind, completed)]

    async def serve(lease: object) -> _Result:
        result_kind, result_completed = remaining.pop(0)
        if not remaining:
            agent._stop.set()
        error: BaseException | None = None
        if result_kind == "refused":
            error = InvalidArgumentError(
                code=local_pb2.ERROR_CODE_INVALID_ARGUMENT, message="bad name"
            )
        return _Result(result_kind, error, result_completed)

    async def wait_for_rename() -> bool:
        return wait_returns

    if sleeps is not None:

        async def record(delay: float) -> None:
            sleeps.append(delay)

        agent.sleep_impl = record

    monkeypatch.setattr(client, "_acquire", acquire)
    monkeypatch.setattr(agent, "_serve", serve)
    monkeypatch.setattr(agent, "_wait_for_rename", wait_for_rename)
    await agent._run()
    await asyncio.sleep(0.01)
    await client.close()
    return [agent.state.phase.value]


async def test_the_refused_result_restarts_without_waiting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert await drive_one_refusal(monkeypatch, renamed=True, wait_returns=False) == [
        "connecting"
    ]


async def test_the_refused_result_returns_when_the_run_stops(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert await drive_one_refusal(monkeypatch, renamed=False, wait_returns=False) == [
        "refused"
    ]


async def test_the_refused_state_is_reported_when_the_rename_wait_ends(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The rename wait returns, but the stopped stream ends the run; the REFUSED
    # state the refusal scheduled is what the agent reports.
    assert await drive_one_refusal(monkeypatch, renamed=False, wait_returns=True) == [
        "refused"
    ]


async def test_the_run_returns_when_serve_reports_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert await drive_one_refusal(
        monkeypatch, renamed=False, wait_returns=False, kind="closed"
    ) == ["connecting"]


async def test_flushing_a_closing_stream_half_closes_it() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        s = _Stream(
            stream=object(),
            stub=object(),  # type: ignore[arg-type]
            name="bot",
            status=None,
            send_queue=asyncio.Queue(),
            events=asyncio.Queue(),
        )

        async def writer_body() -> None:
            assert await s.send_queue.get() is None

        writer = asyncio.ensure_future(writer_body())
        await agent._flush_closing(s, writer)
        assert writer.done()
        await agent.close()
        await client.close()


async def test_a_closing_flush_cancelled_before_the_writer_returns() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        s = _Stream(
            stream=object(),
            stub=object(),  # type: ignore[arg-type]
            name="bot",
            status=None,
            send_queue=asyncio.Queue(),
            events=asyncio.Queue(),
        )

        async def never() -> None:
            await asyncio.sleep(10)

        writer = asyncio.ensure_future(never())
        task = asyncio.ensure_future(agent._flush_closing(s, writer))
        await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert writer.cancelled()
        await agent.close()
        await client.close()


async def test_a_cancelled_closing_flush_ends_the_run_task_cancelled() -> None:
    # A closing flush cancelled while its writer is blocked ends the run task
    # cancelled.
    writer_blocked = asyncio.Event()

    class _BlockedStream:
        async def __aenter__(self) -> "_BlockedStream":
            return self

        async def __aexit__(self, *exc: object) -> None:
            return None

        async def send_message(self, up: object) -> None:
            return None

        async def recv_message(self) -> object:
            await asyncio.Event().wait()
            return None

        async def end(self) -> None:
            writer_blocked.set()
            await asyncio.Event().wait()

        async def cancel(self) -> None:
            return None

    class _Registration:
        def __init__(self, stream: _BlockedStream) -> None:
            self._stream = stream

        def open(self) -> _BlockedStream:
            return self._stream

    class _Stub:
        def __init__(self, stream: _BlockedStream) -> None:
            self.RegisterAgent = _Registration(stream)

    class _Conn:
        def __init__(self, stream: _BlockedStream) -> None:
            self.stub = _Stub(stream)

    class _Lease:
        def __init__(self, stream: _BlockedStream) -> None:
            self.conn = _Conn(stream)

        def release(self, *, dead: bool) -> None:
            return None

    client = Client(socket_path="/nonexistent")
    agent = Agent(
        client,
        name="bot",
        stable_id="id",
        handler=accept,
        status=Status.UNSET,
        topics=[],
        store=None,
        on_state=None,
        on_registered=None,
        on_membership=None,
        on_dropped=None,
    )
    agent._stop.set()
    task = asyncio.ensure_future(agent._serve(_Lease(_BlockedStream())))  # type: ignore[arg-type]
    await asyncio.wait_for(writer_blocked.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await client.close()


async def test_a_completed_stream_resets_the_backoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []
    # Two streams end without a completion, growing the wait to 0.5 s; the
    # third one completes, and the wait after it must drop back to 0.25 s.
    assert await drive_one_refusal(
        monkeypatch,
        renamed=False,
        wait_returns=False,
        serves=[
            ("connecting_refusal", False),
            ("connecting_refusal", False),
            ("connecting_refusal", True),
            ("connecting_refusal", False),
        ],
        sleeps=sleeps,
    ) == ["connecting"]
    assert sleeps == [0.25, 0.5, 0.25]


def fake_stream() -> _Stream:
    return _Stream(
        stream=object(),
        stub=object(),  # type: ignore[arg-type]
        name="bot",
        status=None,
        send_queue=asyncio.Queue(),
        events=asyncio.Queue(),
    )


async def test_a_stream_error_event_is_kept() -> None:
    from grpclib.const import Status as GrpcStatus
    from grpclib.exceptions import GRPCError

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)

        async def accepted(message: object) -> None:
            return None

        dispatcher = Dispatcher(accept, accepted, lambda i, o, d: None, agent.logger)
        error = GRPCError(GrpcStatus.INTERNAL, "boom")
        await agent._handle_stream_event(fake_stream(), dispatcher, "error", error)
        assert agent._end_exc is error
        await dispatcher.close()
        await agent.close()
        await client.close()


async def test_a_closing_stream_reports_the_end_it_reads() -> None:
    release = asyncio.Event()
    started = asyncio.Event()

    async def handler(message: object) -> Outcome:
        started.set()
        await release.wait()
        return Outcome.ACCEPTED

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        reports: list[tuple[int, int, str]] = []
        dispatcher = Dispatcher(
            handler,
            lambda message: asyncio.sleep(0),
            lambda i, o, d: reports.append((i, o, d)),
            agent.logger,
        )
        s = fake_stream()
        dispatcher.dispatch(delivery(1))
        await asyncio.wait_for(started.wait(), 5)
        agent._stop.set()
        task = asyncio.ensure_future(agent._process_events(s, dispatcher))
        await asyncio.sleep(0.01)
        s.events.put_nowait(("end", None))
        await asyncio.sleep(0.01)
        release.set()
        await asyncio.wait_for(task, 2)
        assert agent._end_exc is None
        await agent.close()
        await client.close()


async def test_cancelling_the_closing_loop_cancels_its_getter() -> None:
    release = asyncio.Event()
    started = asyncio.Event()

    async def handler(message: object) -> Outcome:
        started.set()
        await release.wait()
        return Outcome.ACCEPTED

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        dispatcher = Dispatcher(
            handler,
            lambda message: asyncio.sleep(0),
            lambda i, o, d: None,
            agent.logger,
        )
        dispatcher.dispatch(delivery(1))
        await asyncio.wait_for(started.wait(), 5)
        agent._stop.set()
        task = asyncio.ensure_future(agent._process_events(fake_stream(), dispatcher))
        await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        release.set()
        await agent.close()
        await client.close()


async def test_error_equality_recurses_into_a_version_mismatch() -> None:
    from peers._localclient import BrokerUnavailableError as Unavailable
    from peers._localclient import UnavailablePhase

    def mismatch() -> VersionMismatchError:
        return VersionMismatchError(
            code=7,
            message="version_mismatch: detail",
            unavailable=Unavailable(
                UnavailablePhase.VERSION_MISMATCH, "detail", "remedy"
            ),
        )

    left = mismatch()
    right = mismatch()
    assert left is not right
    assert left.unavailable is not right.unavailable
    assert _error_equal(left, right) is True


async def test_close_interrupts_a_stuck_connection_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from typing import Any

    client = Client(socket_path="/nonexistent")

    async def stuck() -> Any:
        await asyncio.sleep(10)

    monkeypatch.setattr(client._connector, "connect", stuck)
    await client.register(name="bot", stable_id="id", handler=accept)
    await asyncio.wait_for(client.close(), 2)


async def test_cancelling_the_registration_loop_ends_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from typing import Any

    client = Client(socket_path="/nonexistent")

    async def stuck() -> Any:
        await asyncio.sleep(10)

    monkeypatch.setattr(client._connector, "connect", stuck)
    agent = await client.register(name="bot", stable_id="id", handler=accept)
    assert agent._run_task is not None
    agent._run_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await agent._run_task
    await asyncio.wait_for(client.close(), 2)


async def test_retired_dispatchers_do_not_accumulate() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        for _ in range(5):
            await fake.restart()
            conn = await fake.next_agent(timeout=5)
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
        await wait_until(lambda: len(agent._dispatchers) <= 1)
        assert len(agent._dispatchers) <= 1
        await agent.close()
        await client.close()


async def test_a_cancelled_sleep_cancels_its_waiters() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        before = set(asyncio.all_tasks())
        task = asyncio.ensure_future(agent.sleep(10))
        await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0.1)
        extra = set(asyncio.all_tasks()) - before
        assert extra == set()
        await agent.close()
        await client.close()


async def test_a_join_cancelled_twice_waits_for_the_save_before_notifying() -> None:
    # A join cancelled twice still waits for the held save before on_membership.
    save_started = asyncio.Event()
    release_save = asyncio.Event()
    memberships: list[list[str]] = []

    class HeldSaveStore(RecordingStore):
        async def save_topics(self, topics: list[Topic]) -> None:
            save_started.set()
            await release_save.wait()
            await super().save_topics(topics)

    async def echo_join(
        request: local_pb2.JoinTopicRequest,
    ) -> local_pb2.JoinTopicResponse:
        return local_pb2.JoinTopicResponse(topics=[request.name])

    async with FakeBroker(Handlers(join_topic=echo_join)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(
            fake,
            client,
            store=HeldSaveStore(),
            on_membership=lambda topics: memberships.append(
                [topic.name for topic in topics]
            ),
        )
        task = asyncio.ensure_future(agent.join(Topic("t1")))
        await asyncio.wait_for(save_started.wait(), 5)
        task.cancel()
        for _ in range(10):
            await asyncio.sleep(0)
        # Yield so the first cancellation is delivered before the second.
        task.cancel()
        for _ in range(10):
            await asyncio.sleep(0)
        assert memberships == []
        release_save.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert memberships[-1] == ["t1"]
        await agent.close()
        await client.close()


async def test_an_agent_ends_its_tasks_when_the_loop_shuts_down() -> None:
    from peers.testing import FakeAgentConn

    async with FakeBroker() as fake:

        def program() -> None:
            async def main() -> None:
                client = Client(socket_path=fake.socket_path)
                agent = await client.register(
                    name="bot", stable_id="id", handler=accept
                )
                await agent.wait_registered(timeout=5)

            asyncio.run(main())

        conn_future: asyncio.Future[FakeAgentConn] = (
            asyncio.get_running_loop().create_future()
        )

        async def accept_one() -> None:
            conn = await fake.next_agent(timeout=5)
            conn_future.set_result(conn)
            await conn.complete("agent-1", "bot@hostA")

        acceptor = asyncio.ensure_future(accept_one())
        await asyncio.wait_for(asyncio.to_thread(program), 8)
        conn = await asyncio.wait_for(conn_future, 1)
        await asyncio.wait_for(conn.wait_done(), 5)
        acceptor.cancel()


def file_policy(tmp_path: object) -> local_pb2.FilePolicy:
    return local_pb2.FilePolicy(
        receive_dir=str(tmp_path) + "/received",
        receive_quota_mib=1024,
        min_free_mib=0,
        no_write_dirs=[],
        never_send=[],
        offer_lifetime=Duration(seconds=30),
        resume_window=Duration(seconds=5),
        stall_timeout=Duration(seconds=2),
    )


def offer_delivery(tmp_path: object, delivery_id: int = 1) -> local_pb2.Delivery:
    base = str(tmp_path) + "/src.txt"
    offer = local_pb2.FileOffer(
        path=base,
        real_path=base,
        name="src.txt",
        path_type="file",
        size=5,
        sha256="ab" * 32,
        mode=0o644,
        owner=local_pb2.FileOwner(uid=0, name="root"),
        modified="2026-12-14T00:00:00Z",
        delivery="inline",
        media_type="text/plain",
    )
    message = local_pb2.FileMessage(offer_id=str(uuid.uuid4()), offer=offer)
    return local_pb2.Delivery(
        delivery_id=delivery_id,
        message_id="m-1",
        sender="alice@host",
        sender_unique_address="alice [1]@" + "a" * 64,
        file=message,
        sender_allowed=True,
        time_limit_ms=30_000,
    )


async def test_a_file_delivery_reaches_the_engine_not_the_handler(
    tmp_path: object,
) -> None:
    events: list[FileEvent] = []
    message_calls: list[object] = []

    def message_handler(message: object) -> Outcome:
        message_calls.append(message)
        return Outcome.ACCEPTED

    def file_handler(event: FileEvent) -> None:
        events.append(event)

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        return local_pb2.SendResponse()

    async def report(
        request: local_pb2.FileEventRequest,
    ) -> local_pb2.FileEventResponse:
        return local_pb2.FileEventResponse()

    handlers = Handlers(
        send=send,
        get_file_policy=file_policy_answer(file_policy(tmp_path)),
        report_file_event=report,
    )
    async with FakeBroker(handlers) as fake:
        async with Client(socket_path=fake.socket_path) as client:
            agent, conn = await start_agent(
                fake, client, handler=message_handler, file_handler=file_handler
            )
            await conn.deliver(offer_delivery(tmp_path))
            await wait_until(lambda: bool(events))
            assert message_calls == []
            assert events[0].kind is FileEventKind.OFFERED
            assert events[0].notice.startswith("file transfer:")
            await agent.close()


async def test_a_raising_file_handler_is_logged_and_ignored(
    tmp_path: object, caplog: pytest.LogCaptureFixture
) -> None:
    def file_handler(event: FileEvent) -> None:
        raise RuntimeError("boom")

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        return local_pb2.SendResponse()

    async def report(
        request: local_pb2.FileEventRequest,
    ) -> local_pb2.FileEventResponse:
        return local_pb2.FileEventResponse()

    handlers = Handlers(
        send=send,
        get_file_policy=file_policy_answer(file_policy(tmp_path)),
        report_file_event=report,
    )
    caplog.set_level(logging.ERROR, logger="peers")
    async with FakeBroker(handlers) as fake:
        async with Client(socket_path=fake.socket_path) as client:
            agent, conn = await start_agent(
                fake, client, handler=accept, file_handler=file_handler
            )
            await conn.deliver(offer_delivery(tmp_path))
            await wait_until(
                lambda: any(
                    "file handler raised" in record.message for record in caplog.records
                )
            )
            await agent.close()


async def test_file_calls_refuse_an_unregistered_agent() -> None:
    async with FakeBroker() as fake:
        async with Client(socket_path=fake.socket_path) as client:
            agent = await client.register(name="bot", stable_id="id", handler=accept)
            with pytest.raises(NotRegisteredError):
                await agent.send_file("friend@host", "/tmp/x")
            assert agent.transfers().incoming == []


def content_offer_delivery(
    tmp_path: object, content: bytes, *, delivery_id: int = 1
) -> local_pb2.Delivery:
    base = str(tmp_path) + "/src.txt"
    offer = local_pb2.FileOffer(
        path=base,
        real_path=base,
        name="src.txt",
        path_type="file",
        size=len(content),
        sha256=hashlib.sha256(content).hexdigest(),
        mode=0o644,
        owner=local_pb2.FileOwner(uid=0, name="root"),
        modified="2026-12-14T00:00:00Z",
        delivery="inline",
        media_type="text/plain",
    )
    message = local_pb2.FileMessage(offer_id=str(uuid.uuid4()), offer=offer)
    return local_pb2.Delivery(
        delivery_id=delivery_id,
        message_id=f"m-{delivery_id}",
        sender="alice@host",
        sender_unique_address="alice [1]@" + "a" * 64,
        file=message,
        sender_allowed=True,
        time_limit_ms=30_000,
    )


async def test_a_coroutine_file_handler_is_called_in_state_order(
    tmp_path: object,
) -> None:
    events: list[FileEventKind] = []
    content = b"hello"

    async def file_handler(event: FileEvent) -> None:
        events.append(event.kind)

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        return local_pb2.SendResponse()

    async def report(
        request: local_pb2.FileEventRequest,
    ) -> local_pb2.FileEventResponse:
        return local_pb2.FileEventResponse()

    handlers = Handlers(
        send=send,
        get_file_policy=file_policy_answer(file_policy(tmp_path)),
        report_file_event=report,
    )
    async with FakeBroker(handlers) as fake:
        async with Client(socket_path=fake.socket_path) as client:
            agent, conn = await start_agent(
                fake, client, handler=accept, file_handler=file_handler
            )
            offer = content_offer_delivery(tmp_path, content)
            await conn.deliver(offer)
            await wait_until(lambda: events == [FileEventKind.OFFERED])
            offer_id = agent.transfers().incoming[0].offer_id
            await agent.accept_file(offer_id)
            accept_call = next(
                call
                for call in fake.calls
                if call.method == "Send" and call.request.file.HasField("accept")
            )
            token = bytes(accept_call.request.file.accept.token)
            content_message = local_pb2.FileMessage(
                offer_id=offer_id,
                content=local_pb2.FileContent(
                    token=token, raw=content, name="src.txt", media_type="text/plain"
                ),
            )
            await conn.deliver(
                local_pb2.Delivery(
                    delivery_id=2,
                    message_id="m-2",
                    sender="alice@host",
                    sender_unique_address="alice [1]@" + "a" * 64,
                    file=content_message,
                    time_limit_ms=30_000,
                )
            )
            await wait_until(
                lambda: bool(events) and events[-1] is FileEventKind.RECEIVED
            )
            assert events == [FileEventKind.OFFERED, FileEventKind.RECEIVED]
            await agent.close()


async def test_a_file_handler_coroutine_is_cancelled_on_close(
    tmp_path: object,
) -> None:
    started = asyncio.Event()
    cancelled = {"value": False}

    async def file_handler(event: FileEvent) -> None:
        started.set()
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled["value"] = True
            raise

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        return local_pb2.SendResponse()

    async def report(
        request: local_pb2.FileEventRequest,
    ) -> local_pb2.FileEventResponse:
        return local_pb2.FileEventResponse()

    handlers = Handlers(
        send=send,
        get_file_policy=file_policy_answer(file_policy(tmp_path)),
        report_file_event=report,
    )
    async with FakeBroker(handlers) as fake:
        async with Client(socket_path=fake.socket_path) as client:
            agent, conn = await start_agent(
                fake, client, handler=accept, file_handler=file_handler
            )
            await conn.deliver(offer_delivery(tmp_path))
            await wait_until(lambda: started.is_set())
            await agent.close()
            assert cancelled["value"] is True


async def assert_no_frame(conn: FakeAgentConn) -> None:
    with pytest.raises(TimeoutError):
        await conn.recv(timeout=0.05)


async def test_a_session_bound_registration_carries_its_report() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=lambda: session_report(
                    pid=42, session_id="S1", continued_from="old"
                ),
            )
            conn = await fake.next_agent(timeout=5)
            up = conn.first
            assert up.WhichOneof("event") == "registration"
            assert up.registration.HasField("session")
            message = up.registration.session
            assert message.pid == 42
            assert message.started_at_ms == 1500
            assert message.session_id == "S1"
            assert message.continued_from == "old"
            assert list(message.default_topics) == []
            assert not message.HasField("memory")
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
        finally:
            await client.close()


async def test_a_session_report_equal_to_its_session_carries_no_continued_from() -> (
    None
):
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=lambda: session_report(
                    session_id="same", continued_from="same"
                ),
            )
            conn = await fake.next_agent(timeout=5)
            assert conn.first.registration.session.continued_from == ""
        finally:
            await client.close()


async def test_a_session_bound_registration_carries_the_memory_and_updates_it() -> None:
    initial = session_value(
        session_id="S1",
        name="bot",
        topics=[Topic("t0")],
        updated_at=EPOCH + timedelta(milliseconds=300),
    )
    updated = session_value(
        session_id="S1",
        name="bot",
        topics=[Topic("t1", True, "d")],
        updated_at=EPOCH + timedelta(milliseconds=900),
    )

    async def fast_sleep(delay: float) -> None:
        return None

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=lambda: session_report(session_id="S1"),
                session_memory=initial,
            )
            agent.sleep_impl = fast_sleep
            conn = await fake.next_agent(timeout=5)
            first = conn.first.registration.session
            assert first.HasField("memory")
            assert first.memory.session_id == "S1"
            assert [topic.name for topic in first.memory.topics] == ["t0"]
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            assert agent.session_memory == initial
            await conn.session_value(
                local_pb2.SessionValue(
                    session_id="S1",
                    name="bot",
                    topics=[
                        local_pb2.SessionTopic(
                            name="t1", is_public=True, description="d"
                        )
                    ],
                    updated_at_ms=900,
                )
            )
            await wait_until(lambda: agent.session_memory == updated)
            conn.end()
            conn2 = await fake.next_agent(timeout=5)
            second = conn2.first.registration.session
            assert second.HasField("memory")
            assert second.memory.session_id == "S1"
            assert second.memory.name == "bot"
            assert second.memory.updated_at_ms == 900
            assert len(second.memory.topics) == 1
            assert second.memory.topics[0].name == "t1"
            assert second.memory.topics[0].is_public is True
            assert second.memory.topics[0].description == "d"
            await conn2.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
        finally:
            await client.close()


async def test_session_memory_is_copied_in_and_out_and_answers_after_close() -> None:
    topics = [Topic("t1", True, "d")]
    given = session_value(
        session_id="S1", topics=topics, updated_at=EPOCH + timedelta(milliseconds=700)
    )

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=lambda: session_report(session_id="S1"),
                session_memory=given,
            )
            topics.append(Topic("t2"))
            conn = await fake.next_agent(timeout=5)
            wire = conn.first.registration.session.memory
            assert [topic.name for topic in wire.topics] == ["t1"]
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            held = agent.session_memory
            assert held is not None
            assert held is not given
            assert held.topics is not given.topics
            assert held.updated_at is given.updated_at
            held.topics.append(Topic("t3"))
            again = agent.session_memory
            assert again is not None
            assert [topic.name for topic in again.topics] == ["t1"]
            await agent.close()
            after = agent.session_memory
            assert after is not None
            assert after == again
            assert after.topics is not again.topics
        finally:
            await client.close()


async def test_the_session_callback_runs_for_each_registration() -> None:
    calls = 0

    def session() -> Any:
        nonlocal calls
        calls += 1
        return session_report(session_id=f"S-{calls}")

    async def fast_sleep(delay: float) -> None:
        return None

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
            )
            agent.sleep_impl = fast_sleep
            conn = await fake.next_agent(timeout=5)
            assert conn.first.registration.session.session_id == "S-1"
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            conn.end()
            conn2 = await fake.next_agent(timeout=5)
            assert conn2.first.registration.session.session_id == "S-2"
            assert calls == 2
            await conn2.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
        finally:
            await client.close()


async def test_a_raising_session_sends_no_frame_and_retries_after_the_backoff() -> None:
    calls = 0

    def session() -> Any:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("boom")
        return session_report(session_id="S2")

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
            )
            delays: list[float] = []
            gate = asyncio.Event()

            async def block_sleep(delay: float) -> None:
                delays.append(delay)
                await gate.wait()

            agent.sleep_impl = block_sleep
            await wait_until(lambda: agent.state.err is not None)
            with pytest.raises(TimeoutError):
                await agent.wait_registered(timeout=0.05)
            assert calls == 1
            assert agent.state.phase is Phase.CONNECTING
            err = agent.state.err
            assert isinstance(err, InvalidArgumentError)
            assert err.code == local_pb2.ERROR_CODE_INVALID_ARGUMENT
            assert err.message == "the session report could not be made: boom"
            assert isinstance(err.__cause__, RuntimeError)
            with pytest.raises(TimeoutError):
                await fake.next_agent(timeout=0.05)
            gate.set()
            conn = await fake.next_agent(timeout=5)
            assert conn.first.registration.session.session_id == "S2"
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            assert calls == 2
            assert delays == [0.25]
        finally:
            await client.close()


async def test_a_coroutine_session_that_raises_is_a_failed_report() -> None:
    calls = 0

    async def session() -> Any:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ValueError("async boom")
        return session_report(session_id="S3")

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
            )
            gate = asyncio.Event()

            async def block_sleep(delay: float) -> None:
                await gate.wait()

            agent.sleep_impl = block_sleep
            await wait_until(lambda: agent.state.err is not None)
            with pytest.raises(TimeoutError):
                await agent.wait_registered(timeout=0.05)
            err = agent.state.err
            assert isinstance(err, InvalidArgumentError)
            assert err.message == "the session report could not be made: async boom"
            assert isinstance(err.__cause__, ValueError)
            with pytest.raises(TimeoutError):
                await fake.next_agent(timeout=0.05)
            gate.set()
            conn = await fake.next_agent(timeout=5)
            assert conn.first.registration.session.session_id == "S3"
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            assert calls == 2
        finally:
            await client.close()


@pytest.mark.parametrize("kind", ["sync", "async", "self_cancel"])
async def test_a_cancelled_session_callback_is_a_failed_report(kind: str) -> None:
    calls = 0
    raised: asyncio.CancelledError | None = None

    def sync_session() -> Any:
        nonlocal calls, raised
        calls += 1
        if calls == 1:
            raised = asyncio.CancelledError()
            raise raised
        return session_report(session_id="S2")

    async def async_session() -> Any:
        nonlocal calls, raised
        calls += 1
        if calls == 1:
            raised = asyncio.CancelledError()
            raise raised
        return session_report(session_id="S2")

    async def self_cancelling_session() -> Any:
        nonlocal calls, raised
        calls += 1
        if calls == 1:
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            try:
                await asyncio.sleep(0)
            except asyncio.CancelledError as exc:
                raised = exc
                raise
            raise AssertionError("the cancelled callback resumed")
        return session_report(session_id="S2")

    callbacks: dict[str, Callable[[], Any]] = {
        "sync": sync_session,
        "async": async_session,
        "self_cancel": self_cancelling_session,
    }
    session = callbacks[kind]

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
            )
            delays: list[float] = []
            gate = asyncio.Event()

            async def block_sleep(delay: float) -> None:
                delays.append(delay)
                await gate.wait()

            agent.sleep_impl = block_sleep
            await wait_until(lambda: agent.state.err is not None)
            with pytest.raises(TimeoutError):
                await agent.wait_registered(timeout=0.05)
            assert calls == 1
            assert agent.state.phase is Phase.CONNECTING
            err = agent.state.err
            assert isinstance(err, InvalidArgumentError)
            assert err.message == (
                "the session report could not be made: CancelledError"
            )
            assert isinstance(raised, asyncio.CancelledError)
            assert err.__cause__ is raised
            with pytest.raises(TimeoutError):
                await fake.next_agent(timeout=0.05)
            gate.set()
            conn = await fake.next_agent(timeout=5)
            assert conn.first.registration.session.session_id == "S2"
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            assert calls == 2
            assert delays == [0.25]
        finally:
            await client.close()


async def test_a_session_returning_another_type_is_a_failed_report() -> None:
    calls = 0

    def session() -> Any:
        nonlocal calls
        calls += 1
        if calls == 1:
            return 7
        if calls == 2:
            return _wrong_type_async()
        return session_report(session_id="S4")

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
            )
            permits: asyncio.Queue[None] = asyncio.Queue()

            async def controlled_sleep(delay: float) -> None:
                await permits.get()

            agent.sleep_impl = controlled_sleep
            await wait_until(lambda: agent.state.err is not None)
            with pytest.raises(TimeoutError):
                await agent.wait_registered(timeout=0.05)
            err = agent.state.err
            assert isinstance(err, InvalidArgumentError)
            assert err.message == (
                "the session report could not be made: the session callback "
                "returned int, not a SessionReport"
            )
            assert isinstance(err.__cause__, TypeError)
            permits.put_nowait(None)
            await wait_until(
                lambda: (
                    isinstance(agent.state.err, InvalidArgumentError)
                    and "returned str" in agent.state.err.message
                )
            )
            err = agent.state.err
            assert isinstance(err, InvalidArgumentError)
            assert err.message == (
                "the session report could not be made: the session callback "
                "returned str, not a SessionReport"
            )
            assert isinstance(err.__cause__, TypeError)
            permits.put_nowait(None)
            conn = await fake.next_agent(timeout=5)
            assert conn.first.registration.session.session_id == "S4"
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            assert calls == 3
        finally:
            await client.close()


async def _wrong_type_async() -> Any:
    return "not a report"


async def test_a_session_report_failing_a_check_is_a_failed_report() -> None:
    calls = 0

    def session() -> Any:
        nonlocal calls
        calls += 1
        if calls == 1:
            return session_report(pid=0)
        return session_report(session_id="S5")

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
            )
            gate = asyncio.Event()

            async def block_sleep(delay: float) -> None:
                await gate.wait()

            agent.sleep_impl = block_sleep
            await wait_until(lambda: agent.state.err is not None)
            with pytest.raises(TimeoutError):
                await agent.wait_registered(timeout=0.05)
            err = agent.state.err
            assert isinstance(err, InvalidArgumentError)
            assert err.message == SESSION_PROCESS_TEXT
            assert err.__cause__ is None
            with pytest.raises(TimeoutError):
                await fake.next_agent(timeout=0.05)
            gate.set()
            conn = await fake.next_agent(timeout=5)
            assert conn.first.registration.session.session_id == "S5"
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            assert calls == 2
        finally:
            await client.close()


async def test_a_session_memory_conversion_failure_is_a_failed_report() -> None:
    calls = 0

    def session() -> SessionReport:
        nonlocal calls
        calls += 1
        return session_report(session_id=f"S-{calls}")

    memory = SessionValue(
        session_id="S1",
        name="bot",
        topics=[Topic(name=cast(Any, 7))],
        updated_at=EPOCH,
    )
    sleeps: list[float] = []
    permits: asyncio.Queue[None] = asyncio.Queue()

    async def controlled_sleep(delay: float) -> None:
        sleeps.append(delay)
        await permits.get()

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
                session_memory=memory,
            )
            agent.sleep_impl = controlled_sleep
            await wait_until(lambda: len(sleeps) == 1)
            assert calls == 1
            assert agent.state.phase is Phase.CONNECTING
            err = agent.state.err
            assert isinstance(err, InvalidArgumentError)
            assert err.message.startswith("the session report could not be made: ")
            assert isinstance(err.__cause__, TypeError)
            with pytest.raises(TimeoutError):
                await agent.wait_registered(timeout=0.05)
            with pytest.raises(TimeoutError):
                await fake.next_agent(timeout=0.05)
            permits.put_nowait(None)
            await wait_until(lambda: len(sleeps) == 2)
            assert calls == 2
            assert agent.state.phase is Phase.CONNECTING
            assert isinstance(agent.state.err, InvalidArgumentError)
            await asyncio.wait_for(agent.close(), 5)
            assert current_phase(agent) is Phase.CLOSED
        finally:
            await client.close()


async def test_a_session_start_time_offset_failure_is_a_failed_report() -> None:
    calls = 0
    cause = ValueError("utcoffset failed")

    class UnreadableTzInfo(tzinfo):
        def utcoffset(self, dt: datetime | None) -> timedelta | None:
            raise cause

        def dst(self, dt: datetime | None) -> timedelta | None:
            return None

        def tzname(self, dt: datetime | None) -> str | None:
            return None

    def session() -> SessionReport:
        nonlocal calls
        calls += 1
        if calls == 1:
            return SessionReport(
                pid=1234,
                started_at=datetime(2025, 1, 1, tzinfo=UnreadableTzInfo()),
                session_id="S1",
            )
        return session_report(session_id="S2")

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
            )
            gate = asyncio.Event()

            async def block_sleep(delay: float) -> None:
                await gate.wait()

            agent.sleep_impl = block_sleep
            await wait_until(lambda: agent.state.err is not None)
            with pytest.raises(TimeoutError):
                await agent.wait_registered(timeout=0.05)
            assert calls == 1
            assert agent.state.phase is Phase.CONNECTING
            err = agent.state.err
            assert isinstance(err, InvalidArgumentError)
            assert err.message.startswith("the session report could not be made: ")
            assert err.__cause__ is cause
            with pytest.raises(TimeoutError):
                await fake.next_agent(timeout=0.05)
            gate.set()
            conn = await fake.next_agent(timeout=5)
            assert conn.first.registration.session.session_id == "S2"
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            assert calls == 2
            await asyncio.wait_for(agent.close(), 5)
        finally:
            await client.close()


async def test_a_changed_process_after_the_first_frame_is_refused_and_retried() -> None:
    calls = 0

    def session() -> Any:
        nonlocal calls
        calls += 1
        if calls == 1:
            return session_report(session_id="S1")
        if calls == 2:
            return session_report(pid=999, session_id="S2")
        return session_report(session_id="S3")

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
            )
            sleeps: list[float] = []
            blocked = asyncio.Event()
            gate = asyncio.Event()

            async def control_sleep(delay: float) -> None:
                sleeps.append(delay)
                if len(sleeps) == 2:
                    blocked.set()
                    await gate.wait()

            agent.sleep_impl = control_sleep
            conn = await fake.next_agent(timeout=5)
            assert conn.first.registration.session.session_id == "S1"
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            conn.end()
            await asyncio.wait_for(blocked.wait(), 5)
            assert calls == 2
            assert agent.state.phase is Phase.CONNECTING
            err = agent.state.err
            assert isinstance(err, InvalidArgumentError)
            assert err.message == SAME_PROCESS_TEXT
            with pytest.raises(TimeoutError):
                await agent.wait_registered(timeout=0.05)
            gate.set()
            conn2 = await fake.next_agent(timeout=5)
            assert conn2.first.registration.session.pid == 1234
            assert conn2.first.registration.session.session_id == "S3"
            await conn2.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            assert calls == 3
            assert sleeps[:2] == [0.25, 0.5]
        finally:
            await client.close()


@pytest.mark.parametrize("after_cancel", ["return", "raise"])
async def test_closing_during_an_awaiting_session_discards_its_outcome(
    after_cancel: str,
) -> None:
    started = asyncio.Event()
    cancelled = {"value": False}

    async def session() -> SessionReport:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled["value"] = True
            if after_cancel == "return":
                return session_report()
            raise RuntimeError("after close") from None
        raise AssertionError("unreachable")

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            _agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
            )
            await asyncio.wait_for(started.wait(), 5)
            await asyncio.wait_for(_agent.close(), 5)
            assert cancelled["value"] is True
            assert _agent.state.phase is Phase.CLOSED
            assert _agent.session_memory is None
            with pytest.raises(TimeoutError):
                await fake.next_agent(timeout=0.05)
        finally:
            await client.close()


async def test_report_session_sends_only_on_a_changed_normalized_id() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=lambda: session_report(session_id="S", continued_from="S"),
            )
            conn = await fake.next_agent(timeout=5)
            assert conn.first.registration.session.continued_from == ""
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            await conn.session_value(
                local_pb2.SessionValue(
                    session_id="S",
                    name="bot",
                    topics=[local_pb2.SessionTopic(name="t1")],
                    updated_at_ms=1234,
                )
            )
            await wait_until(lambda: agent.session_memory is not None)
            agent.report_session(session_report(session_id="S", continued_from="S"))
            await assert_no_frame(conn)
            agent.report_session(session_report(session_id="S2", continued_from="S"))
            up = await next_up(conn)
            assert up.WhichOneof("event") == "session_report"
            message = up.session_report
            assert message.pid == 1234
            assert message.started_at_ms == 1500
            assert message.session_id == "S2"
            assert message.continued_from == "S"
            assert list(message.default_topics) == []
            assert message.HasField("memory")
            assert message.memory.session_id == "S"
            assert message.memory.name == "bot"
            assert message.memory.updated_at_ms == 1234
            assert [topic.name for topic in message.memory.topics] == ["t1"]
            agent.report_session(session_report(session_id="S2", continued_from="S"))
            await assert_no_frame(conn)
            agent.report_session(session_report(session_id="S2", continued_from="S2"))
            up = await next_up(conn)
            assert up.session_report.session_id == "S2"
            assert up.session_report.continued_from == ""
            agent.report_session(session_report(session_id="S2", continued_from=""))
            await assert_no_frame(conn)
        finally:
            await client.close()


async def test_report_session_raises_each_check_text() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=lambda: session_report(session_id="S"),
            )
            conn = await fake.next_agent(timeout=5)
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)

            def rejected(report: SessionReport) -> str:
                with pytest.raises(InvalidArgumentError) as raised:
                    agent.report_session(report)
                assert raised.value.code == local_pb2.ERROR_CODE_INVALID_ARGUMENT
                return raised.value.message

            assert rejected(session_report(session_id="")) == SESSION_ID_TEXT
            assert (
                rejected(session_report(session_id="S", continued_from="\x00"))
                == EARLIER_SESSION_ID_TEXT
            )
            assert (
                rejected(session_report(session_id="S", pid=0)) == SESSION_PROCESS_TEXT
            )
            assert (
                rejected(session_report(session_id="S", started_at=EPOCH))
                == SESSION_PROCESS_TEXT
            )
            assert (
                rejected(session_report(session_id="S", pid=999)) == SAME_PROCESS_TEXT
            )
            assert (
                rejected(
                    session_report(
                        session_id="S",
                        started_at=EPOCH + timedelta(milliseconds=1501),
                    )
                )
                == SAME_PROCESS_TEXT
            )
            await conn.session_value(
                local_pb2.SessionValue(session_id="", name="bot", updated_at_ms=0)
            )
            await wait_until(
                lambda: (
                    agent.session_memory is not None
                    and agent.session_memory.session_id == ""
                )
            )
            assert (
                rejected(session_report(session_id="S2")) == REMEMBERED_SESSION_ID_TEXT
            )
            await assert_no_frame(conn)
        finally:
            await client.close()


async def test_report_session_on_a_plain_agent_raises() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent, conn = await start_agent(fake, client)
            with pytest.raises(InvalidArgumentError) as raised:
                agent.report_session(session_report())
            assert raised.value.message == NOT_SESSION_BOUND_TEXT
            assert raised.value.code == local_pb2.ERROR_CODE_INVALID_ARGUMENT
            await assert_no_frame(conn)
        finally:
            await client.close()


async def test_report_session_sends_and_keeps_nothing_while_not_registered() -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def session() -> SessionReport:
        started.set()
        await release.wait()
        return session_report(session_id="S1")

    async def fast_sleep(delay: float) -> None:
        return None

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
            )
            await asyncio.wait_for(started.wait(), 5)
            assert agent.state.phase is Phase.CONNECTING
            agent.report_session(session_report(pid=999, session_id="S2"))
            with pytest.raises(InvalidArgumentError) as raised:
                agent.report_session(session_report(session_id=""))
            assert raised.value.message == SESSION_ID_TEXT
            release.set()
            conn = await fake.next_agent(timeout=5)
            assert conn.first.registration.session.session_id == "S1"
            agent.report_session(session_report(session_id="S2"))
            await assert_no_frame(conn)
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            await assert_no_frame(conn)
            agent.report_session(session_report(session_id="S2"))
            up = await next_up(conn)
            assert up.WhichOneof("event") == "session_report"
            assert up.session_report.session_id == "S2"
            await assert_no_frame(conn)
            await conn.not_registered(
                local_pb2.NOT_REGISTERED_REASON_BROKER_DEGRADED,
                "diagnostics only",
            )
            await wait_until(lambda: agent.state.phase is Phase.WAITING)
            agent.report_session(session_report(session_id="S3"))
            with pytest.raises(InvalidArgumentError) as raised:
                agent.report_session(session_report(pid=999, session_id="S3"))
            assert raised.value.message == SAME_PROCESS_TEXT
            await assert_no_frame(conn)
            await conn.complete("agent-1", "bot@hostA")
            await wait_until(lambda: agent.state.phase is Phase.REGISTERED)
            await assert_no_frame(conn)
            agent.sleep_impl = fast_sleep
            conn.end()
            conn2 = await fake.next_agent(timeout=5)
            assert conn2.first.registration.session.session_id == "S1"
            await conn2.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
        finally:
            await client.close()


async def test_session_values_run_callbacks_in_order_with_copies() -> None:
    events: list[str] = []
    seen_values: list[SessionValue] = []
    seen_memberships: list[list[Topic]] = []

    def on_value(value: SessionValue) -> None:
        events.append("value")
        seen_values.append(value)
        value.topics.append(Topic("mutated-in-value"))

    def on_membership(topics: list[Topic]) -> None:
        events.append("membership")
        seen_memberships.append(list(topics))
        topics.append(Topic("mutated-in-membership"))

    async def leave(
        request: local_pb2.LeaveTopicRequest,
    ) -> local_pb2.LeaveTopicResponse:
        return local_pb2.LeaveTopicResponse(topics=[])

    async with FakeBroker(Handlers(leave_topic=leave)) as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=lambda: session_report(session_id="S1"),
                on_session_value=on_value,
                on_membership=on_membership,
            )
            conn = await fake.next_agent(timeout=5)
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            await conn.session_value(
                local_pb2.SessionValue(
                    session_id="S1",
                    name="bot",
                    topics=[
                        local_pb2.SessionTopic(
                            name="t1", is_public=True, description="d"
                        )
                    ],
                    updated_at_ms=2500,
                )
            )
            await wait_until(
                lambda: len(seen_values) == 1 and len(seen_memberships) == 1
            )
            assert events == ["value", "membership"]
            assert [topic.name for topic in seen_values[0].topics] == [
                "t1",
                "mutated-in-value",
            ]
            assert seen_values[0].updated_at == EPOCH + timedelta(milliseconds=2500)
            assert seen_memberships[0] == [Topic("t1", True, "d")]
            memory = agent.session_memory
            assert memory is not None
            assert memory.session_id == "S1"
            assert memory.name == "bot"
            assert memory.updated_at == EPOCH + timedelta(milliseconds=2500)
            assert memory.topics == [Topic("t1", True, "d")]
            assert await agent.leave_joined(["t1"]) == []
            leaves = [
                call.request
                for call in fake.calls
                if call.method == "LeaveTopic"
                and isinstance(call.request, local_pb2.LeaveTopicRequest)
            ]
            assert [request.name for request in leaves] == ["t1"]
            assert events == ["value", "membership"]
            await conn.session_value(
                local_pb2.SessionValue(session_id="S1", name="bot", updated_at_ms=2600)
            )
            await wait_until(lambda: len(seen_values) == 2)
            assert events == ["value", "membership", "value", "membership"]
            memory = agent.session_memory
            assert memory is not None
            assert memory.topics == []
            assert seen_memberships[1] == []
        finally:
            await client.close()


async def test_a_raising_session_value_callback_is_logged_and_ignored(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.ERROR, logger="peers")

    def on_value(value: SessionValue) -> None:
        raise RuntimeError("value boom")

    def on_membership(topics: list[Topic]) -> None:
        raise RuntimeError("membership boom")

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=lambda: session_report(session_id="S1"),
                on_session_value=on_value,
                on_membership=on_membership,
            )
            conn = await fake.next_agent(timeout=5)
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            await conn.session_value(
                local_pb2.SessionValue(
                    session_id="S1",
                    name="bot",
                    topics=[local_pb2.SessionTopic(name="t1")],
                    updated_at_ms=100,
                )
            )
            await wait_until(
                lambda: (
                    agent.session_memory is not None
                    and agent.session_memory.topics == [Topic("t1")]
                )
            )
            await wait_until(
                lambda: any(
                    "on_session_value raised" in record.message
                    for record in caplog.records
                )
            )
            assert any(
                "on_membership raised" in record.message for record in caplog.records
            )
        finally:
            await client.close()


async def test_a_session_value_is_ignored_on_a_plain_agent() -> None:
    events: list[object] = []
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent, conn = await start_agent(
                fake,
                client,
                on_session_value=lambda value: events.append(value),
                on_membership=lambda topics: events.append(topics),
            )
            await conn.session_value(
                local_pb2.SessionValue(
                    session_id="S1",
                    name="bot",
                    topics=[local_pb2.SessionTopic(name="t1")],
                    updated_at_ms=100,
                )
            )
            await conn.changed(
                local_pb2.AgentChangedEvent(
                    agent_id="agent-1", agent_address="renamed@hostA"
                )
            )
            await wait_until(lambda: agent.state.address == "renamed@hostA")
            assert events == []
            assert agent.session_memory is None
        finally:
            await client.close()


async def test_state_session_scan_interval_follows_the_completion() -> None:
    seen_in_registered: list[float] = []
    states: list[State] = []

    def on_registered(registered: Agent, first: bool, auto_join: bool) -> None:
        seen_in_registered.append(registered.state.session_scan_interval)

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                on_state=states.append,
                on_registered=on_registered,
            )
            conn = await fake.next_agent(timeout=5)
            await conn.complete("agent-1", "bot@hostA", session_scan_interval=5.5)
            await agent.wait_registered(timeout=5)
            await wait_until(lambda: len(seen_in_registered) == 1)
            assert seen_in_registered == [5.5]
            assert agent.state.session_scan_interval == 5.5
            assert [state.phase for state in states] == [
                Phase.CONNECTING,
                Phase.REGISTERED,
            ]
            await conn.changed(
                local_pb2.AgentChangedEvent(
                    agent_id="agent-1", agent_address="renamed@hostA"
                )
            )
            await wait_until(lambda: agent.state.address == "renamed@hostA")
            assert agent.state.session_scan_interval == 5.5
            assert states[-1].session_scan_interval == 5.5
            await conn.not_registered(
                local_pb2.NOT_REGISTERED_REASON_BROKER_DEGRADED,
                "diagnostics only",
            )
            await wait_until(lambda: agent.state.phase is Phase.WAITING)
            assert agent.state.session_scan_interval == 0.0
            await conn.complete("agent-1", "bot@hostA")
            await wait_until(
                lambda: (
                    agent.state.phase is Phase.REGISTERED
                    and len(seen_in_registered) == 2
                )
            )
            assert seen_in_registered == [5.5, 0.0]
            assert agent.state.session_scan_interval == 0.0
            assert [state.phase for state in states] == [
                Phase.CONNECTING,
                Phase.REGISTERED,
                Phase.REGISTERED,
                Phase.WAITING,
                Phase.REGISTERED,
            ]
        finally:
            await client.close()


def test_state_equality_includes_the_session_scan_interval() -> None:
    state = State(Phase.REGISTERED, None)
    assert Agent._state_equal(state, State(Phase.REGISTERED, None))
    assert not Agent._state_equal(
        state, State(Phase.REGISTERED, None, session_scan_interval=1.5)
    )


async def test_an_earlier_release_broker_registers_a_session_bound_agent_untouched() -> (
    None
):
    memory = session_value(session_id="S1", topics=[Topic("t0")])
    joins: list[local_pb2.JoinTopicRequest] = []

    async def join(
        request: local_pb2.JoinTopicRequest,
    ) -> local_pb2.JoinTopicResponse:
        joins.append(request)
        return local_pb2.JoinTopicResponse(topics=[request.name])

    async with FakeBroker(Handlers(join_topic=join)) as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=lambda: session_report(session_id="S1"),
                session_memory=memory,
            )
            conn = await fake.next_agent(timeout=5)
            assert conn.first.registration.session.HasField("memory")
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            await conn.changed(
                local_pb2.AgentChangedEvent(
                    agent_id="agent-1", agent_address="renamed@hostA"
                )
            )
            await wait_until(lambda: agent.state.address == "renamed@hostA")
            assert agent.state.phase is Phase.REGISTERED
            assert agent.state.err is None
            assert agent.state.session_scan_interval == 0.0
            assert agent.session_memory == memory
            assert joins == []
            assert await agent.leave_joined(["t0"]) == []
        finally:
            await client.close()


async def test_an_invalid_argument_refusal_on_a_session_bound_agent_retries() -> None:
    phases: list[Phase] = []
    calls = 0

    def session() -> SessionReport:
        nonlocal calls
        calls += 1
        return session_report(session_id=f"S-{calls}")

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
                on_state=lambda state: phases.append(state.phase),
            )
            sleeps: list[float] = []
            gate = asyncio.Event()

            async def block_sleep(delay: float) -> None:
                sleeps.append(delay)
                await gate.wait()

            agent.sleep_impl = block_sleep
            conn = await fake.next_agent(timeout=5)
            conn.refuse(
                GRPCStatus.INVALID_ARGUMENT,
                error_detail(local_pb2.ERROR_CODE_INVALID_ARGUMENT, "session conflict"),
            )
            await wait_until(
                lambda: agent.state.phase is Phase.REFUSED and len(sleeps) == 1
            )
            err = agent.state.err
            assert isinstance(err, InvalidArgumentError)
            assert err.message == "session conflict"
            assert sleeps == [0.25]
            with pytest.raises(InvalidArgumentError) as raised:
                await agent.wait_registered(timeout=0.1)
            assert raised.value.message == "session conflict"
            assert agent.state.phase is Phase.REFUSED
            with pytest.raises(TimeoutError):
                await fake.next_agent(timeout=0.05)
            assert calls == 1
            gate.set()
            await wait_until(
                lambda: (
                    agent.state.phase is Phase.CONNECTING and agent.state.err is None
                )
            )
            conn2 = await fake.next_agent(timeout=5)
            assert conn2.first.registration.name == "bot"
            assert conn2.first.registration.session.session_id == "S-2"
            await conn2.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            assert calls == 2
            assert phases == [
                Phase.CONNECTING,
                Phase.REFUSED,
                Phase.CONNECTING,
                Phase.REGISTERED,
            ]
        finally:
            await client.close()


async def test_a_permission_denied_refusal_on_a_session_bound_agent_waits() -> None:
    sleeps: list[float] = []
    calls = 0

    def session() -> SessionReport:
        nonlocal calls
        calls += 1
        return session_report(session_id=f"S{calls}")

    async def record_sleep(delay: float) -> None:
        sleeps.append(delay)

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
            )
            agent.sleep_impl = record_sleep
            conn = await fake.next_agent(timeout=5)
            conn.refuse(
                GRPCStatus.PERMISSION_DENIED,
                error_detail(local_pb2.ERROR_CODE_PERMISSION_DENIED, "no permission"),
            )
            await wait_until(lambda: agent.state.phase is Phase.REFUSED)
            err = agent.state.err
            assert isinstance(err, PermissionDeniedError)
            assert err.message == "no permission"
            with pytest.raises(PermissionDeniedError) as raised:
                await agent.wait_registered(timeout=0.1)
            assert raised.value.message == "no permission"
            for _ in range(20):
                await asyncio.sleep(0)
            assert sleeps == []
            assert calls == 1
            with pytest.raises(TimeoutError):
                await fake.next_agent(timeout=0.05)
            agent.rename("newbot")
            conn2 = await fake.next_agent(timeout=5)
            assert conn2.first.registration.name == "newbot"
            await conn2.complete("agent-1", "newbot@hostA")
            await agent.wait_registered(timeout=5)
            assert calls == 2
        finally:
            await client.close()


async def test_a_session_bound_agent_runs_no_restoring_round() -> None:
    joins: list[local_pb2.JoinTopicRequest] = []

    async def join(
        request: local_pb2.JoinTopicRequest,
    ) -> local_pb2.JoinTopicResponse:
        joins.append(request)
        return local_pb2.JoinTopicResponse(topics=[request.name])

    async def fast_sleep(delay: float) -> None:
        return None

    async with FakeBroker(Handlers(join_topic=join)) as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=lambda: session_report(session_id="S1"),
            )
            agent.sleep_impl = fast_sleep
            conn = await fake.next_agent(timeout=5)
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            await conn.session_value(
                local_pb2.SessionValue(
                    session_id="S1",
                    name="bot",
                    topics=[local_pb2.SessionTopic(name="t1")],
                    updated_at_ms=100,
                )
            )
            await wait_until(
                lambda: (
                    agent.session_memory is not None
                    and agent.session_memory.topics == [Topic("t1")]
                )
            )
            assert joins == []
            conn.end()
            conn2 = await fake.next_agent(timeout=5)
            assert len(conn2.first.registration.session.memory.topics) == 1
            await conn2.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            await conn2.changed(
                local_pb2.AgentChangedEvent(
                    agent_id="agent-1", agent_address="renamed@hostA"
                )
            )
            await wait_until(lambda: agent.state.address == "renamed@hostA")
            assert joins == []
            assert agent._memory._restore_task is None
        finally:
            await client.close()


async def test_a_session_value_does_not_block_the_stream_while_a_topic_call_waits() -> (
    None
):
    join_started = asyncio.Event()
    join_gate = asyncio.Event()
    messages: list[str] = []
    seen_values: list[SessionValue] = []
    seen_memberships: list[list[Topic]] = []

    async def join(
        request: local_pb2.JoinTopicRequest,
    ) -> local_pb2.JoinTopicResponse:
        join_started.set()
        await join_gate.wait()
        return local_pb2.JoinTopicResponse(topics=[request.name])

    def on_value(value: SessionValue) -> None:
        seen_values.append(value)

    def on_membership(topics: list[Topic]) -> None:
        seen_memberships.append(list(topics))

    def handler(message: Message) -> Outcome:
        messages.append(message.text)
        return Outcome.ACCEPTED

    async with FakeBroker(Handlers(join_topic=join)) as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=handler,
                session=lambda: session_report(session_id="S1"),
                on_session_value=on_value,
                on_membership=on_membership,
            )
            conn = await fake.next_agent(timeout=5)
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            join_task = asyncio.create_task(agent.join(Topic("t")))
            await asyncio.wait_for(join_started.wait(), 5)
            value1_at = EPOCH + timedelta(milliseconds=100)
            value2_at = EPOCH + timedelta(milliseconds=200)
            await conn.session_value(
                local_pb2.SessionValue(
                    session_id="S1",
                    name="bot",
                    topics=[local_pb2.SessionTopic(name="t1")],
                    updated_at_ms=100,
                )
            )
            await wait_until(
                lambda: (
                    agent.session_memory is not None
                    and agent.session_memory.updated_at == value1_at
                )
            )
            await conn.session_value(
                local_pb2.SessionValue(
                    session_id="S1",
                    name="bot",
                    topics=[local_pb2.SessionTopic(name="t2")],
                    updated_at_ms=200,
                )
            )
            await wait_until(
                lambda: (
                    agent.session_memory is not None
                    and agent.session_memory.updated_at == value2_at
                )
            )
            await conn.deliver(delivery(1, text="after value"))
            await wait_until(lambda: messages == ["after value"])
            await conn.changed(
                local_pb2.AgentChangedEvent(
                    agent_id="agent-1", agent_address="renamed@hostA"
                )
            )
            await wait_until(lambda: agent.state.address == "renamed@hostA")
            assert seen_values == []
            assert seen_memberships == []
            memory = agent.session_memory
            assert memory is not None
            assert memory.topics == [Topic("t2")]
            join_gate.set()
            assert await join_task == ["t"]
            await wait_until(
                lambda: len(seen_values) == 2 and len(seen_memberships) == 2
            )
            assert [value.updated_at for value in seen_values] == [
                value1_at,
                value2_at,
            ]
            assert seen_memberships == [[Topic("t1")], [Topic("t2")]]
            assert agent._memory.snapshot() == [Topic("t2")]
            await agent.close()
            assert len(seen_values) == 2
            assert len(seen_memberships) == 2
        finally:
            await client.close()


async def test_session_value_callbacks_do_not_run_after_close() -> None:
    join_started = asyncio.Event()
    join_gate = asyncio.Event()
    seen_values: list[SessionValue] = []
    seen_memberships: list[list[Topic]] = []

    async def join(
        request: local_pb2.JoinTopicRequest,
    ) -> local_pb2.JoinTopicResponse:
        join_started.set()
        await join_gate.wait()
        return local_pb2.JoinTopicResponse(topics=[request.name])

    async with FakeBroker(Handlers(join_topic=join)) as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=lambda: session_report(session_id="S1"),
                on_session_value=seen_values.append,
                on_membership=lambda topics: seen_memberships.append(list(topics)),
            )
            conn = await fake.next_agent(timeout=5)
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            join_task = asyncio.create_task(agent.join(Topic("t")))
            await asyncio.wait_for(join_started.wait(), 5)
            await conn.session_value(
                local_pb2.SessionValue(
                    session_id="S1",
                    name="bot",
                    topics=[local_pb2.SessionTopic(name="t1")],
                    updated_at_ms=100,
                )
            )
            await wait_until(
                lambda: (
                    agent.session_memory is not None
                    and agent.session_memory.updated_at
                    == EPOCH + timedelta(milliseconds=100)
                )
            )
            await asyncio.wait_for(agent.close(), 5)
            assert agent.state.phase is Phase.CLOSED
            assert seen_values == []
            assert seen_memberships == []
            join_gate.set()
            join_task.cancel()
            await asyncio.gather(join_task, return_exceptions=True)
            for _ in range(20):
                await asyncio.sleep(0)
            assert seen_values == []
            assert seen_memberships == []
        finally:
            await client.close()


async def test_a_session_callback_awaiting_its_own_close_is_cancelled() -> None:
    holder: dict[str, Agent] = {}
    started = asyncio.Event()
    outcome: dict[str, object] = {}

    async def session() -> SessionReport:
        started.set()
        try:
            await holder["agent"].close()
            outcome["after"] = "returned"
        except asyncio.CancelledError:
            outcome["after"] = "cancelled"
            raise
        return session_report()

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
            )
            holder["agent"] = agent
            await asyncio.wait_for(started.wait(), 5)
            await asyncio.wait_for(agent.close(), 5)
            assert agent.state.phase is Phase.CLOSED
            assert outcome == {"after": "cancelled"}
            with pytest.raises(TimeoutError):
                await fake.next_agent(timeout=0.05)
        finally:
            await client.close()


async def test_report_session_sends_nothing_once_close_has_begun() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent, conn = await start_agent(
                fake,
                client,
                session=lambda: session_report(session_id="S"),
            )
            initial = len(conn.session_reports)
            close_task = asyncio.create_task(agent.close())
            await asyncio.sleep(0)
            assert agent._closed is True
            assert agent.state.phase is Phase.REGISTERED
            agent.report_session(session_report(session_id="S2"))
            with pytest.raises(InvalidArgumentError) as raised:
                agent.report_session(session_report(session_id=""))
            assert raised.value.message == SESSION_ID_TEXT
            await asyncio.wait_for(close_task, 5)
            assert len(conn.session_reports) == initial
            assert current_phase(agent) is Phase.CLOSED
        finally:
            await client.close()


async def test_the_first_frame_fixes_the_process_before_completion() -> None:
    calls = 0

    def session() -> SessionReport:
        nonlocal calls
        calls += 1
        if calls == 1:
            return session_report(session_id="S1")
        return session_report(pid=999, session_id="S2")

    sleeps: list[float] = []
    gate = asyncio.Event()

    async def control_sleep(delay: float) -> None:
        sleeps.append(delay)
        if len(sleeps) >= 2:
            await gate.wait()

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
            )
            agent.sleep_impl = control_sleep
            conn = await fake.next_agent(timeout=5)
            assert conn.first.registration.session.session_id == "S1"
            await wait_until(lambda: agent._process == (1234, 1500))
            with pytest.raises(InvalidArgumentError) as raised:
                agent.report_session(session_report(pid=999, session_id="S2"))
            assert raised.value.message == SAME_PROCESS_TEXT
            conn.end()

            def failed_with_same_process() -> bool:
                err = agent.state.err
                return (
                    isinstance(err, InvalidArgumentError)
                    and err.message == SAME_PROCESS_TEXT
                    and len(sleeps) >= 2
                )

            await wait_until(failed_with_same_process)
            assert calls == 2
            assert sleeps[:2] == [0.25, 0.5]
            with pytest.raises(TimeoutError):
                await fake.next_agent(timeout=0.05)
            assert calls == 2
        finally:
            await client.close()


async def test_a_session_bound_agent_doubles_the_refusal_backoff() -> None:
    sleeps: list[float] = []
    permits: asyncio.Queue[None] = asyncio.Queue()
    calls = 0

    def session() -> SessionReport:
        nonlocal calls
        calls += 1
        return session_report(session_id=f"S{calls}")

    async def gated_sleep(delay: float) -> None:
        sleeps.append(delay)
        await permits.get()

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
            )
            agent.sleep_impl = gated_sleep
            conn = await fake.next_agent(timeout=5)
            conn.refuse(
                GRPCStatus.INVALID_ARGUMENT,
                error_detail(local_pb2.ERROR_CODE_INVALID_ARGUMENT, "first conflict"),
            )
            await wait_until(lambda: len(sleeps) == 1)
            assert sleeps == [0.25]
            assert agent.state.phase is Phase.REFUSED
            err = agent.state.err
            assert isinstance(err, InvalidArgumentError)
            assert err.message == "first conflict"
            permits.put_nowait(None)
            conn2 = await fake.next_agent(timeout=5)
            conn2.refuse(
                GRPCStatus.INVALID_ARGUMENT,
                error_detail(local_pb2.ERROR_CODE_INVALID_ARGUMENT, "second conflict"),
            )
            await wait_until(lambda: len(sleeps) == 2)
            assert sleeps == [0.25, 0.5]
            assert agent.state.phase is Phase.REFUSED
            err = agent.state.err
            assert isinstance(err, InvalidArgumentError)
            assert err.message == "second conflict"
            permits.put_nowait(None)
            conn3 = await fake.next_agent(timeout=5)
            assert conn3.first.registration.session.session_id == "S3"
            await conn3.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            assert calls == 3
        finally:
            await client.close()


async def test_a_refusal_after_completion_restarts_the_backoff_and_clears_the_interval() -> (
    None
):
    sleeps: list[float] = []
    permits: asyncio.Queue[None] = asyncio.Queue()
    phases: list[Phase] = []
    calls = 0

    def session() -> SessionReport:
        nonlocal calls
        calls += 1
        return session_report(session_id=f"S{calls}")

    async def gated_sleep(delay: float) -> None:
        sleeps.append(delay)
        await permits.get()

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
                on_state=lambda state: phases.append(state.phase),
            )
            agent.sleep_impl = gated_sleep
            conn = await fake.next_agent(timeout=5)
            conn.refuse(
                GRPCStatus.INVALID_ARGUMENT,
                error_detail(local_pb2.ERROR_CODE_INVALID_ARGUMENT, "pre-conflict"),
            )
            await wait_until(lambda: len(sleeps) == 1)
            assert sleeps == [0.25]
            permits.put_nowait(None)
            conn2 = await fake.next_agent(timeout=5)
            await conn2.complete("agent-1", "bot@hostA", session_scan_interval=5.5)
            await agent.wait_registered(timeout=5)
            assert agent.state.phase is Phase.REGISTERED
            assert agent.state.session_scan_interval == 5.5
            conn2.refuse(
                GRPCStatus.INVALID_ARGUMENT,
                error_detail(local_pb2.ERROR_CODE_INVALID_ARGUMENT, "post-conflict"),
            )
            await wait_until(lambda: len(sleeps) == 2)
            assert sleeps == [0.25, 0.25]
            assert current_phase(agent) is Phase.REFUSED
            err = agent.state.err
            assert isinstance(err, InvalidArgumentError)
            assert err.message == "post-conflict"
            assert agent.state.session_scan_interval == 0.0
            with pytest.raises(InvalidArgumentError) as raised:
                await agent.wait_registered(timeout=0.1)
            assert raised.value.message == "post-conflict"
            permits.put_nowait(None)
            conn3 = await fake.next_agent(timeout=5)
            assert conn3.first.registration.name == "bot"
            await conn3.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            assert calls == 3
            assert phases == [
                Phase.CONNECTING,
                Phase.REFUSED,
                Phase.CONNECTING,
                Phase.REGISTERED,
                Phase.REFUSED,
                Phase.CONNECTING,
                Phase.REGISTERED,
            ]
        finally:
            await client.close()


async def test_a_blocked_session_opens_no_registration_stream() -> None:
    started = asyncio.Event()
    release = asyncio.Event()
    observed: dict[str, object] = {}

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:

            async def session() -> SessionReport:
                started.set()
                pooled = client._pool._conns[0]
                channel = pooled.conn.channel
                protocol = channel._protocol
                observed["pooled_streams"] = pooled.streams
                observed["open_streams"] = (
                    len(protocol.processor.streams) if protocol is not None else None
                )
                observed["calls_started"] = channel._calls_started
                observed["register_calls"] = [
                    call for call in fake.calls if call.method == "RegisterAgent"
                ]
                await release.wait()
                return session_report(session_id="S1")

            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
            )
            await asyncio.wait_for(started.wait(), 5)
            assert observed["pooled_streams"] == 1
            assert observed["open_streams"] == 0
            assert observed["register_calls"] == []
            hello_calls = sum(1 for call in fake.calls if call.method == "Hello")
            assert observed["calls_started"] == hello_calls
            with pytest.raises(TimeoutError):
                await fake.next_agent(timeout=0.05)
            release.set()
            conn = await fake.next_agent(timeout=5)
            assert conn.first.registration.session.session_id == "S1"
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
        finally:
            await client.close()


async def test_a_failed_session_releases_its_connection_lease() -> None:
    calls = 0

    def session() -> SessionReport:
        nonlocal calls
        calls += 1
        raise RuntimeError("boom")

    sleeps: list[float] = []
    permits: asyncio.Queue[None] = asyncio.Queue()

    async def gated_sleep(delay: float) -> None:
        sleeps.append(delay)
        await permits.get()

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=session,
            )
            agent.sleep_impl = gated_sleep
            await wait_until(lambda: len(sleeps) == 1)
            assert calls == 1
            assert client._pool._conns == []
            assert isinstance(agent.state.err, InvalidArgumentError)
            permits.put_nowait(None)
            await wait_until(lambda: len(sleeps) == 2)
            assert calls == 2
            assert client._pool._conns == []
            permits.put_nowait(None)
            await wait_until(lambda: len(sleeps) == 3)
            assert calls == 3
            assert client._pool._conns == []
            assert sleeps == [0.25, 0.5, 1.0]
            assert not any(call.method == "RegisterAgent" for call in fake.calls)
        finally:
            await client.close()


async def test_a_base_exception_from_a_session_propagates() -> None:
    class _Abort(BaseException):
        pass

    def sync_exit() -> SessionReport:
        raise SystemExit(3)

    def sync_interrupt() -> SessionReport:
        raise KeyboardInterrupt

    async def async_abort() -> SessionReport:
        raise _Abort("abort")

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:

            def agent_for(callback: Any) -> Agent:
                return Agent(
                    client,
                    name="bot",
                    stable_id="id-1",
                    handler=accept,
                    status=Status.UNSET,
                    topics=[],
                    store=None,
                    on_state=None,
                    on_registered=None,
                    on_membership=None,
                    on_dropped=None,
                    session=callback,
                )

            with pytest.raises(SystemExit) as raised:
                await agent_for(sync_exit)._call_session()
            assert raised.value.code == 3
            with pytest.raises(KeyboardInterrupt):
                await agent_for(sync_interrupt)._call_session()
            with pytest.raises(_Abort):
                await agent_for(async_abort)._call_session()
        finally:
            await client.close()


async def test_an_out_of_range_session_value_time_keeps_the_stream() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                session=lambda: session_report(session_id="S1"),
            )
            conn = await fake.next_agent(timeout=5)
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            await conn.session_value(
                local_pb2.SessionValue(
                    session_id="S1",
                    name="bot",
                    topics=[local_pb2.SessionTopic(name="t1")],
                    updated_at_ms=300_000_000_000_000,
                )
            )
            await wait_until(
                lambda: (
                    agent.session_memory is not None
                    and agent.session_memory.updated_at
                    == datetime.max.replace(tzinfo=UTC)
                )
            )
            conn.end()
            conn2 = await fake.next_agent(timeout=5)
            assert len(conn2.first.registration.session.memory.topics) == 1
            await conn2.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            await agent.close()
        finally:
            await client.close()


async def test_report_session_requires_a_session_report() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent, conn = await start_agent(
                fake, client, session=lambda: session_report(session_id="S")
            )
            with pytest.raises(TypeError) as raised:
                agent.report_session("not a report")
            assert "SessionReport" in str(raised.value)
            await assert_no_frame(conn)
        finally:
            await client.close()
