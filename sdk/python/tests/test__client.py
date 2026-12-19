"""Tests of the client: local checks, registration and connections."""

import asyncio
import sys
from typing import Any, cast

import pytest

from peers._agent import _Stopped
from peers._client import Client, _Pool
from peers._errors import (
    MEMORY_WITHOUT_SESSION_TEXT,
    REMEMBERED_SESSION_ID_TEXT,
    SESSION_WITH_TOPICS_TEXT,
    STABLE_ID_TEXT,
    InvalidArgumentError,
    PeersError,
)
from peers._localclient import Conn, Connector
from peers._localpb import local_pb2
from peers._names import InvalidNameError
from peers._status import Direction, Phase
from peers._types import Record, Topic
from peers.testing import FakeBroker, Handlers

from ._agent_support import accept, session_report, session_value, start_agent


async def test_a_name_the_rule_refuses_starts_nothing() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        with pytest.raises(InvalidNameError):
            await client.register(name="Bad Name", stable_id="id", handler=accept)
        assert fake.calls == []
        await client.close()


async def test_a_stable_identifier_outside_the_rule_starts_nothing() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        with pytest.raises(PeersError) as raised:
            await client.register(name="bot", stable_id="", handler=accept)
        assert "stable identifier" in str(raised.value)
        assert fake.calls == []
        await client.close()


async def test_register_after_close_fails() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        await client.close()
        with pytest.raises(PeersError) as raised:
            await client.register(name="bot", stable_id="id", handler=accept)
        assert str(raised.value) == "the client is closed"


async def test_a_failed_load_topics_fails_registration() -> None:
    class FailingStore:
        async def load_topics(self) -> list[Topic]:
            raise OSError("disk")

        async def save_topics(self, topics: list[Topic]) -> None:
            return None

        async def append_record(self, record: object) -> None:
            return None

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        with pytest.raises(PeersError) as raised:
            await client.register(
                name="bot", stable_id="id", handler=accept, store=FailingStore()
            )
        assert str(raised.value) == "loading the agent's topics: disk"
        await client.close()


async def test_loaded_and_requested_topics_merge_and_save_once() -> None:
    saved: list[list[Topic]] = []

    class Store:
        async def load_topics(self) -> list[Topic]:
            return [Topic("loaded", True, "d")]

        async def save_topics(self, topics: list[Topic]) -> None:
            saved.append(topics)

        async def append_record(self, record: object) -> None:
            return None

    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(
            fake,
            client,
            store=Store(),
            topics=[Topic("loaded"), Topic("new")],
        )
        assert saved == [[Topic("loaded", True, "d"), Topic("new")]]
        assert agent.state.phase is Phase.REGISTERED
        await agent.close()
        await client.close()


async def test_registration_reaches_registered_and_closes() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path, program="prog")
        states: list[Phase] = []
        agent = await client.register(
            name="bot",
            stable_id="id-1",
            handler=accept,
            on_state=lambda state: states.append(state.phase),
        )
        assert agent.state.phase is Phase.CONNECTING
        conn = await fake.next_agent(timeout=5)
        await conn.complete("agent-1", "bot@hostA")
        await agent.wait_registered(timeout=5)
        assert states == [Phase.CONNECTING, Phase.REGISTERED]
        assert agent.state.agent_id == "agent-1"
        assert agent.local() is not None
        await agent.close()
        assert agent.state.phase.value == "closed"
        assert agent.local() is None
        await asyncio.wait_for(conn.wait_done(), 5)
        await agent.close()
        await client.close()


async def test_a_closed_client_closes_its_agents() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, conn = await start_agent(fake, client)
        await client.close()
        assert agent.state.phase.value == "closed"
        await asyncio.wait_for(conn.wait_done(), 5)


def test_a_second_event_loop_raises_runtime_error() -> None:
    async def first_loop() -> Client:
        client = Client(socket_path="/nonexistent")
        await client.register(name="bot", stable_id="id", handler=accept)
        return client

    client = asyncio.run(first_loop())
    loop = asyncio.new_event_loop()
    try:
        with pytest.raises(RuntimeError):
            loop.run_until_complete(
                client.register(name="bot", stable_id="id", handler=accept)
            )
    finally:
        loop.close()


async def test_another_platform_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "platform", "win32")
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        with pytest.raises(PeersError) as raised:
            await client.register(name="bot", stable_id="id", handler=accept)
        assert "win32" in str(raised.value)
        await client.close()


async def test_an_identical_state_is_not_delivered_twice() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        states: list[Phase] = []
        agent = await client.register(
            name="bot",
            stable_id="id",
            handler=accept,
            on_state=lambda state: states.append(state.phase),
        )
        conn = await fake.next_agent(timeout=5)
        await conn.complete("agent-1", "bot@hostA")
        await agent.wait_registered(timeout=5)
        await conn.complete("agent-1", "bot@hostA")
        await asyncio.sleep(0.05)
        assert states.count(Phase.REGISTERED) == 1
        await agent.close()
        await client.close()


async def test_wait_registered_times_out_while_connecting() -> None:
    client = Client(socket_path="/nonexistent")
    agent = await client.register(name="bot", stable_id="id", handler=accept)
    with pytest.raises(TimeoutError):
        await agent.wait_registered(timeout=0.05)
    await agent.close()
    await client.close()


async def test_the_65th_stream_opens_a_second_connection() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agents = []
        conns = []
        for index in range(65):
            agent = await client.register(
                name=f"bot{index}", stable_id=f"id-{index}", handler=accept
            )
            conn = await fake.next_agent(timeout=5)
            await conn.complete(f"agent-{index}", f"bot{index}@hostA")
            agents.append(agent)
            conns.append(conn)
        for agent in agents:
            await agent.wait_registered(timeout=5)
        assert len(client._pool._conns) == 2
        assert conns[64].conn_id != conns[0].conn_id
        await client.close()
        assert client._pool._conns == []
        await asyncio.gather(*(asyncio.wait_for(conn.wait_done(), 5) for conn in conns))


async def test_closed_registration_streams_leave_no_entries() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        first, _ = await start_agent(fake, client)
        for index in range(10):
            agent = await client.register(
                name=f"bot{index}", stable_id=f"id-{index}", handler=accept
            )
            conn = await fake.next_agent(timeout=5)
            await conn.complete(f"agent-{index}", f"bot{index}@hostA")
            await agent.wait_registered(timeout=5)
            await agent.close()
        pooled = client._pool._conns[0]
        protocol = pooled.conn.channel._protocol
        assert protocol is not None
        assert len(protocol.processor.streams) == 1
        await first.close()
        await client.close()


class _FakeConn:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


class _StoppingConnector:
    """A connector whose connect stays pending after the pool cancels it."""

    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.cancelled = asyncio.Event()
        self._never = asyncio.Event()

    async def connect(self) -> Conn:
        self.entered.set()
        try:
            await self._never.wait()
        except asyncio.CancelledError:
            self.cancelled.set()
            await self._never.wait()
        raise AssertionError("unreachable")


class _ConnectedWithStop:
    """A connector whose connect succeeds only after setting the stop event."""

    def __init__(self, stop: asyncio.Event) -> None:
        self._stop = stop
        self.conn = _FakeConn()

    async def connect(self) -> Conn:
        self._stop.set()
        return cast(Conn, self.conn)


async def test_a_cancelled_acquire_after_stop_keeps_the_cancellation() -> None:
    stop = asyncio.Event()
    connector = _StoppingConnector()
    pool = _Pool(cast(Connector, connector))
    task = asyncio.ensure_future(pool.acquire(stop))
    await connector.entered.wait()
    stop.set()
    await asyncio.wait_for(connector.cancelled.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_a_connection_that_arrives_with_stop_is_closed() -> None:
    stop = asyncio.Event()
    connector = _ConnectedWithStop(stop)
    pool = _Pool(cast(Connector, connector))
    with pytest.raises(_Stopped):
        await pool.acquire(stop)
    assert connector.conn.closed is True


class CountingStore:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.loads = 0
        self.saves = 0
        self.records: list[Record] = []

    async def load_topics(self) -> list[Topic]:
        self.loads += 1
        if self.fail:
            raise OSError("disk")
        return []

    async def save_topics(self, topics: list[Topic]) -> None:
        self.saves += 1
        if self.fail:
            raise OSError("disk")

    async def append_record(self, record: Record) -> None:
        self.records.append(record)


async def test_session_register_checks_run_in_order_before_store_calls() -> None:
    store = CountingStore()
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            with pytest.raises(InvalidNameError):
                await client.register(
                    name="Bad Name",
                    stable_id="",
                    handler=accept,
                    topics=[Topic("t1")],
                    store=store,
                    session=lambda: session_report(),
                    session_memory=session_value(session_id=""),
                )
            with pytest.raises(InvalidArgumentError) as raised:
                await client.register(
                    name="bot",
                    stable_id="",
                    handler=accept,
                    topics=[Topic("t1")],
                    store=store,
                    session=lambda: session_report(),
                    session_memory=session_value(session_id=""),
                )
            assert raised.value.message == STABLE_ID_TEXT
            with pytest.raises(InvalidArgumentError) as raised:
                await client.register(
                    name="bot",
                    stable_id="id-1",
                    handler=accept,
                    topics=[Topic("t1")],
                    store=store,
                    session=lambda: session_report(),
                    session_memory=session_value(session_id=""),
                )
            assert raised.value.message == SESSION_WITH_TOPICS_TEXT
            with pytest.raises(InvalidArgumentError) as raised:
                await client.register(
                    name="bot",
                    stable_id="id-1",
                    handler=accept,
                    store=store,
                    session_memory=session_value(session_id=""),
                )
            assert raised.value.message == MEMORY_WITHOUT_SESSION_TEXT
            with pytest.raises(InvalidArgumentError) as raised:
                await client.register(
                    name="bot",
                    stable_id="id-1",
                    handler=accept,
                    store=store,
                    session=lambda: session_report(),
                    session_memory=session_value(session_id=""),
                )
            assert raised.value.message == REMEMBERED_SESSION_ID_TEXT
            assert store.loads == 0
            assert store.saves == 0
            assert fake.calls == []
        finally:
            await client.close()

        closed = Client(socket_path=fake.socket_path)
        await closed.close()
        with pytest.raises(PeersError) as closed_error:
            await closed.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                store=store,
                session=lambda: session_report(),
            )
        assert str(closed_error.value) == "the client is closed"
        with pytest.raises(InvalidArgumentError) as raised:
            await closed.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                store=store,
                topics=[Topic("t1")],
                session=lambda: session_report(),
            )
        assert raised.value.message == SESSION_WITH_TOPICS_TEXT
        with pytest.raises(InvalidArgumentError) as raised:
            await closed.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                store=store,
                session_memory=session_value(session_id=""),
            )
        assert raised.value.message == MEMORY_WITHOUT_SESSION_TEXT
        with pytest.raises(InvalidArgumentError) as raised:
            await closed.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                store=store,
                session=lambda: session_report(),
                session_memory=session_value(session_id=""),
            )
        assert raised.value.message == REMEMBERED_SESSION_ID_TEXT
        assert store.loads == 0
        assert store.saves == 0
        assert fake.calls == []


async def test_a_malformed_session_memory_is_refused_with_type_error() -> None:
    store = CountingStore()
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            cases: list[tuple[Any, str]] = [
                (session_value(name=cast("Any", 7)), "name"),
                (session_value(topics=cast("Any", ["not-a-topic"])), "topics"),
                (session_value(updated_at=cast("Any", "2026-01-01")), "updated_at"),
            ]
            for memory, field in cases:
                with pytest.raises(TypeError) as raised:
                    await client.register(
                        name="bot",
                        stable_id="id-1",
                        handler=accept,
                        store=store,
                        session=lambda: session_report(),
                        session_memory=memory,
                    )
                assert field in str(raised.value)
            assert store.loads == 0
            assert store.saves == 0
            assert fake.calls == []
        finally:
            await client.close()


async def echo_join(
    request: local_pb2.JoinTopicRequest,
) -> local_pb2.JoinTopicResponse:
    return local_pb2.JoinTopicResponse(topics=[request.name])


async def echo_leave(
    request: local_pb2.LeaveTopicRequest,
) -> local_pb2.LeaveTopicResponse:
    return local_pb2.LeaveTopicResponse(topics=[])


async def echo_send(
    request: local_pb2.SendRequest,
) -> local_pb2.SendResponse:
    return local_pb2.SendResponse()


async def test_a_session_bound_agent_skips_topic_store_calls_and_records() -> None:
    store = CountingStore(fail=True)

    async def fast_sleep(delay: float) -> None:
        return None

    async with FakeBroker(
        Handlers(join_topic=echo_join, leave_topic=echo_leave, send=echo_send)
    ) as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                store=store,
                session=lambda: session_report(session_id="S1"),
            )
            agent.sleep_impl = fast_sleep
            conn = await fake.next_agent(timeout=5)
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            assert await agent.join(Topic("t1")) == ["t1"]
            assert await agent.leave("t1") == []
            await conn.session_value(
                local_pb2.SessionValue(
                    session_id="S1",
                    name="bot",
                    topics=[local_pb2.SessionTopic(name="t1")],
                    updated_at_ms=500,
                )
            )
            for _ in range(500):
                if agent.session_memory is not None:
                    break
                await asyncio.sleep(0.01)
            await conn.deliver(
                local_pb2.Delivery(
                    delivery_id=1,
                    message_id="m-1",
                    sender="sender@host",
                    text="hi",
                    time_limit_ms=4000,
                )
            )
            for _ in range(500):
                if len(store.records) >= 1:
                    break
                await asyncio.sleep(0.01)
            await agent.send("alice@hostA", "hello", timeout=5)
            for _ in range(500):
                if len(store.records) >= 2:
                    break
                await asyncio.sleep(0.01)
            assert store.loads == 0
            assert store.saves == 0
            assert [record.dir for record in store.records] == [
                Direction.INCOMING,
                Direction.OUTGOING,
            ]
            assert store.records[0].text == "hi"
            assert store.records[1].text == "hello"
            assert store.records[1].result == "sent"
            conn.end()
            conn2 = await fake.next_agent(timeout=5)
            await conn2.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            assert store.loads == 0
            assert store.saves == 0
        finally:
            await client.close()


async def test_a_session_bound_register_succeeds_with_a_failing_topic_store() -> None:
    store = CountingStore(fail=True)
    async with FakeBroker(Handlers(join_topic=echo_join)) as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent = await client.register(
                name="bot",
                stable_id="id-1",
                handler=accept,
                store=store,
                session=lambda: session_report(),
            )
            conn = await fake.next_agent(timeout=5)
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            assert await agent.join(Topic("t1")) == ["t1"]
            assert store.loads == 0
            assert store.saves == 0
        finally:
            await client.close()
