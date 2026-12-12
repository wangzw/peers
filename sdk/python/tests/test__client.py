"""Tests of the client: local checks, registration and connections."""

import asyncio
import sys
from typing import cast

import pytest

from peers._agent import _Stopped
from peers._client import Client, _Pool
from peers._errors import PeersError
from peers._localclient import Conn, Connector
from peers._names import InvalidNameError
from peers._status import Phase
from peers._types import Topic
from peers.testing import FakeBroker

from ._agent_support import accept, start_agent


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
