"""Tests of one agent's registration lifecycle and delivery dispatch."""

import asyncio

from grpclib.const import Status as GRPCStatus

from peers._client import Client
from peers._errors import BrokerDegradedError, VersionMismatchError
from peers._localpb import local_pb2
from peers._status import Outcome, Phase, Status
from peers._types import Record, Topic
from peers.testing import FakeBroker
from tests._agent_support import accept, error_detail, next_up, start_agent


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
            assert isinstance(agent.state.err, Exception)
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

    from peers._agent import Agent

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

        agent, conn = await start_agent(
            fake, client, name="ref", stable_id="id-ref", handler=not_accepted
        )
        await conn.deliver(delivery(1))
        report = await next_up(conn)
        assert report.delivery_report.outcome == local_pb2.DELIVERY_OUTCOME_NOT_ACCEPTED
        await agent.close()

        agent, conn = await start_agent(
            fake, client, name="raise", stable_id="id-raise", handler=raising
        )
        await conn.deliver(delivery(1))
        report = await next_up(conn)
        assert report.delivery_report.outcome == local_pb2.DELIVERY_OUTCOME_UNCERTAIN
        assert report.delivery_report.detail == "handler panicked"
        await agent.close()

        agent, conn = await start_agent(
            fake, client, name="late", stable_id="id-late", handler=late
        )
        await conn.deliver(delivery(1, limit_ms=20))
        report = await next_up(conn)
        assert report.delivery_report.outcome == local_pb2.DELIVERY_OUTCOME_UNCERTAIN
        assert report.delivery_report.detail == "time limit reached"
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
