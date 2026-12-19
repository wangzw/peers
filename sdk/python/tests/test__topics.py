"""Tests of topic memory, membership and the restoring round."""

import asyncio
from collections.abc import Callable

import pytest

from peers._client import Client
from peers._errors import InvalidArgumentError
from peers._localpb import local_pb2
from peers._topics import RESTORE_TIMEOUT
from peers._types import Topic
from peers.testing import FakeBroker, Handlers, broker_refusal
from tests._agent_support import accept, session_report, start_agent


async def echo_join(
    request: local_pb2.JoinTopicRequest,
) -> local_pb2.JoinTopicResponse:
    return local_pb2.JoinTopicResponse(topics=[request.name])


async def empty_leave(
    request: local_pb2.LeaveTopicRequest,
) -> local_pb2.LeaveTopicResponse:
    return local_pb2.LeaveTopicResponse(topics=[])


async def wait_until(condition: Callable[[], bool], timeout: float = 5.0) -> None:
    for _ in range(int(timeout * 100)):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition did not hold")


def join_calls(fake: FakeBroker) -> list[local_pb2.JoinTopicRequest]:
    return [
        call.request
        for call in fake.calls
        if call.method == "JoinTopic"
        and isinstance(call.request, local_pb2.JoinTopicRequest)
    ]


class RecordingStore:
    def __init__(self) -> None:
        self.saved: list[list[Topic]] = []

    async def load_topics(self) -> list[Topic]:
        return []

    async def save_topics(self, topics: list[Topic]) -> None:
        self.saved.append(topics)

    async def append_record(self, record: object) -> None:
        return None


async def test_join_and_leave_change_the_membership() -> None:
    async with FakeBroker(
        Handlers(join_topic=echo_join, leave_topic=empty_leave)
    ) as fake:
        client = Client(socket_path=fake.socket_path)
        memberships: list[list[str]] = []
        store = RecordingStore()
        agent, _ = await start_agent(
            fake,
            client,
            store=store,
            on_membership=lambda topics: memberships.append(
                [topic.name for topic in topics]
            ),
        )
        assert await agent.join(Topic("t1")) == ["t1"]
        assert memberships[-1] == ["t1"]
        assert store.saved[-1][0].name == "t1"
        assert await agent.leave("t1") == []
        assert memberships[-1] == []
        await agent.close()
        await client.close()


async def test_an_empty_name_is_refused_locally() -> None:
    async with FakeBroker(Handlers(join_topic=echo_join)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        with pytest.raises(InvalidArgumentError) as raised:
            await agent.join(Topic(""))
        assert str(raised.value) == (
            "invalid_argument: this agent has no default topic; pass a topic name"
        )
        with pytest.raises(InvalidArgumentError) as raised:
            await agent.leave("")
        assert str(raised.value) == (
            "invalid_argument: this agent has no default topic; pass a topic name"
        )
        assert not join_calls(fake)
        await agent.close()
        await client.close()


async def test_join_if_consults_the_condition_under_the_lock() -> None:
    async with FakeBroker(Handlers(join_topic=echo_join)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        assert await agent.join_if(Topic("t1"), lambda: False) is False
        assert not join_calls(fake)
        assert await agent.join_if(Topic("t1"), lambda: True) is True
        assert [request.name for request in join_calls(fake)] == ["t1"]
        await agent.close()
        await client.close()


async def test_leave_joined_skips_unknown_names() -> None:
    async def leave(
        request: local_pb2.LeaveTopicRequest,
    ) -> local_pb2.LeaveTopicResponse:
        return local_pb2.LeaveTopicResponse(topics=["remaining"])

    async with FakeBroker(Handlers(join_topic=echo_join, leave_topic=leave)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        await agent.join(Topic("t1"))
        await agent.join(Topic("t2"))
        assert await agent.leave_joined(["t1", "absent"]) == ["remaining"]
        leaves = [
            call.request.name
            for call in fake.calls
            if call.method == "LeaveTopic"
            and isinstance(call.request, local_pb2.LeaveTopicRequest)
        ]
        assert leaves == ["t1"]
        assert await agent.leave_joined(["absent"]) == ["t2"]
        assert len(leaves) == 1
        await agent.close()
        await client.close()


async def test_a_restoring_round_rejoins_the_remembered_topics() -> None:
    async with FakeBroker(Handlers(join_topic=echo_join)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client, topics=[Topic("r1")])
        await wait_until(
            lambda: [request.name for request in join_calls(fake)] == ["r1"]
        )
        await agent.close()
        await client.close()


async def test_a_public_topic_is_retried_without_its_declaration() -> None:
    async def join(
        request: local_pb2.JoinTopicRequest,
    ) -> local_pb2.JoinTopicResponse:
        if request.is_public:
            raise broker_refusal(local_pb2.ERROR_CODE_NOT_FOUND, "no longer public")
        return local_pb2.JoinTopicResponse(topics=[request.name])

    async with FakeBroker(Handlers(join_topic=join)) as fake:
        client = Client(socket_path=fake.socket_path)
        memberships: list[Topic] = []
        agent, _ = await start_agent(
            fake,
            client,
            topics=[Topic("pub", True, "description")],
            on_membership=lambda topics: memberships.append(topics[0]),
        )
        await wait_until(lambda: len(join_calls(fake)) == 2)
        assert [
            (request.is_public, request.description) for request in join_calls(fake)
        ] == [
            (True, "description"),
            (False, "description"),
        ]
        assert memberships[-1] == Topic("pub", False, "description")
        await agent.close()
        await client.close()


async def test_a_definite_refusal_drops_the_topic_and_reports_the_error() -> None:
    async def join(
        request: local_pb2.JoinTopicRequest,
    ) -> local_pb2.JoinTopicResponse:
        raise broker_refusal(local_pb2.ERROR_CODE_INVALID_ARGUMENT, "bad topic")

    async with FakeBroker(Handlers(join_topic=join)) as fake:
        client = Client(socket_path=fake.socket_path)
        dropped: list[tuple[str, BaseException]] = []
        memberships: list[list[Topic]] = []
        agent, _ = await start_agent(
            fake,
            client,
            topics=[Topic("bad")],
            on_dropped=lambda name, error: dropped.append((name, error)),
            on_membership=lambda topics: memberships.append(list(topics)),
        )
        await wait_until(lambda: len(dropped) == 1)
        assert dropped[0][0] == "bad"
        assert isinstance(dropped[0][1], InvalidArgumentError)
        assert str(dropped[0][1]) == "invalid_argument: bad topic"
        assert memberships[-1] == []
        await agent.close()
        await client.close()


async def test_a_quota_refusal_is_deferred_with_a_jittered_wait() -> None:
    attempts = 0

    async def join(
        request: local_pb2.JoinTopicRequest,
    ) -> local_pb2.JoinTopicResponse:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise broker_refusal(local_pb2.ERROR_CODE_QUOTA_EXCEEDED, "busy")
        return local_pb2.JoinTopicResponse(topics=[request.name])

    async with FakeBroker(Handlers(join_topic=join)) as fake:
        client = Client(socket_path=fake.socket_path)
        delays: list[float] = []

        async def fast_sleep(delay: float) -> None:
            delays.append(delay)

        agent = await client.register(
            name="bot", stable_id="id", handler=accept, topics=[Topic("q")]
        )
        agent.sleep_impl = fast_sleep
        conn = await fake.next_agent(timeout=5)
        await conn.complete("agent-1", "bot@hostA")
        await wait_until(lambda: attempts >= 3)
        assert delays
        assert 0.25 <= delays[0] <= 0.375
        await agent.close()
        await client.close()


async def test_the_restore_round_uses_the_contract_timeout() -> None:
    assert RESTORE_TIMEOUT == 10.0

    async def join(
        request: local_pb2.JoinTopicRequest,
    ) -> local_pb2.JoinTopicResponse:
        return local_pb2.JoinTopicResponse(topics=[request.name])

    async with FakeBroker(Handlers(join_topic=join)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client, topics=[Topic("r1")])
        await wait_until(lambda: len(join_calls(fake)) == 1)
        call = next(call for call in fake.calls if call.method == "JoinTopic")
        assert call.timeout == pytest.approx(10.0, abs=0.5)
        await agent.close()
        await client.close()


async def test_the_jitter_clamps_low_and_caps_at_thirty() -> None:
    async def always_quota(
        request: local_pb2.JoinTopicRequest,
    ) -> local_pb2.JoinTopicResponse:
        raise broker_refusal(local_pb2.ERROR_CODE_QUOTA_EXCEEDED, "busy")

    async def run_with(factor: float) -> list[float]:
        async with FakeBroker(Handlers(join_topic=always_quota)) as fake:
            client = Client(socket_path=fake.socket_path)
            delays: list[float] = []

            async def fast_sleep(delay: float) -> None:
                delays.append(delay)

            agent = await client.register(
                name="bot", stable_id="id", handler=accept, topics=[Topic("q")]
            )
            agent.sleep_impl = fast_sleep
            agent.random = lambda: factor
            conn = await fake.next_agent(timeout=5)
            await conn.complete("agent-1", "bot@hostA")
            await wait_until(lambda: len(delays) >= 9)
            await agent.close()
            await client.close()
            return delays

    low = await run_with(0.0)
    # The first two waits are clamped up to the initial 0.25 s, then the
    # backoff itself doubles.
    assert low[:2] == [0.25, 0.25]
    assert low[2] == 0.5
    high = await run_with(0.999)
    assert high[0] == pytest.approx(0.25 * 1.499)
    assert high[1] == pytest.approx(0.5 * 1.499)
    assert high[7] == 30.0


async def test_a_reregistration_restores_the_joined_topics() -> None:
    class CountingStore(RecordingStore):
        def __init__(self) -> None:
            super().__init__()
            self.loads = 0

        async def load_topics(self) -> list[Topic]:
            self.loads += 1
            return []

    async with FakeBroker(Handlers(join_topic=echo_join)) as fake:
        client = Client(socket_path=fake.socket_path)
        store = CountingStore()
        agent, _ = await start_agent(fake, client, store=store)
        await agent.join(Topic("t1"))
        await fake.restart()
        conn2 = await fake.next_agent(timeout=5)
        await conn2.complete("agent-1", "bot@hostA")
        await agent.wait_registered(timeout=5)
        await wait_until(lambda: len(join_calls(fake)) >= 2)
        assert [request.name for request in join_calls(fake)][-1] == "t1"
        assert store.loads == 1
        await agent.close()
        await client.close()


async def test_join_obeys_its_deadline_while_the_topic_lock_is_held() -> None:
    async with FakeBroker(Handlers(join_topic=echo_join)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        async with agent.topic_lock:
            with pytest.raises(TimeoutError):
                await agent.join(Topic("t"), timeout=0.05)
        assert not join_calls(fake)
        await agent.close()
        await client.close()


async def test_a_join_returns_when_the_save_outlives_the_timeout() -> None:
    class SlowSaveStore(RecordingStore):
        async def save_topics(self, topics: list[Topic]) -> None:
            await asyncio.sleep(1.0)
            await super().save_topics(topics)

    async with FakeBroker(Handlers(join_topic=echo_join)) as fake:
        client = Client(socket_path=fake.socket_path)
        store = SlowSaveStore()
        agent, _ = await start_agent(fake, client, store=store)
        assert await agent.join(Topic("t1"), timeout=0.5) == ["t1"]
        assert store.saved[-1][0].name == "t1"
        await agent.close()
        await client.close()


async def test_a_cancelled_join_still_reports_membership() -> None:
    save_started = asyncio.Event()
    release_save = asyncio.Event()

    class SlowStore(RecordingStore):
        async def save_topics(self, topics: list[Topic]) -> None:
            save_started.set()
            await release_save.wait()
            await super().save_topics(topics)

    async with FakeBroker(Handlers(join_topic=echo_join)) as fake:
        client = Client(socket_path=fake.socket_path)
        memberships: list[list[str]] = []
        store = SlowStore()
        agent, _ = await start_agent(
            fake,
            client,
            store=store,
            on_membership=lambda topics: memberships.append(
                [topic.name for topic in topics]
            ),
        )
        task = asyncio.ensure_future(agent.join(Topic("t1")))
        await asyncio.wait_for(save_started.wait(), 5)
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


async def test_a_session_bound_agent_never_notifies_or_saves_membership() -> None:
    memberships: list[list[Topic]] = []
    store = RecordingStore()

    async with FakeBroker(
        Handlers(join_topic=echo_join, leave_topic=empty_leave)
    ) as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent, conn = await start_agent(
                fake,
                client,
                store=store,
                session=lambda: session_report(session_id="S1"),
                on_membership=lambda topics: memberships.append(list(topics)),
            )
            assert await agent.join(Topic("t1")) == ["t1"]
            assert await agent.join_if(Topic("t2"), lambda: True) is True
            assert await agent.join_if(Topic("t3"), lambda: False) is False
            assert await agent.leave("t1") == []
            assert memberships == []
            assert store.saved == []
            await conn.session_value(
                local_pb2.SessionValue(
                    session_id="S1",
                    name="bot",
                    topics=[
                        local_pb2.SessionTopic(
                            name="t4", is_public=True, description="d"
                        )
                    ],
                    updated_at_ms=500,
                )
            )
            await wait_until(lambda: len(memberships) == 1)
            assert memberships[0] == [Topic("t4", True, "d")]
            assert await agent.leave_joined(["t2"]) == ["t4"]
            assert await agent.leave_joined(["t4"]) == []
            leaves = [
                call.request
                for call in fake.calls
                if call.method == "LeaveTopic"
                and isinstance(call.request, local_pb2.LeaveTopicRequest)
            ]
            assert [request.name for request in leaves] == ["t1", "t4"]
            assert len(memberships) == 1
            assert store.saved == []
        finally:
            await client.close()


async def test_a_session_bound_topic_call_without_a_name_fails_locally() -> None:
    async with FakeBroker(
        Handlers(join_topic=echo_join, leave_topic=empty_leave)
    ) as fake:
        client = Client(socket_path=fake.socket_path)
        try:
            agent, conn = await start_agent(
                fake,
                client,
                session=lambda: session_report(),
            )
            with pytest.raises(InvalidArgumentError) as raised:
                await agent.join(Topic(""))
            assert str(raised.value) == (
                "invalid_argument: this agent has no default topic; pass a topic name"
            )
            with pytest.raises(InvalidArgumentError) as raised:
                await agent.join_if(Topic(""), lambda: True)
            assert str(raised.value) == (
                "invalid_argument: this agent has no default topic; pass a topic name"
            )
            with pytest.raises(InvalidArgumentError) as raised:
                await agent.leave("")
            assert str(raised.value) == (
                "invalid_argument: this agent has no default topic; pass a topic name"
            )
            assert not join_calls(fake)
            assert not [call for call in fake.calls if call.method == "LeaveTopic"]
            with pytest.raises(TimeoutError):
                await conn.recv(timeout=0.05)
        finally:
            await client.close()
