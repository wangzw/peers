"""Tests of the typed operations against the fake Broker."""

import asyncio

import pytest
from grpclib.const import Status
from grpclib.exceptions import GRPCError

from peers._client import Client
from peers._errors import (
    DELIVERY_UNKNOWN_TEXT,
    SEND_NOT_MADE_TEXT,
    DeliveryUnknownError,
    InvalidArgumentError,
    NotFoundError,
    NotRegisteredError,
    PermissionDeniedError,
)
from peers._localpb import local_pb2
from peers._operations import send_error
from peers._status import Direction
from peers._types import Record, Topic
from peers.testing import FakeBroker, Handlers, broker_refusal
from tests._agent_support import accept, start_agent


async def send_handler(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
    return local_pb2.SendResponse()


async def list_agents_handler(
    request: local_pb2.ListAgentsRequest,
) -> local_pb2.ListAgentsResponse:
    return local_pb2.ListAgentsResponse(
        self_address="me@host",
        self_unique_address="me [1]@fp",
        agents=[
            local_pb2.AgentEntry(
                address="a@host",
                unique_address="a [2]@fp",
                shared_topics=["t"],
                status=local_pb2.AGENT_STATUS_IDLE,
            )
        ],
    )


async def list_topics_handler(
    request: local_pb2.ListTopicsRequest,
) -> local_pb2.ListTopicsResponse:
    return local_pb2.ListTopicsResponse(
        joined_topics=["t"],
        public_topics=[
            local_pb2.PublicTopic(
                name="pub",
                description="d",
                publisher_fingerprint="fp",
                publisher_alias="hostA",
                declarers=1,
            )
        ],
    )


class RecordingStore:
    def __init__(self) -> None:
        self.records: list[Record] = []

    async def load_topics(self) -> list[Topic]:
        return []

    async def save_topics(self, topics: list[Topic]) -> None:
        return None

    async def append_record(self, record: Record) -> None:
        self.records.append(record)


async def test_send_succeeds_and_is_recorded() -> None:
    store = RecordingStore()
    async with FakeBroker(Handlers(send=send_handler)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client, store=store)
        await agent.send("a@host", "hello")
        send_call = next(call for call in fake.calls if call.method == "Send")
        assert send_call.request.to_address == "a@host"
        assert send_call.request.message == "hello"
        assert store.records[-1].dir is Direction.OUTGOING
        assert store.records[-1].result == "sent"
        assert store.records[-1].err is None
        await agent.close()
        await client.close()


async def test_send_while_not_registered_records_not_sent() -> None:
    store = RecordingStore()
    client = Client(socket_path="/nonexistent")
    agent = await client.register(
        name="bot", stable_id="id", handler=accept, store=store
    )
    with pytest.raises(NotRegisteredError) as raised:
        await agent.send("a@host", "hello")
    assert str(raised.value) == (
        "not_registered: the agent is not registered with the Broker"
    )
    assert store.records[-1].result == "not_sent"
    await agent.close()
    await client.close()


async def test_a_non_positive_timeout_sends_nothing() -> None:
    store = RecordingStore()
    async with FakeBroker(Handlers(send=send_handler)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client, store=store)
        with pytest.raises(TimeoutError) as raised:
            await agent.send("a@host", "hello", timeout=0)
        assert str(raised.value) == SEND_NOT_MADE_TEXT.format(
            cause="the timeout ended before the request was written"
        )
        assert not [call for call in fake.calls if call.method == "Send"]
        assert store.records[-1].result == "not_sent"
        await agent.close()
        await client.close()


async def test_a_send_past_its_time_limit_is_delivery_unknown() -> None:
    store = RecordingStore()
    never = asyncio.Event()

    async def send_handler(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        await never.wait()
        return local_pb2.SendResponse()

    timeout = 2.0
    async with FakeBroker(Handlers(send=send_handler)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client, store=store)
        loop = asyncio.get_running_loop()
        started = loop.time()
        try:
            with pytest.raises(DeliveryUnknownError) as raised:
                await agent.send("a@host", "hello", timeout=timeout)
        finally:
            # Let the unanswered handler finish whether the deadline cancelled
            # it or still holds it.
            never.set()
        elapsed = loop.time() - started
        assert elapsed < timeout + 1
        assert raised.value.broker_answered is False
        assert str(raised.value) == DELIVERY_UNKNOWN_TEXT.format(
            cause="Deadline exceeded"
        )
        assert store.records[-1].result == "unknown"
        await agent.close()
        await client.close()


async def test_a_deadline_refusal_without_a_message_names_the_deadline() -> None:
    store = RecordingStore()

    async def refuses(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        raise GRPCError(Status.DEADLINE_EXCEEDED)

    async with FakeBroker(Handlers(send=refuses)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client, store=store)
        with pytest.raises(DeliveryUnknownError) as raised:
            await agent.send("a@host", "hello")
        assert raised.value.broker_answered is False
        assert str(raised.value) == DELIVERY_UNKNOWN_TEXT.format(
            cause="Deadline exceeded"
        )
        assert "None" not in str(raised.value)
        assert store.records[-1].result == "unknown"
        await agent.close()
        await client.close()


def test_a_bare_non_deadline_status_renders_as_a_stable_cause() -> None:
    mapped = send_error(GRPCError(Status.UNAVAILABLE))
    assert isinstance(mapped, DeliveryUnknownError)
    assert str(mapped) == DELIVERY_UNKNOWN_TEXT.format(cause="unavailable")
    assert "None" not in str(mapped)


async def test_a_cancelled_send_records_unknown() -> None:
    store = RecordingStore()
    received = asyncio.Event()

    async def slow(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        received.set()
        await asyncio.sleep(10)
        return local_pb2.SendResponse()

    async with FakeBroker(Handlers(send=slow)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client, store=store)
        task = asyncio.ensure_future(agent.send("a@host", "hello"))
        await received.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert store.records[-1].result == "unknown"
        await agent.close()
        await client.close()


async def test_a_broker_refusal_maps_to_its_class() -> None:
    async def refusing(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        raise broker_refusal(local_pb2.ERROR_CODE_NOT_FOUND, "no such agent")

    async with FakeBroker(Handlers(send=refusing)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        with pytest.raises(NotFoundError) as raised:
            await agent.send("a@host", "hello")
        assert str(raised.value) == "not_found: no such agent"
        await agent.close()
        await client.close()


async def test_a_connection_failure_after_the_write_is_delivery_unknown() -> None:
    async def breaking(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        raise GRPCError(Status.UNAVAILABLE, "connection lost")

    async with FakeBroker(Handlers(send=breaking)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        with pytest.raises(DeliveryUnknownError) as raised:
            await agent.send("a@host", "hello")
        assert raised.value.broker_answered is False
        assert "the message may already have been delivered" in str(raised.value)
        await agent.close()
        await client.close()


async def test_send_topic_sends_once_per_recipient() -> None:
    recipients = ["one [1]@fp", "two [2]@fp"]
    seen: list[str] = []

    async def list_handler(
        request: local_pb2.ListAgentsRequest,
    ) -> local_pb2.ListAgentsResponse:
        return local_pb2.ListAgentsResponse(
            agents=[
                local_pb2.AgentEntry(unique_address=address) for address in recipients
            ]
        )

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        seen.append(request.to_address)
        return local_pb2.SendResponse()

    async with FakeBroker(Handlers(send=send, list_agents=list_handler)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        results = await agent.send_topic("t", "hello")
        assert [result.to for result in results] == recipients
        assert all(result.err is None for result in results)
        assert seen == recipients
        await agent.close()
        await client.close()


async def test_send_topic_shares_one_deadline_across_recipients() -> None:
    recipients = ["one [1]@fp", "two [2]@fp", "three [3]@fp"]
    store = RecordingStore()
    never = asyncio.Event()

    async def list_handler(
        request: local_pb2.ListAgentsRequest,
    ) -> local_pb2.ListAgentsResponse:
        return local_pb2.ListAgentsResponse(
            agents=[
                local_pb2.AgentEntry(unique_address=address) for address in recipients
            ]
        )

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.to_address == recipients[1]:
            await never.wait()
        return local_pb2.SendResponse()

    timeout = 2.0
    async with FakeBroker(Handlers(send=send, list_agents=list_handler)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client, store=store)
        loop = asyncio.get_running_loop()
        started = loop.time()
        try:
            results = await agent.send_topic("t", "hello", timeout=timeout)
        finally:
            # Let the unanswered second recipient's handler finish whether the
            # deadline cancelled it or still holds it.
            never.set()
        elapsed = loop.time() - started
        assert elapsed < timeout + 1
        assert results[0].to == recipients[0] and results[0].err is None
        assert results[1].to == recipients[1]
        assert isinstance(results[1].err, DeliveryUnknownError)
        assert results[2].to == recipients[2]
        assert isinstance(results[2].err, TimeoutError)
        sends = [call for call in fake.calls if call.method == "Send"]
        assert [call.request.to_address for call in sends] == recipients[:2]
        assert sends[1].timeout is not None and sends[1].timeout < timeout
        outgoing = [
            record for record in store.records if record.dir is Direction.OUTGOING
        ]
        assert outgoing[-1].peer == recipients[2]
        assert outgoing[-1].result == "not_sent"
        await agent.close()
        await client.close()


async def test_send_topic_reports_one_recipient_refusal() -> None:
    recipients = ["one [1]@fp", "two [2]@fp"]

    async def list_handler(
        request: local_pb2.ListAgentsRequest,
    ) -> local_pb2.ListAgentsResponse:
        return local_pb2.ListAgentsResponse(
            agents=[
                local_pb2.AgentEntry(unique_address=address) for address in recipients
            ]
        )

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        if request.to_address == recipients[1]:
            raise broker_refusal(local_pb2.ERROR_CODE_PERMISSION_DENIED, "not yours")
        return local_pb2.SendResponse()

    async with FakeBroker(Handlers(send=send, list_agents=list_handler)) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        results = await agent.send_topic("t", "hello")
        assert results[0].err is None
        assert isinstance(results[1].err, PermissionDeniedError)
        await agent.close()
        await client.close()


async def test_send_topic_refuses_an_empty_name_and_a_bad_timeout() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        with pytest.raises(InvalidArgumentError) as raised:
            await agent.send_topic("", "hello")
        assert str(raised.value) == "invalid_argument: the topic name must not be empty"
        with pytest.raises(TimeoutError):
            await agent.send_topic("t", "hello", timeout=0)
        await agent.close()
        await client.close()


async def test_the_listings_convert_their_answers() -> None:
    async with FakeBroker(
        Handlers(list_agents=list_agents_handler, list_topics=list_topics_handler)
    ) as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        listing = await agent.list_agents(topic="t")
        assert listing.self_address == "me@host"
        assert listing.agents[0].address == "a@host"
        assert listing.agents[0].shared_topics == ["t"]
        topics = await agent.list_topics()
        assert topics.joined == ["t"]
        assert topics.public[0].name == "pub"
        with pytest.raises(TimeoutError):
            await agent.list_agents(timeout=0)
        await agent.close()
        await client.close()


async def test_an_unset_listing_handler_answers_unimplemented() -> None:
    async with FakeBroker() as fake:
        client = Client(socket_path=fake.socket_path)
        agent, _ = await start_agent(fake, client)
        with pytest.raises(GRPCError) as raised:
            await agent.list_agents()
        assert raised.value.status is Status.UNIMPLEMENTED
        await agent.close()
        await client.close()
