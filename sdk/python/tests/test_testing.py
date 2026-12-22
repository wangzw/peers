"""Tests of the fake Local server in peers.testing."""

from __future__ import annotations

import asyncio
import errno
import hashlib
import inspect
import os
import shutil
import socket
import stat
import tempfile
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any, cast

import grpclib.client
import grpclib.protocol
import grpclib.server
import pytest
from google.protobuf.duration_pb2 import Duration
from grpclib.client import Stream
from grpclib.const import Status
from grpclib.exceptions import GRPCError, StreamTerminatedError

from peers import Client, FileEvent, FileEventKind, Message, Outcome, TransferState
from peers._localclient import PROTOCOL_VERSION
from peers._localpb import local_grpc, local_pb2
from peers.testing import (
    UNARY_METHODS,
    FakeBroker,
    Handlers,
    broker_refusal,
    default_file_policy,
    file_policy_answer,
    route_file_messages,
    socket_dir,
    transfer_splice,
    unimplemented,
)

CANONICAL_OFFER = "7c1e5f2a-0000-4000-8000-000000000000"


async def wait_until(condition: Callable[[], bool], timeout: float = 5.0) -> None:
    for _ in range(int(timeout * 100)):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition did not hold")


@asynccontextmanager
async def agent_stream(
    stub: local_grpc.LocalStub,
) -> AsyncIterator[Stream[local_pb2.AgentUp, local_pb2.AgentDown]]:
    """An open RegisterAgent stream that is cancelled however the test ends."""
    stream = stub.RegisterAgent.open()
    await stream.__aenter__()
    try:
        yield stream
    finally:
        try:
            await asyncio.wait_for(stream.cancel(), 2.0)
        except Exception:
            # The stream may already be ended; nothing is left to cancel.
            pass
        try:
            await stream.__aexit__(None, None, None)
        except Exception:
            # The server's ending status, or an unfinished outgoing side.
            pass


@asynccontextmanager
async def transfer_stream(
    stub: local_grpc.LocalStub,
) -> AsyncIterator[Stream[local_pb2.TransferUp, local_pb2.TransferDown]]:
    """An open Transfer stream that is cancelled however the test ends."""
    stream = stub.Transfer.open()
    await stream.__aenter__()
    try:
        yield stream
    finally:
        try:
            await asyncio.wait_for(stream.cancel(), 2.0)
        except Exception:
            # The stream may already be ended; nothing is left to cancel.
            pass
        try:
            await stream.__aexit__(None, None, None)
        except Exception:
            # The server's ending status, or an unfinished outgoing side.
            pass


@pytest.fixture
async def channel_factory() -> AsyncIterator[Callable[[str], grpclib.client.Channel]]:
    channels: list[grpclib.client.Channel] = []

    def make(path: str) -> grpclib.client.Channel:
        channel = grpclib.client.Channel(path=path)
        channels.append(channel)
        return channel

    yield make
    for channel in channels:
        channel.close()


def directory_mode(path: str) -> int:
    """The permission bits of a directory; a sync helper for async tests."""
    return stat.S_IMODE(os.stat(path).st_mode)


def path_exists(path: str) -> bool:
    """Whether a path exists; a sync helper for async tests."""
    return os.path.exists(path)


async def test_hello_answers_the_sdk_protocol_version(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        channel = channel_factory(fake.socket_path)
        stub = local_grpc.LocalStub(channel)
        response = await stub.Hello(local_pb2.HelloRequest(protocol_version=1))
        assert response.protocol_version == PROTOCOL_VERSION
        assert fake.calls[0].method == "Hello"


async def test_handlers_answer_and_calls_are_recorded_in_order(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        return local_pb2.SendResponse()

    async def join(
        request: local_pb2.JoinTopicRequest,
    ) -> local_pb2.JoinTopicResponse:
        return local_pb2.JoinTopicResponse(topics=["t1"])

    async with FakeBroker(Handlers(send=send, join_topic=join)) as fake:
        channel = channel_factory(fake.socket_path)
        stub = local_grpc.LocalStub(channel)
        await stub.Hello(local_pb2.HelloRequest(protocol_version=1))
        await stub.Send(
            local_pb2.SendRequest(agent_id="a", to_address="b", message="hi")
        )
        joined = await stub.JoinTopic(
            local_pb2.JoinTopicRequest(agent_id="a", name="t1")
        )
        assert list(joined.topics) == ["t1"]
        assert [call.method for call in fake.calls] == [
            "Hello",
            "Send",
            "JoinTopic",
        ]
        send_call = fake.calls[1].request
        assert isinstance(send_call, local_pb2.SendRequest)
        assert send_call.message == "hi"


async def test_an_unset_method_answers_unimplemented(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        channel = channel_factory(fake.socket_path)
        stub = local_grpc.LocalStub(channel)
        with pytest.raises(GRPCError) as raised:
            await stub.ListTopics(local_pb2.ListTopicsRequest(agent_id="a"))
        assert raised.value.status is Status.UNIMPLEMENTED
        assert raised.value.message == "peerstest: ListTopics not implemented"
        assert fake.calls[-1].method == "ListTopics"


def test_unary_methods_match_the_local_service_descriptor() -> None:
    service = local_pb2.DESCRIPTOR.services_by_name["Local"]
    unary = {
        method.name
        for method in service.methods
        if not method.client_streaming and not method.server_streaming
    }
    assert set(UNARY_METHODS) == unary
    assert len(UNARY_METHODS) == len(unary)


async def test_card_calls_answer_unimplemented_when_unset(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        with pytest.raises(GRPCError) as raised:
            await stub.ExportCard(local_pb2.ExportCardRequest())
        assert raised.value.status is Status.UNIMPLEMENTED
        assert raised.value.message == "peerstest: ExportCard not implemented"

        with pytest.raises(GRPCError) as raised:
            await stub.AddPeer(
                local_pb2.AddPeerRequest(
                    card="card", role=local_pb2.PEER_ROLE_DIALER, agent_id="a"
                )
            )
        assert raised.value.status is Status.UNIMPLEMENTED
        assert raised.value.message == "peerstest: AddPeer not implemented"
        assert [call.method for call in fake.calls] == ["ExportCard", "AddPeer"]


async def test_card_call_handlers_answer_and_are_recorded(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async def export_card(
        request: local_pb2.ExportCardRequest,
    ) -> local_pb2.ExportCardResponse:
        assert isinstance(request, local_pb2.ExportCardRequest)
        return local_pb2.ExportCardResponse(
            card="pcard1.raw.sig",
            fingerprint="f" * 64,
            alias="hostA",
            addresses=[
                local_pb2.AdvertisedAddress(kind="direct", addr="192.0.2.1:17443")
            ],
        )

    async def add_peer(request: local_pb2.AddPeerRequest) -> local_pb2.AddPeerResponse:
        assert request.card == "pcard1.raw.sig"
        assert request.role == local_pb2.PEER_ROLE_DIALER
        assert request.agent_id == "agent-1"
        return local_pb2.AddPeerResponse(
            fingerprint="f" * 64,
            alias="hostB",
            role=request.role,
            replaced=True,
            usable=True,
            relays_without_entry=["relay.example:443"],
        )

    async with FakeBroker(Handlers(export_card=export_card, add_peer=add_peer)) as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        card = await stub.ExportCard(local_pb2.ExportCardRequest(), timeout=5)
        assert card.card == "pcard1.raw.sig"
        assert card.fingerprint == "f" * 64
        assert card.alias == "hostA"
        assert [(a.kind, a.addr) for a in card.addresses] == [
            ("direct", "192.0.2.1:17443")
        ]

        added = await stub.AddPeer(
            local_pb2.AddPeerRequest(
                card="pcard1.raw.sig",
                role=local_pb2.PEER_ROLE_DIALER,
                agent_id="agent-1",
            ),
            timeout=5,
        )
        assert added.fingerprint == "f" * 64
        assert added.alias == "hostB"
        assert added.role == local_pb2.PEER_ROLE_DIALER
        assert added.replaced is True
        assert added.usable is True
        assert list(added.relays_without_entry) == ["relay.example:443"]
        assert [call.method for call in fake.calls] == ["ExportCard", "AddPeer"]
        assert isinstance(fake.calls[0].request, local_pb2.ExportCardRequest)
        assert isinstance(fake.calls[1].request, local_pb2.AddPeerRequest)


async def test_redial_answers_unimplemented_when_unset(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        with pytest.raises(GRPCError) as raised:
            await stub.Redial(local_pb2.RedialRequest(broker="hostB"))
        assert raised.value.status is Status.UNIMPLEMENTED
        assert raised.value.message == "peerstest: Redial not implemented"
        assert [call.method for call in fake.calls] == ["Redial"]


async def test_redial_handler_answers_and_is_recorded(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async def redial(request: local_pb2.RedialRequest) -> local_pb2.RedialResponse:
        assert isinstance(request, local_pb2.RedialRequest)
        assert request.broker == "hostB"
        return local_pb2.RedialResponse(
            alias="hostB",
            fingerprint=b"\xde\xad",
            role=local_pb2.PEER_ROLE_DIALER,
        )

    async with FakeBroker(Handlers(redial=redial)) as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        response = await stub.Redial(local_pb2.RedialRequest(broker="hostB"), timeout=5)
        assert response.alias == "hostB"
        assert response.fingerprint == b"\xde\xad"
        assert response.role == local_pb2.PEER_ROLE_DIALER
        assert [call.method for call in fake.calls] == ["Redial"]
        assert isinstance(fake.calls[0].request, local_pb2.RedialRequest)


async def test_a_registration_stream_reads_and_writes_in_order(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        channel = channel_factory(fake.socket_path)
        stub = local_grpc.LocalStub(channel)
        async with agent_stream(stub) as stream:
            first = local_pb2.AgentUp(
                registration=local_pb2.Registration(name="bot", stable_id="id-1")
            )
            await stream.send_message(first)
            agent = await fake.next_agent(timeout=5)
            assert agent.first.registration.name == "bot"
            assert fake.calls[-1].method == "RegisterAgent"

            name_report = local_pb2.AgentUp(name_report=local_pb2.NameReport(name="x"))
            status_report = local_pb2.AgentUp(
                status_report=local_pb2.StatusReport(status=local_pb2.AGENT_STATUS_IDLE)
            )
            await stream.send_message(name_report)
            await stream.send_message(status_report)
            assert (await agent.recv(timeout=5)) == name_report
            assert (await agent.recv(timeout=5)) == status_report

            await agent.complete("agent-1", "bot@hostA", auto_join=True)
            down = await stream.recv_message()
            assert down is not None
            assert down.registration_complete.agent_id == "agent-1"

            await agent.deliver(
                local_pb2.Delivery(
                    delivery_id=1,
                    message_id="m-1",
                    sender="sender@hostA#abcd",
                    text="hello",
                    time_limit_ms=1000,
                )
            )
            down = await stream.recv_message()
            assert down is not None
            assert down.delivery.text == "hello"
            assert agent.conn_id > 0


async def test_refuse_ends_the_stream_with_a_decodable_detail(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        channel = channel_factory(fake.socket_path)
        stub = local_grpc.LocalStub(channel)
        async with agent_stream(stub) as stream:
            await stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="bot", stable_id="id")
                )
            )
            agent = await fake.next_agent(timeout=5)
            detail = local_pb2.ErrorDetail(
                code=local_pb2.ERROR_CODE_NOT_FOUND, message="no such agent"
            )
            agent.refuse(Status.FAILED_PRECONDITION, detail)
            with pytest.raises(GRPCError) as raised:
                await stream.recv_message()
            assert raised.value.status is Status.FAILED_PRECONDITION
            assert isinstance(raised.value.details[0], local_pb2.ErrorDetail)
            assert raised.value.details[0].code == local_pb2.ERROR_CODE_NOT_FOUND
            await asyncio.wait_for(agent.wait_done(), 5)


async def test_end_ends_the_stream_without_a_detail(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        channel = channel_factory(fake.socket_path)
        stub = local_grpc.LocalStub(channel)
        async with agent_stream(stub) as stream:
            await stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="bot", stable_id="id")
                )
            )
            agent = await fake.next_agent(timeout=5)
            agent.end()
            with pytest.raises(GRPCError) as raised:
                await stream.recv_message()
            assert raised.value.status is Status.UNAVAILABLE
            await asyncio.wait_for(agent.wait_done(), 5)


async def test_stop_ends_streams_and_restart_serves_again(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        path = fake.socket_path
        channel = channel_factory(path)
        stub = local_grpc.LocalStub(channel)
        async with agent_stream(stub) as stream:
            await stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="bot", stable_id="id")
                )
            )
            agent = await fake.next_agent(timeout=5)
            await fake.stop()
            with pytest.raises((GRPCError, StreamTerminatedError)):
                await stream.recv_message()
            await asyncio.wait_for(agent.wait_done(), 5)

        await fake.restart()
        channel2 = channel_factory(fake.socket_path)
        stub2 = local_grpc.LocalStub(channel2)
        response = await stub2.Hello(local_pb2.HelloRequest(protocol_version=1))
        assert response.protocol_version == PROTOCOL_VERSION
        assert fake.socket_path == path


async def test_next_agent_reports_a_stopped_server() -> None:
    async with FakeBroker() as fake:
        waiter = asyncio.ensure_future(fake.next_agent(timeout=5))
        await asyncio.sleep(0)
        await fake.stop()
        with pytest.raises(GRPCError) as raised:
            await waiter
        assert raised.value.status is Status.UNAVAILABLE


async def test_the_socket_directory_falls_back_when_tmpdir_is_too_long(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    long_base = tempfile.mkdtemp(prefix="p788-long-")
    deep = os.path.join(long_base, "x" * 60)
    os.makedirs(deep)
    monkeypatch.setattr(tempfile, "gettempdir", lambda: deep)
    directory = ""
    try:
        async with FakeBroker() as fake:
            path = fake.socket_path
            directory = os.path.dirname(path)
            assert not directory.startswith(deep)
            assert directory_mode(directory) == 0o700
        assert not path_exists(directory)
    finally:
        shutil.rmtree(long_base, ignore_errors=True)


async def test_the_socket_directory_is_short_enough() -> None:
    directory = socket_dir()
    try:
        assert len(directory) <= 78
        assert directory_mode(directory) == 0o700
    finally:
        shutil.rmtree(directory, ignore_errors=True)


def test_broker_refusal_maps_codes_to_grpc_statuses() -> None:
    not_found = broker_refusal(local_pb2.ERROR_CODE_NOT_FOUND, "no such agent")
    assert not_found.status is Status.NOT_FOUND
    assert isinstance(not_found.details[0], local_pb2.ErrorDetail)
    assert not_found.details[0].message == "no such agent"
    assert (
        broker_refusal(local_pb2.ERROR_CODE_NOT_REGISTERED, "x").status
        is Status.FAILED_PRECONDITION
    )
    assert (
        broker_refusal(local_pb2.ERROR_CODE_PERMISSION_DENIED, "x").status
        is Status.PERMISSION_DENIED
    )
    assert (
        broker_refusal(local_pb2.ERROR_CODE_QUOTA_EXCEEDED, "x").status
        is Status.RESOURCE_EXHAUSTED
    )
    assert (
        broker_refusal(local_pb2.ERROR_CODE_CONNECTION_LOST, "x").status
        is Status.UNAVAILABLE
    )
    assert (
        broker_refusal(local_pb2.ERROR_CODE_REFUSED, "x").status
        is Status.FAILED_PRECONDITION
    )
    assert (
        broker_refusal(local_pb2.ERROR_CODE_BUSY, "x").status
        is Status.RESOURCE_EXHAUSTED
    )
    assert broker_refusal(99, "x").status is Status.INTERNAL


def test_unimplemented_names_the_method() -> None:
    error = unimplemented("Send")
    assert error.status is Status.UNIMPLEMENTED
    assert error.message == "peerstest: Send not implemented"


async def test_a_half_closed_stream_keeps_its_downstream_open(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        channel = channel_factory(fake.socket_path)
        stub = local_grpc.LocalStub(channel)
        stream = stub.RegisterAgent.open()
        await stream.__aenter__()
        try:
            await stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="bot", stable_id="id")
                )
            )
            agent = await fake.next_agent(timeout=5)
            await stream.end()
            assert await agent.recv(timeout=5) is None
            await agent.deliver(
                local_pb2.Delivery(
                    delivery_id=1,
                    message_id="m-1",
                    sender="s@host",
                    text="still open",
                    time_limit_ms=1000,
                )
            )
            down = await stream.recv_message()
            assert down is not None
            assert down.delivery.text == "still open"
            agent.end()
            try:
                rest = await asyncio.wait_for(stream.recv_message(), 2)
            except GRPCError:
                rest = None
            assert rest is None
            with pytest.raises(GRPCError) as raised:
                await agent.deliver(
                    local_pb2.Delivery(delivery_id=2, message_id="m-2", sender="s@host")
                )
            assert raised.value.status is Status.UNAVAILABLE
            assert raised.value.message == "peerstest: register agent stream ended"
            await asyncio.wait_for(agent.wait_done(), 5)
        finally:
            try:
                await stream.__aexit__(None, None, None)
            except Exception:
                pass


async def test_recv_answers_none_after_the_stream_closed_and_drained(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        channel = channel_factory(fake.socket_path)
        stub = local_grpc.LocalStub(channel)
        async with agent_stream(stub) as stream:
            await stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="bot", stable_id="id")
                )
            )
            agent = await fake.next_agent(timeout=5)
            agent.end()
            try:
                await stream.recv_message()
            except (GRPCError, StreamTerminatedError):
                pass
            await asyncio.wait_for(agent.wait_done(), 5)
            # The handler's finish queued one None; the read after it takes the
            # closed-and-empty branch.
            assert await agent.recv(timeout=5) is None
            assert await agent.recv(timeout=5) is None


@pytest.mark.parametrize("error", [StreamTerminatedError, OSError])
async def test_send_converts_a_broken_stream_to_an_unavailable_error(
    error: type[Exception],
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        channel = channel_factory(fake.socket_path)
        stub = local_grpc.LocalStub(channel)
        async with agent_stream(stub) as stream:
            await stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="bot", stable_id="id")
                )
            )
            agent = await fake.next_agent(timeout=5)

            async def broken_send(message: local_pb2.AgentDown) -> None:
                raise error()

            agent._stream.send_message = broken_send  # type: ignore[method-assign]
            with pytest.raises(GRPCError) as raised:
                await agent.complete("agent-1", "bot@hostA")
            assert raised.value.status is Status.UNAVAILABLE
            assert raised.value.message == "peerstest: register agent stream ended"


@pytest.mark.parametrize("ending", ["end", "refuse", "refuse_and_reset"])
async def test_an_ending_after_a_sent_event_carries_no_headers(
    ending: str,
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        channel = channel_factory(fake.socket_path)
        stub = local_grpc.LocalStub(channel)
        async with agent_stream(stub) as stream:
            await stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="bot", stable_id="id")
                )
            )
            agent = await fake.next_agent(timeout=5)
            protocol_stream = agent._stream._stream
            sent: list[list[tuple[str, str]]] = []
            h2_connection = protocol_stream._h2_connection
            original = h2_connection.send_headers

            def record(stream_id: int, headers: Any, **kwargs: Any) -> None:
                if stream_id == protocol_stream.id:
                    sent.append([(str(name), str(value)) for name, value in headers])
                original(stream_id, headers, **kwargs)

            h2_connection.send_headers = record  # type: ignore[assignment]

            await agent.complete("agent-1", "bot@hostA")
            event = await stream.recv_message()
            assert event is not None
            assert event.registration_complete.agent_id == "agent-1"

            if ending == "end":
                agent.end()
            elif ending == "refuse":
                agent.refuse(Status.PERMISSION_DENIED)
            else:
                agent.refuse_and_reset(Status.PERMISSION_DENIED)
            try:
                rest = await asyncio.wait_for(stream.recv_message(), 2)
            except (GRPCError, StreamTerminatedError):
                rest = None
            assert rest is None
            await asyncio.wait_for(agent.wait_done(), 5)

            endings = [
                headers
                for headers in sent
                if any(name == "grpc-status" for name, _ in headers)
            ]
            assert endings, "the ending carried no grpc-status"
            names = [name for name, _ in endings[-1]]
            assert ":status" not in names
            assert "content-type" not in names
            expected = (
                Status.UNAVAILABLE if ending == "end" else Status.PERMISSION_DENIED
            )
            assert ("grpc-status", str(expected.value)) in endings[-1]


async def test_refuse_without_a_detail_names_the_stream(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        channel = channel_factory(fake.socket_path)
        stub = local_grpc.LocalStub(channel)
        async with agent_stream(stub) as stream:
            await stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="bot", stable_id="id")
                )
            )
            agent = await fake.next_agent(timeout=5)
            agent.refuse(Status.PERMISSION_DENIED)
            with pytest.raises(GRPCError) as raised:
                await stream.recv_message()
            assert raised.value.status is Status.PERMISSION_DENIED
            assert raised.value.message == "peerstest: register agent stream refused"
            await asyncio.wait_for(agent.wait_done(), 5)


async def test_audit_answers_unimplemented_or_serves_events(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        channel = channel_factory(fake.socket_path)
        stub = local_grpc.LocalStub(channel)
        with pytest.raises(GRPCError) as raised:
            await stub.Audit(local_pb2.AuditRequest(limit=1))
        assert raised.value.status is Status.UNIMPLEMENTED
        assert raised.value.message == "peerstest: Audit not implemented"

    async def audit(
        request: local_pb2.AuditRequest,
        stream: grpclib.server.Stream[local_pb2.AuditRequest, local_pb2.AuditEvent],
    ) -> None:
        await stream.send_message(
            local_pb2.AuditEvent(
                event=local_pb2.AUDIT_EVENT_KIND_CONFIG_SET, actor="someone"
            )
        )

    async with FakeBroker(Handlers(audit=audit)) as fake:
        channel = channel_factory(fake.socket_path)
        stub = local_grpc.LocalStub(channel)
        stream = stub.Audit.open()
        await stream.__aenter__()
        try:
            await stream.send_message(local_pb2.AuditRequest(limit=1))
            event = await stream.recv_message()
            assert event is not None
            assert event.actor == "someone"
        finally:
            try:
                await stream.__aexit__(None, None, None)
            except Exception:
                pass


async def test_next_agent_returns_streams_in_arrival_order(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        channel = channel_factory(fake.socket_path)
        stub = local_grpc.LocalStub(channel)
        streams = []
        for name in ("one", "two"):
            stream = stub.RegisterAgent.open()
            await stream.__aenter__()
            streams.append(stream)
            await stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name=name, stable_id="id")
                )
            )
        first = await fake.next_agent(timeout=5)
        second = await fake.next_agent(timeout=5)
        assert first.first.registration.name == "one"
        assert second.first.registration.name == "two"
        for stream in streams:
            await asyncio.wait_for(stream.cancel(), 2)
            try:
                await stream.__aexit__(None, None, None)
            except Exception:
                pass


async def test_connection_ids_are_stable_and_monotonic(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        path = fake.socket_path

        async def two_streams(
            stub: local_grpc.LocalStub,
        ) -> tuple[object, object]:
            streams = []
            for name in ("a", "b"):
                stream = stub.RegisterAgent.open()
                await stream.__aenter__()
                streams.append(stream)
                await stream.send_message(
                    local_pb2.AgentUp(
                        registration=local_pb2.Registration(name=name, stable_id="id")
                    )
                )
            first = await fake.next_agent(timeout=5)
            second = await fake.next_agent(timeout=5)
            for stream in streams:
                await asyncio.wait_for(stream.cancel(), 2)
                try:
                    await stream.__aexit__(None, None, None)
                except Exception:
                    pass
            return first, second

        stub = local_grpc.LocalStub(channel_factory(path))
        first, second = await two_streams(stub)
        assert first.conn_id == second.conn_id  # type: ignore[attr-defined]
        await fake.restart()
        stub2 = local_grpc.LocalStub(channel_factory(path))
        later, _ = await two_streams(stub2)
        assert later.conn_id > first.conn_id  # type: ignore[attr-defined]


async def test_stop_tolerates_a_socket_file_already_gone() -> None:
    async with FakeBroker() as fake:
        os.unlink(fake.socket_path)
        await fake.stop()


async def test_stop_closes_the_listener_before_ending_streams(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        path = fake.socket_path
        channel = channel_factory(path)
        stub = local_grpc.LocalStub(channel)
        async with agent_stream(stub) as stream:
            await stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="bot", stable_id="id")
                )
            )
            agent = await fake.next_agent(timeout=5)
            stopper = asyncio.ensure_future(fake.stop())
            with pytest.raises((GRPCError, StreamTerminatedError)):
                await stream.recv_message()
            raw = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                with pytest.raises(OSError) as raised:
                    raw.connect(path)
                assert raised.value.errno in (errno.ECONNREFUSED, errno.ENOENT)
            finally:
                raw.close()
            await asyncio.wait_for(agent.wait_done(), 5)
            await stopper


async def test_file_transfer_calls_answer_unimplemented(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        with pytest.raises(GRPCError) as raised:
            await stub.GetFilePolicy(local_pb2.FilePolicyRequest(agent_id="a"))
        assert raised.value.status is Status.UNIMPLEMENTED
        assert raised.value.message == "peerstest: GetFilePolicy not implemented"

        with pytest.raises(GRPCError) as raised:
            await stub.ReportFileEvent(local_pb2.FileEventRequest(agent_id="a"))
        assert raised.value.status is Status.UNIMPLEMENTED
        assert raised.value.message == "peerstest: ReportFileEvent not implemented"

        with pytest.raises(GRPCError) as raised:
            await stub.ReportFileProgress(
                local_pb2.ReportFileProgressRequest(agent_id="a", offer_id="o")
            )
        assert raised.value.status is Status.UNIMPLEMENTED
        assert raised.value.message == "peerstest: ReportFileProgress not implemented"

        async with stub.Transfer.open() as stream:
            await stream.send_message(
                local_pb2.TransferUp(
                    open=local_pb2.TransferOpen(agent_id="a", offer_id="o")
                )
            )
            await stream.end()
            with pytest.raises(GRPCError) as raised:
                await stream.recv_message()
        assert raised.value.status is Status.UNIMPLEMENTED
        assert raised.value.message == "peerstest: Transfer not implemented"


async def test_transfer_splice_pairs_two_streams_and_copies_records(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker(Handlers(transfer=transfer_splice())) as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        async with stub.Transfer.open() as first, stub.Transfer.open() as second:
            await first.send_message(
                local_pb2.TransferUp(
                    open=local_pb2.TransferOpen(
                        agent_id="a", offer_id=CANONICAL_OFFER, peer_address="b"
                    )
                )
            )
            await second.send_message(
                local_pb2.TransferUp(
                    open=local_pb2.TransferOpen(
                        agent_id="b", offer_id=CANONICAL_OFFER, peer_address="a"
                    )
                )
            )
            opened_first = await asyncio.wait_for(first.recv_message(), 5)
            opened_second = await asyncio.wait_for(second.recv_message(), 5)
            assert opened_first is not None
            assert opened_second is not None
            assert opened_first.opened.path == local_pb2.TRANSFER_PATH_LOCAL
            assert opened_second.opened.path == local_pb2.TRANSFER_PATH_LOCAL

            await first.send_message(local_pb2.TransferUp(record=b"from-first"))
            copied = await asyncio.wait_for(second.recv_message(), 5)
            assert copied is not None
            assert copied.record == b"from-first"
            await second.send_message(local_pb2.TransferUp(record=b"from-second"))
            answer = await asyncio.wait_for(first.recv_message(), 5)
            assert answer is not None
            assert answer.record == b"from-second"
            await first.end()
            await second.end()


async def test_transfer_splice_waits_for_the_other_stream(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker(Handlers(transfer=transfer_splice())) as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        async with stub.Transfer.open() as first, stub.Transfer.open() as second:
            await first.send_message(
                local_pb2.TransferUp(
                    open=local_pb2.TransferOpen(agent_id="a", offer_id=CANONICAL_OFFER)
                )
            )
            waiting = asyncio.ensure_future(first.recv_message())
            _, pending = await asyncio.wait({waiting}, timeout=0.2)
            assert not waiting.done()
            assert pending == {waiting}

            await second.send_message(
                local_pb2.TransferUp(
                    open=local_pb2.TransferOpen(agent_id="b", offer_id=CANONICAL_OFFER)
                )
            )
            pinned = await asyncio.wait_for(waiting, 5)
            assert pinned is not None
            assert pinned.opened.path == local_pb2.TRANSFER_PATH_LOCAL
            paired = await asyncio.wait_for(second.recv_message(), 5)
            assert paired is not None
            assert paired.opened.path == local_pb2.TRANSFER_PATH_LOCAL
            await first.end()
            await second.end()


async def test_transfer_splice_ends_the_peer_with_connection_lost(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker(Handlers(transfer=transfer_splice())) as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        async with transfer_stream(stub) as first, transfer_stream(stub) as second:
            await first.send_message(
                local_pb2.TransferUp(
                    open=local_pb2.TransferOpen(agent_id="a", offer_id=CANONICAL_OFFER)
                )
            )
            await second.send_message(
                local_pb2.TransferUp(
                    open=local_pb2.TransferOpen(agent_id="b", offer_id=CANONICAL_OFFER)
                )
            )
            assert await asyncio.wait_for(first.recv_message(), 5) is not None
            assert await asyncio.wait_for(second.recv_message(), 5) is not None

            await first.end()
            assert await asyncio.wait_for(second.recv_message(), 5) is None
            await second.end()
            with pytest.raises(GRPCError) as raised:
                await second.recv_trailing_metadata()
            assert raised.value.status is Status.UNAVAILABLE
            assert await asyncio.wait_for(first.recv_message(), 5) is None
            await first.recv_trailing_metadata()


async def test_transfer_splice_ends_the_peer_when_a_stream_is_cancelled(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker(Handlers(transfer=transfer_splice())) as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        async with transfer_stream(stub) as first, transfer_stream(stub) as second:
            await first.send_message(
                local_pb2.TransferUp(
                    open=local_pb2.TransferOpen(agent_id="a", offer_id=CANONICAL_OFFER)
                )
            )
            await second.send_message(
                local_pb2.TransferUp(
                    open=local_pb2.TransferOpen(agent_id="b", offer_id=CANONICAL_OFFER)
                )
            )
            assert await asyncio.wait_for(first.recv_message(), 5) is not None
            assert await asyncio.wait_for(second.recv_message(), 5) is not None

            await first.cancel()
            assert await asyncio.wait_for(second.recv_message(), 5) is None
            await second.end()
            with pytest.raises(GRPCError) as raised:
                await second.recv_trailing_metadata()
            assert raised.value.status is Status.UNAVAILABLE


async def test_transfer_splice_drops_a_cancelled_waiting_stream(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    handler = transfer_splice()
    async with FakeBroker(Handlers(transfer=handler)) as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        async with transfer_stream(stub) as stale:
            await stale.send_message(
                local_pb2.TransferUp(
                    open=local_pb2.TransferOpen(
                        agent_id="stale", offer_id=CANONICAL_OFFER
                    )
                )
            )
            await wait_until(lambda: bool(handler.waiting.get(CANONICAL_OFFER)))
            await stale.cancel()
        await wait_until(lambda: not handler.waiting.get(CANONICAL_OFFER))

        async with transfer_stream(stub) as one, transfer_stream(stub) as two:
            await one.send_message(
                local_pb2.TransferUp(
                    open=local_pb2.TransferOpen(
                        agent_id="one", offer_id=CANONICAL_OFFER
                    )
                )
            )
            await two.send_message(
                local_pb2.TransferUp(
                    open=local_pb2.TransferOpen(
                        agent_id="two", offer_id=CANONICAL_OFFER
                    )
                )
            )
            opened_one = await asyncio.wait_for(one.recv_message(), 5)
            opened_two = await asyncio.wait_for(two.recv_message(), 5)
            assert opened_one is not None
            assert opened_two is not None
            assert opened_one.opened.path == local_pb2.TRANSFER_PATH_LOCAL
            assert opened_two.opened.path == local_pb2.TRANSFER_PATH_LOCAL


class _SpliceWire:
    """The raw stream attributes the splice writes its trailers on."""

    def __init__(self) -> None:
        self.headers: list[tuple[str, str]] | None = None

    async def send_headers(
        self, headers: list[tuple[str, str]], *, end_stream: bool = False
    ) -> None:
        self.headers = headers


class _SpliceStream:
    """A minimal Transfer stream for the splice handler's own failure paths."""

    def __init__(
        self, open_message: local_pb2.TransferUp, *, fail_send: bool = False
    ) -> None:
        self._incoming: asyncio.Queue[local_pb2.TransferUp] = asyncio.Queue()
        self._incoming.put_nowait(open_message)
        self.sent: list[local_pb2.TransferDown] = []
        self._stream = _SpliceWire()
        self._send_initial_metadata_done = False
        self._send_trailing_metadata_done = False
        self._fail_send = fail_send

    async def recv_message(self) -> local_pb2.TransferUp:
        return await self._incoming.get()

    async def send_message(self, message: local_pb2.TransferDown) -> None:
        if self._fail_send:
            raise RuntimeError("the stream is gone")
        self.sent.append(message)
        self._send_initial_metadata_done = True

    def __aiter__(self) -> _SpliceStream:
        return self

    async def __anext__(self) -> local_pb2.TransferUp:
        return await self.recv_message()

    @property
    def status(self) -> str | None:
        headers = self._stream.headers
        return None if headers is None else dict(headers).get("grpc-status")


def _splice_stream(agent_id: str, *, fail_send: bool = False) -> _SpliceStream:
    return _SpliceStream(
        local_pb2.TransferUp(
            open=local_pb2.TransferOpen(agent_id=agent_id, offer_id=CANONICAL_OFFER)
        ),
        fail_send=fail_send,
    )


def _run_splice(
    handler: Callable[
        [grpclib.server.Stream[local_pb2.TransferUp, local_pb2.TransferDown]],
        Awaitable[None],
    ],
    stream: _SpliceStream,
) -> asyncio.Future[None]:
    faked = cast(
        "grpclib.server.Stream[local_pb2.TransferUp, local_pb2.TransferDown]", stream
    )
    return asyncio.ensure_future(handler(faked))


async def test_splice_ends_the_waiter_when_the_pairing_side_fails_to_open() -> None:
    handler = transfer_splice()
    waiter = _splice_stream("a", fail_send=True)
    pairing = _splice_stream("b")
    waiter_task = _run_splice(handler, waiter)
    await asyncio.sleep(0)
    pairing_task = _run_splice(handler, pairing)

    await asyncio.wait_for(asyncio.gather(waiter_task, pairing_task), 5)
    assert waiter.status == str(Status.UNAVAILABLE.value)


async def test_splice_ends_the_pairing_side_when_the_waiter_is_cancelled() -> None:
    handler = transfer_splice()
    waiter = _splice_stream("a")
    pairing = _splice_stream("b")
    waiter_task = _run_splice(handler, waiter)
    await asyncio.sleep(0)
    pairing_task = _run_splice(handler, pairing)

    for _ in range(500):
        if waiter.sent:
            break
        await asyncio.sleep(0.01)
    assert waiter.sent

    waiter_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter_task
    await asyncio.wait_for(pairing_task, 5)
    assert pairing.status == str(Status.UNAVAILABLE.value)


def test_the_connection_lost_ending_depends_on_these_grpclib_internals() -> None:
    assert "self._stream = stream" in inspect.getsource(grpclib.server.Stream.__init__)
    assert hasattr(grpclib.server.Stream, "_send_initial_metadata_done")
    assert hasattr(grpclib.server.Stream, "_send_trailing_metadata_done")
    assert hasattr(grpclib.protocol.Stream, "send_headers")


def test_default_file_policy_matches_the_defaults() -> None:
    policy = default_file_policy()
    assert policy.receive_dir == ""
    assert policy.receive_quota_mib == 10240
    assert policy.min_free_mib == 1024
    assert ".git" in policy.no_write_dirs
    assert "site-packages" in policy.no_write_dirs
    assert "~/.ssh" in policy.never_send
    assert "/etc/ssh" in policy.never_send
    assert policy.offer_lifetime.seconds == 1800
    assert policy.resume_window.seconds == 300
    assert policy.stall_timeout.seconds == 120


async def test_file_policy_and_event_handlers_answer_and_are_recorded(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    policy = local_pb2.FilePolicy(receive_dir="/r", receive_quota_mib=1, min_free_mib=0)

    async def report(
        request: local_pb2.FileEventRequest,
    ) -> local_pb2.FileEventResponse:
        return local_pb2.FileEventResponse()

    handlers = Handlers(
        get_file_policy=file_policy_answer(policy), report_file_event=report
    )
    async with FakeBroker(handlers) as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        answer = await stub.GetFilePolicy(
            local_pb2.FilePolicyRequest(agent_id="a"), timeout=5
        )
        assert answer.receive_dir == "/r"
        await stub.ReportFileEvent(
            local_pb2.FileEventRequest(
                agent_id="a",
                kind=local_pb2.AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED,
                offer_id="o",
            ),
            timeout=5,
        )
        assert [call.method for call in fake.calls] == [
            "GetFilePolicy",
            "ReportFileEvent",
        ]
        assert fake.calls[0].timeout is not None
        assert isinstance(fake.calls[1].request, local_pb2.FileEventRequest)


async def test_report_file_progress_handler_answers_and_is_recorded(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async def progress(
        request: local_pb2.ReportFileProgressRequest,
    ) -> local_pb2.ReportFileProgressResponse:
        assert request.verified_offset == 65536
        return local_pb2.ReportFileProgressResponse()

    async with FakeBroker(Handlers(report_file_progress=progress)) as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        answer = await stub.ReportFileProgress(
            local_pb2.ReportFileProgressRequest(
                agent_id="a", offer_id="o", verified_offset=65536
            ),
            timeout=5,
        )
        assert isinstance(answer, local_pb2.ReportFileProgressResponse)
        assert [call.method for call in fake.calls] == ["ReportFileProgress"]
        request = fake.calls[0].request
        assert isinstance(request, local_pb2.ReportFileProgressRequest)
        assert request.agent_id == "a"
        assert request.offer_id == "o"


async def test_route_file_messages_delivers_a_file_message(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    handlers = Handlers()
    async with FakeBroker(handlers) as fake:
        handlers.send = route_file_messages(fake)
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        async with (
            agent_stream(stub) as sender_stream,
            agent_stream(stub) as target_stream,
        ):
            await sender_stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="alice", stable_id="a")
                )
            )
            sender = await fake.next_agent(timeout=5)
            await target_stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="bob", stable_id="b")
                )
            )
            target = await fake.next_agent(timeout=5)
            await sender.complete(
                "sender-id", "alice@hostA", unique_address="alice [1]@fpA"
            )
            await target.complete(
                "target-id", "bob@hostB", unique_address="bob [2]@fpB"
            )
            await sender_stream.recv_message()
            await target_stream.recv_message()

            message_id = "12345678-1234-4234-8234-123456789abc"
            await stub.Send(
                local_pb2.SendRequest(
                    agent_id="sender-id",
                    to_address="bob [2]@fpB",
                    file=local_pb2.FileMessage(
                        offer_id=CANONICAL_OFFER, offer=local_pb2.FileOffer()
                    ),
                    message_id=message_id,
                ),
                timeout=5,
            )
            down = await target_stream.recv_message()
            assert down is not None
            delivery = down.delivery
            assert delivery.file.offer_id == CANONICAL_OFFER
            assert delivery.message_id == message_id
            assert delivery.sender == "alice@hostA"
            assert delivery.sender_unique_address == "alice [1]@fpA"
            assert delivery.sender_allowed is True
            assert delivery.text == ""
            assert delivery.delivery_id == 1


async def test_route_file_messages_answers_a_text_send_and_an_unknown_target(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    handlers = Handlers()
    async with FakeBroker(handlers) as fake:
        handlers.send = route_file_messages(fake)
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        response = await stub.Send(
            local_pb2.SendRequest(agent_id="a", to_address="b", message="hi"),
            timeout=5,
        )
        assert isinstance(response, local_pb2.SendResponse)
        with pytest.raises(GRPCError) as raised:
            await stub.Send(
                local_pb2.SendRequest(
                    agent_id="a",
                    to_address="nobody",
                    file=local_pb2.FileMessage(
                        offer_id=CANONICAL_OFFER, offer=local_pb2.FileOffer()
                    ),
                ),
                timeout=5,
            )
        assert raised.value.status is Status.NOT_FOUND


async def test_complete_defaults_to_a_well_formed_unique_address(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        async with agent_stream(stub) as stream:
            await stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="bot", stable_id="b")
                )
            )
            conn = await fake.next_agent(timeout=5)
            await conn.complete("agent-1", "bot@hostA")
            digest = hashlib.sha256(b"bot@hostA").hexdigest()
            # The canonical form is "name [disambiguator]@fingerprint".
            assert conn.unique_address == "bot [0]@" + digest
            assert conn.sender_field == "bot@hostA#" + digest[:12]
            down = await asyncio.wait_for(stream.recv_message(), 5)
            assert down is not None
            assert down.registration_complete.agent_sender_field == conn.sender_field


async def test_complete_sends_an_explicit_sender_field(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        async with agent_stream(stub) as stream:
            await stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="bot", stable_id="b")
                )
            )
            conn = await fake.next_agent(timeout=5)
            await conn.complete(
                "agent-1", "bot@hostA", sender_field="bot@hostA#abcdef012345"
            )
            assert conn.sender_field == "bot@hostA#abcdef012345"
            down = await asyncio.wait_for(stream.recv_message(), 5)
            assert down is not None
            assert (
                down.registration_complete.agent_sender_field
                == "bot@hostA#abcdef012345"
            )


async def test_complete_omits_the_scan_interval_by_default(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        async with agent_stream(stub) as stream:
            await stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="bot", stable_id="b")
                )
            )
            conn = await fake.next_agent(timeout=5)
            assert conn.session_reports == []
            await conn.complete("agent-1", "bot@hostA")
            down = await asyncio.wait_for(stream.recv_message(), 5)
            assert down is not None
            assert not down.registration_complete.HasField("session_scan_interval")
            await conn.complete("agent-1", "bot@hostA", session_scan_interval=0.0)
            down = await asyncio.wait_for(stream.recv_message(), 5)
            assert down is not None
            assert not down.registration_complete.HasField("session_scan_interval")


@pytest.mark.parametrize(
    ("seconds", "expected"),
    [
        (30.0, (30, 0)),
        (1.5, (1, 500_000_000)),
        (-0.25, (0, -250_000_000)),
        (-2.5, (-2, -500_000_000)),
        (0.000_000_001, (0, 1)),
    ],
)
async def test_complete_sends_a_nonzero_scan_interval_exactly(
    channel_factory: Callable[[str], grpclib.client.Channel],
    seconds: float,
    expected: tuple[int, int],
) -> None:
    async with FakeBroker() as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        async with agent_stream(stub) as stream:
            await stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="bot", stable_id="b")
                )
            )
            conn = await fake.next_agent(timeout=5)
            await conn.complete("agent-1", "bot@hostA", session_scan_interval=seconds)
            down = await asyncio.wait_for(stream.recv_message(), 5)
            assert down is not None
            complete = down.registration_complete
            assert complete.HasField("session_scan_interval")
            duration = complete.session_scan_interval
            assert (duration.seconds, duration.nanos) == expected


async def test_session_reports_records_registration_and_session_report(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    memory = local_pb2.SessionValue(
        session_id="session-1",
        name="bot",
        topics=[local_pb2.SessionTopic(name="t1", is_public=True, description="d")],
        updated_at_ms=1500,
    )
    first_report = local_pb2.SessionReport(
        pid=123, started_at_ms=1000, session_id="session-1", memory=memory
    )
    later_report = local_pb2.SessionReport(
        pid=123,
        started_at_ms=1000,
        session_id="session-2",
        continued_from="session-1",
        memory=memory,
    )
    async with FakeBroker() as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        async with agent_stream(stub) as stream:
            await stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(
                        name="bot", stable_id="b", session=first_report
                    )
                )
            )
            conn = await fake.next_agent(timeout=5)
            assert conn.first.registration.session == first_report
            assert conn.session_reports == [first_report]
            await conn.complete("agent-1", "bot@hostA")
            assert await asyncio.wait_for(stream.recv_message(), 5) is not None
            await stream.send_message(local_pb2.AgentUp(session_report=later_report))
            await wait_until(lambda: len(conn.session_reports) == 2)
            assert conn.session_reports == [first_report, later_report]
            assert conn.session_reports[0].HasField("memory")
            assert conn.session_reports[0].memory == memory
            assert conn.session_reports[1].HasField("memory")
            assert conn.session_reports[1].memory == memory
            frame = await conn.recv(timeout=5)
            assert frame == local_pb2.AgentUp(session_report=later_report)
        assert conn.session_reports == [first_report, later_report]


async def test_session_value_sends_the_value_unchanged(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    value = local_pb2.SessionValue(
        session_id="session-1",
        name="bot",
        topics=[
            local_pb2.SessionTopic(name="t1", is_public=True, description="d"),
            local_pb2.SessionTopic(name="t2", is_public=False, description=""),
        ],
        updated_at_ms=2500,
    )
    async with FakeBroker() as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        async with agent_stream(stub) as stream:
            await stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="bot", stable_id="b")
                )
            )
            conn = await fake.next_agent(timeout=5)
            await conn.session_value(value)
            down = await asyncio.wait_for(stream.recv_message(), 5)
            assert down is not None
            assert down.HasField("session_value")
            assert down.session_value == value


async def test_changed_records_a_non_empty_sender_field(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    async with FakeBroker() as fake:
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        async with agent_stream(stub) as stream:
            await stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="bot", stable_id="b")
                )
            )
            conn = await fake.next_agent(timeout=5)
            await conn.complete(
                "agent-1", "bot@hostA", sender_field="bot@hostA#abcdef012345"
            )
            await asyncio.wait_for(stream.recv_message(), 5)
            await conn.changed(
                local_pb2.AgentChangedEvent(
                    agent_id="agent-1",
                    agent_sender_field="bot@hostA#111111111111",
                )
            )
            assert conn.sender_field == "bot@hostA#111111111111"
            changed = await asyncio.wait_for(stream.recv_message(), 5)
            assert changed is not None
            assert changed.agent_changed.agent_sender_field == "bot@hostA#111111111111"
            await conn.changed(local_pb2.AgentChangedEvent(agent_id="agent-1"))
            assert conn.sender_field == "bot@hostA#111111111111"


async def test_a_client_receives_the_default_sender_field() -> None:
    async with FakeBroker() as fake:
        async with Client(socket_path=fake.socket_path) as client:
            agent = await client.register(
                name="bot",
                stable_id="b",
                handler=lambda message: Outcome.ACCEPTED,
            )
            conn = await fake.next_agent(timeout=5)
            await conn.complete("agent-1", "bot@hostA")
            await agent.wait_registered(timeout=5)
            digest = hashlib.sha256(b"bot@hostA").hexdigest()
            assert agent.state.sender_field == "bot@hostA#" + digest[:12]


async def test_the_route_dedupes_and_refuses_the_wrong_side(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    handlers = Handlers()
    async with FakeBroker(handlers) as fake:
        handlers.send = route_file_messages(fake)
        stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
        async with (
            agent_stream(stub) as sender_stream,
            agent_stream(stub) as target_stream,
        ):
            await sender_stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="alice", stable_id="a")
                )
            )
            sender = await fake.next_agent(timeout=5)
            await target_stream.send_message(
                local_pb2.AgentUp(
                    registration=local_pb2.Registration(name="bob", stable_id="b")
                )
            )
            target = await fake.next_agent(timeout=5)
            await sender.complete(
                "a1", "alice@hostA", unique_address="alice [1]@" + "a" * 64
            )
            await target.complete(
                "b1", "bob@hostB", unique_address="bob [2]@" + "b" * 64
            )
            await sender_stream.recv_message()
            await target_stream.recv_message()

            message_id = "12345678-1234-4234-8234-123456789abc"
            request = local_pb2.SendRequest(
                agent_id="a1",
                to_address="bob@hostB",
                file=local_pb2.FileMessage(
                    offer_id=CANONICAL_OFFER, offer=local_pb2.FileOffer()
                ),
                message_id=message_id,
            )
            await stub.Send(request, timeout=5)
            first = await target_stream.recv_message()
            assert first is not None and first.delivery.file.offer_id == CANONICAL_OFFER
            assert target._delivery_counter == 1
            # A resend under the same message id answers the stored result and
            # delivers nothing again.
            await stub.Send(request, timeout=5)
            assert target._delivery_counter == 1
            # The same offer id under a different message id is refused.
            with pytest.raises(GRPCError) as raised:
                await stub.Send(
                    local_pb2.SendRequest(
                        agent_id="a1",
                        to_address="bob@hostB",
                        file=local_pb2.FileMessage(
                            offer_id=CANONICAL_OFFER, offer=local_pb2.FileOffer()
                        ),
                        message_id="22345678-1234-4234-8234-123456789abc",
                    ),
                    timeout=5,
                )
            assert raised.value.status is Status.INVALID_ARGUMENT
            # An accept from the wrong side is refused.
            with pytest.raises(GRPCError) as raised:
                await stub.Send(
                    local_pb2.SendRequest(
                        agent_id="a1",
                        to_address="bob@hostB",
                        file=local_pb2.FileMessage(
                            offer_id=CANONICAL_OFFER,
                            accept=local_pb2.FileAccept(token=b"t" * 32),
                        ),
                        message_id="32345678-1234-4234-8234-123456789abc",
                    ),
                    timeout=5,
                )
            assert raised.value.status is Status.INVALID_ARGUMENT


async def test_route_file_messages_handles_local_direct_copy(
    channel_factory: Callable[[str], grpclib.client.Channel],
) -> None:
    for keep in (False, True):
        handlers = Handlers()
        async with FakeBroker(handlers) as fake:
            handlers.send = route_file_messages(fake, keep_local_direct_copy=keep)
            stub = local_grpc.LocalStub(channel_factory(fake.socket_path))
            async with (
                agent_stream(stub) as sender_stream,
                agent_stream(stub) as receiver_stream,
            ):
                await sender_stream.send_message(
                    local_pb2.AgentUp(
                        registration=local_pb2.Registration(name="alice", stable_id="a")
                    )
                )
                sender = await fake.next_agent(timeout=5)
                await receiver_stream.send_message(
                    local_pb2.AgentUp(
                        registration=local_pb2.Registration(name="bob", stable_id="b")
                    )
                )
                receiver = await fake.next_agent(timeout=5)
                await sender.complete(
                    "sender-id", "alice@hostA", unique_address="alice [1]@" + "a" * 64
                )
                await receiver.complete(
                    "receiver-id", "bob@hostB", unique_address="bob [2]@" + "b" * 64
                )
                await sender_stream.recv_message()
                await receiver_stream.recv_message()

                await stub.Send(
                    local_pb2.SendRequest(
                        agent_id="sender-id",
                        to_address="bob@hostB",
                        file=local_pb2.FileMessage(
                            offer_id=CANONICAL_OFFER, offer=local_pb2.FileOffer()
                        ),
                        message_id="12345678-1234-4234-8234-123456789abc",
                    ),
                    timeout=5,
                )
                offered = await receiver_stream.recv_message()
                assert offered is not None
                await stub.Send(
                    local_pb2.SendRequest(
                        agent_id="receiver-id",
                        to_address="alice@hostA",
                        file=local_pb2.FileMessage(
                            offer_id=CANONICAL_OFFER,
                            accept=local_pb2.FileAccept(
                                token=b"t" * 32,
                                local_direct_copy=local_pb2.LocalDirectCopy(
                                    socket_path="/run/user/1000/peers-dc/s",
                                    token=b"d" * 32,
                                ),
                            ),
                        ),
                        message_id="22345678-1234-4234-8234-123456789abc",
                    ),
                    timeout=5,
                )
                accepted = await sender_stream.recv_message()
                assert accepted is not None
                accept = accepted.delivery.file.accept
                assert accept.HasField("local_direct_copy") is keep
                if keep:
                    assert accept.local_direct_copy.socket_path.endswith("/peers-dc/s")
                    assert accept.local_direct_copy.token == b"d" * 32
                result = local_pb2.FileMessage(
                    offer_id=CANONICAL_OFFER,
                    result=local_pb2.FileResult(
                        outcome="failed", reason="source_changed"
                    ),
                )
                request = local_pb2.SendRequest(
                    agent_id="receiver-id",
                    to_address="alice@hostA",
                    file=result,
                    message_id="32345678-1234-4234-8234-123456789abc",
                )
                if keep:
                    await stub.Send(request, timeout=5)
                    delivered = await sender_stream.recv_message()
                    assert delivered is not None
                    assert delivered.delivery.file.result.reason == "source_changed"
                else:
                    with pytest.raises(GRPCError) as raised:
                        await stub.Send(request, timeout=5)
                    assert raised.value.status is Status.INVALID_ARGUMENT


async def test_two_agents_complete_an_inline_transfer(
    tmp_path: Any,
) -> None:
    sender_events: list[FileEvent] = []
    receiver_events: list[FileEvent] = []
    policy = local_pb2.FilePolicy(
        receive_dir=str(tmp_path / "received"),
        receive_quota_mib=1024,
        min_free_mib=0,
        no_write_dirs=[],
        never_send=[],
        offer_lifetime=Duration(seconds=30),
        resume_window=Duration(seconds=5),
        stall_timeout=Duration(seconds=2),
    )

    async def report(
        request: local_pb2.FileEventRequest,
    ) -> local_pb2.FileEventResponse:
        return local_pb2.FileEventResponse()

    def accept(message: Message) -> Outcome:
        return Outcome.ACCEPTED

    handlers = Handlers(
        get_file_policy=file_policy_answer(policy), report_file_event=report
    )
    async with FakeBroker(handlers) as fake:
        handlers.send = route_file_messages(fake)
        async with (
            Client(socket_path=fake.socket_path) as sender_client,
            Client(socket_path=fake.socket_path) as receiver_client,
        ):
            sender = await sender_client.register(
                name="alice",
                stable_id="a",
                handler=accept,
                file_handler=lambda event: sender_events.append(event),
            )
            sender_conn = await fake.next_agent(timeout=5)
            await sender_conn.complete(
                "a1", "alice@hostA", unique_address="alice [1]@" + "a" * 64
            )
            receiver = await receiver_client.register(
                name="bob",
                stable_id="b",
                handler=accept,
                file_handler=lambda event: receiver_events.append(event),
            )
            receiver_conn = await fake.next_agent(timeout=5)
            await receiver_conn.complete(
                "b1", "bob@hostB", unique_address="bob [2]@" + "b" * 64
            )
            await sender.wait_registered(timeout=5)
            await receiver.wait_registered(timeout=5)

            path = tmp_path / "report.txt"
            path.write_bytes(b"hello")
            await sender.send_file("bob@hostB", str(path))
            await wait_until(
                lambda: any(
                    event.kind is FileEventKind.OFFERED for event in receiver_events
                )
            )
            offered = next(
                event
                for event in receiver_events
                if event.kind is FileEventKind.OFFERED
            )
            directory = await receiver.accept_file(offered.transfer.offer_id)
            assert directory == str(tmp_path / "received")
            await wait_until(
                lambda: (
                    any(
                        event.kind is FileEventKind.COMPLETED for event in sender_events
                    )
                    and any(
                        event.kind is FileEventKind.RECEIVED
                        for event in receiver_events
                    )
                )
            )
            assert sender.transfers().outgoing[0].state is TransferState.COMPLETED
            assert receiver.transfers().incoming[0].state is TransferState.COMPLETED


async def test_the_route_lets_the_sender_cancel_an_accepted_transfer(
    tmp_path: Any,
) -> None:
    receiver_events: list[FileEvent] = []
    policy = local_pb2.FilePolicy(
        receive_dir=str(tmp_path / "received"),
        receive_quota_mib=1024,
        min_free_mib=0,
        no_write_dirs=[],
        never_send=[],
        offer_lifetime=Duration(seconds=30),
        resume_window=Duration(seconds=5),
        stall_timeout=Duration(seconds=2),
    )

    async def report(
        request: local_pb2.FileEventRequest,
    ) -> local_pb2.FileEventResponse:
        return local_pb2.FileEventResponse()

    def accept(message: Message) -> Outcome:
        return Outcome.ACCEPTED

    handlers = Handlers(
        get_file_policy=file_policy_answer(policy), report_file_event=report
    )
    async with FakeBroker(handlers) as fake:
        route = route_file_messages(fake)

        async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
            # Drop the content so the transfer stays accepted and the sender
            # can cancel it; every other message follows the Broker's rules.
            if request.file.HasField("content"):
                return local_pb2.SendResponse()
            return await route(request)

        handlers.send = send
        async with (
            Client(socket_path=fake.socket_path) as sender_client,
            Client(socket_path=fake.socket_path) as receiver_client,
        ):
            sender = await sender_client.register(
                name="alice", stable_id="a", handler=accept
            )
            sender_conn = await fake.next_agent(timeout=5)
            await sender_conn.complete(
                "a1", "alice@hostA", unique_address="alice [1]@" + "a" * 64
            )
            receiver = await receiver_client.register(
                name="bob",
                stable_id="b",
                handler=accept,
                file_handler=lambda event: receiver_events.append(event),
            )
            receiver_conn = await fake.next_agent(timeout=5)
            await receiver_conn.complete(
                "b1", "bob@hostB", unique_address="bob [2]@" + "b" * 64
            )
            await sender.wait_registered(timeout=5)
            await receiver.wait_registered(timeout=5)

            path = tmp_path / "report.txt"
            path.write_bytes(b"hello")
            offer = await sender.send_file("bob@hostB", str(path))
            await wait_until(
                lambda: any(
                    event.kind is FileEventKind.OFFERED for event in receiver_events
                )
            )
            await receiver.accept_file(offer.offer_id)
            await wait_until(
                lambda: (
                    sender.transfers().outgoing[0].state
                    in (TransferState.ACCEPTED, TransferState.TRANSFERRING)
                )
            )
            await sender.cancel_transfer(offer.offer_id)
            await wait_until(
                lambda: (
                    receiver.transfers().incoming[0].state is TransferState.CANCELLED
                )
            )
            assert receiver.transfers().incoming[0].state is TransferState.CANCELLED


async def test_the_route_delivers_a_senders_cancel_before_accept(
    tmp_path: Any,
) -> None:
    policy = local_pb2.FilePolicy(
        receive_dir=str(tmp_path / "received"),
        receive_quota_mib=1024,
        min_free_mib=0,
        no_write_dirs=[],
        never_send=[],
        offer_lifetime=Duration(seconds=30),
        resume_window=Duration(seconds=5),
        stall_timeout=Duration(seconds=2),
    )

    async def report(
        request: local_pb2.FileEventRequest,
    ) -> local_pb2.FileEventResponse:
        return local_pb2.FileEventResponse()

    def accept(message: Message) -> Outcome:
        return Outcome.ACCEPTED

    handlers = Handlers(
        get_file_policy=file_policy_answer(policy), report_file_event=report
    )
    async with FakeBroker(handlers) as fake:
        handlers.send = route_file_messages(fake)
        async with (
            Client(socket_path=fake.socket_path) as sender_client,
            Client(socket_path=fake.socket_path) as receiver_client,
        ):
            sender = await sender_client.register(
                name="alice", stable_id="a", handler=accept
            )
            sender_conn = await fake.next_agent(timeout=5)
            await sender_conn.complete(
                "a1", "alice@hostA", unique_address="alice [1]@" + "a" * 64
            )
            receiver = await receiver_client.register(
                name="bob",
                stable_id="b",
                handler=accept,
                file_handler=lambda event: None,
            )
            receiver_conn = await fake.next_agent(timeout=5)
            await receiver_conn.complete(
                "b1", "bob@hostB", unique_address="bob [2]@" + "b" * 64
            )
            await sender.wait_registered(timeout=5)
            await receiver.wait_registered(timeout=5)

            path = tmp_path / "report.txt"
            path.write_bytes(b"hello")
            offer = await sender.send_file("bob@hostB", str(path))
            await wait_until(
                lambda: (
                    bool(receiver.transfers().incoming)
                    and receiver.transfers().incoming[0].state is TransferState.OFFERED
                )
            )
            # Cancel the pending offer before the receiver accepts.
            await sender.cancel_transfer(offer.offer_id)
            await wait_until(
                lambda: (
                    receiver.transfers().incoming[0].state is TransferState.CANCELLED
                )
            )
            assert receiver.transfers().incoming[0].state is TransferState.CANCELLED
