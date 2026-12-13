"""Tests of the fake Local server in peers.testing."""

import asyncio
import errno
import os
import shutil
import socket
import stat
import tempfile
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any

import grpclib.client
import grpclib.server
import pytest
from grpclib.client import Stream
from grpclib.const import Status
from grpclib.exceptions import GRPCError, StreamTerminatedError

from peers._localclient import PROTOCOL_VERSION
from peers._localpb import local_grpc, local_pb2
from peers.testing import (
    FakeBroker,
    Handlers,
    broker_refusal,
    socket_dir,
    unimplemented,
)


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
