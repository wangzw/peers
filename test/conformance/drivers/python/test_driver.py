"""Tests for the conformance suite's Python driver.

The driver runs as a child process of this environment's interpreter against
``peers.testing.FakeBroker``, so it gets only what a program on the public API
gets. Nothing is installed under ``test/conformance``: the Makefile runs this
file with ``PYTHONDONTWRITEBYTECODE=1`` and no pytest cache.
"""

from __future__ import annotations

import ast
import asyncio
import hashlib
import importlib.util
import io
import json
import os
import stat
import sys
import tempfile
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest
from peers._localpb import local_pb2
from peers.testing import (
    FakeBroker,
    Handlers,
    broker_refusal,
    default_file_policy,
    file_policy_answer,
    socket_dir,
    transfer_splice,
)

DRIVER = Path(__file__).with_name("driver.py")

ACCEPTED = local_pb2.DELIVERY_OUTCOME_ACCEPTED
NOT_ACCEPTED = local_pb2.DELIVERY_OUTCOME_NOT_ACCEPTED
UNCERTAIN = local_pb2.DELIVERY_OUTCOME_UNCERTAIN


class Driver:
    """One running driver process and the events it wrote."""

    def __init__(self, process: asyncio.subprocess.Process) -> None:
        self.process = process
        self.events: list[dict[str, Any]] = []
        self.raw_events: list[str] = []
        self.seen_results: set[str] = set()
        self.stderr = ""

    async def write_raw(self, text: str) -> None:
        stdin = self.process.stdin
        assert stdin is not None
        stdin.write(text.encode("utf-8"))
        await stdin.drain()

    async def write(self, command: dict[str, Any]) -> None:
        await self.write_raw(json.dumps(command) + "\n")

    async def read_event(self, timeout: float = 5.0) -> dict[str, Any]:
        stdout = self.process.stdout
        assert stdout is not None
        async with asyncio.timeout(timeout):
            line = await stdout.readline()
        if not line:
            raise AssertionError(
                "the driver exited without writing another event; stderr: "
                + self.stderr
            )
        raw = line.decode("utf-8")
        event = json.loads(raw)
        assert isinstance(event, dict)
        self.events.append(event)
        self.raw_events.append(raw)
        return event

    async def command(self, command: dict[str, Any]) -> dict[str, Any]:
        await self.write(command)
        while True:
            event = await self.read_event()
            if event.get("event") == "fatal":
                raise AssertionError(f"the driver wrote a fatal event: {event}")
            if event.get("event") != "result":
                continue
            result_id = event.get("id")
            assert result_id == command["id"]
            assert result_id not in self.seen_results, (
                f"a second result answers command {result_id}"
            )
            self.seen_results.add(result_id)
            return event

    async def wait(self, timeout: float = 10.0) -> int:
        code = await asyncio.wait_for(self.process.wait(), timeout)
        stderr = self.process.stderr
        if stderr is not None:
            self.stderr = (await stderr.read()).decode("utf-8", "replace")
        return code

    async def stop(self) -> None:
        """End the driver, which has either exited or not."""
        if self.process.returncode is not None:
            return
        stdin = self.process.stdin
        if stdin is not None and not stdin.is_closing():
            stdin.close()
        try:
            await self.wait(5)
        except TimeoutError:
            self.process.kill()
            await self.wait(5)


async def start_driver(
    socket: str | None,
    *,
    forward: str | None = None,
    tmpdir: str | None = None,
    cwd: str | bytes | None = None,
) -> Driver:
    argv = [sys.executable, "-I", str(DRIVER)]
    if socket is not None:
        argv += ["--socket", socket]
    elif forward is not None:
        argv += ["--forward", forward]
    env = {"PATH": "/usr/local/bin:/usr/bin:/bin", "PYTHONDONTWRITEBYTECODE": "1"}
    if tmpdir is not None:
        env["TMPDIR"] = tmpdir
    process = await asyncio.create_subprocess_exec(
        *argv,
        cwd=cwd,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
    )
    return Driver(process)


async def send_ok(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
    return local_pb2.SendResponse()


async def join_ok(request: local_pb2.JoinTopicRequest) -> local_pb2.JoinTopicResponse:
    return local_pb2.JoinTopicResponse(topics=[request.name])


async def list_topics_ok(
    request: local_pb2.ListTopicsRequest,
) -> local_pb2.ListTopicsResponse:
    return local_pb2.ListTopicsResponse(joined_topics=[])


def handlers() -> Handlers:
    return Handlers(send=send_ok, join_topic=join_ok, list_topics=list_topics_ok)


async def event_with(
    driver: Driver, predicate: Callable[[dict[str, Any]], bool]
) -> dict[str, Any]:
    while True:
        event = await driver.read_event()
        if predicate(event):
            return event


async def register_and_wait(driver: Driver, broker: FakeBroker) -> None:
    """Register one agent and complete it through the fake Broker."""
    await driver.command(
        {
            "cmd": "register",
            "id": "register",
            "name": "worker",
            "stable_id": "worker-1",
            "handler": "accept",
        }
    )
    conn = await broker.next_agent(timeout=5)
    await conn.complete("agent-1", "worker@hostB#fp")
    await driver.command({"cmd": "wait_registered", "id": "wait", "timeout_ms": 5000})


async def read_document(path: Path) -> dict[str, Any]:
    text = await asyncio.to_thread(path.read_text, "utf-8")
    document = json.loads(text)
    assert isinstance(document, dict)
    return document


def test_driver_imports_only_stdlib_and_peers() -> None:
    tree = ast.parse(DRIVER.read_text(encoding="utf-8"))
    allowed = sys.stdlib_module_names | {"peers", "__future__"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name.split(".")[0] in allowed, alias.name
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0, "the driver uses no relative import"
            root = (node.module or "").split(".")[0]
            assert root in allowed, root


def test_register_state_send_and_handler_modes() -> None:
    asyncio.run(register_state_send_and_handler_modes())


async def register_state_send_and_handler_modes() -> None:
    async with FakeBroker(handlers()) as broker:
        driver = await start_driver(broker.socket_path)
        try:
            registered = await driver.command(
                {
                    "cmd": "register",
                    "id": "register",
                    "name": "alpha",
                    "stable_id": "alpha-1",
                    "handler": "accept",
                }
            )
            assert registered["ok"] is True
            conn = await broker.next_agent(timeout=5)
            assert conn.first.registration.name == "alpha"
            assert conn.first.registration.stable_id == "alpha-1"
            await conn.complete("agent-alpha", "alpha@hostB#fp")
            waited = await driver.command(
                {"cmd": "wait_registered", "id": "wait", "timeout_ms": 5000}
            )
            assert waited["ok"] is True

            state = await driver.command({"cmd": "state", "id": "state"})
            assert state["ok"] is True
            assert state["phase"] == "registered"
            assert state["address"] == "alpha@hostB#fp"

            sent = await driver.command(
                {
                    "cmd": "send",
                    "id": "send",
                    "to": "peer@hostB#fp",
                    "text": "hello",
                    "timeout_ms": 5000,
                }
            )
            assert sent["ok"] is True

            outcomes: dict[str, local_pb2.DeliveryOutcome] = {
                "accept": ACCEPTED,
                "refuse": NOT_ACCEPTED,
                "uncertain": UNCERTAIN,
                "raise": UNCERTAIN,
                "slow": ACCEPTED,
                "late": UNCERTAIN,
            }
            for index, (mode, want) in enumerate(outcomes.items()):
                await exchange(driver, broker, index, mode, want)

            await driver.command({"cmd": "exit", "id": "exit"})
            assert await driver.wait() == 0
        finally:
            await driver.stop()


def test_state_event_and_list_agents_sender_field() -> None:
    asyncio.run(state_event_and_list_agents_sender_field())


async def state_event_and_list_agents_sender_field() -> None:
    sender_field = "alpha@hostB#0123456789ab"
    unique_address = "alpha [333333]@ff"

    async def list_agents(
        request: local_pb2.ListAgentsRequest,
    ) -> local_pb2.ListAgentsResponse:
        return local_pb2.ListAgentsResponse(
            self_address="alpha@hostB#fp",
            self_unique_address=unique_address,
            self_sender_field=sender_field,
            agents=[],
        )

    async with FakeBroker(Handlers(list_agents=list_agents)) as broker:
        driver = await start_driver(broker.socket_path)
        try:
            await driver.command(
                {
                    "cmd": "register",
                    "id": "register",
                    "name": "alpha",
                    "stable_id": "alpha-1",
                    "handler": "accept",
                }
            )
            conn = await broker.next_agent(timeout=5)
            await conn.complete(
                "agent-alpha",
                "alpha@hostB#fp",
                unique_address=unique_address,
                sender_field=sender_field,
            )
            waited = await driver.command(
                {"cmd": "wait_registered", "id": "wait", "timeout_ms": 5000}
            )
            assert waited["ok"] is True

            state_event = await wait_for_event(
                driver,
                lambda event: (
                    event.get("event") == "state" and event.get("phase") == "registered"
                ),
            )
            assert state_event["sender_field"] == sender_field

            state = await driver.command({"cmd": "state", "id": "state"})
            assert state["ok"] is True
            assert state["sender_field"] == sender_field

            listing = await driver.command(
                {"cmd": "list_agents", "id": "list-agents", "timeout_ms": 5000}
            )
            assert listing["ok"] is True
            assert listing["self"] == "alpha@hostB#fp"
            assert listing["self_unique"] == unique_address
            assert listing["self_sender"] == sender_field

            await driver.command({"cmd": "exit", "id": "exit"})
            assert await driver.wait() == 0
        finally:
            await driver.stop()


async def exchange(
    driver: Driver,
    broker: FakeBroker,
    index: int,
    mode: str,
    want: local_pb2.DeliveryOutcome,
) -> None:
    key = "agent-" + mode
    name = "worker-" + mode
    await driver.command(
        {
            "cmd": "register",
            "id": f"register-{mode}",
            "agent": key,
            "name": name,
            "stable_id": f"{mode}-1",
            "handler": mode,
            "handler_ms": 100,
        }
    )
    conn = await broker.next_agent(timeout=5)
    await conn.complete(f"id-{mode}", f"{name}@hostB#fp")
    await driver.command(
        {
            "cmd": "wait_registered",
            "id": f"wait-{mode}",
            "agent": key,
            "timeout_ms": 5000,
        }
    )
    limit = 200 if mode == "late" else 5000
    await conn.deliver(
        local_pb2.Delivery(
            delivery_id=index + 1,
            message_id=f"message-{mode}",
            sender="sender@hostB#fp",
            text=f"hi-{mode}",
            time_limit_ms=limit,
        )
    )
    message = await event_with(driver, lambda event: event.get("event") == "message")
    assert message["agent"] == key
    assert message["message_id"] == f"message-{mode}"
    assert message["from"] == "sender@hostB#fp"
    assert message["text"] == f"hi-{mode}"
    assert message["handler"] == mode
    report = await conn.recv(timeout=5)
    assert report is not None
    assert report.WhichOneof("event") == "delivery_report"
    assert report.delivery_report.outcome == want, mode


def test_fatal_and_exit() -> None:
    asyncio.run(fatal_and_exit())


async def fatal_and_exit() -> None:
    async with FakeBroker() as broker:
        driver = await start_driver(broker.socket_path)
        try:
            await driver.write_raw("not json\n")
            fatal = await event_with(
                driver, lambda event: event.get("event") == "fatal"
            )
            assert fatal["error"]
            assert await driver.wait() == 2
        finally:
            await driver.stop()

        driver = await start_driver(broker.socket_path)
        try:
            result = await driver.command({"cmd": "exit", "id": "exit"})
            assert result["ok"] is True
            assert await driver.wait() == 0
        finally:
            await driver.stop()

        driver = await start_driver(broker.socket_path)
        try:
            stdin = driver.process.stdin
            assert stdin is not None
            stdin.close()
            assert await driver.wait() == 0
        finally:
            await driver.stop()


def test_file_store(tmp_path: Path) -> None:
    asyncio.run(file_store(tmp_path / "store.json"))


async def file_store(path: Path) -> None:
    async with FakeBroker(handlers()) as broker:
        driver = await start_driver(broker.socket_path)
        try:
            await driver.command(
                {
                    "cmd": "register",
                    "id": "register",
                    "name": "alpha",
                    "stable_id": "alpha-1",
                    "handler": "accept",
                    "store": "file",
                    "store_path": str(path),
                    "topics": ["kept"],
                }
            )
            conn = await broker.next_agent(timeout=5)
            await conn.complete("agent-alpha", "alpha@hostB#fp")
            waited = await driver.command(
                {"cmd": "wait_registered", "id": "wait", "timeout_ms": 5000}
            )
            assert waited["ok"] is True

            sent = await driver.command(
                {
                    "cmd": "send",
                    "id": "send",
                    "to": "peer@hostB#fp",
                    "text": "outgoing",
                    "timeout_ms": 5000,
                }
            )
            assert sent["ok"] is True
            document = await read_document(path)
            outgoing = [
                record
                for record in document["records"]
                if record["dir"] == "outgoing" and record["text"] == "outgoing"
            ]
            assert len(outgoing) == 1
            assert outgoing[0]["result"] == "sent"
            assert document["topics"] == [
                {"name": "kept", "public": False, "description": ""}
            ]

            await conn.deliver(
                local_pb2.Delivery(
                    delivery_id=1,
                    message_id="message-1",
                    sender="peer@hostB#fp",
                    text="incoming",
                    time_limit_ms=5000,
                )
            )
            report = await conn.recv(timeout=5)
            assert report is not None
            assert report.WhichOneof("event") == "delivery_report"
            document = await read_document(path)
            incoming = [
                record
                for record in document["records"]
                if record["dir"] == "incoming" and record["text"] == "incoming"
            ]
            assert len(incoming) == 1

            await driver.command({"cmd": "exit", "id": "exit"})
            assert await driver.wait() == 0
        finally:
            await driver.stop()


def test_failing_store_loads_topics_from_its_path(tmp_path: Path) -> None:
    asyncio.run(failing_store(tmp_path / "store.json"))


async def failing_store(path: Path) -> None:
    await asyncio.to_thread(
        path.write_text,
        json.dumps(
            {
                "topics": [{"name": "kept", "public": False, "description": ""}],
                "records": [],
            }
        ),
        "utf-8",
    )
    async with FakeBroker(handlers()) as broker:
        driver = await start_driver(broker.socket_path)
        try:
            await driver.command(
                {
                    "cmd": "register",
                    "id": "register",
                    "name": "alpha",
                    "stable_id": "alpha-1",
                    "handler": "accept",
                    "store": "failing",
                    "store_path": str(path),
                }
            )
            conn = await broker.next_agent(timeout=5)
            await conn.complete("agent-alpha", "alpha@hostB#fp")
            waited = await driver.command(
                {"cmd": "wait_registered", "id": "wait", "timeout_ms": 5000}
            )
            assert waited["ok"] is True
            # The restoring round joins the loaded topic after registration
            # completes, so wait for its call to reach the fake Broker.
            deadline = asyncio.get_running_loop().time() + 5
            while asyncio.get_running_loop().time() < deadline:
                joined = [
                    call.request.name
                    for call in broker.calls
                    if call.method == "JoinTopic"
                ]
                if "kept" in joined:
                    break
                await asyncio.sleep(0.01)
            else:
                raise AssertionError(
                    f"the store's topic was not joined from its document: {broker.calls}"
                )

            await driver.command({"cmd": "exit", "id": "exit"})
            assert await driver.wait() == 0
        finally:
            await driver.stop()


def test_send_ended_without_the_brokers_answer_has_no_sentinel() -> None:
    asyncio.run(send_ended_without_the_brokers_answer_has_no_sentinel())


async def send_ended_without_the_brokers_answer_has_no_sentinel() -> None:
    async def slow(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        await asyncio.sleep(1)
        return local_pb2.SendResponse()

    async with FakeBroker(Handlers(send=slow)) as broker:
        driver = await start_driver(broker.socket_path)
        try:
            await register_and_wait(driver, broker)
            result = await driver.command(
                {
                    "cmd": "send",
                    "id": "send",
                    "to": "boss@hostB#def",
                    "text": "hi",
                    "timeout_ms": 100,
                }
            )
            assert result["ok"] is False
            assert result["sentinel"] == ""
            assert result["error"].startswith(
                "the send ended without the Broker's answer"
            )
            await driver.command({"cmd": "exit", "id": "exit"})
            assert await driver.wait() == 0
        finally:
            await driver.stop()


def test_broker_delivery_unknown_keeps_its_code() -> None:
    asyncio.run(broker_delivery_unknown_keeps_its_code())


async def broker_delivery_unknown_keeps_its_code() -> None:
    async def refuse(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        raise broker_refusal(
            local_pb2.ERROR_CODE_DELIVERY_UNKNOWN,
            "the Broker could not confirm the message",
        )

    async with FakeBroker(Handlers(send=refuse)) as broker:
        driver = await start_driver(broker.socket_path)
        try:
            await register_and_wait(driver, broker)
            result = await driver.command(
                {
                    "cmd": "send",
                    "id": "send",
                    "to": "boss@hostB#def",
                    "text": "hi",
                    "timeout_ms": 5000,
                }
            )
            assert result["ok"] is False
            assert result["sentinel"] == "delivery_unknown"
            assert result["error"].startswith("delivery_unknown: ")
            await driver.command({"cmd": "exit", "id": "exit"})
            assert await driver.wait() == 0
        finally:
            await driver.stop()


def refusing_send(
    code: int,
) -> Callable[[local_pb2.SendRequest], Awaitable[local_pb2.SendResponse]]:
    async def refuse(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        raise broker_refusal(code, "the Broker refused the message")

    return refuse


def test_broker_error_codes_keep_their_names() -> None:
    asyncio.run(broker_error_codes_keep_their_names())


async def broker_error_codes_keep_their_names() -> None:
    for code, name in (
        (local_pb2.ERROR_CODE_CONNECTION_LOST, "connection_lost"),
        (local_pb2.ERROR_CODE_REFUSED, "refused"),
        (local_pb2.ERROR_CODE_BUSY, "busy"),
    ):
        async with FakeBroker(Handlers(send=refusing_send(code))) as broker:
            driver = await start_driver(broker.socket_path)
            try:
                await register_and_wait(driver, broker)
                result = await driver.command(
                    {
                        "cmd": "send",
                        "id": "send",
                        "to": "boss@hostB#def",
                        "text": "hi",
                        "timeout_ms": 5000,
                    }
                )
                assert result["ok"] is False
                assert result["sentinel"] == name, (code, result)
                assert result["error"].startswith(name + ": "), result
                await driver.command({"cmd": "exit", "id": "exit"})
                assert await driver.wait() == 0
            finally:
                await driver.stop()


def test_emitter_replaces_each_lone_surrogate_with_one_ufffd() -> None:
    spec = importlib.util.spec_from_file_location("conformance_driver", DRIVER)
    assert spec is not None and spec.loader is not None
    module: Any = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    lone = chr(0xDCFF) + chr(0xDCFE)
    replacement = chr(0xFFFD)
    stream = io.BytesIO()
    module.Emitter(stream).write({"path": f"a{lone}b", "text": "café 😀", "count": 3})
    line = stream.getvalue().decode("utf-8")
    assert line.endswith("\n")
    assert json.loads(line) == {
        "path": f"a{replacement * 2}b",
        "text": "café 😀",
        "count": 3,
    }
    assert line.count(replacement) == 2


@pytest.mark.skipif(
    sys.platform == "darwin",
    reason="macOS filesystems reject non-UTF-8 file names",
)
def test_non_utf8_working_directory(tmp_path: Path) -> None:
    asyncio.run(non_utf8_working_directory(tmp_path))


async def non_utf8_working_directory(tmp_path: Path) -> None:
    work = os.fsencode(tmp_path) + b"/dir-\xff-\xfe"
    os.mkdir(work)
    policy = default_file_policy()
    policy.min_free_mib = 0
    policy.ClearField("no_write_dirs")
    policy.ClearField("never_send")
    sends: list[local_pb2.SendRequest] = []

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        sends.append(request)
        return local_pb2.SendResponse()

    async def report(
        request: local_pb2.FileEventRequest,
    ) -> local_pb2.FileEventResponse:
        return local_pb2.FileEventResponse()

    handlers_ = Handlers(
        send=send,
        get_file_policy=file_policy_answer(policy),
        report_file_event=report,
        transfer=transfer_splice(),
    )
    sender_unique = f"sender [aaaaaa]@{'a' * 64}"
    async with FakeBroker(handlers_) as broker:
        driver = await start_driver(broker.socket_path, cwd=work)
        try:
            await driver.command(
                {
                    "cmd": "register",
                    "id": "register",
                    "name": "worker",
                    "stable_id": "worker-1",
                    "handler": "accept",
                    "file_handler": "record",
                }
            )
            conn = await broker.next_agent(timeout=5)
            await conn.complete("agent-1", "worker@hostA")
            awaited = await driver.command(
                {"cmd": "wait_registered", "id": "wait", "timeout_ms": 5000}
            )
            assert awaited["ok"] is True
            offer_id = "11111111-1111-4111-8111-111111111111"
            await deliver_offer(
                conn,
                1,
                "00000000-0000-4000-8000-000000000001",
                offer_id,
                sender_unique,
            )
            offered = await wait_for_event(
                driver,
                lambda event: (
                    event.get("event") == "file"
                    and event.get("kind") == "offered"
                    and event.get("offer_id") == offer_id
                ),
            )
            assert offered["notice"].count("�") == 2
            accepted = await driver.command(
                {
                    "cmd": "accept_file",
                    "id": "accept",
                    "offer_id": offer_id,
                    "timeout_ms": 5000,
                }
            )
            assert accepted["ok"] is True
            assert accepted["directory"].count("�") == 2
            accept_request = await wait_for_send(
                sends,
                lambda request: (
                    request.file.offer_id == offer_id
                    and request.file.WhichOneof("kind") == "accept"
                ),
                "accept",
            )
            content = b"hello"
            await conn.deliver(
                local_pb2.Delivery(
                    delivery_id=2,
                    message_id="00000000-0000-4000-8000-000000000002",
                    sender="sender@hostA",
                    text="",
                    time_limit_ms=30_000,
                    file=local_pb2.FileMessage(
                        offer_id=offer_id,
                        content=local_pb2.FileContent(
                            token=accept_request.file.accept.token,
                            raw=content,
                            name="report.txt",
                            media_type="text/plain",
                        ),
                    ),
                    sender_unique_address=sender_unique,
                    sender_allowed=True,
                )
            )
            received = await wait_for_event(
                driver,
                lambda event: (
                    event.get("event") == "file"
                    and event.get("kind") == "received"
                    and event.get("offer_id") == offer_id
                ),
            )
            assert received["local_path"].count("�") == 2
            assert received["local_path"] in received["notice"]
            await driver.command({"cmd": "exit", "id": "exit"})
            assert await driver.wait() == 0
        finally:
            await driver.stop()


async def wait_for_event(
    driver: Driver,
    predicate: Callable[[dict[str, Any]], bool],
    timeout: float = 10.0,
) -> dict[str, Any]:
    """An event matching predicate, among those already read or read later."""
    for event in driver.events:
        if predicate(event):
            return event
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        remaining = deadline - loop.time()
        if remaining <= 0:
            raise AssertionError(
                f"the expected event did not arrive within {timeout} s; events: "
                + json.dumps(driver.events)
            )
        event = await driver.read_event(timeout=remaining)
        if predicate(event):
            return event


async def wait_for_send(
    sends: list[local_pb2.SendRequest],
    predicate: Callable[[local_pb2.SendRequest], bool],
    what: str,
    timeout: float = 10.0,
) -> local_pb2.SendRequest:
    """One file message matching predicate as the fake Broker receives it."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        for request in sends:
            if request.HasField("file") and predicate(request):
                return request
        await asyncio.sleep(0.01)
    raise AssertionError(f"the fake Broker received no {what}")


def driver_offer(offer_id: str) -> local_pb2.FileMessage:
    content = b"hello"
    return local_pb2.FileMessage(
        offer_id=offer_id,
        offer=local_pb2.FileOffer(
            path="/tmp/driver-offer/report.txt",
            real_path="/tmp/driver-offer/report.txt",
            name="report.txt",
            path_type="file",
            size=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
            mode=0o600,
            owner=local_pb2.FileOwner(uid=os.geteuid()),
            modified="2026-12-14T00:00:00Z",
            delivery="inline",
            media_type="text/plain",
        ),
    )


async def deliver_offer(
    conn: Any,
    delivery_id: int,
    message_id: str,
    offer_id: str,
    sender_unique: str,
) -> None:
    await conn.deliver(
        local_pb2.Delivery(
            delivery_id=delivery_id,
            message_id=message_id,
            sender="sender@hostA",
            text="",
            time_limit_ms=30_000,
            file=driver_offer(offer_id),
            sender_unique_address=sender_unique,
            sender_allowed=True,
        )
    )


def test_file_commands(tmp_path: Path) -> None:
    asyncio.run(file_commands(tmp_path))


async def file_commands(tmp_path: Path) -> None:
    policy = default_file_policy()
    policy.receive_dir = str(tmp_path / "inbox")
    policy.min_free_mib = 0
    policy.ClearField("no_write_dirs")
    policy.ClearField("never_send")
    sends: list[local_pb2.SendRequest] = []

    async def send(request: local_pb2.SendRequest) -> local_pb2.SendResponse:
        sends.append(request)
        return local_pb2.SendResponse()

    async def report(
        request: local_pb2.FileEventRequest,
    ) -> local_pb2.FileEventResponse:
        return local_pb2.FileEventResponse()

    handlers_ = Handlers(
        send=send,
        get_file_policy=file_policy_answer(policy),
        report_file_event=report,
        transfer=transfer_splice(),
    )
    sender_unique = f"sender [aaaaaa]@{'a' * 64}"
    async with FakeBroker(handlers_) as broker:
        driver = await start_driver(broker.socket_path)
        try:
            await driver.command(
                {
                    "cmd": "register",
                    "id": "register",
                    "name": "worker",
                    "stable_id": "worker-1",
                    "handler": "accept",
                    "file_handler": "record",
                }
            )
            conn = await broker.next_agent(timeout=5)
            await conn.complete("agent-1", "worker@hostA")
            awaited = await driver.command(
                {"cmd": "wait_registered", "id": "wait", "timeout_ms": 5000}
            )
            assert awaited["ok"] is True

            content = b"hello file"
            source = tmp_path / "report.txt"
            source.write_bytes(content)
            source.chmod(0o600)
            sent = await driver.command(
                {
                    "cmd": "send_file",
                    "id": "send-file",
                    "to": "boss@hostB#def",
                    "path": str(source),
                    "note": "the note",
                    "timeout_ms": 10000,
                }
            )
            assert sent["ok"] is True
            assert sent["delivery"] == "inline"
            assert sent["size"] == len(content)
            assert sent["state"] == "hashing"
            offer_id = sent["offer_id"]
            assert offer_id != ""

            offer_sent = await wait_for_event(
                driver,
                lambda event: (
                    event.get("event") == "file"
                    and event.get("kind") == "offer_sent"
                    and event.get("offer_id") == offer_id
                ),
            )
            assert offer_sent["agent"] == "a"
            assert offer_sent["peer"] == "boss@hostB#def"
            assert offer_sent["name"] == "report.txt"
            assert offer_sent["sha256"] == hashlib.sha256(content).hexdigest()
            assert offer_sent["size"] == len(content)
            assert offer_sent["state"] == "offered"
            assert "file transfer: this agent's offer was sent;" in offer_sent["notice"]
            offer_request = await wait_for_send(
                sends,
                lambda request: request.file.offer_id == offer_id,
                "offer",
            )
            assert offer_request.to_address == "boss@hostB#def"
            offer = offer_request.file.offer
            assert offer.path == str(source)
            assert offer.name == "report.txt"
            assert offer.note == "the note"
            assert offer.delivery == "inline"
            assert offer.mode == 0o600
            assert offer.media_type == "text/plain"

            transfers = await driver.command({"cmd": "transfers", "id": "transfers"})
            assert transfers["ok"] is True
            assert transfers["incoming"] == []
            assert len(transfers["outgoing"]) == 1
            outgoing = transfers["outgoing"][0]
            assert outgoing == {
                "offer_id": offer_id,
                "peer": "boss@hostB#def",
                "name": "report.txt",
                "sha256": hashlib.sha256(content).hexdigest(),
                "size": len(content),
                "bytes": 0,
                "state": "offered",
                "reason": "",
                "local_path": "",
                "security_warning": False,
            }

            cancelled = await driver.command(
                {
                    "cmd": "cancel_transfer",
                    "id": "cancel",
                    "offer_id": offer_id,
                    "timeout_ms": 10000,
                }
            )
            assert cancelled["ok"] is True
            await wait_for_send(
                sends,
                lambda request: (
                    request.file.offer_id == offer_id
                    and request.file.WhichOneof("kind") == "result"
                    and request.file.result.outcome == "cancelled"
                ),
                "cancelled result",
            )
            cancelled_event = await wait_for_event(
                driver,
                lambda event: (
                    event.get("event") == "file"
                    and event.get("kind") == "cancelled"
                    and event.get("offer_id") == offer_id
                ),
            )
            assert cancelled_event["state"] == "cancelled"
            assert cancelled_event["reason"] == "cancelled"

            offer_id2 = "11111111-1111-4111-8111-111111111111"
            await deliver_offer(
                conn,
                1,
                "00000000-0000-4000-8000-000000000001",
                offer_id2,
                sender_unique,
            )
            offered = await wait_for_event(
                driver,
                lambda event: (
                    event.get("event") == "file"
                    and event.get("kind") == "offered"
                    and event.get("offer_id") == offer_id2
                ),
            )
            assert offered["agent"] == "a"
            assert offered["peer"] == sender_unique
            assert offered["name"] == "report.txt"
            assert offered["size"] == 5
            assert offered["state"] == "offered"
            assert "file transfer: the other agent offers a file;" in offered["notice"]
            assert "accept_file and decline_file" in offered["notice"]
            assert '"event":"offered"' in offered["notice"]

            accepted = await driver.command(
                {
                    "cmd": "accept_file",
                    "id": "accept",
                    "offer_id": offer_id2,
                    "timeout_ms": 10000,
                }
            )
            assert accepted["ok"] is True
            assert accepted["directory"] == str(tmp_path / "inbox")
            accept_request = await wait_for_send(
                sends,
                lambda request: (
                    request.file.offer_id == offer_id2
                    and request.file.WhichOneof("kind") == "accept"
                ),
                "accept",
            )
            assert len(accept_request.file.accept.token) == 32
            after_accept = await driver.command(
                {"cmd": "transfers", "id": "after-accept"}
            )
            incoming = [
                entry
                for entry in after_accept["incoming"]
                if entry["offer_id"] == offer_id2
            ]
            assert len(incoming) == 1
            assert incoming[0]["state"] == "accepted"

            offer_id3 = "22222222-2222-4222-8222-222222222222"
            await deliver_offer(
                conn,
                2,
                "00000000-0000-4000-8000-000000000002",
                offer_id3,
                sender_unique,
            )
            await wait_for_event(
                driver,
                lambda event: (
                    event.get("event") == "file"
                    and event.get("kind") == "offered"
                    and event.get("offer_id") == offer_id3
                ),
            )
            declined = await driver.command(
                {
                    "cmd": "decline_file",
                    "id": "decline",
                    "offer_id": offer_id3,
                    "note": "no thanks",
                    "timeout_ms": 10000,
                }
            )
            assert declined["ok"] is True
            decline_request = await wait_for_send(
                sends,
                lambda request: (
                    request.file.offer_id == offer_id3
                    and request.file.WhichOneof("kind") == "decline"
                ),
                "decline",
            )
            assert decline_request.file.decline.reason == "declined"
            assert decline_request.file.decline.note == "no thanks"
            after_decline = await driver.command(
                {"cmd": "transfers", "id": "after-decline"}
            )
            declined_entry = [
                entry
                for entry in after_decline["incoming"]
                if entry["offer_id"] == offer_id3
            ]
            assert len(declined_entry) == 1
            assert declined_entry[0]["state"] == "declined"
            assert declined_entry[0]["reason"] == "declined"

            raw = await driver.command(
                {
                    "cmd": "raw_transfer",
                    "id": "raw",
                    "offer_id": offer_id2,
                    "peer": "boss@hostB#def",
                    "path": str(source),
                    "plan": "honest",
                    "timeout_ms": 1000,
                }
            )
            assert raw["ok"] is False
            assert raw["sentinel"] == ""
            assert "Go" in raw["error"]

            await driver.command(
                {
                    "cmd": "register",
                    "id": "register-none",
                    "agent": "b",
                    "name": "nohandler",
                    "stable_id": "nohandler-1",
                    "handler": "accept",
                    "file_handler": "none",
                }
            )
            none_conn = await broker.next_agent(timeout=5)
            await none_conn.complete("agent-2", "nohandler@hostA")
            awaited = await driver.command(
                {
                    "cmd": "wait_registered",
                    "id": "wait-none",
                    "agent": "b",
                    "timeout_ms": 5000,
                }
            )
            assert awaited["ok"] is True
            offer_id4 = "44444444-4444-4444-8444-444444444444"
            await deliver_offer(
                none_conn,
                1,
                "00000000-0000-4000-8000-000000000003",
                offer_id4,
                sender_unique,
            )
            none_decline = await wait_for_send(
                sends,
                lambda request: (
                    request.file.offer_id == offer_id4
                    and request.file.WhichOneof("kind") == "decline"
                ),
                "not_supported decline",
            )
            assert none_decline.file.decline.reason == "not_supported"
            await asyncio.sleep(0.05)
            assert not any(
                event.get("event") == "file" and event.get("agent") == "b"
                for event in driver.events
            )

            await driver.command(
                {
                    "cmd": "register",
                    "id": "register-accept",
                    "agent": "c",
                    "name": "accepter",
                    "stable_id": "accepter-1",
                    "handler": "accept",
                    "file_handler": "accept",
                }
            )
            accept_conn = await broker.next_agent(timeout=5)
            await accept_conn.complete("agent-3", "accepter@hostA")
            awaited = await driver.command(
                {
                    "cmd": "wait_registered",
                    "id": "wait-accept",
                    "agent": "c",
                    "timeout_ms": 5000,
                }
            )
            assert awaited["ok"] is True
            offer_id5 = "55555555-5555-4555-8555-555555555555"
            await deliver_offer(
                accept_conn,
                1,
                "00000000-0000-4000-8000-000000000004",
                offer_id5,
                sender_unique,
            )
            offered_auto = await wait_for_event(
                driver,
                lambda event: (
                    event.get("event") == "file"
                    and event.get("agent") == "c"
                    and event.get("kind") == "offered"
                    and event.get("offer_id") == offer_id5
                ),
            )
            assert offered_auto["peer"] == sender_unique
            assert offered_auto["name"] == "report.txt"
            assert offered_auto["size"] == 5
            assert offered_auto["state"] == "offered"
            assert (
                "file transfer: the other agent offers a file;"
                in offered_auto["notice"]
            )
            accept_auto = await wait_for_send(
                sends,
                lambda request: (
                    request.file.offer_id == offer_id5
                    and request.file.WhichOneof("kind") == "accept"
                ),
                "automatic accept",
            )
            assert len(accept_auto.file.accept.token) == 32
            await driver.command({"cmd": "exit", "id": "exit"})
            assert await driver.wait() == 0
        finally:
            await driver.stop()


def session_object(
    *,
    pid: int = 4242,
    started_at_ms: int = 1_700_000_000_000,
    session_id: str = "session-1",
    continued_from: str = "",
) -> dict[str, Any]:
    """A line protocol session report object."""
    return {
        "pid": pid,
        "started_at_ms": started_at_ms,
        "session_id": session_id,
        "continued_from": continued_from,
    }


def forward_tmpdir() -> str:
    """A temporary directory short enough for a forwarder's fwd.sock path."""
    return socket_dir()


def remove_forward_dir(path: str) -> None:
    """Remove the socket files and then the directory one forwarder test used."""
    for name in os.listdir(path):
        os.unlink(os.path.join(path, name))
    os.rmdir(path)


def test_forward_and_cut_stream() -> None:
    asyncio.run(forward_and_cut_stream())


async def forward_and_cut_stream() -> None:
    tmpdir = forward_tmpdir()
    try:
        async with FakeBroker(handlers()) as broker:
            driver = await start_driver(None, forward=broker.socket_path, tmpdir=tmpdir)
            try:
                forward_path = os.path.join(tmpdir, "fwd.sock")
                assert len(os.fsencode(forward_path)) <= 103
                registered = await driver.command(
                    {
                        "cmd": "register",
                        "id": "register",
                        "name": "worker",
                        "stable_id": "worker-1",
                        "handler": "accept",
                        "session": session_object(session_id="S1", continued_from="S0"),
                    }
                )
                assert registered["ok"] is True
                conn = await broker.next_agent(timeout=5)
                report = conn.session_reports[0]
                assert report.pid == 4242
                assert report.started_at_ms == 1_700_000_000_000
                assert report.session_id == "S1"
                assert report.continued_from == "S0"
                assert list(report.default_topics) == []
                await conn.complete("agent-1", "worker@hostB#fp")
                waited = await driver.command(
                    {"cmd": "wait_registered", "id": "wait", "timeout_ms": 5000}
                )
                assert waited["ok"] is True
                assert stat.S_ISSOCK(os.stat(forward_path).st_mode)
                assert os.listdir(tmpdir) == ["fwd.sock"]

                cut = await driver.command(
                    {
                        "cmd": "cut_stream",
                        "id": "cut",
                        "session": session_object(session_id="S2"),
                    }
                )
                assert cut["ok"] is True
                while True:
                    frame = await conn.recv(timeout=5)
                    if frame is None:
                        break
                reconnected = await broker.next_agent(timeout=5)
                report = reconnected.session_reports[0]
                assert report.pid == 4242
                assert report.started_at_ms == 1_700_000_000_000
                assert report.session_id == "S2"
                assert report.continued_from == ""
                assert list(report.default_topics) == []
                await reconnected.complete("agent-1", "worker@hostB#fp")
                awaited = await driver.command(
                    {
                        "cmd": "wait_registered",
                        "id": "wait-again",
                        "timeout_ms": 5000,
                    }
                )
                assert awaited["ok"] is True
                await driver.command({"cmd": "exit", "id": "exit"})
                assert await driver.wait() == 0
            finally:
                await driver.stop()
    finally:
        remove_forward_dir(tmpdir)


def test_forward_socket_path_longer_than_103_bytes_fails() -> None:
    asyncio.run(forward_socket_path_too_long())


async def forward_socket_path_too_long() -> None:
    tmpdir = tempfile.gettempdir()
    while len(os.fsencode(os.path.join(tmpdir, "fwd.sock"))) <= 103:
        tmpdir = os.path.join(tmpdir, "a" * 32)
    driver = await start_driver(None, forward="/not/used.sock", tmpdir=tmpdir)
    try:
        fatal = await event_with(driver, lambda event: event.get("event") == "fatal")
        assert fatal["error"]
        assert await driver.wait() == 2
    finally:
        await driver.stop()


def test_cut_stream_without_forward_answers_an_error() -> None:
    asyncio.run(cut_stream_without_forward())


async def cut_stream_without_forward() -> None:
    async with FakeBroker(handlers()) as broker:
        driver = await start_driver(broker.socket_path)
        try:
            await register_and_wait(driver, broker)
            cut = await driver.command(
                {
                    "cmd": "cut_stream",
                    "id": "cut",
                    "session": session_object(session_id="S2"),
                }
            )
            assert cut["ok"] is False
            assert cut["sentinel"] == ""
            assert cut["error"]
            await driver.command({"cmd": "exit", "id": "exit"})
            assert await driver.wait() == 0
        finally:
            await driver.stop()


def test_cut_stream_for_unknown_agent_answers_no_agent() -> None:
    asyncio.run(cut_stream_for_unknown_agent())


async def cut_stream_for_unknown_agent() -> None:
    tmpdir = forward_tmpdir()
    try:
        async with FakeBroker(handlers()) as broker:
            driver = await start_driver(None, forward=broker.socket_path, tmpdir=tmpdir)
            try:
                await register_and_wait(driver, broker)
                cut = await driver.command(
                    {"cmd": "cut_stream", "id": "cut-missing", "agent": "missing"}
                )
                assert cut["ok"] is False
                assert cut["sentinel"] == ""
                assert cut["error"] == 'no agent "missing"'
                await driver.command({"cmd": "exit", "id": "exit"})
                assert await driver.wait() == 0
            finally:
                await driver.stop()
    finally:
        remove_forward_dir(tmpdir)


def test_report_session_replaces_and_refused_keeps() -> None:
    asyncio.run(report_session_replaces_and_refused_keeps())


async def report_session_replaces_and_refused_keeps() -> None:
    tmpdir = forward_tmpdir()
    try:
        async with FakeBroker(handlers()) as broker:
            driver = await start_driver(None, forward=broker.socket_path, tmpdir=tmpdir)
            try:
                registered = await driver.command(
                    {
                        "cmd": "register",
                        "id": "register",
                        "agent": "a",
                        "name": "worker",
                        "stable_id": "worker-1",
                        "handler": "accept",
                        "session": session_object(session_id="S1"),
                    }
                )
                assert registered["ok"] is True
                conn = await broker.next_agent(timeout=5)
                await conn.complete("agent-1", "worker@hostB#fp")
                waited = await driver.command(
                    {"cmd": "wait_registered", "id": "wait", "timeout_ms": 5000}
                )
                assert waited["ok"] is True

                reported = await driver.command(
                    {
                        "cmd": "report_session",
                        "id": "report",
                        "agent": "a",
                        "session": session_object(session_id="S2"),
                    }
                )
                assert reported["ok"] is True
                frame = await conn.recv(timeout=5)
                assert frame is not None
                assert frame.WhichOneof("event") == "session_report"
                assert frame.session_report.session_id == "S2"

                refused = await driver.command(
                    {
                        "cmd": "report_session",
                        "id": "report-refused",
                        "agent": "a",
                        "session": session_object(pid=4243, session_id="S3"),
                    }
                )
                assert refused["ok"] is False
                assert refused["sentinel"] == "invalid_argument"
                assert (
                    "every registration of this agent must report the same process"
                    in refused["error"]
                )

                cut = await driver.command({"cmd": "cut_stream", "id": "cut"})
                assert cut["ok"] is True
                while await conn.recv(timeout=5) is not None:
                    pass
                reconnected = await broker.next_agent(timeout=5)
                report = reconnected.session_reports[0]
                assert report.session_id == "S2"
                await reconnected.complete("agent-1", "worker@hostB#fp")
                awaited = await driver.command(
                    {"cmd": "wait_registered", "id": "wait-2", "timeout_ms": 5000}
                )
                assert awaited["ok"] is True
                await driver.command({"cmd": "exit", "id": "exit"})
                assert await driver.wait() == 0
            finally:
                await driver.stop()
    finally:
        remove_forward_dir(tmpdir)


def test_failed_register_keeps_registered_agent_session() -> None:
    asyncio.run(failed_register_keeps_registered_agent_session())


async def failed_register_keeps_registered_agent_session() -> None:
    tmpdir = forward_tmpdir()
    try:
        async with FakeBroker(handlers()) as broker:
            driver = await start_driver(None, forward=broker.socket_path, tmpdir=tmpdir)
            try:
                registered = await driver.command(
                    {
                        "cmd": "register",
                        "id": "register",
                        "agent": "a",
                        "name": "worker",
                        "stable_id": "worker-1",
                        "handler": "accept",
                        "session": session_object(session_id="S1"),
                    }
                )
                assert registered["ok"] is True
                conn = await broker.next_agent(timeout=5)
                await conn.complete("agent-1", "worker@hostB#fp")
                waited = await driver.command(
                    {"cmd": "wait_registered", "id": "wait", "timeout_ms": 5000}
                )
                assert waited["ok"] is True

                refused = await driver.command(
                    {
                        "cmd": "register",
                        "id": "register-refused",
                        "agent": "a",
                        "name": "worker",
                        "stable_id": "worker-2",
                        "handler": "accept",
                        "topics": ["t1"],
                        "session": session_object(session_id="S2"),
                    }
                )
                assert refused["ok"] is False
                assert refused["sentinel"] == "invalid_argument"
                assert (
                    "an agent registered with its session takes its topics from "
                    "the Broker; give it no topics to join" in refused["error"]
                )

                cut = await driver.command({"cmd": "cut_stream", "id": "cut"})
                assert cut["ok"] is True
                while await conn.recv(timeout=5) is not None:
                    pass
                reconnected = await broker.next_agent(timeout=5)
                report = reconnected.session_reports[0]
                assert report.session_id == "S1"
                await reconnected.complete("agent-1", "worker@hostB#fp")
                awaited = await driver.command(
                    {"cmd": "wait_registered", "id": "wait-2", "timeout_ms": 5000}
                )
                assert awaited["ok"] is True
                await driver.command({"cmd": "exit", "id": "exit"})
                assert await driver.wait() == 0
            finally:
                await driver.stop()
    finally:
        remove_forward_dir(tmpdir)


def test_register_session_memory_and_report_session() -> None:
    asyncio.run(register_session_memory_and_report_session())


async def register_session_memory_and_report_session() -> None:
    memory = {
        "session_id": "S1",
        "name": "worker",
        "topics": [
            {"name": "t1", "public": True, "description": "public topic"},
            {"name": "t2", "public": False, "description": ""},
        ],
        "updated_at_ms": 1_700_000_000_500,
    }
    async with FakeBroker(handlers()) as broker:
        driver = await start_driver(broker.socket_path)
        try:
            registered = await driver.command(
                {
                    "cmd": "register",
                    "id": "register",
                    "name": "worker",
                    "stable_id": "worker-1",
                    "handler": "accept",
                    "session": session_object(session_id="S1", continued_from="S0"),
                    "session_memory": memory,
                }
            )
            assert registered["ok"] is True
            conn = await broker.next_agent(timeout=5)
            report = conn.session_reports[0]
            assert report.pid == 4242
            assert report.started_at_ms == 1_700_000_000_000
            assert report.session_id == "S1"
            assert report.continued_from == "S0"
            assert list(report.default_topics) == []
            assert report.HasField("memory")
            assert report.memory.session_id == "S1"
            assert report.memory.name == "worker"
            assert report.memory.updated_at_ms == 1_700_000_000_500
            assert [
                (topic.name, topic.is_public, topic.description)
                for topic in report.memory.topics
            ] == [("t1", True, "public topic"), ("t2", False, "")]
            await conn.complete("agent-1", "worker@hostB#fp")
            waited = await driver.command(
                {"cmd": "wait_registered", "id": "wait", "timeout_ms": 5000}
            )
            assert waited["ok"] is True

            stored = await driver.command({"cmd": "session_memory", "id": "memory"})
            assert stored["ok"] is True
            assert stored["memory"] == memory

            reported = await driver.command(
                {
                    "cmd": "report_session",
                    "id": "report",
                    "session": session_object(session_id="S2", continued_from="S1"),
                }
            )
            assert reported["ok"] is True
            frame = await conn.recv(timeout=5)
            assert frame is not None
            assert frame.WhichOneof("event") == "session_report"
            update = frame.session_report
            assert update.pid == 4242
            assert update.started_at_ms == 1_700_000_000_000
            assert update.session_id == "S2"
            assert update.continued_from == "S1"
            assert update.HasField("memory")
            assert update.memory == report.memory
            assert len(conn.session_reports) == 2
            assert conn.session_reports[1] == update

            await driver.command({"cmd": "exit", "id": "exit"})
            assert await driver.wait() == 0
        finally:
            await driver.stop()


def test_register_session_refusals() -> None:
    asyncio.run(register_session_refusals())


async def register_session_refusals() -> None:
    async with FakeBroker(handlers()) as broker:
        driver = await start_driver(broker.socket_path)
        try:
            with_topics = await driver.command(
                {
                    "cmd": "register",
                    "id": "topics",
                    "agent": "a",
                    "name": "worker",
                    "stable_id": "worker-1",
                    "handler": "accept",
                    "topics": ["t1"],
                    "session": session_object(),
                }
            )
            assert with_topics["ok"] is False
            assert with_topics["sentinel"] == "invalid_argument"
            assert with_topics["error"] == (
                "invalid_argument: an agent registered with its session takes "
                "its topics from the Broker; give it no topics to join"
            )
            memory_only = await driver.command(
                {
                    "cmd": "register",
                    "id": "memory",
                    "agent": "b",
                    "name": "worker",
                    "stable_id": "worker-1",
                    "handler": "accept",
                    "session_memory": {
                        "session_id": "S1",
                        "name": "worker",
                        "topics": [],
                        "updated_at_ms": 1_700_000_000_500,
                    },
                }
            )
            assert memory_only["ok"] is False
            assert memory_only["sentinel"] == "invalid_argument"
            assert memory_only["error"] == (
                "invalid_argument: an agent registered without its session "
                "takes no session memory"
            )
            await driver.command({"cmd": "exit", "id": "exit"})
            assert await driver.wait() == 0
        finally:
            await driver.stop()


def test_session_memory_and_session_value_event() -> None:
    asyncio.run(session_memory_and_session_value_event())


async def session_memory_and_session_value_event() -> None:
    async with FakeBroker(handlers()) as broker:
        driver = await start_driver(broker.socket_path)
        try:
            registered = await driver.command(
                {
                    "cmd": "register",
                    "id": "register",
                    "name": "worker",
                    "stable_id": "worker-1",
                    "handler": "accept",
                    "session": session_object(session_id="S1"),
                }
            )
            assert registered["ok"] is True
            conn = await broker.next_agent(timeout=5)
            await conn.complete("agent-1", "worker@hostB#fp")
            waited = await driver.command(
                {"cmd": "wait_registered", "id": "wait", "timeout_ms": 5000}
            )
            assert waited["ok"] is True
            empty = await driver.command(
                {"cmd": "session_memory", "id": "memory-empty"}
            )
            assert empty["ok"] is True
            assert "memory" in empty
            assert empty["memory"] is None

            value = local_pb2.SessionValue(
                session_id="S1",
                name="worker",
                topics=[
                    local_pb2.SessionTopic(
                        name="t1", is_public=True, description="public topic"
                    ),
                    local_pb2.SessionTopic(name="t2", is_public=False, description=""),
                ],
                updated_at_ms=1_700_000_000_123,
            )
            await conn.session_value(value)
            event = await wait_for_event(
                driver, lambda event: event.get("event") == "session_value"
            )
            expected = {
                "session_id": "S1",
                "name": "worker",
                "topics": [
                    {"name": "t1", "public": True, "description": "public topic"},
                    {"name": "t2", "public": False, "description": ""},
                ],
                "updated_at_ms": 1_700_000_000_123,
            }
            assert event == {"event": "session_value", "agent": "a", **expected}
            membership = await wait_for_event(
                driver, lambda event: event.get("event") == "membership"
            )
            assert membership["agent"] == "a"
            assert membership["topics"] == ["t1", "t2"]

            stored = await driver.command({"cmd": "session_memory", "id": "memory"})
            assert stored["ok"] is True
            assert stored["memory"] == expected

            await conn.session_value(
                local_pb2.SessionValue(
                    session_id="S-empty",
                    name="worker",
                    topics=[],
                    updated_at_ms=1_700_000_000_124,
                )
            )
            empty_event = await wait_for_event(
                driver,
                lambda event: (
                    event.get("event") == "session_value"
                    and event.get("session_id") == "S-empty"
                ),
            )
            empty_expected = {
                "session_id": "S-empty",
                "name": "worker",
                "topics": [],
                "updated_at_ms": 1_700_000_000_124,
            }
            assert empty_event == {
                "event": "session_value",
                "agent": "a",
                **empty_expected,
            }
            empty_raw = next(
                raw
                for raw in driver.raw_events
                if json.loads(raw).get("event") == "session_value"
                and json.loads(raw).get("session_id") == "S-empty"
            )
            assert '"topics": []' in empty_raw
            empty_stored = await driver.command(
                {"cmd": "session_memory", "id": "memory-empty-value"}
            )
            assert empty_stored["ok"] is True
            assert empty_stored["memory"] == empty_expected
            await driver.command({"cmd": "exit", "id": "exit"})
            assert await driver.wait() == 0
        finally:
            await driver.stop()


def test_state_session_scan_interval() -> None:
    asyncio.run(state_session_scan_interval())


async def state_session_scan_interval() -> None:
    async with FakeBroker(handlers()) as broker:
        driver = await start_driver(broker.socket_path)
        try:
            await driver.command(
                {
                    "cmd": "register",
                    "id": "register-a",
                    "agent": "a",
                    "name": "alpha",
                    "stable_id": "alpha-1",
                    "handler": "accept",
                }
            )
            conn_a = await broker.next_agent(timeout=5)
            assert conn_a.first.registration.name == "alpha"
            await conn_a.complete(
                "agent-a", "alpha@hostB#fp", session_scan_interval=5.0
            )
            waited = await driver.command(
                {
                    "cmd": "wait_registered",
                    "id": "wait-a",
                    "agent": "a",
                    "timeout_ms": 5000,
                }
            )
            assert waited["ok"] is True
            event_a = await wait_for_event(
                driver,
                lambda event: (
                    event.get("event") == "state"
                    and event.get("agent") == "a"
                    and event.get("phase") == "registered"
                ),
            )
            assert event_a["session_scan_interval_ms"] == 5000
            state_a = await driver.command(
                {"cmd": "state", "id": "state-a", "agent": "a"}
            )
            assert state_a["ok"] is True
            assert (
                state_a["session_scan_interval_ms"]
                == event_a["session_scan_interval_ms"]
            )

            await driver.command(
                {
                    "cmd": "register",
                    "id": "register-b",
                    "agent": "b",
                    "name": "beta",
                    "stable_id": "beta-1",
                    "handler": "accept",
                }
            )
            conn_b = await broker.next_agent(timeout=5)
            assert conn_b.first.registration.name == "beta"
            await conn_b.complete("agent-b", "beta@hostB#fp")
            waited = await driver.command(
                {
                    "cmd": "wait_registered",
                    "id": "wait-b",
                    "agent": "b",
                    "timeout_ms": 5000,
                }
            )
            assert waited["ok"] is True
            event_b = await wait_for_event(
                driver,
                lambda event: (
                    event.get("event") == "state"
                    and event.get("agent") == "b"
                    and event.get("phase") == "registered"
                ),
            )
            assert event_b["session_scan_interval_ms"] == 0
            state_b = await driver.command(
                {"cmd": "state", "id": "state-b", "agent": "b"}
            )
            assert state_b["ok"] is True
            assert state_b["session_scan_interval_ms"] == 0
            assert (
                state_b["session_scan_interval_ms"]
                == event_b["session_scan_interval_ms"]
            )
            await driver.command({"cmd": "exit", "id": "exit"})
            assert await driver.wait() == 0
        finally:
            await driver.stop()


def test_load_failing_store(tmp_path: Path) -> None:
    asyncio.run(load_failing_store(tmp_path))


async def load_failing_store(tmp_path: Path) -> None:
    session_path = tmp_path / "session-store.json"
    plain_path = tmp_path / "plain-store.json"
    async with FakeBroker(handlers()) as broker:
        driver = await start_driver(broker.socket_path)
        try:
            registered = await driver.command(
                {
                    "cmd": "register",
                    "id": "register-session",
                    "agent": "a",
                    "name": "worker",
                    "stable_id": "worker-1",
                    "handler": "accept",
                    "store": "load_failing",
                    "store_path": str(session_path),
                    "session": session_object(session_id="S1"),
                }
            )
            assert registered["ok"] is True
            document = await read_document(session_path)
            assert document["topic_calls"] == 0
            conn = await broker.next_agent(timeout=5)
            await conn.complete("agent-1", "worker@hostB#fp")
            waited = await driver.command(
                {
                    "cmd": "wait_registered",
                    "id": "wait-session",
                    "timeout_ms": 5000,
                }
            )
            assert waited["ok"] is True
            sent = await driver.command(
                {
                    "cmd": "send",
                    "id": "send",
                    "to": "peer@hostB#fp",
                    "text": "outgoing",
                    "timeout_ms": 5000,
                }
            )
            assert sent["ok"] is True
            document = await read_document(session_path)
            assert document["topic_calls"] == 0
            records = document["records"]
            assert any(
                record["dir"] == "outgoing" and record["text"] == "outgoing"
                for record in records
            )

            refused = await driver.command(
                {
                    "cmd": "register",
                    "id": "register-plain",
                    "agent": "b",
                    "name": "plain",
                    "stable_id": "plain-1",
                    "handler": "accept",
                    "store": "load_failing",
                    "store_path": str(plain_path),
                }
            )
            assert refused["ok"] is False
            assert refused["sentinel"] == ""
            assert "load_failing" in refused["error"]
            plain_document = await read_document(plain_path)
            assert plain_document["topic_calls"] == 1
            await driver.command({"cmd": "exit", "id": "exit"})
            assert await driver.wait() == 0
        finally:
            await driver.stop()
