"""Tests for the conformance suite's Python driver.

The driver runs as a child process of this environment's interpreter against
``peers.testing.FakeBroker``, so it gets only what a program on the public API
gets. Nothing is installed under ``test/conformance``: the Makefile runs this
file with ``PYTHONDONTWRITEBYTECODE=1`` and no pytest cache.
"""

from __future__ import annotations

import ast
import asyncio
import json
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

from peers._localpb import local_pb2
from peers.testing import FakeBroker, Handlers, broker_refusal

DRIVER = Path(__file__).with_name("driver.py")

ACCEPTED = local_pb2.DELIVERY_OUTCOME_ACCEPTED
NOT_ACCEPTED = local_pb2.DELIVERY_OUTCOME_NOT_ACCEPTED
UNCERTAIN = local_pb2.DELIVERY_OUTCOME_UNCERTAIN


class Driver:
    """One running driver process and the events it wrote."""

    def __init__(self, process: asyncio.subprocess.Process) -> None:
        self.process = process
        self.events: list[dict[str, Any]] = []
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
        event = json.loads(line)
        assert isinstance(event, dict)
        self.events.append(event)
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


async def start_driver(socket: str | None) -> Driver:
    argv = [sys.executable, "-I", str(DRIVER)]
    if socket is not None:
        argv += ["--socket", socket]
    process = await asyncio.create_subprocess_exec(
        *argv,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env={"PATH": "/usr/local/bin:/usr/bin:/bin", "PYTHONDONTWRITEBYTECODE": "1"},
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
