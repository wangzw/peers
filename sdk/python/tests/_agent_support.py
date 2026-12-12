"""Helpers shared by the registration, topic and operation tests."""

from __future__ import annotations

from typing import Any, cast

from peers._client import Client
from peers._localpb import local_pb2
from peers._status import Outcome
from peers._types import Message
from peers.testing import FakeAgentConn, FakeBroker


def accept(message: Message) -> Outcome:
    return Outcome.ACCEPTED


async def start_agent(
    fake: FakeBroker, client: Client, **kwargs: Any
) -> tuple[Any, FakeAgentConn]:
    """Register one agent and complete it on the fake Broker."""
    params: dict[str, Any] = {
        "name": "bot",
        "stable_id": "id-1",
        "handler": accept,
    }
    params.update(kwargs)
    agent = await client.register(**params)
    conn = await fake.next_agent(timeout=5)
    await conn.complete(params.get("agent_id", "agent-1"), "bot@hostA")
    await agent.wait_registered(timeout=5)
    return agent, conn


def error_detail(code: int, message: str) -> local_pb2.ErrorDetail:
    return local_pb2.ErrorDetail(
        code=cast("local_pb2.ErrorCode", code), message=message
    )


async def next_up(conn: FakeAgentConn) -> local_pb2.AgentUp:
    """The next frame the agent sent, which the tests expect to exist."""
    up = await conn.recv(timeout=5)
    assert up is not None
    return up
