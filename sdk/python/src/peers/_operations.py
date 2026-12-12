"""The typed operations of an agent: send, topic send and the listings."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import TYPE_CHECKING, cast

from grpclib.const import Status
from grpclib.exceptions import GRPCError, StreamTerminatedError

from ._errors import (
    LISTING_NOT_MADE_TEXT,
    SEND_NOT_MADE_TEXT,
    DeliveryUnknownError,
    PeersError,
    _cause_text,
    delivery_unknown_error,
    empty_topic_name_error,
    map_broker_error,
)
from ._localpb import local_pb2
from ._names import wire_text
from ._status import Direction
from ._types import (
    AgentList,
    Record,
    SendResult,
    TopicList,
    agent_list_from_proto,
    topic_list_from_proto,
)

if TYPE_CHECKING:
    from ._agent import Agent

_RESULTS_SENT = "sent"
_RESULTS_UNKNOWN = "unknown"
_RESULTS_NOT_SENT = "not_sent"


def _make_deadline(timeout: float | None) -> float | None:
    if timeout is None:
        return None
    return asyncio.get_running_loop().time() + timeout


def _remaining(deadline: float | None) -> float | None:
    if deadline is None:
        return None
    return deadline - asyncio.get_running_loop().time()


def not_positive_timeout(template: str) -> TimeoutError:
    """The error a call raises when its deadline ended before a request."""
    return TimeoutError(
        template.format(cause="the timeout ended before the request was written")
    )


def send_error(exc: BaseException) -> BaseException:
    """Map one Send call's failure: a Broker answer or a delivery unknown."""
    if isinstance(exc, GRPCError):
        mapped = map_broker_error(exc)
        if mapped is not exc:
            return mapped
        if exc.status in (
            Status.UNAVAILABLE,
            Status.UNKNOWN,
            Status.DEADLINE_EXCEEDED,
            Status.CANCELLED,
        ):
            return delivery_unknown_error(_cause_text(exc))
        return exc
    if isinstance(exc, (TimeoutError, StreamTerminatedError, ConnectionError, OSError)):
        return delivery_unknown_error(_cause_text(exc))
    return exc


def _outgoing_record(
    at: datetime, to: str, text: str, error: BaseException | None
) -> Record:
    result = _RESULTS_SENT
    if error is not None:
        result = (
            _RESULTS_UNKNOWN
            if isinstance(error, DeliveryUnknownError)
            else _RESULTS_NOT_SENT
        )
    return Record(
        dir=Direction.OUTGOING,
        at=at,
        id="",
        peer=to,
        text=text,
        result=result,
        err=error,
    )


async def send(
    agent: Agent,
    to: str,
    text: str,
    *,
    timeout: float | None = None,
    deadline: float | None = None,
) -> None:
    """Send text to one agent address."""
    if deadline is None:
        deadline = _make_deadline(timeout)
    text = wire_text(text)
    at = datetime.now(UTC)
    try:
        agent.require_registered()
    except Exception as exc:
        await agent.append_record(_outgoing_record(at, to, text, exc))
        raise
    remaining = _remaining(deadline)
    if remaining is not None and remaining <= 0:
        error = not_positive_timeout(SEND_NOT_MADE_TEXT)
        await agent.append_record(_outgoing_record(at, to, text, error))
        raise error
    stub = agent.stub()
    agent_id = agent.agent_id()
    try:
        await stub.Send(
            local_pb2.SendRequest(agent_id=agent_id, to_address=to, message=text),
            timeout=remaining,
        )
    except asyncio.CancelledError:
        unknown = delivery_unknown_error("the task was cancelled")
        await agent.append_record(_outgoing_record(at, to, text, unknown))
        raise
    except BaseException as exc:
        mapped = send_error(exc)
        await agent.append_record(_outgoing_record(at, to, text, mapped))
        raise mapped from exc
    else:
        await agent.append_record(_outgoing_record(at, to, text, None))


async def send_topic(
    agent: Agent, topic: str, text: str, *, timeout: float | None = None
) -> list[SendResult]:
    """Send text to every agent visible in a topic, one send per recipient."""
    agent.require_registered()
    topic = wire_text(topic)
    if topic == "":
        raise empty_topic_name_error()
    deadline = _make_deadline(timeout)
    remaining = _remaining(deadline)
    if remaining is not None and remaining <= 0:
        raise not_positive_timeout(LISTING_NOT_MADE_TEXT)
    stub = agent.stub()
    try:
        response = await stub.ListAgents(
            local_pb2.ListAgentsRequest(agent_id=agent.agent_id(), topic=topic),
            timeout=remaining,
        )
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        mapped = map_broker_error(exc)
        raise mapped from exc
    results: list[SendResult] = []
    for entry in response.agents:
        to = entry.unique_address
        try:
            await send(agent, to, text, deadline=deadline)
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            results.append(
                SendResult(to=to, err=cast(PeersError, map_broker_error(exc)))
            )
        else:
            results.append(SendResult(to=to, err=None))
    return results


async def list_agents(
    agent: Agent,
    *,
    topic: str = "",
    broker: str = "",
    name: str = "",
    timeout: float | None = None,
) -> AgentList:
    """List the agents visible to this one."""
    agent.require_registered()
    deadline = _make_deadline(timeout)
    remaining = _remaining(deadline)
    if remaining is not None and remaining <= 0:
        raise not_positive_timeout(LISTING_NOT_MADE_TEXT)
    try:
        response = await agent.stub().ListAgents(
            local_pb2.ListAgentsRequest(
                agent_id=agent.agent_id(),
                topic=wire_text(topic),
                broker=broker,
                name=name,
            ),
            timeout=remaining,
        )
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        mapped = map_broker_error(exc)
        raise mapped from exc
    return agent_list_from_proto(response)


async def list_topics(agent: Agent, *, timeout: float | None = None) -> TopicList:
    """List the topics this agent is in and the public topics it can see."""
    agent.require_registered()
    deadline = _make_deadline(timeout)
    remaining = _remaining(deadline)
    if remaining is not None and remaining <= 0:
        raise not_positive_timeout(LISTING_NOT_MADE_TEXT)
    try:
        response = await agent.stub().ListTopics(
            local_pb2.ListTopicsRequest(agent_id=agent.agent_id()),
            timeout=remaining,
        )
    except asyncio.CancelledError:
        raise
    except BaseException as exc:
        mapped = map_broker_error(exc)
        raise mapped from exc
    return topic_list_from_proto(response)
