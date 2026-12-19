"""Tests of the package's public API and its README example."""

from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import cast

import peers

EXPECTED = [
    "Agent",
    "AgentInfo",
    "AgentList",
    "AmbiguousError",
    "BrokerDegradedError",
    "BrokerError",
    "BrokerOfflineError",
    "BrokerUnavailableError",
    "BusyError",
    "Client",
    "Code",
    "ConnectionLostError",
    "DeliveryUnknownError",
    "Direction",
    "FileEvent",
    "FileEventKind",
    "FileHandler",
    "FileOffer",
    "Handler",
    "InboxUnwritableError",
    "InternalError",
    "InvalidArgumentError",
    "InvalidNameError",
    "Message",
    "NotFoundError",
    "NotRegisteredError",
    "NotVisibleError",
    "Outcome",
    "PairingRejectedError",
    "PeerUnreachableError",
    "PeersError",
    "PermissionDeniedError",
    "Phase",
    "PublicTopic",
    "QuotaExceededError",
    "Record",
    "RefusedError",
    "RelayFailedError",
    "SendResult",
    "SessionReport",
    "SessionValue",
    "State",
    "Status",
    "Store",
    "TooLargeError",
    "Topic",
    "TopicList",
    "Transfer",
    "TransferList",
    "TransferState",
    "UnavailablePhase",
    "UnspecifiedError",
    "VersionMismatchError",
    "__version__",
    "check_name",
]

EXAMPLE = """\
import asyncio

from peers import Client, Outcome
from peers.testing import FakeBroker, Handlers


async def answer_send(request: object) -> None:
    return None


async def main() -> None:
    async with FakeBroker(Handlers(send=answer_send)) as broker:
        async with Client(socket_path=broker.socket_path) as client:
            agent = await client.register(
                name="bot",
                stable_id="my-program",
                handler=lambda message: Outcome.ACCEPTED,
            )
            connection = await broker.next_agent()
            await connection.complete("agent-id", "bot@hostA")
            await agent.wait_registered(timeout=5)
            await agent.send("friend@hostB", "hello", timeout=30)
"""

README = Path(__file__).resolve().parents[1] / "README.md"


def test_all_is_exactly_the_contract() -> None:
    assert sorted(peers.__all__) == EXPECTED
    assert len(peers.__all__) == len(set(peers.__all__))


def test_each_name_is_the_one_its_module_defines() -> None:
    from peers import (
        _agent,
        _client,
        _delivery,
        _errors,
        _localclient,
        _names,
        _status,
        _types,
        _version,
    )

    assert peers.Client is _client.Client
    assert peers.Agent is _agent.Agent
    assert peers.Handler is _delivery.Handler
    assert peers.check_name is _names.check_name
    assert peers.InvalidNameError is _names.InvalidNameError
    assert peers.BrokerUnavailableError is _localclient.BrokerUnavailableError
    assert peers.UnavailablePhase is _localclient.UnavailablePhase
    assert peers.__version__ == _version.__version__
    for name in ("Outcome", "Phase", "Status", "Direction", "Code"):
        assert getattr(peers, name) is getattr(_status, name)
    for name in (
        "Topic",
        "Message",
        "State",
        "SendResult",
        "SessionReport",
        "SessionValue",
        "AgentInfo",
        "AgentList",
        "PublicTopic",
        "TopicList",
        "Record",
        "Store",
        "FileEventKind",
        "TransferState",
        "FileHandler",
        "FileOffer",
        "Transfer",
        "TransferList",
        "FileEvent",
    ):
        assert getattr(peers, name) is getattr(_types, name)
    for name in (
        "PeersError",
        "BrokerError",
        "UnspecifiedError",
        "InvalidArgumentError",
        "TooLargeError",
        "NotFoundError",
        "AmbiguousError",
        "NotVisibleError",
        "PeerUnreachableError",
        "InboxUnwritableError",
        "DeliveryUnknownError",
        "PairingRejectedError",
        "PermissionDeniedError",
        "NotRegisteredError",
        "VersionMismatchError",
        "QuotaExceededError",
        "InternalError",
        "BrokerOfflineError",
        "BrokerDegradedError",
        "RelayFailedError",
        "ConnectionLostError",
        "RefusedError",
        "BusyError",
    ):
        assert getattr(peers, name) is getattr(_errors, name)


def test_the_readme_carries_the_example() -> None:
    assert EXAMPLE in README.read_text(encoding="utf-8")


async def test_the_readme_example_runs() -> None:
    namespace: dict[str, object] = {}
    exec(EXAMPLE, namespace)
    main = cast(Callable[[], Awaitable[None]], namespace["main"])
    await main()
