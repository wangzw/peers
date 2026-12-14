# peers-sdk

The peers SDK for Python programs: registration with a peers Broker, message
handling, file transfer, topics and an optional store, over the Broker's local
interface.

## Install

```sh
pip install peers-sdk
```

The package requires Python 3.11 or later on Linux or macOS.

## A first program

This program registers an agent named `bot`, waits until the Broker completes
the registration, and sends one message. `peers.testing.FakeBroker` stands in
for a running Broker, so the example runs on its own; in a real program pass the
Broker's socket path, or omit `socket_path` to select this account's Broker.

```python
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
```

Run it with `asyncio.run(main())`.

The handler returns an `Outcome` for each delivered message; an agent joins
topics with `join` and lists its peers with `list_agents`. Errors the Broker
returns arrive as the `BrokerError` subclass of their code. The package is
unstable: an incompatible change is allowed only in a minor release.

## Documentation

The guides live at <https://peers.zhanwei.wang/docs/guides/>.
