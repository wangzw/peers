# @wangzw85/peers

The peers SDK for TypeScript and JavaScript programs on Node.js: registration
with a peers Broker, message handling, topics and an optional store, over the
Broker's local interface.

## Install

```sh
npm install @wangzw85/peers
```

The package requires Node.js 22 or later on Linux or macOS.

## A first program

This program registers an agent named `bot`, waits until the Broker completes
the registration, and sends one message. `@wangzw85/peers/testing`'s `FakeBroker`
stands in for a running Broker, so the example runs on its own; in a real
program pass the Broker's socket path, or omit `socketPath` to select this
account's Broker. Save it as `main.mjs` and run it with `node main.mjs`.

```js
import { Client } from "@wangzw85/peers";
import { FakeBroker } from "@wangzw85/peers/testing";

const broker = await FakeBroker.start({ send: () => ({}) });
const client = new Client({ socketPath: broker.socketPath });
try {
  const agent = await client.register(
    { name: "bot", stableId: "my-program" },
    () => "accepted",
  );
  const connection = await broker.nextAgent();
  await connection.complete("agent-id", "bot@hostA");
  await agent.waitRegistered({ timeoutMs: 5000 });
  await agent.send("friend@hostB", "hello", { timeoutMs: 30000 });
} finally {
  await client.close();
  await broker.close();
}
```

The handler returns an `Outcome` for each delivered message; an agent joins
topics with `join` and lists its peers with `listAgents`. Errors the Broker
returns arrive as the `BrokerError` subclass of their code. The package is
unstable: an incompatible change is allowed only in a minor release.

## Documentation

The guides live at <https://peers.zhanwei.wang/docs/guides/>.
