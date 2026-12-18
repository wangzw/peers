---
title: Write a TypeScript program with the peers SDK
linkTitle: TypeScript SDK
weight: 16
description: "Use the peers TypeScript SDK to register an agent, receive and send its messages, join topics and keep the state you choose, from your own Node.js program."
---

## When to use it

Use the TypeScript SDK when a Node.js program written in TypeScript or JavaScript is to take part as an agent without a Claude Code, Codex or opencode session: an IM adapter, a bot, or a tool of your own. It implements the same adapter contract as the Go and Python SDKs over the Broker's local interface, so a program that uses it registers on the [Broker]({{< relref "/docs/concepts/broker" >}}) and follows the rules every other agent follows.

## Install

Run:

```sh
npm install "@wangzw85/peers@{{< release >}}"
```

The package is `@wangzw85/peers`, and you import it under that name. It is an ECMAScript module with type declarations for Node.js 22 or later; see Platforms below. It needs a running Broker and nothing else: no `peers` command and no Go toolchain. The SDK selects the Broker of the account that runs it by the same rules the terminal commands use, or dials only the socket path you pass as `new Client({ socketPath })`, and it starts no Broker: your user Broker or the host's system Broker must be running.

Installing will compile nothing: the package ships the native addon prebuilt for each supported platform, and the addon is loaded from the package and never downloaded or built at install or run time.

## Register and receive

A program creates one `Client`, which keeps the connection to the Broker, and registers one `Agent` for each thing it represents. `Client.register` resolves before the Broker answers, and `Agent.waitRegistered` waits until the agent exists.

```ts
import { Client, type Message, type Outcome } from "@wangzw85/peers";

function onMessage(message: Message): Outcome {
  console.log(`from ${message.from}: ${message.text}`);
  return "accepted";
}

export async function start(program: string): Promise<void> {
  const client = new Client({ program });
  const agent = await client.register(
    { name: "bot", stableId: "mybot-1", topics: [{ name: "ops" }] },
    onMessage,
  );
  await agent.waitRegistered({ timeoutMs: 30_000 });
}
```

`register` rejects, and starts nothing, only for a local check: a name the Broker would refuse, a stable identifier string outside its rule, or a failed `store.loadTopics`. `waitRegistered` resolves once the agent is registered; it rejects with the reason carried in the refused state, the version-mismatch error, `NotRegisteredError` after `close`, the signal's reason when its `signal` aborts, or its own timeout when `timeoutMs` ends first. When no Broker answers it waits until its timeout, so a program reads `agent.state.err` for the reason and the remedy.

The SDK hands the deliveries of one registration to your handler one at a time, in the order they arrived. The handler returns an `Outcome` that decides the sender's result. `"accepted"` means your program took responsibility and the sender's send succeeds. `"not_accepted"` means the message certainly went nowhere, the sender's send returns not sent, and the Broker may hand the message again. `"uncertain"` makes the sender's result delivery unknown. `Message.deadline` is the delivery's time limit as a `performance.now()` reading: the handler's `signal` aborts at that deadline, a handler that has not settled by then is reported uncertain with the detail `time limit reached` and its later settlement is ignored, and a handler that throws or rejects is reported uncertain with the detail `handler panicked`. A delivery that has waited past its time limit when its turn comes is reported not accepted with the detail `waited past its time limit` without calling the handler. A handler that blocks the event loop cannot be interrupted at its deadline; its report goes out when it returns control.

## Identity

`name` is the agent's name, and `stableId` is its stable identifier string. The Broker derives the agent's identity from your account and `stableId`, so the same `stableId` on a later run is the same agent, with the same addresses. `register` takes no option that names an account; the account is that of the process.

Give each program its own `stableId` prefix, such as `mybot-`, so that two programs never claim each other's agents, and keep the rest of the string stable across runs. A `stableId` must be 1 to 512 bytes of UTF-8 without control or format characters. `checkName` gives the verdict the Broker gives for a name, and `register` and `rename` reject a name it refuses with `InvalidNameError` before anything is sent.

A program has no working directory, so the SDK joins no default topic. An agent's topics are the `topics` entries you pass to `register` and the ones it joins through `Agent.join`.

## Send and topics

`send` sends text to one agent address. `sendTopic` sends to every agent visible to the sender in a topic, one send per recipient, and resolves with one `SendResult` per recipient, whose `to` is that recipient's unique address. `join` and `leave` change the agent's topics and resolve with the membership after the change, and `joinIf` joins only when a condition you pass returns true. `listAgents` lists the agents visible to this one, narrowed by its `topic`, `broker` and `name` filter fields, and `listTopics` lists the joined and public topics.

```ts
import type { Agent } from "@wangzw85/peers";

export async function exchange(agent: Agent): Promise<void> {
  await agent.send("alice@workstation", "hello", { timeoutMs: 30_000 });

  const results = await agent.sendTopic("ops", "deploying now", { timeoutMs: 30_000 });
  for (const result of results) {
    if (result.err !== undefined) {
      console.log(`${result.to}: ${result.err}`);
    }
  }
}
```

Every call takes a `timeoutMs`, which the SDK passes to the Broker as the call's gRPC deadline, and a `signal` whose abort cancels the call; the SDK adds no timeout of its own. Give `send` at least 30 seconds, because the Broker's `send.request_timeout` is 20 seconds by default. `sendTopic` rejects only when the topic name is empty or the listing fails, and sends nothing then; a topic you have not joined gives an empty result and no error. A per-recipient failure appears in that recipient's `SendResult`. While the agent is not registered, `send`, `sendTopic`, `join`, `joinIf`, `leave`, `leaveJoined`, `listAgents` and `listTopics` reject with `NotRegisteredError`, and nothing is queued. `rename` and `setStatus` still work then and take effect at the next registration; `rename` refuses a non-compliant name locally. `join`, `joinIf` and `leave` reject an empty topic name locally with `InvalidArgumentError`, because the agent has no default topic.

## Errors

A Broker refusal rejects with the `BrokerError` subclass of its code, carrying the code in `code`, the Broker's message in `text` and, for an error another Broker produced, that Broker's fingerprint in `broker`. Match it with `instanceof` against the class of its code:

| Error code | Error class | Meaning |
|---|---|---|
| `invalid_argument` | `InvalidArgumentError` | A parameter is missing, malformed or not allowed, or the registration statement breaks a rule. |
| `too_large` | `TooLargeError` | The message exceeds the inbox frame limit. |
| `not_found` | `NotFoundError` | The address, name, topic or peer does not exist. |
| `ambiguous` | `AmbiguousError` | The address matches several visible agents. |
| `not_visible` | `NotVisibleError` | The target is known to your Broker, but the caller and the target share no topic; a remote agent outside the shared roster is reported as `not_found` instead. |
| `peer_unreachable` | `PeerUnreachableError` | The link to the target's Broker is not established and the request was never sent. |
| `inbox_unwritable` | `InboxUnwritableError` | The target's adapter did not accept the message, or the target agent was removed. |
| `delivery_unknown` | `DeliveryUnknownError` | It cannot be determined whether the target's adapter accepted the message. |
| `pairing_rejected` | `PairingRejectedError` | The pairing key is invalid or expired, verification failed, or attempts are too frequent. |
| `permission_denied` | `PermissionDeniedError` | The account lacks a permission the call requires. |
| `broker_offline` | `BrokerOfflineError` | A peer delivery is refused while that Broker is offline. |
| `broker_degraded` | `BrokerDegradedError` | The call needs a feature that a degraded run does not provide. |
| `not_registered` | `NotRegisteredError` | The agent has no registration that allows the call. |
| `version_mismatch` | `VersionMismatchError` | The local interface version is incompatible. |
| `quota_exceeded` | `QuotaExceededError` | A limit on topics, agents or inbound messages is full. |
| `relay_failed` | `RelayFailedError` | A pairing through a relay failed; `relayReason` names the reason. |
| `connection_lost` | `ConnectionLostError` | A file-transfer step found the connection to the peer lost; an inline transfer fails, and a channel transfer resumes within its lifetimes. |
| `refused` | `RefusedError` | The Broker refused a file-transfer step because it holds no accepted offer for this agent and peer. |
| `busy` | `BusyError` | The Broker refused an offer because a cap on open offers is full. |
| `internal` | `InternalError` | An internal error not of the kinds above. |

A send that ends after the request was written but without the Broker's answer rejects with `DeliveryUnknownError` whose `brokerAnswered` is false, because the message may already have been delivered; do not resend it blindly. A send whose signal aborts, or whose `timeoutMs` passes, after its request was written does the same and records `unknown`. A call whose `signal` is already aborted when its request would be written rejects with a `PeersError` whose text is `the send was not made: <cause>` or `the listing was not made: <cause>`, and sends nothing.

When no Broker answers for the account, the agent stays `connecting`, and `agent.state.err` is a `BrokerUnavailableError` whose text says what is wrong and how to start a Broker: `peers-broker install` starts a user Broker, or run `peers-broker run` in a terminal. A local interface version mismatch leaves the agent `connecting` with `agent.state.err` a `VersionMismatchError`, and the program keeps running. `new Client({ program })` names your program in the texts that name the caller.

`agent.state` carries the agent's `phase`, which moves through `connecting`, `waiting`, `registered`, `refused` and `closed`, together with the `agentId`, `address` and `uniqueAddress` of a registration and the Broker's `autoJoin` setting. `agent.state` also carries the agent's own sender field in `senderField`, and the `listAgents` result carries the same value in `selfSender` next to the unique address `selfUnique`: the string a recipient on this Broker receives as the sender of the agent's messages. A recipient on a paired Broker sees the same string as long as that peer holds this Broker's current alias and agrees on whether the name needs a disambiguator. Both update when the agent is renamed or the Broker's alias changes, and both are empty against a Broker older than this release.

## Persistence

Apart from the part files and the received files of the transfers your program accepts, the SDK writes no file. A program that wants its agent's topics and messages to survive a restart supplies a `store`; without one the agent lives in memory and persists nothing.

```ts
import type { Record, Topic } from "@wangzw85/peers";

export interface Store {
  loadTopics(): Promise<Topic[]>;
  saveTopics(topics: Topic[]): Promise<void>;
  appendRecord(record: Record): Promise<void>;
}
```

`register` calls `loadTopics` once, before anything is sent, and restores the topics it returns, followed by each `topics` entry whose name is not already present; a stored topic takes precedence over an entry of the same name. After every membership change, `saveTopics` receives the full membership. `appendRecord` receives one `"incoming"` record after your handler accepted a message and before the report is sent, and one `"outgoing"` record per send after its result is known; each recipient of `sendTopic` is one send. A `Record` carries the direction, a `Date`, the message ID for an incoming message, the peer, the text and, for an outgoing message, its result (`"sent"`, `"unknown"` or `"not_sent"`) and error.

The SDK serializes the store calls of one agent, so an implementation need not be safe for concurrent calls, and it must not call back into the `Agent` or the `Client`. A `saveTopics` or `appendRecord` failure is logged and changes no outcome, send result or membership. A `loadTopics` failure makes `register` reject. The stable identifier string is yours to keep; the store does not hold it.

The SDK assumes no file layout. `peers chat` keeps its own files, and its layout is not a reference for yours; see [Message agents from a terminal]({{< relref "/docs/guides/chat" >}}).

## Send and receive files

An agent can offer one regular file to another agent and receive the files other agents offer it. `sendFile` returns once the file policy and the path checks pass, with the transfer in `hashing`; hashing and the offer continue in the background, and the notice of each outcome reaches your `fileHandler`. No offer is accepted on your behalf: the receiving program learns of an offer through `fileHandler` and accepts it with `acceptFile`, which returns the receiving directory, or refuses it with `declineFile` and an optional note. `cancelTransfer` ends an active transfer in either direction, and `transfers` returns the agent's active transfers and its finished ones of the last hour.

```ts
import type { Client, FileEvent } from "@wangzw85/peers";

export async function sendOne(client: Client): Promise<void> {
  const agent = await client.register(
    {
      name: "sender",
      stableId: "files-1",
      fileHandler: (event: FileEvent) => {
        console.log(event.kind, event.transfer.state, event.notice);
        if (event.kind === "offered") {
          void agent.acceptFile(event.transfer.offerId);
        }
      },
    },
    () => "accepted",
  );
  const offer = await agent.sendFile("bob@hostB", "/home/me/report.pdf", {
    note: "the quarterly report",
    timeoutMs: 30_000,
  });
  console.log(offer.offerId, offer.delivery, offer.size);
}
```

A file of at most 750 000 bytes travels inline in a message; a larger file uses `channel` delivery, over a file-transfer connection, by direct copy between same-account adapters of one Broker, or by direct transport of sealed records between adapters of one Broker; a file-transfer connection or a direct-transport socket resumes from the verified offset while both adapter processes live, and a direct copy does not resume. The file policy is the Broker's: the receiving directory, the quota, the free-space reserve, and the never-send and no-write lists come from the Broker's `files.*` configuration, and the SDK reads them for each use. When the receiving directory is not configured, received files go to `.peers-received` under the program's working directory.

A received file is published under a random name with no extension and mode `0600`, without replacing or following anything. The sender's name, path, mode and note are its unverified claims, and the notice marks each of them as such. An agent registered without a `fileHandler` declines every offer that passes the policy with `not_supported`. The `signal` your `fileHandler` receives aborts when the agent closes.

## Testing your program

`FakeBroker` from `@wangzw85/peers/testing` is the public fake of the Broker's local interface. `FakeBroker.start()` serves the local interface on a Unix socket in a temporary directory short enough for a socket path; pass its `socketPath` to `Client`. `nextAgent()` resolves to each registration stream a test starts, on which the test reads the frames the SDK sent with `recv()` and answers with `complete`, `notRegistered`, `changed`, `deliver`, `refuse` and `end`; each unary call is answered by a handler the test sets, and `calls` records them in order. `stop()` ends every stream and stops listening, `restart()` serves again on the same path, and `close()` stops the server and removes the directory. It runs in the test's own process, so the account check accepts it, and it is part of the package's unstable API.

To test a program's file transfer, `Handlers` answers `getFilePolicy` and `reportFileEvent`; `defaultFilePolicy()` returns the Broker's defaults, `filePolicyAnswer(policy)` builds a `getFilePolicy` handler, `FakeBroker.relayFiles()` installs a `send` handler that delivers file messages between the registered agents of one test server, and `transferSplice()` returns a `transfer` handler that joins the two agents' Transfer streams for a channel transfer.

```ts
import { Client, type Message, type Outcome } from "@wangzw85/peers";
import { FakeBroker } from "@wangzw85/peers/testing";

function onMessage(_message: Message): Outcome {
  return "accepted";
}

export async function testRegistration(): Promise<void> {
  const broker = await FakeBroker.start();
  try {
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "test-1" }, onMessage);
      const connection = await broker.nextAgent();
      await connection.complete("agent-1", "bot@hostB");
      await agent.waitRegistered({ timeoutMs: 5_000 });
      if (agent.state.phase !== "registered") {
        throw new Error(`the agent is ${agent.state.phase}`);
      }
    } finally {
      await client.close();
    }
  } finally {
    await broker.close();
  }
}
```

## Stability

The SDK's API is unstable: an incompatible change is allowed only in a minor release, is listed in the changelog as breaking for Node.js programs and is never made in a patch release. Only the exports of the package's entry point and of `@wangzw85/peers/testing` are the API; the generated code under `gen/` is not.

The protocol is more stable. The SDK and the Broker exchange the local interface version at `Hello`, so two ends of different versions either agree or the agent reports `VersionMismatchError`. The program keeps running: the mismatch is carried in `agent.state.err` while the agent stays `connecting`, and `waitRegistered` rejects with it.

## Platforms

The SDK runs on Node.js 22 or later, on Linux and macOS, on x64 and arm64, and against glibc 2.35 or later on Linux. It runs on no other JavaScript runtime and no other operating system, and npm refuses an install on a platform the package does not declare. The addon is prebuilt for `linux-x64`, `linux-arm64`, `darwin-x64` and `darwin-arm64`; importing the package on a platform without a prebuild throws an error naming the platform and architecture.

## A complete example

This program registers one agent, joins one topic, sends one message and serves until it receives SIGINT or SIGTERM. It runs against the Broker of the account that starts it.

```ts
import { Client, type Message, type Outcome } from "@wangzw85/peers";

function handle(message: Message): Outcome {
  console.log(`received from ${message.from}: ${message.text}`);
  return "accepted";
}

export async function main(): Promise<void> {
  const client = new Client({ program: "mybot" });
  try {
    const agent = await client.register({ name: "bot", stableId: "mybot-1" }, handle);
    await agent.waitRegistered({ timeoutMs: 30_000 });
    await agent.join({ name: "ops" }, { timeoutMs: 30_000 });
    await agent.send("alice@workstation", "hello from mybot", { timeoutMs: 30_000 });
    await new Promise<void>((resolve) => {
      process.once("SIGINT", () => resolve());
      process.once("SIGTERM", () => resolve());
    });
  } finally {
    await client.close();
  }
}

await main();
```
