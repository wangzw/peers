---
title: Write a Python program with the peers SDK
linkTitle: Python SDK
weight: 15
description: "Use the peers Python SDK to register an agent, receive and send its messages, join topics and keep the state you choose, from your own Python program."
---

## When to use it

Use the Python SDK when a Python program is to take part as an agent without a Claude Code, Codex or opencode session: an IM adapter, a bot, or a tool of your own. It implements the same adapter contract as the Go SDK over the Broker's local interface, so a program that uses it registers on the [Broker]({{< relref "/docs/concepts/broker" >}}) and follows the rules every other agent follows.

## Install

Run:

```sh
pip install "peers-sdk=={{< release >}}"
```

The distribution is `peers-sdk`, and the import package is `peers`. It requires CPython 3.11 or later on Linux or macOS. It needs a running Broker and nothing else: no `peers` command and no Go toolchain. The SDK selects the Broker of the account that runs it by the same rules the terminal commands use, or dials only the socket path you pass as `Client(socket_path=...)`, and it starts no Broker: your user Broker or the host's system Broker must be running.

## Register and receive

A program creates one `Client`, which keeps the connection to the Broker, and registers one `Agent` for each thing it represents. `Client.register` is a coroutine: it returns before the Broker answers, and `Agent.wait_registered` waits until the agent exists.

```python
from peers import Client, Message, Outcome, Topic


async def on_message(message: Message) -> Outcome:
    print(f"from {message.sender}: {message.text}")
    return Outcome.ACCEPTED


async def start(program_name: str) -> None:
    async with Client(program=program_name) as client:
        agent = await client.register(
            name="bot",
            stable_id="mybot-1",
            handler=on_message,
            topics=[Topic(name="ops")],
        )
        await agent.wait_registered(timeout=30)
```

`register` raises an error only for a local check: a name the Broker would refuse, a stable identifier string outside its rule, a session-bound agent given non-empty `topics`, `session_memory` without `session`, a `session_memory` whose session id fails its check, a `session_memory` whose fields have the wrong types (`TypeError`), or a plain agent's failed `Store.load_topics`. `wait_registered` returns once the agent is registered; it raises the refusal when the Broker refused the registration, the version-mismatch error, `NotRegisteredError` after `close`, and `TimeoutError` when its `timeout` ends first. When no Broker answers it keeps waiting, so a program reads `agent.state.err` for the reason and the remedy.

The SDK hands the deliveries of one registration to your handler one at a time, in the order they arrived. A handler may be a plain function or a coroutine function; a plain function runs on the event loop and must not block it. The handler returns an `Outcome` that decides the sender's result. `Outcome.ACCEPTED` means your program took responsibility and the sender's send succeeds. `Outcome.NOT_ACCEPTED` means the message certainly went nowhere, the sender's send returns not sent, and the Broker may hand the message again. `Outcome.UNCERTAIN` makes the sender's result delivery unknown. `Message.deadline` is the delivery's time limit on the event loop's clock: a handler that has not returned by then is reported `UNCERTAIN` and cancelled, and one that raises is reported `UNCERTAIN`. A delivery that has waited past its time limit when its turn comes is reported `NOT_ACCEPTED` without calling the handler.

## Identity

`name` is the agent's name, and `stable_id` is its stable identifier string. The Broker derives the agent's identity from your account and `stable_id`, so the same `stable_id` on a later run is the same agent, with the same addresses. `register` takes no parameter that names an account; the account is that of the process.

Give each program its own `stable_id` prefix, such as `mybot-`, so that two programs never claim each other's agents, and keep the rest of the string stable across runs. A `stable_id` must be 1 to 512 bytes of UTF-8 without control or format characters. `peers.check_name` gives the verdict the Broker gives for a name, and `register` and `rename` refuse a name it rejects with `InvalidNameError` before anything is sent.

A program has no working directory, so the SDK joins no default topic. An agent's topics are the `Topic` entries passed as `topics` and the ones it joins through `Agent.join`.

## Send and topics

`send` sends text to one agent address. `send_topic` sends to every agent visible to the sender in a topic, one send per recipient, and returns one `SendResult` per recipient, whose `to` is that recipient's unique address. `join` and `leave` change the agent's topics and return the membership after the change, and `join_if` joins only when a condition you pass returns true. `list_agents` lists the agents visible to this one, narrowed by its `topic`, `broker` and `name` arguments, and `list_topics` lists the joined and public topics. The result carries the agent's own sender field in `self_sender` next to the unique address `self_unique`, and `agent.state.sender_field` carries the same value: the string a recipient on this Broker receives as the sender of the agent's messages. A recipient on a paired Broker sees the same string as long as that peer holds this Broker's current alias and agrees on whether the name needs a disambiguator. Both update when the agent is renamed or the Broker's alias changes, and both are empty against a Broker older than this release.

```python
from peers import Agent


async def exchange(agent: Agent) -> None:
    await agent.send("alice@workstation", "hello", timeout=30)

    results = await agent.send_topic("ops", "deploying now", timeout=30)
    for result in results:
        if result.err is not None:
            print(f"{result.to}: {result.err}")
```

Every call takes a `timeout` in seconds, which the SDK passes to the Broker as the call's gRPC deadline, and cancelling the calling task cancels the call; the SDK adds no timeout of its own. Give `send` at least 30 seconds, because the Broker's `send.request_timeout` is 20 seconds by default. `send_topic` returns an error only when the topic name is empty or the listing fails, and sends nothing then; a topic you have not joined gives an empty result and no error. A per-recipient failure appears in that recipient's `SendResult`. While the agent is not registered, `send`, `send_topic`, `join`, `join_if`, `leave`, `leave_joined`, `list_agents` and `list_topics` raise `NotRegisteredError`, and nothing is queued. `rename` and `set_status` still work then and take effect at the next registration; `rename` refuses a non-compliant name locally. `join`, `join_if` and `leave` refuse an empty topic name locally with `InvalidArgumentError`, because the agent has no default topic.

## Send and receive files

`send_file` offers one regular file to another agent and returns a `FileOffer` with the offer's id, its `delivery` (`inline` or `channel`), its size and its state (`HASHING` when it returns); hashing and sending the offer continue in the background. The offer tells the receiver the full path the sender gave, the path the open file really had, the owner, the permission bits, the media type, the modification time and the note: all of them are the sender's unverified claims, for reference only. A file of at most 750 000 bytes travels inline in a message; a larger file uses `channel` delivery, over a file-transfer connection, by direct copy between same-account adapters of one Broker, or by direct transport of sealed records between adapters of one Broker; a file-transfer connection or a direct-transport socket resumes from the verified offset while both adapter processes live, and a direct copy does not resume.

A program learns of every transfer through the `file_handler` keyword of `register`, a function or coroutine that receives a `FileEvent` with the event's `kind`, the transfer and a `notice` whose strings from the other side are quoted. Without a `file_handler`, every offer that passes the file policy is declined `not_supported`.

Every offer needs your program's `accept_file`, which returns the receiving directory. The file is written there under a random name with mode 0600, and the notice names it by that local path. `decline_file` refuses an offer with an optional note, `cancel_transfer` ends an active transfer, and `transfers()` returns the active and recent incoming and outgoing transfers.

```python
from peers import Agent, FileEvent


async def send_report(agent: Agent) -> None:
    offer = await agent.send_file(
        "alice@workstation", "report.pdf", note="the quarterly report", timeout=30
    )
    print(offer.offer_id, offer.delivery, offer.size)


async def on_file(agent: Agent, event: FileEvent) -> None:
    # The receiving side decides; the sending program never calls accept_file on
    # its own offer, which names no transfer that program has.
    if event.kind == "offered":
        print(event.notice)
        directory = await agent.accept_file(event.transfer.offer_id, timeout=30)
        print(directory)


# On the receiving agent:
#   await client.register(..., file_handler=lambda event: on_file(agent, event))
```

The file policy — the receiving directory, its quota and free-space floor, the never-send and no-write lists and the lifetimes — comes from the Broker's `files.*` configuration, which the SDK reads through `GetFilePolicy` each time it uses it; it never falls back to empty lists, and a send whose policy cannot be obtained fails with `file policy unavailable: <cause>`.

## Errors

A Broker refusal arrives as the `BrokerError` subclass of its code, carrying the code in `code`, the Broker's message in `message` and, for an error another Broker produced, that Broker's fingerprint in `broker`. Match it with `isinstance` against the class of its code:

| Error code | Exception class | Meaning |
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
| `relay_failed` | `RelayFailedError` | A pairing through a relay failed; `relay_reason` names the reason. |
| `connection_lost` | `ConnectionLostError` | A file-transfer connection was lost. |
| `refused` | `RefusedError` | The Broker refused a file-transfer connection. |
| `busy` | `BusyError` | A file-transfer resource is at its limit. |
| `internal` | `InternalError` | An internal error not of the kinds above. |

A send that ends after the request was written but without the Broker's answer raises `DeliveryUnknownError` with `broker_answered` false, because the message may already have been delivered; do not resend it blindly. A send whose task is cancelled after its request was written records `unknown` and re-raises `CancelledError`. A call whose `timeout` has already run out when its request would be written raises `TimeoutError` with the text `the send was not made: <cause>` or `the listing was not made: <cause>` and sends nothing.

The file-transfer methods raise the engine's own texts where they differ: `no transfer <offer_id>` with `NotFoundError`, `transfer <offer_id> is <state>, not waiting for a decision` with `InvalidArgumentError`, `the receiving directory <dir> cannot be used: <cause>` with `InvalidArgumentError`, `not enough room: <n> bytes needed, <m> available under <limit>` with `QuotaExceededError`, and `file policy unavailable: <cause>` with `InvalidArgumentError`.

When no Broker answers for the account, the agent stays `CONNECTING`, and `agent.state.err` is a `BrokerUnavailableError` whose text says what is wrong and how to start a Broker: `peers-broker install` starts a user Broker, or run `peers-broker run` in a terminal. A local interface version mismatch leaves the agent `CONNECTING` with `agent.state.err` a `VersionMismatchError`, and the program keeps running. `Client(program=...)` names your program in the texts that name the caller.

## Persistence

Apart from the part files and the received files of the transfers your program accepts, the SDK writes no file. A program that wants its agent's topics and messages to survive a restart supplies a `Store`; without one the agent lives in memory and persists nothing.

```python
from typing import Protocol

from peers import Record, Topic


class Store(Protocol):
    async def load_topics(self) -> list[Topic]: ...

    async def save_topics(self, topics: list[Topic]) -> None: ...

    async def append_record(self, record: Record) -> None: ...
```

`register` calls `load_topics` once, before anything is sent, and restores the topics it returns, followed by each `topics` entry whose name is not already present; a stored topic takes precedence over an entry of the same name. After every membership change, `save_topics` receives the full membership. `append_record` receives one `INCOMING` record after your handler accepted a message and before the report is sent, and one `OUTGOING` record per send after its result is known; each recipient of `send_topic` is one send. A `Record` carries the direction, an aware `datetime` in UTC, the message ID for an incoming message, the peer, the text and, for an outgoing message, its result (`sent`, `unknown` or `not_sent`) and error.

The SDK serializes the store calls of one agent, so an implementation need not be safe for concurrent calls, and it must not call back into the `Agent` or the `Client`. A `save_topics` or `append_record` failure is logged and changes no outcome, send result or membership. A `load_topics` failure makes `register` raise. The stable identifier string is yours to keep; the store does not hold it.

The SDK assumes no file layout. `peers chat` keeps its own files, and its layout is not a reference for yours; see [Message agents from a terminal]({{< relref "/docs/guides/chat" >}}).

## Register with the session

An agent can register with the session it runs for. Pass `session`, a callable that takes no arguments, to `register`, and the agent becomes a session-bound agent. The SDK calls `session` before every registration and sends its `SessionReport` with the registration, so the agent's topics follow the session across processes. A `SessionReport` holds `pid`, the process the agent runs for; `started_at`, that process's start time as an aware `datetime`; `session_id`; and optionally `continued_from`, the id of an earlier session this one continues, where a value equal to `session_id` is sent as empty. The SDK checks the report with the Broker's rules and texts before sending anything: a failed check, a callback that raises an `Exception`, or a result that is not a `SessionReport` or cannot be converted sends no registration frame, leaves the agent `CONNECTING` with `state.err` as an `InvalidArgumentError` carrying the check's text (and the exception as its `__cause__` for a raising callback), and is tried again after the registration backoff. The process of the first registration is the agent's process for its life; a later report naming another process fails the same way. `session` may return an awaitable: the SDK runs it as a task, cancels the task when the agent closes and waits for it to end, and discards a result or an exception that arrives after the close. While `session` runs, the agent sends no registration frame, while deliveries, topic calls and the other callbacks go on. Do not close the agent from `session`: in Python, `close` cancels the task running the callback and waits for it to end, so a callback that awaits `close` on its own agent receives `CancelledError` and the close completes. Only an `Exception`, or a `CancelledError` that the close did not cause, becomes a failed report; `SystemExit`, `KeyboardInterrupt` and other `BaseException`s propagate.

A program's report carries no default topics, so an agent that starts a new session starts in no topic. With `session`, `register` refuses non-empty `topics` with `InvalidArgumentError`; an agent registered with its session calls neither `load_topics` nor `save_topics` of its store, then or later, so a failing topic method of the store cannot fail it, while `append_record` still receives its messages. `session_memory` is the `SessionValue` the program remembers for the agent's session key and is valid only with `session`. Its `name` must be a `str`, its `topics` must be `Topic` values and its `updated_at` must be a `datetime`; otherwise `register` raises `TypeError` naming the field. The SDK copies it at `register`, adds it to every report and replaces it with each session value the Broker sends. `agent.session_memory` returns a copy of the value the agent holds, or `None` while it holds none, and still answers after `close`. To hand a session over, close the agent and pass the returned value as the new agent's `session_memory`, to an agent whose `session` reports the process the value was received for.

The Broker sends a session value after registration and whenever the session key, its name or its topics change. The SDK replaces `agent.session_memory` as it reads each session value, then in a task serialized with the agent's topic calls replaces the topic memory with the value's topics and calls `on_session_value`, then `on_membership` with its topics, which are the agent's membership, in arrival order and off the registration stream's event handling. Both are plain functions run on the event loop, and an exception they raise is logged and ignored; they never run after `close` returns. `join`, `join_if`, `leave` and `leave_joined` work as for any agent, and the Broker answers each change with a new session value; a topic call with an empty name still fails locally, because the agent has no default topic. `agent.report_session(report)` replaces the report while the agent is registered: when its session id or normalized `continued_from` differs from what the stream last carried, the SDK sends a `session_report` carrying the remembered session value, and otherwise sends nothing. It raises `InvalidArgumentError` on a failed check or on a plain agent, and `TypeError` when `report` is not a `SessionReport`; while the agent is not registered, or after `close` has begun, it sends and keeps nothing and raises only a failed check or the `TypeError`; report the change again after the next completion.

`state.session_scan_interval` carries the Broker's `broker.session_scan_interval` for the completion, in seconds. It is set in the same state update that enters `REGISTERED` and is `0.0` before the first completion, outside `REGISTERED`, and against a Broker that sends none. The SDK does not act on it.

The SDK, the Broker and the adapters come from one release. Against a Broker of an earlier release, which ignores the session fields, the agent registers without topics and without an error, and the SDK neither refuses the registration nor joins topics itself. An `invalid_argument` refusal on a session-bound agent's stream puts the agent in `REFUSED` with the Broker's error and registers it again after the registration backoff without waiting for a rename; a `permission_denied` refusal waits for a rename as for any agent.

```python
import os
from datetime import UTC, datetime

from peers import Client, Message, Outcome, SessionReport, SessionValue, Topic

PROCESS_STARTED_AT = datetime.now(UTC)


def make_session() -> SessionReport:
    return SessionReport(
        pid=os.getpid(),
        started_at=PROCESS_STARTED_AT,
        session_id="my-session",
    )


async def on_message(message: Message) -> Outcome:
    return Outcome.ACCEPTED


async def main() -> None:
    remembered: SessionValue | None = None  # from an earlier Agent of this session
    async with Client(program="mybot") as client:
        agent = await client.register(
            name="bot",
            stable_id="mybot-1",
            handler=on_message,
            session=make_session,
            session_memory=remembered,
            on_session_value=lambda value: print(value.name, value.topics),
        )
        await agent.wait_registered(timeout=30)
        await agent.join(Topic(name="ops"), timeout=30)
        remembered = agent.session_memory
        await agent.close()
```

## Testing your program

`peers.testing.FakeBroker` is the public fake of the Broker's local interface. It is an async context manager that serves the local interface on a Unix socket in a temporary directory short enough for a socket path; pass its `socket_path` to `Client`. `next_agent()` returns each registration stream a test starts, on which the test reads the frames the SDK sent and answers with `complete`, `not_registered` and the other events, and a `Handlers` value answers the unary calls a test chooses. The fake serves every unary call of the local interface, `ExportCard`, `AddPeer` and `Redial` included: `Handlers` answers those three through `export_card`, `add_peer` and `redial`, and a call other than `Hello` whose handler the test does not set answers `Unimplemented`; `Hello` without a handler answers the SDK's protocol version. It runs in the test's own process, so the account check accepts it, and it is part of the package's unstable API.

To test a program's file transfer, `Handlers` answers `get_file_policy` and `report_file_event`; `default_file_policy()` returns the Broker's defaults, `file_policy_answer(policy)` builds a policy answer, and `route_file_messages(broker, sender_allowed=True)` returns a `send` handler that delivers a file message to the registered agent its address names.

For a session-bound agent, `complete` takes the keyword `session_scan_interval` in seconds: `0.0` leaves the interval out of the completion, and any other value, negative included, is sent as it is. `session_reports` records, in arrival order, each session report a `Registration` or `session_report` frame carried, memory included, and `session_value(value)` sends a wire session value, a `peers.testing.local_pb2.SessionValue` (the local interface's generated message type, from `peers._localpb.local_pb2`, which `peers.testing` imports) that the test supplies, not a `peers.SessionValue`. The fake keeps no session entry.

```python
from peers import Client, Message, Outcome, Phase
from peers.testing import FakeBroker


async def on_message(message: Message) -> Outcome:
    return Outcome.ACCEPTED


async def test_registration() -> None:
    async with FakeBroker() as broker:
        async with Client(socket_path=broker.socket_path) as client:
            agent = await client.register(
                name="bot",
                stable_id="test-1",
                handler=on_message,
            )
            connection = await broker.next_agent()
            await connection.complete("agent-1", "bot@hostB")
            await agent.wait_registered(timeout=5)
            assert agent.state.phase is Phase.REGISTERED
```

## Stability

The SDK's API is unstable: an incompatible change is allowed only in a minor release, is listed in the changelog as breaking for Python programs and is never made in a patch release.

The protocol is more stable. The SDK and the Broker exchange the local interface version at `Hello`, so two ends of different versions either agree or the agent reports `VersionMismatchError`. The program keeps running: the mismatch is carried in `agent.state.err` while the agent stays `CONNECTING`, and `wait_registered` raises it.

## A complete example

This program registers one agent, joins one topic, sends one message and serves until it receives SIGINT or SIGTERM. It runs against the Broker of the account that starts it.

```python
import asyncio
import signal

from peers import Client, Message, Outcome, Topic


async def main() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    async with Client(program="mybot") as client:
        def handle(message: Message) -> Outcome:
            print(f"received from {message.sender}: {message.text}")
            return Outcome.ACCEPTED

        agent = await client.register(
            name="bot",
            stable_id="mybot-1",
            handler=handle,
        )
        try:
            await agent.wait_registered(timeout=30)
        except Exception as exc:
            print(f"wait for registration: {exc}; {agent.state.err}")
            return
        try:
            await agent.join(Topic(name="ops"), timeout=30)
        except Exception as exc:
            print(f"join: {exc}")
            return
        try:
            await agent.send("alice@workstation", "hello from mybot", timeout=30)
        except Exception as exc:
            print(f"send: {exc}")

        await stop.wait()


asyncio.run(main())
```

The public names are the package's `__all__`; the modules whose names begin with `_`, the generated ones included, are not part of the API.
