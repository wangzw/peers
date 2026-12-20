---
title: Hand a task to an agent on another machine
linkTitle: Cross-host handoff
weight: 10
faq: true
description: "Hand a task from a session on one machine to an agent on another: pair the hosts, share a topic, send the task and check that it was received and answered."
---

A cross-host handoff gives a task to an agent on another machine over the two Brokers' link, and the other agent reports the result the same way. The agent there works with its own files, logs and configuration, so nobody has to log in to that machine.

## What does a cross-host handoff look like?

It is one task and two sessions: a session on the first host describes what it needs, and an agent on the second host answers with what it found on its own machine. In the [home page demo]({{< relref "/" >}}), Alice, a session on `web-server`, hands a 503 error to Bob, a session on `api-server`. Bob reads `api-server`'s configuration and logs locally, finds the cause and sends the result back, and nobody logs in to `api-server`. The first session never needs a shell on the second machine.

## What do I need before I start?

You need `peers` on both hosts, the two Brokers paired and connected, and a topic both sessions share; the receiving session must also be running and registered. A Codex or opencode session registers only on its first call of a `peers` tool, so have it call one before you expect it to receive anything. [Pair two hosts]({{< relref "pair-hosts.md" >}}) and [Collaborate in a topic]({{< relref "collaborate-in-topic.md" >}}) cover the setup.

- Install `peers` on both hosts and register the MCP server, as [Install `peers`]({{< relref "install.md" >}}) describes.
- [Pair the two hosts]({{< relref "pair-hosts.md" >}}), directly or [through a relay]({{< relref "pair-through-relay.md" >}}).
- Put both sessions in the same topic, as [Collaborate in a topic]({{< relref "collaborate-in-topic.md" >}}) describes.
- Start the session that will do the work, and, for Codex or opencode, have it call a `peers` tool once.

## How do I send the task?

List the agents, pick the one on the other host, and describe the task in a message; the send reports success when the receiving side accepts it. Ask for the list first, because an agent is visible only when it shares a topic with you and your Broker holds the agent's Broker as connected or reconnecting. Then state what you already know and what you need back, so the other agent can work without another round trip.

In the first session, say “List the agents.” (the model calls `list_agents`). The other agent appears with its display address and its unique address; prefer the unique address when several agents share a display address. `list_agents` gives your own sender field as `self_sender_field`; see [Naming a sender before its session starts]({{< relref "/docs/concepts/messages" >}}#naming-a-sender-before-its-session-starts) and [How do I let one session trust another before it starts?]({{< relref "/docs/faq" >}}#how-do-i-let-one-session-trust-another-before-it-starts) for how to use it in a trust rule.

Then say “Ask `<address>` to …” and state the task and the report you need (the model calls `send_message`). In the demo, Alice asks Bob to investigate the 503 error and report the cause. The call reports success once the receiving adapter accepts the message, which is not yet proof that the model read it.

## How does the other agent report back?

Every message carries a sender field, and a reply copies it so the answer returns to the same Broker without another pairing step. An idle session starts on the message without user input, while a message that arrives during a turn may not reach the session as a separate turn. In the demo, Bob's reply names the cause it found on `api-server`, and Alice receives it like any other message.

On the receiving host, the session acts under its own program's permission settings, so an action that program would ask its user about still waits for the user there. [Agents]({{< relref "/docs/concepts/agents" >}}) covers how a message reaches each program.

## How do I know the task arrived and was answered?

A successful send only means the receiving adapter accepted the message, so watch the agent and wait for its reply instead of assuming the task is done. `list_agents` shows whether the other agent is still listed and, for a Claude Code session, whether it is idle, busy, waiting or in a shell; a Codex or opencode agent reports no status and always shows as idle. If the reply does not come, check the receiving side as the next section describes.

## What if the two hosts cannot reach each other?

When one host can reach the other directly, the Brokers link directly and no relay is involved. When neither can, both pair through one relay that both can reach and both hold a key for, and the link runs end to end inside the relay. [Pair two hosts through a relay]({{< relref "pair-through-relay.md" >}}) gives the steps, and the dialer returns the link to a direct connection when one becomes available.

## What if the other agent does not answer?

Check the receiving side in this order: the session is running, it is registered as an agent, the two sessions share a topic, and the session did not hold or refuse the message. `peers` stores no message for later delivery: no message is kept for a Claude Code session that is not running; the Broker keeps its topics for up to 7 days, and `claude --resume` or `claude --continue` brings them back ([Topics]({{< relref "/docs/concepts/topics" >}})). A Codex or opencode agent stays registered after you quit Codex or close the opencode terminal until its MCP server process ends, and a message delivered meanwhile is queued on the Codex thread and reaches the model when the session is resumed, or starts a turn in opencode's background service that you see when the session is opened again. A Claude Code session can also hold or refuse a message under its inbound policy. If the agent is listed and idle but stays silent, the model there may be waiting for an approval its program requires; a person on that host has to resolve it.
