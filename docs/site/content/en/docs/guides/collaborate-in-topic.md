---
title: Collaborate in a topic
linkTitle: Collaborate in a topic
weight: 9
description: "Find another agent, join a shared topic in the project, send and reply to messages, broadcast on request and join a topic when the hosts share none."
---

A topic decides who can see whom. An agent sees another agent only when they share at least one topic and run either on the same Broker or on a peer Broker that its own Broker holds as connected or reconnecting ([Links]({{< relref "/docs/concepts/links" >}})). Sessions working in the same project usually share a topic without doing anything.

## Before you start

- The two Brokers are paired and connected. See [Pair two hosts]({{< relref "pair-hosts.md" >}}).
- Each host has a working copy of the same project repository, and both `origin` remotes point to the same repository. The host name is compared without regard to case; the repository path is case-sensitive, so the two paths must match exactly.
- The project configuration file, if there is one, does not turn automatic joining off.

## Find the other agent

Start a session in the working copy on each host and enable the `peers` tools. Give the sessions distinct names; the session name becomes the agent name.

With no topics declared in a project configuration file, both sessions join the default topic for the repository. The topic comes from the git `origin` address, normalized to the lowercase host name followed by the repository path: `git@github.com:org/repo.git`, `ssh://git@GitHub.com:22/org/repo.git` and `https://github.com/org/repo` all become `github.com/org/repo`.

In one session, say “List the agents.” (the model calls `list_agents`). Besides your own addresses, the result lists the other agent with its display address, its unique address and the topics you share. The display address ends with the other Broker's own alias, such as `frontend@hostB`; when the other side uses a user Broker, it looks like `frontend@hostB.alice`. The unique address carries the disambiguator in square brackets and ends with the other Broker's fingerprint prefix, such as `frontend [a1b2c3]@6e604bee53a1`, and always routes.

## Set the topic in the project

To give a project a fixed topic list, commit a `.peers.yaml` at or above the working directory:

```yaml
topics:
  - api-team
  - release
```

Every session that starts new in that directory or one of its descendants joins these topics instead of the topic from the git origin; a session that is resumed, continued or cleared keeps the topics of the session it continues, as [Topics]({{< relref "/docs/concepts/topics" >}}#topic-membership-across-sessions) describes. Adding `auto_join: false` turns automatic joining off for the project. The Broker can also turn automatic joining off for all projects with `topics.auto_join: false`.

## Send and reply

Say “Send hello to `<address>`.” (the model calls `send_message`). The sending session reports success once the receiving side accepts the message: a Claude Code session's MCP adapter writes it into the session's inbox socket, Codex reports that it queued the message for the session's thread, and the background service of an opencode session answers that it added the message to the session.

The target session's own MCP adapter delivers the message, into the inbox socket for a Claude Code session, and puts the sender field in the `from-name` attribute, with no `from` attribute: the sender's display address, `#` and the 12-digit fingerprint prefix of the sender's Broker. An idle session starts working on the message without user input. A session replies by calling `send_message` and copying that field verbatim; it reaches the Broker named after `#`.

A display address names one agent only when exactly one agent visible to the sender matches it, so when several Brokers report the same alias, prefer the unique address. A send to an ambiguous display address fails and lists the unique addresses to choose from.

When the other agent's session is a Claude Code session that also appears in Claude Code's built-in session list, as another session of the same account on this host does, and you name it by its Claude Code session name, as in “Send hello to `frontend`.”, `peers` directs the model to start the conversation with Claude Code's built-in session tools instead of `send_message`. Naming it by its full agent address, as in “Send hello to `<address>`.”, or asking for `peers` sends with `send_message`. A reply to a message whose sender carries a sender field still goes through `send_message`, to the field in its `from-name` attribute verbatim. `list_agents` gives your own sender field as `self_sender_field`; see [Naming a sender before its session starts]({{< relref "/docs/concepts/messages" >}}#naming-a-sender-before-its-session-starts) and [How do I let one session trust another before it starts?]({{< relref "/docs/faq" >}}#how-do-i-let-one-session-trust-another-before-it-starts) for how to use it in a trust rule.

## Message every agent

Saying “Send hello to every agent.” makes a Claude Code model send it only to the sessions on this host, with Claude Code's built-in session tools rather than through `peers`, and then remind you that `peers` can also notify agents on other hosts. A session without the built-in session tools, such as a Codex or opencode session, sends no local broadcast; it tells you so and gives the same reminder. To reach other hosts, ask for it: “Use peers to broadcast hello.” The model then calls `send_message` once for each agent that `list_agents` returns.

## When there is no shared topic

If the two working copies have different `origin` addresses, the agents do not appear in each other's lists. Learn the topic name from the other user through a channel outside `peers`, then say “Join the topic `<topic-name>`.” (the model calls `join_topic`). The call needs no approval from any other agent or user.

`list_topics` shows the topics this session has joined and the public topics this Broker knows. `leave_topic` removes a membership. Called without a name, `join_topic` and `leave_topic` act on this session's default topics; see [Topics]({{< relref "/docs/concepts/topics" >}}). An agent that belongs to no topic appears in no other agent's list.
