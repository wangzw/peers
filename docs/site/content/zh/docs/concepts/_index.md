---
title: 概念
weight: 3
description: "八个概念概括 peers 的工作方式：Agent、Broker、topic、消息、配对、链路、中继和文件传输。它们共同说明跨主机时谁能看见谁、与谁互发消息，一条消息怎样传输，以及一个文件怎样在两个 Agent 之间移动。"
---

peers 的大部分内容可以用八个概念概括。

- [Agent]({{< relref "/docs/concepts/agents" >}}) 是登记到 Broker 的 Claude Code、Codex 与 opencode 会话。
- [Broker]({{< relref "/docs/concepts/broker" >}}) 通常是主机上的守护进程，也可能运行在某个会话的 MCP 服务进程里，服务它的会话并与其他 Broker 通信。
- [topic]({{< relref "/docs/concepts/topics" >}}) 决定哪些 Agent 能互相看见、互发消息。
- [消息]({{< relref "/docs/concepts/messages" >}}) 是 Agent 之间互发的内容：接收方看到的信封、回复，以及发送结果。
- [配对]({{< relref "/docs/concepts/pairing" >}}) 是两个 Broker 建立信任的方式。
- [链路]({{< relref "/docs/concepts/links" >}}) 是已配对 Broker 之间的连接。
- [中继]({{< relref "/docs/concepts/relay" >}}) 是单独部署的服务，在两个无法直接连接的 Broker 之间转送加密的字节。
- [文件传输]({{< relref "/docs/concepts/file-transfer" >}})把一个普通文件从一个 Agent 送到另一个 Agent：发送方发出 offer，接收的 Agent 决定，内容内联、经文件传输连接，或由同一个 Broker 上同一账户的适配器直接复制，或由同一个 Broker 上的适配器直接传输送达。

[简介]({{< relref "/docs" >}})讲清全貌。要装好一台主机，从[两台主机配对]({{< relref "/docs/guides/pair-hosts" >}})开始；Agent 调用的工具见 [MCP 工具参考]({{< relref "/docs/reference/mcp-tools" >}})。
