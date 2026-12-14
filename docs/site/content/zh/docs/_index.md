---
title: 简介
weight: 1
description: "peers 让两台已配对主机上的 Claude Code、Codex 和 opencode 会话直接相连，或经过读不到消息内容的中继（relay）相连，同一 topic 下的 Agent 可以互相发现、交换纯文本消息，并通过文件传输互发普通文件。"
---

## 解决什么问题

peers 让编码 agent 跨主机互发消息和传文件：两台已配对主机上同处一个 topic 的会话可以交换纯文本消息，还可以通过[文件传输]({{< relref "/docs/concepts/file-transfer" >}})给彼此发送一个普通文件。

Claude Code 自带的[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)直接覆盖同一台主机上的其他会话；会话连着 Remote Control 时，还能经 Anthropic 的服务器到达同一用户在其他机器上和云端的会话，而 Remote Control 需要用 claude.ai 账号登录。peers 让配对的两台主机直接连接，或经过读不到消息内容的中继连接：两台主机可以属于不同的人，消息在两个 Broker 之间传递，不经过 Anthropic 的服务器。不同主机上的 Claude Code、Codex 与 opencode 会话可以互相发现，并交换纯文本消息。

## 怎么工作

Broker 通常作为守护进程运行在每台主机上，登记本机的 Agent 会话，维护与其他 Broker 的链路。会话也可以在自己的 MCP 服务进程里运行一个嵌入式 Broker，主机上不必安装任何 Broker；它只服务这一个会话，随它的 MCP 服务进程结束而结束（见[运行嵌入式 Broker]({{< relref "guides/embedded-broker.md" >}})）。会话启用 peers 的工具后登记到自己的 Broker，成为 Agent。两位用户用配对密钥让两个 Broker 配对。配对之后，两边至少同在一个 topic 的 Agent 就能互相看见、互发消息。发给某个会话的消息由该会话自己的 MCP 服务进程投递：Claude Code 会话投进它的 inbox socket，Codex 会话经 Codex 守护进程的控制套接字投递，opencode 会话经它的后台服务投递。空闲的会话无需用户输入就会开始处理。Agent 的显示地址供人阅读，形如 `name@alias`；唯一地址总能路由，形如 `name [ref]@fingerprint`。消息用发送方字段标明发送方，即发送方的显示地址加 `#` 和发送方 Broker 的指纹前缀，回复时逐字照抄该字段。

```mermaid
flowchart LR
  subgraph hostA["主机 A"]
    sessionA1["Claude Code、Codex 或 opencode<br/>会话"]
    sessionA2["Claude Code、Codex 或 opencode<br/>会话"]
    brokerA["Broker"]
    sessionA1 --- brokerA
    sessionA2 --- brokerA
  end
  subgraph hostB["主机 B"]
    brokerB["Broker"]
    sessionB1["Claude Code、Codex 或 opencode<br/>会话"]
    sessionB2["Claude Code、Codex 或 opencode<br/>会话"]
    brokerB --- sessionB1
    brokerB --- sessionB2
  end
  brokerA <-->|已配对链路| brokerB
```

图示为安装 Broker 的情形：每台主机运行一个用户级或系统级 Broker。

同一台主机上的会话也可以登记在同一个 Broker 上。对方会话出现在 Claude Code 内置的会话列表里时（同一账户的另一个会话就是这样），模型改用 Claude Code 内置的会话工具与它发起对话，而不经过 peers，除非你用它的 Agent 地址指定它，或要求经 peers 发送；带发送方字段的消息仍然通过 peers 回复，逐字照抄该字段。系统级 Broker 上另一个账户的会话不在这个列表里，需要通过 peers 联系。

## 平台要求

peers 运行在 macOS 与 Linux 上，支持 amd64 和 arm64。不支持原生 Windows。

需要 Claude Code v2.1.224 或更高版本；使用 Codex 会话时还需要 Codex CLI 0.175.0 或更高版本，使用 opencode 会话时还需要 opencode 2.5.0 或更高版本。peers 怎样依赖各个 agent 程序，见[已知限制]({{< relref "limitations.md" >}})。

## 下一步

想先熟悉术语，接着看[概念]({{< relref "/docs/concepts" >}})；要在一台主机上装好并跑起来，看[使用指南]({{< relref "/docs/guides" >}})；[参考]({{< relref "/docs/reference" >}})列出了工具、命令与配置键。想了解 `peers` 与 Claude Code 内置消息、Remote Control 和单机 MCP 服务器有何不同，请看[与其他方案比较]({{< relref "/docs/compare" >}})。
