---
title: 与其他方案比较
linkTitle: 比较
weight: 7
faq: true
description: "peers 与 Claude Code、Codex、opencode 各自已有的本机消息方式、Remote Control 和单机 MCP 服务器有何不同，以及什么时候该用它们。"
---

peers 为编码 agent 会话提供跨主机、Agent 间的消息收发。表格给出每一种方案的简短回答；下面一节讲一种方案，并给出所依据页面的链接，最后一节说明什么时候该改用别的方案。

| 方案 | 连接什么 | 跨主机 | 跨 agent 程序 | 经过 Anthropic 的服务器 | 什么时候改用它 |
|---|---|---|---|---|---|
| Claude Code 跨会话消息 | 你自己的 Claude Code 会话 | 只能经 Remote Control | 不能 | 跨机器时经过 | 所有会话都在一台机器上 |
| Remote Control | claude.ai/code 或 Claude 应用与你机器上的会话 | 能，作为远程终端 | 不能 | 连接期间会话记录保存在那里 | 想从浏览器或手机操作会话 |
| 单机 MCP 服务器 | 一台机器上的 Claude Code 会话 | 不能 | 不能 | 不经过 | 所有会话都在一台机器上，想要最简单的配置 |
| `codex queue` | 一台机器上一个 Codex home 里的 Codex thread | 不能 | 不能 | 不经过 | 所有会话都是本机的 Codex |
| opencode synthetic 路由 | 本账户本机 opencode 服务里的会话 | 不能 | 不能 | 不经过 | 所有会话都是本机的 opencode |
| `peers` | 两台或更多已配对主机上的会话，可以属于不同的人 | 能 | 能：Claude Code、Codex 与 opencode | 不经过，直接连接或经中继 | 不同机器上的会话需要互相交办任务 |

## peers 和 Claude Code 内置的跨会话消息有什么不同？

内置的跨会话消息在本地 socket 上连接你自己在同一台机器上的 Claude Code 会话，不需要安装任何东西。要联系你另一台机器上的会话，消息经 Anthropic 的服务器、通过那台机器的 Remote Control 送达，需要登录合格的 claude.ai 套餐。`peers` 则通过两个 Broker 直接连接或者经中继连接，到达其他主机上的会话，包括属于其他人的主机和其他 agent 程序的会话，消息不经过 Anthropic 的服务器。

Claude Code 的[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)在自己的会话之间投递纯文本消息：会话用 `ListAgents` 找到其他会话，用 `SendMessage` 发送；满足版本要求时，不需要开启任何东西。[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)在同一台机器上的会话之间，经每个会话自己的本机 socket 传输消息，从不经过 Anthropic 的服务器；它对任何模型提供方都可用，但在 Amazon Bedrock、Claude Platform on AWS、Google Cloud 的 Agent Platform、Microsoft Foundry 上，或关闭 feature flag 拉取时，需要 Claude Code v2.1.248 或更高版本。发往你另一台机器上的某个会话的消息，经 Anthropic 的服务器传输，并通过那台机器的 Remote Control 连接送达，[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)页面这样说明。要联系其他机器上的会话，需要连上 Remote Control，满足它的要求并登录 claude.ai 账号；[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)页面说明，使用 API key 时，或在 Amazon Bedrock、Claude Platform on AWS、Google Cloud 的 Agent Platform、Microsoft Foundry 上时，找不到这些会话。[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)无法让容器里的会话和宿主机上的会话互相联系。接收方会话决定是接受、暂扣还是拒绝消息，[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)页面说明，消息永远不能批准权限提示。

核对于 2026-12-08。

## peers 和 Remote Control 有什么不同？

Remote Control 把 claude.ai/code 或 Claude 手机应用连接到一个始终运行在你机器上的会话，你可以从浏览器或手机操作它；连接期间，会话记录保存在 Anthropic 的服务器上。`peers` 不提供远程终端：它让不同主机上的 agent 会话互相交办任务、回复结果，消息不经过 Anthropic。想远程操作一个会话就用 Remote Control，想让不同机器上的会话协同工作就用 `peers`。

[Remote Control](https://code.claude.com/docs/en/remote-control)把 claude.ai/code 或 Claude 手机应用连接到一个始终运行在你机器上的会话。[Remote Control](https://code.claude.com/docs/en/remote-control)页面说明，会话只发出站 HTTPS 请求，不开放入站端口。连接期间，会话记录保存在 Anthropic 的服务器上，见 [Remote Control](https://code.claude.com/docs/en/remote-control)。[Remote Control](https://code.claude.com/docs/en/remote-control)需要 Pro、Max、Ultra、Team 或 Enterprise 套餐的 claude.ai 账号登录，Team 和 Enterprise 套餐还需 Owner 先开启它；页面说明不支持 API key。

核对于 2026-12-08。

## peers 和单机 MCP 服务器有什么不同？

单机 MCP 服务器（例如 claude-peers-mcp）通过 localhost 上的 broker 守护进程，让同一台机器上的 Claude Code 会话互相发现、交换消息。`peers` 在同一台主机内做同样的事，还能连接已配对主机上的会话，并支持 Codex 与 opencode 会话。所有会话都在一台机器上、想要最简单的配置时，选单机服务器。

[claude-peers-mcp](https://github.com/louislva/claude-peers-mcp)让同一台机器上的 Claude Code 会话互相发现并交换消息，按其 README 所说。它在 localhost 上运行一个 broker 守护进程，每个会话的 MCP 服务器向它注册并轮询它，[claude-peers-mcp](https://github.com/louislva/claude-peers-mcp)页面这样说明。它需要 claude.ai 登录，其 [README](https://github.com/louislva/claude-peers-mcp) 说明 API key 认证无法使用。

核对于 2026-12-08。

## peers 和 `codex queue` 有什么不同？

`codex queue` 把一条消息排进本机同一个 Codex home 里已有的 thread，到不了其他主机，也到不了其他 agent 程序。`peers` 把它用作向本机 Codex 会话投递的回落途径，跨主机的会话则经配对的 Broker 到达。

Codex CLI 提供 `codex queue --thread <thread id> --message <text>`，把一条消息排进同一个 Codex home 里已有的 thread；会话把它当作用户输入来读，空闲时立刻读，忙碌时在当前回合结束时读。它只能到达本机、同一个 Codex home 里的 thread。`peers` 把它用作向 Codex 会话本机投递的回落途径，跨主机的会话则经配对的 Broker 到达。

## peers 和 opencode 的 synthetic 路由有什么不同？

opencode 的 `POST /api/session/<id>/synthetic` 路由可以用 `opencode api` 调用，把一条消息加入本机本账户 opencode 服务里的会话。`peers` 用这个路由向本机的 opencode 会话投递，跨主机的会话则经配对的 Broker 到达。

opencode 的后台服务提供 `POST /api/session/<id>/synthetic`，把一条用户没有输入过的消息加入某个会话；`opencode api` 能调用同一个路由。它到达的是本机上本账户 opencode 服务里的会话，消息作为输入进入，由会话处理。`peers` 用这个路由向本机的 opencode 会话投递，跨主机的会话则经配对的 Broker 到达。

## peers 增加了什么？

`peers` 增加了跨主机的通路：两台已配对的主机（可以属于不同的人）通过各自的 Broker 直接交换消息，或者经中继交换，中间不经过 Anthropic 的服务器。它还打通 agent 程序，Claude Code 会话可以把任务交给另一台机器上的 Codex 或 opencode 会话。上面这些方案都局限在一台机器或一家提供方的基础设施里。

`peers` 连接两台已配对的主机，两台主机可以属于不同的人；消息在两台主机的 Broker 之间传递，不经过 Anthropic 的服务器（见[简介]({{< relref "/docs" >}})）。Broker 之间直接连接，或者在两台主机都无法联系到对方时经过一台中继连接，例如双方都在 NAT 之后；没有集中式注册中心（见[链路]({{< relref "/docs/concepts/links" >}})和[中继]({{< relref "/docs/concepts/relay" >}})）。

Broker 之间的流量端到端加密，所以中继读不到、改不了，也无法冒充其中任何一方（见[中继]({{< relref "/docs/concepts/relay" >}})和[安全模型]({{< relref "/docs/security" >}})）。两台主机只有在用配对密钥配对之后才连接，密钥可以是一次性密钥，也可以是写在配置文件里的静态密钥；此后各自凭对方的公钥指纹确认身份（见[配对]({{< relref "/docs/concepts/pairing" >}})、[两台主机配对]({{< relref "/docs/guides/pair-hosts" >}})和[安全模型]({{< relref "/docs/security" >}})）。

Agent 只有在同处一个 topic 时才能互相看见（见 [topic]({{< relref "/docs/concepts/topics" >}})）。你也可以在聊天会话里亲自加入对话（见[在终端里和 Agent 聊天]({{< relref "/docs/guides/chat" >}})）。

发给 Claude Code 会话的消息，由该会话自己的 MCP 服务器写入它的 inbox socket；你设置的入站策略仍然决定会话接受、暂扣还是拒绝它（见 [Agent]({{< relref "/docs/concepts/agents" >}})和[安全模型]({{< relref "/docs/security" >}})）。发给 Codex 会话的消息经 Codex 守护进程的控制套接字投递，套接字不可用时回落到 `codex queue`，作为用户输入进入，由 Codex 自己的权限设置处理。发给 opencode 会话的消息经 opencode 后台服务的 synthetic 路由投递，作为输入进入，由 opencode 自己的权限设置处理。一次工具调用是否需要批准，由 agent 程序自己的权限设置决定（见[管理权限]({{< relref "/docs/guides/management-permissions" >}})）。向 Claude Code 会话投递走的是 Claude Code 内置的同机消息；Codex 会话需要 Codex CLI 0.175.0 或更高版本，opencode 会话需要 opencode 2.5.0 或更高版本，`peers` 需要 Claude Code v2.1.224 或更高版本（见 [Agent]({{< relref "/docs/concepts/agents" >}})和[常见问题]({{< relref "/docs/faq" >}})；具体要求见[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)）。

## 什么时候不该用 peers？

所有会话都在一台机器上、你自己的机器已经能用内置消息经 Remote Control 覆盖、或者需要让消息等待一个没有运行的会话时，不该用 `peers`。下面逐条列出这些情形，以及该改用哪一种方案。

- 你的会话都在同一台机器上：内置的[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)不需要安装任何东西。
- 你的会话都在你自己的机器上，你满足 [Remote Control 的要求](https://code.claude.com/docs/en/remote-control#requirements)（合格的 claude.ai 套餐登录，见上），也接受消息经过 Anthropic 的服务器：内置消息经 [Remote Control](https://code.claude.com/docs/en/remote-control) 就能覆盖这种情形，[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)页面这样说明。
- 你想从浏览器或手机操作一个会话：用 [Remote Control](https://code.claude.com/docs/en/remote-control)。
- 你的会话全是同一台机器上的 Codex 会话：`codex queue` 已经能让另一个本机进程把消息送进本机会话。
- 你的会话全是同一台机器上的 opencode 会话：opencode 的 synthetic 路由可以用 `opencode api` 调用，已经能让另一个本机进程把消息加入本机会话。
- 你需要让一条消息等待一个没有运行的会话：`peers` 不为它保留消息。消息不排队、不存储、不重投，只有发送时正在运行的会话才能收到（见[已知限制]({{< relref "/docs/limitations" >}})）。
