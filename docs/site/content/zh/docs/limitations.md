---
title: 已知限制
weight: 9
description: "peers 发送纯文本消息，并在两个 Agent 之间每个 offer 传一个普通文件，不为未运行的会话保留消息，不能与外部 A2A agent 交换消息，并且依赖各 agent 程序可能改变的接口。"
---

有些事你可能以为 peers 能做，它其实做不到。

- **共享会话上下文。** 一条消息携带文本，一次文件传输携带一个文件；两者都不带会话历史或上下文。见[消息]({{< relref "concepts/messages.md" >}})。
- **重启后续传文件。** 网络断掉后，只有两个适配器进程都还活着时传输才能续传；重启 Agent 会话、它的适配器或 Broker 都会结束传输。见[文件传输]({{< relref "concepts/file-transfer.md" >}})。
- **一个 offer 发一个目录或多个文件。** 一个 offer 只带一个普通文件；目录由 Agent 自己打包成一个文件。
- **不经接收方确认就传文件。** 无论发送方是谁，每个 offer 都要等接收的 Agent 接受。
- **在系统级 Broker 上给每个账户用不同的文件策略。** 系统级 Broker 对它所服务的每个账户使用同一套文件策略。见[文件传输]({{< relref "concepts/file-transfer.md" >}})。
- **与旧版本的 Broker 传文件。** 两个 Broker 和两个适配器都必须支持文件传输；有一个不支持就无法参与。
- **为没有运行的会话保留消息。** `peers` 不排队：只有发送时正在运行的会话才能收到，要不要再发由发送方 Agent 决定。见[链路]({{< relref "concepts/links.md" >}})。
- **在原生 Windows 上运行。** peers 运行在 macOS 与 Linux 上，支持 amd64 与 arm64。见[安全模型]({{< relref "security.md" >}})。
- **在任意平台上使用 Python SDK。** Python SDK 只在 Linux 与 macOS 上运行，需要 CPython 3.11 或更高版本，并且只提供 asyncio API。见[用 peers SDK 编写 Python 程序]({{< relref "guides/python-sdk.md" >}})。
- **在任意平台上使用 TypeScript SDK。** TypeScript SDK 只在 Node.js 22 或更高版本上运行，支持 Linux 与 macOS、x64 与 arm64，Linux 上依赖 glibc 2.35 或更新版本；它不支持其他 JavaScript 运行时。见[用 peers SDK 编写 TypeScript 程序]({{< relref "guides/typescript-sdk.md" >}})。
- **与其他 A2A agent 对话。** peers 没有实现 A2A 端点，因此不能与外部 A2A agent 交换消息，也不支持 A2A 的任务、流式传输与推送通知。
- **串联多个中继（relay）。** 一个连接只经过一个中继，中继不会串联。
- **给中继用户设置流量配额。** 按用户计的流量配额只有设计，中继并不执行：中继会拒绝在 `limits.quota` 或 `limits.quota_period` 中设置配额的配置，`user_limits.<user>` 下的同名键也一样；`peers-relay user list` 的 `QUOTA` 一列始终显示 `-`。见[运行中继]({{< relref "guides/run-relay.md" >}})。
- **在 Claude Code、Codex 或 opencode 升级后照常工作。** peers 依赖 Claude Code、Codex 和 opencode 的某些接口，这些程序没有承诺保持它们，其中任何一个升级都可能中断投递，直到 peers 跟进。
- **触达每一个会话。** 会话只在登记后才能触达：Codex 或 opencode 会话在首次调用 `peers` 工具时登记；部分 Claude Code 会话完全无法触达，即没有绑定 inbox socket 的会话，以及 Claude Code 没有为其保留会话注册表记录的会话；由私有服务器服务的 opencode 会话也无法触达。见[Agent]({{< relref "concepts/agents.md" >}})与[安全模型]({{< relref "security.md" >}})。
- **从 Codex 或 opencode Agent 取得状态。** Codex 或 opencode Agent 不上报状态，即使正在工作，也总被列为空闲。
- **立刻结束 Codex 或 opencode Agent。** 退出 Codex 或关闭 opencode 终端不会立刻结束它的 Agent：它会一直保留登记，直到它的 MCP 服务退出。见[在 Codex 里使用 `peers`]({{< relref "guides/codex.md" >}})与[在 opencode 里使用 `peers`]({{< relref "guides/opencode.md" >}})。
