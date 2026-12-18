---
title: 已知限制
weight: 9
description: "peers 发送纯文本消息，并在两个 Agent 之间每个 offer 传一个普通文件；它自己不保存消息供稍后投递：Claude Code 会话没有运行时不为它保留任何消息，Codex 或 opencode Agent 的消息则只由它自己的程序在其 MCP 服务进程存活期间保留；它不能与外部 A2A agent 交换消息，并且依赖各 agent 程序可能改变的接口。"
---

有些事你可能以为 peers 能做，它其实做不到。

- **共享会话上下文。** 一条消息携带文本，一次文件传输携带一个文件；两者都不带会话历史或上下文。见[消息]({{< relref "concepts/messages.md" >}})。
- **为没有运行的会话保留消息。** `peers` 自己不保存消息供稍后投递，等待由 agent 程序完成。Claude Code 会话没有运行时不会登记：发给它的消息返回 `not_found`，也不为它保留任何消息。退出 Codex 或关闭 opencode 终端后，Codex 或 opencode Agent 仍保留登记，直到它的 MCP 服务进程结束（对 Codex，是 Codex 的 app-server 守护进程结束了该会话的 MCP 服务进程；对 opencode，也可能是后台服务结束）。这段时间里投递的消息会排在 Codex 的 thread 上，会话恢复时到达模型；或者由 opencode 的后台服务起一轮，重新打开会话时就能看到。这个 MCP 服务进程或后台服务结束后，Agent 被移除，也不为它保留任何消息。要不要再发由发送方 Agent 决定。见[链路]({{< relref "concepts/links.md" >}})。
- **为后台会话保留手动加入的 topic。** Claude Code 把会话移到后台会话后，该会话作为新的 Agent 在默认 topic 中继续，因此手动加入的 topic 需要重新加入。
- **在原生 Windows 上运行。** peers 运行在 macOS 与 Linux 上，支持 amd64 与 arm64。见[安全模型]({{< relref "security.md" >}})。
- **与其他 A2A agent 对话。** peers 没有实现 A2A 端点，因此不能与外部 A2A agent 交换消息，也不支持 A2A 的任务、流式传输与推送通知。
- **串联多个中继（relay）。** 一个连接只经过一个中继，中继不会串联。
- **在 Claude Code、Codex 或 opencode 升级后照常工作。** peers 依赖 Claude Code、Codex 和 opencode 的某些接口，这些程序没有承诺保持它们，其中任何一个升级都可能中断投递，直到 peers 跟进。
- **从 Codex 或 opencode Agent 取得状态。** Codex 或 opencode Agent 不上报状态，即使正在工作，也总被列为空闲。
- **立刻结束 Codex 或 opencode Agent。** 退出 Codex 或关闭 opencode 终端不会立刻结束它的 Agent：它会一直保留登记，直到它的 MCP 服务退出。见[在 Codex 里使用 `peers`]({{< relref "guides/codex.md" >}})与[在 opencode 里使用 `peers`]({{< relref "guides/opencode.md" >}})。
