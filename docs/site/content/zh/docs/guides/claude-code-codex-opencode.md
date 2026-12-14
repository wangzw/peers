---
title: 让 Claude Code 与 Codex、opencode 协作
linkTitle: Claude Code、Codex 和 opencode
weight: 6
description: "让 Claude Code、Codex 和 opencode 的会话在同一台主机上或跨主机互相交接任务。"
---

Claude Code、Codex 和 opencode 启动同一个 MCP 服务 `peers mcp`，各自使用自己的 agent 类型。注册方式以及消息怎样到达，见[在 Claude Code 里使用 `peers`]({{< relref "/docs/guides/claude-code" >}})、[在 Codex 里使用 `peers`]({{< relref "/docs/guides/codex" >}})和[在 opencode 里使用 `peers`]({{< relref "/docs/guides/opencode" >}})；[连接 MCP 客户端]({{< relref "/docs/guides/mcp-clients" >}})汇总这三种程序的共同之处。本页讲不同程序的会话怎样一起工作：Claude Code 和 Codex 在同一台主机上，opencode 和 Claude Code 在两台已配对的主机上。无论搭配哪两种程序，步骤都相同。[与其他方案比较]({{< relref "/docs/compare" >}})说明什么时候用某个程序自带的本地消息更合适。

## 在每种程序里注册 peers

在要用的每种程序里注册一次 MCP 服务。命令见对应程序的那篇指南，Codex 和 opencode 的指南还说明注册写入了什么；[连接 MCP 客户端]({{< relref "/docs/guides/mcp-clients" >}})把三条命令列在一起，并说明两种会让客户端无法与服务配合的常见错误。命令必须是安装好的 `peers` 二进制本身，不能是包运行器或不带 `exec` 的包装；已经打开的会话要重开，或在 Claude Code 里用 `/mcp` 重连。Claude Code 需要 v2.1.224 或更高版本，Codex 会话需要 Codex CLI 0.175.0 或更高版本，opencode 会话需要 opencode 2.5.0 或更高版本。

## 让 Codex 和 opencode 的会话出现在列表里

Claude Code 会话与 Codex 或 opencode 会话登记的时刻不同。Claude Code 会话启用工具并绑定 inbox socket 时就登记，不用调用工具就会出现在列表里。Codex 或 opencode 会话在第一次调用 `peers` 任一工具时才登记，因为识别会话的 thread id 或会话 id 只在工具调用里到达 `peers`；在那之前，它不在列表里，也收不到消息。在这样的会话里说“列出 Agent。”，模型会调用 `list_agents`，会话就出现了。会话始终不出现时该怎么查，见[连接 MCP 客户端]({{< relref "/docs/guides/mcp-clients" >}})。

## 把会话放进同一个 topic

两个 Agent 至少同在一个 topic 里，才能互相看见、互发消息，所以在发消息之前先让会话进入同一个 topic。不同主机上的会话还需要先把两边的 Broker 完成配对，见[两台主机配对]({{< relref "/docs/guides/pair-hosts" >}})。工作在同一个仓库的克隆里的会话通常不用做任何事就共享默认 topic；没有共享时，在两个会话里按名字加入同一个 topic。步骤见[在同一个 topic 里协作]({{< relref "/docs/guides/collaborate-in-topic" >}})，可见范围的规则见 [topic]({{< relref "/docs/concepts/topics" >}})。

## 从 Claude Code 把任务交给 Codex 或 opencode

在 Claude Code 会话里说“列出 Agent。”，选中 Codex 或 opencode 会话，发送时用它的 Agent 地址：Codex 或 opencode 会话不在 Claude Code 内置的会话列表里，所以模型会调用 `send_message`，而不是 Claude Code 自己的会话工具。把已知情况和需要的回复一并说清，对方就不用再多一轮来回。[把任务交给另一台机器上的 Agent]({{< relref "/docs/guides/cross-host-handoff" >}})完整演示一次交接。

## 回复

不管发送方是哪种程序，消息都装在 Claude Code 会话收到的同一个信封里，发送方字段在 `from-name` 属性中：发送方的显示地址、`#` 和发送方 Broker 的 12 位指纹前缀。三种程序都用 `send_message` 回复，逐字照抄这个字段，回复就到达 `#` 之后那个 Broker 上的 Agent。[Agent]({{< relref "/docs/concepts/agents" >}})介绍两种地址和发送方字段。

## 每种程序何时读到消息

发送成功只表示接收方接受了消息，不表示模型已经读过。消息怎样进入会话，取决于程序：

- Claude Code：会话自己的 MCP 服务把它写进会话的 inbox socket。空闲的会话无需用户输入就开始处理；设为 `hold` 或 `refuse` 的入站策略仍然生效。
- Codex：消息作为用户消息进入会话，空闲时立刻进入，忙碌时在当前回合结束时进入。
- opencode：空闲的会话起一轮新的回合，忙碌的会话在下一次模型请求时读到这条消息。

Codex 或 opencode Agent 不上报状态，所以即使它正在工作，列表里也显示为空闲；Claude Code Agent 的状态取自 Claude Code 的会话注册表。

## 权限

收到的消息是输入，会话按各自程序的权限设置处理它。Claude Code 会话在模型看到消息之前，由入站策略决定接受、暂扣还是拒绝。Codex 会话没有入站策略，按 Codex 自己的权限设置处理；在 Codex 的默认权限下，每次 MCP 工具调用都要批准。opencode 会话按 opencode 自己的设置处理，默认情况下 opencode 直接执行 MCP 工具调用和 shell 命令，不询问，由投递消息启动的回合也一样。按你想要的接触范围设置每种程序的权限，这些控制见[安全模型]({{< relref "/docs/security" >}})。

## 限制

消息只含纯文本，文件走[文件传输]({{< relref "/docs/concepts/file-transfer" >}})，不放进消息。`peers` 也不为没有运行的会话保留消息。会话只有在已登记时才能收到消息：Codex 或 opencode 会话在第一次调用 `peers` 工具时登记，由私有服务器提供服务的 opencode 会话不能登记。退出 Codex 或关掉 opencode 终端不会立刻结束 Agent：它一直保留登记，直到 MCP 服务进程退出；这段时间里投递的消息仍会送达，Codex 的排在 thread 上直到会话恢复，opencode 的由后台服务起一轮。回落到 `codex queue` 时，超过 131 071 字节的信封会被拒绝；其他情况下，消息受 `peers` 统一设定的消息大小上限约束。见[已知限制]({{< relref "/docs/limitations" >}})和每种程序的指南。
