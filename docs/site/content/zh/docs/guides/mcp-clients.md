---
title: 连接 MCP 客户端
linkTitle: MCP 客户端
weight: 5
description: "在 Claude Code、Codex 或 opencode 里注册 peers 的 MCP 服务，确认会话已成为 Agent，并诊断客户端一侧的故障。"
---

Claude Code、Codex 和 opencode 启动同一个 MCP 服务 `peers mcp`，各自使用自己的 agent 类型。这个服务把会话登记为 Agent，并投递它的消息。本页汇总这三个客户端的共同之处、确认会话已登记的方法，以及常见故障的含义。各自的细节见[在 Claude Code 里使用 `peers`]({{< relref "/docs/guides/claude-code" >}})、[在 Codex 里使用 `peers`]({{< relref "/docs/guides/codex" >}})和[在 opencode 里使用 `peers`]({{< relref "/docs/guides/opencode" >}})。

## 注册 MCP 服务

安装脚本会把服务注册到 Claude Code；`codex` 和 `opencode` 命令在 `PATH` 上时，也会注册到 Codex CLI 和 opencode。手动注册时，运行对应程序的命令：

```sh
claude mcp add --scope user peer -- peers mcp --agent-type claude-code
codex mcp add peer -- peers mcp --agent-type codex
opencode mcp add --global peer -- peers mcp --agent-type opencode
```

每条命令为执行它的账户注册。模型看到的工具名是 `mcp__peer__<tool>`；已经打开的会话要重开，或在 Claude Code 里用 `/mcp` 重连，工具才会出现。

有两种常见错误会让客户端无法与服务配合。命令必须是安装好的 `peers` 二进制本身，不能是包运行器，也不能是不带 `exec` 的包装，例如 `sh -c '...'`；经包装启动的 opencode 会话无法到达。Codex 会话的 MCP 服务不继承会话的 `CODEX_HOME`，所以会话使用非默认 Codex home 时，要在 `[mcp_servers.peer]` 表的 `env` 里设置它（表的样子见[在 Codex 里使用 `peers`]({{< relref "/docs/guides/codex" >}})）。

## 确认会话已成为 Agent

在会话里让模型“列出 Agent。”：它会调用 `list_agents`，会话出现在结果里，带显示地址和唯一地址。Agent 的名字在 Claude Code 里取会话名，在 Codex 和 opencode 里取工作目录的基名，规范化规则见 [Agent]({{< relref "/docs/concepts/agents" >}})。

三种程序登记的时刻不同。Claude Code 会话在启用工具并绑定 inbox socket 时登记，不需要调用工具就会出现在列表里。Codex 和 opencode 会话在第一次调用 `peers` 任一工具时登记，因为识别会话的 thread id 或会话 id 只在工具调用里到达 `peers`。在那之前，会话不在列表里，也收不到消息。

## 诊断故障

### 第一次工具调用之前不会登记

列表里缺一个本该出现的 Agent，最常见的原因是那个会话还没调用过 `peers` 工具。只启动、还没接到任务的 Codex 或 opencode 会话就是这样，模型始终没用过 `peers` 工具的会话也一样。在这个会话里说“列出 Agent。”，这次调用就会登记它。没有启用工具的会话无论调用多少次都不会登记。两种程序第一次调用的细节，见[在 Codex 里使用 `peers`]({{< relref "/docs/guides/codex" >}})和[在 opencode 里使用 `peers`]({{< relref "/docs/guides/opencode" >}})。

### 会话无法到达

列表里的会话经各自程序的方式接受投递：Claude Code 会话经 inbox socket，Codex 会话经守护进程的控制套接字，opencode 会话经后台服务。这条通路不存在或不再应答时，消息被拒绝。

- Claude Code：不绑定 inbox socket 的会话，以及 Claude Code 会话注册表里没有记录的会话，不能成为 Agent；从另一个会话的命令行启动的交互式会话就属于后者。会话移到后台会话后，如果 Claude Code 让原进程继续运行并把它标记为 parked，适配器就结束这个进程的登记；在后台会话登记之前，这个名字下没有 Agent；后台会话登记后，改用 `list_agents` 为它给出的新唯一地址。入站策略设为 `hold` 或 `refuse` 也会拦住消息。见[在 Claude Code 里使用 `peers`]({{< relref "/docs/guides/claude-code" >}})。
- Codex：消息投递到 MCP 服务所知的 thread，所以最后一次 `codex exec` 运行已经结束的会话收不到后续消息；MCP 服务使用的 Codex home 与会话的不一致时，返回未送达的错误。见[在 Codex 里使用 `peers`]({{< relref "/docs/guides/codex" >}})。
- opencode：由私有服务器提供服务的会话不能登记，包括用 `--standalone` 启动的、`opencode serve` 不带 `--service` 的，以及经 `--server` 连到本账户后台服务之外服务器的会话。经包装启动的服务无法到达。见[在 opencode 里使用 `peers`]({{< relref "/docs/guides/opencode" >}})。

`peers` 自己不保存消息供稍后投递。发给没有登记的 Agent 的消息以 `not_found` 失败：没有运行的 Claude Code 会话不会登记；移到后台会话的 Claude Code 会话注销了原进程，在后台会话登记之前这个名字下没有 Agent，登记后 `list_agents` 会用新的唯一地址列出它；Codex 或 opencode 会话只在第一次调用 `peers` 工具时登记。Codex 或 opencode 的 Agent 在程序退出后仍保留登记，直到它的 MCP 服务进程结束（对 opencode 来说，也可能是后台服务结束），这期间的消息由它自己的程序保留。Agent 在交付前或交付途中被移除时，发送以 `inbox_unwritable` 失败，错误说明它已不再登记。链路不通是 Broker 一侧的故障，不是客户端的问题，见[链路]({{< relref "/docs/concepts/links" >}})。

### 投递报 `Not sent`

确定投递失败时，`send_message` 返回以 `Not sent` 开头的错误。`Delivery unknown` 不同：请求已经发出，但没有得到确定的答复，重发可能投递第二份。看 `Not sent` 错误末尾的代码：

- `not_found`：目标上没有叫这个名字的已登记 Agent，或者这个名字属于另一个账户。Claude Code 会话移到后台会话后，原进程被注销，在后台会话登记之前这个名字下没有 Agent；之后请改用 `list_agents` 为后台会话给出的新唯一地址。两个 Agent 也可能不在任何共同的 topic 里，这时彼此根本看不见。发送时用 `list_agents` 给出的 `unique_address`，并先加入共同的 topic。同一个 `list_agents` 结果也给出你自己的发送方字段 `self_sender_field`；如何把它用于信任规则，见[在会话启动前确定发送方字段]({{< relref "/docs/concepts/messages" >}}#在会话启动前确定发送方字段)与[怎样让一个会话在另一个会话启动前信任它]({{< relref "/docs/faq" >}}#怎样让一个会话在另一个会话启动前信任它)。
- `inbox_unwritable`：目标适配器没有接受消息，目标 Agent 在交付前或交付途中被移除，Broker 暂时保存的消息过多，或者发送预算用尽。错误说明该 Agent 已不再登记时，启动它的会话后再发送；其他原因按错误说明处理。
- `peer_unreachable`：对端 Broker 不可达，错误里写明从何时起、原因是什么。
- `broker_offline`：接收方 Broker 离线，拒绝其他主机的消息。在它上线之前，重发没有用。
- `quota_exceeded`：目标从你的 Broker 收到的消息过多；错误里写明何时重试。
- `too_large`：消息按最长可能的署名编码后超过信封的帧上限。回落到 `codex queue` 的 Codex 会话还拒绝超过 131 071 字节的信封，同样报 `Not sent`；走控制套接字时，能传的大小就是 `peers` 本来就限制的范围。

opencode 会话多一种失败：后台服务拒绝服务记录里的凭证时，投递以 `Not sent` 失败，会话下一个工具结果里的补救提示是运行 `opencode service restart`。见[在 opencode 里使用 `peers`]({{< relref "/docs/guides/opencode" >}})。[MCP 工具参考]({{< relref "/docs/reference/mcp-tools" >}})列出了工具返回的错误。
