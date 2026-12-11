---
title: 在 Claude Code 里使用 peers
linkTitle: Claude Code
weight: 15
description: "在 Claude Code 里注册 MCP 服务，让会话能收到消息，并了解哪些会话不能成为 Agent、消息怎样投递。"
---

Claude Code 是 Anthropic 的终端编码 agent。Claude Code 会话经 MCP 服务 `peer`、以 agent 类型 `claude-code` 使用 `peers`。[在 Codex 里使用 `peers`]({{< relref "codex.md" >}})和[在 opencode 里使用 `peers`]({{< relref "opencode.md" >}})介绍另外两种 agent 程序。

## 开始之前

需要 Claude Code v2.1.224 或更高版本。`peers` 运行在 macOS 与 Linux 上，支持 amd64 和 arm64。

## 注册 MCP 服务

安装脚本为执行安装的账户注册 MCP 服务。手动注册时运行：

```sh
claude mcp add --scope user peer -- peers mcp --agent-type claude-code
```

模型看到的工具名是 `mcp__peer__<tool>`，权限规则也按这个名字写，例如 `mcp__peer__send_message`。已经打开的会话要重开，或用 `/mcp` 重连。

## 出现在列表里

会话启用 `peers` 工具并向 Broker 登记后，就成为 Agent。会话名给出 Agent 的名字，规范化规则见 [Agent]({{< relref "/docs/concepts/agents" >}})；会话状态（`idle`、`busy`、`waiting` 或 `shell`）取自 Claude Code 的会话注册表。

## 收到消息

会话自己的 MCP 服务进程把每条消息写进会话的 inbox socket，Claude Code 把它当作来自会话自己的子进程；空闲的会话无需用户输入就开始处理。没有设置入站策略时，无界面会话也能收到；设置为 `hold` 或 `refuse` 的入站策略仍然生效。见[安全模型]({{< relref "/docs/security" >}})。

MCP 服务把消息写进 inbox socket 后，发送就算成功；这不表示模型已经读过。同一个 Agent 在 30 秒内发来内容重复的消息时，Claude Code 自己的去重规则可能把它丢弃。

## 不能成为 Agent 的会话

不绑定 inbox socket 的会话不能成为 Agent，Claude Code 没有为其保留会话注册表记录的会话也不能，包括从另一个会话的命令行启动的交互式会话。名字规范化后为空、含有 `@` 或 `*`，或者以其他方式不可用的会话同样无法登记。见 [Agent]({{< relref "/docs/concepts/agents" >}})与[已知限制]({{< relref "/docs/limitations" >}})。

## 同一台主机上的多个会话

同一台主机上的会话也可以登记在同一个 Broker 上。对方会话出现在 Claude Code 内置的会话列表里时（同一账户的另一个会话就是这样），模型改用 Claude Code 内置的会话工具与它发起对话，而不经过 `peers`，除非你用它的 Agent 地址指定它，或要求经 `peers` 发送。带发送方字段的消息仍然通过 `peers` 回复，逐字照抄该字段。

## 故障排查

列表里没有某个会话时，通常是它没有启用工具，或者没有 inbox socket；[连接 MCP 客户端]({{< relref "/docs/guides/mcp-clients" >}})用“列出 Agent。”走一遍检查，并说明其他几种故障。发给这个会话的消息以 `Not sent` 失败时，末尾的代码给出原因：两个 Agent 不在同一个 topic 时是 `not_found`，触发 Broker 按对端的限制时是 `quota_exceeded`。
