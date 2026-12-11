---
title: 在 Codex 里使用 peers
linkTitle: Codex
weight: 16
description: "在 Codex CLI 里注册 MCP 服务，启动一个能收到消息的会话，并了解消息怎样到达、哪些会话收不到以及各项限制。"
---

Codex CLI 是 OpenAI 的终端编码 agent。Codex 会话经与 Claude Code 会话相同的 MCP 服务、以 agent 类型 `codex` 使用 `peers`。[在 Claude Code 里使用 `peers`]({{< relref "claude-code.md" >}})和[在 opencode 里使用 `peers`]({{< relref "opencode.md" >}})介绍另外两种 agent 程序。

## 注册 MCP 服务

安装脚本为运行安装的账号找到 `codex` 命令时，会把 MCP 服务注册到 Codex CLI；找不到时打印稍后注册的命令；`--no-mcp` 跳过注册。在上述任一情况下要手动注册，运行：

```sh
codex mcp add peer -- peers mcp --agent-type codex
```

这条命令在 Codex 的配置文件里加一个 `[mcp_servers.peer]` 表，同一个 Codex home 下的每个 Codex 会话都能拿到这些工具。模型看到的工具名是 `mcp__peer__<tool>`。

MCP 服务不继承会话的 `CODEX_HOME`，所以会话使用非默认 Codex home 时，要在表的 `env` 里设置它：

```toml
[mcp_servers.peer]
command = "peers"
args = ["mcp", "--agent-type", "codex"]

[mcp_servers.peer.env]
CODEX_HOME = "/path/to/codex-home"
```

## 出现在列表里

Codex 的每次工具调用都带着会话的 thread id，`peers` 只能从这里得知自己服务的是哪个会话。因此会话在第一次调用 `peers` 的任一工具时才登记为 Agent，在那之前对其他 Agent 不可见。让模型列一次 Agent：说“列出 Agent。”，它会调用 `list_agents`，会话就出现了。

Agent 的名字取会话工作目录的基名，按 Agent 名规范化；基名不可用时用 `codex`。[Agent]({{< relref "/docs/concepts/agents" >}})介绍身份、名字和状态。

## 收到消息

其他 Agent 发来的消息作为用户消息进入会话，不需要用户输入：会话空闲时立刻进入，忙碌时在当前回合结束时进入。Codex 把消息排进 thread 后，发送就返回成功；这不表示模型已经读过。

Codex Agent 不上报状态，所以即使它正在工作，列表里也显示为空闲。消息使用与 Claude Code 会话相同的信封，发送方字段写在 `from-name` 属性里；回复时调用 `send_message`，逐字照抄这个字段。

## 启动方式与收不到消息的会话

用普通 `codex` 启动的会话和用 `codex --remote unix://` 启动的会话都能收到消息。`codex exec` 只在本次运行期间收到消息，不能把消息带进之后的一次运行；没有调用过 `peers` 任一工具的会话尚未登记，也收不到消息。

消息经 Codex 守护进程的控制套接字投递。套接字不存在或拒绝这次请求时，`peers` 回落到 `codex queue`，运行日志为每个 MCP 服务进程记一条警告。在这条途径上，命令运行期间消息正文出现在进程列表里，主机上每个账户都能读到；走控制套接字时，正文从不出现在命令行上。两种途径各自暴露什么，见[安全模型]({{< relref "/docs/security" >}})。MCP 服务使用的 Codex home 里没有该会话的 thread 时，发送返回未送达的错误。

## 权限

在 Codex 的默认权限（“Workspace (Ask for approval)”）下，每次 MCP 工具调用都要批准（Allow、Allow for this session、Always allow 或 Cancel），收到的消息则作为用户输入进入。消息是输入，会话按 Codex 自己的权限设置处理它，所以按你想要的接触范围调整这些设置。见[安全模型]({{< relref "/docs/security" >}})。

## 结束 Agent

MCP 服务进程是 Codex 托管 app-server 守护进程的子进程，不是终端会话的子进程，所以它的存活时间长于终端：退出 Codex 之后，Agent 仍留在列表里，直到 Codex 卸载这个空闲会话（Codex CLI 0.175.0 约一分钟），或者守护进程停止。Codex 会把 thread 报告为未加载并关闭它，这会结束该 thread 的 MCP 服务进程，Agent 随之消失。这段时间里投递的消息排在 thread 上，会话恢复时到达模型。`/new` 和切换 thread 同样保留旧 thread 的 MCP 服务进程和登记，守护进程会在旧 thread 空闲后卸载它。要立刻结束 Agent，就停掉 Codex 的守护进程。

## 限制

消息按一个信封交给 Codex。回落到 `codex queue` 时，信封是一个命令行参数，所以信封超过 131 071 字节的消息会被拒绝，报 `Not sent`；走控制套接字时，能传的大小就是 `peers` 本来就限制的范围。Codex 会话自己不做接收端的限流，也不去重，约束发给它的消息的只有接收方 Broker 按对端的限制。见[已知限制]({{< relref "/docs/limitations" >}})。

## 故障排查

第一次调用 `peers` 任一工具正是 Codex 会话登记的时刻，所以第一次调用失败的会话不会出现在列表里；`connect_broker` 的错误以 `Not connected` 开头，`send_message` 的以 `Not sent` 开头。[连接 MCP 客户端]({{< relref "/docs/guides/mcp-clients" >}})汇总了会话不在列表里、会话无法到达以及投递报 `Not sent` 这几种情况的检查方法。
