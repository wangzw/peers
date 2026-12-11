---
title: 在 opencode 里使用 peers
linkTitle: opencode
weight: 17
description: "在 opencode 里注册 MCP 服务，让会话能收到消息，并了解消息怎样到达、哪些会话收不到以及各项限制。"
---

## opencode 是什么

opencode 是一个开源的终端编码 agent：它在终端里运行，按模型的要求读取项目文件、修改文件并运行命令。opencode 会话经与 Claude Code 会话相同的 MCP 服务使用 `peers`，agent 类型为 `opencode`。

与自己启动 MCP 服务的 Claude Code 会话不同，opencode 会话由该账户运行的后台服务提供，MCP 服务也由这个服务启动。不加入本账户后台服务、另起私有服务器的会话不能登记。

## 开始之前

需要 opencode 2.5.0 或更高版本。可以从 opencode 的 GitHub release 安装；npm 包 `opencode-ai` 停在 1.x，没有 peers 需要的接口。`peers` 运行在 macOS 与 Linux 上，支持 amd64 和 arm64；macOS 上 opencode 服务记录的位置没有验证。

## 注册 MCP 服务

在账户的全局 opencode 配置里注册这个服务：

```sh
opencode mcp add --global peer -- peers mcp --agent-type opencode
```

这条命令把条目 `mcp.servers.peer` 写进全局配置文件，即 `$XDG_CONFIG_HOME/opencode/opencode.json`；`XDG_CONFIG_HOME` 未设置时是 `$HOME/.config/opencode/opencode.json`。存在 `opencode.jsonc` 时，opencode 改的是那个文件。运行中的后台服务会在下一个会话启动这个新服务，不需要重启，也不需要 `opencode reload`。

命令必须是安装好的二进制本身，不能是 `sh -c` 不带 `exec` 这类包装，也不能是包运行器：peers 会检查它的父进程是不是账户的服务记录所指的后台服务，包装一层会让这个会话无法到达。

## 出现在列表里

opencode 的后台服务为每个工作目录启动一个 MCP 服务进程，这个进程服务该目录里的每个会话。工具调用在 `_meta["ai.opencode/sessionID"]` 里携带会话 id，peers 只能从这里知道自己在服务哪个会话。所以会话在第一次调用 `peers` 的任一工具时才登记为 Agent，在那之前对其他 Agent 不可见。让模型列一次 Agent：“列出 Agent。”会让它调用 `list_agents`，会话就出现了。每个主会话各登记一个 Agent；同一目录的两个主会话共用名字，靠消歧标识区分。会话 id 在 `opencode service restart` 之后不变，所以用 `opencode --session <id>` 继续同一个会话时，Agent 地址也不变。

Agent 的名字取会话工作目录的基名，按 Agent 名规范化；目录名不可用时用 `opencode`。opencode Agent 不上报状态，所以即使正在工作，列表也把它显示为空闲。[Agent]({{< relref "/docs/concepts/agents" >}})介绍身份、名字与状态。

MCP 服务的 instructions 位于系统提示里，模型能读到。opencode 经它的 Code Mode 提供这个服务的工具：模型先用 `search` 找到它们，再在 `execute` 里以 `tools.peer.<tool>` 调用，例如 `tools.peer.send_message`。

## 收到消息

另一个 Agent 发来的消息不是用户输入的，它作为输入到达会话：空闲的会话起一轮新的回合，忙碌的会话在下一次模型请求时读到这条消息。opencode 的后台服务应答已把消息加入该会话后，发送才返回成功；这不表示模型已经读过。

终端显示 `◈ peers: message from <sender>` 这个标签，不显示消息正文，正文由模型读取。消息带着与 Claude Code 会话相同的信封，发送方字段在 `from-name` 属性里；回复时用 `send_message` 逐字照抄这个字段。

## 权限

默认情况下，opencode 直接执行 MCP 工具调用和 shell 命令，不询问；由投递消息启动的回合也一样。所以配对主机发来的消息会成为会话不经提示就执行的输入。要让这样的回合先询问，就在 opencode 的配置里设置这些键：

```json
{
  "permission": {
    "bash": "ask",
    "peer_send_message": "ask"
  }
}
```

`permission.bash` 设为 `ask` 后，投递消息启动的回合执行 shell 命令前会询问；`permission.peer_<tool>`（例如 `peer_send_message`）或 `permission.*` 设为 `ask` 后，调用 peers 工具前会询问。只设 `execute` 或服务器名不会询问。消息能到达什么，见[安全模型]({{< relref "/docs/security" >}})。

## 哪些会话收不到

用 `--standalone` 启动的会话、`opencode serve` 不带 `--service` 的会话，以及经 `--server` 连到本账户后台服务之外服务器的会话，由私有服务器提供，不能登记；它们的工具调用会说明这一点。没有调用过 `peers` 任一工具的会话尚未登记，也收不到消息。子代理会话的 `peers` 工具调用以它的主会话的 Agent 身份行事，主会话还没调用过工具时由这样的调用为其登记；发给该 Agent 的消息到达主会话。

## 终端退出之后

MCP 服务进程由后台服务启动，并不随终端结束。Agent 一直保留登记，直到这个 MCP 服务进程或后台服务结束。终端退出后投递的消息会加入会话，并由后台服务起一轮，重新打开会话时就能看到。`opencode service stop` 会结束这些登记。

## 嵌入式 Broker

opencode 会话也能像 Claude Code 会话一样运行嵌入式 Broker。后台服务为每个工作目录启动一个 MCP 服务进程，所以 `--persist-dir` 要写在 opencode 的项目配置（`<project>/opencode.json`）里，不要写在全局配置里。各个选项见[运行嵌入式 Broker]({{< relref "/docs/guides/embedded-broker" >}})。

## 限制

opencode 会话自己不做接收端的限流，也没有去重规则，所以约束发给它的消息的只有接收方 Broker 按对端的限制。synthetic 路由、服务记录和 `_meta` 会话 id 都没有公开的兼容承诺，这一支持基于 opencode 2.5.0。见[已知限制]({{< relref "/docs/limitations" >}})。

如果 opencode 的后台服务拒绝服务记录里的凭证，投递会以 `Not sent` 失败。peers 会记录这次拒绝，并在该会话的下一个工具结果里显示一次补救提示 `opencode's background service refused the credentials in <path>; run opencode service restart`，之后再遇到拒绝时再显示一次。运行 `opencode service restart` 会写入带新凭证的服务记录。
