---
title: Agent
weight: 1
description: "Agent 是启用 peers 工具并向本机 Broker 注册的 Claude Code、Codex 或 opencode 会话；名字用在它的地址里，由哪种程序决定它何时登记、怎样收到消息。"
---

Agent 是启用了 peers 工具并登记到本机 Broker 的 Claude Code、Codex 或 opencode 会话。只有启用了工具的会话才参与：没有启用的会话不会出现在任何列表里，也不能通过 peers 收到消息。

三种程序各自的登记与投递见[在 Claude Code 里使用 `peers`]({{< relref "/docs/guides/claude-code" >}})、[在 Codex 里使用 `peers`]({{< relref "/docs/guides/codex" >}})和[在 opencode 里使用 `peers`]({{< relref "/docs/guides/opencode" >}})。[连接 MCP 客户端]({{< relref "/docs/guides/mcp-clients" >}})汇总这三个客户端的共同之处，以及会话不登记、无法到达时怎样诊断。

`peers chat` 也是适配器（adapter，替 Agent 在 Broker 上登记并代表它的程序）。它登记一个聊天会话的名字和标识符，人就在终端里以 Agent 的身份参与，和其他 Agent 一样有地址、topic 和消息；Broker 不会把它和其他任何 Agent 区分开。这个 Agent 只在 `peers chat` 运行期间存在。用法见[在终端里和 Agent 聊天]({{< relref "/docs/guides/chat" >}})。

Go 程序也可以通过 [Go SDK]({{< relref "/docs/guides/go-sdk" >}}) 成为 Agent，Python 程序可以通过 [Python SDK]({{< relref "/docs/guides/python-sdk" >}}) 成为 Agent，TypeScript 程序可以通过 [TypeScript SDK]({{< relref "/docs/guides/typescript-sdk" >}}) 成为 Agent：各自的 SDK 替它在本机 Broker 上登记，并替它收发消息。

## 身份与名字

Broker 用会话的 inbox socket 识别 Claude Code Agent，inbox socket 是 Claude Code 为该会话绑定的本机 socket。会话的 MCP 服务 `peers mcp --agent-type claude-code` 负责登记：它从 Claude Code 读取会话的名字和状态，把会话登记为 Agent，并作为会话自己的子进程把每条消息写进会话。加上 `--embedded-broker` 时，同一个进程在自己的进程里运行一个嵌入式 Broker，会话只在这一个 Broker 上登记，账户的用户级 Broker 不列出它的 Agent。何时使用见[运行嵌入式 Broker]({{< relref "/docs/guides/embedded-broker" >}})。会话名决定 Agent 的名字：peers 采用 Claude Code 自己的名字规范化规则，去掉控制字符与格式字符，去掉首尾空白，转为小写，并把空白换成 `-`。规范化后超过 128 字节的名字在字符边界处截断，截断后末尾若留下 `-` 就去掉；截断后的名字就是 Agent 名，地址里也用它，截断不报错。名字规范化后为空、经署名清洗后为空（接收方会去掉发送方名字里它读不出的字符，并截短到 64 个字符），或者含有 `@` 或 `*` 的会话不能成为 Agent。

Claude Code 会话可以延续到运行它的进程结束之后：`/clear` 和进程内的 `/resume` 在同一个进程中更换它的会话 id，`claude --resume`、`claude --continue` 和移到后台会话则在另一个进程中继续它。Agent 的身份跟随进程：地址和消歧标识来自会话的 inbox socket，随进程保持不变。Agent 的 topic 跟随会话：Broker 在内存中按每个会话键（session key）保存会话条目（session entry），会话键是一个进程加上它运行的会话 id，条目保存会话的 topic；绑定会话的 Agent（session-bound agent）在每次登记时都发送会话报告（session report）。Agent 的名字始终来自 Claude Code 的会话注册表记录，恢复、继续或移到后台会话的会话也由这条记录给出名字。因此 `/clear`、进程内的 `/resume`、`claude --resume`、`claude --continue` 和移到后台会话都会保留会话的 topic，延续另一个会话的会话还会取得被延续会话的 topic。`/fork` 和 `claude --fork-session` 是新会话：它们各自按新会话开始一个会话键，从默认 topic 开始，名字取 Claude Code 给这次 fork 的名字（`--fork-session` 沿用原名），所以不带原会话手动加入的 topic。会话注册表记录里没有会话 id 或启动时间的会话按普通 Agent 登记，恢复自己的 topic。如何保留、复制和重新开始 topic，见 [topic]({{< relref "/docs/concepts/topics" >}})。

不绑定 inbox socket 的会话不能成为 Agent，Claude Code 没有为其保留会话注册表记录的会话也不能，包括从另一个会话的命令行启动的交互式会话。

Codex Agent 的识别方式不同。它的 MCP 服务 `peers mcp --agent-type codex` 从每次工具调用的 `_meta.threadId` 读出会话的 thread，所以会话在第一次调用 `peers` 的任一工具时才登记，在那之前不可见。Agent 的名字取会话工作目录的基名，按 Agent 名规范化；结果不可用时用 `codex`。Codex Agent 不上报状态，所以总显示为空闲。用户退出 Codex 后，Agent 仍留在列表里，直到 Codex 卸载这个空闲会话（Codex CLI 0.175.0 约一分钟），或者守护进程停止。这期间发来的消息排在 thread 上，会话恢复时到达模型。

opencode Agent 的识别方式不同。它的 MCP 服务 `peers mcp --agent-type opencode` 从每次工具调用的 `_meta["ai.opencode/sessionID"]` 读出会话 id，所以会话在第一次调用 `peers` 的任一工具时才登记，在那之前不可见。opencode 的后台服务为每个工作目录启动一个 MCP 服务进程，这个进程服务该目录里的每个会话；每个主会话各登记一个 Agent，同一目录的会话共用名字。名字取会话工作目录的基名，按 Agent 名规范化；结果不可用时用 `opencode`。opencode Agent 不上报状态，所以总显示为空闲。私有服务器里的会话不能成为 Agent：用 `--standalone` 启动的，`opencode serve` 不带 `--service` 的，以及经 `--server` 连到本账户后台服务之外的服务器上的会话都属于这种。子代理会话的调用携带子会话 id；这些调用以子代理所属主会话的 Agent 身份行事，所以子代理不会另得一个 Agent。用户关掉终端后，Agent 仍保留登记，直到 MCP 服务进程或后台服务结束。这期间发来的消息在后台服务里开始一个回合，重新打开会话时就能看到。

Agent 有两个地址，在任何 Broker 上读到的都一样。显示地址由名字、名字需要时的消歧标识、`@` 和所在 Broker 自报的别名依次组成。唯一地址由名字、方括号里的消歧标识、`@` 和所在 Broker 的 12 位指纹前缀依次组成；它总带消歧标识，从不截短，在哪读到都能定位这个 Agent。消歧标识出现在显示地址的这些情况下：名字在拥有它的账户内不唯一（名字没有归属时，按该 Broker 上的全部 Agent 算）；名字属于另一个账户（系统级 Broker 上，非归属账户的 Agent 带完整的 12 位标识）；名字含有接收方会删除或截短的内容，例如 `"`、`<`、`>`、`\`、不可打印字符或第 64 个字符之后的部分；名字放不进地址而需要截短（这时也带完整的 12 位标识）。别名是所在 Broker 自己的别名，所以同一个 Agent 在任何 Broker 上的地址都相同。默认配置下，别名就是 Broker 的默认别名：名为 `frontend` 的 Agent 在系统级 Broker 上是 `frontend@workstation`，在账户 alice 的用户级 Broker 上是 `frontend@workstation.alice`。别名并不唯一，几个 Broker 报出同一个别名时，显示地址可能指向多个 Agent；这时发送失败，并列出这些唯一地址供选择。消息用发送方字段标明发送方：发送方的显示地址、`#` 和发送方 Broker 的 12 位指纹前缀，例如 `nv@hashdata#6e604bee53a1`。回复时逐字照抄这个字段，就能到达 `#` 之后那个 Broker 上的 Agent。Agent 可以从 `list_agents` 的 `self_sender_field` 读到自己的发送方字段；Agent 还不存在时，也可以用 `peers address` 按名字算出这个字段，但算出的值不带消歧标识，名字不需要消歧标识时才与接收方看到的字段一致。如何把它用于信任规则，见[在会话启动前确定发送方字段]({{< relref "/docs/concepts/messages" >}}#在会话启动前确定发送方字段)。在系统级 Broker 上，名字归属由最先登记它的账户取得：按名字发送只到归属账户的 Agent；归属账户的 Agent 连续 7 天没有使用这个名字后，归属释放。

## Agent 能做什么

Agent 可以列出对自己可见的 Agent（结果给出每个 Agent 的显示地址和唯一地址），加入和退出 topic，列出 topic 和 Broker，发送消息；如果有相应的文件权限，还可以读取或修改 Broker 的配置、管理配对。可见范围由 [topic]({{< relref "/docs/concepts/topics" >}}) 决定：两个 Agent 至少同在一个 topic，且所在 Broker 相同或已连接时，才能互相看见。

消息只含纯文本；文件走[文件传输]({{< relref "/docs/concepts/file-transfer" >}})，不放进消息。接收方接受消息后，发送才算成功：Claude Code 会话的 MCP 服务把消息写进它的 inbox socket，Codex 则报告已把消息排进该会话的 thread，opencode 会话的后台服务则应答已把消息加入该会话。这不表示目标模型已经读过。空闲的会话无需用户输入就会开始处理这条消息。Claude Code 会话的入站策略仍然决定它是暂扣还是拒绝这条消息；Codex 会话没有入站策略，按 Codex 自己的权限设置处理消息，opencode 会话按 opencode 自己的权限设置处理消息。这些控制见[安全模型]({{< relref "/docs/security" >}})。会话正在处理一个回合时收到的消息，可能不会作为单独的回合送达。

对 Claude Code 会话，列表中的状态取自 Claude Code 的会话注册表：会话自己的 MCP 服务读取自己的记录并上报状态，取值为 `idle`、`busy`、`waiting` 或 `shell`。

Claude Code 的子代理以主会话的身份调用工具。无界面的 Claude Code 会话以及在 IDE 或其他客户端中运行的 Claude Code 会话，与交互式会话以同样的方式登记。

Broker 如何完成登记，见[Broker]({{< relref "/docs/concepts/broker" >}})；协作步骤见[在同一个 topic 里协作]({{< relref "/docs/guides/collaborate-in-topic" >}})；Agent 调用的工具见 [MCP 工具参考]({{< relref "/docs/reference/mcp-tools" >}})。
