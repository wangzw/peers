---
title: 已知限制
weight: 8
description: "peers 只发送纯文本消息，不为未运行的会话保留消息，不能与外部 A2A agent 交换消息，嵌入式 Broker 也只服务一个会话。"
---

有些事你可能以为 peers 能做，它其实做不到。

- **发送文件或共享会话上下文。** 消息只传纯文本。见[Agent]({{< relref "concepts/agents.md" >}})。
- **为没有运行的会话保留消息。** `peers` 不排队、不存储、不重投：只有发送时正在运行的会话才能收到，要不要再发由发送方 Agent 决定。Codex 会话自己的 thread 能在它的 MCP 服务进程存活期间留存一条消息；这个队列属于 Codex，不属于 `peers`。见[链路]({{< relref "concepts/links.md" >}})。
- **直接连接嵌入式 Broker，或共用一个。** 嵌入式 Broker 不监听任何 TCP 地址，不提供本机 socket，只服务运行它的那个会话。它向直接地址或中继地址发起配对，只经中继注册接受配对。见[运行嵌入式 Broker]({{< relref "guides/embedded-broker.md" >}})。
- **让临时对端的配对在链路断开后继续有效。** 配对时声明自己是临时对端的对端，与它配对的一方只把它留在内存里；链路中断超过 `link.reconnect_grace`（默认两分钟）后，那一方就把它移除。没有持久化目录的嵌入式 Broker 在每次配对中都声明自己是临时对端，所以对方重启，或者链路中断超过这段时间，都要重新生成配对密钥再配对。
- **发现复制到另一台主机的持久化目录。** 阻止两个嵌入式 Broker 共用同一个持久化目录的锁只管一台主机；目录被复制到别处，例如经 CI 缓存，不会被发现：两个嵌入式 Broker 共用一个身份，两边同时注册的中继只保留较晚的那次注册。
- **串联多个中继（relay）。** 一个连接只经过一个中继，中继不会串联。
- **混用中继协议版本。** 中继与使用它的 Broker 必须使用同一个中继协议版本；这个版本只提供版本 2。
- **给中继用户设置流量配额。** 按用户计的流量配额只有设计，中继并不执行：中继会拒绝在 `limits.quota` 或 `limits.quota_period` 中设置配额的配置，`user_limits.<user>` 下的同名键也一样；`peers-relay user list` 的 `QUOTA` 一列始终显示 `-`。见[运行中继]({{< relref "guides/run-relay.md" >}})。
- **在原生 Windows 上运行。** peers 运行在 macOS 与 Linux 上，支持 amd64 与 arm64。见[安全模型]({{< relref "security.md" >}})。
- **与其他 A2A agent 对话。** Broker 之间的消息使用 A2A 的 Message 格式，但 peers 不处理 A2A 的任务、流式传输与回调，所以不能与外部 A2A agent 交换消息。
- **覆盖每一个 Claude Code 会话。** 没有绑定 inbox socket 的会话、Claude Code 没有为其保留会话注册表记录的会话（包括从另一个会话的命令行启动的交互式会话），以及名字不可用的会话，都不能成为 Agent。见[Agent]({{< relref "concepts/agents.md" >}})与[安全模型]({{< relref "security.md" >}})。
- **在已移除命令路径的提示里列出每个账户。** 系统级更新列出 NSS 配置枚举得到的账户，只看 `~/.config` 下的用户级单元位置，账户的家目录在自动挂载文件系统上时还会把它挂载起来；因此，来自不枚举账户的 NSS 源的账户、`XDG_CONFIG_HOME` 不是 `~/.config` 的账户，以及家目录无法访问的账户都不会被列出。较早发行版执行的更新（例如从 v0.10.0 更新）不会输出提示，之后请再运行一次 `sudo peers update`。见[更新 peers]({{< relref "guides/update.md" >}})。
- **在每次 Claude Code 升级后照常工作。** peers 依赖 Claude Code 的两个接口，即 inbox socket 的消息格式与会话注册表，Claude Code 没有公开承诺保持它们兼容，所以升级可能改变登记或投递的方式。
- **在用户退出 Codex 时结束 Codex Agent。** Codex 的 MCP 服务进程是 Codex 托管 app-server 守护进程的子进程，存活时间长于终端。Agent 一直留在列表里，直到 Codex 卸载这个空闲会话（Codex CLI 0.175.0 约一分钟），或者守护进程停止；`/new` 和切换 thread 会保留旧的进程和登记，直到守护进程卸载空闲的旧 thread。这段时间里投递的消息排在 thread 上，会话恢复时到达模型。要立刻结束 Agent，就停掉 Codex 的守护进程。见[在 Codex 里使用 `peers`]({{< relref "guides/codex.md" >}})。
- **给 Codex Agent 一个状态。** Codex Agent 不上报状态，所以即使正在工作，也总被列为空闲。
- **联系没有调用过任何工具的 Codex 会话。** Codex 会话只在第一次调用 `peers` 的任一工具时登记；在那之前它不出现在任何列表里，也收不到消息。`codex exec` 只在本次运行期间收到消息。
- **自动传入非默认的 `CODEX_HOME`。** MCP 服务不继承会话的 `CODEX_HOME`；要在 Codex 配置的 `[mcp_servers.<name>.env]` 表里设置它。见[在 Codex 里使用 `peers`]({{< relref "guides/codex.md" >}})。
- **让投递的消息正文在任何途径上都不出现在进程列表里。** 经守护进程控制套接字投递时，正文从不出现在命令行上。回落到 `codex queue` 时，命令运行期间正文出现在进程列表里，主机上每个账户都能读到，运行日志为每个 MCP 服务进程记一条警告。
- **通过 `codex queue` 回落发送超过 131 071 字节的消息。** 这条途径上 Codex 只接受一个命令行参数，所以信封超过 131 071 字节的消息会被拒绝，报 `Not sent`。控制套接字途径能接受的大小是 `peers` 本来就限制的范围。
- **在接收端限制发给 Codex 会话的消息。** Codex 会话不做限流，也不去重；约束它的只有接收方 Broker 按对端的限制，同一个 Broker 上两个 Agent 之间的消息也不受限制。
- **把 Codex 控制套接字或 `codex queue` 当作稳定接口。** 控制套接字的请求标注为实验性，两个接口都没有公开的兼容承诺，所以 Codex CLI 升级可能破坏登记或投递。Codex 支持基于 Codex CLI 0.175.0。
- **在终端退出时结束 opencode Agent。** MCP 服务进程由 opencode 的后台服务启动，并不随终端结束。Agent 一直保留登记，直到这个 MCP 服务进程或后台服务结束；这段时间里投递的消息会加入会话，并由后台服务起一轮，重新打开会话时就能看到。`opencode service stop` 会结束这些登记。见[在 opencode 里使用 `peers`]({{< relref "guides/opencode.md" >}})。
- **联系私有服务器上的 opencode 会话。** 用 `--standalone` 启动的会话、`opencode serve` 不带 `--service` 的会话，以及经 `--server` 连到本账户后台服务之外服务器的会话，都不能登记。这道检查只阻止登记：私有服务器与后台服务共用会话库，所以知道私有会话 id 的同账户本机进程仍能让后台服务接受发给它的消息。
- **联系没有调用过任何工具的 opencode 会话。** opencode 会话只在第一次调用 `peers` 的任一工具时登记；在那之前它不出现在任何列表里，也收不到消息。opencode 2.5.0 之前的会话也不能登记。
- **在终端里看到 opencode 消息的正文。** 终端只显示 `◈ peers: message from <sender>` 这个标签；正文交给模型，不在终端显示。
- **给 opencode Agent 一个状态。** opencode Agent 不上报状态，所以即使正在工作，也总被列为空闲。
- **在接收端限制发给 opencode 会话的消息。** opencode 会话不做限流，也不去重；约束它的只有接收方 Broker 按对端的限制，同一个 Broker 上两个 Agent 之间的消息也不受限制。
- **把 opencode 的 synthetic 路由、服务记录或 `_meta` 会话 id 当作稳定接口。** 三者都没有公开的兼容承诺，所以 opencode 升级可能破坏登记或投递。opencode 支持基于 2.5.0，它从 opencode 的 GitHub release 发布；npm 包 `opencode-ai` 停在 1.x。
- **在 opencode 的后台服务拒绝凭证时继续投递。** 这时投递以 `Not sent` 失败，直到后台服务接受这些凭证。拒绝会记入日志，该会话的下一个工具结果会显示一次补救提示 `opencode's background service refused the credentials in <path>; run opencode service restart`，之后再遇到拒绝时再显示一次；运行 `opencode service restart` 会写入带新凭证的服务记录。
- **在 macOS 上确定服务记录的位置。** 这一支持在 Linux 上测过；macOS 上 opencode 服务记录的位置没有验证。
