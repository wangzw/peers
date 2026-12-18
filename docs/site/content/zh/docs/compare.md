---
title: 与其他方案比较
linkTitle: 比较
weight: 7
faq: true
description: "peers 与 Claude Code、Codex、opencode 各自已有的本机消息方式、Remote Control、Claude Code 的 agent team 和 subagent，以及其他单机和跨机器消息工具有何不同，以及什么时候该改用它们。"
---

peers 为编码 agent 会话提供跨主机、Agent 间的消息收发与文件传输。表格给出每一种方案的简短回答；下面一节讲一种方案，并给出所依据页面的链接，最后一节说明什么时候该改用别的方案。

| 方案 | 连接什么 | 跨主机 | 跨 agent 程序 | 经过 Anthropic 的服务器 | 什么时候改用它 |
|---|---|---|---|---|---|
| Claude Code 跨会话消息 | 你自己的 Claude Code 会话 | 只能经 Remote Control | 不能 | 跨机器时经过 | 所有会话都在一台机器上 |
| Remote Control | claude.ai/code 或 Claude 应用与你机器上的会话 | 能，作为远程终端 | 不能 | 连接期间会话记录保存在那里 | 想从浏览器或手机操作会话 |
| Claude Code 的 subagent 与 agent team | 一个会话内的 subagent；一个 lead 和它派生的 teammate | 未说明；team 状态是本机文件 | 未说明；teammate 是 Claude Code 实例 | 未说明 | 在你监督的一个会话里拆分工作 |
| 单机消息工具（claude-peers-mcp、agmsg、MCP Agent Mail、agent-message） | 一台机器上的 agent 会话 | 不能；agent-message 只能通过你自行同步的目录 | claude-peers-mcp：不能；其余：能 | 不经过 | 所有会话都在一台机器上，或者需要让消息等待一个没有运行的会话 |
| `codex queue` | 一台机器上一个 Codex home 里的 Codex thread | 不能 | 不能 | 不经过 | 所有会话都是本机的 Codex |
| opencode synthetic 路由 | 本账户本机 opencode 服务里的会话 | 不能 | 不能 | 不经过 | 所有会话都是本机的 opencode |
| 其他跨机器工具（Nattermatic、hoptell、Rhizome、hcom、Agent Relay、Patchcord） | 多台机器上的 agent 会话 | 能：直接连接、经中继或 broker，或经一个可以托管的服务器 | 能 | 不经过；各自走自己的路径（见下文） | 需要让消息等待一个没有运行的会话，或者想要一个托管的团队工作区 |
| `peers` | 两台或更多已配对主机上的会话，可以属于不同的人。消息是纯文本；文件传输每个 offer 传一个普通文件，接收的 Agent 接受或拒绝，接收方核对大小与 SHA-256 摘要后才发布；更大的文件的文件内容由两个适配器在文件传输连接上端到端加密，或者在同一个 Broker 上同一账户的适配器之间直接复制，或者由同一个 Broker 上的适配器直接传输加密记录 | 能 | 能：Claude Code、Codex 与 opencode | 不经过，直接连接或经中继 | 不同机器上的会话需要互相交办任务或传文件 |

## peers 和 Claude Code 内置的跨会话消息有什么不同？

内置的跨会话消息在本地 socket 上连接你自己在同一台机器上的 Claude Code 会话，不需要安装任何东西。要联系你另一台机器上的会话，消息经 Anthropic 的服务器、通过那台机器的 Remote Control 送达，需要登录合格的 claude.ai 套餐。`peers` 则通过两个 Broker 直接连接或者经中继连接，到达其他主机上的会话，包括属于其他人的主机和其他 agent 程序的会话，消息不经过 Anthropic 的服务器。

Claude Code 的[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)在自己的会话之间投递纯文本消息：会话用 `ListAgents` 找到其他会话，用 `SendMessage` 发送；满足版本要求时，不需要开启任何东西。[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)在同一台机器上的会话之间，经每个会话自己的本机 socket 传输消息，从不经过 Anthropic 的服务器；它对任何模型提供方都可用，但在 Amazon Bedrock、Claude Platform on AWS、Google Cloud 的 Agent Platform、Microsoft Foundry 上，或关闭 feature flag 拉取时，需要 Claude Code v2.1.248 或更高版本。发往你另一台机器上的某个会话的消息，经 Anthropic 的服务器传输，并通过那台机器的 Remote Control 连接送达，[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)页面这样说明。要联系其他机器上的会话，需要连上 Remote Control，满足它的要求并登录 claude.ai 账号；[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)页面说明，使用 API key 时，或在 Amazon Bedrock、Claude Platform on AWS、Google Cloud 的 Agent Platform、Microsoft Foundry 上时，找不到这些会话。[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)无法让容器里的会话和宿主机上的会话互相联系。接收方会话决定是接受、暂扣还是拒绝消息，[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)页面说明，消息永远不能批准权限提示。

核对于 2026-12-08。

## peers 和 Remote Control 有什么不同？

Remote Control 把 claude.ai/code 或 Claude 手机应用连接到一个始终运行在你机器上的会话，你可以从浏览器或手机操作它；连接期间，会话记录保存在 Anthropic 的服务器上。`peers` 不提供远程终端：它让不同主机上的 agent 会话互相交办任务、回复结果，消息不经过 Anthropic。想远程操作一个会话就用 Remote Control，想让不同机器上的会话协同工作就用 `peers`。

见 [Claude Code Remote Control 与 peers]({{< relref "/docs/remote-control" >}})。

## peers 和 Claude Code 的 agent team、subagent 有什么不同？

Claude Code 的 [subagent](https://code.claude.com/docs/en/sub-agents)在自己的上下文窗口里运行，处在一个会话之内，有自定义的系统提示和指定的工具访问，沿用你的权限规则，并把结果返回给调用方；默认情况下，subagent 还可以再派生 subagent，最多可以到主对话以下三层。[agent team](https://code.claude.com/docs/en/agent-teams)是实验性功能，默认关闭；设置 `CLAUDE_CODE_EXPERIMENTAL_AGENT_TEAMS=1` 可以启用。一个 team 是一个 lead 会话加上它派生的 teammate，每个 teammate 都是一个独立的 Claude Code 实例，有自己的上下文窗口。teammate 之间通过一个 mailbox 通信，每个 agent 一个 JSON 文件，路径是 `~/.claude/teams/{team-name}/inboxes/{agent-name}.json`；team 的作用域是一个会话：一个会话只有一个 team，team 不跨会话共享，teammate 不能再派生自己的 teammate。[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)页面说明，结构化的 agent team 协议消息只留在 team 内部。

`peers` 处理的是在 Broker 上登记的会话，不是 subagent 或 team：Claude Code subagent 以其主会话的身份调用 `peers` 工具，不会得到自己的 Agent（见 [Agent]({{< relref "/docs/concepts/agents" >}})）。`peers` 增加的是会话之间的通路：这些会话可以在不同主机上，也可以属于不同的 agent 程序，经已配对的 Broker 连接。

核对于 2026-12-12。

## peers 和单机消息工具有什么不同？

有几种开源工具能连接同一台机器上的 agent 会话，途径是本地守护进程、共享的 SQLite 文件、本地 MCP 服务器或一个文件目录。`peers` 在同一台主机内也能做到，此外还能连接已配对主机上的会话。所有会话都在一台机器上时，选其中一种工具；其中三种还会为没有运行的会话保留消息。`peers` 自己不保存消息供稍后投递：Claude Code 会话没有运行时不为它保留任何消息，Codex 或 opencode Agent 的消息则只由它自己的程序在其 MCP 服务进程存活期间保留。

| 工具 | 工作方式 | 支持哪些 agent 程序 | 是否为未运行的会话保留消息 |
|---|---|---|---|
| [claude-peers-mcp](https://github.com/louislva/claude-peers-mcp) | `localhost:7899` 上的 broker 守护进程；每个会话的 MCP 服务器向它注册。需要 claude.ai 登录，API key 认证无法使用 | Claude Code | 未说明 |
| [agmsg](https://github.com/fujibee/agmsg) | 共享的本地 SQLite 文件；不需要守护进程，不走网络。可选的同步：两个安装之间通过自托管的参考服务器同步 | Claude Code、Codex、Gemini CLI、GitHub Copilot CLI 及其他 CLI agent | 是：会话结束后消息仍留在数据库里 |
| [MCP Agent Mail](https://github.com/Dicklesworthstone/mcp_agent_mail_rust) | `127.0.0.1:8765` 上的 MCP 服务器，提供身份、收件箱、thread 和建议性的文件租约 | Claude Code、Codex CLI、Gemini CLI 及其他 MCP 客户端 | 是，存在 Git 和 SQLite 里 |
| [agent-message](https://github.com/slima4/agent-message) | 一个存放 JSONL 文件的目录和 `msg` 命令；没有服务器，不走网络。只有用 Syncthing、Dropbox 或 iCloud 同步该目录，才能跨机器 | Claude Code、Codex CLI、Cursor、Copilot、Antigravity、Zed、Aider、Continue、opencode | 是，存在文件里；靠拉取读取，没有通知。其 README 说自己没有认证，也没有加密 |

核对于 2026-12-12。

## peers 和 `codex queue` 有什么不同？

`codex queue` 把一条消息排进本机同一个 Codex home 里已有的 thread，到不了其他主机，也到不了其他 agent 程序。`peers` 把它用作向本机 Codex 会话投递的回落途径，跨主机的会话则经配对的 Broker 到达。

Codex CLI 提供 `codex queue --thread <thread id> --message <text>`，把一条消息排进同一个 Codex home 里已有的 thread；会话把它当作用户输入来读，空闲时立刻读，忙碌时在当前回合结束时读。它只能到达本机、同一个 Codex home 里的 thread。`peers` 把它用作向 Codex 会话本机投递的回落途径，跨主机的会话则经配对的 Broker 到达。

## peers 和 opencode 的 synthetic 路由有什么不同？

opencode 的 `POST /api/session/<id>/synthetic` 路由可以用 `opencode api` 调用，把一条消息加入本机本账户 opencode 服务里的会话。`peers` 用这个路由向本机的 opencode 会话投递，跨主机的会话则经配对的 Broker 到达。

opencode 的后台服务提供 `POST /api/session/<id>/synthetic`，把一条用户没有输入过的消息加入某个会话；`opencode api` 能调用同一个路由。它到达的是本机上本账户 opencode 服务里的会话，消息作为输入进入，由会话处理。`peers` 用这个路由向本机的 opencode 会话投递，跨主机的会话则经配对的 Broker 到达。

## peers 和其他跨机器消息工具有什么不同？

其他开源工具也能连接不同机器上的编码 agent 会话。区别在于消息走的路径：在你的机器之间直达，经过中继或 broker，或者经过一个可以是托管服务的中心服务器。`peers` 的 Broker 直接连接，或者只经过一个读不到链路内容的中继（见[中继]({{< relref "/docs/concepts/relay" >}})）。这些工具中有几种会为未运行的会话保留消息；`peers` 自己不保存消息供稍后投递：Claude Code 会话没有运行时不为它保留任何消息，Codex 或 opencode Agent 的消息则只由它自己的程序在其 MCP 服务进程存活期间保留（见[已知限制]({{< relref "/docs/limitations" >}})）。

| 工具 | 机器之间怎么连接 | 支持哪些 agent 程序 | 是否为未运行的会话保留消息 | 安全性（按项目自己的说法） |
|---|---|---|---|---|
| [Nattermatic](https://github.com/tombaldwin/nattermatic) | 在你的机器之间直连：同一网络内，或者用 Tailscale；彼此之间要开放 7777 端口。Agent 用 `name@host` 寻址，跨 Claude 账户也可以 | Claude Code 和 Codex，由 hook 唤醒；其他 MCP agent 用 `inbox` 读取 | 是，最长 7 天；接收方机器离线时，副本最多在其他 3 台在线机器上等待 | 机器之间用 TLS 1.3，消息有签名；其 [SECURITY.md](https://github.com/tombaldwin/nattermatic/blob/main/SECURITY.md) 说明消息不做端到端加密 |
| [hoptell](https://github.com/EminUZUN/hoptell) | 经过你自己在 LAN 或 VPN 上运行的一个中继；该中继只用明文 `ws://`，所以 README 建议放在 VPN 或 TLS 代理之后 | Claude Code、Codex、Antigravity 及其他 MCP agent | 是，存在中继的内存里 | 加密消息是实验性的，默认关闭，未经独立审查 |
| [Rhizome](https://github.com/aliengiraffe/rhizome) | 经邀请配对的主机之间在 LAN 或 Tailscale 上直连 TLS；没有中心 broker | Claude Code、Codex、OpenCode、Pi | 有界队列；重启会丢失实时重放状态 | 持久的 host key 和固定（pinned）的 TLS |
| [hcom](https://github.com/aannoo/hcom) | 经过 MQTT broker：默认用公共 broker（EMQX、HiveMQ、Mosquitto 测试服务器），也可以自建 | Claude Code、Codex、opencode、Gemini 等，在命令前加 `hcom` 启动 | 未说明 | 其 [SECURITY.md](https://github.com/aannoo/hcom/blob/main/SECURITY.md) 说明载荷用一个共享密钥端到端加密，该密钥随 join token 携带，没有有效期，也无法吊销 |
| [Agent Relay](https://github.com/AgentWorkforce/relay) | 一台机器上的私有本地服务器；跨机器时，用共享密钥加入托管的工作区，或者自托管 | Claude Code、Codex 及其他 | 所查页面未说明 | 工作区密钥“像密码一样”私下共享 |
| [Patchcord](https://github.com/ppravdin/patchcord) | 经过中心服务器：[patchcord.dev](https://patchcord.dev) 或自建，底层用 Supabase | 任何 MCP 客户端，包括 claude.ai 和 ChatGPT | 是：“消息会排队” | 每个 agent 用 bearer token；claude.ai 和 ChatGPT 用 OAuth |

核对于 2026-12-12。

## peers 增加了什么？

`peers` 增加了跨主机的通路：两台已配对的主机（可以属于不同的人）通过各自的 Broker 直接交换消息，或者经中继交换，中间不经过 Anthropic 的服务器。它还打通 agent 程序，Claude Code 会话可以把任务交给另一台机器上的 Codex 或 opencode 会话。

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
- 你需要让一条消息等待一个没有运行的会话：`peers` 自己不保存消息供稍后投递，也不重投消息；Claude Code 会话没有运行时不为它保留任何消息，Codex 或 opencode Agent 的消息则只由它自己的程序在其 MCP 服务进程存活期间保留（见[已知限制]({{< relref "/docs/limitations" >}})）。Nattermatic、hoptell、Patchcord、agmsg 和 MCP Agent Mail 会保留这样的消息（见上文）。
