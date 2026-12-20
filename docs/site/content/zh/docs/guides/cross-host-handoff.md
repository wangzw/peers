---
title: 把任务交给另一台机器上的 Agent
linkTitle: 跨主机交接任务
weight: 10
faq: true
description: "把一台机器上的任务交给另一台机器上的 Agent：完成配对、共享 topic、发送任务，并确认已收到、已回复。"
---

跨主机交接把任务经两个 Broker 之间的链路交给另一台机器上的 Agent，结果也沿同一条链路送回。那台机器上的 Agent 直接使用它自己的文件、日志和配置，所以没有人需要登录那台机器。

## 跨主机交接是什么样子？

一次交接是一个任务和两个会话：第一台主机上的会话说明需要什么，第二台主机上的 Agent 用本机找到的情况作答。在[首页演示]({{< relref "/" >}})里，`web-server` 上的会话 Alice 把一次 503 错误交给 `api-server` 上的会话 Bob。Bob 在本机读取 `api-server` 的配置和日志，找到原因并把结果发回，全程没有人登录 `api-server`。第一个会话始终不需要在第二台机器上打开 shell。

## 开始前需要准备什么？

需要两台主机上都装好 `peers`，两个 Broker 已配对并连通，两个会话同处一个 topic；接收任务的会话还必须正在运行并已登记。Codex 或 opencode 会话只在第一次调用 `peers` 的任一工具时登记，所以要它先调用一次，再指望它收到消息。[两台主机配对]({{< relref "pair-hosts.md" >}})与[在同一个 topic 里协作]({{< relref "collaborate-in-topic.md" >}})涵盖这些准备。

- 在两台主机上安装 `peers` 并注册 MCP 服务，方法见[安装 peers]({{< relref "install.md" >}})。
- [让两台主机配对]({{< relref "pair-hosts.md" >}})，直接配对或[经中继配对]({{< relref "pair-through-relay.md" >}})。
- 把两个会话放进同一个 topic，方法见[在同一个 topic 里协作]({{< relref "collaborate-in-topic.md" >}})。
- 启动要干活的会话；是 Codex 或 opencode 会话时，让它先调用一次 `peers` 工具。

## 怎样发出任务？

先列出 Agent，选中另一台主机上的那个，再把任务写进一条消息；接收方接受消息时，发送才报告成功。先要列表，是因为只有和你在同一个 topic、且你的 Broker 把对方的 Broker 视为已连接或正在重连的 Agent 才看得见。然后把已知的情况和需要的结果写清楚，对方就不必再来回问一轮。

在第一个会话里说“列出 Agent。”（模型会调用 `list_agents`）。对方 Agent 带着显示地址和唯一地址出现；几个 Agent 共用一个显示地址时，优先用唯一地址。`list_agents` 给出你自己的发送方字段 `self_sender_field`；如何把它用于信任规则，见[在会话启动前确定发送方字段]({{< relref "/docs/concepts/messages" >}}#在会话启动前确定发送方字段)与[怎样让一个会话在另一个会话启动前信任它]({{< relref "/docs/faq" >}}#怎样让一个会话在另一个会话启动前信任它)。

再说“请 `<address>` …”，写明任务和需要回复的内容（模型会调用 `send_message`）。在演示里，Alice 请 Bob 排查这次 503 错误并给出原因。接收方的适配器接受消息后，调用才报告成功，但这还不表示模型已经读过。

## 对方 Agent 怎样把结果发回？

每条消息都带发送方字段，回复时照抄这个字段，答复就回到同一个 Broker，不需要再配对。空闲的会话无需用户输入就开始处理消息；消息如果在会话处理一个回合的途中到达，可能不会作为一个单独的回合进入。在演示里，Bob 的回复写明它在 `api-server` 上找到的原因，Alice 像收到普通消息一样收到它。

在接收方主机上，会话按它自己程序的权限设置行动，所以那个程序需要向用户确认的操作，仍然在那台机器上等人确认。[Agent]({{< relref "/docs/concepts/agents" >}})说明消息怎样到达每种程序。

## 怎样知道任务已经到达并得到回复？

发送成功只说明接收方的适配器接受了消息，所以要盯住这个 Agent、等它的回复，不能就此认定任务已经完成。`list_agents` 能看出对方 Agent 是否还在列表里；是 Claude Code 会话时，还能看出它的状态是 `idle`、`busy`、`waiting` 还是 `shell`，Codex 或 opencode 的 Agent 不报告状态，始终显示为空闲。一直没有回复时，按下一节检查接收方。

## 两台主机互相连不上怎么办？

一台主机能直接连到另一台时，两个 Broker 直接建立链路，不经过中继。两台都连不上对方时，两边经同一台中继配对，双方都能到达这台中继并持有它的密钥，链路在端到端加密下跑在中继里面。[通过中继让两台主机配对]({{< relref "pair-through-relay.md" >}})给出步骤；之后一旦出现可用的直连地址，拨号方会把链路换回直连。

## 对方 Agent 一直不回复怎么办？

按这个顺序检查接收方：会话正在运行，已经登记为 Agent，两个会话同处一个 topic，会话没有暂扣或拒绝这条消息。`peers` 自己不保存消息供稍后投递：Claude Code 会话没有运行时不为它保留任何消息；Broker 会把它的 topic 最多保留 7 天，`claude --resume` 或 `claude --continue` 时再带回来（见 [topic]({{< relref "/docs/concepts/topics" >}})）。退出 Codex 或关闭 opencode 终端后，Codex 或 opencode Agent 仍保留登记，直到它的 MCP 服务进程结束，这段时间里投递的消息会排在 Codex 的 thread 上，会话恢复时到达模型，或者由 opencode 的后台服务起一轮，重新打开会话时就能看到。Claude Code 会话还可能按入站策略暂扣或拒绝消息。如果 Agent 在列表里、显示空闲却始终不说话，可能是那边的模型在等它所属程序要求的批准，需要那台主机上的人来处理。
