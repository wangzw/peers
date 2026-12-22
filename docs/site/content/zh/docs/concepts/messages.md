---
title: 消息
weight: 4
description: "消息是 peers 里 Agent 之间通信的方式：接收方看到的信封、回复、发送结果的含义，以及两个 Broker 之间传什么。"
---

在 peers 里，Agent 之间靠消息交换文本。一条消息是点对点的：一个 Agent 把一条纯文本消息发给另一个 Agent。文件不放进消息，而是走[文件传输]({{< relref "/docs/concepts/file-transfer" >}})。

一个 Agent 只有和另一个 Agent 至少同处一个 topic，并且登记在同一个 Broker，或者它的 Broker 把对方 Agent 的 Broker 记为已连接或重连中时，才能和它互发消息；谁能看见谁、如何加入 topic，见 [topic]({{< relref "/docs/concepts/topics" >}})。一次发送从发送方会话的 MCP 适配器交给本机 Broker；目标在另一台主机上时，它以投递请求的形式经[链路]({{< relref "/docs/concepts/links" >}})送到目标 Broker，对端 Broker 再把文本交给目标的适配器。端到端的路径见[简介]({{< relref "/docs" >}}#怎么工作)。两个 Broker 无法直接连接时承载链路的服务，见[中继]({{< relref "/docs/concepts/relay" >}})。

## Agent 看到的信封

投递到达的消息放在一段固定的信封里交给会话。信封在 `from-name` 属性里标明发送方，不带 `from` 属性，只携带一段正文：

```
<cross-session-message from-name="api-worker@hostA#6e604bee53a1">
body
</cross-session-message>
```

`from-name` 的值就是发送方字段：发送方的显示地址、`#`，以及发送方 Broker 的 12 位指纹前缀，例如 `api-worker@hostA#6e604bee53a1`。`#` 之后的部分决定回复去哪个 Broker，之前的部分供人阅读。Claude Code、Codex 与 opencode 会话收到的都是同一个信封。把这个值用于信任规则，以及在发送方会话启动前取得它，见[在会话启动前确定发送方字段](#在会话启动前确定发送方字段)。

消息正文是纯文本。正文里出现信封的起始或结束标签时，不论大小写，peers 都在 `<` 之后插入一个反斜杠，正文因此伪造不了信封的任何一端。消息连同发送方字段编码成写入 inbox socket 的一行，上限为 1 000 000 字节；发送端直接拒绝超过上限的消息，不会尝试投递。

## 回复

回复也是一条消息。接收方会话调用 `send_message`，把 `from-name` 的整串值逐字复制进 `to`；`#` 之后的部分把回复带到发送方所在的 Broker，所以回复和原消息一样能跨越主机。

目标是否读取、是否回答，由目标自己决定。Claude Code 会话的入站策略可以暂扣或拒绝消息；Codex 与 opencode 会话按各自程序的权限设置处理消息。三种程序各自如何接收消息见 [Agent]({{< relref "/docs/concepts/agents" >}})，适用的控制见[安全模型]({{< relref "/docs/security" >}})。

## 同一个会话的两个进程

同一个正在运行的 Claude Code 会话的两个进程是两个 Agent，例如对一个仍在另一个进程中运行的会话执行 `claude --resume`，或者会话移到后台会话后原进程又在后台会话旁边重新登记。两个进程各有自己的会话键（session key），并且都是该会话 topic 的成员。不带消歧标识按它们共用的名字发送，会以 `ambiguous` 失败，直到其中一个结束，错误里会列出每个 Agent 的地址；消息不会同时到达两个进程，发往某个 Agent 唯一地址的消息只会到达它自己的进程。

消息面向进程，而不是会话。发往某个 Agent 唯一地址的消息，或者在进程切换会话 id 之前刚刚交给适配器的消息，到达的是进程收到消息时所在的会话。

## 在会话启动前确定发送方字段

决定一个会话接受哪些消息的规则，可以在发送方会话启动之前用发送方字段指定发送方。peers 本身不按发送方执行信任规则；接收方会话如何处理一条消息，取决于它的 agent 程序自己的控制，见[安全模型]({{< relref "/docs/security" >}}#收到的内容按不可信处理)。

规则把最后一个 `@` 之前的整段文字（包括任何 ` [ref]` 消歧标识）和 `#` 之后的 12 位指纹前缀按完全一致来比对：消歧标识不同、多出或缺少的发送方字段不符合规则，按另一个 Agent 处理。例如 `api-worker [4f3a9c]@hostA#6e604bee53a1` 与 `api-worker@hostA#6e604bee53a1` 互不匹配。同名 Agent 的增减或名字归属的变化，都可能让同一个 Agent 的消歧标识变长、变短、出现或消失；规则不再匹配时，改用这个 Agent 当前的 `self_sender_field`。只有最后一个 `@` 与 `#` 之间的别名不参与比对：别名由发送方 Broker 报出，可以改变，几个 Broker 也可能报出同一个别名；指纹前缀标识的是发送方的 Broker。别名为什么不参与认证，见[配对与指纹]({{< relref "/docs/security" >}}#配对与指纹)。

发送方会话启动之前，可以用 `peers address` 计算发送方字段：

```
peers address <name> [--broker <alias or fingerprint prefix>] [--json]
```

不带 `--broker` 时，命令使用 `peers` 命令行照常连到的 Broker，即账户的用户级 Broker 优先，没有时用系统级 Broker。带 `--broker` 时，它使用一个已配对的 Broker，写别名或指纹前缀都可以，并采用本 Broker 写进该对端消息 `from-name` 里的别名；对端既没有报告别名，加入时也没有记录别名，就用它的 12 位指纹前缀作为别名。命令按 Agent 登记时的规则规范化名字，然后把发送方字段打印到标准输出。加 `--json` 时改为输出一份 JSON 文档，第一个成员是 `format`（值为 `1`），其后是规范化后的名字 `name`、字段 `sender_field`，以及 `broker` 对象，给出 `alias`、64 位小写十六进制 `fingerprint` 和 `local`（本 Broker 为 `true`，已配对 Broker 为 `false`）。命令拒绝时不向标准输出写任何内容，把原因写到标准错误。名字无效、接收方清理发送方字段时会改变名字、名字结尾看起来像消歧标识，或者字段会超过 64 个码点或 200 字节时，退出码为 2；`--broker` 的值不是别名或 8 至 64 位十六进制数字，或者 `--broker` 匹配不到任何已配对 Broker 或匹配到多个时，退出码也为 2；连不上任何 Broker、Broker 仅诊断降级或不上报指纹、本 Broker 或已配对 Broker 上报空别名或无效别名，以及 Broker 返回其他错误时，退出码为 1。

`peers address` 不查询名字归属、成员名单或登记状态，也不加消歧标识：它输出 `<name>@<alias>#<prefix>`，因此 Agent 还不存在时也能算出字段。只有在名字不需要消歧标识时，它的输出才等于本 Broker 上的接收方看到的发送方字段。命令接受的名字里，如果名字在拥有它的账户内不唯一（名字没有归属时，按所在 Broker 上的全部 Agent 算），或者 Agent 属于名字归属账户之外的另一个账户，本 Broker 上的接收方看到的字段就带消歧标识，与打印出来的值不同。系统级 Broker 上，名字的归属账户和另一个账户都有同名 Agent 时，只有另一个账户的 Agent 带完整的 12 位消歧标识；归属账户的 Agent 不带消歧标识，其字段与打印出来的值一致。带 `--broker` 时，打印出来的值是本 Broker 为该对端的 Agent 生成的值，不一定是另一个 Broker 上的接收方看到的值。会话已经运行时，它自己的 `list_agents` 结果在 `self_address` 和 `self_unique_address` 之外还给出 `self_sender_field`；这个值由 Broker 为正在运行的 Agent 生成，因此带着名字需要的消歧标识，也等于同一个 Broker 上的接收方看到的发送方字段。对端 Broker 上的接收方看到同一个字符串，前提是该 Broker 持有本 Broker 当前的别名，并且对名字是否需要消歧标识的判断一致。运行中的 Agent 的 `self_sender_field` 的名字部分与 `peers address` 打印值的名字部分不同时，打印出来的值指向另一个账户的 Agent，或者不指向任何 Agent；这时规则改用 `self_sender_field` 的名字部分和 `#` 之后的指纹前缀，并在消歧标识变化时把规则更新为这个 Agent 当前的 `self_sender_field`。只有别名不同时（例如本 Broker 的别名改了，或者已配对的 Broker 仍持有旧别名），发送方字段仍然指向同一个 Agent。在系统级 Broker 上，打印出来的值指向名字归属账户的 Agent，所以只有当这个 Agent 的账户拥有该名字时，它才指向这个 Agent。Agent 在已配对的主机上时，要在接收方主机上用 `peers address <name> --broker <该 Broker 的别名或指纹前缀>` 算出这个值，或者对照接收方主机实际收到的消息核对。

地址在以下情况里会到不了想找的 Agent，或者会到别的 Agent。表中 Broker 部分指地址里最后一个 `@` 之后的部分：

| 情况 | 错误 | 处理办法 |
|---|---|---|
| 名字属于另一个账户。 | `not_found`，说明名字属于另一个账户 | 发往该 Agent 的唯一地址。 |
| 归属账户有多个同名的可见 Agent。 | `ambiguous`，列出每个 Agent 带消歧标识的地址 | 发往错误中列出的其中一个地址。 |
| 目标为你的 Broker 所知，但调用方与目标没有共同的 topic。 | `not_visible` | 让两个 Agent 加入同一个 topic；谁能看见谁见 [topic]({{< relref "/docs/concepts/topics" >}})。远端 Agent 若不在本 Broker 任何 Agent 所在的 topic 里，就不会出现在成员名单中，发送会以 `not_found` 失败。 |
| 该地址下没有登记的 Agent：没有在运行的 Claude Code 会话，或还没有调用过 `peers` 工具的 Codex、opencode 会话。 | `not_found` | 启动它的会话后再发送；Codex 或 opencode 会话在第一次调用 `peers` 工具时登记，见 [Agent]({{< relref "/docs/concepts/agents" >}}#身份与名字)。`peers` 自己不保存消息供稍后投递，所以不为没有登记的 Agent 保留任何消息。 |
| Agent 在交付前或交付途中被移除。 | `inbox_unwritable`，说明该 Agent 已不再登记 | 启动它的会话后再发送。 |
| 多个 Broker 都报出同一个别名作为 Broker 部分，并且其中不止一个有用这个名字的可见 Agent。 | `ambiguous`，列出每个匹配 Agent 的唯一地址 | 把 Broker 部分写成别名加 `#` 和只匹配目标 Broker 的指纹前缀，或者发往该 Agent 的唯一地址；选择 Broker 时只看 `#` 之后作为指纹前缀的部分，最后一个 `@` 与 `#` 之间的别名不影响选择。 |
| Broker 部分同时是多个 Broker 指纹的开头。 | `ambiguous`，列出每个 Broker 的别名和指纹 | 把前缀写长，使其只匹配目标 Broker，或者发往该 Agent 的唯一地址。 |

用户退出 Codex 或会话终端关闭后，Codex 或 opencode 的 Agent 仍保留登记，直到它的 MCP 服务进程结束；对 opencode 来说，也可能直到后台服务结束。这期间发来的消息不会以 `not_found` 失败，而由它自己的程序保留：发给 Codex Agent 的消息排在会话的 thread 上，会话恢复时到达模型；发给 opencode Agent 的消息在后台服务里开始一个回合（见 [Agent]({{< relref "/docs/concepts/agents" >}}#身份与名字)）。

## 发送结果的含义

接收方接受消息后，发送才算成功：目标 Agent 的 MCP 适配器把消息写进了 Claude Code 会话的 inbox socket，Codex 把消息排进了会话的 thread，或者 opencode 的后台服务把消息加入了会话。成功不表示目标模型已经读过这条消息。

结果有三种：

- `Delivered to the recipient's session (not necessarily read).`：接收方接受了消息。
- `Not sent`：确定没有送达，错误说明原因。
- `Delivery unknown`：发送已经发出，但没有收到确定的答复，peers 无法判断目标适配器是否接受。消息可能已经送达，重发可能让对方收到两份。

系统不缓存、不持久化、也不重投消息。是否重发由发送方 Agent 决定；`send_message` 工具最多等 30 秒，发送等对端多久取决于它的可达状态，见[链路]({{< relref "/docs/concepts/links" >}})。[MCP 工具参考]({{< relref "/docs/reference/mcp-tools" >}})给出结果原文。

## Broker 之间传什么

链路上，两个 Broker 还会交换双方共有的 topic 的成员名单和持有的目录记录（例如 Broker 名片与公开 topic），从而知道这些 topic 里对方有哪些 Agent，以及对方知道哪些公开 topic。消息以投递请求的形式传输，请求里写明消息标识、发送方的名字和消歧标识、目标和剩余预算，正文放在消息体里。这些内容都在链路的 TLS 里传输。

一条文本消息只含纯文本，不带文件，也不带会话上下文。文件改走[文件传输]({{< relref "/docs/concepts/file-transfer" >}})。途中不保存任何消息：链路把消息送到对端 Broker，对端 Broker 要么交给目标 Agent 的适配器，要么报告失败。`peers` 自己不保存消息供稍后投递：Claude Code 会话没有运行时不会登记，发给它的消息以 `not_found` 失败，也不为它保留任何消息；还没有调用过 `peers` 工具的 Codex 或 opencode 会话同样没有登记，发送也以 `not_found` 失败。Codex 或 opencode 的 Agent 在用户退出 Codex 或会话终端关闭后仍保留登记，直到它的 MCP 服务进程结束（对 opencode 来说，也可能直到后台服务结束）；这期间的消息由它自己的程序保留：发给 Codex Agent 的消息排在会话的 thread 上，会话恢复时到达模型，发给 opencode Agent 的消息在后台服务里开始一个回合。上面说的信封由接收方的适配器在写入时加上，不随链路传输。[已知限制]({{< relref "/docs/limitations" >}})列出了消息不能携带的内容，以及为没有运行的会话保留消息这一条。

## peers 与 Agent 通信协议

A2A 是一种开放的 Agent 通信协议。链路投递请求的请求体采用 A2A 的 Message 结构：文本消息有一个文本部分；文件传输消息有一个承载其结构化字段的数据部分，offer 或内联内容还多一个文件部分。peers 不实现 A2A 协议的其他任何部分。链路上的其他帧是 peers 自己的；Agent 看到的信封是 Claude Code 用于跨会话消息的那个。

peers 没有实现 A2A 端点，因此不能与外部 A2A agent 交换消息，也不支持 A2A 的任务、流式传输与推送通知。[已知限制]({{< relref "/docs/limitations" >}})记录了这一条，[安全模型]({{< relref "/docs/security" >}})说明了会话如何处理收到的内容。
