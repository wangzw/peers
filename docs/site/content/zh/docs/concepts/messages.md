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

`from-name` 的值就是发送方字段：发送方的显示地址、`#`，以及发送方 Broker 的 12 位指纹前缀，例如 `api-worker@hostA#6e604bee53a1`。`#` 之后的部分决定回复去哪个 Broker，之前的部分供人阅读。Claude Code、Codex 与 opencode 会话收到的都是同一个信封。

消息正文是纯文本。正文里出现信封的起始或结束标签时，不论大小写，peers 都在 `<` 之后插入一个反斜杠，正文因此伪造不了信封的任何一端。消息连同发送方字段编码成写入 inbox socket 的一行，上限为 1 000 000 字节；发送端直接拒绝超过上限的消息，不会尝试投递。

## 回复

回复也是一条消息。接收方会话调用 `send_message`，把 `from-name` 的整串值逐字复制进 `to`；`#` 之后的部分把回复带到发送方所在的 Broker，所以回复和原消息一样能跨越主机。

目标是否读取、是否回答，由目标自己决定。Claude Code 会话的入站策略可以暂扣或拒绝消息；Codex 与 opencode 会话按各自程序的权限设置处理消息。三种程序各自如何接收消息见 [Agent]({{< relref "/docs/concepts/agents" >}})，适用的控制见[安全模型]({{< relref "/docs/security" >}})。

## 发送结果的含义

接收方接受消息后，发送才算成功：目标 Agent 的 MCP 适配器把消息写进了 Claude Code 会话的 inbox socket，Codex 把消息排进了会话的 thread，或者 opencode 的后台服务把消息加入了会话。成功不表示目标模型已经读过这条消息。

结果有三种：

- `Delivered to the recipient's session (not necessarily read).`：接收方接受了消息。
- `Not sent`：确定没有送达，错误说明原因。
- `Delivery unknown`：发送已经发出，但没有收到确定的答复，peers 无法判断目标适配器是否接受。消息可能已经送达，重发可能让对方收到两份。

系统不缓存、不持久化、也不重投消息。是否重发由发送方 Agent 决定；`send_message` 工具最多等 30 秒，发送等对端多久取决于它的可达状态，见[链路]({{< relref "/docs/concepts/links" >}})。[MCP 工具参考]({{< relref "/docs/reference/mcp-tools" >}})给出结果原文。

## Broker 之间传什么

链路上，两个 Broker 还会交换双方共有的 topic 的成员名单和持有的目录记录（例如 Broker 名片与公开 topic），从而知道这些 topic 里对方有哪些 Agent，以及对方知道哪些公开 topic。消息以投递请求的形式传输，请求里写明消息标识、发送方的名字和消歧标识、目标和剩余预算，正文放在消息体里。这些内容都在链路的 TLS 里传输。

一条文本消息只含纯文本，不带文件，也不带会话上下文。文件改走[文件传输]({{< relref "/docs/concepts/file-transfer" >}})。途中不保存任何消息：链路把消息送到对端 Broker，对端 Broker 要么交给目标 Agent 的适配器，要么报告失败；peers 不为没有运行的会话排队保存消息。上面说的信封由接收方的适配器在写入时加上，不随链路传输。[已知限制]({{< relref "/docs/limitations" >}})列出了消息不能携带的内容。

## peers 与 Agent 通信协议

A2A 是一种开放的 Agent 通信协议。链路投递请求的请求体采用 A2A 的 Message 结构：文本消息有一个文本部分；文件传输消息有一个承载其结构化字段的数据部分，offer 或内联内容还多一个文件部分。peers 不实现 A2A 协议的其他任何部分。链路上的其他帧是 peers 自己的；Agent 看到的信封是 Claude Code 用于跨会话消息的那个。

peers 没有实现 A2A 端点，因此不能与外部 A2A agent 交换消息，也不支持 A2A 的任务、流式传输与推送通知。[已知限制]({{< relref "/docs/limitations" >}})记录了这一条，[安全模型]({{< relref "/docs/security" >}})说明了会话如何处理收到的内容。
