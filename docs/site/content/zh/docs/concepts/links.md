---
title: 链路
weight: 6
description: "链路是两个已配对 Broker 之间唯一的长期连接，由拨号方建立并在断开后重连，双向传递消息。"
---

链路是两个已配对 Broker 之间的长连接。每对对端之间只有一条链路，双向传递消息。

拨号方是发起配对的一方。它建立链路，并在断开后重新建立；接受方等待拨号方连入，并告诉它该用哪些对外地址。两个 Broker 配对之后，重建链路既不需要配对密钥，也不需要用户操作。

一对对端里的两个 Broker 必须使用同一个链路协议版本。版本不同时，配对关系照常保存，但链路建不起来，两台主机上的 Agent 互相看不见。这是“重建链路不需要用户操作”的唯一例外：把较旧的一台更新到与另一台相同的版本，拨号方会自动重新建立链路，不用重新配对。原因可以在 `peers broker list` 和 `list_brokers` 的结果里看到。

## 直接连接与中继连接

Broker 之间直接连接，或者经过双方共用的[中继]({{< relref "/docs/concepts/relay" >}})（relay）连接。消息不经第三个 Broker 转发，也没有集中式注册中心。嵌入式 Broker 没有监听器，所以它要么自己拨号对方，要么由对方经它持有注册的中继到达它。两台主机互相都无法连接时，例如双方都在 NAT 之后，两个 Broker 可以经过中继配对并建立链路；中继只转送加密的字节，读不到内容。经中继时，每个 Broker 各自向中继地址建立自己的 HTTPS 连接，中继把两条连接汇合到一起。拨号方先尝试直接地址，一旦有直接连接可用就切回直接连接。步骤见[两台主机通过中继配对]({{< relref "/docs/guides/pair-through-relay" >}})。

链路上的全部流量都加密。

两个已配对 Broker 上的 Agent 之间传文件时，文件在两个 Broker 之间传输；同一个 Broker 上的 Agent 之间不需要链路。跨一对 Broker 时，小文件放在一条链路消息里传，和任何消息一样，链路的 TLS 保护它免受中继窥探，但两个 Broker 以明文经手它；更大的文件走一条单独的文件传输连接。这条连接由两个 Broker 在链路当前使用的路径上建立，直接连或经同一个中继；无论文件朝哪个方向流，都由拨号方建立，每个 Broker 转发记录并限制连接的带宽。这条连接跑在两个 Broker 之间的 TLS 里，所以中继读不到它的字节。两个适配器用每次传输协商出的密钥对文件内容做端到端加密；只有 `Start`、`Ready` 的 nonce 和密钥建立之前发出的 `Abort` 是明文，Broker 能读到这些，而文件内容对 Broker 和中继都不可读；已经建立的文件传输连接在链路中断后仍然存活。两个 Agent 用同一个 Broker 时，既不涉及链路，也不开文件传输连接：在同一台主机上以同一个操作系统账户运行的两个适配器经接收方的私有 Unix socket 直接复制文件；其他声明支持直接传输的本地适配器在 Broker 牵线的 Unix socketpair 上交换加密记录；交接失败或适配器不带直接传输能力时，改走由这个 Broker 加密转发的拼接路径。几种投递方式见[文件传输]({{< relref "/docs/concepts/file-transfer" >}})。

系统不缓存、不持久化、也不重投消息。一次发送要么写入目标会话的 inbox socket 并报告成功，要么返回以 `Not sent` 开头的错误，要么因为请求已经发出但没有收到确定答复而报告送达情况未知；请求从未发出的发送不会报告送达情况未知。对端 Broker 报来本 Broker 认不出的错误时，按 `Delivery unknown` 处理。是否重发由发送方 Agent 决定。一次发送内部的重试，由接收方 Broker 按消息标识去重。送达情况未知之后再发，算一条新消息，目标会话可能收到两份。

每个 Broker 按自己观察到的情况，把每个对端记为已连接、重连中或不可达，所以一对 Broker 的两边可能暂时不一致。链路断开后，对端在 `link.reconnect_grace` 这段时间内处于重连中，默认 2 分钟：它的 Agent 仍然列出、仍可寻址，发给其中某个 Agent 的消息在 `send.request_timeout` 内等待链路恢复，拨号方每隔 `link.reconnect_min` 重试一次。超过这段时间、本 Broker 启动后还没建立过链路、对端以只有用户才能消除的原因拒绝链路，或者一轮里试过的每个中继都说对端未在那里注册且自链路断开以来没有重启过时，对端即为不可达：它的 Agent 不再列出，发给其中某个 Agent 的消息立即以 `Not sent` 失败，并说明对端从何时起不可达以及最近一次的原因。链路中断超过 `link.reconnect_grace` 后，本 Broker 把临时对端（ephemeral peer）移除；如果本 Broker 是它的拨号方，也停止向它拨号。临时对端见[配对]({{< relref "/docs/concepts/pairing" >}}#临时对端)。

链路两端的信任从何而来，见[配对]({{< relref "/docs/concepts/pairing" >}})；链路使用的地址见[Broker]({{< relref "/docs/concepts/broker" >}})；配对与协作的步骤见[两台主机配对]({{< relref "/docs/guides/pair-hosts" >}})和[在同一个 topic 里协作]({{< relref "/docs/guides/collaborate-in-topic" >}})；一次发送最多等待多久，见[配置键]({{< relref "/docs/reference/configuration" >}})。
