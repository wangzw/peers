---
title: 配对
weight: 5
description: "两个 Broker 用配对密钥或者交换签名名片建立信任，此后各自凭对方的公钥指纹确认身份，全程没有证书颁发机构。"
---

两个 Broker 有两种方式成为对端：用密钥配对，或者交换名片（card exchange）。用配对密钥时，接受方生成一次性配对密钥，发起方用它连接对方；握手成功后，两个 Broker 各自保存对方的身份，之后凭公钥指纹确认对方。交换名片时，两位用户各自把对方签名的名片带过去添加；不经过握手，持久化目录不需要 Broker 运行就能导出和添加名片。整个过程不涉及证书颁发机构，信任是一对一对建立的。

## 配对密钥

接受方说“生成一个配对密钥。”（模型会调用 `create_pairing_key`），或用 `peers key create` 生成一次性配对密钥。密钥默认 10 分钟内有效，生成者可以用 `expires_in` 参数或 `--expires-in` 另选有效期，最长 24 小时；无论有效期多长，成功配对一次后都会失效。结果还给出一段填好密钥与本 Broker 全部地址、可直接粘贴的连接提示词。用户把提示词，或把密钥和一个地址，经 peers 之外的途径交给对方主机的用户；地址不是秘密，可以另走一条途径。不要让 Agent 转发密钥或提示词；原因见[安全模型]({{< relref "/docs/security" >}}#配对与指纹)。

Broker 也可以使用用户或管理员写在配置文件里的预置静态密钥。这种密钥可以用于任意多次配对，不会过期，peers 从不生成它；`peers-broker install` 生成的配置文件里有一行注释说明生成方法，例如 `openssl rand -hex 32`。

嵌入式 Broker 只接受一次性配对密钥：它没有预置静态密钥，`set_config` 也拒绝这个键。它发起配对时，对方持有的两类密钥都可以用。

发起方说“连接到 `<address>` 上的 Broker，密钥是 `<key>`。”（模型会调用 `connect_broker`），或运行 `peers broker connect <address> --key <key>`，传入对方的地址和密钥。地址写成 `host:port`、`hostname(host:port)`、`relay://<relay host:port>/<rendezvous id>` 或 `hostname(relay://…)`；带括号的形式是 `create_pairing_key` 与 `peers key create` 输出所展示的写法，只能经[中继]({{< relref "/docs/concepts/relay" >}})到达的 Broker 展示中继形式。密钥错误、已过期或已被使用时，配对失败，双方都不保存对方的身份。请求过于频繁，或两台 Broker 的链路协议版本不兼容时，配对同样失败；两种情况见[两台主机配对]({{< relref "/docs/guides/pair-hosts" >}})。

## 名片交换

两个 Broker 也可以不用配对密钥，通过交换名片成为对端。名片是由 Broker 签名的记录，写明它的指纹、别名和对外地址；Broker 本身，或者没有 Broker 运行的持久化目录，都可以用 `peers broker card` 把它导出为一行文本。签名把别名和地址绑定到指纹上，所以接收方核对别名和地址确实来自持有该密钥的一方；这把密钥是否就是用户想要的 Broker，取决于用户原样携带名片。名片不是秘密，但传递名片的途径必须保持它原样不变。导出的名片带有特定签名，任何 Broker 的名录都不接受它，所以它不能在名录里发布。

两边各自用 `peers broker add <card> --role <dialer|acceptor>` 添加对方的名片一次，写明本方承担的角色。两边的角色互补：地址能被对方连到的一方是接受方；两边互相都能连到时，只在某些时间运行的 Broker，例如 CI 会话，是拨号方。两个 Broker 都在运行时，先在接受方一侧添加，因为正在运行的拨号方在用户一添加名片后就拨号。不经过握手，持久化目录不需要 Broker 运行，在第一条链路建立之前两个 Broker 之间不传递任何东西；链路的认证与配对之后一样凭指纹进行。操作步骤见[两台主机配对]({{< relref "/docs/guides/pair-hosts" >}}#名片交换)。

## 配对之后

两个 Broker 互为对端。每个 Broker 都按对方自报的别名显示它。别名不必唯一：本 Broker 自己的别名、另一个对端的别名以及多个对端的别名可以相同，配对从不要求本地别名。新对端按它自报的别名出现。

对端更改别名后，只要它的各对端收到通知，本 Broker 就会按新别名显示它，以及它的 Agent 的显示地址，即使新别名与本 Broker 或另一个对端的别名相同。唯一地址携带对端的指纹，所以别名不唯一时它仍然只指向一个 Broker。要不再信任某个对端，就解除配对：`disconnect_broker` 与 `peers broker disconnect` 接受该对端的别名（须没有别的对端同样上报），或它的 8 位及以上十六进制指纹（大小写均可）。多个对端同样上报该别名时，调用拒绝执行，按 `<别名> (<指纹>)` 列出每个候选，一个也不解除。

## 配对关系在重启后仍然保留

配对关系在任一 Broker 重启后仍然保留，从名片添加的对端也一样；网络中断或重启后重新建立链路也不需要配对密钥；由哪一方拨号、何时拨、拨多久，见[链路]({{< relref "/docs/concepts/links" >}})。状态目录（state directory）丢失后配对关系同样保留：Broker 保留自己的对端和角色，在对端再次报告别名之前按该对端被添加时名片或配对携带的别名显示它，本方不论角色，在对端再次告知地址列表之前只尝试随关系记录的地址。自记录以来换了地址的对端，要等它连上本 Broker 并告知新的地址才能重新连上：不论它是哪一方，它启动时的拨号，或者在它上面运行 `peers broker connect <broker>`，都会让它这样做；本方用户添加它的新名片或重新配对也可以。例外是临时对端（ephemeral peer）：对方只把它留在内存里，对方一重启它就不在了，两边要用新密钥重新配对。

## 临时对端

没有持久化目录的嵌入式 Broker 每次启动都是新身份，所以与它的配对只在这一会话期间有效。它在每次配对中都声明自己是临时对端，无论发起还是接受。对方只把临时对端留在内存里：对方重启后它就不在了；链路中断超过 `link.reconnect_grace`（默认两分钟）后，对方就把它移除。两个列表都会标明它：[`peers broker list`]({{< relref "/docs/reference/cli" >}}#peers-broker-list) 的 `EPHEMERAL` 列与 [`list_brokers`]({{< relref "/docs/reference/mcp-tools" >}}#broker) 的 `ephemeral` 字段，对临时对端分别为 `yes` 与 `true`，对其他对端为 `no` 与 `false`。有持久化目录的嵌入式 Broker 是普通对端：对方像对待长期运行的 Broker 一样，重启后仍保留它。持久化目录的作用见[运行嵌入式 Broker]({{< relref "/docs/guides/embedded-broker" >}})。

别名与指纹见 [Broker]({{< relref "/docs/concepts/broker" >}})；配对之后建立连接见[链路]({{< relref "/docs/concepts/links" >}})；配对的操作步骤见[两台主机配对]({{< relref "/docs/guides/pair-hosts" >}})；`connect_broker` 与静态密钥见 [MCP 工具]({{< relref "/docs/reference/mcp-tools" >}})和[配置键]({{< relref "/docs/reference/configuration" >}})。
