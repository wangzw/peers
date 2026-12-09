---
title: 配对
weight: 4
description: "配对让两个 Broker 用一次性密钥建立信任，此后各自凭对方的公钥指纹确认身份，全程没有证书颁发机构。"
---

配对是两个 Broker 建立信任的过程。接受方生成一次性配对密钥，发起方用它连接对方；握手成功后，两个 Broker 各自保存对方的身份，之后凭公钥指纹确认对方。整个过程不涉及证书颁发机构，信任是一对一对建立的。

## 配对密钥

接受方说“生成一个配对密钥。”（模型会调用 `create_pairing_key`），或用 `peers key create` 生成一次性配对密钥。密钥默认 10 分钟内有效，生成者可以用 `expires_in` 参数或 `--expires-in` 另选有效期，最长 24 小时；无论有效期多长，成功配对一次后都会失效。结果还给出一段填好密钥与本 Broker 全部地址、可直接粘贴的连接提示词。用户把提示词，或把密钥和一个地址，经 peers 之外的途径交给对方主机的用户；地址不是秘密，可以另走一条途径。不要让 Agent 转发密钥或提示词；原因见[安全模型]({{< relref "/docs/security" >}}#配对与指纹)。

Broker 也可以使用用户或管理员写在配置文件里的预置静态密钥。这种密钥可以用于任意多次配对，不会过期，peers 从不生成它；`peers service install` 生成的配置文件里有一行注释说明生成方法，例如 `openssl rand -hex 32`。

嵌入式 Broker 只接受一次性配对密钥：它没有预置静态密钥，`set_config` 也拒绝这个键。它发起配对时，对方持有的两类密钥都可以用。

发起方说“连接到 `<address>` 上的 Broker，密钥是 `<key>`。”（模型会调用 `connect_broker`），或运行 `peers broker connect <address> --key <key>`，传入对方的地址和密钥。地址写成 `host:port`、`hostname(host:port)`、`relay://<relay host:port>/<rendezvous id>` 或 `hostname(relay://…)`；带括号的形式是 `create_pairing_key` 与 `peers key create` 输出所展示的写法，只能经[中继]({{< relref "/docs/concepts/relay" >}})到达的 Broker 展示中继形式。密钥错误、已过期或已被使用时，配对失败，双方都不保存对方的身份。请求过于频繁，或两台 Broker 的链路协议版本不兼容时，配对同样失败；两种情况见[两台主机配对]({{< relref "/docs/guides/pair-hosts" >}})。

## 配对之后

两个 Broker 互为对端。每个 Broker 都按对方自报的别名显示它。别名不必唯一：本 Broker 自己的别名、另一个对端的别名以及多个对端的别名可以相同，配对从不要求本地别名。新对端按它自报的别名出现。

对端更改别名后，只要它的各对端收到通知，本 Broker 就会按新别名显示它，以及它的 Agent 的显示地址，即使新别名与本 Broker 或另一个对端的别名相同。唯一地址携带对端的指纹，所以别名不唯一时它仍然只指向一个 Broker。要不再信任某个对端，就解除配对：`disconnect_broker` 与 `peers broker disconnect` 接受该对端的别名（须没有别的对端同样上报），或它的 8 位及以上十六进制指纹（大小写均可）。多个对端同样上报该别名时，调用拒绝执行，按 `<别名> (<指纹>)` 列出每个候选，一个也不解除。

## 配对关系在重启后仍然保留

配对关系在任一 Broker 重启后仍然保留，网络中断后重新建立链路也不需要配对密钥。例外是临时对端（ephemeral peer）：对方只把它留在内存里，对方一重启它就不在了，两边要用新密钥重新配对。

## 临时对端

没有持久化目录的嵌入式 Broker 每次启动都是新身份，所以与它的配对只在这一会话期间有效。它在每次配对中都声明自己是临时对端，无论发起还是接受。对方只把临时对端留在内存里：对方重启后它就不在了；链路中断超过 `link.reconnect_grace`（默认两分钟）后，对方就把它移除。两个列表都会标明它：[`peers broker list`]({{< relref "/docs/reference/cli" >}}#peers-broker-list) 的 `EPHEMERAL` 列与 [`list_brokers`]({{< relref "/docs/reference/mcp-tools" >}}#broker) 的 `ephemeral` 字段，对临时对端分别为 `yes` 与 `true`，对其他对端为 `no` 与 `false`。有持久化目录的嵌入式 Broker 是普通对端：对方像对待长期运行的 Broker 一样，重启后仍保留它。持久化目录的作用见[运行嵌入式 Broker]({{< relref "/docs/guides/embedded-broker" >}})。

别名与指纹见 [Broker]({{< relref "/docs/concepts/broker" >}})；配对之后建立连接见[链路]({{< relref "/docs/concepts/links" >}})；配对的操作步骤见[两台主机配对]({{< relref "/docs/guides/pair-hosts" >}})；`connect_broker` 与静态密钥见 [MCP 工具]({{< relref "/docs/reference/mcp-tools" >}})和[配置键]({{< relref "/docs/reference/configuration" >}})。
