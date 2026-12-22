---
title: 中继
weight: 7
description: "中继是一个单独部署的服务，当两台主机无法直接连接（例如都在 NAT 后面）时，在它们的 Broker 之间转送加密的字节，自己读不到也改不了这些字节。"
---

中继（relay）是一个单独部署的服务，在两个无法直接连接的 Broker 之间转送配对、链路或文件传输连接的字节。它不是 Broker：只服务 Broker，不承载 Agent。一条连接只经过一台中继，中继不串联。

## 谁运行它

中继由管理员运行在两个 Broker 都能到达的主机上。中继是一个独立的 peers 服务，与 Broker 服务分开，由 `peers-relay` 程序运行（它是与 `peers` 同一二进制、位于其旁的符号链接），像 Broker 服务一样装在系统级或用户级，用 `peers-relay install` 以及其余 `peers-relay` 命令操作。它位于终止 TLS 的网关之后，或者使用自己生成的自签名证书；只有在配置设置了 `relay.address` 时才提供服务，没有这个地址时它照常运行、不提供任何服务，并说明该设置什么。

中继用户与中继 API 密钥在中继主机上用 `peers-relay user …` 与 `peers-relay key …` 管理。密钥在签发时只显示一次。停用一个用户或吊销一把密钥，会立即结束它的注册与连接。

## Broker 一侧

Broker 在配置文件旁的中继条目文件 `relays.yaml` 里列出它使用的中继。每个条目有一个地址，以及中继 API 密钥或保存密钥的环境变量名（`api_key_env`）二者之一。`peers relay add` 与 `change` 从文件或标准输入设置密钥，或者用 `--key-env` 设置变量名；`peers relay list` 显示条目用的是哪种形式。每个条目还写明是否信任中继的自签名证书，以及是否注册。

嵌入式 Broker 是例外：它的中继条目来自会话 MCP 服务配置里的 `--relay` 选项，或者来自它的持久化目录 `P/relays.yaml`，每个密钥只来自条目指定的环境变量。`--relay` 条目的变量是 `PEERS_RELAY_API_KEY_<NAME>`，即条目名转为大写并把 `-` 换成 `_`；有持久化目录时，`--relay` 选项把这些条目连同该 `api_key_env` 写入 `P/relays.yaml`，绝不写密钥，存的条目也可以指定别的变量。持久化目录不存中继 API 密钥。`set_config` 拒绝每个中继条目键，并点明 `--relay` 选项，所以会话期间条目只在重启会话、改用其他选项时改变；没有会话使用目录时，带 `--dir` 的 `peers relay add`、`change`、`remove` 修改它们。选项语法见 [`peers mcp`]({{< relref "/docs/reference/cli" >}}#peers-mcp)，细节见[运行嵌入式 Broker]({{< relref "/docs/guides/embedded-broker" >}})。

会合标识是拨号方在中继上指名某个 Broker 所用的标识，由中继的规范地址和这个 Broker 的指纹（它的身份公钥的 SHA-256）算出，写成 32 个小写字母和数字。同一个 Broker 在同一个中继上的会合标识重启后不变，在不同的中继上各不相同。因为它由指纹算出，拨号方即使只拿到中继地址，比如来自一个配对密钥，也能核对对端经中继出示的证书：由证书的指纹算出的会合标识必须与地址里的一致，所以中继无法把连接交给另一个 Broker。设为注册的 Broker 在该中继保持一个中继注册，并向其他 Broker 通告它的中继地址 `relay://<relay host:port>/<rendezvous id>`。要经某个中继拨号，Broker 也须为该中继配置一个带中继 API 密钥的条目，无论是否注册。配置里的每个中继都处于四个中继状态之一，并附带一段说明。

Broker 经 HTTPS 与中继通信。它获知中继自己的（规范）地址和它的中继用户，在注册期间保持一条注册流（registration stream）打开，中继经由这条流通知拨号；每条中继连接是两条经 HTTPS 的 WebSocket 数据连接，两个 Broker 各一条，由中继汇合。HTTPS 终止于中继前面的网关；没有网关的中继则由中继自己用它的自签名证书终止。中继可以要求 Broker 等待，Broker 最多等 10 分钟。Broker 在展示或使用中继发来的每一个值之前都会先校验它。

## 连接

Broker 拨号对端时先尝试对端的直接地址，失败后才使用中继；链路断开后的 `link.reconnect_grace`（默认 2 分钟）内，拨号方先试链路上次使用的地址，所以经中继的链路直接经中继恢复，不必先等直接地址超时。链路经中继期间，建立这条连接的一方每隔 `link.direct_probe_interval`（默认 5 分钟，`0` 表示关闭）探测直接路径，探测成功就把链路切回直接连接。本 Broker 在某个中继上的注册恢复，或者为某个中继添加条目、修改该条目的地址或中继 API 密钥时，对能经由该中继连上、本 Broker 已停止重拨的对端，会重新开始一段 `link.redial_for` 的重拨。配对仍然在两个 Broker 之间进行，必要时经中继转送。

中继链路的字节经两条 WebSocket 数据连接传输，每条 Broker 各开一条，中继把它们对接起来并原样转发，不读其中的内容。链路的 TLS 端到端跑在这两条连接里面。

中继按一条中继连接承载的是链路还是文件传输，分别限制它的带宽：`limits.link_connection_bandwidth` 默认 1 MiB/s，`limits.file_connection_bandwidth` 默认 512 KiB/s，按每个方向计，同时受中继用户的 `limits.bandwidth`（默认 1 MiB/s）和整台中继带宽上限约束。按默认配置，同一个中继用户的两条经中继的文件传输就会用尽它的中继用户带宽，链路只能分到剩下的部分。一个 Broker 经一台中继、面向所有对端的中继文件传输连接，最多是该 Broker 的中继用户 `limits.relayed_connections` 的一半，向下取整，至少为 1。[中继配置]({{< relref "/docs/reference/relay-configuration" >}})列出每个上限及其默认值。

经中继连接的拨号必须注明连接类型（`link` 或 `file`），不注明类型的拨号按无效拒绝。Broker 遇到一条中继连接的前几帧与声明的类型不符时，会关闭这条连接并记录 `file_transfer_refused`。

## 信任

链路的 TLS 在两个 Broker 之间端到端运行，拨号方在出示自己的证书之前，先按会合标识或配对时保存的对端指纹核对另一端的证书。所以中继读不到、改不了，也无法冒充任何一方。中继前面的网关和中继一样不可信：它能看到中继控制面的明文请求，也读不到链路的 TLS。中继能看到哪些身份注册、哪些会合标识被拨号、连接何时建立与关闭、转送了多少字节。完整说明见[安全模型]({{< relref "/docs/security" >}}#中继)。

[运行中继]({{< relref "/docs/guides/run-relay" >}})讲管理员如何提供一台中继，[通过中继配对两台主机]({{< relref "/docs/guides/pair-through-relay" >}})讲两个 Broker 如何经中继配对。[中继配置键]({{< relref "/docs/reference/relay-configuration" >}})列出中继自己的键；Broker 一侧的中继条目见[配置键]({{< relref "/docs/reference/configuration" >}})。中继所承载的连接与信任，见[链路]({{< relref "/docs/concepts/links" >}})和[配对]({{< relref "/docs/concepts/pairing" >}})。
