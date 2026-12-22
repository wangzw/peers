---
title: 两台主机配对
linkTitle: 两台主机配对
weight: 7
description: "在接受方主机创建一次性配对密钥，从另一台主机发起连接并检查链路，或者交换名片，完成两个 Broker 的配对，让两台机器上同处一个 topic 的会话能够互相发现、互发消息。"
---

配对让两个 Broker 凭指纹互相信任。两个 Broker 成为对端有两种方式：用一方生成、双方共有的密钥配对，或者交换名片（card exchange），两位用户各自把对方签名的名片带过去添加。整个过程不涉及证书颁发机构，信任是一对一对建立的。

## 开始之前

- 两个 Broker 都在运行，彼此尚未配对。
- 在接受配对的那台主机上，Broker 按默认地址监听：本机全部地址的 17443 端口。另一台主机能连到接受方 Broker 的某个对外地址；另一台主机可以位于 NAT 之后。
- 两台主机互相无法直接连接时，经过双方共用的中继（relay）配对；见[两台主机通过中继配对]({{< relref "pair-through-relay.md" >}})。
- 两位用户之间有一条 peers 之外的可信途径，用来传递连接提示词与密钥。
- 运行会话或终端命令的账户对各自的 Broker 配置文件有写权限。用户级 Broker 的配置文件属于该账户，所以自然满足。系统级 Broker 上，管理组拥有写权限：组成员在该侧直接执行命令；不在组内的账户请管理员把它加入组，或由管理员代为执行。本账户的用户级 Broker 正在运行时，用 `sudo` 访问系统级 Broker。管理组与权限规则见[管理组]({{< relref "management-permissions.md" >}}#管理组)。嵌入式 Broker 不检查配置文件权限。
- 嵌入式 Broker 可以发起直接配对，但不能成为直接配对的接受方，因为它不监听任何地址。它怎样配对（经中继）见[运行嵌入式 Broker]({{< relref "embedded-broker.md" >}})。持久化目录也可以在没有任何 Broker 运行时通过交换名片预先配好：见[名片交换](#名片交换)与[为 CI 准备持久化目录]({{< relref "embedded-broker.md" >}}#为-ci-准备持久化目录)。

## 生成配对密钥

在接受方主机上说“生成一个配对密钥。”并批准这次调用（模型会调用 `create_pairing_key`），或者在终端运行：

```sh
peers key create
```

两种做法都会给出：

- 一个一次性配对密钥，默认 10 分钟后失效，成功配对一次后也失效；要更长的有效期（最长 24 小时），可以说“生成一个 2 小时有效的配对密钥。”，或运行 `peers key create --expires-in 2h`；
- 本机 Broker 的对外地址，每项都在前面带上主机名：机器的系统主机名，即操作系统为本机报告的名称，字母、数字、`.`、`-`、`_` 以外的字符替换为 `-`，不是 `broker.alias`；
- 一段填好密钥与地址、可直接粘贴的连接提示词。

把连接提示词经 peers 之外的途径交给对方主机的用户，不要让 Agent 转发；原因见[安全模型]({{< relref "/docs/security" >}}#配对与指纹)。地址不是秘密，可以与密钥分开传递。

## 在另一台主机上发起配对

在另一台主机的会话里粘贴连接提示词并批准这次调用（模型会调用 `connect_broker`），或者运行：

```sh
peers broker connect <address> --key <key>
```

提示词里就有这条命令，地址与密钥已经填好，可以直接在另一台主机上运行，也可以把整段提示词粘贴进那里的会话。地址写成 `host:port`，或者按对方展示的原样写成 `hostname(host:port)`；后一种写法里的主机名只供用户辨认，不用于连接。手写 `hostname(host:port)` 放进 shell 命令时要加引号，提示词里的命令已经加好。

两种做法都会给出接受方 Broker 的别名和指纹，以及链路是否已建立。链路建立起来或已经失败时调用即返回，否则配对完成 15 秒后返回；`peers broker connect` 随后打印，例如：

```text
Paired the user-level Broker with <alias> (<fingerprint>).
Link established, direct.
```

链路失败时，第二行给出原因，例如 `Link failed: both Brokers consider themselves the dialer for this pair; pair again to fix the roles.`，命令以退出码 1 结束。链路还在建立时，这一行以 `Link not established yet` 开头，说明本 Broker 仍在尝试；按下一节检查链路。

## 检查链路

在两台主机上分别说“列出本 Broker 知道的 Broker。”（模型会调用 `list_brokers`），或者运行 `peers broker list`。两边都会把对方列为对端，状态为 `connected`。对端一项还会给出本 Broker 的角色：用密钥调用 `connect_broker`，或运行 `peers broker connect <address> --key <key>` 配对的一方是 `dialer`，生成密钥的一方是 `acceptor`。

网络中断后，拨号方无需用户操作就会重新建立链路，最多持续 `link.redial_for`，默认 10 分钟。接受方在断开后不重拨，因此这条双向链路只需要一个方向可达。任一 Broker 重启时，都会用它预计能连上的地址主动拨号对方：它能用的中继地址、主机名、公网地址、本机或它所在网络里的地址、配对或添加对方名片时记下的地址（其中的中继地址只有在本方能使用该中继时才会拨号），或者上一次连上对方所用的地址。

## 名片交换

两个 Broker 也可以不用配对密钥，通过交换名片成为对端。名片是一行文本，由 `peers broker card` 打印、由它的 Broker 签名；它不是秘密，但必须原样送达，因为签名把别名和地址绑定到指纹上，信任建立在用户原样携带名片之上。不要在名录里发布名片；导出的名片带有特定签名，任何 Broker 的名录都不接受它。

两边各自打印名片，并把它带给对方的用户：

```sh
peers broker card
```

两边各自添加对方的名片，写明本方承担的角色：

```sh
peers broker add '<card>' --role <dialer|acceptor>
```

两边的角色互补。地址能被对方连到的一方是接受方；两边互相都能连到时，只在某些时间运行的 Broker，例如 CI 会话，是拨号方。两个 Broker 都在运行时，先在接受方一侧添加名片，因为拨号方一侧一添加名片就会立即拨号；拨号方一侧先添加时，它的尝试被拒绝，随即停止拨号，直到本方用户再次添加名片或运行 `peers broker connect <broker>`（见[特殊情况](#特殊情况)）。命令会打印对方必须承担的角色；本方是拨号方时还会打印添加的先后顺序：

```text
Added <alias> (<fingerprint>) as a peer of the <level>-level Broker; this side is the <role>.
```

替换指纹相同的已有对端时，第一行改为以 `Replaced the peer <alias> (<fingerprint>) …` 开头。第二行在本方是接受方时是 `On the other side, add this side's card with --role dialer.`，在本方是拨号方时是 `On the other side, add this side's card with --role acceptor before this side first dials it; a dial it refuses stops this side's dialing, and adding its card here again or running peers broker connect <broker> dials it again.`。带 `--dir` 的命令把其他命令里的 `the <level>-level Broker` 换成 `Broker of persistence directory <dir>`。

两边都添加之后，链路无需密钥就能建立：正在运行的拨号方立即拨号，接受方此时不拨号。在第一条链路建立之前，两个 Broker 之间不传递任何东西；链路的认证与配对之后一样凭指纹进行。在那之前，两边按对方名片携带的别名显示对方，也靠这个别名找到对方。添加名片需要对配置文件的写权限，带 `--dir` 时需要对持久化目录的所有权；打印名片需要对配置文件的读权限。添加的名片里带有中继地址时，本方要拨号就需要为那台中继配置一个中继条目：拨号方总要拨号，接受方在启动时和运行 `peers broker connect <broker>` 时拨号；名片里没有本方能用的地址时，`peers broker add` 会说明。嵌入式 Broker 的条目见[通过中继配对两台主机]({{< relref "pair-through-relay.md" >}}#嵌入式-broker)。持久化目录可以在任何会话启动之前这样配好；完整步骤见[为 CI 准备持久化目录]({{< relref "embedded-broker.md" >}}#为-ci-准备持久化目录)。

## 特殊情况

- 密钥过期或已经用过一次。一次性配对密钥有效期默认 10 分钟，或为生成时所选的有效期，成功配对一次后失效。超过时间再使用会返回密钥无效或已过期的错误，双方都不保存对方的身份。重新生成一个密钥，从头再来。
- 配对因请求过于频繁被拒。没有匹配上密钥的配对请求按来源限次，经同一个中继的请求合计另有上限，全部来源合计也另有上限；超过任一上限时，对方以 `try again later` 拒绝。限额在比对静态密钥之前检查，所以达到任一上限后，带静态密钥的请求同样被拒。匹配上静态密钥的请求不计入次数，经中继到达的除外。模型看到的是 `Not connected: try again later (code: pairing_rejected)`，`peers broker connect` 打印的是 `peers broker connect: pairing_rejected: try again later`。等一分钟再试。
- 两台 Broker 的链路协议版本不同。配对阶段这句用 `the other Broker`，与下文链路阶段用 `this peer` 的报错区分开。模型看到的是 `Not connected: link protocol version incompatible with the other Broker; upgrade the older Broker (code: pairing_rejected)`，`peers broker connect` 打印的是 `peers broker connect: pairing_rejected: link protocol version incompatible with the other Broker; upgrade the older Broker`。把较旧的 Broker 升级，让两边使用同一个链路协议版本。早于 v0.6.0 的 Broker 向本 Broker 发起配对时，旧的一方报协议错误，本 Broker 在审计日志里记一条 `pairing_failed`，`detail` 为 `version incompatible`。反过来，本方去连更旧的 Broker 时，即使密钥正确，对方也报 `pairing key is invalid`。
- 展示的地址连不上。随密钥给出的地址未必能从对方连上，例如接受方主机位于端口转发之后。提示词列出多个地址时，最后一行给出其余可选地址。改用一个对方能连上的地址，说“连接到 `<address>` 上的 Broker，密钥是 `<key>`。”（模型会调用 `connect_broker`），或者在 `peers broker connect` 里使用它。
- 经中继的配对在中继处失败。模型看到的是 `Not connected: <reason> (code: relay_failed)`，`peers broker connect` 打印的是 `peers broker connect: relay_failed: <reason>`；完整的原因列表见 [MCP 工具]({{< relref "/docs/reference/mcp-tools" >}}#broker) 与 [`peers broker connect`]({{< relref "/docs/reference/cli" >}}#peers-broker-connect)。本 Broker 已停用该中继时，这次配对不会连接它；报错会点出该中继，说明是它拒绝了 API 密钥及原因，还是本 Broker 的登记被同一身份下的另一次登记取代，并说明改动该中继的条目（用 `peers relay change <name>`，或改 `relays.yaml`）或重启 Broker 即可恢复使用。
- 网络中断。配对完成后，拨号方不需要密钥就会重连，最多持续 `link.redial_for`。稍等片刻，再说一次“列出本 Broker 知道的 Broker。”（模型会调用 `list_brokers`），或者运行 `peers broker list` 检查，对端会回到 `connected`。
- 对端列为 `stopped`。本 Broker 是拨号方，`link.redial_for` 过去仍没有链路，已经停止重拨；`DETAIL` 与 `status_detail` 会说明这一点。对端仍保持配对，对端连入时链路就会恢复，例如对端的 Broker 重启并且能连上本 Broker 时；如果某个中继能连上对端，它对本 Broker 变得可用时，链路也会恢复，即为该中继添加条目、修改该条目的地址或中继 API 密钥，或者本 Broker 在该中继上的注册恢复。对方主机可达之后，说“重新拨号 Broker `<alias>`。”（模型会调用带 `broker` 的 `connect_broker`），或运行 `peers broker connect <alias>`；结果会说明链路是否已建立。在接受方上执行同样的请求，它会尝试连接拨号方几次。
- 详情显示两个 Broker 都认为自己是接受方。双方都把对方当作由自己接受的对端，所以都不重拨，启动时各自的尝试也会被对方拒绝。在两边都解除配对后重新配对，或者以互补的角色重新添加对方的名片。
- 链路一直建不起来，详情显示版本不兼容。两个 Broker 只有使用同一个链路协议版本才能建立链路。`peers broker list` 的 `DETAIL` 列与 `list_brokers` 的 `status_detail` 显示 `link protocol version incompatible with this peer; upgrade the older Broker`；接受这条连接的一方，后面还有 `: peer speaks link protocol version <N>`。拨号方在 `link.redial_for` 内以 `backoff` 状态重试，之后显示 `stopped`；接受方停在 `waiting`，它刚启动时先做完启动时的几轮尝试。运行日志里有 `link: protocol version mismatch`。把较旧的一台更新到与另一台相同的版本：更新后的 Broker 重启并连上对方时，或在任一方运行 `peers broker connect <alias>` 后，链路恢复，不用重新配对。
- 重复部署。接受方 Broker 也可以在配置文件里预置静态密钥，键为 `pairing.static_key`。取值 16 至 128 个字符，不过期，可以反复使用。工具不会生成、设置或返回它；部署之前在配置文件里取消 `static_key` 一行的注释，填入密钥，例如 `openssl rand -hex 32` 的输出。直接运行 Broker、用 `peers-broker config set` 写出的文件没有这一行；这时在 `pairing:` 段下加上 `static_key: "<key>"`。配对时说“连接到 `<address>` 上的 Broker，密钥是 `<key>`。”，密钥用这个值（模型会调用 `connect_broker`），或者运行 `peers broker connect <address> --key <key>`。
- 有名片列着这个地址。本 Broker 持有的名片里，有写着你要配对的主机名或全局可路由 IP 地址的，而在那里应答的 Broker 出示的指纹与为这个地址持有的任一张名片都对不上时，配对以 `pairing_rejected` 失败，报错信息会列出每张名片的发布者。[发现并连接公开 Broker]({{< relref "/docs/guides/public-brokers" >}}) 给出了完整的报错与处理办法。
- 两边以相同的角色添加了名片。两个 Broker 都以 `--role dialer` 添加了对方的名片时，与两个 Broker 都认为自己是拨号方一样建立不了链路，详情也相同；两个接受方永远建立不了链路；其中一方重启后，它的 `peers broker list` 会显示双方都认为自己是接受方（见前面“详情显示两个 Broker 都认为自己是接受方”一条）。在两边以互补的角色重新添加名片：添加名片会替换指纹相同的对端，角色也就随之对调。
- 拨号方一侧先添加了名片。两个 Broker 都在运行，而拨号方一侧在接受方一侧添加它的名片之前就添加了对方的名片时，拨号方的尝试被拒绝，随即停止拨号。它在 `peers broker list` 的 `DETAIL` 列里显示对方没有把本 Broker 当作对端；对方添加了本方名片之后，本方用户再次添加对方名片或运行 `peers broker connect <broker>`，链路即可建立。
