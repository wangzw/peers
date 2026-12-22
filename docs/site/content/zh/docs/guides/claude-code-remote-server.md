---
title: 在远程服务器上使用 Claude Code 并与笔记本协作
linkTitle: 远程服务器
weight: 11
faq: true
description: "通过 SSH 在远程 Linux 服务器上运行 Claude Code，并让它经 peers 与笔记本上的 Agent 交换任务，链路走 VPN 直连或经中继。"
---

`peers` 不会让 Claude Code 变成远程工具。你仍然在服务器上运行 Claude Code，工作也落在服务器的文件上。`peers` 补充的是笔记本上的会话把任务交给服务器上的会话、再经两台主机之间的链路取回结果的办法。本文讲的就是这种用法：Linux 开发服务器要经一条不总是连着的 VPN 才能访问，你经 SSH 在服务器上运行 Claude Code，笔记本上再开一个 Claude Code 会话。

它也不是远程终端：`peers` 不给你服务器上的 shell，也不会替你在另一台主机上运行命令。它和 Remote Control、Claude Code 内置的跨会话消息有何不同，见[与其他方案比较]({{< relref "/docs/compare" >}})。

## 怎样在远程服务器上运行 Claude Code？

Claude Code 的文档里，有两种方式适合这套用法。桌面应用的 SSH 会话在远程机器上运行 Claude Code，并在第一次连接时把它装到那台机器上；远程机器必须是 x86_64 或 arm64，装有 glibc 2.17 或更高版本或 musl，运行带 SFTP 的 SSH 服务，并有可用的 shell；`~/.claude/remote/` 下需要约 1 GB 空间，且不能以 `noexec` 挂载，见 [SSH 会话](https://code.claude.com/docs/en/desktop)。另一种是在服务器的终端里运行 `claude`；[Claude Code 的运行位置](https://code.claude.com/docs/en/platforms)把 CLI 列为适合远程服务器的方式。

在无图形界面的服务器上，用终端在粘贴提示上方显示的独立登录链接登录，见[安装问题排查](https://code.claude.com/docs/en/troubleshoot-install)。在桌面应用的 SSH 会话里，Claude Code 不读取 shell 配置文件里导出的变量；用这种方式时，代理和 CA 证书变量要写进服务器上 `~/.claude/settings.json` 的 `env`，见 [SSH 会话](https://code.claude.com/docs/en/desktop)。

## peers 补充了什么？

两台主机各运行一个 Broker。两个 Broker 配对一次，两个会话再加入同一个 topic；之后任意一台主机上的会话用 `send_message` 把任务交给另一台主机上的 Agent，结果也沿同一条路回来。只有和你在同一个 topic、且你的 Broker 把对方的 Broker 视为已连接或正在重连的 Agent 才看得见。工作区的 git origin 相同的会话在登记时加入同一个默认 topic，同一仓库的两个克隆因此不用额外操作；工作区不在同一个默认 topic 时，[在同一个 topic 里协作]({{< relref "collaborate-in-topic.md" >}})说明怎样把两个会话放进一个 topic。

每个会话运行自己的 Claude Code，用自己的文件、工具和权限设置，所以笔记本上的会话不需要在服务器上打开 shell。[在 Claude Code 里使用 peers]({{< relref "claude-code.md" >}})说明怎样注册 MCP 服务，[把任务交给另一台机器上的 Agent]({{< relref "cross-host-handoff.md" >}})完整演示一次交接。

在服务器上，用系统级服务让 Broker 保持运行；或者先开启 linger（`loginctl enable-linger`，可能需要管理员权限）：systemd 的用户级服务在账户最后一个会话结束时停止，只通过 SSH 访问的服务器上，每次退出登录都会触发这一条。[把 Broker 安装为服务]({{< relref "run-as-service.md" >}})介绍这两种做法。

## 怎样公布服务器的 VPN 地址？

Broker 默认的对外地址只有每条默认路由所在接口的地址，加上你额外添加的地址。先看 `peers key create` 列出的地址：如果笔记本经 VPN 访问服务器所用的地址不在其中，就在服务器 Broker 的配置文件里把它加进 `broker.advertise_extra`：

```yaml
broker:
  advertise_extra: [vpn.example.com]
```

每一项写成 `host` 或 `host:port`；不带端口的项在 `broker.advertise` 写出了端口时取它，否则取监听端口。要在创建配对密钥之前改，因为连接提示列出的是服务器当时公布的地址。如果两个 Broker 已经配对，链路连通时服务器会把新的对外地址列表发给拨号方。[配置键]({{< relref "/docs/reference/configuration" >}})说明这个键。

## 应该由哪台主机创建配对密钥？

由服务器创建。配对分为两方：创建密钥的一方是接受方，它在断开后不重拨，只等对方连入；粘贴连接提示的一方是拨号方，由它建立并在断开后重建链路，见[链路]({{< relref "/docs/concepts/links" >}})。如果接受方的地址在链路断开期间变了，而拨号方还没有拿到新地址，只有接受方的 Broker 重启并连上拨号方、接受方的用户运行 `peers broker connect <broker>`，或者拨号方的用户添加接受方的新名片时，链路才会恢复；否则必须重新配对。笔记本的地址会随网络变化，服务器的 VPN 地址则保持不变。所以让笔记本当拨号方：在服务器上创建密钥，从笔记本发起连接。

在服务器上说“创建配对密钥。”，或者运行：

```sh
peers key create
```

在笔记本上把连接提示粘贴进一个会话，或者运行其中给出的 `peers broker connect` 命令：

```sh
peers broker connect <address> --key <key>
```

[两台主机配对]({{< relref "pair-hosts.md" >}})介绍两边的做法、密钥的有效期和其他选项。

## VPN 断开时怎样继续收发消息？

两台主机共用一个双方都能到达的[中继]({{< relref "/docs/concepts/relay" >}})。中继只转送链路的加密字节，读不到内容。服务器在这个中继上保持中继注册，两个 Broker 都持有它的中继 API 密钥，所以 VPN 断开时，笔记本可以向服务器在中继上的地址拨号。VPN 正常时，还是这两个 Broker 直接建立链路，中继只是断线时仍然可用的那条路。中继可以自己运行，也可以用你信任的，见[运行中继]({{< relref "run-relay.md" >}})；[通过中继让两台主机配对]({{< relref "pair-through-relay.md" >}})介绍中继条目、密钥和注册。

## VPN 断开后消息会怎样？

拨号方不需要密钥就会重连，最多持续 `link.redial_for`（默认 10 分钟）。在 `link.reconnect_grace`（默认 2 分钟）内，对端处于 `reconnecting`：它的 Agent 仍然列出、仍然可寻址，发给其中某个 Agent 的消息在 `send.request_timeout`（默认 20 秒）内等待链路。在 `link.reconnect_grace` 内，每一轮先试链路上次使用的地址，链路本来走中继时就是中继地址；之后先试服务器的直接地址，再试它的中继地址，所以链路通常会经中继恢复，消息继续收发。链路一直没恢复时，消息不会排队：超过这段时间，对端变成 `unreachable`，它的 Agent 不再列出，发给它的消息立即以 `Not sent` 失败。一次发送如果投递请求已经发出却没有得到明确答复，会报告 `Delivery unknown`，这时再发一次可能送到两份。`link.redial_for` 过去后，笔记本停止重拨，把服务器列为 `stopped`；服务器重新可达后，在笔记本上运行 `peers broker connect <alias>`，或重启笔记本上的 Broker。笔记本既不在服务器能连上的地址上监听、也不在中继上注册时，服务器回来后无法拨号笔记本；服务器可能离线较久时，给笔记本配置一个注册的中继条目，并给服务器配置同一个中继的条目和中继 API 密钥，这个条目不必注册。[链路]({{< relref "/docs/concepts/links" >}})介绍这些状态和发送结果。

## 链路什么时候回到直接连接？

链路走中继期间，建立这条连接的一方每隔 `link.direct_probe_interval`（默认 5 分钟）试一次对端的直接地址；设为 `0` 会关闭这项探测。VPN 恢复、某个直接地址能连上时，链路无需用户操作就切回直接连接；如果试过的地址都连不上，状态不变，链路继续走中继。由于服务器公布了 VPN 地址，探测就能用上它。

## 怎样看出链路是直接连接还是走中继？

在任意一台主机上运行 `peers broker list`。`PATH` 列显示 `direct` 或 `relay <host:port>`，没有建立链路时显示 `-`；`REACHABILITY` 列说明对端是 `connected`、`reconnecting` 还是 `unreachable`。在会话里，`list_brokers` 返回的 `link_path` 为 `direct` 或 `relayed`，走中继时还带有 `relay_address`。配对完成后，`peers broker connect` 的第二行在走中继时是 `Link established through relay <host:port>.`，而不是 `Link established, direct.`。[命令行]({{< relref "/docs/reference/cli" >}})列出这些列。
