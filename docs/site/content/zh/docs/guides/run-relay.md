---
title: 运行中继
linkTitle: 运行中继
weight: 9
description: "运行一台中继，把两个无法直接到达的 Broker 连接起来：提供证书、创建中继用户与密钥，并设置上限。"
---

中继（relay）把两个无法互相直接到达的 Broker 连接起来，在它们之间转发字节，而自己读不懂这些字节。它不是 Broker：不承载 agent，不保存对端，也不信任任何一方。它只转发一条加密连接，所以两个 Broker 仍然像在直接连接上一样，按各自的指纹互相信任。

一台主机可以运行中继服务（relay service）、Broker 服务，或者两者都运行，既可以是某个账户的用户级服务，也可以是整台主机的系统级服务。中继由 `peers` 二进制运行，没有单独的中继程序。

## 开始之前

- 一台主机，使用中继的 Broker 能经原始 TCP（raw TCP）在这台主机的中继端口上访问到它，见[通过原始 TCP 访问中继](#通过原始-tcp-访问中继)。
- 由你提供的一份 TLS 证书及其私钥，放在 PEM 文件里：可以是针对中继主机名、由公共证书颁发机构签发的证书，也可以是自签名证书，并把它的指纹交给使用中继的 Broker 用户。Broker 在发送中继 API 密钥（relay API key）之前，会核对中继的证书是否由公共证书颁发机构签发，或者核对为这台中继固定的指纹。中继自己不生成证书，也不向证书颁发机构申请证书。

## 安装中继服务

用将来拥有中继的账户运行安装命令；系统级服务则用 `sudo` 运行：

```sh
peers service install --relay
```

用户级安装写入 `~/.peers/relay.yaml` 和 `~/.peers/relay-users.yaml`（属主为该账户，权限 `0600`），并创建 `~/.peers/relay/`（权限 `0700`）。系统级安装写入 `/etc/peers/relay.yaml` 和 `/etc/peers/relay-users.yaml`（属主为 root，权限 `0600`），并创建 `/var/lib/peers/relay/`（权限 `0700`）。中继不会创建管理组。

中继的配置文件没有同时指定 `relay.tls_cert_file` 和 `relay.tls_key_file` 时，安装只注册服务，不会启动它，并在安装汇总的最后打印：

```text
The relay service was not started: /home/alice/.peers/relay.yaml names no certificate file and key file.
Set relay.tls_cert_file and relay.tls_key_file there, then run peers service start --relay.
```

## 指定证书

把 `relay.tls_cert_file` 指向 PEM 证书链（叶子证书在前），把 `relay.tls_key_file` 指向该叶子证书的 PEM 私钥。这两个键只能直接编辑中继的配置文件来设置，`peers config` 既不读取也不修改中继的配置。然后启动中继：

```sh
peers service start --relay
```

中继运行期间更换证书时，之后建立的连接会使用新证书，无需重启；已经建立的连接继续使用开始时的那一份。无法载入的证书和私钥不会被采用，中继会记一条日志警告，说明出问题的文件与原因。

## 选择端口

中继默认监听 `:17444`。在中继的配置文件里设置 `relay.listen` 可以改地址，改动在下次启动中继服务时生效。中继可以监听任何端口，包括 443 端口，因此如果一个网络只允许向 443 端口发起出站连接，该网络中的 Broker 也能连到它。用户级中继以普通账户运行，在 Linux 上默认不能监听低于 1024 的端口，除非把 `net.ipv4.ip_unprivileged_port_start` 调低；系统级中继以 root 运行，所以监听 443 端口的中继通常是系统级的。

## 通过原始 TCP 访问中继

中继自己终止 TLS，并出示自己的证书，所以客户端必须以原始 TCP 到达中继：中继前面不能有任何东西终止 TLS。会终止 TLS 的代理或负载均衡器，以及托管平台共享的边缘地址，都会出问题，因为连接停在前面的这一层，到不了中继。请使用原样透传 TCP 的地址，例如平台提供的专用地址。

## 创建中继用户与密钥

每个使用中继的 Broker 都用一把发给某个中继用户（relay user）的中继 API 密钥认证。在中继主机上用一步创建用户并签发密钥：

```sh
peers relay user add alice --issue-key
```

分两步也可以：`peers relay user add alice` 再 `peers relay key issue alice`。

密钥只在签发时显示一次，命令的输出会说明把它设为 Broker 配置文件中的 `relays.<name>.api_key`。请通过 `peers` 之外的可信途径把密钥交给对应的 Broker 用户，像交付配对密钥一样。带 `--key-file <path>` 时，`key issue` 与 `user add --issue-key` 把密钥写入一个模式为 0600 的新文件而不显示它。

`peers relay key issue`、`peers relay key revoke`、`peers relay user disable`、`peers relay user enable`、`peers relay user remove` 与 `peers relay user add --issue-key` 在正在运行的中继采用改动之后才返回，所以命令返回时改动即可使用。没有运行中的中继时，改动在下次启动中继时生效。中继在 10 秒内没有确认改动时，命令说明原因，并以退出码 1 结束。

`peers relay user list` 列出用户及其状态与密钥数量。`peers relay user disable` 和 `peers relay user enable` 分别停用和启用一个用户的密钥，`peers relay user remove` 删除用户及其全部密钥。`peers relay key list` 列出某个用户的密钥，`peers relay key revoke` 把其中一把标记为已撤销；它仍会以已撤销状态列出。每次改动都立即生效，无需重启；以已失效的密钥认证的连接会立即关闭。中继监视不了用户与密钥文件时，每 2 秒读取一次，`peers service status --relay` 会输出 `Warnings:` 一行，说明监视失败及其原因。

`peers relay` 作用于哪个级别，取决于运行它的账户：以 root 运行改的是系统级中继的用户与密钥文件（users and keys file），以其他账户运行改的是该账户用户级中继的文件。每条命令都会说明它改动的是哪个级别、哪个文件。能否改动取决于对该文件的写权限，中继没有管理组。完整的命令与选项见[命令行]({{< relref "/docs/reference/cli" >}})。

## 设置上限

中继为每个中继用户、每条连接以及整台中继分别设上限。这些上限都在中继的配置文件里设置，`user_limits.<user>` 可以为某个中继用户覆盖对应的用户级上限。[中继配置]({{< relref "/docs/reference/relay-configuration" >}})列出全部键及其默认值。

- 每个中继用户：中继注册（relay registration）数、中继连接（relayed connection）数、每分钟尝试次数和带宽。
- 每条连接：握手时间和空闲时间。
- 整台中继：连接总数，以及每个来源的未认证连接数。

中继注册因超限被拒时，Broker 的中继状态（relay state）保持为 `registering`，详情为 `relay refused: limit exceeded`。拨号因超限被拒时，如果超过的是拨号方自己的上限，会以 `relay refused: this relay user exceeded a limit` 失败；如果是中继总量、对方用户的上限，或者连接未能完成，则以 `relay cannot join the connection at this time` 失败。带宽按每个字节同时记到两个中继用户（拨号方与被注册的 Broker）的额度上，并把连接放慢到两者中较低的上限，或放慢到它们各自可分到的份额；连接保持打开，两个 Broker 都不会收到通知。

## 检查中继

运行 `peers service status --relay`，系统级服务加 `sudo`。输出描述正在运行的中继：

```text
Relay service, <level> level
  state:        running (pid <pid>)
  version:      peers <version>
  address:      <address>
  tls:          self_signed (self-signed certificate valid until <RFC 3339 UTC>)
  listen:       <listen address>
  started:      <RFC 3339 UTC>
  users:        <n> (<k> API keys)
  connections:  <n> (<u> unauthenticated; <e> evicted since start)
  registrations: <n>
  pending dials: <n>
  relayed connections: <n> of <max> (<t> waiting for bandwidth, <r> of them for the relay-wide limit)

Warnings:
  <message>
```

`tls` 是部署模式：`self_signed` 后面给出中继生成的证书有效期截止时间，放在网关后面时为 `off`。`connections` 给出打开的 TCP 连接数、其中尚未认证的连接数，以及启动以来被逐出的连接数。`relayed connections` 给出当前正在转发的中继连接数及其上限 `relay.max_relayed_connections`，以及有多少条在等待带宽。`pending restart` 列出改动后将在下次启动时生效的键。`Warnings:` 逐行列出中继提出的每条警告。

配置里没有设置 `relay.address` 时，中继运行但不提供任何服务：`state` 显示 `running (pid <pid>), not serving`，一条警告指出该键、中继一旦设置该键就会拒绝的其他键，以及应当运行的命令，命令以退出码 1 结束。状态记录存在但读不出来时，`state` 显示 `running (pid <pid>); its status record cannot be read: <reason>`，给出记录的路径和失败的情形，命令以退出码 1 结束。服务管理器报告的进程与状态记录一致时，`state` 为 `running (pid <pid>)`；记录尚未出现时为 `starting`；该级别的服务已停止或未启用时为 `not running; start it with ... peers service start --relay`。这个级别没有中继服务时，命令会直接说明。

中继为每条认证过的连接或中继连接写一行 `relay: connection closed`，写明类型、中继用户与密钥 id、会合标识（rendezvous id）、字节数、持续时间和关闭原因。日志里不会出现中继 API 密钥，也不会出现中继连接承载的任何内容。对于没有出示有效密钥的来源，中继每分钟为每个来源写一行 `relay: unauthenticated connections`，写明 `source` 和 `count`；当其中一些连接的 TLS 握手失败时，这一行还按原因分别计数，每个字段只在计数不为零时写出。

| 字段 | TLS 握手失败的原因 |
|---|---|
| `tls_no_alpn` | 客户端没有提供 ALPN，或者提供的 ALPN 不是 `peers-relay/1` |
| `tls_unsupported_version` | 客户端提供了 `peers-relay/1`，但没有提供 TLS 1.3 |
| `tls_not_tls` | 开头的字节不是 TLS 记录，例如明文 HTTP 或 PROXY 协议头 |
| `tls_alert` | 客户端以 TLS 告警中止连接，例如 Broker 在中继证书校验失败时会这样 |
| `tls_timeout` | 先到了 `relay.handshake_timeout`，包括连上之后一个字节也没发的客户端 |
| `tls_peer_closed` | 客户端关闭或重置了连接，包括一个字节也没发的，例如端口扫描或 TCP 健康检查 |
| `tls_other` | 其他任何 TLS 错误，例如 ClientHello 无法解码，或者没有共同的加密套件或密钥交换组 |

```json
{"time":"2026-12-05T10:00:00Z","level":"INFO","event":"relay: unauthenticated connections","source":"203.0.113.9/32","count":5,"tls_no_alpn":3,"tls_timeout":1}
```

经由中继前面某个不原样转发字节的东西建立的连接，记为 `tls_not_tls` 或 `tls_no_alpn`；拒绝中继证书的 Broker 记为 `tls_alert`；端口扫描和 TCP 健康检查记为 `tls_peer_closed` 或 `tls_timeout`。中继不为失败的连接逐条写日志，所以一次扫描最多让每个来源每分钟多出一行日志。

## 从外部检查中继

在另一台主机上，确认中继可以通过原始 TCP 到达，并读取它的指纹：

```sh
openssl s_client -connect <host>:<port> -alpn peers-relay/1 </dev/null | openssl x509 -noout -pubkey | openssl pkey -pubin -outform DER | sha256sum
```

这里的 `<host>:<port>` 是 Broker 使用的地址。命令把指纹打印为 64 个十六进制数字，后面跟一个 `-`，这是交给固定证书的 Broker 用户的值。`openssl x509 -fingerprint -sha256` 打印的是另一个值，因为它对整份证书求哈希，Broker 不接受这个值作为指纹。

值 `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` 是空输入的 SHA-256，它表示没有收到证书：要么没有任何应答，要么中继前面的某个东西结束了连接，终止 TLS 的共享地址就是这样。探测必须提供 ALPN `peers-relay/1`，就像 `-alpn` 那样：不提供 ALPN 或提供其他 ALPN 的客户端会在 TLS 握手时失败，客户端看到的是 `internal error` 警报。

## 停止、重启和移除

运行 `peers service stop --relay`、`peers service restart --relay` 和 `peers service remove --relay`，系统级服务加 `sudo`。`remove` 停止并注销服务，只删除服务定义；配置、用户与密钥、数据和日志都会保留。重启（包括 `peers update` 执行的那次重启）会断开这台中继上的全部中继注册与中继连接；Broker 会自行重新注册、重新建立链路，无需任何人通知它们。

## 更新与卸载

更新 `peers` 与中继服务，见[更新 peers]({{< relref "update.md" >}})。卸载整个安装并选择是否保留数据，见[卸载 peers]({{< relref "uninstall.md" >}})。

## 下一步

给每个 Broker 用户一把中继 API 密钥和中继的 `host:port`；他们那一边的操作见[通过中继让两台主机配对]({{< relref "pair-through-relay.md" >}})。
