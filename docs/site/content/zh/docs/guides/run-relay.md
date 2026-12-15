---
title: 运行中继
linkTitle: 运行中继
weight: 21
description: "运行一台中继，把两个无法直接到达的 Broker 连接起来：设置它的地址，把它放在网关之后，或者让它使用自签名证书，然后创建中继用户与密钥并设置上限。"
---

中继（relay）把两个无法互相直接到达的 Broker 连接起来，在它们之间转发字节，而自己读不懂这些字节。它不是 Broker：不承载 agent，不保存对端，也不信任任何一方。它只转发一条加密连接，所以两个 Broker 仍然像在直接连接上一样，按各自的指纹互相信任。

一台主机可以运行中继服务（relay service）、Broker 服务，或者两者都运行，既可以是某个账户的用户级服务，也可以是整台主机的系统级服务。中继由 `peers-relay` 程序运行；它是与 `peers` 同一二进制、位于其旁的符号链接，程序名决定使用中继的命令树。

## 开始之前

- 一台主机，使用中继的 Broker 能访问到它，以及这些 Broker 用作 `relay.address` 的主机名；Broker 不通过 443 端口访问它时再加上 `:<port>`。
- 中继前面有网关终止 TLS，或者中继前面什么都没有。网关是 peers 之外的 HTTPS 反向代理：它持有中继主机名的证书，转发 HTTP/1.1（包括 WebSocket 升级），并把客户端地址交给中继。前面什么都没有时，中继自己生成自签名证书，每个 Broker 的中继条目打开 `relays.<name>.trust_self_signed` 来接受它。无论哪种方式，Broker 都会先核对中继的证书，再发送中继 API 密钥（relay API key）。

## 安装中继服务

用将来拥有中继的账户运行安装命令；系统级服务则用 `sudo` 运行：

```sh
peers-relay install
```

用户级安装写入 `~/.peers/relay.yaml` 和 `~/.peers/relay-users.yaml`（属主为该账户，权限 `0600`），并创建 `~/.peers/relay/`（权限 `0700`）。系统级安装写入 `/etc/peers/relay.yaml` 和 `/etc/peers/relay-users.yaml`（属主为 root，属组为中继账户的组 `peers-relay`，权限 `0640`），并创建 `/var/lib/peers-relay/`（属主为中继账户，权限 `0700`）。安装会创建中继账户及其组 `peers-relay`（macOS 上为 `_peers-relay`），除非它们已经存在；已有账户只有在它的用户 id 不为 0、且中继组是它的主组时才会被复用，已有组只有在除该账户外没有其他成员时才会被复用。中继以该账户运行；在 Linux 上只拥有绑定 1024 以下端口的能力。系统级下用 `peers-relay` 管理需要 `sudo`。不要向中继组添加成员，因为组内成员能读到中继的配置与密钥哈希。系统级安装还会接管已存在、属主为 root 且权限为 `0600` 的配置文件与用户和密钥文件，例如从 v0.8.0 升级上来的中继留下的文件：安装把它交给中继组，权限设为 `0640`。安装会等中继报告就绪，最多等 20 秒；超时则安装失败，给出服务日志的位置，并附上该日志中最后一条 `startup_failed` 记录的原因。

中继的配置文件没有设置 `relay.address` 时，安装只注册服务，不会启动它，并在安装汇总的最后打印：

```text
The relay service was not started: /home/alice/.peers/relay.yaml does not set relay.address.
Set relay.address there to the host:port Brokers use to reach this relay, then run peers-relay start.
```

系统级安装时第二行末尾是 `then run sudo peers-relay start.`。

## 设置中继地址

把 `relay.address` 设置为 Broker 访问中继所用的主机名，Broker 不通过 443 端口访问时再加上 `:<port>`，并使用中继报告的规范写法。直接编辑中继的配置文件，或者用 `peers-relay config set` 修改一个键；`peers-broker config` 既不读取也不修改中继的配置，`peers-relay config` 也不读取、不修改 Broker 的配置。然后启动中继：

```sh
peers-relay start
```

`start` 与 `restart` 会等中继报告就绪，最多等 20 秒；超时则命令失败，并同样给出服务日志的位置和最后一条 `startup_failed` 记录的原因。

没有设置 `relay.address` 就启动的中继会继续运行，但不提供任何服务。它输出一条 `warn` 级别的 `relay: warning` 记录，其中 `message` 字段是：

```text
relay.address is not set in /home/alice/.peers/relay.yaml, so the relay serves nothing: set it to the host:port Brokers use to reach this relay, update the Brokers that use this relay to this release, then run peers-relay install
```

状态记录里的 `warnings` 也有同一条警告。设置 `relay.address` 之后会被拒绝的其他键也会写进这条消息：写出该键，跨两个键的规则写出两个键，都写在命令之前。用户级下，文件权限不是 `0600` 时也会写出该文件。系统级下，属主为 root、权限为 `0600` 的文件（安装接管的状态），以及属主为 root、属组为中继组、权限为 `0640` 的文件，都不写组或权限项。其他状态才写出文件的属主、属组和权限以及应改成的状态：中继组已存在时是完整规则要求的属主 root、中继组和权限 `0640`；中继组尚不存在时是属主 root、权限 `0600`，安装随后会接管该文件，把它交给中继组、权限设为 `0640`。正是这个不设置地址也能运行的状态，让从旧版本升级上来的中继在配置改正之前不会停掉。

## 修改中继配置

`peers-relay config list` 和 `peers-relay config get <key>` 读取中继的配置文件，需要对该文件的读权限，并在取值行下面打印每个键的描述；`peers-relay config set <key> <value>` 修改一个键，需要写权限，系统级下只有 root 拥有写权限。`set` 在写入前用中继自己的加载器校验改动后的整份配置，所以中继会拒绝的取值不会写进文件；随后以原子方式写入，保留文件的属主、属组和权限，并编辑 YAML 节点，使文件里的注释和键的顺序保持不变。改动会改变实际监听地址时，命令先像安装那样绑定并关闭该地址来探测它，绑定不了就按安装的措辞拒绝，文件保持不变；地址没有改变就不探测，所以正在运行的中继占着端口也不会让命令失败。只在下次启动时生效的键会如实标注，命令随即返回。其余每个键在中继运行期间生效：写入后，命令最多等 10 秒，直到正在运行的中继采用该文件，返回时改动已经生效；中继在 10 秒内没有确认时，命令以退出码 1 结束，失败文本与 `user` 和 `key` 命令的相同。`list` 和 `get` 显示的地址是带端口的规范写法；文件不存在时以提示运行 `peers-relay install` 结束。[中继配置]({{< relref "/docs/reference/relay-configuration" >}})列出全部键及其默认值。

## 选择部署方式

中继按 `relay.tls` 的值以两种方式之一监听。

### 位于网关之后

设置 `relay.tls: off`。中继默认在 `127.0.0.1:17444` 上以明文 HTTP/1.1 监听，由网关面向 Broker 终止 TLS。

网关必须转发 HTTP/1.1，包括 WebSocket 升级；对事件流不缓冲地转发；对流式响应和 WebSocket 连接的闲置超时至少 30 秒；在每个请求上把客户端地址追加到 `relay.client_address_header`，或者直接覆盖它；不记录 `Authorization` 头。

把网关的地址列进 `relay.trusted_gateways`。单独的地址表示一台主机，条目也可以是前缀。这个列表不能是很大的范围，因为其中每个地址都能自称任意来源。中继只对列表中的对端采用转发头里的客户端地址。转发头来自列表之外的对端时，中继给出 `untrusted_forwarding` 警告，该对端后面的所有客户端算作同一个来源。

`relay.tls: off` 时，如果 `relay.listen` 指定的不是回环地址，中继每次启动都会给出 `plain_http_exposed` 警告：从网关到中继的这一跳必须是回环接口或一条加密的网络。它不会拒绝启动，因为它无法判断这一跳是否加密。

### 不设网关

设置 `relay.tls: self_signed`，这也是默认值。`relay.address` 没写端口时，中继在 `:443` 上以 HTTPS 监听，写了端口时在 `:17444` 上监听，出示自己生成、写明 `relay.address` 主机的证书。它把密钥对保存在 `<data dir>/tls/key.pem` 和 `<data dir>/tls/cert.pem`，权限 `0600`；文件缺失或无法解析、密钥与证书不匹配、证书没有写明该主机，或证书在 30 天内到期时，中继生成新的一对。运行期间每天检查一次，日志和状态里都不写指纹。删掉这两个文件后 Broker 会接受新证书，因为 Broker 不记录关于证书的任何东西。

使用中继的每个 Broker 都要为它的条目打开自签名信任控制：

```sh
peers relay change <name> --trust-self-signed
```

## 选择端口

`relay.tls: self_signed` 时，`relay.address` 没写端口则中继监听 `:443`，写了端口则监听 `:17444`，写的是 443 也一样；`relay.tls: off` 时监听 `127.0.0.1:17444`。要绑定别的地址，在中继的配置文件里设置 `relay.listen`，例如 Broker 直接经 `relay.address` 写的端口访问中继时，就把 `relay.listen` 设为这个端口；改动在下次启动中继服务时生效。用户级中继以普通账户运行；在 Linux 上，除非调低 `net.ipv4.ip_unprivileged_port_start`，普通账户不能监听低于 1024 的端口，中继会启动失败并说明原因。系统级中继以中继账户运行，在 Linux 上只拥有绑定 1024 以下端口的能力，所以监听 443 端口的中继通常是系统级的；用户级中继则在 `relay.address` 里写上端口，例如 `relay.example.net:17444`，并监听 17444。

## 创建中继用户与密钥

每个使用中继的 Broker 都用一把发给某个中继用户（relay user）的中继 API 密钥认证。在中继主机上用一步创建用户并签发密钥：

```sh
peers-relay user add alice --issue-key
```

分两步也可以：`peers-relay user add alice` 再 `peers-relay key issue alice`。

密钥只显示一次，随后是一条 `peers relay add` 命令，在 Broker 所在的主机上运行它，就能用这个密钥把该 Broker 连到本中继；命令里的地址取自 `relay.address`，`relay.tls` 为 `self_signed` 时还带上 `--trust-self-signed`。请通过 `peers` 之外的可信途径把密钥交给对应的 Broker 用户，像交付配对密钥一样。带 `--key-file <path>` 时，`key issue` 与 `user add --issue-key` 把密钥写入一个模式为 0600 的新文件而不显示它。

`peers-relay key issue`、`peers-relay key revoke`、`peers-relay user disable`、`peers-relay user enable`、`peers-relay user remove` 与 `peers-relay user add --issue-key` 在正在运行的中继采用改动之后才返回，所以命令返回时改动即可使用。没有运行中的中继，或者中继处于没有地址的持守状态时，改动在中继启动并开始提供服务时生效。中继在 10 秒内没有确认改动时，命令说明原因，并以退出码 1 结束。

`peers-relay user list` 列出用户及其状态与密钥数量。`peers-relay user disable` 和 `peers-relay user enable` 分别停用和启用一个用户的密钥，`peers-relay user remove` 删除用户及其全部密钥。`peers-relay key list` 列出某个用户的密钥，`peers-relay key revoke` 把其中一把标记为已撤销；它仍会以已撤销状态列出。每次改动都立即生效，无需重启；以已失效的密钥认证的连接会立即关闭。中继监视不了用户与密钥文件时，每 2 秒读取一次，`peers-relay status` 会输出 `Warnings:` 一行，说明监视失败及其原因。

`peers-relay` 作用于哪个级别，取决于运行它的账户：root 与中继账户作用于系统级中继的用户与密钥文件（users and keys file），其中只有 root 能改它；其他账户作用于自己的用户级文件。每条命令都会说明它改动的是哪个级别、哪个文件。能否改动取决于对该文件的写权限，中继没有管理组。完整的命令与选项见[命令行]({{< relref "/docs/reference/cli-relay" >}})。

## 设置上限

中继为每个中继用户、每条连接以及整台中继分别设上限。这些上限都在中继的配置文件里设置，`user_limits.<user>` 可以为某个中继用户覆盖对应的用户级上限。[中继配置]({{< relref "/docs/reference/relay-configuration" >}})列出全部键及其默认值。

- 每个中继用户：中继注册（relay registration）数、中继连接（relayed connection）数、控制面连接数、每分钟注册与拨号尝试次数、每分钟对同一个会合标识的拨号次数、每秒发送的字节数，以及流量配额，即一个日历周期内可发送的载荷字节数。
- 每条连接：握手时间、空闲时间、注册的保活时间，以及一条中继连接按其连接类型（链路或文件传输）的带宽。
- 整台中继：打开的连接数、未认证连接数、中继连接数和带宽。

已登记的 Broker 在中继上占两条连接：登记的事件流，以及一条用于保活与周期探测的请求连接。一条中继连接两端各占一条。`relay.max_connections` 按已登记的 Broker 数的两倍，加上中继连接数的两倍来定；中继连接数以 `relay.max_relayed_connections` 为上限。

中继注册因超限被拒时，Broker 的中继状态（relay state）保持为 `registering`，详情形如 `relay refused: this relay user exceeded a limit: <limit> (<value>)`。拨号因拨号方中继用户的上限被拒时，以 `relay refused: this relay user exceeded a limit: relay <name> (<host:port>): <limit> (<value>)` 失败；上限名可以是 `registrations`、`relayed connections`、`attempts per minute`、`pending dials to one relay user`、某个中继用户中继连接的分得份额（不显示数值）、`control-plane connections` 或 `dials to this target per minute`。中继承载的中继连接已达到上限时，拨号以 `relay is full: relay <name> (<host:port>) carries as many connections as it allows` 失败。目标处于其中继用户的上限、目标没有应答或拒绝，或者数据连接来迟或没来时，拨号以 `relay cannot join the connection at this time: relay <name> (<host:port>): <cause>` 失败，不写出任何其他中继用户。

每个载荷字节都记到发送方所属中继用户的带宽上限上，每条中继连接还各自受其连接类型的上限约束，因此一条中继的文件传输不会挤占旁边的链路。超过上限的一方，或者在整台中继上限处时的每一方，都会被放慢，连接保持打开。[通过中继让两台主机配对]({{< relref "pair-through-relay.md" >}})列出这些失败文本的完整表格。

一个 Broker 经一台中继、面向所有对端的中继文件传输连接，最多是该 Broker 的中继用户 `limits.relayed_connections` 的一半，向下取整，至少为 1。

每个中继用户还有流量配额（traffic quota）：一个日历周期内经中继可发送的载荷字节数，由 `limits.quota` 按字节设置，`limits.quota_period` 取 `day`、`week` 或 `month`（都按 UTC 计：一天从 00:00 开始，一周从周一 00:00 开始，一个月从当月 1 日 00:00 开始）；`0` 表示不设配额。`user_limits.<user>.quota` 与 `user_limits.<user>.quota_period` 为单个中继用户覆盖配额与周期，显式写 `0` 表示该用户不设配额。配额用完之后，该用户的拨号以 `relay refused: this relay user's traffic quota is used up: relay <name> (<host:port>): until <RFC 3339 UTC>` 失败，向它注册发起的拨号以 `relay cannot join the connection at this time` 失败，它的中继连接以 WebSocket 关闭码 4003、原因 `quota_exhausted` 关闭。计数在下一个周期开始时清零；把配额降到已发送字节数以下，在下次拨号或下一条转发消息时生效。

## 估算中继的内存

一条中继连接占用固定的内存，不随它承载的字节数增长：`relay.tls: off` 时为 160 KiB，`relay.tls: self_signed` 时为 240 KiB；其他连接在前一种模式下各占 32 KiB，后一种模式下各占 64 KiB。内核的 socket 缓冲区不计在内。

中继在启动时比较一次，之后每当采用的配置改动 `relay.max_relayed_connections` 或 `relay.max_connections` 时再比较一次：把连接上限需要的内存与可用内存作对比。需要的内存是 `relay.max_relayed_connections` 乘以每条中继连接的数字，再加上 `relay.max_connections` 在每条中继连接两条之外余下的连接数乘以其他连接的数字。按默认配置，这些上限在 `off` 模式下需要 112 MiB，在 `self_signed` 模式下需要 184 MiB；因此可用内存只要不少于 224 MiB 或 368 MiB，就不会出现警告。

可用内存取中继所在控制组（cgroup）的上限，没有这样的上限时取系统的内存；`GOMEMLIMIT` 给出的字节数比它小时，以 `GOMEMLIMIT` 为准。上限来自控制组且没有设置 `GOMEMLIMIT` 时，中继把 Go 运行时的软内存上限设为可用内存的 90%。

连接上限需要的内存超过可用内存的一半时，中继在日志里写一行 `relay: configured caps may exceed memory`，并在 `peers-relay status` 的 `Warnings:` 之下给出一条 `memory_caps` 警告。警告会点出在需要内存里占比更大的那个键，以及把它调到多少能让需要量落到一半以内：

```text
relay.max_relayed_connections 512 and relay.max_connections 2048 need about 184 MiB, more than half of the 320 MiB available to the relay (cgroup); lower relay.max_relayed_connections to 292 or give the relay more memory
```

这项检查从不拒绝启动，也不会改动任何已配置的取值；把警告点出的键调低，或者给中继更多内存即可。引擎的基准测试守住这些数字：

```sh
go test -run '^$' -bench '^BenchmarkMemoryPerRelayedConnection$' -benchtime 1x ./pkg/relay/
```

## 查看用量

中继为每个中继用户累计几项数据：经中继发出的载荷字节数、打开的中继连接数、等待带宽的时间，以及从何时开始计数。中继在运行时，`peers-relay status` 与 `peers-relay user list` 会显示每个中继用户的注册数、打开的中继连接数与发出的字节数；中继没在运行时，`peers-relay user list` 显示上次保存的发出字节数。等待带宽的时间写进用量日志，开始计数的时间写进已保存的用量与状态记录；命令的表格里不显示这两项。

在 `peers-relay status` 的输出里，中继连接那一行之后是两行，分别给出中继已转发的字节数和一条中继连接占用的内存；警告之后是一节 `Usage`，每个中继用户占一行：

```text
  bytes forwarded: 1.2 MiB
  memory:       240 KiB per relayed connection

Usage (2):
  USER   REGISTRATIONS  CONNECTIONS  SENT   QUOTA
  alice  1              2            4 KiB  4 KiB / 10 MiB
  bob    0              0            0 B    -
```

`REGISTRATIONS` 是该中继用户持有的中继注册数，`CONNECTIONS` 是它打开着的中继连接数，`SENT` 是它已发出的载荷字节数。设有流量配额的中继用户，`QUOTA` 一列按命令的字节格式显示 `<used> / <quota>`；没有配额的写 `-`。`bytes forwarded:` 行、`memory:` 行与 `Usage` 一节只在中继运行时出现；没有中继用户时，这一节写作 `Usage: none`。

`peers-relay user list` 的表格增加了 `REGISTRATIONS`、`CONNECTIONS`、`SENT` 与 `QUOTA` 四列。中继运行时，首行为 `Relay users in the <level>-level relay's users file <path>:`，各项计数来自正在运行的中继；记录里没有列出的中继用户，这几列都写 `-`。中继运行时，设有流量配额的用户在 `QUOTA` 一列显示 `<used> / <quota>`；没有配额的用户以及中继没在运行时都写 `-`：

```text
Relay users in the <level>-level relay's users file <path>:
  NAME   STATE     KEYS  REGISTRATIONS  CONNECTIONS  SENT   QUOTA           NOTE
  alice  enabled   2     2              1            4 KiB  4 KiB / 10 MiB  home lab
  carol  disabled  0     -              -            -      -               -
```

中继没在运行时，`REGISTRATIONS` 与 `CONNECTIONS` 为 `-`，`SENT` 取自已保存的用量；已保存的用量里没有该用户，或尚未保存过用量时写 `0 B`。此时首行是下面三种之一：

```text
Relay users in the <level>-level relay's users file <path> (the relay is not running; usage as saved at <saved_at>):
Relay users in the <level>-level relay's users file <path> (the relay is not running; no usage saved yet):
Relay users in the <level>-level relay's users file <path> (usage not shown: <reason>):
```

最后一种在状态记录或用量文件读不出来时出现；这不算命令失败，此时用量各列都写 `-`。

每经过一个 `relay.usage_log_interval`（默认 15 分钟），中继为每个有用量的中继用户写一行 `relay: usage`，给出距上一行之间发出的字节数与打开的中继连接数、累计发出的字节数、当前的中继连接数与中继注册数、等待带宽的时间，以及设有流量配额的用户在当前配额周期内已用的字节数：

```json
{"time":"2026-12-05T10:00:00Z","level":"INFO","event":"relay: usage","user":"alice","bytes_sent":1000,"bytes_sent_total":5000,"relayed_connections":2,"relayed_connections_opened":1,"registrations":3,"throttled":"1.5s","quota_used":5000}
```

中继把计数保存到 `<data dir>/usage.json`，有计数变化时每分钟保存一次，正常停止时再保存一次，并把上一次的保存留作 `usage.json.bak`，所以崩溃最多丢失最后一分钟的计数。读不出来的文件会另存为 `usage.json.unreadable-<UTC 时间>`；中继改用备份继续计数并给出 `usage_restored` 警告，两份都不可用时从零开始并给出 `usage_reset` 警告。中继对 `usage.json` 和 `usage.json.bak` 分别计数，各保留最新的三个另存文件，更早的删除。从用户与密钥文件里移除的中继用户会丢掉计数，再次添加时从零开始。

## 检查中继

运行 `peers-relay status`，系统级服务加 `sudo`。输出描述正在运行的中继：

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
  bytes forwarded: <bytes forwarded>
  memory:       <bytes per relayed connection> per relayed connection

Warnings:
  <message>

Usage (<n>):
  USER   REGISTRATIONS  CONNECTIONS  SENT   QUOTA
  <user>  <n>            <n>          <bytes>  <used> / <quota>
```

`tls` 是部署模式：`self_signed` 后面给出中继生成的证书有效期截止时间，放在网关后面时为 `off`。`connections` 给出打开的 TCP 连接数、其中尚未认证的连接数，以及启动以来被逐出的连接数。`relayed connections` 给出当前正在转发的中继连接数及其上限 `relay.max_relayed_connections`，以及有多少条在等待带宽。`pending restart` 列出改动后将在下次启动时生效的键。`Warnings:` 逐行列出中继提出的每条警告。

配置里没有设置 `relay.address` 时，中继运行但不提供任何服务：`state` 显示 `running (pid <pid>), not serving`，一条警告指出该键、中继一旦设置该键就会拒绝的其他键，以及应当运行的命令，命令以退出码 1 结束。状态记录存在但读不出来时，`state` 显示 `running (pid <pid>); its status record cannot be read: <reason>`，给出记录的路径和失败的情形，命令以退出码 1 结束。服务管理器报告的进程与状态记录一致时，`state` 为 `running (pid <pid>)`；记录尚未出现时为 `starting`；该级别的服务已停止或未启用时为 `not running; start it with ... peers-relay start`。这个级别没有中继服务时，命令会直接说明。

中继为每条中继连接在关闭时写一行 `relay: relayed connection closed`，写明两侧的中继用户与密钥 id、拨号 id、会合标识、客户端地址、双方各自发送的字节数、持续时间、等待带宽的时间和关闭原因。从未进入转发的拨号写 `relay: dial failed`，目标拒绝时带上拒绝原因；结束的注册写 `relay: registration closed`；已知中继用户被拒的请求写 `relay: request refused`，每个中继用户每分钟最多十条，其余在这一分钟结束时汇总为 `relay: request refusals suppressed`。有流量的中继用户按 `relay.usage_log_interval` 各写一行 `relay: usage`，整台中继写一行 `relay: relay usage`。采纳配置文件时写一行 `relay: configuration changed`，写明每个改动键的旧值和新值；采纳用户与密钥文件时写一行 `relay: users changed`，写明新增、删除、停用和启用的用户，以及签发和吊销的密钥 id。两条日志都不写操作者。日志里不会出现中继 API 密钥、中继令牌、nonce，也不会出现中继连接承载的任何内容。

对于没有出示有效密钥或令牌就关闭的连接，中继每分钟为每个来源写一行 `relay: unauthenticated connections`，写明 `source` 和 `count`，并为每个不为零的原因写一个计数。来源写成前缀，例如 `203.0.113.9/32`；来源太多时写 `other` 并用 `sources` 给出汇总的来源数。`count` 统计该来源所有没有有效密钥或令牌就关闭的连接，所以各原因的计数加起来不超过 `count`。

| 字段 | 连接关闭的原因 |
|---|---|
| `evicted` | 它的槽位被更新的连接占走 |
| `refused_at_accept` | 持有的每条连接都还不到一秒 |
| `deadline` | 实际的握手期限到了，包括一个字节也没发的客户端 |
| `peer_closed` | 客户端在完整请求之前关闭或重置了连接，例如端口扫描或 TCP 健康检查 |
| `source_limit` | 该来源已持有 `relay.max_unauthenticated_per_source` 条连接 |
| `relay_full` | 已达到 `relay.max_connections` |
| `tls_alert` | `self_signed` 模式下，客户端以 TLS 告警中止握手，例如不信任中继自签名证书的 Broker |
| `tls_relay_v1` | `self_signed` 模式下，客户端提供了中继协议版本 1，而没有提供中继支持的任何协议 |
| `tls_failed` | `self_signed` 模式下，其他任何 TLS 失败 |
| `not_http` | 开头的字节不是 HTTP 请求 |
| `bad_request` | 请求格式错误、带 `Origin` 头、用了端点不接受的方法、头部超过 8 KiB，或者认证前请求体超过 4 KiB |
| `key_missing`、`key_unknown` | 请求因这个原因被拒 |
| `token_invalid` | 数据连接出示了被拒的令牌 |
| `untrusted_forwarding` | 它带着来自 `relay.trusted_gateways` 之外对端的转发头；在 `count` 之外另计 |

```json
{"time":"2026-12-05T10:00:00Z","level":"INFO","event":"relay: unauthenticated connections","source":"203.0.113.9/32","count":5,"refused_at_accept":2,"deadline":1,"not_http":2}
```

经由原样转发字节的网关建立的连接，按网关的客户端身份接纳；转发头来自 `relay.trusted_gateways` 之外的对端时，请求记为 `untrusted_forwarding`，其来源是对端的地址。中继不为失败的连接逐条写日志，所以一次扫描最多让每个来源每分钟多出一行日志。

## 从外部检查中继

在另一台主机上读取中继的信息。位于网关之后时经网关访问；不设网关时中继的证书是自签名的，所以只在这个检查里跳过校验：

```sh
curl https://<host>:<port>/v2/info
curl --insecure https://<host>:<port>/v2/info
```

应答是一个 JSON 对象，其中的 `versions` 为 `[2]`。不应答、或者以其他协议版本应答的中继，无法为这个版本的 Broker 服务。

不同发行版的 Broker 与中继无法互相中继：从 v0.14.0 起，经中继的拨号必须注明连接类型（`link` 或 `file`），更早的发行版不发送该字段。把中继和所有使用它的 Broker 一起升级。

## 停止、重启和移除

运行 `peers-relay stop`、`peers-relay restart` 和 `peers-relay remove`，系统级服务加 `sudo`。`remove` 停止并注销服务，只删除服务定义；配置、用户与密钥、数据和日志都会保留。重启（包括 `peers update` 执行的那次重启）会断开这台中继上的全部中继注册、中继连接和中继令牌；Broker 会自行重新注册、重新建立链路，无需任何人通知它们。

## 从协议版本 1 升级中继

v0.8.0 及更早版本的中继和 Broker 说的是中继协议版本 1，两者都不能使用本版本的中继或 Broker。在这样的中继主机上运行 `peers update`，更新照常完成：Broker 服务运行新发行版，中继服务继续运行但不提供任何服务，因为它的配置没有设置 `relay.address`。它的日志和 `[sudo ]peers-relay status` 会带上[设置中继地址](#设置中继地址)引用的那条警告，并点名设置地址后中继会拒绝的其他事项。

要让中继按中继协议版本 2 提供服务，按以下顺序操作：

1. 把 `relay.address` 设为 Broker 用来访问中继的主机名，Broker 不通过 443 端口访问时再加上 `:<port>`。
2. 设置 `relay.tls`：没有网关时用 `self_signed`（默认），有网关时用 `off`，网关的地址写进 `relay.trusted_gateways`。
3. 删除 `relay.tls_cert_file` 和 `relay.tls_key_file`。本版本的中继不使用它们；留着的话中继会忽略它们并给出一条警告。
4. 改正警告点名的每一项，设置 `relay.address` 后中继会拒绝这些：其他每个键，例如低于 `relay.max_unauthenticated` 的 `relay.max_connections`，以及用户级下权限不是 `0600` 的配置文件。系统级下，版本 1 留下的配置文件属主为 root、权限为 `0600`，本版本在等待状态下接受它，所以警告不为它写组或权限项；下一步的安装会把中继组和 `0640` 交给它。
5. 运行 `[sudo ]peers-relay install`。系统级会创建中继账户和组，把配置文件和用户与密钥文件交给中继组、模式设为 `0640`，创建 `/var/lib/peers-relay/`，并重写服务定义，让中继以中继账户运行，见[安装中继服务](#安装中继服务)。它重启中继，中继随后按版本 2 提供服务。
6. 用 `[sudo ]peers-relay status` 检查，输出里有 `address` 和 `tls`。

使用这个中继的每个 Broker 也要更新到本发行版。中继用 `self_signed` 模式时，每个 Broker 用 `peers relay change <name> --trust-self-signed` 确认中继的证书。

较早版本的中继用过的目录 `/var/lib/peers/relay/` 里，没有本版本中继使用的文件；它一直保留，直到 `peers uninstall --purge` 删除它。

## 更新与卸载

更新 `peers` 与中继服务，见[更新 peers]({{< relref "update.md" >}})。卸载整个安装并选择是否保留数据，见[卸载 peers]({{< relref "uninstall.md" >}})。

## 下一步

给每个 Broker 用户一把中继 API 密钥和中继的地址；他们那一边的操作见[通过中继让两台主机配对]({{< relref "pair-through-relay.md" >}})。
