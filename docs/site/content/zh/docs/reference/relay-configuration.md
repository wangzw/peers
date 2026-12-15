---
title: 中继配置键
weight: 6
description: "中继读取一个 YAML 配置文件，每个键的类型、默认值与含义都有说明。未设置 relay.address 时中继不提供任何服务。"
---

中继读取一个 YAML 文件：用户级为 `~/.peers/relay.yaml`，系统级为 `/etc/peers/relay.yaml`。文件属于运行用户级中继的账户，权限为 0600；系统级中继的文件属于 root，属组为 `peers-relay`，权限为 0640。表中没有的键会让文件无效，所以拼错的限制项不会悄悄沿用默认值。未设置 `relay.address` 时中继不提供任何服务，并在日志和状态记录里说明这一点：此时，无效的键，或文件上完整规则会拒绝的组或权限，都不会让中继停止，而是记在同一条警告里。`relay.address`、`relay.tls`、`relay.listen` 与 `relay.data_dir` 在下次启动时生效，其余每个键在中继运行期间生效。这个文件可以通过编辑修改，也可以用 [`peers-relay config set`]({{< relref "docs/reference/cli-relay" >}}#peers-relay-config-set) 修改；该命令在写入前探测改变后的生效监听地址，并对在中继运行期间生效的键最多等待 10 秒，直到运行中的中继采用它。

## 配置键

| 键 | 类型 | 默认值 | 生效 | 含义 |
|---|---|---|---|---|
| `relay.address` | 字符串：`host` 或 `host:port`，Broker 书写的中继公开地址，省略端口即为 443 | 空 | 下次启动时 | Broker 用来访问本中继的地址。中继要提供服务，必须设置它。 |
| `relay.tls` | 字符串：`self_signed` 或 `off` | `self_signed` | 下次启动时 | 中继监听套接字上的 TLS 如何终止。 |
| `relay.listen` | 字符串：`host:port`，主机部分为空表示本机全部地址 | 推导得出 | 下次启动时 | 中继绑定的地址与端口。未设置时，`self_signed` 下 `relay.address` 没写端口则推导为 `:443`，写了端口则推导为 `:17444`；`off` 推导为 `127.0.0.1:17444`。 |
| `relay.data_dir` | 字符串：目录的绝对路径 | 推导得出 | 下次启动时 | 中继的数据目录，存放计算拨号方标签所用的密钥、用量文件，以及 `self_signed` 模式下的证书。未设置时，用户级推导为 `~/.peers/relay`，系统级推导为 `/var/lib/peers-relay`；指定的目录必须已经存在，属主与权限要求与默认目录相同。 |
| `relay.trusted_gateways` | IP 地址或前缀的列表；只写地址等于 /32 或 /128 | 空 | 立即 | 转发头可信的网关。 |
| `relay.client_address_header` | 字符串：HTTP 头名 | `X-Forwarded-For` | 立即 | 可信网关用来写入客户端地址的头。 |
| `relay.max_connections` | 整数，至少 1 | `2048` | 立即 | 各类 TCP 连接的总数上限。已登记的 Broker 占两条：登记的事件流，以及一条用于保活与周期探测的请求连接；一条中继连接两端各占一条。按已登记的 Broker 数的两倍，加上中继连接数的两倍来定；中继连接数以 `relay.max_relayed_connections` 为上限。 |
| `relay.max_unauthenticated` | 整数，至少 1，至多 `relay.max_connections` | `512` | 立即 | 认证前可持有的连接数上限。 |
| `relay.max_unauthenticated_per_source` | 整数，至少 1 | `16` | 立即 | 同一来源允许的未认证连接数。 |
| `relay.max_relayed_connections` | 整数，至少 1 | `512` | 立即 | 整个中继的中继连接数，含等待中的拨号。 |
| `relay.bandwidth` | 整数，至少 1，单位为字节每秒 | `67108864` | 立即 | 整个中继的转发字节速率。 |
| `relay.handshake_timeout` | 时长，大于 0 | `10s` | 立即，对之后的连接生效 | 发送完整请求的时限。 |
| `relay.heartbeat_interval` | 时长，从 5s 到 60s | `15s` | 立即，对之后的注册生效 | 注册事件流心跳的间隔。 |
| `relay.registration_timeout` | 时长，至少为 `relay.heartbeat_interval` 的两倍 | `45s` | 立即，对之后的注册生效 | 注册可以在多久内不发送保活。 |
| `relay.stream_write_timeout` | 时长，大于 0 | `30s` | 立即 | 向注册事件流写入一次的时限。 |
| `relay.accept_timeout` | 时长，大于 0 | `10s` | 立即，对之后的拨号生效 | 目标接受或拒绝拨号的时限。 |
| `relay.token_lifetime` | 时长，至少为 `relay.pair_timeout` | `15s` | 立即，对之后的令牌生效 | 数据连接令牌的有效期。 |
| `relay.pair_timeout` | 时长，大于 0 | `10s` | 立即，对之后的数据连接生效 | 一条数据连接等待对端的时限。 |
| `relay.idle_timeout` | 时长，大于 0 | `2m` | 立即 | 中继连接可以不携带任何负载字节的时长。 |
| `relay.usage_log_interval` | 时长，至少 `1m` | `15m` | 立即，从下一行起 | 用量日志行的间隔。 |
| `limits.registrations` | 整数，至少 1，按中继用户 | `64` | 立即 | 每个中继用户可持有的注册数。 |
| `limits.relayed_connections` | 整数，至少 1，按中继用户 | `32` | 立即 | 每个中继用户可加入或等待的中继连接数。 |
| `limits.control_connections` | 整数，至少 1，按中继用户 | 推导得出 | 立即 | 每个中继用户可持有的控制面连接数。未设置时推导为该用户 `limits.registrations` 的四倍。 |
| `limits.attempts_per_minute` | 整数，至少 1，按中继用户 | `600` | 立即 | 每个中继用户每分钟可发起的注册与拨号尝试数。 |
| `limits.dials_per_target_per_minute` | 整数，至少 1，按中继用户与 rendezvous id | `120` | 立即 | 每个中继用户每分钟可对一个 rendezvous id 发起的拨号数。 |
| `limits.bandwidth` | 整数，至少 1，按中继用户，单位为字节每秒 | `1048576` | 立即 | 每个中继用户可发送的字节速率。 |
| `limits.link_connection_bandwidth` | 整数，至少 1，单位为字节每秒，针对一条连接类型为 `link` 的中继连接 | `1048576` | 立即 | 每个中继用户经一条连接类型为 link 的中继连接可发送的字节速率。 |
| `limits.file_connection_bandwidth` | 整数，至少 1，单位为字节每秒，针对一条连接类型为 `file` 的中继连接 | `524288` | 立即 | 每个中继用户经一条连接类型为 file 的中继连接可发送的字节速率。 |
| `limits.quota` | 整数，至少 0，每个中继用户每个配额周期的载荷字节数；0 表示不设配额 | `0` | 立即 | 每个中继用户在一个日历配额周期内经中继可发送的载荷字节数：一天从 00:00 UTC、一周从周一 00:00 UTC、一个月从当月 1 日 00:00 UTC 开始。 |
| `limits.quota_period` | 字符串：`day`、`week` 或 `month`，按 UTC 计 | `month` | 立即 | 流量配额覆盖的日历周期：一天从 00:00 UTC、一周从周一 00:00 UTC、一个月从当月 1 日 00:00 UTC 开始。 |
| `user_limits.<user>.registrations` | 同 `limits.registrations`，针对中继用户 `<user>` | 推导得出 | 立即 | 覆盖一个中继用户的 `limits.registrations`。 |
| `user_limits.<user>.relayed_connections` | 同 `limits.relayed_connections`，针对中继用户 `<user>` | 推导得出 | 立即 | 覆盖一个中继用户的 `limits.relayed_connections`。 |
| `user_limits.<user>.control_connections` | 同 `limits.control_connections`，针对中继用户 `<user>` | 推导得出 | 立即 | 覆盖一个中继用户的 `limits.control_connections`。 |
| `user_limits.<user>.attempts_per_minute` | 同 `limits.attempts_per_minute`，针对中继用户 `<user>` | 推导得出 | 立即 | 覆盖一个中继用户的 `limits.attempts_per_minute`。 |
| `user_limits.<user>.dials_per_target_per_minute` | 同 `limits.dials_per_target_per_minute`，针对中继用户 `<user>` | 推导得出 | 立即 | 覆盖一个中继用户的 `limits.dials_per_target_per_minute`。 |
| `user_limits.<user>.bandwidth` | 同 `limits.bandwidth`，针对中继用户 `<user>` | 推导得出 | 立即 | 覆盖一个中继用户的 `limits.bandwidth`。 |
| `user_limits.<user>.link_connection_bandwidth` | 同 `limits.link_connection_bandwidth`，针对中继用户 `<user>` | 推导得出 | 立即 | 覆盖一个中继用户的 `limits.link_connection_bandwidth`。 |
| `user_limits.<user>.file_connection_bandwidth` | 同 `limits.file_connection_bandwidth`，针对中继用户 `<user>` | 推导得出 | 立即 | 覆盖一个中继用户的 `limits.file_connection_bandwidth`。 |
| `user_limits.<user>.quota` | 整数，至少 0，同 `limits.quota`，针对中继用户 `<user>`；0 表示该用户不设配额 | 推导得出 | 立即 | 覆盖一个中继用户的 `limits.quota`；显式写 0 会把全局配额覆盖为不设配额。 |
| `user_limits.<user>.quota_period` | 字符串：`day`、`week` 或 `month`，同 `limits.quota_period`，针对中继用户 `<user>` | 推导得出 | 立即 | 覆盖一个中继用户的 `limits.quota_period`。 |
| `log.level` | 字符串：`debug`、`info`、`warn` 或 `error` | `info` | 立即 | 运行日志级别。 |
| `update.check` | 布尔 | `true` | 立即 | 中继是否定期检查 GitHub 上是否有更新的正式发布版本。 |
| `update.check_interval` | 时长，至少 `1h` | `24h` | 立即 | 中继检查新版本的间隔。 |

用户与密钥文件里没有的中继用户，其 `user_limits` 条目不起作用。

跨两个键的规则会让文件无效，并同时写出两个键名：`relay.max_unauthenticated` 高于 `relay.max_connections`，`relay.registration_timeout` 低于 `relay.heartbeat_interval` 的两倍，以及 `relay.token_lifetime` 低于 `relay.pair_timeout`。

## 部署模式

`relay.tls` 就是部署模式。设为 `off` 时，中继以明文 HTTP/1.1 监听，默认在回环接口上，由前面的网关终止 TLS。设为 `self_signed` 时，中继用自己生成的证书以 HTTPS 监听。在 `off` 模式下，如果 `relay.listen` 的主机部分不是回环地址，中继每次启动都会在日志和状态里警告：从网关到中继的这一跳必须是回环接口或一条加密的网络；它不会拒绝启动，因为它无法判断这一跳是否加密。

## 不再使用的键

`relay.tls_cert_file` 与 `relay.tls_key_file` 不再使用。设置了其中任意一个的文件仍能启动：中继忽略其取值，并在日志和状态里为每个键给出警告。每次启动以及每次采纳该文件，都会为每个键写一行 `relay: configuration key no longer used and ignored`。生成的模板里没有它们。中继不认识的其它键仍会让文件无效。

## 数据目录

中继的数据目录存放计算拨号方标签所用的密钥、用量文件，以及 `self_signed` 模式下的证书：用户级为 `~/.peers/relay`，系统级为 `/var/lib/peers-relay`。`relay.data_dir` 指定另一个目录，中继在下次启动时使用它。指定的目录不会由中继创建，必须已经存在，属主为中继的账户（系统级为中继账户 `peers-relay` 与组 `peers-relay`），权限 0700，例如 `sudo install -d -o peers-relay -g peers-relay -m 0700 /srv/peers-relay`；在 macOS 上账户与组为 `_peers-relay`。目录不存在、是符号链接、属主或权限不对，都会让中继停止启动并指明该目录。

此前使用的目录中的文件不会自动搬移。要搬数据，先停中继，手工搬移 `dialer-tag.key`、`usage.json`、`usage.json.bak` 与 `tls/`，再启动。启动时缺少 `dialer-tag.key` 的中继会新建一个，所有拨号方标签随之改变。在 macOS 上，系统级中继的运行时目录（存放锁与状态记录）无论 `relay.data_dir` 指向哪里，都保留在 `/var/lib/peers-relay/run/` 下。`relay.data_dir` 指定在 purge 删除路径之外的目录会保留，命令会说明该目录；位于这些路径之内的目录（例如系统级 `/etc/peers` 下、用户级 `~/.peers` 下的目录）会随它们一起删除。

在 Linux 上，系统级中继的服务单元只允许中继写 `/var/lib/peers-relay`：它设置了 `ProtectSystem=strict`、`ProtectHome=yes` 与 `ReadWritePaths=/var/lib/peers-relay`。指定在别处的目录对中继是只读的，要先用 drop-in 加上它；位于 `/home`、`/root` 或 `/run/user` 下的目录则完全不可见。要使用别处的目录，添加一个 drop-in，例如 `/etc/systemd/system/peers-relay.service.d/data-dir.conf`：

```ini
[Service]
ReadWritePaths=/srv/peers-relay
```

然后运行 `systemctl daemon-reload`。不用 systemd 的容器不需要这些。

## 自签名证书

在 `self_signed` 模式下，中继在数据目录里保存一对密钥和证书，位于 `<data dir>/tls/key.pem` 与 `<data dir>/tls/cert.pem`，权限为 0600。文件缺失或无法解析、密钥与证书不匹配、证书没有写明 `relay.address` 的主机，或证书在 30 天内到期时，中继会生成新的一对；运行期间每天检查一次。证书不做固定，也没有指纹：中继条目打开了自签名信任控制的 Broker 会接受它。在 `off` 模式下，中继不读写 `tls/` 下的任何内容。

## 生成的配置文件

`peers-relay install` 只在文件不存在时写入模板，已存在的文件不改。模板每个键列出一次，每个键上方有一行说明。有固定默认值的键直接写出取值；`relay.address`、`relay.listen`、`relay.data_dir`、`relay.trusted_gateways`、`limits.control_connections` 和一个 `user_limits` 条目写成注释并附示例。`limits.quota` 上方的注释说明，配额统计中继用户在一个日历周期内发送的载荷字节数：一天从 00:00 UTC、一周从周一 00:00 UTC、一个月从当月 1 日 00:00 UTC 开始；`limits.quota` 与 `limits.quota_period` 按默认值写出，`user_limits.<user>.quota` 与 `user_limits.<user>.quota_period` 出现在注释的 `user_limits` 示例里。模板的开头注释说明，未设置 `relay.address` 时中继不提供任何服务，并且除 `relay.tls` 或 `relay.listen` 另有说明外，以自签名证书监听端口，`relay.address` 没写端口时为 443，写了端口时为 17444。不再使用的键不在模板里。
