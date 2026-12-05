---
title: 中继配置键
weight: 6
description: "中继读取一个 YAML 配置文件，每个键都可省略，每个键的类型、默认值与含义都有说明。"
---

中继读取一个 YAML 文件：用户级为 `~/.peers/relay.yaml`，系统级为 `/etc/peers/relay.yaml`。文件属于运行用户级中继的账户，系统级中继的文件属于 root，权限为 0600。每个键都可省略，文件仍然有效；但只有 `relay.tls_cert_file` 与 `relay.tls_key_file` 都指向你提供的证书及其私钥时，中继才会启动。表中没有的键会让文件无效，所以拼错的限制项不会悄悄沿用默认值。中继会在文件变化时重新读取，除 `relay.listen` 之外，改动都在运行期间生效；`relay.listen` 在下次启动时生效。这个文件只能通过编辑修改，`peers config` 不管理它。

## 配置键

| 键 | 类型 | 默认值 | 生效 | 含义 |
|---|---|---|---|---|
| `relay.listen` | 字符串：`host:port`，主机部分为空表示本机全部地址 | `:17444` | 下次启动时 | 中继绑定的地址与端口。 |
| `relay.tls_cert_file` | 字符串：PEM 证书链的路径，叶证书在前 | 空 | 立即，对之后的连接生效 | 中继出示的证书。 |
| `relay.tls_key_file` | 字符串：上述叶证书的 PEM 私钥路径 | 空 | 立即，对之后的连接生效 | 上述证书的私钥。 |
| `relay.max_connections` | 整数，至少 1 | `10000` | 立即 | 各类 TCP 连接的总数上限。 |
| `relay.max_unauthenticated_per_source` | 整数，至少 1 | `16` | 立即 | 同一来源允许的未认证连接数。 |
| `relay.handshake_timeout` | 时长，大于 0 | `10s` | 立即，对之后的连接生效 | 完成 TLS 握手和第一个请求的时限。 |
| `relay.idle_timeout` | 时长，大于 0 | `2m` | 立即 | 空闲连接关闭前的等待时间。 |
| `limits.registrations` | 整数，至少 1，按中继用户 | `64` | 立即 | 每个中继用户可持有的注册数。 |
| `limits.relayed_connections` | 整数，至少 1，按中继用户 | `1024` | 立即 | 每个中继用户可加入或等待的中继连接数。 |
| `limits.attempts_per_minute` | 整数，至少 1，按中继用户 | `120` | 立即 | 每个中继用户每分钟可发起的注册与拨号尝试数。 |
| `limits.bandwidth` | 整数，至少 1，按中继用户，单位为字节每秒 | `4194304` | 立即 | 为每个中继用户复制的字节速率。 |
| `user_limits.<user>.registrations` | 同 `limits.registrations`，针对中继用户 `<user>` | 推导得出 | 立即 | 覆盖一个中继用户的 `limits.registrations`。 |
| `user_limits.<user>.relayed_connections` | 同 `limits.relayed_connections`，针对中继用户 `<user>` | 推导得出 | 立即 | 覆盖一个中继用户的 `limits.relayed_connections`。 |
| `user_limits.<user>.attempts_per_minute` | 同 `limits.attempts_per_minute`，针对中继用户 `<user>` | 推导得出 | 立即 | 覆盖一个中继用户的 `limits.attempts_per_minute`。 |
| `user_limits.<user>.bandwidth` | 同 `limits.bandwidth`，针对中继用户 `<user>` | 推导得出 | 立即 | 覆盖一个中继用户的 `limits.bandwidth`。 |
| `log.level` | 字符串：`debug`、`info`、`warn` 或 `error` | `info` | 立即 | 运行日志级别。 |
| `update.check` | 布尔 | `true` | 立即 | 中继是否定期检查 GitHub 上是否有更新的正式发布版本。 |
| `update.check_interval` | 时长，至少 `1h` | `24h` | 立即 | 中继检查新版本的间隔。 |

用户与密钥文件里没有的中继用户，其 `user_limits` 条目不起作用。

## 证书指纹

证书的指纹算法与 Broker 的指纹相同：取叶证书 SubjectPublicKeyInfo 的 SHA-256，写成 64 个小写十六进制数字。使用同一密钥续期的证书保持其指纹。指纹不是 `openssl x509 -fingerprint -sha256` 打印的值，该命令对整份证书求哈希。[运行中继]({{< relref "/docs/guides/run-relay" >}})的“从外部检查中继”一节给出一个从外部计算指纹的命令。Broker 不固定这个指纹：它按公共证书颁发机构核对中继的证书，或者在 `relays.<name>.trust_self_signed` 为 `true` 时接受写明中继主机的自签名证书。

## 生成的配置文件

`peers service install` 只在文件不存在时写入模板，已存在的文件不改。模板每个键列出一次，每个键上方有一行说明。有固定默认值的键直接写出取值；两个证书键和一个 `user_limits` 条目写成注释并附示例。模板的开头注释说明，中继只有在两个证书键都设置后才启动，并且除 `relay.listen` 另有说明外监听 17444 端口。
