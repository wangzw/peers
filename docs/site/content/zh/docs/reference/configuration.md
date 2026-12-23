---
title: Broker 配置键
weight: 5
description: "peers 的 Broker 读取它所在部署级别的配置文件，这是一个 YAML 文件，每个键都可省略，每个键的类型、默认值和含义都有说明。"
---

Broker 读取它所在部署级别的配置文件：用户级 Broker 读 `~/.peers/config.yaml`，系统级 Broker 读 `/etc/peers/config.yaml`。没有文件时 Broker 照常运行，每个键都可选，未出现的键取默认值。`peers-broker install` 如何生成这个文件，见下文[生成的配置文件](#生成的配置文件)一节。Broker 会监视该文件，所以无论是手工修改、经 `set_config` 修改，还是经 `peers-broker config set` 修改，合法的改动都会在运行期间生效。两个保活键和 `broker.session_scan_interval` 是例外：保活键在建立监听或链路时读取，改动只对之后建立的监听或链路生效；`broker.session_scan_interval` 在登记完成时读取，改动只对之后完成的登记生效。

用户级 Broker 的配置目录 `~/.peers` 和状态目录 `~/.peers/state` 使用 0700 权限，它保存在这两个目录里的文件使用 0600 权限，组和其他账户都不能访问。目录不存在时 Broker 按此权限创建，`peers-broker install` 在该目录里写入权限为 0600 的配置文件。启动时，`~/.peers`、`~/.peers/state` 和 Broker 保存在其中的文件属于运行账户却给组或其他账户任何权限时，Broker 会把它们收紧到 `0700` 和 `0600`，并为每个改动的路径写一条警告，不再因此拒绝启动。符号链接、类型不对或属于其他账户的目录和文件仍会被拒绝，Broker 不会用它们启动。系统级 Broker 的文件与目录见[文件与路径]({{< relref "/docs/reference/files" >}})。

## 生成的配置文件

`peers-broker install` 只在该级别的配置文件不存在时写入模板，已存在的文件不改。模板列出全部键，每个键上方有一行说明。有固定默认值的键直接写出取值。写成注释并附示例的 5 个键是 `broker.alias`（默认值在运行时计算），以及默认为空的 `broker.advertise`、`broker.advertise_extra`、`broker.local_socket_group` 和 `pairing.static_key`；`files.receive_dir` 的默认值也是空，但直接写成 `""`。取消注释并填入合法值，改动就会像其他合法改动一样在 Broker 运行期间生效。没有配置文件就启动的 Broker 不会得到模板。模板没有 `relays` 段：中继条目放在与配置文件同目录的 `relays.yaml` 里，见[中继条目](#中继条目)。

两份模板有三处不同。第一行写明级别，分别是 `# peers user Broker configuration.` 与 `# peers system Broker configuration.`。开头注释不同：用户级模板说明这个文件只属于本账户，系统级模板则说明，把文件的读权限授予某个组，该组的账户就能读取配置、完整状态与审计日志，把写权限授予某个组，该组的账户就能修改配置、管理配对。用户级模板还在 `broker.local_socket_group` 与 `broker.local_socket_mode` 这两个键的说明后注明，它们只对系统级 Broker 生效。

模板以一段说明注释开头：

```yaml
# peers user Broker configuration.
#
# Every key is optional; a key that is absent takes its default value.
# YAML anchors, aliases and merge keys are not supported.
# This file belongs to this account only: only this account runs the Broker
# and reads or writes the file.
```

文件按键分成若干段。开头注释与 `pairing` 段之间是 `broker` 段，再往后还有 `topics`、`directory`、`send`、`link`、`update`、`log` 和 `files` 段；下面的节选省略了这些段，只给出 `pairing` 段：

```yaml
pairing:
  # Unmatched pairing requests allowed per source per minute; each relay is limited to 4 times this and all sources together to 10 times this, and static-key matches count only through a relay.
  max_attempts_per_minute: 10
  # Failed verifications allowed before a one-time pairing key is invalidated.
  max_failures: 5
  # Static pairing key of 16 to 128 characters; a non-empty value takes effect.
  # static_key: ""
  # Fill in 16 to 128 random characters, for example the output of `openssl rand -hex 32`. An empty value leaves the static key unset.
```

## 中继条目

中继条目不在配置文件里。用户级 Broker 把它们放在配置文件旁的 `~/.peers/relays.yaml`，系统级 Broker 放在 `/etc/peers/relays.yaml`，嵌入式 Broker 放在持久化目录里的 `P/relays.yaml`。文件不存在就表示 Broker 没有中继条目，也没有任何东西会把配置文件里的条目搬过来，所以文件不存在时要自己创建。peers 创建的文件沿用配置文件的属主、属组与权限；没有配置文件时，文件属于调用者，权限为 `0600`。修改条目需要对 `relays.yaml` 有写权限，读取条目需要对它有读权限。安装过程不创建这个文件。

文件是一份 YAML 文档，顶层是 `relays` 映射，条目格式和文件规则都与配置文件相同：最大 1 MiB，不接受 YAML 锚点、别名和合并键。下面这份注释示例原先放在配置文件模板里：

```yaml
# relays:
#   home:
#     # The relay's host or host:port; the port defaults to 443.
#     address: relay.example.net
#     # The relay API key this Broker presents: prk_ followed by 52 characters, or api_key_env: the name of the environment variable that holds the key; replace the placeholder with a real key or the variable's name.
#     api_key: REPLACE-WITH-RELAY-API-KEY
#     # Whether this Broker keeps a relay registration at the relay.
#     register: true
#     # Whether this Broker accepts the relay's self-signed certificate that names its host; false verifies the certificate against public certificate authorities.
#     trust_self_signed: false
#   ci:
#     address: relay.example.com:7443
#     api_key_env: PEERS_RELAY_API_KEY_CI
#     register: false
```

把每一行开头的 `# ` 去掉，就得到一个 relays 文件；实际使用前要先填入真实地址与 API 密钥或变量名。条目键见下方[配置键](#配置键)表。

每条条目必须且只能给出 `api_key` 和 `api_key_env` 中的一个。`api_key_env` 写出 Broker 进程中保存中继 API 密钥的环境变量名；系统级或用户级 Broker 在启动时以及每次重新采用 `relays.yaml` 时从自身环境读取它，并且不删除这个变量。变量未设置、为空或取值不是中继 API 密钥时，启动会被拒绝；重新加载时则保留全部现有条目并向运行日志写入一条错误，错误写明条目与变量，从不包含变量的值。服务可在 systemd drop-in 中用 `Environment=` 或 `EnvironmentFile=`，或在 launchd 的 `EnvironmentVariables` 中给 Broker 这个变量；见[经中继配对两台主机]({{< relref "/docs/guides/pair-through-relay" >}})。

Broker 监视 `relays.yaml` 的方式与监视配置文件相同。手工修改或经 `peers relay` 做出的合法改动在 Broker 运行期间生效；文件不合法时保留全部现有条目，并向运行日志写入一条错误。

配置文件里遗留的 `relays` 段会被忽略：Broker 既不读取也不校验它，所以它不会导致启动失败，而且原样留在文件里。运行日志会给出一条点出 `relays.yaml` 的警告，`peers-broker status` 会打印一行 `ignored:`，写出配置文件与中继条目文件。中继条目命令从不读取这个段。要手工迁移条目，就在配置文件旁创建 `relays.yaml`，沿用该文件的属主、属组与权限，把 `relays` 段原样搬进去，再从配置文件里删掉这个段。运行中的系统级或用户级 Broker 会采纳这两处改动，嵌入式 Broker 在下次启动时读取。

嵌入式 Broker 只从 `P/relays.yaml` 读取条目；`--relay` 选项会替换条目并以 `api_key_env`（写出 `PEERS_RELAY_API_KEY_<NAME>`）写到那里，仅当条目与文件现有的不同时才写。那里的条目如果保存着 `api_key` 就拒绝启动，错误为 `relay entry <name> in <path> stores its relay API key; a persistence directory stores none: replace api_key with api_key_env naming the variable that holds the key, for example with peers relay change <name> --dir <P> --key-env <variable>`。`P/config.yaml` 里的 `relays` 段同样会被忽略并给出警告。在两次会话之间，`peers relay add`、`change`、`remove` 与 `list` 带 `--dir P` 时在目录锁下编辑和读取 `P/relays.yaml`；用 `--dir` 修改的条目写出 `api_key_env`，从不写出 `api_key`。

## 配置键

| 键 | 类型 | 默认值 | 含义 | `set_config`、`peers-broker config set` |
|---|---|---|---|---|
| `broker.alias` | 字符串 | 推导得出 | 本 Broker 自报的别名，每个 Broker 都用它显示本 Broker 的显示地址和发送方字段；它不唯一，也不定位任何东西。未设置时由主机名推导，用户级 Broker 还取运行它的账户名。取值为 1 至 24 个字符，限字母、数字、`.`、`-` 和 `_`。满足这些规则的任何取值都接受，包括与某个对端相同的别名。细则见表后的说明。 | 可以 |
| `broker.public` | 布尔 | `false` | 是否发布名片，使本 Broker 为整个连通网络所知。 | 可以 |
| `broker.listen` | 字符串 | `:17443` | 绑定的地址与端口，写作 `host:port`、`:port` 或 `[v6]:port`。主机部分为空表示本机全部地址；整个值为空表示不监听。 | 可以，`--listen` 运行时除外 |
| `broker.advertise` | 字符串 | 空 | 取代自动探测到的对外地址。合法写法为空、`host`、`host:port` 和 `:port`。`host` 使用监听端口；`:port` 取默认路由所在接口的地址，并要求监听本机全部地址。非空值要求有监听地址。 | 可以 |
| `broker.advertise_extra` | 字符串列表 | 空 | 追加的对外地址。每项为 `host` 或 `host:port`；不带端口的项在 `broker.advertise` 写出了端口时取它，否则取监听端口。要求有监听地址。 | 可以 |
| `broker.address_check_interval` | 时长 | `1m` | Broker 重新读取本机地址的间隔。 | 可以 |
| `broker.local_socket_group` | 字符串 | 空 | 系统级 Broker 本机 socket 的属组。空值沿用运行时目录的属组。组必须存在于账户数据库，取值不能含空白、`:` 或 `/`。用户级 Broker 忽略此项。 | 可以 |
| `broker.local_socket_mode` | 字符串 | `0666` | 系统级 Broker 本机 socket 的文件权限，写成 3 或 4 位八进制数。用户级 Broker 固定为 `0600`。 | 可以 |
| `broker.offline` | 布尔 | `false` | 本 Broker 是否拒绝其他主机发来的消息。链路与名录照常工作，运行中修改立即生效。 | 可以 |
| `broker.max_agents_per_account` | 整数 | `256` | 一个账户在本 Broker 上同时可以持有的 Agent 数量。会让账户再创建一个 Agent 的注册会失败，并说明该上限；加入账户已经持有的 Agent 的注册不计入。改动从之后创建的 Agent 起生效，不会结束任何注册。 | 可以 |
| `broker.session_scan_interval` | 时长 | `30s` | Claude Code 类型的 MCP 适配器多久重读一次自己的会话注册表记录，并上报名称、状态或会话 id 的变化。取值 `5s` 至 `1h`。改动从之后完成的注册起生效。 | 可以 |
| `pairing.static_key` | 字符串（密钥） | 空 | 预置静态密钥，16 至 128 个字符。有值即生效。可用 `openssl rand -hex 32` 生成，输出 64 个十六进制字符。 | 不可以，只能改文件 |
| `pairing.max_failures` | 整数 | `5` | 一次性配对密钥作废前允许的验证失败次数。 | 可以 |
| `pairing.max_attempts_per_minute` | 整数 | `10` | 每个来源每分钟允许的、没有匹配上任何配对密钥的配对请求数。来源按一个 IPv4 地址或一个 IPv6 的 /64 划分；经中继到达的请求，按中继及中继为拨号的中继用户给出的拨号方标签划分。经同一个中继的请求合计不超过它的 4 倍，全部来源合计不超过它的 10 倍，两个倍数都固定。匹配上预置静态密钥的请求不计入，经中继到达的除外。 | 可以 |
| `relays.<name>.address` | 字符串 | 必填 | 中继的 `host` 或 `host:port`，省略端口即为 443。规范化后地址相同的两个条目不合法。 | 不可以，用 `peers relay`，改 `relays.yaml` |
| `relays.<name>.api_key` | 字符串（密钥） | 无 | 本 Broker 每次连接中继时向它出示的中继 API 密钥：`prk_` 后跟 52 个字符，或 `api_key_env` 所命名变量的取值；每条条目必须且只能有 `api_key` 和 `api_key_env` 中的一个。形式不对的密钥、同时给出两个或都没给出的条目不合法；持久化目录中的条目不得有 `api_key`。 | 不可以，用 `peers relay`，改 `relays.yaml` |
| `relays.<name>.api_key_env` | 字符串 | 无 | Broker 进程中保存中继 API 密钥的环境变量名，首个字符须为 ASCII 字母或 `_`，后跟至多 127 个 ASCII 字母、数字或 `_`；与 `api_key` 互斥。变量在启动时读取，系统级或用户级 Broker 还在每次采用 `relays.yaml` 时读取；嵌入式 Broker 读取后将其从自身环境中删除。变量名不是密钥，`get_config` 与 `peers-broker config get` 返回它。 | 不可以，用 `peers relay`，改 `relays.yaml` |
| `relays.<name>.register` | 布尔 | `true` | 本 Broker 是否在中继上保留中继注册并对外发布其中继地址；最多 4 个条目可以为 `true`。经中继拨号不依赖此项。 | 不可以，用 `peers relay`，改 `relays.yaml` |
| `relays.<name>.trust_self_signed` | 布尔 | `false` | 中继的自签名证书写明中继的主机且在有效期内时，本 Broker 是否接受它。为 `false` 时，证书无法按公共证书颁发机构验证的中继会被拒绝。配置文件里遗留的 `relays.<name>.fingerprint` 已不再使用，会被忽略并给出警告。 | 不可以，用 `peers relay`，改 `relays.yaml` |
| `topics.auto_join` | 布尔 | `true` | 会话是否自动加入默认 topic。该键在会话按新会话开始时生效；经 `claude --resume`、`claude --continue` 或移到后台会话延续的 Claude Code 会话沿用原来的 topic，不重新加入默认 topic，退出过的默认 topic 也保持退出状态。 | 可以 |
| `directory.reconcile_interval` | 时长 | `10m` | 对端之间对账名录的间隔。 | 可以 |
| `directory.max_records` | 整数 | `1000` | 名录记录总数的上限。 | 可以 |
| `directory.max_records_per_link` | 整数 | `250` | 经一条链路接受的记录数上限。 | 可以 |
| `directory.max_topics_per_publisher` | 整数 | `16` | 同一发布者的公开 topic 声明与未知种类记录合计上限。名片与撤销不计。 | 可以 |
| `send.link_retries` | 整数 | `5` | 已弃用，不再使用。保留它是为了让现有配置文件仍然有效。 | 可以 |
| `send.link_backoff` | 时长 | `500ms` | 已弃用，不再使用。保留它是为了让现有配置文件仍然有效。 | 可以 |
| `send.request_timeout` | 时长 | `20s` | 一次发送的总时限，从 Broker 收到调用时算起，包含等待链路、等待成员名单和每次重发。发给本 Broker 记为不可达的对端时，发送立即失败，不等这个时限。`send_message` 调用最多等 30 秒；把这项调到 30 秒以上时，Broker 会在工具截止时间到达前一秒结束这次发送，并返回自己的结果。 | 可以 |
| `send.inbox_retries` | 整数 | `2` | inbox 确定未写入时的重试次数。 | 可以 |
| `send.inbox_backoff` | 时长 | `200ms` | inbox 写入重试之间的等待。 | 可以 |
| `send.inbox_timeout` | 时长 | `5s` | 单次 inbox 写入的期限。 | 可以 |
| `send.dedupe_window` | 时长 | `5m` | 去重表条目的保留时间。 | 可以 |
| `link.dial_timeout` | 时长 | `5s` | 拨号时对每个地址的连接期限。`connect_broker` 调用最多等 50 秒；把这项调到足以让一次配对超过 50 秒时，先结束的是工具自身的截止时间，这个截止时间同样作用于 Broker，工具放弃时 Broker 随之中止这次配对。调用返回 `Not connected`，进行中的配对可能已经完成，可用 `list_brokers` 核实。它也是嵌入式 Broker 会话里在无人值守配对结果已知之前发起的第一次工具调用等待该结果的上限。 | 可以 |
| `link.reconnect_min` | 时长 | `1s` | 重建链路的初始退避间隔。 | 可以 |
| `link.reconnect_max` | 时长 | `1m` | 重建链路的最大退避间隔。 | 可以 |
| `link.reconnect_grace` | 时长 | `2m` | 链路断开后对端保持重连中的时长：这段时间里，它的 Agent 仍会列出、仍可寻址，发给它的消息在 `send.request_timeout` 内等待链路恢复，拨号方每隔 `link.reconnect_min` 重拨一次。这段时间内，拨号方先试链路上次使用的地址。超过这段时间后，两次尝试之间的等待逐渐变长，最长到 `link.reconnect_max`。超过这段时间后，发给该对端的消息立即失败，直到链路重新建立。修改只对此后断开的链路生效。 | 可以 |
| `link.redial_for` | 时长 | `10m` | 拨号方在没有链路时持续重拨对端的时长，从链路断开、Broker 启动、本方以拨号方身份添加对端名片、配对完成但链路没有建立、`peers broker connect <broker>` 或给出 `broker` 的 `connect_broker` 要求重拨，或者拨号方停止重拨之后，能经由它连上对端的中继重新可用的那一刻算起。超过这段时间，拨号方停止重拨：对端仍保持配对，链路状态列为 `stopped`；对端连入、运行 `peers broker connect <broker>`，或者这样的中继变为可用时，链路恢复。不得小于 `link.reconnect_grace`。修改只对此后开始的重拨生效。 | 可以 |
| `link.keepalive_interval` | 时长 | `15s` | 保活探测的间隔。小于 10 秒的间隔会提高到 10 秒。 | 可以 |
| `link.keepalive_timeout` | 时长 | `10s` | 保活探测的应答期限。 | 可以 |
| `link.direct_probe_interval` | 时长 | `5m` | 打开中继链路当前连接的一方尝试对端直连地址的间隔。`0` 关闭直连探测；负值不合法。 | 可以 |
| `log.level` | 字符串 | `info` | 运行日志级别：`debug`、`info`、`warn` 或 `error`。 | 可以 |
| `log.audit_max_mib` | 整数 | `10` | 审计文件达到多少 MiB 后 Broker 轮转它。`0` 关闭轮转；取值 0 至 1024。修改从下一次写入起生效。 | 可以 |
| `log.audit_keep` | 整数 | `5` | 审计文件旁保留的轮转代数。取值 1 至 100。修改从下一次写入起生效。 | 可以 |
| `update.check` | 布尔 | `true` | Broker 是否周期检查 GitHub 上是否有更新的正式发布版本。为 `false` 时不发出检查请求。 | 可以 |
| `update.check_interval` | 时长 | `24h` | Broker 检查新版本的间隔。下限为 `1h`。 | 可以 |
| `files.receive_dir` | 字符串 | 空 | 文件传输的接收目录。空值表示接收方适配器工作目录下的 `.peers-received`；相对路径按该工作目录解析。 | 可以 |
| `files.receive_quota_mib` | 整数 | `10240` | 直接位于接收目录中的普通文件合计的 MiB 上限。普通文件按已分配大小计；已接受传输的部分文件在报出大小更大时按报出大小计。取值 1 至 1048576。 | 可以 |
| `files.min_free_mib` | 整数 | `1024` | 收到一个文件后，接收目录所在文件系统必须保留的可用空间，单位 MiB。取 0 或更大。 | 可以 |
| `files.no_write_dirs` | 字符串列表 | `[/etc, /usr, /bin, /sbin, /lib, /lib32, /lib64, /boot, /System, /Library, /private/etc, ~/.ssh, ~/.gnupg, ~/.aws, ~/.config, ~/.local, ~/.bashrc.d, ~/.zshrc.d, ~/.ipython, ~/.mozilla, ~/.vscode, ~/.cursor, ~/.peers, ~/.claude, ~/.codex, ~/Library/LaunchAgents, .git, .claude, .github, site-packages]` | 接收目录不得位于其中或之下的目录。每项为绝对路径、`~/` 路径，或不含 `/` 的一个目录组成部分。 | 可以 |
| `files.never_send` | 字符串列表 | `[/proc, /sys, /dev, ~/.ssh, ~/.gnupg, ~/.aws, ~/.azure, ~/.kube, ~/.docker/config.json, ~/.config/gcloud, ~/.config/gh, ~/.config/op, ~/.netrc, ~/.git-credentials, ~/.npmrc, ~/.pypirc, ~/.cargo/credentials.toml, ~/.password-store, ~/.local/share/keyrings, ~/.peers, ~/.claude/.credentials.json, ~/.codex/auth.json, /etc/peers, /var/lib/peers, /etc/shadow, /etc/ssh]` | 永不发送的路径，其下内容同样不发送。每项为绝对路径或 `~/` 路径。 | 可以 |
| `files.accept_from` | 字符串列表 | `['*']` | 其 offer 能到达接收方 Agent 的发送方；Broker 对每个 offer 求值，通过者仍要等 Agent 接受。配置加载或 `set_config` 设置时，每项解析为完整指纹，Agent 项还解析为完整 Agent ID；offer 只按解析后的值匹配。 | 可以 |
| `files.offer_lifetime` | 时长 | `30m` | 发出的或持有的 offer 的有效期。必须大于零。到期后两个 Broker 再保留它 30 秒作为过期中的条目：这种条目只接受接收方以 `expired` 为原因的拒绝，或任一方发出的 `expired`、`cancelled` 结果，收到后结束该条目，照常转送，不记审计；接受或任何其他消息都会被拒绝，报 `invalid_argument` 并记为 `file_transfer_refused`；30 秒届满仍没有这类消息时，条目以 `expired` 结束。这种条目仍计入未答复 offer 的上限，在 `list_transfers` 里也仍显示为 `offered`。 | 可以 |
| `files.resume_window` | 时长 | `5m` | 已接受的传输在最后一次已验证进展之后（此前则为接受之后）能存活多久。必须大于零。 | 可以 |
| `files.stall_timeout` | 时长 | `2m` | 已接受传输的已验证偏移可以多久不变，超过即以 `connection_lost` 失败。必须大于零。 | 可以 |
| `files.bandwidth` | 整数 | `16777216` | 本 Broker 在两个 Broker 之间转发的每条文件传输连接中向接收方 Agent 的字节数/秒，向发送方 Agent 固定为 64 KiB/s；同一个 Broker 上两个 Agent 之间的传输不受此限制。至少 1。 | 可以 |

更新检查会访问 GitHub。[安全模型]({{< relref "docs/security" >}})说明它发送什么、接收什么。`peers update` 也访问 GitHub，但只在你运行它时。

未设置 `broker.alias` 时，系统级 Broker 取系统主机名的第一段，即第一个 `.` 之前的部分；用户级 Broker 取这一段、`.` 和运行它的账户名，例如 `workstation` 与 `workstation.alice`。别名与监听地址、监听端口和对外地址都无关。不在别名字符集内的字符换成 `-`。账户名查不到或为空时用十进制 uid 代替，例如 `workstation.1000`。主机名读不到或为空时，主机名部分取 `broker`。别名超过 24 个字符时先截短主机名部分，主机名部分至少保留 1 个字符，仍然超长再截短账户名部分。截短后去掉末尾的 `.` 与 `-`；账户名部分改用 uid 时即截短 uid。想自选别名，就设置 `broker.alias`。

嵌入式 Broker 是 `peers mcp --embedded-broker` 进程内的 Broker（见 [`peers mcp`]({{< relref "/docs/reference/cli" >}}#peers-mcp)），不读取任何部署级别的配置文件，也不监视文件变化。它把 `broker.listen`、`broker.advertise`、`broker.advertise_extra`、`broker.local_socket_group` 与 `broker.local_socket_mode` 固定为空值，因为它不监听任何地址，只在自身进程内提供一对本地套接字；持久化目录里写了其中任何一个键都会被忽略，并给出一条点出该键的警告，`set_config` 修改它们时返回 `an embedded Broker listens on no address and has no local socket; <key> cannot be set`。它没有预置静态密钥：持久化目录里写了 `pairing.static_key` 会被忽略，并给出一条点出该键的警告。给出 `--persist-dir` P 时，它在启动时读取 `P/config.yaml` 一次，其余各键取那里的值；中继条目在 `P/relays.yaml` 里，`--relay` 选项会替换它们，`config.yaml` 里的 `relays` 段同样会被忽略并给出警告。运行期间别的写入方对这两个文件的改动不会被采用。在两次会话之间，`peers-broker config set … --dir P` 修改 `P/config.yaml`。不给持久化目录时，每个键取默认值或 `set_config` 设下的值，所有记录都留在内存里。`log.audit_max_mib` 与 `log.audit_keep` 对 `P/state/audit.log` 生效；没有持久化目录时嵌入式 Broker 接受这两个键，但它们没有效果。

## 类型与约束

- 时长写成 Go 时长语法，例如 `10m`、`500ms`、`1s` 或 `1h30m`。时长必须大于零，`link.direct_probe_interval` 例外，可以取 `0` 关闭直连探测。
- 整数必须大于零，`send.link_retries` 和 `send.inbox_retries` 例外，可以取 `0`；审计键也例外：`log.audit_max_mib` 接受 0 至 1024，取 `0` 关闭轮转；`log.audit_keep` 接受 1 至 100。`files.min_free_mib` 接受 0 或更大；`files.receive_quota_mib` 接受 1 至 1048576；`files.bandwidth` 至少为 1。
- 中继条目的 `api_key_env` 是一个 ASCII 字母或 `_`，后跟至多 127 个 ASCII 字母、数字或 `_`。变量名本身就是中继 API 密钥的形式时，会按把密钥当作变量名给出而拒绝，错误不会重复这个名字。
- `files.no_write_dirs` 与 `files.never_send` 的每项是绝对路径或 `~/` 路径，`files.no_write_dirs` 还接受不含 `/` 的一个目录组成部分，例如 `.git`。`files.accept_from` 的一项写作 `name [<id>]@<fingerprint>`、`*@<fingerprint>`（某个 Broker 的全部 Agent）或 `*`（全部发送方），其中 `<id>` 为 6 至 64 个小写十六进制数字，`<fingerprint>` 为完整指纹或其 12 至 64 位前缀。列表中以 `*` 开头的条目必须加引号，例如 `['*']` 或 `['*@<fingerprint>']`。三个列表都可以为空。`files.accept_from` 的一项若用指纹前缀或 Agent 的短标识符，会在配置加载或 `set_config` 设置时解析为完整指纹与完整 Agent ID；offer 只按解析后的值匹配，Agent 项的名字必须是规范形式。条目指向本 Broker 不认识的 Broker 或 Agent，或者指向多个时，`set_config` 以 `invalid_argument` 拒绝整次设置，不写入任何改动。配置文件里无法解析的条目不匹配任何发送方。
- `link.reconnect_max` 不得小于 `link.reconnect_min`；`link.keepalive_timeout` 必须小于 `link.keepalive_interval`；`link.redial_for` 不得小于 `link.reconnect_grace`。修改其中一对里的一个键时，会与另一个一起校验。
- `broker.listen` 写作 `host:port`、`:port` 或 `[v6]:port`，端口为 1 至 65535。修改为另一个值时，系统会先探测该地址，无法绑定的地址会被拒绝。系统级 Broker 的端口小于 1024 时，只有在配置文件只能由 root 写时才生效。配置文件可被组或其他人写入时，前台运行的 Broker 会拒绝启动，作为服务运行的 Broker 会进入仅本机降级；执行 `chmod g-w <path>`，或把端口改为不小于 1024，即可恢复。root 经 `set_config` 或 `peers-broker config set` 把端口设为小于 1024 时，配置文件可被 root 以外的账户写入则请求被拒绝，错误说明文件必须具备的条件，并给出同样的两种办法。调用者不是 root 时一律拒绝，报错为 `changing broker.listen to a port below 1024 requires root`。启动或热加载被拒绝时，提示会写出文件中当前的 `broker.listen` 取值，要求 root 先核对该值是不是自己想要的，再收紧权限，因为能写这个文件的账户可能已经改过它。这条规则见[以配置文件权限管理 Broker]({{< relref "management-permissions.md" >}}#管理组)。
- `broker.advertise` 与 `broker.advertise_extra` 要求有监听地址；只有端口的 `broker.advertise` 还要求监听本机全部地址。两者的主机部分是 IP 地址或域名：IP 地址不能是通配地址，IPv6 地址写在方括号里、不带 zone；域名按 `.` 分成的每段 1 至 63 字节，只含 ASCII 字母、数字、`-` 和 `_`，不以 `-` 开头或结尾，总长不超过 253 字节，最多带一个结尾的点。不符合这条规则的值使配置加载失败，`set_config` 与 `peers-broker config set` 也同样拒绝，报错形如 `invalid value: <key>: host "<host>" is not a valid host name`；IPv6 地址未加方括号时报 `invalid value: <key>: IPv6 addresses must be written in brackets`。其中 `<key>` 是所设的键，即 `broker.advertise` 或 `broker.advertise_extra`。
- 配置的对外地址，连同监听特定地址时隐含的那一项，最多 8 项。默认路由所在接口的地址会使列表超过 8 项时，从这部分末尾舍去；配置的项全部保留。
- `broker.local_socket_group` 必须指向存在的组，不存在时启动失败，带 `--allow-degraded` 也一样。
- `broker.local_socket_mode` 接受 3 或 4 位八进制数，最大 `0777`。
- `broker.max_agents_per_account` 接受 1 至 16384。
- `broker.session_scan_interval` 接受 `5s` 至 `1h`。
- `pairing.static_key` 接受 16 至 128 个字符；空值表示不设静态密钥。
- `update.check_interval` 不得小于 `1h`。

未通过检查的值会被拒绝，配置保持原样。启动时，配置文件读不出、无法解析，或某个值未通过检查，Broker 都会退出，前台运行与作为服务运行都一样。只有数据目录（包括它的状态目录）或审计日志不可用时才会进入仅诊断降级；状态目录是符号链接、不是目录或属于其他账户时，也按不可用处理。

## 文件格式与上限

配置文件是一份 YAML 文档。它不接受 YAML 的锚点、别名（`&name`、`*name`）和合并键（`<<`），映射与序列最多嵌套 32 层，文件最大 1 MiB。不符合其中任何一条的文件无法加载：

- `config file parse error: anchors and aliases are not supported at line <line>, column <column>`
- `config file parse error: merge keys are not supported at line <line>, column <column>`
- `config file parse error: nesting is deeper than 32 levels at line <line>, column <column>`
- `cannot read <path>: the file is larger than 1 MiB`

启动时遇到这几种错误，Broker 都会退出，带 `--allow-degraded` 也一样。运行中热加载遇到时，全部配置保留原值，错误写入运行日志。`set_config` 与 `peers-broker config set` 在文件无法解析时失败，配置保持原样。

## 修改配置

`set_config` 以文本接收新值，返回旧值与新值。`peers-broker config set` 在终端做同样的事，规则相同。两者修改模板中写成注释的键时，都在注释所在位置取消注释并写入新值，文件其余内容不变。文件不存在时，新建的文件只写这一项。两者都不能修改 `pairing.static_key`，在 Broker 以 `--listen` 运行时也都不能修改 `broker.listen`。`set_config` 与 `peers-broker config set` 都不能修改中继条目：条目要用 [`peers relay add`、`change` 与 `remove`]({{< relref "/docs/reference/cli" >}}#peers-relay-add) 增删改，或直接编辑 `relays.yaml`。修改 `update.check_interval` 不会中断当前检查周期，新值从下一个周期起生效。把 `update.check` 设为 `false` 会停止检查，并清除已报告的可用版本。手工编辑文件时，Broker 采纳其中合法的改动；某个键的值不合法时，该键保留旧值，Broker 向日志写入一条错误。

文件位置与权限见[文件与路径]({{< relref "docs/reference/files" >}})。会话默认加入哪些 topic 见[项目配置文件]({{< relref "docs/reference/project-config" >}})。
