---
title: 命令行
weight: 2
description: "peers 命令负责运行 MCP 服务、Broker 和终端命令，并列出每个子命令及其选项。"
---

`peers` 二进制负责运行 Broker 和 MCP 服务，并提供终端命令。用 `peers -h`、`peers --help` 或 `peers help` 打印下面的用法。每个命令也接受 `-h` 与 `--help`。不带参数运行 `peers` 会把用法写到标准错误，并以退出码 2 结束。用法错误，包括未知命令、未知选项与参数个数不对，同样以退出码 2 结束。

```
peers runs an MCP server for one Claude Code session, the local Broker, and the terminal commands that manage pairings and the installation.

Usage:
  peers [flags]
  peers [command]

Pairing:
  broker      Manage the Brokers this host is paired with
  key         Manage the one-time pairing keys

Local Broker:
  config      Read and change the Broker configuration
  service     Run and manage the local Broker service

Messaging:
  chat        Message agents from a terminal

Relay:
  relay       Manage the relay users and relay API keys of this host's relay

Installation:
  completion  Generate the autocompletion script for the specified shell
  uninstall   Remove the peers installation
  update      Install the latest release of peers

Flags:
  -h, --help      help for peers
      --version   print the version and exit

Use "peers [command] --help" for more information about a command.
```

命令输出里，以 `host:port` 指称的中继在端口为 443 时省略端口，写作 `relay.example.com`，其他端口照写，写作 `relay.example.com:17444`；IPv6 主机保留方括号。中继地址 `relay://<host:port>/<rendezvous id>` 始终带端口，因为它会被粘进 `peers broker connect` 这类命令，而要求写端口的早期版本 Broker 也必须能接受它；`peers config get` 和 `peers config list` 输出的取值，以及打印出来供在另一台主机上运行的命令行，同样带端口。命令中凡是接受中继 `host:port` 的参数，例如 `peers config relay add` 的 `--address`，都可以省略端口，省略即为 443。

多个命令接受 `--json`。带上它时，命令向标准输出写一份紧凑的单行 JSON 文档，标准输出上别无他物，文档的第一个成员是值为 1 的 `format`。在同一 format 之内，版本只会新增成员、枚举词和状态值；删除或重命名成员、改变成员的类型、单位或含义、或省略一个一直存在的成员，都是破坏性变更。标准错误和退出码与不带 `--json` 的同一运行一致，不写错误对象。命令以退出码 0 结束时文档是完整的；`peers service status`、`peers broker connect` 与 `peers key create` 所述的退出码 1 状态里也完整；只有 `peers service audit` 的流在第一个事件之后失败时才会留下截断的文档。字符串按原样写出，不做文本输出那样的清洗：`\n`、`\r`、`\t`、`\b`、`\f` 保留短转义，其余控制字符或格式字符写成 `\uXXXX`，U+FFFF 以上的字符写成代理对。配置项中的密钥只给出是否已设置，中继 API 密钥只给出标识和状态。`peers chat new` 与 `peers chat resume` 的 `--json` 是另一个选项，选择会话的行模式。下面各小节说明各命令的选项与文档。

## peers --version

打印 `peers <version>` 后退出。构建时未注入版本号的二进制报告 `peers dev`。

## peers broker list

```
peers broker list [flags]
```

把正在运行的 Broker 已知的其他 Broker 列成表格，包括还不是对端的 Broker。列为 `ALIAS`、`FINGERPRINT`、`PEER`（`yes` 或 `no`）、`EPHEMERAL`（对端为 `yes` 或 `no`，不是对端的 Broker 为 `-`）、`STATUS`、`REACHABILITY`、`SINCE`、`DIRECTION`、`LINK`、`PATH`、`ADDRESSES` 与 `DETAIL`。表格不输出关于本 Broker 的任何一行，也不输出下线或降级的状态行。`ADDRESSES` 列用逗号连接各地址。各行保持 Broker 给出的顺序：先列对端，两组内部都先按别名、再按指纹；命令不再重新排序。没有任何 Broker 时输出 `Brokers: none`。

`STATUS` 是 Broker 的发现状态，取 `connected`、`connectable` 或 `not_directly_reachable`。`PEER` 为 `yes` 表示已配对，为 `no` 表示只从名片得知；后者在 `EPHEMERAL`、`REACHABILITY`、`SINCE`、`DIRECTION` 与 `LINK` 五列显示 `-`，`STATUS` 来自它的名片，通常是 `connectable`。`EPHEMERAL` 对声明自己是临时对端（ephemeral peer）的对端为 `yes`，其他对端为 `no`。`LINK` 是对端的链路状态，取 `dialing`、`waiting`、`handshaking`、`established`、`backoff` 或 `rejected`。`PATH` 说明已建立的链路是直连还是经中继：`direct`、写明中继的 `relay <host:port>`，没有建立链路时写 `-`。`REACHABILITY` 表示本 Broker 为对端记下的状态：链路已建立时为 `connected`；链路断开的那一刻起为 `reconnecting`，直到重新建立链路或 `link.reconnect_grace` 已过；超过这段时间仍没有链路即为 `unreachable`；本 Broker 启动以来从未建立过链路、对端因重拨无法克服的原因拒绝了链路，或者一轮里试过的每个中继都说对端未在那里注册且自链路断开以来没有重启过时，也为 `unreachable`。`SINCE` 是该状态开始的时间，采用 RFC 3339 UTC，`connected` 时写 `-`。较早版本的 Broker 两列都写 `-`。

`DETAIL` 给出对端没有连上的原因，Broker 没有原因时写 `-`。除了对端处于 `reconnecting` 或 `unreachable` 时开头的那条原因（见下文），Broker 在八种情况下填写这一列：对端一侧已解除配对，`the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect`；双方角色不符，`both Brokers consider themselves the dialer for this pair; pair again to fix the roles`；链路协议版本不兼容，`link protocol version incompatible with this peer; upgrade the older Broker`，本方是接受方时后面还有 `: peer speaks link protocol version <N>`；本 Broker 因对端发送的状态帧超过入站上限而关闭的链路，`the peer sent more state frames than this Broker's inbound limit allows on one connection; the link was closed and will reconnect after a backoff; check the audit log for the link_down record`；拨号方最近一次经中继的尝试连到了别的端点，`the endpoint reached through relay <host:port> is not the Broker the address names`；拨号方最近一次经中继的尝试在中继上没有找到对端的注册，`target not registered at the relay <host:port>`；拨号方最近一次经中继的尝试被中继拒绝，`relay <host:port> refused: this relay user exceeded a limit: <limit> (<value>)`，其中 `<limit>` 是本 Broker 中继用户的限额，中继没有报告限额值时省略 ` (<value>)`，或者是 `relay <host:port> is full` 或 `relay <host:port> cannot join the connection at this time`；以及对外地址列表被拒绝的对端，`the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted`。多种原因同时适用时，各段文字用 `; ` 连接。中继在拒绝时给出等待时间，拨号方因此在经该中继的下一次尝试前等待；等待期间，拒绝文字之后接 `dials through this relay wait until <time> as the relay asked`。时间为 RFC 3339 格式的 UTC 时间，最晚为拒绝后 10 分钟；前一段文字已以同一时间结尾时，时间处写作 `then`。这个时间过去后，这段文字不再出现。对端处于 `reconnecting` 或 `unreachable` 时，`DETAIL` 以链路未能建立的最新原因开头，用词与向它发送消息时的报错一致：`no link has been established since this Broker started`、`none of its addresses could be reached`、`the connection was lost`、`the peer stopped reading and this Broker's send queue filled`、`the peer broke the link protocol`，或上面提到的某段文字；上面其余的文字随后列出，与原因相同的那段不再重复。对端为 `connected` 时，其余原因让 `DETAIL` 写 `-`。

- `--json` 把列表作为一份 JSON 文档输出，而不是表格（见下）。

带 `--json` 时，命令输出 `brokers`，其中每一项与 `list_brokers` 返回的条目完全一致，顺序、成员和取值都照原样，未知的枚举值也一样保留。文档不含关于本 Broker 的任何成员，其离线或降级状态也包括在内；没有已知 Broker 时输出 `"brokers": []`。例如：

```json
{"format":1,"brokers":[{"alias":"hostb","fingerprint":"cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd","advertised_addresses":[{"kind":"direct","addr":"hostb.example:17443"}],"is_peer":true,"ephemeral":false,"status":"connected","role":"acceptor","link_state":"established","link_path":"direct","reachability":"connected"}]}
```

文档给出 `format` 与 `brokers`；`brokers` 的每一项给出：

| 成员 | 类型 | 何时出现 | 含义 |
|---|---|---|---|
| `alias` | 字符串 | 总是 | Broker 公布的别名，没有时为 `""` |
| `fingerprint` | 字符串 | 总是 | Broker 的指纹，64 个小写十六进制数字 |
| `advertised_addresses` | 数组 | 总是 | Broker 对外公布的地址，每项是带 `kind` 与 `addr` 的对象，没有时为 `[]` |
| `is_peer` | 布尔 | 总是 | 该 Broker 是否与本 Broker 配对 |
| `ephemeral` | 布尔 | 总是 | 该对端是否声明自己是临时对端 |
| `status` | 字符串 | 总是 | 发现状态：`connected`、`connectable` 或 `not_directly_reachable` |
| `role` | 字符串 | 仅对端 | 本 Broker 在这对配对中的角色：`dialer` 或 `acceptor` |
| `link_state` | 字符串 | 仅对端 | `dialing`、`waiting`、`handshaking`、`established`、`backoff` 或 `rejected` |
| `link_path` | 字符串 | 仅已建立的对端链路 | `direct` 或 `relayed` |
| `relay_address` | 字符串 | 仅经中继的链路 | 中继的 `host:port`，带端口 |
| `reachability` | 字符串 | 仅对端 | `connected`、`reconnecting` 或 `unreachable` |
| `reachability_since` | 字符串 | reconnecting 或 unreachable | 该状态开始的时刻，按 RFC 3339 UTC 写出 |
| `status_detail` | 字符串 | 有时 | 对端未连通的原因 |

不带 `--json` 时，除 `-h`/`--help` 外没有选项。不需要权限，每个账户都能看到全部对端。用法错误以退出码 2 结束，其余失败以退出码 1 结束。Broker 以仅诊断降级运行时，命令不向标准输出写任何内容，以退出码 1 失败并输出 `peers broker list: the Broker cannot list other Brokers while it runs degraded (diagnostics only); run peers service status for the reason and the fix`。

## peers broker connect

```
peers broker connect <address> [flags]
```

把本 Broker 与另一个 Broker 配对，等新对端的链路建立起来，并打印两行：`Paired the <level>-level Broker with <alias> (<fingerprint>).`，然后是链路状态：`Link established, direct.`、`Link established through relay <host:port>.`、链路因只有用户才能消除的原因失败时的 `Link failed: <reason>.`，或本 Broker 仍在尝试时的 `Link not established yet: <reason>; this Broker keeps trying, and peers broker list shows when it is up.`；Broker 没有给出原因时省略 `: <reason>`。原因是 `peers broker list` 的 `DETAIL` 列里的文字；命令等待期间对端被移除时，是 `the link was removed before it was established; pair again to reconnect`。没有原因的 `Link failed` 行打印为 `Link failed.`。命令在配对完成后最多等待 15 秒。较早版本的 Broker 不报告链路状态，这时命令只打印第一行。

- `address` 写成 `host:port`、中继地址 `relay://<host:port>/<rendezvous id>`，或把其中任一写法放进 `hostname(...)`。它可以写在选项之前或之后。
- `--key <key>` 是对方 Broker 上生成的一次性配对密钥，或对方配置的预置静态密钥。必须给出，且只接受双横线写法。
- `--json` 把配对结果作为一份 JSON 文档输出，而不是这两行（见下）。

带 `--json` 时，命令输出 `level`、`alias`、`fingerprint`、`shown_host`、`link_outcome`、`link_path`、`relay_address` 与 `status_detail`，名称与出现与否都和 `connect_broker` 一致，Broker 不报告级别时省略 `level`。例如经中继建立的链路：

```json
{"format":1,"level":"user","alias":"hostb","fingerprint":"cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd","link_outcome":"established","link_path":"relayed","relay_address":"relay.example:443"}
```

文档给出 `format`，以及已知时的 `level`（`user` 或 `system`）；其余成员为：

| 成员 | 类型 | 何时出现 | 含义 |
|---|---|---|---|
| `alias` | 字符串 | 总是 | 对端 Broker 的别名 |
| `fingerprint` | 字符串 | 总是 | 对端 Broker 的指纹，64 个小写十六进制数字 |
| `shown_host` | 字符串 | 地址带主机名时 | 展示给用户的主机 |
| `link_outcome` | 字符串 | 较早版本的 Broker 不报告它时除外 | `established`、`failed` 或 `not_established` |
| `link_path` | 字符串 | 链路已建立 | `direct` 或 `relayed` |
| `relay_address` | 字符串 | 经中继的链路 | 中继的 `host:port`，带端口 |
| `status_detail` | 字符串 | 有时 | 链路未建立的原因 |

`--key` 的取值不出现在标准输出与标准错误里。

本 Broker 持有的名片里，有写着某个主机名或全局可路由 IP 地址的，而在那里应答的 Broker 出示的指纹与为这个地址持有的任一张名片都对不上时，配对以 `pairing_rejected` 失败。

经中继的配对在中继处失败时，以 `relay_failed` 失败，打印为 `peers broker connect: relay_failed: <reason>`，其中 `<reason>` 以其中一种原因为开头：`relay unreachable`、`relay certificate could not be verified`、`relay rejected the API key`、`no API key for the relay named in the address`、`target not registered at the relay`、`the endpoint reached through relay <host:port> is not the Broker the address names`、`relay refused: this relay user exceeded a limit`、`relay is full` 或 `relay cannot join the connection at this time`。本 Broker 已停用该中继时，这次配对不会连接它；该行会点出该中继，说明是它拒绝了 API 密钥及原因，还是本 Broker 的登记被同一身份下的另一次登记取代，并说明改动该中继的条目（用 `peers config relay change <name>`，或改 `relays.yaml`）或重启 Broker 即可恢复使用。

需要 Broker 配置文件的写权限。链路已建立时，或较早版本的 Broker 不报告链路状态时，命令以退出码 0 结束；链路失败或尚未建立时以退出码 1 结束，标准错误不输出任何内容；这些情况配对都已完成。这一退出码 1 状态下 `--json` 文档完整写出，配对失败时标准输出不写任何内容。命令等待期间中断不会撤销已经完成的配对；`peers broker list` 显示对端是否已加入。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers broker disconnect

```
peers broker disconnect <broker> [flags]
```

解除与一个 Broker 的配对，并打印一行 `Unpaired the <level>-level Broker from <broker>.`。

- `broker` 写对端的别名（须没有别的对端同样上报该别名），或指纹的 8 位及以上十六进制数字。多个对端同样上报该别名时命令拒绝执行，报错按 `<alias> (<fingerprint>)` 列出每个候选。shell 补全只在恰好一个已配对 Broker 上报某个别名时给出该别名，并给出每个已配对 Broker 的完整指纹。

除 `-h`/`--help` 外没有选项。需要 Broker 配置文件的写权限。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers key create

```
peers key create [flags]
```

在正在运行的 Broker 上生成一次性配对密钥，并输出本 Broker 的级别、密钥、失效时间、本 Broker 的对外地址与一段可直接粘贴的连接提示词：

```text
One-time pairing key of the user-level Broker:
Key: 4F2A-9C1E-7B3D-5086
Expires: 2026-11-22T09:30:00Z
Addresses:
  workstation(203.0.113.10:17443)

To pair, paste this into a Claude Code session on the other host:
  Connect to the peers Broker at workstation(203.0.113.10:17443) using the one-time pairing key 4F2A-9C1E-7B3D-5086.
Or run this on the other host:
  peers broker connect 'workstation(203.0.113.10:17443)' --key 4F2A-9C1E-7B3D-5086
```

每个地址单独一行，缩进两格。每个地址括号前的名称是机器的系统主机名，即操作系统为本机报告的名称，字母、数字、`.`、`-`、`_` 以外的字符替换为 `-`；每个地址都相同，不是 `broker.alias`，只用于显示。Broker 有可展示的地址时，命令会先空一行，再输出与 `create_pairing_key` 返回的 `connect_prompt` 相同的一段连接提示词：一句可以粘贴到对方主机上 Claude Code 会话里的请求，以及等价的 `peers broker connect` 命令。地址不止一个时，请求句列出全部地址，并说明任选一个对方主机能连上的地址（提示词里写作 `this host`，因为这句话是站在粘贴提示词的会话那边说的）；命令用第一个地址，随后一行 `If that address is not reachable from the other host, use … instead.` 给出其余地址。地址按本 Broker 对外地址的顺序列出，直连地址在中继地址之前；例外是监听中的 Broker 没有可直接到达的直连地址时，先列中继地址，好让命令使用的地址是对方主机能连上的一个。直连地址的 IP 地址是全局可路由的，或者它是域名且不是 `localhost`、不是单标签名称、也不在 `.localhost`、`.local`、`.home.arpa` 之下时，这个直连地址可直接到达；而 `192.168.1.10` 这类私有地址、回环地址、链路本地地址、唯一本地地址，以及 `100.64.0.0/10` 内的地址都不能。命令与这一行里的地址都按 shell 规则加引号，含括号等字符时用单引号。Broker 在监听但没有可展示的地址时不输出提示词。`broker.listen` 为空，启动时没有给 `--listen`，又没有中继注册时，Broker 不监听，会拒绝请求，命令以退出码 1 结束。

- `--expires-in <duration>` 设定密钥的有效期，按 Go 的时长写法，例如 `30m`、`2h` 或 `24h`，须大于零且不超过 `24h`；不给这个选项时有效期为 `10m`。`Expires:` 和审计记录随所选有效期变化；无论有效期多长，密钥成功配对一次后，或验证失败达到 `pairing.max_failures` 次后，都会失效。其他取值，包括空值，都是用法错误，输出 `peers key create: invalid --expires-in "<value>": want a duration greater than 0 and at most 24h, such as 30m, 2h or 24h`，不会生成密钥。较早版本的 Broker 会忽略这个选项，生成有效期 10 分钟的密钥；所选有效期不是 10 分钟时，命令照常输出密钥，在标准错误写 `peers key create: the Broker runs an earlier release and ignored --expires-in, so the key expires at <time>; restart the Broker with this peers version to choose how long a key stays valid`，并以退出码 1 结束。

- `--json` 把密钥作为一份 JSON 文档输出，而不是文本（见下）。

带 `--json` 时，命令输出 `level`、`key`、`expires_at`、`shown_addresses` 与 `connect_prompt`，名称与取值都和 `create_pairing_key` 一致，而且从不输出工具结果里的 `note`。Broker 没有可展示的地址时 `shown_addresses` 为 `[]`，这时省略 `connect_prompt`。例如：

```json
{"format":1,"level":"user","key":"4F2A-9C1E-7B3D-5086","expires_at":"2026-11-22T09:30:00Z","shown_addresses":["workstation(203.0.113.10:17443)"],"connect_prompt":"To pair, paste this into a Claude Code session on the other host:\n  Connect to the peers Broker at workstation(203.0.113.10:17443) using the one-time pairing key 4F2A-9C1E-7B3D-5086.\nOr run this on the other host:\n  peers broker connect 'workstation(203.0.113.10:17443)' --key 4F2A-9C1E-7B3D-5086"}
```

文档给出 `format`，以及已知时的 `level`（`user` 或 `system`）；其余成员为：

| 成员 | 类型 | 何时出现 | 含义 |
|---|---|---|---|
| `key` | 字符串 | 总是 | 一次性配对密钥 |
| `expires_at` | 字符串 | 总是 | 失效时刻，按 RFC 3339 UTC 精确到秒 |
| `shown_addresses` | 数组 | 总是 | 展示给用户的地址，没有时为 `[]` |
| `connect_prompt` | 字符串 | 有地址可展示时 | 可直接粘贴的连接提示词 |

Broker 是较早版本、忽略了所选的 `--expires-in` 时，先写出文档，命令随后以退出码 1 结束，并在标准错误输出那行较早版本的提示，与不带 `--json` 时相同。

需要 Broker 配置文件的写权限。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## Broker 管理命令

`config` 与 `broker` 两组命令以及 `key create` 连接正在运行的 Broker，不会启动 Broker。它们按执行命令的操作系统账户选择 Broker，没有按级别指定 Broker 的命令行选项：先找本账户正在运行的用户级 Broker，再找本账户有权使用的系统级 Broker。本账户运行着自己的用户级 Broker、又要管理系统级 Broker 时，必须以 `sudo` 执行命令。与正在运行的 Broker 通信的 `service` 命令，即 `status`、`audit`、`online` 与 `offline`，同样按账户选择，规则见各自小节。选择规则与相关设置见[运行系统级 Broker]({{< relref "/docs/guides/system-broker" >}})。

本账户无权连接系统级 Broker 的 socket 时，命令在标准错误输出 `cannot reach the system Broker at <path>: permission denied`，并以退出码 1 结束；这条信息不说 Broker 是否在运行。

改变 Broker 状态的命令，即 `config set`、`config relay add`、`config relay change`、`config relay remove`、`key create`、`broker connect` 与 `broker disconnect`，以及 `service online` 与 `service offline`，会在第一行里写明所作用于的 Broker 的级别，取值为 `user` 或 `system`。较早版本的 Broker 不报告级别，这时输出行用 `the Broker` 代替 `the <level>-level Broker`，其余不变。例外是 `config relay add`、`config relay change` 与 `config relay remove`：它们要靠级别找到中继条目文件，因此 Broker 不报告级别时，命令在写入前就拒绝，输出 `the running Broker is of an earlier release and cannot report whether it adopted the change; update it with peers update and run the command again`。

Broker 按执行命令的账户判定每个命令的权限，规则与对应的工具相同。写操作留下的审计记录中，`account` 是执行命令的账户，`actor` 为空。管理员以 `sudo` 执行时，系统级 Broker 按 root 的权限判定。系统级 Broker 管理组的成员在本账户没有运行自己的用户级 Broker 时，不用 `sudo` 也能管理它；管理组见[以配置文件权限管理 Broker]({{< relref "/docs/guides/management-permissions" >}})。这些命令不经过 Claude Code 的权限确认。Broker 拒绝某个命令时，它给出的错误写到标准错误，其中包含所操作文件的路径，即配置文件或 `relays.yaml`，命令以退出码 1 结束。

这些命令的输出沿用 `peers service status` 的约定：空值写 `-`。

## peers config list

```
peers config list [flags]
```

打印正在运行的 Broker 的全部配置项，每项一行，写成 `<key> = <value>`，按 `key` 排序。

`pairing.static_key` 只打印 `set` 或 `unset`，不打印取值。时长按 Go 的形式打印，例如 `10m0s`；`get_config` 会把它缩成 `10m`。

- `--json` 把结果打印成一个 JSON 文档，不再逐行打印：`{"format":1,"entries":[...]}`，`format` 在最前，`entries` 按 `key` 排序。每项有 `key`、`type`（`string`、`bool`、`int`、`duration`、`string_list` 或 `secret`），除密钥项外还有 `value`；密钥项只有 `set`（true 或 false）而没有 `value`，密钥的值永不打印。时长用 Go 的形式（`10m0s`），空字符串列表写成 `[]`。例如：

```json
{"format":1,"entries":[{"key":"broker.alias","type":"string","value":"hostA"},{"key":"pairing.static_key","type":"secret","set":true},{"key":"probe.interval","type":"duration","value":"10m0s"}]}
```

文档的成员如下：

| 成员 | 类型 | 何时出现 | 含义 |
|---|---|---|---|
| `format` | 整数 | 总是 | 文档格式，`1` |
| `entries` | 数组 | 总是 | 配置项，按 `key` 排序 |
| `entries[].key` | 字符串 | 总是 | 配置键 |
| `entries[].type` | 字符串 | 总是 | 取值的种类 |
| `entries[].value` | 该项类型的 JSON 值 | 除密钥项外的每一项 | 取值；时长用 Go 的形式，空字符串列表写成 `[]` |
| `entries[].set` | 布尔 | 只有密钥项 | 密钥是否已设置；其值永不打印 |

需要 Broker 配置文件的读权限；用户级 Broker 下，本账户本来就具备该权限。不加 `--json` 时，文本输出、标准错误与退出码都不变。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers config get

```
peers config get <key> [flags]
```

打印指定的配置项，写成 `<key> = <value>`。只读取一个键；要打印全部，用 `peers config list`。

`pairing.static_key` 只打印 `set` 或 `unset`，不打印取值。时长按 Go 的形式打印（`10m0s`），与 `peers config list` 相同；`get_config` 会把它缩成 `10m`。未知的键会失败。shell 补全会给出配置键。

- `--json` 打印与 `peers config list` 相同的文档，只含一项。`format` 在最前，`entries` 里是该项的 `key` 与 `type`，以及 `value`，密钥项则是 `set`。例如：

```json
{"format":1,"entries":[{"key":"broker.alias","type":"string","value":"hostA"}]}
```

| 成员 | 类型 | 何时出现 | 含义 |
|---|---|---|---|
| `format` | 整数 | 总是 | 文档格式，`1` |
| `entries` | 数组 | 总是 | 所请求的那一项 |
| `entries[].key` | 字符串 | 总是 | 配置键 |
| `entries[].type` | 字符串 | 总是 | 取值的种类 |
| `entries[].value` | 该项类型的 JSON 值 | 除密钥项外的每一项 | 取值；时长用 Go 的形式，空字符串列表写成 `[]` |
| `entries[].set` | 布尔 | 只有密钥项 | 密钥是否已设置；其值永不打印 |

需要 Broker 配置文件的读权限；用户级 Broker 下，本账户本来就具备该权限。不加 `--json` 时，文本输出、标准错误与退出码都不变，未知的键仍然失败。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers config set

```
peers config set <key> <value> [flags]
```

修改一个配置项，并打印改动，写成 `Changed <key> on the <level>-level Broker: <old> -> <new>`。

- `key` 与 `value` 都必须给出。shell 补全会给出配置键。
- `pairing.static_key` 不能在这里修改，只能在配置文件里设置。
- relay 条目的任何键 `relays.<name>.<field>` 都不能在这里修改。命令会失败，并指出 `peers config relay change`、`peers config relay remove` 或 `peers config relay add` 与 `relays.yaml`；relay 条目只能用 `peers config relay` 或在 `relays.yaml` 里修改。

Broker 以 `--listen` 运行时，该选项固定了 `broker.listen`，`config set` 不能修改它；规则见[配置键]({{< relref "docs/reference/configuration" >}})。

需要 Broker 配置文件的写权限。用法错误以退出码 2 结束，其余失败，包括 Broker 拒绝的键，都以退出码 1 结束。

## peers config relay add

```
peers config relay add <name> --address <host[:port]> --key-file <path> [flags]
```

向配置文件旁的 `relays.yaml`（Broker 的中继条目文件）添加一个 relay 条目，并等待正在运行的 Broker 采纳改动。它编辑正在运行的 Broker 所报告级别的文件；没有 Broker 运行时，root 编辑系统级文件，其他账户编辑自己的用户级文件。命令与其他 `config` 命令一样选择 Broker。中继条目命令只读写 `relays.yaml`，从不读取配置文件里遗留的 `relays` 段。

- `--address <host[:port]>` 必填，省略端口即为 443；地址以规范形式保存，带端口。
- `--key-file <path>` 必填，给出文件名；`-` 表示读取标准输入。没有任何选项直接接受密钥。标准输入是终端时，命令在标准错误输出 `Relay API key: `，然后不回显地读取一行。文件必须是其他账户既不能读也不能写的普通文件；标准输入是普通文件时同样适用，并用 `chmod 600 <path>` 收紧权限。文件能被其他账户读写时，命令输出 `<path> can be read or written by other accounts; restrict it with chmod 600 <path> and run the command again`；这样的标准输入则输出 `standard input can be read or written by other accounts; restrict the file it reads with chmod 600 and run the command again`。最多读取 1 KiB，忽略首尾空白，其余内容必须是一个 relay API 密钥，即 `prk_` 加 52 个字符，否则命令失败。
- `--register` 默认为 true；`--register=false` 添加时关闭注册。
- `--trust-self-signed` 默认为 false；设置后接受 relay 的自签名证书。

命令输出 `Added relay entry <name> (<address>) to the <level>-level Broker's relay entries file <path>.`。没有 Broker 运行时，接着输出 `No Broker is running; the change applies when the Broker starts.`，以退出码 0 结束。否则最多等待 10 秒，等 Broker 报告新的中继摘要，再最多等待 60 秒，在 Broker 重试期间一直等结果。条目设置为注册时，只要状态是 `registering` 就继续等待，不论其 detail；状态为 `registered` 时输出 `The Broker adopted it; relay <name> is registered.`，状态为 `registration failed` 这类 Broker 不会自行重试的状态时输出 `The Broker adopted it; relay <name> is <state>: <detail>.`。条目为 registration off 时，等到中继报告该条目的中继用户或者 Broker 停止使用该中继，然后输出 `The Broker adopted it; relay <name> is registration off and the relay accepted its key.`；Broker 停止使用该中继时改为输出 `The Broker adopted it; relay <name> is registration off: <detail>.`。命令第一次看到某次尝试失败而继续等待时，在标准错误输出一行：条目设置为注册的输出 `An attempt to register at relay <name> failed: <detail>; waiting for the next attempt.`，其 detail 给出下次尝试的时间；条目为 registration off 的输出 `An attempt to confirm the key at relay <name> failed; waiting for the next attempt at <time>.`。Broker 没有及时采纳时，输出 `the running Broker has not adopted the change within 10 seconds; its run log gives the reason`。60 秒内没有结果，或者 Broker 的下次尝试不在这 60 秒之内因而提前结束时，条目设置为注册的输出 `The Broker adopted it; relay <name> is registering: <detail>; the Broker keeps trying, and peers service status shows the outcome.`，没有 detail 时输出 `relay <name> is still registering; the Broker keeps trying, and peers service status shows the outcome`；条目为 registration off 的输出 `relay <name> has not yet confirmed its key; the Broker keeps trying, and peers service status shows the outcome`。等待期间收到 `SIGINT` 或 `SIGTERM` 时，命令在一秒内停止等待，在标准错误输出 `peers config relay add: interrupted while waiting for the Broker; the change stays in the file, and peers service status shows the outcome`。正在运行的 Broker 报告了配置摘要却没有中继摘要时，说明它是中继条目文件出现之前的版本：改动留在文件里，命令输出 `the running Broker is of an earlier release and cannot report whether it adopted the change; update it with peers update and run the command again`，以退出码 1 结束。命令不向 relay 发出请求。

需要 `relays.yaml` 的写权限，并保留文件的所有者、组与权限位：执行者既不是 root 也不是文件所有者时失败，指出所有者，不写任何内容。文件不存在时，命令按配置文件的属主、属组与权限创建它；没有配置文件时，以调用者为属主、权限 `0600` 创建。用法错误以退出码 2 结束。写入前的任何失败、结果失败或仍未定，以及等待期间收到中断信号，都以退出码 1 结束；条目为 registration off 时，只有中继接受了密钥才以退出码 0 结束，否则以 1 结束。改动留在文件里。

## peers config relay change

```
peers config relay change <name> [flags]
```

修改指定的 relay 条目，并像 `add` 一样等待采纳。可给出以下任意几项：

- `--address <host[:port]>` 修改地址，省略端口即为 443，以规范形式保存，带端口。
- `--key-file <path>` 修改密钥，读取规则同 `add`。
- `--register`=<bool> 修改 Broker 是否对外声明该 relay。
- `--trust-self-signed`=<bool> 修改 Broker 是否接受该 relay 的自签名证书。

没有给出的字段保持原值。四项都不给时，只有当条目仍带有已停用的 `relays.<name>.fingerprint` 字段时才接受，并删除该字段；否则作为用法错误失败，输出 `peers config relay change needs at least one of --address, --key-file, --register and --trust-self-signed`。命令输出 `Changed relay entry <name> (<address>) in the <level>-level Broker's relay entries file <path>.`，然后输出与 `add` 相同的采纳行、结果行、标准错误行与中断行，中断行中的命令为 `peers config relay change`。条目名不存在时失败，并指出 `peers config relay add <name>`；密钥文件与权限规则与 `add` 相同。用法错误以退出码 2 结束；写入前的任何失败、结果失败或仍未定，以及等待期间收到中断信号，都以退出码 1 结束；条目为 registration off 时，只有中继接受了密钥才以退出码 0 结束。

## peers config relay remove

```
peers config relay remove <name>
```

删除指定的 relay 条目，并等待 Broker 采纳改动。命令输出 `Removed relay entry <name> (<address>) from the <level>-level Broker's relay entries file <path>.`；没有 Broker 时接着输出 `No Broker is running; the change applies when the Broker starts.`，Broker 采纳后输出 `The Broker adopted it.`。不接受任何选项；条目名不存在时失败。等待期间收到 `SIGINT` 或 `SIGTERM` 时，命令在一秒内停止等待，在标准错误输出 `peers config relay remove: interrupted while waiting for the Broker; the change stays in the file, and peers service status shows the outcome`。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers config relay list

```
peers config relay list [flags]
```

按文件顺序每个条目输出一行，列为 NAME、ADDRESS、REGISTER、TRUST-SELF-SIGNED、API-KEY、STATE 与 DETAIL。REGISTER 与 TRUST-SELF-SIGNED 为 `true` 或 `false`，API-KEY 一律为 `set`。STATE 与 DETAIL 取自正在运行的 Broker 中名称和地址都相同的 relay，没有 Broker 运行或没有对应 relay 时为 `-`；DETAIL 为空时也为 `-`。表格下面每个已停用字段输出一行 `ignored: relays.<name>.fingerprint is no longer used; remove it with peers config relay change <name>`。文件里没有条目时输出 `No relay entry in <path>.`

- `--json` 打印一个 JSON 文档代替表格：`{"format":1,"level":...,"file":...,"entries":[...]}`，`format` 在最前。`level` 是读取中继条目文件的层级，`file` 是该文件的路径，即 relays.yaml，`entries` 按文件顺序列出条目。每个条目有 `name`、`address`（规范形式，带端口）、`register`、`trust_self_signed` 与 `api_key_set`，后者一律为 `true`；任何密钥都不会打印。表格为该条目打印 `ignored:` 行时，该条目还有 `obsolete_fields`，即那些行报告的键名。文件里没有条目时给出 `"entries":[]`。例如：

```json
{"format":1,"level":"user","file":"/home/user/.peers/relays.yaml","entries":[{"name":"home","address":"relay.example.net:17444","register":true,"trust_self_signed":false,"api_key_set":true,"obsolete_fields":["relays.home.fingerprint"]}]}
```

| 成员 | 类型 | 何时出现 | 含义 |
|---|---|---|---|
| `format` | 整数 | 总是 | 文档格式，`1` |
| `level` | 字符串 | 总是 | `user` 或 `system`，即读取文件的层级 |
| `file` | 字符串 | 总是 | relays.yaml 的路径，即存放条目的文件 |
| `entries` | 数组 | 总是 | 按文件顺序的条目；文件没有条目时为空 |
| `entries[].name` | 字符串 | 总是 | 条目名称 |
| `entries[].address` | 字符串 | 总是 | 中继的规范 `host:port` |
| `entries[].register` | 布尔 | 总是 | 本 Broker 是否通告该中继 |
| `entries[].trust_self_signed` | 布尔 | 总是 | Broker 是否接受该中继的自签名证书 |
| `entries[].api_key_set` | 布尔 | 总是 | 条目是否有 API 密钥；一律为 `true`，密钥不会打印 |
| `entries[].obsolete_fields` | 字符串数组 | 表格为其打印 `ignored:` 行的条目 | 那些行报告的键名 |

需要 `relays.yaml` 的读权限。不带 `--json` 时文本输出、标准错误与退出码完全相同。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers service run

```
peers service run [flags]
```

在前台运行 Broker；带 `--relay` 时运行执行者所在级别的中继（relay）服务，直到收到 `SIGINT` 或 `SIGTERM`。服务定义以这种方式启动 Broker 或中继。

- 命令运行执行者所在级别的 Broker：root 运行系统级，其他账户运行自己的用户级。没有选项选择级别。
- `--listen <address>` 只对本次运行覆盖 `broker.listen`。它只适用于 Broker；与 `--relay` 同用是用法错误。地址写法与配置键相同，例如 `:17443` 或 `127.0.0.1:17443`。空值作为用法错误拒绝；要停止监听，把配置文件里的 `broker.listen` 设为空值。
- `--allow-degraded` 让 Broker 在某些启动失败后继续运行，而不是退出。它只适用于 Broker；与 `--relay` 同用是用法错误。监听地址无法绑定，包括被低端口规则拒绝时，它进入仅本机降级，继续服务本机会话；数据目录或审计日志不可用时，它进入仅诊断降级。两种情况下它都在本机 socket 上应答并报告故障。不带该参数时，任何启动失败都在标准错误写明原因并退出，其中监听地址不可用以退出码 4 结束。配置错误、`broker.local_socket_group` 指向不存在的组，以及取得账户锁之前的失败，带不带该参数都会退出。服务定义总会带上该参数，前台运行不带。仅本机降级时，地址变为可用或改动 `broker.listen` 后会自动开始监听。仅诊断降级时，配置文件变化时重试，并每分钟重试一次；修好后也可以执行 `peers service restart`。两档恢复都不重启进程。
- `--relay` 在前台运行执行者所在级别的中继服务，而不是 Broker：中继账户运行系统级中继，中继配置设置了 `relay.address` 时 root 会被拒绝，并输出 `a system-level relay runs as account peers-relay; start the service with sudo peers service start --relay, or run it in the foreground with sudo -u peers-relay peers service run --relay`，其他账户运行自己的用户级中继。它的配置文件、用户与密钥文件、数据目录、锁文件和状态记录见[文件与路径]({{< relref "docs/reference/files" >}})。

不给 `--listen` 时使用配置的 `broker.listen`。用法错误以退出码 2 结束。启动失败按原因使用对应退出码：本账户已有另一个 Broker 在运行并持有账户锁时为 3，监听地址不可用时为 4，配置无效时为 5，运行时目录不可用时为 8。其余失败以退出码 1 结束。带 `--relay` 时，启动失败以退出码 1 结束并写明出错的配置项或文件，正常停止以退出码 0 结束。

## peers service install

```
peers service install [flags]
```

写入并启用服务定义，然后立即启动 Broker。它会等 Broker 应答，最多等 20 秒；超时会使安装失败，给出服务日志的位置，并附上该日志中最后一条 `startup_failed` 记录的原因。重新安装会用新的二进制替换正在运行的 Broker。安装报告的内容见[安装 peers]({{< relref "/docs/guides/install" >}}#安装输出)。

- 命令安装执行者所在级别的服务：root 安装系统级，其他账户安装用户级。没有选项选择级别。
- `--relay` 安装执行者所在级别的中继服务，而不是 Broker 服务。它按中继模块的模板生成中继配置文件与用户及密钥文件，属主为执行安装的账户，权限 `0600`；已存在的文件不改动。安装中继不提供管理组：`--admin-group` 与 `--relay` 同时给出属于用法错误，以退出码 2 结束，并输出 `--admin-group applies only to the system-level Broker service, not to the relay service`。
- 用户级服务在账户登录时启动 Broker。不能以 root 运行。在 macOS 上只能在图形登录会话里运行。`~/.peers/config.yaml` 不存在时，生成这个文件，属主为执行安装的账户，权限 `0600`；已存在的文件不改动。
- 系统级服务在开机时启动 Broker。必须以 root 运行。组 `peers` 不存在时，命令新建它；已存在时直接使用，不改动成员。`/etc/peers/config.yaml` 不存在时，生成这个文件，属主为 `root`，组为 `peers`，权限 `0660`；已存在的文件不改动。
- `--admin-group <name>` 只在系统级安装时有效；执行安装的不是 root 时给出它属于用法错误，以退出码 2 结束，并输出 `--admin-group applies only to the system-level Broker service; run the command with sudo`。它用于改用另一个组；组名只能以小写字母或下划线开头，其后只能是小写字母、数字、下划线或连字符。已有同名组且组内已有成员时，如果本次安装要新生成配置文件、`--admin-group` 又没有指定这个组、此前也没有安装记录过这个组，安装会拒绝，报错为 `peers service install: cannot use the existing group "<group>" as the administration group: its members <a, b and c> would be able to manage the system Broker; pass --admin-group <group> to accept them, or pass --admin-group with another name`，只有一个成员时写成 `member <a>`；安装不写任何文件，以退出码 1 结束。用 `--admin-group` 指定这个组，表示接受这些成员；组 id 为 0 的组一律拒绝。用 `--admin-group` 指定了组，或配置文件已存在时，安装不读成员名单；先前安装记录在 `/var/lib/peers/admin-group` 里的组不会被拒绝，但成员仍会读取并列入汇总。

安装汇总如下：

```
peers <version> Broker service installed (<level> level, starts at <login|boot>)
  binary:      <path>
  config:      <path> (generated|kept)
  admin group: <name> (created | existing | existing, members: <names> | existing, no members listed)
  run log:     <journalctl command | log file>
  audit log:   <path>
  start:       [sudo ]peers service start
  stop:        [sudo ]peers service stop
  restart:     [sudo ]peers service restart
  uninstall:   [sudo ]peers uninstall
```

`admin group:` 只在系统级服务出现，`sudo ` 只在系统级出现。

生成的文件是一份列出全部键的模板：有固定默认值的键写出取值，其余键写成注释并附示例值或空占位。安装汇总的 `config:` 一行以 `(generated)` 结尾表示本次写入，以 `(kept)` 结尾表示文件已存在；系统级安装保留已有文件时，还会输出 `To delegate administration, run: chgrp <group> <path> && chmod 0660 <path>`。执行这条命令就把已有安装的配置文件交给该组，组成员随后不用 `sudo` 就能管理 Broker；管理组见[以配置文件权限管理 Broker]({{< relref "/docs/guides/management-permissions" >}})。系统级安装的汇总还有一行 `admin group:`，给出组名和本次安装得到它的方式：

```
  admin group: peers (created)
  admin group: peers (existing, members: alice, bob)
  admin group: peers (existing, no members listed)
  admin group: peers (existing)
```

`(created)` 表示本次安装创建了这个组。`(existing, members: <a, b>)` 表示复用了已有的组并读到这些成员，`(existing, no members listed)` 表示组内没有成员。只有 `(existing)` 时，安装没有读成员名单：`--admin-group` 指定了组，或保留了已有的配置文件。`broker.listen` 使用小于 1024 的端口时，不要把文件交给这个组；规则与修复方法见[配置键]({{< relref "docs/reference/configuration" >}}#类型与约束)。

中继服务的汇总如下：

```
peers <version> relay service installed (<level> level, starts at <login|boot> | not started)
  binary:      <path>
  config:      <relay.yaml path> (generated|kept)
  users:       <relay-users.yaml path> (generated|kept)
  run log:     <journalctl command | log file>
  start:       [sudo ]peers service start --relay
  stop:        [sudo ]peers service stop --relay
  restart:     [sudo ]peers service restart --relay
  remove:      [sudo ]peers service remove --relay
  uninstall:   [sudo ]peers uninstall
```

`users:` 一行是中继的用户及密钥文件。只有中继配置文件设置了 `relay.address` 时，中继服务才会启动；没有设置时，安装照常写入并注册服务定义，但保持禁用，汇总第一行以 `not started)` 结尾，命令输出下面两行并以退出码 0 结束：

```
The relay service was not started: <config path> does not set relay.address.
Set relay.address there to the host:port Brokers use to reach this relay, then run [sudo ]peers service start --relay.
```

如果这一级别已有 Broker 正在应答，而且不是这个服务启动的，安装会失败，并提示先停掉那个 Broker。

安装写入或启用服务之前，会预检本次安装将要使用的监听地址。地址已被占用时，安装失败，不注册服务，错误中给出地址、配置文件与 `broker.listen`。对中继来说，地址是 `relay.listen`；未设置时，`self_signed` 下 `relay.address` 没写端口为 `:443`，写了端口为 `:17444`，`off` 为 `127.0.0.1:17444`；错误中给出中继配置文件与该键。在用户级，绑定不了的 1024 以下端口会让安装失败，错误说明用户级中继不能绑定这样的端口。重装时认出自己的服务，先停掉它并最多等 20 秒让它释放地址；地址被别的进程占用时，已安装的服务保持原样。安装失败时写入或启用的服务，不会在开机或登录时自动启动；如果停过原有的服务，错误给出恢复它的命令。

服务定义以 `service run` 启动 Broker，并且总会带上 `--allow-degraded`，不带级别选项。服务注册之后 Broker 进入降级运行时，安装会保留已安装并在运行的服务，在标准错误输出 `The Broker is running degraded; run [sudo ]peers service status to see why and how to fix it.`，并以退出码 3 结束；故障原因与修复方法只由 `peers service status` 打印。`peers service start` 与 `peers service restart` 遇到同样情况也以退出码 3 结束。

在 Linux 上，命令使用 systemd，执行 `systemctl daemon-reload`、`systemctl enable` 和 `systemctl restart`，用户级服务带 `--user`。在 macOS 上写入并加载 launchd 作业。系统级安装会解析可执行文件路径里的符号链接，把真实路径写进服务定义；它不检查可执行文件及其目录的属主或权限。位于临时目录下的可执行文件会被拒绝。

[文件与路径]({{< relref "docs/reference/files" >}})列出服务的文件和位置，[使用指南]({{< relref "docs/guides" >}})介绍怎样安装和运行服务。

发布包里的安装脚本就是用这个命令安装服务的。

用法错误以退出码 2 结束；降级运行以退出码 3 结束；其余失败以退出码 1 结束。

## peers service remove

```
peers service remove [flags]
```

只停止并卸载已安装的服务。二进制与 MCP 注册都保留，配置、身份与审计日志也保留；要卸载整个安装，用 [peers uninstall](#peers-uninstall)。

命令作用于执行者所在级别：root 卸载系统级服务，其他账户卸载用户级服务。没有选项选择级别。

- `--relay` 卸载执行者所在级别的中继服务，而不是 Broker 服务。

成功时，Broker 服务输出 `Removed the <level>-level Broker service (<name>).`，带 `--relay` 时输出 `Removed the <level>-level relay service (<name>).`；`<name>` 在 Linux 上是 `peers.service` 或 `peers-relay.service`，在 macOS 上是 `io.github.wangzw.peers` 或 `io.github.wangzw.peers.relay`。该级别没有该类服务时，命令输出 `No Broker service is installed at the <level> level; nothing was removed.` 或 `No relay service is installed at the <level> level; nothing was removed.` 并照常成功，所以可以重复执行；例外是 root 以外的账户，如果用户级没有该类服务而系统级有，命令以退出码 1 结束，并提示改用 `sudo peers service remove` 或 `sudo peers service remove --relay`。

用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers service start, stop and restart

```
peers service start [flags]
peers service stop [flags]
peers service restart [flags]
```

启动、停止或重启已安装的服务。

命令作用于执行者所在级别：root 选系统级服务，其他账户选用户级服务。没有选项选择级别。

- `--relay` 作用于执行者所在级别的中继服务，而不是 Broker 服务。

成功时输出 `The <level>-level Broker service has started.`、`The <level>-level Broker service has stopped.` 或 `The <level>-level Broker service has restarted.`；带 `--relay` 时把其中的 `Broker` 换成 `relay`，`<level>` 为 `user` 或 `system`。

在 Linux 上，`start` 先启用服务再启动它，所以被先前一次失败禁用的服务会重新在下次开机或登录时启动。`stop` 不禁用服务，下次登录或开机时仍会启动。该级别没有安装该类服务时，命令以退出码 1 结束，输出 `no Broker service is installed at the <level> level; install it with [sudo ]peers service install`；带 `--relay` 时输出 `no relay service is installed at the <level> level; install it with [sudo ]peers service install --relay`。只有系统级同类服务的账户则输出 `no <kind> service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers service <command>[ --relay]`。

系统级带 `--relay` 时，如果中继账户不存在，且已安装的中继服务定义以该账户运行，`start` 与 `restart` 以退出码 1 结束，输出 `cannot start the service: the relay account peers-relay does not exist; run sudo peers service install --relay to create it`，或开头相同的 `cannot restart the service:`，并且不调用服务管理器。旧版本安装的中继服务定义以 root 运行中继，仍照旧启动与重启。

`start` 与 `restart` 和安装一样等待 Broker 应答并检查是否处于降级运行。降级运行时在标准错误输出同一句话，并以退出码 3 结束；这只适用于 Broker，中继没有降级状态。原因与其他退出码见 [peers service install](#peers-service-install)。用法错误以退出码 2 结束。

## peers service status

```
peers service status [flags]
```

连接正在运行的 Broker，不会启动 Broker，描述本 Broker：一段头部，适用时的降级行与下线行，`Agents` 表、`Relays` 表，以及有更新版本时的一行更新提示。带 `--relay` 时改为描述执行者所在级别的中继服务。

头部如下：

```text
Broker service, <level> level
  version:      peers <current_version>
  alias:        <alias>
  fingerprint:  <64 lowercase hex>
  addresses:    <kind> <addr>, <kind> <addr>
```

`<level>` 由 Broker 报告，取 `user` 或 `system`；Broker 不报告级别时，第一行只写 `Broker service`。`version` 是正在运行的 Broker 报告的版本。`alias` 是本 Broker 的有效别名，`fingerprint` 是本 Broker 自己的指纹，64 位小写十六进制。`addresses` 是本 Broker 的对外地址列表，按原有顺序，每一项写成 `kind addr`，项与项之间用 `, ` 连接；列表为空时写 `-`。

降级行只在降级运行时出现，下线行只在本 Broker 下线且不处于仅诊断降级时出现。降级运行时输出 `Broker: degraded (local only): <reason>` 或 `Broker: degraded (diagnostics only): <reason>`，再输出 `Fix: <fix>`。本 Broker 下线时输出 `Broker: offline; messages from other hosts are refused. Run peers service online to accept them.`。

空一行之后是 Agents 一节：`Agents (<n>):` 与一张表，列为 `ADDRESS`、`ACCOUNT`、`STATUS`、`TOPICS` 与 `PREVIOUS NAME`；没有 Agent 时写 `Agents: none`。Broker 列出全部已登记的 Agent；没有配置文件读权限时，只列出调用方自己的 Agent。

空一行之后是 Relays 一节：`Relays (<n>):` 与一张表，列为 `NAME`、`ADDRESS`、`STATE`、`USER`、`CONNECTIONS`、`SENT` 与 `DETAIL`；没有中继时写 `Relays: none`。这一节按配置顺序列出每个已配置的中继：`NAME` 是条目名，`ADDRESS` 是中继的 `host:port`，`STATE` 是其状态，写作 `registered`、`registering`、`registration failed` 或 `registration off`，`USER` 是该条目密钥所属的中继用户，`CONNECTIONS` 是该中继用户已用的中继连接数与其上限之比，写作 `3/32`，`SENT` 是该中继用户经该中继发出的字节数，低于 1 KiB 时写作 `<n> B`，否则用二进制单位、保留一位小数，例如 `1.2 GiB`，`DETAIL` 是最近一次失败的原因，没有时写 `-`。`USER`、`CONNECTIONS` 与 `SENT` 都是中继最近一次报告的值，Broker 至少每 5 分钟向中继询问一次，中继尚未答复时写 `-`。表格下方，为每个经 HTTP 代理到达的中继各写一行：`relay <name>: reached through proxy <host:port>`，写出代理地址，绝不写其凭据。接着、任何 `ignored:` 行之前，为最近一小时内拒绝过发往本 Broker 拨号的中继各写一行：`relay <name>: a dial to this Broker was refused at <time> because this relay user is at its <limit> limit`，`<time>` 按 RFC 3339 UTC 写出。表里不出现任何中继 API 密钥。凡是有权使用本 Broker 的账户，都能看到头部、状态行、中继与更新提示。

有更新的正式发布版本时，空一行后再输出一行：

```text
Update: <latest> available (running <current_version>); run [sudo ]peers update
```

`<latest>` 是最新版本，`<current_version>` 是正在运行的 Broker 报告的版本；只有级别为 `system` 时才出现 `sudo `。没有可用版本时不输出这一行。关闭 `update.check` 后它立即消失：Broker 不再检查，也不再报告可用版本。两个更新相关的键见[配置键]({{< relref "docs/reference/configuration" >}})。
- `--relay` 改为显示执行者所在级别的中继服务，而不是 Broker。它读取服务管理器与中继的状态记录，完全不连接 Broker。
- `--json` 把结果写成一份 JSON 文档，取代这里描述的文字行，遵循上面该标志条目给出的规则。退出码与不带该选项的运行相同；不写出文档的失败仍像原来那样在标准错误写它的那一行。

  Broker 应答时，文档如下：

  ```json
  {"format":1,"service":"broker","level":"user","state":"running","version":"{{< release >}}","alias":"host-a","fingerprint":"000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f","advertised_addresses":[{"kind":"direct","addr":"host-a.example:17443"}],"offline":false,"agents":[],"relays":[],"obsolete_keys":[],"available_version":"0.11.0"}
  ```

  | 成员 | 类型 | 出现时机 | 含义 |
  |---|---|---|---|
  | `format` | 整数 | 总是 | 1。 |
  | `service` | 字符串 | 总是 | `broker`。 |
  | `level` | 字符串 | Broker 给出级别时 | `user` 或 `system`。 |
  | `state` | 字符串 | 总是 | Broker 应答时为 `running`；否则为 `not_running`、`not_installed` 或 `no_permission`。 |
  | `version` | 字符串 | Broker 应答时 | Broker 报告的版本。 |
  | `alias` | 字符串 | Broker 应答时 | 本 Broker 的有效别名。 |
  | `fingerprint` | 字符串 | Broker 应答且有时 | 本 Broker 的指纹，64 位小写十六进制。 |
  | `advertised_addresses` | `{kind, addr}` 数组 | Broker 应答时 | 本 Broker 的地址，按原有顺序；没有时写 `[]`。 |
  | `offline` | 布尔值 | Broker 应答且不处于仅诊断降级时 | 是否拒绝来自其他主机的消息。 |
  | `degraded` | `{level, reason, fix}` | 只在降级运行时 | `level` 为 `local_only` 或 `diagnostics_only`。 |
  | `agents` | `{address, account, status, topics, previous_name}` 数组 | Broker 应答且不处于仅诊断降级时 | Agent 列表，按地址排序；`topics` 已排序，没有时写 `[]`；Broker 不报告 `status` 时略去该成员，`previous_name` 只在 Agent 有时出现。 |
  | `relays` | `{name, address, state, detail, proxy, user, connections, connection_limit, bytes_sent, notice}` 数组 | Broker 应答且不处于仅诊断降级时 | 已配置的中继，按配置顺序；`address` 保留端口。`proxy` 是到达该中继所经 HTTP 代理的 `host:port`，只在环境选定代理时出现。`user`、`connections`、`connection_limit` 与 `bytes_sent` 在中继答复之后才出现。 |
  | `obsolete_keys` | 字符串数组 | 始终 | 被忽略的键，Broker 没有忽略任何键时写 `[]`。 |
  | `available_version` | 字符串 | 只在已知有更新的发布版本时 | 最新版本。 |

  `state` 取表格给出的那个小写词，中继与 Agent 的状态取 `STATE` 与 `STATUS` 列的小写词，保留其中的空格。命令不认识的枚举值写成它的十进制字符串。字符串是 Broker 提供的原文，不用文字行的转义形式；控制字符和 Unicode 格式字符写成 JSON 转义。仅诊断降级时，文档只写 `format`、`service`、它给出的 `level`、`state`、`version`、`alias`、有指纹时的 `fingerprint`、`advertised_addresses` 与 `degraded`，并以退出码 1 结束。

  没有正在应答的 Broker 时，命令写出下列文档之一，不向标准错误写任何内容，并以退出码 1 结束：

  ```json
  {"format":1,"service":"broker","level":"user","state":"not_running"}
  {"format":1,"service":"broker","level":"system","state":"not_installed"}
  {"format":1,"service":"broker","level":"system","state":"no_permission"}
  ```

  `level` 取 `user` 或 `system`：`not_running` 取装有 Broker 服务的级别，`not_installed` 取调用方自己的级别，`no_permission` 取本账户无权访问的 socket 的级别。

  不带 `--json` 时，输出就是这里描述的文字，逐字节不变。

命令与账户选择器选中的 Broker 通信，没有按级别选择的选项：先找本账户正在运行的用户级 Broker，再找本账户有权使用的系统级 Broker。只有本账户有用户级 Broker 在运行且命令需要作用于系统级 Broker 时，才需要 `sudo`。

仅诊断降级运行时，命令只输出头部（别名取自回复，指纹与地址为空时写 `-`）、降级行与 `Fix:` 行，并以退出码 1 结束。

找不到正在运行的 Broker 时，命令把已安装 Broker 服务的状态写到标准输出，不向标准错误写任何内容，并以退出码 1 结束：

- root 以外的账户，且用户级装有 Broker 服务：

  ```text
  Broker service, user level
    state:        installed, not running; start it with peers service start
  ```

- 否则系统级装有 Broker 服务时：

  ```text
  Broker service, system level
    state:        installed, not running; start it with sudo peers service start
  ```

- 两者都没有时，输出 `No Broker service is installed at the user or system level; install one with peers service install.`。root 没有用户级，输出 `No Broker service is installed at the system level; install one with peers service install.`。

本账户无权连接系统级 Broker 的 socket 时，命令把这行状态写到标准输出，不向标准错误写任何内容，并以退出码 1 结束：

```text
Broker service, system level
  state:        cannot reach the system Broker at <path>: permission denied
```

这一行给出 socket 路径和被拒绝的权限，不说 Broker 是否在运行，因为本账户无法得知。

Broker 提供的文字在终端里按转义形式打印：制表符、换行、行分隔符或段落分隔符显示为空格，其余控制字符与 Unicode 格式字符按码点显示为 `\xNN`、`\uNNNN` 或 `\UNNNNNNNN`。

Broker 应答时命令以退出码 0 结束，仅本机降级时同样如此；仅诊断降级、找不到正在运行的 Broker 以及其他任何失败以退出码 1 结束；用法错误以退出码 2 结束。

带 `--relay` 时，命令打印中继服务及其状态记录：

```
Relay service, <level> level
  state:        running (pid <pid>)
  note:         the relay has not updated its status since <RFC 3339 UTC>
  version:      peers <version>
  address:      <address>
  tls:          self_signed (self-signed certificate valid until <RFC 3339 UTC>)
  listen:       <listen address>
  data dir:     <data directory>
  started:      <RFC 3339 UTC>
  users:        <n> (<k> API keys)
  connections:  <n> (<u> unauthenticated; <e> evicted since start)
  registrations: <n>
  pending dials: <n>
  relayed connections: <n> of <max> (<t> waiting for bandwidth, <r> of them for the relay-wide limit)
  bytes forwarded: <bytes forwarded>
  memory:       <bytes per relayed connection> per relayed connection
  pending restart: <key>, <key> (take effect at the next start)

Warnings:
  <message>

Usage (<n>):
  USER   REGISTRATIONS  CONNECTIONS  SENT   QUOTA
  <user>  <n>            <n>          <bytes>  -

Update: <available> available (running <version>); run [sudo ]peers update
```

`state` 为 `running (pid <pid>)` 表示中继的状态记录描述了正在运行并对外提供服务的中继；为 `running (pid <pid>), not serving` 表示记录描述的中继因 `listen` 为空而运行、不提供任何服务；为 `running (pid <pid>); its status record cannot be read: <reason>` 表示该级别的某个路径上存在记录、但读取器拒绝了它；为 `starting` 表示服务管理器在运行中继而尚无记录描述它；为 `not running; start it with [sudo ]peers service start --relay` 表示已安装但已停止或被禁用。`bytes forwarded:` 行、`memory:` 行与 `Usage` 一节只在中继运行时出现；记录为每个中继用户给出一行 `Usage`，没有中继用户时这一节写作 `Usage: none`。

`note:` 一行只在记录的 `updated_at` 已超过 30 秒时出现，并给出该时间。`address:` 只在记录带有地址时出现，`tls:` 只在记录带有部署模式时出现：`self_signed`，记录带有有效期时附上生成证书的有效期截止时间；放在网关后面时为 `off`。`listen:` 是绑定的地址。`data dir:` 是运行中的中继所用的数据目录：`relay.data_dir` 指定的目录，或该级别的默认目录。`pending restart:` 只在 `pending_restart` 非空时出现，按记录顺序列出将在下次启动时生效的改动键，各键以 `, ` 连接。`Warnings:` 只在记录带有警告时出现，前面空一行，每条警告一行，按记录顺序排列。`Update:` 只在有可用版本时出现，前面空一行。只有对外提供服务的中继会打印 `address:`、`tls:`、`listen:` 和各计数；运行但不提供服务的中继只打印 `note:`、`version:`、`started:`、`Warnings:` 与 `Update:`；记录读不出来时不打印其余任何行。

中继提供的文字与 Broker 提供的文字按上面的规则同样转义。输出不含证书指纹，没有 `Agents` 或 `Peers` 表，也不列出任何中继用户或密钥。时间按 RFC 3339 UTC 写出。

带 `--json` 时，中继形式改为写出一个文档，替代上面的文字：标准输出上一行紧凑 JSON，第一个成员为值为 1 的 `format`，遵循上面该标志条目给出的规则：

```json
{"format":1,"service":"relay","level":"system","state":"running","pid":4242,"stale":false,"record":{"pid":4242,"version":"{{< release >}}","started_at":"2026-12-09T10:00:00Z","updated_at":"2026-12-09T10:05:00Z","listen":":17444","address":"relay.example.com:17444","tls":"self_signed","self_signed_not_after":"2027-03-03T00:00:00Z","users":2,"keys":3,"connections":5,"unauthenticated":1,"evictions":0,"registrations":4,"pending_dials":0,"relayed_connections":1,"max_relayed_connections":512,"throttled_connections":0,"relay_throttled_connections":0,"bytes_forwarded":1258291,"memory":{"per_relayed_connection":245760},"usage":[{"user":"alice","registrations":1,"relayed_connections":2,"control_connections":3,"bytes_sent":2048,"relayed_connections_opened":0,"throttled_ms":0}],"warnings":[]}}
```

| 成员 | 类型 | 出现时机 | 含义 |
|---|---|---|---|
| `format` | 整数 | 始终 | 1。 |
| `service` | 字符串 | 始终 | `relay`。 |
| `level` | 字符串 | 始终 | `user` 或 `system`，即文字所指的级别。 |
| `state` | 字符串 | 始终 | `running`、`holding`、`starting`、`record_unreadable`、`not_running` 或 `not_installed`。 |
| `pid` | 整数 | 该状态带有进程号时 | 中继的进程号：`running`、`holding`、`starting` 与 `record_unreadable`。 |
| `stale` | 布尔值 | 记录描述该中继时 | 记录是否已超过 30 秒未更新。 |
| `detail` | 字符串 | `record_unreadable` | 记录读不出来的原因。 |
| `record` | 对象 | 记录描述该中继时 | 记录中文字会显示的各字段，按[状态记录文件]({{< relref "docs/reference/files" >}})的字段名命名，另加 `warnings`、`usage` 与 `available_version`；只属于对外提供服务的中继的字段，在中继运行而不提供服务时略去，与文字一致。 |

`record.usage` 按记录顺序每个中继用户一项，成员名与状态记录文件一致；`record.warnings` 每条警告一项，给出 `code` 与 `message`。没有项目的列表写作 `[]`，值不适用的成员略去。

中继未在运行或根本没有安装时，写出下面之一，标准错误为空，以退出码 1 结束：

```json
{"format":1,"service":"relay","level":"user","state":"not_running"}
{"format":1,"service":"relay","level":"user","state":"not_installed"}
```

`record_unreadable` 文档在 `detail` 中给出原因，`holding` 文档带有 `pid` 与 `record`，两者都以退出码 1 结束；`running` 与 `starting` 以退出码 0 结束。用户级别的运行若只在系统级别找到中继，则如不带该标志时一样，标准输出为空、在标准错误上失败。不带 `--json` 时，输出即本节所述的文字，逐字节相同。

该级别没有中继服务时，命令输出 `No relay service is installed at the <level> level; install one with [sudo ]peers service install --relay.`；调用者不是 root 而系统级有一个时，改为输出控制命令的 `sudo` 提示。带 `--relay` 时，中继正在运行或正在启动时命令以退出码 0 结束；中继运行但不提供服务、记录读不出来、未在运行，或者根本没有中继服务时，以退出码 1 结束；用法错误以退出码 2 结束。

用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers service online and offline

```
peers service online [flags]
peers service offline [flags]
```

`peers service offline` 让本 Broker 拒绝其他主机发来的消息，`peers service online` 恢复接收。两个命令分别输出 `The <level>-level Broker is now offline.` 与 `The <level>-level Broker is now online.`。Broker 本来就处于所要求的状态时，命令输出 `The <level>-level Broker was already offline; nothing changed.` 或 `The <level>-level Broker was already online; nothing changed.`；无论状态是否改变，命令都发送这次改动。

命令与账户选择器选中的 Broker 通信，没有按级别选择的选项：先找本账户正在运行的用户级 Broker，再找本账户有权使用的系统级 Broker。

其他主机发往已下线 Broker 上 Agent 的消息被拒绝，错误码为 `broker_offline`，由本 Broker 报告。本机 Agent 之间照常互发，本机 Agent 也能发往其他主机，但对方的回复会被拒绝；需要双向通信时先执行 `peers service online`。链路、topic 成员关系、名录与新的配对都照常工作。对端只有在发送被拒绝时才知道本 Broker 已下线，它的 Broker 列表与链路状态都不显示这一点。

这一状态就是配置键 `broker.offline`，重启后保留。命令需要配置文件的写权限，与修改配置相同；没有写权限时以 `permission_denied` 失败，错误中包含配置文件的路径。每次变化都写入审计日志，并记录执行命令的账户。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers service audit

```
peers service audit [flags]
```

按时间顺序逐行打印正在运行的 Broker 的审计日志，然后退出。它不启动 Broker，运行期间也不跟随新事件。除当前文件外，它还读取审计文件旁保留的轮转世代，因此在某个世代被删除之前，输出跨过轮转仍然连续。

每行先是 RFC 3339 UTC 格式的事件时间，接着是事件名，然后是 `actor`、`account`、`peer`、`key`、`old`、`new`、`count`、`detail` 中非空的字段，按这个顺序排列；空字段略去。知道别名时 `peer` 写成 `<alias>(<fingerprint>)`，否则只写指纹。含空格、引号或等号的字段加引号。事件名有 `config_set`、`config_file_changed`、`pairing_key_created`、`pairing_succeeded`、`pairing_failed`、`link_up`、`link_down`、`unpaired`、`connection_rejected`、`rejected_by_peer`、`config_rejected`、`address_list_refused` 与 `card_invalid`。`update_applied`、`update_failed` 与 `local_alias_assigned` 只出现在旧版本写下的审计日志里：本版本能读出它们，但都不再写入。

命令与账户选择器选中的 Broker 通信，没有按级别选择的选项：先找本账户正在运行的用户级 Broker，再找本账户有权使用的系统级 Broker。

- `--limit <n>` 最多读取 `n` 条，取最新的那些，仍按从旧到新打印。`0` 表示全部，也是默认值。上限为 `4294967295`；不是数字或超过上限的值属于用法错误。
- `--json` 把日志打印成一个 JSON 文档，不再逐行打印：`{"format":1,"events":[...]}`，`format` 在最前，事件按从旧到新排列。每个事件有 `time`（RFC 3339 UTC）、`event`（与文本输出同名），以及 `actor`、`account`、`peer`（`alias` 与 `fingerprint`）、`key`、`old_value`、`new_value`、`count`、`detail` 中非空的成员。`old_value` 与 `new_value` 是不带键的类型化配置值，写成 `{"type":...,"value":...}`，密钥项写成 `{"type":"secret","set":true|false}`。`--limit` 的用法与不加 `--json` 时相同。文档随事件到达流式写出，不保留事件列表。例如：

```json
{"format":1,"events":[{"time":"2026-11-18T10:00:00Z","event":"config_set","actor":"root","account":"wangzw","key":"broker.alias","old_value":{"type":"string","value":"hostA"},"new_value":{"type":"string","value":"hostB"}}]}
```

| 成员 | 类型 | 何时出现 | 含义 |
|---|---|---|---|
| `format` | 整数 | 总是 | 文档格式，`1` |
| `events` | 数组 | 总是 | 事件，从旧到新；日志为空时是空数组 |
| `events[].time` | 字符串 | 总是 | 事件时间，RFC 3339 UTC |
| `events[].event` | 字符串 | 总是 | 事件名，与文本输出相同 |
| `events[].actor`、`events[].account`、`events[].key`、`events[].detail` | 字符串 | 非空时 | 与文本输出相同的字段 |
| `events[].peer` | 对象 | 知道别名或指纹时 | `alias` 与 `fingerprint`，各自为空时略去 |
| `events[].old_value`、`events[].new_value` | 对象 | 事件带该值时 | 不带键的类型化配置值；密钥项只带 `set` |
| `events[].count` | 整数 | 非零时 | 该事件合并了多少条记录 |

在第一个事件之前或空流结束时什么都不写，所以第一个事件之前失败时标准输出为空。事件之后失败会留下一个解析不了的残缺文档，然后照旧写标准错误并以退出码 1 结束。不加 `--json` 时，文本输出、标准错误与退出码都不变。

被拒绝的连接在写入前会合并。同一来源被拒绝的连接，每十分钟最多写一条，一条代表多次时带 `count` 字段；来源按一个 IPv4 地址或一个 IPv6 的 /64 划分。Broker 同时最多保留 256 个这样的合并窗口，与频繁失败的配对尝试共用；超出这个数量的来源被拒绝时并入一条记录，`detail` 为 `other sources`，`count` 表示合并的次数。两类配对失败按同样的方式合并，按来源与原因分别成组：同一来源因请求过于频繁被拒以及同一来源因链路协议版本不兼容被拒，各自单独成一条，都在十分钟内合并，每个打开的窗口都占用上面这 256 个名额。密钥无效、密钥过期、验证失败则每条失败单独写一条记录。被拒绝的对外地址列表按对端合并，无效的 Broker 名片按发布方合并，都在自第一个事件起的十分钟内合并，每个打开的窗口都占用上面这 256 个名额。某一类窗口用满后，更多来源并入该类自己的一条记录，`detail` 为 `other sources`。

读取审计日志需要 Broker 配置文件的读权限。用户级 Broker 下，本账户本来就具备该权限。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers chat

```
peers chat [command]
```

把聊天会话作为本账户 Broker 上的一个 agent 运行。聊天会话存放在账户主目录下的 `~/.peers/chat/`；agent 只在程序运行期间存在，不运行期间发给它的消息不会保留。`new` 与 `resume` 运行会话，`list`、`rename` 与 `delete` 管理已存的会话。每个子命令只作用于运行它的账户自己的会话。

聊天会话的名称与标识符都不是秘密，`resume`、`rename` 与 `delete` 都接受两者之一。标识符就是会话目录的名字。

agent 不在任何话题里的会话，会在每次运行第一次登记之后以及在某次变动让它离开所有话题之后说明这一点：交互界面显示 `In no topic: no other agent can see this session; join one with /join <topic>`，会话有默认话题时以 `join one with /join <topic>, or the default topic with /join` 结尾；行模式写一条 `no_topic` 记录，含 `default_topics` 和 `message`。

退出码：`new` 或 `resume` 因 `/quit`、`quit` 操作、输入结束、Ctrl-C、Ctrl-D、`SIGINT` 或 `SIGTERM` 结束时为 0，`list`、`rename` 或 `delete` 成功时也为 0；失败为 1，并写成 `<command path>: <text>`；用法错误为 2，例如缺少或多给参数、未知选项。

行模式已经写出第一条记录之后，写标准输出失败会以退出码 1 结束运行，不再打印任何内容；标准输出上那条不完整的记录标出运行在哪里结束。

失败文本如下：

- 名称不合规：`the name <rule>`，即合规检查最先不满足的那条规则，不回显名称。
- 一次 `new` 的 `--topic` 值不是合法话题名：`cannot create chat session "<x>": topic name <t> must be 1 to 256 bytes of UTF-8 without control characters; nothing was created`，其中 `<t>` 是第一个这样的值，按 Go 的 `%q` 加引号。
- 名称已被别的会话占用：`this account already has a chat session named "<x>"`。
- 参数匹配不到任何会话：`this account has no chat session named or identified "<x>"`。
- 会话正由另一个进程运行：`chat session "<name>" (<id>) is running in another process`。
- 聊天目录或会话目录是符号链接或不是目录：`<path> is not a directory owned by this account`。
- 目录属于别的账户：`<path> is owned by uid <uid>, not by this account`。
- 目录给了组或其他账户任何权限：`<path> must not be accessible to other accounts; fix it with chmod 700 <path>`。
- 聊天目录因其他原因打不开：`cannot open the chat directory <path>: <error>`。
- 会话文件由更新的版本写入：`chat session "<name>" (<id>) was written by a newer version of peers (format <n>)`。
- 其他存储失败：`cannot <action> chat session "<name>": <error>`。

以上失败都不改变任何东西，只有一种例外：`delete` 在会话目录改名之后删除失败时，会话已经从列表和解析中消失，下一次 `new` 或 `delete` 会清掉剩下的部分。

## peers chat new

```
peers chat new <name> [flags]
```

在当前工作目录创建名为 `<name>` 的聊天会话，并在本进程里运行它。默认话题取自创建时的工作目录，之后不再改变，即使以后在别的目录恢复该会话也一样。

- `--json` 在终端上使用行模式。不给时，只要标准输入不是终端就用行模式，否则使用交互界面。
- `--topic <name>` 在会话首次登记时加入话题 `<name>`，无论自动加入是否开启，并像用 `/join` 加入的话题那样与会话一起保存，因此恢复的会话会回到该话题。可以给多次；同一名称给两次只算一次，逗号是名称的一部分。用 `--topic` 指定的话题不是默认话题：不带话题的 `/join` 与 `/leave` 仍只作用于取自工作目录的默认话题。不是 1 到 256 字节的合法 UTF-8 或含控制字符的值会失败，文本为 `cannot create chat session "<name>": topic name "<topic>" must be 1 to 256 bytes of UTF-8 without control characters; nothing was created`。

缺少或多给参数属于用法错误。名称已被别的会话占用时失败，文本为 `this account already has a chat session named "<name>"`；名称不合规时失败，文本为 `the name <rule>`。创建被拒绝时不留下任何会话。

## peers chat resume

```
peers chat resume <name-or-id> [flags]
```

运行已有的聊天会话。参数先与本账户各会话的标识符比较，再与名称比较。在新消息到达之前，先显示已存的消息记录。

- `--json` 在终端上使用行模式，规则同 `new`。

参数匹配不到任何会话时失败，文本为 `this account has no chat session named or identified "<name-or-id>"`；会话正由另一个进程运行时失败，文本为 `chat session "<name>" (<id>) is running in another process`。等待一秒后另一个进程仍在列出该会话时，恢复失败，文本为 `cannot resume chat session "<name>": another process is still listing the session; try again`。恢复被拒绝时不注册 agent。

## peers chat list

```
peers chat list [flags]
```

打印一张表，列为 `NAME`、`ID`、`RUNNING`（`yes` 或 `no`）与 `CREATED`（UTC，RFC 3339），每个会话一行，按名称排序。不需要 Broker。持有运行锁的会话显示为 `RUNNING`。文件读不出来的会话上报到标准错误并略去，命令仍以退出码 0 结束。没有任何会话时只打印表头。

- `--json` 把结果作为一个 JSON 文档打印到标准输出，替代表格。

文档是一行上的一个对象：

```json
{"format":1,"sessions":[{"name":"alice","id":"0f3c1a2b9d8e","running":true,"created_at":"2026-12-09T08:07:06Z"}]}
```

| 字段 | 类型 | 何时出现 | 含义 |
|---|---|---|---|
| `format` | 数字 | 总是 | 文档格式，值为 `1`。 |
| `sessions` | 数组 | 总是 | 每个列出的会话一项，按名称排序；会话为空时是 `[]`。 |
| `name` | 字符串 | 每个会话 | 会话的名称。 |
| `id` | 字符串 | 每个会话 | 会话的标识符。 |
| `running` | 布尔值 | 每个会话 | 是否有程序持有该会话的运行锁。 |
| `created_at` | 字符串 | 每个会话 | 创建时间，UTC，RFC 3339，精确到秒。 |

不加 `--json` 时，表格、空存储只有表头的情形、标准错误的行和退出码都不变。

## peers chat rename

```
peers chat rename <old> <new> [flags]
```

把未运行的会话从 `<old>` 改名为 `<new>`；`<old>` 是名称或标识符，解析方式与 `resume` 相同。标识符不变。不需要 Broker。

`<new>` 不合规或已被占用时的失败同 `new`；参数匹配不到任何会话、会话正在运行时的失败文本见上；改名被拒绝时会话保持原样。

## peers chat delete

```
peers chat delete <name-or-id> [flags]
```

删除未运行的会话及其消息记录，不询问。不需要 Broker。

参数匹配不到任何会话、会话正在运行时的失败文本见上；删除被拒绝时会话保持原样。
## peers relay

```
peers relay [flags]
peers relay [command]
```

管理本主机中继的用户与密钥文件中的中继用户和中继 API 密钥。每个命令只编辑一个级别的文件，不与任何进程通信：root 与中继账户作用于系统级文件 `/etc/peers/relay-users.yaml`，其中只有 root 能改它；其他账户作用于自己的用户级文件 `~/.peers/relay-users.yaml`。没有命令接受级别选项；以 root 运行时不读取主目录。命令出现在 `peers --help` 的 `Relay:` 分组中。正在运行的中继通过监视文件获知改动。每个修改命令都会说明它作用于哪个级别、改了哪个文件。`peers relay key issue`、`peers relay key revoke`、`peers relay user disable`、`peers relay user enable`、`peers relay user remove` 与 `peers relay user add --issue-key` 还会等到同一级别正在运行的中继采用该改动之后才返回，因此命令返回时改动已经生效；中继在 10 秒内没有确认时，命令以退出码 1 结束。

命令有 `user add`、`user list`、`user disable`、`user enable`、`user remove`、`key issue`、`key list` 与 `key revoke`。其中没有任何命令启动、停止或监督中继，这些由 `peers service … --relay` 负责。

用户与密钥文件不存在时失败，输出 `no <level>-level relay is installed for this account: <path> does not exist; install one with peers service install --relay`，系统级的命令在 `peers` 前带 `sudo`。列表命令读不了文件时输出 `cannot read <path>: permission denied`；修改命令写不了文件时输出 `cannot change <path>: permission denied`，且文件保持不变。修改命令发现文件是符号链接时输出 `cannot change <path>: the file is a symbolic link to <target>; peers relay replaces only a regular file`。替换时保不住文件的属主、属组或模式时输出 `cannot change <path>: cannot give the new file the owner <owner>, group <group> and mode <mode> of the file it replaces: <cause>`；创建不了临时文件时输出 `cannot change <path>: cannot create a file in <directory>: <cause>`；另一个写者连续三次替换了文件时输出 `cannot change <path>: another writer kept replacing it; try again`。修改命令用新文件替换旧文件，新文件保留属主、属组与模式，不携带 ACL。其余失败各自打印自己的错误文本：未知用户或密钥 id、名称已存在，或者名称、备注不符合用户与密钥文件的规则。

退出码：成功为 0，包括什么也没改的 `disable` 与 `enable`；任何失败为 1；用法错误为 2。

## peers relay user add

```
peers relay user add <user> [flags]
```

创建启用的中继用户，不带任何中继 API 密钥，并输出 `Created relay user <user> in the <level>-level relay's users file <path>.` 不带 `--issue-key` 时不等中继采用。

带 `--issue-key` 时还为这个新用户签发一个密钥：在上面的行之后输出 `peers relay key issue` 的各行（带或不带 `--key-file`）：首行、密钥或 `Wrote …` 一行、说明 Broker 怎样连到本中继的提示，最后是采用行。不带 `--issue-key` 时使用 `--key-note` 或 `--key-file` 是用法错误：`--key-note applies only with --issue-key` 或 `--key-file applies only with --issue-key`。

- `--note <text>` 为用户记录一条备注，由 `peers relay user list` 显示。
- `--issue-key` 在同一步中为新用户签发一个中继 API 密钥。
- `--key-note <text>` 为签发的密钥记录一条备注；仅与 `--issue-key` 一起使用。
- `--key-file <path>` 把签发的密钥写入一个新文件而不是显示它；仅与 `--issue-key` 一起使用。

用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers relay user list

```
peers relay user list [flags]
```

先输出一行，说明用户与密钥文件的位置以及用量各列的来源，然后输出表格，列为 `NAME`、`STATE`（`enabled` 或 `disabled`）、`KEYS`（未撤销的中继 API 密钥数量）、`REGISTRATIONS`（该中继用户持有的中继注册数）、`CONNECTIONS`（它打开着的中继连接数）、`SENT`（它已发出的载荷字节数，用二进制单位）、`QUOTA` 与 `NOTE`，按名称排序；这一版还不能设置流量配额，所以 `QUOTA` 为 `-`。备注为空时写 `-`。没有任何用户时，在首行之后输出 `Relay users: none`。

中继运行时，首行为 `Relay users in the <level>-level relay's users file <path>:`，`REGISTRATIONS`、`CONNECTIONS` 与 `SENT` 取自它的状态记录；记录里没有列出的用户，这三列都写 `-`。中继没在运行时，`REGISTRATIONS` 与 `CONNECTIONS` 为 `-`，`SENT` 取自已保存的用量，已保存的用量里没有该用户或尚未保存过用量时写 `0 B`；此时首行是 `Relay users in the <level>-level relay's users file <path> (the relay is not running; usage as saved at <saved_at>):`、`Relay users in the <level>-level relay's users file <path> (the relay is not running; no usage saved yet):` 与 `Relay users in the <level>-level relay's users file <path> (usage not shown: <reason>):` 三者之一。状态记录、用量文件或配置文件读不出来，或者 `relay.data_dir` 的值无效时，用量各列都写 `-`，这不算命令失败。

带 `--json` 时，命令改为输出一行 JSON 文档，不再输出表格，最前面的成员是 `"format": 1`：

```json
{"format":1,"level":"system","users_file":"/etc/peers/relay-users.yaml","usage":{"source":"running"},"users":[{"name":"alice","state":"enabled","keys":2,"note":"home lab","registrations":2,"relayed_connections":1,"bytes_sent":4096}]}
```

文档的成员如下：

| 成员 | 类型 | 何时出现 | 含义 |
| --- | --- | --- | --- |
| `format` | 数字 | 总是 | 文档格式，值为 `1`；读取方只依赖自己认识的成员。 |
| `level` | 字符串 | 总是 | `user` 或 `system`，即读取的是哪一级的用户与密钥文件。 |
| `users_file` | 字符串 | 总是 | 用户与密钥文件的路径。 |
| `usage.source` | 字符串 | 总是 | 用量数值的来源：`running`、`saved`、`none_saved` 或 `unavailable`。 |
| `usage.saved_at` | 字符串 | `usage.source` 为 `saved` | 用量的保存时间，RFC 3339 UTC，精确到秒。 |
| `usage.reason` | 字符串 | `usage.source` 为 `unavailable` | 用量没有显示的原因。 |
| `users` | 数组 | 总是 | 每个中继用户一个对象，按名称排序；没有用户时为 `[]`。 |
| `users[].name` | 字符串 | 总是 | 中继用户的名称。 |
| `users[].state` | 字符串 | 总是 | `enabled` 或 `disabled`。 |
| `users[].keys` | 数字 | 总是 | 该用户未撤销的中继 API 密钥数量。 |
| `users[].note` | 字符串 | 总是 | 用户的备注，为空时为 `""`。 |
| `users[].registrations` | 数字 | 见下文 | 该用户持有的中继注册数。 |
| `users[].relayed_connections` | 数字 | 见下文 | 该用户打开着的中继连接数。 |
| `users[].bytes_sent` | 数字 | 见下文 | 该用户已发出的载荷字节数。 |

用量来源给不出的数值会被省略，绝不写成 `0`。中继运行时，这三个数值都取自它的状态记录，记录里没有列出的用户一个都没有。中继没在运行时，`registrations` 与 `relayed_connections` 省略，`bytes_sent` 取已保存的值；已保存的用量里没有该用户或尚未保存过用量时，该值为 `0`。用量不可用时，这三个都不出现。

- `--json` 把结果作为一行 JSON 文档输出，不再输出表格。

除 `-h`/`--help` 与 `--json` 外没有选项。需要用户与密钥文件的读权限。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers relay user disable

```
peers relay user disable <user> [flags]
```

把中继用户的 `disabled` 置位，并输出 `Disabled relay user <user> in the <level>-level relay's users file <path>.` 随后输出 `The running <level>-level relay (pid <pid>) has adopted the change; the keys of relay user <user> are refused now.` 或 `No <level>-level relay is running; the change takes effect when the relay starts.` 中继在 10 秒内没有确认改动时，命令以退出码 1 结束，输出 `cannot confirm that the running <level>-level relay (pid <pid>) adopted the disabling of relay user <user>: <reason>; Brokers using the user's keys may keep working until the relay adopts the file`。用户已经禁用时不做改动，输出 `Relay user <user> is already disabled; the <level>-level relay's users file <path> was not changed.` 两种情况都以退出码 0 结束；什么也没改时不等采纳。

除 `-h`/`--help` 外没有选项。需要用户与密钥文件的写权限。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers relay user enable

```
peers relay user enable <user> [flags]
```

清除中继用户的 `disabled` 标志，并输出 `Enabled relay user <user> in the <level>-level relay's users file <path>.` 随后输出 `The running <level>-level relay (pid <pid>) has adopted the change; the active keys of relay user <user> are accepted now.` 或 `No <level>-level relay is running; the change takes effect when the relay starts.` 中继在 10 秒内没有确认改动时，命令以退出码 1 结束，输出 `cannot confirm that the running <level>-level relay (pid <pid>) adopted the enabling of relay user <user>: <reason>; the user's keys stay refused until the relay adopts the file`。用户已经启用时不做改动，输出 `Relay user <user> is already enabled; the <level>-level relay's users file <path> was not changed.` 两种情况都以退出码 0 结束；什么也没改时不等采纳。

除 `-h`/`--help` 外没有选项。需要用户与密钥文件的写权限。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers relay user remove

```
peers relay user remove <user> [flags]
```

删除中继用户及其全部中继 API 密钥，并输出 `Removed relay user <user> from the <level>-level relay's users file <path>.` 该用户只有一个密钥时，句子为 `Removed relay user <user> and its relay API key from …`；多于一个时，句子为 `Removed relay user <user> and its <n> relay API keys from …`。随后输出 `The running <level>-level relay (pid <pid>) has adopted the change; the keys of relay user <user> are refused now.` 或 `No <level>-level relay is running; the change takes effect when the relay starts.` 中继在 10 秒内没有确认改动时，命令以退出码 1 结束，输出 `cannot confirm that the running <level>-level relay (pid <pid>) adopted the removal of relay user <user>: <reason>; Brokers using the user's keys may keep working until the relay adopts the file`。

除 `-h`/`--help` 外没有选项。需要用户与密钥文件的写权限。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers relay key issue

```
peers relay key issue <user> [flags]
```

为中继用户生成一个中继 API 密钥，把它的哈希存入用户与密钥文件，并等到同一级别正在运行的中继采用它。成功时输出密钥、一段说明 Broker 怎样用它连到本中继的提示，以及采用行：

```text
Issued relay API key <id> to relay user <user> in the <level>-level relay's users file <path>.
prk_…
This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:
  peers config relay add <name> --address <address> --key-file - --trust-self-signed
and paste the key when it asks.
The relay's certificate is self-signed; --trust-self-signed accepts it.
The running <level>-level relay (pid <pid>) has adopted the key; it is in effect now.
```

采用行是以下四种之一：

- `The running <level>-level relay (pid <pid>) has adopted the key; it is in effect now.`，用于已启用的中继用户。
- `The running <level>-level relay (pid <pid>) has adopted the key; it takes effect when relay user <user> is enabled.`，用于已禁用的中继用户。
- `No <level>-level relay is running; the key takes effect when the relay starts.`，用于已启用的中继用户且没有正在运行的中继。
- `No <level>-level relay is running; the key takes effect when the relay starts and relay user <user> is enabled.`，用于已禁用的中继用户且没有正在运行的中继。

提示取自同一级别的中继配置文件 `/etc/peers/relay.yaml` 或 `~/.peers/relay.yaml`，在输出密钥之后读取；读取失败不会让命令失败。命令行里的 `<address>` 是规范形式的 `relay.address`，带端口；`<name>` 是其中主机的第一个标签，主机是 IP 地址或这个标签不是合法的中继条目名时取 `relay`；`<address>` 和密钥文件的 `<path>` 含有 shell 会特殊处理的字符时加单引号，IPv6 地址的方括号就是这样的字符。提示是以下几种形式之一：

- `relay.tls` 为默认值 `self_signed` 时，命令行以 ` --trust-self-signed` 结尾，提示之后还有一行 `The relay's certificate is self-signed; --trust-self-signed accepts it.`
- `relay.tls` 为 `off` 时，命令行到 `--key-file -` 为止，没有上面那一行。
- 文件没有设置 `relay.address` 时不输出命令，提示只有一行 `This key is not shown again. This relay has no relay.address yet and serves nothing; set relay.address in <config path> and restart it, then run peers config relay add on the Broker's host.`
- 文件读不了、解析不了，或者其中的 `relay.address` 或 `relay.tls` 取值不合法时，提示只有一行 `This key is not shown again. Cannot read <config path>: <cause>; run peers config relay add on the Broker's host with the relay.address and relay.tls of that file.`

等待在中继的状态记录报告已采用该文件时结束，最长 10 秒。未在时限内确认采用、命令被中断，或者读不了状态记录时，采用行之前的行仍会输出（首行、密钥或 `Wrote …` 一行，以及提示），命令以退出码 1 结束，输出 `cannot confirm that the running <level>-level relay (pid <pid>) adopted relay API key <id>: <reason>; a Broker that presents the key before the relay adopts it stops using the relay until its configuration changes or it restarts`；没有读到任何记录时省略 `(pid <pid>)`。

不带 `--key-file` 时密钥单独占第二行；只有不带 `--key-file` 的 `peers relay key issue` 与不带 `--key-file` 的 `peers relay user add --issue-key` 会输出密钥。给已禁用的用户签发密钥是允许的。

带 `--key-file <path>` 时密钥改写入一个新文件：输出首行，然后 `Wrote relay API key <id> to <path>.`，再输出提示和采用行，不出现密钥。这时提示以 `To connect a Broker that speaks relay protocol version 2, run on its host:` 开头，命令行以 `--key-file <path>` 结尾，自签名中继在其后再加 ` --trust-self-signed`，下一行是 `after copying <path> to that host with mode 0600.`，单行形式不带开头的 `This key is not shown again. `。文件以模式 0600 创建，属主是运行命令的账户。文件已存在时命令失败，输出 `cannot write the relay API key to <path>: the file exists; no key was issued`；创建或写入时的其他失败输出 `cannot write the relay API key to <path>: <cause>; no key was issued`，并且不签发密钥。用户文件没有被改动时，替换失败会删除密钥文件。用户文件已经改动、只是目录没能同步时，密钥保留：带 `--key-file` 时文件保留，不带时照常输出密钥，两种情况下其后都照常输出提示；命令先报告密钥的 id，然后以退出码 1 失败，输出 `<path> was changed, but its directory <directory> could not be synced: <cause>`。

- `--note <text>` 为密钥记录一条备注，由 `peers relay key list` 显示。
- `--key-file <path>` 把密钥写入一个模式为 0600 的新文件而不是显示它。

用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers relay key list

```
peers relay key list [<user>] [flags]
```

先输出一行 `Relay API keys in the <level>-level relay's users file <path>:`，带用户时改为 `Relay API keys of relay user <user> in the <level>-level relay's users file <path>:`，然后输出表格，列为 `ID`、`USER`、`STATE`、`NOTE` 与 `CREATED`，依次按用户、创建时间、id 排序。`STATE` 为 `active` 或 `revoked <RFC 3339 UTC>`；已撤销的密钥仍会列出。`CREATED` 是签发时间，按秒取整的 RFC 3339 UTC；备注为空或创建时间缺失时写 `-`。没有任何密钥时，在首行之后输出 `Relay API keys: none`。

给出用户时只列出该用户的密钥，文件中没有这个用户则失败。表格中不出现密钥，也不出现哈希。

带 `--json` 时，命令改为输出一行 JSON 文档，不再输出表格，最前面的成员是 `"format": 1`：

```json
{"format":1,"level":"system","users_file":"/etc/peers/relay-users.yaml","user":"alice","keys":[{"id":"a1","user":"alice","state":"active","note":"laptop","created_at":"2026-12-03T10:00:00Z"},{"id":"b1","user":"alice","state":"revoked","revoked_at":"2026-12-05T09:00:00Z","note":""}]}
```

文档的成员如下：

| 成员 | 类型 | 何时出现 | 含义 |
| --- | --- | --- | --- |
| `format` | 数字 | 总是 | 文档格式，值为 `1`；读取方只依赖自己认识的成员。 |
| `level` | 字符串 | 总是 | `user` 或 `system`，即读取的是哪一级的用户与密钥文件。 |
| `users_file` | 字符串 | 总是 | 用户与密钥文件的路径。 |
| `user` | 字符串 | 给出用户时 | 列出密钥的那个中继用户。 |
| `keys` | 数组 | 总是 | 每个中继 API 密钥一个对象，顺序与表格一致；没有密钥时为 `[]`。 |
| `keys[].id` | 字符串 | 总是 | 密钥的 id。 |
| `keys[].user` | 字符串 | 总是 | 密钥所属的中继用户。 |
| `keys[].state` | 字符串 | 总是 | `active` 或 `revoked`。 |
| `keys[].revoked_at` | 字符串 | `state` 为 `revoked` | 密钥的撤销时间，RFC 3339 UTC，精确到秒。 |
| `keys[].note` | 字符串 | 总是 | 密钥的备注，为空时为 `""`。 |
| `keys[].created_at` | 字符串 | 已知时 | 密钥的签发时间，RFC 3339 UTC，精确到秒；文件没有记录时省略。 |

文档只给出密钥 id 与状态：既不出现中继 API 密钥，也不出现它的哈希。

- `--json` 把结果作为一行 JSON 文档输出，不再输出表格。

除 `-h`/`--help` 与 `--json` 外没有选项。需要用户与密钥文件的读权限。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers relay key revoke

```
peers relay key revoke <key id> [flags]
```

把一个中继 API 密钥标记为已撤销；该密钥仍会由 `peers relay key list` 列出并带上状态，中继会拒绝它。命令输出 `Revoked relay API key <id> of relay user <user> in the <level>-level relay's users file <path>.`，随后输出 `The running <level>-level relay (pid <pid>) has adopted the revocation; the key is refused now.` 或 `No <level>-level relay is running; the change takes effect when the relay starts.` 中继在 10 秒内没有确认改动时，命令以退出码 1 结束，输出 `cannot confirm that the running <level>-level relay (pid <pid>) adopted the revocation of relay API key <id>: <reason>; Brokers using the key may keep working until the relay adopts the file`。密钥已经撤销时输出 `Relay API key <id> of relay user <user> is already revoked; the <level>-level relay's users file <path> was not changed.`，以退出码 0 结束，不等采纳。id 先转成小写再比较。参数若是中继 API 密钥的形状则会被拒绝，密钥值不会被回显。

除 `-h`/`--help` 外没有选项。需要用户与密钥文件的写权限。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers update

```
peers update [flags]
```

安装最新的正式发布版本，并更新执行命令的账户所属的级别：root 更新系统级，其他账户更新自己的用户级。命令按新格式重写该级别的服务定义，重启开始时正在运行的服务；后面的步骤失败时，把二进制与服务定义一起回滚。

命令只安装比当前版本更新的正式发布版本：草稿与预发布一律忽略，不能指定版本，也不会降级。要安装指定版本，可以给安装脚本加上 `--version`；见[用一条命令安装]({{< relref "install.md" >}}#用一条命令安装)。

- `--yes`（`-y`）跳过确认问题。不给时，命令在标准错误上问 `Update? [y/N] `，输入 `y` 或 `yes`（不区分大小写）就继续；其他回答会输出 `Update canceled; nothing was changed.`，以退出码 0 结束。标准输入不是终端时，没有 `--yes` 命令就失败，以退出码 1 结束。
- 用法错误以退出码 2 结束，其余失败以退出码 1 结束。更新成功、已是最新与取消更新以退出码 0 结束。更新后重启的 Broker 处于降级运行时，以退出码 3 结束，并输出 `The Broker is running degraded; run [sudo ]peers service status to see why and how to fix it.`

命令输出的版本都不带前导 `v`。命令只作用于一个级别，不会停止、重启或重写另一级的服务，即使那个服务启动的是同一个二进制。

步骤依次为：

1. 在任何下载之前拒绝以下情形：二进制不是正式发布版本；执行者不是 root，而二进制正是系统级服务定义启动的文件；该级别已安装的某个定义启动的是另一个二进制；目标目录不接受执行者新建文件；macOS 上当前会话无法重启正在运行的用户级服务；该级别的更新锁被占用。
2. 取得该级别的更新锁。
3. 查询最新的正式发布版本。不比当前版本新时，输出 `peers <current> is up to date`，以退出码 0 结束；该级别有正在运行的服务报告的版本比磁盘上的二进制旧时，再输出 `The <level>-level Broker service runs peers <old>; restart it with [sudo ]peers service restart.`
4. 询问确认，除非给了 `--yes`。
5. 在二进制旁保存一个硬链接，并在内存中保存该级别每个已安装定义的字节与权限模式。
6. 下载发布包与 `checksums.txt`，校验发布包，取出二进制并运行它的 `--version`。
7. 把新二进制改名覆盖目标文件。
8. 运行 `<target> internal post-update`，把该级别每个已安装的定义按新格式重写，中继服务的定义只在中继的配置设置了 `relay.address` 时重写；已停止服务的定义也会重写，服务仍旧停止。systemd 的 drop-in 保留，plist 的 `EnvironmentVariables` 带过去。这一步最长 30 秒。
9. Linux 上检查服务管理器已加载每个重写后的定义。
10. 重启开始时正在运行的每个服务，彼此之间不等待。
11. 从最后一次重启返回起最多等 60 秒，直到每个重启过的服务报出新版本。
12. 删除备份链接，输出结果。

替换之后的任何一步失败时，命令回滚二进制、定义以及它重启过的服务，见下文。

```text
peers <current> is installed at the <level> level; <latest> is available.
Release: <release page URL>
Update? [y/N] y
Installed peers <latest> at <binary path>.
Restarted the <level>-level Broker service; it runs peers <latest>.
Sessions that are already open keep the old MCP server until they are reopened; this Broker's connections recover automatically.
```

提问写到标准错误；只有发布填了地址时才出现 `Release:`。每个已安装的服务占一行，说明是重启到了新版本，还是保持停止：`The <level>-level Broker service is not running and was not started; it runs peers <latest> when next started.` 该级别没有安装任何服务时，提问之后只有二进制那一行。Broker 服务被重启时才有会话提示行。服务管理器之外启动的 Broker 在该级别的本机 socket 上应答时，随后输出 `A Broker started outside the service manager (pid <pid>) still runs peers <current>; restart it to run <latest>.`

### 中继服务

命令在更新 Broker 服务的同时更新同一级别的中继服务。当中继的配置设置了 `relay.address` 时，它按新版本的格式重写该级别的中继服务定义。它在 Broker 服务之后重启正在运行的中继服务，并等它通过状态记录报出新版本；已停止的中继服务不启动，下次启动时运行新版本。后续步骤失败时，二进制、该级别的每个服务定义与已重启的服务一起回滚，中继服务也在其中。该级别没有中继服务定义时，更新与以前完全相同。

说中继协议版本 1 的发行版的中继会保留自己的定义，重启后运行新版本，在设置 `relay.address` 之前不提供任何服务，见[从协议版本 1 升级中继]({{< relref "/docs/guides/run-relay" >}}#从协议版本-1-升级中继)。

某个已安装的服务定义启动的是另一个二进制时，命令在任何下载之前停下。中继服务对应的错误为 `the <level>-level relay service starts <path>, not <binary>; run <path> update`。

中继服务在输出中的各行是：

```text
Restarted the <level>-level relay service; it runs peers <latest>.
The <level>-level relay service is not running and was not started; it runs peers <latest> when next started.
```

已经是最新版本、而正在运行的中继服务报告的版本更旧时，命令还会输出：

```text
The <level>-level relay service runs peers <old>; restart it with [sudo ]peers service restart --relay.
```

替换之后的任何一步失败，命令都会恢复二进制与定义，重启它重启过的服务，并最多等 60 秒让它们报出旧版本。它先输出原因，再输出 `Rolled back to peers <old>: the binary and the service definitions were restored; <services> run peers <old> again.`，以退出码 1 结束。`<services>` 列出重启过的服务，可以是 `the <level>-level Broker service`、`the <level>-level relay service` 或两者用 `and` 连接，一个服务用 `runs`，多个用 `run`；重启集合为空时，这句到 `were restored.` 为止。

回滚步骤失败时，命令不重试。它输出 `Rollback failed: <reason>`，然后输出实际状态：运行二进制 `--version`（最多 5 秒）得到的 `The binary at <path> is peers <v>.`，或 `The version of the binary at <path> cannot be determined: <reason>.`；每个恢复不了的定义各一行 `The service definition at <path> could not be restored.`；重新加载失败时输出 `The service manager did not reload the restored service definitions: <error>.`；以及 `Not running: the <level>-level Broker service.`、`Not running: the <level>-level relay service.` 或 `Not running: the <level>-level Broker service, the <level>-level relay service.`（列出没在运行的重启服务），或 `Every peers service of the <level> level that was running when the update started is running.`。命令以退出码 1 结束，不输出任何成功字样。

替换之前，`SIGINT`、`SIGTERM` 与 `SIGHUP` 会停下命令，什么都不改。替换之后，其中第一个信号会在当前步骤返回后立即回滚；其后的信号，包括回滚期间的信号，一律忽略。`SIGKILL` 可能让更新停在半途；备份链接留在二进制旁边，下一次该级别运行 `peers update` 时会用 `peers update: <path> is left from an earlier peers update that did not finish; it was left in place` 报告它，并原样保留。

拒绝情形都在任何下载之前发生，且什么都不改：

| 情形 | 消息 |
|---|---|
| 运行的二进制不是正式发布版本 | `version "<v>" is not a release build; only release builds can update themselves` |
| 执行者不是 root，而二进制正是系统级定义启动的文件 | `the system-level installation is updated as root; run sudo peers update` |
| 该级别已安装的某个定义启动的是另一个二进制 | `the <level>-level Broker service starts <path>, not <binary>; run <path> update` |
| 二进制所在目录不接受执行者新建文件 | `cannot write to <dir>: <reason>; run peers update as an account that can write it` |
| macOS 上，当前会话无法重启正在运行的用户级 Broker 或中继服务 | `the user-level <kind> service cannot be restarted from this session: <reason>; run peers update in a terminal of the account's graphical login session` |
| 该级别的另一个 `peers update` 持有锁 | `another peers update of the <level> level is running` |

替换之后的失败，都会回滚：

- `the post-update step failed: <error>`，这一步写了标准错误时在后面加上 ` (stderr: <text>)`
- `the post-update step did not finish within 30 seconds`
- `the service manager did not load the rewritten definition: <error>`
- `restarting the <level>-level Broker service failed: <error>`
- `the <level>-level Broker service started peers <v>, not peers <latest>`
- `the <level>-level Broker service is not running after its restart`
- `the <level>-level Broker service did not report peers <latest> within <seconds> seconds`
- `interrupted by <SIGINT, SIGTERM or SIGHUP>`

## peers uninstall

```
peers uninstall [flags]
```

卸载一个安装：服务、服务启动的二进制、执行 `sudo` 的账户（未经 `sudo` 时为执行命令的账户）的 MCP 注册、安装脚本放置的 shell 补全文件与 man 页，以及运行时目录。

级别确定后，命令先输出 `Removing the <level>-level installation.`。卸载服务的步骤输出与 [peers service remove](#peers-service-remove) 相同的一行：`Removed the <level>-level Broker service (<name>).`，`<name>` 在 Linux 上是 `peers.service`，在 macOS 上是 `io.github.wangzw.peers`；该级别没有服务时输出 `No Broker service is installed at the <level> level; nothing was removed.`。

命令先移除该级别的中继服务，再移除 Broker 服务；每个服务输出 [peers service remove](#peers-service-remove) 对该类服务给出的已移除那一行或无需移除那一行。`--purge` 还会删除中继的配置文件、用户及密钥文件、数据目录与中继的 drop-in 目录；中继 API 密钥在新安装后不再有效。`relay.data_dir` 指定在 purge 删除路径之外的数据目录会保留，命令打印 `kept the relay data directory <dir>: relay.data_dir in <config file> names it, and --purge removes only <default data dir>`；位于这些路径之内的目录（例如系统级 `/etc/peers` 下、用户级 `~/.peers` 下的目录）会随它们一起删除。系统级下，`--purge` 还会删除 `/var/lib/peers-relay/`，Linux 上还有 `/run/peers-relay/`，macOS 上还有 `/var/log/peers-relay/`，并在中继账户和组由本次安装创建时一并删除它们，输出 `removed account peers-relay` 与 `removed group peers-relay`；安装之前就存在的账户和组会保留。不加 `--purge` 时中继的文件全部保留；`peers service remove --relay` 只移除中继服务。

- 以 root 执行时，卸载系统级安装。其他账户卸载自己的用户级安装；主机上同时有系统级安装时，命令先卸载用户级安装，结束后输出 `A system installation is still present; run: sudo peers uninstall --yes`；给过 `--purge` 时命令里也带 `--purge`。
- 主机上只有系统级安装时，命令询问 `Remove the system installation through sudo? [y/N]`。回答 `y` 时命令经 `sudo` 重新执行；给出 `--yes` 时跳过询问，直接经 `sudo` 执行。回答其他内容时输出 `Run: sudo peers uninstall --yes`，以退出码 0 结束。没有终端又没有 `--yes` 时命令失败，输出可以直接重跑的完整 `sudo peers uninstall --yes` 命令，以退出码 1 结束。给过 `--purge` 时，这两处给出的命令都带 `--purge`，即 `sudo peers uninstall --purge --yes`。
- 没有用户级安装的账户，只要数据目录存在，就可以用 `peers uninstall --purge` 删除自己的数据，主机上没有系统级安装时也可以。此时命令只删除数据，不输出 `Removing the <level>-level installation.`，也不移除任何安装。主机上还有系统级安装时，账户先删除自己的数据，命令再询问上面那个经 `sudo` 卸载的问题。不给 `--purge` 或数据目录不存在时，行为与此前相同：主机上有系统级安装就提供经 `sudo` 重新执行的途径，否则报告没有安装。
- 不给 `--purge` 时，命令询问是否删除数据，除回答 `y` 外都保留。对 root 询问 `Also remove configuration, identity, audit and service logs? [y/N]`；对其他账户询问 `Also remove configuration, identity, audit and service logs, and the chat sessions and their message records in <data directory>? [y/N]`，其中 `<data directory>` 是该账户 `~/.peers` 的绝对路径。
- 同时给出 `--purge` 与 `--yes` 时，命令不询问就删除数据。只给 `--purge` 时不询问 root；对其他账户，命令在读取或删除任何内容之前询问 `Remove <data directory>, including the chat sessions and their message records? [y/N]`：回答 `y` 才带着删除数据继续整个卸载，回答其他内容时输出 `Nothing was removed.`，以退出码 0 结束。
- `--yes`（`-y`）跳过询问。除同时给出 `--purge` 外，配置、身份、审计与服务日志都保留。
- `--purge` 一并删除数据：配置、身份、审计与服务日志，以及 root 以外账户的聊天会话与消息记录。
- 没有终端时，无论是否给出 `--purge`，命令都需要 `--yes` 才能继续；否则在删除任何内容之前失败，以退出码 1 结束。
- 系统级卸载不删除任何账户主目录下的路径，因此不改动任何账户的数据目录，也不改动任何聊天会话。每个账户的聊天会话都保留，root 的也不例外，只能由 `peers chat delete` 删除。
- 系统级安装中，回答 `y` 或给出 `--purge` 时，只有管理组是安装时创建的才会删除它；其余情况，或该组仍在使用时，管理组保留，命令打印手动删除的方法。`--purge` 还会删除 `/var/lib/peers/admin-group`，即这个组的记录，所以保留下来的组只要有成员，之后不带 `--admin-group` 做系统级安装就可能被拒。
- 其他账户的 MCP 注册会保留，各自由相应账户用 `claude mcp remove -s user peer` 删除 Claude Code 的注册，用 `codex mcp remove peer` 删除 Codex CLI 的注册，并从自己的 opencode 配置里删掉 `peer`。系统级安装删除执行 `sudo` 的账户的注册；以 root 直接运行时只打印这些步骤。

删除系统级二进制之前，命令会列出用户级 Broker 正在运行的其他账户，然后照常删除。它只检查 `/tmp/peers-*` 下的 Broker，使用后备运行时目录的账户不在列表里。

中途失败时命令停下，不回滚已完成的步骤；错误写明是哪一步失败，再次执行可以接着完成。两个级别都没有安装服务、但 MCP 注册指向这个二进制时，卸载本账户所属的安装：以 root 执行时卸载系统级安装，其他账户卸载用户级安装；什么都没有安装时，命令报告没有安装，以退出码 0 结束。

退出码：成功、没有安装、拒绝删除数据、拒绝经 sudo 卸载系统级安装都是 0；失败为 1，其中包括没有终端又没有 `--yes`；用法错误为 2。

## peers completion

```
peers completion [flags]
peers completion [command]
```

把指定 shell 的自动补全脚本输出到标准输出。支持的 shell 为 `bash`、`zsh`、`fish` 与 `powershell`。不带 shell 的 `peers completion` 与未知的 shell 名都属于用法错误，以退出码 2 结束。成功时以退出码 0 结束。

- `--no-descriptions` 让脚本不带描述，每个 shell 子命令都接受这个选项。

安装脚本会按安装的级别写入补全文件：bash 两个级别都装，zsh 只在系统级装，主机装有 fish 时才装 fish。[安装 peers]({{< relref "/docs/guides/install" >}}#补全与-man-页)说明安装脚本写入哪些文件，[文件与路径]({{< relref "/docs/reference/files" >}}#补全与-man-页)列出路径。

部分参数支持动态补全：`broker disconnect` 只在恰好一个已配对 Broker 上报某个别名时给出该别名，并给出每个已配对 Broker 的完整指纹；`config get` 与 `config set` 给出配置键，`completion` 给出 shell 名。

## peers mcp

```
peers mcp --agent-type <claude-code|codex|opencode> [--embedded-broker [--persist-dir <absolute path>] [--relay <name>=<address>[,register=<true|false>][,trust_self_signed=<true|false>]]...]
```

在进程的标准输入与标准输出上为一个 Claude Code、Codex 或 opencode 会话运行 MCP 服务。agent 程序按 MCP 注册启动这个进程，通常不必手动运行。这个命令不出现在帮助列表里。本账户有用户级 Broker 在运行时，会话使用这个用户级 Broker；否则，本账户有权连接系统级 Broker 时，会话使用系统级 Broker。选择规则与相关设置见[运行系统级 Broker]({{< relref "/docs/guides/system-broker" >}})。正在运行的用户级 Broker 优先于系统级 Broker；在能使用系统级 Broker 的账户上安装用户级服务，这些账户的会话就会改连用户级 Broker，不再使用系统级 Broker。没有 Broker 可用时，工具调用返回说明下一步怎么做的错误，详见 [FAQ 的没有 Broker 一问]({{< relref "/docs/faq" >}}#没有-broker-在运行时会怎样)。

- `--agent-type` 必填，指明这个服务适配的 agent 程序。它的值是 `claude-code`、`codex` 和 `opencode`。不带这个选项，或它的值不受支持时，命令会打印一条指出受支持值的错误，并以退出码 2 结束。
- `--embedded-broker` 在本进程内运行一个嵌入式 Broker，取代对本账户用户级或系统级 Broker 的选择。这个 Broker 不监听任何 TCP 地址，也没有本地套接字。
- `--persist-dir` 指定嵌入式 Broker 的持久化目录，必须是绝对路径。不给出时，嵌入式 Broker 把所有记录都留在内存里。
- `--relay` 为嵌入式 Broker 添加一个中继条目，写作 `<name>=<address>`，后面可选跟 `[,register=<true|false>]` 与 `[,trust_self_signed=<true|false>]`。这个选项可以重复给出；选项顺序就是条目顺序，`register` 默认为 true，`trust_self_signed` 默认为 false。

嵌入式 Broker 从中继 API 密钥环境变量 `PEERS_RELAY_API_KEY_<NAME>` 读取条目的密钥，其中 `<NAME>` 是条目名的大写形式，`-` 换成 `_`：条目 `ci-relay` 读取 `PEERS_RELAY_API_KEY_CI_RELAY`。这些变量在启动时读取一次，随后从进程环境里删除，子进程不会继承它们；密钥也绝不出现在命令行上，因为主机上每个账户都能在进程列表里看到命令行。不带 `--embedded-broker` 时，不读取也不删除任何这类变量。

不带 `--embedded-broker` 或带 `--embedded-broker=false` 却给出 `--persist-dir` 或 `--relay`，`--persist-dir` 是相对路径或重复给出，`--relay` 规格格式不对，都属于用法错误。嵌入式 Broker 启动失败则不然，这类失败会出现在每次工具调用里，会话的模型与用户都能读到，包括中继 API 密钥变量未设置或为空、密钥不符合中继 API 密钥格式、条目名重复、地址无法规范化，以及设为 register 的条目超过四个。

用法错误以退出码 2 结束；运行服务失败以退出码 1 结束。

## 隐藏命令

二进制里还有一些 `peers -h` 不列出的命令。它们服务于安装过程，不供使用，不要手动运行。

`peers internal post-update` 是 `peers update` 替换自身之后，在新二进制里运行的那一步。它不带参数，作用于执行它的账户所属的级别，按本二进制的格式重写该级别每个已安装的服务定义，中继服务的定义只在中继的配置设置了 `relay.address` 时重写，并且不启动、停止、启用或禁用任何服务。它拒绝 `--system` 与 `--user`，无论单独给出还是用 `=` 附值；其他写成 `--name=value` 的选项一律忽略；位置参数是用法错误。用法错误时它退出码为 1，与其余命令的 2 不同。没有这个子命令的二进制以退出码 2 结束，`peers update` 会把它当作没有 post-update 步骤。
