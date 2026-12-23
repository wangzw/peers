---
title: 命令行
weight: 2
description: "peers 命令运行 MCP 服务器，以及管理配对、中继与安装的终端命令。"
---

`peers` 是客户端程序。同一个二进制还通过旁边的程序名链接响应 `peers-broker` 和 `peers-relay`；这两个名字运行 Broker 与中继的管理命令，分别见 [Broker 管理命令]({{< relref "docs/reference/cli-broker" >}}) 和 [中继管理命令]({{< relref "docs/reference/cli-relay" >}})。运行 `peers -h`、`peers --help` 或 `peers help` 打印下面的用法。每个命令也都接受 `-h` 与 `--help`。不带参数运行 `peers` 会把用法打印到标准错误并以退出码 2 结束。用法错误，例如未知命令、未知选项或参数个数不对，同样以退出码 2 结束。

```
peers runs an MCP server for one agent session of the type --agent-type names (Claude Code, Codex or opencode) and the terminal commands that manage pairings, relays and the installation.

Usage:
  peers [flags]
  peers [command]

Pairing:
  broker      Manage the Brokers this host is paired with
  key         Manage the one-time pairing keys

Messaging:
  address     Print the sender field of an agent
  chat        Message agents from a terminal

Relays:
  relay       Add, change, remove and list relay entries

Installation:
  completion  Generate the autocompletion script for the specified shell
  uninstall   Remove the peers installation
  update      Install the latest release of peers

Flags:
  -h, --help      help for peers
      --version   print the version and exit

Use "peers [command] --help" for more information about a command.
```

命令输出里的中继以 `host:port` 表示时，端口为 443 就省略端口，写作 `relay.example.com`，否则写出端口，如 `relay.example.com:17444`；IPv6 主机保留方括号。中继地址 `relay://<host:port>/<rendezvous id>` 始终带端口，因为它会被粘进 `peers broker connect` 这类命令，而要求写端口的早期版本 Broker 也必须能接受它；`peers-broker config get` 和 `peers-broker config list` 输出的取值，以及打印出来供在另一台主机上运行的命令行，同样带端口。命令接受中继的 `host:port` 时，例如 `peers relay add` 的 `--address`，端口可以省略，表示 443。

多个命令接受 `--json`。带上它时，命令向标准输出写一份紧凑的单行 JSON 文档，标准输出上别无他物，文档的第一个成员是值为 1 的 `format`。在同一 format 之内，版本只会新增成员、枚举词和状态值；删除或重命名成员、改变成员的类型、单位或含义、或省略一个一直存在的成员，都是破坏性变更。标准错误和退出码与不带 `--json` 的同一运行一致，不写错误对象。命令以退出码 0 结束时文档是完整的；`peers-broker status`、`peers broker connect` 与 `peers key create` 所述的退出码 1 状态里也完整；只有 `peers-broker audit` 的流在第一个事件之后失败时才会留下截断的文档。字符串按原样写出，不做文本输出那样的清洗：`\n`、`\r`、`\t`、`\b`、`\f` 保留短转义，其余控制字符或格式字符写成 `\uXXXX`，U+FFFF 以上的字符写成代理对。配置项中的密钥只给出是否已设置，中继 API 密钥只给出标识和状态。`peers chat new` 与 `peers chat resume` 的 `--json` 是另一个选项，选择会话的行模式。下面各小节以及两个管理页的各小节说明各命令的选项与文档。

## peers --version

打印 `peers <version>` 后退出。未用链接器参数写入版本的二进制报告 `peers dev`。

## Broker 管理命令

`broker` 命令与 `key create` 连接正在运行的 Broker，不会启动它。它们按运行命令的操作系统账户选择 Broker，没有选择级别的命令行选项：先选本账户运行中的用户级 Broker，再选本账户可用的系统级 Broker。运行自己的用户级 Broker、又要管理系统级 Broker 的账户，须用 `sudo` 运行命令。`relay` 命令同样按账户选择，规则见各自小节。选择规则与相关设置见[运行系统级 Broker]({{< relref "/docs/guides/system-broker" >}})。

不能连接系统级 Broker 套接字的账户会得到标准错误上的 `cannot reach the system Broker at <path>: permission denied`，并以退出码 1 结束；消息从不说明 Broker 是否在运行。

本页和[Broker 管理命令]({{< relref "docs/reference/cli-broker" >}})页的有些命令接受 `--dir <dir>`，其中 `<dir>` 是绝对路径：它们作用于该持久化目录而非运行中的 Broker，不启动 Broker，不建立网络连接，运行期间持有目录的锁。目录被某个会话或另一个 `--dir` 命令持有时，命令失败并写明持有者。尚未初始化的目录会在其中的任何内容被创建或改动之前失败，输出 `<dir> is not initialised; run peers-broker init --dir <dir> --alias <alias>`。被持久化目录的检查拒绝的目录失败时写明该路径。较早版本写入过保存密钥的 `relays.yaml` 的目录仍被接受，因此可以用 `peers relay change --key-env --dir` 修复它。其它运行写 `the <level>-level Broker` 的地方，`--dir` 命令写 `Broker of persistence directory <dir>`。

改变 Broker 状态的命令，即 `key create`、`broker connect`、`broker add`、`broker disconnect`、`relay add`、`relay change` 与 `relay remove`，会在第一行里写明所作用于的 Broker 的级别，取值为 `user` 或 `system`。较早版本的 Broker 不报告级别，这时输出行用 `the Broker` 代替 `the <level>-level Broker`，其余不变。例外是 `relay add`、`relay change` 与 `relay remove`：它们要靠级别找到中继条目文件，因此 Broker 不报告级别时，命令在写入前就拒绝，输出 `the running Broker is of an earlier release and cannot report whether it adopted the change; update it with peers update and run the command again`。

Broker 按执行命令的账户判定每个命令的权限，规则与对应的工具相同。写操作留下的审计记录中，`account` 是执行命令的账户，`actor` 为空。管理员以 `sudo` 执行时，系统级 Broker 按 root 的权限判定。系统级 Broker 管理组的成员在本账户没有运行自己的用户级 Broker 时，不用 `sudo` 也能管理它；管理组见[以配置文件权限管理 Broker]({{< relref "/docs/guides/management-permissions" >}})。这些命令不经过 Claude Code 的权限确认。Broker 拒绝某个命令时，它给出的错误写到标准错误，其中包含所操作文件的路径，即配置文件或 `relays.yaml`，命令以退出码 1 结束。

这些命令的输出沿用 `peers-broker status` 的约定：空值写 `-`。

## peers broker list

```
peers broker list [flags]
```

把正在运行的 Broker 已知的其他 Broker 列成表格，包括还不是对端的 Broker。列为 `ALIAS`、`FINGERPRINT`、`PEER`（`yes` 或 `no`）、`EPHEMERAL`（对端为 `yes` 或 `no`，不是对端的 Broker 为 `-`）、`STATUS`、`REACHABILITY`、`SINCE`、`DIRECTION`、`LINK`、`PATH`、`ADDRESSES` 与 `DETAIL`。表格不输出关于本 Broker 的任何一行，也不输出下线或降级的状态行。`ADDRESSES` 列用逗号连接各地址。各行保持 Broker 给出的顺序：先列对端，两组内部都先按别名、再按指纹；命令不再重新排序。没有任何 Broker 时输出 `Brokers: none`。

`STATUS` 是 Broker 的发现状态，取 `connected`、`connectable` 或 `not_directly_reachable`。`PEER` 为 `yes` 表示已配对，为 `no` 表示只从名片得知；后者在 `EPHEMERAL`、`REACHABILITY`、`SINCE`、`DIRECTION` 与 `LINK` 五列显示 `-`，`STATUS` 来自它的名片，通常是 `connectable`。`EPHEMERAL` 对声明自己是临时对端（ephemeral peer）的对端为 `yes`，其他对端为 `no`。`LINK` 是对端的链路状态，取 `dialing`、`waiting`、`handshaking`、`established`、`backoff`、`rejected` 或 `stopped`。`stopped` 表示本 Broker 是拨号方，`link.redial_for` 过去仍没有链路，已经停止重拨该对端。对端仍保持配对，`peers broker connect <broker>` 让本 Broker 重新拨号。`PATH` 说明已建立的链路是直连还是经中继：`direct`、写明中继的 `relay <host:port>`，没有建立链路时写 `-`。`REACHABILITY` 表示本 Broker 为对端记下的状态：链路已建立时为 `connected`；链路断开的那一刻起为 `reconnecting`，直到重新建立链路或 `link.reconnect_grace` 已过；超过这段时间仍没有链路即为 `unreachable`；本 Broker 启动以来从未建立过链路、对端因重拨无法克服的原因拒绝了链路，或者一轮里试过的每个中继都说对端未在那里注册且自链路断开以来没有重启过时，也为 `unreachable`。`SINCE` 是该状态开始的时间，采用 RFC 3339 UTC，`connected` 时写 `-`。较早版本的 Broker 两列都写 `-`。

`DETAIL` 给出对端没有连上的原因，Broker 没有原因时写 `-`。除了对端处于 `reconnecting` 或 `unreachable` 时开头的那条原因（见下文），Broker 在下列情况下填写这一列：对端一侧已解除配对，`the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect`；本 Broker 作为拨号方、从名片添加的对端没有把本 Broker 当作对端，`<alias> does not hold this Broker as its peer: it has not added this Broker's card, or it removed it; redialing has stopped; after it adds this Broker's card with --role acceptor, add its card here again or run peers broker connect <broker>`；双方角色不符，`both Brokers consider themselves the dialer for this pair; pair again to fix the roles`；两个 Broker 都认为自己是接受方，`both Brokers consider themselves the acceptor for this pair; pair again to fix the roles`；链路协议版本不兼容，`link protocol version incompatible with this peer; upgrade the older Broker`，接受这条连接的一方后面还有 `: peer speaks link protocol version <N>`；本 Broker 因对端发送的状态帧超过入站上限而关闭的链路，`the peer sent more state frames than this Broker's inbound limit allows on one connection; the link was closed and will reconnect after a backoff; check the audit log for the link_down record`；本 Broker 最近一次经中继的尝试连到了别的端点，`the endpoint reached through relay <host:port> is not the Broker the address names`；本 Broker 最近一次经中继的尝试在中继上没有找到对端的注册，`target not registered at the relay <host:port>`；本 Broker 最近一次经中继的尝试被中继拒绝，`relay <host:port> refused: this relay user exceeded a limit: <limit> (<value>)`，其中 `<limit>` 是本 Broker 中继用户的限额，中继没有报告限额值时省略 ` (<value>)`，或者是 `relay <host:port> is full` 或 `relay <host:port> cannot join the connection at this time`；以及对外地址列表被拒绝的对端，`the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted`；以及本 Broker 已停止重拨的对端，`this Broker stopped redialing after link.redial_for (<duration>) without a link; it reconnects when the peer connects, or run peers broker connect <broker>`。这些文字里的 `<broker>`，在没有别的对端上报同一别名时是对端的别名，否则是它指纹的前 12 位。多种原因同时适用时，各段文字用 `; ` 连接。中继在拒绝时给出等待时间，本 Broker 因此在经该中继的下一次尝试前等待；等待期间，拒绝文字之后接 `dials through this relay wait until <time> as the relay asked`。时间为 RFC 3339 格式的 UTC 时间，最晚为拒绝后 10 分钟；前一段文字已以同一时间结尾时，时间处写作 `then`。这个时间过去后，这段文字不再出现。对端处于 `reconnecting` 或 `unreachable` 时，`DETAIL` 以链路未能建立的最新原因开头，用词与向它发送消息时的报错一致：`no link has been established since this Broker started`、`none of its addresses could be reached`、`the connection was lost`、`the peer stopped reading and this Broker's send queue filled`、`the peer broke the link protocol`，或上面提到的某段文字；上面其余的文字随后列出，与原因相同的那段不再重复。对端为 `connected` 时，其余原因让 `DETAIL` 写 `-`。

- `--json` 把列表作为一份 JSON 文档输出，而不是表格（见下）。
- `--dir <dir>` 列出持久化目录 `<dir>` 的对端，而不是正在运行的 Broker 的对端。每个对端的 `DIRECTION` 是本方的角色，`ADDRESSES` 是为它记录的地址，从名片添加的对端即名片上的地址。目录上没有运行的 Broker，所以 `REACHABILITY`、`SINCE`、`LINK` 与 `PATH` 都是 `-`，`--json` 不输出 `link_state`、`reachability` 与 `link_path`。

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
| `link_state` | 字符串 | 仅对端 | `dialing`、`waiting`、`handshaking`、`established`、`backoff`、`rejected` 或 `stopped` |
| `link_path` | 字符串 | 仅已建立的对端链路 | `direct` 或 `relayed` |
| `relay_address` | 字符串 | 仅经中继的链路 | 中继的 `host:port`，带端口 |
| `reachability` | 字符串 | 仅对端 | `connected`、`reconnecting` 或 `unreachable` |
| `reachability_since` | 字符串 | reconnecting 或 unreachable | 该状态开始的时刻，按 RFC 3339 UTC 写出 |
| `status_detail` | 字符串 | 有时 | 对端未连通的原因 |

不带 `--json` 时，除 `--dir` 与 `-h`/`--help` 外没有选项。不需要权限，每个账户都能看到全部对端。用法错误以退出码 2 结束，其余失败以退出码 1 结束。Broker 以仅诊断降级运行时，命令不向标准输出写任何内容，以退出码 1 失败并输出 `peers broker list: the Broker cannot list other Brokers while it runs degraded (diagnostics only); run peers-broker status for the reason and the fix`。

## peers broker connect

```
peers broker connect <address> --key <key> [flags]
peers broker connect <broker> [flags]
```

把本 Broker 与另一个 Broker 配对，等新对端的链路建立起来，并打印两行：`Paired the <level>-level Broker with <alias> (<fingerprint>).`，然后是链路状态：`Link established, direct.`、`Link established through relay <host:port>.`、链路因只有用户才能消除的原因失败时的 `Link failed: <reason>.`，或本 Broker 仍在尝试时的 `Link not established yet: <reason>; this Broker keeps trying, and peers broker list shows when it is up.`；Broker 没有给出原因时省略 `: <reason>`。原因是 `peers broker list` 的 `DETAIL` 列里的文字；命令等待期间对端被移除时，是 `the link was removed before it was established; pair again to reconnect`。没有原因的 `Link failed` 行打印为 `Link failed.`。命令在配对完成后最多等待 15 秒。较早版本的 Broker 不报告链路状态，这时命令只打印第一行。

把地址换成对端的名字且不带 `--key` 时，命令让本 Broker 立即联系一个已经配对的对端，不论本方在这对配对里是哪种角色，等待链路并打印一行结果，即上面的链路状态行，没有配对那一行。本方是拨号方时，重新开始一段 `link.redial_for` 的重拨，此前已停止重拨该对端，或对端以不再配对为由拒绝过它，也一样。本方是接受方时，在大约两分钟内用它为对端持有的每个地址尝试几次，然后重新等待对端连入。链路已经建立时，命令不拨号，只报告链路。命令最多等待 15 秒；本 Broker 仍在尝试时，这一行以 `this Broker keeps trying, and peers broker list shows when it is up.`（拨号方）或 `this Broker tries twice more within 2 minutes, and the link returns when the peer connects.`（接受方）结尾。本 Broker 不知道对端的任何地址时，例如拨号方从没告诉过接受方自己的地址，命令以 `peers broker connect: peer_unreachable: no address of <alias> is known to this Broker; the link returns when <alias> connects to it` 失败。

- `address` 写成 `host:port`、中继地址 `relay://<host:port>/<rendezvous id>`，或二者之一套在 `hostname(...)` 里，用来与该 Broker 配对，必须同时给出 `--key`。看起来像地址却没有 `--key` 时，命令以 `peers broker connect: a pairing key is needed to pair with an address; pass --key <key>` 失败。它可以写在选项之前或之后。
- `broker` 指本 Broker 已经配对的对端，写法与 `peers broker disconnect` 相同：没有别的对端上报该别名时写别名，或写指纹的 8 位及以上十六进制数字。多个对端上报同一别名时命令拒绝执行，报错按 `<alias> (<fingerprint>)` 列出每个候选；名字不是已配对的对端时，命令报错说明这一点。
- `--key <key>` 是对方 Broker 上生成的一次性配对密钥，或对方配置的预置静态密钥。给出地址时必须带它，给出对端名字时不接受它。值必填，且只接受双横线写法。
- `--json` 把结果作为一份 JSON 文档输出，而不是两行或一行（见下）。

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

给出对端名字时，`--json` 输出的成员与配对时相同，只是没有 `shown_host`，它只有配对才有：`level`、`alias`、`fingerprint`、`link_outcome`、`link_path`、`relay_address` 与 `status_detail`，出现与否按上表。直接恢复的链路给出 `{"format":1,"level":"user","alias":"hostb","fingerprint":"cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd","link_outcome":"established","link_path":"direct"}`。

`--key` 的取值不出现在标准输出与标准错误里。

本 Broker 持有的名片里，有写着某个主机名或全局可路由 IP 地址的，而在那里应答的 Broker 出示的指纹与为这个地址持有的任一张名片都对不上时，配对以 `pairing_rejected` 失败。

经中继的配对在中继处失败时，以 `relay_failed` 失败，打印为 `peers broker connect: relay_failed: <reason>`，其中 `<reason>` 以其中一种原因为开头：`relay unreachable`、`relay certificate could not be verified`、`relay rejected the API key`、`no API key for the relay named in the address`、`target not registered at the relay`、`the endpoint reached through relay <host:port> is not the Broker the address names`、`relay refused: this relay user exceeded a limit`、`relay is full` 或 `relay cannot join the connection at this time`。本 Broker 已停用该中继时，这次配对不会连接它；该行会点出该中继，说明是它拒绝了 API 密钥及原因，还是本 Broker 的登记被同一身份下的另一次登记取代，并说明改动该中继的条目（用 `peers relay change <name>`，或改 `relays.yaml`）或重启 Broker 即可恢复使用。

需要 Broker 配置文件的写权限。链路已建立时，或较早版本的 Broker 不报告链路状态时，命令以退出码 0 结束；链路失败或尚未建立时以退出码 1 结束，标准错误不输出任何内容；配对时，这些情况配对都已完成。这一退出码 1 状态下 `--json` 文档完整写出，配对失败时标准输出不写任何内容。命令等待期间中断不会撤销已经完成的配对；`peers broker list` 显示对端是否已加入。用法错误以退出码 2 结束，其余失败以退出码 1 结束。名字不是已配对的对端，或多个对端同样上报该别名时，以退出码 1 结束，错误写到标准错误，标准输出不写任何内容。

## peers broker card

```
peers broker card [--dir <dir>] [--json]
```

把本 Broker 的名片，或用 `--dir` 指定的持久化目录的名片，打印成一行文本。名片是经过签名的记录，写明本 Broker 的指纹、别名与对外地址列表，中继地址也包括在内。无论 Broker 是否公开，名片都由本 Broker 的身份签名，并带有当前 `broker.alias` 与对外地址；它既不保存，也不加入任何目录。另一个 Broker 用 `peers broker add` 接受它。名片不是秘密，也不带配对密钥。

作用于运行中的 Broker 时需要系统级或用户级 Broker 配置文件的读权限；带 `--dir` 时不检查配置文件的权限。

- `--dir <dir>` 打印持久化目录 `<dir>`（绝对路径）的名片，而不是运行中 Broker 的名片。该目录的名片在每个设置为注册的中继条目处列出它的中继地址，不联系任何中继。不检查配置文件权限；目录归运行命令的账户所有。
- `--json` 把名片作为一份 JSON 文档输出，而不是这一行（见下）。

带 `--json` 时，命令输出 `format`、`card`、`fingerprint`、`alias` 与 `addresses`，其中 `addresses` 是名片上的对外地址列表，按名片中的顺序排列，每项给出 `kind` 与 `addr`，格式与 `peers broker list --json` 输出对外地址列表时相同。例如：

```json
{"format":1,"card":"pcard1.raw.signature","fingerprint":"0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20","alias":"hosta","addresses":[{"kind":"direct","addr":"hosta.example:17443"}]}
```

用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers broker add

```
peers broker add <card> --role <dialer|acceptor> [--dir <dir>] [--json]
```

按名片 `<card>` 把该 Broker 记为本 Broker 的对端，记下本方的角色和名片上的地址；指纹相同的已有条目会被替换。不需要配对密钥，也不与另一个 Broker 握手。在正在运行的 Broker 上，本方是拨号方时 Broker 立即拨号连接对端；本方是接受方时不拨号，等待对端拨号。带 `--dir` 时，命令把该对端记入目录的文件中，不启动也不经由运行中的 Broker。

名片就是 `peers broker card` 打印的那一行，首尾空白会被忽略。`<card>` 写 `-` 时从标准输入读取到末尾；命令在到达任何 Broker 之前读完全部标准输入。不是名片的文本、签名验证不通过的名片以及本 Broker 自己的名片都会被拒绝，不改动任何对端，以退出码 1 结束，把原因写到标准错误，标准输出不写任何内容。

命令先打印 `Added <alias> (<fingerprint>) as a peer of the <level>-level Broker; this side is the <role>.`，替换已有条目时打印 `Replaced the peer <alias> (<fingerprint>) as a peer of the <level>-level Broker; this side is the <role>.`。接受方随后打印 `On the other side, add this side's card with --role dialer.`，拨号方随后打印 `On the other side, add this side's card with --role acceptor before this side first dials it; a dial it refuses stops this side's dialing, and adding its card here again or running peers broker connect <broker> dials it again.`。名片没有任何本方可用地址时，再打印一行。拨号方遇到名片上的中继地址都位于本方没有中继条目的中继时，打印 `No address in the card is usable from this side: its relay addresses are at relays this side has no relay entry for; add a relay entry for <relay> or the link cannot be dialed.`，其中 `<relay>` 列出每个这样的中继，用 `, ` 连接。本方是接受方时，会在 Broker 启动时和运行 `peers broker connect <broker>` 时拨号名片里的地址，所以名片里没有本方能拨的地址时，同样会给出提示。接受方遇到名片上的中继地址都位于本方没有中继条目的中继时，打印 `No address in the card is usable from this side: its relay addresses are at relays this side has no relay entry for; add a relay entry for <relay>, or this side cannot dial <alias> and the link returns only when <alias> dials this side.`，其中 `<relay>` 列出每个这样的中继，用 `, ` 连接。无论本方是拨号方还是接受方，名片上没有任何地址时，打印 `No address in the card is usable from this side: the card holds none; this side cannot dial <alias> until it learns an address of <alias>, from a card of it added here or when <alias> dials this side.`。

- `--role <dialer|acceptor>` 是本方在这对配对中的角色，必须给出；其他取值都是用法错误。
- `--dir <dir>` 把该对端记入持久化目录 `<dir>`（绝对路径）的文件中，不启动也不经由运行中的 Broker，规则见上文的 Broker 管理命令。不检查配置文件权限，目录归运行命令的账户所有；`<card>` 为 `-` 时，名片在打开目录之前就已经读完。
- `--json` 把结果作为一份 JSON 文档输出，而不是这些行（见下）。

带 `--json` 时，命令输出 `format`、`fingerprint`、`alias`、`role`、`other_role`、`replaced` 与 `usable`，其中 `role` 是所给出的本方角色，`other_role` 是对方要承担的角色：拨号方对应 `acceptor`，接受方对应 `dialer`。例如：

```json
{"format":1,"fingerprint":"0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20","alias":"hostb","role":"dialer","other_role":"acceptor","replaced":false,"usable":true}
```

作用于运行中的 Broker 时需要该 Broker 配置文件的写权限；带 `--dir` 时不检查配置文件的权限。名片被拒绝时标准输出不写任何内容。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers broker disconnect

```
peers broker disconnect <broker> [flags]
```

解除与一个 Broker 的配对，并打印一行 `Unpaired the <level>-level Broker from <broker>.`。

- `broker` 写对端的别名（须没有别的对端同样上报该别名），或指纹的 8 位及以上十六进制数字。多个对端同样上报该别名时命令拒绝执行，报错按 `<alias> (<fingerprint>)` 列出每个候选。shell 补全只在恰好一个已配对 Broker 上报某个别名时给出该别名，并给出每个已配对 Broker 的完整指纹。
- `--dir <dir>` 从持久化目录 `<dir>`（绝对路径）的文件中移除该对端，而不是从运行中的 Broker 移除，规则见上文的 Broker 管理命令。

除 `-h`/`--help` 与 `--dir <dir>` 外没有选项。作用于运行中的 Broker 时需要该 Broker 配置文件的写权限；带 `--dir` 时不检查配置文件的权限。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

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

## peers relay

```
peers relay [flags]
peers relay [command]
```

在 `relays.yaml`（Broker 的中继条目文件）里增加、修改、移除和列出中继条目。它像 `peers-broker config` 一样选择 Broker：先选本账户运行中的用户级 Broker，再选本账户可用的系统级 Broker；带 `--dir` 时则选中该持久化目录。

## peers relay add

```
peers relay add <name> --address <host[:port]> (--key-file <path> | --key-env <variable>) [flags]
```

向配置文件旁的 `relays.yaml`（Broker 的中继条目文件）添加一个 relay 条目，并等待正在运行的 Broker 采纳改动。它编辑正在运行的 Broker 所报告级别的文件；没有 Broker 运行时，root 用系统级文件，否则账户装有用户级 Broker 服务时用自己的用户级文件，仅装有系统级 Broker 服务时用系统级文件，两者都没装时用自己的用户级文件。命令与 `peers-broker config` 一样选择 Broker。中继条目命令只读写 `relays.yaml`，从不读取配置文件里遗留的 `relays` 段。命令需要 `--address`，并给出 `--key-file` 与 `--key-env` 中的一个；带 `--dir` 时可以两个都不给，`--key-env` 默认为 `PEERS_RELAY_API_KEY_<NAME>`。同时给出两者，或者不带 `--dir` 而两者都不给，都属于用法错误。

- `--address <host[:port]>` 必填，省略端口即为 443；地址以规范形式保存，带端口。
- `--key-file <path>` 从文件读取密钥，`-` 表示读取标准输入。没有任何选项直接接受密钥，它与 `--key-env` 互斥。标准输入是终端时，命令在标准错误输出 `Relay API key: `，然后不回显地读取一行。文件必须是其他账户既不能读也不能写的普通文件；标准输入是普通文件时同样适用，并用 `chmod 600 <path>` 收紧权限。文件能被其他账户读写时，命令输出 `<path> can be read or written by other accounts; restrict it with chmod 600 <path> and run the command again`；这样的标准输入则输出 `standard input can be read or written by other accounts; restrict the file it reads with chmod 600 and run the command again`。最多读取 1 KiB，忽略首尾空白，其余内容必须是一个 relay API 密钥，即 `prk_` 加 52 个字符，否则命令失败。
- `--key-env <variable>` 把条目的 `api_key_env` 写成 `variable`，即 Broker 进程中保存中继 API 密钥的环境变量名；不读取任何密钥，与 `--key-file` 互斥。变量名必须是 ASCII 字母或 `_`，后跟至多 127 个 ASCII 字母、数字或 `_`；格式不对属于用法错误。变量名本身就是中继 API 密钥的形式时，会按把密钥当作变量名给出而拒绝，错误不会重复这个名字。
- `--register` 默认为 true；`--register=false` 添加时关闭注册。
- `--trust-self-signed` 默认为 false；设置后接受 relay 的自签名证书。
- `--dir <dir>` 作用于持久化目录 `<dir>`：命令在编辑其 `relays.yaml` 期间持有该目录的锁，拒绝 `--key-file`，输出 `a persistence directory stores no relay API key; give the key through --key-env <variable> instead of --key-file`；两个密钥选项都不给时，`--key-env` 默认为 `PEERS_RELAY_API_KEY_<NAME>`。带 `--dir` 时，第一行写出 `Broker of persistence directory <dir>`，第二行是 `No Broker runs on this directory; the change applies when an embedded Broker next starts with it.`。

命令输出 `Added relay entry <name> (<address>) to the <level>-level Broker's relay entries file <path>.`。没有 Broker 运行时，接着输出 `No Broker is running; the change applies when the Broker starts.`，以退出码 0 结束。否则最多等待 10 秒，等 Broker 报告新的中继摘要，再最多等待 60 秒，在 Broker 重试期间一直等结果。条目设置为注册时，只要状态是 `registering` 就继续等待，不论其 detail；状态为 `registered` 时输出 `The Broker adopted it; relay <name> is registered.`，状态为 `registration failed` 这类 Broker 不会自行重试的状态时输出 `The Broker adopted it; relay <name> is <state>: <detail>.`。条目为 registration off 时，等到中继报告该条目的中继用户或者 Broker 停止使用该中继，然后输出 `The Broker adopted it; relay <name> is registration off and the relay accepted its key.`；Broker 停止使用该中继时改为输出 `The Broker adopted it; relay <name> is registration off: <detail>.`。命令第一次看到某次尝试失败而继续等待时，在标准错误输出一行：条目设置为注册的输出 `An attempt to register at relay <name> failed: <detail>; waiting for the next attempt.`，其 detail 给出下次尝试的时间；条目为 registration off 的输出 `An attempt to confirm the key at relay <name> failed; waiting for the next attempt at <time>.`。Broker 没有及时采纳时，输出 `the running Broker has not adopted the change within 10 seconds; its run log gives the reason`。60 秒内没有结果，或者 Broker 的下次尝试不在这 60 秒之内因而提前结束时，条目设置为注册的输出 `The Broker adopted it; relay <name> is registering: <detail>; the Broker keeps trying, and peers-broker status shows the outcome.`，没有 detail 时输出 `relay <name> is still registering; the Broker keeps trying, and peers-broker status shows the outcome`；条目为 registration off 的输出 `relay <name> has not yet confirmed its key; the Broker keeps trying, and peers-broker status shows the outcome`。等待期间收到 `SIGINT` 或 `SIGTERM` 时，命令在一秒内停止等待，在标准错误输出 `peers relay add: interrupted while waiting for the Broker; the change stays in the file, and peers-broker status shows the outcome`。正在运行的 Broker 报告了配置摘要却没有中继摘要时，说明它是中继条目文件出现之前的版本：改动留在文件里，命令输出 `the running Broker is of an earlier release and cannot report whether it adopted the change; update it with peers update and run the command again`，以退出码 1 结束。命令不向 relay 发出请求。

需要 `relays.yaml` 的写权限，并保留文件的所有者、组与权限位：执行者既不是 root 也不是文件所有者时失败，指出所有者，不写任何内容。文件不存在时，命令按配置文件的属主、属组与权限创建它；没有配置文件时，以调用者为属主、权限 `0600` 创建。用法错误以退出码 2 结束。写入前的任何失败、结果失败或仍未定，以及等待期间收到中断信号，都以退出码 1 结束；条目为 registration off 时，只有中继接受了密钥才以退出码 0 结束，否则以 1 结束。改动留在文件里。

## peers relay change

```
peers relay change <name> [flags]
```

修改指定的 relay 条目，并像 `add` 一样等待采纳。没有 Broker 运行时使用哪个文件，与 `peers relay add` 相同。可给出以下任意几项：

- `--address <host[:port]>` 修改地址，省略端口即为 443，以规范形式保存，带端口。
- `--key-file <path>` 修改密钥，读取规则同 `add`；它把命名了变量的条目改为保存密钥，与 `--key-env` 互斥。
- `--key-env <variable>` 修改密钥，把条目写成 `api_key_env` 命名该变量；不读取任何密钥，与 `--key-file` 互斥，变量名必须是 ASCII 字母或 `_`，后跟至多 127 个 ASCII 字母、数字或 `_`。变量名本身就是中继 API 密钥的形式时，会按把密钥当作变量名给出而拒绝，错误不会重复这个名字。它把保存的密钥换成变量。
- `--register`=<bool> 修改 Broker 是否对外声明该 relay。
- `--trust-self-signed`=<bool> 修改 Broker 是否接受该 relay 的自签名证书。
- `--dir <dir>` 像 `add` 一样作用于持久化目录 `<dir>`：持有目录的锁，以同样的文字拒绝 `--key-file`，并输出同样的第二行；`--key-env` 把保存的密钥换成该变量。

没有给出的字段保持原值。五项都不给时，只有当条目仍带有已停用的 `relays.<name>.fingerprint` 字段时才接受，并删除该字段；否则作为用法错误失败，输出 `peers relay change needs at least one of --address, --key-file, --key-env, --register and --trust-self-signed`。命令输出 `Changed relay entry <name> (<address>) in the <level>-level Broker's relay entries file <path>.`，然后输出与 `add` 相同的采纳行、结果行、标准错误行与中断行，中断行中的命令为 `peers relay change`。条目名不存在时失败，并指出 `peers relay add <name>`；密钥文件与权限规则与 `add` 相同。用法错误以退出码 2 结束；写入前的任何失败、结果失败或仍未定，以及等待期间收到中断信号，都以退出码 1 结束；条目为 registration off 时，只有中继接受了密钥才以退出码 0 结束。

## peers relay remove

```
peers relay remove <name>
```

删除指定的 relay 条目，并等待 Broker 采纳改动。没有 Broker 运行时使用哪个文件，与 `peers relay add` 相同。命令输出 `Removed relay entry <name> (<address>) from the <level>-level Broker's relay entries file <path>.`；没有 Broker 时接着输出 `No Broker is running; the change applies when the Broker starts.`，Broker 采纳后输出 `The Broker adopted it.`。除 `--dir` 外不接受任何选项；条目名不存在时失败。带 `--dir <dir>` 时，命令持有持久化目录的锁，第一行写出 `Broker of persistence directory <dir>`，第二行与 `add` 相同。等待期间收到 `SIGINT` 或 `SIGTERM` 时，命令在一秒内停止等待，在标准错误输出 `peers relay remove: interrupted while waiting for the Broker; the change stays in the file, and peers-broker status shows the outcome`。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

- `--dir <dir>` 在持有目录锁的情况下作用于持久化目录 `<dir>` 的 `relays.yaml`，第一行写出 `Broker of persistence directory <dir>`，第二行与 `add` 相同。

## peers relay list

```
peers relay list [flags]
```

按文件顺序每个条目输出一行，列为 NAME、ADDRESS、REGISTER、TRUST-SELF-SIGNED、API-KEY、STATE、USER、CONNECTIONS 与 DETAIL。REGISTER 与 TRUST-SELF-SIGNED 为 `true` 或 `false`，API-KEY 在条目命名变量时为 `env:<variable>`，其余为 `set`；任何密钥都不会打印。STATE、USER、CONNECTIONS 与 DETAIL 取自正在运行的 Broker 中名称和地址都相同的 relay，没有 Broker 运行或没有对应 relay 时为 `-`；CONNECTIONS 是该用户的中继连接数，写作已用/上限，STATE 或 DETAIL 为空时也为 `-`，而 USER 与 CONNECTIONS 两格与 `peers-broker status` 的 Relays 表相同。表格下面每个已停用字段输出一行 `ignored: relays.<name>.fingerprint is no longer used; remove it with peers relay change <name>`。文件里没有条目时输出 `No relay entry in <path>.`。没有 Broker 运行时使用哪个文件，与 `peers relay add` 相同。

没有 `relays.yaml` 读权限的账户只看到实时的列，即 NAME、ADDRESS、STATE、USER、CONNECTIONS 与 DETAIL，取自正在运行的 Broker，注册、信任与密钥三列以及 `ignored:` 行都略去，并输出一行 `Cannot read <path>: permission denied; showing the running Broker's relays only.`，退出码 0。没有 Broker 运行时，有读权限的账户得到文件里的条目，四个实时列都是 `-`，并输出一行 `No Broker is running; the relay entries are shown with no state.`；没有该权限的账户像没有 Broker 时的 `peers broker list` 一样失败。任何输出都不含中继 API 密钥。

- `--json` 打印一个 JSON 文档代替表格：`{"format":1,"level":...,"file":...,"entries":[...]}`，`format` 在最前。`level` 是读取中继条目文件的层级，带 `--dir` 时为 `embedded`，`file` 是该文件的路径，即 relays.yaml，`entries` 按文件顺序列出条目。每个条目有 `name`、`address`（规范形式，带端口）、`register`、`trust_self_signed`、`api_key_set`，后者一律为 `true`；命名了变量的条目还有 `api_key_env`，即该变量的名字；任何密钥都不会打印。条目还有 `state` 与 `detail`，取自正在运行的 Broker 中名称和地址都相同的 relay，没有 Broker 运行或没有对应 relay 时为空；该 relay 应答之后，还有 `user`、`connections` 与 `connection_limit`，命名与 `peers-broker status` 的 relays 相同。表格为该条目打印 `ignored:` 行时，该条目还有 `obsolete_fields`，即那些行报告的键名。没有 `relays.yaml` 读权限的账户只得到实时成员，即 `name`、`address`、`state`、`detail`，以及该 relay 应答之后的 `user`、`connections` 与 `connection_limit`；`register`、`trust_self_signed`、`api_key_set` 与 `obsolete_fields` 略去。没有 Broker 运行时不写文档，像文本那样失败。文件里没有条目时给出 `"entries":[]`。例如：

```json
{"format":1,"level":"user","file":"/home/user/.peers/relays.yaml","entries":[{"name":"home","address":"relay.example.net:17444","register":true,"trust_self_signed":false,"api_key_set":true,"state":"registered","user":"alice","connections":1,"connection_limit":32,"detail":"","obsolete_fields":["relays.home.fingerprint"]}]}
```

| 成员 | 类型 | 何时出现 | 含义 |
|---|---|---|---|
| `format` | 整数 | 总是 | 文档格式，`1` |
| `level` | 字符串 | 总是 | `user`、`system`，带 `--dir` 时为 `embedded`，即读取文件的层级 |
| `file` | 字符串 | 总是 | relays.yaml 的路径，即存放条目的文件 |
| `entries` | 数组 | 总是 | 按文件顺序的条目；文件没有条目时为空 |
| `entries[].name` | 字符串 | 总是 | 条目名称 |
| `entries[].address` | 字符串 | 总是 | 中继的规范 `host:port` |
| `entries[].register` | 布尔 | 有 `relays.yaml` 读权限的账户 | 本 Broker 是否通告该中继 |
| `entries[].trust_self_signed` | 布尔 | 有 `relays.yaml` 读权限的账户 | Broker 是否接受该中继的自签名证书 |
| `entries[].api_key_set` | 布尔 | 有 `relays.yaml` 读权限的账户 | 条目是否有 API 密钥；一律为 `true`，密钥不会打印 |
| `entries[].api_key_env` | 字符串 | 有 `relays.yaml` 读权限的账户，且条目命名了变量 | 保存中继 API 密钥的环境变量名 |
| `entries[].state` | 字符串 | 总是 | 对应 relay 的状态，没有 Broker 运行或无对应项时为空 |
| `entries[].user` | 字符串 | 已应答的对应 relay | 该中继用户的名称 |
| `entries[].connections` | 整数 | 已应答的对应 relay | 该用户的中继连接数 |
| `entries[].connection_limit` | 整数 | 已应答的对应 relay | 该用户的中继连接数上限 |
| `entries[].detail` | 字符串 | 总是 | 对应 relay 的 detail，没有时为空 |
| `entries[].obsolete_fields` | 字符串数组 | 有 `relays.yaml` 读权限的账户，且表格为该条目打印 `ignored:` 行 | 那些行报告的键名 |

不带 `--json` 时文本输出、标准错误与退出码完全相同。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

- `--dir <dir>` 在持有目录锁的情况下读取持久化目录 `<dir>` 的 `relays.yaml` 中的条目，四个实时列都是 `-`，并输出一行 `No Broker is running; the relay entries are shown with no state.`。带 `--json` 时，`level` 为 `embedded`，`file` 为 `<dir>/relays.yaml`，每个条目都没有实时状态：`state` 与 `detail` 为空，并省略 `user`、`connections` 与 `connection_limit`。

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

会话运行期间，交互界面接受 `/sendfile <address> <path> [<note>]`、`/accept <offer>`、`/decline <offer>`、`/cancel <offer>` 和 `/files`，作用分别同 `send_file`、`accept_file`、`decline_file`、`cancel_transfer` 和 `list_transfers`；行模式接受这五个操作。每个 offer 都要等 `/accept` 或 `accept_file`，接收到的文件写入会话工作目录下的 `.peers-received`，或 `files.receive_dir` 指定的目录。文件传输通知显示为来自 `peers file transfer` 的消息。[在终端里和 Agent 聊天]({{< relref "/docs/guides/chat" >}}) 介绍这些命令、行模式的记录，以及接收到的文件落在哪里。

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

## peers address

```
peers address <name> [flags]
```

打印本 Broker 为名为 `<name>` 的 Agent 渲染的不带消歧标识的发送方字段，该 Agent 位于本 Broker 上，或位于 `--broker` 指定的已配对 Broker 上：`<name>@<alias>#<指纹的前 12 位小写十六进制数字>`，后跟一个换行。名字按 Agent 登记时的方式规范化。它是本 Broker 为名字无需消歧标识的同名 Agent 向本地收件人显示的字段。命令不查阅任何名册、归属或登记状态，所以一个 Broker 上有两个 Agent 使用同一个名字，或这个名字归另一个账户所有时，收件人看到的字段带消歧标识，与打印的字段不同。带 `--broker` 时，它给出本 Broker 上的收件人看到的字段，对象是值所指已配对 Broker 上的 Agent；对其他 Broker 上的收件人看到什么不作说明。

- `--broker <alias or fingerprint prefix>` 打印该值指定的已配对 Broker 上某个 Agent 的字段，即本 Broker 上的收件人看到的字段。值可以是一个别名，按原样精确匹配；也可以是 8 至 64 位十六进制数字，不区分大小写地按指纹前缀匹配；同时是别名和前缀的值两种方式都匹配。候选只包括已配对的 Broker，所以本 Broker 自己永远不会被匹配到；要打印本 Broker 的字段，省略这个选项。值匹配不到任何已配对 Broker 时以退出码 2 结束，输出 `no paired Broker has the alias or fingerprint "<value>"; peers broker list shows the paired Brokers`；匹配到多个时以退出码 2 结束，按指纹排序，每个匹配写成 `<alias> (<fingerprint>)`。
- `--json` 把结果作为一份 JSON 文档输出，而不是这一行（见下）。

命令选择 Broker 的方式与 `broker` 命令相同：先选本账户运行中的用户级 Broker，再选本账户可用的系统级 Broker。

命令拒绝时不向标准输出写任何内容，把原因写到标准错误。名字无效、经署名清洗后发生变化、结尾看起来像消歧标识，或者使字段超过 64 个码点或 200 字节时，退出码为 2；`--broker` 的值不是别名或 8 至 64 位十六进制数字时，退出码也为 2；`--broker` 匹配不到任何已配对 Broker 或匹配到多个时同样为 2。连不上任何 Broker、Broker 仅诊断降级或不上报指纹、本 Broker 或已配对 Broker 上报空别名或无效别名，以及 Broker 返回其他错误时，退出码为 1。用法错误在原因行之后还会输出 `Run 'peers address --help' for usage.`。

带 `--json` 时，命令写一份文档，第一个成员是 `format`：

```json
{"format":1,"name":"api-worker","sender_field":"api-worker@hostA#cdcdcdcdcdcd","broker":{"alias":"hostA","fingerprint":"cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd","local":true}}
```

文档给出 `format`、`name`、`sender_field` 和 `broker`：

| 成员 | 类型 | 何时出现 | 含义 |
|---|---|---|---|
| `format` | 整数 | 总是 | `1` |
| `name` | 字符串 | 总是 | 规范化后的 Agent 名字 |
| `sender_field` | 字符串 | 总是 | 不带消歧标识的发送方字段 |
| `broker` | 对象 | 总是 | 字段所反映视角的 Broker |
| `broker.alias` | 字符串 | 总是 | 所用别名：本 Broker 的别名，或本 Broker 显示已配对 Broker 用的别名，对端没有上报别名时即其 12 位指纹前缀 |
| `broker.fingerprint` | 字符串 | 总是 | Broker 的身份指纹，64 个小写十六进制数字 |
| `broker.local` | 布尔值 | 总是 | 本 Broker 为 `true`，已配对 Broker 为 `false` |

## peers update

```
peers update [flags]
```

安装最新的正式发布版本，并更新执行命令的账户所属的级别：root 更新系统级，其他账户更新自己的用户级。命令按新格式重写该级别的服务定义，重启开始时正在运行的服务；后面的步骤失败时，把二进制与服务定义一起回滚。

命令只安装比当前版本更新的正式发布版本：草稿与预发布一律忽略，不能指定版本，也不会降级。要安装指定版本，可以给安装脚本加上 `--version`；见[用一条命令安装]({{< relref "install.md" >}}#用一条命令安装)。

- `--yes`（`-y`）跳过确认问题。不给时，命令在标准错误上问 `Update? [y/N] `，输入 `y` 或 `yes`（不区分大小写）就继续；其他回答会输出 `Update canceled; nothing was changed.`，以退出码 0 结束。标准输入不是终端时，没有 `--yes` 命令就失败，以退出码 1 结束。
- 用法错误以退出码 2 结束，其余失败以退出码 1 结束。更新成功、已是最新与取消更新以退出码 0 结束。更新后重启的 Broker 处于降级运行时，以退出码 3 结束，并输出 `The Broker is running degraded; run [sudo ]peers-broker status to see why and how to fix it.`

命令输出的版本都不带前导 `v`。命令只作用于一个级别，不会停止、重启或重写另一级的服务，即使那个服务启动的是同一个二进制。

步骤依次为：

1. 在任何下载之前拒绝以下情形：二进制不是正式发布版本；执行者不是 root，而二进制正是系统级服务定义启动的文件；该级别已安装的某个定义启动的是另一个二进制；目标目录不接受执行者新建文件；macOS 上当前会话无法重启正在运行的用户级服务；该级别的更新锁被占用。
2. 取得该级别的更新锁。
3. 查询最新的正式发布版本。不比当前版本新时，输出 `peers <current> is up to date`，以退出码 0 结束；该级别有正在运行的服务报告的版本比磁盘上的二进制旧时，再输出 `The <level>-level Broker service runs peers <old>; restart it with [sudo ]peers-broker restart.` 以 root 运行时，命令随后还会输出步骤说明之后那段介绍的、关于其他账户用户级服务的提示行。
4. 询问确认，除非给了 `--yes`。
5. 在二进制旁保存一个硬链接，并在内存中保存该级别每个已安装定义的字节与权限模式。
6. 下载发布包与 `checksums.txt`，校验发布包，取出二进制并运行它的 `--version`。
7. 把新二进制改名覆盖目标文件。
8. 运行 `<target> internal post-update`，把该级别每个已安装的定义按新格式重写，中继服务的定义只在中继的配置设置了 `relay.address` 时整体重写，没有设置时只重写它的启动命令；已停止服务的定义也会重写，服务仍旧停止。systemd 的 drop-in 保留，plist 的 `EnvironmentVariables` 带过去。这一步最长 30 秒。
9. Linux 上检查服务管理器已加载每个重写后的定义。
10. 重启开始时正在运行的每个服务，彼此之间不等待。
11. 从最后一次重启返回起最多等 60 秒，直到每个重启过的服务报出新版本。
12. 删除备份链接，输出结果。以 root 运行时，命令随后还会输出步骤说明之后那段介绍的、关于其他账户用户级服务的提示行。

以 root 运行时，在成功那几行之后或已是最新那一行之后，命令会为其他账户的每个用户级 Broker 服务或中继服务定义输出一行，只要该定义以本发行版不再接受的命令路径启动系统级安装的二进制：

```text
The user-level <kind> service of account <account> starts <binary> with a command path the installed release no longer accepts; it fails at its next start until <account> runs <program> install.
```

`<kind>` 是 `Broker` 或 `relay`，`<binary>` 是定义里写的路径，其中的制表符、换行、行分隔符与段落分隔符显示为空格，其余控制字符、Unicode 格式字符与非法 UTF-8 按码点转义，定义因此写不出打到 root 终端的控制序列，`<program>` 是 `peers-broker` 或 `peers-relay`。没有符合条件的定义时不出任何行。某个定义或账户列表读不了时，命令在标准错误上加一行 `peers update: …` 说明，结果与退出码都不变。这项检查只读定义，不改任何账户的文件或服务，最多运行 10 秒。由本版本之前的发行版执行的更新，例如从 v0.10.0 更新，不会输出这样的行，之后请再运行一次 `sudo peers update`。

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
The <level>-level relay service runs peers <old>; restart it with [sudo ]peers-relay restart.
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

级别确定后，命令先输出 `Removing the <level>-level installation.`。卸载服务的步骤输出与 [peers-broker remove]({{< relref "docs/reference/cli-broker" >}}#peers-broker-remove) 相同的一行：`Removed the <level>-level Broker service (<name>).`，`<name>` 在 Linux 上是 `peers.service`，在 macOS 上是 `io.github.wangzw.peers`；该级别没有服务时输出 `No Broker service is installed at the <level> level; nothing was removed.`。

命令先移除该级别的中继服务，再移除 Broker 服务；每个服务输出 [peers-relay remove]({{< relref "docs/reference/cli-relay" >}}#peers-relay-remove) 对该类服务给出的已移除那一行或无需移除那一行。`--purge` 还会删除中继的配置文件、用户及密钥文件、数据目录与中继的 drop-in 目录；中继 API 密钥在新安装后不再有效。`relay.data_dir` 指定在 purge 删除路径之外的数据目录会保留，命令打印 `kept the relay data directory <dir>: relay.data_dir in <config file> names it, and --purge removes only <default data dir>`；位于这些路径之内的目录（例如系统级 `/etc/peers` 下、用户级 `~/.peers` 下的目录）会随它们一起删除。系统级下，`--purge` 还会删除 `/var/lib/peers-relay/`，Linux 上还有 `/run/peers-relay/`，macOS 上还有 `/var/log/peers-relay/`，并在中继账户和组由本次安装创建时一并删除它们，输出 `removed account peers-relay` 与 `removed group peers-relay`；安装之前就存在的账户和组会保留。不加 `--purge` 时中继的文件全部保留；`peers-relay remove` 只移除中继服务。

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

部分参数支持动态补全：`broker disconnect` 只在恰好一个已配对 Broker 上报某个别名时给出该别名，并给出每个已配对 Broker 的完整指纹；`peers-broker config get` 与 `peers-broker config set` 给出配置键，`peers relay change` 与 `peers relay remove` 给出它们所操作文件中的中继条目名，`completion` 给出 shell 名。中继条目补全读取命令所操作的那个文件，文件不存在或读不了时不给任何候选。

## peers mcp

```
peers mcp --agent-type <claude-code|codex|opencode> [--embedded-broker [--persist-dir <absolute path>] [--relay <name>=<address>[,register=<true|false>][,trust_self_signed=<true|false>]]...]
```

在进程的标准输入与标准输出上运行 MCP 服务：它服务一个 Claude Code 或 Codex 会话，或启动它的 opencode 进程里的每个 opencode 会话。agent 程序按 MCP 注册启动这个进程，通常不必手动运行。这个命令不出现在帮助列表里。本账户有用户级 Broker 在运行时，会话使用这个用户级 Broker；否则，本账户有权连接系统级 Broker 时，会话使用系统级 Broker。选择规则与相关设置见[运行系统级 Broker]({{< relref "/docs/guides/system-broker" >}})。正在运行的用户级 Broker 优先于系统级 Broker；在能使用系统级 Broker 的账户上安装用户级服务，这些账户的会话就会改连用户级 Broker，不再使用系统级 Broker。没有 Broker 可用时，工具调用返回说明下一步怎么做的错误，详见 [FAQ 的没有 Broker 一问]({{< relref "/docs/faq" >}}#没有-broker-在运行时会怎样)。

- `--agent-type` 必填，指明这个服务适配的 agent 程序。它的值是 `claude-code`、`codex` 和 `opencode`。不带这个选项，或它的值不受支持时，命令会打印一条指出受支持值的错误，并以退出码 2 结束。
- `--embedded-broker` 在本进程内运行一个嵌入式 Broker，取代对本账户用户级或系统级 Broker 的选择。这个 Broker 不监听任何 TCP 地址，也没有本地套接字。
- `--persist-dir` 指定嵌入式 Broker 的持久化目录，必须是绝对路径。不给出时，嵌入式 Broker 把所有记录都留在内存里。运行嵌入式 Broker 的会话从不发送持久化目录下的文件，无论 `files.never_send` 怎么写。
- `--relay` 为嵌入式 Broker 添加一个中继条目，写作 `<name>=<address>`，后面可选跟 `[,register=<true|false>]` 与 `[,trust_self_signed=<true|false>]`。这个选项可以重复给出；选项顺序就是条目顺序，`register` 默认为 true，`trust_self_signed` 默认为 false。

嵌入式 Broker 只从自身进程的环境变量读取条目的中继 API 密钥：`--relay` 选项给出的条目读取 `PEERS_RELAY_API_KEY_<NAME>`，其中 `<NAME>` 是条目名的大写形式，`-` 换成 `_`（条目 `ci-relay` 读取 `PEERS_RELAY_API_KEY_CI_RELAY`）；持久化目录里保存的条目读取其 `api_key_env` 命名的变量，由 `--relay` 选项保存的条目这个名字相同。给出持久化目录时，条目以该 `api_key_env` 保存在那里，永不保存密钥，而且只在条目发生变化时才写文件。这些变量在启动时读取一次，随后从进程环境里删除，子进程不会继承它们；密钥也绝不出现在命令行上，因为主机上每个账户都能在进程列表里看到命令行。不带 `--embedded-broker` 时，不读取也不删除任何这类变量。

带 `--embedded-broker` 时，嵌入式 Broker 在启动时读取一次 `PEERS_PAIR_ADDRESS` 与 `PEERS_PAIR_KEY`，并把这两个变量都从进程环境中删除，子进程不会继承它们。地址采用 `connect_broker` 接受的写法。嵌入式 Broker 启动后以拨号方身份配对一次；持久化目录里已经持有在该地址配对过的对端时跳过这次尝试（从名片添加的对端不算），并按照[配对提示]({{< relref "/docs/reference/mcp-tools" >}}#配对提示)所述报告结果，在配对结果已知之前发起的第一次工具调用会等待配对结果，最多等 `link.dial_timeout`。只设置了其中一个变量，或其中一个为空时，它不发起尝试，并报告缺失或为空的那个变量。不带 `--embedded-broker` 时，这两个变量都不读取，也不删除。

不带 `--embedded-broker` 或带 `--embedded-broker=false` 却给出 `--persist-dir` 或 `--relay`，`--persist-dir` 是相对路径或重复给出，`--relay` 规格格式不对，都属于用法错误。嵌入式 Broker 启动失败则不然，这类失败会出现在每次工具调用里，会话的模型与用户都能读到，包括条目命名的变量未设置、为空或取值不符合格式（无论条目来自 `--relay` 选项还是已保存）、密钥不符合中继 API 密钥格式、条目名重复、地址无法规范化、设为 register 的条目超过四个，以及持久化目录的 `relays.yaml` 保存了中继 API 密钥。

用法错误以退出码 2 结束；运行服务失败以退出码 1 结束。

## 隐藏命令

二进制里还有一些 `peers -h` 不列出的命令。它们服务于安装过程，不供使用，不要手动运行。

`peers internal post-update` 是 `peers update` 替换自身之后，在新二进制里运行的那一步。它不带参数，作用于执行它的账户所属的级别，按本二进制的格式重写该级别每个已安装的服务定义；中继服务的定义只在中继的配置设置了 `relay.address` 时整体重写，没有设置时只重写它的启动命令。它不启动、停止、启用或禁用任何服务。它拒绝 `--system` 与 `--user`，无论单独给出还是用 `=` 附值；其他写成 `--name=value` 的选项一律忽略；位置参数是用法错误。用法错误时它退出码为 1，与其余命令的 2 不同。没有这个子命令的二进制以退出码 2 结束，`peers update` 会把它当作没有 post-update 步骤。
