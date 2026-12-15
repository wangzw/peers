---
title: 中继管理命令
weight: 4
description: "peers-relay 程序运行中继服务，并管理它的用户与 API 密钥。"
---

`peers-relay` 运行中继服务，安装、控制并检查它，并管理它的用户与 API 密钥。它是 `peers` 二进制的一个程序名，通过旁边的 `peers-relay` 链接选择。运行 `peers-relay -h`、`peers-relay --help` 或 `peers-relay help` 打印下面的用法。每个命令也都接受 `-h` 与 `--help`。不带参数运行 `peers-relay` 会把用法打印到标准错误并以退出码 2 结束。用法错误同样以退出码 2 结束。

```
peers-relay runs the relay service, installs, controls and inspects it, and manages its users and API keys.

Usage:
  peers-relay [flags]
  peers-relay [command]

Service:
  install     Install the relay service
  remove      Remove the relay service
  restart     Restart the relay service
  run         Run the relay in the foreground
  start       Start the relay service
  status      Show the status of the relay service
  stop        Stop the relay service

Users and keys:
  key         Manage the relay API keys
  user        Manage the relay users

Configuration:
  config      Read and change the relay configuration

Flags:
  -h, --help      help for peers-relay
      --version   print the version and exit

Use "peers-relay [command] --help" for more information about a command.
```

## peers-relay --version

打印 `peers <version>` 后退出。未用链接器参数写入版本的二进制报告 `peers dev`。

## peers-relay

```
peers-relay [flags]
peers-relay [command]
```

管理本主机中继的用户与密钥文件中的中继用户和中继 API 密钥。每个命令只编辑一个级别的文件，不与任何进程通信：root 与中继账户作用于系统级文件 `/etc/peers/relay-users.yaml`，其中只有 root 能改它；其他账户作用于自己的用户级文件 `~/.peers/relay-users.yaml`。没有命令接受级别选项；以 root 运行时不读取主目录。命令出现在 `peers-relay --help` 的 `Users and keys:` 分组中。正在运行的中继通过监视文件获知改动。每个修改命令都会说明它作用于哪个级别、改了哪个文件。`peers-relay key issue`、`peers-relay key revoke`、`peers-relay user disable`、`peers-relay user enable`、`peers-relay user remove` 与 `peers-relay user add --issue-key` 还会等到同一级别正在运行的中继采用该改动之后才返回，因此命令返回时改动已经生效；中继在 10 秒内没有确认时，命令以退出码 1 结束。

命令有 `user add`、`user list`、`user disable`、`user enable`、`user remove`、`key issue`、`key list` 与 `key revoke`。其中没有任何命令启动、停止或监督中继，这些由 `peers-relay run`、`install`、`remove`、`start`、`stop`、`restart` 与 `status` 负责。

部分参数支持动态补全：`user disable`、`user enable`、`user remove`、`key issue` 与 `key list` 给出中继用户名，`key revoke` 给出未吊销密钥的 id，`config get` 与 `config set` 给出固定配置键。用户与密钥相关的补全读取命令本身读取的同一个用户及密钥文件；文件不存在或读不了时不给任何候选。

用户与密钥文件不存在时失败，输出 `no <level>-level relay is installed for this account: <path> does not exist; install one with peers-relay install`，系统级的命令在 `peers-relay` 前带 `sudo`。列表命令读不了文件时输出 `cannot read <path>: permission denied`；修改命令写不了文件时输出 `cannot change <path>: permission denied`，且文件保持不变。修改命令发现文件是符号链接时输出 `cannot change <path>: the file is a symbolic link to <target>; peers-relay replaces only a regular file`。替换时保不住文件的属主、属组或模式时输出 `cannot change <path>: cannot give the new file the owner <owner>, group <group> and mode <mode> of the file it replaces: <cause>`；创建不了临时文件时输出 `cannot change <path>: cannot create a file in <directory>: <cause>`；另一个写者连续三次替换了文件时输出 `cannot change <path>: another writer kept replacing it; try again`。修改命令用新文件替换旧文件，新文件保留属主、属组与模式，不携带 ACL。其余失败各自打印自己的错误文本：未知用户或密钥 id、名称已存在，或者名称、备注不符合用户与密钥文件的规则。

本页有多个命令接受 `--json`。带上它时，命令向标准输出写一份紧凑的单行 JSON 文档，标准输出上别无他物，文档的第一个成员是值为 1 的 `format`。在同一 format 之内，版本只会新增成员、枚举词和状态值；删除或重命名成员、改变成员的类型、单位或含义、或省略一个一直存在的成员，都是破坏性变更。标准错误和退出码与不带 `--json` 的同一运行一致，不写错误对象。命令以退出码 0 结束时文档是完整的；`peers-relay status` 所述的退出码 1 状态里也完整。字符串按原样写出，不做文本输出那样的清洗：`\n`、`\r`、`\t`、`\b`、`\f` 保留短转义，其余控制字符或格式字符写成 `\uXXXX`，U+FFFF 以上的字符写成代理对。中继 API 密钥及其哈希都不会写出。下面各小节说明各命令的选项与文档。

退出码：成功为 0，包括什么也没改的 `disable` 与 `enable`；任何失败为 1；用法错误为 2。

## peers-relay user add

```
peers-relay user add <user> [flags]
```

创建启用的中继用户，不带任何中继 API 密钥，并输出 `Created relay user <user> in the <level>-level relay's users file <path>.` 不带 `--issue-key` 时不等中继采用。

带 `--issue-key` 时还为这个新用户签发一个密钥：在上面的行之后输出 `peers-relay key issue` 的各行（带或不带 `--key-file`）：首行、密钥或 `Wrote …` 一行、说明 Broker 怎样连到本中继的提示，最后是采用行。不带 `--issue-key` 时使用 `--key-note` 或 `--key-file` 是用法错误：`--key-note applies only with --issue-key` 或 `--key-file applies only with --issue-key`。

- `--note <text>` 为用户记录一条备注，由 `peers-relay user list` 显示。
- `--issue-key` 在同一步中为新用户签发一个中继 API 密钥。
- `--key-note <text>` 为签发的密钥记录一条备注；仅与 `--issue-key` 一起使用。
- `--key-file <path>` 把签发的密钥写入一个新文件而不是显示它；仅与 `--issue-key` 一起使用。

用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers-relay user list

```
peers-relay user list [flags]
```

先输出一行，说明用户与密钥文件的位置以及用量各列的来源，然后输出表格，列为 `NAME`、`STATE`（`enabled` 或 `disabled`）、`KEYS`（未撤销的中继 API 密钥数量）、`REGISTRATIONS`（该中继用户持有的中继注册数）、`CONNECTIONS`（它打开着的中继连接数）、`SENT`（它已发出的载荷字节数，用二进制单位）、`QUOTA` 与 `NOTE`，按名称排序；中继运行时，设有流量配额的中继用户在 `QUOTA` 一列按二进制单位显示 `<used> / <quota>`，没有配额的以及中继没在运行时写 `-`。备注为空时写 `-`。没有任何用户时，在首行之后输出 `Relay users: none`。

中继运行时，首行为 `Relay users in the <level>-level relay's users file <path>:`，`REGISTRATIONS`、`CONNECTIONS`、`SENT` 与 `QUOTA` 取自它的状态记录；记录里没有列出的用户，这几列都写 `-`。中继没在运行时，`REGISTRATIONS`、`CONNECTIONS` 与 `QUOTA` 为 `-`，`SENT` 取自已保存的用量，已保存的用量里没有该用户或尚未保存过用量时写 `0 B`；此时首行是 `Relay users in the <level>-level relay's users file <path> (the relay is not running; usage as saved at <saved_at>):`、`Relay users in the <level>-level relay's users file <path> (the relay is not running; no usage saved yet):` 与 `Relay users in the <level>-level relay's users file <path> (usage not shown: <reason>):` 三者之一。状态记录、用量文件或配置文件读不出来，或者 `relay.data_dir` 的值无效时，用量各列都写 `-`，这不算命令失败。

带 `--json` 时，命令改为输出一行 JSON 文档，不再输出表格，最前面的成员是 `"format": 1`：

```json
{"format":1,"level":"system","users_file":"/etc/peers/relay-users.yaml","usage":{"source":"running"},"users":[{"name":"alice","state":"enabled","keys":2,"note":"home lab","registrations":2,"relayed_connections":1,"bytes_sent":4096,"quota":10485760,"quota_used":4096,"quota_resets_at":"2027-01-01T00:00:00Z"}]}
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
| `users[].quota` | 数字 | 见下文 | 该用户一个配额周期内可发送的载荷字节数；仅在来源为正在运行的中继且该用户设有流量配额时出现。 |
| `users[].quota_used` | 数字 | 见下文 | 该用户当前配额周期内已发送的载荷字节数；与 `quota` 同时出现。 |
| `users[].quota_resets_at` | 字符串 | 见下文 | 该用户当前配额周期结束的时间，RFC 3339 UTC；与 `quota` 同时出现。 |

用量来源给不出的数值会被省略，绝不写成 `0`。中继运行时，`registrations`、`relayed_connections` 与 `bytes_sent` 取自它的状态记录，记录里没有列出的用户一个都没有；`quota`、`quota_used` 与 `quota_resets_at` 只在用户设有流量配额时出现。中继没在运行时，`registrations`、`relayed_connections` 与这三个配额成员省略，`bytes_sent` 取已保存的值；已保存的用量里没有该用户或尚未保存过用量时，该值为 `0`。用量不可用时，这些都不出现。

- `--json` 把结果作为一行 JSON 文档输出，不再输出表格。

除 `-h`/`--help` 与 `--json` 外没有选项。需要用户与密钥文件的读权限。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers-relay user disable

```
peers-relay user disable <user> [flags]
```

把中继用户的 `disabled` 置位，并输出 `Disabled relay user <user> in the <level>-level relay's users file <path>.` 随后输出 `The running <level>-level relay (pid <pid>) has adopted the change; the keys of relay user <user> are refused now.` 或 `No <level>-level relay is running; the change takes effect when the relay starts.` 中继在 10 秒内没有确认改动时，命令以退出码 1 结束，输出 `cannot confirm that the running <level>-level relay (pid <pid>) adopted the disabling of relay user <user>: <reason>; Brokers using the user's keys may keep working until the relay adopts the file`。用户已经禁用时不做改动，输出 `Relay user <user> is already disabled; the <level>-level relay's users file <path> was not changed.` 两种情况都以退出码 0 结束；什么也没改时不等采纳。

除 `-h`/`--help` 外没有选项。需要用户与密钥文件的写权限。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers-relay user enable

```
peers-relay user enable <user> [flags]
```

清除中继用户的 `disabled` 标志，并输出 `Enabled relay user <user> in the <level>-level relay's users file <path>.` 随后输出 `The running <level>-level relay (pid <pid>) has adopted the change; the active keys of relay user <user> are accepted now.` 或 `No <level>-level relay is running; the change takes effect when the relay starts.` 中继在 10 秒内没有确认改动时，命令以退出码 1 结束，输出 `cannot confirm that the running <level>-level relay (pid <pid>) adopted the enabling of relay user <user>: <reason>; the user's keys stay refused until the relay adopts the file`。用户已经启用时不做改动，输出 `Relay user <user> is already enabled; the <level>-level relay's users file <path> was not changed.` 两种情况都以退出码 0 结束；什么也没改时不等采纳。

除 `-h`/`--help` 外没有选项。需要用户与密钥文件的写权限。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers-relay user remove

```
peers-relay user remove <user> [flags]
```

删除中继用户及其全部中继 API 密钥，并输出 `Removed relay user <user> from the <level>-level relay's users file <path>.` 该用户只有一个密钥时，句子为 `Removed relay user <user> and its relay API key from …`；多于一个时，句子为 `Removed relay user <user> and its <n> relay API keys from …`。随后输出 `The running <level>-level relay (pid <pid>) has adopted the change; the keys of relay user <user> are refused now.` 或 `No <level>-level relay is running; the change takes effect when the relay starts.` 中继在 10 秒内没有确认改动时，命令以退出码 1 结束，输出 `cannot confirm that the running <level>-level relay (pid <pid>) adopted the removal of relay user <user>: <reason>; Brokers using the user's keys may keep working until the relay adopts the file`。

除 `-h`/`--help` 外没有选项。需要用户与密钥文件的写权限。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers-relay key issue

```
peers-relay key issue <user> [flags]
```

为中继用户生成一个中继 API 密钥，把它的哈希存入用户与密钥文件，并等到同一级别正在运行的中继采用它。成功时输出密钥、一段说明 Broker 怎样用它连到本中继的提示，以及采用行：

```text
Issued relay API key <id> to relay user <user> in the <level>-level relay's users file <path>.
prk_…
This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:
  peers relay add <name> --address <address> --key-file - --trust-self-signed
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
- 文件没有设置 `relay.address` 时不输出命令，提示只有一行 `This key is not shown again. This relay has no relay.address yet and serves nothing; set relay.address in <config path> and restart it, then run peers relay add on the Broker's host.`
- 文件读不了、解析不了，或者其中的 `relay.address` 或 `relay.tls` 取值不合法时，提示只有一行 `This key is not shown again. Cannot read <config path>: <cause>; run peers relay add on the Broker's host with the relay.address and relay.tls of that file.`

等待在中继的状态记录报告已采用该文件时结束，最长 10 秒。未在时限内确认采用、命令被中断，或者读不了状态记录时，采用行之前的行仍会输出（首行、密钥或 `Wrote …` 一行，以及提示），命令以退出码 1 结束，输出 `cannot confirm that the running <level>-level relay (pid <pid>) adopted relay API key <id>: <reason>; a Broker that presents the key before the relay adopts it stops using the relay until its configuration changes or it restarts`；没有读到任何记录时省略 `(pid <pid>)`。

不带 `--key-file` 时密钥单独占第二行；只有不带 `--key-file` 的 `peers-relay key issue` 与不带 `--key-file` 的 `peers-relay user add --issue-key` 会输出密钥。给已禁用的用户签发密钥是允许的。

带 `--key-file <path>` 时密钥改写入一个新文件：输出首行，然后 `Wrote relay API key <id> to <path>.`，再输出提示和采用行，不出现密钥。这时提示以 `To connect a Broker that speaks relay protocol version 2, run on its host:` 开头，命令行以 `--key-file <path>` 结尾，自签名中继在其后再加 ` --trust-self-signed`，下一行是 `after copying <path> to that host with mode 0600.`，单行形式不带开头的 `This key is not shown again. `。文件以模式 0600 创建，属主是运行命令的账户。文件已存在时命令失败，输出 `cannot write the relay API key to <path>: the file exists; no key was issued`；创建或写入时的其他失败输出 `cannot write the relay API key to <path>: <cause>; no key was issued`，并且不签发密钥。用户文件没有被改动时，替换失败会删除密钥文件。用户文件已经改动、只是目录没能同步时，密钥保留：带 `--key-file` 时文件保留，不带时照常输出密钥，两种情况下其后都照常输出提示；命令先报告密钥的 id，然后以退出码 1 失败，输出 `<path> was changed, but its directory <directory> could not be synced: <cause>`。

- `--note <text>` 为密钥记录一条备注，由 `peers-relay key list` 显示。
- `--key-file <path>` 把密钥写入一个模式为 0600 的新文件而不是显示它。

用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers-relay key list

```
peers-relay key list [<user>] [flags]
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

## peers-relay key revoke

```
peers-relay key revoke <key id> [flags]
```

把一个中继 API 密钥标记为已撤销；该密钥仍会由 `peers-relay key list` 列出并带上状态，中继会拒绝它。命令输出 `Revoked relay API key <id> of relay user <user> in the <level>-level relay's users file <path>.`，随后输出 `The running <level>-level relay (pid <pid>) has adopted the revocation; the key is refused now.` 或 `No <level>-level relay is running; the change takes effect when the relay starts.` 中继在 10 秒内没有确认改动时，命令以退出码 1 结束，输出 `cannot confirm that the running <level>-level relay (pid <pid>) adopted the revocation of relay API key <id>: <reason>; Brokers using the key may keep working until the relay adopts the file`。密钥已经撤销时输出 `Relay API key <id> of relay user <user> is already revoked; the <level>-level relay's users file <path> was not changed.`，以退出码 0 结束，不等采纳。id 先转成小写再比较。参数若是中继 API 密钥的形状则会被拒绝，密钥值不会被回显。

除 `-h`/`--help` 外没有选项。需要用户与密钥文件的写权限。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers-relay config list

```
peers-relay config list [flags]
```

打印中继配置文件的各个固定键，取值为文件设置的值或默认值；每项先打印 `<key> = <value>` 一行，下一行是缩进四个空格的键描述；按 `key` 排序。文件设置的每个 `user_limits.<user>.<limit>` 也会列出，按同样的键序。推导得到的默认值打印其实际取值：`relay.listen` 为中继绑定的地址，`relay.data_dir` 为该级别的数据目录，`limits.control_connections` 为 `limits.registrations` 的四倍。地址按规范形式打印，带端口。空值打印 `-`，时长用 Go 的形式如 `10s`，布尔值写成 `true` 或 `false`，整数按十进制，列表写成 `[127.0.0.1, 10.0.0.0/8]`。

用户级文件为 `~/.peers/relay.yaml`，系统级为 `/etc/peers/relay.yaml`；命令读取运行它的账户所在级别的文件，需要对它有读权限；没有权限时命令失败，输出 `<path>: permission denied`。文件不存在时命令失败，输出 `<path>: the relay configuration file does not exist; run peers-relay install to create it`。加载器会拒绝的文件让命令失败，并按文件顺序列出每一个错误。

- `--json` 把结果打印成一个 JSON 文档，不再逐行打印：`{"format":1,"entries":[...]}`，`format` 在最前，`entries` 按 `key` 排序。每项有 `key`、`type`（`string`、`bool`、`int`、`duration` 或 `string_list`）和该 JSON 类型的 `value`；时长用 Go 的形式（`10s`），空字符串列表写成 `[]`。例如：

```json
{"format":1,"entries":[{"key":"log.level","type":"string","value":"debug"},{"key":"relay.trusted_gateways","type":"string_list","value":["127.0.0.1"]}]}
```

用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers-relay config get

```
peers-relay config get <key> [flags]
```

打印指定的配置项：先打印 `<key> = <value>` 一行，下一行是缩进四个空格的键描述；取值写法与 `peers-relay config list` 相同；地址按规范形式打印，带端口。未知的键会失败。已废弃的键 `relay.tls_cert_file` 与 `relay.tls_key_file` 会失败，并指出该键已不再使用。shell 补全会给出固定键。需要对所在级别配置文件的读权限，规则见 `peers-relay config list`。

- `--json` 打印与 `peers-relay config list` 相同的文档，只含一项。例如：

```json
{"format":1,"entries":[{"key":"relay.address","type":"string","value":"relay.example.test:17444"}]}
```

用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers-relay config set

```
peers-relay config set <key> <value> [flags]
```

修改中继配置文件的一个键。命令把 `value` 解析为一个 YAML 值：整数键取整数，时长键取 `15m` 这样的时长，布尔键取 `true` 或 `false`，`relay.trusted_gateways` 取 `[127.0.0.1, 10.0.0.0/8]` 这样的流式序列。它编辑 YAML 文档，因此文件保留注释和键的顺序，模板中注释掉的键会在原位置取消注释。写入前它用中继自己的加载器校验整个结果；加载器拒绝的键或值会失败，列出每一个错误，文件保持不变。它原子地替换文件，保留其属主、属组与权限（用户级为 `0600`，系统级为 root、属组 `peers-relay`、权限 `0640`）。改动会改变生效的监听地址时，命令先像 `peers-relay install` 那样绑定再关闭以探测该地址，地址无法绑定时按安装命令的措辞拒绝，文件保持不变；地址未变时不探测，所以正持有该端口的中继不会让这次设置失败。

成功时输出 `Changed <key> in the <level>-level relay configuration file <path>: <old> -> <new>`。对于只在下次启动时生效的 `relay.address`、`relay.tls`、`relay.listen` 与 `relay.data_dir`，把值改成不同的值时会再输出一行：`The change applies at the next start of the relay service; restart it with peers-relay restart.` 然后不等待就返回。其余每个键在中继运行期间生效；写入后，命令最多等待 10 秒，直到运行中的中继在状态记录里报告已采用新文件，因此返回时改动已经生效。中继采用改动后，命令再输出一行：`The running <level>-level relay (pid <pid>) has adopted the change.` 没有中继运行，或中继因未设置 `relay.address` 而处于保留状态、不提供服务时，等待立即结束，也不输出这一行。中继在 10 秒内没有确认采用时，命令以退出码 1 结束，失败文本与 `user` 和 `key` 命令的相同。

命令需要对配置文件的写权限：用户级为账户自己的文件，系统级为 root 的文件，所以系统级的 `config set` 以 root 运行。shell 补全会给出固定键。文件不存在时命令失败，并提示 `peers-relay install`；文件是符号链接时命令会拒绝它；无法保留文件的属主、属组或权限时命令失败，且什么都不替换。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers-relay run

```
peers-relay run [flags]
```

在前台运行执行者所在级别的中继服务，直到收到 `SIGINT` 或 `SIGTERM`。服务定义以这种方式启动中继。中继账户运行系统级中继，中继配置设置了 `relay.address` 时 root 会被拒绝，并输出 `a system-level relay runs as account peers-relay; start the service with sudo peers-relay start, or run it in the foreground with sudo -u peers-relay peers-relay run`，其他账户运行自己的用户级中继。它的配置文件、用户与密钥文件、数据目录、锁文件和状态记录见[文件与路径]({{< relref "docs/reference/files" >}})。

启动失败按原因使用对应的退出码，并写明出错的配置项或文件：本级别已有另一个中继在运行并持有它的锁时为 3，监听地址不可用时为 4，配置无效时为 5，运行时目录或数据目录不可用时为 8。其余失败以退出码 1 结束，正常停止以退出码 0 结束。用法错误以退出码 2 结束。中继不做降级运行，启动失败即结束。

## peers-relay install

```
peers-relay install [flags]
```

写入并启用中继服务定义，然后立即启动中继。它会等中继报告就绪，最多等 20 秒；超时会使安装失败，给出服务日志的位置，并附上该日志中最后一条 `startup_failed` 记录的原因。它按中继模块的模板生成中继配置文件与用户及密钥文件，属主为执行安装的账户，权限 `0600`；已存在的文件不改动。中继没有管理组：`peers-relay install` 不定义 `--admin-group` 选项，给出它就是未知选项 `unknown flag: --admin-group`，以退出码 2 结束。命令安装执行者所在级别的服务：root 安装系统级中继，其他账户安装自己的用户级中继。没有选项选择级别。

中继服务的汇总如下：

```
peers <version> relay service installed (<level> level, starts at <login|boot> | not started)
  binary:      <path>
  config:      <relay.yaml path> (generated|kept)
  users:       <relay-users.yaml path> (generated|kept)
  run log:     <journalctl command | log file>
  start:       [sudo ]peers-relay start
  stop:        [sudo ]peers-relay stop
  restart:     [sudo ]peers-relay restart
  remove:      [sudo ]peers-relay remove
  uninstall:   [sudo ]peers uninstall
```

`users:` 一行是中继的用户及密钥文件。只有中继配置文件设置了 `relay.address` 时，中继服务才会启动；没有设置时，安装照常写入并注册服务定义，但保持禁用，汇总第一行以 `not started)` 结尾，命令输出下面两行并以退出码 0 结束：

```
The relay service was not started: <config path> does not set relay.address.
Set relay.address there to the host:port Brokers use to reach this relay, then run [sudo ]peers-relay start.
```

安装写入或启用服务之前，会预检本次安装将要使用的监听地址。地址已被占用时，安装失败，不注册服务，错误中给出地址、中继配置文件与 `relay.listen`。对中继来说，地址是 `relay.listen`；未设置时，`self_signed` 下 `relay.address` 没写端口为 `:443`，写了端口为 `:17444`，`off` 为 `127.0.0.1:17444`。在用户级，绑定不了的 1024 以下端口会让安装失败，错误说明用户级中继不能绑定这样的端口。重装时认出自己的服务，先停掉它并最多等 20 秒让它释放地址；地址被别的进程占用时，已安装的服务保持原样。安装失败时写入或启用的服务，不会在开机或登录时自动启动；如果停过原有的服务，错误给出恢复它的命令。

在 Linux 上，命令使用 systemd，运行 `systemctl daemon-reload`、`systemctl enable` 与 `systemctl restart`，用户级服务加 `--user`。在 macOS 上，命令写入并加载 launchd 作业。系统级安装会解析可执行文件路径中的符号链接，把真实路径写进服务定义；它不检查可执行文件及其各级目录的属主或权限。位于临时目录中的可执行文件会被拒绝。

[文件与路径]({{< relref "docs/reference/files" >}})列出服务的文件和位置。

用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers-relay remove

```
peers-relay remove [flags]
```

只停止并卸载已安装的中继服务。二进制、配置、用户及密钥文件与数据目录都保留；要卸载整个安装，用 `peers uninstall`。

命令作用于执行者所在级别：root 卸载系统级中继，其他账户卸载自己的用户级中继。没有选项选择级别。

成功时输出 `Removed the <level>-level relay service (<name>).`，`<name>` 在 Linux 上是 `peers-relay.service`，在 macOS 上是 `io.github.wangzw.peers.relay`。该级别没有中继服务时，命令输出 `No relay service is installed at the <level> level; nothing was removed.` 并照常成功，所以可以重复执行；例外是 root 以外的账户，如果用户级没有中继服务而系统级有，命令以退出码 1 结束，并提示改用 `sudo peers-relay remove`。

用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers-relay start, stop and restart

```
peers-relay start [flags]
peers-relay stop [flags]
peers-relay restart [flags]
```

启动、停止或重启已安装的中继服务。

命令作用于执行者所在级别：root 选系统级中继，其他账户选自己的用户级中继。没有选项选择级别。

成功时输出 `The <level>-level relay service has started.`、`The <level>-level relay service has stopped.` 或 `The <level>-level relay service has restarted.`，`<level>` 为 `user` 或 `system`。

`start` 与 `restart` 会等中继报告就绪，最多等 20 秒；超时会使命令失败，给出服务日志的位置，并附上该日志中最后一条 `startup_failed` 记录的原因。

在 Linux 上，`start` 先启用服务再启动它，所以被先前一次失败禁用的服务会重新在下次开机或登录时启动。`stop` 不禁用服务，下次登录或开机时仍会启动。该级别没有安装中继服务时，命令以退出码 1 结束，输出 `no relay service is installed at the <level> level; install it with [sudo ]peers-relay install`。只有系统级中继服务的账户则输出 `no relay service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers-relay <command>`。

系统级下，如果中继账户不存在，且已安装的中继服务定义以该账户运行，`start` 与 `restart` 以退出码 1 结束，输出 `cannot start the service: the relay account peers-relay does not exist; run sudo peers-relay install to create it`，或开头相同的 `cannot restart the service:`，并且不调用服务管理器。旧版本安装的中继服务定义以 root 运行中继，仍照旧启动与重启。

用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers-relay status

```
peers-relay status [flags]
```

描述执行者所在级别的中继服务：一段头部，以及运行时的地址、TLS 模式、监听地址、数据目录、启动时间、计数与用量。它读取服务管理器与中继的状态记录，完全不连接 Broker。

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
  <user>  <n>            <n>          <bytes>  <used> / <quota>

Update: <available> available (running <version>); run [sudo ]peers update
```

`state` 为 `running (pid <pid>)` 表示中继的状态记录描述了正在运行并对外提供服务的中继；为 `running (pid <pid>), not serving` 表示记录描述的中继因 `listen` 为空而运行、不提供任何服务；为 `running (pid <pid>); its status record cannot be read: <reason>` 表示该级别的某个路径上存在记录、但读取器拒绝了它；为 `starting` 表示服务管理器在运行中继而尚无记录描述它；为 `not running; start it with [sudo ]peers-relay start` 表示已安装但已停止或被禁用。`bytes forwarded:` 行、`memory:` 行与 `Usage` 一节只在中继运行时出现；记录为每个中继用户给出一行 `Usage`，没有中继用户时这一节写作 `Usage: none`。`Usage` 一节里，设有流量配额的中继用户在 `QUOTA` 一列按二进制单位显示 `<used> / <quota>`，没有配额的写 `-`。

`note:` 一行只在记录的 `updated_at` 已超过 30 秒时出现，并给出该时间。`address:` 只在记录带有地址时出现，`tls:` 只在记录带有部署模式时出现：`self_signed`，记录带有有效期时附上生成证书的有效期截止时间；放在网关后面时为 `off`。`listen:` 是绑定的地址。`data dir:` 是运行中的中继所用的数据目录：`relay.data_dir` 指定的目录，或该级别的默认目录。`pending restart:` 只在 `pending_restart` 非空时出现，按记录顺序列出将在下次启动时生效的改动键，各键以 `, ` 连接。`Warnings:` 只在记录带有警告时出现，前面空一行，每条警告一行，按记录顺序排列。`Update:` 只在有可用版本时出现，前面空一行。只有对外提供服务的中继会打印 `address:`、`tls:`、`listen:` 和各计数；运行但不提供服务的中继只打印 `note:`、`version:`、`started:`、`Warnings:` 与 `Update:`；记录读不出来时不打印其余任何行。

中继提供的文字与 Broker 提供的文字按 [Broker 管理命令]({{< relref "docs/reference/cli-broker" >}})页所述的规则同样转义。输出不含证书指纹，没有 `Agents` 或 `Peers` 表，也不列出任何中继用户或密钥。时间按 RFC 3339 UTC 写出。

- `--json` 把结果写成一份 JSON 文档，取代上面的文字。

带 `--json` 时，命令改为写出一个文档，替代上面的文字：标准输出上一行紧凑 JSON，第一个成员为值为 1 的 `format`，遵循上面该标志条目给出的规则：

```json
{"format":1,"service":"relay","level":"system","state":"running","pid":4242,"stale":false,"record":{"pid":4242,"version":"{{< release >}}","started_at":"2026-12-09T10:00:00Z","updated_at":"2026-12-09T10:05:00Z","listen":":17444","address":"relay.example.com:17444","tls":"self_signed","self_signed_not_after":"2027-03-03T00:00:00Z","config_digest":"sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","obsolete_keys":[],"config_error":"","users_error":"","users":2,"keys":3,"connections":5,"unauthenticated":1,"evictions":0,"registrations":4,"pending_dials":0,"relayed_connections":1,"max_relayed_connections":512,"throttled_connections":0,"relay_throttled_connections":0,"bytes_forwarded":1258291,"memory":{"per_relayed_connection":245760},"usage":[{"user":"alice","registrations":1,"relayed_connections":2,"control_connections":3,"bytes_sent":4096,"relayed_connections_opened":0,"throttled_ms":0,"quota":10485760,"quota_used":4096,"quota_resets_at":"2027-01-01T00:00:00Z"}],"warnings":[]}}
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
| `record` | 对象 | 记录描述该中继时 | 记录中文字会显示的各字段，另加 `obsolete_keys`、`config_error`、`users_error`、`config_digest`、`warnings`、`usage` 与 `available_version`，按[状态记录文件]({{< relref "docs/reference/files" >}})的字段名命名；只属于对外提供服务的中继的字段，在中继运行而不提供服务时略去，与文字一致。 |

`record.usage` 按记录顺序每个中继用户一项，成员名与状态记录文件一致，设有流量配额的用户还带有 `quota`、`quota_used` 与 `quota_resets_at`；`record.warnings` 每条警告一项，给出 `code` 与 `message`。`record.obsolete_keys` 总是存在，给出采用的配置文件设置的不再使用的键，没有时写 `[]`；`record.config_error` 与 `record.users_error` 总是存在，给出磁盘上的配置文件或用户与密钥文件未被采用的原因，采用时为空。没有项目的列表写作 `[]`，其余值不适用的成员略去。

中继未在运行或根本没有安装时，写出下面之一，标准错误为空，以退出码 1 结束：

```json
{"format":1,"service":"relay","level":"user","state":"not_running"}
{"format":1,"service":"relay","level":"user","state":"not_installed"}
```

`record_unreadable` 文档在 `detail` 中给出原因，`holding` 文档带有 `pid` 与 `record`，两者都以退出码 1 结束；`running` 与 `starting` 以退出码 0 结束。用户级别的运行若只在系统级别找到中继，则如不带该标志时一样，标准输出为空、在标准错误上失败。不带 `--json` 时，输出即本节所述的文字，逐字节相同。

该级别没有中继服务时，命令输出 `No relay service is installed at the <level> level; install one with [sudo ]peers-relay install.`；调用者不是 root 而系统级有一个时，改为输出控制命令的 `sudo` 提示。中继正在运行或正在启动时命令以退出码 0 结束；中继运行但不提供服务、记录读不出来、未在运行，或者根本没有中继服务时，以退出码 1 结束；用法错误以退出码 2 结束。

用法错误以退出码 2 结束，其余失败以退出码 1 结束。
