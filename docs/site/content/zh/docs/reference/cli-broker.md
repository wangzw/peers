---
title: Broker 管理命令
weight: 3
description: "peers-broker 程序运行本地 Broker 服务，并读取和修改它的配置。"
---

`peers-broker` 运行本地 Broker，安装、控制并检查它的服务，读取和修改它的配置。它是 `peers` 二进制的一个程序名，通过旁边的 `peers-broker` 链接选择。运行 `peers-broker -h`、`peers-broker --help` 或 `peers-broker help` 打印下面的用法。每个命令也都接受 `-h` 与 `--help`。不带参数运行 `peers-broker` 会把用法打印到标准错误并以退出码 2 结束。用法错误同样以退出码 2 结束。

```
peers-broker runs the local Broker, installs, controls and inspects its service, and reads and changes its configuration.

Usage:
  peers-broker [flags]
  peers-broker [command]

Service:
  install     Install the local Broker service
  remove      Remove the local Broker service
  restart     Restart the local Broker service
  run         Run the local Broker in the foreground
  start       Start the local Broker service
  status      Show the status of the selected Broker
  stop        Stop the local Broker service

Broker:
  audit       Read the audit log from the selected Broker
  offline     Make the selected Broker refuse messages from other hosts
  online      Make the selected Broker accept messages from other hosts

Configuration:
  config      Read and change the Broker configuration
  init        Initialise a persistence directory for an embedded Broker

Flags:
  -h, --help      help for peers-broker
      --version   print the version and exit

Use "peers-broker [command] --help" for more information about a command.
```

## peers-broker --version

打印 `peers <version>` 后退出。未用链接器参数写入版本的二进制报告 `peers dev`。

## Broker 管理命令

`config`、`status`、`audit`、`online` 和 `offline` 命令与运行中的 Broker 通信，而不启动它；`run` 命令会启动 Broker。它们按运行命令的操作系统账户选择 Broker，没有选择级别的命令行选项：先选本账户运行中的用户级 Broker，再选本账户可用的系统级 Broker。运行自己的用户级 Broker 的账户若要管理系统级 Broker，须用 `sudo` 运行命令。选择规则与相关设置见[运行系统级 Broker]({{< relref "/docs/guides/system-broker" >}})。`init` 既不需要也不启动运行中的 Broker，它初始化一个持久化目录。`config list`、`config get` 与 `config set` 也接受 `--dir <dir>`，按[命令行]({{< relref "/docs/reference/cli" >}}#broker-管理命令)所述作用于持久化目录；带 `--dir` 时，`config set` 的改动行用 `Broker of persistence directory <dir>` 代替 `<level>-level Broker`。

不能连接系统级 Broker 套接字的账户会得到标准错误上的 `cannot reach the system Broker at <path>: permission denied`，并以退出码 1 结束；消息从不说明 Broker 是否在运行。

本页有多个命令接受 `--json`。带上它时，命令向标准输出写一份紧凑的单行 JSON 文档，标准输出上别无他物，文档的第一个成员是值为 1 的 `format`。在同一 format 之内，版本只会新增成员、枚举词和状态值；删除或重命名成员、改变成员的类型、单位或含义、或省略一个一直存在的成员，都是破坏性变更。标准错误和退出码与不带 `--json` 的同一运行一致，不写错误对象。命令以退出码 0 结束时文档是完整的；`peers-broker status` 与 `peers-broker audit` 所述的退出码 1 状态里也完整；只有 audit 的流在第一个事件之后失败时才会留下截断的文档。字符串按原样写出，不做文本输出那样的清洗：`\n`、`\r`、`\t`、`\b`、`\f` 保留短转义，其余控制字符或格式字符写成 `\uXXXX`，U+FFFF 以上的字符写成代理对。配置项中的密钥只给出是否已设置。下面各小节说明各命令的选项与文档。

改变 Broker 状态的命令，即 `config set`，以及 `online` 与 `offline`，会在第一行里写明所作用于的 Broker 的级别，取值为 `user` 或 `system`。较早版本的 Broker 不报告级别，这时输出行用 `the Broker` 代替 `the <level>-level Broker`，其余不变。

Broker 按执行命令的账户判定每个命令的权限，规则与对应的工具相同。写操作留下的审计记录中，`account` 是执行命令的账户，`actor` 为空。管理员以 `sudo` 执行时，系统级 Broker 按 root 的权限判定。系统级 Broker 管理组的成员在本账户没有运行自己的用户级 Broker 时，不用 `sudo` 也能管理它；管理组见[以配置文件权限管理 Broker]({{< relref "/docs/guides/management-permissions" >}})。这些命令不经过 Claude Code 的权限确认。Broker 拒绝某个命令时，它给出的错误写到标准错误，其中包含配置文件的路径，命令以退出码 1 结束。

这些命令的输出沿用 `peers-broker status` 的约定：空值写 `-`。

## peers-broker init

```
peers-broker init --dir <dir> --alias <alias> [--json]
```

初始化一个供嵌入式 Broker 使用的持久化目录 `<dir>`，不启动也不连接 Broker：目录不存在且父目录存在时以 `0700` 创建它，生成 Broker 身份，把 `broker.alias` 写入 `config.yaml`，并创建 `state/`。

命令打印两行：`Initialised persistence directory <dir>: fingerprint <fingerprint>, alias <alias>.`，以及 `Add relay entries with peers relay add <name> --dir <dir>, print its card with peers broker card --dir <dir>, and commit the directory except state/.`。

已经持有身份的目录会被拒绝，并在错误里写出它持有的指纹，目录中每个文件都保持不变。被拒绝的初始化不向标准输出写任何内容。

- `--dir <dir>` 是要初始化的持久化目录，须为绝对路径；必须给出。
- `--alias <alias>` 是 Broker 上报的别名，取 1 至 24 个字母、数字、`.`、`-` 与 `_`；必须给出，因为 CI 运行器的主机名每次运行都会变化。
- `--json` 打印一份 JSON 文档来代替那两行，成员有 `format`（`1`）、`dir`（绝对路径的目录）、`fingerprint` 与 `alias`。

用法错误，包括缺少 `--alias`、缺少 `--dir` 或给出相对路径的 `--dir`，以退出码 2 结束且不创建任何东西；被拒绝的初始化或其它失败以退出码 1 结束。

## peers-broker config list

```
peers-broker config list [flags]
```

打印正在运行的 Broker 的全部配置项，按 `key` 排序。每项先打印 `<key> = <value>` 行；键有描述时，再打印缩进四格的描述。没有描述的键，例如 relay 条目的键，只打印取值行。

`pairing.static_key` 只打印 `set` 或 `unset`，不打印取值。时长按 Go 的形式打印，例如 `10m0s`；`get_config` 会把它缩成 `10m`。

- `--dir <dir>` 作用于持久化目录 `<dir>`（绝对路径），而非运行中的 Broker：它在目录锁下经 `OpenDir` 列出该目录的配置，适用嵌入式 Broker 的固定键与中继键拒绝规则。目录必须已经初始化，不检查配置文件的权限。
- `--json` 把结果打印成一个 JSON 文档，不再逐行打印：`{"format":1,"entries":[...]}`，`format` 在最前，`entries` 按 `key` 排序。每项有 `key`、`type`（`string`、`bool`、`int`、`duration`、`string_list` 或 `secret`），除密钥项外还有 `value`；密钥项只有 `set`（true 或 false）而没有 `value`，密钥的值永不打印。时长用 Go 的形式（`10m0s`），空字符串列表写成 `[]`。例如：

```json
{"format":1,"entries":[{"key":"broker.alias","type":"string","value":"hostA"},{"key":"directory.reconcile_interval","type":"duration","value":"10m0s"},{"key":"pairing.static_key","type":"secret","set":true}]}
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

## peers-broker config get

```
peers-broker config get <key> [flags]
```

打印指定的配置项：`<key> = <value>` 行，键有描述时，再打印缩进四格的描述。只读取一个键；要打印全部，用 `peers-broker config list`。

`pairing.static_key` 只打印 `set` 或 `unset`，不打印取值。时长按 Go 的形式打印（`10m0s`），与 `peers-broker config list` 相同；`get_config` 会把它缩成 `10m`。未知的键会失败。shell 补全会给出配置键。

- `--dir <dir>` 在目录锁下经 `OpenDir` 读取持久化目录 `<dir>`（绝对路径），而非运行中的 Broker，适用嵌入式 Broker 的固定键与中继键拒绝规则；不检查配置文件的权限。
- `--json` 打印与 `peers-broker config list` 相同的文档，只含一项。`format` 在最前，`entries` 里是该项的 `key` 与 `type`，以及 `value`，密钥项则是 `set`。例如：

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

## peers-broker config set

```
peers-broker config set <key> <value> [flags]
```

修改一个配置项，并打印改动，写成 `Changed <key> on the <level>-level Broker: <old> -> <new>`。带 `--dir <dir>` 时，改动行用 `Broker of persistence directory <dir>` 代替 `<level>-level Broker`。

- `key` 与 `value` 都必须给出。shell 补全会给出配置键。
- `--dir <dir>` 修改持久化目录 `<dir>`（绝对路径）而非运行中的 Broker：它在目录锁下经 `OpenDir` 写入 `P/config.yaml`，适用嵌入式 Broker 的固定键与中继键拒绝规则，并把 `config_set` 审计记录以执行命令的账户追加到 `<dir>/state/audit.log`。不检查配置文件的权限。
- `pairing.static_key` 不能在这里修改，只能在配置文件里设置。
- relay 条目的任何键 `relays.<name>.<field>` 都不能在这里修改。命令会失败，并指出 `peers relay change`、`peers relay remove` 或 `peers relay add` 与 `relays.yaml`；relay 条目只能用 `peers relay` 或在 `relays.yaml` 里修改。

Broker 以 `--listen` 运行时，该选项固定了 `broker.listen`，`config set` 不能修改它；规则见[配置键]({{< relref "docs/reference/configuration" >}})。

需要 Broker 配置文件的写权限。用法错误以退出码 2 结束，其余失败，包括 Broker 拒绝的键，都以退出码 1 结束。

## peers-broker run

```
peers-broker run [flags]
```

在前台运行 Broker，直到收到 `SIGINT` 或 `SIGTERM`。服务定义以这种方式启动 Broker。

- 命令运行执行者所在级别的 Broker：root 运行系统级，其他账户运行自己的用户级。没有选项选择级别。
- `--listen <address>` 只对本次运行覆盖 `broker.listen`。地址写法与配置键相同，例如 `:17443` 或 `127.0.0.1:17443`。空值作为用法错误拒绝；要停止监听，把配置文件里的 `broker.listen` 设为空值。
- `--allow-degraded` 让 Broker 在某些启动失败后继续运行，而不是退出。监听地址无法绑定，包括被低端口规则拒绝时，它进入仅本机降级，继续服务本机会话；数据目录（包括它的状态目录）或审计日志不可用时，它进入仅诊断降级。两种情况下它都在本机 socket 上应答并报告故障。不带该参数时，任何启动失败都在标准错误写明原因并退出，其中监听地址不可用以退出码 4 结束。配置错误、`broker.local_socket_group` 指向不存在的组，以及取得账户锁之前的失败，带不带该参数都会退出。服务定义总会带上该参数，前台运行不带。仅本机降级时，地址变为可用或改动 `broker.listen` 后会自动开始监听。仅诊断降级时，配置文件变化时重试，并每分钟重试一次；修好后也可以执行 `peers-broker restart`。两档恢复都不重启进程。

不给 `--listen` 时使用配置的 `broker.listen`。用法错误以退出码 2 结束。启动失败按原因使用对应退出码：本账户已有另一个 Broker 在运行并持有账户锁时为 3，监听地址不可用时为 4，配置无效时为 5，运行时目录不可用时为 8。其余失败以退出码 1 结束。

## peers-broker install

```
peers-broker install [flags]
```

写入并启用服务定义，然后立即启动 Broker。它会等 Broker 应答，最多等 20 秒；超时会使安装失败，给出服务日志的位置，并附上该日志中最后一条 `startup_failed` 记录的原因。重新安装会用新的二进制替换正在运行的 Broker。安装报告的内容见[安装 peers]({{< relref "/docs/guides/install" >}}#安装输出)。

- 命令安装执行者所在级别的服务：root 安装系统级，其他账户安装用户级。没有选项选择级别。
- 用户级服务在账户登录时启动 Broker。不能以 root 运行。在 macOS 上只能在图形登录会话里运行。`~/.peers/config.yaml` 不存在时，生成这个文件，属主为执行安装的账户，权限 `0600`；已存在的文件不改动。
- 系统级服务在开机时启动 Broker。必须以 root 运行。组 `peers` 不存在时，命令新建它；已存在时直接使用，不改动成员。`/etc/peers/config.yaml` 不存在时，生成这个文件，属主为 `root`，组为 `peers`，权限 `0660`；已存在的文件不改动。
- `--admin-group <name>` 只在系统级安装时有效；执行安装的不是 root 时给出它属于用法错误，以退出码 2 结束，并输出 `--admin-group applies only to the system-level Broker service; run the command with sudo`。它用于改用另一个组；组名只能以小写字母或下划线开头，其后只能是小写字母、数字、下划线或连字符。已有同名组且组内已有成员时，如果本次安装要新生成配置文件、`--admin-group` 又没有指定这个组、此前也没有安装记录过这个组，安装会拒绝，报错为 `peers-broker install: cannot use the existing group "<group>" as the administration group: its members <a, b and c> would be able to manage the system Broker; pass --admin-group <group> to accept them, or pass --admin-group with another name`，只有一个成员时写成 `member <a>`；安装不写任何文件，以退出码 1 结束。用 `--admin-group` 指定这个组，表示接受这些成员；组 id 为 0 的组一律拒绝。用 `--admin-group` 指定了组，或配置文件已存在时，安装不读成员名单；先前安装记录在 `/var/lib/peers/admin-group` 里的组不会被拒绝，但成员仍会读取并列入汇总。

安装汇总如下：

```
peers <version> Broker service installed (<level> level, starts at <login|boot>)
  binary:      <path>
  config:      <path> (generated|kept)
  admin group: <name> (created | existing | existing, members: <names> | existing, no members listed)
  run log:     <journalctl command | log file>
  audit log:   <path>
  start:       [sudo ]peers-broker start
  stop:        [sudo ]peers-broker stop
  restart:     [sudo ]peers-broker restart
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

如果这一级别已有 Broker 正在应答，而且不是这个服务启动的，安装会失败，并提示先停掉那个 Broker。

安装写入或启用服务之前，会预检本次安装将要使用的监听地址。地址已被占用时，安装失败，不注册服务，错误中给出地址、配置文件与 `broker.listen`。重装时认出自己的服务，先停掉它并最多等 20 秒让它释放地址；地址被别的进程占用时，已安装的服务保持原样。安装失败时写入或启用的服务，不会在开机或登录时自动启动；如果停过原有的服务，错误给出恢复它的命令。

服务定义以 `peers-broker run` 启动 Broker，并且总会带上 `--allow-degraded`，不带级别选项。服务注册之后 Broker 进入降级运行时，安装会保留已安装并在运行的服务，在标准错误输出 `The Broker is running degraded; run [sudo ]peers-broker status to see why and how to fix it.`，并以退出码 3 结束；故障原因与修复方法只由 `peers-broker status` 打印。`peers-broker start` 与 `peers-broker restart` 遇到同样情况也以退出码 3 结束。

在 Linux 上，命令使用 systemd，执行 `systemctl daemon-reload`、`systemctl enable` 和 `systemctl restart`，用户级服务带 `--user`。在 macOS 上写入并加载 launchd 作业。系统级安装会解析可执行文件路径里的符号链接，把真实路径写进服务定义；它不检查可执行文件及其目录的属主或权限。位于临时目录下的可执行文件会被拒绝。

[文件与路径]({{< relref "docs/reference/files" >}})列出服务的文件和位置，[使用指南]({{< relref "docs/guides" >}})介绍怎样安装和运行服务。

发布包里的安装脚本就是用这个命令安装服务的。

用法错误以退出码 2 结束；降级运行以退出码 3 结束；其余失败以退出码 1 结束。

## peers-broker remove

```
peers-broker remove [flags]
```

只停止并卸载已安装的服务。二进制与 MCP 注册都保留，配置、身份与审计日志也保留；要卸载整个安装，用 [peers uninstall]({{< relref "docs/reference/cli" >}}#peers-uninstall)。

命令作用于执行者所在级别：root 卸载系统级服务，其他账户卸载用户级服务。没有选项选择级别。

成功时输出 `Removed the <level>-level Broker service (<name>).`，`<name>` 在 Linux 上是 `peers.service`，在 macOS 上是 `io.github.wangzw.peers`。该级别没有服务时，命令输出 `No Broker service is installed at the <level> level; nothing was removed.` 并照常成功，所以可以重复执行；例外是 root 以外的账户，如果用户级没有服务而系统级有，命令以退出码 1 结束，并提示改用 `sudo peers-broker remove`。

用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers-broker start, stop and restart

```
peers-broker start [flags]
peers-broker stop [flags]
peers-broker restart [flags]
```

启动、停止或重启已安装的服务。

命令作用于执行者所在级别：root 选系统级服务，其他账户选用户级服务。没有选项选择级别。

成功时输出 `The <level>-level Broker service has started.`、`The <level>-level Broker service has stopped.` 或 `The <level>-level Broker service has restarted.`，`<level>` 为 `user` 或 `system`。

在 Linux 上，`start` 先启用服务再启动它，所以被先前一次失败禁用的服务会重新在下次开机或登录时启动。`stop` 不禁用服务，下次登录或开机时仍会启动。该级别没有安装服务时，命令以退出码 1 结束，输出 `no Broker service is installed at the <level> level; install it with [sudo ]peers-broker install`。只有系统级服务的账户则输出 `no Broker service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers-broker <command>`。

`start` 与 `restart` 和安装一样等待 Broker 应答并检查是否处于降级运行。降级运行时在标准错误输出同一句话，并以退出码 3 结束。原因与其他退出码见 [peers-broker install](#peers-broker-install)。用法错误以退出码 2 结束。

## peers-broker status

```
peers-broker status [flags]
```

连接正在运行的 Broker，不会启动 Broker，描述本 Broker：一段头部，适用时的降级行与下线行，`Agents` 表、`Relays` 表，以及有更新版本时的一行更新提示。

头部如下：

```text
Broker service, <level> level
  version:      peers <current_version>
  alias:        <alias>
  fingerprint:  <64 lowercase hex>
  addresses:    <kind> <addr>, <kind> <addr>
```

`<level>` 由 Broker 报告，取 `user` 或 `system`；Broker 不报告级别时，第一行只写 `Broker service`。`version` 是正在运行的 Broker 报告的版本。`alias` 是本 Broker 的有效别名，`fingerprint` 是本 Broker 自己的指纹，64 位小写十六进制。`addresses` 是本 Broker 的对外地址列表，按原有顺序，每一项写成 `kind addr`，项与项之间用 `, ` 连接；列表为空时写 `-`。

降级行只在降级运行时出现，下线行只在本 Broker 下线且不处于仅诊断降级时出现。降级运行时输出 `Broker: degraded (local only): <reason>` 或 `Broker: degraded (diagnostics only): <reason>`，再输出 `Fix: <fix>`。本 Broker 下线时输出 `Broker: offline; messages from other hosts are refused. Run peers-broker online to accept them.`。

空一行之后是 Agents 一节：`Agents (<n>):` 与一张表，列为 `ADDRESS`、`ACCOUNT`、`STATUS`、`TOPICS` 与 `PREVIOUS NAME`；没有 Agent 时写 `Agents: none`。Broker 列出全部已登记的 Agent；没有配置文件读权限时，只列出调用方自己的 Agent。

空一行之后是 Relays 一节：`Relays (<n>):` 与一张表，列为 `NAME`、`ADDRESS`、`STATE`、`USER`、`CONNECTIONS`、`SENT` 与 `DETAIL`；没有中继时写 `Relays: none`。这一节按配置顺序列出每个已配置的中继：`NAME` 是条目名，`ADDRESS` 是中继的 `host:port`，`STATE` 是其状态，写作 `registered`、`registering`、`registration failed` 或 `registration off`，`USER` 是该条目密钥所属的中继用户，`CONNECTIONS` 是该中继用户已用的中继连接数与其上限之比，写作 `3/32`，`SENT` 是该中继用户经该中继发出的字节数，低于 1 KiB 时写作 `<n> B`，否则用二进制单位、保留一位小数，例如 `1.2 GiB`，`DETAIL` 是最近一次失败的原因，没有时写 `-`。`USER`、`CONNECTIONS` 与 `SENT` 都是中继最近一次报告的值，Broker 至少每 5 分钟向中继询问一次，中继尚未答复时写 `-`。表格下方，为每个经 HTTP 代理到达的中继各写一行：`relay <name>: reached through proxy <host:port>`，写出代理地址，绝不写其凭据。接着、任何 `ignored:` 行之前，为最近一小时内拒绝过发往本 Broker 拨号的中继各写一行：`relay <name>: a dial to this Broker was refused at <time> because this relay user is at its <limit> limit`，`<time>` 按 RFC 3339 UTC 写出。表里不出现任何中继 API 密钥。凡是有权使用本 Broker 的账户，都能看到头部、状态行、中继与更新提示。

在 `ignored:` 行之后、更新行之前输出一行：

```text
file transfer: <n> security events in the last 24 hours; see peers-broker audit
file transfer: <n> security events in the last 24 hours; ask the Broker's administrator for the audit records
```

有配置文件读权限的调用方得到第一种结尾，计数覆盖每个账户；其他调用方得到第二种，只覆盖本账户。计数保存在内存中，Broker 启动时为空；计数以整分钟为单位，`since` 取 Broker 启动时间与最早保留分钟的起点两者中较晚者。Broker 应答并给出计数时总会输出这一行，仅诊断降级时除外；更早版本的 Broker 不给出计数，此时这一行与 JSON 成员都略去。

有更新的正式发布版本时，空一行后再输出一行：

```text
Update: <latest> available (running <current_version>); run [sudo ]peers update
```

`<latest>` 是最新版本，`<current_version>` 是正在运行的 Broker 报告的版本；只有级别为 `system` 时才出现 `sudo `。没有可用版本时不输出这一行。关闭 `update.check` 后它立即消失：Broker 不再检查，也不再报告可用版本。两个更新相关的键见[配置键]({{< relref "docs/reference/configuration" >}})。

- `--json` 把结果写成一份 JSON 文档，取代这里描述的文字行，遵循上面该标志条目给出的规则。退出码与不带该选项的运行相同；不写出文档的失败仍像原来那样在标准错误写它的那一行。

  Broker 应答时，文档如下：

  ```json
  {"format":1,"service":"broker","level":"user","state":"running","version":"{{< release >}}","alias":"host-a","fingerprint":"000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f","advertised_addresses":[{"kind":"direct","addr":"host-a.example:17443"}],"offline":false,"agents":[],"relays":[],"obsolete_keys":[],"file_security_events":{"count":0,"since":"2026-12-14T00:00:00Z"},"available_version":"0.17.0"}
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
  | `file_security_events` | `{count, since}` | Broker 应答并给出计数、且不处于仅诊断降级时 | 文件传输行所显示的计数及其周期的起点，`since` 按 RFC 3339 写出。计数保存在内存中，Broker 启动时为空；计数以整分钟为单位，`since` 取 Broker 启动时间与最早保留分钟的起点两者中较晚者。 |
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
    state:        installed, not running; start it with peers-broker start
  ```

- 否则系统级装有 Broker 服务时：

  ```text
  Broker service, system level
    state:        installed, not running; start it with sudo peers-broker start
  ```

- 两者都没有时，输出 `No Broker service is installed at the user or system level; install one with peers-broker install.`。root 没有用户级，输出 `No Broker service is installed at the system level; install one with peers-broker install.`。

本账户无权连接系统级 Broker 的 socket 时，命令把这行状态写到标准输出，不向标准错误写任何内容，并以退出码 1 结束：

```text
Broker service, system level
  state:        cannot reach the system Broker at <path>: permission denied
```

这一行给出 socket 路径和被拒绝的权限，不说 Broker 是否在运行，因为本账户无法得知。

Broker 提供的文字在终端里按转义形式打印：制表符、换行、行分隔符或段落分隔符显示为空格，其余控制字符与 Unicode 格式字符按码点显示为 `\xNN`、`\uNNNN` 或 `\UNNNNNNNN`。

Broker 应答时命令以退出码 0 结束，仅本机降级时同样如此；仅诊断降级、找不到正在运行的 Broker 以及其他任何失败以退出码 1 结束；用法错误以退出码 2 结束。

## peers-broker online and offline

```
peers-broker online [flags]
peers-broker offline [flags]
```

`peers-broker offline` 让本 Broker 拒绝其他主机发来的消息，`peers-broker online` 恢复接收。两个命令分别输出 `The <level>-level Broker is now offline.` 与 `The <level>-level Broker is now online.`。Broker 本来就处于所要求的状态时，命令输出 `The <level>-level Broker was already offline; nothing changed.` 或 `The <level>-level Broker was already online; nothing changed.`；无论状态是否改变，命令都发送这次改动。

命令与账户选择器选中的 Broker 通信，没有按级别选择的选项：先找本账户正在运行的用户级 Broker，再找本账户有权使用的系统级 Broker。

其他主机发往已下线 Broker 上 Agent 的消息被拒绝，错误码为 `broker_offline`，由本 Broker 报告。本机 Agent 之间照常互发，本机 Agent 也能发往其他主机，但对方的回复会被拒绝；需要双向通信时先执行 `peers-broker online`。链路、topic 成员关系、名录与新的配对都照常工作。对端只有在发送被拒绝时才知道本 Broker 已下线，它的 Broker 列表与链路状态都不显示这一点。

这一状态就是配置键 `broker.offline`，重启后保留。命令需要配置文件的写权限，与修改配置相同；没有写权限时以 `permission_denied` 失败，错误中包含配置文件的路径。每次变化都写入审计日志，并记录执行命令的账户。用法错误以退出码 2 结束，其余失败以退出码 1 结束。

## peers-broker audit

```
peers-broker audit [flags]
```

按时间顺序逐行打印正在运行的 Broker 的审计日志，然后退出。它不启动 Broker，运行期间也不跟随新事件。除当前文件外，它还读取审计文件旁保留的轮转世代，因此在某个世代被删除之前，输出跨过轮转仍然连续。

每行先是 RFC 3339 UTC 格式的事件时间，接着是事件名，然后是 `actor`、`account`、`peer`、`target`、`key`、`old`、`new`、`count`、`detail` 中非空的字段，按这个顺序排列；空字段略去。知道别名时 `peer` 写成 `<alias>(<fingerprint>)`，否则只写指纹。`target` 是文件事件所指的本机 Agent，写成 `<unique address>(<account>)`。`actor` 是发起该事件的 Agent 的唯一地址，事件不是 Agent 发起时为空。含空格、引号或等号的字段加引号。事件名有 `config_set`、`config_file_changed`、`pairing_key_created`、`pairing_succeeded`、`pairing_failed`、`link_up`、`link_down`、`unpaired`、`connection_rejected`、`rejected_by_peer`、`config_rejected`、`address_list_refused`、`card_invalid`、`peer_added`、`file_token_rejected`、`file_content_mismatch`、`file_send_refused`、`file_write_refused` 与 `file_transfer_refused`。`update_applied`、`update_failed` 与 `local_alias_assigned` 只出现在旧版本写下的审计日志里：本版本能读出它们，但都不再写入。

命令与账户选择器选中的 Broker 通信，没有按级别选择的选项：先找本账户正在运行的用户级 Broker，再找本账户有权使用的系统级 Broker。

- `--limit <n>` 最多读取 `n` 条，取最新的那些，仍按从旧到新打印。`0` 表示全部，也是默认值。上限为 `4294967295`；不是数字或超过上限的值属于用法错误。
- `--json` 把日志打印成一个 JSON 文档，不再逐行打印：`{"format":1,"events":[...]}`，`format` 在最前，事件按从旧到新排列。每个事件有 `time`（RFC 3339 UTC）、`event`（与文本输出同名），以及 `actor`、`account`、`peer`（`alias` 与 `fingerprint`）、`target`（`address` 与 `account`）、`key`、`old_value`、`new_value`、`count`、`detail` 中非空的成员。`old_value` 与 `new_value` 是不带键的类型化配置值，写成 `{"type":...,"value":...}`，密钥项写成 `{"type":"secret","set":true|false}`。`--limit` 的用法与不加 `--json` 时相同。文档随事件到达流式写出，不保留事件列表。例如：

```json
{"format":1,"events":[{"time":"2026-11-18T10:00:00Z","event":"config_set","actor":"alice [a1b2c3]@000102030405","account":"wangzw","key":"broker.alias","old_value":{"type":"string","value":"hostA"},"new_value":{"type":"string","value":"hostB"}}]}
```

| 成员 | 类型 | 何时出现 | 含义 |
|---|---|---|---|
| `format` | 整数 | 总是 | 文档格式，`1` |
| `events` | 数组 | 总是 | 事件，从旧到新；日志为空时是空数组 |
| `events[].time` | 字符串 | 总是 | 事件时间，RFC 3339 UTC |
| `events[].event` | 字符串 | 总是 | 事件名，与文本输出相同 |
| `events[].actor`、`events[].account`、`events[].key`、`events[].detail` | 字符串 | 非空时 | 与文本输出相同的字段 |
| `events[].peer` | 对象 | 知道别名或指纹时 | `alias` 与 `fingerprint`，各自为空时略去 |
| `events[].target` | 对象 | 文件事件指本机 Agent 时 | `address` 与 `account`，各自为空时略去 |
| `events[].old_value`、`events[].new_value` | 对象 | 事件带该值时 | 不带键的类型化配置值；密钥项只带 `set` |
| `events[].count` | 整数 | 非零时 | 该事件合并了多少条记录 |

在第一个事件之前或空流结束时什么都不写，所以第一个事件之前失败时标准输出为空。事件之后失败会留下一个解析不了的残缺文档，然后照旧写标准错误并以退出码 1 结束。不加 `--json` 时，文本输出、标准错误与退出码都不变。

被拒绝的连接在写入前会合并。同一来源被拒绝的连接，每十分钟最多写一条，一条代表多次时带 `count` 字段；来源按一个 IPv4 地址或一个 IPv6 的 /64 划分。Broker 同时最多保留 256 个这样的合并窗口，与频繁失败的配对尝试共用；超出这个数量的来源被拒绝时并入一条记录，`detail` 为 `other sources`，`count` 表示合并的次数。两类配对失败按同样的方式合并，按来源与原因分别成组：同一来源因请求过于频繁被拒以及同一来源因链路协议版本不兼容被拒，各自单独成一条，都在十分钟内合并，每个打开的窗口都占用上面这 256 个名额。密钥无效、密钥过期、验证失败则每条失败单独写一条记录。被拒绝的对外地址列表按对端合并，无效的 Broker 名片按发布方合并，都在自第一个事件起的十分钟内合并，每个打开的窗口都占用上面这 256 个名额。五种文件事件在各自独立的十分钟窗口内合并，不占用这 256 个名额，按事件、对端、账户与原因分组，因此其他事件的洪流不会让文件事件丢掉对端。某一类窗口用满后，更多来源并入该类自己的一条记录，`detail` 为 `other sources`。

读取审计日志需要 Broker 配置文件的读权限。用户级 Broker 下，本账户本来就具备该权限。用法错误以退出码 2 结束，其余失败以退出码 1 结束。
