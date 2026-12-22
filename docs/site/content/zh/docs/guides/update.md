---
title: 更新
linkTitle: 更新
weight: 23
description: "peers 自动检查 GitHub 上的新版本，由你在终端安装；命令按新格式重写一个级别的服务定义，重启正在运行的服务，后面的步骤失败时整体回滚。"
---

peers 会检查自己有没有新版本，由你在终端安装。检查是自动的；`peers update` 默认先请你确认，除非加 `--yes`；整个更新由命令在自己的进程里完成，作用于执行命令的账户所属的级别。

## 检查新版本

Broker 的正式发布版本启动后会检查 GitHub：先等约一分钟，检查一次，此后默认每 24 小时检查一次。检查在 Broker 进程里进行，一个 Broker 覆盖连到它的所有会话。

有新版本时，两个地方会显示。`peers-broker status` 的最后一行如下，其中 `<latest>` 是最新版本，`<current>` 是正在运行的 Broker 报告的版本；只有系统级 Broker 才带 `sudo `：

```text
Update: <latest> available (running <current>); run [sudo ]peers update
```

有可用新版本时，某次工具结果的末尾会附上：

```text
peers <latest> is available (this Broker runs <installed>). To update, the user runs `peers update` in a terminal.
```

系统级 Broker 的提示改为给出 `sudo peers update`。提示只给命令，不提任何工具。

同一个版本在一个会话中只提示一次；会话开着期间出了新版本，之后的工具调用会再提示一次。MCP 服务在第一次工具调用时向 Broker 查询更新状态，此后最多每 10 分钟查询一次。不是正式发布版本的构建，例如不带 `-ldflags` 从源码构建的二进制，不检查，也不会出现这两行。

两个配置键控制检查：`update.check` 打开或关闭检查，`update.check_interval` 设置间隔，默认 24 小时，最短 1 小时。取值与默认值见[配置键]({{< relref "/docs/reference/configuration" >}})。

## 更新二进制

`peers update` 只安装更新的正式发布版本。要安装指定版本，包括回退到更旧的版本，可以用安装脚本的 `--version`；见[用一条命令安装]({{< relref "install.md" >}}#用一条命令安装)。回退到 0.6.x 之后，还要重新注册 MCP 服务：0.6.x 不接受 `--agent-type`，所以先用 `claude mcp remove -s user peer` 删除现有注册，再执行该版本的安装脚本，或手工注册服务。

在终端运行：

```sh
peers update
```

命令作用于执行它的账户所属的级别：root 更新系统级，其他账户更新自己的用户级。更新系统级安装时运行 `sudo peers update`。更新不会改动任何账户在 Claude Code、Codex CLI 或 opencode 里的 peers MCP 注册。

整个更新由命令在自己的进程里完成。它先在任何下载之前拒绝以下情形：二进制不是正式发布版本；执行者不是 root，而二进制正是系统级服务定义启动的文件；已安装的某个定义启动的是另一个二进制；目标目录不接受新建文件；macOS 上当前会话无法重启正在运行的用户级服务；该级别的更新锁被占用。然后它查询最新的正式发布版本，在改动任何东西之前询问；回答 `y` 或 `yes` 才会继续，其他回答会取消更新，什么都不改。已经是最新版本时，命令输出 `peers {{< release >}} is up to date`，直接退出，不做任何改动。

你确认之后，命令在旧二进制旁保存一个硬链接，并保存该级别每个已安装定义的字节与权限模式。它下载适用于本平台与架构的发布包，与 `checksums.txt` 比对，再运行新二进制确认它报出的版本符合预期。然后它替换二进制，并运行新二进制里隐藏的 post-update 步骤，由这一步把该级别的每个已安装定义按新格式重写；中继服务的定义只在它的配置设置了 `relay.address` 时整体重写，没有设置时只重写它的启动命令。systemd 的 drop-in 与 macOS plist 里的 `EnvironmentVariables` 都保留。已停止服务的定义也会重写，服务仍然停止：下次启动它时才运行新版本。Linux 上，命令随后检查服务管理器已加载重写后的定义。最后它重启开始时正在运行的每个服务，并最多等 60 秒，让每个服务报出新版本。确认的提问写到标准错误。

如果服务定义的启动命令里带有一个级别参数，而 `peers-broker run` 不接受它，这些定义就会启动失败。这样的安装要重跑安装脚本，系统级安装用 `sudo`，而不是运行 `peers update`：脚本会装上新的发行版并重写这些定义。手工替换二进制不行。不带 `--agent-type` 的 MCP 注册同样会失败；安装脚本会保留它，所以先用 `claude mcp remove -s user peer` 删除，再执行一次脚本，然后用 `/mcp` 重新连接服务。步骤见[从发布包安装]({{< relref "install.md" >}}#从发布包安装)。

输出如下：

```text
peers <current> is installed at the <level> level; <latest> is available.
Release: <release page URL>
Update? [y/N] y
Installed peers <latest> at <binary path>.
Restarted the <level>-level Broker service; it runs peers <latest>.
Sessions that are already open keep the old MCP server until they are reopened; this Broker's connections recover automatically.
```

加 `--yes` 可以跳过询问。标准输入不是终端时，例如在脚本或计划任务里，命令要求带 `--yes`，否则失败，并给出 `standard input is not a terminal; pass --yes to proceed without asking`。命令输出的版本都不带前导 `v`。

更新不读写任何账户的 MCP 注册：Claude Code 里的 `peer` 服务、Codex CLI 里的 `peer` 服务和 opencode 全局配置里的 `peer` 服务，都保持安装脚本写入时的样子。

每个已安装的服务占一行，说明是重启到了新版本，还是保持停止。该级别没有安装任何服务时，提问之后只有二进制那一行。Broker 服务被重启时才有会话提示行。你手动在服务管理器之外启动的 Broker 不算服务：命令不会重启它，会再加一行 `A Broker started outside the service manager (pid <pid>) still runs peers <current>; restart it to run <latest>.`

`peers update` 只更新一个级别，不会停止、重启或重写另一级的服务，即使那个服务启动的是同一个二进制；这样的服务会一直运行旧代码，直到下次重启。命令在该级别的运行时目录里持有一把排他锁，所以同一级别一次只跑一个更新：第二个会失败，并给出 `another peers update of the <level> level is running`，什么都不改。

命令的完整说明见[命令行]({{< relref "/docs/reference/cli" >}})。

### 更新用户级安装

以拥有该安装的账户运行 `peers update`。正在运行的用户级 Broker 服务会重启到新版本；已停止的服务保持停止，下次启动时才运行新版本。更新不会改动系统级的任何服务。

macOS 上，正在运行的用户级 Broker 服务或中继服务只能在账户图形登录会话的终端里更新。从其他会话更新，例如通过 SSH 连接，会在提问之前、任何下载之前被拒绝，并给出 `the user-level <kind> service cannot be restarted from this session: <reason>; run peers update in a terminal of the account's graphical login session`，其中 `<kind>` 为 `Broker` 或 `relay`。

### 更新系统级安装

系统级安装以 root 更新。运行：

```sh
sudo peers update
```

执行者不是 root，而二进制正是系统级服务定义启动的文件时，命令会拒绝，给出 `the system-level installation is updated as root; run sudo peers update`，这发生在提问之前、任何下载之前。正在运行的系统级 Broker 服务会重启到新版本；已停止的服务保持停止。更新不会改动用户级的任何服务，即使那个服务启动的是同一个二进制。

以 root 运行时，更新还会读取其他每个账户的用户级 Broker 服务与中继服务定义，但不改动其中任何一个。凡是定义以本发行版不再接受的命令路径启动系统级安装的二进制，更新就为它输出一行，位置在成功那几行之后；安装已经是最新时，则在 `up to date` 那一行之后：

```text
The user-level <kind> service of account <account> starts <binary> with a command path the installed release no longer accepts; it fails at its next start until <account> runs <program> install.
```

`<kind>` 是 `Broker` 或 `relay`，`<binary>` 是定义里写的路径，`<program>` 是 `peers-broker` 或 `peers-relay`。没有符合条件的定义时不出任何行。账户列表或某个定义读不了不会让更新失败：它在标准错误上加一行 `peers update: …` 说明，结果与退出码都和没有这项检查时一样。这项检查不写任何文件，不改所有者或权限，也不运行服务管理器命令，最多运行 10 秒；没有检查到的账户就不检查。在 Linux 上，它列出 NSS 配置枚举得到的账户；在每个家目录里只看 `~/.config` 下的用户级单元位置，因为 root 无法知道别的账户的 `XDG_CONFIG_HOME`；家目录在自动挂载文件系统上时，这次查找会把它挂载起来。因此，来自不枚举账户的 NSS 源的账户、`XDG_CONFIG_HOME` 不是 `~/.config` 的账户，以及家目录无法访问的账户都不会被列出。

下载使用运行 `peers update` 的进程的代理环境变量。

### 更新中继服务

该级别的中继服务随 Broker 服务一起更新。当中继的配置设置了 `relay.address` 时，命令按新版本的格式重写该级别的中继服务定义。正在运行的中继服务在 Broker 服务之后重启，并且必须通过状态记录报出新版本，更新才算成功；已停止的中继服务保持停止，下次启动时运行新版本。后续步骤失败时，回滚会恢复中继服务定义，并再次重启它重启过的中继服务。该级别没有中继服务定义时，更新与以前完全相同。

不同发行版的 Broker 与中继无法互相中继：从 v0.14.0 起，经中继的拨号必须注明连接类型（`link` 或 `file`），更早的发行版不发送该字段。把中继和所有使用它的 Broker 一起升级；检查办法见[从外部检查中继]({{< relref "run-relay.md" >}}#从外部检查中继)。

如果中继来自一个说中继协议版本 1 的发行版，也就是 v0.8.0 及更早的版本，更新照常完成，Broker 服务运行新发行版。中继服务被重启并运行新发行版，但不提供任何服务：它的配置没有设置 `relay.address`，新发行版的中继处于等待状态。新发行版在设置 `relay.address` 后会拒绝的键，例如低于 `relay.max_unauthenticated` 的 `relay.max_connections`，不会让中继停下，只会出现在同一条警告里。版本 1 的中继留下的配置文件正是本版本在等待状态下接受的状态：用户级为账户所有、权限 `0600`，系统级为 root 所有、权限 `0600`；所以警告不为它写组或权限项，安装会把它交给中继服务所用的组与权限。中继在输出里的那一行仍是通常的 `Restarted the <level>-level relay service; it runs peers <latest>.`，随后 `[sudo ]peers-relay status` 显示：

```text
Relay service, <level> level
  state:        running (pid <pid>), not serving
  version:      peers <latest>
  started:      <RFC 3339 UTC>

Warnings:
  relay.address is not set in <relay configuration file>, so the relay serves nothing: set it to the host:port Brokers use to reach this relay, update the Brokers that use this relay to this release, then run [sudo ]peers-relay install
  no longer used and ignored: relay.tls_cert_file, relay.tls_key_file; remove them from <relay configuration file>
```

要让中继提供版本 2 的服务，按[从协议版本 1 升级中继]({{< relref "run-relay.md" >}}#从协议版本-1-升级中继)操作。

已安装的中继服务定义启动的是另一个二进制时，命令在任何下载之前拒绝执行，错误为 `the <level>-level relay service starts <path>, not <binary>; run <path> update`。

中继服务在输出中有一行：运行中时为 `Restarted the <level>-level relay service; it runs peers <latest>.`；已停止时为 `The <level>-level relay service is not running and was not started; it runs peers <latest> when next started.`。已经是最新版本、而正在运行的中继服务报告的版本更旧时，命令还会输出 `The <level>-level relay service runs peers <old>; restart it with [sudo ]peers-relay restart.`

### 从引入程序名之前的版本更新

从 v0.7.0 到 v0.10.0 的版本只安装一个二进制，服务定义直接启动它，没有 `peers-broker` 与 `peers-relay` 这两个链接。更新这样的安装无需额外步骤：更新会在二进制旁边创建这两个链接，并把该级别的每个服务定义重写成经各自的链接启动程序，Broker 的定义启动 `<dir>/peers-broker run --allow-degraded`，中继的定义启动 `<dir>/peers-relay run`。原来在运行的服务会经重写后的定义重启到新发行版并继续运行；已停止的服务保持停止，下次启动时运行新发行版。配置没有设置 `relay.address` 的中继只重写启动命令，所以重启后它照常持守、不提供任何服务，直到设置 `relay.address`，如[更新中继服务](#更新中继服务)所述。更新会完成，不触发回滚，也不需要用户操作。

这些发行版移除的每个命令路径都对应到如今负责它的程序。已移除的路径不是别名：运行它们会以退出码 2 结束。

| 已移除的命令 | 新命令 |
|---|---|
| `peers service <cmd>` | `peers-broker <cmd>` |
| `peers service <cmd> --relay` | `peers-relay <cmd>` |
| `peers config list`、`peers config get`、`peers config set` | `peers-broker config list`、`peers-broker config get`、`peers-broker config set` |
| `peers config relay ...` | `peers relay ...` |
| `peers relay user ...`、`peers relay key ...` | `peers-relay user ...`、`peers-relay key ...` |

用户级服务的定义如果启动的是系统级安装的二进制，系统级更新不会重写它，因为更新只改一个级别：它继续运行旧版本，直到重启；重启后会失败，因为新二进制不再接受旧的命令路径。该账户用 `peers-broker install`（Broker 服务）或 `peers-relay install`（中继服务）重新安装它，之后它就会经程序名链接运行新版本。

由 v0.10.0 或本版本之前的任何发行版执行的更新不会输出提示，因为运行的是那个发行版自己的更新过程。它完成后再运行一次 `sudo peers update`：这一次运行的是已经安装的发行版，会报告系统级安装已是最新，并列出每个仍把用户级服务留在已移除命令路径上的账户，以及该账户重新安装服务所运行的 `peers-broker install` 或 `peers-relay install`。

中继条目在本版本中也移到 `relays.yaml`。配置文件里遗留的 `relays` 段会被忽略，Broker 会在运行日志里给出点名 `relays.yaml` 的警告；更新不会把这些条目搬过去。请手工把每个条目移进 `relays.yaml`，或者用 `peers relay add` 重新创建。条目进入 `relays.yaml` 之前，Broker 不会使用旧段里的任何中继。

### 从状态目录出现之前的版本更新

状态目录（state directory）是数据目录下的 `state` 子目录。更新后的 Broker 不移动任何文件，也不读取较早版本留在数据目录里的状态文件：`directory.json`、`name-owners.json`，用户级和持久化目录里的 `audit.log` 及其各代，以及持久化目录里原来的 `lock`。它每次启动都会为每个这样的文件给出警告，点名文件和它的状态目录；你可以把它们移进 `state/` 或删掉。配置文件、中继条目文件和身份文件留在原处，照旧读取。对于较早版本的 `peers.json`，Broker 只读取每个对端的关系成员，以及拨号方配对时用的地址；其他成员，例如存下的别名、本地别名或配对后对端告知的地址，会被忽略，并在下次管理操作写入文件时被略去。

第一次启动时，名录会从对端重新填充；名字归属表从空开始，所以在系统级 Broker 上，名字会归最先登记它的账户的 Agent 所有，原先拥有它的账户的 Agent 随后要带消歧标识，直到名字释放。管理员在新版本启动之前把 `name-owners.json` 移进 `/var/lib/peers/state/`，就能保留这张表。对端在再次报告自己的别名之前按指纹前缀显示。拨号方只读取较早版本 `peers.json` 里配对时用的地址，所以配对地址已经连不到对端的拨号方需要重新配对，或者添加对端的新名片。`relays.yaml` 里存有中继 API 密钥的持久化目录无法启动，直到用 `peers relay change <name> --key-env <variable> --dir <P>` 把密钥换成变量名。新的位置见[文件与路径]({{< relref "/docs/reference/files" >}})。

### 没有 Broker 服务时

该级别没有安装 Broker 服务时，命令只替换二进制，不启动任何东西。提问之后只有二进制那一行；手动启动的 Broker 一直运行旧版本，直到你重启它。

## 回滚与中断

替换二进制之后的任何一步失败，命令都会恢复旧二进制与保存的定义，重启这次更新重启过的服务，并最多等 60 秒让它们报出旧版本。随后它输出原因与 `Rolled back to peers <old>: the binary and the service definitions were restored; <services> run peers <old> again.`，其中 `<services>` 列出更新重启过的 Broker 服务与中继服务，并以退出码 1 结束。该级别回到更新前的版本。

从引入程序名之前的版本更新之后回滚，会恢复旧二进制和更新前保存的定义。更新创建的 `peers-broker` 与 `peers-relay` 两个链接留在二进制旁边；它们是指向 `peers` 的相对链接，恢复后的旧版本忽略它们，它们也不会造成影响。

回滚步骤本身失败时，命令不重试。它输出 `Rollback failed: <reason>` 以及实际状态：磁盘上二进制的版本；每个恢复不了的定义及其路径；原来在运行的服务现在是否在运行。命令以退出码 1 结束，不输出成功字样；再次更新之前，先用 `peers --version` 与 `peers-broker status` 核对。

替换二进制之前，`SIGINT`、`SIGTERM` 与 `SIGHUP` 会取消更新，什么都不改。替换之后，其中第一个信号会触发回滚；其后的信号，包括回滚期间的信号，一律忽略。`SIGKILL` 可能让更新停在半途；备份链接留在二进制旁边，下一次该级别运行 `peers update` 时会报告它：这次更新成功就删掉链接，否则原样保留。

更新运行期间，命令在二进制旁保留一个名为 `.peers-rollback-<random>` 的硬链接。更新成功时删除它；更新失败时用它把二进制改回旧文件。被 `SIGKILL` 杀掉的命令可能把链接和暂存的新二进制留下来。`peers update` 取到更新锁时记录二进制旁的这类文件；成功的那次运行把它们全部删掉，并对每个链接输出 `peers update: <path> was left from an earlier peers update that did not finish; removed`，失败或回滚的那次运行则原样保留，并报告链接。这个链接是旧二进制的另一个名字，不是副本，所以占着磁盘空间，直到被删除；确认安装运行的是你期望的版本后，可以手动删掉它。[文件与路径]({{< relref "/docs/reference/files" >}}#更新相关文件)列出这个链接、暂存文件和更新锁。

## 重连已打开的会话

更新会重启原来在运行的服务，所以正在运行的 Broker 会重启到新版本，连接自动恢复。已经打开的会话仍在运行旧的 MCP 服务，每个会话都要用 `/mcp` 重连或重开，才会用上新版本。已停止的服务不会被启动；你启动它、会话连上之后，才会用上新版本。

更新也可能改变链路协议版本。已配对的 Broker 只有使用同一个版本才能建立链路，所以遇到这种更新时，与本机配对的主机也要更新到同一版本，链路才会恢复；配对关系保留，对方更新后拨号方会自动重新建立链路。

## 按安装方式选择命令

| 安装方式 | 命令 | 处理方式 |
|---|---|---|
| 用户级：未安装系统级服务，由以下任一方式安装：对 `Install for every account on this host? [y/N]` 回答 n 或直接回车、以非 root 账户在没有终端时运行、带 `--user`，或手工把二进制放进 `~/.local/bin` | `peers update` | 正在运行的用户级 Broker 服务重启到新版本；已停止的服务保持停止，下次启动时才运行新版本。 |
| 系统级：带 `--system` 或对级别询问回答 y 的安装命令，或以 root 运行，或手工 `sudo install` 到 `/usr/local/bin` | `sudo peers update` | 正在运行的系统级 Broker 服务重启到新版本；已停止的服务保持停止，下次启动时才运行新版本。 |
| 没有 Broker 服务 | 用户级安装用 `peers update`，系统级安装用 `sudo peers update` | 命令替换二进制，不启动也不重启任何东西。 |

用 `-ldflags` 以发布版本号从源码构建的二进制，按它所属安装方式对应的一行处理。不带 `-ldflags` 从源码构建的二进制报出的版本是 `dev`；它不是正式发布版本，命令会拒绝执行，并给出 `version "dev" is not a release build; only release builds can update themselves`。要就地更新，请安装正式发布版本。

二进制是符号链接时，命令会解析链接，替换它指向的文件。

## 关闭更新检查

要让 Broker 不再检查：

```sh
peers-broker config set update.check false
```

提示会立刻消失：`peers-broker status` 不再打印 `Update` 一行，会话也不再出现更新提示。无法访问 GitHub 的主机可以一直关着检查；只有你自己运行 `peers update` 时，命令才会访问 GitHub。

[安全模型]({{< relref "/docs/security" >}})说明检查发出的网络访问。
