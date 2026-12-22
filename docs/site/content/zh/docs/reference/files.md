---
title: 文件与路径
weight: 7
description: "用户级和系统级 Broker 把配置、身份和对端放在固定位置，把运行时记录写在数据目录下的状态子目录里；嵌入式 Broker 在持久化目录里沿用同样的布局，或者一个文件都不写，聊天客户端把聊天会话放在账户的主目录下；中继服务则把配置、用户与密钥、数据和状态放在自己的固定位置。"
---

Broker 把配置、身份、对端关系、中继条目和审计日志放在固定位置，把运行时记录写在数据目录下的状态目录（state directory）里。命令行聊天客户端把聊天会话放在账户的主目录下。Broker 的位置取决于它采取的形式：用户级 Broker 只服务一个账户；系统级 Broker 以 root 运行，服务本机上获准使用它的各个账户；嵌入式 Broker 运行在一个会话的 MCP 服务进程里，不给持久化目录就一个文件都不写。

## 配置、数据与状态

Broker 写三类文件，文件的种类决定它何时改变。配置是配置文件和中继条目文件。数据是身份密钥与证书和对端关系。状态是 Broker 运行期间记录的一切：它观察到的对端情况、名录、名字归属表、审计日志，以及嵌入式 Broker 记录当前持有持久化目录的进程的文件。状态目录永远是数据目录下的 `state` 子目录；没有参数或配置键指定它。

| 种类 | 带持久化目录 P 的嵌入式 Broker | 用户级 | 系统级 |
|---|---|---|---|
| 配置 | `P/config.yaml`、`P/relays.yaml` | `~/.peers/config.yaml`、`~/.peers/relays.yaml` | `/etc/peers/config.yaml`、`/etc/peers/relays.yaml` |
| 数据 | `P/identity.key`、`P/identity.crt`、`P/peers.json` | `~/.peers/identity.key`、`~/.peers/identity.crt`、`~/.peers/peers.json` | `/var/lib/peers/identity.key`、`/var/lib/peers/identity.crt`、`/var/lib/peers/peers.json` |
| 状态 | `P/state/`：`peers-observed.json`、`directory.json`、`name-owners.json` 及其另存文件 | `~/.peers/state/`：同样的文件 | `/var/lib/peers/state/`：同样的文件 |
| 审计日志 | `P/state/audit.log` 及轮转出的 `audit.log.<n>` | `~/.peers/state/audit.log` 及各代 | `/var/log/peers/audit.log` 及各代 |

配置和数据只在以下时候改变：初始化持久化目录，Broker 配对、从名片添加对端或解除配对，修改配置或中继条目，或者没有身份密钥与证书的 Broker 启动时生成它们，或为单独找到的密钥生成证书。Broker 在数据目录下自己写的其他文件都进 `state/`；系统级 Broker 的审计日志仍在 `/var/log/peers`。状态目录缺失或为空时，启动时以 `0700` 权限创建它：Broker 保留自己的指纹、别名、配置、中继地址、对端和角色，按 `peers.json` 在添加该对端时记录的别名显示每个对端，并且只在对端再次告知之前失去对端后来告知的别名与地址、名录、名字归属表和审计记录。状态目录是符号链接、不是目录、属于其他账户或无法创建时，数据目录视为不可用：系统级或用户级 Broker 拒绝启动，带 `--allow-degraded` 时只运行诊断；嵌入式 Broker 启动失败。

## 用户级 Broker

| 路径 | 内容 |
|---|---|
| `~/.peers/config.yaml` | 配置文件，权限 `0600`。文件不存在时由 `peers-broker install` 生成，安装脚本不注册服务时也由它生成。 |
| `~/.peers/relays.yaml` | 中继条目，属主、属组与权限随配置文件；用户级 Broker 的配置文件权限为 `0600`。由 `peers relay add` 或手工创建；安装过程不创建它。 |
| `~/.peers/identity.key` | Broker 的私钥，权限 `0600`。 |
| `~/.peers/identity.crt` | 与私钥配对的自签名证书，权限 `0600`。 |
| `~/.peers/peers.json` | 对端关系：每个对端的指纹、公钥、本方的角色、配对时间，以及配对或从名片添加时已知的地址；只由配对、`peers broker add` 和解除配对写入；权限 `0600`。 |
| `~/.peers/state/` | 状态目录，权限 `0700`。这里若是符号链接、普通文件或其他账户的目录，Broker 会停下并点名该路径、说明把它挪开；带 `--allow-degraded` 时只运行诊断。 |
| `~/.peers/state/peers-observed.json` | Broker 观察到的对端情况：每个对端自报的别名、它告知的地址列表、名片携带的地址列表，以及最后连接的地址；权限 `0600`。 |
| `~/.peers/state/directory.json` | 本 Broker 已知的名片与公开 topic 声明。 |
| `~/.peers/state/name-owners.json` | 名字归属表：每个名字的归属账户，以及名字最后一次被持有的时间，权限 `0600`。 |
| `~/.peers/state/name-owners.json.corrupt-<time>` | 读不出来的名字归属表，Broker 下次写入时将它挪到一边；只保留最新的三份。 |
| `~/.peers/state/audit.log` | 审计日志，权限 `0600`。 |
| `~/.peers/state/audit.log.1` 至 `~/.peers/state/audit.log.<log.audit_keep>` | 轮转出的审计日志代，权限 `0600`；写入一条记录会使文件超过 [`log.audit_max_mib`]({{< relref "docs/reference/configuration" >}}#配置键) MiB 时先轮转，保留最新的 [`log.audit_keep`]({{< relref "docs/reference/configuration" >}}#配置键) 代。 |
| `/tmp/peers-<uid>/broker.sock` | 本机 socket，权限 `0600`。 |
| `/tmp/peers-<uid>/handoff.sock` | 直接传输的交接监听 socket，权限和属组与本机 socket 相同。 |
| `/tmp/peers-<uid>/broker.lock` | 账户锁，保证每个账户至多一个 Broker。 |
| `/tmp/peers-<uid>/update.lock` | 更新锁，`peers update` 更新本账户的用户级时持有。 |

`<uid>` 是账户的数字 ID。运行时目录权限为 `0700`。身份文件在 Broker 第一次启动时创建；`peers.json` 在第一次配对或 `peers broker add` 时出现，`peers-observed.json` 和 `directory.json` 在第一次有内容需要保存时出现。每次启动时，Broker 取得账户锁后会删除数据目录和状态目录里中断的写入留下的临时文件，其他文件一概不动。`peers.json` 保存对端关系；较早版本存进去而关系并不持有的成员，例如存下的别名、本地别名或配对后对端告知的地址，不会被读取，并且会在下次管理操作写入文件时被略去，见[从状态目录出现之前的版本更新]({{< relref "../guides/update.md" >}}#从状态目录出现之前的版本更新)。较早版本直接留在 `~/.peers` 里的状态文件不会被读取；每次启动为每个文件写一条警告，点名该文件和 `~/.peers/state`，你可以把它们移进 `state/` 或删掉。以 root 运行的 Broker 就是系统级 Broker，所以它用 Linux 上的 `/run/peers`、macOS 上的 `/var/run/peers`。安装脚本不注册服务时会生成配置文件，`peers-broker run` 会以权限 `0700` 创建缺失的 `~/.peers`；文件不存在时，全部键都取默认值。

运行时目录通常是 `/tmp/peers-<uid>`。这个路径被别的账户占用时（是符号链接、不是目录，或是别的账户拥有的目录），Broker 改用后备目录：Linux 上是 `/run/user/<uid>/peers/`，macOS 上是 `getconf DARWIN_USER_TEMP_DIR` 给出的每用户临时目录下的 `peers/`。本机 socket、交接 socket 与锁文件在其中沿用原来的文件名。Broker、会话与终端命令都会在这两处查找。后备目录的上级目录必须属于本账户，是目录而不是符号链接，并且组与其他人都没有任何权限；两处都不可用时，Broker 拒绝启动，错误写明占用者。root 的运行时目录不变。

Broker 每分钟把账户锁、运行时目录与本机 socket 的时间戳设为同一时刻，按路径设置时不跟随符号链接，所以按时间清理 `/tmp` 的规则不会删掉它们。

## 系统级 Broker

| 路径 | 内容 |
|---|---|
| `/etc/peers/config.yaml` | 配置文件，列出全部键，属主为 root，属组为默认的 `peers`，权限 `0660`。文件不存在时由 `sudo peers-broker install` 生成；不注册服务的安装以属主 root、权限 `0600` 生成它，也不创建管理组。 |
| `/etc/peers/relays.yaml` | 中继条目，属主、属组与权限随配置文件；系统级默认属主为 root、属组为 `peers`、权限 `0660`。由 `peers relay add` 或手工创建；安装过程不创建它。 |
| `/var/lib/peers/identity.key` | Broker 的私钥，权限 `0600`。 |
| `/var/lib/peers/identity.crt` | 与私钥配对的自签名证书，权限 `0600`。 |
| `/var/lib/peers/peers.json` | 对端关系：每个对端的指纹、公钥、本方的角色、配对时间，以及配对或从名片添加时已知的地址；只由配对、`peers broker add` 和解除配对写入；权限 `0600`。 |
| `/var/lib/peers/state/` | 状态目录，权限 `0700`。这里若是符号链接、普通文件或其他账户的目录，Broker 会停下并点名该路径、说明把它挪开；带 `--allow-degraded` 时只运行诊断。 |
| `/var/lib/peers/state/peers-observed.json` | Broker 观察到的对端情况：每个对端自报的别名、它告知的地址列表、名片携带的地址列表，以及最后连接的地址；权限 `0600`。 |
| `/var/lib/peers/state/directory.json` | 本 Broker 已知的名片与公开 topic 声明。 |
| `/var/lib/peers/state/name-owners.json` | 名字归属表：每个名字的归属账户，以及名字最后一次被持有的时间，权限 `0600`。 |
| `/var/lib/peers/state/name-owners.json.corrupt-<time>` | 读不出来的名字归属表，Broker 下次写入时将它挪到一边；只保留最新的三份。 |
| `/var/lib/peers/admin-group` | 本次安装创建的管理组名（创建过时才有），权限 `0600`。 |
| `/var/log/peers/audit.log` | 审计日志，权限 `0600`。 |
| `/var/log/peers/audit.log.1` … `/var/log/peers/audit.log.<log.audit_keep>` | 轮转出的审计日志代，权限 `0600`，同样按 [`log.audit_max_mib`]({{< relref "docs/reference/configuration" >}}#配置键) 与 [`log.audit_keep`]({{< relref "docs/reference/configuration" >}}#配置键) 的规则。 |
| `/run/peers/broker.sock` | 本机 socket，Linux。 |
| `/run/peers/handoff.sock` | 直接传输的交接监听 socket，Linux，权限和属组与本机 socket 相同。 |
| `/var/run/peers/broker.sock` | 本机 socket，macOS。 |
| `/var/run/peers/handoff.sock` | 直接传输的交接监听 socket，macOS，权限和属组与本机 socket 相同。 |
| `/run/peers/broker.lock` 或 `/var/run/peers/broker.lock` | 账户锁，与 socket 在同一目录。 |
| `/run/peers/update.lock` 或 `/var/run/peers/update.lock` | 更新锁，`peers update` 更新系统级时持有。 |

运行时目录权限为 `0755`。socket 的属组与权限取自 `broker.local_socket_group` 和 `broker.local_socket_mode`；权限默认为 `0666`，本机任何账户都能连接，随后由配置文件的权限决定各账户能做什么。每次启动时，系统级 Broker 取得账户锁后会删除数据目录和状态目录里中断的写入留下的临时文件，其他文件一概不动。较早版本直接留在 `/var/lib/peers` 里的状态文件不会被读取；每次启动为每个文件写一条警告，点名该文件和 `/var/lib/peers/state`，你可以把它们移进 `state/` 或删掉。

## 嵌入式 Broker

嵌入式 Broker 是会话用 `peers mcp --embedded-broker` 在自己的 MCP 服务进程里运行的那个 Broker；怎样选择它见[运行嵌入式 Broker]({{< relref "embedded-broker.md" >}})，选项见 [`peers mcp`]({{< relref "cli.md" >}}#peers-mcp)。不给 `--persist-dir` 时它不写任何文件：身份密钥、对端表、名录、名字归属与配置只留在该进程的内存里，审计记录写到该进程标准错误上的运行日志。它没有运行时目录、本机 socket 与账户锁。

给出持久化目录 `P`（绝对路径）时，它把用户级 Broker 放在 `~/.peers` 里的那些文件放在 `P` 里，每个权限 `0600`，配置与数据在 `P`，状态目录在 `P/state`。目录缺失时以权限 `0700` 创建。启动时，`P`、`P/state` 及其中的文件属于运行账户而给组或其他账户任何权限时，Broker 把它们设为 `0700` 与 `0600`，每个路径写一条警告；符号链接、类型不对的文件或目录、属于其他账户的路径仍被拒绝，并点名该路径。锁加在 `P` 本身，所以会话期间删掉 `state/` 也不会放进第二个会话或 `--dir` 命令；会话下次写入那里时，例如写审计记录，会以权限 `0700` 再次创建 `state/`。`P/state/lock` 只记录持有者，即会话的 MCP 服务进程或一个 `--dir` 命令，并且只在持有者启动时写入。每次启动还会删除 `P` 和 `P/state` 里中断的写入留下的临时文件，其他文件一概不动。

| 路径 | 内容 |
|---|---|
| `P/config.yaml` | 配置，启动时读取一次；运行期间别的程序改动它不会被采用。 |
| `P/relays.yaml` | 中继条目，每个条目写明保存其中继 API 密钥的环境变量，绝不存密钥。`--relay` 选项替换它们，只在内容与文件现有内容不同时才写入；运行期间别的程序改动它不会被采用。 |
| `P/identity.key` | Broker 的私钥。 |
| `P/identity.crt` | 与私钥配对的自签名证书。 |
| `P/peers.json` | 对端关系：每个对端的指纹、公钥、本方的角色、配对时间，以及配对或从名片添加时已知的地址；只由配对、`peers broker add` 和解除配对写入。临时对端永远不会写进去。 |
| `P/state/` | 状态目录，权限 `0700`。这里若是符号链接、普通文件或其他账户的目录，Broker 启动时停下，点名该路径并说明把它挪开或删掉。 |
| `P/state/peers-observed.json` | Broker 观察到的对端情况：每个对端自报的别名、它告知的地址列表、名片携带的地址列表，以及最后连接的地址。 |
| `P/state/directory.json` | 本 Broker 知道的名片与公开 topic 声明。 |
| `P/state/name-owners.json` | 名字归属表：每个名字归哪个账户所有，以及每个名字上次被持有的时间。 |
| `P/state/name-owners.json.corrupt-<time>` | 读不出来的名字归属表，Broker 下次写入时将它挪到一边；只保留最新的三份。 |
| `P/state/audit.log` | 审计日志。 |
| `P/state/audit.log.1` 至 `P/state/audit.log.<log.audit_keep>` | 轮转出的审计日志代，同样按 [`log.audit_max_mib`]({{< relref "docs/reference/configuration" >}}#配置键) 与 [`log.audit_keep`]({{< relref "docs/reference/configuration" >}}#配置键) 的规则。 |
| `P/state/lock` | 持有者记录：一行 `mcp <pid>` 或 `dir <pid>`，权限 `0600`，每次持有者启动时写入，从不删除。它只记录持有者；锁本身是加在 `P` 上的 `flock`。 |

持久化目录可以放进 git 仓库。除 `state/` 之外全部提交：`state/` 保存运行时文件，不提交，应当加进仓库自己的忽略规则。检出后的目录权限是 `0755`，文件权限是 `0644`；Broker 启动时逐个修复并在每个路径写一条警告，git 看不到变化，因为它只记录文件是否可执行。除非会话的 Agent 修改配置、配对或解除配对，会话用 `PEERS_PAIR_ADDRESS` 与 `PEERS_PAIR_KEY` 配对，或者它的 `--relay` 选项与 `relays.yaml` 里存的条目不同并替换了它们，会话不改动已提交的文件；运行中建立的配对只有在作业提交 `peers.json` 之后才会留给之后的运行。[为 CI 准备持久化目录]({{< relref "embedded-broker.md" >}}#为-ci-准备持久化目录)一步步说明怎样设置。

## 聊天会话

聊天目录是运行 `peers chat` 的账户的主目录下的 `~/.peers/chat/`，无论账户使用用户级 Broker 还是系统级 Broker，路径都一样；root 的会话在 root 的主目录下。其中每个目录权限为 `0700`，每个文件权限为 `0600`；`~/.peers` 不存在时以 `0700` 创建。

| 路径 | 内容 |
|---|---|
| `~/.peers/chat/` | 账户的聊天会话，权限 `0700`。 |
| `~/.peers/chat/index.lock` | 空文件；检查名字或创建、改名、删除会话目录时将它锁住，权限 `0600`。 |
| `~/.peers/chat/<id>/` | 一个聊天会话，权限 `0700`；`<id>` 是它的标识符。 |
| `<id>/session.json` | 会话文件：名字、标识符、默认 topic 和成员关系，权限 `0600`。 |
| `<id>/messages.jsonl` | 消息记录，写入第一条记录时创建，权限 `0600`。 |
| `<id>/run.lock` | 空文件；运行会话的程序持有它，`rename` 和 `delete` 执行期间也持有它，权限 `0600`。 |

正在创建或删除的会话还会有一个 `.creating-<id>/` 或 `.deleting-<id>/` 目录，权限 `0700`；它从不列出，下次 `new` 或 `delete` 会清掉遗留的目录。

## 接收的文件

Agent 收到的文件写在接收目录下：`files.receive_dir`，相对路径按会话的工作目录解析，该键为空时就是工作目录下的 `.peers-received`。目录在第一次接受时以权限 `0700` 创建。它必须属于接收的账户，不给组和其他账户写权限，访问控制列表也不给其他账户写权限；它不能是符号链接，不能位于内存文件系统上，也不能位于 `files.no_write_dirs` 条目之下；任何一条不满足，接受都会失败并给出原因。

收到的文件以随机名字 `peers-<id2>` 发布，权限 `0600`，属主是接收的账户。不覆盖任何已有文件，发送方声明的文件名、路径、权限位和属主一概不套用。传输进行期间，字节写入 `.peers-part-<id1>` 这个部分文件，权限 `0600`，长度设为声明的大小；只有大小与 SHA-256 都与声明相符，部分文件才成为发布的文件。`<id1>` 与 `<id2>` 是两个相互独立的 26 字符值，取自 `a`–`z` 与 `2`–`7`，所以部分文件的名字不透露发布后的名字。失败或取消的传输会删除它的部分文件。引擎在打开接收目录时、以及每次配额扫描前，会删除已经退出的进程留下的部分文件；仍被进行中的传输锁住的部分文件保留。

### 直接复制 socket 目录

同一个 Broker 上两个同 uid 适配器直接复制文件时，接收方适配器在进程临时目录下创建一个私有临时目录 `peers-dc-*`，第一个临时目录放不下 socket 路径或不可用时改用 `/tmp`；目录权限为 `0700`。目录中的监听 socket 名为 `s`，权限 `0600`，完整路径不超过 103 字节。发送方连接这个 socket 并交出只读源描述符；传输结束或改走密封路径时，接收方删除该 socket 和目录。适配器在传输中被 `SIGKILL` 杀死或崩溃时，可能留下 `peers-dc-*` 目录和其中的 `s` socket，应在适配器退出后手工删除。直接复制的部分文件与发布文件仍遵守上文的规则。

### 直接传输交接 socket

能绑定运行时目录的 Broker 启动时会在其中创建交接监听 socket `handoff.sock`，权限和属组与本机 socket 相同，停止时删除；嵌入式 Broker 不创建。每次直接传输时，两个适配器短暂连接这个监听 socket，出示一次性令牌，再通过 `SCM_RIGHTS` 各收到 Broker 新建的 Unix socketpair 的一端；Broker 随即关闭交接连接和自己手里的两端。适配器不为直接传输创建任何文件：记录只在 socketpair 上传递。

## 中继服务

中继服务的文件与 Broker 服务的任何文件都不共用路径。配置文件以及用户与密钥文件不存在时，安装程序按模板写入，已存在的文件从不改动；运行时文件由中继创建。

| 文件 | 用户级 | 系统级 | 属主与权限 |
|---|---|---|---|
| 配置文件 | `~/.peers/relay.yaml` | `/etc/peers/relay.yaml` | 运行用户级中继的账户，`0600`；系统级为 root，属组 `peers-relay`，`0640`。 |
| 用户与密钥文件 | `~/.peers/relay-users.yaml` | `/etc/peers/relay-users.yaml` | 同配置文件。 |
| 数据目录 | `~/.peers/relay/`，或 `relay.data_dir` 指定的目录 | `/var/lib/peers-relay/`，或 `relay.data_dir` 指定的目录 | 用户级为运行中继的账户，系统级为中继账户；`0700`。 |
| 生成的证书 | `<data dir>/tls/cert.pem` | `<data dir>/tls/cert.pem` | 中继的账户；`0600`；仅 `self_signed` 模式。 |
| 生成的私钥 | `<data dir>/tls/key.pem` | `<data dir>/tls/key.pem` | 中继的账户；`0600`；仅 `self_signed` 模式。 |
| 拨号方标签密钥 | `<data dir>/dialer-tag.key` | `<data dir>/dialer-tag.key` | 中继的账户；`0600`；32 字节。 |
| 用量文件 | `<data dir>/usage.json` | `<data dir>/usage.json` | 中继的账户；`0600`。 |
| 用量文件备份 | `<data dir>/usage.json.bak` | `<data dir>/usage.json.bak` | 同用量文件。 |
| 另存的用量文件 | `<data dir>/usage.json.unreadable-<UTC 时间>`、`<data dir>/usage.json.bak.unreadable-<UTC 时间>` | `<data dir>/usage.json.unreadable-<UTC 时间>`、`<data dir>/usage.json.bak.unreadable-<UTC 时间>` | 同用量文件；每个名字至多保留三个。 |
| 锁文件 | `<runtime dir>/relay.lock` | Linux 上为 `/run/peers-relay/relay.lock`，macOS 上为 `/var/lib/peers-relay/run/relay.lock` | 用户级为运行中继的账户，系统级为中继账户；`0600`。 |
| 状态记录文件 | `<runtime dir>/relay-status.json` | Linux 上为 `/run/peers-relay/relay-status.json`，macOS 上为 `/var/lib/peers-relay/run/relay-status.json` | 用户级为运行中继的账户，系统级为中继账户；`0600`。 |
| 中继账户记录 | - | `/var/lib/peers/relay-account` | root；`0600`。 |
| 运行日志（macOS） | `~/Library/Logs/peers/relay.log`，同目录另有 `relay.log.1` 到 `relay.log.3`，每个文件最多 10 MiB | `/var/log/peers-relay/relay.log`，同目录另有 `relay.log.1` 到 `relay.log.3`，每个文件最多 10 MiB | 用户级为运行中继的账户，系统级为中继账户；`0600`，位于 `/var/log/peers-relay/`（中继账户，`0700`）；轮换出的文件保持运行日志的权限和属主。 |

`<runtime dir>` 是 Broker 为账户解析出的运行时目录：`/tmp/peers-<uid>`，或上文的后备目录。安装中继服务只创建中继组，管理组不能访问中继的文件。数据目录属于这个服务自己：它存放中继在 `self_signed` 模式下生成的证书与私钥，以及中继计算拨号方标签所用的密钥；`peers uninstall --purge` 会连同数据一起删除它；`relay.data_dir` 指定在 purge 删除路径之外的数据目录会保留，命令会说明。删除 `dialer-tag.key` 后中继会算出不同的拨号方标签，目标 Broker 会把每个拨号方都当成新的，直到它获知新的标签。

锁文件保证同一级别只有一个中继运行；运行中的中继持有它，退出时把它留在原处。

中继每采纳一次改动过的文件，就在运行日志里写一条记录。配置变更写一条 Info 级日志 `relay: configuration changed`，给出文件路径，以及每个改动键的旧值和新值，未设置的值写 `-`；值属于秘密的键只写“已变更”。用户文件变更写一条 Info 级日志 `relay: users changed`，给出文件路径、新增、删除、停用和启用的用户，以及签发和吊销的密钥 id；从文件里删掉的密钥按吊销计。两条日志都不写操作者，因为中继不知道改动是谁做的，也都不含密钥、密钥哈希或令牌；时间沿用运行日志的格式。

### 状态记录文件

中继在绑定监听地址后写入状态记录文件，正常停止时删除它。本机命令只读取它，写入的只有运行中的中继。文件是一个 JSON 对象：

| 字段 | 含义 |
|---|---|
| `pid` | 中继的进程 ID。 |
| `version` | 进程运行的 peers 版本。 |
| `available_version` | 版本检查找到的更新的正式发布版本；没有这样的版本或检查关闭时为空。 |
| `level` | `user` 或 `system`。 |
| `started_at`、`updated_at` | 进程启动的时间；写入这条记录的时间。 |
| `listen` | 绑定的监听地址。 |
| `data_dir` | 中继使用的数据目录：`relay.data_dir` 指定的目录，或该级别的默认目录。 |
| `address` | 生效的规范 `relay.address`。 |
| `tls` | `off` 或 `self_signed`。 |
| `self_signed_not_after` | 当前使用证书的到期时间；仅在 `self_signed` 模式下出现。 |
| `protocol_versions` | `[2]`。 |
| `users`、`keys` | 采用的用户与密钥文件中的中继用户数，以及未撤销的中继 API 密钥数。 |
| `users_digest` | 采用的中继用户与密钥文件的摘要：`sha256:` 加该文件字节的小写十六进制 SHA-256。 |
| `config_digest` | 采用的配置文件的摘要，形式相同：`sha256:` 加该文件字节的小写十六进制 SHA-256。 |
| `users_watch` | `ok`，或中继无法监视用户与密钥文件、改为每 2 秒读取时的 `failed: <reason>`。 |
| `users_watch_failed_since` | 监视用户与密钥文件失败的起始时间；仅在失败期间出现。 |
| `users_checked_at` | 最近一次比较用户与密钥文件摘要的时间。 |
| `users_error` | 磁盘上的用户与密钥文件为何没有被采用；被采用时不出现。 |
| `config_error` | 磁盘上的配置文件为何没有被采用；被采用时不出现。 |
| `pending_restart` | 改动后的取值在下次启动才生效的键。 |
| `obsolete_keys` | 采用的配置文件设置的不再使用的键；没有时为空。 |
| `connections`、`unauthenticated`、`evictions` | 打开的连接数、未认证连接数、为腾出位置而驱逐的连接数。 |
| `registrations` | 持有的中继注册数。 |
| `pending_dials` | 等待目标应答的拨号数。 |
| `relayed_connections` | 已加入并打开的中继连接数。 |
| `max_relayed_connections` | 生效的中继连接总数上限。 |
| `throttled_connections` | 当前等待某个中继用户带宽的中继连接数。 |
| `relay_throttled_connections` | 当前等待整台中继带宽的中继连接数。 |
| `bytes_forwarded` | 进程启动以来转发的载荷字节数。 |
| `memory` | 连接上限需要的内存以及中继可用的内存：`available`（字节数，未知时为 0）、`source`（`cgroup`、`system` 或 `unknown`）、`required`（字节数）、`share`（这些上限可以占用 `available` 的百分比）与 `per_relayed_connection`（一条中继连接占用的字节数）。 |
| `usage` | 采用的用户与密钥文件中每个中继用户一条，按名称排序：`user`、`registrations`、`relayed_connections`、`control_connections`、`bytes_sent`、`relayed_connections_opened`、`throttled_ms` 与 `since`；`quota`、`quota_used` 与 `quota_resets_at` 只对设有流量配额的中继用户出现。 |
| `warnings` | 每条警告的 `code` 与 `message`，先是引擎的，后是程序的。 |

记录不含密钥、密钥 ID、密钥哈希、令牌、rendezvous ID 或指纹，时间都是 UTC；中继用户名出现在 `usage` 里。提供服务的中继在绑定监听地址后写入记录；没有 `relay.address` 的中继在取得锁之后写入，以 root 持守时写在 `/run/peers/relay-status.json`（macOS 上为 `/var/run/peers/relay-status.json`）。每次写入先在同目录写临时文件，同步后改名覆盖记录，所以读者不会读到半条记录。中继在除 `updated_at` 以外的字段变化时重写记录，每秒至多一次，并且至少每 10 秒写一次；`updated_at` 超过 30 秒未更新的记录已过期。

## 安装目录

安装把 `peers` 二进制放进用户级的 `~/.local/bin` 或系统级的 `/usr/local/bin`，并在它旁边放两个符号链接：

| 路径 | 内容 |
|---|---|
| `<install directory>` | `peers` 二进制，以及它旁边的符号链接 `peers-broker` 与 `peers-relay`，两者都以 `peers` 为相对目标。 |

## 服务定义

`peers-broker install` 写入一个 Broker 服务定义：

| 平台 | 级别 | 路径 |
|---|---|---|
| Linux | 用户级 | `~/.config/systemd/user/peers.service`；`XDG_CONFIG_HOME` 为绝对路径时是 `$XDG_CONFIG_HOME/systemd/user/peers.service` |
| Linux | 系统级 | `/etc/systemd/system/peers.service` |
| macOS | 用户级 | `~/Library/LaunchAgents/io.github.wangzw.peers.plist` |
| macOS | 系统级 | `/Library/LaunchDaemons/io.github.wangzw.peers.plist` |

每个 Broker 定义都以 `<dir>/peers-broker run --allow-degraded` 启动二进制，其中 `<dir>` 是安装目录。级别由服务管理器运行它时的账户决定，所以定义里不带级别选项。

`peers-relay install` 写入的是中继服务的定义：

| 平台 | 级别 | 路径 |
|---|---|---|
| Linux | 用户级 | `~/.config/systemd/user/peers-relay.service`；`XDG_CONFIG_HOME` 为绝对路径时是 `$XDG_CONFIG_HOME/systemd/user/peers-relay.service` |
| Linux | 系统级 | `/etc/systemd/system/peers-relay.service` |
| macOS | 用户级 | `~/Library/LaunchAgents/io.github.wangzw.peers.relay.plist` |
| macOS | 系统级 | `/Library/LaunchDaemons/io.github.wangzw.peers.relay.plist` |

每个中继定义都以 `<dir>/peers-relay run` 启动二进制，launchd 标签为 `io.github.wangzw.peers.relay`。级别同样由服务管理器运行它时的账户决定，所以定义里也不带级别选项。

## 更新相关文件

更新一个级别时，命令用到这些文件。

- 该级别运行时目录里的 `update.lock` 是更新锁，保证同一级别一次只跑一个更新。`peers update` 以权限 `0600` 创建它，命令退出时由内核释放，所以被杀掉的命令不会留下失效的锁。上面两级的文件表都列出了这个锁。
- 二进制旁的 `.peers-rollback-<random>` 是指向被替换二进制的硬链接，从下载之前一直保留到更新结束。它不占额外副本。更新成功时删除它；更新失败时用它把二进制改回旧文件。被 `SIGKILL` 杀掉的命令可能把它留在二进制旁；下一次该级别运行 `peers update` 时会报告它，成功的那次运行会删掉它并输出一行指明路径。它占着磁盘空间，直到被删除；确认安装运行的是你期望的版本后，可以手动删掉。
- 二进制旁的 `.peers-update-<digits>` 是为替换而暂存的新二进制，`.peers-update-check-<digits>` 是检查账户能否写该目录时写入的文件，检查通过后立即删除。更新成功时删除暂存文件。被 `SIGKILL` 杀掉的命令可能把其中任一文件留下；下一次该级别运行 `peers update` 成功时会删掉它。命令不报告这两个文件。

## 补全与 man 页

安装脚本写入 shell 补全，系统级安装还会写入 man 页：

| 级别 | 路径 | 内容 |
|---|---|---|
| 用户级 | `~/.local/share/bash-completion/completions/peers` | bash 补全。 |
| 用户级 | `~/.config/fish/completions/peers.fish` | fish 补全，主机装有 fish 时才写入。 |
| 系统级 | `/usr/local/share/bash-completion/completions/peers` | bash 补全。 |
| 系统级 | `/usr/local/share/zsh/site-functions/_peers` | zsh 补全。 |
| 系统级 | `/usr/local/share/fish/vendor_completions.d/peers.fish` | fish 补全，主机装有 fish 时才写入。 |
| 系统级 | `/usr/local/share/man/man1/peers.1` 与 `peers-*.1` | 客户端的 man 页：`peers` 自己的页，以及客户端帮助里列出的每个命令各一页，但 `peers broker` 与 `peers relay` 两个分组没有页，其子命令的页以 `peers(1)` 为上级。 |
| 系统级 | `/usr/local/share/man/man8/peers-*.8` | `peers-broker` 与 `peers-relay` 的 man 页，各自的帮助里列出的每个命令各一页。 |

用户级安装不装 zsh 补全；`install.sh` 会打印手动启用它的命令。

系统级安装写入 shell 补全与 man 页时，不看这些目录及其上级目录归谁所有、组与其他账户能否写入，因此能写其中某一级目录的账户，事后可以改动这些文件。安装从 `/usr/local` 起逐级处理，缺失的目录以权限 `0755` 创建；某一级是符号链接或不是目录时，安装跳过这一类文件。文件本身的位置上是符号链接时，安装替换这个链接，不顺着它写入。每跳过一类文件打印一条警告，man 页按节各一条，其余安装照常完成。跳过某个 shell 的补全时，警告为

```
install.sh: warning: skipped the <shell> completion: <reason>; install it with: <prefix>/peers completion <shell> > <path>
```

跳过 man 页时，警告为

```
install.sh: warning: skipped the man pages: <reason>; copy them from the man/ directory of the release archive into <dir>
```

补全或 man 页写入失败时也会打印警告：每个 shell 的补全各一条，man 页每节一条，列出该节每个失败页的文件名。补全的警告为

```
install.sh: warning: could not write the <shell> completion to <path>
```

man 页的警告为

```
install.sh: warning: could not write the man pages <page>, <page> into <dir>; copy them from the man/ directory of the release archive
```

用户级安装用同样的方式写入自己的目录，不从 `/usr/local` 逐级处理。

## 日志

Broker 把运行日志写到标准错误，把审计日志写到上面的审计文件。

`peers uninstall --purge` 连同轮转出的各代一起删除审计日志：用户级与 macOS 的系统级删除存放它们的目录，Linux 的系统级按名字逐个删除 `audit.log` 与每个 `audit.log.<n>` 代。

- Linux 服务把日志写入 systemd journal：用户级服务用 `journalctl --user -u peers.service`，系统级服务用 `journalctl -u peers.service`。
- macOS 用户级服务写入 `~/Library/Logs/peers/broker.log`，系统级守护进程写入 `/var/log/peers/broker.log`；每个文件到 10 MiB 轮换为 `broker.log.1` 到 `broker.log.3`，轮换出的文件保持运行日志的权限和属主。
- 在终端里启动的 Broker，运行日志写进那个终端。
- 中继服务同样如此：Linux 上用户级服务用 `journalctl --user -u peers-relay.service`，系统级服务用 `journalctl -u peers-relay.service`；macOS 上用户级服务写入 `~/Library/Logs/peers/relay.log`，系统级守护进程写入 `/var/log/peers-relay/relay.log`，每个文件到 10 MiB 轮换为 `relay.log.1` 到 `relay.log.3`，轮换出的文件保持运行日志的权限和属主。

## 权限

用户级 Broker 以该账户身份运行。Broker 以 `0700` 创建数据目录和 `state/`，以 `0600` 创建文件，并以 `0600` 绑定本机 socket，所以只有该账户能访问它们；启动时，这些路径若给组或其他账户任何权限，Broker 会把它们收紧到上述权限，每个路径写一条警告。

系统级 Broker 以 root 运行。配置文件的权限决定其他账户能用管理工具和终端命令做哪些事：读权限允许读取配置、完整状态与审计日志；写权限允许修改配置和管理配对。中继条目文件 `/etc/peers/relays.yaml` 遵守同样的规则：读权限允许列出条目，写权限允许增删改条目。系统级安装默认已经把新生成的配置文件以写权限交给 `peers` 组；已存在的文件用 `chgrp` 和 `chmod` 交给这个组，做法见[以配置文件权限管理 Broker]({{< relref "management-permissions.md" >}}#管理组)。文件不存在、由系统级 Broker 经 `set_config` 或 `peers-broker config set` 新建时，文件以 root 为属主、权限 `0600`：Broker 不知道管理组，`0600` 也让其他账户读不到 `pairing.static_key`。这样新建的文件没有组写权限，管理员要用[管理组]({{< relref "management-permissions.md" >}}#管理组)一节里的命令把它交给组。`broker.listen` 使用小于 1024 的端口时，不要把文件交给这个组；规则与修复方法见[配置键]({{< relref "docs/reference/configuration" >}}#类型与约束)。Broker 检查调用方对实际文件的访问权限，所以经工具或终端命令能做的事不超出直接编辑文件能做的事。

系统级中继以中继账户运行。它经中继组读取配置文件与用户及密钥文件，两者都改不了；它的数据目录与运行时目录归它所有。

socket 及其权限见[配置键]({{< relref "docs/reference/configuration" >}})。项目配置文件另见[项目配置文件]({{< relref "docs/reference/project-config" >}})，[使用指南]({{< relref "docs/guides" >}})介绍怎样安装服务。
