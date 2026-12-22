---
title: 卸载
linkTitle: 卸载
weight: 24
description: "peers uninstall 移除用户级或系统级安装，询问是否保留数据；只移除服务由 peers-broker remove 与 peers-relay remove 完成。"
---

要卸载本账户的安装，运行：

```sh
peers uninstall
```

系统级安装为主机上的所有账户服务，要以 root 卸载：

```sh
sudo peers uninstall
```

作用的级别按执行命令的账户确定。root 卸载系统级安装；其他账户卸载自己的用户级安装；主机上只有系统级安装时，命令询问是否卸载它，回答 `y` 后经 `sudo` 完成卸载。普通账户两个级别都装了时，命令卸载用户级安装，然后说明怎样卸载系统级安装。

卸载还会删除二进制旁边指向它的 `peers-broker` 与 `peers-relay` 两个链接，并保留这两个名字下的其他文件。它也会删除安装脚本写入的三种补全文件与 man 页。

命令先移除该级别的中继服务，再移除 Broker 服务。加 `--purge` 时还会删除中继的配置文件、用户及密钥文件、数据目录与中继的 drop-in 目录，中继 API 密钥在新安装后不再有效。`relay.data_dir` 指定在 purge 删除路径之外的数据目录会保留，命令打印 `kept the relay data directory <dir>: relay.data_dir in <config file> names it, and --purge removes only <default data dir>`；位于这些路径之内的目录（例如系统级 `/etc/peers` 下、用户级 `~/.peers` 下的目录）会随它们一起删除。系统级下，`--purge` 还会删除 `/var/lib/peers-relay/`，Linux 上还有 `/run/peers-relay/`，macOS 上还有 `/var/log/peers-relay/`，并在中继账户和组由本次安装创建时一并删除它们，输出 `removed account peers-relay` 与 `removed group peers-relay`；安装之前就存在的账户和组会保留。不加 `--purge` 时，中继的这些文件全部保留。

## 保留还是删除数据

账户的 peers 数据目录 `~/.peers` 属于账户本身，而不属于它的用户级安装：配置、中继条目文件 `relays.yaml`、状态目录（state directory）`state/`、身份、审计与服务日志，以及聊天会话与消息记录，都存放在这里。对 root 询问 `Also remove configuration, identity, audit and service logs? [y/N]`；对其他账户询问 `Also remove configuration, identity, audit and service logs, and the chat sessions and their message records in <data directory>? [y/N]`，其中 `<data directory>` 是该账户 `~/.peers` 的绝对路径。除非回答 `y`，这些数据都会保留。

root 以外的账户只给 `--purge` 而不给 `--yes` 时，命令在读取或删除任何内容之前询问 `Remove <data directory>, including the chat sessions and their message records? [y/N]`。回答其他内容时输出 `Nothing was removed.`，以退出码 0 结束。

没有用户级安装的账户，数据目录存在时可以用 `peers uninstall --purge` 删除自己的数据。主机上还有系统级安装时，账户先删除自己的数据，命令再询问是否经 `sudo` 卸载系统级安装；拒绝删除数据时输出 `Nothing was removed.`，之后不再询问。

没有终端时要加 `--yes`：它跳过询问并保留数据，与 `--purge` 同用则删除数据。没有终端又没有 `--yes` 时命令以退出码 1 结束。要删除数据时，命令对只有系统级安装的账户给出 `sudo peers uninstall --purge --yes`，它移除系统级安装，但不删除账户自己的数据；以该账户运行 `peers uninstall --purge --yes` 则两者都删除。

系统级卸载不删除任何账户主目录下的路径。每个账户的聊天会话都保留，root 的也不例外，只能由 `peers chat delete` 删除。[`peers uninstall`]({{< relref "/docs/reference/cli" >}}#peers-uninstall) 说明 `--purge`、`--yes` 与其余行为。

## 删除其他账户的 MCP 注册

命令删除执行 `sudo` 的账户（未经 `sudo` 时即执行命令的账户）在 Claude Code、Codex CLI 和 opencode 里的 MCP 注册；运行另一个程序的注册保持不动。在 opencode 的全局配置里，只有当 `peer` 服务运行的是正在卸载的二进制并带 `mcp --agent-type opencode` 时才删除它，其他成员及其顺序、文件权限都保留。配置带注释，或者 `peer` 服务运行的是别的程序时，文件不动，命令打印要手工执行的步骤。其他注册过 MCP 服务的账户，各自用 `claude mcp remove -s user peer` 和 `codex mcp remove peer` 删除，并从自己的 opencode 配置里删掉 `peer`；以 root 直接运行时只打印这些命令。

## 只卸载服务

只想停止并移除服务、保留二进制时，运行 `peers-broker remove`，系统级服务用 `sudo peers-broker remove`。运行 `peers-relay remove`（系统级加 `sudo`）则只移除中继服务，它的配置文件、用户及密钥文件与数据目录都保留。退出码与其余行为见 [`peers uninstall`]({{< relref "/docs/reference/cli" >}}#peers-uninstall)。

## 嵌入式 Broker

嵌入式 Broker 只存在于运行它的会话期间，会话结束它就结束。不给持久化目录时它不写任何文件，会话结束后磁盘上没有需要删除的东西。给了持久化目录时，会话结束后该目录及其中的文件都会保留：身份密钥、对端、配置，以及存有观察记录、名录记录、名字归属记录和审计日志的状态目录，只有运行会话的账户能读能写。

`peers uninstall` 不移除持久化目录：它移除安装，加 `--purge` 时只移除该层级的数据路径，因此不再有会话使用该目录时请自行删除。放进 git 仓库的持久化目录从仓库中移除即可删除；它的 `state/` 目录未被跟踪，应加进仓库自己的忽略规则，只留在本地检出里。位于 `~/.peers` 内的持久化目录是例外：用户层级的 `peers uninstall --purge` 会移除整个 `~/.peers`，该目录也随之移除。
