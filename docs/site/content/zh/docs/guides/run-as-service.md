---
title: 把 Broker 安装为服务
linkTitle: 把 Broker 安装为服务
weight: 18
description: "把 Broker 安装为用户级或系统级服务：Linux 上是 systemd 单元，macOS 上是 launchd 服务，随登录或开机启动、持续运行并在重启后恢复，还可以启动、停止和移除。"
---

agent 程序的会话只连接 Broker，不启动服务。启动 Broker 有三种办法：安装为服务，在终端里运行，或者让会话在自己的 MCP 服务进程里运行一个嵌入式 Broker，主机上不用安装任何东西（见[运行嵌入式 Broker]({{< relref "embedded-broker.md" >}})）。安装为服务后，它立刻启动，此后随登录或开机启动，持续运行，机器重启后也会恢复。

安装命令已经安装并启动服务，所以本页介绍手动安装，以及用 `--no-service` 安装后、或者在没有服务管理器的主机上补装服务。先停掉自己在终端启动的 Broker、卸载服务这两节，对所有安装方式都适用。

`peers-broker` 中安装、移除和控制服务的每条命令都按执行它的账户确定级别：以 root 运行（包括 `sudo`）时作用于系统级服务，其他账户运行则作用于该账户的用户级服务。任何命令都没有选择级别的选项；要用系统级服务，就加 `sudo`。

## 先停掉自己在终端启动的 Broker

如果你在这个账户下用终端运行过 `peers-broker run`，先在那个终端里停掉它，再安装服务。安装时如果已有 Broker 正在应答，而且不是这个服务启动的，安装会失败，因为这个 Broker 占着账户锁。

## 安装用户级服务

主机上已经有你能使用的系统级 Broker 时，不需要安装用户级服务。

用拥有会话的账户运行安装命令：

```sh
peers-broker install
```

命令写入单元文件或 plist，启用服务，并立即启动 Broker。它会等 Broker 应答，最多等 20 秒；Broker 没有应答时，安装失败，并给出服务日志的位置。重新安装会用新的二进制替换正在运行的 Broker。用户级安装不能用 root 运行，因为单元属于一个账户。位于临时目录里的二进制会被拒绝安装，用户级与系统级都如此。

`~/.peers/config.yaml` 不存在时，安装会生成它，内容是一份列出全部键的模板：有固定默认值的键写出取值，其余键写成注释并附示例值或空占位。文件属主是执行安装的账户，权限为 `0600`；已存在的文件不改动。安装汇总的 `config:` 一行以 `(generated)` 或 `(kept)` 结尾。[配置键]({{< relref "docs/reference/configuration" >}})介绍生成的文件。

在装有 systemd 的 Linux 上，单元文件是 `~/.config/systemd/user/peers.service`（或位于 `$XDG_CONFIG_HOME` 下）。在 macOS 上，LaunchAgent 是 `~/Library/LaunchAgents/io.github.wangzw.peers.plist`，安装只能在图形登录会话里执行；没有图形会话的主机改用系统级服务。

单元或 plist 经二进制旁的 `peers-broker` 链接以该账户身份运行 `peers-broker run --allow-degraded`，所以 Broker 无法绑定监听地址时会进入仅本机降级，继续服务这个账户；数据目录（包括它的状态目录）或审计日志不可用时，它进入仅诊断降级，报告故障和重启该服务的命令，并每分钟重试一次。它在账户登录时启动，Broker 退出后重新启动。

在 Linux 上，账户的最后一个会话结束后，systemd 就会停掉它（见 [logind.conf](https://www.freedesktop.org/software/systemd/man/latest/logind.conf.html)），除非为该账户启用了 linger（用户驻留）：用 `loginctl enable-linger <account>` 启用后（见 [loginctl](https://www.freedesktop.org/software/systemd/man/latest/loginctl.html)），用户管理器在开机时启动，注销后仍保留，Broker 也随之继续运行。启用 linger 可能需要管理员权限。只通过 SSH 访问的主机（例如服务器）在你注销后没有会话，所以它的用户级 Broker 每次注销都会停止，其他主机要等你重新登录才能连上；这样的主机需要启用 linger，或者改用系统级服务。

## 安装系统级服务

系统级安装以 root 运行，让 Broker 在开机时启动。对安装命令的级别询问回答 y，或者以 root 运行，就能一步装好二进制与服务；这个询问见[安装 peers]({{< relref "install.md" >}})。下面的步骤则手动完成这两部分。脚本还会询问是否把执行安装的账户加入管理组。[管理组]({{< relref "management-permissions.md" >}}#管理组)介绍这个组、对这个询问的回答，以及控制这个询问的选项。

服务以 root 身份运行这个二进制，所以按下例把它装成 root 所有、组和其他人不可写。安装不检查二进制及其目录的属主或写权限：能写这个二进制或它某个目录的账户可以替换它，让它在下次启动时以 root 运行。在 Linux 上，系统 Broker 服务的每个账户还必须能执行这个二进制、能进入它上面的每一级目录。请使用只有管理员可写、所有账户都能进入的目录，例如 `/usr/local/bin`：

```sh
VERSION={{< release >}}
sudo install -o root -g 0 -m 0755 peers-${VERSION}/peers /usr/local/bin/peers
sudo ln -s peers /usr/local/bin/peers-broker
sudo ln -s peers /usr/local/bin/peers-relay
sudo /usr/local/bin/peers-broker install
```

二进制旁的这两个链接让 `peers-broker` 与 `peers-relay` 指向同一个二进制；服务定义通过 `peers-broker` 链接启动 Broker。安装会解析二进制路径里的符号链接，把真实路径写进服务定义，并拒绝位于临时目录里的二进制，然后立即启动 Broker。

在 Linux 上，命令写入 `/etc/systemd/system/peers.service`，启用并启动它；在 macOS 上写入并加载 `/Library/LaunchDaemons/io.github.wangzw.peers.plist`。系统级安装还会在 `/etc/peers/config.yaml` 不存在时，用系统级模板生成它，属主为 root，属组为 `peers`，权限 `0660`；已存在的文件不改动，安装会打印把已有文件交给该组的命令。[管理组]({{< relref "management-permissions.md" >}}#管理组)介绍这个组。

## 卸载服务

用同一个账户运行 `peers-broker remove`，可以卸载用户级服务。卸载系统级服务用 `sudo /usr/local/bin/peers-broker remove`。命令停止 Broker 并只删除服务定义；二进制与 MCP 注册都会保留。没有安装过服务时，命令照常成功，并报告未安装，所以可以放心重复执行。root 以外的账户，用户级没有服务而系统级有服务时，命令以退出码 1 结束，并提示改用 `sudo peers-broker remove`；细节见[命令行]({{< relref "/docs/reference/cli-broker" >}}#peers-broker-remove)。要卸载整个安装，运行 [`peers uninstall`]({{< relref "/docs/reference/cli" >}}#peers-uninstall)，系统级安装加 `sudo`。

## 启停服务

用 `peers-broker stop` 与 `peers-broker start` 停止和启动服务，用 `peers-broker restart` 重启；系统级服务用 `sudo` 运行。退出码见[命令行]({{< relref "/docs/reference/cli-broker" >}}#peers-broker-start-stop-and-restart)。

## 检查服务

在终端运行 `peers-broker status`，它报告服务本账户的 Broker：本账户有用户级 Broker 在运行时用它，否则用系统级 Broker。输出包含本 Broker 的头部，写明级别、版本、别名、指纹与对外地址，然后是 `Agents` 表与 `Relays` 表，没有 Agent 或中继时分别写 `Agents: none` 与 `Relays: none`。其他 Broker 及其链路状态由 `peers broker list` 列出。服务管理器里也能看到 Broker：`systemctl --user status peers.service`、`systemctl status peers.service`，或者用 `launchctl print` 查看标签 `io.github.wangzw.peers`。

每个账户只保留一个 Broker。用同一个账户再启动一个 Broker 会失败，错误说明已有实例在运行，无论它要绑定哪个地址。另一个账户的 Broker 已占了端口时，安装失败；已装好的服务之后才遇到端口被占用时，进入仅本机降级。

## 把中继安装为服务

中继是另一种 peers 服务，由它自己的程序名 `peers-relay` 管理，而不是 `peers-broker`。它的服务命令安装、移除、启动、停止和重启中继服务，级别仍由执行命令的账户决定，以 root 运行（包括 `sudo`）时作用于系统级中继服务。安装、配置与控制中继见[运行中继]({{< relref "run-relay.md" >}})。
