---
title: 把 Broker 安装为服务
linkTitle: 把 Broker 安装为服务
weight: 7
description: "把 Broker 安装为用户级或系统级服务，让它随登录或开机启动、持续运行并在重启后恢复，还可以启动、停止和移除。"
---

Claude Code 会话只连接 Broker，不启动服务。启动 Broker 有三种办法：安装为服务，在终端里运行，或者让会话在自己的 MCP 服务进程里运行一个嵌入式 Broker，主机上不用安装任何东西（见[运行嵌入式 Broker]({{< relref "embedded-broker.md" >}})）。安装为服务后，它立刻启动，此后随登录或开机启动，持续运行，机器重启后也会恢复。

安装命令已经安装并启动服务，所以本页介绍手动安装，以及用 `--no-service` 安装后、或者在没有服务管理器的主机上补装服务。先停掉自己在终端启动的 Broker、卸载服务这两节，对所有安装方式都适用。

`peers service` 中安装、移除和控制服务的每条命令都按执行它的账户确定级别：以 root 运行（包括 `sudo`）时作用于系统级服务，其他账户运行则作用于该账户的用户级服务。任何命令都没有选择级别的选项；要用系统级服务，就加 `sudo`。

## 先停掉自己在终端启动的 Broker

如果你在这个账户下用终端运行过 `peers service run`，先在那个终端里停掉它，再安装服务。安装时如果已有 Broker 正在应答，而且不是这个服务启动的，安装会失败，因为这个 Broker 占着账户锁。

## 安装用户级服务

主机上已经有你能使用的系统级 Broker 时，不需要安装用户级服务。

用拥有会话的账户运行安装命令：

```sh
peers service install
```

命令写入单元文件或 plist，启用服务，并立即启动 Broker。它会等 Broker 应答，最多等 20 秒；Broker 没有应答时，安装失败，并给出服务日志的位置。重新安装会用新的二进制替换正在运行的 Broker。用户级安装不能用 root 运行，因为单元属于一个账户。位于临时目录里的二进制会被拒绝安装，用户级与系统级都如此。

`~/.peers/config.yaml` 不存在时，安装会生成它，内容是一份列出全部键的模板：有固定默认值的键写出取值，其余键写成注释并附示例值或空占位。文件属主是执行安装的账户，权限为 `0600`；已存在的文件不改动。安装汇总的 `config:` 一行以 `(generated)` 或 `(kept)` 结尾。[配置键]({{< relref "docs/reference/configuration" >}})介绍生成的文件。

在装有 systemd 的 Linux 上，单元文件是 `~/.config/systemd/user/peers.service`（或位于 `$XDG_CONFIG_HOME` 下）。在 macOS 上，LaunchAgent 是 `~/Library/LaunchAgents/io.github.wangzw.peers.plist`，安装只能在图形登录会话里执行；没有图形会话的主机改用系统级服务。

单元或 plist 以该账户身份运行 `peers service run --allow-degraded`，所以 Broker 无法绑定监听地址时会进入仅本机降级，继续服务这个账户。它在账户登录时启动，Broker 退出后重新启动。

## 安装系统级服务

系统级安装以 root 运行，让 Broker 在开机时启动。对安装命令的级别询问回答 y，或者以 root 运行，就能一步装好二进制与服务；这个询问见[安装 peers]({{< relref "install.md" >}})。下面的步骤则手动完成这两部分。脚本还会询问是否把执行安装的账户加入管理组。[管理组]({{< relref "management-permissions.md" >}}#管理组)介绍这个组、对这个询问的回答，以及控制这个询问的选项。

服务以 root 身份运行这个二进制，所以按下例把它装成 root 所有、组和其他人不可写。安装不检查二进制及其目录的属主或写权限：能写这个二进制或它某个目录的账户可以替换它，让它在下次启动时以 root 运行。在 Linux 上，系统 Broker 服务的每个账户还必须能执行这个二进制、能进入它上面的每一级目录。请使用只有管理员可写、所有账户都能进入的目录，例如 `/usr/local/bin`：

```sh
VERSION={{< release >}}
sudo install -o root -g 0 -m 0755 peers-${VERSION}/peers /usr/local/bin/peers
sudo /usr/local/bin/peers service install
```

安装会解析二进制路径里的符号链接，把真实路径写进服务定义，并拒绝位于临时目录里的二进制，然后立即启动 Broker。

在 Linux 上，命令写入 `/etc/systemd/system/peers.service`，启用并启动它；在 macOS 上写入并加载 `/Library/LaunchDaemons/io.github.wangzw.peers.plist`。系统级安装还会在 `/etc/peers/config.yaml` 不存在时，用系统级模板生成它，属主为 root，属组为 `peers`，权限 `0660`；已存在的文件不改动，安装会打印把已有文件交给该组的命令。[管理组]({{< relref "management-permissions.md" >}}#管理组)介绍这个组。

## 卸载服务

用同一个账户运行 `peers service remove`，可以卸载用户级服务。卸载系统级服务用 `sudo /usr/local/bin/peers service remove`。命令停止 Broker 并只删除服务定义；二进制与 MCP 注册都会保留。没有安装过服务时，命令照常成功，并报告未安装，所以可以放心重复执行。root 以外的账户，用户级没有服务而系统级有服务时，命令以退出码 1 结束，并提示改用 `sudo peers service remove`；细节见[命令行]({{< relref "/docs/reference/cli" >}}#peers-service-remove)。要卸载整个安装，运行 [`peers uninstall`]({{< relref "/docs/reference/cli" >}}#peers-uninstall)，系统级安装加 `sudo`。

## 启停服务

用 `peers service stop` 与 `peers service start` 停止和启动服务，用 `peers service restart` 重启；系统级服务用 `sudo` 运行。退出码见[命令行]({{< relref "/docs/reference/cli" >}}#peers-service-start-stop-and-restart)。

## 检查服务

在终端运行 `peers service status`，它报告服务本账户的 Broker：本账户有用户级 Broker 在运行时用它，否则用系统级 Broker。输出包含本 Broker 的头部，写明级别、版本、别名、指纹与对外地址，然后是 `Agents` 表与 `Relays` 表，没有 Agent 或中继时分别写 `Agents: none` 与 `Relays: none`。其他 Broker 及其链路状态由 `peers broker list` 列出。服务管理器里也能看到 Broker：`systemctl --user status peers.service`、`systemctl status peers.service`，或者用 `launchctl print` 查看标签 `io.github.wangzw.peers`。

每个账户只保留一个 Broker。用同一个账户再启动一个 Broker 会失败，错误说明已有实例在运行，无论它要绑定哪个地址。另一个账户的 Broker 已占了端口时，安装失败；已装好的服务之后才遇到端口被占用时，进入仅本机降级。

## 把中继安装为服务

中继是另一种 peers 服务。在 `peers service` 命令后加 `--relay`，命令作用于同一级别的中继服务，而不是 Broker 服务；级别仍由执行命令的账户决定，以 root 运行（包括 `sudo`）时作用于系统级中继服务，其他账户运行时作用于该账户的用户级中继服务。安装中继服务不创建管理组：用户级安装时，中继的文件属于执行命令的账户；系统级安装时，它们属于 root 和中继组 `peers-relay`，中继以中继账户运行。

用应当拥有中继服务的账户安装：

```sh
peers service install --relay
```

命令写入单元文件或 plist，在文件不存在时生成中继的配置文件与用户文件（用户级权限 `0600`，系统级 `0640`），并以权限 `0700` 创建中继数据目录，然后检查监听地址是否空闲。`relay.tls: self_signed` 时，`relay.address` 没写端口则中继监听 `:443`，写了端口则监听 `:17444`；`relay.tls: off` 时监听 `127.0.0.1:17444`；`relay.listen` 写了别的地址时以它为准。[文件与路径]({{< relref "/docs/reference/files" >}}#服务定义)列出服务定义路径与运行日志位置。

中继的配置没有设置 `relay.address` 时，中继服务不会启动。安装只注册服务、不启动它，并打印：

```
The relay service was not started: /home/alice/.peers/relay.yaml does not set relay.address.
Set relay.address there to the host:port Brokers use to reach this relay, then run peers service start --relay.
```

在配置文件里设置 `relay.address`，再启动服务。启动、停止、重启和移除中继服务分别用 `peers service start --relay`、`peers service stop --relay`、`peers service restart --relay` 与 `peers service remove --relay`：

```sh
peers service start --relay
```

系统级中继服务加 `sudo`。`peers service remove --relay` 停止中继，只删除它的服务定义；配置文件、用户文件和数据目录都会保留。以 root 在前台运行系统级中继会被拒绝，并输出 `a system-level relay runs as account peers-relay; start the service with sudo peers service start --relay, or run it in the foreground with sudo -u peers-relay peers service run --relay`。

运行 `peers service status --relay` 查看本级别的中继服务。这条命令读取服务管理器和中继的状态记录，不连接 Broker：

```
Relay service, user level
  state:        running (pid 4242)
  version:      peers <version>
  address:      relay.example.com:17444
  tls:          self_signed (self-signed certificate valid until <RFC 3339 UTC>)
  listen:       :17444
  started:      <RFC 3339 UTC>
  users:        3 (4 API keys)
  connections:  5 (1 unauthenticated; 0 evicted since start)
  registrations: 2
  pending dials: 0
  relayed connections: 1 of 512 (0 waiting for bandwidth, 0 of them for the relay-wide limit)
```

服务管理器已经在运行中继、但中继还没写出状态记录时，`state` 显示 `starting`；配置里没有设置 `relay.address` 时，中继运行但不提供任何服务，`state` 显示 `running (pid <pid>), not serving`，命令以退出码 1 结束；中继已停止或处于禁用状态时，显示 `not running; start it with peers service start --relay`。中继正在运行或正在启动时，命令以退出码 0 结束，其余情形以 1 结束；本级别没有安装中继服务时，命令打印 `No relay service is installed at the user level; install one with peers service install --relay.`。各种状态与退出码见[命令行]({{< relref "/docs/reference/cli" >}}#peers-service-status)。
