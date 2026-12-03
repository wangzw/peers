---
title: 更新
linkTitle: 更新
weight: 8
description: "peers 自动检查 GitHub 上的新版本，由你在终端安装更新；正在运行的 Broker 要重启之后才会用上新版本。"
---

peers 会检查自己有没有新版本，由你在终端安装。检查是自动的；`peers update` 默认先请你确认，除非加 `--yes`，并且由命令自己的进程替换二进制。

## 检查新版本

Broker 的正式发布版本启动后会检查 GitHub：先等约一分钟，检查一次，此后默认每 24 小时检查一次。检查在 Broker 进程里进行，一个 Broker 覆盖连到它的所有会话。

有新版本时，两个地方会显示。`peers service status` 的最后一行如下，其中 `<latest>` 是最新版本，`<installed>` 是已安装版本：

```text
Update: <latest> available (current <installed>); run peers update
```

有可用新版本时，某次工具结果的末尾会附上：

```text
peers <latest> is available (this Broker runs <installed>). To update, the user runs `peers update` in a terminal.
```

系统级 Broker 的提示里写的是 `sudo peers update`。提示只给出命令，不给出任何工具。

同一个版本在一个会话中只提示一次；会话开着期间出了新版本，之后的工具调用会再提示一次。MCP 服务在第一次工具调用时向 Broker 查询更新状态，此后最多每 10 分钟查询一次。不是正式发布版本的构建，例如不带 `-ldflags` 从源码构建的二进制，不检查，也不会出现这两行。

两个配置键控制检查：`update.check` 打开或关闭检查，`update.check_interval` 设置间隔，默认 24 小时，最短 1 小时。取值与默认值见[配置键]({{< relref "/docs/reference/configuration" >}})。

## 更新二进制

`peers update` 只安装更新的正式发布版本。要安装指定版本，包括回退到更旧的版本，可以用安装脚本的 `--version`；见[用一条命令安装]({{< relref "install.md" >}}#用一条命令安装)。

在终端运行：

```sh
peers update
```

命令先拒绝不是正式发布版本的二进制。随后，调用者不是 root、而正在运行的二进制正是系统级服务定义启动的那个文件时，命令拒绝执行。之后才在改动任何东西之前询问。回答 `y` 或 `yes` 才会继续；其他回答会取消更新，二进制保持原样。确认之后，命令才查询最新发布版本并替换二进制。

加 `--yes` 可以跳过询问。标准输入不是终端时，例如在脚本或计划任务里，命令要求带 `--yes`，否则拒绝执行，并给出 `standard input is not a terminal; pass --yes to proceed without asking`。已经是最新版本时，命令打印 `peers {{< release >}} is up to date`，直接退出，不做任何改动。

命令的完整说明见[命令行]({{< relref "/docs/reference/cli" >}})。

### 更新用户级安装

以拥有该安装的账户运行 `peers update`。你确认之后，如果查到更新的发布版本，命令打印已安装版本、可用版本与发布页面，下载适用于本平台与架构的发布包，并与 `checksums.txt` 比对。它运行新二进制核对报出的版本是否符合预期，然后在保留原有权限模式与属主的前提下替换二进制。它输出：

```text
peers <installed> is installed. Update to the latest release? [y/N] y
peers <installed> is installed; version <latest> is available.
Release: https://github.com/wangzw/peers/releases/tag/v<latest>
The new binary takes effect the next time the Broker starts.
```

命令不启动也不重启任何服务，因为服务可能是有意停掉的。正在运行的 Broker 会一直用旧版本，直到重启；没有在运行的 Broker 在下次启动时用上新版本。

### 更新系统级安装

系统级安装以 root 更新。运行：

```sh
sudo peers update
```

调用者不是 root、而正在运行的二进制正是系统级服务定义启动的那个文件时，命令拒绝执行，并给出 `the system-level installation is updated as root; run sudo peers update`；这一步在提问之前、在任何下载之前。二进制是另一个文件的账户，或主机上没有系统级服务定义时，不受这条规则拒绝。

命令做的工作与用户级安装相同，不启动也不重启任何服务。新二进制在系统级 Broker 下次重启时生效。

下载使用运行 `peers update` 的进程的代理环境变量。

### 没有正在运行的 Broker

每次更新都由命令自己执行，不需要正在运行的 Broker。命令检查二进制所在目录是否可写，不可写时在任何下载之前停下，并提示系统级安装改用 `sudo peers update`。

## 重连已打开的会话

替换二进制不会改变任何正在运行的进程。正在运行的 Broker 会一直用旧版本，直到重启；连到它的会话也一直运行旧的 MCP 服务，直到 Broker 重启、每个会话用 `/mcp` 重连或重开。没有在运行的 Broker 在下次启动、会话连上它之后就会用上新版本。

更新也可能改变链路协议版本。已配对的 Broker 只有使用同一个版本才能建立链路，所以遇到这种更新时，与本机配对的主机也要更新到同一版本，链路才会恢复；配对关系保留，对方更新后拨号方会自动重新建立链路。

## 按安装方式选择命令

| 安装方式 | 命令 | 处理方式 |
|---|---|---|
| 用户级：未安装系统级服务，由以下任一方式安装：对 `Install for every account on this host? [y/N]` 回答 n 或直接回车、以非 root 账户在没有终端时运行、带 `--user`，或手工把二进制放进 `~/.local/bin` | `peers update` | 命令替换二进制，下次启动时生效。 |
| 系统级：带 `--system` 或对级别询问回答 y 的安装命令，或以 root 运行，或手工 `sudo install` 到 `/usr/local/bin` | `sudo peers update` | 命令以 root 替换二进制，下次重启时生效。 |
| 没有正在运行的 Broker | 用户级用 `peers update`，系统级用 `sudo peers update` | 命令替换二进制，不启动也不重启任何服务。 |

用 `-ldflags` 以发布版本号从源码构建的二进制，按它所属安装方式对应的一行处理。不带 `-ldflags` 从源码构建的二进制报出的版本是 `dev`；它不是正式发布版本，命令会拒绝执行，并给出 `version "dev" is not a release build; only release builds can update themselves`。要就地更新，请安装正式发布版本。

二进制是符号链接时，命令会解析链接，替换它指向的文件。

## 关闭更新检查

要让 Broker 不再检查：

```sh
peers config set update.check false
```

提示会立刻消失：`peers service status` 不再打印 `Update` 一行，会话也不再出现更新提示。无法访问 GitHub 的主机可以一直关着检查；只有你自己运行 `peers update` 时，命令才会访问 GitHub。

[安全模型]({{< relref "/docs/security" >}})说明检查发出的网络访问。
