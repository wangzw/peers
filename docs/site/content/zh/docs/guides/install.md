---
title: 安装
linkTitle: 安装
weight: 1
description: "按系统级或用户级安装 peers，可用安装脚本、发布归档或手动安装，并提供 shell 补全、手册页和从源码构建。"
---

本指南介绍安装级别、安装指定版本、从发布包安装、安装脚本的选项、安装输出、安装失败、手动安装与从源码构建。一条命令的安装方式见[快速开始]({{< relref "/docs/getting-started" >}})；用 `peers update` 保持更新，见[更新 peers]({{< relref "update.md" >}})。

## 选择安装级别

一条命令安装与发布包里的 `sh ./install.sh` 两种级别都能装。以 root 运行时，脚本不经询问直接装系统级。其他账户在终端里运行、又没有给出指定级别的选项时，会看到询问 `Install for every account on this host? [y/N]`：回答 y 经 `sudo` 安装为系统级，其他回答装成本账户的用户级。没有终端时，非 root 账户装用户级。主机上已有系统级服务时，询问改为 `Upgrade the system installation? [Y/n]`：直接回车或回答 y 升级系统级安装，回答 n 时主机不做任何改动，以退出码 0 结束，并输出 `install.sh: the system installation was left unchanged.`。`--system` 与 `--user` 跳过询问；同时给出两个是用法错误，以 root 给出 `--user` 会被拒绝并提示去掉它。回答 y 之后 `sudo` 不可用时，脚本失败，并给出 `a system install needs sudo, which was not found; install sudo, or pass --user for a user install`。经 `sudo` 安装失败时，脚本输出 `install.sh: the system installation did not complete.` 与 `Fix the error above and run the script again.`；`sudo` 没有运行安装程序时，例如密码输错，输出 `install.sh: the system installation did not complete: sudo did not run the installer.` 与 `Fix the problem sudo reported above, or pass --user for a user install.`。两者都以退出码 1 结束。

无论装成哪一级，`peers` 命令都按执行它的账户确定级别：以 root 运行（包括 `sudo`）时作用于系统级，其他账户运行则作用于该账户的用户级。任何命令都没有选择级别的选项。与正在运行的 Broker 打交道的命令，`peers-broker status`、`peers-broker audit`、`peers-broker online`、`peers-broker offline`，连到服务该账户的 Broker：本账户有用户级 Broker 在运行时用它，否则用系统级 Broker。

## 用一条命令安装

安装指定版本时，先设好版本号，再传 `--version`：

```sh
VERSION={{< release >}}
curl -fsSL https://github.com/wangzw/peers/releases/latest/download/install.sh | sh -s -- --version "$VERSION"
```

`--version` 必须写在所有其他参数之前。它指定一个已发布的版本；这个版本没有可安装的发布包时，脚本中止并报 `version <version> not found`。其余参数原样传给发布包里的 `install.sh`，所以下一节的选项在这里同样可用。

这条命令要求 macOS 或 Linux、amd64 或 arm64；用 `curl` 取脚本，脚本内部下载发布包时用 `curl` 或 `wget`；有 `tar`；有 `sha256sum` 或 `shasum`；能访问 github.com。系统级安装还需要 `sudo`。

除非用 `--version` 指定了版本，脚本会取最新正式版本的版本号，然后把本平台的发布包和同一版本的 `checksums.txt` 下载到临时目录，校验发布包，解压后执行其中的 `install.sh`。脚本的每次下载都只走 HTTPS；无论用 `curl` 还是 `wget`，遇到跳转到 http 地址都会拒绝。下载失败或校验和不符时，脚本中止，主机上不留任何改动；脚本退出或被中断时，临时目录会被删除。脚本自身没下载完整时什么都不会执行，因为它的工作在最后一行才开始。

把脚本通过管道交给 shell，信任程度与手动从 GitHub Releases 下载发布包相同。发布没有签名，`checksums.txt` 与发布包来自同一个发布，所以校验和相符只能说明下载没有损坏，证明不了这个发布本身可信。想先看过再执行，可以先把脚本下载下来，读一遍，再在它所在的目录执行：

```sh
curl -fsSLO https://github.com/wangzw/peers/releases/latest/download/install.sh
sh install.sh
```

脚本做的事情与发布包里的 `install.sh` 相同，见下一节。

## 从发布包安装

peers 以 `tar.gz` 发布包的形式放在 [GitHub Releases](https://github.com/wangzw/peers/releases/latest) 上。下载对应平台和架构的发布包，以及同一发布里的 `checksums.txt`：

```sh
VERSION={{< release >}}
curl -LO https://github.com/wangzw/peers/releases/download/v${VERSION}/peers_${VERSION}_<os>_<arch>.tar.gz
curl -LO https://github.com/wangzw/peers/releases/download/v${VERSION}/checksums.txt
```

把 `<os>_<arch>` 换成 `darwin_amd64`、`darwin_arm64`、`linux_amd64` 或 `linux_arm64`。下面的校验与解压示例用 arm64 发布包；在 amd64 主机上，把 `arm64` 换成 `amd64`。

使用前先用 `checksums.txt` 校验发布包。Linux 上：

```sh
VERSION={{< release >}}
grep peers_${VERSION}_linux_arm64.tar.gz checksums.txt | sha256sum -c -
```

macOS 上用 `shasum`：

```sh
VERSION={{< release >}}
grep peers_${VERSION}_darwin_arm64.tar.gz checksums.txt | shasum -a 256 -c -
```

新建一个目录，把发布包解压进去：发布包没有外层目录，不新建目录时，`peers` 二进制、`LICENSE`、`README.md`、`install.sh`、`third_party/`、`THIRD_PARTY_LICENSES/` 与 `man/` 都会直接落在当前目录：

```sh
VERSION={{< release >}}
mkdir peers-${VERSION}
tar -xzf peers_${VERSION}_darwin_arm64.tar.gz -C peers-${VERSION}
```

Linux 上把 `darwin` 换成 `linux`。

进入解压出的目录并运行脚本：

```sh
VERSION={{< release >}}
cd peers-${VERSION}
sh ./install.sh
```

脚本会像在线命令一样询问级别；见[选择安装级别](#选择安装级别)。

用户级安装把二进制装到 `~/.local/bin`，安装并启动用户级 Broker 服务，并用 Claude Code 以及（`PATH` 上有 `codex` 和 `opencode` 命令时）Codex CLI 和 opencode 为你的账户注册 MCP 服务。系统级安装把二进制装到 `/usr/local/bin`，安装并启动系统级 Broker 服务，并用同样的程序为执行安装的账户注册 MCP 服务；它还会创建 `peers` 组，并询问是否把这个账户加入组内。管理组的含义、这个询问及其效果见两种级别都会在二进制旁放置符号链接 `peers-broker` 与 `peers-relay`，两者都是指向 `peers` 的相对链接。[管理组]({{< relref "management-permissions.md" >}}#管理组)。

在 Linux 上，脚本只在 systemd 运行时安装服务。在容器里、没有 systemd 的 WSL 里，或者精简发行版上，它会安装二进制、生成配置文件、注册 MCP 服务、打印没有注册 Broker 服务的原因，并以 0 退出。用汇总里的 `start:` 命令启动 Broker 并保持运行：开机或登录时没有任何东西启动它，脚本也不会在后台启动任何东西。

脚本接受这些选项：

| 选项 | 作用 |
|---|---|
| `--system` | 不经级别询问装为系统级；不是 root 时，脚本经 `sudo` 重新执行自己。 |
| `--user` | 不经级别询问装为本账户的用户级。不能与 `--system` 同时给出。 |
| `--prefix <dir>` | 把二进制装到 `<dir>`，代替默认目录：用户级安装为 `~/.local/bin`，系统级安装为 `/usr/local/bin`。不给该选项时，若同一级别已安装服务，二进制装到该服务所运行二进制所在的目录。 |
| `--no-service` | 不安装 Broker 服务，仍会生成配置文件，需要[自己启动 Broker](#启动-broker)。 |
| `--no-mcp` | 不在任何 agent 程序里注册 MCP 服务，Claude Code、Codex CLI 和 opencode 都不注册。 |
| `--admin-group <name>` | 改用组 `<name>` 管理系统级 Broker，代替默认的 `peers` 组；组名只能以小写字母或下划线开头，其后只能是小写字母、数字、下划线或连字符。只在与 `--system` 同用时有效。 |
| `--join-admin-group` | 不询问，直接把执行安装的账户加入管理组。只在与 `--system` 同用时有效。 |
| `--no-admin-group` | 不询问是否把执行安装的账户加入管理组。只在与 `--system` 同用时有效。 |

`--join-admin-group` 与 `--no-admin-group` 同时给出是用法错误。

脚本可以重复执行：不给 `--prefix` 时，它替换已安装服务所运行二进制所在的目录中的二进制，用新二进制重启服务，不会重复注册 MCP 服务。已安装服务的定义读不出来，或者它指定的目录已经不存在时，脚本打印一条警告，写明定义文件，并安装到默认目录。如果已经注册为别的命令，脚本保留原有注册；要改过来，先运行 `claude mcp remove -s user peer`，再执行一次脚本。已经存在的 Codex CLI 注册同样保留；要改过来，先运行 `codex mcp remove peer`，再执行一次脚本。对 opencode，脚本读取账户的全局 opencode 配置，已有的 `peer` 服务原样保留，命令不同时会说明这一点；配置带注释、不是合法 JSON 或读不出来时不改动它，改为打印要执行的命令。较早版本做出的注册不带 `--agent-type`，而 `peers mcp` 现在要求这个参数；这种注册脚本也保留，所以要先用 `claude mcp remove -s user peer` 删掉它，再执行一次脚本（或执行注册命令），然后用 `/mcp` 重新连接服务。脚本不访问网络，安装用的所有文件都来自解压出的发布包。

传了 `--no-mcp` 时，脚本哪个程序都不注册，需要自己执行手动一节里的注册命令。找不到 `claude` 时，它打印要执行的 `claude mcp add --scope user peer -- <binary> mcp --agent-type claude-code` 命令；找不到 `codex` 时，打印 `codex mcp add peer -- <binary> mcp --agent-type codex` 命令；找不到 `opencode` 时，打印 `opencode mcp add --global peer -- <binary> mcp --agent-type opencode` 命令。不经 `sudo` 直接以 root 运行且没有可注册的账户时，它打印这三条命令。

对应级别的配置文件不存在时，由 `peers-broker install` 生成它，列出全部配置项：用户级服务是 `~/.peers/config.yaml`，系统级服务是 `/etc/peers/config.yaml`。不注册服务的安装，无论是传了 `--no-service` 还是主机没有服务管理器，都由 `peers internal write-config` 自己生成配置文件：用户级为 `~/.peers/config.yaml`，权限 `0600`，所在目录 `~/.peers` 以 `0700` 创建；系统级为 `/etc/peers/config.yaml`，归 root 所有，权限 `0600`，所在目录 `/etc/peers` 以 `0755` 创建，不创建管理组。事后执行 `sudo peers-broker install` 不会改动这个文件，所以它的组和权限仍是 `0600`，管理组无法管理 Broker；要给某个组授权，按[以配置文件权限管理 Broker]({{< relref "management-permissions.md" >}}#管理组)操作。[配置键]({{< relref "/docs/reference/configuration" >}})介绍这个文件。

macOS 上，脚本自己清除二进制上的隔离属性，所以用浏览器下载也不需要额外步骤。用户级安装目录不在 `PATH` 上时，脚本会提示；把它加入 `PATH` 才能按名字运行 `peers`。macOS 上的用户级服务需要图形登录会话；没有图形会话的主机改用系统级安装或 `--no-service`。

系统级安装把二进制装成 root 所有、权限 `0755`，二进制所在目录不存在时，会连同缺失的上级目录一起创建。它不检查二进制所在目录及其上级目录归谁所有：能写其中某一级的账户可以替换二进制，系统级 Broker 下次启动时会以 root 运行被替换的文件。请选择只有管理员可写的 `--prefix`。

## 补全与 man 页

安装脚本用刚装好的二进制为 `peers`、`peers-broker` 与 `peers-relay` 写入 shell 补全：每个 shell 里，每个程序名各一份补全。系统级安装装好 bash、zsh 与 fish 的补全；用户级安装装好 bash 与 fish 的补全，并打印手动启用 zsh 补全的命令。主机上没有 fish 时，两个级别都不装 fish 补全。

也可以用 `<program> completion <shell>` 自己生成补全脚本，其中 `<program>` 是 `peers`、`peers-broker` 或 `peers-relay`，把输出写进你的 shell 读取补全的目录；支持 `bash`、`zsh`、`fish` 与 `powershell`。

系统级安装还会写入三个程序名的 man 页：客户端的 man 页在第 1 节 `/usr/local/share/man/man1`，`peers-broker` 与 `peers-relay` 的 man 页在第 8 节 `/usr/local/share/man/man8`，所以 `man peers`、`man peers-broker` 与 `man peers-relay` 都能查看，`man 8 peers-broker` 打开程序页。man 页位于发布包的 `man/` 目录。

系统级安装写入 shell 补全与 man 页时，不看这些目录及其上级目录归谁所有、组与其他账户能否写入，因此能写其中某一级目录的账户，事后可以改动这些文件。安装从 `/usr/local` 起逐级处理，缺失的目录以权限 `0755` 创建；某一级是符号链接或不是目录时，安装跳过这一类文件。文件本身的位置上是符号链接时，安装替换这个链接，不顺着它写入。每跳过一类文件打印一条警告；man 页按节各一条，只在该节的页存在于发布包时才打印，其余安装照常完成。跳过某个 shell 里某个程序名的补全时，警告为

```
install.sh: warning: skipped the <shell> completion for <program>: <reason>; install it with: <prefix>/<program> completion <shell> > <path>
```

跳过某一节的 man 页时，警告为

```
install.sh: warning: skipped the man pages: <reason>; copy them from the man/ directory of the release archive into <dir>
```

补全或 man 页写入失败时也会打印警告：补全按程序名与 shell 各一条，man 页按节各一条，列出该节里每个失败页的文件名。补全的警告为

```
install.sh: warning: could not write the <shell> completion for <program> to <path>
```

man 页的警告为

```
install.sh: warning: could not write the man pages <page>, <page> into <dir>; copy them from the man/ directory of the release archive
```

用户级安装用同样的方式写入自己的目录，不从 `/usr/local` 逐级处理。

## 安装输出

安装成功的汇总以 `peers <version> Broker service installed (<level> level, starts at <login|boot>)` 开头。脚本替换已安装的版本时，会在汇总之前先输出一行：新版本更晚时输出 `Upgraded from <old>.`，更早时输出 `Downgraded from <old>.`，相同时输出 `Reinstalled peers <version>.`，两个版本无法比较先后时输出 `Replaced peers <old>.`。汇总给出级别、二进制路径、版本、配置文件路径、运行日志位置、审计日志路径，以及启动、停止、重启与卸载 Broker 的命令。系统级安装的汇总还有一行 `admin group:`，给出管理组和本次安装得到它的方式：`(created)`、`(existing, members: <a, b>)`、`(existing, no members listed)`，安装没有读成员名单时为 `(existing)`。系统级安装的启动、停止、重启与卸载命令带 `sudo`。[文件与路径]({{< relref "/docs/reference/files" >}})列出配置、运行日志、审计日志与运行时目录的路径。

不注册服务的安装，无论是传了 `--no-service` 还是主机没有服务管理器，改用下面的汇总：

```
peers <version> installed (no service)
  binary:     <path>
  config:     <path> (generated|kept)
  start:      [sudo ]<binary directory>/peers-broker run
  MCP:        <state>
  Codex:      <state>
  opencode:   <state>
```

最后一句是 `No service starts the Broker; run the start command in a terminal and leave it running.`。`config:` 行给出配置文件的路径，并注明这次安装是写入了文件还是沿用了已有文件：`(generated)` 或 `(kept)`。`MCP:` 行报告 Claude Code 的注册，`Codex:` 行报告 Codex CLI 的注册，`opencode:` 行报告 opencode 的注册，带服务和不带服务的汇总都会打印这三行。

安装失败时，输出写明原因：地址已被占用时给出地址、配置文件与 `broker.listen`；服务管理器报错时给出执行的命令与它的输出；权限不足时给出路径和缺少的权限；Broker 在启动阶段退出时给出运行日志里的原因。只有服务在运行、Broker 进入降级运行时，安装才保留服务，输出一句指向 `peers-broker status` 的话，并以退出码 3 结束；安装失败时写入或启用的服务，不会在开机或登录时自动启动。细节见 [peers-broker install]({{< relref "/docs/reference/cli-broker" >}}#peers-broker-install) 与 [FAQ 的端口一问]({{< relref "/docs/faq" >}}#端口被占用时会怎样)。

卸载安装见 [peers uninstall]({{< relref "/docs/reference/cli" >}}#peers-uninstall)；启动、停止与重启服务见 [service start, stop and restart]({{< relref "/docs/reference/cli-broker" >}}#peers-broker-start-stop-and-restart)。

## 手动安装

照上一节下载、校验并解压发布包，然后手动安装二进制。下面的命令在 `peers-${VERSION}` 目录的上一级执行；如果上一节已经进入该目录，先 `cd ..` 返回。

macOS 上，浏览器下载的文件带有隔离属性，而二进制没有签名，也没有经过公证，所以清除之前 macOS 会阻止运行二进制。如果发布包是浏览器下载的，先从解压出的二进制上清除：

```sh
VERSION={{< release >}}
xattr -d com.apple.quarantine peers-${VERSION}/peers
```

用 `curl` 或 `wget` 从命令行下载不会带上这个属性。

如果要安装系统级服务，用[把 Broker 安装为服务]({{< relref "run-as-service.md" >}})里的 `sudo install` 代替下面的 `mv`。

把二进制移到 `PATH` 上的目录：

```sh
VERSION={{< release >}}
mkdir -p ~/.local/bin
mv peers-${VERSION}/peers ~/.local/bin/
peers --version
```

最后一条命令打印的版本与下载的版本一致。`peers-broker --version` 与 `peers-relay --version` 打印同一行 `peers <version>`。

在二进制旁创建两个程序名链接，让 `peers-broker` 与 `peers-relay` 指向同一个二进制：

```sh
ln -s peers ~/.local/bin/peers-broker
ln -s peers ~/.local/bin/peers-relay
```

### 注册 MCP 服务

用你使用的程序为账户注册一次 MCP 服务。Claude Code 用：

```sh
claude mcp add --scope user peer -- peers mcp --agent-type claude-code
```

Codex CLI 用：

```sh
codex mcp add peer -- peers mcp --agent-type codex
```

Codex 会话若使用默认以外的 Codex home，注册时要带上 `CODEX_HOME`：`codex mcp add peer --env CODEX_HOME=<dir> -- peers mcp --agent-type codex`，因为会话不会把这个变量传给由它启动的 MCP 服务进程。

两个程序里的服务名都必须是 `peer`。Claude Code 把工具显示为 `mcp__peer__<tool>`，权限规则也按这个名字写。如果 `peers` 不在 `PATH` 上，就换成它的绝对路径。

分别检查注册结果：

```sh
claude mcp get peer
codex mcp get peer
```

Claude Code 的输出里有 `Scope: User config`，Codex CLI 的输出里有命令和它的参数。此后启动的会话都能找到名为 `peer` 的服务。

对 opencode，在账户的全局配置里注册同一个服务：

```sh
opencode mcp add --global peer -- peers mcp --agent-type opencode
```

opencode 的后台服务会在下一次会话时用上新增的服务，不需要重启或执行 `opencode reload`，所以新的 opencode 会话在第一次工具调用时就能用上 peers。

### 启动 Broker

[用一条命令安装]({{< relref "/docs/getting-started" >}})以及用发布包脚本安装，这两种方式都会替你启动服务。如果安装时用了 `--no-service`、主机没有服务管理器，或者手动安装，就要自己启动 Broker。

会话只连接 Broker，不会启动它；例外是在自己的 MCP 服务进程里运行嵌入式 Broker 的会话（见[运行嵌入式 Broker]({{< relref "embedded-broker.md" >}})），它不需要任何安装。主机上已经有你能使用的系统级 Broker 时，跳过这一步，会话会连接到它。

否则，安装用户级服务，安装完成就会启动，此后随登录启动：

```sh
peers-broker install
```

用户级安装不能用 root 运行；在 macOS 上还需要图形登录会话，没有图形会话的主机改用系统级服务：以 root 或请管理员执行 `sudo peers-broker install`，做法见[运行系统级 Broker]({{< relref "system-broker.md" >}})。另一种做法是在 Claude Code 之外的终端里运行 Broker，并保持运行：

```sh
peers-broker run
```

它会以权限 `0700` 创建缺失的 `~/.peers`；手工建好的 `~/.peers` 若给组或其他人任何权限，Broker 启动时会把它连同其中的 Broker 文件收紧到 `0700` 与 `0600`，每个路径写一条警告。

启动 Broker 之后，会话不必重新连接 MCP 服务。用户级与系统级，以及如何卸载服务，见[把 Broker 安装为服务]({{< relref "run-as-service.md" >}})。

## 从源码构建

从源码构建需要 Go 1.27.5。克隆仓库并构建：

```sh
VERSION={{< release >}}
git clone https://github.com/wangzw/peers
cd peers
go build -trimpath -ldflags "-X main.version=$VERSION" -o peers ./cmd/peers
```

不带 `-ldflags` 时，`peers --version` 输出 `peers dev`，这样的二进制不能用 `peers update` 更新。不支持用 `go install …@version` 安装，因为 `go.mod` 里的 `replace` 指令指向一份随仓库附带的依赖。

构建产物 `peers` 就在当前目录；把它放进 `PATH`、注册 MCP 服务并启动 Broker，做法见上面的手动安装一节。
