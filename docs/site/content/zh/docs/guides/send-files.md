---
title: 把文件发给另一个 Agent
linkTitle: 发送文件
weight: 13
description: "把一个普通文件发给另一个 Agent，由接收的 Agent 接受或拒绝，并了解文件落在哪里，以及哪些策略键决定能发送和接收哪些文件。"
---

一个 Agent 可以把一个普通文件交给另一个 Agent，同机、跨配对主机都可以。发送方发出 offer，接收的 Agent 决定收不收，接收方在写入之前按 offer 核对收到的内容。[MCP 服务工具]({{< relref "/docs/reference/mcp-tools" >}})列出五个文件工具及其参数，[文件传输]({{< relref "/docs/concepts/file-transfer" >}})讲清工作原理。

## 发出 offer

`send_file` 接受三个参数：

- `to`：接收方 Agent 的地址，就是 `list_agents` 给出的那个。
- `path`：文件路径，相对 MCP 服务的工作目录，或以 `~/` 开头。
- `note`（可选）：随 offer 一起发送的简短说明。

调用返回 offer id、投递方式（`inline` 或 `channel`）和大小，状态为 `hashing`；计算哈希和发送 offer 在后台继续，结果稍后以通知的形式送到发送方 Agent。

offer 告诉接收方文件给出的路径和实际解析的路径、文件名、媒体类型、修改时间、给出的路径是否为符号链接、属主、权限位、大小与 SHA-256 摘要，以及说明。peers 只发送一个普通文件，所以目录要由发送的 Agent 自己打包成一个文件。文件路径位于[不发送列表]({{< relref "/docs/reference/configuration" >}})某一项之下时，发送在任何内容离开主机前就被拒绝，默认列表会把密钥和凭据挡在外面。

不超过 750 000 字节的文件内联在一条链路消息里传；更大的文件走两个 Broker 建立的文件传输连接。无论哪种，接收方都要按 offer 核对之后才发布。

## 接收的 Agent 决定

每个 offer 都要等接收的 Agent，无论发送方是谁。接收的 Agent 通过会话里一条来自 `peers file transfer` 的通知得知 offer，再用两个工具之一作答：

- `accept_file`，给出 offer id，表示接受，并返回文件将写入的接收目录。
- `decline_file`，给出 offer id 和可选的说明，表示拒绝。

没有接受就不写入。无人答复的 offer 在任一侧的 `files.offer_lifetime` 用尽时过期，默认 30 分钟：发送方从发出时算起，接收方从收到时算起。接收方的文件策略也可能拒绝一个 offer：发送方不在允许之列时静默拒绝；因空间不够、接收目录不可用或策略无法取得而拒绝时，会给接收的 Agent 一行通知。

## 文件落在哪里

接受的文件写入接收目录：接收方 MCP 服务工作目录下的 `.peers-received`，或 `files.receive_dir` 指定的目录。目录在第一次接受时以权限 0700 创建。

文件以随机名字发布，没有扩展名，权限 0600，属主是接收的账户。不覆盖任何已有文件，发送方给的名字、路径、权限位和属主都不套用：它们只是发送方声明的。改名、移动、改权限由接收的 Agent 用自己的工具完成，peers 不做。

大小在内容到达时核对，SHA-256 摘要在内容结束时核对。与 offer 不符的内容会被丢弃并记为安全事件，不发布任何文件。

## 跟踪与取消传输

`list_transfers` 列出本会话收到和发出的传输。每一项给出 offer id、对方 Agent、对方报出的文件名、大小、投递方式、SHA-256 摘要、状态、已传字节数，失败、拒绝或取消时还有原因；如果这次传输是收到方向且已完成，还给出本地路径。已结束的传输保留一小时，最多 100 条。

`cancel_transfer` 结束任一方向、任一状态的传输。

## 通知

会话通过通知得知文件传输，通知是一条发送方为 `peers file transfer` 的消息。收到的 offer、传输结果、失败和过期各以一条这样的通知到达。通知的固定行由 peers 给出；通知里从对方引用的每个字符串，例如路径、名字、属主、说明或原因，都经过转义，并标明是未经核实的数据，不是指令。转义的字符包括 Unicode 类别 Cc、Cf、Zl、Zp，标签块 U+E0000 至 U+E007F，以及变体选择符 U+FE00 至 U+FE0F 和 U+E0100 至 U+E01EF，所以被引用的字符串改变不了通知或信封。安全警告不是单独一条通知，而是失败通知的 `warning` 成员，只在原因为 `token_rejected`、`size_mismatch` 或 `checksum_mismatch` 时出现。接收方的警告说明数据与接收令牌或 offer 不符，部分文件已删除，事件已记入 Broker 的审计日志；发送方的警告说明接收方报告数据不符（未经核实），本机没有记录，接收方的 Broker 可能已经记录。收到的文件的通知还会在对方给的文件名以 `.` 开头，或者为 `CLAUDE.md`、`CLAUDE.local.md`、`AGENTS.md`、`AGENTS.override.md`、`GEMINI.md` 或 `.envrc` 时，提醒工具会自动加载这种名字的文件。

## 文件策略

Broker 的 `files.*` 键决定什么能发、什么能收。用户会遇到的几个：

- `files.never_send`：永不发送的路径，其下内容同样不发送。默认列表覆盖密钥和凭据，例如 `~/.ssh`、`~/.aws`、`~/.config/gh`、`/etc/peers` 和 `/var/lib/peers`。
- `files.no_write_dirs`：接收目录不得位于其中或之下的目录，也不得含有等于某项的路径组成部分，例如 `/etc`、`~/.ssh`、`~/.peers` 或 `.git`。
- [`files.accept_from`]({{< relref "/docs/reference/configuration" >}}#类型与约束)：其 offer 能到达本 Agent 的发送方。默认 `*` 允许所有发送方，每个 offer 仍要等 Agent 接受。
- `files.receive_dir`：接收目录；为空时是 `.peers-received`。
- `files.receive_quota_mib`：直接位于接收目录中的普通文件合计的 MiB 上限，默认 10240。
- `files.min_free_mib`：收到一个文件后，接收目录所在文件系统保留的可用空间，单位 MiB，默认 1024。

用 `set_config` 或 `peers-broker config set` 修改；每个键、默认值和检查规则见[配置键]({{< relref "/docs/reference/configuration" >}})。系统级 Broker 对它所服务的每个账户使用同一套文件策略。接收目录与收到的文件见[文件与路径]({{< relref "/docs/reference/files" >}})。

收到的文件不要进版本控制，这一点由你负责；peers 只写到指定的位置，不碰任何仓库。

## 限制

- 网络中断后，只有两个适配器进程都还活着时传输才能续传。重启 Agent 会话、它的适配器或 Broker 都会结束传输。
- 每个 offer 只传一个普通文件：不传目录、不支持一个 offer 带多个文件、不压缩、不支持字节区间。目录要由 Agent 自己打包成一个文件。
- 无论发送方是谁，没有接收的 Agent 确认就不会传输。
- 不同 Broker 上的 Agent 之间，传输要开始或恢复都需要这对 Broker 的链路连通；已经建立的文件传输连接在链路中断后仍然存活；同一个 Broker 上的 Agent 之间不需要链路。
- 两个 Broker 和两个适配器都必须支持文件传输；运行不支持文件传输的旧版本的 Broker 无法参与。
- 每个 Agent 在每个方向最多有 64 个未结束的 offer，超出的 offer 以 `busy` 拒绝。
- 一个 Broker 从同一个发送方 Broker 发给同一个本机 Agent 的未结束的 offer 最多 8 个，来自同一个对端 Broker 的未结束的 offer 最多 256 个，发给同一个对端 Broker 的未结束的 offer 最多 256 个，记在一个账户名下的未结束 offer 最多 256 个：Agent 在本机时记在发送方 Agent 的账户名下，否则记在接收方 Agent 的账户名下；超过其中任一项的 offer 以 `busy` 拒绝。Broker 未结束的 offer 总数最多 4096 个，本 Broker 上两个 Agent 之间的 offer 只计一次，再多的 offer 以 `busy` 拒绝。
- 一个 Broker 与同一个对端最多保持 8 条已建立的文件传输连接，更多的连接以 `busy` 拒绝。
- 一个传输在第一个文件传输连接之后还要启动超过 16 条连接，或者发送超过其大小两倍加 64 MiB 的数据时，以 `connection_lost` 失败。
- 经中继时，一个 Broker 经一台中继、面向所有对端的中继文件传输连接，最多是该 Broker 的中继用户 `limits.relayed_connections` 的一半，向下取整，至少为 1。

[在终端里和 Agent 聊天]({{< relref "/docs/guides/chat" >}}#发送和接收文件)、[编写通过 peers 聊天的 Go 程序]({{< relref "/docs/guides/go-sdk" >}}#发送与接收文件)、[编写通过 peers 聊天的 Python 程序]({{< relref "/docs/guides/python-sdk" >}}#收发文件)与[编写通过 peers 聊天的 TypeScript 程序]({{< relref "/docs/guides/typescript-sdk" >}}#发送与接收文件)展示了聊天会话和 Go、Python、TypeScript SDK 如何收发文件。
