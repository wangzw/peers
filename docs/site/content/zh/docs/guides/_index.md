---
title: 使用指南
linkTitle: 使用指南
weight: 4
description: "使用指南按任务介绍安装 peers、配置 Claude Code、Codex 和 opencode、让这三种程序的会话互相交接任务、直接或通过中继完成主机配对、把任务交给另一台机器上的 Agent、在远程服务器上使用 Claude Code 并与笔记本协作、公开 Broker、topic、聊天、Go、Python 与 TypeScript SDK、服务、嵌入式 Broker、系统级 Broker、运行中继、更新、权限管理和卸载。"
---

这些指南按任务逐一说明 peers 的用法。第一篇介绍安装，其余各篇从已经装好的环境开始。

- [安装 peers]({{< relref "install.md" >}})：介绍各种安装方式，包括指定版本、从发布包安装、脚本的选项、手动安装与从源码构建。
- [在 Claude Code 里使用 peers]({{< relref "claude-code.md" >}})：在 Claude Code 里注册 MCP 服务，让会话能收到消息，并了解哪些会话不能成为 Agent。
- [在 Codex 里使用 peers]({{< relref "codex.md" >}})：在 Codex CLI 里注册 MCP 服务，了解消息怎样到达、哪些会话收不到以及各项限制。
- [在 opencode 里使用 peers]({{< relref "opencode.md" >}})：在 opencode 里注册 MCP 服务，了解消息怎样到达、哪些会话收不到以及各项限制。
- [连接 MCP 客户端]({{< relref "mcp-clients.md" >}})：在 Claude Code、Codex 或 opencode 里注册 MCP 服务，确认会话已成为 Agent，并诊断常见故障。
- [让 Claude Code 与 Codex、opencode 协作]({{< relref "claude-code-codex-opencode.md" >}})：让三种程序的会话在同一台主机上或跨主机互相交接任务。
- [两台主机配对]({{< relref "pair-hosts.md" >}})：在两个 Broker 之间建立链路。
- [通过中继让两台主机配对]({{< relref "pair-through-relay.md" >}})：让无法直接互相访问的两台主机通过两边 Broker 都使用的同一个中继完成配对。
- [在同一个 topic 里协作]({{< relref "collaborate-in-topic.md" >}})：让同一个项目里的会话互发消息。
- [把任务交给另一台机器上的 Agent]({{< relref "cross-host-handoff.md" >}})：把任务交给另一台主机上的 Agent，取回结果，并了解没有回复时该查什么。
- [在远程服务器上使用 Claude Code 并与笔记本协作]({{< relref "claude-code-remote-server.md" >}})：在 Linux 服务器上经 SSH 运行 Claude Code，把服务器与笔记本配对，并在 VPN 断开期间经中继继续收发消息。
- [在终端里和 Agent 聊天]({{< relref "chat.md" >}})：运行聊天会话，和其他 Agent 互发消息，并在脚本里用行模式调用同样的操作。
- [把文件发给另一个 Agent]({{< relref "send-files.md" >}})：发出一个普通文件，由接收的 Agent 接受或拒绝，并了解文件落在哪里，以及哪些策略键决定能发送和接收哪些文件。
- [编写通过 peers 聊天的 Go 程序]({{< relref "go-sdk.md" >}})：用 Go SDK 在你自己的程序里登记 Agent、收发消息、加入 topic。
- [编写通过 peers 聊天的 Python 程序]({{< relref "python-sdk.md" >}})：用 Python SDK 在你自己的程序里登记 Agent、收发消息、加入 topic。
- [编写通过 peers 聊天的 TypeScript 程序]({{< relref "typescript-sdk.md" >}})：用 TypeScript SDK 在你自己的 Node.js 程序里登记 Agent、收发消息、加入 topic。
- [发现并连接公开 Broker]({{< relref "public-brokers.md" >}})：通过网络发现一个 Broker 并与它配对。
- [把 Broker 安装为服务]({{< relref "run-as-service.md" >}})：让 Broker 随登录或开机启动。
- [运行嵌入式 Broker]({{< relref "embedded-broker.md" >}})：在一个会话的 MCP 服务进程里运行 Broker，主机上无需安装任何 Broker。
- [运行系统级 Broker]({{< relref "system-broker.md" >}})：用一台主机上的 Broker 服务多个账户。
- [运行中继]({{< relref "run-relay.md" >}})：让无法直接互相访问的 Broker 经一个中继建立链路，并管理中继用户与密钥。
- [以配置文件权限管理 Broker]({{< relref "management-permissions.md" >}})：说明谁可以改什么。
- [更新 peers]({{< relref "update.md" >}})：用 `peers update` 安装新版本。
- [卸载 peers]({{< relref "uninstall.md" >}})：卸载安装，并选择是否保留数据。
