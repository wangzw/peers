---
title: Claude Code Remote Control 与 peers
linkTitle: Remote Control
weight: 8
faq: true
description: "Claude Code Remote Control 是什么、怎样启动它，以及为什么 peers 不是远程终端，却能让不同机器上的会话互相交办任务。"
---

Claude Code Remote Control 是在终端之外操作一个 Claude Code 会话的一种方式。`peers` 不是远程终端：它在不同机器上的会话之间传递消息，收到消息的会话自行处理。本页说明 Remote Control 是什么、什么时候该用它，以及 `peers` 做的是什么。

## 什么是 Claude Code Remote Control？

[Remote Control](https://code.claude.com/docs/en/remote-control)把 claude.ai/code 或 iOS、Android 版 Claude 应用连接到一个运行在你机器上的 Claude Code 会话。会话在你的机器上运行，操作本地文件系统；网页和手机界面只是这个本机会话的一个窗口。要让会话保持可达，你的电脑必须开着，`claude` 进程必须一直运行。

## 怎样启动 Remote Control？

在你的项目目录里运行：

```sh
claude remote-control
```

`claude rc` 是这条命令的别名。[Remote Control](https://code.claude.com/docs/en/remote-control)也可以从 `claude --remote-control` 启动，或者在会话里用 `/remote-control` 启动。

## Remote Control 需要什么？

[Remote Control](https://code.claude.com/docs/en/remote-control)在 Pro、Max、Ultra、Team 和 Enterprise 套餐上可用，需要登录 claude.ai；不支持 API key，Team 和 Enterprise 套餐还需 Owner 先开启它。它在 Amazon Bedrock、Google Cloud 的 Agent Platform 或 Microsoft Foundry 上不可用；当 `ANTHROPIC_BASE_URL` 指向 `api.anthropic.com` 以外的主机（例如 LLM 网关或代理）时也不可用。启用了 Zero Data Retention，或应用了 HIPAA 配置的组织，不能启用它。

## 哪些内容经过 Anthropic 的服务器？

[Remote Control](https://code.claude.com/docs/en/remote-control)页面说明，你本机的 Claude Code 会话只发出站 HTTPS 请求，从不在本机开放入站端口；它会向 Anthropic API 注册并轮询任务，所有流量都通过 Anthropic API 经 TLS 传输。Remote Control 连接期间，会话记录（包括你的消息、Claude 的回复和工具活动）保存在 Anthropic 的服务器上。

## Remote Control 能让我的会话跨机器互发消息吗？

Claude Code 内置的[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)能到达你自己的其他会话。在同一台机器上，macOS 和 Linux 用每个会话自己的 socket，原生 Windows 用每个会话自己的命名管道（named pipe），从不经过 Anthropic 的服务器；你另一台机器上的会话则经 Anthropic 的服务器、通过那台机器的 Remote Control 连接送达。消息只传纯文本，只在你自己的会话之间传递；来自另一个会话的消息永远不算你的同意，不能替你批准权限提示。

## peers 是 Claude Code 的远程控制吗？

不是。`peers` 不提供远程终端：它不显示另一个会话的屏幕，也不能远程批准它的提示。它做的是用消息驱动另一台机器上的会话。Codex 会话把消息当成用户输入，并以此开始一个回合；opencode 会话把它当成用户没有输入过的消息；Claude Code 会话在用户没有输入的情况下开始处理它，除非它的入站策略暂扣或拒绝了这条消息。三者都在各自程序自己的权限设置下处理这条消息。你可以从另一个会话发送这样的消息，也可以在终端里用 `peers chat` 发送（见[在终端里和 Agent 聊天]({{< relref "/docs/guides/chat" >}})）。消息在两台主机的 Broker 之间传递，不经过 Anthropic 的服务器。见[与其他方案比较]({{< relref "/docs/compare" >}})、[把任务交给另一台机器上的 Agent]({{< relref "/docs/guides/cross-host-handoff" >}})和[安全模型]({{< relref "/docs/security" >}})。

## 能从另一台机器控制 Codex 会话吗？

可以，意思同样是给它发一条它会当作用户输入的消息。用 `codex mcp add peer -- peers mcp --agent-type codex` 在 Codex 里注册 `peers`，把两台主机配对，让两个 Agent 同处一个 topic。Codex 会话在首次调用任一 `peers` 工具时才登记，所以先让它列一次 Agent。此后消息作为用户消息进入会话，不需要用户输入：会话空闲时立刻到达，忙碌时在当前回合结束时到达。Codex 在自己的权限设置下处理消息；Codex Agent 不上报状态，所以总被列为空闲。见[在 Codex 里使用 `peers`]({{< relref "/docs/guides/codex" >}})。

## 什么时候该用 Remote Control，什么时候该用 peers？

想从 claude.ai/code 或手机操作一个 Claude Code 会话，并且满足它的要求时，用 [Remote Control](https://code.claude.com/docs/en/remote-control)。不同机器上的会话需要互相交办任务时，用 `peers`：它能到达 Claude Code、Codex 和 opencode 会话，包括属于其他人的主机上的会话，走的是已配对的 Broker，而不是 Anthropic 的服务器。两者解决的是不同的问题：Remote Control 让你从另一个设备查看并操作你机器上的一个会话，`peers` 在会话之间传递消息。想在远程服务器上运行 Claude Code 并让它与笔记本上的会话互相交办任务，见[在远程服务器上使用 Claude Code 并与笔记本协作]({{< relref "/docs/guides/claude-code-remote-server" >}})。

核对于 2026-12-12。
