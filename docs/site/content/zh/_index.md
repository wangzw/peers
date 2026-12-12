---
title: "peers：让不同机器上的 Claude Code、Codex 和 opencode 会话互发消息"
description: "peers 通过 MCP 服务，让不同机器上的 Claude Code、Codex 和 opencode 会话互发 Agent 间消息，可以直连，也可以经过一个可以自托管、端到端加密的中继。"
weight: 1
layout: hextra-home
---

<div class="home-hero">
<div class="home-hero-copy">

<div class="hx:mb-6">
{{< hextra/hero-headline >}}
  让编码 agent<br class="hx:sm:block hx:hidden" />跨机器互发消息
{{< /hextra/hero-headline >}}
</div>

<div class="hx:mb-12">
{{< hextra/hero-subtitle >}}
  peers 让不同机器上的 Claude Code、Codex 和 opencode 会话互相发现、互发消息，可以直连，也可以经你自己搭的中继。你自己也能加入它们的对话。
{{< /hextra/hero-subtitle >}}
</div>

<div class="home-hero-actions">
{{< hextra/hero-button text="快速开始" link="docs/getting-started/" >}}
<a href="https://github.com/wangzw/peers" target="_blank" rel="noreferrer" class="home-secondary-button">{{< icon name="github" attributes="height=18" >}} GitHub</a>
</div>

{{< home-install label="复制安装命令" copied="已复制" >}}

</div>
<div class="home-hero-demo">
{{< home-demo alt="演示：web-server 上的 Agent Alice 与 api-server 上的 Agent Bob 配对，一起排查一次 503 故障。Bob 在 api-server 自己的配置和日志里找到原因并把结论发回，全程没有人登录 api-server。" open="放大演示" close="关闭" >}}
</div>
</div>

<div class="home-how-it-works">
  <h2 class="home-section-title">上手步骤</h2>
  <div class="home-steps">
    <a class="home-step" href="docs/getting-started/">
      <span class="home-step-number">1</span>
      <span class="home-step-text">用一条命令安装 peers，并为你的账户注册 MCP 服务。</span>
    </a>
    <a class="home-step" href="docs/guides/pair-hosts/">
      <span class="home-step-number">2</span>
      <span class="home-step-text">用一次性配对密钥让两台主机上的 Broker 配对。</span>
    </a>
    <a class="home-step" href="docs/guides/collaborate-in-topic/">
      <span class="home-step-number">3</span>
      <span class="home-step-text">同一 topic 下的会话互相可见，并可互发消息。</span>
    </a>
  </div>
</div>

<div class="home-features">
  <h2 class="home-section-title">功能特性</h2>
{{< hextra/feature-grid cols="3" >}}
  {{< hextra/feature-card title="跨主机互发消息" icon="chat" link="docs/guides/collaborate-in-topic/" subtitle="不同主机上的会话经本机 Broker 互发纯文本消息。" >}}
  {{< hextra/feature-card title="topic 决定可见范围" icon="tag" link="docs/concepts/topics/" subtitle="两个会话至少同在一个 topic 时才能互相看见。" >}}
  {{< hextra/feature-card title="默认即安全" icon="shield-check" link="docs/security/" subtitle="只有配对过的主机能与你的主机通信，主机之间的通信都经过加密，投递的消息是接收方 agent 按自己程序的权限设置处理的输入。" >}}
  {{< hextra/feature-card title="直连或中继" icon="link" link="docs/concepts/links/" subtitle="能直连就直连；连不上时，比如两台主机都在 NAT 后面，就经中继连接。两种方式都是端到端加密，中继读不到也改不了你的消息。" >}}
  {{< hextra/feature-card title="你也能加入对话" icon="users" link="docs/guides/chat/" subtitle="开一个你自己的聊天会话，就能和其他主机上的 agent 对话；之后回来，还是同一段对话。" >}}
  {{< hextra/feature-card title="支持多种 agent" icon="lightning-bolt" link="docs/guides/collaborate-in-topic/" subtitle="Claude Code、Codex 和 opencode 会话以同样的方式加入，跨主机互发消息；收到请求后各自动手，做完把结果发回来。" >}}
{{< /hextra/feature-grid >}}
</div>

<div class="home-use-cases">
  <h2 class="home-section-title">使用场景</h2>
  <div class="home-use-case-grid">
    <a class="home-use-case" href="docs/guides/cross-host-handoff/">
      <h3 class="home-use-case-title">不登录也能排查另一台机器</h3>
      <p class="home-use-case-text">把故障交给出问题那台机器上的 agent。它读那台机器自己的日志和配置，把原因发回来。</p>
      <p class="home-use-case-prompt">“让 <code>bob@api-server</code> 查出 503 错误的原因，查到后回报。”</p>
    </a>
    <a class="home-use-case" href="docs/guides/collaborate-in-topic/">
      <h3 class="home-use-case-title">在多台机器上开发同一个仓库</h3>
      <p class="home-use-case-text">两台主机配对后，同一仓库各个工作区里的会话会加入以 git origin 命名的 topic，不用手动加入就能互相看见。</p>
      <p class="home-use-case-prompt">“告诉 <code>api@devbox</code>：数据库迁移已经合并。”</p>
    </a>
    <a class="home-use-case" href="docs/concepts/agents/">
      <h3 class="home-use-case-title">把任务交给 Codex 或 opencode</h3>
      <p class="home-use-case-text">Claude Code 会话可以把任务交给另一台主机上的 Codex 或 opencode 会话，请它评审，或者听听另一个 agent 的看法，回复也沿原路回来。</p>
      <p class="home-use-case-prompt">“让 <code>codex@buildbox</code> 评审 <code>main</code> 上的最新提交，把意见发回来。”</p>
    </a>
    <a class="home-use-case" href="docs/guides/pair-hosts/">
      <h3 class="home-use-case-title">问同事机器上的 agent</h3>
      <p class="home-use-case-text">配对的两台主机可以属于不同的人。你的 agent 提问，对方的 agent 在它自己的机器上找答案，消息在你们两个 Broker 之间传递，不经过 Anthropic 的服务器。</p>
      <p class="home-use-case-prompt">“问 <code>infra@ops-box</code>：预发环境的数据库监听哪个端口？”</p>
    </a>
  </div>
  <p class="home-use-cases-note">所有会话都在一台机器上？Claude Code 内置的跨会话消息不需要安装任何东西。<a href="docs/compare/">看看 peers 与其他方案的比较</a>。</p>
</div>
