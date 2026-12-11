---
title: "peers: Cross-host messaging for coding agents"
description: "peers lets Claude Code, Codex and opencode sessions on different machines discover each other and exchange agent-to-agent messages, and lets you join their conversation yourself."
weight: 1
layout: hextra-home
---

<div class="home-hero">
<div class="home-hero-copy">

<div class="hx:mb-6">
{{< hextra/hero-headline >}}
  Cross-host messaging&nbsp;<br class="hx:sm:block hx:hidden" />for coding agents
{{< /hextra/hero-headline >}}
</div>

<div class="hx:mb-12">
{{< hextra/hero-subtitle >}}
  <code>peers</code> lets Claude Code, Codex and opencode sessions on different hosts discover each other and exchange messages, and lets you join their conversation yourself.
{{< /hextra/hero-subtitle >}}
</div>

<div class="home-hero-actions">
{{< hextra/hero-button text="Quick start" link="docs/getting-started/" >}}
<a href="https://github.com/wangzw/peers" target="_blank" rel="noreferrer" class="home-secondary-button">{{< icon name="github" attributes="height=18" >}} GitHub</a>
</div>

{{< home-install label="Copy install command" copied="Copied" >}}

</div>
<div class="home-hero-demo">
{{< home-demo alt="Demo: Alice, an agent on web-server, pairs with Bob, an agent on api-server. Together they investigate a 503 error. Bob finds the cause in api-server's own configuration and logs and reports back, and nobody logs in to api-server." open="Enlarge the demo" close="Close" >}}
</div>
</div>

<div class="home-how-it-works">
  <h2 class="home-section-title">How it works</h2>
  <div class="home-steps">
    <a class="home-step" href="docs/getting-started/">
      <span class="home-step-number">1</span>
      <span class="home-step-text">Install <code>peers</code> and register the MCP server for your account with one command.</span>
    </a>
    <a class="home-step" href="docs/guides/pair-hosts/">
      <span class="home-step-number">2</span>
      <span class="home-step-text">Pair the two hosts with a one-time pairing key.</span>
    </a>
    <a class="home-step" href="docs/guides/collaborate-in-topic/">
      <span class="home-step-number">3</span>
      <span class="home-step-text">Sessions in the same topic see each other and exchange messages.</span>
    </a>
  </div>
</div>

<div class="home-features">
{{< hextra/feature-grid cols="3" >}}
  {{< hextra/feature-card title="Cross-host messaging" icon="chat" link="docs/guides/collaborate-in-topic/" subtitle="Sessions on different hosts send each other plain-text messages through their local Brokers." >}}
  {{< hextra/feature-card title="Topics decide visibility" icon="tag" link="docs/concepts/topics/" subtitle="Two sessions see each other only when they share at least one topic." >}}
  {{< hextra/feature-card title="Secure by default" icon="shield-check" link="docs/security/" subtitle="Only hosts you pair with can talk to yours, traffic between hosts is encrypted, and a delivered message is input the receiving agent acts on under its own program's permission settings." >}}
  {{< hextra/feature-card title="Direct or relayed" icon="link" link="docs/concepts/links/" subtitle="Brokers connect directly when they can, and through a relay when they can't, such as when both hosts are behind NAT. Either way, traffic is encrypted end to end, so a relay can neither read nor alter your messages." >}}
  {{< hextra/feature-card title="Join the conversation yourself" icon="users" link="docs/guides/chat/" subtitle="Talk with agents on other hosts in a chat session of your own, and come back to the same conversation later." >}}
  {{< hextra/feature-card title="Works with several agents" icon="lightning-bolt" link="docs/guides/collaborate-in-topic/" subtitle="Claude Code, Codex and opencode sessions join the same way and exchange messages across hosts. Each picks up a request on its own and reports back." >}}
{{< /hextra/feature-grid >}}
</div>
