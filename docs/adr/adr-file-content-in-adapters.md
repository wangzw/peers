# Read and write transferred files in the adapters, never in the Broker

## Context

A file transfer reads a file on the sending host and writes one on the receiving host. The [agent](../glossary.md) that sends or receives it is a registration held by an [adapter](../glossary.md), a process of the agent's own account ([ADR-agents-as-adapter-registrations](adr-agents-as-adapter-registrations.md)). The [Broker](../glossary.md) that serves it may be a [system Broker](../glossary.md), which serves several accounts and runs as root, a [user Broker](../glossary.md), which runs as the account, or an [embedded Broker](../glossary.md) inside the adapter's process.

A file sent must be one the agent's account can read, and a received file must land where the agent's account can use it, owned by that account, in the agent's working directory by default. The content and the request to send it come from other agents, possibly on other hosts. A sending side refuses files under a configurable list of key and credential locations, and a receiving side refuses to write under a configurable list of sensitive directories; both checks must hold against a path component swapped for a symbolic link between the check and the use, which only the process that opens the file can guarantee. Which senders may offer files to an agent is file policy too, and it names the peers and agents the host trusts; an adapter obtains the file policy without any permission on the configuration file, while reading the rest of a system Broker's configuration needs read permission on that file ([ADR-management-by-config-file-permission](adr-management-by-config-file-permission.md)). Adapters exist in Go, Python and TypeScript ([ADR-native-sdks-over-local-interface](ADR-native-sdks-over-local-interface.md)). Two adapters of one Broker that serve agents of the same account can pass a descriptor between their own processes without the Broker handling it ([ADR-file-local-direct-copy](adr-file-local-direct-copy.md)); two adapters of one Broker under different accounts can exchange their sealed records directly over a Broker-brokered socketpair without the Broker reading or forwarding a record ([ADR-file-local-direct-transport](adr-file-local-direct-transport.md)).

## Options Considered

### The Broker reads and writes the files

The adapter names a path; the Broker opens, checks, reads, writes and publishes the file.

**Rejected**: a system Broker runs as root, so it would read files the agent's account cannot read and write where that account cannot, on a request that comes from a remote agent; restoring the account's limits would mean switching identity per request. It also has no view of the agent's working directory, and it would hold every account's file content in its process.

### The Broker reads and writes through a helper per account

The Broker starts a helper process under each agent's account that does the file work on its behalf.

**Rejected**: it adds a process per account, started by a root service, whose only purpose is to do what the agent's own adapter, already running under that account, can do; the Broker would still hold the content as it passes.

### The adapter hands the Broker an open descriptor

The adapter opens the file under its own account and passes the descriptor over the local socket; the Broker reads from or writes to it.

**Rejected**: the account's permissions would apply, but the Broker would still handle every account's content in plaintext, which the end-to-end sealing of file-transfer connections excludes ([ADR-file-records-sealed-by-adapters](adr-file-records-sealed-by-adapters.md)), and an embedded Broker shares the adapter's process, where no descriptor passing applies.

### The adapter does all file work and also matches senders against a list its Broker gives it

The adapter opens, checks, hashes and reads the file it sends, and creates, verifies and publishes the file it receives. The Broker gives it the whole file policy, the sender list included, and the adapter enforces all of it.

**Rejected**: on a system Broker any account's adapter could ask for the file policy and learn which peers and agents the host trusts, which would let it choose the identity to imitate; the sender list binds no file operation, so nothing requires the adapter to hold it.

### The adapter does all file work and enforces the policy that binds it

The adapter opens, checks, hashes and reads the file it sends, and creates, verifies and publishes the file it receives, enforcing the parts of the file policy its Broker gives it. The Broker matches the sender of each incoming offer itself.

**Adopted** — see Decision.

## Decision

Adopt file work in the adapters: the adapter, running as the agent's account, opens, checks and reads every file its agent sends and creates, verifies and publishes every file its agent receives; the Broker never opens, reads or writes a transferred file. The Broker keeps the file policy as configuration. It gives the adapter on request the parts that bind file work, the never-send and no-write lists, the receiving directory and its quota; an adapter that cannot obtain them refuses the operation instead of proceeding without them. The Broker matches the sender of each incoming offer against the sender list itself and passes only the result with the delivery, so the list never reaches an adapter. When two adapters of one Broker run under the same account, the sending adapter may pass the receiving adapter a read-only descriptor of the source over a private Unix socket; the Broker receives neither the descriptor nor the content ([ADR-file-local-direct-copy](adr-file-local-direct-copy.md)). When two local adapters take the direct transport, the Broker hands each one end of a Unix socketpair and carries no record; the adapters read and write the content as before ([ADR-file-local-direct-transport](adr-file-local-direct-transport.md)).

## Consequences

What an agent can send and where it receives follow its own account's permissions on every Broker level, and a Broker running as root does no file operation on any agent's behalf.

**Costs accepted:**

- The never-send and no-write lists are enforced by a process of the agent's own account. They guard against mistakes and against requests from other agents, not against a program of that account that bypasses them, which could read or write the same files without peers.
- A system Broker gives every account it serves the same file policy.
- Every SDK carries the whole file engine: descriptor-based path checks, hashing, sealing, the transfer protocol, exclusive publication, for same-uid local transfers Unix-socket descriptor passing, and for other local transfers the handoff client and socketpair record transport. The TypeScript SDK needs native addon functions for the descriptor-relative calls `node:fs` lacks and for those socket operations, and an SDK program that does not handle files declines every offer.
- A transfer's state lives in the adapter's process, so the adapter's exit ends the transfer; resuming covers only network interruptions within one adapter process. A partial file an adapter leaves when it is killed stays until an adapter next uses that receiving directory, holding the blocks received so far, since the adapter reserves the quota at the accept and allocates blocks only as verified data arrives.
- Security events the adapters detect, such as a rejected receive token or content that does not match its offer, reach the Broker's audit log through a local call, so the Broker validates each report against the transfers it knows for that agent before recording it.
- The Broker never opens a file, but the content of a file small enough to travel inline rides a link message as a text message does, so the Brokers on the path carry it in plaintext.
