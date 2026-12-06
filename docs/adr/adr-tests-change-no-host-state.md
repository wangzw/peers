# Tests change no network configuration, capture no packets and use root only where a requirement says so

## Context

Tests in this project run on a developer's machine, on a CI runner, and inside containers that the end-to-end harness starts through docker compose. Fault, address-change and byte-recording scenarios are most easily built with network changes and packet capture: `iptables` and `ip6tables` rules refuse, drop or count packets and rewrite addresses; `ss -K` ends a connection; routes, interface addresses, links and `sysctl` values change; `tcpdump` captures packets. Setup steps reach for root through `sudo` or a root shell in a container where the product needs none. The network changes and packet captures are made inside containers, and the system containers run their tests as root and switch identity with `setpriv`. Outside containers, setup steps reach for root through `sudo` in `make test-root`, in macOS unit tests that re-execute themselves as root or edit the local directory service, in the launchd end-to-end tests, and in the real-session probes on a CI runner.

These tools reach beyond the test that uses them. Changing network configuration needs `CAP_NET_ADMIN`, and on a developer's machine or CI runner the change outlives the run; a privileged system container's root reaches the host, whose cgroup tree the container mounts read-write. Packet capture needs `CAP_NET_RAW` and records traffic that is not the test's own. Root held for a purpose other than the product's own behaviour lets a test exercise paths no requirement describes.

Some behaviour does need root, because the product requires it: a [system Broker](../glossary.md) and a system-level [relay](../glossary.md) service run as root, and the system Broker decides a caller's permission in a check process that runs as root. A test that needs a network change, or root the product itself does not need, depends on that privilege wherever it runs, a container included.

## Options Considered

### Restrict only the machine that runs the tests and leave container internals free

The rules bind the developer's machine and the CI runner, while a test inside a disposable container may still run `iptables`, `tcpdump` and `ss -K` and act as root.

**Rejected**: the network changes and packet captures of the test tree are made inside containers, so the rules would bind only the uses outside them. A privileged system container is not isolated either: its root reaches the host through the cgroup tree the container mounts read-write. The rules would split two places that the same test code shares.

### Keep the rules through review alone

The rules are stated for authors and reviewers, with no automated check.

**Rejected**: a review sees the change under review, while an `iptables` call, a capability in a compose file or a `sudo` in a CI step can reach a test from a file outside that change; a check in `make lint` reads the whole tree on every run.

### Run the whole suite in rootless Docker or a disposable virtual machine

Every run uses rootless Docker, or a virtual machine whose network and disk state is thrown away.

**Rejected**: both change where a network change or root takes effect, not whether a test depends on one, which Context rules out inside containers too.

### Adopt rules that keep network configuration, packet capture and root out of every test

Every test, together with the harness helpers and the compose files, Dockerfiles and CI steps that run it, follows rules that forbid network changes and packet capture and confine root to behaviour a requirement says runs as root.

**Adopted**; see Decision.

## Decision

Adopt the following rules, for every test of the project together with the harness helpers and the compose files, Dockerfiles and CI steps that run it.

- No test changes network configuration on the machine that runs it or inside a container, such as an `iptables`, `ip6tables`, `nft`, `tc` or `sysctl` change, a change through `ip route`, `ip addr` or `ip link`, or `ss -K`.
- No test captures packets.
- Root or `sudo` is used, on the machine that runs the test or inside a container, only to exercise behaviour that a requirement in the [requirements documentation](../prd/README.md) explicitly says runs as root, and every such use names that requirement. The test process of a system container, which runs as root and drops to the accounts the system Broker under test serves, counts as behaviour a requirement says runs as root.
- The unit and testenv suites also run as root inside a container, beside their run as an ordinary account, to show that a test needing no privilege does not depend on the account that runs it. That root exercises no product behaviour and is the one root use that names no requirement; it is confined to one make target, holds no added capability and no network, and mounts the source read-only. A test whose behaviour only an unprivileged account can observe skips when run as root.
- Creating docker containers, and the networks docker creates for them from compose definitions, is allowed.
- A scenario that relied on a network change is rebuilt with test tools, product injection points and mocks; a product injection point exists only in a test build and is absent from a release build.

The rules are enforced by checks in `make lint`.

## Consequences

An end-to-end scenario that needs a fault, recorded bytes or a given address view takes it from a test tool, a product injection point or a mock.

**Costs accepted:**

- The container end-to-end tests do not cover the product's own dialing path; that path is covered by the local-host end-to-end tests and the unit tests.
- The macOS system Broker tests keep root behind a requirement, because real launchd needs root and no container holds it.
- A root test cannot be added before a requirement says the behaviour it exercises runs as root.
- The unit and testenv suites run twice in CI, once as root, and the root run adds nothing to the coverage figures.

## Invalidation Conditions

A requirement scenario that no test tool, product injection point or mock can reproduce.
